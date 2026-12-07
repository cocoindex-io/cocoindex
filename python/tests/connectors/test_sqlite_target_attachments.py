"""Tests for the attachments of a SQLite table target: secondary indexes,
FTS5 full-text indexes and SQL commands."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Coroutine, Iterator

import pytest

import cocoindex as coco
from cocoindex._internal.context_keys import ContextProvider
from cocoindex.connectorkits import target
from cocoindex.connectors import sqlite

from tests import common

SQLITE_DB = coco.ContextKey[sqlite.ManagedConnection]("sqlite_attachments_test_db")

_Table = sqlite.TableTarget[dict[str, Any]]


# =============================================================================
# Test app
# =============================================================================


def _event_columns() -> dict[str, sqlite.ColumnDef]:
    return {
        "key": sqlite.ColumnDef(type="TEXT", nullable=False),
        "session": sqlite.ColumnDef(type="TEXT", nullable=False),
        "seq": sqlite.ColumnDef(type="INTEGER", nullable=False),
        "body": sqlite.ColumnDef(type="TEXT"),
        "title": sqlite.ColumnDef(type="TEXT"),
    }


def _event(
    key: str, body: str, *, session: str = "s1", seq: int = 0, title: str | None = None
) -> dict[str, Any]:
    return {"key": key, "session": session, "seq": seq, "body": body, "title": title}


def _no_attachments(table: _Table) -> None:
    pass


@dataclass
class _Declared:
    """What a run of the test app declares. A test changes it between runs."""

    table_name: str = "events"
    columns: dict[str, sqlite.ColumnDef] = field(default_factory=_event_columns)
    primary_key: list[str] = field(default_factory=lambda: ["key"])
    rows: list[dict[str, Any]] = field(default_factory=list)
    attachments: Callable[[_Table], None] = _no_attachments
    table_declared: bool = True


def _app_of(
    managed_conn: sqlite.ManagedConnection,
    name: str,
    main: Callable[[], Coroutine[Any, Any, None]],
) -> coco.App[[], None]:
    """An app that runs `main` in an environment of its own, with the connection."""
    ctx = ContextProvider()
    ctx.provide(SQLITE_DB, managed_conn)
    settings = coco.Settings.from_env(
        db_path=common.get_env_db_path(
            f"connectors__test_sqlite_target_attachments__{name}"
        )
    )
    env = coco.Environment(settings, context_provider=ctx)
    return coco.App(coco.AppConfig(name=name, environment=env), main)


def _make_app(
    managed_conn: sqlite.ManagedConnection, name: str, declared: _Declared
) -> coco.App[[], None]:
    async def main() -> None:
        if not declared.table_declared:
            return
        table = await sqlite.mount_table_target(
            SQLITE_DB,
            declared.table_name,
            sqlite.TableSchema(declared.columns, primary_key=declared.primary_key),
        )
        declared.attachments(table)
        for row in declared.rows:
            table.declare_row(row=row)

    return _app_of(managed_conn, name, main)


@pytest.fixture
def sqlite_db() -> Iterator[tuple[sqlite.ManagedConnection, Path]]:
    """A temporary SQLite database, without sqlite-vec."""
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "test.db"
        managed_conn = sqlite.connect(db_path, load_vec=False)
        try:
            yield managed_conn, db_path
        finally:
            managed_conn.close()


# =============================================================================
# Helpers that read the database as any SQLite client would
# =============================================================================


def _schema_objects(managed_conn: sqlite.ManagedConnection) -> dict[str, str]:
    """Type of each schema object, by name, without SQLite's own (`sqlite_*`)."""
    with managed_conn.readonly() as conn:
        return {
            name: type_
            for name, type_ in conn.execute(
                "SELECT name, type FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
            )
        }


def _object_sql(managed_conn: sqlite.ManagedConnection, name: str) -> str:
    with managed_conn.readonly() as conn:
        row = conn.execute(
            "SELECT sql FROM sqlite_master WHERE name = ?", (name,)
        ).fetchone()
    assert row is not None, f"no schema object named {name!r}"
    return str(row[0])


def _root_page(managed_conn: sqlite.ManagedConnection, name: str) -> int:
    """Where an object's b-tree starts: it changes when the object is rebuilt."""
    with managed_conn.readonly() as conn:
        row = conn.execute(
            "SELECT rootpage FROM sqlite_master WHERE name = ?", (name,)
        ).fetchone()
    assert row is not None, f"no schema object named {name!r}"
    return int(row[0])


def _schema_version(managed_conn: sqlite.ManagedConnection) -> int:
    """SQLite's count of schema changes: it moves when any object is created or dropped."""
    with managed_conn.readonly() as conn:
        return int(conn.execute("PRAGMA schema_version").fetchone()[0])


def _match(
    managed_conn: sqlite.ManagedConnection,
    query: str,
    *,
    fts: str = "events_fts",
    table: str = "events",
    key: str = "key",
) -> list[Any]:
    """Keys of the rows of `table` that match `query`, joined by rowid."""
    with managed_conn.readonly() as conn:
        return sorted(
            row[0]
            for row in conn.execute(
                f'SELECT t."{key}" FROM "{fts}" JOIN "{table}" AS t '
                f'ON t.rowid = "{fts}".rowid WHERE "{fts}" MATCH ?',
                (query,),
            )
        )


def _assert_fts_in_sync(
    managed_conn: sqlite.ManagedConnection, fts: str = "events_fts"
) -> None:
    """Have FTS5 compare the index with the table it indexes."""
    with managed_conn.transaction() as conn:
        conn.execute(
            f'INSERT INTO "{fts}"("{fts}", rank) VALUES (\'integrity-check\', 1)'
        )


def _index_columns(
    managed_conn: sqlite.ManagedConnection, table: str = "events"
) -> dict[str, tuple[bool, list[str]]]:
    """`(unique, columns)` of each index made by `CREATE INDEX` on a table."""
    with managed_conn.readonly() as conn:
        indexes = [
            (str(row[1]), bool(row[2]))
            for row in conn.execute(f'PRAGMA index_list("{table}")')
            if row[3] == "c"
        ]
        return {
            name: (
                unique,
                [str(r[2]) for r in conn.execute(f'PRAGMA index_info("{name}")')],
            )
            for name, unique in indexes
        }


def _body_fts(table: _Table) -> None:
    table.declare_fts_index(name="events_fts", columns=["body"])


# =============================================================================
# FTS5 index
# =============================================================================


def test_fts_index_follows_row_changes(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    """Rows inserted, updated and deleted show up in MATCH, with a text primary key."""
    managed_conn, _ = sqlite_db
    declared = _Declared(attachments=_body_fts)
    app = _make_app(managed_conn, "test_fts_index_follows_row_changes", declared)

    declared.rows = [
        _event("a", "the quick brown fox"),
        _event("b", "a lazy dog sleeps"),
    ]
    app.update_blocking()
    assert _schema_objects(managed_conn)["events_fts"] == "table"
    assert _match(managed_conn, "fox") == ["a"]
    assert _match(managed_conn, "lazy OR quick") == ["a", "b"]
    _assert_fts_in_sync(managed_conn)

    # Insert.
    declared.rows.append(_event("c", "another fox appears"))
    app.update_blocking()
    assert _match(managed_conn, "fox") == ["a", "c"]

    # Update: the old text stops matching, the new text matches.
    declared.rows[0] = _event("a", "the slow green turtle")
    app.update_blocking()
    assert _match(managed_conn, "fox") == ["c"]
    assert _match(managed_conn, "turtle") == ["a"]

    # An update of a column outside the index leaves it as it is.
    declared.rows[1] = _event("b", "a lazy dog sleeps", session="s2", seq=7)
    app.update_blocking()
    assert _match(managed_conn, "lazy") == ["b"]

    # Delete.
    del declared.rows[2]
    app.update_blocking()
    assert _match(managed_conn, "fox") == []
    assert _match(managed_conn, "turtle OR lazy") == ["a", "b"]
    _assert_fts_in_sync(managed_conn)


def test_fts_index_is_built_from_existing_rows(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    """An index declared on a table that already has rows indexes them."""
    managed_conn, _ = sqlite_db
    declared = _Declared(
        rows=[_event(f"k{i}", f"row number{i} of many") for i in range(500)]
    )
    app = _make_app(
        managed_conn, "test_fts_index_is_built_from_existing_rows", declared
    )
    app.update_blocking()
    assert "events_fts" not in _schema_objects(managed_conn)

    declared.attachments = _body_fts
    app.update_blocking()
    assert _match(managed_conn, "number42") == ["k42"]
    assert len(_match(managed_conn, "many")) == 500
    _assert_fts_in_sync(managed_conn)


def test_fts_index_follows_rows_of_child_components(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    """Rows written by other components than the one that declares the index are indexed."""
    managed_conn, _ = sqlite_db
    bodies: dict[str, str] = {"a": "alpha text", "b": "beta text"}

    async def declare_row(key: str, body: str, table: _Table) -> None:
        table.declare_row(row=_event(key, body))

    async def main() -> None:
        table = await sqlite.mount_table_target(
            SQLITE_DB,
            "events",
            sqlite.TableSchema(_event_columns(), primary_key=["key"]),
        )
        table.declare_fts_index(name="events_fts", columns=["body"])
        for key, body in bodies.items():
            await coco.mount(
                coco.component_subpath("row", key), declare_row, key, body, table
            )

    app = _app_of(managed_conn, "test_fts_index_follows_rows_of_child_components", main)

    app.update_blocking()
    assert _match(managed_conn, "text") == ["a", "b"]

    bodies["a"] = "gamma text"
    del bodies["b"]
    bodies["c"] = "delta words"
    app.update_blocking()
    assert _match(managed_conn, "text") == ["a"]
    assert _match(managed_conn, "gamma OR delta") == ["a", "c"]
    assert _match(managed_conn, "alpha OR beta") == []
    _assert_fts_in_sync(managed_conn)


def test_fts_index_on_integer_primary_key(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    """With an INTEGER primary key, the FTS rowid is the key itself."""
    managed_conn, _ = sqlite_db
    declared = _Declared(
        table_name="docs",
        columns={
            "id": sqlite.ColumnDef(type="INTEGER", nullable=False),
            "body": sqlite.ColumnDef(type="TEXT"),
        },
        primary_key=["id"],
        rows=[{"id": 7, "body": "seven dwarfs"}, {"id": 40, "body": "forty thieves"}],
        attachments=lambda table: table.declare_fts_index(
            name="docs_fts", columns=["body"]
        ),
    )
    app = _make_app(managed_conn, "test_fts_index_on_integer_primary_key", declared)
    app.update_blocking()

    with managed_conn.readonly() as conn:
        rowids = conn.execute(
            "SELECT rowid FROM docs_fts WHERE docs_fts MATCH 'thieves'"
        ).fetchall()
    assert rowids == [(40,)]
    assert _match(managed_conn, "dwarfs", fts="docs_fts", table="docs", key="id") == [7]


def test_fts_index_on_composite_primary_key(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    managed_conn, _ = sqlite_db
    declared = _Declared(
        primary_key=["session", "seq"],
        rows=[
            _event("a", "first message", session="s1", seq=1),
            _event("b", "second message", session="s1", seq=2),
            _event("c", "first message", session="s2", seq=1),
        ],
        attachments=_body_fts,
    )
    app = _make_app(managed_conn, "test_fts_index_on_composite_primary_key", declared)
    app.update_blocking()
    assert _match(managed_conn, "first") == ["a", "c"]

    declared.rows[2] = _event("c", "third message", session="s2", seq=1)
    del declared.rows[0]
    app.update_blocking()
    assert _match(managed_conn, "first") == []
    assert _match(managed_conn, "message") == ["b", "c"]
    _assert_fts_in_sync(managed_conn)


def test_fts_index_definition_change_rebuilds_from_existing_rows(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    """A change of columns, tokenizer or prefix lengths rebuilds the index."""
    managed_conn, _ = sqlite_db
    declared = _Declared(
        rows=[
            _event("a", "runners were running", title="Marathon"),
            _event("b", "nothing here", title="Sprint"),
        ],
        attachments=_body_fts,
    )
    app = _make_app(
        managed_conn,
        "test_fts_index_definition_change_rebuilds_from_existing_rows",
        declared,
    )
    app.update_blocking()
    assert _match(managed_conn, "run") == []
    assert _match(managed_conn, "marathon") == []

    # Tokenizer: the porter stemmer makes "run" match "running".
    declared.attachments = lambda table: table.declare_fts_index(
        name="events_fts", columns=["body"], tokenize="porter unicode61"
    )
    app.update_blocking()
    assert _match(managed_conn, "run") == ["a"]
    assert "tokenize='porter unicode61'" in _object_sql(managed_conn, "events_fts")

    # Columns: the title becomes searchable, by column too.
    declared.attachments = lambda table: table.declare_fts_index(
        name="events_fts", columns=["title", "body"], tokenize="porter unicode61"
    )
    app.update_blocking()
    assert _match(managed_conn, "marathon") == ["a"]
    assert _match(managed_conn, "title:sprint") == ["b"]
    assert _match(managed_conn, "body:sprint") == []
    assert _match(managed_conn, "run") == ["a"]

    # Prefix lengths.
    declared.attachments = lambda table: table.declare_fts_index(
        name="events_fts",
        columns=["title", "body"],
        tokenize="porter unicode61",
        prefix=[2, 3],
    )
    app.update_blocking()
    assert "prefix='2 3'" in _object_sql(managed_conn, "events_fts")
    assert _match(managed_conn, "mar*") == ["a"]

    # Rows written after the rebuilds are indexed too.
    declared.rows.append(_event("c", "she runs", title="Relay"))
    app.update_blocking()
    assert _match(managed_conn, "run") == ["a", "c"]
    _assert_fts_in_sync(managed_conn)


def test_fts_index_tokenizers(sqlite_db: tuple[sqlite.ManagedConnection, Path]) -> None:
    """Tokenizer options reach FTS5: `tokenchars` and the trigram tokenizer."""
    managed_conn, _ = sqlite_db

    def declare(table: _Table) -> None:
        table.declare_fts_index(
            name="events_words",
            columns=["body"],
            tokenize="unicode61 remove_diacritics 2 tokenchars '-_'",
        )
        table.declare_fts_index(
            name="events_trigrams", columns=["body"], tokenize="trigram"
        )

    declared = _Declared(
        rows=[
            _event("a", "call read_session on the co-pilot"),
            _event("b", "read the session notes"),
        ],
        attachments=declare,
    )
    app = _make_app(managed_conn, "test_fts_index_tokenizers", declared)
    app.update_blocking()

    # With `_` and `-` as token characters, an identifier is one token.
    assert _match(managed_conn, "read_session", fts="events_words") == ["a"]
    assert _match(managed_conn, '"co-pilot"', fts="events_words") == ["a"]
    assert _match(managed_conn, "session", fts="events_words") == ["b"]
    # The trigram tokenizer matches substrings.
    assert _match(managed_conn, "d_sess", fts="events_trigrams") == ["a"]
    assert _match(managed_conn, "sess", fts="events_trigrams") == ["a", "b"]


def test_fts_index_is_dropped_when_no_longer_declared(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    managed_conn, _ = sqlite_db
    declared = _Declared(rows=[_event("a", "some text")], attachments=_body_fts)
    app = _make_app(
        managed_conn, "test_fts_index_is_dropped_when_no_longer_declared", declared
    )
    app.update_blocking()
    assert "events_fts" in _schema_objects(managed_conn)

    declared.attachments = _no_attachments
    declared.rows.append(_event("b", "more text"))
    app.update_blocking()

    # The FTS5 table, its shadow tables and its triggers are gone; the table
    # and its rows are not, and it still takes writes.
    assert _schema_objects(managed_conn) == {"events": "table"}
    with managed_conn.readonly() as conn:
        assert conn.execute("SELECT count(*) FROM events").fetchone() == (2,)


def test_dropping_the_table_drops_its_fts_index(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    managed_conn, _ = sqlite_db
    declared = _Declared(rows=[_event("a", "some text")], attachments=_body_fts)
    app = _make_app(
        managed_conn, "test_dropping_the_table_drops_its_fts_index", declared
    )
    app.update_blocking()
    assert "events_fts" in _schema_objects(managed_conn)

    declared.table_declared = False
    app.update_blocking()
    assert _schema_objects(managed_conn) == {}


def test_app_drop_drops_the_fts_index(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    managed_conn, _ = sqlite_db
    declared = _Declared(rows=[_event("a", "some text")], attachments=_body_fts)
    app = _make_app(managed_conn, "test_app_drop_drops_the_fts_index", declared)
    app.update_blocking()

    app.drop_blocking()
    assert _schema_objects(managed_conn) == {}


def test_table_rebuild_rebuilds_its_fts_index(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    """A primary key change drops and recreates the table; the index follows."""
    managed_conn, _ = sqlite_db
    declared = _Declared(
        rows=[_event("a", "old text", seq=1), _event("b", "old words", seq=2)],
        attachments=_body_fts,
    )
    app = _make_app(managed_conn, "test_table_rebuild_rebuilds_its_fts_index", declared)
    app.update_blocking()
    assert _match(managed_conn, "old") == ["a", "b"]

    declared.primary_key = ["seq"]
    declared.columns["seq"] = sqlite.ColumnDef(type="INTEGER", nullable=False)
    declared.rows = [_event("c", "new text", seq=3)]
    app.update_blocking()

    assert _match(managed_conn, "old") == []
    assert _match(managed_conn, "new") == ["c"]
    _assert_fts_in_sync(managed_conn)

    # The rebuilt index follows later changes.
    declared.rows.append(_event("d", "newer text", seq=4))
    app.update_blocking()
    assert _match(managed_conn, "text") == ["c", "d"]


def test_table_rebuild_drops_an_fts_index_no_longer_declared(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    managed_conn, _ = sqlite_db
    declared = _Declared(rows=[_event("a", "text", seq=1)], attachments=_body_fts)
    app = _make_app(
        managed_conn,
        "test_table_rebuild_drops_an_fts_index_no_longer_declared",
        declared,
    )
    app.update_blocking()

    declared.primary_key = ["seq"]
    declared.attachments = _no_attachments
    app.update_blocking()
    assert _schema_objects(managed_conn) == {"events": "table"}


def test_fts_index_is_kept_when_nothing_about_it_changed(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    """A full reprocess, or a change of another column, does not rebuild the index."""
    managed_conn, _ = sqlite_db
    declared = _Declared(
        rows=[_event("a", "kept text", title="t")], attachments=_body_fts
    )
    app = _make_app(
        managed_conn, "test_fts_index_is_kept_when_nothing_about_it_changed", declared
    )
    app.update_blocking()
    built_at = _root_page(managed_conn, "events_fts_data")
    schema_version = _schema_version(managed_conn)

    app.update_blocking(full_reprocess=True)
    assert _schema_version(managed_conn) == schema_version
    assert _match(managed_conn, "kept") == ["a"]

    # Dropping a column the index does not cover rewrites every row, and the
    # index stays as it is.
    del declared.columns["title"]
    declared.rows = [{k: v for k, v in declared.rows[0].items() if k != "title"}]
    app.update_blocking()
    with managed_conn.readonly() as conn:
        columns = [row[1] for row in conn.execute('PRAGMA table_info("events")')]
    assert "title" not in columns
    assert _root_page(managed_conn, "events_fts_data") == built_at
    assert _match(managed_conn, "kept") == ["a"]
    _assert_fts_in_sync(managed_conn)


def test_fts_index_is_rebuilt_when_missing_on_full_reprocess(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    managed_conn, _ = sqlite_db
    declared = _Declared(rows=[_event("a", "lost text")], attachments=_body_fts)
    app = _make_app(
        managed_conn,
        "test_fts_index_is_rebuilt_when_missing_on_full_reprocess",
        declared,
    )
    app.update_blocking()

    # Dropped behind CocoIndex's back, with one of its triggers left behind.
    with managed_conn.transaction() as conn:
        conn.execute("DROP TRIGGER events_fts__sync_delete")
        conn.execute("DROP TRIGGER events_fts__sync_update")
        conn.execute("DROP TRIGGER events_fts__sync_insert")
        conn.execute("DROP TABLE events_fts")

    app.update_blocking(full_reprocess=True)
    assert _match(managed_conn, "lost") == ["a"]
    declared.rows.append(_event("b", "found text"))
    app.update_blocking()
    assert _match(managed_conn, "text") == ["a", "b"]


_READER_SCRIPT = """
import json, pathlib, sqlite3, sys
# `as_uri()` gives the form SQLite documents for every platform (file:///C:/...).
conn = sqlite3.connect(pathlib.Path(sys.argv[1]).as_uri() + "?mode=ro", uri=True)
rows = conn.execute(
    '''
    SELECT e.key, e.session, snippet(events_fts, 0, '[', ']', '...', 5), bm25(events_fts)
    FROM events_fts
    JOIN events AS e ON e.rowid = events_fts.rowid
    WHERE events_fts MATCH ? AND e.session = ?
    ORDER BY bm25(events_fts)
    LIMIT 20
    ''',
    (sys.argv[2], sys.argv[3]),
).fetchall()
try:
    conn.execute("DELETE FROM events")
    writable = True
except sqlite3.OperationalError:
    writable = False
print(json.dumps({"rows": rows, "writable": writable}))
"""


def test_fts_index_is_queried_by_a_read_only_process(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    """Another process reads the index with plain `sqlite3`, read-only, while this one writes."""
    managed_conn, db_path = sqlite_db
    with managed_conn.readonly() as conn:
        assert conn.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)

    def read(query: str, session: str) -> Any:
        # `-I`: the child needs the standard library only.
        out = subprocess.run(
            [sys.executable, "-I", "-c", _READER_SCRIPT, str(db_path), query, session],
            check=True,
            capture_output=True,
            text=True,
            timeout=60,
        )
        return json.loads(out.stdout)

    declared = _Declared(
        rows=[
            _event("a", "the parser fails on nested brackets in the input"),
            _event("b", "parser parser parser", session="s2"),
            _event("c", "an unrelated note"),
            _event("d", "fix the parser"),
        ],
        attachments=_body_fts,
    )
    app = _make_app(
        managed_conn, "test_fts_index_is_queried_by_a_read_only_process", declared
    )
    app.update_blocking()

    result = read("parser", "s1")
    assert result["writable"] is False
    # Ranked by bm25 (the shorter text first), filtered by a column of the table.
    assert [row[0] for row in result["rows"]] == ["d", "a"]
    assert result["rows"][0][2] == "fix the [parser]"
    assert result["rows"][1][2] == "the [parser] fails on nested..."
    assert all(row[3] < 0 for row in result["rows"])

    # The reader sees what the writer commits next.
    declared.rows[3] = _event("d", "fix the lexer")
    declared.rows.append(_event("e", "parser rewrite"))
    app.update_blocking()
    assert sorted(row[0] for row in read("parser", "s1")["rows"]) == ["a", "e"]


def test_fts_index_declaration_errors(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    managed_conn, _ = sqlite_db
    declared = _Declared(rows=[_event("a", "text")])
    app = _make_app(managed_conn, "test_fts_index_declaration_errors", declared)

    def expect(
        error: type[Exception], match: str, declare: Callable[[_Table], None]
    ) -> None:
        declared.attachments = declare
        with pytest.raises(error, match=match):
            app.update_blocking()

    expect(
        ValueError,
        "Column 'text' not found in table schema",
        lambda t: t.declare_fts_index(name="events_fts", columns=["text"]),
    )
    expect(
        TypeError,
        "columns must be a sequence of column names",
        lambda t: t.declare_fts_index(name="events_fts", columns="body"),
    )
    expect(
        ValueError,
        "columns must name at least one column",
        lambda t: t.declare_fts_index(name="events_fts", columns=[]),
    )
    expect(
        ValueError,
        "Invalid FTS index name",
        lambda t: t.declare_fts_index(name='events"fts', columns=["body"]),
    )
    expect(
        ValueError,
        "prefix must hold positive integers",
        lambda t: t.declare_fts_index(name="events_fts", columns=["body"], prefix=[0]),
    )
    expect(
        ValueError,
        "is the name of the table it indexes",
        lambda t: t.declare_fts_index(name="Events", columns=["body"]),
    )
    expect(
        RuntimeError,
        "Failed to create FTS index 'events_fts' on SQLite table 'events'",
        lambda t: t.declare_fts_index(
            name="events_fts", columns=["body"], tokenize="no_such_tokenizer"
        ),
    )
    # None of the failed runs left anything behind, and the table is intact.
    assert _schema_objects(managed_conn) == {"events": "table"}


def test_fts_index_follows_null_values(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    """A column that goes from NULL to text and back is indexed and removed from the index."""
    managed_conn, _ = sqlite_db
    declared = _Declared(
        rows=[_event("a", "body text", title=None)],
        attachments=lambda table: table.declare_fts_index(
            name="events_fts", columns=["title", "body"]
        ),
    )
    app = _make_app(managed_conn, "test_fts_index_follows_null_values", declared)
    app.update_blocking()
    assert _match(managed_conn, "title:heading") == []

    declared.rows[0] = _event("a", "body text", title="a heading")
    app.update_blocking()
    assert _match(managed_conn, "title:heading") == ["a"]
    _assert_fts_in_sync(managed_conn)

    declared.rows[0] = _event("a", "body text", title=None)
    app.update_blocking()
    assert _match(managed_conn, "title:heading") == []
    assert _match(managed_conn, "body:text") == ["a"]
    _assert_fts_in_sync(managed_conn)


@pytest.mark.parametrize(
    ("first", "then"), [("chunks", "docs"), ("docs", "chunks")], ids=["up", "down"]
)
def test_fts_index_moves_to_another_table(
    sqlite_db: tuple[sqlite.ManagedConnection, Path], first: str, then: str
) -> None:
    """A name declared on one table, then on another, ends as the index of the other."""
    managed_conn, _ = sqlite_db
    indexed_table = first

    async def main() -> None:
        for table_name in ("chunks", "docs"):
            table = await sqlite.mount_table_target(
                SQLITE_DB,
                table_name,
                sqlite.TableSchema(_event_columns(), primary_key=["key"]),
            )
            table.declare_row(row=_event(table_name, f"text of {table_name}"))
            if table_name == indexed_table:
                table.declare_fts_index(name="search", columns=["body"])

    app = _app_of(managed_conn, f"test_fts_index_moves_to_another_table_{first}", main)
    app.update_blocking()
    assert _match(managed_conn, "text", fts="search", table=first) == [first]

    indexed_table = then
    app.update_blocking()
    assert _match(managed_conn, "text", fts="search", table=then) == [then]
    assert "content='" + then + "'" in _object_sql(managed_conn, "search")
    _assert_fts_in_sync(managed_conn, "search")
    # The table it left takes writes: none of the index's triggers stayed on it.
    with managed_conn.transaction() as conn:
        conn.execute(f'UPDATE "{first}" SET body = ?', ("changed",))
    _assert_fts_in_sync(managed_conn, "search")


def test_fts_index_does_not_replace_an_fts_table_with_its_own_text(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    """An FTS5 table that is not an index over another table holds data: it is refused."""
    managed_conn, _ = sqlite_db
    with managed_conn.transaction() as conn:
        conn.execute("CREATE VIRTUAL TABLE notes_fts USING fts5(body)")
        conn.execute("INSERT INTO notes_fts (body) VALUES ('keep me')")

    declared = _Declared(
        rows=[_event("a", "text")],
        attachments=lambda t: t.declare_fts_index(name="notes_fts", columns=["body"]),
    )
    app = _make_app(
        managed_conn,
        "test_fts_index_does_not_replace_an_fts_table_with_its_own_text",
        declared,
    )
    with pytest.raises(RuntimeError, match="Failed to create FTS index 'notes_fts'"):
        app.update_blocking()
    with managed_conn.readonly() as conn:
        assert conn.execute("SELECT body FROM notes_fts").fetchall() == [("keep me",)]

    # No longer declared: it is still not this table's index, and stays.
    declared.attachments = _no_attachments
    app.update_blocking()
    with managed_conn.readonly() as conn:
        assert conn.execute("SELECT body FROM notes_fts").fetchall() == [("keep me",)]


def test_fts_index_replaces_a_hand_made_index_over_the_table(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    """An external-content FTS5 table of that name holds no text of its own: the declared index replaces it."""
    managed_conn, _ = sqlite_db
    declared = _Declared(rows=[_event("a", "some text")])
    app = _make_app(
        managed_conn,
        "test_fts_index_replaces_a_hand_made_index_over_the_table",
        declared,
    )
    app.update_blocking()
    with managed_conn.transaction() as conn:
        # Never built, and nothing keeps it in sync.
        conn.execute("CREATE VIRTUAL TABLE events_fts USING fts5(body, content=events)")
    assert _match(managed_conn, "text") == []

    declared.attachments = _body_fts
    declared.rows.append(_event("b", "more text"))
    app.update_blocking()
    assert _match(managed_conn, "text") == ["a", "b"]
    _assert_fts_in_sync(managed_conn)


def test_fts_index_does_not_replace_another_table(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    """An index named as an existing table that is not an FTS5 table is refused."""
    managed_conn, _ = sqlite_db
    with managed_conn.transaction() as conn:
        # Its definition reads `content = 'events'`, as an index over the
        # table would, and it is still not one.
        conn.execute(
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT, "
            "content TEXT CHECK (content = 'events'))"
        )
        conn.execute("INSERT INTO notes (body) VALUES ('keep me')")

    declared = _Declared(
        rows=[_event("a", "text")],
        attachments=lambda t: t.declare_fts_index(name="notes", columns=["body"]),
    )
    app = _make_app(
        managed_conn, "test_fts_index_does_not_replace_another_table", declared
    )
    with pytest.raises(
        RuntimeError,
        match="Failed to create FTS index 'notes' on SQLite table 'events': "
        'table "?notes"? already exists',
    ):
        app.update_blocking()
    with managed_conn.readonly() as conn:
        assert conn.execute("SELECT body FROM notes").fetchall() == [("keep me",)]


try:
    import sqlite_vec  # type: ignore[import-not-found]  # noqa: F401

    _HAS_SQLITE_VEC = True
except ImportError:
    _HAS_SQLITE_VEC = False


@pytest.mark.skipif(not _HAS_SQLITE_VEC, reason="sqlite-vec is not installed")
def test_indexes_are_refused_on_a_vec0_table(tmp_path: Path) -> None:
    managed_conn = sqlite.connect(tmp_path / "vec.db", load_vec=True)
    try:
        attachments: list[Callable[[_Table], None]] = []

        async def main() -> None:
            table = await sqlite.mount_table_target(
                SQLITE_DB,
                "vectors",
                sqlite.TableSchema(
                    {
                        "id": sqlite.ColumnDef(type="INTEGER", nullable=False),
                        "embedding": sqlite.ColumnDef(type="float[2]"),
                        "body": sqlite.ColumnDef(type="TEXT"),
                    },
                    primary_key=["id"],
                ),
                virtual_table_def=sqlite.Vec0TableDef(),
            )
            for declare in attachments:
                declare(table)

        app = _app_of(managed_conn, "test_indexes_are_refused_on_a_vec0_table", main)

        attachments[:] = [
            lambda t: t.declare_fts_index(name="vectors_fts", columns=["body"])
        ]
        with pytest.raises(
            ValueError, match="is a virtual table, which does not support FTS indexes"
        ):
            app.update_blocking()

        attachments[:] = [lambda t: t.declare_index(columns=["body"])]
        with pytest.raises(
            ValueError, match="is a virtual table, which does not support indexes"
        ):
            app.update_blocking()
    finally:
        managed_conn.close()


# =============================================================================
# Secondary indexes
# =============================================================================


def test_secondary_and_unique_indexes(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    managed_conn, _ = sqlite_db

    def declare(table: _Table) -> None:
        table.declare_index(columns=["session"])
        table.declare_index(name="position", columns=["session", "seq"], unique=True)

    declared = _Declared(
        rows=[_event("a", "x", session="s1", seq=1), _event("b", "y", seq=2)],
        attachments=declare,
    )
    app = _make_app(managed_conn, "test_secondary_and_unique_indexes", declared)
    app.update_blocking()

    assert _index_columns(managed_conn) == {
        "events__index__session": (False, ["session"]),
        "events__index__position": (True, ["session", "seq"]),
    }
    # SQLite uses the index for a lookup by its leading column.
    with managed_conn.readonly() as conn:
        plan = " ".join(
            str(row[3])
            for row in conn.execute(
                "EXPLAIN QUERY PLAN SELECT body FROM events WHERE session = 's1'"
            )
        )
    assert "USING INDEX events__index__" in plan

    # The unique index rejects a second row with the same values.
    declared.rows.append(_event("c", "z", session="s1", seq=1))
    with pytest.raises(Exception, match="UNIQUE constraint failed"):
        app.update_blocking()
    declared.rows.pop()

    # A definition change rebuilds the index: no longer unique, other columns.
    def redeclare(table: _Table) -> None:
        table.declare_index(columns=["session"])
        table.declare_index(name="position", columns=["seq", "session"])

    declared.attachments = redeclare
    app.update_blocking()
    assert _index_columns(managed_conn) == {
        "events__index__session": (False, ["session"]),
        "events__index__position": (False, ["seq", "session"]),
    }
    declared.rows.append(_event("c", "z", session="s1", seq=1))
    app.update_blocking()
    with managed_conn.readonly() as conn:
        assert conn.execute("SELECT count(*) FROM events").fetchone() == (3,)

    # An index no longer declared is dropped.
    declared.attachments = lambda table: table.declare_index(columns=["session"])
    app.update_blocking()
    assert _index_columns(managed_conn) == {
        "events__index__session": (False, ["session"])
    }

    declared.attachments = _no_attachments
    app.update_blocking()
    assert _index_columns(managed_conn) == {}


def test_unique_index_over_rows_that_break_it_fails(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    managed_conn, _ = sqlite_db
    declared = _Declared(rows=[_event("a", "x", seq=1), _event("b", "y", seq=1)])
    app = _make_app(
        managed_conn, "test_unique_index_over_rows_that_break_it_fails", declared
    )
    app.update_blocking()

    declared.attachments = lambda table: table.declare_index(
        columns=["seq"], unique=True
    )
    with pytest.raises(
        RuntimeError, match="Failed to create index 'seq' on SQLite table 'events'"
    ):
        app.update_blocking()
    assert _index_columns(managed_conn) == {}

    # Once the rows agree with it, the next run builds it.
    declared.rows[1] = _event("b", "y", seq=2)
    app.update_blocking()
    assert _index_columns(managed_conn) == {"events__index__seq": (True, ["seq"])}


def test_index_is_kept_on_full_reprocess_and_rebuilt_when_missing(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    managed_conn, _ = sqlite_db
    declared = _Declared(
        rows=[_event("a", "x")],
        attachments=lambda table: table.declare_index(columns=["session"]),
    )
    app = _make_app(
        managed_conn,
        "test_index_is_kept_on_full_reprocess_and_rebuilt_when_missing",
        declared,
    )
    app.update_blocking()
    schema_version = _schema_version(managed_conn)

    # The index is as declared: the run changes nothing in the schema.
    app.update_blocking(full_reprocess=True)
    assert _schema_version(managed_conn) == schema_version

    with managed_conn.transaction() as conn:
        conn.execute("DROP INDEX events__index__session")
    app.update_blocking(full_reprocess=True)
    assert _index_columns(managed_conn) == {
        "events__index__session": (False, ["session"])
    }


def test_index_declaration_errors(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    managed_conn, _ = sqlite_db
    declared = _Declared()
    app = _make_app(managed_conn, "test_index_declaration_errors", declared)

    declared.attachments = lambda t: t.declare_index(columns=["nope"])
    with pytest.raises(ValueError, match="Column 'nope' not found in table schema"):
        app.update_blocking()

    declared.attachments = lambda t: t.declare_index(columns=["seq", "seq"])
    with pytest.raises(ValueError, match="names a column more than once"):
        app.update_blocking()

    declared.attachments = lambda t: t.declare_index(name="a b", columns=["seq"])
    with pytest.raises(ValueError, match="Invalid index name"):
        app.update_blocking()


def test_removing_a_column_with_its_indexes(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    """A column is dropped in the run that stops declaring it and the indexes on it."""
    managed_conn, _ = sqlite_db

    def declare(table: _Table) -> None:
        table.declare_index(columns=["session"])
        table.declare_index(name="position", columns=["session", "seq"])
        table.declare_index(columns=["seq"])
        table.declare_fts_index(name="events_fts", columns=["title", "body"])
        table.declare_fts_index(name="events_body_fts", columns=["body"])

    declared = _Declared(
        rows=[_event("a", "some text", title="a title")], attachments=declare
    )
    app = _make_app(managed_conn, "test_removing_a_column_with_its_indexes", declared)
    app.update_blocking()

    # `session` is NOT NULL: were it left behind, every later row write would fail.
    def redeclare(table: _Table) -> None:
        table.declare_index(columns=["seq"])
        table.declare_fts_index(name="events_fts", columns=["body"])
        table.declare_fts_index(name="events_body_fts", columns=["body"])

    del declared.columns["session"]
    del declared.columns["title"]
    declared.attachments = redeclare
    declared.rows = [
        {"key": "a", "seq": 0, "body": "some text"},
        {"key": "b", "seq": 1, "body": "more text"},
    ]
    app.update_blocking()

    with managed_conn.readonly() as conn:
        columns = [row[1] for row in conn.execute('PRAGMA table_info("events")')]
    assert columns == ["key", "seq", "body"]
    assert _index_columns(managed_conn) == {"events__index__seq": (False, ["seq"])}
    assert _match(managed_conn, "text") == ["a", "b"]
    assert _match(managed_conn, "title") == []
    assert _match(managed_conn, "text", fts="events_body_fts") == ["a", "b"]
    _assert_fts_in_sync(managed_conn)
    _assert_fts_in_sync(managed_conn, "events_body_fts")


def test_changing_a_column_type_rebuilds_the_indexes_on_it(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    """SQLite changes a column's type by dropping and adding it; the indexes on it come back."""
    managed_conn, _ = sqlite_db

    def declare(table: _Table) -> None:
        table.declare_index(columns=["title"])
        table.declare_fts_index(name="events_fts", columns=["title", "body"])

    declared = _Declared(
        rows=[_event("a", "some text", title="first")], attachments=declare
    )
    app = _make_app(
        managed_conn, "test_changing_a_column_type_rebuilds_the_indexes_on_it", declared
    )
    app.update_blocking()

    declared.columns["title"] = sqlite.ColumnDef(type="TEXT COLLATE NOCASE")
    declared.rows.append(_event("b", "more text", title="second"))
    app.update_blocking()

    assert "COLLATE NOCASE" in _object_sql(managed_conn, "events")
    assert _index_columns(managed_conn) == {"events__index__title": (False, ["title"])}
    assert _match(managed_conn, "title:first") == ["a"]
    assert _match(managed_conn, "title:second") == ["b"]
    assert _match(managed_conn, "text") == ["a", "b"]
    _assert_fts_in_sync(managed_conn)


# =============================================================================
# SQL command attachments
# =============================================================================


def test_sql_command_attachment_setup_and_teardown(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    managed_conn, _ = sqlite_db
    with managed_conn.transaction() as conn:
        conn.execute("CREATE TABLE command_log (what TEXT)")

    def log() -> list[str]:
        with managed_conn.readonly() as conn:
            return [
                row[0]
                for row in conn.execute("SELECT what FROM command_log ORDER BY rowid")
            ]

    def declare_v1(table: _Table) -> None:
        # Several statements, one of them with `;` inside a trigger body and
        # inside a string.
        table.declare_sql_command_attachment(
            name="recent",
            setup_sql="""
                CREATE VIEW IF NOT EXISTS recent_events AS
                    SELECT key, body FROM events WHERE seq >= 10;
                CREATE TRIGGER IF NOT EXISTS events_audit AFTER DELETE ON events BEGIN
                    INSERT INTO command_log VALUES ('deleted; ' || old.key);
                END;
                INSERT INTO command_log VALUES ('setup v1');
            """,
            teardown_sql="""
                DROP VIEW IF EXISTS recent_events;
                DROP TRIGGER IF EXISTS events_audit;
                INSERT INTO command_log VALUES ('teardown v1')
            """,
        )

    declared = _Declared(
        rows=[_event("a", "old", seq=1), _event("b", "new", seq=10)],
        attachments=declare_v1,
    )
    app = _make_app(
        managed_conn, "test_sql_command_attachment_setup_and_teardown", declared
    )
    app.update_blocking()
    assert log() == ["setup v1"]
    with managed_conn.readonly() as conn:
        assert conn.execute("SELECT key FROM recent_events").fetchall() == [("b",)]

    # Unchanged: nothing runs.
    app.update_blocking()
    assert log() == ["setup v1"]

    # The trigger the setup created is at work.
    del declared.rows[0]
    app.update_blocking()
    assert log() == ["setup v1", "deleted; a"]

    # Changed: the old teardown runs, then the new setup.
    def declare_v2(table: _Table) -> None:
        table.declare_sql_command_attachment(
            name="recent",
            setup_sql="INSERT INTO command_log VALUES ('setup v2')",
            teardown_sql="INSERT INTO command_log VALUES ('teardown v2')",
        )

    declared.attachments = declare_v2
    app.update_blocking()
    assert log() == ["setup v1", "deleted; a", "teardown v1", "setup v2"]
    assert "recent_events" not in _schema_objects(managed_conn)
    assert "events_audit" not in _schema_objects(managed_conn)

    # Removed: the teardown runs.
    declared.attachments = _no_attachments
    app.update_blocking()
    assert log()[-1] == "teardown v2"
    assert len(log()) == 5


def test_sql_command_setup_runs_again_for_a_rebuilt_table_and_a_full_reprocess(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    managed_conn, _ = sqlite_db
    with managed_conn.transaction() as conn:
        conn.execute("CREATE TABLE command_log (what TEXT)")

    def log() -> list[str]:
        with managed_conn.readonly() as conn:
            return [
                row[0]
                for row in conn.execute("SELECT what FROM command_log ORDER BY rowid")
            ]

    declared = _Declared(
        rows=[_event("a", "x", seq=1)],
        attachments=lambda table: table.declare_sql_command_attachment(
            name="seq_index",
            setup_sql="""
                CREATE INDEX IF NOT EXISTS events_by_seq ON events (seq);
                INSERT INTO command_log VALUES ('setup');
            """,
            teardown_sql="""
                DROP INDEX IF EXISTS events_by_seq;
                INSERT INTO command_log VALUES ('teardown');
            """,
        ),
    )
    app = _make_app(
        managed_conn,
        "test_sql_command_setup_runs_again_for_a_rebuilt_table_and_a_full_reprocess",
        declared,
    )
    app.update_blocking()
    assert log() == ["setup"]

    # The rebuilt table lost the index with the old one: the setup runs again,
    # and the teardown of what is already gone does not.
    declared.primary_key = ["seq"]
    app.update_blocking()
    assert log() == ["setup", "setup"]
    assert _schema_objects(managed_conn)["events_by_seq"] == "index"

    app.update_blocking(full_reprocess=True)
    assert log() == ["setup", "setup", "teardown", "setup"]
    assert _schema_objects(managed_conn)["events_by_seq"] == "index"

    # Removing a column: the teardown, then the setup.
    del declared.columns["title"]
    declared.rows = [{"key": "a", "session": "s1", "seq": 1, "body": "x"}]
    app.update_blocking()
    assert log() == ["setup", "setup", "teardown", "setup", "teardown", "setup"]


def test_attachments_of_a_user_managed_table(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    """A table CocoIndex did not create takes the same attachments, and outlives them."""
    managed_conn, _ = sqlite_db
    with managed_conn.transaction() as conn:
        conn.execute("CREATE TABLE notes (id TEXT PRIMARY KEY, body TEXT)")
        conn.execute("INSERT INTO notes VALUES ('mine', 'a note of my own')")

    attachments_declared = True
    table_declared = True

    async def main() -> None:
        if not table_declared:
            return
        table = await sqlite.mount_table_target(
            SQLITE_DB,
            "notes",
            sqlite.TableSchema(
                {
                    "id": sqlite.ColumnDef(type="TEXT", nullable=False),
                    "body": sqlite.ColumnDef(type="TEXT"),
                },
                primary_key=["id"],
            ),
            managed_by=target.ManagedBy.USER,
        )
        if attachments_declared:
            table.declare_index(columns=["body"])
            table.declare_fts_index(name="notes_fts", columns=["body"])
        table.declare_row(row={"id": "theirs", "body": "a note from the app"})

    app = _app_of(managed_conn, "test_attachments_of_a_user_managed_table", main)

    app.update_blocking()
    # The row that was there before is indexed with the app's.
    assert _match(managed_conn, "note", fts="notes_fts", table="notes", key="id") == [
        "mine",
        "theirs",
    ]
    assert _index_columns(managed_conn, "notes") == {
        "notes__index__body": (False, ["body"])
    }

    attachments_declared = False
    app.update_blocking()
    assert _schema_objects(managed_conn) == {"notes": "table"}

    # No longer declared with the table: the attachments stay with it.
    attachments_declared = True
    app.update_blocking()
    table_declared = False
    app.update_blocking()
    objects = _schema_objects(managed_conn)
    assert objects["notes"] == "table"
    assert objects["notes_fts"] == "table"
    assert objects["notes__index__body"] == "index"


def test_sql_command_attachment_without_teardown(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    managed_conn, _ = sqlite_db
    declared = _Declared(
        attachments=lambda table: table.declare_sql_command_attachment(
            name="by_title",
            setup_sql="CREATE INDEX IF NOT EXISTS events_title_len "
            "ON events (length(title)) WHERE title IS NOT NULL",
        )
    )
    app = _make_app(
        managed_conn, "test_sql_command_attachment_without_teardown", declared
    )
    app.update_blocking()
    assert _schema_objects(managed_conn)["events_title_len"] == "index"

    # Removing it runs nothing: what the setup made stays.
    declared.attachments = _no_attachments
    app.update_blocking()
    assert _schema_objects(managed_conn)["events_title_len"] == "index"


def test_failing_sql_command_changes_nothing(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    """The statements of a setup run in one transaction."""
    managed_conn, _ = sqlite_db
    declared = _Declared(
        attachments=lambda table: table.declare_sql_command_attachment(
            name="broken",
            setup_sql="CREATE VIEW half_done AS SELECT 1; SELECT * FROM no_such_table",
        )
    )
    app = _make_app(managed_conn, "test_failing_sql_command_changes_nothing", declared)
    with pytest.raises(
        RuntimeError,
        match="SQL command attachment 'broken' on SQLite table 'events' failed: "
        "no such table: no_such_table",
    ):
        app.update_blocking()
    assert "half_done" not in _schema_objects(managed_conn)


def test_renamed_attachments_keep_what_they_stand_for(
    sqlite_db: tuple[sqlite.ManagedConnection, Path],
) -> None:
    """A removed attachment is applied before a declared one that stands for the same object."""
    managed_conn, _ = sqlite_db
    view_sql = {
        "setup_sql": "CREATE VIEW IF NOT EXISTS event_keys AS SELECT key FROM events",
        "teardown_sql": "DROP VIEW IF EXISTS event_keys",
    }

    def declare(table: _Table) -> None:
        table.declare_sql_command_attachment(name="keys", **view_sql)
        table.declare_index(name="Seq", columns=["seq"])
        table.declare_fts_index(name="Events_fts", columns=["body"])

    # The same objects, under other names: a new name for the SQL command, and
    # names that SQLite takes for the same as before, as it ignores case.
    def redeclare(table: _Table) -> None:
        table.declare_sql_command_attachment(name="event_keys_view", **view_sql)
        table.declare_index(name="seq", columns=["seq"])
        table.declare_fts_index(name="events_fts", columns=["body"])

    declared = _Declared(rows=[_event("a", "some text")], attachments=declare)
    app = _make_app(
        managed_conn, "test_renamed_attachments_keep_what_they_stand_for", declared
    )
    app.update_blocking()

    declared.attachments = redeclare
    app.update_blocking()
    objects = _schema_objects(managed_conn)
    assert objects["event_keys"] == "view"
    assert objects["events__index__seq"] == "index"
    assert objects["events_fts"] == "table"
    assert _match(managed_conn, "text") == ["a"]
    declared.rows.append(_event("b", "more text"))
    app.update_blocking()
    assert _match(managed_conn, "text") == ["a", "b"]
