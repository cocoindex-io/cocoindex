"""Doris connector tests that need no live Doris cluster.

They stub the connector's SQL execution (`_execute_ddl_sync`) and Stream Load,
and check the SQL it sends.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import datetime
import json
import uuid
from collections.abc import AsyncIterator
from typing import Any

import msgspec
import numpy as np
import pytest

import cocoindex as coco

from tests import common

try:
    import pymysql  # type: ignore[import-untyped]  # noqa: F401
    import aiohttp  # type: ignore[import-untyped]  # noqa: F401

    DEPS_AVAILABLE = True
except ImportError:
    DEPS_AVAILABLE = False

pytestmark = pytest.mark.skipif(
    not DEPS_AVAILABLE, reason="pymysql/aiohttp not installed"
)

if DEPS_AVAILABLE:
    from cocoindex._internal import serde
    from cocoindex.connectors import doris
    from cocoindex.connectors.doris import _target as doris_target


def _config() -> "doris.DorisConnectionConfig":
    return doris.DorisConnectionConfig(fe_host="doris-test-host", database="testdb")


@pytest.fixture
def sql_log(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Every SQL statement the connector runs, in order; none reaches a server."""
    log: list[str] = []

    def fake_execute(config: "doris.DorisConnectionConfig", sql: str) -> None:
        log.append(sql)

    async def fake_stream_load(*args: Any, **kwargs: Any) -> dict[str, Any]:
        return {}

    monkeypatch.setattr(doris_target, "_execute_ddl_sync", fake_execute)
    monkeypatch.setattr(doris_target, "_stream_load", fake_stream_load)
    return log


# ============================================================
# Delete SQL escaping
# ============================================================


def test_delete_escapes_backslash_and_quote(sql_log: list[str]) -> None:
    """Doris string literals follow MySQL rules: `\\` is an escape character.
    Escaping only `'` made `C:\\temp\\a` match nothing, and a key ending in
    `\\` escaped the closing quote."""
    keys = ["C:\\temp\\a", "ends\\", "it's", "\\'"]
    asyncio.run(
        doris_target._execute_delete(_config(), "t1", ["id"], [{"id": k} for k in keys])
    )
    assert sql_log == [
        "DELETE FROM `testdb`.`t1` WHERE "
        "(`id` = 'C:\\\\temp\\\\a') OR (`id` = 'ends\\\\') OR "
        "(`id` = 'it\\'s') OR (`id` = '\\\\\\'')"
    ]


# ============================================================
# Row values
# ============================================================


@dataclasses.dataclass
class _Requests:
    """What the connector sends: SQL statements, and Stream Load rows."""

    sql: list[str] = dataclasses.field(default_factory=list)
    rows: list[dict[str, Any]] = dataclasses.field(default_factory=list)

    def take(self) -> tuple[list[str], list[dict[str, Any]]]:
        taken = (list(self.sql), list(self.rows))
        self.sql.clear()
        self.rows.clear()
        return taken


@pytest.fixture
def sent(monkeypatch: pytest.MonkeyPatch) -> _Requests:
    """Records the SQL and the rows of each Stream Load body; the body must be
    valid JSON, which has no `NaN`. Nothing reaches a server."""
    log = _Requests()

    def reject_constant(name: str) -> None:
        raise ValueError(f"{name} is not valid JSON")

    class FakeResponse:
        status = 200

        async def text(self) -> str:
            return json.dumps({"Status": "Success"})

    class FakeSession:
        def __init__(self, **kwargs: Any) -> None:
            pass

        @contextlib.asynccontextmanager
        async def put(
            self, url: str, *, data: str, **kwargs: Any
        ) -> AsyncIterator[FakeResponse]:
            log.rows.extend(json.loads(data, parse_constant=reject_constant))
            yield FakeResponse()

        async def close(self) -> None:
            pass

    monkeypatch.setattr(
        doris_target, "_execute_ddl_sync", lambda config, sql: log.sql.append(sql)
    )
    monkeypatch.setattr(aiohttp, "ClientSession", FakeSession)
    return log


_ROWS_DB_KEY: "coco.ContextKey[doris.ManagedConnection]" = coco.ContextKey(
    "test_doris_offline_rows_db"
)


def _rows_app(
    env: Any, schema: "doris.TableSchema[Any]", rows: list[Any]
) -> coco.App[[], None]:
    env.context_provider.provide(_ROWS_DB_KEY, doris.connect(_config()))

    @coco.fn
    async def main() -> None:
        table = await doris.mount_table_target(_ROWS_DB_KEY, "docs", schema)
        for row in rows:
            table.declare_row(row=row)

    return coco.App(coco.AppConfig(name="test_doris_offline", environment=env), main)


@dataclasses.dataclass
class _BlobRow:
    id: bytes
    body: bytes
    score: float | None


def test_upsert_converts_bytes_and_nan(
    sent: _Requests, request: pytest.FixtureRequest
) -> None:
    """`bytes` are written as UTF-8 text and `NaN` as NULL, and an upsert
    deletes the old row by the same key text as a delete does."""
    env = common.create_test_env(__file__, suffix=request.node.name)
    schema = asyncio.run(doris.TableSchema.from_class(_BlobRow, primary_key=["id"]))
    rows = [
        _BlobRow(id=b"it's", body="caf\u00e9".encode(), score=float("nan")),
        _BlobRow(id=b"plain", body=b"\xff", score=0.5),
    ]
    app = _rows_app(env, schema, rows)

    app.update_blocking()
    sql, loaded = sent.take()
    assert sorted(loaded, key=lambda r: r["id"]) == [
        {"id": "it's", "body": "caf\u00e9", "score": None},
        {"id": "plain", "body": "\ufffd", "score": 0.5},
    ]
    deletes = "\n".join(s for s in sql if s.startswith("DELETE"))
    assert "(`id` = 'it\\'s')" in deletes
    assert "(`id` = 'plain')" in deletes

    # Nothing changed: nothing is written.
    app.update_blocking()
    assert sent.take() == ([], [])

    del rows[0]
    app.update_blocking()
    assert sent.take() == (
        ["DELETE FROM `testdb`.`docs` WHERE (`id` = 'it\\'s')"],
        [],
    )


def test_upsert_converts_values_of_columns_without_encoder(
    sent: _Requests, request: pytest.FixtureRequest
) -> None:
    """A hand-written `ColumnDef` has no encoder, so its values reach the row
    handler as declared."""
    env = common.create_test_env(__file__, suffix=request.node.name)
    schema: doris.TableSchema[Any] = doris.TableSchema(
        columns={
            "id": doris.ColumnDef(type="VARCHAR(36)", nullable=False),
            "day": doris.ColumnDef(type="DATE"),
            "score": doris.ColumnDef(type="FLOAT"),
            "scores": doris.ColumnDef(type="ARRAY<FLOAT>"),
            "note": doris.ColumnDef(type="TEXT"),
        },
        primary_key=["id"],
    )
    key = uuid.UUID("12345678-1234-5678-1234-567812345678")
    row = {
        "id": key,
        "day": datetime.date(2026, 1, 2),
        "score": np.float32("nan"),
        "scores": np.array([0.5, np.nan], dtype=np.float32),
        "note": None,
    }
    _rows_app(env, schema, [row]).update_blocking()

    sql, loaded = sent.take()
    assert loaded == [
        {
            "id": str(key),
            "day": "2026-01-02",
            "score": None,
            "scores": [0.5, None],
            "note": None,
        }
    ]
    assert sql[-1] == f"DELETE FROM `testdb`.`docs` WHERE (`id` = '{key}')"


# ============================================================
# Index tracking
# ============================================================


@dataclasses.dataclass
class _IndexSpec:
    index_type: str = "HNSW"
    metric_type: str = "l2_distance"
    max_degree: int | None = None
    ef_construction: int | None = None
    nlist: int | None = None
    parser: str | None = "unicode"
    dimension: int = 4


def _index_app(env: Any, spec: _IndexSpec) -> coco.App[[], None]:
    db_key = coco.ContextKey[doris.ManagedConnection]("test_doris_offline_db")
    env.context_provider.provide(db_key, doris.connect(_config()))

    @coco.fn
    async def main() -> None:
        schema = doris.TableSchema(
            columns={
                "id": doris.ColumnDef(type="VARCHAR(64)", nullable=False),
                "text": doris.ColumnDef(type="TEXT"),
                "embedding": doris.ColumnDef(
                    type="ARRAY<FLOAT>",
                    nullable=False,
                    is_vector=True,
                    vector_dimension=spec.dimension,
                ),
            },
            primary_key=["id"],
        )
        await doris.mount_table_target(
            db_key,
            "docs",
            schema,
            vector_indexes=[
                doris.VectorIndexDef(
                    field_name="embedding",
                    index_type=spec.index_type,
                    metric_type=spec.metric_type,
                    max_degree=spec.max_degree,
                    ef_construction=spec.ef_construction,
                    nlist=spec.nlist,
                )
            ],
            inverted_indexes=[
                doris.InvertedIndexDef(field_name="text", parser=spec.parser)
            ],
        )

    return coco.App(coco.AppConfig(name="test_doris_offline", environment=env), main)


def _strip_index_params(
    record: Any,
) -> Any:
    """The tracking record as the connector wrote it before index parameters
    were tracked: only the indexed field names."""
    return msgspec.structs.replace(
        record,
        main=msgspec.structs.replace(
            record.main, vector_index_params=None, inverted_index_parsers=None
        ),
    )


def test_index_param_changes_rebuild_the_table_but_upgrade_does_not(
    sql_log: list[str], request: pytest.FixtureRequest
) -> None:
    """Index parameters are tracked: changing one rebuilds the table, as
    changing an indexed field does. A record from before they were tracked
    takes them from the desired spec, so the upgrade alone rebuilds nothing."""
    env = common.create_test_env(__file__, suffix=request.node.name)
    spec = _IndexSpec()
    app = _index_app(env, spec)

    # Run 1, before index parameters were tracked.
    record_from_spec = doris_target._table_composite_tracking_record_from_spec
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(
            doris_target,
            "_table_composite_tracking_record_from_spec",
            lambda s: _strip_index_params(record_from_spec(s)),
        )
        app.update_blocking()
    assert [sql.split("(")[0].strip() for sql in sql_log] == [
        "CREATE TABLE IF NOT EXISTS `testdb`.`docs`"
    ]

    # Run 2, after the upgrade, nothing changed: the table is kept.
    sql_log.clear()
    app.update_blocking()
    assert sql_log == []

    # Spelling an index type or metric in another case builds the same index.
    spec.index_type, spec.metric_type = "hnsw", "L2_DISTANCE"
    app.update_blocking()
    assert sql_log == []

    # Each real index change drops and rebuilds the table with it.
    changes: list[tuple[str, Any, str]] = [
        ("metric_type", "cosine_distance", '"metric_type" = "cosine_distance"'),
        ("index_type", "IVF", '"index_type" = "ivf"'),
        ("nlist", 128, '"nlist" = "128"'),
        ("max_degree", 32, '"max_degree" = "32"'),
        ("ef_construction", 64, '"ef_construction" = "64"'),
        ("dimension", 8, '"dim" = "8"'),
        ("parser", "english", '"parser" = "english"'),
    ]
    for field, value, expected_ddl in changes:
        setattr(spec, field, value)
        sql_log.clear()
        app.update_blocking()
        assert len(sql_log) == 2, field
        assert sql_log[0] == "DROP TABLE IF EXISTS `testdb`.`docs`", field
        assert expected_ddl in sql_log[1], field


def test_old_tracking_record_decodes_with_no_index_params() -> None:
    """A record written before index parameters were tracked has three fields;
    it must still decode, with the new trailing fields None."""

    class OldRecord(msgspec.Struct, frozen=True, array_like=True):
        primary_key_columns: tuple[doris_target._PkColumnInfo, ...]
        vector_indexes: tuple[str, ...] | None = None
        inverted_indexes: tuple[str, ...] | None = None

    old = OldRecord(
        primary_key_columns=(doris_target._PkColumnInfo(name="id", type="TEXT"),),
        vector_indexes=("embedding",),
        inverted_indexes=("text",),
    )
    decoded = msgspec.msgpack.Decoder(
        type=doris_target._TablePrimaryTrackingRecord,
        ext_hook=serde._ext_hook,
        dec_hook=serde._dec_hook,
    ).decode(serde._msgspec_encoder.encode(old))
    assert decoded == doris_target._TablePrimaryTrackingRecord(
        primary_key_columns=old.primary_key_columns,
        vector_indexes=("embedding",),
        inverted_indexes=("text",),
    )
    assert decoded.vector_index_params is None
    assert decoded.inverted_index_parsers is None
