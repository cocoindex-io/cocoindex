"""
SQLite target for CocoIndex.

This module provides a two-level target state system for SQLite:
1. Table level: Creates/drops tables in the database
2. Row level: Upserts/deletes rows within tables

A table also takes attachments, each a target state of its own: secondary
indexes, FTS5 full-text indexes and SQL commands.

Vector support is provided via the sqlite-vec extension.
"""

from __future__ import annotations

import asyncio

import datetime
import decimal
import json
import logging
import re
import sqlite3
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from contextlib import contextmanager
from collections.abc import Set
from typing import (
    Any,
    Callable,
    Collection,
    Generic,
    Iterator,
    Literal,
    NamedTuple,
    Protocol,
    Sequence,
)

from typing_extensions import TypeVar
import numpy as np

import cocoindex as coco
from cocoindex.connectorkits import _container, statediff, target
from cocoindex.connectorkits.fingerprint import fingerprint_object
from cocoindex._internal.rwlock import RWLock
import msgspec

from cocoindex._internal.context_keys import ContextKey, ContextProvider
from cocoindex._internal.datatype import (
    AnyType,
    MappingType,
    SequenceType,
    RecordType,
    TypeChecker,
    UnionType,
    analyze_type_info,
    is_record_type,
)
from cocoindex.resources import schema as res_schema

# Type aliases
_RowKey = tuple[Any, ...]  # Primary key values as tuple
_ROW_KEY_CHECKER = TypeChecker(tuple[Any, ...])
_RowValue = dict[str, Any]  # Column name -> value
_RowFingerprint = bytes
ValueEncoder = Callable[[Any], Any]


_VEC_EXTENSION = "sqlite-vec"

_logger = logging.getLogger(__name__)


@dataclass
class ManagedConnection:
    """
    A SQLite connection with thread-safe access and extension tracking.

    The connection uses autocommit mode (isolation_level=None). Use `transaction()`
    for write operations that need atomic commits, or `readonly()` for read-only
    operations that don't need transaction management.

    Read operations can proceed concurrently, while write operations have exclusive
    access. A fair (FIFO) read-write lock ensures neither readers nor writers starve.
    """

    _conn: sqlite3.Connection
    _rwlock: RWLock = field(default_factory=RWLock)
    _loaded_extensions: set[str] = field(default_factory=set)

    @property
    def loaded_extensions(self) -> Set[str]:
        """Return the set of loaded extensions (read-only view)."""
        return self._loaded_extensions

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """
        Acquire write lock and execute within a transaction (BEGIN...COMMIT/ROLLBACK).

        Use for write operations that should be atomic. Only one transaction can
        be active at a time, and it blocks all read operations.
        """
        with self._rwlock.write():
            self._conn.execute("BEGIN")
            try:
                yield self._conn
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    @contextmanager
    def readonly(self) -> Iterator[sqlite3.Connection]:
        """
        Acquire read lock for read-only operations.

        Multiple read operations can proceed concurrently. No transaction is
        started since the connection uses autocommit mode.
        """
        with self._rwlock.read():
            yield self._conn

    def close(self) -> None:
        """Close the underlying connection."""
        self._conn.close()


class Vec0TableDef(msgspec.Struct, frozen=True):
    """
    Configuration for vec0 virtual tables (sqlite-vec).

    Vec0 virtual tables provide optimized vector similarity search with SIMD acceleration.
    Use this for KNN queries on larger datasets. For small datasets or simple vector storage,
    regular tables with float[N] columns are sufficient.

    Attributes:
        partition_key_columns: Column names to use as partition keys for sharding the index.
        auxiliary_columns: Column names to mark as auxiliary (+prefix in vec0 DDL).
            Auxiliary columns store additional data but cannot be used in KNN WHERE filters.
    """

    partition_key_columns: list[str] = []
    auxiliary_columns: list[str] = []

    @property
    def module_name(self) -> str:
        """Return the SQLite virtual table module name."""
        return "vec0"


# SQLite has a limit of 999 variables per query (SQLITE_MAX_VARIABLE_NUMBER)
_BIND_LIMIT: int = 999


_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validate_identifier(name: str, kind: str = "identifier") -> None:
    """Reject identifiers outside the unquoted-identifier allow-list.

    SQLite identifiers are quoted with double quotes when interpolated, but
    quoting alone does not prevent injection if the input itself contains a
    double-quote character. Mirroring the Doris connector's approach
    (CVE-2026-28438), we error out immediately on anything that isn't a plain
    unquoted identifier.
    """
    if not isinstance(name, str) or not _IDENTIFIER_RE.match(name):
        raise ValueError(f"Invalid {kind}: {name!r}")


def _qualified_table_name(table_name: str) -> str:
    """Return a properly quoted table name."""
    # SQLite uses double quotes for identifiers
    return f'"{table_name}"'


class SqliteType(NamedTuple):
    """
    Annotation to specify a SQLite column type.

    Use with `typing.Annotated` to override the default type mapping:

    ```python
    from typing import Annotated
    from dataclasses import dataclass
    from cocoindex.connectors.sqlite import SqliteType

    @dataclass
    class MyRow:
        # Use INTEGER instead of default
        id: Annotated[int, SqliteType("INTEGER")]
        # Use REAL instead of default
        value: Annotated[float, SqliteType("REAL")]
    ```
    """

    sqlite_type: str
    encoder: ValueEncoder | None = None


class _TypeMapping(NamedTuple):
    """Mapping from Python type to SQLite type with optional encoder."""

    sqlite_type: str
    encoder: ValueEncoder | None = None


# Global mapping for leaf types
# SQLite has limited types: NULL, INTEGER, REAL, TEXT, BLOB
# We map Python types to the closest SQLite affinity
_LEAF_TYPE_MAPPINGS: dict[type, _TypeMapping] = {
    # Boolean (SQLite stores as INTEGER 0/1)
    bool: _TypeMapping("INTEGER"),
    # Numeric types
    int: _TypeMapping("INTEGER"),
    float: _TypeMapping("REAL"),
    decimal.Decimal: _TypeMapping("TEXT", str),
    # String types
    str: _TypeMapping("TEXT"),
    bytes: _TypeMapping("BLOB"),
    # UUID (stored as TEXT)
    uuid.UUID: _TypeMapping("TEXT", str),
    # Date/time types (stored as TEXT in ISO format)
    datetime.date: _TypeMapping("TEXT", lambda v: v.isoformat()),
    datetime.time: _TypeMapping("TEXT", lambda v: v.isoformat()),
    datetime.datetime: _TypeMapping("TEXT", lambda v: v.isoformat()),
    datetime.timedelta: _TypeMapping("REAL", lambda v: v.total_seconds()),
}

# Default mapping for complex types that need JSON encoding
_JSON_MAPPING = _TypeMapping("TEXT", lambda v: json.dumps(v, default=str))


async def _get_type_mapping(
    python_type: Any, *, vector_schema: res_schema.VectorSchema | None = None
) -> _TypeMapping:
    """
    Get the SQLite type mapping for a Python type.

    SQLite has dynamic typing with type affinities:
    - INTEGER: for int, bool
    - REAL: for float
    - TEXT: for str, datetime, uuid, json
    - BLOB: for bytes, vectors (via sqlite-vec)

    Use `SqliteType` annotation with `typing.Annotated` to override the default.
    """
    type_info = analyze_type_info(python_type)

    # Check for SqliteType annotation override
    for annotation in type_info.annotations:
        if isinstance(annotation, SqliteType):
            return _TypeMapping(annotation.sqlite_type, annotation.encoder)

    base_type = type_info.base_type

    # Check direct leaf type mappings
    if base_type in _LEAF_TYPE_MAPPINGS:
        return _LEAF_TYPE_MAPPINGS[base_type]

    # NumPy ndarray: serialize to sqlite-vec compatible format
    if base_type is np.ndarray:
        if vector_schema is None:
            raise ValueError("VectorSchemaProvider is required for NumPy ndarray type.")

        if vector_schema.size <= 0:
            raise ValueError(f"Invalid vector dimension: {vector_schema.size}")

        # sqlite-vec uses float[N] type (e.g., float[384])
        import sqlite_vec  # type: ignore

        return _TypeMapping(
            f"float[{vector_schema.size}]", sqlite_vec.serialize_float32
        )

    elif vector_schema is not None:
        raise ValueError(
            f"VectorSchemaProvider is only supported for NumPy ndarray type. Got type: {python_type}"
        )

    # Complex types that need JSON encoding
    if isinstance(
        type_info.variant, (SequenceType, MappingType, RecordType, UnionType, AnyType)
    ):
        return _JSON_MAPPING

    # Default fallback
    return _JSON_MAPPING


class ColumnDef(NamedTuple):
    """Definition of a table column."""

    type: str  # SQLite type (e.g., "TEXT", "INTEGER", "REAL", "BLOB")
    nullable: bool = True
    encoder: ValueEncoder | None = (
        None  # Optional encoder to convert value before sending to SQLite
    )
    is_vector: bool = False  # Whether this column stores vector data


# Type variable for row type
RowT = TypeVar("RowT", default=dict[str, Any])


@dataclass(slots=True)
class TableSchema(Generic[RowT]):
    """Schema definition for a SQLite table."""

    columns: dict[str, ColumnDef]  # column name -> definition
    primary_key: list[str]  # Column names that form the primary key
    row_type: type[RowT] | None  # The row type, if provided

    def __init__(
        self,
        columns: dict[str, ColumnDef],
        primary_key: list[str],
        *,
        row_type: type[RowT] | None = None,
    ) -> None:
        """
        Create a TableSchema from pre-resolved column definitions.

        For constructing from a record type, use the async classmethod
        ``from_class`` instead.

        Args:
            columns: A dict mapping column names to ColumnDef.
            primary_key: List of column names that form the primary key.
            row_type: Optional original record type.
        """
        self.columns = columns
        self.primary_key = primary_key
        self.row_type = row_type

        # Validate primary key columns exist
        for pk in self.primary_key:
            if pk not in self.columns:
                raise ValueError(
                    f"Primary key column '{pk}' not found in columns: {list(self.columns.keys())}"
                )

    @classmethod
    async def from_class(
        cls,
        record_type: type[RowT],
        primary_key: list[str],
        *,
        column_overrides: dict[str, SqliteType | res_schema.VectorSchemaProvider]
        | None = None,
    ) -> "TableSchema[RowT]":
        """
        Create a TableSchema from a record type (dataclass, NamedTuple, or Pydantic model).

        Python types are automatically mapped to SQLite types.

        Args:
            record_type: A record type (dataclass, NamedTuple, or Pydantic model).
            primary_key: List of column names that form the primary key.
            column_overrides: Optional dict mapping column names to SqliteType or
                              VectorSchemaProvider to override the default type mapping.
        """
        if not is_record_type(record_type):
            raise TypeError(
                f"record_type must be a record type (dataclass, NamedTuple, Pydantic model), "
                f"got {type(record_type)}"
            )
        columns = await cls._columns_from_record_type(record_type, column_overrides)
        return cls(columns, primary_key, row_type=record_type)

    @staticmethod
    async def _columns_from_record_type(
        record_type: type,
        column_overrides: dict[str, SqliteType | res_schema.VectorSchemaProvider]
        | None,
    ) -> dict[str, ColumnDef]:
        """Convert a record type to a dict of column name -> ColumnDef."""
        record_info = RecordType(record_type)
        columns: dict[str, ColumnDef] = {}

        for rec_field in record_info.fields:
            override = (
                column_overrides.get(rec_field.name) if column_overrides else None
            )
            type_info = analyze_type_info(rec_field.type_hint)

            all_annotations = []
            if override is not None:
                all_annotations.append(override)
            all_annotations.extend(type_info.annotations)

            # Extract SqliteType and VectorSchema from annotations
            sqlite_type_annotation = next(
                (t for t in all_annotations if isinstance(t, SqliteType)), None
            )
            vector_schema = await anext(
                (
                    s
                    for annot in all_annotations
                    if (s := await res_schema.get_vector_schema(annot)) is not None
                ),
                None,
            )

            # Determine type mapping
            if sqlite_type_annotation is not None:
                type_mapping = _TypeMapping(
                    sqlite_type_annotation.sqlite_type, sqlite_type_annotation.encoder
                )
            else:
                type_mapping = await _get_type_mapping(
                    rec_field.type_hint, vector_schema=vector_schema
                )

            columns[rec_field.name] = ColumnDef(
                type=type_mapping.sqlite_type.strip(),
                nullable=type_info.nullable,
                encoder=type_mapping.encoder,
                is_vector=(vector_schema is not None),
            )

        return columns


class _RowAction(NamedTuple):
    """Action to perform on a row."""

    key: _RowKey
    value: _RowValue | None  # None means delete


# =============================================================================
# Attachments: secondary indexes, FTS5 indexes and SQL commands
# =============================================================================


def _quoted(name: str) -> str:
    """Quote a name read back from the database, which need not be a plain identifier."""
    return '"' + name.replace('"', '""') + '"'


def _stored_sql(conn: sqlite3.Connection, names: Collection[str]) -> dict[str, str]:
    """The `CREATE` statements SQLite stores for the schema objects named `names`."""
    placeholders = ", ".join("?" for _ in names)
    return {
        name: sql
        for name, sql in conn.execute(
            f"SELECT name, sql FROM sqlite_master WHERE name IN ({placeholders})",
            list(names),
        )
        if sql is not None
    }


_SpecT = TypeVar("_SpecT")
_AttachmentFingerprint = bytes


class _SpecOrDelete(Protocol):
    @property
    def spec(self) -> object | None: ...


_ActionT = TypeVar("_ActionT", bound=_SpecOrDelete)


def _deletes_first(actions: Sequence[_ActionT]) -> list[_ActionT]:
    """Order a batch of attachment actions so that the deletes apply first.

    A removed attachment and a declared one can stand for one object of the
    database: a renamed SQL command with the same SQL, names that differ in
    case only. Applied after the declared one, the delete would remove what it
    just made.
    """
    return sorted(actions, key=lambda action: action.spec is not None)


@dataclass(frozen=True, slots=True)
class _AttachmentAction(Generic[_SpecT]):
    """Action on an attachment that is fully described by its name and spec."""

    name: str
    spec: _SpecT | None  # None means delete


class _SpecAttachmentHandler(
    coco.TargetHandler[_SpecT, _AttachmentFingerprint], Generic[_SpecT]
):
    """Base handler for an attachment that is built from its spec and dropped by name.

    The tracking record is the fingerprint of the spec. Subclasses apply the
    actions; an action with a spec must leave the attachment in place whether
    or not it existed before, since it is also issued for an attachment that
    may be missing.
    """

    _managed_conn: ManagedConnection
    _table_name: str
    _is_virtual_table: bool
    _sink: coco.TargetActionSink[_AttachmentAction[_SpecT]]

    # What the attachment is, for error messages: "index", "FTS index".
    _kind: str

    def __init__(
        self, managed_conn: ManagedConnection, table_name: str, is_virtual_table: bool
    ) -> None:
        self._managed_conn = managed_conn
        self._table_name = table_name
        self._is_virtual_table = is_virtual_table
        self._sink = coco.TargetActionSink[_AttachmentAction[_SpecT]].from_fn(
            self._apply_actions
        )

    def _apply_actions(
        self,
        context_provider: ContextProvider,
        actions: Sequence[_AttachmentAction[_SpecT]],
    ) -> None:
        raise NotImplementedError

    def _check(self, name: str) -> None:
        """Raise if the attachment cannot be declared under `name` on this table."""
        if self._is_virtual_table:
            raise ValueError(
                f"SQLite table {self._table_name!r} is a virtual table, which "
                f"does not support {self._kind}es."
            )

    def reconcile(
        self,
        key: coco.StableKey,
        desired_state: _SpecT | coco.NonExistenceType,
        prev_possible_records: Collection[_AttachmentFingerprint],
        prev_may_be_missing: bool,
        /,
    ) -> (
        coco.TargetReconcileOutput[_AttachmentAction[_SpecT], _AttachmentFingerprint]
        | None
    ):
        assert isinstance(key, str)
        if coco.is_non_existence(desired_state):
            if not prev_possible_records and not prev_may_be_missing:
                return None
            return coco.TargetReconcileOutput(
                action=_AttachmentAction(name=key, spec=None),
                sink=self._sink,
                tracking_record=coco.NON_EXISTENCE,
            )

        self._check(key)
        target_fp = fingerprint_object(desired_state)
        if not prev_may_be_missing and all(
            prev == target_fp for prev in prev_possible_records
        ):
            return None
        return coco.TargetReconcileOutput(
            action=_AttachmentAction(name=key, spec=desired_state),
            sink=self._sink,
            tracking_record=target_fp,
        )


# --- Secondary index attachment ---


class _IndexSpec(msgspec.Struct, frozen=True, array_like=True):
    columns: tuple[str, ...]
    unique: bool


def _index_name(table_name: str, name: str) -> str:
    """The SQLite name of the index declared as `name` on `table_name`.

    SQLite keeps index names in one namespace with table names, across the
    whole database, so the table name is part of it.
    """
    return f"{table_name}__index__{name}"


class _IndexHandler(_SpecAttachmentHandler[_IndexSpec]):
    """Handler for secondary index attachment states."""

    _kind = "index"

    def _apply_actions(
        self,
        context_provider: ContextProvider,
        actions: Sequence[_AttachmentAction[_IndexSpec]],
    ) -> None:
        table_name = _qualified_table_name(self._table_name)
        with self._managed_conn.transaction() as conn:
            for action in _deletes_first(actions):
                index_name = _index_name(self._table_name, action.name)
                if action.spec is None:
                    conn.execute(f'DROP INDEX IF EXISTS "{index_name}"')
                    continue
                unique = "UNIQUE " if action.spec.unique else ""
                col_list = ", ".join(f'"{c}"' for c in action.spec.columns)
                sql = (
                    f'CREATE {unique}INDEX "{index_name}" ON {table_name} ({col_list})'
                )
                if _stored_sql(conn, [index_name]).get(index_name) == sql:
                    continue  # Already in place: the action was for one that may be missing.
                conn.execute(f'DROP INDEX IF EXISTS "{index_name}"')
                try:
                    conn.execute(sql)
                except sqlite3.Error as e:
                    raise RuntimeError(
                        f"Failed to create index {action.name!r} on SQLite table "
                        f"{self._table_name!r}: {e}"
                    ) from e


# --- FTS5 index attachment ---


class _FtsIndexSpec(msgspec.Struct, frozen=True, array_like=True):
    columns: tuple[str, ...]
    tokenize: str
    prefix: tuple[int, ...]


# Suffixes of the triggers on the indexed table that keep an FTS5 index in
# sync with it, appended to the name of the FTS5 table.
_FTS_INSERT_TRIGGER_SUFFIX = "__sync_insert"
_FTS_DELETE_TRIGGER_SUFFIX = "__sync_delete"
_FTS_UPDATE_TRIGGER_SUFFIX = "__sync_update"
_FTS_TRIGGER_SUFFIXES = (
    _FTS_INSERT_TRIGGER_SUFFIX,
    _FTS_DELETE_TRIGGER_SUFFIX,
    _FTS_UPDATE_TRIGGER_SUFFIX,
)

# The `content` option of an FTS5 table, in the `CREATE VIRTUAL TABLE` statement
# SQLite stores: the table an external-content index reads its text from.
_FTS5_CONTENT_OPTION_RE = re.compile(
    r"""\bcontent\s*=\s*(?:'((?:[^']|'')*)'|"((?:[^"]|"")*)"|(\w+))""", re.IGNORECASE
)
_FTS5_TABLE_SQL_RE = re.compile(
    r"\s*CREATE\s+VIRTUAL\s+TABLE\s+.+?\s+USING\s+fts5\s*\(", re.IGNORECASE | re.DOTALL
)

# FTS5 collects the terms of a transaction in a hash table and writes a segment
# each time it fills up, 1 MiB by default. Building an index over a whole table
# is one transaction: with a larger hash table it writes fewer segments and
# merges less. On 300,000 rows of 1 KB each the build took 10 s instead of 24 s.
_FTS_BUILD_HASH_BYTES = 64 * 1024 * 1024
_FTS_DEFAULT_HASH_BYTES = 1024 * 1024


def _sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _fts_index_ddl(
    table_name: str, fts_name: str, spec: _FtsIndexSpec
) -> dict[str, str]:
    """The statements that create an FTS5 index and its triggers, by object name.

    The index is an external-content FTS5 table: it stores the terms only and
    reads the text from `table_name`, whose rowid is its rowid. The triggers
    apply each row change of `table_name` to the index in the same transaction.
    That holds for another writer of the table too, except one that replaces
    rows (`INSERT OR REPLACE`) without `PRAGMA recursive_triggers`: SQLite then
    deletes the replaced row without firing the delete trigger.
    """
    table = _qualified_table_name(table_name)
    fts = f'"{fts_name}"'
    cols = ", ".join(f'"{c}"' for c in spec.columns)
    options = [f"content={_sql_string(table_name)}"]
    options.append(f"tokenize={_sql_string(spec.tokenize)}")
    if spec.prefix:
        options.append(f"prefix={_sql_string(' '.join(map(str, spec.prefix)))}")

    new_values = ", ".join(f'new."{c}"' for c in spec.columns)
    old_values = ", ".join(f'old."{c}"' for c in spec.columns)
    add_new = f"INSERT INTO {fts}(rowid, {cols}) VALUES (new.rowid, {new_values});"
    # An external-content index removes a row's terms by being told the text
    # that was indexed, which the row no longer holds after the change.
    remove_old = (
        f"INSERT INTO {fts}({fts}, rowid, {cols}) "
        f"VALUES ('delete', old.rowid, {old_values});"
    )
    # An upsert that leaves the indexed columns as they were (it changed other
    # columns, or nothing) costs the index nothing.
    changed = " OR ".join(
        ["old.rowid IS NOT new.rowid"]
        + [f'old."{c}" IS NOT new."{c}"' for c in spec.columns]
    )
    return {
        fts_name: (
            f"CREATE VIRTUAL TABLE {fts} USING fts5({cols}, {', '.join(options)})"
        ),
        fts_name + _FTS_INSERT_TRIGGER_SUFFIX: (
            f'CREATE TRIGGER "{fts_name}{_FTS_INSERT_TRIGGER_SUFFIX}" '
            f"AFTER INSERT ON {table} BEGIN {add_new} END"
        ),
        fts_name + _FTS_DELETE_TRIGGER_SUFFIX: (
            f'CREATE TRIGGER "{fts_name}{_FTS_DELETE_TRIGGER_SUFFIX}" '
            f"AFTER DELETE ON {table} BEGIN {remove_old} END"
        ),
        fts_name + _FTS_UPDATE_TRIGGER_SUFFIX: (
            f'CREATE TRIGGER "{fts_name}{_FTS_UPDATE_TRIGGER_SUFFIX}" '
            f"AFTER UPDATE ON {table} WHEN {changed} "
            f"BEGIN {remove_old} {add_new} END"
        ),
    }


def _fts_content_table(conn: sqlite3.Connection, fts_name: str) -> str | None:
    """The table that the external-content FTS5 table `fts_name` indexes.

    None if `fts_name` is not such a table: it does not exist, is not an FTS5
    table, or is an FTS5 table that holds its own text (or none at all), which
    cannot be built again from another table.
    """
    row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ? COLLATE NOCASE",
        (fts_name,),
    ).fetchone()
    if row is None or not _FTS5_TABLE_SQL_RE.match(row[0] or ""):
        return None
    option = _FTS5_CONTENT_OPTION_RE.search(row[0])
    if option is None:
        return None
    single_quoted, double_quoted, bare = option.groups()
    if single_quoted is not None:
        content = single_quoted.replace("''", "'")
    elif double_quoted is not None:
        content = double_quoted.replace('""', '"')
    else:
        content = bare
    return content or None


def _drop_fts_index(
    conn: sqlite3.Connection, fts_name: str, *, over: str | None
) -> None:
    """Drop the FTS5 index named `fts_name` and its triggers, whichever exist.

    With `over`, only what belongs to an index over that table is dropped: the
    name may by now be the index of another table. With `over=None`, the index
    is dropped whichever table it is over, to make room for a new one.

    Only an external-content FTS5 table is ever dropped: any other table of
    that name holds data that is not in the indexed table.
    """

    def in_scope(table_name: str) -> bool:
        return over is None or table_name.lower() == over.lower()

    content_table = _fts_content_table(conn, fts_name)
    if content_table is not None and in_scope(content_table):
        conn.execute(f"DROP TABLE {_quoted(fts_name)}")
    trigger_names = [fts_name + suffix for suffix in _FTS_TRIGGER_SUFFIXES]
    triggers = conn.execute(
        "SELECT name, tbl_name FROM sqlite_master WHERE type = 'trigger' "
        "AND name COLLATE NOCASE IN (?, ?, ?)",
        trigger_names,
    ).fetchall()
    for trigger_name, trigger_table in triggers:
        if in_scope(trigger_table):
            conn.execute(f"DROP TRIGGER {_quoted(trigger_name)}")


def _fts_indexes_over(conn: sqlite3.Connection, table_name: str) -> list[str]:
    """Names of the FTS5 indexes this connector keeps over `table_name`.

    Found by their triggers on the table, which carry the name of the index.
    """
    trigger_names = [
        str(row[0])
        for row in conn.execute(
            "SELECT name FROM sqlite_master "
            "WHERE type = 'trigger' AND tbl_name = ? COLLATE NOCASE",
            (table_name,),
        )
    ]
    return [
        fts_name
        for name in trigger_names
        if name.endswith(_FTS_INSERT_TRIGGER_SUFFIX)
        and (
            _fts_content_table(
                conn, fts_name := name[: -len(_FTS_INSERT_TRIGGER_SUFFIX)]
            )
            or ""
        ).lower()
        == table_name.lower()
    ]


def _set_fts_hash_bytes(conn: sqlite3.Connection, fts_name: str, size: int) -> bool:
    """Set the size of an FTS5 index's hash table; False if SQLite turns it down.

    `hashsize` is not among the options the FTS5 documentation lists, so a
    SQLite without it is not an error: the build runs with the size it has.
    """
    fts = f'"{fts_name}"'
    try:
        conn.execute(f"INSERT INTO {fts}({fts}, rank) VALUES ('hashsize', ?)", (size,))
    except sqlite3.OperationalError:
        return False
    return True


def _build_fts_index(conn: sqlite3.Connection, fts_name: str) -> None:
    """Index the rows the table already holds, in one pass inside SQLite."""
    fts = f'"{fts_name}"'
    resized = _set_fts_hash_bytes(conn, fts_name, _FTS_BUILD_HASH_BYTES)
    conn.execute(f"INSERT INTO {fts}({fts}) VALUES ('rebuild')")
    if resized:
        # The size is stored with the index: later writers, which add a few
        # rows per transaction, get SQLite's default back.
        _set_fts_hash_bytes(conn, fts_name, _FTS_DEFAULT_HASH_BYTES)


class _FtsIndexHandler(_SpecAttachmentHandler[_FtsIndexSpec]):
    """Handler for FTS5 index attachment states."""

    _kind = "FTS index"

    def _check(self, name: str) -> None:
        super()._check(name)
        if name.lower() == self._table_name.lower():
            raise ValueError(
                f"SQLite FTS index name {name!r} is the name of the table it "
                "indexes. The index is a table of its own: give it another name."
            )

    def _apply_actions(
        self,
        context_provider: ContextProvider,
        actions: Sequence[_AttachmentAction[_FtsIndexSpec]],
    ) -> None:
        with self._managed_conn.transaction() as conn:
            for action in _deletes_first(actions):
                if action.spec is None:
                    _drop_fts_index(conn, action.name, over=self._table_name)
                    continue
                ddl = _fts_index_ddl(self._table_name, action.name, action.spec)
                if _stored_sql(conn, ddl.keys()) == ddl:
                    # Already in place, and its triggers have kept it in sync:
                    # the action was for an index that may be missing.
                    continue
                # Whatever index has the name goes, also one over another table:
                # the declaration may have moved here from that table.
                _drop_fts_index(conn, action.name, over=None)
                try:
                    for sql in ddl.values():
                        conn.execute(sql)
                    _build_fts_index(conn, action.name)
                except sqlite3.Error as e:
                    raise RuntimeError(
                        f"Failed to create FTS index {action.name!r} on SQLite "
                        f"table {self._table_name!r}: {e}"
                    ) from e


# --- SQL command attachment ---


class _SqlCommandSpec(msgspec.Struct, frozen=True, array_like=True):
    setup_sql: str
    teardown_sql: str | None


class _SqlCommandAction(NamedTuple):
    name: str
    spec: _SqlCommandSpec | None  # None means delete
    prev_teardown_sql: str | None


def _collect_teardown_sql(
    prev_possible_records: Collection[_SqlCommandSpec],
) -> str | None:
    """Extract the first non-None teardown_sql from previous states."""
    for prev in prev_possible_records:
        if prev.teardown_sql is not None:
            return prev.teardown_sql
    return None


def _split_sql_statements(sql: str) -> list[str]:
    """Split a SQL script into statements, which `sqlite3` executes one at a time.

    `Connection.executescript` would take the script whole, but it commits the
    open transaction first.
    """
    statements: list[str] = []
    start = 0
    search_from = 0
    while (end := sql.find(";", search_from)) != -1:
        search_from = end + 1
        # A `;` inside a string, a comment or a trigger body does not end one.
        if sqlite3.complete_statement(sql[start:search_from]):
            statements.append(sql[start:search_from])
            start = search_from
    if sql[start:].strip():
        statements.append(sql[start:])
    return statements


class _SqlCommandHandler(coco.TargetHandler[_SqlCommandSpec, _SqlCommandSpec]):
    """Handler for SQL command attachment states.

    The tracking record is the spec itself: the teardown SQL of a removed or
    changed attachment is only known from it.
    """

    _managed_conn: ManagedConnection
    _table_name: str
    _sink: coco.TargetActionSink[_SqlCommandAction]

    def __init__(self, managed_conn: ManagedConnection, table_name: str) -> None:
        self._managed_conn = managed_conn
        self._table_name = table_name
        self._sink = coco.TargetActionSink[_SqlCommandAction].from_fn(
            self._apply_actions
        )

    def _apply_actions(
        self, context_provider: ContextProvider, actions: Sequence[_SqlCommandAction]
    ) -> None:
        with self._managed_conn.transaction() as conn:
            for action in _deletes_first(actions):
                # The teardown of the previous state, then the setup of the new one.
                scripts = [action.prev_teardown_sql]
                if action.spec is not None:
                    scripts.append(action.spec.setup_sql)
                for script in scripts:
                    for statement in _split_sql_statements(script or ""):
                        try:
                            conn.execute(statement)
                        except sqlite3.Error as e:
                            raise RuntimeError(
                                f"SQL command attachment {action.name!r} on SQLite "
                                f"table {self._table_name!r} failed: {e}"
                            ) from e

    def reconcile(
        self,
        key: coco.StableKey,
        desired_state: _SqlCommandSpec | coco.NonExistenceType,
        prev_possible_records: Collection[_SqlCommandSpec],
        prev_may_be_missing: bool,
        /,
    ) -> coco.TargetReconcileOutput[_SqlCommandAction, _SqlCommandSpec] | None:
        assert isinstance(key, str)
        if coco.is_non_existence(desired_state):
            if not prev_possible_records and not prev_may_be_missing:
                return None
            return coco.TargetReconcileOutput(
                action=_SqlCommandAction(
                    name=key,
                    spec=None,
                    prev_teardown_sql=_collect_teardown_sql(prev_possible_records),
                ),
                sink=self._sink,
                tracking_record=coco.NON_EXISTENCE,
            )

        if not prev_may_be_missing and all(
            prev == desired_state for prev in prev_possible_records
        ):
            return None
        return coco.TargetReconcileOutput(
            action=_SqlCommandAction(
                name=key,
                spec=desired_state,
                prev_teardown_sql=_collect_teardown_sql(prev_possible_records),
            ),
            sink=self._sink,
            tracking_record=desired_state,
        )


class _RowHandler(coco.TargetHandler[_RowValue, _RowFingerprint]):
    """Handler for row-level target states within a table."""

    tracks_value_fingerprint = True

    _managed_conn: ManagedConnection
    _table_name: str
    _table_schema: TableSchema[Any]
    _is_virtual_table: bool
    _sink: coco.TargetActionSink[_RowAction]

    def __init__(
        self,
        managed_conn: ManagedConnection,
        table_name: str,
        table_schema: TableSchema[Any],
        is_virtual_table: bool = False,
    ) -> None:
        self._managed_conn = managed_conn
        self._table_name = table_name
        self._table_schema = table_schema
        self._is_virtual_table = is_virtual_table
        self._sink = coco.TargetActionSink[_RowAction].from_fn(self._apply_actions)

    def _apply_actions(
        self, context_provider: ContextProvider, actions: Sequence[_RowAction]
    ) -> None:
        """Apply row actions (upserts and deletes) to the database."""

        if not actions:
            return

        upserts: list[_RowAction] = []
        deletes: list[_RowAction] = []

        for action in actions:
            if action.value is None:
                deletes.append(action)
            else:
                upserts.append(action)

        with self._managed_conn.transaction() as conn:
            # Process upserts
            if upserts:
                self._execute_upserts(conn, upserts)

            # Process deletes
            if deletes:
                self._execute_deletes(conn, deletes)

    def _execute_upserts(
        self, conn: sqlite3.Connection, upserts: list[_RowAction]
    ) -> None:
        """Execute upsert operations."""
        table_name = _qualified_table_name(self._table_name)
        columns = self._table_schema.columns
        pk_cols = self._table_schema.primary_key
        all_col_names = list(columns.keys())
        non_pk_cols = [c for c in all_col_names if c not in pk_cols]

        # Build column lists
        col_list = ", ".join(f'"{c}"' for c in all_col_names)

        num_parameters = len(all_col_names)
        if num_parameters == 0:
            return

        # Virtual tables (like vec0) don't support standard UPSERT syntax
        # Use DELETE + INSERT for each row
        if self._is_virtual_table:
            pk_list = ", ".join(f'"{c}"' for c in pk_cols)
            pk_placeholders = " AND ".join(f'"{c}" = ?' for c in pk_cols)
            delete_sql = f"DELETE FROM {table_name} WHERE {pk_placeholders}"

            placeholders = ", ".join("?" for _ in range(num_parameters))
            insert_sql = (
                f"INSERT INTO {table_name} ({col_list}) VALUES ({placeholders})"
            )

            for action in upserts:
                assert action.value is not None
                # Delete existing row if it exists
                pk_params = [action.value.get(pk_col) for pk_col in pk_cols]
                conn.execute(delete_sql, pk_params)
                # Insert new row
                row_params = [action.value.get(col_name) for col_name in all_col_names]
                conn.execute(insert_sql, row_params)
        else:
            # Build ON CONFLICT clause for regular tables
            insert_clause = "INSERT"
            pk_list = ", ".join(f'"{c}"' for c in pk_cols)
            if non_pk_cols:
                update_list = ", ".join(f'"{c}" = excluded."{c}"' for c in non_pk_cols)
                conflict_clause = f"ON CONFLICT ({pk_list}) DO UPDATE SET {update_list}"
            else:
                conflict_clause = f"ON CONFLICT ({pk_list}) DO NOTHING"

            # Batch multiple rows into one INSERT, respecting SQLite's bind parameter limit.
            chunk_size = max(1, _BIND_LIMIT // num_parameters)
            for upsert_chunk in (
                upserts[i : i + chunk_size] for i in range(0, len(upserts), chunk_size)
            ):
                placeholders = ", ".join("?" for _ in range(num_parameters))
                values_sql_parts: list[str] = []
                params: list[Any] = []
                for action in upsert_chunk:
                    assert action.value is not None
                    values_sql_parts.append(f"({placeholders})")
                    # Values are encoded by TableTarget before being stored as target state values.
                    params.extend(
                        action.value.get(col_name) for col_name in all_col_names
                    )

                values_sql = ", ".join(values_sql_parts)
                sql = f"{insert_clause} INTO {table_name} ({col_list}) VALUES {values_sql} {conflict_clause}"
                conn.execute(sql, params)

    def _execute_deletes(
        self, conn: sqlite3.Connection, deletes: list[_RowAction]
    ) -> None:
        """Execute delete operations."""
        table_name = _qualified_table_name(self._table_name)
        pk_cols = self._table_schema.primary_key

        # Build WHERE clause for primary key
        where_parts = [f'"{c}" = ?' for c in pk_cols]
        where_clause = " AND ".join(where_parts)
        sql = f"DELETE FROM {table_name} WHERE {where_clause}"

        for action in deletes:
            conn.execute(sql, list(action.key))

    def attachments(
        self,
    ) -> dict[str, _IndexHandler | _FtsIndexHandler | _SqlCommandHandler]:
        return {
            "index": _IndexHandler(
                self._managed_conn, self._table_name, self._is_virtual_table
            ),
            "fts_index": _FtsIndexHandler(
                self._managed_conn, self._table_name, self._is_virtual_table
            ),
            "sql_command_attachment": _SqlCommandHandler(
                self._managed_conn, self._table_name
            ),
        }

    def reconcile(
        self,
        key: coco.StableKey,
        desired_state: _RowValue | coco.NonExistenceType,
        prev_possible_records: Collection[_RowFingerprint],
        prev_may_be_missing: bool,
        /,
    ) -> coco.TargetReconcileOutput[_RowAction, _RowFingerprint] | None:
        key = _ROW_KEY_CHECKER.check(key)
        if coco.is_non_existence(desired_state):
            # Delete case - only if it might exist
            if not prev_possible_records and not prev_may_be_missing:
                return None
            return coco.TargetReconcileOutput(
                action=_RowAction(key=key, value=None),
                sink=self._sink,
                tracking_record=coco.NON_EXISTENCE,
            )

        # Upsert case
        target_fp = fingerprint_object(desired_state)
        if not prev_may_be_missing and all(
            prev == target_fp for prev in prev_possible_records
        ):
            # No change needed
            return None

        return coco.TargetReconcileOutput(
            action=_RowAction(key=key, value=desired_state),
            sink=self._sink,
            tracking_record=target_fp,
        )


class _TableKey(NamedTuple):
    """Key identifying a table: (database_key, table_name)."""

    db_key: str  # Stable key for the database
    table_name: str


_TABLE_KEY_CHECKER = TypeChecker(tuple[str, str])


@dataclass
class _TableSpec:
    """Specification for a SQLite table."""

    table_schema: TableSchema[Any]
    managed_by: target.ManagedBy = target.ManagedBy.SYSTEM
    virtual_table_def: Vec0TableDef | None = None
    # See `_container.ContainerSpec`. Required: every constructor says
    # whether the table was found missing.
    missing: bool = field(kw_only=True)


class _PkColumnInfo(msgspec.Struct, frozen=True, array_like=True):
    """Information for a single primary key column."""

    name: str
    type: str


class _TablePrimaryTrackingRecord(msgspec.Struct, frozen=True, array_like=True):
    """Primary tracking information for a table (PK columns + virtual table config)."""

    primary_key_columns: tuple[_PkColumnInfo, ...]
    virtual_table_def: Vec0TableDef | None = None


class _NonPkColumnTrackingRecord(msgspec.Struct, frozen=True, array_like=True):
    """Per-non-PK column tracking record used for incremental ALTER TABLE operations."""

    type: str
    nullable: bool


_COL_SUBKEY_PREFIX: str = "col:"


def _col_subkey(col_name: str) -> str:
    return f"{_COL_SUBKEY_PREFIX}{col_name}"


_TableSubTrackingRecord = _NonPkColumnTrackingRecord | None


def _table_composite_tracking_record_from_spec(
    spec: _TableSpec,
) -> statediff.CompositeTrackingRecord[
    _TablePrimaryTrackingRecord, str, _TableSubTrackingRecord
]:
    schema = spec.table_schema
    col_by_name = schema.columns
    pk_sig = _TablePrimaryTrackingRecord(
        primary_key_columns=tuple(
            _PkColumnInfo(name=pk, type=col_by_name[pk].type)
            for pk in schema.primary_key
        ),
        virtual_table_def=spec.virtual_table_def,
    )
    sub: dict[str, _TableSubTrackingRecord] = {
        _col_subkey(col_name): _NonPkColumnTrackingRecord(
            type=col_def.type, nullable=col_def.nullable
        )
        for col_name, col_def in schema.columns.items()
        if col_name not in schema.primary_key
    }
    return statediff.CompositeTrackingRecord(main=pk_sig, sub=sub)


_TableTrackingRecord = statediff.MutualTrackingRecord[
    statediff.CompositeTrackingRecord[
        _TablePrimaryTrackingRecord, str, _TableSubTrackingRecord
    ]
]


class _TableAction(NamedTuple):
    """Action to perform on a table."""

    key: _TableKey
    spec: _TableSpec | coco.NonExistenceType
    main_action: statediff.DiffAction | None
    column_actions: dict[str, statediff.DiffAction]


# =============================================================================
# Table DDL helper functions
# =============================================================================


def _drop_table(conn: sqlite3.Connection, table_name: str) -> None:
    """Drop a table if it exists, with the FTS5 indexes over it.

    SQLite drops a table's indexes and triggers with it. An FTS5 index is a
    table of its own, and the declarations under a dropped table are not
    reconciled one by one, so it is dropped here.
    """
    for fts_name in _fts_indexes_over(conn, table_name):
        _drop_fts_index(conn, fts_name, over=table_name)
    qualified_name = _qualified_table_name(table_name)
    conn.execute(f"DROP TABLE IF EXISTS {qualified_name}")


def _create_virtual_table(
    conn: sqlite3.Connection,
    table_name: str,
    schema: TableSchema[Any],
    virtual_table_def: Vec0TableDef,
    *,
    has_vec_extension: bool,
) -> None:
    """
    Create a virtual table.

    For vec0, the syntax is:
        CREATE VIRTUAL TABLE name USING vec0(
            id integer primary key,
            embedding float[384],
            year integer partition key,
            metadata text,
            +auxiliary_data text
        )
    """
    module_name = virtual_table_def.module_name

    # Validate extension is loaded
    if module_name == "vec0" and not has_vec_extension:
        raise RuntimeError(
            f"sqlite-vec extension required for {module_name} virtual tables"
        )

    qualified_name = _qualified_table_name(table_name)

    # Build column definitions for virtual table syntax
    col_defs = []
    partition_keys = set(virtual_table_def.partition_key_columns)
    auxiliary_cols = set(virtual_table_def.auxiliary_columns)

    for col_name, col_def in schema.columns.items():
        parts = []

        # Add + prefix for auxiliary columns
        if col_name in auxiliary_cols:
            parts.append(f"+{col_name}")
        else:
            parts.append(col_name)

        # Add type
        parts.append(col_def.type)

        # Add PRIMARY KEY marker
        if col_name in schema.primary_key:
            parts.append("primary key")

        # Add PARTITION KEY marker
        if col_name in partition_keys:
            parts.append("partition key")

        col_defs.append(" ".join(parts))

    columns_sql = ",\n    ".join(col_defs)
    sql = f"CREATE VIRTUAL TABLE {qualified_name} USING {module_name}(\n    {columns_sql}\n)"

    conn.execute(sql)


def _create_table(
    conn: sqlite3.Connection,
    table_name: str,
    schema: TableSchema[Any],
    *,
    if_not_exists: bool,
    has_vec_extension: bool,
) -> None:
    """Create a table."""
    # Check if vector columns are used but sqlite-vec is not loaded
    vector_cols = [name for name, col in schema.columns.items() if col.is_vector]
    if vector_cols and not has_vec_extension:
        raise RuntimeError(
            f"Table '{table_name}' has vector column(s) {vector_cols}, but sqlite-vec "
            "extension is not loaded. Use connect(..., load_vec=True) to enable it."
        )

    qualified_name = _qualified_table_name(table_name)

    # Build column definitions
    col_defs = []
    for col_name, col in schema.columns.items():
        nullable = (
            "" if col.nullable and col_name not in schema.primary_key else " NOT NULL"
        )
        col_defs.append(f'"{col_name}" {col.type}{nullable}')

    # Build primary key constraint
    pk_cols = ", ".join(f'"{c}"' for c in schema.primary_key)
    col_defs.append(f"PRIMARY KEY ({pk_cols})")

    columns_sql = ", ".join(col_defs)
    if_not_exists_sql = " IF NOT EXISTS" if if_not_exists else ""
    sql = f"CREATE TABLE{if_not_exists_sql} {qualified_name} ({columns_sql})"
    conn.execute(sql)


class _ColumnShape(NamedTuple):
    type: str  # Upper-cased: SQLite reports standard type names upper-cased.
    not_null: bool


def _column_shape(
    conn: sqlite3.Connection, table_name: str, col_name: str
) -> _ColumnShape | None:
    """Return the shape of a column, or None if it is absent."""
    qualified_name = _qualified_table_name(table_name)
    for row in conn.execute(f"PRAGMA table_info({qualified_name})"):
        if row[1] == col_name:
            return _ColumnShape(str(row[2]).upper(), bool(row[3]))
    return None


def _has_shape(actual: _ColumnShape, col: ColumnDef) -> bool:
    """Whether `actual` (from PRAGMA table_info) has `col`'s type and nullability.

    PRAGMA table_info reports only the type name: for a declared type that also
    carries COLLATE, DEFAULT, CHECK and so on, it reports the words before them.
    """
    declared = col.type.strip().upper()
    return actual.not_null == (not col.nullable) and (
        declared == actual.type or declared.startswith(actual.type + " ")
    )


def _drop_column_dependents(
    conn: sqlite3.Connection, table_name: str, col_name: str
) -> None:
    """Drop the declared indexes and FTS5 indexes that use a column about to be dropped.

    SQLite refuses to drop a column that an index or a trigger refers to.
    Dropping a column invalidates the table's attachments, so they are
    reconciled after it: one that is still declared is built again, on the
    column as it is then.
    """
    index_prefix = _index_name(table_name, "")
    index_names = [
        str(row[1])
        for row in conn.execute(
            f"PRAGMA index_list({_qualified_table_name(table_name)})"
        )
    ]
    for index_name in index_names:
        if index_name.startswith(index_prefix) and any(
            row[2] == col_name
            for row in conn.execute(f"PRAGMA index_info({_quoted(index_name)})")
        ):
            conn.execute(f"DROP INDEX {_quoted(index_name)}")
    for fts_name in _fts_indexes_over(conn, table_name):
        if any(
            row[1] == col_name
            for row in conn.execute(f"PRAGMA table_info({_quoted(fts_name)})")
        ):
            _drop_fts_index(conn, fts_name, over=table_name)


def _apply_column_actions(
    conn: sqlite3.Connection,
    table_name: str,
    schema: TableSchema[Any],
    column_actions: dict[str, statediff.DiffAction],
) -> None:
    """Apply column-level changes to the table.

    Note: SQLite has limited ALTER TABLE support. Adding columns is supported,
    but modifying or dropping columns requires recreating the table (in older SQLite).
    SQLite 3.35.0+ supports DROP COLUMN.
    """
    qualified_name = _qualified_table_name(table_name)
    pk_cols = set(schema.primary_key)
    non_pk_col_by_name = {n: c for n, c in schema.columns.items() if n not in pk_cols}

    for sub_key, action in column_actions.items():
        if not sub_key.startswith(_COL_SUBKEY_PREFIX):
            raise ValueError(
                f"Unexpected column subkey format: {sub_key!r}, expected to start with {_COL_SUBKEY_PREFIX!r}"
            )
        col_name = sub_key[len(_COL_SUBKEY_PREFIX) :]

        # Defensive: we never ALTER PK columns here.
        if col_name in pk_cols:
            continue

        if action == "delete":
            _drop_column_dependents(conn, table_name, col_name)
            # SQLite 3.35.0+ supports DROP COLUMN
            try:
                conn.execute(f'ALTER TABLE {qualified_name} DROP COLUMN "{col_name}"')
            except sqlite3.OperationalError as e:
                leftover = _column_shape(conn, table_name, col_name)
                if leftover is None:
                    continue  # Already gone, as desired.
                if leftover.not_null:
                    # Every row write would fail on the leftover, and once this
                    # delete is recorded no later run retries it.
                    raise RuntimeError(
                        f"Failed to drop NOT NULL column {col_name!r} from SQLite "
                        f"table {table_name!r}: {e}"
                    ) from e
                # A nullable leftover (SQLite < 3.35, or an index made outside
                # CocoIndex references the column) is harmless: rows just leave
                # it NULL.
                _logger.warning(
                    "SQLite target: could not drop removed column %r from table %r, "
                    "left in place as unused: %s",
                    col_name,
                    table_name,
                    e,
                )
            continue

        desired_col = non_pk_col_by_name.get(col_name)
        if desired_col is None:
            # If the desired schema no longer mentions this column, treat
            # it as a no-op here; "delete" should have been emitted.
            continue

        # insert / upsert / replace: bring the column to the desired shape.
        actual = _column_shape(conn, table_name, col_name)
        if actual is not None:
            if action != "replace" and _has_shape(actual, desired_col):
                # Already in place: an idempotent re-run, or a full reprocess.
                continue
            # SQLite has no ALTER COLUMN TYPE: drop, then re-add. A `replace`
            # always rebuilds, since PRAGMA can't show a change to COLLATE,
            # DEFAULT or CHECK. A failed DROP (an index made outside CocoIndex references the column, or
            # SQLite < 3.35) fails the action, unless the column already has the
            # desired shape (changed out of band); otherwise the new shape would
            # be recorded while the table keeps the old one.
            _drop_column_dependents(conn, table_name, col_name)
            try:
                conn.execute(f'ALTER TABLE {qualified_name} DROP COLUMN "{col_name}"')
            except sqlite3.OperationalError as e:
                if _has_shape(actual, desired_col):
                    continue
                raise RuntimeError(
                    f"Failed to change the shape of column {col_name!r} in SQLite "
                    f"table {table_name!r} from {actual} to type "
                    f"{desired_col.type!r}, nullable={desired_col.nullable}: {e}"
                ) from e
        nullable = "" if desired_col.nullable else " NOT NULL"
        try:
            conn.execute(
                f"ALTER TABLE {qualified_name} "
                f'ADD COLUMN "{col_name}" {desired_col.type}{nullable}'
            )
        except sqlite3.OperationalError as e:
            raise RuntimeError(
                f"Failed to add column {col_name!r} to SQLite table {table_name!r}: {e}"
            ) from e


def _row_handler(
    context_provider: ContextProvider, action: _TableAction, /
) -> _RowHandler:
    """The row handler for a created or updated table's rows."""
    key = action.key
    assert not coco.is_non_existence(action.spec)
    return _RowHandler(
        managed_conn=context_provider.get(key.db_key, ManagedConnection),
        table_name=key.table_name,
        table_schema=action.spec.table_schema,
        is_virtual_table=(action.spec.virtual_table_def is not None),
    )


def _apply_table_actions(
    context_provider: ContextProvider,
    actions: Sequence[_TableAction],
    /,
) -> None:
    """Apply table actions (DDL)."""
    # Group actions by table key so we can apply all DDL for the same table
    by_key: dict[_TableKey, list[_TableAction]] = {}
    for action in actions:
        by_key.setdefault(action.key, []).append(action)

    for key, key_actions in by_key.items():
        managed_conn = context_provider.get(key.db_key, ManagedConnection)
        has_vec = _VEC_EXTENSION in managed_conn.loaded_extensions

        with managed_conn.transaction() as conn:
            for action in key_actions:
                # Check if this is a virtual table (for special handling)
                is_virtual = (
                    not coco.is_non_existence(action.spec)
                    and action.spec.virtual_table_def is not None
                )

                # Virtual tables can't use ALTER TABLE - force DROP+CREATE for column changes
                if (
                    is_virtual
                    and action.column_actions
                    and action.main_action in (None, "upsert")
                ):
                    # Upgrade to replace action
                    action = _TableAction(
                        key=action.key,
                        spec=action.spec,
                        main_action="replace",
                        column_actions={},
                    )

                if action.main_action in ("replace", "delete"):
                    _drop_table(conn, key.table_name)

                if coco.is_non_existence(action.spec):
                    continue

                spec = action.spec

                if action.main_action in ("insert", "upsert", "replace"):
                    # Route to virtual or regular table creation
                    if spec.virtual_table_def is not None:
                        _create_virtual_table(
                            conn,
                            key.table_name,
                            spec.table_schema,
                            spec.virtual_table_def,
                            has_vec_extension=has_vec,
                        )
                    else:
                        _create_table(
                            conn,
                            key.table_name,
                            spec.table_schema,
                            if_not_exists=(action.main_action == "upsert"),
                            has_vec_extension=has_vec,
                        )
                    # "insert" / "replace" just built the table from the desired
                    # schema, so its columns already match. "upsert" may have found
                    # a pre-existing table with an older column set — fall through
                    # and reconcile it.
                    if action.main_action != "upsert":
                        continue

                # Reconcile non-PK columns incrementally.
                # (Virtual tables never reach here - they're forced to replace above)
                if action.column_actions:
                    _apply_column_actions(
                        conn,
                        key.table_name,
                        spec.table_schema,
                        action.column_actions,
                    )


# Shared action sink for table-level actions
_table_action_sink = coco.TargetActionSink[_TableAction].from_fn(
    _apply_table_actions, child_handler=_row_handler
)


class _TableHandler(coco.TargetHandler[_TableSpec, _TableTrackingRecord, _RowHandler]):
    """Handler for table-level target states."""

    def reconcile(
        self,
        key: coco.StableKey,
        desired_state: _TableSpec | coco.NonExistenceType,
        prev_possible_records: Collection[_TableTrackingRecord],
        prev_may_be_missing: bool,
        /,
    ) -> (
        coco.TargetReconcileOutput[_TableAction, _TableTrackingRecord, _RowHandler]
        | None
    ):
        key = _TableKey(*_TABLE_KEY_CHECKER.check(key))
        tracking_record: _TableTrackingRecord | coco.NonExistenceType

        if coco.is_non_existence(desired_state):
            tracking_record = coco.NON_EXISTENCE
        else:
            tracking_record = statediff.MutualTrackingRecord(
                tracking_record=_table_composite_tracking_record_from_spec(
                    desired_state
                ),
                managed_by=desired_state.managed_by,
            )

        # A table CocoIndex created before that is gone now was dropped outside
        # CocoIndex: create it as if new, and invalidate its rows, which went
        # with it.
        recreated = _container.recreate_if_dropped(
            desired_state, prev_possible_records, prev_may_be_missing
        )

        resolved = statediff.resolve_system_transition(
            statediff.TrackingRecordTransition(
                tracking_record,
                recreated.prev_possible_records,
                recreated.prev_may_be_missing,
            )
        )
        main_action, column_transitions = statediff.diff_composite(resolved)

        # "upsert" means the table may or may not already exist: `CREATE TABLE IF
        # NOT EXISTS` can land on a table carrying the previous column set, so its
        # columns still need reconciling. "insert" / "replace" build the table from
        # the desired schema, so there is nothing left to reconcile.
        column_actions: dict[str, statediff.DiffAction] = {}
        if main_action is None or main_action == "upsert":
            for sub_key, t in column_transitions.items():
                action = statediff.diff(t)
                if action is not None:
                    column_actions[sub_key] = action

        # Determine child invalidation for row-level targets.
        child_invalidation: Literal["destructive", "lossy"] | None = None
        if recreated.dropped or main_action == "replace":
            # Table is dropped and recreated — all rows are destroyed.
            child_invalidation = "destructive"
        elif any(a != "insert" for a in column_actions.values()):
            # Column schema changes (other than adding new columns) may lose data.
            child_invalidation = "lossy"

        return coco.TargetReconcileOutput(
            action=_TableAction(
                key=key,
                spec=desired_state,
                main_action=main_action,
                column_actions=column_actions,
            ),
            sink=_table_action_sink,
            tracking_record=tracking_record,
            child_invalidation=child_invalidation,
        )


# Register the root target states provider
_table_provider = coco.register_root_target_states_provider(
    "cocoindex/sqlite/table", _TableHandler()
)


class TableTarget(
    Generic[RowT, coco.MaybePendingS], coco.ResolvesTo["TableTarget[RowT]"]
):
    """
    A target for writing rows to a SQLite table.

    The table is managed as a target state, with the scope used to scope the target state.

    Type Parameters:
        RowT: The type of row objects (dict, dataclass, NamedTuple, or Pydantic model).
    """

    _provider: coco.TargetStateProvider[_RowValue, None, coco.MaybePendingS]
    _table_schema: TableSchema[RowT]

    def __init__(
        self,
        provider: coco.TargetStateProvider[_RowValue, None, coco.MaybePendingS],
        table_schema: TableSchema[RowT],
    ) -> None:
        self._provider = provider
        self._table_schema = table_schema

    def declare_row(self: "TableTarget[RowT]", *, row: RowT) -> None:
        """
        Declare a row to be upserted to this table.

        Args:
            row: A row object (dict, dataclass, NamedTuple, or Pydantic model).
                 Must include all primary key columns with non-None values.
                 Dict rows may omit nullable non-primary-key columns; omitted values
                 are written as NULL.
        """
        row_dict = self._row_to_dict(row)
        pk_values: list[Any] = []
        for pk in self._table_schema.primary_key:
            if isinstance(row, dict) and pk not in row:
                raise ValueError(f"SQLite row is missing primary key column {pk!r}")
            pk_value = row_dict[pk]
            if pk_value is None:
                raise ValueError(f"SQLite primary key column {pk!r} cannot be None")
            pk_values.append(pk_value)
        coco.declare_target_state(
            self._provider.target_state(tuple(pk_values), row_dict)
        )

    def _row_to_dict(self, row: RowT) -> dict[str, Any]:
        """
        Convert a row (dict or object) into dict[str, Any] using the schema columns,
        and apply column encoders for both dict and object inputs.
        """
        out: dict[str, Any] = {}
        for col_name, col in self._table_schema.columns.items():
            if isinstance(row, dict):
                value = row.get(col_name)
            else:
                value = getattr(row, col_name)

            if value is not None and col.encoder is not None:
                value = col.encoder(value)
            out[col_name] = value
        return out

    def _checked_columns(self, columns: Sequence[str]) -> tuple[str, ...]:
        """The columns an index is declared over, checked against the schema."""
        if isinstance(columns, str):
            raise TypeError(
                f"columns must be a sequence of column names, got the string {columns!r}"
            )
        cols = tuple(columns)
        if not cols:
            raise ValueError("columns must name at least one column")
        if len(set(cols)) != len(cols):
            raise ValueError(f"columns names a column more than once: {list(cols)}")
        for col in cols:
            if col not in self._table_schema.columns:
                raise ValueError(
                    f"Column {col!r} not found in table schema: "
                    f"{list(self._table_schema.columns.keys())}"
                )
        return cols

    def declare_index(
        self: "TableTarget[RowT]",
        *,
        name: str | None = None,
        columns: Sequence[str],
        unique: bool = False,
    ) -> None:
        """
        Declare a secondary (B-tree) index on columns of this table.

        The index is created when declared, rebuilt when its definition changes,
        and dropped when it is no longer declared. The actual SQLite index is
        named ``{table_name}__index__{name}``.

        Args:
            name: Logical index name (defaults to the column names joined by
                ``_``). Each index of a table needs a name of its own.
            columns: Columns to index, in index order.
            unique: Whether the index is a ``UNIQUE`` index. SQLite then rejects
                a row whose values in ``columns`` another row already has, and
                the update that writes it fails.
        """
        cols = self._checked_columns(columns)
        if name is None:
            name = "_".join(cols)
        _validate_identifier(name, "index name")
        att_provider = self._provider.attachment("index")
        coco.declare_target_state(
            att_provider.target_state(name, _IndexSpec(columns=cols, unique=unique))
        )

    def declare_fts_index(
        self: "TableTarget[RowT]",
        *,
        name: str,
        columns: Sequence[str],
        tokenize: str = "unicode61",
        prefix: Sequence[int] = (),
    ) -> None:
        """
        Declare an FTS5 full-text index over text columns of this table.

        The index is an FTS5 table named ``name``, which any SQLite client can
        query with ``MATCH``, ``bm25()`` and ``snippet()``. It holds the terms
        only (an external-content table) and stays in sync with this table by
        triggers, in the transaction of each row change. Its ``rowid`` is the
        ``rowid`` of the row it indexes, so a query joins the two with
        ``ON t.rowid = fts.rowid``.

        The index is built from the rows the table holds when declared, built
        again when its definition changes, and dropped when it is no longer
        declared or the table is dropped. It is not supported on a ``vec0``
        virtual table.

        Args:
            name: Name of the FTS5 table. It must be unique among the tables,
                views and indexes of the database.
            columns: Columns to index. They are the columns of the FTS5 table,
                in this order.
            tokenize: The FTS5 tokenizer and its options, as in FTS5's
                ``tokenize`` option: for example ``"porter unicode61"``,
                ``"unicode61 remove_diacritics 2 tokenchars '-_'"`` or
                ``"trigram"``.
            prefix: Prefix lengths to index for faster prefix queries
                (``term*``), as in FTS5's ``prefix`` option.
        """
        _validate_identifier(name, "FTS index name")
        cols = self._checked_columns(columns)
        if not isinstance(tokenize, str) or not tokenize.strip():
            raise ValueError(f"tokenize must name an FTS5 tokenizer, got {tokenize!r}")
        prefix_lengths = tuple(prefix)
        for length in prefix_lengths:
            if not isinstance(length, int) or isinstance(length, bool) or length <= 0:
                raise ValueError(
                    f"prefix must hold positive integers, got {list(prefix_lengths)}"
                )
        spec = _FtsIndexSpec(columns=cols, tokenize=tokenize, prefix=prefix_lengths)
        att_provider = self._provider.attachment("fts_index")
        coco.declare_target_state(att_provider.target_state(name, spec))

    def declare_sql_command_attachment(
        self: "TableTarget[RowT]",
        *,
        name: str,
        setup_sql: str,
        teardown_sql: str | None = None,
    ) -> None:
        """
        Declare a SQL command attachment on this table.

        The setup SQL is executed when the attachment is created or changed.
        The teardown SQL (if provided) is executed when the attachment is removed
        or before re-running setup on change. Each may hold several statements,
        separated by ``;``; they run in one transaction.

        Setup can run again: without the teardown after the table is rebuilt
        (as for a primary key change), and after the teardown in a full
        reprocess or when a column of the table is removed or changes type. So
        write it to be safe to repeat (for example ``CREATE VIEW IF NOT
        EXISTS``). Dropping the table does not run the teardown.

        Args:
            name: Attachment name (stable identifier).
            setup_sql: SQL to execute on creation/change.
            teardown_sql: SQL to execute on removal/before change (optional).
        """
        spec = _SqlCommandSpec(setup_sql=setup_sql, teardown_sql=teardown_sql)
        att_provider = self._provider.attachment("sql_command_attachment")
        coco.declare_target_state(att_provider.target_state(name, spec))

    def __coco_memo_key__(self) -> str:
        return self._provider.memo_key


def _validate_vec0_config(
    table_schema: TableSchema[Any],
    virtual_table_def: Vec0TableDef,
    managed_conn: ManagedConnection,
) -> None:
    """Validate vec0 virtual table configuration."""
    if _VEC_EXTENSION not in managed_conn.loaded_extensions:
        raise RuntimeError(
            "sqlite-vec extension must be loaded for vec0 virtual tables. "
            "Use connect(..., load_vec=True)"
        )
    has_vector_col = any(
        col_def.type.startswith("float[") for col_def in table_schema.columns.values()
    )
    if not has_vector_col:
        raise ValueError(
            "vec0 virtual tables require at least one float[N] vector column"
        )
    all_cols = set(table_schema.columns.keys())
    invalid_partition = set(virtual_table_def.partition_key_columns) - all_cols
    if invalid_partition:
        raise ValueError(f"Partition key columns not in schema: {invalid_partition}")
    invalid_aux = set(virtual_table_def.auxiliary_columns) - all_cols
    if invalid_aux:
        raise ValueError(f"Auxiliary columns not in schema: {invalid_aux}")
    if len(table_schema.primary_key) != 1:
        raise ValueError(
            f"vec0 virtual tables require exactly one primary key column, "
            f"got {len(table_schema.primary_key)}: {table_schema.primary_key}"
        )
    pk_col_name = table_schema.primary_key[0]
    pk_col_type = table_schema.columns[pk_col_name].type
    if pk_col_type != "INTEGER":
        raise ValueError(
            f"vec0 virtual tables require INTEGER primary key, "
            f"got {pk_col_type} for column '{pk_col_name}'"
        )


def _table_target_state(
    key: _TableKey,
    table_schema: TableSchema[Any],
    *,
    managed_by: target.ManagedBy,
    virtual_table_def: Vec0TableDef | None,
    missing: bool,
) -> coco.TargetState[_RowHandler]:
    """The table's target state; `table_target` and `mount_table_target` both
    build it here, so a spec field reaches both."""
    return _table_provider.target_state(
        key,
        _TableSpec(
            table_schema=table_schema,
            managed_by=managed_by,
            virtual_table_def=virtual_table_def,
            missing=missing,
        ),
    )


def table_target(
    db: ContextKey[ManagedConnection],
    table_name: str,
    table_schema: TableSchema[RowT],
    *,
    managed_by: target.ManagedBy = target.ManagedBy.SYSTEM,
    virtual_table_def: Vec0TableDef | None = None,
) -> "coco.TargetState[_RowHandler]":
    """
    Create a TargetState for a SQLite table target.

    Use with ``coco.mount_target()`` to mount and get a child provider,
    or with ``declare_table_target()`` / ``mount_table_target()`` for convenience wrappers.

    Args:
        db: A ContextKey for the ManagedConnection (provided via lifespan).
        table_name: Name of the table.
        table_schema: Schema definition including columns and primary key.
        managed_by: Whether the table is managed by "system" or "user".
        virtual_table_def: Optional virtual table configuration.

    Returns:
        A TargetState that can be passed to ``mount_target()``.
    """
    key = _table_key(db, table_name, table_schema, virtual_table_def=virtual_table_def)
    return _table_target_state(
        key,
        table_schema,
        managed_by=managed_by,
        virtual_table_def=virtual_table_def,
        missing=False,
    )


def _table_key(
    db: ContextKey[ManagedConnection],
    table_name: str,
    table_schema: TableSchema[Any],
    *,
    virtual_table_def: Vec0TableDef | None,
) -> _TableKey:
    """The table's key, with its names (and vec0 configuration) validated."""
    _validate_identifier(table_name, "table name")
    for col_name in table_schema.columns:
        _validate_identifier(col_name, "column name")

    if isinstance(virtual_table_def, Vec0TableDef):
        _validate_vec0_config(table_schema, virtual_table_def, coco.use_context(db))

    return _TableKey(db_key=db.key, table_name=table_name)


def _table_exists(managed_conn: ManagedConnection, key: _TableKey) -> bool:
    with managed_conn.readonly() as conn:
        row = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
            (key.table_name,),
        ).fetchone()
    return row is not None


def declare_table_target(
    db: ContextKey[ManagedConnection],
    table_name: str,
    table_schema: TableSchema[RowT],
    *,
    managed_by: target.ManagedBy = target.ManagedBy.SYSTEM,
    virtual_table_def: Vec0TableDef | None = None,
) -> "TableTarget[RowT, coco.PendingS]":
    """
    Create a TableTarget for writing rows to a SQLite table (regular or virtual).

    Declares the table target state and returns a TableTarget to declare rows.

    Args:
        db: A ContextKey for the ManagedConnection (provided via lifespan).
        table_name: Name of the table.
        table_schema: Schema definition including columns and primary key.
        managed_by: Whether the table is managed by "system" (CocoIndex creates/drops it)
                    or "user" (table must exist, CocoIndex only manages rows).
        virtual_table_def: Optional virtual table configuration.
            - None (default): Create a regular table
            - Vec0TableDef: Create a vec0 virtual table (requires sqlite-vec extension)

    Returns:
        A TableTarget that can be used to declare rows.

    Raises:
        RuntimeError: If vec0 virtual table is requested but sqlite-vec extension is not loaded.
        ValueError: If vec0 table configuration is invalid (e.g., no vector columns,
                   invalid partition/auxiliary columns).

    Note:
        Virtual tables cannot be altered with ALTER TABLE. Schema changes
        automatically trigger DROP + CREATE operations.
    """
    provider = coco.declare_target_state_with_child(
        table_target(
            db,
            table_name,
            table_schema,
            managed_by=managed_by,
            virtual_table_def=virtual_table_def,
        )
    )
    return TableTarget(provider, table_schema)


async def mount_table_target(
    db: ContextKey[ManagedConnection],
    table_name: str,
    table_schema: TableSchema[RowT],
    *,
    managed_by: target.ManagedBy = target.ManagedBy.SYSTEM,
    virtual_table_def: Vec0TableDef | None = None,
) -> "TableTarget[RowT]":
    """
    Mount a table target and return a ready-to-use TableTarget.

    Unlike ``table_target()`` + ``coco.mount_target()``, it first checks that a
    system-managed table CocoIndex created is still there, and creates it again
    with all its rows when it was dropped outside CocoIndex.

    Args:
        db: A ContextKey for the ManagedConnection (provided via lifespan).
        table_name: Name of the table.
        table_schema: Schema definition including columns and primary key.
        managed_by: Whether the table is managed by "system" or "user".
        virtual_table_def: Optional virtual table configuration.

    Returns:
        A TableTarget that can be used to declare rows.
    """
    key = _table_key(db, table_name, table_schema, virtual_table_def=virtual_table_def)
    # A system-managed table that is not in the database: if CocoIndex created
    # it on an earlier run, it was dropped outside CocoIndex.
    # Off the event loop: a sync sink may hold the write lock for a large batch.
    missing = managed_by == target.ManagedBy.SYSTEM and not await asyncio.to_thread(
        _table_exists, coco.use_context(db), key
    )
    provider = await coco.mount_target(
        _table_target_state(
            key,
            table_schema,
            managed_by=managed_by,
            virtual_table_def=virtual_table_def,
            missing=missing,
        )
    )
    return TableTarget(provider, table_schema)


def connect(
    database: str | Path,
    *,
    timeout: float = 5.0,
    load_vec: bool | Literal["auto"] = "auto",
    **kwargs: Any,
) -> ManagedConnection:
    """
    Create a SQLite connection with common defaults for CocoIndex.

    The connection uses autocommit mode internally. Use `ManagedConnection.transaction()`
    for write operations that need atomic commits, or `ManagedConnection.readonly()`
    for read-only operations.

    Args:
        database: Path to the database file, or ":memory:" for in-memory database.
        timeout: How long to wait for locks (default 5.0 seconds).
        load_vec: Whether to load the sqlite-vec extension for vector support.
            - "auto" (default): Try to load, silently ignore if unavailable.
            - True: Load and raise an error if unavailable.
            - False: Don't attempt to load.
        **kwargs: Additional arguments passed to sqlite3.connect().

    Returns:
        A ManagedConnection object with thread-safe access.

    Example:
        ```python
        managed_conn = connect("mydb.sqlite")
        # Or for in-memory:
        managed_conn = connect(":memory:")
        # Or explicitly require vector support:
        managed_conn = connect("mydb.sqlite", load_vec=True)
        ```
    """
    database_str = str(database) if isinstance(database, Path) else database
    conn: sqlite3.Connection = sqlite3.connect(
        database_str,
        timeout=timeout,
        isolation_level=None,  # Autocommit mode - transactions managed explicitly
        check_same_thread=False,
        **kwargs,
    )

    managed_conn = ManagedConnection(conn)

    if load_vec is True:
        _load_sqlite_vec(managed_conn)
    elif load_vec == "auto":
        _load_sqlite_vec(managed_conn, ignore_error=True)

    return managed_conn


@contextmanager
def managed_connection(
    database: str | Path,
    *,
    timeout: float = 5.0,
    load_vec: bool | Literal["auto"] = "auto",
    **kwargs: Any,
) -> Iterator[ManagedConnection]:
    """
    Create a SQLite ManagedConnection as a context manager.

    Yields a ManagedConnection and automatically closes it on exit.
    Suitable for use with ``builder.provide_with()`` in a lifespan function.

    Args:
        database: Path to the database file, or ":memory:" for in-memory database.
        timeout: How long to wait for locks (default 5.0 seconds).
        load_vec: Whether to load the sqlite-vec extension for vector support.
            - "auto" (default): Try to load, silently ignore if unavailable.
            - True: Load and raise an error if unavailable.
            - False: Don't attempt to load.
        **kwargs: Additional arguments passed to sqlite3.connect().

    Example:
        ```python
        @coco.lifespan
        async def _lifespan(builder: EnvironmentBuilder) -> None:
            builder.provide_with(SQLITE_DB, managed_connection("mydb.sqlite"))
            yield
        ```
    """
    managed_conn = connect(database, timeout=timeout, load_vec=load_vec, **kwargs)
    try:
        yield managed_conn
    finally:
        managed_conn.close()


def _load_sqlite_vec(
    managed_conn: ManagedConnection, *, ignore_error: bool = False
) -> None:
    """Load the sqlite-vec extension into a managed connection."""
    try:
        import sqlite_vec  # type: ignore
    except ImportError as e:
        if ignore_error:
            return
        raise ImportError(
            "sqlite-vec is required for vector support. "
            "Install it with: pip install sqlite-vec"
        ) from e

    try:
        managed_conn._conn.enable_load_extension(True)
        sqlite_vec.load(managed_conn._conn)
        managed_conn._conn.enable_load_extension(False)
        managed_conn._loaded_extensions.add(_VEC_EXTENSION)
    except sqlite3.OperationalError:
        if ignore_error:
            return
        raise


__all__ = [
    "ColumnDef",
    "ManagedConnection",
    "ValueEncoder",
    "SqliteType",
    "TableSchema",
    "TableTarget",
    "Vec0TableDef",
    "connect",
    "managed_connection",
    "table_target",
    "declare_table_target",
    "mount_table_target",
]
