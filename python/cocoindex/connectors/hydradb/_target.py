"""
HydraDB target for CocoIndex.

Node and relationship tables, same shape as the Neo4j target, written over
the Neo4j Bolt driver. HydraDB is not Neo4j:

* Node ``id`` is a caller-supplied non-negative integer and is global. The
  connector derives one from ``(label, primary key)`` and stores the key as
  an ordinary property.
* There is no DDL, no constraint, and no vector index. A table is tracking
  only; dropping it deletes its nodes or relationships.
* Writes are auto-commit ``session.run`` calls. ``BEGIN`` is rejected, so
  every statement is idempotent and a batch is ordered so a retry of a
  chunk is safe.
* Properties are scalars. Lists, dicts, and arrays are JSON strings. A null
  is omitted from ``SET`` and ``REMOVE``d, because a null parameter is
  rejected and a partial ``SET`` leaves the other properties.

Statements were checked against HydraDB 0.5.0 (``ghcr.io/hydra-db/hydradb:0.5.0``).
Where ``USING-HYDRADB.md`` and that server disagree, the server wins: an
``UNWIND MATCH … REMOVE`` is accepted.
"""

from __future__ import annotations

import datetime
import decimal
import re
import uuid
from dataclasses import dataclass
from typing import (
    Any,
    Callable,
    Collection,
    Generic,
    Literal,
    NamedTuple,
    Sequence,
    TYPE_CHECKING,
)

from typing_extensions import TypeVar

from cocoindex._internal.extras import install_hint

try:
    import neo4j as _neo4j  # type: ignore[import-not-found]
except ImportError as e:
    raise ImportError(
        "neo4j is required to use the HydraDB connector. " + install_hint("hydradb")
    ) from e

if TYPE_CHECKING:
    AsyncDriver = Any
else:
    AsyncDriver = _neo4j.AsyncDriver

import msgspec

import cocoindex as coco
from cocoindex._internal import deadline
from cocoindex._internal.context_keys import ContextKey, ContextProvider
from cocoindex._internal.datatype import (
    AnyType,
    MappingType,
    RecordType,
    SequenceType,
    TypeChecker,
    UnionType,
    analyze_type_info,
    is_record_type,
)
from cocoindex.connectorkits import statediff, target
from cocoindex.connectorkits._graph_relationship_ids import relationship_id
from cocoindex.connectorkits._per_loop_connections import PerLoopConnections
from cocoindex.connectorkits.fingerprint import fingerprint_object
from cocoindex.resources import schema as res_schema

from . import _cypher

# Same transient-error policy as the Neo4j target. A retried chunk is safe:
# MERGE and DELETE are idempotent, and there is no transaction to roll back.
_MAX_ATTEMPTS = 8
_RETRY_INITIAL_BACKOFF_SECONDS = 0.05
_RETRY_MAX_BACKOFF_SECONDS = 2.0


def _is_memory_limit(err: BaseException) -> bool:
    return isinstance(err, _neo4j.exceptions.TransientError) and "Memory" in (
        err.code or ""
    )


def _is_retryable(err: Exception) -> bool:
    return isinstance(err, _neo4j.exceptions.TransientError) and not _is_memory_limit(
        err
    )


_validate_identifier = _cypher.validate_identifier
_ensure_user_identifier = _cypher.ensure_user_identifier


class _GraphHandle:
    """One Neo4j async driver plus the HydraDB graph id.

    Every call is auto-commit ``session.run``. HydraDB rejects Bolt
    ``BEGIN`` / ``COMMIT`` / ``ROLLBACK``, and the driver's managed
    transactions send ``BEGIN``.
    """

    _driver: AsyncDriver
    _database: str

    def __init__(self, driver: AsyncDriver, database: str) -> None:
        self._driver = driver
        self._database = database

    @property
    def database(self) -> str:
        return self._database

    async def query(
        self, cypher: str, params: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        async with self._driver.session(database=self._database) as session:
            result = await session.run(cypher, **(params or {}))
            return [dict(record) async for record in result]


class ConnectionFactory:
    """
    Connection factory for HydraDB.

    The Bolt URI should be a routed ``neo4j://`` address (``neo4j+s://`` when
    the server requires TLS). ``auth`` is ``(username, token)``: any non-empty
    username, and the HydraDB bearer token as the password. ``database`` is
    the graph id and defaults to ``"default"``.

    One driver per event loop, opened on first use. Call :meth:`close` at
    shutdown.

    Example::

        factory = hydradb.ConnectionFactory(
            uri="neo4j://localhost:7687",
            auth=("neo4j", token),
            database="default",
        )
        builder.provide(GRAPH, factory)
    """

    def __init__(
        self,
        uri: str,
        *,
        auth: tuple[str, str] | None = None,
        database: str = "default",
    ) -> None:
        if not re.match(r"^[A-Za-z0-9._-]+$", database):
            raise ValueError(
                f"Invalid HydraDB graph id: {database!r}. Must match [A-Za-z0-9._-]+."
            )
        if auth is not None and not auth[0]:
            raise ValueError(
                "HydraDB Bolt auth needs a non-empty username; the token is the password."
            )
        self._uri = uri
        self._auth = auth
        self._database = database
        self._connections: PerLoopConnections[AsyncDriver] = PerLoopConnections(
            self._open_driver, _close_driver, owner="HydraDB ConnectionFactory"
        )

    @property
    def database(self) -> str:
        return self._database

    def __coco_memo_key__(self) -> tuple[str, str]:
        return (self._uri, self._database)

    async def acquire(self) -> _GraphHandle:
        return _GraphHandle(await self._connections.acquire(), self._database)

    async def _open_driver(self) -> AsyncDriver:
        return _neo4j.AsyncGraphDatabase.driver(self._uri, auth=self._auth)

    async def close(self) -> None:
        """Close this loop's driver. A later ``acquire`` opens a new one."""
        await self._connections.close()


async def _close_driver(driver: AsyncDriver) -> None:
    await driver.close()


_RowKey = tuple[Any, ...]
_ROW_KEY_CHECKER = TypeChecker(tuple[Any, ...])
_RowFingerprint = bytes


class _RelationRowValue(NamedTuple):
    from_label: str
    from_pk_field: str
    from_id: Any
    to_label: str
    to_pk_field: str
    to_id: Any
    fields: dict[str, Any]


_RowValue = dict[str, Any] | _RelationRowValue
ValueEncoder = Callable[[Any], Any]


class HydraType(NamedTuple):
    """Override the Python → HydraDB encoding of a column.

    Use with ``typing.Annotated``::

        score: Annotated[float, HydraType("STRING", encoder=str)]
    """

    hydra_type: str
    encoder: ValueEncoder | None = None


class _TypeMapping(NamedTuple):
    hydra_type: str
    encoder: ValueEncoder | None = None


def _as_string(value: Any) -> str:
    if isinstance(value, str):
        return value
    return str(value)


# Scalars pass through. Everything HydraDB cannot store as a scalar is a
# string: decimal/uuid/temporal values via their encoder, and lists, dicts,
# and arrays via encode_property (JSON) at write time.
_LEAF_TYPE_MAPPINGS: dict[type, _TypeMapping] = {
    bool: _TypeMapping("BOOLEAN"),
    int: _TypeMapping("INTEGER"),
    float: _TypeMapping("FLOAT"),
    str: _TypeMapping("STRING"),
    bytes: _TypeMapping("STRING", _cypher.encode_property),
    decimal.Decimal: _TypeMapping("STRING", _as_string),
    uuid.UUID: _TypeMapping("STRING", _as_string),
    datetime.date: _TypeMapping("STRING", _cypher.encode_property),
    datetime.datetime: _TypeMapping("STRING", _cypher.encode_property),
    datetime.time: _TypeMapping("STRING", _cypher.encode_property),
    datetime.timedelta: _TypeMapping("STRING", _cypher.encode_property),
}


class ColumnDef(NamedTuple):
    """A property of a HydraDB node or relationship.

    ``type`` is metadata. HydraDB does not enforce property types.
    """

    type: str
    nullable: bool = True
    encoder: ValueEncoder | None = None


RowT = TypeVar("RowT", default=dict[str, Any])


@dataclass(slots=True)
class TableSchema(Generic[RowT]):
    """Schema of a node label or a relationship type.

    One primary-key column (``primary_key``, default ``"id"``). The HydraDB
    integer ``id`` is derived from the label and that column; the column's
    value is stored as its own property (as ``coco_pk`` when the column is
    named ``id``).
    """

    columns: dict[str, ColumnDef]
    primary_key: str
    row_type: type[RowT] | None

    def __init__(
        self,
        columns: dict[str, ColumnDef],
        *,
        primary_key: str = "id",
        row_type: type[RowT] | None = None,
    ) -> None:
        for col_name in columns:
            _ensure_user_identifier(col_name, "column name")
        if primary_key not in columns:
            raise ValueError(
                f"primary_key {primary_key!r} not found in columns "
                f"({sorted(columns)!r})"
            )
        self.columns = columns
        self.primary_key = primary_key
        self.row_type = row_type

    @property
    def value_field_names(self) -> list[str]:
        return [c for c in self.columns if c != self.primary_key]

    @classmethod
    async def from_class(
        cls,
        record_type: type[RowT],
        *,
        primary_key: str = "id",
        column_overrides: dict[str, HydraType] | None = None,
    ) -> "TableSchema[RowT]":
        """Build a schema from a dataclass, NamedTuple, or Pydantic model."""
        if not is_record_type(record_type):
            raise TypeError(
                f"record_type must be a record type (dataclass, NamedTuple, "
                f"Pydantic model), got {type(record_type)}"
            )
        columns = await cls._columns_from_record_type(record_type, column_overrides)
        return cls(columns, primary_key=primary_key, row_type=record_type)

    @staticmethod
    async def _columns_from_record_type(
        record_type: type,
        column_overrides: dict[str, HydraType] | None,
    ) -> dict[str, ColumnDef]:
        record_info = RecordType(record_type)
        columns: dict[str, ColumnDef] = {}
        for field in record_info.fields:
            type_info = analyze_type_info(field.type_hint)
            annotations: list[Any] = []
            if (
                override := column_overrides and column_overrides.get(field.name)
            ) is not None:
                annotations.append(override)
            annotations.extend(type_info.annotations)
            for annot in annotations:
                if await res_schema.get_vector_schema(annot) is not None:
                    raise ValueError(
                        "HydraDB has no vector indexes. Store embeddings in a "
                        "vector target (Postgres/pgvector, Qdrant, LanceDB, ...) "
                        f"keyed by the same primary key. Column {field.name!r} "
                        "carries a vector schema."
                    )
            hydra_annot = next(
                (t for t in annotations if isinstance(t, HydraType)), None
            )
            if hydra_annot is not None:
                mapping = _TypeMapping(hydra_annot.hydra_type, hydra_annot.encoder)
            else:
                mapping = await _type_mapping(field.type_hint)
            columns[field.name] = ColumnDef(
                type=mapping.hydra_type.strip(),
                nullable=type_info.nullable,
                encoder=mapping.encoder,
            )
        return columns


async def _type_mapping(python_type: Any) -> _TypeMapping:
    type_info = analyze_type_info(python_type)
    for annotation in type_info.annotations:
        if isinstance(annotation, HydraType):
            return _TypeMapping(annotation.hydra_type, annotation.encoder)
    base = type_info.base_type
    if base in _LEAF_TYPE_MAPPINGS:
        return _LEAF_TYPE_MAPPINGS[base]
    # numpy scalars, datetime, ndarray, list, dict: encode_property at write.
    if base is not None and getattr(base, "__module__", "") == "numpy":
        return _TypeMapping("STRING", _cypher.encode_property)
    if isinstance(
        type_info.variant, (SequenceType, MappingType, RecordType, UnionType, AnyType)
    ):
        return _TypeMapping("STRING", _cypher.encode_property)
    return _TypeMapping("STRING", _cypher.encode_property)


class _RecordAction(NamedTuple):
    table_name: str
    is_relation: bool
    pk_field: str
    record_id: Any
    value: dict[str, Any] | None
    from_label: str | None
    from_pk_field: str | None
    from_id: Any | None
    to_label: str | None
    to_pk_field: str | None
    to_id: Any | None


def _chunks(items: Sequence[Any], size: int) -> list[Sequence[Any]]:
    return [items[i : i + size] for i in range(0, len(items), size)]


@dataclass(frozen=True)
class _NodeWrite:
    label: str
    node_id: int
    owner: str
    props: dict[str, Any]
    remove: tuple[str, ...]


@dataclass(frozen=True)
class _RelWrite:
    rel_type: str
    from_label: str
    to_label: str
    source_id: int
    dest_id: int
    rel_id: int
    coco_key: Any
    owner: str
    props: dict[str, Any]
    remove: tuple[str, ...]


def _split_stored(
    raw: dict[str, Any], *, pk_field: str | None
) -> tuple[dict[str, Any], tuple[str, ...]]:
    """Encode a row into properties to SET and properties to REMOVE.

    ``id`` is never a stored property name. A null is a REMOVE: HydraDB
    rejects a null parameter, and SET of the other properties would leave
    the old value in place (verified on 0.5.0).
    """
    props: dict[str, Any] = {}
    remove: list[str] = []
    for key, value in raw.items():
        if pk_field is not None and key == pk_field:
            stored = _cypher.stored_property_name(key)
        else:
            if key == "id":
                raise ValueError(
                    "A HydraDB relationship property cannot be named 'id'; "
                    "id is the integer identity. The relationship key is stored "
                    f"as {_cypher.REL_KEY_PROPERTY!r}."
                )
            stored = key
            _ensure_user_identifier(stored, "property name")
        encoded = _cypher.encode_property(value)
        if encoded is None:
            remove.append(stored)
        else:
            props[stored] = encoded
    return props, tuple(sorted(remove))


@dataclass(frozen=True)
class _SharedRecordApplier:
    """Record sink for one HydraDB graph.

    Equal for the same ``ConnectionFactory``, so every table of that graph
    shares one batch. The batch is applied as node upserts, then relationship
    upserts, then relationship deletes, then node deletes.
    """

    factory: ConnectionFactory

    async def __call__(
        self, context_provider: ContextProvider, actions: Sequence[_RecordAction]
    ) -> None:
        if not actions:
            return
        upsert_nodes: list[_RecordAction] = []
        upsert_rels: list[_RecordAction] = []
        delete_rels: list[_RecordAction] = []
        delete_nodes: list[_RecordAction] = []
        for action in actions:
            if action.value is not None:
                if action.is_relation:
                    upsert_rels.append(action)
                else:
                    upsert_nodes.append(action)
            elif action.is_relation:
                delete_rels.append(action)
            else:
                delete_nodes.append(action)
        graph = await self.factory.acquire()
        await self._apply_node_upserts(graph, upsert_nodes)
        await self._apply_rel_upserts(graph, upsert_rels)
        await self._apply_rel_deletes(graph, delete_rels)
        await self._apply_node_deletes(graph, delete_nodes)

    @classmethod
    async def _run(
        cls, graph: _GraphHandle, cypher: str, rows: Sequence[dict[str, Any]]
    ) -> None:
        if not rows:
            return

        async def attempt() -> None:
            await graph.query(cypher, {"rows": rows})

        await deadline.retry_transient(
            attempt,
            retry_on=_is_retryable,
            max_attempts=_MAX_ATTEMPTS,
            backoff=deadline.exponential_backoff(
                initial=_RETRY_INITIAL_BACKOFF_SECONDS,
                multiplier=2.0,
                max_delay=_RETRY_MAX_BACKOFF_SECONDS,
                jitter=0.5,
            ),
            operation_name="hydradb apply",
        )

    @classmethod
    async def _apply_node_upserts(
        cls, graph: _GraphHandle, actions: Sequence[_RecordAction]
    ) -> None:
        writes: list[_NodeWrite] = []
        for action in actions:
            assert action.value is not None
            props, remove = _split_stored(action.value, pk_field=action.pk_field)
            node_id = _cypher.graph_int_id(action.table_name, action.record_id)
            owner = _cypher.identity_owner(action.table_name, action.record_id)
            writes.append(_NodeWrite(action.table_name, node_id, owner, props, remove))
        _reject_id_collisions((w.node_id, w.owner) for w in writes)
        groups: dict[
            tuple[str, tuple[str, ...], tuple[str, ...]], list[_NodeWrite]
        ] = {}
        for write in writes:
            key = (write.label, tuple(sorted(write.props)), write.remove)
            groups.setdefault(key, []).append(write)
        for (label, prop_names, remove_names), group in groups.items():
            cypher = _cypher.build_node_upsert(label, prop_names)
            for chunk in _chunks(group, _cypher.CHUNK_SIZE):
                await cls._run(
                    graph,
                    cypher,
                    [{"id": w.node_id, **w.props} for w in chunk],
                )
            if remove_names:
                cypher = _cypher.build_node_remove(label, remove_names)
                for chunk in _chunks(group, _cypher.CHUNK_SIZE):
                    await cls._run(graph, cypher, [{"id": w.node_id} for w in chunk])

    @classmethod
    async def _apply_rel_upserts(
        cls, graph: _GraphHandle, actions: Sequence[_RecordAction]
    ) -> None:
        if not actions:
            return
        endpoints: dict[str, set[int]] = {}
        writes: list[_RelWrite] = []
        for action in actions:
            assert action.value is not None
            assert action.from_label is not None and action.to_label is not None
            source_id = _cypher.graph_int_id(action.from_label, action.from_id)
            dest_id = _cypher.graph_int_id(action.to_label, action.to_id)
            rel_id = _cypher.graph_int_id(action.table_name, action.record_id)
            coco_key = _cypher.encode_property(action.record_id)
            if coco_key is None or isinstance(coco_key, (list, dict)):
                raise TypeError(
                    "A relationship key must encode to a HydraDB scalar, "
                    f"got {action.record_id!r}."
                )
            props, remove = _split_stored(action.value, pk_field=action.pk_field)
            props[_cypher.REL_KEY_PROPERTY] = coco_key
            # The primary key is coco_key, not a second copy under its column
            # name, except when that column is a real property name we already
            # stored via stored_property_name (pk field "id" -> coco_pk).
            owner = _cypher.identity_owner(action.table_name, action.record_id)
            endpoints.setdefault(action.from_label, set()).add(source_id)
            endpoints.setdefault(action.to_label, set()).add(dest_id)
            writes.append(
                _RelWrite(
                    rel_type=action.table_name,
                    from_label=action.from_label,
                    to_label=action.to_label,
                    source_id=source_id,
                    dest_id=dest_id,
                    rel_id=rel_id,
                    coco_key=coco_key,
                    owner=owner,
                    props=props,
                    remove=remove,
                )
            )
        _reject_id_collisions((w.rel_id, w.owner) for w in writes)
        # Endpoints first, label only, so the MATCH below finds them. Properties
        # stay with the node table; a label SET does not clear them.
        for label, ids in endpoints.items():
            cypher = _cypher.build_node_label(label)
            id_list = sorted(ids)
            for chunk in _chunks(id_list, _cypher.CHUNK_SIZE):
                await cls._run(graph, cypher, [{"id": node_id} for node_id in chunk])
        # Drop an edge of this key between other endpoints, then merge. Two
        # auto-commit statements: a mutation cannot carry OPTIONAL MATCH.
        by_type: dict[str, list[_RelWrite]] = {}
        for write in writes:
            by_type.setdefault(write.rel_type, []).append(write)
        for rel_type, group in by_type.items():
            cypher = _cypher.build_relationship_delete(rel_type)
            seen: set[Any] = set()
            keys: list[dict[str, Any]] = []
            for write in group:
                if write.coco_key in seen:
                    continue
                seen.add(write.coco_key)
                keys.append({_cypher.REL_KEY_PROPERTY: write.coco_key})
            for chunk in _chunks(keys, _cypher.CHUNK_SIZE):
                await cls._run(graph, cypher, chunk)
        groups: dict[tuple[Any, ...], list[_RelWrite]] = {}
        for write in writes:
            key = (
                write.rel_type,
                write.from_label,
                write.to_label,
                tuple(sorted(write.props)),
                write.remove,
            )
            groups.setdefault(key, []).append(write)
        for (
            rel_type,
            from_label,
            to_label,
            prop_names,
            remove_names,
        ), group in groups.items():
            cypher = _cypher.build_relationship_upsert(
                rel_type, from_label, to_label, prop_names
            )
            for chunk in _chunks(group, _cypher.CHUNK_SIZE):
                await cls._run(
                    graph,
                    cypher,
                    [
                        {
                            "coco_src": w.source_id,
                            "coco_dst": w.dest_id,
                            "coco_rid": w.rel_id,
                            **w.props,
                        }
                        for w in chunk
                    ],
                )
            if remove_names:
                cypher = _cypher.build_relationship_remove(rel_type, remove_names)
                for chunk in _chunks(group, _cypher.CHUNK_SIZE):
                    await cls._run(
                        graph,
                        cypher,
                        [{_cypher.REL_KEY_PROPERTY: w.coco_key} for w in chunk],
                    )

    @classmethod
    async def _apply_rel_deletes(
        cls, graph: _GraphHandle, actions: Sequence[_RecordAction]
    ) -> None:
        by_type: dict[str, list[dict[str, Any]]] = {}
        for action in actions:
            coco_key = _cypher.encode_property(action.record_id)
            by_type.setdefault(action.table_name, []).append(
                {_cypher.REL_KEY_PROPERTY: coco_key}
            )
        for rel_type, rows in by_type.items():
            cypher = _cypher.build_relationship_delete(rel_type)
            for chunk in _chunks(rows, _cypher.CHUNK_SIZE):
                await cls._run(graph, cypher, chunk)

    @classmethod
    async def _apply_node_deletes(
        cls, graph: _GraphHandle, actions: Sequence[_RecordAction]
    ) -> None:
        rows = [
            {"id": _cypher.graph_int_id(action.table_name, action.record_id)}
            for action in actions
        ]
        cypher = _cypher.build_node_delete()
        for chunk in _chunks(rows, _cypher.CHUNK_SIZE):
            await cls._run(graph, cypher, chunk)


def _reject_id_collisions(pairs: Any) -> None:
    """Raise if one batch hashes two different keys to one integer id.

    Cheap, and only sees the batch in hand. A collision with a node written
    earlier is not checked: listing ids and their keys is not a batch shape
    HydraDB accepts (``UNWIND MATCH`` of a bare node is rejected), and one
    read per row would dominate the write. 63 bits makes that collision rare.
    """
    seen: dict[int, str] = {}
    for node_id, owner in pairs:
        prev = seen.get(node_id)
        if prev is not None and prev != owner:
            raise ValueError(
                f"HydraDB id {node_id} collides: {prev} and {owner} hash to the "
                "same 63-bit id. Change a key; the hash mixes the label with "
                "the primary key."
            )
        seen[node_id] = owner


class _RecordHandler(coco.TargetHandler[_RowValue, _RowFingerprint]):
    """Records of one node label or relationship type."""

    tracks_value_fingerprint = True

    _table_name: str
    _is_relation: bool
    _pk_field: str
    _table_schema: TableSchema[Any] | None
    _sink: coco.TargetActionSink[_RecordAction]

    def __init__(
        self,
        table_name: str,
        is_relation: bool,
        pk_field: str,
        table_schema: TableSchema[Any] | None,
        factory: ConnectionFactory,
    ) -> None:
        self._table_name = table_name
        self._is_relation = is_relation
        self._pk_field = pk_field
        self._table_schema = table_schema
        self._sink = coco.TargetActionSink.from_async_fn(_SharedRecordApplier(factory))

    def _encode_row(self, row_dict: dict[str, Any]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for key, value in row_dict.items():
            col = (
                self._table_schema.columns.get(key)
                if self._table_schema is not None
                else None
            )
            if col is not None and col.encoder is not None and value is not None:
                value = col.encoder(value)
            out[key] = value
        return out

    def reconcile(
        self,
        key: coco.StableKey,
        desired_state: _RowValue | coco.NonExistenceType,
        prev_possible_records: Collection[_RowFingerprint],
        prev_may_be_missing: bool,
        /,
    ) -> coco.TargetReconcileOutput[_RecordAction, _RowFingerprint] | None:
        key = _ROW_KEY_CHECKER.check(key)
        if coco.is_non_existence(desired_state):
            if not prev_possible_records and not prev_may_be_missing:
                return None
            return coco.TargetReconcileOutput(
                action=_RecordAction(
                    table_name=self._table_name,
                    is_relation=self._is_relation,
                    pk_field=self._pk_field,
                    record_id=key[0],
                    value=None,
                    from_label=None,
                    from_pk_field=None,
                    from_id=None,
                    to_label=None,
                    to_pk_field=None,
                    to_id=None,
                ),
                sink=self._sink,
                tracking_record=coco.NON_EXISTENCE,
            )

        target_fp = fingerprint_object(desired_state)
        if not prev_may_be_missing and all(
            prev == target_fp for prev in prev_possible_records
        ):
            return None

        if isinstance(desired_state, _RelationRowValue):
            from_label = desired_state.from_label
            from_pk_field = desired_state.from_pk_field
            from_id = desired_state.from_id
            to_label = desired_state.to_label
            to_pk_field = desired_state.to_pk_field
            to_id = desired_state.to_id
            encoded = self._encode_row(desired_state.fields)
        else:
            from_label = None
            from_pk_field = None
            from_id = None
            to_label = None
            to_pk_field = None
            to_id = None
            encoded = self._encode_row(desired_state)

        return coco.TargetReconcileOutput(
            action=_RecordAction(
                table_name=self._table_name,
                is_relation=self._is_relation,
                pk_field=self._pk_field,
                record_id=key[0],
                value=encoded,
                from_label=from_label,
                from_pk_field=from_pk_field,
                from_id=from_id,
                to_label=to_label,
                to_pk_field=to_pk_field,
                to_id=to_id,
            ),
            sink=self._sink,
            tracking_record=target_fp,
        )


class _TableKey(NamedTuple):
    db_key: str
    table_name: str


_TABLE_KEY_CHECKER = TypeChecker(tuple[str, str])


@dataclass
class _TableSpec:
    table_schema: TableSchema[Any] | None
    primary_key: str
    is_relation: bool
    from_label: str | None
    from_pk_field: str | None
    to_label: str | None
    to_pk_field: str | None
    managed_by: target.ManagedBy = target.ManagedBy.SYSTEM


class _TableMainRecord(msgspec.Struct, frozen=True):
    is_relation: bool
    primary_key: str
    from_label: str | None
    from_pk_field: str | None
    to_label: str | None
    to_pk_field: str | None


class _FieldTrackingRecord(msgspec.Struct, frozen=True):
    hydra_type: str
    nullable: bool


_FIELD_SUBKEY_PREFIX = "field:"


def _field_subkey(name: str) -> str:
    return f"{_FIELD_SUBKEY_PREFIX}{name}"


class _TableAction(NamedTuple):
    key: _TableKey
    spec: _TableSpec | coco.NonExistenceType
    is_relation: bool
    main_action: statediff.DiffAction | None
    column_actions: dict[str, statediff.DiffAction]
    prev_pk_field: str | None
    prev_is_relation: bool


def _table_tracking_record(
    spec: _TableSpec,
) -> statediff.CompositeTrackingRecord[_TableMainRecord, str, _FieldTrackingRecord]:
    sub: dict[str, _FieldTrackingRecord] = {}
    if spec.table_schema is not None:
        for col_name, col_def in spec.table_schema.columns.items():
            sub[_field_subkey(col_name)] = _FieldTrackingRecord(
                hydra_type=col_def.type,
                nullable=col_def.nullable,
            )
    main = _TableMainRecord(
        is_relation=spec.is_relation,
        primary_key=spec.primary_key,
        from_label=spec.from_label,
        from_pk_field=spec.from_pk_field,
        to_label=spec.to_label,
        to_pk_field=spec.to_pk_field,
    )
    return statediff.CompositeTrackingRecord(main=main, sub=sub)


_TableTrackingRecord = statediff.MutualTrackingRecord[
    statediff.CompositeTrackingRecord[_TableMainRecord, str, _FieldTrackingRecord]
]


class _TableHandler(
    coco.TargetHandler[_TableSpec, _TableTrackingRecord, _RecordHandler]
):
    """Table-level state. HydraDB has no DDL; a system-managed drop deletes rows."""

    _sink: coco.TargetActionSink[_TableAction]

    def __init__(self) -> None:
        self._sink = coco.TargetActionSink.from_async_fn(
            self._apply_actions, child_handler=self._record_handler
        )

    @staticmethod
    def _record_handler(
        context_provider: ContextProvider, action: _TableAction, /
    ) -> _RecordHandler:
        spec = action.spec
        assert not coco.is_non_existence(spec)
        return _RecordHandler(
            table_name=action.key.table_name,
            is_relation=spec.is_relation,
            pk_field=spec.primary_key,
            table_schema=spec.table_schema,
            factory=context_provider.get(action.key.db_key, ConnectionFactory),
        )

    def reconcile(
        self,
        key: coco.StableKey,
        desired_state: _TableSpec | coco.NonExistenceType,
        prev_possible_records: Collection[_TableTrackingRecord],
        prev_may_be_missing: bool,
        /,
    ) -> (
        coco.TargetReconcileOutput[_TableAction, _TableTrackingRecord, _RecordHandler]
        | None
    ):
        key = _TableKey(*_TABLE_KEY_CHECKER.check(key))
        if coco.is_non_existence(desired_state):
            tracking_record: _TableTrackingRecord | coco.NonExistenceType = (
                coco.NON_EXISTENCE
            )
            is_relation = False
        else:
            tracking_record = statediff.MutualTrackingRecord(
                tracking_record=_table_tracking_record(desired_state),
                managed_by=desired_state.managed_by,
            )
            is_relation = desired_state.is_relation

        resolved = statediff.resolve_system_transition(
            statediff.TrackingRecordTransition(
                tracking_record, prev_possible_records, prev_may_be_missing
            )
        )
        main_action, column_transitions = statediff.diff_composite(resolved)
        column_actions: dict[str, statediff.DiffAction] = {}
        if main_action is None or main_action == "upsert":
            for sub_key, transition in column_transitions.items():
                action = statediff.diff(transition)
                if action is not None:
                    column_actions[sub_key] = action

        if (
            main_action is None
            and not column_actions
            and coco.is_non_existence(desired_state)
        ):
            return None

        prev_pk_field: str | None = None
        prev_is_relation = False
        for prev in prev_possible_records:
            if prev.managed_by != target.ManagedBy.SYSTEM:
                continue
            prev_pk_field = prev.tracking_record.main.primary_key
            prev_is_relation = prev.tracking_record.main.is_relation
            break
        if coco.is_non_existence(desired_state):
            is_relation = prev_is_relation

        child_invalidation: Literal["destructive", "lossy"] | None = None
        if main_action == "replace":
            child_invalidation = "destructive"
        elif any(action != "insert" for action in column_actions.values()):
            child_invalidation = "lossy"

        return coco.TargetReconcileOutput(
            action=_TableAction(
                key=key,
                spec=desired_state,
                is_relation=is_relation,
                main_action=main_action,
                column_actions=column_actions,
                prev_pk_field=prev_pk_field,
                prev_is_relation=prev_is_relation,
            ),
            sink=self._sink,
            tracking_record=tracking_record,
            child_invalidation=child_invalidation,
        )

    async def _apply_actions(
        self,
        context_provider: ContextProvider,
        actions: Sequence[_TableAction],
        /,
    ) -> None:
        by_db: dict[str, list[_TableAction]] = {}
        for action in actions:
            by_db.setdefault(action.key.db_key, []).append(action)
        for db_key, db_actions in by_db.items():
            graph = await context_provider.get(db_key, ConnectionFactory).acquire()
            ordered = sorted(db_actions, key=lambda action: action.is_relation)
            # Nodes first on create (no-op); relationships first on delete so a
            # relationship table is cleared before a node table's DETACH DELETE.
            creates = [a for a in ordered if not coco.is_non_existence(a.spec)]
            removes = [a for a in ordered if coco.is_non_existence(a.spec)]
            removes.sort(key=lambda action: not action.is_relation)
            for action in creates + removes:
                if action.main_action in ("replace", "delete"):
                    await self._drop_table(graph, action)
                # Create is tracking only. HydraDB has nothing to CREATE.

    @staticmethod
    async def _drop_table(graph: _GraphHandle, action: _TableAction) -> None:
        """Delete the table's nodes or relationships. There is no DDL to drop.

        A system-managed table owns its label or relationship type. A
        ``managed_by="user"`` table never reaches here.
        """
        if action.prev_pk_field is None and not isinstance(action.spec, _TableSpec):
            return
        label = action.key.table_name
        if action.prev_is_relation:
            await graph.query(_cypher.build_relationship_delete_all(label))
            return
        # Fetch, then DETACH DELETE in chunks of 1000. Repeat: a Bolt result
        # may be capped, and the next scan returns what remains.
        list_cypher = _cypher.build_node_id_list(label)
        delete_cypher = _cypher.build_node_delete()
        previous: tuple[int, ...] | None = None
        while True:
            rows = await graph.query(list_cypher)
            ids = tuple(int(row["id"]) for row in rows)
            if not ids:
                return
            if ids == previous:
                raise RuntimeError(
                    f"HydraDB still returned {len(ids)} {label!r} ids after "
                    "DETACH DELETE."
                )
            previous = ids
            for chunk in _chunks(ids, _cypher.CHUNK_SIZE):
                await _SharedRecordApplier._run(  # noqa: SLF001
                    graph, delete_cypher, [{"id": node_id} for node_id in chunk]
                )


_table_handler = _TableHandler()
_node_provider = coco.register_root_target_states_provider(
    "cocoindex/hydradb/node", _table_handler
)
_relationship_provider = coco.register_root_target_states_provider(
    "cocoindex/hydradb/relationship", _table_handler
)


class NodeTarget(
    Generic[RowT, coco.MaybePendingS], coco.ResolvesTo["NodeTarget[RowT]"]
):
    """A target for nodes of one HydraDB label."""

    _provider: coco.TargetStateProvider[_RowValue, None, coco.MaybePendingS]
    _table_schema: TableSchema[RowT] | None
    _table_name: str
    _primary_key: str

    def __init__(
        self,
        provider: coco.TargetStateProvider[_RowValue, None, coco.MaybePendingS],
        table_schema: TableSchema[RowT] | None,
        table_name: str,
        primary_key: str,
    ) -> None:
        self._provider = provider
        self._table_schema = table_schema
        self._table_name = table_name
        self._primary_key = primary_key

    @property
    def table_name(self) -> str:
        return self._table_name

    @property
    def primary_key(self) -> str:
        return self._primary_key

    def declare_record(self: NodeTarget[RowT], *, row: RowT) -> None:
        """Declare a node to upsert."""
        row_dict = self._row_to_dict(row)
        if self._primary_key not in row_dict:
            raise ValueError(f"row is missing primary key field {self._primary_key!r}")
        coco.declare_target_state(
            self._provider.target_state((row_dict[self._primary_key],), row_dict)
        )

    declare_row = declare_record

    def declare_vector_index(self, **_kwargs: Any) -> None:
        """HydraDB has no vector indexes.

        Embeddings for these nodes belong in a vector target (Postgres with
        pgvector, Qdrant, LanceDB, ...) keyed by the same primary key.
        """
        raise NotImplementedError(
            "HydraDB has no vector indexes. Store embeddings in a vector target "
            "(Postgres/pgvector, Qdrant, LanceDB, ...) keyed by the same primary key."
        )

    def _row_to_dict(self, row: RowT) -> dict[str, Any]:
        if self._table_schema is not None:
            out: dict[str, Any] = {}
            for col_name, col in self._table_schema.columns.items():
                value = (
                    row.get(col_name)
                    if isinstance(row, dict)
                    else getattr(row, col_name)
                )
                if value is not None and col.encoder is not None:
                    value = col.encoder(value)
                out[col_name] = value
            return out
        if isinstance(row, dict):
            return dict(row)
        record_info = RecordType(type(row))
        return {field.name: getattr(row, field.name) for field in record_info.fields}

    def __coco_memo_key__(self) -> str:
        return self._provider.memo_key


def _relationship_state(
    table_schema: TableSchema[Any] | None,
    primary_key: str,
    from_table: NodeTarget[Any],
    to_table: NodeTarget[Any],
    from_id: Any,
    to_id: Any,
    record: Any,
) -> tuple[Any, _RelationRowValue]:
    from_label = from_table.table_name
    to_label = to_table.table_name
    record_id: Any = None
    row_dict: dict[str, Any] = {}
    if record is not None:
        if table_schema is not None:
            for col_name, col in table_schema.columns.items():
                if col_name == primary_key:
                    continue
                value = (
                    record.get(col_name)
                    if isinstance(record, dict)
                    else getattr(record, col_name)
                )
                if value is not None and col.encoder is not None:
                    value = col.encoder(value)
                row_dict[col_name] = value
            record_id = (
                record.get(primary_key)
                if isinstance(record, dict)
                else getattr(record, primary_key, None)
            )
        elif isinstance(record, dict):
            row_dict = {k: v for k, v in record.items() if k != primary_key}
            record_id = record.get(primary_key)
        else:
            record_info = RecordType(type(record))
            row_dict = {
                field.name: getattr(record, field.name)
                for field in record_info.fields
                if field.name != primary_key
            }
            record_id = getattr(record, primary_key, None)
    if record_id is None:
        record_id = relationship_id(from_label, from_id, to_label, to_id)
    return record_id, _RelationRowValue(
        from_label=from_label,
        from_pk_field=from_table.primary_key,
        from_id=from_id,
        to_label=to_label,
        to_pk_field=to_table.primary_key,
        to_id=to_id,
        fields=row_dict,
    )


class RelationshipTarget(
    Generic[RowT, coco.MaybePendingS], coco.ResolvesTo["RelationshipTarget[RowT]"]
):
    """A target for relationships of one HydraDB type."""

    _provider: coco.TargetStateProvider[_RowValue, None, coco.MaybePendingS]
    _table_schema: TableSchema[RowT] | None
    _primary_key: str
    _from_table: NodeTarget[Any]
    _to_table: NodeTarget[Any]

    def __init__(
        self,
        provider: coco.TargetStateProvider[_RowValue, None, coco.MaybePendingS],
        table_schema: TableSchema[RowT] | None,
        primary_key: str,
        from_table: NodeTarget[Any],
        to_table: NodeTarget[Any],
    ) -> None:
        self._provider = provider
        self._table_schema = table_schema
        self._primary_key = primary_key
        self._from_table = from_table
        self._to_table = to_table

    def declare_relationship(
        self: RelationshipTarget[RowT],
        *,
        from_id: Any,
        to_id: Any,
        record: RowT | None = None,
    ) -> None:
        """Declare a relationship from ``from_id`` to ``to_id``.

        Without a ``record`` carrying the primary key, the id is derived from
        the endpoints (those ids must be ``int`` or ``str``).
        """
        record_id, row_value = _relationship_state(
            self._table_schema,
            self._primary_key,
            self._from_table,
            self._to_table,
            from_id,
            to_id,
            record,
        )
        coco.declare_target_state(self._provider.target_state((record_id,), row_value))

    def __coco_memo_key__(self) -> str:
        return self._provider.memo_key


def _node_table_state(
    db: ContextKey[ConnectionFactory],
    table_name: str,
    table_schema: TableSchema[Any] | None,
    primary_key: str,
    managed_by: target.ManagedBy,
) -> coco.TargetState[_RecordHandler]:
    _validate_identifier(table_name, "table name")
    _ensure_user_identifier(primary_key, "primary key")
    if table_schema is not None and table_schema.primary_key != primary_key:
        raise ValueError(
            f"primary_key {primary_key!r} does not match the schema's "
            f"declared primary_key {table_schema.primary_key!r}"
        )
    spec = _TableSpec(
        table_schema=table_schema,
        primary_key=primary_key,
        is_relation=False,
        from_label=None,
        from_pk_field=None,
        to_label=None,
        to_pk_field=None,
        managed_by=managed_by,
    )
    return _node_provider.target_state(
        _TableKey(db_key=db.key, table_name=table_name), spec
    )


def _relationship_table_state(
    db: ContextKey[ConnectionFactory],
    table_name: str,
    from_table: NodeTarget[Any],
    to_table: NodeTarget[Any],
    table_schema: TableSchema[Any] | None,
    primary_key: str,
    managed_by: target.ManagedBy,
) -> coco.TargetState[_RecordHandler]:
    _validate_identifier(table_name, "relationship type")
    _ensure_user_identifier(primary_key, "primary key")
    _validate_identifier(from_table.table_name, "from table name")
    _validate_identifier(to_table.table_name, "to table name")
    if table_schema is not None and table_schema.primary_key != primary_key:
        raise ValueError(
            f"primary_key {primary_key!r} does not match schema's "
            f"{table_schema.primary_key!r}"
        )
    spec = _TableSpec(
        table_schema=table_schema,
        primary_key=primary_key,
        is_relation=True,
        from_label=from_table.table_name,
        from_pk_field=from_table.primary_key,
        to_label=to_table.table_name,
        to_pk_field=to_table.primary_key,
        managed_by=managed_by,
    )
    return _relationship_provider.target_state(
        _TableKey(db_key=db.key, table_name=table_name), spec
    )


def node_target(
    db: ContextKey[ConnectionFactory],
    table_name: str,
    table_schema: TableSchema[RowT] | None = None,
    *,
    primary_key: str = "id",
    managed_by: target.ManagedBy = target.ManagedBy.SYSTEM,
) -> coco.TargetState[_RecordHandler]:
    """Create a ``TargetState`` for a HydraDB node label."""
    return _node_table_state(db, table_name, table_schema, primary_key, managed_by)


def declare_node_target(
    db: ContextKey[ConnectionFactory],
    table_name: str,
    table_schema: TableSchema[RowT] | None = None,
    *,
    primary_key: str = "id",
    managed_by: target.ManagedBy = target.ManagedBy.SYSTEM,
) -> NodeTarget[RowT, coco.PendingS]:
    """Declare a node target that exists only as a relationship endpoint."""
    provider = coco.declare_target_state_with_child(
        node_target(
            db, table_name, table_schema, primary_key=primary_key, managed_by=managed_by
        )
    )
    return NodeTarget(provider, table_schema, table_name, primary_key)


async def mount_node_target(
    db: ContextKey[ConnectionFactory],
    table_name: str,
    table_schema: TableSchema[RowT] | None = None,
    *,
    primary_key: str = "id",
    managed_by: target.ManagedBy = target.ManagedBy.SYSTEM,
) -> NodeTarget[RowT]:
    """Mount a node target ready for ``declare_record``."""
    provider = await coco.mount_target(
        node_target(
            db, table_name, table_schema, primary_key=primary_key, managed_by=managed_by
        )
    )
    return NodeTarget(provider, table_schema, table_name, primary_key)


def relationship_target(
    db: ContextKey[ConnectionFactory],
    table_name: str,
    from_table: NodeTarget[Any],
    to_table: NodeTarget[Any],
    table_schema: TableSchema[RowT] | None = None,
    *,
    primary_key: str = "id",
    managed_by: target.ManagedBy = target.ManagedBy.SYSTEM,
) -> coco.TargetState[_RecordHandler]:
    """Create a ``TargetState`` for a HydraDB relationship type."""
    return _relationship_table_state(
        db,
        table_name,
        from_table,
        to_table,
        table_schema,
        primary_key,
        managed_by,
    )


def declare_relationship_target(
    db: ContextKey[ConnectionFactory],
    table_name: str,
    from_table: NodeTarget[Any],
    to_table: NodeTarget[Any],
    table_schema: TableSchema[RowT] | None = None,
    *,
    primary_key: str = "id",
    managed_by: target.ManagedBy = target.ManagedBy.SYSTEM,
) -> RelationshipTarget[RowT, coco.PendingS]:
    """Declare a relationship target."""
    provider = coco.declare_target_state_with_child(
        relationship_target(
            db,
            table_name,
            from_table,
            to_table,
            table_schema,
            primary_key=primary_key,
            managed_by=managed_by,
        )
    )
    return RelationshipTarget(provider, table_schema, primary_key, from_table, to_table)


async def mount_relationship_target(
    db: ContextKey[ConnectionFactory],
    table_name: str,
    from_table: NodeTarget[Any],
    to_table: NodeTarget[Any],
    table_schema: TableSchema[RowT] | None = None,
    *,
    primary_key: str = "id",
    managed_by: target.ManagedBy = target.ManagedBy.SYSTEM,
) -> RelationshipTarget[RowT]:
    """Mount a relationship target ready for ``declare_relationship``."""
    provider = await coco.mount_target(
        relationship_target(
            db,
            table_name,
            from_table,
            to_table,
            table_schema,
            primary_key=primary_key,
            managed_by=managed_by,
        )
    )
    return RelationshipTarget(provider, table_schema, primary_key, from_table, to_table)


__all__ = [
    "ColumnDef",
    "ConnectionFactory",
    "HydraType",
    "NodeTarget",
    "RelationshipTarget",
    "TableSchema",
    "ValueEncoder",
    "declare_node_target",
    "declare_relationship_target",
    "mount_node_target",
    "mount_relationship_target",
    "node_target",
    "relationship_target",
]
