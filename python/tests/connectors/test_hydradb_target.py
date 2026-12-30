"""Tests for the HydraDB target connector.

Cypher builders, id mapping, and encoding run with no server. Server tests
run only when ``HYDRADB_TEST_URI`` is set (and use ``HYDRADB_TEST_TOKEN``,
``HYDRADB_TEST_USER``, ``HYDRADB_TEST_DATABASE``). They are marked
``requires_docker`` like the Neo4j server tests; this file does not start
a container.
"""

from __future__ import annotations

import datetime
import os
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, TypeVar

import pytest

import cocoindex as coco
from cocoindex.connectors.hydradb._cypher import (
    CHUNK_SIZE,
    build_node_delete,
    build_node_id_list,
    build_node_label,
    build_node_remove,
    build_node_upsert,
    build_relationship_delete,
    build_relationship_delete_all,
    build_relationship_remove,
    build_relationship_upsert,
    encode_property,
    ensure_user_identifier,
    graph_int_id,
    validate_identifier,
)

from tests import common

coco_env = common.create_test_env(__file__)

try:
    import neo4j as _neo4j  # type: ignore[import-not-found]  # noqa: F401

    HAS_NEO4J = True
except ImportError:
    HAS_NEO4J = False

requires_neo4j = pytest.mark.skipif(not HAS_NEO4J, reason="neo4j is not installed")

_HYDRADB_URI = os.environ.get("HYDRADB_TEST_URI")
_HYDRADB_IMAGE = "ghcr.io/hydra-db/hydradb:0.5.0"
_F = TypeVar("_F", bound=Callable[..., Any])


def requires_hydradb_server(fn: _F) -> _F:
    fn = pytest.mark.requires_docker(_HYDRADB_IMAGE)(fn)
    fn = pytest.mark.skipif(
        not (HAS_NEO4J and _HYDRADB_URI),
        reason="HYDRADB_TEST_URI is not set",
    )(fn)
    return fn


if HAS_NEO4J:
    from cocoindex.connectors import hydradb as hydra

    GRAPH = coco.ContextKey[hydra.ConnectionFactory]("test_hydradb")


# ---------------------------------------------------------------------------
# Offline: identifiers, ids, encoding, Cypher
# ---------------------------------------------------------------------------


class TestValidateIdentifier:
    @pytest.mark.parametrize("name", ["Person", "_p", "ATTENDED", "a1"])
    def test_valid(self, name: str) -> None:
        validate_identifier(name, "label")

    @pytest.mark.parametrize("name", ["my-table", "1abc", "", "a b", "ba`ck", "a.b"])
    def test_invalid(self, name: str) -> None:
        with pytest.raises(ValueError, match="Invalid HydraDB"):
            validate_identifier(name, "label")

    def test_reserved_property(self) -> None:
        validate_identifier("coco_pk", "column name")
        with pytest.raises(ValueError, match="reserved"):
            ensure_user_identifier("coco_pk", "column name")
        with pytest.raises(ValueError, match="reserved"):
            ensure_user_identifier("coco_key", "column name")
        with pytest.raises(ValueError, match="reserved"):
            ensure_user_identifier("coco_src", "column name")


class TestGraphIntId:
    def test_stable_and_in_range(self) -> None:
        first = graph_int_id("Person", "Ada")
        assert first == graph_int_id("Person", "Ada")
        assert 0 <= first < 2**63

    def test_label_is_part_of_the_id(self) -> None:
        assert graph_int_id("Person", "Ada") != graph_int_id("Meeting", "Ada")

    def test_int_and_string_differ(self) -> None:
        assert graph_int_id("T", 1) != graph_int_id("T", "1")

    def test_bool_and_int_differ(self) -> None:
        assert graph_int_id("T", True) != graph_int_id("T", 1)

    def test_zero_is_allowed(self) -> None:
        # The mask can theoretically yield 0, and HydraDB accepts id 0.
        assert graph_int_id("T", "x") >= 0


class TestEncodeProperty:
    def test_scalars(self) -> None:
        assert encode_property(None) is None
        assert encode_property(True) is True
        assert encode_property(3) == 3
        assert encode_property(1.5) == 1.5
        assert encode_property("a'b") == "a'b"

    def test_temporal_and_uuid_are_strings(self) -> None:
        assert encode_property(datetime.date(2024, 1, 2)) == "2024-01-02"
        assert encode_property(datetime.datetime(2024, 1, 2, 3, 4, 5)) == (
            "2024-01-02T03:04:05"
        )
        import uuid

        value = uuid.UUID("12345678-1234-5678-1234-567812345678")
        assert encode_property(value) == str(value)

    def test_list_dict_and_bytes(self) -> None:
        assert encode_property(["a", "b"]) == '["a","b"]'
        assert encode_property({"b": 1, "a": True}) == '{"a":true,"b":1}'
        assert encode_property(b"\x00\xff") == "AP8="

    def test_non_finite_float(self) -> None:
        with pytest.raises(ValueError, match="non-finite"):
            encode_property(float("nan"))

    def test_unsupported(self) -> None:
        with pytest.raises(TypeError, match="HydraDB properties"):
            encode_property(object())


class TestCypherBuilders:
    def test_node_upsert_sets_label_and_properties_outside_merge(self) -> None:
        cypher = build_node_upsert("Person", ["name", "coco_pk"])
        assert cypher == (
            "UNWIND $rows AS row MERGE (n {id: row.id}) "
            "SET n:`Person`, n.`name` = row.`name`, n.`coco_pk` = row.`coco_pk`"
        )

    def test_node_label_only(self) -> None:
        assert build_node_label("Person") == (
            "UNWIND $rows AS row MERGE (n {id: row.id}) SET n:`Person`"
        )

    def test_node_remove(self) -> None:
        assert build_node_remove("Person", ["extra"]) == (
            "UNWIND $rows AS row MATCH (n:`Person` {id: row.id}) REMOVE n.`extra`"
        )

    def test_node_delete_and_list(self) -> None:
        assert build_node_delete() == (
            "UNWIND $rows AS row MATCH (n {id: row.id}) DETACH DELETE n"
        )
        assert build_node_id_list("Person") == ("MATCH (n:`Person`) RETURN n.id AS id")

    def test_relationship_upsert(self) -> None:
        cypher = build_relationship_upsert(
            "ATTENDED", "Person", "Meeting", ["coco_key", "flag"]
        )
        assert cypher == (
            "UNWIND $rows AS row "
            "MATCH (s:`Person` {id: row.coco_src}), (d:`Meeting` {id: row.coco_dst}) "
            "MERGE (s)-[r:`ATTENDED` {id: row.coco_rid}]->(d) "
            "SET r.`coco_key` = row.`coco_key`, r.`flag` = row.`flag`"
        )

    def test_relationship_delete_by_key(self) -> None:
        assert build_relationship_delete("ATTENDED") == (
            "UNWIND $rows AS row "
            "MATCH ()-[r:`ATTENDED` {coco_key: row.coco_key}]->() DELETE r"
        )

    def test_relationship_remove_and_delete_all(self) -> None:
        assert "REMOVE r.`note`" in build_relationship_remove("ATTENDED", ["note"])
        assert build_relationship_delete_all("ATTENDED") == (
            "MATCH ()-[r:`ATTENDED`]->() DELETE r"
        )

    def test_builders_reject_bad_identifiers(self) -> None:
        with pytest.raises(ValueError):
            build_node_upsert("bad-label", [])
        with pytest.raises(ValueError):
            build_relationship_upsert("A", "B", "C", ["coco_key", "bad-prop"])

    def test_chunk_size_is_under_the_server_cap(self) -> None:
        assert CHUNK_SIZE <= 1000


@requires_neo4j
class TestApiEntry:
    def test_schema_rejects_bad_and_reserved_columns(self) -> None:
        with pytest.raises(ValueError, match="Invalid HydraDB"):
            hydra.TableSchema({"bad-name": hydra.ColumnDef("STRING")})
        with pytest.raises(ValueError, match="reserved"):
            hydra.TableSchema(
                {"coco_key": hydra.ColumnDef("STRING")}, primary_key="coco_key"
            )

    def test_missing_primary_key(self) -> None:
        with pytest.raises(ValueError, match="primary_key"):
            hydra.TableSchema({"name": hydra.ColumnDef("STRING")}, primary_key="id")

    def test_factory_rejects_empty_username_and_bad_graph_id(self) -> None:
        with pytest.raises(ValueError, match="username"):
            hydra.ConnectionFactory("neo4j://localhost:7687", auth=("", "tok"))
        with pytest.raises(ValueError, match="graph id"):
            hydra.ConnectionFactory("neo4j://localhost:7687", database="bad id")

    def test_vector_index_is_rejected(self) -> None:
        target = hydra.NodeTarget(None, None, "Person", "name")  # type: ignore[arg-type]
        with pytest.raises(NotImplementedError, match="no vector indexes"):
            target.declare_vector_index(field="embedding", dimension=3)

    @pytest.mark.asyncio
    async def test_from_class_maps_types(self) -> None:
        @dataclass
        class Row:
            name: str
            when: datetime.date
            tags: list[str]

        schema = await hydra.TableSchema.from_class(Row, primary_key="name")
        assert schema.columns["name"].type == "STRING"
        assert schema.columns["when"].type == "STRING"
        assert schema.columns["tags"].encoder is encode_property


class _RecordingDriver:
    def __init__(self, log: list[tuple[str, dict[str, Any]]]) -> None:
        self.log = log

    def session(self, database: str) -> _RecordingDriver:
        assert database == "default"
        return self

    async def __aenter__(self) -> _RecordingDriver:
        return self

    async def __aexit__(self, *args: object) -> None:
        return None

    async def run(self, cypher: str, **params: Any) -> _RecordingDriver:
        self.log.append((cypher, params))
        return self

    def __aiter__(self) -> _RecordingDriver:
        return self

    async def __anext__(self) -> dict[str, Any]:
        raise StopAsyncIteration

    def begin_transaction(self) -> None:
        raise AssertionError("HydraDB writes must not BEGIN a transaction")


@requires_neo4j
@pytest.mark.asyncio
async def test_applier_uses_auto_commit_and_chunks() -> None:
    log: list[tuple[str, dict[str, Any]]] = []
    driver = _RecordingDriver(log)
    from cocoindex.connectors.hydradb import _cypher as hydra_cypher
    from cocoindex.connectors.hydradb import _target

    factory = hydra.ConnectionFactory("neo4j://localhost:7687", database="default")
    sink = _target._SharedRecordApplier(factory)
    graph = _target._GraphHandle(driver, "default")
    actions = [
        _target._RecordAction(
            table_name="Person",
            is_relation=False,
            pk_field="name",
            record_id=f"p{i}",
            value={"name": f"p{i}"},
            from_label=None,
            from_pk_field=None,
            from_id=None,
            to_label=None,
            to_pk_field=None,
            to_id=None,
        )
        for i in range(3)
    ]
    monkey_size = hydra_cypher.CHUNK_SIZE
    hydra_cypher.CHUNK_SIZE = 2
    try:
        await sink._apply_node_upserts(graph, actions)
    finally:
        hydra_cypher.CHUNK_SIZE = monkey_size
    assert len(log) == 2
    assert all("UNWIND $rows" in cypher for cypher, _ in log)
    assert all("begin" not in cypher.lower() for cypher, _ in log)
    assert [len(params["rows"]) for _, params in log] == [2, 1]


@requires_neo4j
@pytest.mark.asyncio
async def test_in_batch_id_collision_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    from cocoindex.connectors.hydradb import _cypher as hydra_cypher
    from cocoindex.connectors.hydradb import _target

    monkeypatch.setattr(hydra_cypher, "graph_int_id", lambda *_a, **_k: 7)
    graph = _target._GraphHandle(_RecordingDriver([]), "default")
    actions = [
        _target._RecordAction(
            table_name="Person",
            is_relation=False,
            pk_field="name",
            record_id=name,
            value={"name": name},
            from_label=None,
            from_pk_field=None,
            from_id=None,
            to_label=None,
            to_pk_field=None,
            to_id=None,
        )
        for name in ("a", "b")
    ]
    with pytest.raises(ValueError, match="collides"):
        await _target._SharedRecordApplier._apply_node_upserts(graph, actions)


# ---------------------------------------------------------------------------
# Server
# ---------------------------------------------------------------------------


def _server_auth() -> tuple[str, tuple[str, str], str]:
    assert _HYDRADB_URI is not None
    user = os.environ.get("HYDRADB_TEST_USER", "neo4j")
    token = os.environ.get("HYDRADB_TEST_TOKEN", "local-development-token-32-bytes")
    database = os.environ.get("HYDRADB_TEST_DATABASE", "default")
    return _HYDRADB_URI, (user, token), database


async def _query(
    uri: str, auth: tuple[str, str], database: str, cypher: str, **params: Any
) -> list[dict[str, Any]]:
    driver = _neo4j.AsyncGraphDatabase.driver(uri, auth=auth)
    try:
        async with driver.session(database=database) as session:
            result = await session.run(cypher, **params)
            return [dict(record) async for record in result]
    finally:
        await driver.close()


async def _delete_label(
    uri: str, auth: tuple[str, str], database: str, label: str
) -> None:
    rows = await _query(uri, auth, database, f"MATCH (n:`{label}`) RETURN n.id AS id")
    if not rows:
        return
    await _query(
        uri,
        auth,
        database,
        "UNWIND $rows AS row MATCH (n {id: row.id}) DETACH DELETE n",
        rows=[{"id": int(row["id"])} for row in rows],
    )


@pytest.fixture
def hydradb_server() -> tuple[str, tuple[str, str], str]:
    if not (HAS_NEO4J and _HYDRADB_URI):
        pytest.skip("HYDRADB_TEST_URI is not set")
    return _server_auth()


def _provide(server: tuple[str, tuple[str, str], str]) -> None:
    uri, auth, database = server
    coco_env.context_provider.provide(
        GRAPH, hydra.ConnectionFactory(uri=uri, auth=auth, database=database)
    )


async def _finish(server: tuple[str, tuple[str, str], str], *labels: str) -> None:
    uri, auth, database = server
    for label in labels:
        await _delete_label(uri, auth, database, label)


@requires_hydradb_server
@pytest.mark.asyncio
async def test_node_insert_update_delete(
    hydradb_server: tuple[str, tuple[str, str], str],
) -> None:
    @dataclass
    class Person:
        name: str
        city: str | None = None

    rows: list[Person] = [Person(name="Ada", city="London")]
    mounted = True

    async def declare() -> None:
        if not mounted:
            return
        table = await coco.use_mount(
            coco.component_subpath("setup", "person"),
            hydra.mount_node_target,
            GRAPH,
            "HdPerson",
            await hydra.TableSchema.from_class(Person, primary_key="name"),
            primary_key="name",
        )
        for row in rows:
            table.declare_record(row=row)

    _provide(hydradb_server)
    app = coco.App(
        coco.AppConfig(name="hydradb_node_crud", environment=coco_env), declare
    )
    uri, auth, database = hydradb_server
    try:
        await app.update()
        got = await _query(
            uri,
            auth,
            database,
            "MATCH (n:`HdPerson`) RETURN n.id AS id, n.name AS name, n.city AS city",
        )
        assert len(got) == 1
        assert got[0]["name"] == "Ada"
        assert got[0]["city"] == "London"
        assert int(got[0]["id"]) == graph_int_id("HdPerson", "Ada")

        rows[0] = Person(name="Ada", city="Paris")
        await app.update()
        got = await _query(
            uri,
            auth,
            database,
            "MATCH (n:`HdPerson`) RETURN n.city AS city",
        )
        assert got == [{"city": "Paris"}]

        rows.clear()
        await app.update()
        got = await _query(
            uri, auth, database, "MATCH (n:`HdPerson`) RETURN n.name AS name"
        )
        assert got == []
    finally:
        mounted = False
        await _finish(hydradb_server, "HdPerson")


@requires_hydradb_server
@pytest.mark.asyncio
async def test_null_removes_property_and_values_round_trip(
    hydradb_server: tuple[str, tuple[str, str], str],
) -> None:
    @dataclass
    class Note:
        name: str
        extra: str | None
        when: datetime.date
        tags: list[str]
        flag: bool
        score: float

    rows = [
        Note(
            name="n",
            extra="keep",
            when=datetime.date(2024, 5, 6),
            tags=["a", "b"],
            flag=False,
            score=1.5,
        )
    ]

    async def declare() -> None:
        table = await coco.use_mount(
            coco.component_subpath("setup", "note"),
            hydra.mount_node_target,
            GRAPH,
            "HdNote",
            await hydra.TableSchema.from_class(Note, primary_key="name"),
            primary_key="name",
        )
        for row in rows:
            table.declare_record(row=row)

    _provide(hydradb_server)
    app = coco.App(coco.AppConfig(name="hydradb_values", environment=coco_env), declare)
    uri, auth, database = hydradb_server
    try:
        await app.update()
        (got,) = await _query(
            uri,
            auth,
            database,
            "MATCH (n:`HdNote`) RETURN n.extra AS extra, n.when AS when, "
            "n.tags AS tags, n.flag AS flag, n.score AS score, n.name AS name",
        )
        assert got["extra"] == "keep"
        assert got["when"] == "2024-05-06"
        assert got["tags"] == '["a","b"]'
        assert got["flag"] is False
        assert got["score"] == 1.5

        rows[0] = Note(
            name="n",
            extra=None,
            when=datetime.date(2024, 5, 6),
            tags=["a", "b"],
            flag=True,
            score=1.5,
        )
        await app.update()
        (got,) = await _query(
            uri,
            auth,
            database,
            "MATCH (n:`HdNote`) RETURN n.extra AS extra, n.flag AS flag",
        )
        assert got["extra"] is None
        assert got["flag"] is True
    finally:
        await _finish(hydradb_server, "HdNote")


@requires_hydradb_server
@pytest.mark.asyncio
async def test_two_labels_with_the_same_key_are_different_nodes(
    hydradb_server: tuple[str, tuple[str, str], str],
) -> None:
    @dataclass
    class Named:
        name: str

    async def declare() -> None:
        schema = await hydra.TableSchema.from_class(Named, primary_key="name")
        for label in ("HdAlpha", "HdBeta"):
            table = await coco.use_mount(
                coco.component_subpath("setup", label),
                hydra.mount_node_target,
                GRAPH,
                label,
                schema,
                primary_key="name",
            )
            table.declare_record(row=Named(name="same"))

    _provide(hydradb_server)
    app = coco.App(
        coco.AppConfig(name="hydradb_two_labels", environment=coco_env), declare
    )
    uri, auth, database = hydradb_server
    try:
        await app.update()
        ids = []
        for label in ("HdAlpha", "HdBeta"):
            (row,) = await _query(
                uri,
                auth,
                database,
                f"MATCH (n:`{label}`) RETURN n.id AS id, n.name AS name",
            )
            assert row["name"] == "same"
            ids.append(int(row["id"]))
        assert ids[0] != ids[1]
        assert ids[0] == graph_int_id("HdAlpha", "same")
    finally:
        await _finish(hydradb_server, "HdAlpha", "HdBeta")


@requires_hydradb_server
@pytest.mark.asyncio
async def test_primary_key_named_id_is_stored_as_coco_pk(
    hydradb_server: tuple[str, tuple[str, str], str],
) -> None:
    @dataclass
    class Meeting:
        id: int
        title: str

    async def declare() -> None:
        table = await coco.use_mount(
            coco.component_subpath("setup", "meeting"),
            hydra.mount_node_target,
            GRAPH,
            "HdMeeting",
            await hydra.TableSchema.from_class(Meeting, primary_key="id"),
            primary_key="id",
        )
        table.declare_record(row=Meeting(id=7, title="standup"))

    _provide(hydradb_server)
    app = coco.App(
        coco.AppConfig(name="hydradb_coco_pk", environment=coco_env), declare
    )
    uri, auth, database = hydradb_server
    try:
        await app.update()
        (row,) = await _query(
            uri,
            auth,
            database,
            "MATCH (n:`HdMeeting`) RETURN n.id AS id, n.coco_pk AS coco_pk, n.title AS title",
        )
        assert int(row["coco_pk"]) == 7
        assert row["title"] == "standup"
        assert int(row["id"]) == graph_int_id("HdMeeting", 7)
        assert int(row["id"]) != 7
    finally:
        await _finish(hydradb_server, "HdMeeting")


@requires_hydradb_server
@pytest.mark.asyncio
async def test_relationship_and_endpoint_change(
    hydradb_server: tuple[str, tuple[str, str], str],
) -> None:
    @dataclass
    class Named:
        name: str

    @dataclass
    class Edge:
        id: str
        note: str | None = None

    edges: list[tuple[str, str, Edge]] = [("a", "b", Edge(id="e1", note="first"))]

    async def declare() -> None:
        schema = await hydra.TableSchema.from_class(Named, primary_key="name")
        people = await coco.use_mount(
            coco.component_subpath("setup", "people"),
            hydra.mount_node_target,
            GRAPH,
            "HdWho",
            schema,
            primary_key="name",
        )
        for name in ("a", "b", "c"):
            people.declare_record(row=Named(name=name))
        rel = await coco.use_mount(
            coco.component_subpath("setup", "knows"),
            hydra.mount_relationship_target,
            GRAPH,
            "HD_KNOWS",
            people,
            people,
            await hydra.TableSchema.from_class(Edge, primary_key="id"),
            primary_key="id",
        )
        for src, dst, edge in edges:
            rel.declare_relationship(from_id=src, to_id=dst, record=edge)

    _provide(hydradb_server)
    app = coco.App(coco.AppConfig(name="hydradb_rels", environment=coco_env), declare)
    uri, auth, database = hydradb_server
    read = (
        "MATCH (s:`HdWho`)-[r:`HD_KNOWS`]->(d:`HdWho`) "
        "RETURN s.name AS s, d.name AS d, r.coco_key AS coco_key, r.note AS note"
    )
    try:
        await app.update()
        await app.update()
        got = await _query(uri, auth, database, read)
        assert got == [{"s": "a", "d": "b", "coco_key": "e1", "note": "first"}]

        edges[0] = ("a", "c", Edge(id="e1", note=None))
        await app.update()
        got = await _query(uri, auth, database, read)
        assert got == [{"s": "a", "d": "c", "coco_key": "e1", "note": None}]
    finally:
        await _finish(hydradb_server, "HdWho")


@requires_hydradb_server
@pytest.mark.asyncio
async def test_drop_node_table_deletes_nodes(
    hydradb_server: tuple[str, tuple[str, str], str],
) -> None:
    @dataclass
    class Named:
        name: str

    show = True

    async def declare() -> None:
        if not show:
            return
        table = await coco.use_mount(
            coco.component_subpath("setup", "drop"),
            hydra.mount_node_target,
            GRAPH,
            "HdDrop",
            await hydra.TableSchema.from_class(Named, primary_key="name"),
            primary_key="name",
        )
        table.declare_record(row=Named(name="gone"))

    _provide(hydradb_server)
    app = coco.App(
        coco.AppConfig(name="hydradb_drop_nodes", environment=coco_env), declare
    )
    uri, auth, database = hydradb_server
    try:
        await app.update()
        show = False
        await app.update()
        got = await _query(
            uri, auth, database, "MATCH (n:`HdDrop`) RETURN n.name AS name"
        )
        assert got == []
    finally:
        await _finish(hydradb_server, "HdDrop")


@requires_hydradb_server
@pytest.mark.asyncio
async def test_chunking_past_one_batch(
    hydradb_server: tuple[str, tuple[str, str], str],
) -> None:
    """1001 rows would be rejected as one UNWIND (the server cap is 1024)."""

    @dataclass
    class Named:
        name: str

    async def declare() -> None:
        table = await coco.use_mount(
            coco.component_subpath("setup", "bulk"),
            hydra.mount_node_target,
            GRAPH,
            "HdBulk",
            await hydra.TableSchema.from_class(Named, primary_key="name"),
            primary_key="name",
        )
        for i in range(1001):
            table.declare_record(row=Named(name=f"n{i}"))

    _provide(hydradb_server)
    app = coco.App(coco.AppConfig(name="hydradb_bulk", environment=coco_env), declare)
    uri, auth, database = hydradb_server
    try:
        await app.update()
        (row,) = await _query(
            uri, auth, database, "MATCH (n:`HdBulk`) RETURN count(*) AS c"
        )
        assert int(row["c"]) == 1001
    finally:
        await _finish(hydradb_server, "HdBulk")
