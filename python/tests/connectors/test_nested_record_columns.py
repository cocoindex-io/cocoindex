"""A nested record in a JSON column is stored as a JSON object, in every connector.

Offline: takes each connector's encoder for the column from its schema.
"""

from __future__ import annotations

import dataclasses
import datetime
import importlib
import json
from typing import Any, NamedTuple

import pydantic
import pytest


class Point(NamedTuple):
    x: int
    y: int


@dataclasses.dataclass(frozen=True, slots=True)
class Address:
    street: str
    since: datetime.date | None = None


class Item(pydantic.BaseModel):
    sku: str
    ship_to: Address


@dataclasses.dataclass
class Order:
    id: str
    address: Address
    maybe: Address | None
    item: Item
    items: list[Item]
    by_name: dict[str, Address]
    point: Point
    anything: Any


_HOME = Address("1 Main", datetime.date(2024, 1, 2))
_HOME_JSON = {"street": "1 Main", "since": "2024-01-02"}
_ITEM = Item(sku="a", ship_to=_HOME)
_ITEM_JSON = {"sku": "a", "ship_to": _HOME_JSON}


async def _encode(connector: str, extra: str, column: str, value: Any) -> Any:
    pytest.importorskip(extra)
    module = importlib.import_module(f"cocoindex.connectors.{connector}")
    schema_cls = getattr(
        module, "CollectionSchema" if connector == "zvec" else "TableSchema"
    )
    schema = await schema_cls.from_class(Order, primary_key=["id"])
    encoder = schema.columns[column].encoder
    assert encoder is not None
    return json.loads(encoder(value))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("column", "value", "expected"),
    [
        ("address", _HOME, _HOME_JSON),
        ("maybe", Address("x"), {"street": "x", "since": None}),
        ("item", _ITEM, _ITEM_JSON),
        ("items", [_ITEM, _ITEM], [_ITEM_JSON, _ITEM_JSON]),
        ("by_name", {"home": _HOME}, {"home": _HOME_JSON}),
        ("point", Point(1, 2), [1, 2]),
        ("anything", {"at": [_HOME, _HOME.since]}, {"at": [_HOME_JSON, "2024-01-02"]}),
    ],
)
@pytest.mark.parametrize(
    ("connector", "extra"),
    [
        ("bigquery", "cocoindex.connectors.bigquery"),
        ("doris", "pymysql"),
        ("lancedb", "lancedb"),
        ("postgres", "asyncpg"),
        ("snowflake", "cocoindex.connectors.snowflake"),
        ("sqlite", "sqlite3"),
        ("zvec", "zvec"),
    ],
)
async def test_nested_record_is_stored_as_json(
    connector: str, extra: str, column: str, value: Any, expected: Any
) -> None:
    assert await _encode(connector, extra, column, value) == expected


@pytest.mark.asyncio
async def test_postgres_strips_nul_inside_nested_records() -> None:
    item = Item(sku="a\x00b", ship_to=Address("c\x00d"))
    assert await _encode("postgres", "asyncpg", "item", item) == {
        "sku": "ab",
        "ship_to": {"street": "cd", "since": None},
    }
