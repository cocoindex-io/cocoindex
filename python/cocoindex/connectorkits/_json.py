"""JSON encoding of column values, shared by the target connectors."""

from __future__ import annotations

import dataclasses
from typing import Any

from cocoindex._internal.datatype import is_pydantic_model


def json_default(value: Any) -> Any:
    """``json.dumps`` fallback for the values of a JSON column.

    A dataclass instance or a Pydantic model becomes an object keyed by field
    name. Anything else JSON has no form for becomes its ``str()``.

    ``json.dumps`` never passes a NamedTuple here: it writes any tuple as an array.
    """
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        # One level only: `json.dumps` calls back for the records inside.
        return {f.name: getattr(value, f.name) for f in dataclasses.fields(value)}
    if is_pydantic_model(type(value)):
        return value.model_dump()
    return str(value)
