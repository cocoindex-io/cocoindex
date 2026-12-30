"""
Cypher for the HydraDB connector.

No driver and no I/O. Identifiers are validated by the caller; values bind
as ``$``-parameters. The statements are the batch shapes HydraDB 0.5.0
accepts (see ``cypher-compat.md``): a node upsert is ``MERGE`` by integer
``id`` then ``SET`` of one label and explicit properties, and a relationship
upsert is ``MATCH`` of the endpoints then ``MERGE`` of one directed type.

HydraDB rejects ``SET n += $map``, ``ON CREATE`` / ``ON MATCH``, Bolt
transactions, and a parameter value of null. Property names cannot be
parameters, so they are validated identifiers interpolated by these builders.
"""

from __future__ import annotations

import base64
import datetime
import decimal
import hashlib
import json
import math
import re
import uuid
from typing import Any, Sequence

import numpy as np

__all__ = [
    "CHUNK_SIZE",
    "IDENTIFIER_RE",
    "PK_PROPERTY",
    "REL_KEY_PROPERTY",
    "RESERVED_PROPERTIES",
    "build_node_delete",
    "build_node_id_list",
    "build_node_label",
    "build_node_remove",
    "build_node_upsert",
    "build_relationship_delete",
    "build_relationship_delete_all",
    "build_relationship_remove",
    "build_relationship_upsert",
    "PARAM_FIELDS",
    "encode_property",
    "ensure_user_identifier",
    "graph_int_id",
    "identity_owner",
    "stored_property_name",
    "validate_identifier",
]


IDENTIFIER_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")

# HydraDB admits at most 1024 rows in one UNWIND. Stay under it.
CHUNK_SIZE = 1000

# ``id`` is HydraDB's integer identity. A primary key column of that name is
# stored under ``coco_pk``; the original relationship key is stored under
# ``coco_key`` (the pattern's ``id`` is the integer hash).
PK_PROPERTY = "coco_pk"
REL_KEY_PROPERTY = "coco_key"
# Structural UNWIND fields. A user property of the same name would overwrite
# the source id, dest id, or relationship id in the parameter row.
PARAM_FIELDS = frozenset({"coco_src", "coco_dst", "coco_rid"})
RESERVED_PROPERTIES = frozenset({PK_PROPERTY, REL_KEY_PROPERTY, *PARAM_FIELDS})

_ID_MASK = (1 << 63) - 1


def validate_identifier(name: str, kind: str) -> None:
    """Reject anything that isn't ``[a-zA-Z_][a-zA-Z0-9_]*``.

    Labels and property names cannot be parameter-bound, so untrusted names
    are validated at API entry.
    """
    if not IDENTIFIER_RE.match(name):
        raise ValueError(
            f"Invalid HydraDB {kind}: {name!r}. Must match [a-zA-Z_][a-zA-Z0-9_]*."
        )


def ensure_user_identifier(name: str, kind: str) -> None:
    """Validate a name a caller chose, including the connector's reserved ones."""
    validate_identifier(name, kind)
    if name in RESERVED_PROPERTIES:
        raise ValueError(
            f"Invalid HydraDB {kind}: {name!r} is reserved. "
            f"{PK_PROPERTY!r} stores a primary key whose column is named 'id'; "
            f"{REL_KEY_PROPERTY!r} stores a relationship key."
        )


def stored_property_name(field: str) -> str:
    """The property HydraDB stores for a column.

    The integer ``id`` is the identity the connector derives, so a column
    named ``id`` is stored as ``coco_pk``. Every other column keeps its name.
    """
    if field == "id":
        return PK_PROPERTY
    return field


def _quote(name: str) -> str:
    return f"`{name}`"


def _json_default(value: Any) -> str:
    encoded = encode_property(value)
    if isinstance(encoded, str):
        return encoded
    return str(encoded)


def encode_property(value: Any) -> Any:
    """A HydraDB property value: bool, int, finite float, or string.

    ``None`` stays ``None`` (the caller omits it; a null parameter is
    rejected). Lists, dicts, tuples, and ndarrays become JSON strings.
    uuid, decimal, date, time, datetime, and timedelta become strings.
    Bytes become base64. Anything else raises ``TypeError``.
    """
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(
                f"HydraDB properties reject non-finite floats, got {value!r}."
            )
        return value
    if isinstance(value, bytes):
        return base64.b64encode(value).decode("ascii")
    if isinstance(value, np.generic):
        return encode_property(value.item())
    if isinstance(value, np.ndarray):
        return json.dumps(
            value.tolist(),
            ensure_ascii=False,
            separators=(",", ":"),
            default=_json_default,
        )
    if isinstance(value, (datetime.datetime, datetime.date, datetime.time)):
        return value.isoformat()
    if isinstance(value, datetime.timedelta):
        return str(value)
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, dict):
        return json.dumps(
            value,
            sort_keys=True,
            ensure_ascii=False,
            separators=(",", ":"),
            default=_json_default,
        )
    if isinstance(value, (list, tuple)):
        return json.dumps(
            list(value),
            ensure_ascii=False,
            separators=(",", ":"),
            default=_json_default,
        )
    raise TypeError(
        "HydraDB properties are booleans, integers, finite floats, and strings. "
        f"Lists, dicts, and arrays are stored as JSON strings. "
        f"Got {type(value).__name__}: {value!r}."
    )


def _canonical(value: Any) -> str:
    """A typed encoding of one id part, so ``1`` and ``\"1\"`` never collide."""
    encoded = encode_property(value)
    if encoded is None:
        return "n:"
    if isinstance(encoded, bool):
        return "b:1" if encoded else "b:0"
    if isinstance(encoded, int):
        return f"i:{encoded}"
    if isinstance(encoded, float):
        return f"f:{encoded!r}"
    return f"s:{encoded}"


def _length_prefixed(part: str) -> str:
    return f"{len(part.encode())}:{part};"


def identity_owner(kind: str, value: Any) -> str:
    """A collision-check label for one ``(kind, value)`` pair."""
    return f"{kind}:{_canonical(value)}"


def graph_int_id(kind: str, *key_parts: Any) -> int:
    """A stable non-negative 63-bit id for ``(kind, *key_parts)``.

    HydraDB node ids are caller-supplied and global, not per label, so the
    label (or relationship type) is part of the hash: two labels with the
    same primary key stay distinct nodes. The digest is blake2b, masked to
    63 bits so it is never negative. A collision of two different keys is
    possible and tiny (63 bits); the caller checks a batch for one before
    writing. The original key is also stored as an ordinary property.
    """
    payload = "".join(_length_prefixed(_canonical(part)) for part in (kind, *key_parts))
    digest = hashlib.blake2b(payload.encode(), digest_size=8).digest()
    return int.from_bytes(digest, "big") & _ID_MASK


def _set_clause(var: str, prop_names: Sequence[str], *, label: str | None) -> str:
    parts: list[str] = []
    if label is not None:
        parts.append(f"{var}:{_quote(label)}")
    for name in prop_names:
        quoted = _quote(name)
        parts.append(f"{var}.{quoted} = row.{quoted}")
    if not parts:
        raise ValueError("a HydraDB SET clause needs a label or a property")
    return "SET " + ", ".join(parts)


def build_node_upsert(label: str, prop_names: Sequence[str]) -> str:
    """``UNWIND $rows AS row MERGE (n {id: row.id}) SET n:Label, n.p = row.p``.

    Properties stay out of the ``MERGE`` pattern: HydraDB matches the node
    on ``id`` and rejects extra properties there. One label, set with
    ``SET``. Each property is assigned by name (``SET n += $map`` is not
    in the grammar). ``prop_names`` must be identical for every row.
    """
    validate_identifier(label, "node label")
    for name in prop_names:
        validate_identifier(name, "property name")
    if "id" in prop_names:
        raise ValueError("build_node_upsert cannot SET id; it is the integer identity.")
    return "UNWIND $rows AS row MERGE (n {id: row.id}) " + _set_clause(
        "n", prop_names, label=label
    )


def build_node_label(label: str) -> str:
    """Label-only upsert of endpoint nodes. Does not touch properties.

    Endpoint properties belong to the node table. Setting the label on an
    id that already exists leaves its properties in place (verified on
    HydraDB 0.5.0).
    """
    validate_identifier(label, "node label")
    return f"UNWIND $rows AS row MERGE (n {{id: row.id}}) SET n:{_quote(label)}"


def build_node_remove(label: str, prop_names: Sequence[str]) -> str:
    """``UNWIND $rows AS row MATCH (n:Label {id: row.id}) REMOVE n.p``.

    A null parameter is rejected, and ``SET`` of a subset leaves the other
    properties, so a cleared property is ``REMOVE``d. HydraDB 0.5.0 accepts
    this shape; ``USING-HYDRADB.md`` says an ``UNWIND MATCH`` must end in
    ``RETURN`` or ``DELETE``, and the server disagrees.
    """
    validate_identifier(label, "node label")
    if not prop_names:
        raise ValueError("build_node_remove requires at least one property")
    for name in prop_names:
        validate_identifier(name, "property name")
    removed = ", ".join(f"n.{_quote(name)}" for name in prop_names)
    return (
        f"UNWIND $rows AS row MATCH (n:{_quote(label)} {{id: row.id}}) REMOVE {removed}"
    )


def build_node_delete() -> str:
    """``UNWIND $rows AS row MATCH (n {id: row.id}) DETACH DELETE n``.

    Ids are global, so the label is not needed. ``DETACH`` drops edges
    still attached to the node. A missing id deletes nothing.
    """
    return "UNWIND $rows AS row MATCH (n {id: row.id}) DETACH DELETE n"


def build_node_id_list(label: str) -> str:
    """``MATCH (n:Label) RETURN n.id AS id`` — the ids of one node table.

    A label anchor is enough for the scan. The caller chunks the ids into
    :func:`build_node_delete`. Over Bolt there is no ``page_size``; the
    caller repeats the scan until it is empty.
    """
    validate_identifier(label, "node label")
    return f"MATCH (n:{_quote(label)}) RETURN n.id AS id"


def build_relationship_upsert(
    rel_type: str,
    from_label: str,
    to_label: str,
    prop_names: Sequence[str],
) -> str:
    """``MATCH`` the endpoints, ``MERGE`` the edge by integer ``id``, ``SET``.

    ``prop_names`` includes ``coco_key`` (the original relationship key) and
    the value properties. One type, directed, one hop. The endpoints must
    already exist; the caller upserts them with :func:`build_node_label`
    first, because this ``MATCH`` writes nothing when an endpoint is absent.
    """
    validate_identifier(rel_type, "relationship type")
    validate_identifier(from_label, "node label")
    validate_identifier(to_label, "node label")
    for name in prop_names:
        validate_identifier(name, "property name")
    if "id" in prop_names:
        raise ValueError(
            "build_relationship_upsert cannot SET id; it is the integer identity."
        )
    if REL_KEY_PROPERTY not in prop_names:
        raise ValueError(
            f"build_relationship_upsert requires {REL_KEY_PROPERTY!r} in prop_names"
        )
    return (
        "UNWIND $rows AS row "
        f"MATCH (s:{_quote(from_label)} {{id: row.coco_src}}), "
        f"(d:{_quote(to_label)} {{id: row.coco_dst}}) "
        f"MERGE (s)-[r:{_quote(rel_type)} {{id: row.coco_rid}}]->(d) "
        + _set_clause("r", prop_names, label=None)
    )


def build_relationship_delete(rel_type: str) -> str:
    """``UNWIND $rows AS row MATCH ()-[r:TYPE {coco_key: row.coco_key}]->() DELETE r``.

    Deletes by the original key, whatever the endpoints are. Run it before
    a merge when the key may already exist between other endpoints: HydraDB
    rejects ``OPTIONAL MATCH`` in a mutation, so the delete is its own
    auto-commit statement. A missing key deletes nothing.
    """
    validate_identifier(rel_type, "relationship type")
    return (
        "UNWIND $rows AS row "
        f"MATCH ()-[r:{_quote(rel_type)} {{{REL_KEY_PROPERTY}: row.{REL_KEY_PROPERTY}}}]->() "
        "DELETE r"
    )


def build_relationship_remove(rel_type: str, prop_names: Sequence[str]) -> str:
    """Clear relationship properties that the new row sets to null."""
    validate_identifier(rel_type, "relationship type")
    if not prop_names:
        raise ValueError("build_relationship_remove requires at least one property")
    for name in prop_names:
        validate_identifier(name, "property name")
    removed = ", ".join(f"r.{_quote(name)}" for name in prop_names)
    return (
        "UNWIND $rows AS row "
        f"MATCH ()-[r:{_quote(rel_type)} {{{REL_KEY_PROPERTY}: row.{REL_KEY_PROPERTY}}}]->() "
        f"REMOVE {removed}"
    )


def build_relationship_delete_all(rel_type: str) -> str:
    """``MATCH ()-[r:TYPE]->() DELETE r``.

    Drops every relationship of the type. HydraDB 0.5.0 accepts this
    statement; the endpoints stay.
    """
    validate_identifier(rel_type, "relationship type")
    return f"MATCH ()-[r:{_quote(rel_type)}]->() DELETE r"
