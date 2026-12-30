"""PostgreSQL connector tests that need no live PostgreSQL instance."""

from __future__ import annotations

from typing import Any, cast

import pytest

try:
    import asyncpg  # noqa: F401

    DEPS_AVAILABLE = True
except ImportError:
    DEPS_AVAILABLE = False

pytestmark = pytest.mark.skipif(not DEPS_AVAILABLE, reason="asyncpg not installed")

if DEPS_AVAILABLE:
    from cocoindex.connectors.postgres._target import (
        _VectorIndexHandler,
        _VectorIndexSpec,
    )


def test_vector_index_tracking_record_keeps_pre_namedtuple_form() -> None:
    # The tracking record is persisted in the state store. Records written
    # before NamedTuples got their own memo fingerprint hold the plain-tuple
    # form of the spec; reconcile must keep producing that exact value, or
    # the first run after upgrading drops and rebuilds every pgvector index.
    # The pinned value is the record 1.4.0 wrote for this spec.
    handler = _VectorIndexHandler(cast(Any, None), "docs", None)
    spec = _VectorIndexSpec(
        "embedding", "cosine", "vector_cosine_ops", "hnsw", None, None, None
    )
    stored = bytes.fromhex("2cdcb5e127c279214d4b4d37c4d9d326")

    # A stored record from before the upgrade still matches: no rebuild.
    assert handler.reconcile("embedding_idx", spec, [stored], False) is None

    output = handler.reconcile("embedding_idx", spec, [bytes(16)], False)
    assert output is not None
    assert output.tracking_record == stored
