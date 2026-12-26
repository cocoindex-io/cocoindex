"""Tests for serialization/deserialization in cocoindex._internal.serde."""

import io
import pathlib
import pickle
import uuid
from dataclasses import dataclass
from typing import Any, NamedTuple

import msgspec.msgpack
import numpy as np
import pytest

from cocoindex._internal.serde import (
    _add_unpickle_safe_global,
    _RestrictedUnpickler,
    _SERIALIZE_BY_PICKLE_TYPES,
    _strict_pickle_dumps,
    _UNPICKLE_SAFE_GLOBALS,
    DeserializationError,
    deserialize,
    enable_strict_serialize,
    get_deserialize_fn,
    serialize,
    serialize_by_pickle,
    unpickle_safe,
)
from cocoindex.resources.schema import VectorSchema


# -- Test types (defined at module level so pickle can resolve them) ----------


@unpickle_safe
@dataclass
class _Point:
    x: float
    y: float


@unpickle_safe
class _Pair(NamedTuple):
    a: int
    b: str


@dataclass
class _Unregistered:
    value: int


@serialize_by_pickle
@dataclass
class _PickleType:
    value: int


# -- Tests --------------------------------------------------------------------


class TestBuiltinRoundtrip:
    @pytest.mark.parametrize(
        "value,type_hint",
        [
            (True, bool),
            (42, int),
            (3.14, float),
            (1 + 2j, complex),  # complex uses pickle
            ("hello", str),
            (b"bytes", bytes),
            ([1, 2, 3], list),
            ((1, 2), tuple[int, int]),
            ({"a": 1}, dict),
            (None, type(None)),
        ],
    )
    def test_builtin_types_roundtrip(self, value: object, type_hint: Any) -> None:
        assert deserialize(serialize(value), type_hint) == value

    def test_bytearray_roundtrip(self) -> None:
        # bytearray serialized via msgspec becomes bytes; use pickle for exact roundtrip
        ba = bytearray(b"ba")
        data = serialize(ba)
        # msgspec route: bytearray → bytes (acceptable)
        result = deserialize(data, bytearray)
        assert bytes(result) == bytes(ba)

    def test_set_roundtrip(self) -> None:
        # Sets are serialized as arrays by msgspec; need type hint for reconstruction
        s = {1, 2}
        assert deserialize(serialize(s), set[int]) == s

    def test_frozenset_roundtrip(self) -> None:
        fs = frozenset({1, 2})
        assert deserialize(serialize(fs), frozenset[int]) == fs


class TestStdlibRoundtrip:
    def test_pathlib_roundtrip(self) -> None:
        p = pathlib.PurePosixPath("/tmp/foo")
        assert deserialize(serialize(p)) == p

    def test_path_roundtrip(self) -> None:
        p = pathlib.Path("/tmp/bar")
        assert deserialize(serialize(p)) == p

    def test_uuid_roundtrip(self) -> None:
        u = uuid.UUID("12345678-1234-5678-1234-567812345678")
        assert deserialize(serialize(u), uuid.UUID) == u


class TestNumpyRoundtrip:
    def test_ndarray_roundtrip(self) -> None:
        arr = np.array([1.0, 2.0], dtype=np.float32)
        result = deserialize(serialize(arr))
        np.testing.assert_array_equal(result, arr)
        assert result.dtype == arr.dtype

    # cocoindex-io/cocoindex#2968: numpy pickles these via
    # multiarray._reconstruct instead of numeric._frombuffer.
    @pytest.mark.parametrize(
        "arr",
        [
            pytest.param(np.arange(6.0).reshape(2, 3)[:, :2], id="column_slice"),
            pytest.param(np.arange(6.0).reshape(2, 3)[:, 0], id="single_column"),
            pytest.param(np.arange(6.0)[::2], id="step"),
            pytest.param(np.arange(6.0)[::-1], id="reversed"),
            pytest.param(np.array(["2026-01-01"], dtype="M8[D]"), id="datetime64"),
            pytest.param(np.array([1, 2], dtype="m8[s]"), id="timedelta64"),
            pytest.param(np.array([1, "a", None], dtype=object), id="object"),
        ],
    )
    def test_reconstruct_ndarray_roundtrip(self, arr: Any) -> None:
        # Plain pickle.dumps: a record an earlier version wrote without checks.
        assert b"_reconstruct" in pickle.dumps(arr, 5)
        for data in (serialize(arr), pickle.dumps(arr, 5)):
            result = deserialize(data)
            np.testing.assert_array_equal(result, arr)
            assert result.dtype == arr.dtype

    @pytest.mark.parametrize("root", ["numpy.core", "numpy._core"])
    def test_reconstruct_registered_for_numpy_1_and_2(self, root: str) -> None:
        """A record written under numpy 1.x loads under 2.x, and vice versa."""
        reader = _RestrictedUnpickler(io.BytesIO())
        assert callable(reader.find_class(f"{root}.multiarray", "_reconstruct"))

    def test_object_array_elements_still_restricted(self) -> None:
        """The reader still checks each global inside an object array."""
        data = pickle.dumps(np.array([_Unregistered(42)], dtype=object), 5)
        with pytest.raises(DeserializationError) as exc_info:
            deserialize(data)
        assert "_Unregistered" in str(exc_info.value.__cause__)


class TestRegisteredTypes:
    def test_dataclass_roundtrip(self) -> None:
        p = _Point(1.0, 2.0)
        result = deserialize(serialize(p), _Point)
        assert result == p
        assert isinstance(result, _Point)

    def test_namedtuple_roundtrip(self) -> None:
        p = _Pair(1, "x")
        result = deserialize(serialize(p), _Pair)
        assert result == p
        assert isinstance(result, _Pair)

    def test_nested_containers_with_registered_types(self) -> None:
        data = {"key": [_Point(1.0, 2.0), _Point(3.0, 4.0)]}
        result = deserialize(serialize(data), dict[str, list[_Point]])
        assert result == data
        assert isinstance(result["key"][0], _Point)


class TestRejection:
    def test_unregistered_type_rejected(self) -> None:
        # Use pickle.dumps directly to bypass strict-serialize checking,
        # so we can test that deserialize rejects the unregistered type.
        data = pickle.dumps(_Unregistered(42))
        with pytest.raises(DeserializationError, match="Failed to deserialize pickle"):
            deserialize(data)
        # Verify the original UnpicklingError is chained
        try:
            deserialize(data)
        except DeserializationError as e:
            assert isinstance(e.__cause__, pickle.UnpicklingError)
            assert "Forbidden global" in str(e.__cause__)

    def test_forbidden_global_rejected(self) -> None:
        # pickle.dumps(os.system) on macOS/Linux produces this (posix.system)
        payload = (
            b"\x80\x04\x95\x14\x00\x00\x00\x00\x00\x00\x00"
            b"\x8c\x05posix\x94\x8c\x06system\x94\x93\x94."
        )
        with pytest.raises(DeserializationError, match="Failed to deserialize pickle"):
            deserialize(payload)


class TestInternalUnpickleSafeGlobal:
    def test_uuid_roundtrip_via_preregistration(self) -> None:
        # uuid.UUID is pre-registered centrally; verify round-trip works with type hint
        u = uuid.UUID("abcdef01-2345-6789-abcd-ef0123456789")
        assert deserialize(serialize(u), uuid.UUID) == u

    def test_add_unpickle_safe_global(self) -> None:
        # Verify the internal function registers a global that find_class can resolve
        _add_unpickle_safe_global("test_module", "test_name", str)

        assert _UNPICKLE_SAFE_GLOBALS[("test_module", "test_name")] is str


class TestSerializeByPickle:
    def test_decorator_registers_type(self) -> None:
        @serialize_by_pickle
        @dataclass
        class _TestType:
            value: int

        assert _TestType in _SERIALIZE_BY_PICKLE_TYPES
        assert (_TestType.__module__, _TestType.__qualname__) in _UNPICKLE_SAFE_GLOBALS

    def test_roundtrip(self) -> None:
        p = _PickleType(42)
        data = serialize(p)
        assert data[0] == 0x80  # pickle routing byte
        result = deserialize(data)
        assert result == p
        assert isinstance(result, _PickleType)


class TestBackwardCompat:
    def test_old_pickle_data_loads(self) -> None:
        """Old pickle-format data (starting with 0x80) should still load."""
        original = {"key": "value", "num": 42}
        old_data = pickle.dumps(original, 4)
        assert old_data[0] == 0x80
        result = deserialize(old_data)
        assert result == original


class TestNumpyScalarClasses:
    """cocoindex-io/cocoindex#2535: serde-layer handling of numpy scalar types.

    Run-1 tracking records pickled classes like ``np.float32`` as global
    references, which the restricted unpickler rejected on run 2. The fix
    allow-lists numpy scalar types so those records decode again, and makes the
    writer refuse classes the reader would reject (fail on run 1, not run 2).
    """

    def test_run1_record_with_scalar_class_decodes(self) -> None:
        """A run-1 record holding the raw ``np.float32`` class now decodes."""
        # Simulate a tracking record written by run 1 (before the fix): the
        # writer pickled the np.float32 *class* as a global reference, with no
        # checks. Wrap it exactly as the old writer did (Ext code 100).
        legacy_ext = msgspec.msgpack.Ext(100, pickle.dumps(np.float32, 5))
        payload = b"\x01" + msgspec.msgpack.encode({"dtype": legacy_ext, "size": 384})
        result = deserialize(payload, dict[str, Any])
        assert result["dtype"] is np.float32
        # Old and new records still compare equal.
        assert np.dtype("float32") == result["dtype"]

    def test_scalar_class_form_round_trip(self) -> None:
        """The ``dtype=np.float32`` class form now round-trips through serde."""
        assert deserialize(serialize(np.float32)) is np.float32
        assert deserialize(serialize(np.int64)) is np.int64

    def test_scalar_class_in_vectorschema_round_trip(self) -> None:
        """End to end: a VectorSchema holding the class form decodes via serde.

        This is the precise-typed decode path the engine uses for tracking
        records: the scalar class is coerced to ``np.dtype`` by ``_dec_hook``
        so the record loads, and it compares equal to the instance form.
        """

        schema = VectorSchema(dtype=np.float32, size=384)  # type: ignore[arg-type]
        restored = get_deserialize_fn(VectorSchema)(serialize(schema))
        assert restored == schema
        assert restored.dtype == np.dtype("float32")
        assert restored == VectorSchema(dtype=np.dtype(np.float32), size=384)

    def test_scalar_instance_still_fails_on_write(self) -> None:
        """Scalar *instances* are not picklable: fail on run 1, as on main.

        The scalar classes are allow-listed (so class-form writes and pre-fix
        records decode); instances reduce via numpy._core.multiarray.scalar,
        which is not registered, so the writer must refuse them.
        """
        with pytest.raises(NotImplementedError, match="Cannot serialize"):
            serialize(np.float32(1.5))

    def test_writer_refuses_class_reader_would_reject(self) -> None:
        """Fail on run 1: the writer refuses a class the reader would reject."""
        with pytest.raises(pickle.PicklingError, match="not registered"):
            serialize(ValueError)

    def test_writer_refuses_abstract_scalar_class(self) -> None:
        """Abstract scalar classes (np.floating, np.number, ...) are not
        registered: np.dtype() rejects them, so the writer refuses them on
        run 1 instead of the reader failing on run 2."""
        with pytest.raises(pickle.PicklingError, match="not registered"):
            serialize(np.floating)
        with pytest.raises(pickle.PicklingError, match="coco.unpickle_safe"):
            serialize(np.number)

    def test_writer_refuses_unallowlisted_class_nested(self) -> None:
        """The write-time refusal also applies to classes nested in structs."""

        @dataclass
        class _Holder:
            label: str
            obj: Any

        with pytest.raises(pickle.PicklingError, match="not registered"):
            serialize(_Holder(label="x", obj=ValueError))

    def test_strict_writer_refuses_reduce_function_reader_would_reject(self) -> None:
        """The strict check round-trips pickle bytes through the restricted reader.

        A numpy scalar instance pickles via numpy._core.multiarray.scalar,
        which the restricted reader rejects — the strict check must refuse it
        on the writing run instead.
        """
        enable_strict_serialize()
        with pytest.raises(pickle.PicklingError, match="not registered"):
            _strict_pickle_dumps(np.float32(1.5))

    def test_strict_writer_refuses_ellipsis_reader_would_reject(self) -> None:
        """Ellipsis pickles as a builtins global the restricted reader rejects,
        so the strict check refuses it too (the old guessing check wrongly
        accepted it)."""
        enable_strict_serialize()
        with pytest.raises(pickle.PicklingError, match="not registered"):
            _strict_pickle_dumps(Ellipsis)

    def test_strict_writer_accepts_registered_reduce_function(self) -> None:
        """Contiguous arrays reduce via the registered _frombuffer: writer and
        reader agree, so they keep round-tripping under strict mode."""
        enable_strict_serialize()
        arr = np.array([1.0, 2.0], dtype=np.float32)
        data = _strict_pickle_dumps(arr)  # must not raise
        result = _RestrictedUnpickler(io.BytesIO(data)).load()
        np.testing.assert_array_equal(result, arr)
        assert result.dtype == arr.dtype
