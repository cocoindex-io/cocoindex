import dataclasses
import datetime
import functools
import inspect
import io
import pathlib
import pickle
import threading
import types
import typing
import uuid
import warnings
from collections.abc import Callable
from typing import Any, TypeAlias

import msgspec.msgpack
import numpy as np


# ---------------------------------------------------------------------------
# Global registry: (module, qualname) -> Python object  (for restricted unpickle)
# ---------------------------------------------------------------------------

_UNPICKLE_SAFE_GLOBALS: dict[tuple[str, str], object] = {}

_BUILTIN_UNPICKLE_SAFE_TYPES: tuple[type, ...] = (
    bool,
    int,
    float,
    complex,
    str,
    bytes,
    bytearray,
    list,
    tuple,
    dict,
    set,
    frozenset,
    type(None),
    type,
)


def _all_subclasses(cls: type) -> list[type]:
    """Recursively collect all subclasses of a type."""
    result: list[type] = []
    for sub in cls.__subclasses__():
        result.append(sub)
        result.extend(_all_subclasses(sub))
    return result


def _is_concrete_numpy_scalar(cls: type) -> bool:
    """Check a class is one of numpy's own concrete scalar classes.

    Abstract scalar classes (``np.floating``, ``np.number``, ...) have no dtype
    of their own: numpy 2.3+ raises on ``np.dtype(np.floating)``, and older
    versions warn and return another type's dtype (``float64``). Classes from
    other packages (``ml_dtypes.bfloat16``) are left out, so the allow-list
    does not depend on what was imported before cocoindex.
    """
    if cls.__module__ != "numpy":
        return False
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        try:
            return np.dtype(cls).type is cls
        except (TypeError, ValueError):
            return False


# Concrete numpy scalar classes (e.g. np.float32), computed once and reused
# both for the reader allow-list below and for write-path decisions in _enc_hook.
_NUMPY_SCALAR_TYPES: frozenset[type] = frozenset(
    cls for cls in _all_subclasses(np.generic) if _is_concrete_numpy_scalar(cls)
)


_STDLIB_UNPICKLE_SAFE_TYPES: tuple[type, ...] = (
    pathlib.PurePath,
    *_all_subclasses(pathlib.PurePath),
    uuid.UUID,
    datetime.datetime,
    datetime.date,
    datetime.time,
    datetime.timedelta,
    datetime.timezone,
)


def _register_builtin_types() -> None:
    for t in _BUILTIN_UNPICKLE_SAFE_TYPES:
        _UNPICKLE_SAFE_GLOBALS[(t.__module__, t.__qualname__)] = t
    for t in _STDLIB_UNPICKLE_SAFE_TYPES:
        _UNPICKLE_SAFE_GLOBALS[(t.__module__, t.__qualname__)] = t

    # numpy: register reconstruct globals needed for ndarray unpickling
    _UNPICKLE_SAFE_GLOBALS[("numpy", "dtype")] = np.dtype
    _UNPICKLE_SAFE_GLOBALS[("numpy", "ndarray")] = np.ndarray
    for _dtype_sub in _all_subclasses(np.dtype):
        _UNPICKLE_SAFE_GLOBALS[(_dtype_sub.__module__, _dtype_sub.__qualname__)] = (
            _dtype_sub
        )
    # numpy scalar *classes* (e.g. np.float32): allow-listed so records that
    # pickled these as global references decode again — both records written
    # before the fix and new writes using the class form (the writer's
    # write-time check reads this same dict, so the class form keeps working).
    # Scalar *instances* (e.g. np.float32(1.0)) reduce via
    # numpy._core.multiarray.scalar, which stays unregistered — they keep
    # failing at write time, as on main. np.dtype("float32") == np.float32, so
    # old and new records still compare equal.
    for _scalar_sub in _NUMPY_SCALAR_TYPES:
        _UNPICKLE_SAFE_GLOBALS[(_scalar_sub.__module__, _scalar_sub.__qualname__)] = (
            _scalar_sub
        )
    # Functions numpy names when it pickles an ndarray: `_frombuffer` for
    # contiguous arrays, `_reconstruct` for the rest (non-contiguous views,
    # datetime64/timedelta64 and object arrays). `_reconstruct` only creates an
    # empty array; globals inside an object array still go through find_class.
    # Registered under both module paths, so records written under numpy 1.x
    # load under 2.x and vice versa.
    for _submodule, _name in (
        ("numeric", "_frombuffer"),
        ("multiarray", "_reconstruct"),
    ):
        for _root_name in ("_core", "core"):
            _module = getattr(getattr(np, _root_name, None), _submodule, None)
            _func = getattr(_module, _name, None)
            if _func is not None:
                _UNPICKLE_SAFE_GLOBALS[(f"numpy.core.{_submodule}", _name)] = _func
                _UNPICKLE_SAFE_GLOBALS[(f"numpy._core.{_submodule}", _name)] = _func
                break


_register_builtin_types()


# ---------------------------------------------------------------------------
# Pickle-serialize type set (types that MUST use pickle at top level)
# ---------------------------------------------------------------------------

_SERIALIZE_BY_PICKLE_TYPES: set[type] = set()


def _register_builtin_pickle_types() -> None:
    """Register types that must always use pickle serialization."""
    _SERIALIZE_BY_PICKLE_TYPES.add(type)
    # complex is not natively supported by msgspec
    _SERIALIZE_BY_PICKLE_TYPES.add(complex)
    # pathlib types
    _SERIALIZE_BY_PICKLE_TYPES.add(pathlib.PurePath)
    for sub in _all_subclasses(pathlib.PurePath):
        _SERIALIZE_BY_PICKLE_TYPES.add(sub)
    # numpy
    _SERIALIZE_BY_PICKLE_TYPES.add(np.ndarray)
    _SERIALIZE_BY_PICKLE_TYPES.add(np.dtype)


_register_builtin_pickle_types()


# ---------------------------------------------------------------------------
# Public registration APIs
# ---------------------------------------------------------------------------


def unpickle_safe(cls: type) -> type:
    """Mark a class as safe to unpickle. Use as a decorator."""
    _UNPICKLE_SAFE_GLOBALS[(cls.__module__, cls.__qualname__)] = cls
    return cls


def _add_unpickle_safe_global(module: str, qualname: str, obj: object) -> None:
    """Register a non-type callable as safe to unpickle (internal use only)."""
    _UNPICKLE_SAFE_GLOBALS[(module, qualname)] = obj


def _is_msgspec_native_type(cls: type) -> bool:
    """Check if a type is natively handled by msgspec (and thus bypasses enc_hook)."""
    if dataclasses.is_dataclass(cls):
        return True
    if isinstance(cls, type) and issubclass(cls, tuple) and hasattr(cls, "_fields"):
        # NamedTuple
        return True
    if isinstance(cls, type) and issubclass(cls, msgspec.Struct):
        return True
    return False


def serialize_by_pickle(cls: type) -> type:
    """Decorator: serialize this type with pickle. Auto-registers as unpickle-safe."""
    if _is_msgspec_native_type(cls):
        warnings.warn(
            f"@serialize_by_pickle on {cls.__qualname__} (a "
            f"{'dataclass' if dataclasses.is_dataclass(cls) else 'NamedTuple' if issubclass(cls, tuple) else 'msgspec.Struct'}"
            f") has no effect when nested inside another msgspec-compatible type, "
            f"because msgspec encodes these types natively and bypasses the pickle "
            f"hook. Consider restructuring the type to be fully msgspec-compatible.",
            stacklevel=2,
        )
    _SERIALIZE_BY_PICKLE_TYPES.add(cls)
    unpickle_safe(cls)
    return cls


# ---------------------------------------------------------------------------
# Restricted unpickler
# ---------------------------------------------------------------------------


class _RestrictedUnpickler(pickle.Unpickler):
    def find_class(self, module: str, name: str) -> object:
        result = _UNPICKLE_SAFE_GLOBALS.get((module, name))
        if result is None:
            raise pickle.UnpicklingError(
                f"Forbidden global during unpickling: {module}.{name}"
            )
        return result


# ---------------------------------------------------------------------------
# Strict serialization (opt-in, for use in tests)
# ---------------------------------------------------------------------------

_strict_serialize: bool = False


def enable_strict_serialize() -> None:
    """Enable strict serialization type checking (call once in test setup)."""
    global _strict_serialize
    _strict_serialize = True


# ---------------------------------------------------------------------------
# Pydantic detection (conditional — pydantic is optional)
# ---------------------------------------------------------------------------


def _is_pydantic_instance(obj: Any) -> bool:
    return hasattr(obj, "__pydantic_fields__")


def _is_pydantic_model_type(tp: Any) -> bool:
    try:
        import pydantic

        return isinstance(tp, type) and issubclass(tp, pydantic.BaseModel)
    except ImportError:
        return False


# ---------------------------------------------------------------------------
# Strict pickle dumps (round-trips the bytes through the restricted reader)
# ---------------------------------------------------------------------------


def _strict_pickle_dumps(value: Any) -> bytes:
    """Pickle with strict type validation (when enabled). Always uses protocol 5.

    The restricted unpickler is the single source of truth for what the reader
    accepts: the value is pickled, then the bytes are loaded back through
    ``_RestrictedUnpickler``. A value the reader would refuse fails here, on
    the run that writes it, instead of surfacing on a later run inside
    ``reconcile()``.
    """
    data = pickle.dumps(value, 5)
    if _strict_serialize:
        try:
            _RestrictedUnpickler(io.BytesIO(data)).load()
        except pickle.UnpicklingError as e:
            raise pickle.PicklingError(
                f"Strict serialization refused a value not registered for safe "
                f"unpickling: {e}"
            ) from e
    return data


def _raise_if_class_not_unpickle_safe(obj: Any) -> None:
    """Fail fast when pickling a class the restricted reader would reject.

    ``type`` is in ``_SERIALIZE_BY_PICKLE_TYPES``, so any class value is
    pickled as a global reference with no further checks. This one-dict-lookup
    check closes that gap (#2535): the writer refuses the class on the run
    that writes it instead of the reader failing on a later run. The full
    strict pickle round-trip stays tests-only; this keeps the production write
    path cheap.
    """
    if isinstance(obj, type):
        key = (obj.__module__, obj.__qualname__)
        if key not in _UNPICKLE_SAFE_GLOBALS:
            raise pickle.PicklingError(
                f"Type not registered for safe unpickling: "
                f"{obj.__module__}.{obj.__qualname__}. If this is your own "
                f"class, register it with coco.unpickle_safe."
            )


def _dump_pydantic(model: Any) -> Any:
    """Dump a pydantic model to data msgspec can encode.

    JSON mode turns every type pydantic knows (URLs, IP addresses, ...) into
    plain data, but decodes ``bytes`` as UTF-8. Only when that fails, dump in
    python mode, which keeps the bytes as bytes.
    """
    try:
        return model.model_dump(mode="json")
    except UnicodeDecodeError:
        return model.model_dump(mode="python")


# ---------------------------------------------------------------------------
# Serialization hooks (cross-pollination bridge)
# ---------------------------------------------------------------------------


def _enc_hook(obj: Any) -> Any:
    """Msgspec enc_hook: handles types msgspec can't encode natively."""
    # C: Quarantine pickle types (check first — explicit opt-in wins)
    if type(obj) in _SERIALIZE_BY_PICKLE_TYPES:
        _raise_if_class_not_unpickle_safe(obj)
        return msgspec.msgpack.Ext(100, _strict_pickle_dumps(obj))
    # Also pickle values whose type is allow-listed — except numpy scalar
    # *instances*: the scalar classes are allow-listed (they decode again as
    # global references, coercing to np.dtype in _dec_hook), but instances
    # reduce via numpy._core.multiarray.scalar, which stays unregistered — they
    # keep failing at write time, as on main.
    key = (type(obj).__module__, type(obj).__qualname__)
    if key in _UNPICKLE_SAFE_GLOBALS and type(obj) not in _NUMPY_SCALAR_TYPES:
        return msgspec.msgpack.Ext(100, _strict_pickle_dumps(obj))
    # B: Bridge Pydantic into msgspec
    if _is_pydantic_instance(obj):
        return _dump_pydantic(obj)
    raise NotImplementedError(f"Cannot serialize {type(obj).__name__}")


_msgspec_encoder = msgspec.msgpack.Encoder(enc_hook=_enc_hook)


# ---------------------------------------------------------------------------
# Deserialization hooks
# ---------------------------------------------------------------------------


def _ext_hook(code: int, data: memoryview) -> Any:  # type: ignore[type-arg]
    """Un-quarantine pickle inside msgspec payloads."""
    if code == 100:
        return _RestrictedUnpickler(io.BytesIO(bytes(data))).load()
    raise ValueError(f"Unknown extension code: {code}")


def _dec_hook(type_hint: Any, obj: Any) -> Any:
    """Handle custom types during msgspec decoding.

    Called when msgspec encounters a type it doesn't natively support.
    Only three cases reach here:

    1. Pydantic models — enc_hook serialized via _dump_pydantic (JSON mode,
       falling back to python mode only when JSON mode fails on non-UTF-8
       bytes), so *obj* is a dict that needs model_validate to reconstruct.
    2. Pickle-quarantined values — ext_hook already reconstructed the
       correct object; just pass through.
    3. Numpy scalar *classes* (e.g. ``np.float32``) pickled as global
       references into ``np.dtype``-annotated fields — coerced to ``np.dtype``
       so the record decodes (msgspec would otherwise reject the class with
       a ValidationError after ext_hook succeeds). This covers both records
       written before the scalar classes were allow-listed and new writes
       using the class form.
    """
    if _is_pydantic_model_type(type_hint):
        return type_hint.model_validate(obj)
    if type_hint is np.dtype and isinstance(obj, type) and obj in _NUMPY_SCALAR_TYPES:
        # Scalar classes pickled as global references — both pre-fix records
        # and current writes using the class form. Coercing to np.dtype lets
        # those records load; equality with new records still holds
        # (np.dtype("float32") == np.float32).
        return np.dtype(obj)
    return obj


# ---------------------------------------------------------------------------
# DeserializeFn: type alias and factory
# ---------------------------------------------------------------------------


class DeserializationError(Exception):
    """Raised when deserialization fails, wrapping the original exception with context."""


DeserializeFn: TypeAlias = Callable[[bytes | memoryview], Any]
"""A callable that deserializes bytes into a Python object."""


def qualified_name(fn: Any) -> str:
    """Return ``module.qualname`` for a function or method, or ``repr(fn)`` as fallback."""
    module: str | None = getattr(fn, "__module__", None)
    qualname: str | None = getattr(fn, "__qualname__", None) or getattr(
        fn, "__name__", None
    )
    if qualname is None:
        return str(repr(fn))
    if module is not None:
        return f"{module}.{qualname}"
    return qualname


def make_deserialize_fn(
    type_hint: Any,
    source_label: str | None = None,
) -> DeserializeFn:
    """Create a ``DeserializeFn`` for the given type hint.

    Returns a closure that handles routing-byte dispatch
    (``0x01`` msgspec, ``0x02`` pydantic, ``0x80`` pickle).

    The msgspec Decoder construction is attempted eagerly but is best-effort:
    if the type hint is not supported by msgspec (e.g. a union containing a
    custom type alongside non-None types), the error is captured and re-raised
    only if a ``0x01`` (msgspec) payload is actually encountered during
    deserialization.  Callers are responsible for resolving forward-reference
    type hints before calling this function.
    The Pydantic TypeAdapter is still lazy (pydantic is optional).

    *source_label* is included in error messages to identify where the type
    hint came from (e.g. ``"return type of process_file()"``).
    """
    decoder: msgspec.msgpack.Decoder | None = None  # type: ignore[type-arg]
    decoder_error: DeserializationError | None = None
    try:
        decoder = msgspec.msgpack.Decoder(
            type=type_hint, ext_hook=_ext_hook, dec_hook=_dec_hook
        )
    except Exception as e:
        hint = ""
        if isinstance(e, TypeError) and "union" in str(e).lower():
            hint = (
                " Hint: msgspec does not support union types mixing custom classes "
                "with other types (except None). Consider wrapping each variant in "
                "a tagged msgspec.Struct subclass."
            )
        decoder_error = DeserializationError(
            f"Cannot build msgspec Decoder for {type_hint!r}.{hint}"
        )
        decoder_error.__cause__ = e
    pydantic_adapter: Any = None
    pydantic_lock = threading.Lock()

    def _error_context() -> str:
        parts = [f"type_hint={type_hint!r}"]
        if source_label is not None:
            parts.append(f"source={source_label}")
        return ", ".join(parts)

    def _deserialize(data: bytes | memoryview) -> Any:
        nonlocal pydantic_adapter
        mv = memoryview(data) if not isinstance(data, memoryview) else data
        routing_byte = mv[0]

        # A: Msgspec (most common)
        if routing_byte == 0x01:
            if decoder is None:
                raise DeserializationError(
                    f"Cannot deserialize msgspec payload ({_error_context()})"
                ) from decoder_error
            try:
                return decoder.decode(mv[1:])
            except Exception as e:
                raise DeserializationError(
                    f"Failed to deserialize msgspec payload ({_error_context()})"
                ) from e

        # B: Pydantic
        if routing_byte == 0x02:
            try:
                if pydantic_adapter is None:
                    with pydantic_lock:
                        if pydantic_adapter is None:
                            import pydantic

                            pydantic_adapter = pydantic.TypeAdapter(type_hint)
                raw = msgspec.msgpack.decode(mv[1:], ext_hook=_ext_hook)
                if type_hint is Any:
                    return raw
                return pydantic_adapter.validate_python(raw)
            except Exception as e:
                raise DeserializationError(
                    f"Failed to deserialize pydantic payload ({_error_context()})"
                ) from e

        # C: Pickle (legacy and @serialize_by_pickle)
        if routing_byte == 0x80:
            try:
                return _RestrictedUnpickler(io.BytesIO(bytes(mv))).load()
            except Exception as e:
                raise DeserializationError(
                    f"Failed to deserialize pickle payload ({_error_context()})"
                ) from e

        raise DeserializationError(
            f"Unknown routing byte: {routing_byte:#x} ({_error_context()})"
        )

    return _deserialize


# ---------------------------------------------------------------------------
# Top-level serialize / deserialize
# ---------------------------------------------------------------------------


def serialize(value: Any) -> bytes:
    """Serialize a value using the routing-byte protocol (C → B → A priority)."""
    # C: Explicit pickle (user opted in — highest priority)
    if type(value) in _SERIALIZE_BY_PICKLE_TYPES:
        _raise_if_class_not_unpickle_safe(value)
        return _strict_pickle_dumps(value)

    # B: Pydantic BaseModel
    if _is_pydantic_instance(value):
        payload = msgspec.msgpack.encode(
            _dump_pydantic(value),
            enc_hook=_enc_hook,
        )
        return b"\x02" + payload

    # A: Msgspec (default for dataclasses, NamedTuples, primitives, collections)
    return b"\x01" + _msgspec_encoder.encode(value)


@functools.cache
def get_deserialize_fn(
    type_hint: Any, source_label: str | None = None
) -> DeserializeFn:
    return make_deserialize_fn(type_hint, source_label=source_label)


def deserialize(data: bytes, type_hint: Any = Any) -> Any:
    """Deserialize data using the routing-byte protocol."""
    return get_deserialize_fn(type_hint)(data)


# ---------------------------------------------------------------------------
# Type hint extraction helpers
# ---------------------------------------------------------------------------


def get_param_annotation(func: Any, position: int) -> Any:
    """Resolve the type annotation for the parameter at *position* in *func*.

    Uses ``inspect.get_annotations(eval_str=True)`` so that both
    ``from __future__ import annotations`` and explicit string annotations
    are resolved automatically.
    """
    sig = inspect.signature(func)
    params = list(sig.parameters.values())
    if position >= len(params):
        return Any
    param_name = params[position].name
    raw = inspect.get_annotations(func, eval_str=True)
    return raw.get(param_name, Any)


def strip_non_existence_type(hint: Any) -> Any:
    """Remove ``NonExistenceType`` from a union type hint.

    ``tuple[int, str] | NonExistenceType`` → ``tuple[int, str]``
    Non-union hints are returned unchanged.
    """
    from .typing import NonExistenceType

    origin = typing.get_origin(hint)
    if origin is not types.UnionType and origin is not typing.Union:
        return hint
    args = [a for a in typing.get_args(hint) if a is not NonExistenceType]
    if len(args) == 1:
        return args[0]
    if not args:
        return Any
    return typing.Union[tuple(args)]


def unwrap_element_type(hint: Any) -> Any:
    """Extract the element type ``T`` from a generic container type.

    Accepts ``Collection[T]``, ``Sequence[T]``, ``list[T]``, etc.
    Returns ``T`` if *hint* is a single-argument generic whose origin is a
    collection-like type; returns ``Any`` otherwise.
    """
    origin = typing.get_origin(hint)
    if origin is None:
        return Any
    # Check that the origin is a known collection/sequence type.
    import collections.abc

    if not (
        issubclass(origin, (list, tuple, set, frozenset))
        or issubclass(origin, (collections.abc.Collection, collections.abc.Sequence))
    ):
        return Any
    args = typing.get_args(hint)
    return args[0] if args else Any
