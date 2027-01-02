"""
Persistent memoization fingerprinting (implementation).

This module implements the Python-side canonicalization behind memoization
keys (user-facing behavior: docs/src/content/docs/advanced_topics/memoization_keys.mdx),
and relies on a single Rust call to hash the final canonical form into a
fixed-size fingerprint.
"""

from __future__ import annotations

import dataclasses
import functools
import math
import os
import pickle
import struct
import sys
import typing

from . import core
from .serde import (
    get_param_annotation,
    make_deserialize_fn,
    qualified_name,
    strip_non_existence_type,
)
from .typing import Fingerprintable


_KeyFn = typing.Callable[[typing.Any], typing.Any]
_StateFn = typing.Callable[[typing.Any, typing.Any], typing.Any]


class _MemoTypeRegistry(typing.NamedTuple):
    key_fn: _KeyFn | None = None
    state_fn: _StateFn | None = None
    stable_type_id: str | None = None


_memo_type_registry: dict[type, _MemoTypeRegistry] = {}


class StateFnEntry(typing.NamedTuple):
    """A state method paired with a deserializer for its ``prev_state`` parameter.

    ``deserialize_prev`` converts a ``StoredValue`` (or ``NON_EXISTENCE``) into the
    typed Python object expected by the state method.
    ``call`` is the original state method (bound to its instance).
    """

    deserialize_prev: typing.Callable[[typing.Any], typing.Any]
    call: typing.Callable[[typing.Any], typing.Any]


@functools.cache
def _make_state_deserialize_fn(
    raw_state_fn: typing.Callable[..., typing.Any],
) -> typing.Callable[[bytes | memoryview], typing.Any]:
    """Build a DeserializeFn from a state function's ``prev_state`` parameter type.

    Works for both ``__coco_memo_state__(self, prev_state)`` and registered
    ``state_fn(obj, prev_state)`` — in both cases the state type is at position 1.

    ``NonExistenceType`` is stripped from union types since it's a sentinel
    that's never serialized — only the actual state type is deserialized.
    """
    fn_label = qualified_name(raw_state_fn)
    try:
        ann = get_param_annotation(raw_state_fn, 1)
        ann = strip_non_existence_type(ann)
        return make_deserialize_fn(
            ann,
            source_label=f"prev_state param of {fn_label}()",
        )
    except Exception:
        return make_deserialize_fn(typing.Any)


def _make_state_fn_entry(
    state_fn: typing.Callable[..., typing.Any],
    raw_state_fn: typing.Callable[..., typing.Any],
) -> StateFnEntry:
    """Build a ``StateFnEntry`` pairing *state_fn* with a typed deserializer."""
    deser = _make_state_deserialize_fn(raw_state_fn)

    def _deserialize_prev(prev_state: typing.Any) -> typing.Any:
        if isinstance(prev_state, core.StoredValue):
            return prev_state.get(deser)
        return prev_state

    return StateFnEntry(deserialize_prev=_deserialize_prev, call=state_fn)


def canonical_module_name(obj: typing.Any) -> str:
    """Return ``obj.__module__``, mapping ``"__main__"`` to the entry script's basename.

    Why: ``fn.__module__`` is part of memoization keys, but the same script
    produces different module names depending on how it's invoked:

    * ``python main.py``           -> ``__main__``
    * ``cocoindex update main.py`` -> ``main`` (basename, set by the loader)
    * ``cocoindex update main``    -> ``main`` (importlib's module name)

    Canonicalizing ``__main__`` to the script's basename collapses all three to
    the same identity so memo caches are shared across them.

    Callers must pass an object that has ``__module__`` (classes, regular
    functions, lambdas, callable instances). If you're passing something looser
    like a bound method or ``functools.partial`` produced by user code, wrap
    with ``getattr(..., '__module__', None)`` at the call site instead.
    """
    mod: str = obj.__module__
    if mod == "__main__":
        main_mod = sys.modules.get("__main__")
        if main_mod is not None:
            main_file: str | None = getattr(main_mod, "__file__", None)
            if main_file:
                return os.path.splitext(os.path.basename(main_file))[0]
    return mod


class _PreviousTypeId(str):
    """A prior automatic type identity carried through the stable-ID path."""

    __slots__ = ("_identity_parts",)
    _identity_parts: tuple[str, str]

    def __new__(cls, module: str, qualname: str) -> typing.Self:
        marker = super().__new__(cls, f"{len(module)}:{module}{qualname}")
        object.__setattr__(marker, "_identity_parts", (module, qualname))
        return marker

    def __setattr__(self, name: str, value: object) -> typing.NoReturn:
        raise AttributeError(f"{type(self).__name__} is immutable")

    def __delattr__(self, name: str) -> typing.NoReturn:
        raise AttributeError(f"{type(self).__name__} is immutable")

    def __reduce__(self) -> tuple[type[_PreviousTypeId], tuple[str, str]]:
        return type(self), self._identity_parts


def prev_type_id(module: str, qualname: str) -> str:
    """Return a marker that reuses a type's prior automatic identity."""
    return _PreviousTypeId(module, qualname)


def _register_memo_type_registry(typ: type, registry: _MemoTypeRegistry) -> None:
    """Register memo configuration for one exact Python type."""
    _memo_type_registry[typ] = registry
    _type_identity_cache.clear()
    _sync_plain_canonical_form_overridden()


def _unregister_memo_type_registry(typ: type) -> None:
    """Best-effort removal of an exact-type memo registration."""
    _memo_type_registry.pop(typ, None)
    _type_identity_cache.clear()
    _sync_plain_canonical_form_overridden()


_CLASS_OBJECT_OWNER_IDENTITY: tuple[Fingerprintable, Fingerprintable] = (
    canonical_module_name(type),
    type.__qualname__,
)


# Resolved identity parts per (type, key function owner). Every registry write
# clears it; until then a type's declared ID, module and qualified name are not
# read again.
_type_identity_cache: dict[
    tuple[type, type | None], tuple[Fingerprintable, Fingerprintable]
] = {}


def _type_identity_parts(
    typ: type,
    fallback_owner: type | None = None,
) -> tuple[Fingerprintable, Fingerprintable]:
    """Return stable type ID or module+qualname type identity parts.

    The stable type ID case still returns two parts to preserve the existing
    module/qualname identity shape used by type-aware canonical forms. The
    tagged first slot keeps stable type IDs disjoint from ordinary module
    names; ``None`` fills the qualname slot.

    ``fallback_owner`` anchors the automatic module/qualname identity to the
    type that owns a registered key function selected via MRO: the runtime
    type's own declared or registered stable ID still wins, but when no stable
    ID applies the identity stays with the key function's owner type.
    """
    key = (typ, fallback_owner)
    parts = _type_identity_cache.get(key)
    if parts is None:
        parts = _type_identity_cache[key] = _resolve_type_identity_parts(
            typ, fallback_owner
        )
    return parts


def _resolve_type_identity_parts(
    typ: type, fallback_owner: type | None
) -> tuple[Fingerprintable, Fingerprintable]:
    stable_type_id = next(
        (
            vars(c)["__coco_memo_type_id__"]
            for c in typ.__mro__
            if "__coco_memo_type_id__" in vars(c)
        ),
        None,
    )
    if not isinstance(stable_type_id, str):
        for owner in typ.__mro__:
            registry = _memo_type_registry.get(owner)
            if registry is not None and registry.stable_type_id is not None:
                stable_type_id = registry.stable_type_id
                break
    if isinstance(stable_type_id, _PreviousTypeId):
        return stable_type_id._identity_parts
    if isinstance(stable_type_id, str):
        return (("__coco_memo_type_id__", stable_type_id), None)
    fallback_owner = typ if fallback_owner is None else fallback_owner
    return (
        canonical_module_name(fallback_owner),
        getattr(fallback_owner, "__qualname__", None),
    )


def _canonicalize_registered_memo_key(
    obj: object,
    owner: type,
    registry: _MemoTypeRegistry,
    _seen: dict[int, int],
    state_methods: list[StateFnEntry],
) -> Fingerprintable:
    key_fn = registry.key_fn
    assert key_fn is not None
    key = key_fn(obj)
    tag = "hook"
    if registry.state_fn is not None:
        tag = "shook"
        bound = functools.partial(registry.state_fn, obj)
        state_methods.append(_make_state_fn_entry(bound, registry.state_fn))
    # Identity resolves on the runtime type (the metaclass, for a class object),
    # so a subtype can override an inherited stable ID by declaring or
    # registering its own; the automatic identity falls back to the owner.
    identity = _type_identity_parts(type(obj), fallback_owner=owner)
    return (
        tag,
        *identity,
        _canonicalize(key, _seen, state_methods),
    )


def _canonicalize_class_object(
    cls: type,
    _seen: dict[int, int],
    state_methods: list[StateFnEntry],
) -> Fingerprintable:
    """Canonicalize a class object without invoking memo attributes on it."""

    metaclass: type = type(cls)
    for owner in metaclass.__mro__:
        if owner is object:
            break
        registry = _memo_type_registry.get(owner)
        if registry is not None and registry.key_fn is not None:
            return _canonicalize_registered_memo_key(
                cls, owner, registry, _seen, state_methods
            )

    return (
        "hook",
        *_CLASS_OBJECT_OWNER_IDENTITY,
        # This synthesized identity is already canonical; do not re-enter memo-key
        # dispatch, where a registration on ``object`` could intercept it.
        ("seq", _type_identity_parts(cls)),
    )


def _is_dataclass_instance(obj: object) -> bool:
    """Check if obj is a dataclass instance (not a class)."""
    return dataclasses.is_dataclass(obj) and not isinstance(obj, type)


def _is_namedtuple_instance(obj: object) -> bool:
    """Check if obj is a NamedTuple instance (not a class, not a plain tuple)."""
    return isinstance(obj, tuple) and hasattr(type(obj), "_fields")


def _is_pydantic_model(obj: object) -> bool:
    """Check if obj is a Pydantic v2 model instance."""
    return hasattr(obj, "__pydantic_fields__") and not isinstance(obj, type)  # type: ignore[attr-defined]


def _canonicalize_dataclass(
    obj: object,
    _seen: dict[int, int],
    state_methods: list[StateFnEntry],
) -> Fingerprintable:
    """Canonicalize a dataclass instance.

    Preserves field definition order and includes all fields.
    Format: ("dataclass", module, qualname, ((field_name, value), ...))
    """
    typ = type(obj)
    fields = dataclasses.fields(obj)  # type: ignore[arg-type]
    return (
        "dataclass",
        *_type_identity_parts(typ),
        tuple(
            (field.name, _canonicalize(getattr(obj, field.name), _seen, state_methods))
            for field in fields
        ),
    )


def _canonicalize_namedtuple(
    obj: object,
    _seen: dict[int, int],
    state_methods: list[StateFnEntry],
) -> Fingerprintable:
    """Canonicalize a NamedTuple instance.

    Includes the type identity and field names, so two NamedTuple types with
    the same values (or a plain tuple with the same values) do not collide.
    Format: ("namedtuple", module, qualname, ((field_name, value), ...))
    """
    typ = type(obj)
    field_names: tuple[str, ...] = typ._fields  # type: ignore[attr-defined]
    return (
        "namedtuple",
        *_type_identity_parts(typ),
        tuple(
            (name, _canonicalize(getattr(obj, name), _seen, state_methods))
            for name in field_names
        ),
    )


def _canonicalize_pydantic(
    obj: object,
    _seen: dict[int, int],
    state_methods: list[StateFnEntry],
) -> Fingerprintable:
    """Canonicalize a Pydantic v2 model instance.

    Includes all fields (set and unset) to ensure determinism.
    Format: ("pydantic", module, qualname, ((field_name, value), ...))
    """
    typ = type(obj)
    field_names = obj.__pydantic_fields__.keys()  # type: ignore[attr-defined]
    return (
        "pydantic",
        *_type_identity_parts(typ),
        tuple(
            (name, _canonicalize(getattr(obj, name), _seen, state_methods))
            for name in field_names
        ),
    )


class NotMemoKeyable:
    """
    Base class for objects that must not be used as memoization keys.

    Inherit from this class when an object maintains internal state that would
    make memoization semantically incorrect (e.g., generators that track call counts).

    Attempting to use a `NotMemoKeyable` instance as a memo key will raise TypeError.
    """

    __slots__ = ()

    def __coco_memo_key__(self) -> typing.NoReturn:
        raise TypeError(
            f"{type(self).__name__} cannot be used as a memoization key. "
            "This type maintains internal state that is incompatible with memoization."
        )


@typing.overload
def register_memo_type(
    typ: type,
    key_fn: _KeyFn,
    *,
    state_fn: _StateFn | None = None,
    stable_type_id: str | None = None,
) -> None: ...


@typing.overload
def register_memo_type(
    typ: type,
    key_fn: None = None,
    *,
    state_fn: None = None,
    stable_type_id: str,
) -> None: ...


def register_memo_type(
    typ: type,
    key_fn: _KeyFn | None = None,
    *,
    state_fn: _StateFn | None = None,
    stable_type_id: str | None = None,
) -> None:
    """Register a memo key function, state function, and/or stable type ID for a type.

    Key-function and stable-type-ID resolutions are MRO-aware: the most specific
    registered base type wins. Each call replaces the full registration for
    ``typ``: omitting ``stable_type_id`` clears any previous registered stable
    type ID, and omitting ``key_fn`` or passing ``None`` clears any previous
    key/state functions. ``object`` cannot take a stable type ID: through the
    MRO it would apply to every type.
    """

    if not isinstance(typ, type):
        raise TypeError(
            f"register_memo_type() expects typ to be a type, got {type(typ).__name__}"
        )
    if key_fn is None:
        if state_fn is not None:
            raise TypeError(
                "register_memo_type() state_fn requires a memo key function"
            )
        if stable_type_id is None:
            raise TypeError("register_memo_type() requires a key_fn or stable_type_id")
    elif not callable(key_fn):
        raise TypeError(
            f"register_memo_type() key_fn must be callable, got {type(key_fn).__name__}"
        )
    if state_fn is not None and not callable(state_fn):
        raise TypeError(
            "register_memo_type() state_fn must be callable, "
            f"got {type(state_fn).__name__}"
        )
    if stable_type_id is not None and not isinstance(stable_type_id, str):
        raise TypeError(
            "register_memo_type() stable_type_id must be a str, "
            f"got {type(stable_type_id).__name__}"
        )
    if stable_type_id is not None and typ is object:
        raise TypeError(
            "register_memo_type() cannot give object a stable_type_id: "
            "it would apply to every type"
        )

    _register_memo_type_registry(
        typ,
        _MemoTypeRegistry(
            key_fn=key_fn,
            state_fn=state_fn,
            stable_type_id=stable_type_id,
        ),
    )


def register_memo_key_function(
    typ: type,
    key_fn: _KeyFn,
    *,
    state_fn: _StateFn | None = None,
) -> None:
    """Shortcut for ``register_memo_type(typ, key_fn, state_fn=state_fn)``."""
    register_memo_type(typ, key_fn, state_fn=state_fn)


def register_not_memo_keyable(typ: type) -> None:
    """Register a type as not memo-keyable.

    Use this for third-party types that maintain internal state incompatible
    with memoization, but which you cannot modify to inherit from `NotMemoKeyable`.

    Example:
        import cocoindex as coco
        from some_library import StatefulGenerator

        coco.register_not_memo_keyable(StatefulGenerator)
    """

    def _raise_not_memo_keyable(obj: object) -> typing.NoReturn:
        raise TypeError(
            f"{type(obj).__name__} cannot be used as a memoization key. "
            "This type maintains internal state that is incompatible with memoization."
        )

    _register_memo_type_registry(typ, _MemoTypeRegistry(key_fn=_raise_not_memo_keyable))


def unregister_memo_type(typ: type) -> None:
    """Remove registered memo configuration for a type."""

    if isinstance(typ, type):
        _unregister_memo_type_registry(typ)


# The container types the native plain-data walker handles. A memo key function
# registered for any type in their MROs overrides their default canonical form.
_PLAIN_CONTAINER_BASES = frozenset({dict, list, tuple, object})


def _sync_plain_canonical_form_overridden() -> None:
    """Tell the native plain-data walker whether it still applies."""
    core.set_plain_canonical_form_overridden(
        any(
            _memo_type_registry[t].key_fn is not None
            for t in _PLAIN_CONTAINER_BASES & _memo_type_registry.keys()
        )
    )


def _stable_sort_key(v: Fingerprintable) -> tuple[typing.Any, ...]:
    """Return a totally-ordered key for canonical values.

    This is used to deterministically sort dict/set canonical encodings without
    relying on Python comparing heterogeneous values directly.
    """

    # Important: bool is a subclass of int; check bool first.
    if v is None:
        return (0,)
    if isinstance(v, bool):
        return (1, 1 if v else 0)
    if isinstance(v, int):
        return (2, v)
    if isinstance(v, float):
        if math.isnan(v):
            # Keep the same tag and value type (bytes) as other floats so keys
            # stay comparable when a container mixes NaN with a number; NaN
            # sorts before every float deterministically.
            return (3, b"")
        # Use IEEE-754 bytes for a deterministic ordering (including -0.0 vs 0.0).
        return (3, struct.pack("!d", v))
    if isinstance(v, str):
        return (4, v)
    if isinstance(v, (bytes, bytearray, memoryview, core.Fingerprint)):
        return (5, bytes(v))
    if isinstance(v, typing.Sequence):
        return (6, tuple(_stable_sort_key(e) for e in v))

    # For others, don't try to sort and just return a placeholder.
    return (99,)


def _canonicalize(
    obj: object,
    _seen: dict[int, int] | None,
    state_methods: list[StateFnEntry],
) -> Fingerprintable:
    # 0) Track objects on the current recursion path
    if _seen is None:
        _seen = {}

    # 1) Primitives
    if obj is None:
        return None
    if isinstance(obj, (bool, int, float, str, bytes, core.Fingerprint)):
        # bool is a subclass of int; returning as-is preserves bools correctly.
        return obj
    if isinstance(obj, (bytearray, memoryview)):
        return bytes(obj)

    # 2) Memo key dispatch. Raw class objects skip memo attributes but honor
    # explicit key registrations on their metaclass MRO.
    if isinstance(obj, type):
        return _canonicalize_class_object(obj, _seen, state_methods)

    hook = getattr(obj, "__coco_memo_key__", None)
    if hook is not None and callable(hook):
        k = hook()
        typ = type(obj)
        tag = "hook"
        state_hook = getattr(obj, "__coco_memo_state__", None)
        if state_hook is not None and callable(state_hook):
            tag = "shook"
            # raw function for type hint extraction (unbound method on class)
            raw_fn = getattr(typ, "__coco_memo_state__")
            state_methods.append(_make_state_fn_entry(state_hook, raw_fn))
        return (
            tag,
            *_type_identity_parts(typ),
            _canonicalize(k, _seen, state_methods),
        )

    for base in type(obj).__mro__:
        memo = _memo_type_registry.get(base)
        if memo is not None and memo.key_fn is not None:
            return _canonicalize_registered_memo_key(
                obj, base, memo, _seen, state_methods
            )

    # 3) Cycle tracking
    #
    # Note: we intentionally do this before branching on container types, so the
    # logic is shared and we support cyclic/self-referential structures.
    oid = id(obj)
    ordinal = _seen.get(oid)
    if ordinal is not None:
        return ("ref", ordinal)
    _seen[oid] = len(_seen)

    result: Fingerprintable

    # 4) Containers
    # NamedTuples are Sequences, but they carry a type identity and field
    # names — canonicalizing them as plain ("seq", ...) would collide with a
    # plain tuple (or another NamedTuple type) holding the same values.
    if _is_namedtuple_instance(obj):
        result = _canonicalize_namedtuple(obj, _seen, state_methods)

    elif isinstance(obj, typing.Sequence):
        result = ("seq", tuple(_canonicalize(e, _seen, state_methods) for e in obj))

    elif isinstance(obj, typing.Mapping):
        items: list[tuple[Fingerprintable, Fingerprintable]] = []
        for k, v in obj.items():
            items.append(
                (
                    _canonicalize(k, _seen, state_methods),
                    _canonicalize(v, _seen, state_methods),
                )
            )
        items.sort(key=lambda kv: (_stable_sort_key(kv[0]), _stable_sort_key(kv[1])))
        result = ("map", tuple(items))

    elif isinstance(obj, (set, frozenset)):
        elts = [_canonicalize(e, _seen, state_methods) for e in obj]
        elts.sort(key=_stable_sort_key)
        result = ("set", tuple(elts))

    # 5) Dataclass instances
    elif _is_dataclass_instance(obj):
        result = _canonicalize_dataclass(obj, _seen, state_methods)

    # 6) Pydantic v2 models
    elif _is_pydantic_model(obj):
        result = _canonicalize_pydantic(obj, _seen, state_methods)

    # 7) Fallback
    else:
        try:
            payload = pickle.dumps(obj, protocol=pickle.HIGHEST_PROTOCOL)
            # Tag to avoid colliding with user-provided raw bytes.
            result = ("pickle", payload)
        except Exception:
            raise TypeError(
                f"Unsupported type for memoization key: {type(obj)!r}. "
                "Provide __coco_memo_key__() or register a memo key function."
            ) from None

    # A completed object may be shared by a sibling without forming a cycle.
    del _seen[oid]
    return result


def _make_call_canonical(
    func: typing.Callable[..., object],
    args: tuple[object, ...],
    kwargs: dict[str, object],
    state_methods: list[StateFnEntry],
    *,
    version: str | int | None = None,
    prefix_args: tuple[object, ...] = (),
) -> Fingerprintable:
    function_identity = (
        canonical_module_name(func),
        getattr(func, "__qualname__", None),
    )
    canonical_args = tuple(
        _canonicalize(a, _seen=None, state_methods=state_methods) for a in prefix_args
    )
    canonical_args = canonical_args + tuple(
        _canonicalize(a, _seen=None, state_methods=state_methods) for a in args
    )
    canonical_kwargs = tuple(
        (k, _canonicalize(v, _seen=None, state_methods=state_methods))
        for k, v in sorted(kwargs.items())
    )
    return (
        "memo_call_v1",
        function_identity,
        version,
        canonical_args,
        canonical_kwargs,
    )


def memo_fingerprint(obj: object) -> core.Fingerprint:
    # Plain data is fingerprinted natively, to the same result as the canonical
    # form below; anything else goes through the Python canonicalizer.
    fp = core.fingerprint_plain_object(obj)
    if fp is not None:
        return fp
    # State methods are meaningless for an object-only fingerprint; collect
    # into a throwaway list so the canonicalizer signature stays uniform.
    return core.fingerprint_simple_object(
        _canonicalize(obj, _seen=None, state_methods=[])
    )


def fingerprint_call(
    func: typing.Callable[..., object],
    args: tuple[object, ...],
    kwargs: dict[str, object],
    state_methods: list[StateFnEntry],
    *,
    version: str | int | None = None,
    prefix_args: tuple[object, ...] = (),
) -> core.Fingerprint:
    """Compute the deterministic fingerprint for a function call.

    Returns a `cocoindex._internal.core.Fingerprint` object (Python wrapper around a
    stable 16-byte digest). Use `bytes(fp)` or `fp.as_bytes()` to get raw bytes.

    Any state methods discovered during canonicalization are appended to
    *state_methods* (used by the execution layer for memo state validation).
    Pass an empty list when state methods aren't needed.
    """

    call_key_obj = _make_call_canonical(
        func,
        args,
        kwargs,
        state_methods,
        version=version,
        prefix_args=prefix_args,
    )
    # One Python -> Rust call.
    return core.fingerprint_simple_object(call_key_obj)


__all__ = [
    "NotMemoKeyable",
    "prev_type_id",
    "register_memo_key_function",
    "register_memo_type",
    "register_not_memo_keyable",
    "unregister_memo_type",
    "fingerprint_call",
    "memo_fingerprint",
]
