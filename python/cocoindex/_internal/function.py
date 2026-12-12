from __future__ import annotations

import ast
import asyncio
import contextlib
import functools
import hashlib
import importlib
import inspect
import pickle
import textwrap
import threading
import typing
from typing import (
    TYPE_CHECKING,
    Any,
    Awaitable,
    Callable,
    Concatenate,
    Coroutine,
    Generic,
    Literal,
    Mapping,
    NamedTuple,
    ParamSpec,
    Protocol,
    Self,
    TypeAlias,
    TypeVar,
    cast,
    Iterator,
    overload,
)

from cocoindex._internal.environment import Environment, get_event_loop_or_default

from . import core
from .batching import (
    BatchItemFailure,
    wrap_batch_fn_async,
    wrap_batch_fn_sync,
)
from .component_ctx import (
    ComponentContext,
    _context_var,
    _enter_component_context,
)
from .context_keys import resolve_awaitables_sync
from .data_dep import (
    DataDepValidation,
    RefreshedDataDep,
    StoredDataDep,
    decode_stored_data_deps,
    validate_data_deps_async,
    validate_data_deps_sync,
)
from .deadline import (
    DeadlineContext,
    check_cancellation as _deadline_checkpoint,
    restore as _restore_deadline,
)
from .memo_fingerprint import (
    StateFnEntry,
    canonical_module_name,
    fingerprint_call,
    memo_fingerprint,
)
from .runner import (
    Runner,
    GPUShare,
    held_share,
    on_held_share,
    runner_for_current_call,
)
from .runner import in_subprocess as _in_subprocess
from .serde import (
    DeserializeFn,
    make_deserialize_fn,
    qualified_name,
    unwrap_element_type,
)
from .typing import NOT_SET, NON_EXISTENCE, NotSetType, is_not_set

P = ParamSpec("P")
R = TypeVar("R")
R_co = TypeVar("R_co", covariant=True)
P0 = ParamSpec("P0")

# TypeVars for batched function signature transformation
T = TypeVar("T")  # Input element type
U = TypeVar("U")  # Output element type
SelfT = TypeVar("SelfT")  # For method's self parameter


AsyncCallable: TypeAlias = Callable[P, Coroutine[Any, Any, R_co]]
AnyCallable: TypeAlias = AsyncCallable[P, R_co] | Callable[P, R_co]

LogicTracking: TypeAlias = Literal["full", "self"] | None
# A batched function's rate limiter: the limiter itself, or — for a method whose
# limiter lives on the instance — a callable that receives ``self`` (``None``
# for a free function) and returns the limiter, or ``None`` for no gate.
RateLimiterSpec: TypeAlias = (
    core.RateLimiter | Callable[[Any], core.RateLimiter | None] | None
)
MemoKeyTransform: TypeAlias = Callable[[Any], Any]
MemoKeySpec: TypeAlias = Mapping[str, MemoKeyTransform | None] | None


@contextlib.contextmanager
def _deadline_context_context(
    deadline_context: DeadlineContext | None,
) -> Iterator[None]:
    if deadline_context is None:
        yield
        return
    with _restore_deadline(deadline_context):
        yield


class PreparedMemoKeySpec(NamedTuple):
    """Precompiled memo-key plan for fast runtime application."""

    positional_specs: tuple[MemoKeyTransform | None | NotSetType, ...]
    keyword_specs: dict[str, MemoKeyTransform | None]
    varargs_override: MemoKeyTransform | None | NotSetType
    varkw_override: MemoKeyTransform | None | NotSetType


# ============================================================================
# Type protocols for batched function decorators
# ============================================================================


if TYPE_CHECKING:

    class _BatchedDecorator(Protocol):
        """Protocol for batched function decorator used by @coco.fn.as_async.

        Accepts both sync and async underlying functions, since @coco.fn.as_async
        always ensures the result is async.

        Transforms:
        - Sync: Callable[[list[T]], list[U]] -> Callable[[T], Awaitable[U]]
        - Async: Callable[[list[T]], Awaitable[list[U]]] -> Callable[[T], Awaitable[U]]

        For methods (functions with self parameter), the type transformation
        is handled at runtime via descriptor protocol, but static typing is less
        precise. The decorated method will work correctly when called on an instance.
        """

        # Async standalone functions (single list[T] parameter)
        @overload
        def __call__(
            self, fn: Callable[[list[T]], Awaitable[list[U]]]
        ) -> AsyncFunction[[T], U]: ...
        # Sync standalone functions (single list[T] parameter) - still returns AsyncFunction
        @overload
        def __call__(
            self, fn: Callable[[list[T]], list[U]]
        ) -> AsyncFunction[[T], U]: ...
        # Methods with self parameter
        @overload
        def __call__(  # type: ignore[overload-overlap]
            self, fn: Callable[[SelfT, list[T]], Awaitable[list[U]]]
        ) -> AsyncFunction[[SelfT, T], U]: ...
        @overload
        def __call__(  # type: ignore[overload-overlap]
            self, fn: Callable[[SelfT, list[T]], list[U]]
        ) -> AsyncFunction[[SelfT, T], U]: ...
        def __call__(self, fn: Any) -> Any: ...


class Function(Protocol[P, R_co]):
    def _core_processor(
        self: Function[P0, R_co],
        env: Environment,
        path: core.StablePath,
        *args: P0.args,
        **kwargs: P0.kwargs,
    ) -> core.ComponentProcessor[R_co]: ...


class StateMethodsResult(NamedTuple):
    """Result of calling memo state methods.

    Both positional (argument-borne) and context-borne (change-detected context value)
    state methods flow through the same result type: their outcomes are
    aggregated into `can_reuse` / `states_changed`, while the new states are
    kept in separate slots so they can be persisted alongside the existing
    storage shape.
    """

    new_states: list[Any]
    new_context_states: dict[core.Fingerprint, list[Any]]
    can_reuse: bool
    states_changed: bool
    # Data dependencies after validation (`data_dep.DataDepValidation.refreshed`).
    # Index 4: the Rust bridge reads the handler's result positionally.
    new_data_deps: tuple[RefreshedDataDep, ...] = ()
    # Indices into `new_states` whose state function asked to be called again
    # after the function body (`MemoStateOutcome.recollect_after_run`).
    recollect: tuple[int, ...] = ()


class _StateCallResult(NamedTuple):
    prev: Any
    outcome: Any  # MemoStateOutcome


def _call_entries(
    entries: list[StateFnEntry], stored: list[Any] | None
) -> list[_StateCallResult]:
    """Call each state method once with its stored prev (or NON_EXISTENCE).

    Returns a list of :class:`_StateCallResult` with the same length and
    order as *entries*. If *stored* is length-mismatched with *entries*
    (shook-tag invariant violation), it's treated as ``None`` — force
    initial collection rather than indexing into the wrong cells.
    """
    if stored is not None and len(stored) != len(entries):
        stored = None
    results: list[_StateCallResult] = []
    for i, entry in enumerate(entries):
        prev = (
            entry.deserialize_prev(stored[i]) if stored is not None else NON_EXISTENCE
        )
        results.append(_StateCallResult(prev=prev, outcome=entry.call(prev)))
    return results


def _aggregate_results(
    results: list[_StateCallResult],
    stored_present: bool,
    can_reuse: bool,
    states_changed: bool,
) -> tuple[list[Any], bool, bool]:
    """Fold a list of results into (new_states, can_reuse, states_changed).

    ``can_reuse`` is AND-ed with each outcome's ``memo_valid``.
    ``states_changed`` is OR-ed with a per-entry equality check — only when
    a stored prev was present, i.e. not a cache-miss path.
    """
    new_states: list[Any] = []
    for r in results:
        new_states.append(r.outcome.state)
        if not r.outcome.memo_valid:
            can_reuse = False
        if stored_present and r.outcome.state != r.prev:
            states_changed = True
    return new_states, can_reuse, states_changed


def _resolve_results_awaitables_sync(
    results: list[_StateCallResult], running_loop_error_msg: str
) -> None:
    """Bridge sync state fns that returned an awaitable in place."""
    outcomes = [r.outcome for r in results]
    resolved = resolve_awaitables_sync(
        outcomes, running_loop_error_msg=running_loop_error_msg
    )
    if resolved is outcomes:
        return
    for i, val in enumerate(resolved):
        if val is not outcomes[i]:
            results[i] = results[i]._replace(outcome=val)


async def _resolve_results_awaitables_async(
    results: list[_StateCallResult],
) -> None:
    """Bridge async state fns that returned an awaitable in place."""
    awaitable_indices = [
        i for i, r in enumerate(results) if isinstance(r.outcome, Awaitable)
    ]
    if not awaitable_indices:
        return
    resolved = await asyncio.gather(*(results[i].outcome for i in awaitable_indices))
    for idx, val in zip(awaitable_indices, resolved):
        results[idx] = results[idx]._replace(outcome=val)


def _call_state_methods_sync(
    positional_entries: list[StateFnEntry],
    positional_stored: list[Any] | None,
    context_entries: list[tuple[core.Fingerprint, list[StateFnEntry]]] | None = None,
    context_stored: dict[core.Fingerprint, list[Any]] | None = None,
) -> StateMethodsResult:
    """Call state methods synchronously and return a :class:`StateMethodsResult`.

    *can_reuse* is the conjunction of all per-method ``memo_valid`` flags.
    *states_changed* is the disjunction of per-entry equality checks against
    the stored previous states (for chunks where a stored prev is present).

    If any method returns an ``Awaitable`` the awaitables are resolved:
    - Running event loop → raise (suggest ``@coco.fn.as_async``).
    - No loop → ``asyncio.run(asyncio.gather(...))``.
    """
    # Normalize empty stored-context (`{}` or `None`) to `None` so downstream
    # `is not None` checks consistently identify "cache-hit with entries."
    context_stored = context_stored if context_stored else None
    running_loop_error_msg = (
        "Memo state function returned an awaitable from a sync context "
        "with a running event loop. Use @coco.fn.as_async for the "
        "decorated function instead."
    )

    positional_results = _call_entries(positional_entries, positional_stored)
    _resolve_results_awaitables_sync(positional_results, running_loop_error_msg)

    context_results: list[tuple[core.Fingerprint, list[_StateCallResult]]] = []
    if context_entries:
        for fp, entries in context_entries:
            stored_for_fp = (
                context_stored.get(fp) if context_stored is not None else None
            )
            fp_results = _call_entries(entries, stored_for_fp)
            _resolve_results_awaitables_sync(fp_results, running_loop_error_msg)
            context_results.append((fp, fp_results))

    return _aggregate_state_results(
        positional_results,
        positional_stored is not None,
        context_results,
        context_stored,
    )


async def _call_state_methods_async(
    positional_entries: list[StateFnEntry],
    positional_stored: list[Any] | None,
    context_entries: list[tuple[core.Fingerprint, list[StateFnEntry]]] | None = None,
    context_stored: dict[core.Fingerprint, list[Any]] | None = None,
) -> StateMethodsResult:
    """Async variant of :func:`_call_state_methods_sync`."""
    context_stored = context_stored if context_stored else None

    positional_results = _call_entries(positional_entries, positional_stored)
    await _resolve_results_awaitables_async(positional_results)

    context_results: list[tuple[core.Fingerprint, list[_StateCallResult]]] = []
    if context_entries:
        for fp, entries in context_entries:
            stored_for_fp = (
                context_stored.get(fp) if context_stored is not None else None
            )
            fp_results = _call_entries(entries, stored_for_fp)
            await _resolve_results_awaitables_async(fp_results)
            context_results.append((fp, fp_results))

    return _aggregate_state_results(
        positional_results,
        positional_stored is not None,
        context_results,
        context_stored,
    )


def _aggregate_state_results(
    positional_results: list[_StateCallResult],
    positional_stored_present: bool,
    context_results: list[tuple[core.Fingerprint, list[_StateCallResult]]],
    context_stored: dict[core.Fingerprint, list[Any]] | None,
) -> StateMethodsResult:
    """Fold positional + context results into a :class:`StateMethodsResult`.

    Note on the fp-set: the current set of context fps always equals the
    stored set by construction. On cache hit, ``context_entries`` (and
    therefore ``context_results``) is built from stored fps via
    :func:`_collect_context_entries_from_stored`. On cache miss,
    ``context_stored is None`` and per-entry comparison is skipped. No
    fp-set mismatch check is needed.
    """
    new_positional, can_reuse, states_changed = _aggregate_results(
        positional_results, positional_stored_present, True, False
    )

    new_context: dict[core.Fingerprint, list[Any]] = {}
    for fp, fp_results in context_results:
        stored_present = (
            context_stored is not None and context_stored.get(fp) is not None
        )
        values, can_reuse, states_changed = _aggregate_results(
            fp_results, stored_present, can_reuse, states_changed
        )
        new_context[fp] = values

    return StateMethodsResult(
        new_states=new_positional,
        new_context_states=new_context,
        can_reuse=can_reuse,
        states_changed=states_changed,
        recollect=tuple(
            i for i, r in enumerate(positional_results) if r.outcome.recollect_after_run
        ),
    )


def _recollect_states_sync(
    entries: list[StateFnEntry], states: list[Any], indices: tuple[int, ...]
) -> list[Any]:
    """Call the state functions at *indices* again, as on a first run, and
    return *states* with their results substituted."""
    if not indices:
        return states
    fresh = _call_state_methods_sync([entries[i] for i in indices], None).new_states
    states = list(states)
    for i, state in zip(indices, fresh):
        states[i] = state
    return states


async def _recollect_states_async(
    entries: list[StateFnEntry], states: list[Any], indices: tuple[int, ...]
) -> list[Any]:
    """Async variant of :func:`_recollect_states_sync`."""
    if not indices:
        return states
    fresh = (
        await _call_state_methods_async([entries[i] for i in indices], None)
    ).new_states
    states = list(states)
    for i, state in zip(indices, fresh):
        states[i] = state
    return states


_SYNC_RUNNING_LOOP_ERROR_MSG = (
    "Memo state function returned an awaitable from a sync context "
    "with a running event loop. Use @coco.fn.as_async for the "
    "decorated function instead."
)


def _data_deps_decode_failed() -> DataDepValidation:
    return DataDepValidation(refreshed=[], can_reuse=False, states_changed=False)


def _probe_data_deps_sync(
    guard: core.FnCallMemoGuard,
    processor_ctx: core.ComponentProcessorContext,
    *,
    where: str,
) -> DataDepValidation | None:
    """Decode and validate a hit entry's stored data dependencies, against the
    verdicts of ``processor_ctx``'s operation.

    ``None`` when the entry recorded none. A decode failure (kind gone, stored
    key or state no longer deserializes) is a logged miss and calls no
    validator; a validator's exception propagates.
    """
    stored = guard.cached_data_deps
    if not stored:
        return None
    decoded = decode_stored_data_deps(stored, where=where)
    if decoded is None:
        return _data_deps_decode_failed()
    return validate_data_deps_sync(
        decoded,
        processor_ctx.data_dep_verdicts,
        running_loop_error_msg=_SYNC_RUNNING_LOOP_ERROR_MSG,
    )


async def _probe_data_deps_async(
    guard: core.FnCallMemoGuard,
    processor_ctx: core.ComponentProcessorContext,
    *,
    where: str,
) -> DataDepValidation | None:
    """Async variant of :func:`_probe_data_deps_sync`."""
    stored = guard.cached_data_deps
    if not stored:
        return None
    decoded = decode_stored_data_deps(stored, where=where)
    if decoded is None:
        return _data_deps_decode_failed()
    return await validate_data_deps_async(decoded, processor_ctx.data_dep_verdicts)


async def _validate_component_data_deps(
    validated: StateMethodsResult,
    data_deps_stored: list[StoredDataDep] | None,
    comp_ctx: core.ComponentProcessorContext,
    *,
    where: str,
) -> StateMethodsResult:
    """Fold a component entry's stored data dependencies into the state
    validation result: decode phase, then validators, against the verdicts of
    ``comp_ctx``'s operation (see ``data_dep``)."""
    if not data_deps_stored:
        return validated
    decoded = decode_stored_data_deps(data_deps_stored, where=where)
    if decoded is None:
        return validated._replace(can_reuse=False)
    dd = await validate_data_deps_async(decoded, comp_ctx.data_dep_verdicts)
    return validated._replace(
        can_reuse=validated.can_reuse and dd.can_reuse,
        states_changed=validated.states_changed or dd.states_changed,
        new_data_deps=tuple(dd.refreshed),
    )


def _refresh_hit_entry(
    guard: core.FnCallMemoGuard,
    state_result: StateMethodsResult | None,
    data_deps: DataDepValidation | None,
) -> None:
    """Refresh a hit entry whose states or data dependencies moved while
    staying valid. Unchanged parts are handed back as their stored values, so
    their bytes and fingerprints stay exactly what was stored."""
    guard.update_memo_states(
        state_result.new_states
        if state_result is not None
        else guard.cached_memo_states,
        state_result.new_context_states
        if state_result is not None
        else guard.cached_context_memo_states,
        data_deps.refreshed if data_deps is not None else None,
    )


def _data_dep_where(fn: Any) -> str:
    return f"memoized function {getattr(fn, '__qualname__', repr(fn))}"


class _ComponentStateHandling(NamedTuple):
    """What a memoized component hands the core for memo-state handling."""

    handler: Callable[..., Coroutine[Any, Any, Any]]
    # Whether the handler has initial states to collect after a miss (argument
    # state methods, or change-detected context values with state functions).
    # When false the core skips the miss-path callback: the handler is then
    # attached only to validate stored data dependencies on a hit.
    collects_initial_states: bool


def _make_component_state_handling(
    env: Environment, path: core.StablePath, state_methods: list[StateFnEntry]
) -> _ComponentStateHandling:
    """The state handler of a memoized component (sync or async).

    On a hit it validates the stored argument states, context states and data
    dependencies; on a miss it collects the initial argument and context
    states (the core calls it then only when ``collects_initial_states``).

    TODO(future simplification): make the handler hit-only by pre-computing
    the initial states at construction; see "Future simplification" in the
    memo-validation spec.
    """

    async def _state_handler(
        comp_ctx: core.ComponentProcessorContext,
        positional_stored: list[Any] | None,
        context_stored: dict[core.Fingerprint, list[Any]] | None,
        data_deps_stored: list[StoredDataDep] | None,
    ) -> StateMethodsResult:
        # Note: `_enter_component_context` creates a fresh FnCallContext and
        # joins it into comp_ctx on exit. If state functions call
        # `use_context(...)`, their observed fps flow into comp_ctx.logic_deps
        # — on cache-miss write that's correctly persisted as part of the new
        # entry's logic_deps.
        with _enter_component_context(env, path, comp_ctx):
            if context_stored is not None:
                # Cache hit: validate stored context states by calling the
                # registered state functions with their stored prev.
                context_entries = _collect_context_entries_from_stored(
                    env, context_stored
                )
                validated = await _call_state_methods_async(
                    state_methods,
                    positional_stored,
                    context_entries=context_entries,
                    context_stored=context_stored,
                )
                if validated.recollect and not validated.can_reuse:
                    raise ValueError(
                        "MemoStateOutcome.recollect_after_run is supported "
                        "for memoized functions, not for memoized components"
                    )
                if not validated.can_reuse:
                    return validated
                return await _validate_component_data_deps(
                    validated,
                    data_deps_stored,
                    comp_ctx,
                    where=f"component {path.to_string()}",
                )
            # Cache miss: look up the eager initial states for the context fps
            # observed during function execution, in a single Rust call — no
            # Python-side iteration over the logic deps set.
            new_context = comp_ctx.initial_context_memo_states()
            if state_methods:
                positional_result = await _call_state_methods_async(state_methods, None)
                new_positional = positional_result.new_states
            else:
                new_positional = []
            # can_reuse / states_changed are unread by the core on the
            # cache-miss path, so their values are conventional.
            return StateMethodsResult(
                new_states=new_positional,
                new_context_states=new_context,
                can_reuse=True,
                states_changed=False,
            )

    return _ComponentStateHandling(
        handler=_state_handler,
        collects_initial_states=bool(state_methods)
        or env.context_provider.has_any_context_state_fns(),
    )


def _collect_context_entries_from_stored(
    env: Environment,
    stored: dict[core.Fingerprint, list[Any]] | None,
) -> list[tuple[core.Fingerprint, list[StateFnEntry]]]:
    """Build `(fp, state_fns)` pairs corresponding to a stored context-state dict.

    Used on cache-hit validation: for each stored ``fp → states`` entry we
    look up the matching state functions in the env registry.

    Under the shook-tag invariant this lookup always succeeds: if the user
    had removed ``__coco_memo_state__`` from the value's type between runs,
    the canonicalization would produce a different fingerprint (``hook`` vs
    ``shook`` tag) and the entry would already have been invalidated by
    `all_contained_with_env` before we reach this point. If a stored fp has
    no registered state fns we raise — that indicates registry/state drift
    or a bug in the shook-tag machinery.
    """
    if not stored:
        return []
    provider = env.context_provider
    entries: list[tuple[core.Fingerprint, list[StateFnEntry]]] = []
    for fp in stored:
        state_fns = provider.get_context_state_fns(fp)
        if state_fns is None:
            raise RuntimeError(
                f"change fingerprint {fp} is present in a cached memo "
                "entry but has no registered state functions in the current "
                "ContextProvider — this should be unreachable under the "
                "shook-tag canonicalization invariant."
            )
        entries.append((fp, state_fns))
    return entries


def _has_self_parameter(fn: Callable[..., Any]) -> bool:
    """Check if function has 'self' as first parameter (i.e., is a method)."""
    sig = inspect.signature(fn)
    params = list(sig.parameters.values())
    if not params:
        return False
    first = params[0]
    return first.name == "self" and first.kind in (
        inspect.Parameter.POSITIONAL_ONLY,
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
    )


def _apply_memo_key(
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    memo_key_plan: PreparedMemoKeySpec | None,
) -> tuple[tuple[Any, ...], dict[str, Any]]:
    """Apply precompiled per-parameter memo-key overrides before fingerprinting.

    Positional arguments remain positional, and keyword arguments remain keyword
    arguments. Parameters absent from *memo_key_plan* pass through unchanged.
    Parameters mapped to ``None`` are excluded from the fingerprint input, and
    parameters mapped to a callable are transformed by that callable.
    """
    if memo_key_plan is None:
        return args, kwargs

    num_fixed = len(memo_key_plan.positional_specs)

    # Separate fixed positional args from varargs
    fixed_args = args[:num_fixed] if len(args) >= num_fixed else args
    varargs = args[num_fixed:] if len(args) > num_fixed else ()

    # Process fixed positional args (may exclude or transform)
    new_fixed_args: list[Any] = []
    for i, arg in enumerate(fixed_args):
        key_fn = memo_key_plan.positional_specs[i]
        if is_not_set(key_fn):
            new_fixed_args.append(arg)
        elif key_fn is None:
            continue  # Exclude this positional arg
        else:
            new_fixed_args.append(key_fn(arg))

    # Apply varargs override if present (whole *args parameter)
    if not is_not_set(memo_key_plan.varargs_override):
        if memo_key_plan.varargs_override is None:
            # Exclude entire *args
            varargs = ()
        else:
            # Transform entire *args tuple
            varargs = memo_key_plan.varargs_override(varargs)
            if not isinstance(varargs, tuple):
                raise TypeError(
                    f"memo_key transform for *args must return tuple, "
                    f"got {type(varargs).__name__}"
                )

    # Combine fixed args and varargs
    final_args = tuple(new_fixed_args) + varargs

    # Process kwargs: separate matched (keyword-only/POSITIONAL_OR_KEYWORD passed as kwarg)
    # from unmatched (extra **kwargs)
    new_kwargs: dict[str, Any] = {}
    unmatched_kwargs: dict[str, Any] = {}

    for key, value in kwargs.items():
        if key in memo_key_plan.keyword_specs:
            key_fn = memo_key_plan.keyword_specs[key]
            if key_fn is None:
                continue  # Exclude this kwarg
            new_kwargs[key] = key_fn(value)
        else:
            unmatched_kwargs[key] = value

    # Apply varkw override if present (whole **kwargs parameter)
    if not is_not_set(memo_key_plan.varkw_override):
        if memo_key_plan.varkw_override is None:
            # Exclude entire **kwargs
            unmatched_kwargs = {}
        else:
            # Transform entire unmatched kwargs dict
            transformed = memo_key_plan.varkw_override(unmatched_kwargs)
            if not isinstance(transformed, dict):
                raise TypeError(
                    f"memo_key transform for **kwargs must return dict, "
                    f"got {type(transformed).__name__}"
                )
            unmatched_kwargs = transformed

    # Merge matched and unmatched kwargs
    new_kwargs.update(unmatched_kwargs)

    return final_args, new_kwargs


def _normalize_memo_key(
    fn: Callable[..., Any], memo_key: MemoKeySpec
) -> PreparedMemoKeySpec | None:
    """Validate and compile per-parameter memo-key overrides once."""
    if memo_key is None:
        return None

    normalized = dict(memo_key)
    if not normalized:
        return None

    sig = inspect.signature(fn)
    param_names = {param.name for param in sig.parameters.values()}
    unknown = sorted(name for name in normalized if name not in param_names)
    if unknown:
        raise ValueError(
            f"Unknown memo_key parameter(s) for {qualified_name(fn)}(): "
            + ", ".join(unknown)
        )

    for name, transform in normalized.items():
        if transform is not None and not callable(transform):
            raise TypeError(
                f"memo_key[{name!r}] for {qualified_name(fn)}() must be a callable or None"
            )

    positional: list[MemoKeyTransform | None | NotSetType] = []
    varargs_override: MemoKeyTransform | None | NotSetType = NOT_SET
    varkw_override: MemoKeyTransform | None | NotSetType = NOT_SET

    for param in sig.parameters.values():
        if param.kind in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
        ):
            if param.name in normalized:
                positional.append(normalized[param.name])
            else:
                positional.append(NOT_SET)
        elif param.kind == inspect.Parameter.VAR_POSITIONAL:
            if param.name in normalized:
                varargs_override = normalized[param.name]
        elif param.kind == inspect.Parameter.VAR_KEYWORD:
            if param.name in normalized:
                varkw_override = normalized[param.name]

    return PreparedMemoKeySpec(
        tuple(positional), normalized, varargs_override, varkw_override
    )


# ============================================================================
# Sync Function
# ============================================================================


def _build_sync_core_processor(
    fn: Callable[P0, R_co],
    env: Environment,
    path: core.StablePath,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    processor_info: core.ComponentProcessorInfo,
    memo_fp: core.Fingerprint | None = None,
    logic_fp: core.Fingerprint | None = None,
    state_handling: _ComponentStateHandling | None = None,
    propagate_children_fn_logic: bool = True,
    deadline_context: DeadlineContext | None = None,
) -> core.ComponentProcessor[R_co]:
    def _build(comp_ctx: core.ComponentProcessorContext) -> R_co:
        with _deadline_context_context(deadline_context):
            with _enter_component_context(
                env,
                path,
                comp_ctx,
                propagate_children_fn_logic=propagate_children_fn_logic,
                logic_fp=logic_fp,
            ):
                result = fn(*args, **kwargs)
                return result

    return core.ComponentProcessor.new_sync(
        _build,
        processor_info,
        memo_fp,
        state_handling.handler if state_handling is not None else None,
        collects_initial_states=state_handling is None
        or state_handling.collects_initial_states,
    )


def _strip_docstring(body: list[ast.stmt]) -> None:
    """Remove leading docstring from a function/class body in-place."""
    if (
        body
        and isinstance(body[0], ast.Expr)
        and isinstance(body[0].value, ast.Constant)
        and isinstance(body[0].value.value, str)
    ):
        body.pop(0)


def _compute_logic_fingerprint(
    fn: Callable[..., Any],
    *,
    version: int | None = None,
    deps: Any = None,
) -> core.Fingerprint:
    """Compute a fingerprint from the function's canonical AST.

    Uses AST instead of raw source text so that comment, whitespace,
    formatting, and docstring changes do not cause false cache invalidations.
    Falls back to bytecode hashing when source is unavailable.

    When *version* is provided, it is used as the canonical representation
    instead of the AST — bumping version forces re-execution.

    The fully-qualified module + qualname is always included so that
    identical function bodies in different modules don't collide.

    When *deps* is not ``None``, it is canonicalized via the memoization-key
    pipeline and its fingerprint is folded into the payload, so changing the
    value invalidates the result just like a code change does.
    """
    if version is not None:
        canonical = f"<version>({version})"
    else:
        try:
            source = textwrap.dedent(inspect.getsource(fn))
            tree = ast.parse(source)
            for node in ast.walk(tree):
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    node.decorator_list = []
                    _strip_docstring(node.body)
            canonical = ast.dump(tree, include_attributes=False, annotate_fields=True)
        except (OSError, SyntaxError):
            canonical = f"<bytecode>{hashlib.sha256(fn.__code__.co_code).hexdigest()}"
    payload = f"{canonical_module_name(fn)}.{fn.__qualname__}\n{canonical}"
    if deps is not None:
        # Use an explicit stable encoding (hex of the 16-byte digest) rather
        # than Fingerprint.__str__ — the deps fingerprint ends up embedded in
        # the logic fingerprint that's persisted in memo entries, and we don't
        # want any future change to the Fingerprint Display impl to silently
        # reshape every cached entry that uses deps=. Hex matches the
        # `<bytecode>` fallback above (`hashlib.sha256(...).hexdigest()`).
        payload += f"\n<deps>{memo_fingerprint(deps).as_bytes().hex()}"
    return core.fingerprint_str(payload)


class SyncFunction(Function[P, R_co]):
    """Sync function with optional memoization.

    Does not support batching or runner — those require an async interface
    and produce AsyncFunction (via @coco.fn.as_async).
    """

    __slots__ = (
        "_fn",
        "_memo",
        "_memo_key",
        "_processor_info",
        "_logic_fp",
        "_logic_tracking",
        "_return_deserializer",
        "_return_deserializer_lock",
    )

    _fn: Callable[P, R_co]
    _memo: bool
    _memo_key: PreparedMemoKeySpec | None
    _processor_info: core.ComponentProcessorInfo
    _logic_fp: core.Fingerprint | None
    _logic_tracking: LogicTracking
    _return_deserializer: DeserializeFn | None
    _return_deserializer_lock: threading.Lock

    def __init__(
        self,
        fn: Callable[P, R_co],
        *,
        memo: bool,
        memo_key: MemoKeySpec = None,
        version: int | None = None,
        logic_tracking: LogicTracking = "full",
        deps: Any = None,
    ):
        if logic_tracking is None and deps is not None:
            raise ValueError(
                "deps= requires logic_tracking to be enabled; with "
                "logic_tracking=None the function's logic is not tracked at "
                "all, so the deps value would be silently ignored."
            )
        self._fn = fn
        self._memo = memo
        self._memo_key = _normalize_memo_key(fn, memo_key)
        self._processor_info = core.ComponentProcessorInfo(fn.__qualname__)
        self._logic_tracking = logic_tracking
        self._return_deserializer = None
        self._return_deserializer_lock = threading.Lock()

        if logic_tracking is not None:
            self._logic_fp = _compute_logic_fingerprint(fn, version=version, deps=deps)
            core.register_logic_fingerprint(self._logic_fp)
        else:
            self._logic_fp = None

    @property
    def _resolved_return_deserializer(self) -> DeserializeFn:
        if self._return_deserializer is None:
            with self._return_deserializer_lock:
                if self._return_deserializer is None:
                    try:
                        hint = typing.get_type_hints(self._fn).get("return", Any)
                    except Exception:
                        hint = Any
                    self._return_deserializer = make_deserialize_fn(
                        hint,
                        source_label=f"return type of {qualified_name(self._fn)}()",
                    )
        return self._return_deserializer

    def __del__(self) -> None:
        fp = getattr(self, "_logic_fp", None)
        if fp is not None:
            core.unregister_logic_fingerprint(fp)

    # Copying returns this same object, as `copy` does for plain functions. A
    # distinct copy would share `_logic_fp` without having registered it, so its
    # `__del__` would release the registration this object holds.
    def __copy__(self) -> Self:
        return self

    def __deepcopy__(self, memo: dict[int, Any]) -> Self:
        return self

    # Pickles by name, like a plain function (and like `AsyncFunction`), so a
    # `@coco.fn` function can be passed as an argument to a memoized function:
    # the memo-key pipeline's fallback pickles argument values.
    def __reduce__(self) -> tuple[Any, ...]:
        return SyncFunction._unpickle, (self._fn.__module__, self._fn.__qualname__)

    @staticmethod
    def _unpickle(module_name: str, qualname: str) -> SyncFunction[P, R_co]:
        module = importlib.import_module(module_name)
        return functools.reduce(getattr, qualname.split("."), module)  # type: ignore[arg-type]

    @overload
    def __get__(self, instance: None, owner: type) -> SyncFunction[P, R_co]: ...
    @overload
    def __get__(
        self: SyncFunction[Concatenate[SelfT, P0], R_co],
        instance: SelfT,
        owner: type[SelfT] | None = None,
    ) -> _BoundSyncMethod[SelfT]: ...
    def __get__(
        self, instance: SelfT | None, owner: type | None = None
    ) -> _BoundSyncMethod[SelfT] | SyncFunction[P, R_co]:
        """Descriptor protocol for method binding."""
        if instance is None:
            return self
        return _BoundSyncMethod(self, instance)  # type: ignore[arg-type]

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R_co:
        _deadline_checkpoint()
        # In subprocess, execute the raw function directly (no memo)
        if _in_subprocess():
            result = self._fn(*args, **kwargs)
            _deadline_checkpoint()
            return result

        # Outside any component context (e.g. a direct standalone call), run the raw
        # function with no memoization — mirroring the async `__call__` path below. Use
        # the non-raising getter so this is a graceful fallback, not an error.
        parent_ctx = _context_var.get(None)
        if parent_ctx is None:
            result = self._fn(*args, **kwargs)
            _deadline_checkpoint()
            return result

        def _call_in_context(
            ctx: core.FnCallContext, *, in_memo_fn: bool = False
        ) -> R_co:
            context = parent_ctx._with_fn_call_ctx(ctx, in_memo_fn=in_memo_fn)
            tok = _context_var.set(context)
            try:
                return self._fn(*args, **kwargs)
            finally:
                _context_var.reset(tok)

        # Create the fn call context (and record this function's own logic fp)
        # BEFORE the memo probe, mirroring the async path: the `finally` below
        # joins it into the parent unconditionally, so even a cache hit reports
        # this function's logic fp upward. Otherwise a caller's memo entry
        # re-stored after a hit would lose the dep and a later code change to
        # this function would go undetected.
        propagate = self._logic_tracking == "full"
        fn_ctx = core.FnCallContext(propagate_children_fn_logic=propagate)
        if self._logic_fp is not None:
            fn_ctx.add_fn_logic_dep(self._logic_fp)
        try:
            if self._memo and not parent_ctx._in_batch_body:
                state_methods: list[StateFnEntry] = []
                memo_args: tuple[Any, ...] = args  # type: ignore[assignment]
                memo_kwargs: dict[str, Any] = kwargs  # type: ignore[assignment]
                if self._memo_key:
                    memo_args, memo_kwargs = _apply_memo_key(
                        memo_args, memo_kwargs, self._memo_key
                    )
                memo_fp = fingerprint_call(
                    self._fn, memo_args, memo_kwargs, state_methods=state_methods
                )
                guard = core.reserve_memoization(
                    parent_ctx._core_processor_ctx, memo_fp
                )
                env = parent_ctx._env
                try:
                    # Check if cached result is still valid
                    use_cache = False
                    memo_states_for_resolve: list[Any] | None = None
                    recollect: tuple[int, ...] = ()
                    context_states_for_resolve: (
                        dict[core.Fingerprint, list[Any]] | None
                    ) = None
                    if guard.is_cached:
                        use_cache = True
                        stored_context_states = guard.cached_context_memo_states
                        context_entries = _collect_context_entries_from_stored(
                            env, stored_context_states
                        )
                        state_result: StateMethodsResult | None = None
                        if state_methods or context_entries:
                            state_result = _call_state_methods_sync(
                                state_methods,
                                guard.cached_memo_states,
                                context_entries=context_entries,
                                context_stored=stored_context_states,
                            )
                            if not state_result.can_reuse:
                                use_cache = False
                                # Positional state methods are derived from args
                                # (same across runs), so the validation result is
                                # safe to reuse on the re-execution path.
                                memo_states_for_resolve = state_result.new_states
                                recollect = state_result.recollect
                                # Context state is re-collected fresh from fn_ctx
                                # below — re-execution may observe a different set
                                # of change-detection context fps than the stored entry,
                                # and validation only covers the stored set.
                        # Data dependencies the entry recorded (`use_data_dep`):
                        # validated only when the states still allow a reuse.
                        data_deps = (
                            _probe_data_deps_sync(
                                guard,
                                parent_ctx._core_processor_ctx,
                                where=_data_dep_where(self._fn),
                            )
                            if use_cache
                            else None
                        )
                        if data_deps is not None and not data_deps.can_reuse:
                            use_cache = False
                        if use_cache and (
                            (state_result is not None and state_result.states_changed)
                            or (data_deps is not None and data_deps.states_changed)
                        ):
                            _refresh_hit_entry(guard, state_result, data_deps)

                    if use_cache:
                        _deadline_checkpoint()
                        parent_ctx._core_fn_call_ctx.join_child_memo(memo_fp)
                        # The hit skips re-declaring this entry's target states,
                        # so its provider-generation deps must ride into the
                        # caller's memo entry explicitly.
                        guard.join_cached_target_provider_deps(
                            parent_ctx._core_fn_call_ctx
                        )
                        # The hit skips the body, so the frame joined into the
                        # caller below would carry only this function's own fp:
                        # re-offer what the entry recorded beneath it (it rides
                        # to the component entry regardless of modes — see the
                        # core method).
                        guard.join_cached_logic_deps(fn_ctx)
                        guard.join_cached_data_deps(fn_ctx)
                        assert guard.cached_value is not None
                        return cast(
                            R_co,
                            guard.cached_value.get(self._resolved_return_deserializer),
                        )

                    # Execute (cache miss or stale states)
                    ret = _call_in_context(fn_ctx, in_memo_fn=True)
                    _deadline_checkpoint()
                    # Positional: collect only if not already set (cache-miss path).
                    # Context: look up eager initial states from the Rust
                    # registry in a single call — no state fn calls on cache
                    # miss, and Rust iterates `context_change_deps` without
                    # snapshotting it through Python.
                    if memo_states_for_resolve is None and state_methods:
                        initial = _call_state_methods_sync(state_methods, None)
                        memo_states_for_resolve = initial.new_states
                    elif memo_states_for_resolve is not None:
                        memo_states_for_resolve = _recollect_states_sync(
                            state_methods, memo_states_for_resolve, recollect
                        )
                    fresh_context_states = fn_ctx.initial_context_memo_states(
                        env._core_env
                    )
                    if fresh_context_states:
                        context_states_for_resolve = fresh_context_states
                    if guard.resolve(
                        fn_ctx,
                        ret,
                        memo_states_for_resolve,
                        context_states_for_resolve,
                    ):
                        parent_ctx._core_fn_call_ctx.join_child_memo(memo_fp)
                    return ret
                finally:
                    guard.close()
            else:
                result = _call_in_context(fn_ctx, in_memo_fn=parent_ctx._in_memo_fn)
                _deadline_checkpoint()
                return result
        finally:
            parent_ctx._core_fn_call_ctx.join_child(fn_ctx)

    async def as_async(self, *args: P.args, **kwargs: P.kwargs) -> R_co:
        """Call this sync function wrapped in async (runs via asyncio.to_thread)."""
        return await asyncio.to_thread(self, *args, **kwargs)

    def _core_processor(
        self: SyncFunction[P0, R_co],
        env: Environment,
        path: core.StablePath,
        *args: P0.args,
        **kwargs: P0.kwargs,
    ) -> core.ComponentProcessor[R_co]:
        return self._core_processor_with_deadline(env, path, args, kwargs, None)

    def _core_processor_with_deadline(
        self: SyncFunction[P0, R_co],
        env: Environment,
        path: core.StablePath,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        deadline_context: DeadlineContext | None,
    ) -> core.ComponentProcessor[R_co]:
        state_methods: list[StateFnEntry] = []
        memo_fp: core.Fingerprint | None = None
        if self._memo:
            memo_args: tuple[Any, ...] = args  # type: ignore[assignment]
            memo_kwargs: dict[str, Any] = kwargs  # type: ignore[assignment]
            if self._memo_key:
                memo_args, memo_kwargs = _apply_memo_key(
                    memo_args, memo_kwargs, self._memo_key
                )
            memo_fp = fingerprint_call(
                self._fn,
                memo_args,
                memo_kwargs,
                state_methods=state_methods,
            )
        # Attached for every memoized component: a stored entry may carry data
        # dependencies (`use_data_dep`) with no argument or context states, and
        # only the handler can validate them on a hit.
        state_handling = (
            _make_component_state_handling(env, path, state_methods)
            if memo_fp is not None
            else None
        )

        return _build_sync_core_processor(
            self._fn,
            env,
            path,
            args,
            kwargs,
            self._processor_info,
            memo_fp,
            self._logic_fp,
            state_handling,
            propagate_children_fn_logic=self._logic_tracking == "full",
            deadline_context=deadline_context,
        )


class _BoundSyncMethod(Generic[SelfT]):
    """Bound method wrapper for SyncFunction."""

    __slots__ = ("_func", "_instance")

    def __init__(
        self, func: SyncFunction[Concatenate[SelfT, ...], Any], instance: SelfT
    ):
        self._func = func
        self._instance = instance

    # Picklable (function by name, instance by value) like `_BoundAsyncMethod`,
    # so a bound `@coco.fn` method can be a memoized function's argument.
    def __reduce__(self) -> tuple[Any, ...]:
        return _BoundSyncMethod, (self._func, self._instance)

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self._func(self._instance, *args, **kwargs)

    def _core_processor(
        self, env: Environment, path: core.StablePath, *args: Any, **kwargs: Any
    ) -> core.ComponentProcessor[Any]:
        return self._func._core_processor(env, path, self._instance, *args, **kwargs)

    def _core_processor_with_deadline(
        self,
        env: Environment,
        path: core.StablePath,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        deadline_context: DeadlineContext | None,
    ) -> core.ComponentProcessor[Any]:
        return self._func._core_processor_with_deadline(
            env, path, (self._instance, *args), kwargs, deadline_context
        )

    async def as_async(self, *args: Any, **kwargs: Any) -> Any:
        """Call this bound sync method wrapped in async (runs via asyncio.to_thread)."""
        return await asyncio.to_thread(self, *args, **kwargs)


# ============================================================================
# Async Function
# ============================================================================


def _build_async_core_processor(
    fn: AsyncCallable[P0, R_co],
    env: Environment,
    path: core.StablePath,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    processor_info: core.ComponentProcessorInfo,
    memo_fp: core.Fingerprint | None = None,
    logic_fp: core.Fingerprint | None = None,
    state_handling: _ComponentStateHandling | None = None,
    propagate_children_fn_logic: bool = True,
    deadline_context: DeadlineContext | None = None,
) -> core.ComponentProcessor[R_co]:
    async def _build(comp_ctx: core.ComponentProcessorContext) -> R_co:
        with _deadline_context_context(deadline_context):
            with _enter_component_context(
                env,
                path,
                comp_ctx,
                propagate_children_fn_logic=propagate_children_fn_logic,
                logic_fp=logic_fp,
            ):
                result = await fn(*args, **kwargs)
                return result

    return core.ComponentProcessor.new_async(
        _build,
        processor_info,
        memo_fp,
        state_handling.handler if state_handling is not None else None,
        collects_initial_states=state_handling is None
        or state_handling.collects_initial_states,
    )


# Cache for expensive self objects in subprocess (keyed by pickle bytes).
# This avoids re-initializing objects like SentenceTransformerEmbedder
# (which loads models) on every subprocess call.
_self_obj_cache: dict[bytes, Any] = {}
_self_obj_cache_lock = threading.Lock()


class _BoundAsyncMethod(Generic[SelfT]):
    """Bound method wrapper for AsyncFunction with batching/runner."""

    __slots__ = ("_func", "_instance")

    def __init__(
        self, func: AsyncFunction[Concatenate[SelfT, ...], Any], instance: SelfT
    ):
        self._func = func
        self._instance = instance

    def __reduce__(self) -> tuple[Any, ...]:
        return _BoundAsyncMethod._unpickle, (
            self._func,
            pickle.dumps(self._instance, protocol=pickle.HIGHEST_PROTOCOL),
        )

    async def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return await self._func(self._instance, *args, **kwargs)

    def _core_processor(
        self, env: Environment, path: core.StablePath, *args: Any, **kwargs: Any
    ) -> core.ComponentProcessor[Any]:
        return self._func._core_processor(env, path, self._instance, *args, **kwargs)

    def _core_processor_with_deadline(
        self,
        env: Environment,
        path: core.StablePath,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        deadline_context: DeadlineContext | None,
    ) -> core.ComponentProcessor[Any]:
        return self._func._core_processor_with_deadline(
            env, path, (self._instance, *args), kwargs, deadline_context
        )

    async def as_async(self, *args: Any, **kwargs: Any) -> Any:
        """Call this bound async method (same as __call__)."""
        return await self(*args, **kwargs)

    async def _execute_orig_async_fn(self, *args: Any, **kwargs: Any) -> Any:
        return await self._func._execute_orig_async_fn(self._instance, *args, **kwargs)

    def _execute_orig_sync_fn(self, *args: Any, **kwargs: Any) -> Any:
        return self._func._execute_orig_sync_fn(self._instance, *args, **kwargs)

    @staticmethod
    def _unpickle(
        func: AsyncFunction[Concatenate[SelfT, ...], Any], self_obj_bytes: bytes
    ) -> _BoundAsyncMethod[SelfT]:
        with _self_obj_cache_lock:
            self_obj = _self_obj_cache.get(self_obj_bytes, None)
            if self_obj is None:
                self_obj = pickle.loads(self_obj_bytes)
                _self_obj_cache[self_obj_bytes] = self_obj
        return _BoundAsyncMethod(func, self_obj)


class _BatcherSlot(Generic[R]):
    """A batcher plus a count of in-flight calls currently sharing it.

    A batcher is kept in `_batchers` only while at least one call is in flight,
    so concurrent calls with the same key batch together. Once the last call
    drains (see `_release_batcher`), the slot is removed. This keeps idle
    batchers from accumulating, and — since the key embeds `id(self_obj)` —
    avoids reusing a stale batcher for a new object that happens to land on the
    same `id` after the previous one was garbage-collected.
    """

    __slots__ = ("batcher", "in_flight", "queue_key")

    batcher: core.Batcher[Any, R]
    in_flight: int
    # The key of the shared queue in `_queues` the batcher uses, if any.
    queue_key: object | None

    def __init__(self, batcher: core.Batcher[Any, R], queue_key: object | None) -> None:
        self.batcher = batcher
        self.in_flight = 0
        self.queue_key = queue_key


class _QueueSlot:
    """A queue shared by the batchers of one function that differ only in the
    environment their calls come from, plus a count of those batchers."""

    __slots__ = ("queue", "num_batchers")

    queue: core.BatchQueue
    num_batchers: int

    def __init__(self) -> None:
        self.queue = core.BatchQueue()
        self.num_batchers = 0


class _BatchCall(NamedTuple):
    """One call submitted to a batcher: its item, and the context of the
    component it was made in (``None`` outside any component). The calls one
    batcher takes were all made in components of one environment, or all
    outside any component."""

    caller_ctx: ComponentContext | None
    item: Any


@contextlib.contextmanager
def _batch_body_frame(
    calls: list[_BatchCall], *, propagate_children_fn_logic: bool
) -> Iterator[list[Any]]:
    """Run a batched body for ``calls`` under a frame of its own; yields their
    items.

    The batcher runs the body in a task of its own, outside every caller's
    component, where a ``@coco.fn`` it calls would run untracked and
    ``coco.use_context()`` would raise. The body serves calls from many
    components, so it acts on none of them: it runs under a frame of its own,
    which stands in for the frame of each call (``propagate_children_fn_logic``
    is the function's own flag) and is joined into each of them as its body's.
    """
    items = [call.item for call in calls]
    caller_ctx = calls[0].caller_ctx
    if caller_ctx is None:
        yield items
        return
    body_fn_ctx = core.FnCallContext(
        propagate_children_fn_logic=propagate_children_fn_logic
    )
    tok = _context_var.set(caller_ctx._for_batch_body(body_fn_ctx))
    try:
        yield items
    finally:
        _context_var.reset(tok)
        for call in calls:
            assert call.caller_ctx is not None
            call.caller_ctx._core_fn_call_ctx.join_body_shared(body_fn_ctx)


class AsyncFunction(Function[P, R_co]):
    """Async function with optional memoization and batching/runner support."""

    __slots__ = (
        "_orig_async_fn",
        "_orig_sync_fn",
        "_fn_is_async",
        "_memo",
        "_memo_key",
        "_processor_info",
        "_logic_fp",
        "_logic_tracking",
        "_batching",
        "_max_batch_size",
        "_max_in_flight",
        "_rate_limiter",
        "_runner",
        "_has_self",
        "_batchers",
        "_batchers_lock",
        "_queues",
        "_return_deserializer",
        "_return_deserializer_lock",
    )

    _orig_async_fn: AsyncCallable[..., Any] | None
    _orig_sync_fn: Callable[..., Any] | None
    _memo: bool
    _memo_key: PreparedMemoKeySpec | None
    _processor_info: core.ComponentProcessorInfo
    _logic_fp: core.Fingerprint | None
    _logic_tracking: LogicTracking
    _batching: bool
    _max_batch_size: int | None
    _max_in_flight: int | None
    _rate_limiter: RateLimiterSpec
    _runner: Runner | None
    _has_self: bool
    _return_deserializer: DeserializeFn | None
    _return_deserializer_lock: threading.Lock

    _batchers: dict[object, _BatcherSlot[R_co]]
    _batchers_lock: threading.Lock
    # Shared queues of `_batchers`, by their key; guarded by `_batchers_lock`.
    _queues: dict[object, _QueueSlot]

    def __init__(
        self,
        async_fn: AsyncCallable[..., Any] | None,
        sync_fn: Callable[..., Any] | None,
        *,
        memo: bool,
        memo_key: MemoKeySpec = None,
        batching: bool = False,
        max_batch_size: int | None = None,
        max_in_flight: int | None = None,
        rate_limiter: RateLimiterSpec = None,
        runner: Runner | None = None,
        version: int | None = None,
        logic_tracking: LogicTracking = "full",
        deps: Any = None,
    ) -> None:
        fn = async_fn or sync_fn
        if fn is None:
            raise ValueError("Either async_fn or sync_fn must be provided")
        if max_in_flight is not None:
            if not batching:
                raise ValueError("max_in_flight requires batching=True")
            if max_in_flight < 1:
                raise ValueError(
                    f"max_in_flight must be a positive integer, got {max_in_flight}"
                )
        if rate_limiter is not None:
            if not batching:
                raise ValueError("rate_limiter requires batching=True")
            if not isinstance(rate_limiter, core.RateLimiter) and not callable(
                rate_limiter
            ):
                raise TypeError(
                    "rate_limiter must be a RateLimiter or a callable returning "
                    f"one, got {type(rate_limiter).__name__}"
                )
        if logic_tracking is None and deps is not None:
            raise ValueError(
                "deps= requires logic_tracking to be enabled; with "
                "logic_tracking=None the function's logic is not tracked at "
                "all, so the deps value would be silently ignored."
            )
        self._orig_async_fn = async_fn
        self._orig_sync_fn = sync_fn
        self._memo = memo
        self._memo_key = _normalize_memo_key(fn, memo_key)
        self._processor_info = core.ComponentProcessorInfo(fn.__qualname__)
        self._logic_tracking = logic_tracking
        self._return_deserializer = None
        self._return_deserializer_lock = threading.Lock()

        if logic_tracking is not None:
            self._logic_fp = _compute_logic_fingerprint(fn, version=version, deps=deps)
            core.register_logic_fingerprint(self._logic_fp)
        else:
            self._logic_fp = None
        self._batching = batching
        self._max_batch_size = max_batch_size
        self._max_in_flight = max_in_flight
        self._rate_limiter = rate_limiter
        self._runner = runner
        self._has_self = _has_self_parameter(fn) if (batching or runner) else False
        self._batchers = {}
        self._batchers_lock = threading.Lock()
        self._queues = {}

    @property
    def _resolved_return_deserializer(self) -> DeserializeFn:
        if self._return_deserializer is None:
            with self._return_deserializer_lock:
                if self._return_deserializer is None:
                    fn = self._orig_async_fn or self._orig_sync_fn
                    assert fn is not None
                    try:
                        hint = typing.get_type_hints(fn).get("return", Any)
                    except Exception:
                        hint = Any
                    # For batched functions, the return type is list[U] but
                    # individual memoized values are U. Unwrap the element type.
                    if self._batching and hint is not Any:
                        hint = unwrap_element_type(hint)
                    self._return_deserializer = make_deserialize_fn(
                        hint,
                        source_label=f"return type of {qualified_name(fn)}()",
                    )
        return self._return_deserializer

    def __del__(self) -> None:
        fp = getattr(self, "_logic_fp", None)
        if fp is not None:
            core.unregister_logic_fingerprint(fp)

    # Same as `SyncFunction.__copy__`. Without these, `copy` would fall back to
    # `__reduce__`, whose module/qualname lookup fails for a function defined in
    # a local scope and returns the undecorated function when it was decorated
    # under another name.
    def __copy__(self) -> Self:
        return self

    def __deepcopy__(self, memo: dict[int, Any]) -> Self:
        return self

    @property
    def _any_fn(self) -> AnyCallable[P, R_co]:
        if self._orig_async_fn is not None:
            return self._orig_async_fn
        else:
            assert self._orig_sync_fn is not None
            return self._orig_sync_fn

    def __reduce__(self) -> tuple[Any, ...]:
        fn = (
            self._orig_async_fn
            if self._orig_async_fn is not None
            else self._orig_sync_fn
        )
        assert fn is not None
        return AsyncFunction._unpickle, (fn.__module__, fn.__qualname__)

    @staticmethod
    def _unpickle(module_name: str, qualname: str) -> AsyncFunction[P, R_co]:
        module = importlib.import_module(module_name)
        return functools.reduce(getattr, qualname.split("."), module)  # type: ignore[arg-type]

    @overload
    def __get__(self, instance: None, owner: type) -> AsyncFunction[P, R_co]: ...
    @overload
    def __get__(
        self: AsyncFunction[Concatenate[SelfT, P0], R_co],
        instance: SelfT,
        owner: type[SelfT] | None = None,
    ) -> _BoundAsyncMethod[SelfT]: ...
    def __get__(
        self, instance: SelfT | None, owner: type | None = None
    ) -> _BoundAsyncMethod[SelfT] | AsyncFunction[P, R_co]:
        """Descriptor protocol for method binding (only for batching/runner)."""
        if instance is None:
            return self
        return _BoundAsyncMethod(self, instance)  # type: ignore[arg-type]

    async def as_async(self, *args: P.args, **kwargs: P.kwargs) -> R_co:
        """Call this async function (same as __call__)."""
        return await self(*args, **kwargs)

    async def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R_co:
        """Core implementation."""
        _deadline_checkpoint()

        parent_ctx = _context_var.get(None)
        guard: core.FnCallMemoGuard | None = None
        memo_fp: core.Fingerprint | None = None
        propagate = self._logic_tracking == "full"
        fn_ctx = core.FnCallContext(propagate_children_fn_logic=propagate)
        if self._logic_fp is not None:
            fn_ctx.add_fn_logic_dep(self._logic_fp)
        state_methods: list[StateFnEntry] = []

        try:
            # Check memo (when enabled and context available)
            memo_states_for_resolve: list[Any] | None = None
            recollect: tuple[int, ...] = ()
            context_states_for_resolve: dict[core.Fingerprint, list[Any]] | None = None
            if self._memo and parent_ctx is not None and not parent_ctx._in_batch_body:
                env = parent_ctx._env
                async_memo_args: tuple[Any, ...] = args  # type: ignore[assignment]
                async_memo_kwargs: dict[str, Any] = kwargs  # type: ignore[assignment]
                if self._memo_key:
                    async_memo_args, async_memo_kwargs = _apply_memo_key(
                        async_memo_args, async_memo_kwargs, self._memo_key
                    )
                memo_fp = fingerprint_call(
                    self._any_fn,
                    async_memo_args,
                    async_memo_kwargs,
                    state_methods=state_methods,
                )
                guard = await core.reserve_memoization_async(
                    parent_ctx._core_processor_ctx, memo_fp
                )
                if guard.is_cached:
                    # Check if cached result is still valid
                    use_cache = True
                    stored_context_states = guard.cached_context_memo_states
                    context_entries = _collect_context_entries_from_stored(
                        env, stored_context_states
                    )
                    state_result: StateMethodsResult | None = None
                    if state_methods or context_entries:
                        state_result = await _call_state_methods_async(
                            state_methods,
                            guard.cached_memo_states,
                            context_entries=context_entries,
                            context_stored=stored_context_states,
                        )
                        if not state_result.can_reuse:
                            use_cache = False
                            # Positional states are stable across runs (same
                            # args ⇒ same state method list) — safe to reuse.
                            memo_states_for_resolve = state_result.new_states
                            recollect = state_result.recollect
                            # Context states are re-collected fresh from fn_ctx
                            # below: re-execution may observe a different set
                            # of change-detection context fps than the stored entry.
                    # Data dependencies the entry recorded (`use_data_dep`):
                    # validated only when the states still allow a reuse.
                    data_deps = (
                        await _probe_data_deps_async(
                            guard,
                            parent_ctx._core_processor_ctx,
                            where=_data_dep_where(self._any_fn),
                        )
                        if use_cache
                        else None
                    )
                    if data_deps is not None and not data_deps.can_reuse:
                        use_cache = False
                    if use_cache and (
                        (state_result is not None and state_result.states_changed)
                        or (data_deps is not None and data_deps.states_changed)
                    ):
                        _refresh_hit_entry(guard, state_result, data_deps)
                    if use_cache:
                        _deadline_checkpoint()
                        parent_ctx._core_fn_call_ctx.join_child_memo(memo_fp)
                        # The hit skips re-declaring this entry's target states,
                        # so its provider-generation deps must ride into the
                        # caller's memo entry explicitly.
                        guard.join_cached_target_provider_deps(
                            parent_ctx._core_fn_call_ctx
                        )
                        # The hit skips the body, so the frame joined into the
                        # caller below would carry only this function's own fp:
                        # re-offer what the entry recorded beneath it (it rides
                        # to the component entry regardless of modes — see the
                        # core method).
                        guard.join_cached_logic_deps(fn_ctx)
                        guard.join_cached_data_deps(fn_ctx)
                        assert guard.cached_value is not None
                        return cast(
                            R_co,
                            guard.cached_value.get(self._resolved_return_deserializer),
                        )

            # Execute (no memo, cache miss, or stale states)
            if parent_ctx is None:
                async_ctx = core.AsyncContext(get_event_loop_or_default())
                result = await self._execute(async_ctx, *args, **kwargs)
            else:
                comp_ctx = parent_ctx._with_fn_call_ctx(
                    fn_ctx, in_memo_fn=guard is not None or parent_ctx._in_memo_fn
                )
                tok = _context_var.set(comp_ctx)
                try:
                    result = await self._execute(
                        parent_ctx._env.async_context, *args, **kwargs
                    )
                finally:
                    _context_var.reset(tok)
            _deadline_checkpoint()

            # Resolve memo if guard is held
            if guard is not None:
                assert parent_ctx is not None
                env = parent_ctx._env
                # Positional: only re-collect if validation didn't already set
                # it (cache-miss path). Context: look up eager initial states
                # via a single Rust call — iterates the fn_ctx's change deps
                # and reads the env registry directly.
                if memo_states_for_resolve is None and state_methods:
                    initial = await _call_state_methods_async(state_methods, None)
                    memo_states_for_resolve = initial.new_states
                elif memo_states_for_resolve is not None:
                    memo_states_for_resolve = await _recollect_states_async(
                        state_methods, memo_states_for_resolve, recollect
                    )
                fresh_context_states = fn_ctx.initial_context_memo_states(env._core_env)
                if fresh_context_states:
                    context_states_for_resolve = fresh_context_states
                if guard.resolve(
                    fn_ctx,
                    result,
                    memo_states_for_resolve,
                    context_states_for_resolve,
                ):
                    assert memo_fp is not None
                    parent_ctx._core_fn_call_ctx.join_child_memo(memo_fp)

            return result
        finally:
            if guard is not None:
                guard.close()
            if parent_ctx is not None:
                parent_ctx._core_fn_call_ctx.join_child(fn_ctx)

    async def _execute(
        self,
        async_ctx: core.AsyncContext,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> R_co:
        """Execute via batcher/runner."""
        if not self._is_scheduled:
            if self._orig_async_fn is not None:
                return await self._orig_async_fn(*args, **kwargs)  # type: ignore
            else:
                assert self._orig_sync_fn is not None
                return await asyncio.to_thread(self._orig_sync_fn, *args, **kwargs)

        if self._has_self:
            if len(args) < 1:
                raise ValueError("Expected self argument")
            self_obj = args[0]
            actual_args = args[1:]
        else:
            self_obj = None
            actual_args = args

        if not self._batching:
            # A runner's body serves one call, so it runs in this call's task, as
            # the body of a function without a runner does.
            assert self._runner is not None
            call_runner = runner_for_current_call(self._runner)
            bound_fn_obj = self.__get__(self_obj)
            if self._orig_async_fn is not None:
                result = await call_runner.run(
                    bound_fn_obj._execute_orig_async_fn, *actual_args, **kwargs
                )
            else:
                result = await call_runner.run_sync_fn(
                    bound_fn_obj._execute_orig_sync_fn, *actual_args, **kwargs
                )
            _deadline_checkpoint()
            return result  # type: ignore[no-any-return]

        if len(actual_args) < 1:
            raise ValueError("Expected at least one input argument")
        input_val = actual_args[0]
        extra_args = tuple(actual_args[1:])
        extra_kwargs = dict(kwargs)

        caller_ctx = _context_var.get(None)
        runner = (
            runner_for_current_call(self._runner) if self._runner is not None else None
        )
        batcher_key, batcher = self._acquire_batcher(
            async_ctx,
            caller_ctx._env if caller_ctx is not None else None,
            # Without a runner, the body runs on the GPU share its calls were
            # made on, if any. A GPU runner takes its own share out of the
            # caller's (see `runner_for_current_call`); a runner of another
            # kind runs the body as it decides, outside the share.
            held_share() if runner is None else None,
            runner,
            self_obj,
            extra_args,
            extra_kwargs,
        )
        try:
            result = await batcher.run(_BatchCall(caller_ctx, input_val))
            _deadline_checkpoint()
        finally:
            self._release_batcher(batcher_key)
        # After a RetryWithSmallerBatch split, a failed sub-batch delivers its
        # error as a per-item sentinel through the output list (the batcher
        # itself only supports whole-batch errors). Unwrap it here so only the
        # affected callers see the failure.
        if isinstance(result, BatchItemFailure):
            raise result.error
        return result

    async def _execute_orig_async_fn(self, *args: Any, **kwargs: Any) -> Any:
        assert self._orig_async_fn is not None
        return await self._orig_async_fn(*args, **kwargs)

    def _execute_orig_sync_fn(self, *args: Any, **kwargs: Any) -> Any:
        assert self._orig_sync_fn is not None
        return self._orig_sync_fn(*args, **kwargs)

    def _create_batch_runner_fn(
        self,
        runner: Runner | None,
        self_obj: Any,
        extra_args: tuple[Any, ...],
        extra_kwargs: dict[str, Any] | None = None,
    ) -> AnyCallable[[list[Any]], list[R_co]]:
        """Create the batch execution function.

        Returns an async function, or a sync one for Batcher.new_sync.
        Handles both sync and async underlying functions.
        """
        if extra_kwargs is None:
            extra_kwargs = {}

        if runner is not None:
            # Choose appropriate callable and runner method based on underlying fn type
            bound_fn_obj = self.__get__(self_obj)
            batch_callable, runner_run = (
                (bound_fn_obj._execute_orig_async_fn, runner.run)
                if self._orig_async_fn is not None
                else (bound_fn_obj._execute_orig_sync_fn, runner.run_sync_fn)
            )

            async def runner_batch_fn_async(inputs: list[Any]) -> list[R_co]:
                return await runner_run(  # type: ignore[no-any-return]
                    batch_callable, inputs, *extra_args, **extra_kwargs
                )

            return runner_batch_fn_async

        # No runner - use local closures (no pickling needed)

        # User function is a batch function: list[T] -> list[R]
        if self_obj is None:
            if not extra_args and not extra_kwargs:
                return self._any_fn  # type: ignore
            if (orig_async_fn := self._orig_async_fn) is not None:

                async def batch_fn_async_extra(inputs: list[Any]) -> list[Any]:
                    return await orig_async_fn(inputs, *extra_args, **extra_kwargs)  # type: ignore

                return batch_fn_async_extra
            else:
                orig_sync_fn = self._orig_sync_fn
                assert orig_sync_fn is not None
                return lambda inputs: orig_sync_fn(inputs, *extra_args, **extra_kwargs)  # type: ignore
        if (orig_async_fn := self._orig_async_fn) is not None:

            async def batch_fn_async_self(inputs: list[Any]) -> list[Any]:
                return await orig_async_fn(  # type: ignore[no-any-return]
                    self_obj, inputs, *extra_args, **extra_kwargs
                )

            return batch_fn_async_self
        else:
            orig_sync_fn = self._orig_sync_fn
            assert orig_sync_fn is not None
            return lambda inputs: orig_sync_fn(
                self_obj, inputs, *extra_args, **extra_kwargs
            )  # type: ignore

    @property
    def _is_scheduled(self) -> bool:
        """Whether this function uses batching or runner."""
        return self._batching or self._runner is not None

    def _get_batcher_key(
        self,
        env: Environment | None,
        gpu_share: GPUShare | None,
        runner: Runner | None,
        self_obj: Any,
        extra_args: tuple[Any, ...],
        extra_kwargs: tuple[tuple[str, Any], ...],
    ) -> object:
        """Key for batcher lookup. With ``env`` and ``runner`` None, also the
        key of the queue the function's batchers on ``gpu_share``, for
        ``self_obj`` and these extra arguments, share (see `_queues`)."""
        env_id = id(env) if env is not None else None
        if self_obj is not None:
            return (
                id(self._any_fn),
                env_id,
                gpu_share,
                runner,
                id(self_obj),
                extra_args,
                extra_kwargs,
            )
        else:
            return (
                id(self._any_fn),
                env_id,
                gpu_share,
                runner,
                extra_args,
                extra_kwargs,
            )

    def _acquire_batcher(
        self,
        async_ctx: core.AsyncContext,
        env: Environment | None,
        gpu_share: GPUShare | None,
        runner: Runner | None,
        self_obj: Any,
        extra_args: tuple[Any, ...] = (),
        extra_kwargs: dict[str, Any] | None = None,
    ) -> tuple[object, core.Batcher[Any, R_co]]:
        """Get or create the batcher for this function/self combination, and
        mark one more in-flight call against it. Only a batched function has
        batchers.

        ``env`` is the environment of the component the call is made in
        (``None`` outside any component). A call shares a batch only with calls
        made in components of the same environment, or, made outside any
        component, only with other such calls: a batched body reads context
        values from its calls' environment.

        ``gpu_share`` is the GPU share a call to a function without a runner is
        made on, if any: the body runs on it, so a GPU function the body calls
        takes its share out of it. Calls on different shares never share a
        batch, nor a queue: a batch on one share must never wait behind one on
        another, which may be waiting for the GPU the first share holds.
        ``runner`` is the runner the call runs on, from
        `runner_for_current_call`: a GPU function called inside another gets a
        batcher of its own on its caller's share.

        The caller MUST pair this with `_release_batcher(batcher_key)` once its
        `batcher.run()` completes, so the batcher is dropped when idle.
        """
        if extra_kwargs is None:
            extra_kwargs = {}
        extra_kwargs_key = tuple(sorted(extra_kwargs.items()))
        batcher_key = self._get_batcher_key(
            env, gpu_share, runner, self_obj, extra_args, extra_kwargs_key
        )
        with self._batchers_lock:
            slot = self._batchers.get(batcher_key, None)
            if slot is None:
                if runner is not None:
                    # Share the runner's queue, so the batches of every function
                    # on the runner aggregate and run one after another.
                    #
                    # Known limitation: this serializes batches through the
                    # shared queue, so concurrent batches cannot use multiple
                    # GPUs. Fixing this requires a queue design that allows
                    # partial batches to run in parallel — a trade-off between
                    # batch size (GPU utilization) and parallelism (latency).
                    # Tracked as future work.
                    slot = _BatcherSlot(
                        self._create_batcher(
                            async_ctx,
                            runner.get_queue(),
                            None,
                            runner,
                            self_obj,
                            extra_args,
                            extra_kwargs,
                        ),
                        None,
                    )
                else:
                    # Batchers that differ only in the environment share one
                    # queue, so `max_in_flight` bounds the function's batches
                    # wherever its calls come from, on each GPU share.
                    queue_key = self._get_batcher_key(
                        None, gpu_share, None, self_obj, extra_args, extra_kwargs_key
                    )
                    queue_slot = self._queues.get(queue_key)
                    new_queue_slot = queue_slot is None
                    if queue_slot is None:
                        queue_slot = _QueueSlot()
                    batcher = self._create_batcher(
                        async_ctx,
                        queue_slot.queue,
                        gpu_share,
                        None,
                        self_obj,
                        extra_args,
                        extra_kwargs,
                    )
                    # Counted only once the batcher exists, so a failure above
                    # leaves no queue behind.
                    if new_queue_slot:
                        self._queues[queue_key] = queue_slot
                    queue_slot.num_batchers += 1
                    slot = _BatcherSlot(batcher, queue_key)
                self._batchers[batcher_key] = slot
            slot.in_flight += 1
            return batcher_key, slot.batcher

    def _release_batcher(self, batcher_key: object) -> None:
        """Mark one in-flight call done; drop the batcher once it goes idle,
        and its shared queue once no batcher uses it."""
        with self._batchers_lock:
            slot = self._batchers[batcher_key]
            slot.in_flight -= 1
            if slot.in_flight == 0:
                del self._batchers[batcher_key]
                if slot.queue_key is not None:
                    queue_slot = self._queues[slot.queue_key]
                    queue_slot.num_batchers -= 1
                    if queue_slot.num_batchers == 0:
                        del self._queues[slot.queue_key]

    def _resolve_rate_limiter(self, self_obj: Any) -> core.RateLimiter | None:
        """The limiter this batcher's batches take a token from: the one given
        at decoration, or the one its callable form returns for ``self_obj``
        (the bound ``self`` for a method, ``None`` for a free function)."""
        if self._rate_limiter is None:
            return None
        if isinstance(self._rate_limiter, core.RateLimiter):
            return self._rate_limiter
        limiter = self._rate_limiter(self_obj)
        if limiter is not None and not isinstance(limiter, core.RateLimiter):
            raise TypeError(
                "rate_limiter callable must return a RateLimiter or None, "
                f"got {type(limiter).__name__}"
            )
        return limiter

    def _create_batcher(
        self,
        async_ctx: core.AsyncContext,
        queue: core.BatchQueue,
        gpu_share: GPUShare | None,
        runner: Runner | None,
        self_obj: Any,
        extra_args: tuple[Any, ...],
        extra_kwargs: dict[str, Any],
    ) -> core.Batcher[Any, R_co]:
        batch_runner_fn = self._create_batch_runner_fn(
            runner, self_obj, extra_args, extra_kwargs
        )
        options = core.BatchingOptions(
            max_batch_size=self._max_batch_size,
            max_in_flight=self._max_in_flight,
            rate_limiter=self._resolve_rate_limiter(self_obj),
        )
        propagate = self._logic_tracking == "full"
        # RetryWithSmallerBatch raised by the body splits the batch and retries
        # the halves, each under a frame joined into its own calls only. The
        # failed attempt's frame is still joined into every call it served, so
        # what it read can only invalidate more, never less.
        if inspect.iscoroutinefunction(batch_runner_fn):
            async_body = batch_runner_fn

            async def run_async(calls: list[_BatchCall]) -> list[Any]:
                with (
                    on_held_share(gpu_share),
                    _batch_body_frame(
                        calls, propagate_children_fn_logic=propagate
                    ) as items,
                ):
                    return await async_body(items)  # type: ignore[no-any-return]

            return core.Batcher.new_async(
                queue, options, wrap_batch_fn_async(run_async), async_ctx
            )
        sync_body = batch_runner_fn

        def run_sync(calls: list[_BatchCall]) -> list[Any]:
            with (
                on_held_share(gpu_share),
                _batch_body_frame(
                    calls, propagate_children_fn_logic=propagate
                ) as items,
            ):
                return sync_body(items)  # type: ignore[return-value]

        return core.Batcher.new_sync(
            queue, options, wrap_batch_fn_sync(run_sync), async_ctx
        )

    def _core_processor(
        self,
        env: Environment,
        path: core.StablePath,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> core.ComponentProcessor[R_co]:
        return self._core_processor_with_deadline(env, path, args, kwargs, None)

    def _core_processor_with_deadline(
        self,
        env: Environment,
        path: core.StablePath,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        deadline_context: DeadlineContext | None,
    ) -> core.ComponentProcessor[R_co]:
        state_methods: list[StateFnEntry] = []
        memo_fp: core.Fingerprint | None = None
        if self._memo:
            async_proc_args: tuple[Any, ...] = args  # type: ignore[assignment]
            async_proc_kwargs: dict[str, Any] = kwargs  # type: ignore[assignment]
            if self._memo_key:
                async_proc_args, async_proc_kwargs = _apply_memo_key(
                    async_proc_args, async_proc_kwargs, self._memo_key
                )
            memo_fp = fingerprint_call(
                self._any_fn,
                async_proc_args,
                async_proc_kwargs,
                state_methods=state_methods,
                prefix_args=(path,),
            )

        # See SyncFunction._core_processor: attached for every memoized component.
        state_handling = (
            _make_component_state_handling(env, path, state_methods)
            if memo_fp is not None
            else None
        )

        propagate = self._logic_tracking == "full"
        if self._is_scheduled:
            async_ctx = env.async_context
            return _build_async_core_processor(
                lambda *args, **kwargs: self._execute(async_ctx, *args, **kwargs),
                env,
                path,
                args,
                kwargs,
                self._processor_info,
                memo_fp,
                self._logic_fp,
                state_handling,
                propagate_children_fn_logic=propagate,
                deadline_context=deadline_context,
            )

        orig_async_fn = self._orig_async_fn
        if orig_async_fn is not None:
            return _build_async_core_processor(
                orig_async_fn,
                env,
                path,
                args,
                kwargs,
                self._processor_info,
                memo_fp,
                self._logic_fp,
                state_handling,
                propagate_children_fn_logic=propagate,
                deadline_context=deadline_context,
            )

        assert self._orig_sync_fn is not None
        return _build_sync_core_processor(
            self._orig_sync_fn,
            env,
            path,
            args,
            kwargs,
            self._processor_info,
            memo_fp,
            self._logic_fp,
            state_handling,
            propagate_children_fn_logic=propagate,
            deadline_context=deadline_context,
        )


# ============================================================================
# Function Builder and Decorator
# ============================================================================


class _GenericFunctionBuilder:
    def __init__(
        self,
        *,
        memo: bool = False,
        memo_key: MemoKeySpec = None,
        batching: bool = False,
        max_batch_size: int | None = None,
        max_in_flight: int | None = None,
        rate_limiter: RateLimiterSpec = None,
        runner: Runner | None = None,
        version: int | None = None,
        logic_tracking: LogicTracking = "full",
        deps: Any = None,
    ) -> None:
        self._memo = memo
        self._memo_key = memo_key
        self._batching = batching
        self._max_batch_size = max_batch_size
        self._max_in_flight = max_in_flight
        self._rate_limiter = rate_limiter
        self._runner = runner
        self._version = version
        self._logic_tracking = logic_tracking
        self._deps = deps

    def _build_sync(self, fn: Callable[P, R_co]) -> SyncFunction[P, R_co]:
        assert not self._batching and self._runner is None
        wrapper = SyncFunction(
            fn,
            memo=self._memo,
            memo_key=self._memo_key,
            version=self._version,
            logic_tracking=self._logic_tracking,
            deps=self._deps,
        )
        functools.update_wrapper(wrapper, fn)
        return wrapper

    def _build_async(
        self,
        fn: AnyCallable[P, R_co],
    ) -> AsyncFunction[P, R_co]:
        async_fn, sync_fn = (
            (fn, None) if inspect.iscoroutinefunction(fn) else (None, fn)
        )
        wrapper = AsyncFunction[P, R_co](
            async_fn,
            sync_fn,
            memo=self._memo,
            memo_key=self._memo_key,
            batching=self._batching,
            max_batch_size=self._max_batch_size,
            max_in_flight=self._max_in_flight,
            rate_limiter=self._rate_limiter,
            runner=self._runner,
            version=self._version,
            logic_tracking=self._logic_tracking,
            deps=self._deps,
        )
        functools.update_wrapper(wrapper, fn)
        return wrapper


# Supports sync function -> sync function and async function -> async function
class _AutoFunctionBuilder(_GenericFunctionBuilder):
    def __init__(
        self,
        *,
        memo: bool = False,
        memo_key: MemoKeySpec = None,
        version: int | None = None,
        logic_tracking: LogicTracking = "full",
        deps: Any = None,
    ) -> None:
        super().__init__(
            memo=memo,
            memo_key=memo_key,
            version=version,
            logic_tracking=logic_tracking,
            deps=deps,
        )

    @overload
    def __call__(  # type: ignore[overload-overlap]
        self, fn: AsyncCallable[P, R_co]
    ) -> AsyncFunction[P, R_co]: ...
    @overload
    def __call__(self, fn: Callable[P, R_co]) -> SyncFunction[P, R_co]: ...
    def __call__(
        self, fn: Callable[P, R_co]
    ) -> AsyncFunction[P, R_co] | SyncFunction[P, R_co]:
        if inspect.iscoroutinefunction(fn):
            return self._build_async(fn)
        return self._build_sync(fn)


# Supports async function -> async function and sync function -> async function
class _AsyncFunctionBuilder(_GenericFunctionBuilder):
    @overload
    def __call__(
        self,
        fn: AsyncCallable[P, R_co],
    ) -> AsyncFunction[P, R_co]: ...
    @overload
    def __call__(
        self,
        fn: Callable[P, R_co],
    ) -> AsyncFunction[P, R_co]: ...
    def __call__(
        self,
        fn: AnyCallable[P, R_co],
    ) -> AsyncFunction[P, R_co]:
        return self._build_async(fn)


class _FunctionDecorator:
    """Namespace for @coco.fn and @coco.fn.as_async decorators."""

    # --- @coco.fn(...) / @coco.fn ---

    # Keyword form: supports both sync and async functions. batching / runner
    # are deliberately absent — they need an async interface and are only
    # available through @coco.fn.as_async; passing them here raises at runtime.
    @overload
    def __call__(
        self,
        *,
        memo: bool = False,
        memo_key: MemoKeySpec = None,
        version: int | None = None,
        logic_tracking: LogicTracking = "full",
        deps: Any = None,
    ) -> _AutoFunctionBuilder: ...
    # Overloads for direct function decoration
    @overload
    def __call__(  # type: ignore[overload-overlap]
        self, fn: AsyncCallable[P, R_co], /
    ) -> AsyncFunction[P, R_co]: ...
    @overload
    def __call__(self, fn: Callable[P, R_co], /) -> SyncFunction[P, R_co]: ...
    def __call__(  # type: ignore[misc]
        self,
        fn: Callable[P, R_co] | None = None,
        /,
        *,
        memo: bool = False,
        memo_key: MemoKeySpec = None,
        batching: bool = False,
        max_batch_size: int | None = None,
        max_in_flight: int | None = None,
        rate_limiter: RateLimiterSpec = None,
        runner: Runner | None = None,
        version: int | None = None,
        logic_tracking: LogicTracking = "full",
        deps: Any = None,
    ) -> Any:
        """Decorator for CocoIndex functions (exposed as @coco.fn).

        Preserves the sync/async nature of the underlying function:
        - Sync function -> SyncFunction (sync)
        - Async function -> AsyncFunction (async)

        Args:
            fn: The function to decorate (optional, for use without parentheses)
            memo: Enable memoization (skip execution when inputs unchanged)
            memo_key: Optional per-parameter memoization key overrides. For a
                parameter name, ``None`` excludes that argument from the memo
                key and a callable maps the runtime value to the value that
                should be fingerprinted for memoization.
            batching: Enable batching (function receives list[T], returns list[R])
            max_batch_size: Maximum batch size (only with batching=True)
            max_in_flight: Maximum number of batches running at once (only with
                batching=True); see :func:`fn.as_async`.
            rate_limiter: Limiter each batch takes one token from before it runs
                (only with batching=True); see :func:`fn.as_async`.
            runner: Runner to execute the function (e.g., GPU for subprocess)
            version: Explicit version number for change tracking. When specified,
                the version is used as the logic fingerprint instead of the AST.
                Bump this to force re-execution even when code looks the same.
            logic_tracking: Controls logic change tracking granularity.
                "full" (default): Track own code + transitive children.
                "self": Track own code only, not children.
                None: No function logic tracking (incompatible with ``deps``).
                Adopting tracking later — decorating a function that memoized
                callers already stored entries for, or raising its mode from
                ``None`` — does not invalidate those entries: an entry records
                only the fingerprints its writer offered when it was stored.
                Ship such a change with a ``version`` bump or a memo-key change
                on the memoized callers, so their entries are stored again.
            deps: External value(s) the function logic depends on but which
                aren't visible in its body — for example a module-level prompt
                string or model identifier. The value is canonicalized via the
                memoization-key pipeline (see
                :doc:`/advanced_topics/memoization_keys` for the full contract,
                including ``__coco_memo_key__()``, registered memo key functions,
                stable type IDs, and built-in handling)
                and folded into the function's logic fingerprint; when the
                canonical form changes, memoized results are invalidated and
                the change propagates to callers according to ``logic_tracking``
                (transitively under ``"full"``, only to the function itself
                under ``"self"``). For multiple dependencies, pass a tuple or
                dict, e.g. ``deps={"prompt": SYSTEM_PROMPT, "model": MODEL_NAME}``.
                ``None`` (the default) means no external dependency.

                **Snapshotted once at decoration time** (typically module
                import), not re-evaluated per call. For per-call or per-instance
                values — instance attributes in a bound method, request-scoped
                config, anything that changes at runtime — pass them as regular
                function arguments instead.

                Requires ``logic_tracking`` to be enabled; raises ``ValueError`` if
                combined with ``logic_tracking=None``.

        Batching and runner require an async interface and are not supported by
        this decorator, whichever kind of function it is applied to: use
        @coco.fn.as_async for them.

        Memoization requires a ComponentContext: the call must happen inside a
        processing component.
        """
        if (
            batching
            or max_batch_size is not None
            or max_in_flight is not None
            or rate_limiter is not None
            or runner is not None
        ):
            raise ValueError(
                "@coco.fn does not support batching, max_batch_size, max_in_flight, "
                "rate_limiter or runner: they require an async interface. "
                "Use @coco.fn.as_async instead."
            )
        builder = _AutoFunctionBuilder(
            memo=memo,
            memo_key=memo_key,
            version=version,
            logic_tracking=logic_tracking,
            deps=deps,
        )
        if fn is not None:
            return builder(fn)
        else:
            return builder

    # --- @coco.fn.as_async(...) / @coco.fn.as_async ---

    # Overload for batching=True
    @overload
    def as_async(
        self,
        *,
        memo: bool = False,
        memo_key: MemoKeySpec = None,
        batching: Literal[True],
        max_batch_size: int | None = None,
        max_in_flight: int | None = None,
        rate_limiter: RateLimiterSpec = None,
        runner: Runner | None = None,
        version: int | None = None,
        logic_tracking: LogicTracking = "full",
        deps: Any = None,
    ) -> _BatchedDecorator: ...
    # Overload for keyword-only args without batching
    @overload
    def as_async(
        self,
        *,
        memo: bool = False,
        memo_key: MemoKeySpec = None,
        batching: Literal[False] = False,
        max_batch_size: int | None = None,
        max_in_flight: int | None = None,
        rate_limiter: RateLimiterSpec = None,
        runner: Runner | None = None,
        version: int | None = None,
        logic_tracking: LogicTracking = "full",
        deps: Any = None,
    ) -> _AsyncFunctionBuilder: ...
    # Overloads for direct function decoration
    @overload
    def as_async(
        self,
        fn: AsyncCallable[P, R_co],
        /,
    ) -> AsyncFunction[P, R_co]: ...
    @overload
    def as_async(
        self,
        fn: Callable[P, R_co],
        /,
    ) -> AsyncFunction[P, R_co]: ...
    def as_async(  # type: ignore[misc]
        self,
        fn: Any = None,
        /,
        *,
        memo: bool = False,
        memo_key: MemoKeySpec = None,
        batching: bool = False,
        max_batch_size: int | None = None,
        max_in_flight: int | None = None,
        rate_limiter: RateLimiterSpec = None,
        runner: Runner | None = None,
        version: int | None = None,
        logic_tracking: LogicTracking = "full",
        deps: Any = None,
    ) -> Any:
        """Decorator for CocoIndex functions (exposed as @coco.fn.as_async).

        Always yields an async function, equivalent to @coco.fn plus ensuring
        the result is async. Accepts both sync and async underlying functions.

        Args:
            fn: The function to decorate (optional, for use without parentheses)
            memo: Enable memoization (skip execution when inputs unchanged)
            batching: Enable batching (function receives list[T], returns list[R])
            max_batch_size: Maximum batch size (only with batching=True)
            max_in_flight: Maximum number of batches running at once (only with
                batching=True; must be positive). ``None`` (the default) starts
                a full batch as soon as it fills and the next partial batch only
                once every running batch has finished; ``n`` bounds the
                concurrently running batches to ``n`` and starts the next
                pending batch, full or partial, whenever any batch finishes.
            rate_limiter: A ``RateLimiter`` each batch takes one token from
                before it runs (only with batching=True), so a token pays for
                one batch rather than one call. With it no call runs inline:
                calls join the open batch, and a pump runs the oldest pending
                batch once a ``max_in_flight`` slot and a token are available,
                so every call that arrives during the wait rides the next
                token. For a method whose limiter lives on the instance, pass
                a callable that receives ``self`` and returns the limiter (or
                ``None`` for no gate); it is resolved once per batcher.
            runner: Runner to execute the function (e.g., GPU for subprocess)
            version: Explicit version number for change tracking. When specified,
                the version is used as the logic fingerprint instead of the AST.
                Bump this to force re-execution even when code looks the same.
            logic_tracking: Controls logic change tracking granularity.
                "full" (default): Track own code + transitive children.
                "self": Track own code only, not children.
                None: No function logic tracking (incompatible with ``deps``).
                Adopting tracking later — decorating a function that memoized
                callers already stored entries for, or raising its mode from
                ``None`` — does not invalidate those entries: an entry records
                only the fingerprints its writer offered when it was stored.
                Ship such a change with a ``version`` bump or a memo-key change
                on the memoized callers, so their entries are stored again.
            deps: Additional value(s) the function logic depends on but that
                aren't visible in its body. See :func:`fn` for the full
                contract — the value is canonicalized through the memoization
                key pipeline and folded into the function's logic fingerprint.

        Batching and runner are fully supported since the result is always async.

        Memoization works with all modes:
            - Without batching/runner: requires ComponentContext
            - With batching/runner: ComponentContext optional, memo checked when available
        """
        builder = _AsyncFunctionBuilder(
            memo=memo,
            memo_key=memo_key,
            batching=batching,
            max_batch_size=max_batch_size,
            max_in_flight=max_in_flight,
            rate_limiter=rate_limiter,
            runner=runner,
            version=version,
            logic_tracking=logic_tracking,
            deps=deps,
        )
        if fn is not None:
            return builder(fn)
        else:
            return builder


fn = _FunctionDecorator()


def create_core_component_processor(
    fn: AnyCallable[P, R_co],
    env: Environment,
    path: core.StablePath,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    /,
    deadline_context: DeadlineContext | None = None,
) -> core.ComponentProcessor[R_co]:
    if deadline_context is not None:
        with _deadline_context_context(deadline_context):
            _deadline_checkpoint()

    if (as_processor := getattr(fn, "_core_processor", None)) is not None:
        if (
            as_processor_with_deadline := getattr(
                fn, "_core_processor_with_deadline", None
            )
        ) is not None:
            return cast(
                "core.ComponentProcessor[R_co]",
                as_processor_with_deadline(env, path, args, kwargs, deadline_context),
            )
        return as_processor(env, path, *args, **kwargs)  # type: ignore[no-any-return]

    # For non-decorated functions, create a new ComponentProcessorInfo each time.
    # This is less efficient than using the decorated version which shares the same instance.
    processor_info = core.ComponentProcessorInfo(fn.__qualname__)
    if inspect.iscoroutinefunction(fn):
        return _build_async_core_processor(
            fn,
            env,
            path,
            args,
            kwargs,
            processor_info,
            deadline_context=deadline_context,
        )
    else:
        return _build_sync_core_processor(
            cast(Callable[P, R_co], fn),
            env,
            path,
            args,
            kwargs,
            processor_info,
            deadline_context=deadline_context,
        )


def fn_ret_deserializer(fn: typing.Any) -> DeserializeFn:
    """Return a ``DeserializeFn`` that deserializes *fn*'s return type.

    Zero upfront cost — all work is deferred to the first call.
    For ``@coco.fn``-decorated functions the pre-built ``DeserializeFn`` is reused.
    For plain functions the return-type annotation is inspected at call time.
    """
    # Unwrap bound methods to get the underlying Function object.
    if isinstance(fn, (_BoundSyncMethod, _BoundAsyncMethod)):
        fn = fn._func
    fn_label = qualified_name(fn)

    def _deserialize(data: bytes | memoryview) -> typing.Any:
        cached: DeserializeFn | None = getattr(
            fn, "_resolved_return_deserializer", None
        )
        if cached is not None:
            return cached(data)
        try:
            hint = typing.get_type_hints(fn).get("return", typing.Any)
        except Exception:
            hint = typing.Any
        return make_deserialize_fn(hint, source_label=f"return type of {fn_label}()")(
            data
        )

    return _deserialize
