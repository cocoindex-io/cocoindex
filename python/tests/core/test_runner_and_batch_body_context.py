"""Tests for the context a runner's or a batched function's body runs in.

A runner's body serves one call, so it runs in that call's context. A batched
body serves calls from many components, so it tracks what it depends on for all
of them and acts on none of their components.
"""

import asyncio
import contextvars
import gc
import time
from collections.abc import Callable
from datetime import timedelta
from typing import Any

import pytest

import cocoindex as coco
from cocoindex.resources.id import generate_id

from tests import common
from tests.common.environment import get_env_db_path
from tests.common.target_states import GlobalDictTarget

coco_env = common.create_test_env(__file__)

_CTX_KEY = coco.ContextKey[str](
    "_test_runner_and_batch_body_context", detect_change=True
)


def _create_env(db_name: str, value: str) -> coco.Environment:
    ctx = coco.ContextProvider()
    ctx.provide(_CTX_KEY, value)
    settings = coco.Settings.from_env(db_path=get_env_db_path(db_name))
    return coco.Environment(settings, context_provider=ctx)


async def _wait_until(condition: Callable[[], bool], timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "condition not met"
        await asyncio.sleep(0.005)


# ============================================================================
# A batched body
# ============================================================================

_batches: list[list[int]] = []
_running = 0
_max_running = 0


def _queued_calls(fn: Any) -> int:
    """How many calls to `fn` have reached its batchers."""
    with fn._batchers_lock:
        return sum(
            slot.in_flight
            for group in fn._batchers.values()
            for slot in group.by_env.values()
        )


async def _hold_first_batch(fn: Any, num_calls: int) -> None:
    """Hold the first batch until all `num_calls` calls have reached the
    batchers, so the others queue behind it."""
    if len(_batches) == 1:
        await _wait_until(lambda: _queued_calls(fn) == num_calls)
        # A call is counted just before it is handed to the queue.
        await asyncio.sleep(0.05)


@coco.fn.as_async(batching=True)
async def _read_context(xs: list[int]) -> list[str]:
    global _running, _max_running
    _batches.append(sorted(xs))
    _running += 1
    _max_running = max(_max_running, _running)
    try:
        await _hold_first_batch(_read_context, 6)
        value = coco.use_context(_CTX_KEY)
        return [f"{value}:{x}" for x in xs]
    finally:
        _running -= 1


def test_batches_never_mix_environments_and_share_their_queue() -> None:
    """Calls from two environments never share a batch, so each body reads the
    context values of its own calls' environment. Their batches still run one
    at a time, as calls from one environment do."""
    global _max_running
    _batches.clear()
    _max_running = 0
    results: dict[int, str] = {}

    @coco.fn
    async def call(x: int) -> None:
        results[x] = await _read_context(x)

    def make_app(value: str, xs: tuple[int, ...]) -> coco.App[[], None]:
        @coco.fn
        async def app_main() -> None:
            for x in xs:
                await coco.mount(coco.component_subpath(str(x)), call, x)

        name = f"test_batches_never_mix_environments_{value}"
        return coco.App(
            coco.AppConfig(name=name, environment=_create_env(name, value)),
            app_main,
        )

    apps = [make_app("a", (1, 2, 3)), make_app("b", (11, 12, 13))]

    async def update_both() -> None:
        await asyncio.gather(*(app.update() for app in apps))

    asyncio.run(update_both())
    assert results == {
        **{x: f"a:{x}" for x in (1, 2, 3)},
        **{x: f"b:{x}" for x in (11, 12, 13)},
    }
    # The first call ran alone; the rest of its environment's calls, and all
    # of the other's, queued behind it and formed one batch per environment.
    assert len(_batches) == 3, _batches
    assert all(max(batch) < 10 or min(batch) > 10 for batch in _batches), _batches
    assert _max_running == 1


_tasks: dict[int, asyncio.Task[int]] = {}
_memo_runs: list[int] = []


@coco.fn(memo=True)
def _memo_helper(x: int) -> int:
    _memo_runs.append(x)
    return x * 10


@coco.fn.as_async(batching=True)
async def _cancels_a_caller(xs: list[int]) -> list[int]:
    _batches.append(sorted(xs))
    await _hold_first_batch(_cancels_a_caller, 3)
    if sorted(xs) == [1, 2]:
        # The caller of 1 gives up while the body serves it, and its component
        # finishes before the body does.
        _tasks[1].cancel()
        await _wait_until(lambda: _tasks[1].done())
    coco.use_context(_CTX_KEY)
    return [_memo_helper(x) for x in xs]


def test_batch_body_survives_a_caller_that_gives_up() -> None:
    """A caller that stops waiting while the body runs does not fail the other
    calls the batch serves: the body acts on none of their components, and a
    memoized function it calls runs without its memo."""
    outcomes: dict[int, Any] = {}

    @coco.fn
    async def call(x: int) -> None:
        _tasks[x] = asyncio.create_task(_cancels_a_caller(x))
        try:
            outcomes[x] = await _tasks[x]
        except asyncio.CancelledError:
            outcomes[x] = "gave up"

    @coco.fn
    async def app_main() -> None:
        # 0 runs alone and holds the batcher, so 1 and 2 share the next batch.
        await coco.mount(coco.component_subpath("0"), call, 0)
        await _wait_until(lambda: len(_batches) == 1)
        for x in (1, 2):
            await coco.mount(coco.component_subpath(str(x)), call, x)

    name = "test_batch_body_survives_a_caller"
    app = coco.App(
        coco.AppConfig(name=name, environment=_create_env(name, "v")), app_main
    )
    _batches.clear()
    _memo_runs.clear()
    app.update_blocking()
    assert _batches == [[0], [1, 2]]
    assert outcomes == {0: 0, 1: "gave up", 2: 20}

    # Not memoized inside the body: it runs again.
    _batches.clear()
    app.update_blocking()
    assert sorted(_memo_runs) == [0, 0, 1, 1, 2, 2]


@coco.fn.as_async(batching=True)
async def _declares_target_state(xs: list[int]) -> list[int]:
    for x in xs:
        coco.declare_target_state(GlobalDictTarget.target_state(str(x), x))
    return xs


@coco.fn.as_async(batching=True)
async def _uses_state(xs: list[int]) -> list[int]:
    coco.use_state("n", type_hint=int, initial_value=0)
    return xs


@coco.fn
def _noop() -> None:
    pass


@coco.fn.as_async(batching=True)
async def _mounts(xs: list[int]) -> list[int]:
    await coco.mount(coco.component_subpath("child"), _noop)
    return xs


@coco.fn.as_async(batching=True)
async def _generates_ids(xs: list[int]) -> list[int]:
    return [await generate_id(x) for x in xs]


@coco.fn
def _declare(x: int) -> None:
    coco.declare_target_state(GlobalDictTarget.target_state(str(x), x))


@coco.fn.as_async(batching=True)
async def _declares_through_a_helper(xs: list[int]) -> list[int]:
    for x in xs:
        _declare(x)
    return xs


@pytest.mark.parametrize(
    "fn",
    [
        pytest.param(_declares_target_state, id="target_state"),
        pytest.param(_uses_state, id="state"),
        pytest.param(_mounts, id="mount"),
        pytest.param(_generates_ids, id="generate_id"),
        pytest.param(_declares_through_a_helper, id="through_a_helper"),
    ],
)
def test_batch_body_cannot_act_on_a_component(
    request: pytest.FixtureRequest, fn: Any
) -> None:
    """What belongs to one component raises in a batched body, which serves
    calls from many."""
    GlobalDictTarget.store.clear()
    errors: list[str] = []

    @coco.fn
    async def app_main() -> None:
        try:
            await fn(1)
        except RuntimeError as e:
            errors.append(str(e))

    name = f"test_batch_body_cannot_act_{request.node.callspec.id}"
    app = coco.App(coco.AppConfig(name=name, environment=coco_env), app_main)
    app.update_blocking()
    assert len(errors) == 1 and "body of a batched function" in errors[0], errors
    assert GlobalDictTarget.store.data == {}


@coco.fn.as_async(batching=True)
async def _reads_context(xs: list[int]) -> list[str]:
    return [coco.use_context(_CTX_KEY) for _ in xs]


@pytest.mark.asyncio
async def test_batch_body_outside_any_component_has_no_context_values() -> None:
    """Called outside any component, a batched body has no environment to read
    context values from."""
    with pytest.raises(RuntimeError, match="No ComponentContext"):
        await _reads_context(1)


# ============================================================================
# Context values, in a runner's or a batched body
# ============================================================================


_runner_runs: list[int] = []


@coco.fn.as_async(memo=True, runner=coco.GPU)
def _runner_reads_context(x: int) -> str:
    _runner_runs.append(x)
    return f"{coco.use_context(_CTX_KEY)}:{x}"


@coco.fn.as_async(memo=True, batching=True)
async def _batched_reads_context(xs: list[int]) -> list[str]:
    _batches.append(sorted(xs))
    await _hold_first_batch(_batched_reads_context, 3)
    value = coco.use_context(_CTX_KEY)
    return [f"{value}:{x}" for x in xs]


@pytest.mark.parametrize(
    "fn",
    [
        pytest.param(_runner_reads_context, id="runner"),
        pytest.param(_batched_reads_context, id="batched"),
    ],
)
def test_body_reads_context_and_detects_its_change(
    request: pytest.FixtureRequest, fn: Any
) -> None:
    """A runner's or a batched body reads context values, and a change to a
    change-detected one invalidates every call it served."""
    name = f"test_body_reads_context_{request.node.callspec.id}"
    results: dict[int, str] = {}

    @coco.fn
    async def call(x: int) -> None:
        results[x] = await fn(x)

    @coco.fn
    async def app_main() -> None:
        for x in (1, 2, 3):
            await coco.mount(coco.component_subpath(str(x)), call, x)

    def update(value: str) -> None:
        _batches.clear()
        _runner_runs.clear()
        results.clear()
        app = coco.App(
            coco.AppConfig(name=name, environment=_create_env(name, value)), app_main
        )
        app.update_blocking()

    update("v1")
    assert results == {1: "v1:1", 2: "v1:2", 3: "v1:3"}
    if fn is _batched_reads_context:
        # One batch served the calls of two components.
        assert len(_batches) == 2 and len(_batches[1]) == 2, _batches
    gc.collect()  # Close the environment before reopening its database.

    update("v1")
    # Unchanged, so every call hits its memo and the body does not run.
    assert results == {1: "v1:1", 2: "v1:2", 3: "v1:3"}
    assert _batches == [] and _runner_runs == []
    gc.collect()

    update("v2")
    assert results == {1: "v2:1", 2: "v2:2", 3: "v2:3"}


# ============================================================================
# A runner's body
# ============================================================================


@coco.fn.as_async(runner=coco.GPU)
async def _runner_declares_target_state(x: int) -> int:
    coco.declare_target_state(GlobalDictTarget.target_state(str(x), x))
    return x


def test_runner_body_acts_on_its_callers_component() -> None:
    """A runner's body serves one call, so it runs in that call's component: what
    it declares belongs to it, and goes away with it."""
    GlobalDictTarget.store.clear()
    keys = [1, 2]

    @coco.fn
    async def declare(x: int) -> None:
        await _runner_declares_target_state(x)

    @coco.fn
    async def app_main() -> None:
        for x in keys:
            await coco.mount(coco.component_subpath(str(x)), declare, x)

    app = coco.App(
        coco.AppConfig(
            name="test_runner_body_acts_on_its_callers", environment=coco_env
        ),
        app_main,
    )
    app.update_blocking()
    assert set(GlobalDictTarget.store.data) == {"1", "2"}

    keys.remove(1)
    app.update_blocking()
    assert set(GlobalDictTarget.store.data) == {"2"}


_caller_value: contextvars.ContextVar[str] = contextvars.ContextVar(
    "_test_caller_value", default="unset"
)


_seen: list[tuple[str, str]] = []


def _deadline_seen() -> bool:
    try:
        coco.check_cancellation()
        return False
    except coco.DeadlineExceededError:
        return True


@coco.fn.as_async(runner=coco.GPU)
def _runner_sync_sees() -> None:
    give_up = time.monotonic() + 10.0
    while not _deadline_seen() and time.monotonic() < give_up:
        time.sleep(0.01)
    _seen.append((_caller_value.get(), "exceeded" if _deadline_seen() else "none"))


@coco.fn.as_async(runner=coco.GPU)
async def _runner_async_sees() -> None:
    give_up = time.monotonic() + 10.0
    while not _deadline_seen() and time.monotonic() < give_up:
        await asyncio.sleep(0.01)
    _seen.append((_caller_value.get(), "exceeded" if _deadline_seen() else "none"))


@pytest.mark.parametrize(
    "fn",
    [
        pytest.param(_runner_sync_sees, id="sync"),
        pytest.param(_runner_async_sees, id="async"),
    ],
)
def test_runner_body_sees_its_callers_context(
    request: pytest.FixtureRequest, fn: Any
) -> None:
    """A runner's body sees what its caller set, its timeout included, as the
    body of a function without a runner does."""
    _seen.clear()

    @coco.fn
    async def app_main() -> None:
        _caller_value.set("set by caller")
        # The timeout expires while the body runs: it waits until it sees it.
        with coco.timeout(timedelta(milliseconds=200)):
            try:
                await fn()
            except coco.DeadlineExceededError:
                pass

    name = f"test_runner_body_sees_its_callers_context_{request.node.callspec.id}"
    app = coco.App(coco.AppConfig(name=name, environment=coco_env), app_main)
    app.update_blocking()
    assert _seen == [("set by caller", "exceeded")]


_runner_memo_runs: list[int] = []


@coco.fn(memo=True)
def _runner_memo_helper(x: int) -> int:
    _runner_memo_runs.append(x)
    return x * 10


@coco.fn.as_async(runner=coco.GPU)
async def _runner_calls_memo_helper(x: int) -> int:
    return _runner_memo_helper(x)


def test_runner_body_memoizes_in_its_callers_component() -> None:
    """A memoized function a runner's body calls is memoized in the caller's
    component, as it is without a runner."""
    _runner_memo_runs.clear()

    @coco.fn
    async def call(x: int) -> None:
        await _runner_calls_memo_helper(x)

    @coco.fn
    async def app_main() -> None:
        for x in (1, 2):
            await coco.mount(coco.component_subpath(str(x)), call, x)

    app = coco.App(
        coco.AppConfig(name="test_runner_body_memoizes", environment=coco_env),
        app_main,
    )
    app.update_blocking()
    app.update_blocking()
    assert sorted(_runner_memo_runs) == [1, 2]
