"""Tests for GPUPool and GPURunner multi-GPU / fractional allocation."""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Awaitable, Generator, Iterator
from typing import Any, TypeVar

import pytest

import cocoindex as coco
from cocoindex._internal import runner as _runner_mod
from cocoindex._internal.runner import (
    GPURunner,
    configure_gpu_pool,
    current_gpu,
    current_gpus,
    current_gpu_fraction,
)

_T = TypeVar("_T")


@pytest.fixture(autouse=True)
def _reset_gpu_pool() -> Iterator[None]:
    old = _runner_mod._default_gpu_pool
    _runner_mod._default_gpu_pool = None
    yield
    _runner_mod._default_gpu_pool = old


@pytest.mark.asyncio
async def test_runner_sets_current_gpu_sync() -> None:
    configure_gpu_pool(2)
    seen: list[int | None] = []
    runner = GPURunner(fraction=1.0)

    def fn(x: int) -> int:
        seen.append(current_gpu())
        return x + 1

    result = await runner.run_sync_fn(fn, 5)
    assert result == 6
    assert seen[0] is not None
    assert 0 <= seen[0] < 2


@pytest.mark.asyncio
async def test_runner_sets_current_gpu_async() -> None:
    configure_gpu_pool(2)
    seen: list[int | None] = []
    runner = GPURunner(fraction=1.0)

    async def fn(x: int) -> int:
        seen.append(current_gpu())
        return x + 1

    result = await runner.run(fn, 5)
    assert result == 6
    assert seen[0] is not None


@pytest.mark.asyncio
async def test_gpu_call_factory_creates_fraction() -> None:
    base = GPURunner(fraction=1.0)
    half = base(0.5)
    assert isinstance(half, GPURunner)
    assert half._fraction == 0.5
    assert base._fraction == 1.0


@pytest.mark.asyncio
async def test_invalid_fraction_raises() -> None:
    with pytest.raises(ValueError):
        GPURunner(fraction=0.0)
    with pytest.raises(ValueError):
        GPURunner(fraction=1.5)


@pytest.mark.asyncio
async def test_parallel_runners_assign_different_gpus() -> None:
    configure_gpu_pool(2)
    runner = GPURunner(fraction=1.0)
    seen: list[int | None] = []

    async def fn(tag: int) -> int:
        g = current_gpu()
        seen.append(g)
        await asyncio.sleep(0.02)
        return tag

    results = await asyncio.gather(runner.run(fn, 100), runner.run(fn, 200))
    assert sorted(results) == [100, 200]
    assert len(set(seen)) == 2


@pytest.mark.asyncio
async def test_fractional_runners_share_gpu() -> None:
    configure_gpu_pool(1)
    runner = GPURunner(fraction=0.5)
    seen: list[int | None] = []

    async def fn(tag: int) -> int:
        seen.append(current_gpu())
        return tag

    results = await asyncio.gather(runner.run(fn, 1), runner.run(fn, 2))
    assert sorted(results) == [1, 2]
    assert all(g == seen[0] for g in seen)


@pytest.mark.asyncio
async def test_default_pool_single_gpu_serializes() -> None:
    runner = GPURunner(fraction=1.0)
    order: list[str] = []

    async def fn(tag: str) -> str:
        order.append(f"start:{tag}")
        await asyncio.sleep(0.02)
        order.append(f"end:{tag}")
        return tag

    await asyncio.gather(runner.run(fn, "a"), runner.run(fn, "b"))
    assert order.index("end:a") < order.index("start:b") or order.index(
        "end:b"
    ) < order.index("start:a")


@pytest.mark.asyncio
async def test_coco_fn_runner_multi_gpu_parallel() -> None:
    configure_gpu_pool(2)
    seen_gpus: list[int | None] = []
    seen_threads: list[int] = []

    @coco.fn.as_async(runner=coco.GPU)
    def _gpu_work(x: int) -> int:
        import time

        seen_gpus.append(coco.current_gpu())
        seen_threads.append(__import__("threading").get_ident())
        time.sleep(0.05)
        return x + 1

    results = await asyncio.gather(_gpu_work(10), _gpu_work(20))
    assert sorted(results) == [11, 21]
    assert len(set(seen_gpus)) == 2
    assert len(set(seen_threads)) == 2


@pytest.mark.asyncio
async def test_coco_fn_runner_single_gpu_serializes() -> None:
    order: list[str] = []

    @coco.fn.as_async(runner=coco.GPU)
    def _gpu_serial(x: int) -> int:
        import time

        order.append(f"start:{x}")
        time.sleep(0.02)
        order.append(f"end:{x}")
        return x

    await asyncio.gather(_gpu_serial(1), _gpu_serial(2))
    starts = [i for i, s in enumerate(order) if s.startswith("start")]
    ends = [i for i, s in enumerate(order) if s.startswith("end")]
    assert ends[0] < starts[1]


@pytest.mark.asyncio
async def test_coco_fn_runner_multi_gpu_parallel_async() -> None:
    configure_gpu_pool(2)
    seen_gpus: list[int | None] = []

    @coco.fn.as_async(runner=coco.GPU)
    async def _gpu_work_async(x: int) -> int:
        seen_gpus.append(coco.current_gpu())
        await asyncio.sleep(0.05)
        return x + 1

    results = await asyncio.gather(_gpu_work_async(10), _gpu_work_async(20))
    assert sorted(results) == [11, 21]
    assert len(set(seen_gpus)) == 2
    assert all(g is not None for g in seen_gpus)


@pytest.mark.asyncio
async def test_coco_fn_fractional_gpu_shares_single_gpu() -> None:
    configure_gpu_pool(1)
    seen_gpus: list[int | None] = []
    started: list[int] = []
    finished: list[int] = []

    @coco.fn.as_async(runner=coco.GPU(0.5))
    async def _half_gpu(x: int) -> int:
        seen_gpus.append(coco.current_gpu())
        started.append(x)
        await asyncio.sleep(0.05)
        finished.append(x)
        return x

    results = await asyncio.gather(_half_gpu(1), _half_gpu(2))
    assert sorted(results) == [1, 2]
    assert all(g == 0 for g in seen_gpus)
    assert len(started) == 2
    assert len(finished) == 2


@pytest.mark.asyncio
async def test_coco_fn_fractional_gpu_blocked_when_full() -> None:
    configure_gpu_pool(1)
    in_flight = 0
    max_in_flight = 0

    @coco.fn.as_async(runner=coco.GPU(0.5))
    async def _half_gpu(x: int) -> int:
        nonlocal in_flight, max_in_flight
        in_flight += 1
        max_in_flight = max(max_in_flight, in_flight)
        await asyncio.sleep(0.05)
        in_flight -= 1
        return x

    results = await asyncio.gather(_half_gpu(1), _half_gpu(2), _half_gpu(3))
    assert sorted(results) == [1, 2, 3]
    assert max_in_flight == 2


@pytest.mark.asyncio
async def test_runner_current_gpus_and_fraction_sync() -> None:
    configure_gpu_pool(2)
    runner = GPURunner(fraction=0.5)

    def fn(x: int) -> int:
        assert current_gpus() == [current_gpu()]
        assert current_gpu_fraction() == 0.5
        return x + 1

    result = await runner.run_sync_fn(fn, 5)
    assert result == 6


@pytest.mark.asyncio
async def test_runner_current_gpus_and_fraction_async() -> None:
    configure_gpu_pool(2)
    runner = GPURunner(fraction=0.5)

    async def fn(x: int) -> int:
        assert current_gpus() == [current_gpu()]
        assert current_gpu_fraction() == 0.5
        return x + 1

    result = await runner.run(fn, 5)
    assert result == 6


@pytest.mark.asyncio
async def test_coco_fn_current_gpus_and_fraction() -> None:
    configure_gpu_pool(2)
    seen: list[tuple[list[int], float | None]] = []

    @coco.fn.as_async(runner=coco.GPU(0.5))
    def _gpu_work(x: int) -> int:
        seen.append((coco.current_gpus(), coco.current_gpu_fraction()))
        return x + 1

    results = await asyncio.gather(_gpu_work(10), _gpu_work(20))
    assert sorted(results) == [11, 21]
    assert len(seen) == 2
    for gpus, fraction in seen:
        assert len(gpus) == 1
        assert 0 <= gpus[0] < 2
        assert fraction == 0.5


@pytest.mark.asyncio
async def test_acquire_full_more_gpus_than_pool_raises() -> None:
    pool = coco.GPUPool(2)
    with pytest.raises(ValueError, match="only has 2"):
        await pool.acquire_full(3)


# A GPU that reaches a cancelled `acquire` must go back to the pool. Each test below
# ends by acquiring that GPU again; if it leaked, the acquisition times out.
_LEAK_TIMEOUT_SECS = 5.0


async def _await(acquisition: Awaitable[_T]) -> _T:
    """Awaits the acquisition in a coroutine of its own, as `GPURunner` does."""
    return await acquisition


@pytest.mark.asyncio
async def test_cancelled_acquire_returns_gpu_released_to_it() -> None:
    pool = coco.GPUPool(1)
    gpu = await pool.acquire(1.0)
    waiter = asyncio.create_task(_await(pool.acquire(1.0)))
    await asyncio.sleep(0)  # The waiter starts waiting for the GPU.

    # Release the GPU to the waiter in the same step that cancels it.
    waiter.cancel()
    pool.release(gpu, 1.0)
    with pytest.raises(asyncio.CancelledError):
        await waiter

    assert await asyncio.wait_for(pool.acquire(1.0), _LEAK_TIMEOUT_SECS) == gpu


@pytest.mark.asyncio
async def test_cancelled_acquire_full_returns_all_gpus() -> None:
    pool = coco.GPUPool(2)
    held = await pool.acquire(1.0)
    # Takes the free GPU at once, then waits for the held one.
    waiter = asyncio.create_task(_await(pool.acquire_full(2)))
    await asyncio.sleep(0)

    waiter.cancel()
    pool.release(held, 1.0)
    with pytest.raises(asyncio.CancelledError):
        await waiter

    gpus = await asyncio.wait_for(pool.acquire_full(2), _LEAK_TIMEOUT_SECS)
    assert sorted(gpus) == [0, 1]


@pytest.mark.asyncio
async def test_acquire_cancelled_after_gpu_arrives_returns_it() -> None:
    pool = coco.GPUPool(1)
    gpu = await pool.acquire(1.0)

    # Step the acquisition as a task does. The cancellation is thrown in after the GPU
    # reached the acquisition but before the task resumed to take it: what a task does
    # when it is cancelled in that gap, e.g. by a `wait_for` timeout in the same loop
    # iteration as the release.
    steps = pool.acquire(1.0).__await__()
    wakeup = steps.send(None)
    pool.release(gpu, 1.0)
    await asyncio.wait([wakeup])
    with pytest.raises(asyncio.CancelledError):
        steps.throw(asyncio.CancelledError())

    assert await asyncio.wait_for(pool.acquire(1.0), _LEAK_TIMEOUT_SECS) == gpu


def test_gpu_released_to_waiter_on_closed_loop_returns_to_pool() -> None:
    pool = coco.GPUPool(1)

    async def acquire() -> int:
        return await asyncio.wait_for(pool.acquire(1.0), _LEAK_TIMEOUT_SECS)

    gpu = asyncio.run(acquire())

    async def start_waiting() -> Generator[Any, None, int]:
        steps = pool.acquire(1.0).__await__()
        steps.send(None)  # Now waits for the GPU on this loop.
        return steps

    loop = asyncio.new_event_loop()
    steps = loop.run_until_complete(start_waiting())
    loop.close()  # The waiter's loop never runs again.
    pool.release(gpu, 1.0)

    assert asyncio.run(acquire()) == gpu
    steps.close()


# ============================================================================
# A GPU function called inside another
# ============================================================================


class _Concurrency:
    """Counts the calls running at once, from any thread."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.running = 0
        self.peak = 0

    def __enter__(self) -> None:
        with self._lock:
            self.running += 1
            self.peak = max(self.peak, self.running)

    def __exit__(self, *_: object) -> None:
        with self._lock:
            self.running -= 1


@pytest.mark.asyncio
async def test_gpu_fn_called_inside_gpu_fn_runs_on_callers_share() -> None:
    configure_gpu_pool(1)
    seen: list[tuple[int | None, float | None]] = []

    @coco.fn.as_async(runner=coco.GPU)
    def inner(x: int) -> int:
        seen.append((current_gpu(), current_gpu_fraction()))
        return x * 2

    @coco.fn.as_async(runner=coco.GPU)
    async def outer(x: int) -> int:
        return await inner(x) + 1

    # The outer call holds the only GPU: waiting on the pool would never end.
    assert await asyncio.wait_for(outer(20), _LEAK_TIMEOUT_SECS) == 41
    assert seen == [(0, 1.0)]


@pytest.mark.asyncio
async def test_gpu_fns_called_inside_gpu_fn_share_its_capacity() -> None:
    """Calls made inside a GPU function run within its share as calls run
    within a GPU: whole-GPU calls one at a time, quarter-GPU calls four."""
    configure_gpu_pool(1)
    whole, quarter = _Concurrency(), _Concurrency()
    four_at_once = threading.Barrier(4, timeout=_LEAK_TIMEOUT_SECS)
    quarter_fractions: set[float | None] = set()

    @coco.fn.as_async(runner=coco.GPU)
    def inner_whole(x: int) -> int:
        with whole:
            time.sleep(0.02)
        return x

    @coco.fn.as_async(runner=coco.GPU(0.25))
    def inner_quarter(x: int) -> int:
        with quarter:
            quarter_fractions.add(current_gpu_fraction())
            four_at_once.wait()
        return x

    @coco.fn.as_async(runner=coco.GPU)
    async def outer() -> list[int]:
        # One kind at a time: the share admits calls in order, so a whole call
        # queued among the quarters would wait for the quarters at the barrier,
        # which wait for a quarter queued behind it.
        wholes = await asyncio.gather(*(inner_whole(i) for i in range(4)))
        quarters = await asyncio.gather(*(inner_quarter(i) for i in range(8)))
        return [*wholes, *quarters]

    assert await asyncio.wait_for(outer(), _LEAK_TIMEOUT_SECS) == [
        *range(4),
        *range(8),
    ]
    assert whole.peak == 1
    assert quarter.peak == 4
    assert quarter_fractions == {0.25}


@pytest.mark.asyncio
async def test_cancelled_gpu_fn_keeps_its_gpu_while_a_call_inside_runs() -> None:
    """A sync body called inside a GPU function cannot be interrupted, so its
    caller's GPU goes back to the pool only once it finishes, even if its caller
    is cancelled first."""
    configure_gpu_pool(1)
    started, release = threading.Event(), threading.Event()

    @coco.fn.as_async(runner=coco.GPU)
    def inner() -> None:
        started.set()
        release.wait(_LEAK_TIMEOUT_SECS)

    @coco.fn.as_async(runner=coco.GPU)
    async def outer() -> None:
        await inner()

    outer_task = asyncio.create_task(outer())
    assert await asyncio.to_thread(started.wait, _LEAK_TIMEOUT_SECS)
    outer_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await outer_task

    next_call = asyncio.create_task(GPURunner(1.0).run_sync_fn(lambda: "admitted"))
    await asyncio.sleep(0.2)
    assert not next_call.done()
    release.set()
    assert await asyncio.wait_for(next_call, _LEAK_TIMEOUT_SECS) == "admitted"


@pytest.mark.asyncio
async def test_gpu_fn_called_after_its_caller_returned_takes_a_gpu_from_the_pool() -> (
    None
):
    """A task a GPU function starts can outlive it. Once the function has
    returned its share, a GPU call the task makes waits for the pool like any
    other, even one larger than that share was."""
    configure_gpu_pool(1)
    calls = _Concurrency()
    background: list[asyncio.Task[int]] = []
    fractions: list[float | None] = []

    @coco.fn.as_async(runner=coco.GPU)
    def inner(x: int) -> int:
        with calls:
            fractions.append(current_gpu_fraction())
            time.sleep(0.05)
        return x

    @coco.fn.as_async(runner=coco.GPU(0.5))
    async def outer() -> None:
        background.append(asyncio.create_task(inner(1)))

    await asyncio.wait_for(outer(), _LEAK_TIMEOUT_SECS)
    results = await asyncio.wait_for(
        asyncio.gather(background[0], inner(2)), _LEAK_TIMEOUT_SECS
    )
    assert list(results) == [1, 2]
    assert calls.peak == 1
    assert fractions == [1.0, 1.0]


@pytest.mark.asyncio
async def test_batch_on_a_share_whose_call_finished_takes_a_gpu_from_the_pool() -> None:
    """A batch of a GPU function, queued on its caller's share, that starts once
    its caller has returned takes its GPU from the pool."""
    configure_gpu_pool(1)
    first_started, release_first = asyncio.Event(), asyncio.Event()
    fractions: list[float | None] = []
    background: list[asyncio.Task[int]] = []

    @coco.fn.as_async(batching=True, runner=coco.GPU)
    async def inner(xs: list[int]) -> list[int]:
        fractions.append(current_gpu_fraction())
        if xs == [1]:
            first_started.set()
            await release_first.wait()
        return xs

    @coco.fn.as_async(runner=coco.GPU(0.5))
    async def outer() -> None:
        background.append(asyncio.create_task(inner(1)))
        await first_started.wait()
        # Queued on this call's share behind the running batch, which it outlives.
        background.append(asyncio.create_task(inner(2)))
        await asyncio.sleep(0.05)

    await asyncio.wait_for(outer(), _LEAK_TIMEOUT_SECS)
    release_first.set()
    results = await asyncio.wait_for(asyncio.gather(*background), _LEAK_TIMEOUT_SECS)
    assert list(results) == [1, 2]
    # The first ran on the caller's half; the second on a whole GPU, once the
    # first gave that half back.
    assert fractions == [0.5, 1.0]


@pytest.mark.asyncio
async def test_gpu_fns_nest_at_any_depth() -> None:
    configure_gpu_pool(1)
    seen: list[float | None] = []

    @coco.fn.as_async(runner=coco.GPU(0.25))
    def innermost(x: int) -> int:
        seen.append(current_gpu_fraction())
        return x + 1

    @coco.fn.as_async(runner=coco.GPU(0.5))
    async def middle(x: int) -> int:
        seen.append(current_gpu_fraction())
        return await innermost(x) * 2

    @coco.fn.as_async(runner=coco.GPU)
    async def outer(x: int) -> int:
        seen.append(current_gpu_fraction())
        return await middle(x) + 1

    assert await asyncio.wait_for(outer(1), _LEAK_TIMEOUT_SECS) == 5
    assert seen == [1.0, 0.5, 0.25]


@pytest.mark.asyncio
async def test_batched_gpu_fn_calling_a_batched_gpu_fn_does_not_hang() -> None:
    """The shape of an embedder that calls a GPU model: the batch of the inner
    function, made inside the outer's, runs on the outer's share."""
    configure_gpu_pool(1)

    @coco.fn.as_async(runner=coco.GPU, batching=True)
    def inner(items: list[int]) -> list[int]:
        return [x * 2 for x in items]

    @coco.fn.as_async(runner=coco.GPU, batching=True)
    async def outer(items: list[int]) -> list[int]:
        return [await inner(x) + 1 for x in items]

    results = await asyncio.wait_for(
        asyncio.gather(*(outer(x) for x in range(4))), _LEAK_TIMEOUT_SECS
    )
    assert results == [1, 3, 5, 7]


@pytest.mark.asyncio
async def test_gpu_fn_called_through_a_batched_fn_runs_on_callers_share() -> None:
    """A batched function without a runner, called inside a GPU function, runs
    its body on that function's share, and so does a GPU function it calls.
    Calls made on different shares never share a batch."""
    configure_gpu_pool(2)

    @coco.fn.as_async(runner=coco.GPU)
    def gpu_double(x: int) -> int:
        return x * 2

    @coco.fn.as_async(batching=True)
    async def batched(items: list[tuple[int | None, int]]) -> list[tuple[bool, int]]:
        await asyncio.sleep(0.01)
        return [
            (caller_gpu == current_gpu(), await gpu_double(x))
            for caller_gpu, x in items
        ]

    @coco.fn.as_async(runner=coco.GPU)
    async def outer(base: int) -> list[tuple[bool, int]]:
        gpu = current_gpu()
        return list(await asyncio.gather(*(batched((gpu, base + i)) for i in range(3))))

    results = await asyncio.wait_for(
        asyncio.gather(outer(0), outer(10)), _LEAK_TIMEOUT_SECS
    )
    assert list(results) == [
        [(True, 0), (True, 2), (True, 4)],
        [(True, 20), (True, 22), (True, 24)],
    ]


@pytest.mark.asyncio
async def test_batched_gpu_fn_called_inside_gpu_fns_batches_on_each_share() -> None:
    configure_gpu_pool(2)
    batch_sizes: list[int] = []

    @coco.fn.as_async(batching=True, runner=coco.GPU)
    async def inner(items: list[tuple[int | None, int]]) -> list[bool]:
        batch_sizes.append(len(items))
        await asyncio.sleep(0.01)
        return [caller_gpu == current_gpu() for caller_gpu, _ in items]

    @coco.fn.as_async(runner=coco.GPU)
    async def outer(base: int) -> list[bool]:
        gpu = current_gpu()
        return list(await asyncio.gather(*(inner((gpu, base + i)) for i in range(4))))

    results = await asyncio.wait_for(
        asyncio.gather(outer(0), outer(10)), _LEAK_TIMEOUT_SECS
    )
    # Each inner call ran on the GPU its own caller held, and calls batched.
    assert list(results) == [[True] * 4, [True] * 4]
    assert sum(batch_sizes) == 8
    assert max(batch_sizes) >= 2, batch_sizes


@pytest.mark.asyncio
async def test_gpu_fn_asking_for_more_than_its_callers_share_takes_all_of_it() -> None:
    """A GPU function asking for more than its caller holds runs on all of the
    caller's share: a half-GPU step can still call a whole-GPU embedder."""
    configure_gpu_pool(1)
    seen: list[float | None] = []

    @coco.fn.as_async(runner=coco.GPU)
    def inner(x: int) -> int:
        seen.append(current_gpu_fraction())
        return x

    @coco.fn.as_async(runner=coco.GPU(0.5))
    async def outer(x: int) -> int:
        return await inner(x)

    results = await asyncio.wait_for(
        asyncio.gather(outer(1), outer(2)), _LEAK_TIMEOUT_SECS
    )
    assert list(results) == [1, 2]
    assert seen == [0.5, 0.5]


@pytest.mark.asyncio
async def test_batched_fn_called_inside_and_outside_gpu_fns_does_not_hang() -> None:
    """A batched function called both inside a GPU function and outside any
    keeps the two apart: a batch outside, waiting for the GPU, never holds back
    one inside, whose caller holds that GPU."""
    configure_gpu_pool(1)

    @coco.fn.as_async(batching=True, runner=coco.GPU)
    async def encode(xs: list[int]) -> list[int]:
        return [x * 2 for x in xs]

    @coco.fn.as_async(batching=True)
    async def embed_chunks(xs: list[int]) -> list[int]:
        await asyncio.sleep(0.1)
        return list(await asyncio.gather(*(encode(x) for x in xs)))

    @coco.fn.as_async(runner=coco.GPU)
    async def gpu_step(x: int) -> int:
        return await embed_chunks(x) + 1

    async def step_once_a_batch_outside_runs() -> int:
        # The batch outside is running when the step takes the GPU and calls in.
        await asyncio.sleep(0.02)
        return await gpu_step(10)

    results = await asyncio.wait_for(
        asyncio.gather(embed_chunks(1), step_once_a_batch_outside_runs()),
        _LEAK_TIMEOUT_SECS,
    )
    assert list(results) == [2, 21]


@pytest.mark.asyncio
async def test_batched_fn_bounds_in_flight_batches_for_each_gpu_call() -> None:
    """Calls made inside different GPU calls never share a batch or a queue, so
    `max_in_flight` bounds the batches of each separately."""
    configure_gpu_pool(2)
    running = _Concurrency()

    @coco.fn.as_async(batching=True, max_in_flight=1)
    async def batched(xs: list[int]) -> list[int]:
        with running:
            await asyncio.sleep(0.2)
        return xs

    @coco.fn.as_async(runner=coco.GPU)
    async def outer(x: int) -> int:
        return await batched(x)

    results = await asyncio.wait_for(
        asyncio.gather(outer(1), outer(2)), _LEAK_TIMEOUT_SECS
    )
    assert list(results) == [1, 2]
    assert running.peak == 2


@pytest.mark.asyncio
async def test_batched_body_that_outlives_its_gpu_caller_runs_gpu_fns_on_its_share() -> (
    None
):
    """A caller that stops waiting for a batch without cancelling it, as when a
    sibling in `asyncio.gather` raises, finishes first; the body still holds its
    share, and a GPU function it calls runs on that share."""
    configure_gpu_pool(1)
    started, go_on = asyncio.Event(), asyncio.Event()
    fractions: list[float | None] = []

    @coco.fn.as_async(runner=coco.GPU)
    async def encode(x: int) -> int:
        fractions.append(current_gpu_fraction())
        return x * 2

    results: list[list[int]] = []

    @coco.fn.as_async(batching=True)
    async def embed_chunks(xs: list[int]) -> list[int]:
        started.set()
        await go_on.wait()
        out = [await encode(x) for x in xs]
        results.append(out)
        return out

    async def fails() -> int:
        await started.wait()
        raise ValueError("boom")

    @coco.fn.as_async(runner=coco.GPU)
    async def gpu_step(x: int) -> list[Any]:
        return list(await asyncio.gather(embed_chunks(x), fails()))

    with pytest.raises(ValueError, match="boom"):
        await asyncio.wait_for(gpu_step(10), _LEAK_TIMEOUT_SECS)
    go_on.set()

    async def body_done() -> None:
        while not results:
            await asyncio.sleep(0.01)

    await asyncio.wait_for(body_done(), _LEAK_TIMEOUT_SECS)
    assert results == [[20]]
    assert fractions == [1.0]
    # The share went back once the body finished.
    assert (
        await asyncio.wait_for(
            GPURunner(1.0).run_sync_fn(lambda: "admitted"), _LEAK_TIMEOUT_SECS
        )
        == "admitted"
    )


@pytest.mark.asyncio
async def test_cancelled_gpu_fn_keeps_its_gpu_while_a_batched_body_it_called_runs() -> (
    None
):
    """A batched function without a runner runs its body on its caller's share
    and holds it meanwhile, as a GPU function called there would."""
    configure_gpu_pool(1)
    started, release = threading.Event(), threading.Event()

    @coco.fn.as_async(batching=True)
    def batched(xs: list[int]) -> list[int]:
        started.set()
        release.wait(_LEAK_TIMEOUT_SECS)
        return xs

    @coco.fn.as_async(runner=coco.GPU)
    async def outer() -> int:
        return await batched(1)

    outer_task = asyncio.create_task(outer())
    assert await asyncio.to_thread(started.wait, _LEAK_TIMEOUT_SECS)
    outer_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await outer_task

    next_call = asyncio.create_task(GPURunner(1.0).run_sync_fn(lambda: "admitted"))
    await asyncio.sleep(0.2)
    assert not next_call.done()
    release.set()
    assert await asyncio.wait_for(next_call, _LEAK_TIMEOUT_SECS) == "admitted"
