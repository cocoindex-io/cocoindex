"""Utilities for adapting between synchronous and asynchronous interfaces."""

from __future__ import annotations

__all__ = ["async_to_sync_iter", "sync_to_async_iter"]

import asyncio as _asyncio
import contextvars as _contextvars
import queue as _queue
import threading as _threading
from typing import (
    AsyncGenerator,
    AsyncIterator,
    Callable,
    Iterator,
)
from typing_extensions import TypeVar as _TypeVar

_T = _TypeVar("_T")

DEFAULT_QUEUE_SIZE = 1024
_MAX_BURST = 64


def _put_until_stopped(
    q: _queue.Queue[_T], item: _T, stop_event: _threading.Event
) -> bool:
    while not stop_event.is_set():
        try:
            q.put(item, timeout=0.1)
            return True
        except _queue.Full:
            pass
    return False


async def sync_to_async_iter(
    sync_iter_fn: Callable[[], Iterator[_T]],
    *,
    max_queue_size: int = DEFAULT_QUEUE_SIZE,
) -> AsyncGenerator[_T, None]:
    """
    Adapt a synchronous iterator function to an asynchronous iterator.

    This function takes a callable that returns a synchronous iterator and
    converts it to an async iterator. The sync iteration runs in a separate
    thread to avoid blocking the event loop.

    Args:
        sync_iter_fn: A callable that returns a synchronous iterator (e.g., a
            generator function or lambda). Takes no arguments.
        max_queue_size: Maximum number of items to buffer in the queue between
            the producer thread and async consumer. Defaults to 1024.

    Yields:
        Values produced by the synchronous iterator.

    Raises:
        Any exception raised by the synchronous iterator is re-raised in the
        async context.

    Example:
        >>> def sync_generator(start: int, end: int):
        ...     for i in range(start, end):
        ...         yield i
        ...
        >>> async def main():
        ...     async for value in sync_to_async_iter(lambda: sync_generator(0, 5)):
        ...         print(value)
    """
    # Queue to communicate values/exceptions from sync thread to async consumer.
    # Each item is (is_done_or_error, value_or_exception).
    q: _queue.Queue[tuple[bool, _T | Exception]] = _queue.Queue(maxsize=max_queue_size)
    stop_event = _threading.Event()

    def producer() -> None:
        end: tuple[bool, _T | Exception] = (True, StopIteration())
        try:
            for item in sync_iter_fn():
                if not _put_until_stopped(q, (False, item), stop_event):
                    break
        except Exception as e:  # pylint: disable=broad-except
            end = (True, e)
        finally:
            _put_until_stopped(q, end, stop_event)

    _ctx = _contextvars.copy_context()
    loop = _asyncio.get_running_loop()
    thread = _threading.Thread(target=lambda: _ctx.run(producer), daemon=True)
    thread.start()

    try:
        # Only this consumer removes items. Drain short bursts locally, then
        # await again so a busy producer cannot starve other tasks or cancellation.
        remaining = 0
        while True:
            if remaining and not q.empty():
                is_done_or_error, value = q.get_nowait()
                remaining -= 1
            else:
                # An executor worker must not inherit the consumer's context
                # when it starts on free-threaded Python.
                is_done_or_error, value = await _contextvars.Context().run(
                    lambda: loop.run_in_executor(None, q.get)
                )
                remaining = _MAX_BURST - 1
            if is_done_or_error:
                if isinstance(value, StopIteration):
                    break
                raise value  # type: ignore[misc]
            yield value  # type: ignore[misc]
    finally:
        # Signal the producer to stop if consumer exits early
        stop_event.set()
        # Drain the queue to unblock producer if it's blocked on put()
        try:
            while True:
                q.get_nowait()
        except _queue.Empty:
            pass
        # Cancelling the await does not cancel the executor's blocking q.get().
        # Leave a terminal item so that worker can exit, even if the source is
        # still blocked in I/O and cannot send its own completion marker.
        try:
            q.put_nowait((True, StopIteration()))
        except _queue.Full:
            pass
        # Joining directly would block the event loop while the producer exits.
        await _contextvars.Context().run(
            lambda: loop.run_in_executor(None, thread.join, 1.0)
        )


def async_to_sync_iter(
    async_iter_fn: Callable[[], AsyncIterator[_T]],
    *,
    max_queue_size: int = DEFAULT_QUEUE_SIZE,
) -> Iterator[_T]:
    """
    Adapt an asynchronous iterator function to a synchronous iterator.

    This function takes a callable that returns an async iterator and
    converts it to a sync iterator. The async iteration runs in a separate
    thread with its own event loop.

    Args:
        async_iter_fn: A callable that returns an async iterator.
            Takes no arguments.
        max_queue_size: Maximum number of items to buffer in the queue between
            the producer thread and sync consumer. Defaults to 1024.

    Yields:
        Values produced by the async iterator.

    Raises:
        RuntimeError: If called from within a running event loop.
        Any exception raised by the async iterator is re-raised.

    Example:
        >>> async def async_generator(start: int, end: int):
        ...     for i in range(start, end):
        ...         yield i
        ...
        >>> for value in async_to_sync_iter(lambda: async_generator(0, 5)):
        ...     print(value)
    """
    try:
        _asyncio.get_running_loop()
    except RuntimeError:
        pass  # No running loop, which is what we want
    else:
        raise RuntimeError(
            "async_to_sync_iter must not be called from a running event loop"
        )

    q: _queue.Queue[tuple[bool, _T | Exception]] = _queue.Queue(maxsize=max_queue_size)
    stop_event = _threading.Event()

    def producer() -> None:
        async def run_async() -> None:
            end: tuple[bool, _T | Exception] = (True, StopIteration())
            try:
                async for item in async_iter_fn():
                    if not _put_until_stopped(q, (False, item), stop_event):
                        break
            except Exception as e:  # pylint: disable=broad-except
                end = (True, e)
            finally:
                _put_until_stopped(q, end, stop_event)

        _asyncio.run(run_async())

    _ctx = _contextvars.copy_context()
    thread = _threading.Thread(target=lambda: _ctx.run(producer), daemon=True)
    thread.start()

    try:
        while True:
            is_done_or_error, value = q.get()
            if is_done_or_error:
                if isinstance(value, StopIteration):
                    break
                raise value  # type: ignore[misc]
            yield value  # type: ignore[misc]
    finally:
        # Signal the producer to stop if consumer exits early
        stop_event.set()
        # Drain the queue to unblock producer if it's blocked on put()
        try:
            while True:
                q.get_nowait()
        except _queue.Empty:
            pass
        thread.join(timeout=1.0)
