"""Helpers for tests that check what the engine keeps alive."""

import gc
import time
from typing import Callable

from cocoindex._internal import core

__all__ = ["collect_garbage", "eventually_after_collection"]


def collect_garbage() -> None:
    """Run the cycle collector over everything the engine has let go of.

    An engine thread that drops a Python object while detached from the
    interpreter only queues the drop. The queue is applied the next time a
    thread enters the extension module, which the first call below does.
    """
    core.fingerprint_str("")
    gc.collect()


def eventually_after_collection(
    condition: Callable[[], bool], *, timeout: float = 10.0
) -> bool:
    """Whether ``condition`` comes to hold within ``timeout`` seconds, checked
    after a :func:`collect_garbage` each time.

    The engine releases what a run held from its own threads, which can be
    shortly after ``update()`` returns, so a single check right away may come
    too early.
    """
    deadline = time.monotonic() + timeout
    while True:
        collect_garbage()
        if condition():
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.02)
