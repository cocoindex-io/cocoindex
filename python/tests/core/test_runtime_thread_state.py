"""An engine thread keeps one Python thread state for all its calls into Python.

The engine calls a target handler's ``reconcile`` on its own threads, which
Python did not start. Creating a thread state for each call and destroying it
after the call is slow (hundreds of microseconds on a free-threaded build),
and loses what Python keeps per thread, such as ``threading.local`` storage.
"""

import threading
from typing import Any, Collection

import cocoindex as coco
from tests import common

coco_env = common.create_test_env(__file__)

_NUM_TARGET_STATES = 200


class _ThreadStateProbe:
    """Target handler recording which thread each ``reconcile`` call ran on,
    and whether the thread's ``threading.local`` storage was still empty."""

    def __init__(self) -> None:
        self._local = threading.local()
        self._lock = threading.Lock()
        self.calls = 0
        self.calls_with_empty_local_storage = 0
        self.thread_ids: set[int] = set()

    def reconcile(
        self,
        key: coco.StableKey,
        desired_state: Any | coco.NonExistenceType,
        prev_possible_records: Collection[Any],
        prev_may_be_missing: bool,
        /,
    ) -> None:
        local_storage_is_empty = not hasattr(self._local, "reconciled")
        self._local.reconciled = True
        with self._lock:
            self.calls += 1
            self.calls_with_empty_local_storage += local_storage_is_empty
            self.thread_ids.add(threading.get_native_id())


_probe = _ThreadStateProbe()
_provider = coco.register_root_target_states_provider(
    "test_runtime_thread_state/probe", _probe
)


def _declare_target_states() -> None:
    for i in range(_NUM_TARGET_STATES):
        coco.declare_target_state(_provider.target_state(i, i))


def test_engine_thread_keeps_its_thread_state() -> None:
    app = coco.App(
        coco.AppConfig(name="test_runtime_thread_state", environment=coco_env),
        _declare_target_states,
    )
    app.update_blocking()

    assert _probe.calls == _NUM_TARGET_STATES
    # Some thread ran more than one call, or the next assertion says nothing.
    assert len(_probe.thread_ids) < _probe.calls
    # A thread found its storage empty on its first call only.
    assert _probe.calls_with_empty_local_storage == len(_probe.thread_ids)
