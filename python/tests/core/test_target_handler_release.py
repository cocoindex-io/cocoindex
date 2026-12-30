"""Tests that the engine keeps a target handler alive only while it needs it.

A handler is freed once nothing else holds it, in the two shapes connectors
give it:

* it stores a sink built from its own bound method
  (``self._sink = TargetActionSink.from_async_fn(self._apply_actions)``), a
  reference cycle the cycle collector has to be able to see;
* it reports attachments, so its target states provider has attachment
  providers under it.

While an action is pending for a sink, the engine does keep the sink's callback
alive, and with it a handler the callback is bound to.
"""

from __future__ import annotations

import gc
import threading
import weakref
from typing import Any, Callable, Collection, Sequence

import pytest

import cocoindex as coco
from tests import common

coco_env = common.create_test_env(__file__)


# =============================================================================
# A handler that stores a sink built from its own bound methods
# =============================================================================


class _SelfSinkHandler:
    """Stores the sink ``build`` makes from this handler's bound methods."""

    def __init__(self, build: Callable[[_SelfSinkHandler], Any]) -> None:
        self._sink = build(self)

    def apply(
        self, context_provider: coco.ContextProvider, actions: Sequence[Any], /
    ) -> None:
        pass

    async def apply_async(
        self, context_provider: coco.ContextProvider, actions: Sequence[Any], /
    ) -> None:
        pass

    def apply_with_slots(
        self,
        context_provider: coco.ContextProvider,
        actions: Sequence[Any],
        child_slots: Any,
        /,
    ) -> None:
        pass

    def child_handler(
        self, context_provider: coco.ContextProvider, action: Any, /
    ) -> coco.TargetHandler[Any, Any, Any]:
        raise AssertionError("never called")


def _apply_nothing(
    context_provider: coco.ContextProvider, actions: Sequence[Any], /
) -> None:
    pass


_SINK_FORMS: dict[str, Callable[[_SelfSinkHandler], Any]] = {
    "from_fn": lambda h: coco.TargetActionSink.from_fn(h.apply),
    "from_async_fn": lambda h: coco.TargetActionSink.from_async_fn(h.apply_async),
    "from_fn_with_child_handler": lambda h: coco.TargetActionSink.from_fn(
        h.apply, child_handler=h.child_handler
    ),
    "from_async_fn_with_child_handler": lambda h: coco.TargetActionSink.from_async_fn(
        h.apply_async, child_handler=h.child_handler
    ),
    # Only the factory is bound to the handler.
    "child_handler_alone": lambda h: coco.TargetActionSink.from_fn(
        _apply_nothing, child_handler=h.child_handler
    ),
    "from_fn_with_children": lambda h: coco.TargetActionSink.from_fn_with_children(
        h.apply_with_slots
    ),
}


@pytest.mark.parametrize("form", list(_SINK_FORMS))
@pytest.mark.filterwarnings("ignore:.*is deprecated:DeprecationWarning")
def test_handler_that_stores_its_own_sink_is_collected(form: str) -> None:
    handlers = [_SelfSinkHandler(_SINK_FORMS[form]) for _ in range(50)]
    refs = [weakref.ref(handler) for handler in handlers]
    del handlers
    gc.collect()
    assert sum(ref() is not None for ref in refs) == 0


# =============================================================================
# A pending action keeps its sink's callback alive
# =============================================================================

_applied: list[tuple[str, list[str]]] = []
_applied_lock = threading.Lock()
_transient_refs: list[weakref.ref[Any]] = []


class _TransientHandler:
    """As a connector's handler, stores a sink built from its own bound method.
    Nothing but an action pending for that sink holds it once the ``reconcile``
    call that built it returns."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.sink = coco.TargetActionSink.from_async_fn(self._apply)

    async def _apply(
        self, context_provider: coco.ContextProvider, actions: Sequence[str], /
    ) -> None:
        # The handlers of the actions still to apply must survive this.
        gc.collect()
        with _applied_lock:
            _applied.append((self.name, list(actions)))


class _SpawningHandler:
    """Routes each target state to the sink of a handler built for it alone."""

    def reconcile(
        self,
        key: coco.StableKey,
        desired_state: str | coco.NonExistenceType,
        prev_possible_records: Collection[str],
        prev_may_be_missing: bool,
        /,
    ) -> coco.TargetReconcileOutput[str, str] | None:
        # The handlers built by earlier calls are held by their pending
        # actions alone, and must survive this.
        gc.collect()
        if coco.is_non_existence(desired_state):
            return None
        assert isinstance(key, str)
        transient = _TransientHandler(key)
        _transient_refs.append(weakref.ref(transient))
        return coco.TargetReconcileOutput(
            action=desired_state,
            sink=transient.sink,
            tracking_record=desired_state,
        )


_spawning_provider = coco.register_root_target_states_provider(
    "test_target_handler_release/spawning", _SpawningHandler()
)


def test_pending_action_keeps_its_handler_until_applied() -> None:
    _applied.clear()
    _transient_refs.clear()

    def declare() -> None:
        for name in ("a", "b", "c"):
            coco.declare_target_state(
                _spawning_provider.target_state(name, f"value of {name}")
            )

    app = coco.App(
        coco.AppConfig(name="test_pending_action_keeps_handler", environment=coco_env),
        declare,
    )
    app.update_blocking()

    # Each action reached the handler built for it, intact.
    assert sorted(_applied) == [
        ("a", ["value of a"]),
        ("b", ["value of b"]),
        ("c", ["value of c"]),
    ]
    # Once applied, nothing holds the handlers.
    assert len(_transient_refs) >= 3
    assert common.eventually_after_collection(
        lambda: all(ref() is None for ref in _transient_refs)
    )


# =============================================================================
# A child handler that reports attachments
# =============================================================================

_child_handler_refs: list[weakref.ref[Any]] = []
_rows_applied: list[str] = []
_stores_own_sink = False


def _apply_rows(
    context_provider: coco.ContextProvider, actions: Sequence[str], /
) -> None:
    with _applied_lock:
        _rows_applied.extend(actions)


_shared_row_sink = coco.TargetActionSink.from_fn(_apply_rows)


class _LeafHandler(coco.TargetHandler[str, str, None]):
    """Handler for the rows of a container, or for one of their attachments.
    With ``_stores_own_sink`` it keeps a sink built from its own bound method,
    as connectors' handlers do; otherwise it uses a module-level sink."""

    def __init__(self, label: str) -> None:
        self._label = label
        self._sink = (
            coco.TargetActionSink.from_fn(self._apply)
            if _stores_own_sink
            else _shared_row_sink
        )
        _child_handler_refs.append(weakref.ref(self))

    def _apply(
        self, context_provider: coco.ContextProvider, actions: Sequence[str], /
    ) -> None:
        _apply_rows(context_provider, actions)

    def reconcile(
        self,
        key: coco.StableKey,
        desired_state: str | coco.NonExistenceType,
        prev_possible_records: Collection[str],
        prev_may_be_missing: bool,
        /,
    ) -> coco.TargetReconcileOutput[str, str] | None:
        if coco.is_non_existence(desired_state):
            return None
        assert isinstance(key, str)
        return coco.TargetReconcileOutput(
            action=f"{self._label}/{key}",
            sink=self._sink,
            tracking_record=desired_state,
        )


class _RowsHandler(_LeafHandler):
    def attachments(self) -> dict[str, _LeafHandler]:
        return {"index": _LeafHandler(f"{self._label}#index")}


def _rows_handler(
    context_provider: coco.ContextProvider, action: str, /
) -> _RowsHandler:
    return _RowsHandler(action)


def _apply_containers(
    context_provider: coco.ContextProvider, actions: Sequence[str], /
) -> None:
    pass


_container_sink = coco.TargetActionSink.from_fn(
    _apply_containers, child_handler=_rows_handler
)


class _ContainerHandler(coco.TargetHandler[None, None, _RowsHandler]):
    """Plans an action for every declared container, changed or not, so each
    run builds the container's row handler anew (as the Postgres connector
    does for a table)."""

    def reconcile(
        self,
        key: coco.StableKey,
        desired_state: None | coco.NonExistenceType,
        prev_possible_records: Collection[None],
        prev_may_be_missing: bool,
        /,
    ) -> coco.TargetReconcileOutput[str, None, _RowsHandler] | None:
        if coco.is_non_existence(desired_state):
            return None
        assert isinstance(key, str)
        return coco.TargetReconcileOutput(
            action=key, sink=_container_sink, tracking_record=None
        )


_containers = coco.register_root_target_states_provider(
    "test_target_handler_release/containers", _ContainerHandler()
)


async def _declare_containers() -> None:
    for name in ("c1", "c2"):
        rows = await coco.mount_target(_containers.target_state(name, None))
        coco.declare_target_state(rows.target_state("row", "v"))
        coco.declare_target_state(rows.attachment("index").target_state("idx", "v"))


@pytest.mark.parametrize("stores_own_sink", [False, True])
def test_child_handler_with_attachments_is_released_after_its_run(
    stores_own_sink: bool,
) -> None:
    global _stores_own_sink
    _stores_own_sink = stores_own_sink
    _child_handler_refs.clear()
    _rows_applied.clear()

    app = coco.App(
        coco.AppConfig(
            name=f"test_child_handler_released_{stores_own_sink}",
            environment=coco_env,
        ),
        _declare_containers,
    )
    runs = 3
    for _ in range(runs):
        app.update_blocking()

    # The rows and the attachments' target states reached their handlers' sinks.
    assert set(_rows_applied) == {"c1/row", "c1#index/idx", "c2/row", "c2#index/idx"}
    # Every run built a row handler and an attachment handler per container.
    assert len(_child_handler_refs) >= runs * 2 * 2
    assert common.eventually_after_collection(
        lambda: all(ref() is None for ref in _child_handler_refs)
    )
