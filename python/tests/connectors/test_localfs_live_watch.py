"""Tests for how the live localfs source schedules the changes it sees.

They drive ``watch()`` with file events sent by hand and a subscriber that
records what it is asked to do, so that timing is under the test's control.
End-to-end live tests, with the OS watcher and the engine, are in
``test_localfs_live.py``.
"""

from __future__ import annotations

import asyncio
import contextlib
import datetime
import os
import sys
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

import pytest
import watchdog.observers
from watchdog.events import (
    DirDeletedEvent,
    FileCreatedEvent,
    FileDeletedEvent,
    FileModifiedEvent,
    FileMovedEvent,
    FileOpenedEvent,
    FileSystemEvent,
    FileSystemEventHandler,
)

from cocoindex._internal.api import ComponentMountHandle
from cocoindex._internal.live_component import LiveMapSubscriber
from cocoindex.connectors import localfs
from cocoindex.connectors.localfs import _live_watch
from cocoindex.connectors.localfs._live_watch import _Debouncer
from cocoindex.connectors.localfs._source import _LiveDirItems

# =============================================================================
# _Debouncer
# =============================================================================


class TestDebouncer:
    def test_due_after_the_quiet_period(self) -> None:
        debouncer: _Debouncer[str] = _Debouncer(quiet=1.0, max_wait=5.0)
        debouncer.touch("a", 10.0)
        assert debouncer.next_due() == 11.0
        assert debouncer.pop_due(10.99) == []
        assert debouncer.pop_due(11.0) == ["a"]
        assert debouncer.pop_due(100.0) == []
        assert debouncer.next_due() is None

    def test_a_later_change_restarts_the_quiet_period(self) -> None:
        debouncer: _Debouncer[str] = _Debouncer(quiet=1.0, max_wait=5.0)
        debouncer.touch("a", 10.0)
        debouncer.touch("a", 10.6)
        assert debouncer.pop_due(11.0) == []
        assert debouncer.pop_due(11.59) == []
        assert debouncer.pop_due(11.6) == ["a"]

    def test_each_key_has_its_own_quiet_period(self) -> None:
        debouncer: _Debouncer[str] = _Debouncer(quiet=1.0, max_wait=5.0)
        debouncer.touch("a", 10.0)
        debouncer.touch("b", 10.5)
        debouncer.touch("b", 10.9)
        assert debouncer.pop_due(11.0) == ["a"]
        assert debouncer.pop_due(11.9) == ["b"]

    def test_a_key_that_never_goes_quiet_is_due_at_the_maximum_wait(self) -> None:
        debouncer: _Debouncer[str] = _Debouncer(quiet=1.0, max_wait=5.0)
        now = 10.0
        while now < 14.95:
            debouncer.touch("a", now)
            assert debouncer.pop_due(now) == []
            now += 0.5
        assert debouncer.pop_due(14.99) == []
        assert debouncer.pop_due(15.0) == ["a"]
        # The next change starts a new wait.
        debouncer.touch("a", 15.2)
        assert debouncer.pop_due(16.19) == []
        assert debouncer.pop_due(16.2) == ["a"]

    def test_due_keys_come_earliest_first(self) -> None:
        debouncer: _Debouncer[str] = _Debouncer(quiet=1.0, max_wait=5.0)
        debouncer.touch("late", 10.0)
        debouncer.touch("early", 10.2)
        debouncer.touch("late", 10.5)
        debouncer.touch("same-time-1", 10.3)
        debouncer.touch("same-time-2", 10.3)
        assert debouncer.pop_due(20.0) == [
            "early",
            "same-time-1",
            "same-time-2",
            "late",
        ]

    def test_without_a_quiet_period_a_key_is_due_at_once(self) -> None:
        debouncer: _Debouncer[str] = _Debouncer(quiet=0.0, max_wait=0.0)
        debouncer.touch("a", 10.0)
        debouncer.touch("a", 10.0)
        assert debouncer.pop_due(10.0) == ["a"]
        assert debouncer.next_due() is None


# =============================================================================
# The options of walk_dir
# =============================================================================


class TestDebounceOptions:
    def test_defaults(self, tmp_path: Path) -> None:
        walker = localfs.walk_dir(tmp_path, live=True)
        assert walker._debounce == datetime.timedelta(milliseconds=100)
        assert walker._debounce_max_wait == datetime.timedelta(seconds=1)

    def test_max_wait_follows_debounce(self, tmp_path: Path) -> None:
        walker = localfs.walk_dir(
            tmp_path, live=True, debounce=datetime.timedelta(seconds=2)
        )
        assert walker._debounce_max_wait == datetime.timedelta(seconds=20)

    def test_explicit_max_wait(self, tmp_path: Path) -> None:
        walker = localfs.walk_dir(
            tmp_path,
            live=True,
            debounce=datetime.timedelta(milliseconds=300),
            debounce_max_wait=datetime.timedelta(seconds=2),
        )
        assert walker._debounce == datetime.timedelta(milliseconds=300)
        assert walker._debounce_max_wait == datetime.timedelta(seconds=2)

    def test_none_turns_debouncing_off(self, tmp_path: Path) -> None:
        walker = localfs.walk_dir(
            tmp_path,
            live=True,
            debounce=None,
            debounce_max_wait=datetime.timedelta(seconds=2),
        )
        assert walker._debounce == datetime.timedelta(0)
        assert walker._debounce_max_wait == datetime.timedelta(0)

    def test_max_wait_shorter_than_debounce_is_refused(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match="debounce_max_wait"):
            localfs.walk_dir(
                tmp_path,
                live=True,
                debounce=datetime.timedelta(seconds=2),
                debounce_max_wait=datetime.timedelta(seconds=1),
            )

    def test_negative_debounce_is_refused(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match="debounce"):
            localfs.walk_dir(
                tmp_path, live=True, debounce=datetime.timedelta(seconds=-1)
            )


# =============================================================================
# watch()
# =============================================================================


class _FakeObserver:
    """Stands in for a watchdog observer: the test sends the events."""

    def __init__(self) -> None:
        self.handler: FileSystemEventHandler | None = None
        self.path: str | None = None
        self.stopped = False

    def schedule(
        self, handler: FileSystemEventHandler, path: str, *, recursive: bool
    ) -> None:
        self.handler = handler
        self.path = path

    def start(self) -> None:
        pass

    def stop(self) -> None:
        self.stopped = True

    def join(self, timeout: float | None = None) -> None:
        pass


class _Handle(ComponentMountHandle):
    """The handle of one update or delete, ready when the test says so."""

    def __init__(self, recorder: _Recorder, key: str) -> None:
        super().__init__([])
        self._recorder = recorder
        self._key = key

    async def ready(self) -> None:
        recorder = self._recorder
        try:
            while self._key in recorder.held:
                await asyncio.sleep(0.005)
        except asyncio.CancelledError:
            recorder.cancelled.append(self._key)
            raise
        if self._key in recorder.failing:
            raise recorder.failing[self._key]
        recorder.finished.append(self._key)


class _Recorder(LiveMapSubscriber[str, localfs.File]):
    """A subscriber that records what the watch asks of it."""

    def __init__(self) -> None:
        # Not backed by a live component: every method is overridden.
        self.is_ready = asyncio.Event()
        self.scans = 0
        # ("update" | "delete", key, loop time), in call order.
        self.calls: list[tuple[str, str, float]] = []
        # The scans and the calls, in order: "scan", "update a.txt", ...
        self.log: list[str] = []
        # Keys whose handles stay unready while they are in here.
        self.held: set[str] = set()
        # What the handle of a key raises from ready().
        self.failing: dict[str, BaseException] = {}
        self.finished: list[str] = []
        self.cancelled: list[str] = []

    @property
    def ops(self) -> list[tuple[str, str]]:
        return [(op, key) for op, key, _ in self.calls]

    def times(self, key: str) -> list[float]:
        return [at for _, called_key, at in self.calls if called_key == key]

    async def update_all(self) -> None:
        self.scans += 1
        self.log.append("scan")

    async def mark_ready(self) -> None:
        self.is_ready.set()

    async def update(self, key: str, value: localfs.File) -> ComponentMountHandle:
        self.calls.append(("update", key, asyncio.get_running_loop().time()))
        self.log.append(f"update {key}")
        return _Handle(self, key)

    async def delete(self, key: str) -> ComponentMountHandle:
        self.calls.append(("delete", key, asyncio.get_running_loop().time()))
        self.log.append(f"delete {key}")
        return _Handle(self, key)


class _Watch:
    def __init__(self, root: Path, all_observers: list[_FakeObserver]) -> None:
        self.root = root
        self._all_observers = all_observers
        self.task: asyncio.Task[None]

    @property
    def observers(self) -> list[_FakeObserver]:
        """The observers of this watch, oldest first.

        A live app that an earlier test in the process left running makes
        observers too (at its periodic rescan), and gets a fake one while the
        patch is in place. Those are for another directory.
        """
        return [o for o in self._all_observers if o.path == str(self.root)]

    def path(self, name: str) -> Path:
        return self.root / name

    def emit(self, event: FileSystemEvent) -> None:
        handler = self.observers[-1].handler
        assert handler is not None
        handler.on_any_event(event)

    def modify(self, name: str) -> None:
        self.emit(FileModifiedEvent(str(self.path(name))))


@contextlib.asynccontextmanager
async def _watching(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    recorder: _Recorder,
    **options: Any,
) -> AsyncIterator[_Watch]:
    """Watch ``tmp_path`` with a fake observer until the block ends.

    ``options`` go to ``walk_dir``. There is no periodic rescan unless they
    ask for one.
    """
    observers: list[_FakeObserver] = []

    def new_observer() -> _FakeObserver:
        observers.append(_FakeObserver())
        return observers[-1]

    monkeypatch.setattr(watchdog.observers, "Observer", new_observer)
    options.setdefault("rescan_interval", None)
    items = localfs.walk_dir(tmp_path, live=True, recursive=True, **options).items()
    assert isinstance(items, _LiveDirItems)
    watch = _Watch(tmp_path.resolve(), observers)
    watch.task = asyncio.create_task(items.watch(recorder))
    try:
        await asyncio.wait_for(recorder.is_ready.wait(), timeout=5)
        yield watch
    finally:
        watch.task.cancel()
        await asyncio.gather(watch.task, return_exceptions=True)


async def _until(condition: Callable[[], bool], *, timeout: float = 10.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not condition():
        assert asyncio.get_running_loop().time() < deadline, "condition not reached"
        await asyncio.sleep(0.005)


async def _settle() -> None:
    """Let the watch act on everything that is due now."""
    for _ in range(20):
        await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_burst_of_writes_to_one_file_is_applied_once_after_the_quiet_period(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "a.txt").write_text("a")
    recorder = _Recorder()
    debounce = datetime.timedelta(milliseconds=500)
    async with _watching(tmp_path, monkeypatch, recorder, debounce=debounce) as watch:
        # Several writes, 20 ms apart: each one restarts the quiet period.
        for _ in range(5):
            watch.modify("a.txt")
            await asyncio.sleep(0.02)
        burst_end = asyncio.get_running_loop().time()
        watch.modify("a.txt")
        await _settle()
        assert recorder.ops == []

        await _until(lambda: recorder.ops != [])
        assert recorder.times("a.txt")[0] >= burst_end + debounce.total_seconds()
        # Nothing else follows.
        await asyncio.sleep(2 * debounce.total_seconds())
        assert recorder.ops == [("update", "a.txt")]


@pytest.mark.asyncio
async def test_file_that_keeps_changing_is_applied_at_the_maximum_wait(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "a.txt").write_text("a")
    recorder = _Recorder()
    debounce = datetime.timedelta(seconds=1)
    max_wait = datetime.timedelta(seconds=1.5)
    async with _watching(
        tmp_path, monkeypatch, recorder, debounce=debounce, debounce_max_wait=max_wait
    ) as watch:
        loop = asyncio.get_running_loop()
        started = loop.time()
        changes: list[float] = []
        # A change every 10 ms: the file is never quiet for a second.
        while len(recorder.calls) < 2:
            assert loop.time() < started + 15
            changes.append(loop.time())
            watch.modify("a.txt")
            await asyncio.sleep(0.01)

        assert recorder.ops == [("update", "a.txt")] * 2
        first, second = recorder.times("a.txt")
        assert first >= started + max_wait.total_seconds()
        # Each wait starts at the first change after the file was last applied.
        assert second >= first + max_wait.total_seconds()
        # Both times the file was applied while it was still changing.
        for applied_at in (first, second):
            last_change = max(at for at in changes if at <= applied_at)
            assert applied_at - last_change < debounce.total_seconds()


@pytest.mark.asyncio
async def test_default_debounces_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With no option set, a change waits 100 ms for its file to go quiet."""
    (tmp_path / "a.txt").write_text("a")
    recorder = _Recorder()
    async with _watching(tmp_path, monkeypatch, recorder) as watch:
        seen_at = asyncio.get_running_loop().time()
        for _ in range(3):
            watch.modify("a.txt")
        await _settle()
        assert recorder.ops == []
        await _until(lambda: recorder.ops != [])
        assert recorder.times("a.txt")[0] >= seen_at + 0.1
        await asyncio.sleep(0.3)
        assert recorder.ops == [("update", "a.txt")]


@pytest.mark.asyncio
async def test_without_debounce_a_change_is_applied_at_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "a.txt").write_text("a")
    recorder = _Recorder()
    async with _watching(tmp_path, monkeypatch, recorder, debounce=None) as watch:
        watch.modify("a.txt")
        await _settle()
        assert recorder.ops == [("update", "a.txt")]
        await _until(lambda: recorder.finished == ["a.txt"])
        # Each later change is applied too.
        watch.modify("a.txt")
        await _settle()
        assert recorder.ops == [("update", "a.txt")] * 2


@pytest.mark.asyncio
async def test_unfinished_file_does_not_hold_up_another(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "slow.txt").write_text("slow")
    (tmp_path / "fast.txt").write_text("fast")
    recorder = _Recorder()
    recorder.held.add("slow.txt")
    async with _watching(tmp_path, monkeypatch, recorder, debounce=None) as watch:
        watch.modify("slow.txt")
        await _until(lambda: recorder.ops == [("update", "slow.txt")])
        watch.modify("fast.txt")
        await _until(lambda: recorder.finished == ["fast.txt"])
        assert recorder.ops == [("update", "slow.txt"), ("update", "fast.txt")]

        recorder.held.clear()
        await _until(lambda: recorder.finished == ["fast.txt", "slow.txt"])


@pytest.mark.asyncio
async def test_changes_to_a_file_being_applied_wait_and_the_latest_state_wins(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "a.txt"
    path.write_text("a")
    recorder = _Recorder()
    recorder.held.add("a.txt")
    async with _watching(tmp_path, monkeypatch, recorder, debounce=None) as watch:
        watch.modify("a.txt")
        await _until(lambda: recorder.ops == [("update", "a.txt")])

        # While the update runs: another write, then the file is deleted.
        watch.modify("a.txt")
        await _settle()
        path.unlink()
        watch.emit(FileDeletedEvent(str(watch.path("a.txt"))))
        await asyncio.sleep(0.2)
        assert recorder.ops == [("update", "a.txt")]

        # Once it has finished, the file is deleted: the write before the
        # delete is not applied after it, nor at all.
        recorder.held.clear()
        await _until(lambda: recorder.finished == ["a.txt", "a.txt"])
        assert recorder.ops == [("update", "a.txt"), ("delete", "a.txt")]


@pytest.mark.asyncio
async def test_what_is_applied_is_the_file_as_it_is_not_the_last_event(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "kept.txt").write_text("kept")
    recorder = _Recorder()
    async with _watching(tmp_path, monkeypatch, recorder, debounce=None) as watch:
        # Events can arrive in another order than the changes happened: a
        # file that was deleted, with its write reported last, is deleted.
        watch.emit(FileDeletedEvent(str(watch.path("gone.txt"))))
        watch.modify("gone.txt")
        # A file that is there, with a delete reported last, is updated.
        watch.modify("kept.txt")
        watch.emit(FileDeletedEvent(str(watch.path("kept.txt"))))
        # A path that is no longer a file is deleted.
        (tmp_path / "now-a-dir.txt").mkdir()
        watch.modify("now-a-dir.txt")
        await _until(lambda: len(recorder.ops) == 3)
        assert recorder.ops == [
            ("delete", "gone.txt"),
            ("update", "kept.txt"),
            ("delete", "now-a-dir.txt"),
        ]


@pytest.mark.asyncio
@pytest.mark.skipif(sys.platform == "win32", reason="needs POSIX permission bits")
async def test_file_that_cannot_be_looked_at_is_left_as_it_is(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    locked = tmp_path / "locked"
    locked.mkdir()
    (locked / "a.txt").write_text("a")
    (tmp_path / "b.txt").write_text("b")
    locked.chmod(0)
    try:
        if os.access(locked / "a.txt", os.F_OK):
            pytest.skip("permission bits do not stop this user (root?)")
        recorder = _Recorder()
        async with _watching(tmp_path, monkeypatch, recorder, debounce=None) as watch:
            # Neither updated nor deleted: the file may well be there.
            watch.modify("locked/a.txt")
            watch.modify("b.txt")
            await _until(lambda: recorder.finished == ["b.txt"])
            assert recorder.ops == [("update", "b.txt")]

            locked.chmod(0o755)
            watch.modify("locked/a.txt")
            await _until(lambda: len(recorder.ops) == 2)
            assert recorder.ops[1] == ("update", "locked/a.txt")
    finally:
        locked.chmod(0o755)


@pytest.mark.asyncio
async def test_move_deletes_the_old_path_and_updates_the_new_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "new.txt").write_text("moved")
    recorder = _Recorder()
    async with _watching(tmp_path, monkeypatch, recorder, debounce=None) as watch:
        watch.emit(
            FileMovedEvent(str(watch.path("old.txt")), str(watch.path("new.txt")))
        )
        await _until(lambda: len(recorder.ops) == 2)
        assert recorder.ops == [("delete", "old.txt"), ("update", "new.txt")]


@pytest.mark.asyncio
async def test_events_that_change_nothing_are_ignored(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "a.txt").write_text("a")
    (tmp_path / "b.txt").write_text("b")
    recorder = _Recorder()
    async with _watching(tmp_path, monkeypatch, recorder, debounce=None) as watch:
        # Reading a file opens it; applying that would never end.
        watch.emit(FileOpenedEvent(str(watch.path("a.txt"))))
        watch.emit(FileCreatedEvent(str(watch.root.parent / "outside.txt")))
        watch.modify("b.txt")
        await _until(lambda: recorder.ops != [])
        await _settle()
        assert recorder.ops == [("update", "b.txt")]


@pytest.mark.asyncio
async def test_flood_of_events_is_looked_at_in_turns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_live_watch, "_EVENTS_PER_TURN", 3)
    names = [f"{i}.txt" for i in range(10)]
    for name in names:
        (tmp_path / name).write_text(name)
    recorder = _Recorder()
    async with _watching(tmp_path, monkeypatch, recorder, debounce=None) as watch:
        for name in names:
            watch.modify(name)
        await _until(lambda: sorted(recorder.finished) == names)
        assert [key for _, key in recorder.ops] == names


@pytest.mark.asyncio
async def test_failure_to_apply_a_change_ends_the_watch_with_that_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "bad.txt").write_text("bad")
    (tmp_path / "slow.txt").write_text("slow")
    recorder = _Recorder()
    recorder.held.add("slow.txt")
    recorder.failing["bad.txt"] = RuntimeError("handler said no")
    async with _watching(tmp_path, monkeypatch, recorder, debounce=None) as watch:
        watch.modify("slow.txt")
        watch.modify("bad.txt")
        with pytest.raises(RuntimeError, match="handler said no"):
            await asyncio.wait_for(watch.task, timeout=10)
        # The watch waits for nothing it started, and stops watching.
        assert recorder.cancelled == ["slow.txt"]
        assert watch.observers[-1].stopped


@pytest.mark.asyncio
async def test_cancelling_the_watch_cancels_what_it_started(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("a.txt", "b.txt"):
        (tmp_path / name).write_text(name)
    recorder = _Recorder()
    recorder.held.update({"a.txt", "b.txt"})
    tasks_before = asyncio.all_tasks()
    async with _watching(tmp_path, monkeypatch, recorder, debounce=None) as watch:
        watch.modify("a.txt")
        watch.modify("b.txt")
        await _until(lambda: len(recorder.ops) == 2)
        watch.task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await watch.task
        assert sorted(recorder.cancelled) == ["a.txt", "b.txt"]
        assert watch.observers[-1].stopped
    assert asyncio.all_tasks() == tasks_before


@pytest.mark.asyncio
async def test_changes_being_applied_at_one_time_are_bounded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_live_watch, "_MAX_APPLYING", 2)
    names = [f"{i}.txt" for i in range(5)]
    for name in names:
        (tmp_path / name).write_text(name)
    recorder = _Recorder()
    recorder.held.update(names)
    async with _watching(tmp_path, monkeypatch, recorder, debounce=None) as watch:
        for name in names:
            watch.modify(name)
        await _until(lambda: len(recorder.ops) == 2)
        await asyncio.sleep(0.3)
        assert recorder.ops == [("update", "0.txt"), ("update", "1.txt")]

        # A place that frees up goes to the file that has waited longest.
        recorder.held.discard("1.txt")
        await _until(lambda: len(recorder.ops) == 3)
        await asyncio.sleep(0.1)
        assert recorder.ops[2:] == [("update", "2.txt")]

        recorder.held.clear()
        await _until(lambda: sorted(recorder.finished) == names)
        assert [key for _, key in recorder.ops] == names


@pytest.mark.asyncio
async def test_deleted_directory_is_rescanned_after_the_changes_being_applied(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "a.txt").write_text("a")
    recorder = _Recorder()
    recorder.held.add("a.txt")
    async with _watching(tmp_path, monkeypatch, recorder) as watch:
        assert recorder.scans == 1
        watch.modify("a.txt")
        await _until(lambda: recorder.ops == [("update", "a.txt")])

        # Each deleted directory asks for a rescan; one rescan covers them.
        for name in ("sub", "sub/inner", "other"):
            watch.emit(DirDeletedEvent(str(watch.path(name))))
        # A change seen before the rescan is applied after it.
        (tmp_path / "b.txt").write_text("b")
        watch.modify("b.txt")
        await asyncio.sleep(0.3)
        assert recorder.scans == 1
        assert recorder.ops == [("update", "a.txt")]

        recorder.held.clear()
        await _until(lambda: recorder.finished == ["a.txt", "b.txt"])
        await asyncio.sleep(0.3)
        assert recorder.log == ["scan", "update a.txt", "scan", "update b.txt"]


@pytest.mark.asyncio
async def test_periodic_rescan_replaces_the_watcher(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "a.txt").write_text("a")
    recorder = _Recorder()
    async with _watching(
        tmp_path,
        monkeypatch,
        recorder,
        rescan_interval=datetime.timedelta(milliseconds=500),
        # Longer than the rescan interval: the change below is still waiting
        # when the watcher is replaced.
        debounce=datetime.timedelta(milliseconds=800),
    ) as watch:
        first = watch.observers[0]
        watch.modify("a.txt")
        await _until(lambda: recorder.scans >= 2)
        assert first.stopped
        assert len(watch.observers) >= 2
        # A change the old watcher saw is not lost with it.
        assert recorder.ops == []
        await _until(lambda: recorder.ops == [("update", "a.txt")])

        # The new watcher's events are followed.
        (tmp_path / "b.txt").write_text("b")
        watch.modify("b.txt")
        await _until(lambda: ("update", "b.txt") in recorder.ops)
    assert all(observer.stopped for observer in watch.observers)
