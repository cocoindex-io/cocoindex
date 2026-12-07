"""Live watching for the local filesystem source.

Turns the file events of a directory into per-file updates and deletes on a
``LiveMapSubscriber``. ``_source`` imports this module only when a live walk is
watched, because it is what needs ``watchdog``.
"""

from __future__ import annotations

import asyncio
import collections
import dataclasses
import functools
import heapq
import itertools
import os
import stat
from collections.abc import Callable, Hashable
from pathlib import Path
from typing import Generic, TypeVar

import watchdog.observers
from watchdog.events import (
    EVENT_TYPE_ATTRIB,
    EVENT_TYPE_CREATED,
    EVENT_TYPE_DELETED,
    EVENT_TYPE_MODIFIED,
    EVENT_TYPE_MOVED,
    FileSystemEvent,
    FileSystemEventHandler,
)
from watchdog.observers.api import BaseObserver

from cocoindex._internal.live_component import LiveMapSubscriber

from ._common import FilePath
from ._source import File

_K = TypeVar("_K", bound=Hashable)

# The most files whose changes are being applied at one time. The app's
# `max_inflight_components` bounds how many of their components run; this
# bounds what waits behind that limit, so that a burst over a large tree (a
# checkout, an unpacked archive) holds a task and a queued run for this many
# files, and only a path for each of the others.
_MAX_APPLYING = 1024

# The most events looked at before other tasks on the event loop get a turn.
_EVENTS_PER_TURN = 1000


@dataclasses.dataclass(slots=True)
class _Pending:
    due: float
    # The latest `due` can become, however often the key is touched.
    latest: float


class _Debouncer(Generic[_K]):
    """Says when each changed key is due.

    A key is due once it has gone ``quiet`` seconds without a change, and no
    later than ``max_wait`` seconds after its first change since it was last
    due, so a key that never goes quiet is still due at that interval.
    ``max_wait`` is at least ``quiet``.
    """

    __slots__ = ("_quiet", "_max_wait", "_pending", "_heap", "_order")

    def __init__(self, quiet: float, max_wait: float) -> None:
        self._quiet = quiet
        self._max_wait = max_wait
        self._pending: dict[_K, _Pending] = {}
        # (due, tie-break, key). Touching a key again pushes a later entry;
        # the earlier one no longer says when the key is due, and `pop_due`
        # drops it.
        self._heap: list[tuple[float, int, _K]] = []
        self._order = itertools.count()

    def touch(self, key: _K, now: float) -> None:
        """Record a change to ``key`` at ``now``."""
        pending = self._pending.get(key)
        if pending is None:
            pending = _Pending(due=now + self._quiet, latest=now + self._max_wait)
            self._pending[key] = pending
        else:
            due = min(now + self._quiet, pending.latest)
            if due <= pending.due:
                return
            pending.due = due
        heapq.heappush(self._heap, (pending.due, next(self._order), key))

    def pop_due(self, now: float) -> list[_K]:
        """Remove and return the keys due at ``now``, the earliest due first."""
        due_keys: list[_K] = []
        while self._heap and self._heap[0][0] <= now:
            due, _, key = heapq.heappop(self._heap)
            pending = self._pending.get(key)
            if pending is not None and pending.due == due:
                del self._pending[key]
                due_keys.append(key)
        return due_keys

    def next_due(self) -> float | None:
        """A time by which to call ``pop_due`` again; ``None`` when no key waits.

        It can be earlier than the next key is due (an entry ``touch`` has
        replaced), never later.
        """
        return self._heap[0][0] if self._heap else None


def _stop_observer(observer: BaseObserver, *, join_timeout: float = 5.0) -> None:
    """Stop and join a watchdog observer.

    All blocking work lives here so callers can offload the entire
    shutdown to a thread via ``asyncio.to_thread(_stop_observer, obs)``.

    TypeError is suppressed because during interpreter shutdown watchdog's
    platform observer may already have its C-library globals torn down
    (e.g. macOS FSEvents calling a function that's been GC'd to None).
    """
    try:
        observer.stop()
    except TypeError:
        pass
    try:
        observer.join(timeout=join_timeout)
    except TypeError:
        pass


class _EventForwarder(FileSystemEventHandler):
    """Hands each event from watchdog's thread to a callback on the event loop."""

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        on_event: Callable[[FileSystemEvent], None],
    ) -> None:
        self._loop = loop
        self._on_event = on_event

    def on_any_event(self, event: FileSystemEvent) -> None:
        self._loop.call_soon_threadsafe(self._on_event, event)


class _DirWatch:
    """One ``watch()`` of a directory: an initial scan, then its changes.

    A change to a file makes the file's path due after the debounce (see
    ``_Debouncer``). A due path is applied by a task of its own, which looks at
    the file as it is at that moment: a file that is there is updated, anything
    else is deleted. So the event that made the path due does not decide what
    happens to it, and a delete cannot be overtaken by an older update.

    The tasks of different paths run side by side, so a slow component holds
    up no other file. A path has one task at a time: a path that comes due
    while its task runs is applied again once that task has finished.
    """

    def __init__(
        self,
        subscriber: LiveMapSubscriber[str, File],
        *,
        root: FilePath,
        root_resolved: Path,
        recursive: bool,
        is_file_included: Callable[[Path], bool],
        rescan_seconds: float | None,
        debounce_seconds: float,
        debounce_max_wait_seconds: float,
    ) -> None:
        self._subscriber = subscriber
        self._root = root
        self._root_resolved = root_resolved
        self._recursive = recursive
        self._is_file_included = is_file_included
        self._rescan_seconds = rescan_seconds
        self._loop = asyncio.get_running_loop()
        # Events not looked at yet, each with the time it arrived.
        self._events: collections.deque[tuple[float, FileSystemEvent]] = (
            collections.deque()
        )
        # Set when there is something for `run` to look at: an event arrived,
        # or a task finished.
        self._wake = asyncio.Event()
        # Changed files, by path relative to the root, and requests for a
        # full rescan (a single key).
        self._changes: _Debouncer[Path] = _Debouncer(
            debounce_seconds, debounce_max_wait_seconds
        )
        self._rescans: _Debouncer[None] = _Debouncer(
            debounce_seconds, debounce_max_wait_seconds
        )
        # Due paths that wait for one of the `_MAX_APPLYING` places, in the
        # order they came due. None of them is in `_applying`.
        self._waiting: dict[Path, None] = {}
        self._applying: dict[Path, asyncio.Task[None]] = {}
        # Paths in `_applying` that came due again meanwhile.
        self._due_again: set[Path] = set()
        # What the first task to fail raised.
        self._failure: BaseException | None = None

    async def run(self) -> None:
        observer = self._start_observer()
        try:
            await self._subscriber.update_all()
            await self._subscriber.mark_ready()

            last_rescan = self._loop.time()
            while True:
                self._wake.clear()
                self._raise_failure()
                now = self._loop.time()

                next_rescan = (
                    None
                    if self._rescan_seconds is None
                    else last_rescan + self._rescan_seconds
                )
                if next_rescan is not None and next_rescan <= now:
                    # Periodic rescan cycle: replace the OS-level watcher
                    # with a fresh one (a new FSEvents/inotify stream), then
                    # do a full rescan to catch anything the old watcher may
                    # have silently dropped. Changes already seen stay due:
                    # the rescan covers them only if it succeeds.
                    await asyncio.to_thread(_stop_observer, observer)
                    observer = self._start_observer()
                    await self._rescan()
                    last_rescan = self._loop.time()
                    continue

                for _ in range(min(len(self._events), _EVENTS_PER_TURN)):
                    self._note_event(*self._events.popleft())
                if self._events:
                    self._wake.set()

                if self._rescans.pop_due(now):
                    await self._rescan()
                    continue

                for relative in self._changes.pop_due(now):
                    if relative in self._applying:
                        self._due_again.add(relative)
                    else:
                        self._waiting[relative] = None
                while self._waiting and len(self._applying) < _MAX_APPLYING:
                    relative = next(iter(self._waiting))
                    del self._waiting[relative]
                    self._start_applying(relative)

                wake_times = [
                    t
                    for t in (
                        next_rescan,
                        self._changes.next_due(),
                        self._rescans.next_due(),
                    )
                    if t is not None
                ]
                await self._sleep(min(wake_times, default=None))
        finally:
            try:
                tasks = list(self._applying.values())
                for task in tasks:
                    task.cancel()
                if tasks:
                    await asyncio.gather(*tasks, return_exceptions=True)
            finally:
                # Offload the blocking stop+join to a thread. During
                # interpreter shutdown the default executor may already be
                # closed, so fall back to a synchronous call (TypeError is
                # suppressed inside _stop_observer).
                try:
                    await asyncio.to_thread(_stop_observer, observer)
                except RuntimeError:
                    _stop_observer(observer)

    def _start_observer(self) -> BaseObserver:
        observer = watchdog.observers.Observer()
        observer.schedule(
            _EventForwarder(self._loop, self._on_event),
            str(self._root_resolved),
            recursive=self._recursive,
        )
        # Observer.start() is synchronous and arms the OS-level watch
        # (e.g. inotify / FSEvents) before returning, so a scan that
        # follows cannot miss events that occur after this point.
        observer.start()
        return observer

    def _on_event(self, event: FileSystemEvent) -> None:
        self._events.append((self._loop.time(), event))
        self._wake.set()

    def _note_event(self, seen_at: float, event: FileSystemEvent) -> None:
        # On a move event with a dest_path, treat as
        # delete(src) + create(dest). All other events carry the
        # affected path in src_path. src_path/dest_path are typed
        # as bytes | str — normalize via fsdecode.
        src_path = os.fsdecode(event.src_path)
        if event.event_type == EVENT_TYPE_MOVED and event.dest_path:
            paths: list[tuple[str, str]] = [
                (EVENT_TYPE_DELETED, src_path),
                (EVENT_TYPE_CREATED, os.fsdecode(event.dest_path)),
            ]
        else:
            paths = [(event.event_type, src_path)]

        for kind, raw_path in paths:
            try:
                relative = Path(raw_path).relative_to(self._root_resolved)
            except ValueError:
                continue

            if event.is_directory:
                if kind == EVENT_TYPE_DELETED:
                    # Directory deletes/moves: individual file events are
                    # emitted on most platforms, but not all. Trigger a
                    # rescan as a safety net.
                    self._rescans.touch(None, seen_at)
                continue

            # A metadata-only change (a touch or chmod) arrives as its own
            # event type, not as a modification: re-process it as a rescan
            # would, since the file's stat changed. Other event types (a file
            # opened or closed) change nothing, and reading a file causes them.
            if kind not in (
                EVENT_TYPE_CREATED,
                EVENT_TYPE_MODIFIED,
                EVENT_TYPE_ATTRIB,
                EVENT_TYPE_DELETED,
            ):
                continue
            if self._is_file_included(relative):
                self._changes.touch(relative, seen_at)

    def _start_applying(self, relative: Path) -> None:
        task = self._loop.create_task(self._apply(relative))
        self._applying[relative] = task
        task.add_done_callback(functools.partial(self._applied, relative))

    async def _apply(self, relative: Path) -> None:
        """Bring the file's component in line with the file as it is now."""
        key = relative.as_posix()
        try:
            file_stat: os.stat_result | None = os.stat(self._root_resolved / relative)
        except (FileNotFoundError, NotADirectoryError):
            file_stat = None
        except OSError:
            # No telling what is there (no permission, say): the component
            # stays as it is, for a later event or the next rescan.
            return
        if file_stat is not None and stat.S_ISREG(file_stat.st_mode):
            handle = await self._subscriber.update(
                key, File(self._root / relative, _stat=file_stat)
            )
        else:
            # Gone, or no longer a file.
            handle = await self._subscriber.delete(key)
        await handle.ready()

    def _applied(self, relative: Path, task: asyncio.Task[None]) -> None:
        del self._applying[relative]
        if relative in self._due_again:
            self._due_again.remove(relative)
            self._waiting[relative] = None
        if self._failure is None:
            # A task this watch did not cancel ends cancelled when the live
            # component itself is: `run` then ends the same way.
            self._failure = (
                asyncio.CancelledError() if task.cancelled() else task.exception()
            )
        self._wake.set()

    def _raise_failure(self) -> None:
        if self._failure is not None:
            raise self._failure

    async def _rescan(self) -> None:
        """Walk the whole directory, once the changes being applied are done.

        A rescan removes the component of a file that is gone. An update
        started before it, for such a file, must not run after it: it would
        put the component back, with no event left to remove it again. Paths
        that wait to be applied are no such risk: each looks at its file
        when its turn comes, after the rescan.
        """
        self._raise_failure()
        while self._applying:
            self._wake.clear()
            await self._wake.wait()
            self._raise_failure()
        await self._subscriber.update_all()

    async def _sleep(self, until: float | None) -> None:
        """Wait for ``_wake``, at most until the loop time ``until``."""
        if self._wake.is_set():
            # Nothing to wait for, but waiting on a set event would not let
            # other tasks run.
            await asyncio.sleep(0)
            return
        delay = None if until is None else max(0.0, until - self._loop.time())
        try:
            async with asyncio.timeout(delay):
                await self._wake.wait()
        except TimeoutError:
            pass


async def watch_dir(
    subscriber: LiveMapSubscriber[str, File],
    *,
    root: FilePath,
    root_resolved: Path,
    recursive: bool,
    is_file_included: Callable[[Path], bool],
    rescan_seconds: float | None,
    debounce_seconds: float,
    debounce_max_wait_seconds: float,
) -> None:
    """Deliver an initial scan of ``root``, then its changes, to ``subscriber``.

    ``root_resolved`` is the directory to watch, ``root`` the path the files
    handed to the subscriber are under. Runs until cancelled, or until applying
    a change fails.
    """
    await _DirWatch(
        subscriber,
        root=root,
        root_resolved=root_resolved,
        recursive=recursive,
        is_file_included=is_file_included,
        rescan_seconds=rescan_seconds,
        debounce_seconds=debounce_seconds,
        debounce_max_wait_seconds=debounce_max_wait_seconds,
    ).run()
