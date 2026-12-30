"""Local filesystem source utilities with async file reading."""

from __future__ import annotations

import asyncio
import datetime
import os
from pathlib import Path
from collections.abc import AsyncIterable as _AsyncIterable
from typing import AsyncIterator, Iterator

import pathlib

from cocoindex.resources import file as _file
from cocoindex.resources.file import (
    FileMetadata,
    FilePathMatcher,
    MatchAllFilePathMatcher,
)

from cocoindex._internal.context_keys import ContextKey
from cocoindex._internal.live_component import LiveMapSubscriber
from cocoindex.connectorkits import SingleWatcherGuard

from ._common import FilePath, to_file_path


def _stat_to_metadata(stat: os.stat_result) -> FileMetadata:
    """Convert an os.stat_result to FileMetadata."""
    seconds, us = divmod(stat.st_mtime_ns // 1_000, 1_000_000)
    mtime = datetime.datetime.fromtimestamp(seconds).replace(microsecond=us)
    return FileMetadata(size=stat.st_size, modified_time=mtime)


class File(_file.FileLike[pathlib.Path]):
    """Represents a file entry from the directory walk.

    Implements ``FileLike`` with async read methods.
    File I/O is performed in a thread pool to avoid blocking the event loop.
    """

    def __init__(
        self,
        file_path: FilePath,
        *,
        _stat: os.stat_result | None = None,
    ) -> None:
        metadata = _stat_to_metadata(_stat) if _stat is not None else None
        super().__init__(file_path, _metadata=metadata)

    async def _fetch_metadata(self) -> FileMetadata:
        """Fetch metadata via os.stat() in a thread pool."""
        stat = await asyncio.to_thread(os.stat, self._file_path.resolve())
        return _stat_to_metadata(stat)

    def _read_sync(self, size: int = -1) -> bytes:
        """Synchronously read file content (internal helper)."""
        path = self._file_path.resolve()
        if size < 0:
            return path.read_bytes()
        with path.open("rb") as f:
            return f.read(size)

    async def _read_impl(self, size: int = -1) -> bytes:
        """Read file content in a thread pool."""
        return await asyncio.to_thread(self._read_sync, size)


_DEFAULT_RESCAN_INTERVAL: datetime.timedelta = datetime.timedelta(hours=1)
_DEFAULT_DEBOUNCE: datetime.timedelta = datetime.timedelta(milliseconds=100)
# `debounce_max_wait`, when not given, is this many times `debounce`.
_DEFAULT_MAX_WAIT_DEBOUNCES = 10


class DirWalker:
    """An async directory walker.

    Use as an async iterator to get ``File`` objects::

        async for file in walk_dir(path):
            content = await file.read()

    When ``live=True``, ``items()`` returns a ``LiveMapView`` that supports
    live file watching via ``mount_each()``.
    """

    _root_path: FilePath
    _recursive: bool
    _path_matcher: FilePathMatcher
    _live: bool
    _rescan_interval: datetime.timedelta | None
    # Zero when changes are not debounced.
    _debounce: datetime.timedelta
    _debounce_max_wait: datetime.timedelta

    def __init__(
        self,
        path: FilePath | Path | ContextKey[Path],
        *,
        live: bool = False,
        recursive: bool = False,
        path_matcher: FilePathMatcher | None = None,
        rescan_interval: datetime.timedelta | None = _DEFAULT_RESCAN_INTERVAL,
        debounce: datetime.timedelta | None = _DEFAULT_DEBOUNCE,
        debounce_max_wait: datetime.timedelta | None = None,
    ) -> None:
        self._root_path = to_file_path(path)
        self._live = live
        self._recursive = recursive
        self._path_matcher = path_matcher or MatchAllFilePathMatcher()
        self._rescan_interval = rescan_interval
        if debounce is None:
            debounce = datetime.timedelta(0)
            debounce_max_wait = debounce
        elif debounce < datetime.timedelta(0):
            raise ValueError(f"debounce must not be negative, got {debounce}")
        elif debounce_max_wait is None:
            debounce_max_wait = debounce * _DEFAULT_MAX_WAIT_DEBOUNCES
        elif debounce_max_wait < debounce:
            raise ValueError(
                f"debounce_max_wait ({debounce_max_wait}) must be at least "
                f"debounce ({debounce})"
            )
        self._debounce = debounce
        self._debounce_max_wait = debounce_max_wait

    def _walk_sync(self) -> Iterator[File]:
        """Synchronously walk the directory and yield File objects (internal helper)."""
        root_resolved = self._root_path.resolve()

        if not root_resolved.is_dir():
            raise ValueError(f"Path is not a directory: {root_resolved}")

        root_stat = root_resolved.stat()
        root_id = (root_stat.st_dev, root_stat.st_ino)
        dirs_to_process: list[tuple[Path, frozenset[tuple[int, int]]]] = [
            (root_resolved, frozenset({root_id}))
        ]

        while dirs_to_process:
            current_dir, ancestor_ids = dirs_to_process.pop()

            try:
                entries = list(current_dir.iterdir())
            except PermissionError:
                continue

            subdirs: list[tuple[Path, frozenset[tuple[int, int]]]] = []

            for entry in entries:
                try:
                    relative_path = entry.relative_to(root_resolved)
                except ValueError:
                    # Should not happen, but skip if it does
                    continue

                if entry.is_dir():
                    if self._recursive and self._path_matcher.is_dir_included(
                        relative_path
                    ):
                        try:
                            stat = entry.stat()
                        except OSError:
                            continue
                        entry_id = (stat.st_dev, stat.st_ino)
                        if entry_id not in ancestor_ids:
                            subdirs.append((entry, ancestor_ids | {entry_id}))
                elif entry.is_file():
                    if not self._path_matcher.is_file_included(relative_path):
                        continue

                    # Get file stats
                    try:
                        stat = entry.stat()
                    except OSError:
                        continue

                    # Create FilePath for this file by joining root with relative path
                    file_path = self._root_path / relative_path

                    yield File(file_path, _stat=stat)

            # Add subdirectories in reverse order to maintain consistent traversal
            dirs_to_process.extend(reversed(subdirs))

    def items(self) -> _AsyncIterable[tuple[str, File]]:
        """Return keyed ``(relative_path, File)`` pairs for use with ``mount_each()``.

        When ``live=True``, returns a ``LiveMapView`` that supports live watching.
        Otherwise returns a plain ``AsyncIterable``.
        """
        if self._live:
            return _LiveDirItems(self)
        return _DirItems(self)

    async def _items_iter(self) -> AsyncIterator[tuple[str, File]]:
        """Async iterate over (key, file) pairs (catch-up path)."""
        root_path = self._root_path.path
        async for file in self:
            yield (file.file_path.path.relative_to(root_path).as_posix(), file)

    def _read_keys_sync(self, keys: list[object]) -> list[tuple[str, File]]:
        """The files the walk would yield under these keys, found without
        walking: each key is a path relative to the root, as the walk writes
        it. A key the walk would not yield is left out."""
        root_resolved = self._root_path.resolve()
        if not root_resolved.is_dir():
            raise ValueError(f"Path is not a directory: {root_resolved}")
        root_stat = root_resolved.stat()
        # The entry names of each directory read so far: a part must name an
        # entry exactly, as the walk would list it. A case-insensitive file
        # system would otherwise find `a.md` under the key `A.md`.
        names: dict[Path, set[str]] = {}
        out: list[tuple[str, File]] = []
        for key in keys:
            if not isinstance(key, str):
                continue
            relative_path = pathlib.PurePosixPath(key)
            parts = relative_path.parts
            if (
                not parts
                or relative_path.is_absolute()
                or relative_path.as_posix() != key
                or ".." in parts
                or (len(parts) > 1 and not self._recursive)
            ):
                continue
            file = self._read_one_sync(root_resolved, root_stat, parts, names)
            if file is not None:
                out.append((key, file))
        return out

    def _read_one_sync(
        self,
        root_resolved: Path,
        root_stat: os.stat_result,
        parts: tuple[str, ...],
        names: dict[Path, set[str]],
    ) -> File | None:
        # Paths are built as the walk builds them (`relative_to` the resolved
        # root), so that a file's memo key is the walk's: a Path pickles its
        # raw segments on Python 3.13+, and `Path("a", "b")` differs there
        # from `Path("a/b")`.
        relative_path = root_resolved.joinpath(*parts).relative_to(root_resolved)
        # Each directory on the way must be one the walk enters: included, and
        # not one of its own ancestors (a symlink cycle).
        ancestor_ids = {(root_stat.st_dev, root_stat.st_ino)}
        current = root_resolved
        try:
            for i, part in enumerate(parts):
                if current not in names:
                    names[current] = set(os.listdir(current))
                if part not in names[current]:
                    return None
                if i == len(parts) - 1:
                    break
                current = current / part
                if not current.is_dir() or not self._path_matcher.is_dir_included(
                    current.relative_to(root_resolved)
                ):
                    return None
                stat = current.stat()
                entry_id = (stat.st_dev, stat.st_ino)
                if entry_id in ancestor_ids:
                    return None
                ancestor_ids.add(entry_id)
            entry = root_resolved / relative_path
            if not entry.is_file() or not self._path_matcher.is_file_included(
                relative_path
            ):
                return None
            stat = entry.stat()
        except OSError:
            return None
        return File(self._root_path / relative_path, _stat=stat)

    async def __aiter__(self) -> AsyncIterator[File]:
        """Asynchronously iterate over files, yielding File objects."""
        from cocoindex.connectorkits.async_adapters import sync_to_async_iter

        async for file in sync_to_async_iter(lambda: self._walk_sync()):
            yield file


class _DirItems(_AsyncIterable[tuple[str, File]]):
    """The ``(relative_path, File)`` pairs of a walk. An update that runs only
    some components reads just their files instead of walking the tree."""

    def __init__(self, walker: DirWalker) -> None:
        self._walker = walker

    def __aiter__(self) -> AsyncIterator[tuple[str, File]]:
        return self._walker._items_iter()

    async def __coco_items_for_keys__(
        self, keys: list[object]
    ) -> AsyncIterator[tuple[str, File]]:
        for item in await asyncio.to_thread(self._walker._read_keys_sync, keys):
            yield item


class _LiveDirItems:
    """``LiveMapView`` returned by ``DirWalker.items()`` when ``live=True``."""

    def __init__(self, walker: DirWalker) -> None:
        self._walker = walker
        self._resolved_root = walker._root_path.resolve()
        self._watch_guard = SingleWatcherGuard("localfs live directory")
        # Set once a watch's initial scan has walked the root: a root removed
        # after that scans as empty (its files' outputs go), where a root
        # missing at the start of the watch is still an error.
        self._past_initial_scan = False

    def __aiter__(self) -> AsyncIterator[tuple[str, File]]:
        return self._aiter_impl()

    async def _aiter_impl(self) -> AsyncIterator[tuple[str, File]]:
        if self._past_initial_scan and not self._resolved_root.is_dir():
            return
        async for pair in self._walker._items_iter():
            yield pair

    def _is_file_included(self, relative: Path) -> bool:
        matcher = self._walker._path_matcher
        return matcher.is_file_included(relative) and all(
            matcher.is_dir_included(parent)
            for parent in relative.parents
            if parent != Path(".")
        )

    async def watch(self, subscriber: LiveMapSubscriber[str, File]) -> None:
        """Deliver an initial scan then live filesystem changes to the subscriber."""
        # Deferred: it imports `watchdog`, which only a live walk needs.
        from ._live_watch import DirWatch

        walker = self._walker
        with self._watch_guard:
            try:
                await DirWatch(
                    subscriber,
                    root=walker._root_path,
                    root_resolved=self._resolved_root,
                    recursive=walker._recursive,
                    is_file_included=self._is_file_included,
                    rescan_interval=walker._rescan_interval,
                    debounce=walker._debounce,
                    debounce_max_wait=walker._debounce_max_wait,
                    on_initial_scan=self._mark_past_initial_scan,
                ).run()
            finally:
                self._past_initial_scan = False

    def _mark_past_initial_scan(self) -> None:
        self._past_initial_scan = True


def walk_dir(
    path: FilePath | Path | ContextKey[Path],
    *,
    live: bool = False,
    recursive: bool = False,
    path_matcher: FilePathMatcher | None = None,
    rescan_interval: datetime.timedelta | None = _DEFAULT_RESCAN_INTERVAL,
    debounce: datetime.timedelta | None = _DEFAULT_DEBOUNCE,
    debounce_max_wait: datetime.timedelta | None = None,
) -> DirWalker:
    """
    Walk through a directory and yield file entries.

    Returns a ``DirWalker`` that supports async iteration, yielding ``File``
    objects with async read methods.

    Args:
        path: The root directory path to walk through. Can be a FilePath (with stable
            base directory key) or a pathlib.Path (uses CWD as base directory).
        live: If True, ``items()`` returns a ``LiveMapView`` that supports
            live file watching via ``mount_each()``.
        recursive: If True, recursively walk subdirectories. If False, only list files
            in the immediate directory.
        path_matcher: Optional file path matcher to filter files and directories.
            If not provided, all files and directories are included.
        rescan_interval: When ``live=True``, interval between periodic full
            rescans that recreate the OS-level file watcher. Defends against
            platform-specific watcher failures (e.g. macOS FSEvents silently
            stopping). Defaults to 1 hour. Set to ``None`` to disable.
            Ignored when ``live=False``.
        debounce: When ``live=True``, how long a file must go without a change
            before it is processed, so that a burst of writes to one file is
            processed once. Each file is timed on its own. Defaults to 100
            milliseconds. With ``None``, a change is processed as soon as it
            is seen. Ignored when ``live=False``.
        debounce_max_wait: The longest a change waits for its file to go
            quiet: a file that keeps changing is processed at this interval.
            Must be at least ``debounce``. Defaults to ten times ``debounce``.
            Ignored when ``debounce`` is ``None`` or ``live=False``.

    Returns:
        A DirWalker that can be used with ``async for`` loops.
    """
    return DirWalker(
        path,
        live=live,
        recursive=recursive,
        path_matcher=path_matcher,
        rescan_interval=rescan_interval,
        debounce=debounce,
        debounce_max_wait=debounce_max_wait,
    )


__all__ = ["walk_dir", "File", "DirWalker"]
