"""End-to-end tests for localfs source connector in live mode."""

from __future__ import annotations

import asyncio
import contextlib
import datetime
import os
import shutil
import sys
import threading
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest

import cocoindex as coco
from cocoindex.connectors import localfs

from tests import common
from tests.common.target_states import GlobalDictTarget

coco_env = common.create_test_env(__file__)


@coco.fn
async def process_file(file: localfs.File) -> None:
    content = await file.read_text()
    # Use the filename as the target state key
    key = file.file_path.path.name
    coco.declare_target_state(GlobalDictTarget.target_state(key, content))


async def _wait_for_target_keys(
    expected_keys: set[str],
    *,
    timeout: float = 30.0,
    poll_interval: float = 0.2,
) -> None:
    """Poll until GlobalDictTarget.store.data has exactly the expected keys."""
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        if set(GlobalDictTarget.store.data.keys()) == expected_keys:
            return
        await asyncio.sleep(poll_interval)
    actual = set(GlobalDictTarget.store.data.keys())
    raise AssertionError(
        f"Timed out waiting for target keys.\n"
        f"  Expected: {expected_keys}\n"
        f"  Actual:   {actual}"
    )


async def _wait_for_value(
    key: str,
    expected_value: str,
    *,
    timeout: float = 20.0,
    poll_interval: float = 0.1,
) -> None:
    """Poll until GlobalDictTarget.store.data[key].data == expected_value."""
    deadline = asyncio.get_event_loop().time() + timeout
    while asyncio.get_event_loop().time() < deadline:
        entry = GlobalDictTarget.store.data.get(key)
        if entry is not None and entry.data == expected_value:
            return
        await asyncio.sleep(poll_interval)
    actual = GlobalDictTarget.store.data.get(key)
    raise AssertionError(
        f"Timed out waiting for {key!r} to have value {expected_value!r}.\n"
        f"  Actual entry: {actual}"
    )


@pytest.mark.asyncio
async def test_localfs_live_add_edit_delete(tmp_path: Path) -> None:
    """Full lifecycle: initial scan, add file, edit file, delete file."""
    GlobalDictTarget.store.clear()

    # --- Initial files ---
    (tmp_path / "file1.txt").write_text("content1")
    (tmp_path / "file2.txt").write_text("content2")

    @coco.fn
    async def app_main() -> None:
        files = localfs.walk_dir(tmp_path, live=True)
        await coco.mount_each(process_file, files.items())

    app = coco.App(
        coco.AppConfig(name="test_localfs_live", environment=coco_env),
        app_main,
    )

    handle = app.update(live=True)
    # Drive the update in the background
    update_task = asyncio.create_task(handle.result())
    # Give the task a chance to start
    await asyncio.sleep(0.5)

    try:
        # Keys are relative paths (what DirWalker.items() yields as keys)
        file1_key = "file1.txt"
        file2_key = "file2.txt"

        # Wait for initial state: 2 files
        await _wait_for_target_keys({file1_key, file2_key})
        assert GlobalDictTarget.store.data[file1_key].data == "content1"
        assert GlobalDictTarget.store.data[file2_key].data == "content2"

        # --- Add a new file ---
        (tmp_path / "file3.txt").write_text("content3")
        file3_key = "file3.txt"
        await _wait_for_target_keys({file1_key, file2_key, file3_key})
        assert GlobalDictTarget.store.data[file3_key].data == "content3"

        # --- Edit an existing file ---
        (tmp_path / "file1.txt").write_text("content1_edited")
        await _wait_for_value(file1_key, "content1_edited")
        assert GlobalDictTarget.store.data[file1_key].data == "content1_edited"

        # --- Delete a file ---
        (tmp_path / "file2.txt").unlink()
        await _wait_for_target_keys({file1_key, file3_key})
        assert file2_key not in GlobalDictTarget.store.data

        # Final state verification
        assert GlobalDictTarget.store.data[file1_key].data == "content1_edited"
        assert GlobalDictTarget.store.data[file3_key].data == "content3"
    finally:
        update_task.cancel()
        try:
            await update_task
        except asyncio.CancelledError:
            pass


@pytest.mark.asyncio
async def test_localfs_live_rescan_interval(tmp_path: Path) -> None:
    """Periodic rescan detects files even with a short rescan interval."""
    GlobalDictTarget.store.clear()

    (tmp_path / "file1.txt").write_text("content1")

    @coco.fn
    async def app_main() -> None:
        files = localfs.walk_dir(
            tmp_path, live=True, rescan_interval=datetime.timedelta(seconds=2)
        )
        await coco.mount_each(process_file, files.items())

    app = coco.App(
        coco.AppConfig(name="test_localfs_live_rescan", environment=coco_env),
        app_main,
    )

    handle = app.update(live=True)
    update_task = asyncio.create_task(handle.result())
    await asyncio.sleep(0.5)

    try:
        file1_key = "file1.txt"
        await _wait_for_target_keys({file1_key})
        assert GlobalDictTarget.store.data[file1_key].data == "content1"

        # Add a file — picked up by events or the periodic rescan.
        (tmp_path / "file2.txt").write_text("content2")
        file2_key = "file2.txt"
        await _wait_for_target_keys({file1_key, file2_key})
        assert GlobalDictTarget.store.data[file2_key].data == "content2"

        # Edit after a rescan cycle should still be detected.
        await asyncio.sleep(2.5)
        (tmp_path / "file1.txt").write_text("content1_v2")
        await _wait_for_value(file1_key, "content1_v2")
    finally:
        update_task.cancel()
        try:
            await update_task
        except asyncio.CancelledError:
            pass


@pytest.mark.asyncio
async def test_localfs_live_rescan_none_disables(tmp_path: Path) -> None:
    """Setting rescan_interval=None disables periodic rescanning."""
    GlobalDictTarget.store.clear()

    (tmp_path / "a.txt").write_text("aaa")

    @coco.fn
    async def app_main() -> None:
        files = localfs.walk_dir(tmp_path, live=True, rescan_interval=None)
        await coco.mount_each(process_file, files.items())

    app = coco.App(
        coco.AppConfig(name="test_localfs_live_rescan_none", environment=coco_env),
        app_main,
    )

    handle = app.update(live=True)
    update_task = asyncio.create_task(handle.result())
    await asyncio.sleep(0.5)

    try:
        await _wait_for_target_keys({"a.txt"})
        assert GlobalDictTarget.store.data["a.txt"].data == "aaa"

        # Events still work when periodic rescan is disabled.
        (tmp_path / "b.txt").write_text("bbb")
        await _wait_for_target_keys({"a.txt", "b.txt"})
        assert GlobalDictTarget.store.data["b.txt"].data == "bbb"
    finally:
        update_task.cancel()
        try:
            await update_task
        except asyncio.CancelledError:
            pass


@pytest.mark.asyncio
@pytest.mark.skipif(sys.platform == "win32", reason="needs POSIX permission bits")
async def test_localfs_live_permission_change_reprocesses(tmp_path: Path) -> None:
    """A file that becomes readable through a change to its metadata alone is processed.

    Linux reports a chmod as an attribute event, not as a modification.
    """
    GlobalDictTarget.store.clear()

    path = tmp_path / "a.txt"
    path.write_text("aaa")
    path.chmod(0)
    if os.access(path, os.R_OK):
        path.chmod(0o644)
        pytest.skip("permission bits do not stop this user (root?) from reading")
    attempts = {"count": 0}

    @coco.fn
    async def count_attempts(file: localfs.File) -> None:
        attempts["count"] += 1
        await process_file(file)

    @coco.fn
    async def app_main() -> None:
        # No periodic rescan: only the file event can trigger the second attempt.
        files = localfs.walk_dir(tmp_path, live=True, rescan_interval=None)
        await coco.mount_each(count_attempts, files.items())

    app = coco.App(
        coco.AppConfig(name="test_localfs_live_permission", environment=coco_env),
        app_main,
    )

    handle = app.update(live=True)
    update_task = asyncio.create_task(handle.result())

    try:
        # The first attempt fails to read the file.
        deadline = asyncio.get_running_loop().time() + 20.0
        while attempts["count"] == 0:
            assert asyncio.get_running_loop().time() < deadline, "no first attempt"
            await asyncio.sleep(0.1)
        assert "a.txt" not in GlobalDictTarget.store.data

        path.chmod(0o644)
        await _wait_for_value("a.txt", "aaa")
    finally:
        path.chmod(0o644)
        update_task.cancel()
        try:
            await update_task
        except asyncio.CancelledError:
            pass


@contextlib.asynccontextmanager
async def _updating_live(app: coco.App[[], None]) -> AsyncIterator[None]:
    """Run a live update of ``app`` until the block ends."""
    update_task = asyncio.create_task(app.update(live=True).result())
    try:
        yield
    finally:
        update_task.cancel()
        try:
            await update_task
        except asyncio.CancelledError:
            pass


async def _wait_for_event(event: threading.Event, *, timeout: float = 20.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not event.is_set():
        assert asyncio.get_running_loop().time() < deadline, "event not set"
        await asyncio.sleep(0.05)


class _SlowFile:
    """Holds the component of the file whose content is ``"slow"`` until released.

    The component runs on the environment's loop, not the test's, so the two
    sides meet through thread events.
    """

    def __init__(self) -> None:
        self.entered = threading.Event()
        self.release = threading.Event()
        # The content each run read, in order.
        self.seen: list[str] = []

    async def process(self, file: localfs.File) -> None:
        content = await file.read_text()
        self.seen.append(content)
        if content == "slow":
            self.entered.set()
            while not self.release.is_set():
                await asyncio.sleep(0.02)
        coco.declare_target_state(
            GlobalDictTarget.target_state(file.file_path.path.name, content)
        )


@pytest.mark.asyncio
async def test_localfs_live_burst_of_writes_is_processed_once(tmp_path: Path) -> None:
    """Writes to one file within the debounce lead to one run, on the last content."""
    GlobalDictTarget.store.clear()
    path = tmp_path / "a.txt"
    path.write_text("v0")
    seen: list[str] = []

    @coco.fn
    async def record(file: localfs.File) -> None:
        seen.append(await file.read_text())
        await process_file(file)

    @coco.fn
    async def app_main() -> None:
        files = localfs.walk_dir(
            tmp_path,
            live=True,
            rescan_interval=None,
            debounce=datetime.timedelta(seconds=1),
        )
        await coco.mount_each(record, files.items())

    app = coco.App(
        coco.AppConfig(name="test_localfs_live_burst", environment=coco_env),
        app_main,
    )
    async with _updating_live(app):
        await _wait_for_value("a.txt", "v0")

        for i in range(1, 21):
            path.write_text(f"v{i}")
        await _wait_for_value("a.txt", "v20")
        # A second run would have come by now.
        await asyncio.sleep(1.5)
        assert [content for content in seen if content != "v0"] == ["v20"]


@pytest.mark.asyncio
async def test_localfs_live_file_gone_within_the_debounce_is_not_processed(
    tmp_path: Path,
) -> None:
    GlobalDictTarget.store.clear()
    (tmp_path / "a.txt").write_text("a")
    seen: list[str] = []

    @coco.fn
    async def record(file: localfs.File) -> None:
        seen.append(file.file_path.path.name)
        await process_file(file)

    @coco.fn
    async def app_main() -> None:
        files = localfs.walk_dir(
            tmp_path,
            live=True,
            rescan_interval=None,
            debounce=datetime.timedelta(seconds=2),
        )
        await coco.mount_each(record, files.items())

    app = coco.App(
        coco.AppConfig(name="test_localfs_live_gone", environment=coco_env),
        app_main,
    )
    async with _updating_live(app):
        await _wait_for_target_keys({"a.txt"})

        # A temporary file: there for a while, but not for the debounce.
        (tmp_path / "temp.txt").write_text("temp")
        await asyncio.sleep(0.3)
        (tmp_path / "temp.txt").unlink()
        (tmp_path / "b.txt").write_text("b")
        await _wait_for_target_keys({"a.txt", "b.txt"})
        # Only the files written after the start are counted: on macOS,
        # FSEvents may replay the write of `a.txt` from just before the watch
        # started, which applies `a.txt` again after the initial scan.
        assert "temp.txt" not in seen
        assert seen.count("b.txt") == 1


@pytest.mark.asyncio
async def test_localfs_live_slow_component_does_not_delay_other_files(
    tmp_path: Path,
) -> None:
    GlobalDictTarget.store.clear()
    (tmp_path / "a.txt").write_text("a0")
    (tmp_path / "b.txt").write_text("b0")
    slow = _SlowFile()

    @coco.fn
    async def process(file: localfs.File) -> None:
        await slow.process(file)

    @coco.fn
    async def app_main() -> None:
        files = localfs.walk_dir(tmp_path, live=True, rescan_interval=None)
        await coco.mount_each(process, files.items())

    app = coco.App(
        coco.AppConfig(name="test_localfs_live_slow", environment=coco_env),
        app_main,
    )
    async with _updating_live(app):
        try:
            await _wait_for_target_keys({"a.txt", "b.txt"})

            (tmp_path / "a.txt").write_text("slow")
            await _wait_for_event(slow.entered)

            # `b.txt` is processed while the component of `a.txt` still runs.
            (tmp_path / "b.txt").write_text("b1")
            await _wait_for_value("b.txt", "b1")
            assert GlobalDictTarget.store.data["a.txt"].data == "a0"

            slow.release.set()
            await _wait_for_value("a.txt", "slow")
        finally:
            slow.release.set()


@pytest.mark.asyncio
async def test_localfs_live_update_then_delete_ends_deleted(tmp_path: Path) -> None:
    """A file written and then deleted while its component runs ends up deleted."""
    GlobalDictTarget.store.clear()
    path = tmp_path / "a.txt"
    path.write_text("a0")
    slow = _SlowFile()

    @coco.fn
    async def process(file: localfs.File) -> None:
        await slow.process(file)

    @coco.fn
    async def app_main() -> None:
        files = localfs.walk_dir(tmp_path, live=True, rescan_interval=None)
        await coco.mount_each(process, files.items())

    app = coco.App(
        coco.AppConfig(name="test_localfs_live_update_delete", environment=coco_env),
        app_main,
    )
    async with _updating_live(app):
        try:
            await _wait_for_target_keys({"a.txt"})

            path.write_text("slow")
            await _wait_for_event(slow.entered)

            # While that run is held: another write, then the delete.
            path.write_text("newer")
            await asyncio.sleep(0.3)
            path.unlink()
            await asyncio.sleep(0.5)
            slow.release.set()

            await _wait_for_target_keys(set())
            # The delete is the last word: nothing brings the file back.
            (tmp_path / "b.txt").write_text("b0")
            await _wait_for_target_keys({"b.txt"})
            await asyncio.sleep(0.5)
            assert set(GlobalDictTarget.store.data) == {"b.txt"}
            # The write before the delete was never processed.
            assert "newer" not in slow.seen
        finally:
            slow.release.set()


@pytest.mark.asyncio
async def test_localfs_live_root_removed_and_recreated_without_rescan(
    tmp_path: Path,
) -> None:
    """With rescan_interval=None, a watched root that is removed and made
    again is watched again: its files' outputs go with it, and the files of
    the new directory are processed."""
    GlobalDictTarget.store.clear()
    root = tmp_path / "src"
    root.mkdir()
    (root / "a.txt").write_text("aaa")

    @coco.fn
    async def app_main() -> None:
        files = localfs.walk_dir(root, live=True, rescan_interval=None)
        await coco.mount_each(process_file, files.items())

    app = coco.App(
        coco.AppConfig(name="test_localfs_live_root_gone", environment=coco_env),
        app_main,
    )

    handle = app.update(live=True)
    update_task = asyncio.create_task(handle.result())
    await asyncio.sleep(0.5)

    try:
        await _wait_for_target_keys({"a.txt"})

        shutil.rmtree(root)
        await _wait_for_target_keys(set())
        # Outlast the root poll interval, so the new directory is found by the
        # poll, not by a stale event of the removal.
        await asyncio.sleep(1.5)

        root.mkdir()
        (root / "b.txt").write_text("bbb")
        await _wait_for_target_keys({"b.txt"})
        # The new directory's watch delivers ordinary events.
        (root / "c.txt").write_text("ccc")
        await _wait_for_target_keys({"b.txt", "c.txt"})
        assert not update_task.done()
    finally:
        update_task.cancel()
        try:
            await update_task
        except asyncio.CancelledError:
            pass


@pytest.mark.asyncio
async def test_localfs_live_single_watcher(tmp_path: Path) -> None:
    """A second concurrent watch() on one live view fails loudly."""
    items: Any = localfs.walk_dir(tmp_path, live=True).items()

    class _DummySub:
        async def update_all(self) -> None: ...
        async def mark_ready(self) -> None: ...
        async def update(self, key: Any, value: Any) -> Any:
            raise AssertionError("unreached")

        async def delete(self, key: Any) -> Any:
            raise AssertionError("unreached")

    first = asyncio.create_task(items.watch(_DummySub()))
    await asyncio.sleep(0.1)  # let the first watch enter the guard
    try:
        with pytest.raises(RuntimeError, match="single active watch"):
            await items.watch(_DummySub())
    finally:
        first.cancel()
        try:
            await first
        except asyncio.CancelledError:
            pass


@pytest.mark.asyncio
async def test_localfs_live_missing_root_at_start_fails(tmp_path: Path) -> None:
    """A live watch whose root is missing when it starts fails, as a one-shot
    walk does; only a root removed after the initial scan scans as empty."""
    missing = tmp_path / "missing"

    @coco.fn
    async def app_main() -> None:
        files = localfs.walk_dir(missing, live=True, rescan_interval=None)
        await coco.mount_each(process_file, files.items())

    app = coco.App(
        coco.AppConfig(name="test_localfs_live_missing_root", environment=coco_env),
        app_main,
    )

    handle = app.update(live=True)
    with pytest.raises(ValueError, match="Path is not a directory"):
        await asyncio.wait_for(handle.result(), timeout=30)
