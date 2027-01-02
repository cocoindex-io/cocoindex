"""Oracle Cloud Infrastructure (OCI) Object Storage source utilities.

Listing, reading, and live-watching objects from an OCI Object Storage bucket.

Live mode is opted into by passing a ``LiveStream[bytes]`` (typically from
:func:`cocoindex.connectors.kafka.topic_as_stream(...).payloads()`) when
constructing the walker. With a live stream, ``OCIWalker.items()`` returns a
``LiveMapView`` that performs an initial scan + watches OCI Object Storage
events delivered via OCI Streaming.

User-facing docs and worked examples (including the OCI Streaming wiring):
https://cocoindex.io/docs/connectors/oci_object_storage
"""

from __future__ import annotations

__all__ = [
    "OCIFile",
    "OCIFilePath",
    "OCIWalker",
    "get_object",
    "list_objects",
    "read",
]

import asyncio
import contextlib
import json
import logging
from collections.abc import AsyncIterable, AsyncIterator
from datetime import datetime, timedelta, timezone
from pathlib import PurePath
from typing import Any, Iterator, cast

from cocoindex._internal.extras import install_hint

try:
    from oci.exceptions import ServiceError  # type: ignore[import-not-found]
except ImportError as e:
    raise ImportError(
        "oci is required to use the Oracle Cloud Infrastructure Object "
        "Storage source connector. " + install_hint("oci")
    ) from e

from cocoindex._internal.live_component import (
    _IMMEDIATE_READY,
    LiveMapSubscriber,
    LiveStream,
    ReadyAwaitable,
)
from cocoindex.connectorkits import SingleWatcherGuard
from cocoindex.connectorkits._object_store import (
    ObjectStoreFilePath,
    folder_prefix,
    is_key_included,
    relative_key,
)
from cocoindex.resources import file

_logger = logging.getLogger(__name__)

_OBJECT_EVENT_PREFIX = "com.oraclecloud.objectstorage."

# Wall-clock tolerance for the event-time cutoff. Events with eventTime older
# than this window before _LiveOCIItems.watch() starts are dropped — the scan
# is authoritative for their state. Hardcoded; promote to a kwarg only if a
# concrete need emerges (per AGENTS.md "Minimize API surface").
_SKEW_TOLERANCE = timedelta(seconds=5)

# Committed-state key under which the live view records the user-declared
# ``logic_version`` after a successful full scan. Read back on a later run to
# decide whether the startup scan can be skipped. See ``list_objects``.
_SCAN_VERSION_KEY = "__coco_oci_scan_version__"


def _parse_event_time(s: Any) -> datetime | None:
    """Parse an OCI event ``eventTime`` (ISO-8601). Returns ``None`` on
    missing / unparseable, which the cutoff treats as "fall through (do not drop)".
    """
    if not isinstance(s, str):
        return None
    # OCI uses trailing 'Z'; fromisoformat (3.11+) accepts it but normalize to be safe.
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(s)
    except ValueError:
        return None


class OCIFilePath(ObjectStoreFilePath):
    """File path for OCI Object Storage objects.

    Holds the namespace, bucket name, and full object name. ``resolve()``
    returns the full object name (the value passed to ``head_object`` /
    ``get_object``), while ``path`` is the prefix-stripped relative form
    used for memoization; ``object_name`` must end with it. For a walker with
    prefix ``"logs/"`` and object ``"logs/a.txt"``,
    ``object_name == "logs/a.txt"`` and ``path == PurePath("a.txt")``.
    """

    __slots__ = ("_namespace", "_bucket_name")

    _namespace: str
    _bucket_name: str

    def __init__(
        self,
        namespace: str,
        bucket_name: str,
        path: str | PurePath,
        *,
        object_name: str,
    ) -> None:
        super().__init__(path, object_key=object_name)
        self._namespace = namespace
        self._bucket_name = bucket_name

    @property
    def namespace(self) -> str:
        return self._namespace

    @property
    def bucket_name(self) -> str:
        return self._bucket_name

    @property
    def object_name(self) -> str:
        """The full OCI object name."""
        return self.resolve()

    def _store(self) -> tuple[str, ...]:
        return (self._namespace, self._bucket_name)

    def _with_path(self, path: PurePath) -> OCIFilePath:
        return type(self)(
            self._namespace,
            self._bucket_name,
            path,
            object_name=self._object_key_of(path),
        )


class OCIFile(file.FileLike[str]):
    """An OCI Object Storage object exposed as a :class:`FileLike`.

    Calls into the (synchronous) ``oci`` SDK are wrapped with
    :func:`asyncio.to_thread`. Metadata (size, modified time, fingerprint) is fetched
    lazily via ``head_object`` and cached per-instance.

    ``exists()`` is the recommended way to probe presence in the live-event
    path: a True verdict caches both ``_exists`` and ``FileMetadata``; a False
    verdict caches only ``_exists``.
    """

    _file_path: OCIFilePath
    _client: Any
    _exists: bool | None

    def __init__(
        self,
        client: Any,
        file_path: OCIFilePath,
        *,
        _metadata: file.FileMetadata | None = None,
    ) -> None:
        super().__init__(file_path, _metadata=_metadata)
        self._client = client
        self._exists = None if _metadata is None else True

    @property
    def file_path(self) -> OCIFilePath:  # narrowed return type from FileLike
        return self._file_path

    async def _fetch_metadata(self) -> file.FileMetadata:
        head = await asyncio.to_thread(
            self._client.head_object,
            namespace_name=self._file_path.namespace,
            bucket_name=self._file_path.bucket_name,
            object_name=self._file_path.object_name,
        )
        headers = head.headers
        return _metadata_from_head(headers)

    async def _read_impl(self, size: int = -1) -> bytes:
        if size == 0 or (size > 0 and await self.size() == 0):
            return b""

        kwargs: dict[str, Any] = {
            "namespace_name": self._file_path.namespace,
            "bucket_name": self._file_path.bucket_name,
            "object_name": self._file_path.object_name,
        }
        if size >= 0:
            kwargs["range"] = f"bytes=0-{size - 1}"

        def _fetch() -> bytes:
            response = self._client.get_object(**kwargs)
            return cast(bytes, response.data.raw.read())

        return await asyncio.to_thread(_fetch)

    async def exists(self) -> bool:
        """Whether this object currently exists in OCI.

        Performs a ``head_object`` on first call; the True/False verdict is
        cached in ``_exists`` for the lifetime of this :class:`OCIFile`
        instance (not refreshed — construct a new :class:`OCIFile` for a
        fresh probe). A True result also caches the :class:`FileMetadata`
        on :class:`FileLike` (so ``size()``/``read()`` do not re-probe);
        a False result does not cache metadata — a subsequent bare
        ``size()``/``read()`` without ``exists()`` re-probes and re-raises
        the 404. Expected use: call ``exists()`` first, branch on the result.
        """
        if self._exists is None:
            try:
                await self.size()
            except ServiceError as e:
                if e.status == 404:
                    self._exists = False
                    return False
                raise
            self._exists = True
        return self._exists


def _content_fingerprint(md5: Any, etag: Any) -> bytes | None:
    """Prefer the MD5, falling back to the ETag (a multipart upload has no MD5).

    ``head_object`` and ListObjects metadata must both use this: a live event
    probes an object the scan listed, and a fingerprint that differs between the
    two makes the unchanged object look modified.
    """
    for value in (md5, etag):
        if isinstance(value, str) and value:
            return value.encode("utf-8")
    return None


def _metadata_from_head(headers: Any) -> file.FileMetadata:
    """Map OCI head_object response headers to :class:`FileMetadata`."""
    from email.utils import parsedate_to_datetime

    size = int(headers["content-length"])
    last_modified_str = headers["last-modified"]
    modified_time = parsedate_to_datetime(last_modified_str)
    return file.FileMetadata(
        size=size,
        modified_time=modified_time,
        content_fingerprint=_content_fingerprint(
            headers.get("content-md5"), headers.get("etag")
        ),
    )


def _metadata_from_summary(summary: Any) -> file.FileMetadata:
    """Map an OCI ListObjects entry to :class:`FileMetadata`."""
    return file.FileMetadata(
        size=int(summary.size),
        modified_time=summary.time_modified,
        content_fingerprint=_content_fingerprint(
            getattr(summary, "md5", None), getattr(summary, "etag", None)
        ),
    )


class OCIWalker:
    """An async walker over an OCI Object Storage bucket.

    Async iteration yields :class:`OCIFile` objects. When ``live_stream`` is
    provided, ``items()`` returns a ``LiveMapView`` that performs an initial
    scan and continues watching for changes via the supplied stream.
    """

    _client: Any
    _namespace: str
    _bucket_name: str
    _folder: str
    _path_matcher: file.FilePathMatcher
    _max_file_size: int | None
    _live_stream: LiveStream[bytes] | None
    _logic_version: str | None

    def __init__(
        self,
        client: Any,
        namespace: str,
        bucket_name: str,
        *,
        prefix: str = "",
        path_matcher: file.FilePathMatcher | None = None,
        max_file_size: int | None = None,
        live_stream: LiveStream[bytes] | None = None,
        logic_version: str | None = None,
    ) -> None:
        self._client = client
        self._namespace = namespace
        self._bucket_name = bucket_name
        self._folder = folder_prefix(prefix)
        self._path_matcher = path_matcher or file.MatchAllFilePathMatcher()
        self._max_file_size = max_file_size
        self._live_stream = live_stream
        self._logic_version = logic_version

    @property
    def namespace(self) -> str:
        return self._namespace

    @property
    def bucket_name(self) -> str:
        return self._bucket_name

    def _included_key(self, object_name: str) -> str | None:
        """Return the item key of ``object_name``, or ``None`` if this walker skips it.

        Shared by the scan and live events, so both key an object the same way.
        """
        rel_key = relative_key(object_name, self._folder)
        if rel_key is None or not is_key_included(self._path_matcher, rel_key):
            return None
        return rel_key

    def _walk_sync(self) -> Iterator[tuple[str, OCIFile]]:
        """Synchronously paginate ListObjects and yield matching (key, OCIFile) pairs."""
        start: str | None = None
        while True:
            kwargs: dict[str, Any] = {
                "namespace_name": self._namespace,
                "bucket_name": self._bucket_name,
                "fields": "name,size,md5,timeModified,etag",
            }
            if self._folder:
                kwargs["prefix"] = self._folder
            if start is not None:
                kwargs["start"] = start

            response = self._client.list_objects(**kwargs)
            data = response.data
            for summary in data.objects:
                full_name: str = summary.name
                rel_key = self._included_key(full_name)
                if rel_key is None:
                    continue

                size = int(summary.size)
                if self._max_file_size is not None and size > self._max_file_size:
                    continue

                file_path = OCIFilePath(
                    self._namespace,
                    self._bucket_name,
                    rel_key,
                    object_name=full_name,
                )
                metadata = _metadata_from_summary(summary)
                yield (rel_key, OCIFile(self._client, file_path, _metadata=metadata))

            next_start = getattr(data, "next_start_with", None)
            if not next_start:
                return
            start = next_start

    async def __aiter__(self) -> AsyncIterator[OCIFile]:
        async for _, f in self._items_iter():
            yield f

    def items(self) -> AsyncIterable[tuple[str, OCIFile]]:
        """Return ``(key, OCIFile)`` pairs for use with ``mount_each``.

        The key is the object name relative to the prefix, exactly as stored.

        With ``live_stream`` set, returns a ``LiveMapView`` that supports
        live watching. Otherwise returns a plain async iterator.
        """
        if self._live_stream is not None:
            return _LiveOCIItems(self, self._live_stream)
        return self._items_iter()

    async def _items_iter(self) -> AsyncIterator[tuple[str, OCIFile]]:
        from cocoindex.connectorkits.async_adapters import sync_to_async_iter

        async for item in sync_to_async_iter(lambda: self._walk_sync()):
            yield item


class _LiveOCIItems:
    """``LiveMapView[str, OCIFile]`` for an :class:`OCIWalker` with live stream.

    Choreography:

    1. Snapshot ``cutoff = now() - _SKEW_TOLERANCE`` before any side effects.
    2. Spawn the stream task (it begins delivering events to the adapter).
    3. Run the full scan via ``map_sub.update_all()``.
    4. Signal parent readiness via ``map_sub.mark_ready()`` (which blocks until
       the controller's ``update_full`` has fully committed).
    5. Set ``adapter.mark_ready_complete()`` — unblocks any post-cutoff
       ``send()`` calls parked on ``_ready_complete``.
    6. Await the stream task; it runs until cancellation.

    Skip-scan mode (opt-in via ``OCIWalker(logic_version=...)``): when a prior
    run committed the same ``logic_version``, steps 1+3 are replaced — the scan
    is skipped and ``cutoff`` is ``None`` so the durable stream's replayed
    backlog (resumed from its committed cursor) is processed rather than
    dropped. The committed version is (re)written after step 4 on any run whose
    scan completed (no failure in the listing or in any object's processing).
    """

    __slots__ = ("_walker", "_live_stream", "_watch_guard")

    def __init__(self, walker: OCIWalker, live_stream: LiveStream[bytes]) -> None:
        self._walker = walker
        self._live_stream = live_stream
        self._watch_guard = SingleWatcherGuard("OCI Object Storage live view")

    def __aiter__(self) -> AsyncIterator[tuple[str, OCIFile]]:
        return self._aiter_impl()

    async def _aiter_impl(self) -> AsyncIterator[tuple[str, OCIFile]]:
        async for pair in self._walker._items_iter():
            yield pair

    async def watch(self, subscriber: LiveMapSubscriber[str, OCIFile]) -> None:
        """Deliver an initial scan then live bucket changes to the subscriber."""
        with self._watch_guard:
            await self._watch(subscriber)

    async def _watch(self, subscriber: LiveMapSubscriber[str, OCIFile]) -> None:
        logic_version = self._walker._logic_version
        skip_scan = False
        if logic_version is not None:
            stored = await subscriber.read_committed_state(_SCAN_VERSION_KEY)
            skip_scan = stored == logic_version

        # With no scan, the wall-clock cutoff must not fire: the durable stream
        # (resumed from its committed cursor) replays the downtime backlog, and
        # there is no scan covering it. With a scan, the cutoff dedupes
        # stream-vs-scan as before.
        cutoff = None if skip_scan else datetime.now(timezone.utc) - _SKEW_TOLERANCE
        adapter = _OCIStreamSubscriber(self._walker, subscriber, cutoff)
        stream_task = asyncio.create_task(self._live_stream.watch(adapter))
        try:
            scan_completed = False
            if not skip_scan:
                scan_completed = await subscriber._update_all()
            await subscriber.mark_ready()
            # Record the version only after mark_ready (the scan has committed),
            # and only after a scan that completed: a failure the exception
            # handler absorbed leaves an object unprocessed (or unlisted), so a
            # later run must scan again.
            if scan_completed and logic_version is not None:
                await subscriber.write_committed_state(_SCAN_VERSION_KEY, logic_version)
            adapter.mark_ready_complete()
            await stream_task
        finally:
            stream_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await stream_task


class _OCIStreamSubscriber:
    """``LiveStreamSubscriber[bytes]`` driving live OCI map updates.

    Each event flows through ``send()`` with these gates (in order):

    1. Parse JSON and extract ``eventType`` / ``eventTime`` / ``resourceName`` /
       ``additionalDetails.{namespace, bucketName}``.
    2. Envelope filter — ``eventType`` must start with
       ``com.oraclecloud.objectstorage.`` (event types outside this namespace
       are silently dropped). Note: this is an envelope filter, not a dispatch
       signal — for accepted events we re-read OCI authoritatively via
       ``OCIFile.exists()``, regardless of create/update/delete event type.
    3. Namespace + bucket filter (cross-bucket events on a shared topic).
    4. **Event-time cutoff.** ``event_time < self._cutoff`` → drop (the scan
       covers this state). Missing / unparseable / future-dated events fall
       through to be processed. Disabled entirely when ``cutoff is None``
       (skip-scan mode): the replayed backlog is processed, not dropped.
    5. Prefix + path-matcher filter, keyed like the scan (folder markers are
       skipped).
    6. **Block on ``self._ready_complete``** — ensures dispatch happens
       strictly after both the scan's ``update_full`` has committed and
       ``map_sub.mark_ready()`` has returned. The blocking inline (combined
       with the inline HEAD + dispatch below) is the back-pressure mechanism:
       at most one event in flight at a time, bounding adapter memory to O(1).
    7. Construct ``OCIFile`` and re-read via ``exists()`` → dispatch
       ``map_sub.delete`` (404) or (optional ``max_file_size`` gate +)
       ``map_sub.update``.

    Transient ``ServiceError`` (non-404) on the HEAD path is logged and
    converted to ``_IMMEDIATE_READY`` so the stream continues. Other
    exceptions propagate, terminating the stream task.
    """

    __slots__ = ("_walker", "_map_sub", "_cutoff", "_ready_complete")

    def __init__(
        self,
        walker: OCIWalker,
        map_sub: LiveMapSubscriber[str, OCIFile],
        cutoff: datetime | None,
    ) -> None:
        self._walker = walker
        self._map_sub = map_sub
        self._cutoff = cutoff
        self._ready_complete = asyncio.Event()

    def mark_ready_complete(self) -> None:
        """Called by ``_LiveOCIItems.watch()`` after the scan and parent
        ``mark_ready()`` complete. Unblocks ``send()`` calls awaiting the barrier.
        """
        self._ready_complete.set()

    async def mark_ready(self) -> None:
        """No-op. The OCI adapter does not consume the stream's readiness
        signal; readiness is driven by ``_LiveOCIItems.watch()`` after the
        scan. This method exists only to satisfy ``LiveStreamSubscriber``.
        """

    async def send(self, message: bytes) -> ReadyAwaitable:
        try:
            event = json.loads(message)
            event_type = event["eventType"]
            event_time_raw = event.get("eventTime")
            data = event["data"]
            resource_name = data["resourceName"]
            additional = data["additionalDetails"]
            namespace = additional["namespace"]
            bucket_name = additional["bucketName"]
        except (json.JSONDecodeError, KeyError, ValueError, TypeError) as e:
            _logger.warning("Skipping malformed OCI event: %s", e)
            return _IMMEDIATE_READY

        # Envelope filter
        if not isinstance(event_type, str) or not event_type.startswith(
            _OBJECT_EVENT_PREFIX
        ):
            return _IMMEDIATE_READY

        # Namespace + bucket filter
        if (
            namespace != self._walker.namespace
            or bucket_name != self._walker.bucket_name
        ):
            return _IMMEDIATE_READY

        # Event-time cutoff. Missing / unparseable / future-dated → fall through.
        # In skip-scan mode (cutoff is None) the cutoff is disabled entirely so
        # the replayed downtime backlog is processed instead of dropped.
        if self._cutoff is not None:
            event_time = _parse_event_time(event_time_raw)
            if event_time is not None and event_time < self._cutoff:
                return _IMMEDIATE_READY

        # Prefix + path-matcher filter, with the scan's keys
        rel_key = self._walker._included_key(resource_name)
        if rel_key is None:
            return _IMMEDIATE_READY

        # Back-pressure: block until scan + parent mark_ready have completed.
        await self._ready_complete.wait()

        oci_file = OCIFile(
            self._walker._client,
            OCIFilePath(
                self._walker.namespace,
                self._walker.bucket_name,
                rel_key,
                object_name=resource_name,
            ),
        )
        try:
            present = await oci_file.exists()
        except ServiceError as e:
            _logger.warning(
                "OCI HEAD failed for %s/%s/%s: status=%s; skipping event",
                self._walker.namespace,
                self._walker.bucket_name,
                resource_name,
                getattr(e, "status", "?"),
            )
            return _IMMEDIATE_READY

        if not present:
            return await self._map_sub.delete(rel_key)

        max_size = self._walker._max_file_size
        if max_size is not None:
            try:
                size = await oci_file.size()
            except ServiceError as e:
                _logger.warning(
                    "OCI size probe failed for %s: status=%s",
                    resource_name,
                    getattr(e, "status", "?"),
                )
                return _IMMEDIATE_READY
            if size > max_size:
                return _IMMEDIATE_READY

        return await self._map_sub.update(rel_key, oci_file)


# ---------------------------------------------------------------------------
# Top-level convenience API
# ---------------------------------------------------------------------------


async def get_object(
    client: Any,
    namespace: str,
    bucket_name: str,
    object_name: str,
) -> OCIFile:
    """Fetch an :class:`OCIFile` for a single object, populating its metadata."""
    file_path = OCIFilePath(
        namespace, bucket_name, object_name, object_name=object_name
    )
    oci_file = OCIFile(client, file_path)
    # Force metadata fetch.
    await oci_file.size()
    return oci_file


async def read(
    client: Any,
    namespace: str,
    bucket_name: str,
    object_name: str,
    size: int = -1,
) -> bytes:
    """Read object content directly without first fetching metadata.

    Args:
        client: An ``oci.object_storage.ObjectStorageClient``.
        namespace: OCI namespace.
        bucket_name: Bucket name.
        object_name: Full object name.
        size: Number of bytes to read. If -1 (default), read the entire object.
    """
    if size == 0:
        return b""

    kwargs: dict[str, Any] = {
        "namespace_name": namespace,
        "bucket_name": bucket_name,
        "object_name": object_name,
    }
    if size >= 0:
        kwargs["range"] = f"bytes=0-{size - 1}"

    def _fetch() -> bytes:
        try:
            response = client.get_object(**kwargs)
        except ServiceError as e:
            if size > 0 and e.status == 416:
                # A range read of a zero-byte object is not satisfiable; its
                # first bytes are no bytes.
                return b""
            raise
        return cast(bytes, response.data.raw.read())

    return await asyncio.to_thread(_fetch)


def list_objects(
    client: Any,
    namespace: str,
    bucket_name: str,
    *,
    prefix: str = "",
    path_matcher: file.FilePathMatcher | None = None,
    max_file_size: int | None = None,
    live_stream: LiveStream[bytes] | None = None,
    logic_version: str | None = None,
) -> OCIWalker:
    """List objects in an OCI bucket and yield file entries.

    Returns an :class:`OCIWalker` that supports async iteration. With
    ``live_stream`` provided (typically a Kafka topic stream over OCI Streaming
    consumed via ``topic_as_stream(...).payloads()``), ``walker.items()``
    returns a ``LiveMapView`` for live watching via ``mount_each``. See
    https://cocoindex.io/docs/connectors/oci_object_storage#live-bucket-watching
    for the OCI Events / OCI Streaming wiring.

    Args:
        client: An ``oci.object_storage.ObjectStorageClient``.
        namespace: OCI namespace.
        bucket_name: Bucket name.
        prefix: Only list objects in this folder. The prefix names a folder:
            ``"logs"`` and ``"logs/"`` both list ``logs/...``, and neither lists
            ``logsa.txt``.
        path_matcher: Optional file path matcher (matched against the relative
            path, after prefix stripping).
        max_file_size: Skip objects larger than this size in bytes.
        live_stream: Optional ``LiveStream[bytes]`` of OCI Object Storage events.
        logic_version: Opt into skipping the startup full scan on reruns. When
            set, the live view records this version after a scan in which
            nothing failed (neither the listing nor any object's processing,
            even when an exception handler absorbed the failure) and, on a
            later run, skips the scan if the recorded version matches —
            relying on the durable stream to replay the downtime backlog from
            its committed cursor. You MUST bump this whenever your processing
            logic changes (otherwise stale state is silently kept), and the
            stream MUST be durable (e.g. a Kafka consumer with a stable
            ``group_id`` and committed offsets). Leave unset (``None``) to always
            scan on startup.
    """
    return OCIWalker(
        client,
        namespace,
        bucket_name,
        prefix=prefix,
        path_matcher=path_matcher,
        max_file_size=max_file_size,
        live_stream=live_stream,
        logic_version=logic_version,
    )
