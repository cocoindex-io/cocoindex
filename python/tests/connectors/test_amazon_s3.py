"""Tests for the Amazon S3 source connector."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, AsyncIterator

import aiobotocore.session
import boto3
import pytest
import pytest_asyncio
from aiomoto import mock_aws
from botocore.exceptions import ClientError

from cocoindex.connectors import amazon_s3
from cocoindex.resources.file import PatternFilePathMatcher
from tests.common.object_store_exclusions import (
    EXCLUDED_DIRECTORY_CASES,
    EXCLUSION_TEST_KEYS,
)


@pytest_asyncio.fixture
async def s3_client() -> AsyncIterator[tuple[Any, str]]:
    """Create a mocked S3 bucket with test files and yield an aiobotocore client."""
    async with mock_aws():
        bucket_name = "test-bucket"

        # Setup with sync boto3 (works inside aiomoto's mock_aws)
        sync_client = boto3.client("s3", region_name="us-east-1")
        sync_client.create_bucket(Bucket=bucket_name)
        sync_client.put_object(Bucket=bucket_name, Key="file1.txt", Body=b"hello")
        sync_client.put_object(Bucket=bucket_name, Key="file2.md", Body=b"# Title")
        sync_client.put_object(
            Bucket=bucket_name, Key="data/nested.json", Body=b'{"key": "value"}'
        )
        sync_client.put_object(
            Bucket=bucket_name, Key="data/deep/file.txt", Body=b"deep content"
        )
        # Directory marker
        sync_client.put_object(Bucket=bucket_name, Key="data/empty/", Body=b"")
        # Large file
        sync_client.put_object(Bucket=bucket_name, Key="large.bin", Body=b"x" * 10000)

        # Create aiobotocore async client
        session = aiobotocore.session.get_session()
        async with session.create_client("s3", region_name="us-east-1") as client:
            yield client, bucket_name


# ---------------------------------------------------------------------------
# Async iteration tests (primary path)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestAsyncListObjects:
    """Tests for async iteration (primary path)."""

    async def test_basic_listing(self, s3_client: tuple[Any, str]) -> None:
        """Async iteration yields all non-directory S3File objects."""
        client, bucket_name = s3_client
        walker = amazon_s3.list_objects(client, bucket_name)
        files: list[amazon_s3.S3File] = []
        async for f in walker:
            files.append(f)

        files.sort(key=lambda f: f.file_path.as_posix())
        assert len(files) == 5
        keys = [f.file_path.as_posix() for f in files]
        assert "file1.txt" in keys
        assert "file2.md" in keys
        assert "data/nested.json" in keys
        assert "data/deep/file.txt" in keys
        assert "large.bin" in keys
        # Directory marker should not appear
        assert "data/empty/" not in keys
        assert "data/empty" not in keys

    async def test_with_prefix(self, s3_client: tuple[Any, str]) -> None:
        """Prefix filters and strips correctly."""
        client, bucket_name = s3_client
        walker = amazon_s3.list_objects(client, bucket_name, prefix="data/")
        files: list[amazon_s3.S3File] = []
        async for f in walker:
            files.append(f)

        paths = sorted(f.file_path.as_posix() for f in files)
        assert paths == ["deep/file.txt", "nested.json"]

    async def test_with_pattern_matcher(self, s3_client: tuple[Any, str]) -> None:
        """PatternFilePathMatcher filters by glob patterns."""
        client, bucket_name = s3_client
        matcher = PatternFilePathMatcher(included_patterns=["**/*.txt"])
        walker = amazon_s3.list_objects(client, bucket_name, path_matcher=matcher)
        paths: list[str] = []
        async for f in walker:
            paths.append(f.file_path.as_posix())

        assert "file1.txt" in paths
        assert "data/deep/file.txt" in paths
        assert "file2.md" not in paths

    async def test_with_excluded_patterns(self, s3_client: tuple[Any, str]) -> None:
        """Excluded patterns filter out matching files."""
        client, bucket_name = s3_client
        matcher = PatternFilePathMatcher(excluded_patterns=["**/*.bin"])
        walker = amazon_s3.list_objects(client, bucket_name, path_matcher=matcher)
        paths: list[str] = []
        async for f in walker:
            paths.append(f.file_path.as_posix())

        assert "large.bin" not in paths
        assert len(paths) == 4

    async def test_max_file_size(self, s3_client: tuple[Any, str]) -> None:
        """max_file_size skips objects exceeding the limit."""
        client, bucket_name = s3_client
        walker = amazon_s3.list_objects(client, bucket_name, max_file_size=100)
        paths: list[str] = []
        async for f in walker:
            paths.append(f.file_path.as_posix())

        assert "large.bin" not in paths
        assert len(paths) == 4

    async def test_empty_bucket(self) -> None:
        """Listing an empty bucket yields nothing."""
        async with mock_aws():
            boto3.client("s3", region_name="us-east-1").create_bucket(
                Bucket="empty-bucket"
            )

            session = aiobotocore.session.get_session()
            async with session.create_client("s3", region_name="us-east-1") as client:
                walker = amazon_s3.list_objects(client, "empty-bucket")
                files: list[amazon_s3.S3File] = []
                async for f in walker:
                    files.append(f)
                assert files == []

    async def test_directory_markers_skipped(self) -> None:
        """Keys ending with / are treated as directory markers and skipped."""
        async with mock_aws():
            sync_client = boto3.client("s3", region_name="us-east-1")
            sync_client.create_bucket(Bucket="dir-test")
            sync_client.put_object(Bucket="dir-test", Key="folder/", Body=b"")
            sync_client.put_object(
                Bucket="dir-test", Key="folder/file.txt", Body=b"content"
            )

            session = aiobotocore.session.get_session()
            async with session.create_client("s3", region_name="us-east-1") as client:
                walker = amazon_s3.list_objects(client, "dir-test")
                files: list[amazon_s3.S3File] = []
                async for f in walker:
                    files.append(f)
                assert len(files) == 1
                assert files[0].file_path.as_posix() == "folder/file.txt"

    async def test_async_items(self, s3_client: tuple[Any, str]) -> None:
        """items() async iteration yields (stable_key, S3File) pairs."""
        client, bucket_name = s3_client
        walker = amazon_s3.list_objects(client, bucket_name, prefix="data/")
        items: list[tuple[str, amazon_s3.S3File]] = []
        async for item in walker.items():
            items.append(item)

        items.sort(key=lambda x: str(x[0]))
        assert len(items) == 2
        assert items[0][0] == "deep/file.txt"
        assert items[1][0] == "nested.json"
        assert isinstance(items[0][1], amazon_s3.S3File)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("prefix", "excluded_patterns", "expected"), EXCLUDED_DIRECTORY_CASES
)
async def test_excluded_directory_excludes_the_objects_under_it(
    prefix: str, excluded_patterns: list[str], expected: list[str]
) -> None:
    async with mock_aws():
        sync_client = boto3.client("s3", region_name="us-east-1")
        sync_client.create_bucket(Bucket="exclusion-test")
        for key in EXCLUSION_TEST_KEYS:
            sync_client.put_object(Bucket="exclusion-test", Key=key, Body=b"x")

        session = aiobotocore.session.get_session()
        async with session.create_client("s3", region_name="us-east-1") as client:
            walker = amazon_s3.list_objects(
                client,
                "exclusion-test",
                prefix=prefix,
                path_matcher=PatternFilePathMatcher(
                    excluded_patterns=excluded_patterns
                ),
            )
            assert sorted([key async for key, _ in walker.items()]) == expected


# ---------------------------------------------------------------------------
# S3File (async) tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestS3File:
    """Tests for S3File (async primary type)."""

    async def test_read(self, s3_client: tuple[Any, str]) -> None:
        """await read() returns file content as bytes."""
        client, bucket_name = s3_client
        f = await amazon_s3.get_object(client, bucket_name, "data/nested.json")
        assert await f.read() == b'{"key": "value"}'

    async def test_partial_read_zero_bytes(self, s3_client: tuple[Any, str]) -> None:
        client, bucket_name = s3_client
        f = await amazon_s3.get_object(client, bucket_name, "file1.txt")

        assert await f.read(0) == b""
        assert await f.read(2) == b"he"
        assert await f.read() == b"hello"

    async def test_partial_read_empty_object(self, s3_client: tuple[Any, str]) -> None:
        client, bucket_name = s3_client
        boto3.client("s3", region_name="us-east-1").put_object(
            Bucket=bucket_name, Key="empty.bin", Body=b""
        )
        f = await amazon_s3.get_object(client, bucket_name, "empty.bin")

        assert await f.read(2) == b""
        assert await f.read() == b""

    async def test_read_helper_partial_reads(self, s3_client: tuple[Any, str]) -> None:
        """The standalone ``read()`` helper honors ``size``, including 0."""
        client, bucket_name = s3_client
        uri = f"s3://{bucket_name}/file1.txt"

        assert await amazon_s3.read(client, uri, size=0) == b""
        assert await amazon_s3.read(client, uri, size=2) == b"he"
        assert await amazon_s3.read(client, uri) == b"hello"

    async def test_read_helper_empty_object(self, s3_client: tuple[Any, str]) -> None:
        """The standalone ``read()`` helper returns b"" for an empty object."""
        client, bucket_name = s3_client
        boto3.client("s3", region_name="us-east-1").put_object(
            Bucket=bucket_name, Key="empty.bin", Body=b""
        )
        uri = f"s3://{bucket_name}/empty.bin"

        assert await amazon_s3.read(client, uri, size=0) == b""
        assert await amazon_s3.read(client, uri, size=2) == b""
        assert await amazon_s3.read(client, uri) == b""

    async def test_read_helper_missing_object_raises(
        self, s3_client: tuple[Any, str]
    ) -> None:
        """A sized ``read()`` of a missing object still raises the provider error."""
        client, bucket_name = s3_client

        with pytest.raises(ClientError) as exc_info:
            await amazon_s3.read(client, f"s3://{bucket_name}/missing.bin", size=2)
        assert exc_info.value.response["Error"]["Code"] == "NoSuchKey"
        assert exc_info.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404

    async def test_read_text(self, s3_client: tuple[Any, str]) -> None:
        """await read_text() returns file content as text."""
        client, bucket_name = s3_client
        f = await amazon_s3.get_object(client, bucket_name, "file1.txt")
        assert await f.read_text() == "hello"

    async def test_size(self, s3_client: tuple[Any, str]) -> None:
        """size() returns the correct file size."""
        client, bucket_name = s3_client
        f = await amazon_s3.get_object(client, bucket_name, "file1.txt")
        assert await f.size() == 5

    async def test_file_path_properties(self, s3_client: tuple[Any, str]) -> None:
        """S3FilePath has correct name, suffix, etc."""
        client, bucket_name = s3_client
        f = await amazon_s3.get_object(client, bucket_name, "data/nested.json")

        assert f.file_path.name == "nested.json"
        assert f.file_path.suffix == ".json"
        assert f.file_path.stem == "nested"

    async def test_resolve_returns_full_key(self, s3_client: tuple[Any, str]) -> None:
        """resolve() returns the full S3 object key."""
        client, bucket_name = s3_client
        walker = amazon_s3.list_objects(client, bucket_name, prefix="data/")
        files: dict[str, amazon_s3.S3File] = {}
        async for f in walker:
            files[f.file_path.as_posix()] = f

        # Relative path is "nested.json" but resolve() gives full key
        assert files["nested.json"].file_path.resolve() == "data/nested.json"


# ---------------------------------------------------------------------------
# get_object() tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestGetObject:
    """Tests for get_object()."""

    async def test_get_object_returns_s3file(self, s3_client: tuple[Any, str]) -> None:
        """get_object() returns an S3File."""
        client, bucket_name = s3_client
        f = await amazon_s3.get_object(client, bucket_name, "file1.txt")
        assert isinstance(f, amazon_s3.S3File)

    async def test_get_object_stable_key(self, s3_client: tuple[Any, str]) -> None:
        """get_object() file has a stable key equal to its key path."""
        client, bucket_name = s3_client
        f = await amazon_s3.get_object(client, bucket_name, "data/nested.json")
        assert f.file_path.as_posix() == "data/nested.json"

    async def test_get_object_nonexistent_raises(
        self, s3_client: tuple[Any, str]
    ) -> None:
        """get_object() raises an error for nonexistent keys."""
        client, bucket_name = s3_client
        with pytest.raises(Exception):
            await amazon_s3.get_object(client, bucket_name, "nonexistent.txt")


# ---------------------------------------------------------------------------
# Memoization tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestMemoization:
    """Tests for memoization key and state behavior."""

    async def test_memo_key_is_path_only(self) -> None:
        """Memo key is based only on file path identity, not metadata."""
        async with mock_aws():
            sync_client = boto3.client("s3", region_name="us-east-1")
            sync_client.create_bucket(Bucket="memo-test")
            sync_client.put_object(Bucket="memo-test", Key="f.txt", Body=b"v1")

            session = aiobotocore.session.get_session()
            async with session.create_client("s3", region_name="us-east-1") as client:
                f1 = await amazon_s3.get_object(client, "memo-test", "f.txt")
                key1 = f1.__coco_memo_key__()

                # Same file path with different metadata → same memo key
                from cocoindex.resources.file import FileMetadata

                assert isinstance(f1.file_path, amazon_s3.S3FilePath)
                f2 = amazon_s3.S3File(
                    client=client,
                    file_path=f1.file_path,
                    _metadata=FileMetadata(
                        size=99,
                        modified_time=datetime(2099, 1, 1, tzinfo=timezone.utc),
                    ),
                )
                assert f1.__coco_memo_key__() == f2.__coco_memo_key__()

                # Memo key equals the file_path's memo key
                assert key1 == f1.file_path.__coco_memo_key__()

    async def test_memo_key_deterministic(self) -> None:
        """Memo key is deterministic for the same file."""
        async with mock_aws():
            sync_client = boto3.client("s3", region_name="us-east-1")
            sync_client.create_bucket(Bucket="memo-test")
            sync_client.put_object(Bucket="memo-test", Key="f.txt", Body=b"data")

            session = aiobotocore.session.get_session()
            async with session.create_client("s3", region_name="us-east-1") as client:
                f = await amazon_s3.get_object(client, "memo-test", "f.txt")
                assert f.__coco_memo_key__() == f.__coco_memo_key__()

    async def test_memo_state_first_run(self) -> None:
        """__coco_memo_state__ computes initial state on first run."""
        import cocoindex

        async with mock_aws():
            sync_client = boto3.client("s3", region_name="us-east-1")
            sync_client.create_bucket(Bucket="memo-state-test")
            sync_client.put_object(Bucket="memo-state-test", Key="f.txt", Body=b"hello")

            session = aiobotocore.session.get_session()
            async with session.create_client("s3", region_name="us-east-1") as client:
                f = await amazon_s3.get_object(client, "memo-state-test", "f.txt")
                outcome = await f.__coco_memo_state__(cocoindex.NON_EXISTENCE)

                assert isinstance(outcome, cocoindex.MemoStateOutcome)
                # First run: memo_valid defaults to False (no previous cache to reuse)
                assert outcome.memo_valid is False
                assert isinstance(outcome.state, tuple)
                assert len(outcome.state) == 2

    async def test_memo_state_unchanged(self) -> None:
        """__coco_memo_state__ returns valid when mtime matches."""
        import cocoindex

        async with mock_aws():
            sync_client = boto3.client("s3", region_name="us-east-1")
            sync_client.create_bucket(Bucket="memo-state-test2")
            sync_client.put_object(
                Bucket="memo-state-test2", Key="f.txt", Body=b"hello"
            )

            session = aiobotocore.session.get_session()
            async with session.create_client("s3", region_name="us-east-1") as client:
                f = await amazon_s3.get_object(client, "memo-state-test2", "f.txt")

                # Get initial state
                outcome1 = await f.__coco_memo_state__(cocoindex.NON_EXISTENCE)

                # Same file, same state → valid
                f2 = await amazon_s3.get_object(client, "memo-state-test2", "f.txt")
                outcome2 = await f2.__coco_memo_state__(outcome1.state)
                assert outcome2.memo_valid is True

    async def test_memo_state_serde_roundtrip(self) -> None:
        """Memo state must survive a serialize/deserialize round-trip.

        Regression test for the incremental-update crash on S3 sources: the S3
        ETag is a ``str``, but ``FileMetadata.content_fingerprint`` (and hence
        the memo state's ``tuple[datetime, bytes]``) is typed ``bytes``.  Storing
        the raw ``str`` encodes fine on the first run but fails to decode on
        re-run (msgspec sees a str where it expects bin), so the fingerprint
        must be ``bytes`` and the state must round-trip through serde.
        """
        import cocoindex
        from cocoindex._internal import serde

        async with mock_aws():
            sync_client = boto3.client("s3", region_name="us-east-1")
            sync_client.create_bucket(Bucket="memo-serde-test")
            sync_client.put_object(Bucket="memo-serde-test", Key="f.txt", Body=b"hello")

            session = aiobotocore.session.get_session()
            async with session.create_client("s3", region_name="us-east-1") as client:
                f = await amazon_s3.get_object(client, "memo-serde-test", "f.txt")

                # Fingerprint must be bytes, not the raw ETag str.
                fp = await f.content_fingerprint()
                assert isinstance(fp, bytes)

                outcome = await f.__coco_memo_state__(cocoindex.NON_EXISTENCE)

                # Resolve the prev_state type hint exactly as the engine does,
                # then verify the persisted state decodes back without error.
                hint = serde.strip_non_existence_type(
                    serde.get_param_annotation(f.__coco_memo_state__, 0)
                )
                payload = serde.serialize(outcome.state)
                restored = serde.make_deserialize_fn(hint)(payload)
                assert restored == outcome.state

    async def test_file_path_memo_key(self, s3_client: tuple[Any, str]) -> None:
        """S3FilePath.__coco_memo_key__() incorporates bucket and path."""
        client, bucket_name = s3_client
        walker = amazon_s3.list_objects(client, bucket_name)
        files: list[amazon_s3.S3File] = []
        async for f in walker:
            files.append(f)

        # All file paths should have distinct memo keys
        memo_keys = {f.file_path.__coco_memo_key__() for f in files}
        assert len(memo_keys) == len(files)


# ---------------------------------------------------------------------------
# S3FilePath unit tests
# ---------------------------------------------------------------------------


class TestS3FilePathUnit:
    """Unit tests for S3FilePath bucket_name and memo key."""

    def test_bucket_name_property(self) -> None:
        """S3FilePath.bucket_name returns the bucket name passed at construction."""
        fp = amazon_s3.S3FilePath(
            bucket_name="my-bucket",
            path="folder/file.txt",
            object_key="folder/file.txt",
        )
        assert fp.bucket_name == "my-bucket"

    def test_memo_key_includes_bucket(self) -> None:
        """S3FilePath.__coco_memo_key__() includes the bucket name."""
        from pathlib import PurePath

        fp = amazon_s3.S3FilePath(
            bucket_name="my-bucket",
            path="folder/file.txt",
            object_key="folder/file.txt",
        )
        memo_key = fp.__coco_memo_key__()
        # Memo key is a tuple of (bucket_name, path)
        assert memo_key == ("my-bucket", PurePath("folder/file.txt"))

    def test_memo_key_differs_across_buckets(self) -> None:
        """S3FilePaths in different buckets with same path have different memo keys."""
        fp1 = amazon_s3.S3FilePath(
            bucket_name="bucket-a",
            path="file.txt",
            object_key="file.txt",
        )
        fp2 = amazon_s3.S3FilePath(
            bucket_name="bucket-b",
            path="file.txt",
            object_key="file.txt",
        )
        assert fp1.__coco_memo_key__() != fp2.__coco_memo_key__()


# ---------------------------------------------------------------------------
# Item keys and path identity
# ---------------------------------------------------------------------------


_KEY_TEST_OBJECTS = {
    "docs/a.md": b"a",
    "docs//a.md": b"double slash",
    "docsa.md": b"outside the folder",
    "docs/x/y.txt": b"y",
    "docs/x//y.txt": b"y double slash",
    "docs/x/./y.txt": b"y dot",
    "docs/sub/b.md": b"b",
}


@pytest_asyncio.fixture
async def s3_key_client() -> AsyncIterator[tuple[Any, str]]:
    """A bucket with keys that differ only in ways PurePath normalizes away."""
    async with mock_aws():
        bucket_name = "key-test"
        sync_client = boto3.client("s3", region_name="us-east-1")
        sync_client.create_bucket(Bucket=bucket_name)
        for key, body in _KEY_TEST_OBJECTS.items():
            sync_client.put_object(Bucket=bucket_name, Key=key, Body=body)

        session = aiobotocore.session.get_session()
        async with session.create_client("s3", region_name="us-east-1") as client:
            yield client, bucket_name


@pytest.mark.asyncio
class TestItemKeys:
    """Item keys are the object keys relative to the prefix folder, as stored."""

    @pytest.mark.parametrize("prefix", ["docs", "docs/"])
    async def test_prefix_is_a_folder_and_keys_are_raw(
        self, s3_key_client: tuple[Any, str], prefix: str
    ) -> None:
        client, bucket_name = s3_key_client
        walker = amazon_s3.list_objects(client, bucket_name, prefix=prefix)
        items = {key: f async for key, f in walker.items()}

        assert sorted(items) == [
            "/a.md",
            "a.md",
            "sub/b.md",
            "x/./y.txt",
            "x//y.txt",
            "x/y.txt",
        ]
        # Each item reads its own object, and `docsa.md` is not in the folder.
        for key, f in items.items():
            assert f.file_path.resolve() == "docs/" + key
            assert await f.read() == _KEY_TEST_OBJECTS["docs/" + key]

        paths = [f.file_path for f in items.values()]
        assert len(set(paths)) == len(paths)
        assert len({p.__coco_memo_key__() for p in paths}) == len(paths)

    async def test_derived_paths_resolve_to_new_object_key(
        self, s3_key_client: tuple[Any, str]
    ) -> None:
        client, bucket_name = s3_key_client
        walker = amazon_s3.list_objects(client, bucket_name, prefix="docs/")
        items = {key: f async for key, f in walker.items()}
        fp = items["sub/b.md"].file_path

        assert fp.with_suffix(".txt").resolve() == "docs/sub/b.txt"
        assert fp.with_name("c.md").resolve() == "docs/sub/c.md"
        assert fp.parent.resolve() == "docs/sub"
        sibling = fp.parent.parent / "a.md"
        assert sibling.resolve() == "docs/a.md"
        assert sibling == items["a.md"].file_path
        f = await amazon_s3.get_object(client, bucket_name, sibling.resolve())
        assert await f.read() == b"a"


class TestS3FilePathIdentity:
    """Equality, hashing and ordering agree with the memo key."""

    def test_bucket_is_part_of_identity(self) -> None:
        a = amazon_s3.S3FilePath("bucket-a", "x.txt", object_key="x.txt")
        b = amazon_s3.S3FilePath("bucket-b", "x.txt", object_key="x.txt")
        assert a != b
        assert len({a, b}) == 2
        assert sorted([b, a]) == [a, b]

    def test_equal_paths(self) -> None:
        a = amazon_s3.S3FilePath("bucket", "x.txt", object_key="p/x.txt")
        b = amazon_s3.S3FilePath("bucket", "x.txt", object_key="p/x.txt")
        assert a == b
        assert hash(a) == hash(b)

    def test_not_equal_to_other_file_path_types(self) -> None:
        from cocoindex.connectors.localfs import FilePath as LocalfsFilePath

        s3_path = amazon_s3.S3FilePath("bucket", "x.txt", object_key="x.txt")
        assert s3_path != LocalfsFilePath("x.txt")

    def test_object_key_must_end_with_path(self) -> None:
        with pytest.raises(ValueError):
            amazon_s3.S3FilePath("bucket", "x.txt", object_key="y.txt")


@pytest.mark.asyncio
async def test_memo_detects_overwrite_with_same_mtime() -> None:
    """S3 mtimes are whole seconds: a same-second overwrite is caught by the ETag."""
    import cocoindex as coco
    from cocoindex.resources.file import FileMetadata

    from tests.common import create_test_env

    async with mock_aws():
        sync_client = boto3.client("s3", region_name="us-east-1")
        sync_client.create_bucket(Bucket="same-second")
        session = aiobotocore.session.get_session()
        async with session.create_client("s3", region_name="us-east-1") as client:
            calls: list[str] = []

            @coco.fn(memo=True)
            async def process(f: amazon_s3.S3File) -> str:
                calls.append(await f.read_text())
                return calls[-1]

            current: amazon_s3.S3File

            @coco.fn
            async def main() -> str:
                return await process(current)

            env = create_test_env(__file__, suffix="s3_same_second_overwrite")
            app = coco.App(
                coco.AppConfig(name="s3_same_second_overwrite", environment=env), main
            )
            for etag, text in [("e1", "v1"), ("e1", "v1"), ("e2", "v2")]:
                sync_client.put_object(
                    Bucket="same-second", Key="f.txt", Body=text.encode()
                )
                # Pin the listed metadata: the mtime stays, only the ETag moves.
                current = amazon_s3.S3File(
                    client=client,
                    file_path=amazon_s3.S3FilePath(
                        "same-second", "f.txt", object_key="f.txt"
                    ),
                    _metadata=FileMetadata(
                        size=len(text),
                        modified_time=datetime(2026, 1, 1, tzinfo=timezone.utc),
                        content_fingerprint=etag.encode(),
                    ),
                )
                assert await app.update() == text

            # The second run reuses the memo; the overwrite recomputes.
            assert calls == ["v1", "v2"]
