"""Tests for SentenceTransformerEmbedder: OOM split-and-retry, and which
device each batch's model is on.

The real sentence-transformers package and torch are not needed: the OOM
tests stub ``_loaded_model`` with a fake model, and the device tests put fake
``sentence_transformers`` and ``torch`` modules in ``sys.modules``. They
exercise the op's error classification, the batching engine's
RetryWithSmallerBatch path and the GPU runner's assignment without loading
any model.
"""

from __future__ import annotations

import asyncio
import pickle
import sys
import threading
import types
from collections.abc import Iterator
from typing import Any
from unittest.mock import Mock

import numpy as np
import pytest

import cocoindex as coco
from cocoindex._internal import runner as _runner_mod
from cocoindex._internal.runner import configure_gpu_pool
from cocoindex.ops.sentence_transformers import (
    SentenceTransformerEmbedder,
    _LoadedModel,
)

_OOM_MESSAGE = "CUDA out of memory. Tried to allocate 20.00 GiB"


@pytest.fixture(autouse=True)
def empty_accelerator_cache(monkeypatch: pytest.MonkeyPatch) -> Mock:
    """Stand-in for ``_empty_accelerator_cache``, so OOMs never import torch.

    Importing torch can abort the whole test process: on macOS, faiss-cpu and
    torch each bundle libomp, and once an earlier test has run a faiss search,
    initializing torch's copy calls abort().
    """
    stub = Mock()
    monkeypatch.setattr(
        "cocoindex.ops.sentence_transformers._empty_accelerator_cache", stub
    )
    return stub


class _FakeModel:
    """Fake SentenceTransformer: OOMs on batches larger than ``oom_above``.

    Embeddings are derived from the text length so tests can verify that
    results stay aligned to their inputs through a split.
    """

    def __init__(self, oom_above: int = 2) -> None:
        self.oom_above = oom_above
        self.encode_sizes: list[int] = []
        self.first_call_started = threading.Event()
        self.release_first_call = threading.Event()
        self._lock = threading.Lock()

    def encode(self, texts: list[str], **kwargs: Any) -> np.ndarray:
        with self._lock:
            first = not self.encode_sizes
            self.encode_sizes.append(len(texts))
        if first:
            self.first_call_started.set()
            assert self.release_first_call.wait(timeout=5)
        if len(texts) > self.oom_above:
            raise RuntimeError(_OOM_MESSAGE)
        return np.array([[float(len(t))] for t in texts], dtype=np.float32)


def _make_embedder(model: Any) -> SentenceTransformerEmbedder:
    embedder = SentenceTransformerEmbedder("fake-model")
    loaded = _LoadedModel(model, threading.Lock())
    embedder._loaded_model = lambda: loaded  # type: ignore[method-assign]
    return embedder


@pytest.mark.asyncio
async def test_sentence_transformer_splits_oom_batch() -> None:
    """An OOM on a large batch splits it; every text succeeds with its own
    embedding, end to end through the batcher and the GPU runner."""
    fake = _FakeModel(oom_above=2)
    embedder = _make_embedder(fake)

    # First call runs inline and blocks inside encode (on a GPU runner
    # thread), so the next four coalesce into one batch of 4 — which OOMs.
    task0 = asyncio.create_task(embedder.embed("a"))
    assert await asyncio.to_thread(fake.first_call_started.wait, 5)
    texts = ["bb", "ccc", "dddd", "eeeee"]
    tasks = [asyncio.create_task(embedder.embed(t)) for t in texts]
    await asyncio.sleep(0.05)  # let them enqueue behind the inline call
    fake.release_first_call.set()
    results = await asyncio.gather(task0, *tasks)

    for text, vec in zip(["a", *texts], results):
        assert vec.tolist() == [float(len(text))]
    # Inline [1], the OOMing batch of 4, then its two halves.
    assert fake.encode_sizes == [1, 4, 2, 2]


class _AlwaysFailModel:
    def __init__(self, error: BaseException) -> None:
        self.error = error

    def encode(self, texts: list[str], **kwargs: Any) -> np.ndarray:
        raise self.error


@pytest.mark.parametrize(
    "error",
    [RuntimeError(_OOM_MESSAGE), MemoryError("host allocation failed")],
    ids=["cuda", "host"],
)
def test_sentence_transformer_oom_on_multi_text_raises_signal(
    error: BaseException, empty_accelerator_cache: Mock
) -> None:
    embedder = _make_embedder(_AlwaysFailModel(error))
    with pytest.raises(coco.RetryWithSmallerBatch) as exc_info:
        embedder._embed._execute_orig_sync_fn(["a", "b", "c"])
    assert exc_info.value.__cause__ is error
    empty_accelerator_cache.assert_called_once()


@pytest.mark.asyncio
async def test_sentence_transformer_oom_on_single_text_surfaces_original() -> None:
    """A single text that doesn't fit is its own failure — the caller sees the
    OOM error (the engine unwraps the size-1 signal)."""
    embedder = _make_embedder(_AlwaysFailModel(RuntimeError(_OOM_MESSAGE)))
    with pytest.raises(RuntimeError, match="out of memory"):
        await embedder.embed("only")


def test_sentence_transformer_non_oom_error_propagates() -> None:
    """Config/model errors aren't composition-dependent — no split."""
    embedder = _make_embedder(_AlwaysFailModel(KeyError("unknown prompt_name")))
    with pytest.raises(KeyError):
        embedder._embed._execute_orig_sync_fn(["a", "b"])


# ============================================================================
# Which device each batch's model is on
# ============================================================================


class _DeviceModel:
    """Fake SentenceTransformer that records the device it was loaded on and
    the GPU each ``encode`` ran under."""

    created: list[_DeviceModel] = []

    def __init__(
        self, name: str, device: str | None = None, trust_remote_code: bool = False
    ) -> None:
        self.device = device
        self.encoded_on: list[int | None] = []
        _DeviceModel.created.append(self)

    def encode(self, texts: list[str], **kwargs: Any) -> np.ndarray:
        self.encoded_on.append(coco.current_gpu())
        return np.array([[float(len(t))] for t in texts], dtype=np.float32)

    def get_sentence_embedding_dimension(self) -> int:
        return 1


@pytest.fixture
def fake_libs(monkeypatch: pytest.MonkeyPatch) -> Iterator[Any]:
    """Fake ``sentence_transformers`` and ``torch`` modules; returns a setter
    for how many CUDA devices torch sees. Also gives each test its own GPU pool."""
    _DeviceModel.created = []
    st = types.ModuleType("sentence_transformers")
    st.SentenceTransformer = _DeviceModel  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "sentence_transformers", st)
    num_cuda = [0]
    torch = types.ModuleType("torch")
    torch.cuda = types.SimpleNamespace(  # type: ignore[attr-defined]
        is_available=lambda: num_cuda[0] > 0, device_count=lambda: num_cuda[0]
    )
    monkeypatch.setitem(sys.modules, "torch", torch)
    old_pool = _runner_mod._default_gpu_pool
    _runner_mod._default_gpu_pool = None

    def set_num_cuda(n: int) -> None:
        num_cuda[0] = n

    yield set_num_cuda
    _runner_mod._default_gpu_pool = old_pool


async def _embed_on_gpu(
    embedder: SentenceTransformerEmbedder, text: str, gpu: int, num_gpus: int
) -> None:
    """Embed `text` with every GPU of the pool but `gpu` held, so the batch is
    given `gpu`."""
    pool = _runner_mod._get_default_gpu_pool()
    held = [await pool.acquire(1.0) for _ in range(num_gpus)]
    pool.release(gpu, 1.0)
    try:
        await embedder.embed(text)
    finally:
        for g in held:
            if g != gpu:
                pool.release(g, 1.0)


@pytest.mark.asyncio
async def test_each_batch_runs_on_the_gpu_it_was_given(fake_libs: Any) -> None:
    """Without `device`, a batch the pool gives GPU 1 runs on `cuda:1`, not
    on `cuda:0`; each GPU in use gets one model, reused by later batches."""
    fake_libs(2)
    configure_gpu_pool(2)
    embedder = SentenceTransformerEmbedder("fake-model")
    for text, gpu in [("a", 1), ("bb", 0), ("ccc", 1)]:
        await _embed_on_gpu(embedder, text, gpu, num_gpus=2)
    assert [m.device for m in _DeviceModel.created] == ["cuda:1", "cuda:0"]
    assert [m.encoded_on for m in _DeviceModel.created] == [[1, 1], [0]]


@pytest.mark.parametrize(
    ("device", "num_cuda", "gpu", "expected"),
    [
        ("cpu", 2, 1, "cpu"),
        ("cuda:0", 2, 1, "cuda:0"),
        (None, 0, 1, None),
        (None, 1, 1, None),
        (None, 1, 0, "cuda:0"),
    ],
    ids=[
        "explicit-cpu",
        "explicit-cuda",
        "no-cuda",
        "gpu-torch-does-not-see",
        "gpu-torch-sees",
    ],
)
@pytest.mark.asyncio
async def test_device_of_a_batch(
    fake_libs: Any, device: str | None, num_cuda: int, gpu: int, expected: str | None
) -> None:
    """An explicit `device` is kept. Without one, the given GPU is used only
    when torch sees it as a CUDA device; otherwise SentenceTransformer's own
    default (`None`) stays, as on a machine without CUDA, where the pool still
    counts one GPU."""
    fake_libs(num_cuda)
    configure_gpu_pool(2)
    embedder = SentenceTransformerEmbedder("fake-model", device=device)
    await _embed_on_gpu(embedder, "a", gpu, num_gpus=2)
    assert [m.device for m in _DeviceModel.created] == [expected]


@pytest.mark.asyncio
async def test_dimension_uses_the_model_of_its_gpu(fake_libs: Any) -> None:
    """`dimension()` runs on the GPU runner too, so it loads the model a batch
    on the same GPU then reuses, instead of an extra copy on the default
    device."""
    fake_libs(1)
    configure_gpu_pool(1)
    embedder = SentenceTransformerEmbedder("fake-model")
    assert await embedder.dimension() == 1
    await embedder.embed("a")
    assert [m.device for m in _DeviceModel.created] == ["cuda:0"]


def test_batches_on_one_model_never_encode_at_once(fake_libs: Any) -> None:
    """Calls given different GPUs share one model when `device` pins it, and
    the tokenizer must not be driven from two threads at once."""
    active = [0]
    max_active = [0]
    first_in = threading.Event()
    second_in = threading.Event()
    lock = threading.Lock()

    class _SlowModel(_DeviceModel):
        def encode(self, texts: list[str], **kwargs: Any) -> np.ndarray:
            with lock:
                active[0] += 1
                max_active[0] = max(max_active[0], active[0])
                first = not first_in.is_set()
                first_in.set()
            if first:
                # Give the other thread every chance to enter encode too.
                second_in.wait(timeout=1.0)
            else:
                second_in.set()
            with lock:
                active[0] -= 1
            return super().encode(texts, **kwargs)

    sys.modules["sentence_transformers"].SentenceTransformer = _SlowModel  # type: ignore[attr-defined]
    embedder = SentenceTransformerEmbedder("fake-model", device="cuda:0")
    threads = [
        threading.Thread(target=embedder._embed._execute_orig_sync_fn, args=([t],))
        for t in ("a", "b")
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)
    assert max_active[0] == 1
    assert len(_DeviceModel.created) == 1


def test_pickled_embedder_loads_its_own_models(fake_libs: Any) -> None:
    """A subprocess worker gets the settings, not the parent's loaded models."""
    embedder = SentenceTransformerEmbedder("fake-model", device="cpu")
    embedder._embed._execute_orig_sync_fn(["a"])
    copy = pickle.loads(pickle.dumps(embedder))
    assert copy._models == {}
    assert copy._device == "cpu"
