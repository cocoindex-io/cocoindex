"""Sentence Transformers integration for text embeddings.

This module provides a wrapper around the sentence-transformers library
that implements VectorSchemaProvider for easy integration with CocoIndex connectors.
"""

from __future__ import annotations

__all__ = ["SentenceTransformerEmbedder"]

import threading as _threading
import typing as _typing
from typing import Any as _Any
from typing import NamedTuple as _NamedTuple

import numpy as _np
from numpy.typing import NDArray as _NDArray

import cocoindex as coco
from cocoindex.resources import schema as _schema

if _typing.TYPE_CHECKING:
    from sentence_transformers import SentenceTransformer


def _is_oom_error(error: BaseException) -> bool:
    """Whether ``error`` is an accelerator/host out-of-memory failure.

    Matches by message rather than type so it covers ``torch.OutOfMemoryError``
    ("CUDA out of memory..."), MPS ("MPS backend out of memory..."), and older
    torch versions that raise plain ``RuntimeError`` — without importing torch.
    """
    return isinstance(error, MemoryError) or "out of memory" in str(error).lower()


def _empty_accelerator_cache() -> None:
    """Best-effort release of cached accelerator memory after an OOM.

    Without this, allocator fragmentation often makes the retried halves OOM
    as well. Never raises — failure to release just means the retry is less
    likely to succeed.
    """
    try:
        import torch

        if torch.cuda.is_available():
            torch.cuda.empty_cache()
        elif torch.backends.mps.is_available():
            torch.mps.empty_cache()
    except Exception:  # pragma: no cover - defensive
        pass


def _assigned_cuda_device() -> str | None:
    """``"cuda:<id>"`` for the GPU the runner assigned the current call, or
    ``None`` when there is none or it is not a CUDA device of this process.

    A GPU function runs on ``cuda:{coco.current_gpu()}`` (see the Runner
    docs), so calls given different GPUs use different cards. The pool falls
    back to one GPU when it finds none, as on a CPU-only or Apple Silicon
    machine; ``None`` then keeps SentenceTransformer's own choice.
    """
    gpu = coco.current_gpu()
    if gpu is None:
        return None
    import torch

    if not torch.cuda.is_available() or gpu >= torch.cuda.device_count():
        return None
    return f"cuda:{gpu}"


class _LoadedModel(_NamedTuple):
    model: SentenceTransformer
    # Held around `encode`: calls given the same device share this model.
    encode_lock: _threading.Lock


class SentenceTransformerEmbedder(_schema.VectorSchemaProvider):
    """Wrapper for SentenceTransformer models that implements VectorSchemaProvider.

    This class provides a thread-safe interface to SentenceTransformer models
    and automatically provides vector schema information for CocoIndex connectors.

    Args:
        model_name_or_path: Name of a pre-trained model from HuggingFace or path
            to a local model directory.
        device: Device to load the model on (e.g., ``"cuda:1"``, ``"cpu"``).
            Defaults to ``None``: each batch runs on the CUDA GPU the GPU runner
            assigned it, with one copy of the model per GPU in use, and
            SentenceTransformer picks the device when there is no such GPU.
        trust_remote_code: Whether to allow loading models with custom code
            from the HuggingFace Hub (e.g., Jina models with custom pooling).

    Example:
        >>> from cocoindex.ops.sentence_transformers import SentenceTransformerEmbedder
        >>> embedder = SentenceTransformerEmbedder("sentence-transformers/all-MiniLM-L6-v2")
        >>>
        >>> # Get vector schema for database column definitions
        >>> schema = await embedder.__coco_vector_schema__()
        >>> print(f"Embedding dimension: {schema.size}, dtype: {schema.dtype}")
        >>>
        >>> # Embed text
        >>> embedding = await embedder.embed("Hello, world!")
        >>> print(f"Shape: {embedding.shape}, dtype: {embedding.dtype}")
    """

    def __init__(
        self,
        model_name_or_path: str,
        *,
        device: str | None = None,
        trust_remote_code: bool = False,
    ) -> None:
        """Initialize the SentenceTransformer embedder."""
        self._model_name_or_path = model_name_or_path
        self._device = device
        self._trust_remote_code = trust_remote_code
        self._init_models()

    def _init_models(self) -> None:
        # One model per device it was loaded on, keyed by the `device` passed
        # to SentenceTransformer (None: its own default).
        self._models: dict[str | None, _LoadedModel] = {}
        self._lock = _threading.Lock()

    def __getstate__(self) -> dict[str, _Any]:
        return {
            "model_name_or_path": self._model_name_or_path,
            "device": self._device,
            "trust_remote_code": self._trust_remote_code,
        }

    def __setstate__(self, state: dict[str, _Any]) -> None:
        self._model_name_or_path = state["model_name_or_path"]
        self._device = state["device"]
        self._trust_remote_code = state["trust_remote_code"]
        self._init_models()

    def _loaded_model(self) -> _LoadedModel:
        """The model for this call's device, loaded on first use (thread-safe).

        Without an explicit ``device``, a call the GPU runner assigned a CUDA
        GPU gets a model on that GPU, so batches given different GPUs run on
        different cards instead of all on ``cuda:0``.
        """
        device = self._device if self._device is not None else _assigned_cuda_device()
        loaded = self._models.get(device)
        if loaded is None:
            with self._lock:
                loaded = self._models.get(device)
                if loaded is None:
                    from sentence_transformers import SentenceTransformer

                    model = SentenceTransformer(
                        self._model_name_or_path,
                        device=device,
                        trust_remote_code=self._trust_remote_code,
                    )
                    loaded = self._models[device] = _LoadedModel(
                        model, _threading.Lock()
                    )
        return loaded

    @coco.fn.as_async(batching=True, runner=coco.GPU, max_batch_size=64)
    def _embed(
        self,
        texts: list[str],
        prompt_name: str | None = None,
        normalize_embeddings: bool = True,
    ) -> list[_NDArray[_np.float32]]:
        """Batched embedding. Concurrent single-text calls into :meth:`embed`
        are grouped by the ``@coco.fn.as_async(batching=True)`` decorator;
        this method is the per-batch body invoked by the decorator.

        Args:
            texts: Batch of text strings to embed (handled by the engine).
            prompt_name: Prompt name for instruction following models that use
                different prompts for queries vs documents.
            normalize_embeddings: Whether to normalize embeddings to unit length.
                Defaults to ``True`` for compatibility with cosine similarity.

        Note:
            Pass ``prompt_name`` and ``normalize_embeddings`` consistently across
            calls — mixing explicit values with defaults creates separate batchers.
        """
        loaded = self._loaded_model()
        try:
            # Batches given the same device share its model, and its tokenizer
            # is not safe to drive from two threads at once.
            with loaded.encode_lock:
                embeddings: _NDArray[_np.float32] = loaded.model.encode(
                    texts,
                    prompt_name=prompt_name,
                    convert_to_numpy=True,
                    normalize_embeddings=normalize_embeddings,
                    show_progress_bar=False,
                )  # type: ignore[assignment]
        except Exception as e:
            # Out-of-memory scales with batch size × padded sequence length,
            # so smaller batches may fit where this one didn't: ask the
            # engine to halve and retry. Unlike remote providers, local
            # failures are transparent — OOM is the one composition-dependent
            # class, so everything else (config/model errors) propagates
            # as-is. A single item that doesn't fit fails on its own: at
            # size 1 the engine unwraps the signal and raises the OOM error.
            if _is_oom_error(e):
                _empty_accelerator_cache()
                raise coco.RetryWithSmallerBatch() from e
            raise
        return list(embeddings)

    @coco.fn(memo=True, version=1, logic_tracking="self")
    async def embed(
        self,
        text: str,
        prompt_name: str | None = None,
        normalize_embeddings: bool = True,
    ) -> _NDArray[_np.float32]:
        """Embed a single text into a float32 vector.

        Concurrent calls with the same ``prompt_name`` and ``normalize_embeddings``
        are automatically batched by the underlying :meth:`_embed` decorator.

        Args:
            text: Text string to embed.
            prompt_name: Prompt name for instruction following models that use
                different prompts for queries vs documents.
            normalize_embeddings: Whether to normalize embeddings to unit length.

        Returns:
            Numpy array of shape ``(dim,)`` containing the embedding vector.
        """
        result: _NDArray[_np.float32] = await self._embed(  # type: ignore[arg-type]
            text, prompt_name, normalize_embeddings
        )
        return result

    async def __coco_vector_schema__(self) -> _schema.VectorSchema:
        """Return vector schema information for this model.

        Returns:
            VectorSchema with the embedding dimension and dtype.

        Raises:
            RuntimeError: If the model's embedding dimension cannot be determined.
        """
        dim = await self.dimension()
        return _schema.VectorSchema(dtype=_np.dtype(_np.float32), size=dim)

    @coco.fn.as_async(runner=coco.GPU, memo=True)
    def dimension(self) -> int:
        """Return the embedding dimension for this model.

        Returns:
            The embedding dimension as an integer.

        Raises:
            RuntimeError: If the model's embedding dimension cannot be determined.
        """
        dim = self._loaded_model().model.get_sentence_embedding_dimension()
        if dim is None:
            raise RuntimeError(
                f"Embedding dimension is unknown for model {self._model_name_or_path}."
            )
        return int(dim)

    def __coco_memo_key__(self) -> object:
        return (self._model_name_or_path, self._device, self._trust_remote_code)
