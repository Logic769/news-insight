"""In-process local embedding / rerank models for semantic search.

fastembed (ONNX Runtime, CPU) runs inside the news-insight process: same image,
same container, same process — no extra service or port. It is an optional
dependency (`.[models]`) and imported lazily, so CI (which installs only
`.[dev]`) still imports the app and falls back to keyword search.

The models are baked into the image at /app/models (see Dockerfile). Runtime
loads them with `local_files_only=True` and never touches the network.
"""

from __future__ import annotations

import logging
import math
import threading
from collections.abc import Sequence
from pathlib import Path
from typing import Any

LOG = logging.getLogger("news_insight.model_runtime")


class LocalModelRuntime:
    """Thin wrapper around fastembed's TextEmbedding + TextCrossEncoder.

    One instance is created in the FastAPI lifespan and shared by all requests.
    Model calls are serialized with a lock (single uvicorn worker, low QPS).
    A load failure leaves ``available`` False; the API then falls back to the
    keyword path instead of failing to start.
    """

    def __init__(
        self,
        *,
        embed_model: str,
        rerank_model: str,
        cache_dir: str,
        threads: int = 4,
        dim: int = 512,
        rerank_enabled: bool = True,
    ) -> None:
        self.embed_model = embed_model
        self.rerank_model = rerank_model
        self.cache_dir = cache_dir
        self.threads = threads
        self.dim = dim
        self.rerank_enabled = rerank_enabled
        self.load_error = ""
        self._embedder: Any = None
        self._reranker: Any = None
        self._lock = threading.Lock()
        self._loaded = False

    @property
    def available(self) -> bool:
        return self._embedder is not None

    @property
    def rerank_available(self) -> bool:
        return self._reranker is not None

    def load(self) -> bool:
        """Load both models from cache_dir. Never raises; returns available."""
        if self._loaded:
            return self.available
        with self._lock:
            if self._loaded:
                return self.available
            self._loaded = True
            if not Path(self.cache_dir).exists():
                self.load_error = f"model cache not found: {self.cache_dir}"
                LOG.warning("ModelRuntime unavailable: %s", self.load_error)
                return False
            try:
                from fastembed import TextEmbedding

                self._embedder = TextEmbedding(
                    model_name=self.embed_model,
                    cache_dir=self.cache_dir,
                    threads=self.threads,
                    local_files_only=True,
                )
            except Exception as exc:  # import error / missing files / load failure
                self.load_error = f"{type(exc).__name__}: {exc}"
                LOG.warning("ModelRuntime embedding 加载失败: %s", self.load_error)
                self._embedder = None
                return False
            if self.rerank_enabled:
                try:
                    from fastembed.rerank.cross_encoder import TextCrossEncoder

                    self._reranker = TextCrossEncoder(
                        model_name=self.rerank_model,
                        cache_dir=self.cache_dir,
                        threads=self.threads,
                        local_files_only=True,
                    )
                except Exception as exc:
                    # Rerank 挂了不影响语义召回：只用向量分继续。
                    LOG.warning("ModelRuntime rerank 加载失败（降级为纯向量）: %s", exc)
                    self._reranker = None
            return self.available

    def embed_texts(self, texts: Sequence[str]) -> list[list[float]]:
        """Embed texts and return L2-normalized float32 vectors (dim==self.dim)."""
        if self._embedder is None:
            raise RuntimeError("embedding model not available")
        cleaned = [str(t) for t in texts]
        if not cleaned:
            return []
        with self._lock:
            raw = list(self._embedder.embed(cleaned))
        import numpy as np

        out: list[list[float]] = []
        for vec in raw:
            arr = np.asarray(vec, dtype="float32")
            norm = float(np.linalg.norm(arr))
            if norm > 0:
                arr = arr / norm
            if int(arr.shape[-1]) != self.dim:
                raise ValueError(f"embedding dim {arr.shape[-1]} != {self.dim}")
            out.append(arr.tolist())
        return out

    def rerank(self, query: str, documents: Sequence[str]) -> list[float]:
        """Cross-encoder relevance in [0, 1] (fastembed returns raw logits)."""
        if self._reranker is None:
            raise RuntimeError("rerank model not available")
        docs = [str(d) for d in documents]
        if not docs:
            return []
        with self._lock:
            raw = list(self._reranker.rerank(query, docs))
        # fastembed 的 cross-encoder 返回原始 logit（bge-reranker-base 实测 ±7），
        # 不是概率：用 sigmoid 压到 [0,1] 才能与 RERANK_MIN_SCORE 比较。
        return [1.0 / (1.0 + math.exp(-float(x))) for x in raw]


_ACTIVE_RUNTIME: LocalModelRuntime | None = None


def set_active_runtime(runtime: LocalModelRuntime | None) -> None:
    """进程内当前 app 的 runtime（lifespan 设置；analyze_batch 收尾复用同一份）。"""
    global _ACTIVE_RUNTIME
    _ACTIVE_RUNTIME = runtime


def get_active_runtime() -> LocalModelRuntime | None:
    return _ACTIVE_RUNTIME


def build_model_runtime(settings: Any) -> LocalModelRuntime | None:
    """按配置构造 runtime；EMBEDDING_BACKEND=none 时返回 None（强制 keyword）。"""
    if settings.embedding_backend == "none":
        return None
    return LocalModelRuntime(
        embed_model=settings.local_embed_model,
        rerank_model=settings.local_rerank_model,
        cache_dir=settings.local_model_cache,
        threads=settings.local_model_threads,
        dim=settings.embedding_dim,
        rerank_enabled=settings.rerank_enabled,
    )
