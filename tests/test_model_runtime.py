"""LocalModelRuntime 单元测试（不加载真模型）。

CI 的 [dev] 不装 fastembed，这里用假 embedder/reranker 验算法部分：L2 归一、
维度校验、rerank logit 的 sigmoid。缺 fastembed / 缺模型缓存 → available=False。
"""

from __future__ import annotations

import sys
from types import SimpleNamespace

import numpy as np
import pytest

from app.model_runtime import LocalModelRuntime, build_model_runtime


class _FakeEmbedder:
    def __init__(self, vectors):
        self.vectors = [np.asarray(v, dtype="float32") for v in vectors]
        self.seen: list[list[str]] = []

    def embed(self, texts):
        self.seen.append(list(texts))
        return iter(self.vectors)


class _FakeReranker:
    def __init__(self, logits):
        self.logits = list(logits)

    def rerank(self, query, docs):
        return iter(self.logits[: len(docs)])


def test_load_is_false_when_cache_missing(tmp_path):
    rt = LocalModelRuntime(embed_model="m", rerank_model="r", cache_dir=str(tmp_path / "missing"))
    assert rt.available is False
    assert rt.load() is False
    assert rt.available is False
    assert "not found" in rt.load_error


def test_load_is_false_without_fastembed(monkeypatch, tmp_path):
    # sys.modules[name] = None 让 import 抛 ImportError（模拟 CI 没装 fastembed）。
    monkeypatch.setitem(sys.modules, "fastembed", None)
    rt = LocalModelRuntime(embed_model="m", rerank_model="r", cache_dir=str(tmp_path))
    assert rt.load() is False
    assert rt.available is False


def test_embed_texts_l2_normalizes():
    rt = LocalModelRuntime(embed_model="m", rerank_model="r", cache_dir="/x", dim=2)
    rt._embedder = _FakeEmbedder([[3.0, 4.0]])
    out = rt.embed_texts(["x"])
    assert out == [pytest.approx([0.6, 0.8])]
    assert rt._embedder.seen == [["x"]]


def test_embed_texts_rejects_wrong_dim():
    rt = LocalModelRuntime(embed_model="m", rerank_model="r", cache_dir="/x", dim=3)
    rt._embedder = _FakeEmbedder([[1.0, 0.0]])
    with pytest.raises(ValueError):
        rt.embed_texts(["x"])


def test_embed_texts_empty_returns_empty():
    rt = LocalModelRuntime(embed_model="m", rerank_model="r", cache_dir="/x", dim=2)
    rt._embedder = _FakeEmbedder([])
    assert rt.embed_texts([]) == []


def test_rerank_applies_sigmoid_to_logits():
    rt = LocalModelRuntime(embed_model="m", rerank_model="r", cache_dir="/x")
    rt._reranker = _FakeReranker([0.0, 4.0, -4.0])
    out = rt.rerank("q", ["a", "b", "c"])
    assert out[0] == pytest.approx(0.5)
    assert out[1] == pytest.approx(1 / (1 + np.exp(-4.0)))
    assert out[2] == pytest.approx(1 / (1 + np.exp(4.0)))
    assert all(0.0 <= x <= 1.0 for x in out)


def test_rerank_raises_when_model_missing():
    rt = LocalModelRuntime(embed_model="m", rerank_model="r", cache_dir="/x")
    with pytest.raises(RuntimeError):
        rt.rerank("q", ["a"])


def test_build_model_runtime_none_for_backend_none():
    s = SimpleNamespace(embedding_backend="none")
    assert build_model_runtime(s) is None


def test_build_model_runtime_local():
    s = SimpleNamespace(
        embedding_backend="local",
        local_embed_model="BAAI/bge-small-zh-v1.5",
        local_rerank_model="BAAI/bge-reranker-base",
        local_model_cache="/app/models",
        local_model_threads=2,
        embedding_dim=512,
        rerank_enabled=True,
    )
    rt = build_model_runtime(s)
    assert isinstance(rt, LocalModelRuntime)
    assert rt.embed_model == "BAAI/bge-small-zh-v1.5"
    assert rt.available is False
