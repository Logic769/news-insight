"""Regression tests for CodeRabbit PR#24 benchmark findings (obs task-4)."""

from __future__ import annotations

import importlib.util
import sys
import types
from pathlib import Path

import pytest

from app import db

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def _load_bench():
    spec = importlib.util.spec_from_file_location("fr_search_bench_obs_test", ROOT / "tools" / "fr_search_bench.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


bench = _load_bench()


def _make_db(tmp_path: Path):
    db_path = tmp_path / "insight.db"
    meta = bench._generate_dataset(db_path, rows=2, seed=7)
    return db_path, meta


class _BoomRerank(bench.SyntheticRuntime):
    def rerank(self, query, documents):
        raise RuntimeError("rerank boom")


class _FailOnCallRerank(bench.SyntheticRuntime):
    def __init__(self, query_vector, fail_on_call: int):
        super().__init__(query_vector)
        self.calls = 0
        self.fail_on_call = fail_on_call

    def rerank(self, query, documents):
        self.calls += 1
        if self.calls == self.fail_on_call:
            raise RuntimeError("rerank boom")
        return super().rerank(query, documents)


def test_stage_probe_surfaces_and_rejects_degraded_rerank(tmp_path):
    """CR 5115274506: stage probe must not drop the rerank failure reason."""
    db_path, meta = _make_db(tmp_path)
    tags, category_order = bench._load_context()
    conn = db.connect(db_path)
    try:
        timings, ids, status = bench._stage_probe(
            conn, runtime=_BoomRerank(meta["query_vector"]),
            query_text="补贴政策", keyword_query="补贴",
            tags=tags, category_order=category_order,
            candidate_k=3, rerank_k=3, rerank_timeout_seconds=2.0,
        )
    finally:
        conn.close()
    assert ids, "probe should still return fallback ids"
    assert "rerank" in timings
    assert status["rerank_expected"] is True
    assert status["rerank_applied"] is False
    assert status["degraded"] is True
    assert status["rerank_fallback_reason"] in ("rerank_error", "rerank_timeout")
    with pytest.raises(RuntimeError, match="rerank degraded"):
        bench._require_stage_probe_ok(status, label="legacy_k3/cold sample 1")
    # Healthy synthetic rerank is accepted.
    conn = db.connect(db_path)
    try:
        _t, _i, ok_status = bench._stage_probe(
            conn, runtime=bench.SyntheticRuntime(meta["query_vector"]),
            query_text="补贴政策", keyword_query="补贴",
            tags=tags, category_order=category_order,
            candidate_k=3, rerank_k=3, rerank_timeout_seconds=2.0,
        )
    finally:
        conn.close()
    assert ok_status["rerank_applied"] is True
    assert ok_status["degraded"] is False
    bench._require_stage_probe_ok(ok_status, label="legacy_k3/cold sample 1")


def test_measure_e2e_prewarms_warm_mode_before_timing(tmp_path, monkeypatch):
    """CR 5115274509: warm mode must run an untimed warmup after clearing
    caches so the first timed warm sample does not include query embedding."""
    db_path, meta = _make_db(tmp_path)
    tags, category_order = bench._load_context()
    clock = [1000.0]
    embed_cost_s = 0.05

    def fake_perf_counter():
        return clock[0]

    class ClockRuntime(bench.SyntheticRuntime):
        def embed_texts(self, texts):
            clock[0] += embed_cost_s
            return super().embed_texts(texts)

    monkeypatch.setattr(bench, "time", types.SimpleNamespace(perf_counter=fake_perf_counter))
    result = bench._measure_e2e(
        db_path=db_path, runtime=ClockRuntime(meta["query_vector"]),
        tags=tags, category_order=category_order, iterations=2,
    )
    cold = result["semantic_rerank_on"]["cold"]
    warm = result["semantic_rerank_on"]["warm"]
    assert cold["count"] == 2 and warm["count"] == 2
    # Cold samples pay query embedding; warm timed samples must not.
    assert cold["min"] >= embed_cost_s * 1000.0 * 0.9
    assert warm["max"] < embed_cost_s * 1000.0 * 0.5
    assert result["checks"]["non_empty"] is True


@pytest.mark.parametrize(
    ("fail_on_call", "iterations", "expected_fragment"),
    [
        (1, 2, "cold sample 1"),
        (4, 2, "warm sample 1"),
    ],
)
def test_measure_e2e_rejects_degraded_samples_in_all_modes(
    tmp_path, fail_on_call, iterations, expected_fragment
):
    """CR 5115274506: every timed sample (cold or warm) must check rerank status."""
    db_path, meta = _make_db(tmp_path)
    tags, category_order = bench._load_context()
    runtime = _FailOnCallRerank(meta["query_vector"], fail_on_call)
    with pytest.raises(RuntimeError) as exc_info:
        bench._measure_e2e(
            db_path=db_path, runtime=runtime, tags=tags,
            category_order=category_order, iterations=iterations,
        )
    message = str(exc_info.value)
    assert expected_fragment in message
    assert "rerank_error" in message
