"""WP4 Search/API hot-path tests: decoupled k, rerank budget, cache, coverage.

All runtimes are deterministic fakes; no real model or network call is made.
"""

from __future__ import annotations

import math
import threading
import time

import numpy as np
import pytest

from app import db, query_cache, search_config, search_semantic
from app.search_semantic import SemanticSearchUnavailable
from app.search_semantic import search_semantic as run_semantic
from app.settings import load_settings

MODEL = "fr-wp4-embed"
SEARCH_ENV = (
    "SEARCH_CANDIDATE_K",
    "SEARCH_RERANK_K",
    "RERANK_TIMEOUT_SECONDS",
    "RERANK_ENABLED",
    "RERANK_MAX_PER_CATEGORY",
    "SEARCH_MODE",
    "EMBEDDING_BACKEND",
    "QUERY_EMBED_CACHE",
    "QUERY_EMBED_CACHE_ENABLED",
    "LOCAL_EMBED_MODEL",
    "DATA_DIR",
    "NEWS_SOURCE_MODE",
    "LLM_API_KEY",
    "INSIGHT_API_KEY",
)


@pytest.fixture()
def env(tmp_path, monkeypatch):
    for name in SEARCH_ENV:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("EMBEDDING_BACKEND", "none")
    settings = load_settings()
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        yield settings, conn
    finally:
        conn.close()


class FakeRuntime:
    def __init__(self, *, query_vector=(1.0, 0.0), rerank_scores=None, available=True):
        self.available = available
        self.rerank_available = rerank_scores is not None
        self.query_vector = list(query_vector)
        self._rerank_scores = list(rerank_scores) if rerank_scores is not None else None
        self.rerank_docs: list[list[str]] = []

    def embed_texts(self, texts):
        return [list(self.query_vector) for _ in texts]

    def rerank(self, query, docs):
        self.rerank_docs.append(list(docs))
        if self._rerank_scores is None:
            raise RuntimeError("no rerank")
        return list(self._rerank_scores[: len(docs)])


class ControlledRuntime(FakeRuntime):
    """Blocks rerank until an Event is set (simulates slow inference / lock wait)."""

    def __init__(self, *, scores=None, started: threading.Event | None = None, release: threading.Event | None = None):
        super().__init__(rerank_scores=scores or [0.99, 0.98, 0.97, 0.96, 0.95, 0.94])
        self.started = started or threading.Event()
        self.release = release or threading.Event()
        self.calls = 0

    def rerank(self, query, docs):
        self.calls += 1
        self.started.set()
        self.release.wait(5.0)
        return list(self._rerank_scores[: len(docs)])


class LockingRuntime(FakeRuntime):
    def __init__(self):
        super().__init__(rerank_scores=[0.9] * 10)
        self.lock = threading.Lock()
        self.calls = 0

    def rerank(self, query, docs):
        self.calls += 1
        with self.lock:
            return [0.9 for _ in docs]


def _unit(cos: float) -> tuple[float, float]:
    return (cos, math.sqrt(max(0.0, 1.0 - cos * cos)))


def _add(conn, aid: str, *, vector=(1.0, 0.0), title: str | None = None, body: str = "补贴政策正文", category: str = "funding_subsidy", embed: bool = True) -> None:
    title = title or f"标题{aid}"
    db.save_analysis(
        conn,
        article_id=aid,
        source="svc",
        url=f"https://example.com/{aid}",
        title=title,
        published_at="2026-03-01 09:00:00",
        published_at_utc="2026-03-01 09:00:00",
        content_length=len(body),
        tag_engine="rules",
        extract_engine="rules",
        tags=[],
        extractions=[],
        category=category,
        category_confidence=0.9,
        category_engine="rules",
        body=body,
    )
    if embed:
        vec = np.asarray(vector, dtype="<f4")
        db.save_embedding(
            conn,
            article_id=aid,
            model=MODEL,
            dim=int(vec.shape[0]),
            vector=vec.tobytes(),
            text_hash=db.embedding_text_hash(db.article_embed_text(title, body, max_chars=500)),
        )


def _run(conn, runtime, **kw):
    params = dict(
        raw_query="补贴",
        tags=[],
        runtime=runtime,
        embedding_model=MODEL,
        rerank_enabled=False,
        rerank_min_score=0.2,
        query_cache_enabled=False,
    )
    params.update(kw)
    return run_semantic(conn, **params)


def _ids(out):
    return [i["article_id"] for g in out["groups"] for i in g["items"]]


# ---- settings / resolve validation ----


def test_search_budget_settings_defaults_and_validation(monkeypatch):
    for name in SEARCH_ENV:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("DATA_DIR", "/tmp/fr-wp4-settings")
    defaults = load_settings()
    assert defaults.search_candidate_k == 0
    assert defaults.search_rerank_k == 0
    assert defaults.rerank_timeout_seconds == search_config.DEFAULT_RERANK_TIMEOUT_SECONDS
    assert defaults.rerank_enabled is True

    monkeypatch.setenv("SEARCH_CANDIDATE_K", "50")
    monkeypatch.setenv("SEARCH_RERANK_K", "5")
    monkeypatch.setenv("RERANK_TIMEOUT_SECONDS", "1.5")
    configured = load_settings()
    assert configured.search_candidate_k == 50
    assert configured.search_rerank_k == 5
    assert configured.rerank_timeout_seconds == 1.5

    for raw in ("-3", "0", "9999", "abc"):
        monkeypatch.setenv("SEARCH_CANDIDATE_K", raw)
        monkeypatch.setenv("SEARCH_RERANK_K", raw)
        bad = load_settings()
        assert bad.search_candidate_k == 0, raw
        assert bad.search_rerank_k == 0, raw
    for raw in ("-1", "0", "100", "abc", "nan"):
        monkeypatch.setenv("RERANK_TIMEOUT_SECONDS", raw)
        bad = load_settings()
        assert bad.rerank_timeout_seconds == search_config.DEFAULT_RERANK_TIMEOUT_SECONDS, raw


def test_query_embed_cache_alias_precedence(monkeypatch):
    for name in SEARCH_ENV:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("DATA_DIR", "/tmp/fr-wp4-alias")
    assert load_settings().query_embed_cache_enabled is True
    monkeypatch.setenv("QUERY_EMBED_CACHE", "0")
    assert load_settings().query_embed_cache_enabled is False
    monkeypatch.setenv("QUERY_EMBED_CACHE_ENABLED", "1")
    assert load_settings().query_embed_cache_enabled is True
    monkeypatch.setenv("QUERY_EMBED_CACHE_ENABLED", "0")
    monkeypatch.setenv("QUERY_EMBED_CACHE", "1")
    assert load_settings().query_embed_cache_enabled is False


def test_resolve_top_k_legacy_and_explicit_combinations():
    resolve = search_config.resolve_top_k
    assert resolve(per_category=20, rerank_max_per_category=3) == (3, 3)
    assert resolve(per_category=1, rerank_max_per_category=5) == (1, 1)
    assert resolve(per_category=20, rerank_max_per_category=0) == (0, 0)
    assert resolve(per_category=20, rerank_max_per_category=3, candidate_k=5, rerank_k=2) == (5, 2)
    assert resolve(per_category=20, rerank_max_per_category=3, candidate_k=5, rerank_k=10) == (5, 5)
    # P1-1 guardrail: rerank_k unset must keep the legacy rerank limit even when candidate_k is wide.
    assert resolve(per_category=20, rerank_max_per_category=3, candidate_k=500, rerank_k=0) == (500, 3)
    assert resolve(per_category=20, rerank_max_per_category=3, candidate_k=5, rerank_k=0) == (5, 3)
    assert resolve(per_category=20, rerank_max_per_category=3, candidate_k=0, rerank_k=5) == (3, 3)
    assert resolve(per_category=20, rerank_max_per_category=3, candidate_k=500, rerank_k=2) == (500, 2)
    # negative / zero / oversized values fall back safely to legacy (never empty by config)
    assert resolve(per_category=20, rerank_max_per_category=3, candidate_k=-1, rerank_k=-2) == (3, 3)
    assert resolve(per_category=20, rerank_max_per_category=3, candidate_k=99999, rerank_k=99999) == (3, 3)
    assert parse_timeout(-1) == search_config.DEFAULT_RERANK_TIMEOUT_SECONDS


def parse_timeout(value):
    return search_config.normalize_rerank_timeout(value)


# ---- candidate_k / rerank_k decoupling ----


def test_candidate_k_and_rerank_k_are_independent(env):
    _, conn = env
    for i, cos in enumerate((0.99, 0.92, 0.85, 0.78, 0.71, 0.64)):
        _add(conn, f"a{i}", vector=_unit(cos))

    legacy = _run(conn, FakeRuntime(), per_category=20, rerank_max_per_category=2)
    assert _ids(legacy) == ["a0", "a1"]
    assert legacy["semantic"]["candidate_k"] == 2
    assert legacy["semantic"]["rerank_k"] == 2
    assert legacy["truncated"] is True

    rt = FakeRuntime(rerank_scores=[0.1, 0.95])
    reranked = _run(
        conn, rt, per_category=20, rerank_enabled=True,
        candidate_k=6, rerank_k=2, rerank_max_per_category=2,
    )
    assert rt.rerank_docs and len(rt.rerank_docs[0]) == 2
    assert reranked["semantic"]["candidate_k"] == 6
    assert reranked["semantic"]["rerank_k"] == 2
    assert reranked["semantic"]["rerank_candidates"] == 2
    assert reranked["semantic"]["rerank_applied"] is True
    assert reranked["semantic"]["reranked"] is True
    assert reranked["semantic"]["rerank_fallback_reason"] == ""
    assert _ids(reranked) == ["a1"]
    assert reranked["truncated"] is True  # 6 cosine candidates > effective cap 2
    assert reranked["semantic_candidates_truncated"] is True

    # Rerank bypass: full candidate pool survives in stable cosine order.
    off = _run(
        conn, FakeRuntime(rerank_scores=[0.1] * 6), per_category=20,
        rerank_enabled=False, candidate_k=6, rerank_k=2, rerank_max_per_category=2,
    )
    assert _ids(off) == ["a0", "a1", "a2", "a3", "a4", "a5"]
    assert off["semantic"]["rerank_applied"] is False
    assert off["semantic"]["rerank_fallback_reason"] == "rerank_disabled"
    assert off["semantic"]["rerank_candidates"] == 0
    assert off["truncated"] is False


def test_rerank_k_above_candidate_k_is_clamped_and_shortage_is_safe(env):
    _, conn = env
    _add(conn, "s0", vector=_unit(0.99))
    _add(conn, "s1", vector=_unit(0.90))
    rt = FakeRuntime(rerank_scores=[0.4, 0.8])
    out = _run(
        conn, rt, per_category=7, rerank_enabled=True,
        candidate_k=5, rerank_k=10,
    )
    assert out["semantic"]["candidate_k"] == 5
    assert out["semantic"]["rerank_k"] == 5
    assert out["semantic"]["rerank_candidates"] == 2  # shortage: only 2 candidates exist
    assert len(rt.rerank_docs[0]) == 2
    assert out["truncated"] is False
    assert sorted(_ids(out)) == ["s0", "s1"]


def test_per_category_still_caps_displayed_items_with_larger_candidate_pool(env):
    _, conn = env
    for i in range(5):
        _add(conn, f"p{i}", vector=_unit(0.99 - i * 0.05))
    out = _run(conn, FakeRuntime(), per_category=1, candidate_k=5, rerank_enabled=False)
    assert out["total"] == 5
    assert out["count"] == 1
    assert [i["article_id"] for g in out["groups"] for i in g["items"]] == ["p0"]


# ---- rerank budget / timeout / fallback ----


def test_rerank_timeout_returns_pre_rerank_order_non_empty(env):
    _, conn = env
    for i, cos in enumerate((0.95, 0.85, 0.75)):
        _add(conn, f"t{i}", vector=_unit(cos))
    release = threading.Event()
    rt = ControlledRuntime(release=release)
    try:
        start = time.perf_counter()
        out = _run(
            conn, rt, per_category=20, rerank_enabled=True,
            candidate_k=3, rerank_k=3, rerank_timeout_seconds=0.05,
        )
        elapsed = time.perf_counter() - start
        assert elapsed < 0.5
        assert rt.started.is_set() and rt.calls == 1
        assert _ids(out) == ["t0", "t1", "t2"]
        assert out["semantic"]["reranked"] is False
        assert out["semantic"]["rerank_applied"] is False
        assert out["semantic"]["rerank_fallback_reason"] == "rerank_timeout"
        assert out["semantic"]["rerank_candidates"] == 3
        assert out["semantic"]["rerank_timeout_seconds"] == 0.05
        assert out["total"] == 3
        assert all(i["relevance"]["rerank_score"] is None for g in out["groups"] for i in g["items"])
        # Stale in-flight result must not leak into the next request after it finishes.
        release.set()
        rt.release = threading.Event()
        rt.release.set()
        rt._rerank_scores = [0.9, 0.8, 0.7]
        next_out = _run(
            conn, rt, per_category=20, rerank_enabled=True,
            candidate_k=3, rerank_k=3, rerank_timeout_seconds=1.0,
        )
        assert next_out["semantic"]["rerank_applied"] is True
        assert next_out["semantic"]["rerank_fallback_reason"] == ""
    finally:
        release.set()


def test_rerank_timeout_fallback_does_not_return_empty_below_threshold(env):
    _, conn = env
    _add(conn, "low", vector=_unit(0.1))  # cosine 0.1 < rerank_min_score 0.2
    release = threading.Event()
    rt = ControlledRuntime(release=release)
    try:
        out = _run(
            conn, rt, per_category=20, rerank_enabled=True,
            candidate_k=1, rerank_k=1, rerank_timeout_seconds=0.05,
        )
        assert _ids(out) == ["low"]
        item = out["groups"][0]["items"][0]
        assert item["relevance"]["semantic_score"] == pytest.approx(0.1, abs=1e-4)
        assert item["relevance"]["rerank_score"] is None
        assert out["semantic"]["rerank_fallback_reason"] == "rerank_timeout"
        # Rerank disabled keeps the legacy threshold behavior (may be empty).
        disabled = _run(conn, FakeRuntime(), per_category=20, rerank_enabled=False)
        assert disabled["groups"] == []
    finally:
        release.set()


def test_rerank_disabled_bypasses_slow_runtime(env):
    _, conn = env
    _add(conn, "a1", vector=_unit(0.9))
    release = threading.Event()
    rt = ControlledRuntime(release=release)
    try:
        start = time.perf_counter()
        out = _run(
            conn, rt, per_category=20, rerank_enabled=False,
            rerank_timeout_seconds=2.0,
        )
        assert time.perf_counter() - start < 0.3
        assert rt.calls == 0 and not rt.started.is_set()
        assert out["semantic"]["reranked"] is False
        assert out["semantic"]["rerank_applied"] is False
        assert out["semantic"]["rerank_fallback_reason"] == "rerank_disabled"
        assert _ids(out) == ["a1"]
    finally:
        release.set()


def test_rerank_lock_wait_budget_and_recovery(env):
    _, conn = env
    _add(conn, "a1", vector=_unit(0.9))
    _add(conn, "a2", vector=_unit(0.8))
    rt = LockingRuntime()
    assert rt.lock.acquire(timeout=0.1)
    try:
        start = time.perf_counter()
        out = _run(
            conn, rt, per_category=20, rerank_enabled=True,
            candidate_k=2, rerank_k=2, rerank_timeout_seconds=0.05,
        )
        assert time.perf_counter() - start < 0.5
        assert out["semantic"]["rerank_fallback_reason"] == "rerank_timeout"
        assert _ids(out) == ["a1", "a2"]
        assert out["semantic"]["rerank_applied"] is False
    finally:
        rt.lock.release()
    # Let the timed-out worker finish, then verify subsequent calls are not blocked.
    deadline = time.monotonic() + 1.0
    recovered = None
    while time.monotonic() < deadline:
        recovered = _run(
            conn, rt, per_category=20, rerank_enabled=True,
            candidate_k=2, rerank_k=2, rerank_timeout_seconds=0.5,
        )
        if recovered["semantic"]["rerank_applied"]:
            break
        time.sleep(0.02)
    assert recovered is not None and recovered["semantic"]["rerank_applied"] is True


def test_repeated_timeouts_do_not_spawn_unbounded_threads(env):
    _, conn = env
    _add(conn, "a1", vector=_unit(0.9))
    release = threading.Event()
    rt = ControlledRuntime(release=release)
    before = sum(1 for t in threading.enumerate() if t.name == "news-insight-rerank")
    try:
        for _ in range(6):
            out = _run(
                conn, rt, per_category=20, rerank_enabled=True,
                candidate_k=1, rerank_k=1, rerank_timeout_seconds=0.03,
            )
            assert _ids(out) == ["a1"]
            assert out["semantic"]["rerank_fallback_reason"] in ("rerank_timeout", "rerank_busy")
        during = sum(1 for t in threading.enumerate() if t.name == "news-insight-rerank")
        assert during - before <= 1
        assert rt.calls == 1  # busy worker is reused/not stacked
    finally:
        release.set()
    deadline = time.monotonic() + 1.0
    while time.monotonic() < deadline:
        if sum(1 for t in threading.enumerate() if t.name == "news-insight-rerank") <= before:
            break
        time.sleep(0.02)


def test_rerank_error_and_score_mismatch_reasons(env):
    _, conn = env
    _add(conn, "a1", vector=_unit(0.9))
    class WrongCountRuntime(FakeRuntime):
        def rerank(self, query, docs):
            return [0.5, 0.6]

    mismatch = _run(
        conn, WrongCountRuntime(rerank_scores=[0.5]), per_category=20,
        rerank_enabled=True, candidate_k=2, rerank_k=2,
    )
    assert mismatch["semantic"]["rerank_applied"] is False
    assert mismatch["semantic"]["rerank_fallback_reason"] == "rerank_score_mismatch"
    assert _ids(mismatch) == ["a1"]

    class BoomRuntime(FakeRuntime):
        def rerank(self, query, docs):
            raise RuntimeError("boom")

    boom = _run(
        conn, BoomRuntime(rerank_scores=[0.9]), per_category=20,
        rerank_enabled=True, candidate_k=1, rerank_k=1,
    )
    assert boom["semantic"]["rerank_fallback_reason"] == "rerank_error"
    assert _ids(boom) == ["a1"]

    unavailable = _run(
        conn, FakeRuntime(rerank_scores=None), per_category=20,
        rerank_enabled=True, candidate_k=1, rerank_k=1,
    )
    assert unavailable["semantic"]["rerank_fallback_reason"] == "rerank_unavailable"
    assert _ids(unavailable) == ["a1"]
    # Hybrid contract unchanged: rerank required, unavailable -> keyword fallback.
    with pytest.raises(SemanticSearchUnavailable):
        _run(conn, FakeRuntime(rerank_scores=None), raw_query="第848号", hybrid=True, rerank_enabled=True)


def test_negative_timeout_and_k_args_fall_back_safely(env):
    _, conn = env
    _add(conn, "a1", vector=_unit(0.9))
    out = _run(
        conn, FakeRuntime(rerank_scores=[0.9]), per_category=20,
        rerank_enabled=True, candidate_k=-5, rerank_k=-2,
        rerank_timeout_seconds=-1,
    )
    assert out["semantic"]["candidate_k"] == 3
    assert out["semantic"]["rerank_k"] == 3
    assert out["semantic"]["rerank_timeout_seconds"] == search_config.DEFAULT_RERANK_TIMEOUT_SECONDS
    assert _ids(out) == ["a1"]


# ---- query embedding cache single-flight / alias / coverage / complement ----


def test_query_embedding_cache_single_flight_one_provider_call():
    barrier = threading.Barrier(8)
    results: list[list[float] | None] = [None] * 8
    errors: list[BaseException] = []

    class SlowEmbedRuntime:
        available = True
        rerank_available = False
        embed_model = "fr-embed"

        def __init__(self):
            self.calls = 0

        def embed_texts(self, texts):
            self.calls += 1
            time.sleep(0.15)
            return [[0.6, 0.8] for _ in texts]

    rt = SlowEmbedRuntime()

    def worker(index: int) -> None:
        try:
            barrier.wait(timeout=2.0)
            results[index] = query_cache.embed_query_vector(
                rt,
                embedding_model="fr-embed",
                raw_query="并发查询",
                cache_enabled=True,
                namespace="news",
            )
        except BaseException as exc:  # pragma: no cover - failure path assertion
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5.0)
    assert not errors
    assert all(r == [0.6, 0.8] for r in results)
    assert rt.calls == 1
    stats = query_cache.get_query_cache(rt).stats()
    assert stats["computes"] == 1
    assert stats["coalesced"] >= 1


def test_missing_embedding_keyword_complement_and_coverage_fields(env):
    settings, conn = env
    _add(conn, "embedded", vector=_unit(0.95), title="补贴政策", body="补贴正文")
    _add(conn, "missing", embed=False, title="补贴通知", body="补贴申报内容")
    out = _run(
        conn, FakeRuntime(), per_category=20, rerank_enabled=False,
        keyword_top=5, candidate_k=5,
    )
    ids = _ids(out)
    assert "embedded" in ids and "missing" in ids
    by_id = {i["article_id"]: i for g in out["groups"] for i in g["items"]}
    assert by_id["embedded"]["retrieval"] == "semantic"
    assert by_id["missing"]["retrieval"] == "keyword_complement"
    cov = out["embedding_coverage"]
    assert cov["model"] == MODEL
    assert cov["total"] == 2 and cov["covered"] == 1 and cov["missing"] == 1
    assert cov["coverage"] == pytest.approx(0.5)
    assert {"index_state", "retryable", "runtime_available"} <= set(cov)
    sem = out["semantic"]
    assert sem["keyword_complement_candidates"] == 1
    assert sem["keyword_complement_truncated"] is False
    assert sem["candidates"] == 2
    assert sem["rerank_applied"] is False and sem["rerank_fallback_reason"] == "rerank_disabled"
    assert out["semantic_status"] == "ok"
    assert out["fallback_reason"] == "" and out["fallback_message"] == ""
    assert out["truncated"] is False and out["semantic_candidates_truncated"] is False


def test_api_search_wires_budget_settings_and_reports_timeout_fallback(env, monkeypatch):
    _settings, conn = env
    _add(conn, "api1", vector=_unit(0.95), title="补贴政策", body="补贴正文")
    monkeypatch.setenv("INSIGHT_API_KEY", "secret")
    monkeypatch.setenv("LOCAL_EMBED_MODEL", MODEL)
    monkeypatch.setenv("SEARCH_CANDIDATE_K", "5")
    monkeypatch.setenv("SEARCH_RERANK_K", "2")
    monkeypatch.setenv("RERANK_TIMEOUT_SECONDS", "0.05")
    from fastapi.testclient import TestClient

    from app.main import create_app

    app = create_app(load_settings())
    release = threading.Event()
    app.state.model_runtime = ControlledRuntime(release=release)
    try:
        with TestClient(app) as client:
            start = time.perf_counter()
            resp = client.get(
                "/v1/search",
                params={"q": "补贴", "mode": "semantic"},
                headers={"X-API-Key": "secret"},
            )
            assert time.perf_counter() - start < 1.0
            assert resp.status_code == 200
            data = resp.json()["data"]
            assert data["mode"] == "semantic"
            assert data["semantic_status"] == "ok"
            items = [i for g in data["groups"] for i in g["items"]]
            assert items and items[0]["article_id"] == "api1"
            sem = data["semantic"]
            assert sem["reranked"] is False
            assert sem["rerank_applied"] is False
            assert sem["rerank_fallback_reason"] == "rerank_timeout"
            assert sem["candidate_k"] == 5
            assert sem["rerank_k"] == 2
            assert sem["rerank_timeout_seconds"] == 0.05
            assert data["embedding_coverage"]["covered"] == 1
            assert data["embedding_coverage"]["runtime_available"] is True
    finally:
        release.set()
def test_empty_query_uses_dedicated_rerank_reason(env):
    _, conn = env
    _add(conn, "e1", vector=_unit(0.9))
    out = _run(conn, FakeRuntime(rerank_scores=[0.9]), raw_query="   ")
    assert out["groups"] == [] and out["total"] == 0
    assert out["semantic"]["rerank_applied"] is False
    assert out["semantic"]["rerank_fallback_reason"] == "empty_query"


def test_bounded_runner_concurrent_calls_keep_private_results():
    runner = search_semantic._BoundedRerankRunner()
    barrier = threading.Barrier(2)
    results: list[tuple[str, object]] = []
    errors: list[BaseException] = []

    def slow_rerank(query, docs):
        time.sleep(0.005)
        return [0.9 for _ in docs]

    def worker():
        try:
            barrier.wait(timeout=2.0)
            for _ in range(15):
                results.append(runner.run(slow_rerank, "q", ["d"], 1.0))
        except BaseException as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=worker), threading.Thread(target=worker)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=5.0)
    assert not errors
    assert len(results) == 30
    assert all(status == "ok" and payload == [0.9] for status, payload in results)


def test_worker_start_failure_resets_busy_and_falls_back(env, monkeypatch):
    _, conn = env
    _add(conn, "s1", vector=_unit(0.9))

    class BoomThread:
        def __init__(self, *args, **kwargs):
            pass

        def start(self):
            raise RuntimeError("cannot start thread")

    monkeypatch.setattr(search_semantic.threading, "Thread", BoomThread)
    boom = _run(
        conn, FakeRuntime(rerank_scores=[0.9]), per_category=20,
        rerank_enabled=True, candidate_k=1, rerank_k=1,
    )
    assert boom["semantic"]["rerank_applied"] is False
    assert boom["semantic"]["rerank_fallback_reason"] == "rerank_error"
    assert _ids(boom) == ["s1"]
    monkeypatch.undo()
    recovered = _run(
        conn, FakeRuntime(rerank_scores=[0.9]), per_category=20,
        rerank_enabled=True, candidate_k=1, rerank_k=1,
    )
    assert recovered["semantic"]["rerank_applied"] is True
    assert _ids(recovered) == ["s1"]
