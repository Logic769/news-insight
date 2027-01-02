"""WP7: article embedding reuse signatures and query embedding single-flight cache."""

from __future__ import annotations

import os
import stat
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

from app import (
    analysis_contract,
    backfill_embeddings,
    db,
    query_cache,
    search_semantic,
    stage_cache,
)
from app.settings import load_settings


def _settings(tmp_path: Path, **overrides):
    base = dict(
        data_dir=tmp_path,
        news_source_mode="demo",
        llm_api_key="",
        api_key="",
        require_auth=False,
        admin_password="",
        embedding_dim=2,
        embedding_backend="local",
        local_embed_model="wp7-embed-model",
        embedding_preprocess_version="article-embed-v1",
    )
    base.update(overrides)
    return replace(load_settings(), **base)


class FakeBackfillRuntime:
    def __init__(self, dim=2):
        self.dim = dim
        self.available = True
        self.calls = 0
        self.texts = []

    def load(self):
        return True

    def embed_texts(self, texts):
        self.calls += 1
        self.texts.extend(texts)
        return [[1.0, 0.0][: self.dim] for _ in texts]


def _seed_article(conn, article_id: str, *, title="标题", body="正文内容", content_hash=None, hash_version="news-analysis-input-v1"):
    db.save_analysis(
        conn,
        article_id=article_id,
        source="src",
        url=f"https://example.com/{article_id}",
        title=title,
        published_at="2026-12-01 09:00:00",
        published_at_utc="2026-12-01 01:00:00",
        content_length=len(body),
        tag_engine="rules",
        extract_engine="rules",
        tags=[],
        extractions=[],
        category="other",
        body=body,
        body_html="<p>x</p>",
    )
    if content_hash is None:
        content_hash, hash_version = db.embedding_source_signature(
            content_hash=None, hash_version=None, title=title, body=body
        )
    conn.execute(
        "UPDATE analyzed_articles SET content_hash=?, hash_version=? WHERE article_id=?",
        (content_hash, hash_version, article_id),
    )
    conn.commit()
    return content_hash, hash_version


def test_backfill_embeddings_reuses_signature_and_recomputes_on_change(tmp_path, monkeypatch):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        h1, hv = _seed_article(conn, "e1", title="标题一", body="正文一")
        _seed_article(conn, "e2", title="标题二", body="正文二")
    finally:
        conn.close()
    fake = FakeBackfillRuntime()
    monkeypatch.setattr(backfill_embeddings.model_runtime, "build_model_runtime", lambda s: fake)
    first = backfill_embeddings.backfill_embeddings(settings, limit=10, batch=10)
    assert first == {"embedded": 2, "skipped": 0, "failed": 0, "remaining": 0}
    assert fake.calls == 1
    conn = db.connect(settings.db_path)
    try:
        rows = {r["article_id"]: dict(r) for r in conn.execute("SELECT * FROM article_embeddings")}
        assert set(rows) == {"e1", "e2"}
        assert rows["e1"]["content_hash"] == h1 and rows["e1"]["hash_version"] == hv
        assert rows["e1"]["preprocess_version"] == "article-embed-v1"
        assert rows["e1"]["model"] == "wp7-embed-model"
    finally:
        conn.close()
    # Second run: no missing/stale -> zero embeddings, runtime not called.
    calls_before = fake.calls
    second = backfill_embeddings.backfill_embeddings(settings, limit=10, batch=10)
    assert second["embedded"] == 0 and second["remaining"] == 0
    assert fake.calls == calls_before
    # Change content_hash only (same title/body text): signature mismatch -> recompute.
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "UPDATE analyzed_articles SET content_hash=? WHERE article_id='e1'",
            (analysis_contract.sha256_prefixed("changed-content"),),
        )
        conn.commit()
        missing = db.missing_embedding_ids(
            conn, model=settings.local_embed_model,
            max_chars=500, preprocess_version="article-embed-v1",
        )
        assert "e1" in missing and "e2" not in missing
    finally:
        conn.close()
    changed = backfill_embeddings.backfill_embeddings(settings, limit=10, batch=10)
    assert changed["embedded"] == 1 and changed["remaining"] == 0
    assert fake.calls == calls_before + 1
    # Preprocess version change invalidates all signatures.
    v2 = replace(settings, embedding_preprocess_version="article-embed-v2")
    calls_before = fake.calls
    third = backfill_embeddings.backfill_embeddings(v2, limit=10, batch=10)
    assert third["embedded"] == 2 and third["remaining"] == 0
    assert fake.calls == calls_before + 1
    # Model change also invalidates (new row model differs).
    m2 = replace(settings, local_embed_model="wp7-embed-model-v2")
    calls_before = fake.calls
    fourth = backfill_embeddings.backfill_embeddings(m2, limit=10, batch=10)
    assert fourth["embedded"] == 2
    assert fake.calls == calls_before + 1


def test_stage_embedding_reuses_existing_vector_and_invalidates_on_signature(tmp_path):
    from app.stage_executors import ArticleInput, execute_stage

    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    inp = ArticleInput(
        namespace="news", article_id="a1", content_hash="sha256:" + "a" * 64,
        hash_version="news-analysis-input-v1", source="src", url="https://example.com/a1",
        title="标题", body="正文内容", body_html="<p>正文内容</p>",
        published_at="2026-12-01 09:00:00", published_at_utc="2026-12-01 01:00:00",
        timezone="Asia/Shanghai", content_length=4, source_updated_at=None,
    )
    rt = FakeBackfillRuntime()
    llm = SimpleNamespace(available=False)
    first = execute_stage("embedding", settings=settings, llm=llm, input_row=inp, runtime=rt)
    assert first.engine == "local" and rt.calls == 1 and first.embedding is not None
    assert first.embedding["content_hash"] == inp.content_hash
    assert first.embedding["preprocess_version"] == "article-embed-v1"
    conn = db.connect(settings.db_path)
    try:
        db.save_embedding(
            conn,
            article_id=inp.article_id,
            model=first.embedding["model"],
            dim=first.embedding["dim"],
            vector=first.embedding["vector"],
            text_hash=first.embedding["text_hash"],
            content_hash=first.embedding["content_hash"],
            hash_version=first.embedding["hash_version"],
            preprocess_version=first.embedding["preprocess_version"],
        )
        existing = db.get_embedding(conn, inp.article_id)
    finally:
        conn.close()
    # Matching signature: runtime is not called at all.
    second = execute_stage(
        "embedding", settings=settings, llm=llm, input_row=inp, runtime=rt,
        existing_embedding=existing,
    )
    assert second.engine == "cache" and rt.calls == 1
    assert second.embedding is not None and second.embedding["vector"] == first.embedding["vector"]
    # Preprocess version change invalidates reuse.
    s2 = replace(settings, embedding_preprocess_version="article-embed-v2")
    third = execute_stage(
        "embedding", settings=s2, llm=llm, input_row=inp, runtime=rt,
        existing_embedding=existing,
    )
    assert third.engine == "local" and rt.calls == 2
    # Content hash change invalidates reuse.
    inp2 = replace(inp, content_hash="sha256:" + "b" * 64)
    fourth = execute_stage(
        "embedding", settings=settings, llm=llm, input_row=inp2, runtime=rt,
        existing_embedding=existing,
    )
    assert fourth.engine == "local" and rt.calls == 3


class Clock:
    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now


def test_query_cache_ttl_capacity_model_and_corrupt_fallback():
    clock = Clock()
    cache = query_cache.QueryEmbeddingCache(max_entries=2, ttl_seconds=10.0, clock=clock)
    calls = []

    def compute(text):
        calls.append(text)
        return [1.0, 0.0]

    r1 = cache.get_or_compute(model="m1", query="  补贴  政策 ", compute=compute)
    r2 = cache.get_or_compute(model="m1", query="补贴 政策", compute=compute)
    assert r1 == r2 == [1.0, 0.0]
    assert calls == ["补贴 政策"]
    st = cache.stats()
    assert st["hits"] == 1 and st["misses"] == 1 and st["computes"] == 1
    assert st["hit_rate"] == 0.5
    # Model/preprocess keys are isolated.
    cache.get_or_compute(model="m2", query="补贴 政策", compute=compute)
    assert len(calls) == 2
    cache.get_or_compute(model="m1", query="补贴 政策", preprocess_version="v2", compute=compute)
    assert len(calls) == 3
    # Different query key.
    cache.get_or_compute(model="m1", query="人才", compute=compute)
    assert len(calls) == 4
    # max_entries=2 -> older entries evicted.
    assert cache.stats()["entries"] <= 2 and cache.stats()["evictions"] >= 1
    # TTL expiry recomputes.
    clock.now += 11.0
    cache.get_or_compute(model="m1", query="人才", compute=compute)
    assert len(calls) == 5 and cache.stats()["expired"] >= 1
    # Corrupt cached vector is detected and recomputed.
    key = cache.put(model="m1", query="损坏", vector=[0.5, 0.5], ttl_seconds=100.0)
    assert key is not None
    with cache._cond:
        entry = cache._entries[key]
        cache._entries[key] = query_cache._Entry(
            vector=(float("nan"), 0.0), expires_at=entry.expires_at,
            created_at=entry.created_at,
        )
    out = cache.get_or_compute(model="m1", query="损坏", compute=compute)
    assert out == [1.0, 0.0]
    assert cache.stats()["corrupt"] >= 1
    cache.clear(reset_stats=True)
    assert cache.stats()["entries"] == 0 and cache.stats()["hits"] == 0


def test_query_cache_single_flight_and_failure_retry():
    cache = query_cache.QueryEmbeddingCache(max_entries=8, ttl_seconds=60.0)
    started = threading.Event()
    release = threading.Event()
    count_lock = threading.Lock()
    calls = {"n": 0}

    def slow_compute(text):
        with count_lock:
            calls["n"] += 1
        started.set()
        release.wait(5)
        return [0.25, 0.75]

    with ThreadPoolExecutor(max_workers=8) as pool:
        owner = pool.submit(
            cache.get_or_compute, model="m", query="同一查询", compute=slow_compute
        )
        assert started.wait(5)
        waiters = [
            pool.submit(
                cache.get_or_compute, model="m", query="同一查询", compute=slow_compute
            )
            for _ in range(7)
        ]
        # Give waiters time to coalesce onto the in-flight key.
        time.sleep(0.05)
        release.set()
        results = [owner.result(timeout=5)] + [w.result(timeout=5) for w in waiters]
    assert calls["n"] == 1
    assert all(r == [0.25, 0.75] for r in results)
    st = cache.stats()
    assert st["computes"] == 1 and st["coalesced"] >= 1 and st["entries"] == 1

    # Failure is not cached; next call retries and succeeds.
    attempts = {"n": 0}

    def flaky(text):
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise RuntimeError("provider down")
        return [1.0, 0.0]

    with pytest.raises(RuntimeError):
        cache.get_or_compute(model="m", query="失败重试", compute=flaky)
    assert attempts["n"] == 1
    assert cache.get_or_compute(model="m", query="失败重试", compute=flaky) == [1.0, 0.0]
    assert cache.get_or_compute(model="m", query="失败重试", compute=flaky) == [1.0, 0.0]
    assert attempts["n"] == 2
    assert cache.stats()["compute_failures"] >= 1


class CountingRuntime:
    def __init__(self, query_vector=(1.0, 0.0)):
        self.available = True
        self.rerank_available = False
        self.embed_model = "wp7-embed-model"
        self.query_vector = list(query_vector)
        self.calls = 0

    def embed_texts(self, texts):
        self.calls += 1
        return [list(self.query_vector) for _ in texts]


def test_search_semantic_query_cache_hits_and_preserves_results(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        for aid, vec, body in (
            ("s1", (1.0, 0.0), "补贴政策正文"),
            ("s2", (0.8, 0.6), "补贴申报指南"),
            ("s3", (0.0, 1.0), "无关体育新闻"),
        ):
            db.save_analysis(
                conn, article_id=aid, source="src", url=f"https://example.com/{aid}",
                title=f"标题{aid}", published_at="2026-03-01 09:00:00",
                published_at_utc="2026-03-01 09:00:00", content_length=len(body),
                tag_engine="rules", extract_engine="rules", tags=[], extractions=[],
                category="funding_subsidy", category_confidence=0.9,
                category_engine="rules", body=body,
            )
            arr = np.asarray(vec, dtype="<f4")
            db.save_embedding(
                conn, article_id=aid, model="wp7-embed-model", dim=2,
                vector=arr.tobytes(),
                text_hash=db.embedding_text_hash(db.article_embed_text(f"标题{aid}", body)),
            )
        runtime = CountingRuntime()
        params = dict(
            raw_query="补贴", tags=[], runtime=runtime, embedding_model="wp7-embed-model",
            rerank_enabled=False, rerank_min_score=0.2, category_order=("funding_subsidy", "other"),
        )
        first = search_semantic.search_semantic(conn, **params)
        assert runtime.calls == 1
        second = search_semantic.search_semantic(conn, **params)
        assert runtime.calls == 1, "same runtime/query should hit query cache"
        assert second == first
        # Query order/result groups identical across cache hit.
        assert [g["category"] for g in second["groups"]] == [g["category"] for g in first["groups"]]
        assert [i["article_id"] for i in second["groups"][0]["items"]] == [
            i["article_id"] for i in first["groups"][0]["items"]
        ]
        # Preprocess version change invalidates.
        search_semantic.search_semantic(conn, **params, query_preprocess_version="wp7-query-v2")
        assert runtime.calls == 2
        # Disabled cache always embeds.
        search_semantic.search_semantic(conn, **params, query_cache_enabled=False)
        assert runtime.calls == 3
        # A different runtime has its own cache (no cross-model/version vector leakage).
        rt2 = CountingRuntime()
        p2 = dict(params)
        p2["runtime"] = rt2
        search_semantic.search_semantic(conn, **p2)
        assert rt2.calls == 1
        st = query_cache.get_query_cache(runtime).stats()
        assert st["hits"] >= 1 and st["computes"] >= 2
    finally:
        conn.close()


class TextSensitiveRuntime:
    """Returns a different query vector depending on the exact input text."""

    def __init__(self):
        self.available = True
        self.rerank_available = False
        self.embed_model = "wp7-embed-model"
        self.inputs: list[str] = []

    def embed_texts(self, texts):
        self.inputs.extend(texts)
        query = texts[0]
        if "\u3000" in query:
            return [[0.0, 1.0]]
        return [[1.0, 0.0]]


def test_query_cache_on_off_keep_fullwidth_query_order_consistent(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        for aid, vec, body in (
            ("t1", (1.0, 0.0), "补贴政策正文 空格"),
            ("t2", (0.0, 1.0), "补贴政策正文 全角"),
        ):
            db.save_analysis(
                conn, article_id=aid, source="src", url=f"https://example.com/{aid}",
                title=f"标题{aid}", published_at="2026-03-01 09:00:00",
                published_at_utc="2026-03-01 09:00:00", content_length=len(body),
                tag_engine="rules", extract_engine="rules", tags=[], extractions=[],
                category="funding_subsidy", category_confidence=0.9,
                category_engine="rules", body=body,
            )
            arr = np.asarray(vec, dtype="<f4")
            db.save_embedding(
                conn, article_id=aid, model="wp7-embed-model", dim=2,
                vector=arr.tobytes(),
                text_hash=db.embedding_text_hash(db.article_embed_text(f"标题{aid}", body)),
            )
        query = "补贴\u3000政策"  # full-width space distinguishes raw vs normalized input
        rt_on = TextSensitiveRuntime()
        base = dict(
            raw_query=query, tags=[], runtime=rt_on, embedding_model="wp7-embed-model",
            rerank_enabled=False, rerank_min_score=0.2,
            category_order=("funding_subsidy", "other"),
        )
        on_first = search_semantic.search_semantic(conn, **base)
        on_cached = search_semantic.search_semantic(conn, **base)
        assert rt_on.inputs == [query], rt_on.inputs  # cache key normalized, embedding input raw
        rt_off = TextSensitiveRuntime()
        off_first = search_semantic.search_semantic(
            conn, **{**base, "runtime": rt_off}, query_cache_enabled=False
        )
        assert rt_off.inputs == [query]
        ids_on = [i["article_id"] for g in on_first["groups"] for i in g["items"]]
        ids_off = [i["article_id"] for g in off_first["groups"] for i in g["items"]]
        ids_cached = [i["article_id"] for g in on_cached["groups"] for i in g["items"]]
        assert ids_on == ids_off == ids_cached
        assert ids_on and ids_on[0] == "t2"  # [0,1] query favors t2, matching legacy raw query
    finally:
        conn.close()


def test_query_cache_zero_ttl_disables_caching_never_forever():
    clock = Clock()
    cache = query_cache.QueryEmbeddingCache(max_entries=8, ttl_seconds=0.0, clock=clock)
    calls = []

    def compute(text):
        calls.append(text)
        return [1.0, 0.0]

    assert cache.put(model="m", query="q", vector=[1.0, 0.0]) is None
    assert cache.get_or_compute(model="m", query="q", compute=compute) == [1.0, 0.0]
    clock.now += 1e9
    assert cache.get_or_compute(model="m", query="q", compute=compute) == [1.0, 0.0]
    assert len(calls) == 2
    assert cache.stats()["entries"] == 0


def test_backfill_embedding_token_budget_truncates_and_invalidates(tmp_path, monkeypatch):
    settings = _settings(tmp_path, stage_budget_embedding_tokens=50)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _seed_article(conn, "tok-1", title="标题", body="甲" * 480)
    finally:
        conn.close()
    fake = FakeBackfillRuntime()
    monkeypatch.setattr(backfill_embeddings.model_runtime, "build_model_runtime", lambda s: fake)
    first = backfill_embeddings.backfill_embeddings(settings, limit=10, batch=10)
    assert first["embedded"] == 1 and first["remaining"] == 0
    sent = fake.texts[-1]
    assert sent.endswith("甲" * 100) and "甲" * 101 not in sent
    # Changing only the token budget changes effective chars -> text_hash stale -> recompute.
    settings2 = replace(settings, stage_budget_embedding_tokens=30)
    conn = db.connect(settings.db_path)
    try:
        missing = db.missing_embedding_ids(
            conn, model=settings2.local_embed_model,
            max_chars=backfill_embeddings.input_budget.effective_embed_chars(settings2),
            preprocess_version=settings2.embedding_preprocess_version,
        )
        assert "tok-1" in missing
    finally:
        conn.close()
    second = backfill_embeddings.backfill_embeddings(settings2, limit=10, batch=10)
    assert second["embedded"] == 1
    assert fake.texts[-1].endswith("甲" * 60) and "甲" * 61 not in fake.texts[-1]



def test_query_cache_ttl0_bypasses_existing_unexpired_entries():
    clock = Clock()
    cache = query_cache.QueryEmbeddingCache(max_entries=8, ttl_seconds=60.0, clock=clock)
    assert cache.put(model="m", query="长期缓存", vector=[0.5, 0.5]) is not None
    assert cache.stats()["entries"] == 1
    calls = []

    def compute(text):
        calls.append(text)
        return [1.0, 0.0]

    cache.ttl_seconds = 0.0
    out = cache.get_or_compute(model="m", query="长期缓存", compute=compute)
    assert out == [1.0, 0.0]
    assert len(calls) == 1
    assert cache.stats()["entries"] == 0


def test_whitespace_variant_queries_have_distinct_keys_and_stable_results():
    class SpaceSensitiveRuntime:
        def __init__(self):
            self.available = True
            self.inputs = []

        def embed_texts(self, texts):
            query = texts[0]
            self.inputs.append(query)
            if "  " in query:
                return [[0.0, 1.0]]
            return [[1.0, 0.0]]

    rt = SpaceSensitiveRuntime()
    double = "补贴  政策"
    single = "补贴 政策"
    v_double = query_cache.embed_query_vector(
        rt, embedding_model="wp7-embed-model", raw_query=double
    )
    v_single = query_cache.embed_query_vector(
        rt, embedding_model="wp7-embed-model", raw_query=single
    )
    v_double_again = query_cache.embed_query_vector(
        rt, embedding_model="wp7-embed-model", raw_query=double
    )
    assert rt.inputs == [double, single], rt.inputs
    assert v_double == [0.0, 1.0] and v_double_again == [0.0, 1.0]
    assert v_single == [1.0, 0.0]
    # Fresh runtime in reverse order yields identical per-query vectors (no
    # first-caller locking across normalized-equivalent variants).
    rt2 = SpaceSensitiveRuntime()
    w_single = query_cache.embed_query_vector(
        rt2, embedding_model="wp7-embed-model", raw_query=single
    )
    w_double = query_cache.embed_query_vector(
        rt2, embedding_model="wp7-embed-model", raw_query=double
    )
    assert rt2.inputs == [single, double]
    assert w_single == v_single and w_double == v_double
    assert query_cache.query_embedding_cache_key(
        model="m", query=double, embed_text=double
    ) != query_cache.query_embedding_cache_key(
        model="m", query=single, embed_text=single
    )



def test_shared_query_cache_cross_worker_metrics_ttl_corrupt_and_privacy(tmp_path, monkeypatch):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        rt1 = CountingRuntime()
        monkeypatch.setenv("INSIGHT_WORKER_ID", "worker-a")
        query_cache.clear_all_query_caches(reset_stats=True)
        v1 = query_cache.embed_query_vector(
            rt1,
            embedding_model="wp7-embed-model",
            raw_query="补贴\u3000政策",
            settings=settings,
            shared_conn=conn,
        )
        assert rt1.calls == 1 and v1 == [1.0, 0.0]
        # Second uvicorn worker: fresh process-local cache/runtime; shared SQLite hit.
        query_cache.clear_all_query_caches(reset_stats=True)
        rt2 = CountingRuntime()
        monkeypatch.setenv("INSIGHT_WORKER_ID", "worker-b")
        v2 = query_cache.embed_query_vector(
            rt2,
            embedding_model="wp7-embed-model",
            raw_query="补贴\u3000政策",
            settings=settings,
            shared_conn=conn,
        )
        assert rt2.calls == 0, "cross-worker shared cache should avoid model compute"
        assert v2 == v1
        # Same model + preprocess version + normalized query hash; raw query never stored.
        rows = conn.execute("SELECT * FROM query_embedding_cache").fetchall()
        assert len(rows) == 1
        assert rows[0]["embedding_model"] == "wp7-embed-model"
        assert rows[0]["preprocess_version"] == query_cache.QUERY_EMBED_PREPROCESS_VERSION
        dump = str([dict(r) for r in rows]) + str(
            [dict(r) for r in conn.execute("SELECT * FROM stage_cache_events").fetchall()]
        )
        assert "补贴" not in dump and "政策" not in dump
        st = query_cache.query_cache_stats(conn=conn, hours=24)
        shared = st["shared"]
        assert shared["entries"]["active"] == 1
        assert shared["lookups"] == 2 and shared["hits"] == 1 and shared["misses"] == 1
        assert shared["hit_rate"] == 0.5
        assert shared["worker_count"] == 2
        assert shared["workers"]["worker-a"]["shared_misses"] == 1
        assert shared["workers"]["worker-b"]["shared_hits"] == 1
        assert st["cross_worker"]["hit_rate"] == 0.5
        # Model and preprocess version are part of the shared key -> automatic miss.
        rt3 = CountingRuntime()
        query_cache.embed_query_vector(
            rt3, embedding_model="other-model", raw_query="补贴政策",
            settings=settings, shared_conn=conn,
        )
        assert rt3.calls == 1
        rt4 = CountingRuntime()
        query_cache.embed_query_vector(
            rt4, embedding_model="wp7-embed-model", raw_query="补贴政策",
            preprocess_version="wp7-query-v2", settings=settings, shared_conn=conn,
        )
        assert rt4.calls == 1
        assert conn.execute("SELECT COUNT(*) FROM query_embedding_cache").fetchone()[0] == 3
        # TTL expired -> recompute (never served forever), expired shared row replaced.
        key_row = conn.execute(
            "SELECT cache_key FROM query_embedding_cache WHERE preprocess_version=?",
            (query_cache.QUERY_EMBED_PREPROCESS_VERSION,),
        ).fetchone()
        conn.execute(
            "UPDATE query_embedding_cache SET expires_at='2000-01-01T00:00:00.000Z' WHERE cache_key=?",
            (key_row["cache_key"],),
        )
        conn.commit()
        query_cache.clear_all_query_caches(reset_stats=True)
        rt5 = CountingRuntime()
        query_cache.embed_query_vector(
            rt5, embedding_model="wp7-embed-model", raw_query="补贴\u3000政策",
            settings=settings, shared_conn=conn,
        )
        assert rt5.calls == 1
        # Corrupt vector blob -> detected, recomputed, event recorded.
        conn.execute(
            "UPDATE query_embedding_cache SET vector=? WHERE cache_key=?",
            (b"not-a-float-vector", key_row["cache_key"]),
        )
        conn.commit()
        query_cache.clear_all_query_caches(reset_stats=True)
        rt6 = CountingRuntime()
        assert query_cache.embed_query_vector(
            rt6, embedding_model="wp7-embed-model", raw_query="补贴\u3000政策",
            settings=settings, shared_conn=conn,
        ) == [1.0, 0.0]
        assert rt6.calls == 1
        reasons = {
            str(r["reason"]) for r in conn.execute(
                "SELECT reason FROM stage_cache_events WHERE kind='query_embedding'"
            ).fetchall()
        }
        assert "shared_expired" in reasons and "shared_corrupt" in reasons
        # Bounded shared entries (LRU/TTL cap): max_entries=1 keeps table bounded.
        small = replace(settings, query_embed_cache_max_entries=1)
        query_cache.clear_all_query_caches(reset_stats=True)
        rt7 = CountingRuntime()
        query_cache.embed_query_vector(
            rt7, embedding_model="cap-model", raw_query="容量限制",
            settings=small, shared_conn=conn,
        )
        assert conn.execute("SELECT COUNT(*) FROM query_embedding_cache").fetchone()[0] == 1
        # Shared DB unavailable/read-only: silently falls back to model compute.
        bad = replace(settings, data_dir=tmp_path / "missing-dir" / "nested")
        rt8 = CountingRuntime()
        query_cache.clear_all_query_caches(reset_stats=True)
        assert query_cache.embed_query_vector(
            rt8, embedding_model="wp7-embed-model", raw_query="数据库不可用",
            settings=bad,
        ) == [1.0, 0.0]
        assert rt8.calls == 1
        # Shared disabled -> shared table untouched.
        disabled = replace(settings, query_embed_cache_shared_enabled=False)
        before = conn.execute("SELECT COUNT(*) FROM query_embedding_cache").fetchone()[0]
        query_cache.clear_all_query_caches(reset_stats=True)
        rt9 = CountingRuntime()
        query_cache.embed_query_vector(
            rt9, embedding_model="wp7-embed-model", raw_query="关闭共享缓存",
            settings=disabled, shared_conn=conn,
        )
        assert rt9.calls == 1
        assert conn.execute("SELECT COUNT(*) FROM query_embedding_cache").fetchone()[0] == before
        # Prune removes expired shared query vectors (maintenance cascade).
        conn.execute(
            "UPDATE query_embedding_cache SET expires_at='2000-01-01T00:00:00.000Z'"
        )
        conn.commit()
        pruned = stage_cache.prune_stage_cache(conn, settings=settings, commit=True)
        assert pruned["query_embedding_entries_removed"] >= 1
        assert conn.execute("SELECT COUNT(*) FROM query_embedding_cache").fetchone()[0] == 0
    finally:
        conn.close()
        query_cache.clear_all_query_caches(reset_stats=True)


def test_search_semantic_cross_worker_shared_query_cache(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        for aid, vec, body in (
            ("s1", (1.0, 0.0), "补贴政策正文"),
            ("s2", (0.8, 0.6), "补贴申报指南"),
        ):
            db.save_analysis(
                conn, article_id=aid, source="src", url=f"https://example.com/{aid}",
                title=f"标题{aid}", published_at="2026-03-01 09:00:00",
                published_at_utc="2026-03-01 09:00:00", content_length=len(body),
                tag_engine="rules", extract_engine="rules", tags=[], extractions=[],
                category="funding_subsidy", category_confidence=0.9,
                category_engine="rules", body=body,
            )
            arr = np.asarray(vec, dtype="<f4")
            db.save_embedding(
                conn, article_id=aid, model="wp7-embed-model", dim=2,
                vector=arr.tobytes(),
                text_hash=db.embedding_text_hash(db.article_embed_text(f"标题{aid}", body)),
            )
        params = dict(
            raw_query="补贴", tags=[], embedding_model="wp7-embed-model",
            rerank_enabled=False, rerank_min_score=0.2,
            category_order=("funding_subsidy", "other"),
            settings=settings,
        )
        query_cache.clear_all_query_caches(reset_stats=True)
        rt1 = CountingRuntime()
        first = search_semantic.search_semantic(conn, runtime=rt1, **params)
        assert rt1.calls == 1
        # Simulate another uvicorn worker: no process-local cache, new runtime.
        query_cache.clear_all_query_caches(reset_stats=True)
        rt2 = CountingRuntime()
        second = search_semantic.search_semantic(conn, runtime=rt2, **params)
        assert rt2.calls == 0
        assert [i["article_id"] for g in first["groups"] for i in g["items"]] == [
            i["article_id"] for g in second["groups"] for i in g["items"]
        ]
        st = query_cache.query_cache_stats(conn=conn, hours=24)
        assert st["shared"]["hit_rate"] == 0.5
        assert st["shared"]["worker_count"] == 1
        assert st["shared"]["entries"]["active"] == 1
    finally:
        conn.close()
        query_cache.clear_all_query_caches(reset_stats=True)


class SlowCountingRuntime(CountingRuntime):
    def __init__(self, delay=0.3):
        super().__init__()
        self.delay = delay
        self._lock = threading.Lock()

    def embed_texts(self, texts):
        with self._lock:
            self.calls += 1
        time.sleep(self.delay)
        return [list(self.query_vector) for _ in texts]


def test_shared_query_cache_concurrent_metrics_distinguish_coalesced_and_local_hits(tmp_path, monkeypatch):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        query_cache.clear_all_query_caches(reset_stats=True)
        monkeypatch.setenv("INSIGHT_WORKER_ID", "worker-concurrent")
        rt = SlowCountingRuntime(0.3)
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(
                query_cache.embed_query_vector,
                rt,
                embedding_model="wp7-embed-model",
                raw_query="并发同查",
                settings=settings,
            )
            time.sleep(0.05)
            second = pool.submit(
                query_cache.embed_query_vector,
                rt,
                embedding_model="wp7-embed-model",
                raw_query="并发同查",
                settings=settings,
            )
            assert first.result(timeout=5) == [1.0, 0.0]
            assert second.result(timeout=5) == [1.0, 0.0]
        assert rt.calls == 1
        st = query_cache.query_cache_stats(conn=conn, hours=24)
        shared = st["shared"]
        # Only one shared lookup (miss) happened; the waiter is coalesced, not a hit.
        assert shared["shared_hits"] == 0
        assert shared["shared_misses"] == 1
        assert shared["shared_hit_rate"] == 0.0
        assert shared["computed"] == 1
        assert shared["coalesced"] >= 1
        assert shared["local_hits"] == 0
        assert shared["events"]["by_event"].get("hit", 0) == 0
        assert shared["events"]["by_event"].get("miss", 0) == 1
        assert shared["events"]["by_event"].get("coalesced", 0) >= 1
        # Waiting on a 300ms computation must not be reported as hit latency.
        assert shared["events"]["hit_latency_ms"]["count"] == 0
        assert shared["events"]["hit_latency_ms"]["max"] is None
        assert st["cross_worker"]["shared_hit_rate"] == 0.0
        # Same-process cache hit is reported separately, never as shared/cross-worker hit.
        assert query_cache.embed_query_vector(
            rt, embedding_model="wp7-embed-model", raw_query="并发同查", settings=settings,
        ) == [1.0, 0.0]
        assert rt.calls == 1
        st2 = query_cache.query_cache_stats(conn=conn, hours=24)
        assert st2["shared"]["local_hits"] == 1
        assert st2["shared"]["shared_hits"] == 0
        assert st2["shared"]["shared_hit_rate"] == 0.0
        assert st2["shared"]["events"]["hit_latency_ms"]["count"] == 0
        # A truly fresh worker gets one real shared hit with a short lookup latency.
        query_cache.clear_all_query_caches(reset_stats=True)
        rt2 = CountingRuntime()
        monkeypatch.setenv("INSIGHT_WORKER_ID", "worker-second")
        assert query_cache.embed_query_vector(
            rt2, embedding_model="wp7-embed-model", raw_query="并发同查", settings=settings,
        ) == [1.0, 0.0]
        assert rt2.calls == 0
        st3 = query_cache.query_cache_stats(conn=conn, hours=24)
        assert st3["shared"]["shared_hits"] == 1
        assert st3["shared"]["shared_misses"] == 1
        assert st3["shared"]["shared_hit_rate"] == 0.5
        assert st3["shared"]["events"]["hit_latency_ms"]["count"] == 1
        assert st3["shared"]["events"]["hit_latency_ms"]["max"] < 100
        assert st3["shared"]["worker_count"] == 2
    finally:
        conn.close()
        query_cache.clear_all_query_caches(reset_stats=True)


def test_query_cache_put_invalidate_match_embed_raw_query_key():
    rt = CountingRuntime()
    cache = query_cache.get_query_cache(rt)
    cache.clear(reset_stats=True)
    raw = "补贴  政策"
    key = cache.put(
        model="wp7-embed-model", query=raw, vector=[0.25, 0.75],
        embed_model="wp7-embed-model",
    )
    assert key is not None
    assert query_cache.embed_query_vector(
        rt, embedding_model="wp7-embed-model", raw_query=raw, cache_enabled=True
    ) == [0.25, 0.75]
    assert rt.calls == 0
    assert cache.invalidate(
        model="wp7-embed-model", query=raw, embed_model="wp7-embed-model"
    ) is True
    assert query_cache.embed_query_vector(
        rt, embedding_model="wp7-embed-model", raw_query=raw, cache_enabled=True
    ) == [1.0, 0.0]
    assert rt.calls == 1
    cache.clear(reset_stats=True)


def test_shared_query_cache_lock_contention_fail_fast_and_readonly_fallback(tmp_path, monkeypatch):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    locker = None
    try:
        query_cache.clear_all_query_caches(reset_stats=True)
        monkeypatch.setenv("INSIGHT_WORKER_ID", "worker-lock")
        rt = CountingRuntime()
        assert query_cache.embed_query_vector(
            rt, embedding_model="wp7-embed-model", raw_query="热查询",
            settings=settings, shared_conn=conn,
        ) == [1.0, 0.0]
        query_cache.flush_query_cache_events(settings.db_path)
        # Hold a write transaction on another connection to simulate lock contention.
        locker = db.connect(settings.db_path)
        locker.execute("BEGIN IMMEDIATE")
        started = time.monotonic()
        assert query_cache.embed_query_vector(
            rt, embedding_model="wp7-embed-model", raw_query="热查询", settings=settings,
        ) == [1.0, 0.0]
        assert time.monotonic() - started < 0.25
        rt2 = CountingRuntime()
        started = time.monotonic()
        assert query_cache.embed_query_vector(
            rt2, embedding_model="wp7-embed-model", raw_query="锁竞争新查询", settings=settings,
        ) == [1.0, 0.0]
        elapsed = time.monotonic() - started
        assert rt2.calls == 1 and elapsed < 0.6, elapsed
        started = time.monotonic()
        st = query_cache.query_cache_stats(conn=conn, hours=24)
        assert time.monotonic() - started < 0.6
        assert st.get("shared") is not None
        locker.rollback()
        locker.close()
        locker = None
        # Shared cache disabled: no shared reads/writes and model is called every time.
        for _ in range(2):
            rt_off = CountingRuntime()
            assert query_cache.embed_query_vector(
                rt_off, embedding_model="wp7-embed-model", raw_query="关闭共享",
                settings=replace(settings, query_embed_cache_shared_enabled=False),
            ) == [1.0, 0.0]
            assert rt_off.calls == 1
    finally:
        if locker is not None:
            locker.rollback()
            locker.close()
        conn.close()
        query_cache.clear_all_query_caches(reset_stats=True)
    # Real read-only database file: reads still work, writes fail fast and fall back.
    conn = db.connect(settings.db_path)
    conn.close()
    for suffix in ("-wal", "-shm"):
        side = Path(str(settings.db_path) + suffix)
        if side.exists():
            side.unlink()
    os.chmod(settings.db_path, stat.S_IREAD)
    try:
        query_cache.clear_all_query_caches(reset_stats=True)
        query_cache._WRITE_BACKOFF_UNTIL.clear()
        rt_ro = CountingRuntime()
        started = time.monotonic()
        assert query_cache.embed_query_vector(
            rt_ro, embedding_model="wp7-embed-model", raw_query="只读查询", settings=settings,
        ) == [1.0, 0.0]
        assert rt_ro.calls == 1 and time.monotonic() - started < 0.6
        rt_ro2 = CountingRuntime()
        assert query_cache.embed_query_vector(
            rt_ro2, embedding_model="wp7-embed-model", raw_query="只读缓存查询", settings=settings,
        ) == [1.0, 0.0]
        assert rt_ro2.calls == 1
    finally:
        os.chmod(settings.db_path, stat.S_IWRITE)
        query_cache.clear_all_query_caches(reset_stats=True)


def test_query_cache_namespace_hash_key_and_privacy_purge(tmp_path, monkeypatch):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        query_cache.clear_all_query_caches(reset_stats=True)
        monkeypatch.setenv("INSIGHT_WORKER_ID", "worker-privacy")
        rt = CountingRuntime()
        for ns in ("ns-a", "ns-b"):
            assert query_cache.embed_query_vector(
                rt, embedding_model="wp7-embed-model", raw_query="同名查询",
                settings=settings, shared_conn=conn, namespace=ns,
            ) == [1.0, 0.0]
        query_cache.flush_query_cache_events(settings.db_path)
        rows = conn.execute(
            "SELECT namespace, query_hash, embed_text_hash FROM query_embedding_cache"
            " ORDER BY namespace"
        ).fetchall()
        assert [r["namespace"] for r in rows] == ["ns-a", "ns-b"]
        assert rows[0]["query_hash"] != rows[1]["query_hash"]
        assert rows[0]["embed_text_hash"] != rows[1]["embed_text_hash"]
        evns = {
            str(r[0]) for r in conn.execute(
                "SELECT DISTINCT namespace FROM stage_cache_events WHERE kind='query_embedding'"
            ).fetchall()
        }
        assert {"ns-a", "ns-b"} <= evns
        # Optional HMAC key changes key derivation deterministically across workers.
        keyed = replace(settings, query_embed_cache_hash_key="unit-test-key")
        rt2 = CountingRuntime()
        query_cache.clear_all_query_caches(reset_stats=True)
        query_cache.embed_query_vector(
            rt2, embedding_model="wp7-embed-model", raw_query="同名查询",
            settings=keyed, shared_conn=conn, namespace="ns-a",
        )
        query_cache.flush_query_cache_events(settings.db_path)
        assert conn.execute("SELECT COUNT(*) FROM query_embedding_cache").fetchone()[0] == 3
        # Explicit privacy purge removes one namespace's vectors and events only.
        purged = query_cache.purge_query_cache(
            conn=conn, namespace="ns-a", reset_process=False
        )
        assert purged["entries_deleted"] >= 1 and purged["events_deleted"] >= 1
        remaining = {
            str(r[0]) for r in conn.execute(
                "SELECT DISTINCT namespace FROM query_embedding_cache"
            ).fetchall()
        }
        assert "ns-a" not in remaining and "ns-b" in remaining
        ev_remaining = {
            str(r[0]) for r in conn.execute(
                "SELECT DISTINCT namespace FROM stage_cache_events"
                " WHERE kind='query_embedding' AND namespace='ns-a'"
            ).fetchall()
        }
        assert ev_remaining == set()
        # stage_cache namespace purge is wired to the query-cache privacy hook too.
        rt3 = CountingRuntime()
        query_cache.clear_all_query_caches(reset_stats=True)
        query_cache.embed_query_vector(
            rt3, embedding_model="wp7-embed-model", raw_query="再查一次",
            settings=settings, shared_conn=conn, namespace="ns-b",
        )
        query_cache.flush_query_cache_events(settings.db_path)
        stage_cache.purge_stage_cache(
            conn, namespace="ns-b", settings=settings, commit=True
        )
        assert conn.execute(
            "SELECT COUNT(*) FROM query_embedding_cache WHERE namespace='ns-b'"
        ).fetchone()[0] == 0
    finally:
        conn.close()
        query_cache.clear_all_query_caches(reset_stats=True)


def test_legacy_empty_preprocess_embedding_not_reused_after_preprocess_upgrade(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        body = "正文内容"
        db.save_analysis(
            conn, article_id="legacy-1", source="src",
            url="https://example.com/legacy-1", title="标题",
            published_at="2026-03-01 09:00:00",
            published_at_utc="2026-03-01 09:00:00", content_length=len(body),
            tag_engine="rules", extract_engine="rules", tags=[], extractions=[],
            category="other", body=body,
        )
        text = db.article_embed_text("标题", body, max_chars=500)
        text_hash = db.embedding_text_hash(text)
        db.save_embedding(
            conn, article_id="legacy-1", model="wp7-embed-model", dim=2,
            vector=np.asarray([1.0, 0.0], dtype="<f4").tobytes(),
            text_hash=text_hash, content_hash="", hash_version="",
            preprocess_version="", commit=True,
        )
        existing = db.get_embedding(conn, "legacy-1")
        assert db.embedding_reusable(
            existing, model="wp7-embed-model", text_hash=text_hash,
            content_hash="c", hash_version="hv", preprocess_version="article-embed-v1",
        ) is True
        assert db.embedding_reusable(
            existing, model="wp7-embed-model", text_hash=text_hash,
            content_hash="c", hash_version="hv", preprocess_version="article-embed-v2",
        ) is False
        assert "legacy-1" not in db.missing_embedding_ids(
            conn, model="wp7-embed-model", max_chars=500,
            preprocess_version="article-embed-v1",
        )
        assert "legacy-1" in db.missing_embedding_ids(
            conn, model="wp7-embed-model", max_chars=500,
            preprocess_version="article-embed-v2",
        )
    finally:
        conn.close()
