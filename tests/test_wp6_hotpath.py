"""WP6 hot-path regression tests: semantic batch scan equivalence/fallback,
candidate truncation consistency, API payload/pagination contracts, runtime locks,
and the embedding coverage covering index.
"""

from __future__ import annotations

import dataclasses
import math
import sys
import threading
import time
import types

import numpy as np
import pytest
from fastapi.testclient import TestClient

from app import db, search_semantic
from app.model_runtime import LocalModelRuntime
from app.search_semantic import search_semantic as run_semantic
from app.settings import load_settings

MODEL = "wp6-test-embed"
API_KEY = {"X-API-Key": "secret"}


@pytest.fixture()
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("EMBEDDING_BACKEND", "none")
    monkeypatch.setenv("INSIGHT_API_KEY", "secret")
    monkeypatch.setenv("LOCAL_EMBED_MODEL", MODEL)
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

    def embed_texts(self, texts):
        return [list(self.query_vector) for _ in texts]

    def rerank(self, query, docs):
        if self._rerank_scores is None:
            raise RuntimeError("no rerank")
        return list(self._rerank_scores[: len(docs)])


def _unit(cos: float) -> tuple[float, float]:
    return (cos, math.sqrt(max(0.0, 1.0 - cos * cos)))


def _add(
    conn,
    aid: str,
    *,
    category: str = "funding_subsidy",
    vector=(1.0, 0.0),
    title: str | None = None,
    body: str = "补贴政策正文",
    published_at: str | None = "2026-03-01 09:00:00",
    embed: bool = True,
    model: str = MODEL,
) -> None:
    title = title or f"标题{aid}"
    db.save_analysis(
        conn,
        article_id=aid,
        source="svc",
        url=f"https://example.com/{aid}",
        title=title,
        published_at=published_at,
        published_at_utc=published_at,
        content_length=len(body),
        tag_engine="rules",
        extract_engine="rules",
        tags=[],
        extractions=[],
        category=category,
        category_confidence=0.9,
        category_engine="rules",
        industry="",
        body=body,
        body_html=f"<p>{body}</p>",
    )
    if embed:
        vec = np.asarray(vector, dtype="<f4")
        db.save_embedding(
            conn,
            article_id=aid,
            model=model,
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


def _seed_ties(conn) -> None:
    _add(conn, "a1", vector=_unit(0.99), category="funding_subsidy")
    _add(conn, "a2", vector=_unit(0.90), category="funding_subsidy")
    _add(conn, "b1", vector=_unit(0.70), category="industry_policy")
    _add(conn, "b2", vector=_unit(0.60), category="industry_policy")
    _add(conn, "c1", vector=_unit(0.50), category="other")
    _add(conn, "x1", vector=(1.0, 0.0), category="funding_subsidy")


def test_semantic_chunk_boundary_and_pure_python_fallback_match(env, monkeypatch):
    _, conn = env
    _seed_ties(conn)
    rt = FakeRuntime(rerank_scores=[0.8] * 20)
    baseline = _run(conn, rt, rerank_enabled=True,
                    rerank_max_per_category=2, per_category=20)

    monkeypatch.setattr(search_semantic, "_SEMANTIC_SCAN_CHUNK", 2)
    chunked = _run(conn, rt, rerank_enabled=True,
                   rerank_max_per_category=2, per_category=20)
    assert chunked == baseline

    # NumPy unavailable: pure Python cosine fallback keeps ids/order/counts.
    monkeypatch.setattr(search_semantic, "np", None)
    fallback = _run(conn, rt, rerank_enabled=True,
                    rerank_max_per_category=2, per_category=20)
    assert fallback["total"] == baseline["total"]
    assert fallback["truncated"] == baseline["truncated"]
    assert [g["category"] for g in fallback["groups"]] == [g["category"] for g in baseline["groups"]]
    for fg, bg in zip(fallback["groups"], baseline["groups"], strict=True):
        assert [i["article_id"] for i in fg["items"]] == [i["article_id"] for i in bg["items"]]
        for fi, bi in zip(fg["items"], bg["items"], strict=True):
            assert fi["relevance"]["semantic_score"] == pytest.approx(
                bi["relevance"]["semantic_score"], abs=1e-4
            )


def test_embedding_coverage_covering_index_and_orphan_semantics(env):
    _, conn = env
    _add(conn, "a1")
    # 孤儿向量行（无 analyzed 文章）不计入 covered，保持旧 COUNT JOIN 语义。
    conn.execute(
        "INSERT INTO article_embeddings (article_id, model, dim, vector, text_hash, created_at)"
        " VALUES ('orphan', ?, 2, ?, 'h', '2026-01-01T00:00:00Z')",
        (MODEL, np.asarray([1.0, 0.0], dtype="<f4").tobytes()),
    )
    conn.commit()
    summary = db.embedding_coverage_summary(conn, model=MODEL)
    assert summary["total"] == 1 and summary["covered"] == 1 and summary["missing"] == 0
    plan = [
        str(row[3])
        for row in conn.execute(
            "EXPLAIN QUERY PLAN SELECT COUNT(*) FROM analyzed_articles a"
            " JOIN article_embeddings e ON e.article_id = a.article_id AND e.model = ?",
            (MODEL,),
        )
    ]
    assert any("idx_embeddings_model_article" in line for line in plan)
    assert any("COVERING INDEX" in line for line in plan)
    indexes = {
        str(row[0])
        for row in conn.execute("SELECT name FROM sqlite_master WHERE type='index'")
    }
    assert "idx_embeddings_model_article" in indexes


def test_hybrid_and_complement_propagate_keyword_candidate_truncation(env, monkeypatch):
    _, conn = env
    _add(conn, "s1", vector=(1.0, 0.0), title="补贴政策", body="补贴正文")
    _add(conn, "k1", embed=False, title="补贴通知一", body="补贴内容一", vector=(0.0, 1.0))
    _add(conn, "k2", embed=False, title="补贴通知二", body="补贴内容二", vector=(0.0, 1.0))
    monkeypatch.setattr(db, "_CANDIDATE_LIMIT", 1)
    rt = FakeRuntime(rerank_scores=[0.9] * 10)
    hybrid = _run(
        conn, rt, raw_query="补贴", hybrid=True, rerank_enabled=True,
        rerank_max_per_category=2, per_category=20, keyword_top=10,
    )
    assert hybrid["truncated"] is True
    assert hybrid["semantic"]["keyword_truncated"] is True
    assert hybrid["semantic_candidates_truncated"] is False
    monkeypatch.setattr(db, "_CANDIDATE_LIMIT", 2)
    complement = _run(
        conn, FakeRuntime(), raw_query="补贴", hybrid=False, rerank_enabled=False,
        rerank_max_per_category=2, per_category=20, keyword_top=10,
    )
    assert complement["truncated"] is True
    assert complement["semantic"]["keyword_complement_truncated"] is True
    assert complement["semantic"]["keyword_complement_candidates"] >= 1


def test_api_payload_pagination_and_semantic_total_scope(env):
    settings, conn = env
    # 同秒并列 + 足够行数验证稳定 tie-break 与分页。
    for i in range(6):
        _add(conn, f"t{i}", vector=_unit(0.9 - i * 0.05), published_at="2026-03-01 09:00:00")
    from app.main import create_app

    app = create_app(
        dataclasses.replace(settings, rerank_enabled=True, rerank_max_per_category=1)
    )
    app.state.model_runtime = FakeRuntime(rerank_scores=[0.9] * 20)
    with TestClient(app) as client:
        # 列表默认不带正文，详情带全文；分页稳定无重复。
        first = client.get("/v1/articles", params={"limit": 3, "offset": 0}, headers=API_KEY)
        second = client.get("/v1/articles", params={"limit": 3, "offset": 3}, headers=API_KEY)
        assert first.status_code == 200 and second.status_code == 200
        rows1, rows2 = first.json()["data"], second.json()["data"]
        assert all("body" not in row and "body_html" not in row for row in rows1 + rows2)
        meta = first.json()["meta"]
        assert meta["total"] == 6 and meta["total_scope"] == "exact" and meta["has_more"] is True
        assert second.json()["meta"]["has_more"] is False
        ids = [r["article_id"] for r in rows1 + rows2]
        assert len(set(ids)) == 6 and ids == sorted(ids, reverse=True)
        again = client.get("/v1/articles", params={"limit": 3, "offset": 0}, headers=API_KEY)
        assert [r["article_id"] for r in again.json()["data"]] == ids[:3]

        detail = client.get(f"/v1/articles/{ids[0]}", headers=API_KEY)
        assert detail.status_code == 200
        assert detail.json()["data"]["body"] == "补贴政策正文"
        assert "<p>" in detail.json()["data"]["body_html"]

        kw = client.get("/v1/search", params={"q": "补贴", "mode": "keyword"}, headers=API_KEY)
        kdata = kw.json()["data"]
        assert all("body" not in it for g in kdata["groups"] for it in g["items"])
        with_body = client.get(
            "/v1/search", params={"q": "补贴", "mode": "keyword", "include_body": "true"},
            headers=API_KEY,
        ).json()["data"]
        assert all("body" in it for g in with_body["groups"] for it in g["items"])

        sem = client.get("/v1/search", params={"q": "补贴", "mode": "semantic"}, headers=API_KEY)
        sdata = sem.json()["data"]
        assert sdata["mode"] == "semantic" and sdata["semantic_status"] == "ok"
        # rerank_max_per_category=1 → 每类截断，total 为下界，has_more 保守为 True。
        assert sdata["truncated"] is True and sdata["semantic_candidates_truncated"] is True
        assert sdata["total_scope"] == "lower_bound" and sdata["has_more"] is True
        assert sdata["embedding_coverage"]["covered"] == 6

        forced = client.get(
            "/v1/search", params={"q": "补贴", "mode": "hybrid"}, headers=API_KEY
        )
        assert forced.status_code == 200
        hybrid = forced.json()["data"]
        assert hybrid["mode"] == "hybrid"
        assert "keyword_candidates" in hybrid["semantic"]


def test_runtime_independent_locks_overlap_cross_model_and_serialize_same_model():
    rt = LocalModelRuntime(embed_model="m", rerank_model="r", cache_dir="/x", dim=2)
    state = {"embed_active": 0, "embed_max": 0, "rerank_active": 0, "rerank_max": 0}
    lock = threading.Lock()
    intervals: list[tuple[float, float, str]] = []

    class SlowEmbedder:
        def embed(self, texts):
            with lock:
                state["embed_active"] += 1
                state["embed_max"] = max(state["embed_max"], state["embed_active"])
                start = time.perf_counter()
            time.sleep(0.12)
            end = time.perf_counter()
            with lock:
                state["embed_active"] -= 1
                intervals.append((start, end, "embed"))
            return iter([[3.0, 4.0] for _ in texts])

    class SlowReranker:
        def rerank(self, query, docs):
            with lock:
                state["rerank_active"] += 1
                state["rerank_max"] = max(state["rerank_max"], state["rerank_active"])
                start = time.perf_counter()
            time.sleep(0.12)
            end = time.perf_counter()
            with lock:
                state["rerank_active"] -= 1
                intervals.append((start, end, "rerank"))
            return iter([0.0 for _ in docs])

    rt._embedder = SlowEmbedder()
    rt._reranker = SlowReranker()
    barrier = threading.Barrier(2)
    out: dict[str, object] = {}

    def embed_worker():
        barrier.wait()
        out["embed"] = rt.embed_texts(["q"])

    def rerank_worker():
        barrier.wait()
        out["rerank"] = rt.rerank("q", ["d"])

    t1 = threading.Thread(target=embed_worker)
    t2 = threading.Thread(target=rerank_worker)
    t1.start()
    t2.start()
    t1.join()
    t2.join()
    assert out["embed"] == [pytest.approx([0.6, 0.8])]
    assert out["rerank"] == [0.5]
    assert state["embed_max"] == 1 and state["rerank_max"] == 1
    embed_intervals = [iv for iv in intervals if iv[2] == "embed"]
    rerank_intervals = [iv for iv in intervals if iv[2] == "rerank"]
    assert embed_intervals and rerank_intervals
    assert embed_intervals[0][0] < rerank_intervals[0][1] and rerank_intervals[0][0] < embed_intervals[0][1]

    # Same-model concurrency remains serialized (lock retained).
    state["embed_active"] = state["embed_max"] = 0
    emb_rt = LocalModelRuntime(embed_model="m", rerank_model="r", cache_dir="/x", dim=2)
    emb_rt._embedder = SlowEmbedder()
    barrier2 = threading.Barrier(2)
    errors: list[str] = []

    def same_worker():
        try:
            barrier2.wait()
            emb_rt.embed_texts(["q"])
        except Exception as exc:  # pragma: no cover
            errors.append(str(exc))

    threads = [threading.Thread(target=same_worker) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors and state["embed_max"] == 1


def test_heap_topk_tie_break_matches_article_id_desc(env):
    _, conn = env
    for i in range(5):
        _add(conn, f"tie{i}", vector=(1.0, 0.0), published_at="2026-03-01 09:00:00")
    out = _run(conn, FakeRuntime(), rerank_enabled=False, rerank_max_per_category=2, per_category=20)
    ids = [item["article_id"] for item in out["groups"][0]["items"]]
    assert ids == ["tie4", "tie3"]
    assert out["truncated"] is True and out["total"] == 2


def test_per_category_keyword_truncation_propagates(env):
    _, conn = env
    _add(conn, "s1", vector=(1.0, 0.0), title="补贴政策", body="补贴正文")
    _add(conn, "k1", embed=False, title="补贴通知", body="补贴内容")
    hybrid = _run(
        conn, FakeRuntime(rerank_scores=[0.9] * 10), raw_query="补贴", hybrid=True,
        rerank_enabled=True, per_category=1, rerank_max_per_category=1, keyword_top=1,
    )
    assert hybrid["truncated"] is True
    assert hybrid["semantic"]["keyword_truncated"] is True
    assert hybrid["semantic_candidates_truncated"] is False
    complement = _run(
        conn, FakeRuntime(), raw_query="补贴", hybrid=False, rerank_enabled=False,
        per_category=1, rerank_max_per_category=1, keyword_top=1,
    )
    assert complement["truncated"] is True
    assert complement["semantic"]["keyword_complement_truncated"] is True


def test_runtime_lock_released_after_exception():
    rt = LocalModelRuntime(embed_model="m", rerank_model="r", cache_dir="/x", dim=2)

    class BoomEmbedder:
        def embed(self, texts):
            raise RuntimeError("embed boom")

    class BoomReranker:
        def rerank(self, query, docs):
            raise RuntimeError("rerank boom")

    class GoodEmbedder:
        def embed(self, texts):
            return iter([[3.0, 4.0] for _ in texts])

    class GoodReranker:
        def rerank(self, query, docs):
            return iter([0.0 for _ in docs])

    rt._embedder = BoomEmbedder()
    rt._reranker = BoomReranker()
    with pytest.raises(RuntimeError, match="embed boom"):
        rt.embed_texts(["q"])
    with pytest.raises(RuntimeError, match="rerank boom"):
        rt.rerank("q", ["d"])
    rt._embedder = GoodEmbedder()
    rt._reranker = GoodReranker()
    assert rt.embed_texts(["q"]) == [pytest.approx([0.6, 0.8])]
    assert rt.rerank("q", ["d"]) == [pytest.approx(0.5)]


def test_runtime_load_concurrent_loads_once(monkeypatch, tmp_path):
    created: list[str] = []

    class FakeTextEmbedding:
        def __init__(self, **kwargs):
            created.append("embed")

        def embed(self, texts):
            return iter([[1.0, 0.0] for _ in texts])

    class FakeTextCrossEncoder:
        def __init__(self, **kwargs):
            created.append("rerank")

        def rerank(self, query, docs):
            return iter([0.0 for _ in docs])

    fastembed = types.ModuleType("fastembed")
    fastembed.TextEmbedding = FakeTextEmbedding  # type: ignore[attr-defined]
    rerank_pkg = types.ModuleType("fastembed.rerank")
    cross_encoder = types.ModuleType("fastembed.rerank.cross_encoder")
    cross_encoder.TextCrossEncoder = FakeTextCrossEncoder  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "fastembed", fastembed)
    monkeypatch.setitem(sys.modules, "fastembed.rerank", rerank_pkg)
    monkeypatch.setitem(sys.modules, "fastembed.rerank.cross_encoder", cross_encoder)
    rt = LocalModelRuntime(embed_model="m", rerank_model="r", cache_dir=str(tmp_path), dim=2)
    barrier = threading.Barrier(4)
    results: list[bool] = []
    results_lock = threading.Lock()

    def worker() -> None:
        barrier.wait()
        ok = rt.load()
        with results_lock:
            results.append(ok)

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert results == [True, True, True, True]
    assert created.count("embed") == 1 and created.count("rerank") == 1
    assert rt.available and rt.rerank_available


def test_embedding_covering_index_migration_is_idempotent(env):
    settings, conn = env
    assert "idx_embeddings_model_article" in db._REQUIRED_INDEXES
    conn.execute("DROP INDEX idx_embeddings_model_article")
    conn.commit()
    missing = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_embeddings_model_article'"
    ).fetchone()
    assert missing is None
    db.init_db(settings.db_path)
    db.init_db(settings.db_path)  # idempotent second run
    present = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_embeddings_model_article'"
    ).fetchone()
    assert present is not None
    plan = [
        str(row[3])
        for row in conn.execute(
            "EXPLAIN QUERY PLAN SELECT COUNT(*) FROM analyzed_articles a"
            " JOIN article_embeddings e ON e.article_id = a.article_id AND e.model = ?",
            (MODEL,),
        )
    ]
    assert any("idx_embeddings_model_article" in line for line in plan)
