"""Regression tests for CodeRabbit PR#24 search/rerank findings (obs task-4)."""

from __future__ import annotations

import math

import numpy as np
import pytest

from app import db
from app.search_semantic import search_semantic as run_semantic
from app.settings import load_settings

MODEL = "fr-cr-obs-embed"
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


def _unit(cos: float) -> tuple[float, float]:
    return (cos, math.sqrt(max(0.0, 1.0 - cos * cos)))


def _add(
    conn,
    aid: str,
    *,
    vector=(1.0, 0.0),
    title: str | None = None,
    body: str = "政策正文",
    category: str = "funding_subsidy",
    embed: bool = True,
) -> None:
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


def _items(out):
    return [i for g in out["groups"] for i in g["items"]]


def test_explicit_rerank_budget_caps_merged_keyword_complement_pool(env):
    """CR 5115274483: explicit rerank_k must cap the merged pool per category,
    while unbudgeted keyword hits stay in recall via non-rerank scoring."""
    _, conn = env
    _add(conn, "v", vector=_unit(0.95), title="向量命中文章", body="向量正文")
    for i in range(3):
        _add(
            conn, f"k{i}", embed=False, vector=(0.0, 1.0),
            title=f"补贴通知{i}", body=f"补贴申报内容{i}",
        )
    rt = FakeRuntime(rerank_scores=[0.9, 0.8, 0.7, 0.6])
    out = _run(
        conn, rt, raw_query="补贴", per_category=20, rerank_enabled=True,
        candidate_k=1, rerank_k=1, keyword_top=10,
    )
    assert out["semantic"]["rerank_applied"] is True
    assert out["semantic"]["rerank_k"] == 1
    assert out["semantic"]["rerank_candidates"] == 1
    assert len(rt.rerank_docs) == 1
    # Same category: 1 semantic candidate + 3 keyword-complement candidates
    # but only the explicit per-category rerank budget enters rerank.
    assert len(rt.rerank_docs[0]) == 1
    items = _items(out)
    by_id = {i["article_id"]: i for i in items}
    assert set(by_id) == {"v", "k0", "k1", "k2"}
    assert out["total"] == 4
    reranked_items = [i for i in items if i["relevance"]["rerank_score"] is not None]
    assert len(reranked_items) == 1
    # Non-budgeted keyword hits keep a positive keyword score instead of being dropped.
    for aid in ("k0", "k1", "k2"):
        item = by_id[aid]
        assert item["retrieval"] == "keyword_complement"
        assert item["relevance"]["semantic_score"] is None
        assert item["relevance"]["score"] > 0
    assert by_id["v"]["retrieval"] == "semantic"
    assert by_id["v"]["relevance"]["semantic_score"] == pytest.approx(0.95, abs=1e-4)


def test_keyword_hit_in_semantic_tail_gets_rerank_slot_and_is_retained(env):
    """CR 5115274488: widening candidate_k keeps keyword provenance and gives
    the keyword-hit semantic candidate a rerank slot within the budget."""
    _, conn = env
    _add(conn, "a_pure", vector=_unit(0.95), title="企业补贴政策", body="补贴政策正文")
    _add(
        conn, "b_kw", vector=_unit(0.85),
        title="关于第848号资金补贴通知", body="第848号文件补贴内容",
    )
    rt = FakeRuntime(rerank_scores=[0.97])
    out = _run(
        conn, rt, raw_query="第848号", hybrid=True, rerank_enabled=True,
        candidate_k=2, rerank_k=1, keyword_top=10, per_category=20,
    )
    assert out["mode"] == "hybrid"
    assert out["semantic"]["rerank_applied"] is True
    assert out["semantic"]["rerank_candidates"] == 1
    assert len(rt.rerank_docs) == 1 and len(rt.rerank_docs[0]) == 1
    items = _items(out)
    by_id = {i["article_id"]: i for i in items}
    assert set(by_id) == {"a_pure", "b_kw"}
    b_item = by_id["b_kw"]
    assert b_item["retrieval"] == "semantic"
    assert b_item["relevance"]["rerank_score"] == pytest.approx(0.97)
    assert b_item["relevance"]["score"] == pytest.approx(0.97)
    a_item = by_id["a_pure"]
    assert a_item["relevance"]["rerank_score"] is None
    assert a_item["relevance"]["semantic_score"] == pytest.approx(0.95, abs=1e-4)
    assert a_item["relevance"]["score"] == pytest.approx(0.95, abs=1e-4)


def test_keyword_complement_does_not_change_existing_vector_scoring(env):
    """Round-2 CR 5115544925: presence of a missing-embedding article must not
    change existing vector candidates' non-rerank cosine score or threshold."""
    _, conn = env
    _add(conn, "v_high", vector=_unit(0.5), title="补贴政策", body="补贴正文内容")
    _add(conn, "v_low", vector=_unit(0.1), title="补贴通知", body="补贴通知正文")
    baseline = _run(conn, FakeRuntime(), raw_query="补贴", per_category=20, rerank_enabled=False)
    base_items = _items(baseline)
    assert [i["article_id"] for i in base_items] == ["v_high"]
    base_score = base_items[0]["relevance"]["score"]
    assert base_score == pytest.approx(0.5, abs=1e-4)
    assert baseline["total"] == 1

    # The unrelated no-embedding article activates the keyword-complement branch
    # (coverage missing > 0) without adding any keyword-matched result.
    _add(conn, "missing_unrelated", embed=False, title="体育新闻", body="体育赛事报道")
    after = _run(conn, FakeRuntime(), raw_query="补贴", per_category=20, rerank_enabled=False)
    after_items = _items(after)
    assert [i["article_id"] for i in after_items] == ["v_high"]
    assert after_items[0]["relevance"]["score"] == pytest.approx(base_score, abs=1e-6)
    assert after_items[0]["relevance"]["semantic_score"] == pytest.approx(0.5, abs=1e-4)
    assert after["total"] == 1
    assert after["semantic"]["keyword_complement_candidates"] == 0


def test_truncation_flags_reflect_actual_removals_not_rerank_slots(env):
    """Round-2 CR 5115544929: k_rerank only bounds the rerank call pool; when
    keyword hits keep every recall candidate in scoring_pool nothing was removed."""
    _, conn = env
    _add(conn, "kw_hi", vector=_unit(0.95), title="第848号 通知一", body="第848号 内容一")
    _add(conn, "kw_lo", vector=_unit(0.85), title="第848号 通知二", body="第848号 内容二")
    rt = FakeRuntime(rerank_scores=[0.9])
    out = _run(
        conn, rt, raw_query="第848号", hybrid=True, rerank_enabled=True,
        candidate_k=2, rerank_k=1, keyword_top=10, per_category=20,
    )
    assert {i["article_id"] for i in _items(out)} == {"kw_hi", "kw_lo"}
    assert out["semantic"]["rerank_candidates"] == 1
    assert len(rt.rerank_docs[0]) == 1
    assert out["truncated"] is False
    assert out["semantic_candidates_truncated"] is False
    assert out["semantic"]["candidates_truncated"] is False


def test_truncation_flags_still_report_removed_semantic_candidates(env):
    """Actual scoring-pool removals (pure semantic candidates beyond the rerank
    budget) must still report truncated/semantic_candidates_truncated."""
    _, conn = env
    for i, cos in enumerate((0.95, 0.85, 0.75)):
        _add(conn, f"s{i}", vector=_unit(cos), title=f"企业政策{i}", body=f"政策正文{i}"),
    rt = FakeRuntime(rerank_scores=[0.9])
    out = _run(
        conn, rt, raw_query="补贴", per_category=20, rerank_enabled=True,
        candidate_k=3, rerank_k=1,
    )
    assert [i["article_id"] for i in _items(out)] == ["s0"]
    assert out["semantic"]["rerank_candidates"] == 1
    assert out["truncated"] is True
    assert out["semantic_candidates_truncated"] is True
    assert out["semantic"]["candidates_truncated"] is True
