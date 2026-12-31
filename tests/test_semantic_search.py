"""语义检索（mode=semantic）纯逻辑测试：用假 runtime 注入，不加载真模型。"""

from __future__ import annotations

import math

import numpy as np
import pytest

from app import db
from app.search_semantic import SemanticSearchUnavailable, is_doc_number_query
from app.search_semantic import search_semantic as run_semantic
from app.settings import load_settings

MODEL = "fake-embed-model"


@pytest.fixture()
def env(tmp_path, monkeypatch):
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
    """只有 search_semantic 需要的两个方法；query 向量固定。"""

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
    relevance_score: float | None = None,
    source: str = "svc",
    industry: str = "",
) -> None:
    title = title or f"标题{aid}"
    db.save_analysis(
        conn,
        article_id=aid,
        source=source,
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
        industry=industry,
        relevance_score=relevance_score,
        body=body,
    )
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
    )
    params.update(kw)
    return run_semantic(conn, **params)


def test_cosine_ranking_and_group_order(env):
    _, conn = env
    _add(conn, "a1", category="funding_subsidy", vector=(1.0, 0.0))
    _add(conn, "a2", category="funding_subsidy", vector=_unit(0.8))
    _add(conn, "b1", category="industry_policy", vector=_unit(0.6))
    _add(conn, "c1", category="other", vector=(0.0, 1.0))  # cos 0 < 0.2 → filtered

    out = _run(
        conn,
        FakeRuntime(),
        category_order=("funding_subsidy", "industry_policy", "other"),
    )

    assert out["mode"] == "semantic"
    assert [g["category"] for g in out["groups"]] == ["funding_subsidy", "industry_policy"]
    fg = out["groups"][0]
    assert [i["article_id"] for i in fg["items"]] == ["a1", "a2"]
    assert [round(i["relevance"]["semantic_score"], 3) for i in fg["items"]] == [1.0, 0.8]
    assert fg["count"] == 2 and out["total"] == 3 and out["count"] == 3
    assert out["semantic"]["embedding_model"] == MODEL
    assert out["semantic"]["reranked"] is False
    assert out["truncated"] is False
    # 老 6 键一个不少，新增两键都在
    rel = fg["items"][0]["relevance"]
    assert {"score", "tag_confidence", "title_hits", "body_hits", "matched_tags", "matched_terms"} <= set(rel)
    assert rel["semantic_score"] == 1.0 and rel["rerank_score"] is None
    assert rel["score"] == rel["semantic_score"]


def test_per_category_topk_and_truncated(env):
    _, conn = env
    for i, cos in enumerate((0.99, 0.90, 0.80, 0.70)):
        _add(conn, f"t{i}", vector=_unit(cos))

    out = _run(conn, FakeRuntime(), rerank_max_per_category=2, per_category=20)
    assert out["truncated"] is True
    assert out["total"] == 2
    assert out["semantic"]["candidates"] == 2
    assert [i["article_id"] for i in out["groups"][0]["items"]] == ["t0", "t1"]

    capped = _run(conn, FakeRuntime(), rerank_max_per_category=5, per_category=20)
    assert capped["truncated"] is False
    assert capped["total"] == 4

    small = _run(conn, FakeRuntime(), rerank_max_per_category=5, per_category=1)
    assert small["count"] == 1 and small["total"] == 1
    assert len(small["groups"][0]["items"]) == 1
    assert small["truncated"] is True


def test_rerank_reorders_and_thresholds(env):
    _, conn = env
    _add(conn, "a1", vector=_unit(0.99))
    _add(conn, "a2", vector=_unit(0.90))
    _add(conn, "a3", vector=_unit(0.80))

    rt = FakeRuntime(rerank_scores=[0.05, 0.95, 0.85])
    out = _run(conn, rt, rerank_enabled=True, rerank_min_score=0.2, rerank_max_per_category=3)

    assert out["semantic"]["reranked"] is True
    items = out["groups"][0]["items"]
    assert [i["article_id"] for i in items] == ["a2", "a3"]
    assert out["total"] == 2
    assert items[0]["relevance"]["rerank_score"] == 0.95
    assert items[0]["relevance"]["score"] == 0.95
    assert round(items[0]["relevance"]["semantic_score"], 2) == 0.90
    assert out["semantic"]["candidates"] == 3


def test_rerank_failure_falls_back_to_cosine(env):
    _, conn = env
    _add(conn, "a1", vector=_unit(0.99))
    _add(conn, "a2", vector=_unit(0.90))
    # 分数条数不匹配 → 视为重排失败，回退 cosine 排序
    rt = FakeRuntime(rerank_scores=[0.5])
    out = _run(conn, rt, rerank_enabled=True, rerank_min_score=0.2)

    assert out["semantic"]["reranked"] is False
    assert [i["article_id"] for i in out["groups"][0]["items"]] == ["a1", "a2"]
    assert out["groups"][0]["items"][0]["relevance"]["rerank_score"] is None


def test_rerank_disabled_uses_cosine(env):
    _, conn = env
    _add(conn, "a1", vector=_unit(0.99))
    out = _run(conn, FakeRuntime(rerank_scores=[0.01]), rerank_enabled=False)
    assert out["semantic"]["reranked"] is False
    assert out["total"] == 1


def test_sort_by_published_time(env):
    _, conn = env
    _add(conn, "old", published_at="2026-03-01 09:00:00", vector=_unit(0.99))
    _add(conn, "new", published_at="2026-03-03 09:00:00", vector=_unit(0.70))
    _add(conn, "mid", published_at="2026-03-02 09:00:00", vector=_unit(0.80))

    desc = _run(conn, FakeRuntime(), sort="published_desc")
    assert [i["article_id"] for i in desc["groups"][0]["items"]] == ["new", "mid", "old"]
    asc = _run(conn, FakeRuntime(), sort="published_asc")
    assert [i["article_id"] for i in asc["groups"][0]["items"]] == ["old", "mid", "new"]


def test_min_relevance_filters(env):
    _, conn = env
    _add(conn, "low", relevance_score=0.1)
    _add(conn, "high", relevance_score=0.9)
    out = _run(conn, FakeRuntime(), min_relevance=0.5)
    assert [i["article_id"] for i in out["groups"][0]["items"]] == ["high"]


def test_undated_excluded_counts_when_date_filtered(env):
    _, conn = env
    _add(conn, "dated", published_at="2026-03-01 09:00:00")
    _add(conn, "undated", published_at=None)

    out = _run(conn, FakeRuntime(), published_from="2026-01-01")
    assert out["undated_excluded"] == 1
    assert [i["article_id"] for i in out["groups"][0]["items"]] == ["dated"]

    plain = _run(conn, FakeRuntime())
    assert plain["undated_excluded"] == 0


def test_category_source_filters(env):
    _, conn = env
    _add(conn, "a1", category="funding_subsidy", source="svc")
    _add(conn, "b1", category="industry_policy", source="svc")
    _add(conn, "c1", category="funding_subsidy", source="other")

    out = _run(conn, FakeRuntime(), categories=["funding_subsidy"], sources=["svc"])
    assert [i["article_id"] for i in out["groups"][0]["items"]] == ["a1"]
    assert [g["category"] for g in out["groups"]] == ["funding_subsidy"]


def test_include_body_flag(env):
    _, conn = env
    _add(conn, "a1", body="正文内容")
    no_body = _run(conn, FakeRuntime())
    assert "body" not in no_body["groups"][0]["items"][0]
    with_body = _run(conn, FakeRuntime(), include_body=True)
    assert with_body["groups"][0]["items"][0]["body"] == "正文内容"


def test_unavailable_without_embeddings(env):
    _, conn = env
    _add(conn, "a1")
    conn.execute("DELETE FROM article_embeddings")
    conn.commit()
    with pytest.raises(SemanticSearchUnavailable):
        _run(conn, FakeRuntime())


def test_api_semantic_mode_with_injected_runtime(env, monkeypatch):
    """API 层 mode=semantic：注入假 runtime，响应带 mode/semantic 与语义分。"""
    _settings, conn = env
    _add(conn, "a1", vector=(1.0, 0.0))
    _add(conn, "a2", vector=_unit(0.8))
    monkeypatch.setenv("INSIGHT_API_KEY", "secret")
    monkeypatch.setenv("LOCAL_EMBED_MODEL", MODEL)
    from fastapi.testclient import TestClient

    from app.main import create_app

    app = create_app(load_settings())
    app.state.model_runtime = FakeRuntime()
    with TestClient(app) as client:
        resp = client.get(
            "/v1/search",
            params={"q": "补贴", "mode": "semantic"},
            headers={"X-API-Key": "secret"},
        )
        assert resp.status_code == 200
        data = resp.json()["data"]
        assert data["mode"] == "semantic"
        assert data["semantic"]["reranked"] is False
        assert [i["article_id"] for i in data["groups"][0]["items"]] == ["a1", "a2"]


def test_api_semantic_falls_back_when_runtime_unavailable(env, monkeypatch):
    """runtime available=False → 回退 keyword，响应 mode=keyword 且带 fallback_reason。"""
    _settings, conn = env
    _add(conn, "a1", vector=(1.0, 0.0))
    monkeypatch.setenv("INSIGHT_API_KEY", "secret")
    from fastapi.testclient import TestClient

    from app.main import create_app

    app = create_app(load_settings())
    app.state.model_runtime = FakeRuntime(available=False)
    with TestClient(app) as client:
        resp = client.get(
            "/v1/search",
            params={"q": "补贴", "mode": "semantic"},
            headers={"X-API-Key": "secret"},
        )
        assert resp.status_code == 200
        data = resp.json()["data"]
        assert data["mode"] == "keyword"
        assert "fallback_reason" in data["semantic"]


# ---- 文号/数字类自动 hybrid ----


@pytest.mark.parametrize(
    "query",
    ["国科发", "第848号", "财教", "工信部", "2026年3月", "2026年度", "GB/T 19001", "2026", "国科发资〔2026〕12号"],
)
def test_doc_number_query_detection_true(query):
    assert is_doc_number_query(query) is True


@pytest.mark.parametrize(
    "query",
    ["企业研发有什么补贴", "专精特新", "新能源", "AI", "项目申报", "国家重点研发计划", "气象灾害监测预报与应对科技支撑", "小巨人企业奖励"],
)
def test_doc_number_query_detection_false(query):
    assert is_doc_number_query(query) is False


def test_hybrid_unions_keyword_and_semantic_then_reranks(env):
    _, conn = env
    # 语义侧 top-1 是 s0；a_kw 的余弦为 0（纯语义选不到），但关键词字面命中「第848号」。
    _add(conn, "s0", vector=(1.0, 0.0), title="企业补贴政策", body="补贴政策正文")
    _add(conn, "a_kw", vector=(0.0, 1.0), title="关于第848号资金补贴通知", body="第848号文件内容")
    rt = FakeRuntime(rerank_scores=[0.30, 0.95])
    out = _run(
        conn,
        rt,
        raw_query="第848号",
        hybrid=True,
        rerank_enabled=True,
        rerank_max_per_category=1,
        keyword_top=10,
        rerank_min_score=0.2,
    )
    assert out["mode"] == "hybrid"
    assert out["semantic"]["reranked"] is True
    assert out["semantic"]["keyword_candidates"] == 1
    assert out["semantic"]["candidates"] == 2
    items = [i for g in out["groups"] for i in g["items"]]
    assert [i["article_id"] for i in items] == ["a_kw", "s0"]
    assert out["total"] == 2
    # 关键词侧候选没有 cosine：semantic_score 为 null；rerank_score 为最终分
    kw_item = next(i for i in items if i["article_id"] == "a_kw")
    assert kw_item["relevance"]["semantic_score"] is None
    assert kw_item["relevance"]["rerank_score"] == 0.95
    assert kw_item["relevance"]["score"] == 0.95


def test_hybrid_requires_rerank(env):
    _, conn = env
    _add(conn, "s0", vector=(1.0, 0.0))
    rt = FakeRuntime()  # rerank_available=False
    with pytest.raises(SemanticSearchUnavailable):
        _run(conn, rt, raw_query="第848号", hybrid=True, rerank_enabled=True)
    with pytest.raises(SemanticSearchUnavailable):
        _run(conn, FakeRuntime(rerank_scores=[0.9]), raw_query="第848号", hybrid=True, rerank_enabled=False)


def test_hybrid_keyword_top_caps_and_marks_truncated(env):
    _, conn = env
    # 关键词命中 3 篇，但 hybrid keyword_top=1 → 只并入 1 篇，truncated=True
    for i in range(3):
        _add(conn, f"k{i}", vector=(0.0, 1.0), title=f"第848号 通知{i}", body="第848号")
    _add(conn, "s0", vector=(1.0, 0.0), title="补贴政策", body="补贴政策正文")
    out = _run(
        conn,
        FakeRuntime(rerank_scores=[0.9] * 5),
        raw_query="第848号",
        hybrid=True,
        rerank_enabled=True,
        rerank_max_per_category=1,
        keyword_top=1,
    )
    assert out["mode"] == "hybrid"
    assert out["semantic"]["keyword_candidates"] == 1
    assert out["semantic"]["candidates"] == 2
    assert out["truncated"] is True


def test_api_auto_hybrid_for_doc_number_and_semantic_for_natural(env, monkeypatch):
    """mode=semantic 下文号自动 hybrid；自然语言仍走 semantic（响应 mode 如实）。"""
    _settings, conn = env
    _add(conn, "s0", vector=(1.0, 0.0), title="企业补贴政策", body="补贴政策正文")
    _add(conn, "a_kw", vector=(0.0, 1.0), title="关于第848号资金补贴通知", body="第848号文件内容")
    monkeypatch.setenv("INSIGHT_API_KEY", "secret")
    monkeypatch.setenv("LOCAL_EMBED_MODEL", MODEL)
    monkeypatch.setenv("RERANK_MAX_PER_CATEGORY", "1")
    from fastapi.testclient import TestClient

    from app.main import create_app

    app = create_app(load_settings())
    app.state.model_runtime = FakeRuntime(rerank_scores=[0.9] * 20)
    with TestClient(app) as client:
        doc = client.get(
            "/v1/search",
            params={"q": "第848号", "mode": "semantic"},
            headers={"X-API-Key": "secret"},
        )
        assert doc.status_code == 200
        doc_data = doc.json()["data"]
        assert doc_data["mode"] == "hybrid"
        assert doc_data["semantic"]["keyword_candidates"] >= 1
        assert "a_kw" in {i["article_id"] for i in doc_data["groups"][0]["items"]}
        natural = client.get(
            "/v1/search",
            params={"q": "企业补贴", "mode": "semantic"},
            headers={"X-API-Key": "secret"},
        )
        assert natural.status_code == 200
        assert natural.json()["data"]["mode"] == "semantic"
        forced = client.get(
            "/v1/search",
            params={"q": "企业补贴", "mode": "hybrid"},
            headers={"X-API-Key": "secret"},
        )
        assert forced.status_code == 200
        assert forced.json()["data"]["mode"] == "hybrid"


def test_value_filters_switch_between_v2_and_legacy(env):
    _, conn = env
    _add(conn, "a1", relevance_score=0.2)
    _add(conn, "a2", relevance_score=0.9)
    for aid, score, band in (("a1", 0.9, "high"), ("a2", 0.4, "low")):
        assert db.save_value_score(
            conn,
            article_id=aid,
            result={
                "value_score": score, "value_band": band, "category_fit": 0.9,
                "dimensions": {}, "evidence": {}, "reason": "r", "engine": "llm",
                "model": "m", "prompt_version": "p", "status": "ok",
            },
        )
    def ids(**kw):
        out = _run(conn, FakeRuntime(), category_order=("funding_subsidy",), **kw)
        return [i["article_id"] for g in out["groups"] for i in g["items"]]
    assert ids(value_band="high", value_active=True) == ["a1"]
    assert ids(value_band="high", value_active=False) == ["a2"]
    assert ids(min_relevance=0.8, value_active=True) == ["a1"]
    assert ids(min_relevance=0.8, value_active=False) == ["a2"]
    item = _run(conn, FakeRuntime(), value_band="high", value_active=True)["groups"][0]["items"][0]
    assert item["value_score"] == 0.9 and item["value_band"] == "high"
