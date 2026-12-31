"""文章价值分 v2：数据库物化、legacy/v2 响应契约与服务端档位筛选。"""

import pytest
from fastapi.testclient import TestClient

from app import db
from app.main import create_app
from app.settings import load_settings

HEADERS = {"X-API-Key": "secret"}
DIMS = {"specificity": 90, "actionability": 88, "eligibility": 86, "authority": 85, "completeness": 84, "timeliness": 82}


def _make_client(tmp_path, monkeypatch, active: str):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("INSIGHT_API_KEY", "secret")
    monkeypatch.setenv("VALUE_SCORE_ACTIVE", active)
    monkeypatch.setenv("EMBEDDING_BACKEND", "none")
    app = create_app(load_settings())
    return TestClient(app)


def _seed(conn, article_id: str, score: float, band: str, fit: float = 0.9) -> None:
    db.save_value_score(
        conn,
        article_id=article_id,
        result={
            "category": "project_application",
            "value_score": score,
            "value_band": band,
            "category_fit": fit,
            "dimensions": dict(DIMS),
            "evidence": {"quotes": {"specificity": "示例证据"}, "gates": []},
            "reason": "示例价值理由",
            "engine": "llm",
            "model": "fake-llm",
            "prompt_version": "value-v2.0",
            "status": "ok",
        },
        commit=True,
    )


def test_v2_api_contract_and_filters(tmp_path, monkeypatch):
    with _make_client(tmp_path, monkeypatch, "v2") as client:
        assert client.post("/v1/analyze", params={"limit": 5}, headers=HEADERS).status_code == 200
        conn = db.connect(tmp_path / "insight.db")
        try:
            analyzed = conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0]
            scored = conn.execute("SELECT COUNT(*) FROM article_value_scores WHERE score_version='value-v2'").fetchone()[0]
            assert analyzed == 5
            assert scored == 5  # 分析管道也会写入 v2（无 LLM 时为规则兜底）
        finally:
            conn.close()

        rows = client.get("/v1/articles", params={"limit": 50}, headers=HEADERS).json()["data"]
        target = next(item for item in rows if "申报" in item["title"])
        aid = target["article_id"]
        other_id = next(item["article_id"] for item in rows if item["article_id"] != aid)
        conn = db.connect(tmp_path / "insight.db")
        try:
            # v2 必须过滤 value_score；把旧的 v1 relevance 降到 0.1，证明不受旧分影响
            conn.execute("UPDATE analyzed_articles SET relevance_score=0.1 WHERE article_id=?", (aid,))
            _seed(conn, aid, 0.92, "high")
            _seed(conn, other_id, 0.68, "medium", fit=0.75)
        finally:
            conn.close()

        high = client.get(
            "/v1/articles",
            params={"value_band": "high", "sort": "value_score_desc", "limit": 50},
            headers=HEADERS,
        )
        assert high.status_code == 200
        high_items = high.json()["data"]
        assert [i["article_id"] for i in high_items] == [aid]
        item = high_items[0]
        assert item["value_band"] == "high"
        assert item["value_score"] == pytest.approx(0.92)
        assert item["relevance_score"] == pytest.approx(0.92)
        assert item["score_version"] == "value-v2"
        assert item["category_fit"] == pytest.approx(0.9)
        assert "value_engine" not in item and "value_score_version" not in item

        # v2 下旧参数 min_relevance 过滤 value_score，而不是列表已改低的旧分
        filtered = client.get("/v1/articles", params={"min_relevance": 0.9}, headers=HEADERS).json()["data"]
        assert [i["article_id"] for i in filtered] == [aid]

        # 分类排序按 value_score 生效
        ordered = client.get(
            "/v1/articles", params={"sort": "value_score_desc", "limit": 50}, headers=HEADERS
        ).json()["data"]
        scores = [i["value_score"] for i in ordered if i["value_score"] is not None]
        assert scores == sorted(scores, reverse=True)
        assert ordered[0]["article_id"] == aid

        # 详情带维度与证据；列表不带
        detail = client.get(f"/v1/articles/{aid}", headers=HEADERS).json()["data"]
        assert detail["value_dimensions"] == DIMS
        assert detail["value_evidence"]["quotes"]["specificity"] == "示例证据"
        assert "value_dimensions" not in item

        # 搜索：服务端按 value_band 过滤，数字字段为价值分，relevance 仍是查询分
        search = client.get(
            "/v1/search",
            params={"q": "申报", "value_band": "high", "per_category": 100},
            headers=HEADERS,
        )
        assert search.status_code == 200
        groups = search.json()["data"]["groups"]
        items = [i for g in groups for i in g["items"]]
        assert [i["article_id"] for i in items] == [aid]
        assert items[0]["value_band"] == "high"
        assert items[0]["relevance_score"] == pytest.approx(0.92)
        assert "score" in items[0]["relevance"]

        bad = client.get("/v1/articles", params={"value_band": "excellent"}, headers=HEADERS)
        assert bad.status_code == 422


def test_legacy_mode_hides_v2_and_uses_old_score(tmp_path, monkeypatch):
    with _make_client(tmp_path, monkeypatch, "legacy") as client:
        assert client.post("/v1/analyze", params={"limit": 5}, headers=HEADERS).status_code == 200
        initial_rows = client.get("/v1/articles", params={"limit": 50}, headers=HEADERS).json()["data"]
        row = next(item for item in initial_rows if "申报" in item["title"])
        aid = row["article_id"]
        other_id = next(item["article_id"] for item in initial_rows if item["article_id"] != aid)
        conn = db.connect(tmp_path / "insight.db")
        try:
            # legacy 下新客户端的 value_band / value_score 排序必须映射到旧 relevance 口径
            conn.execute("UPDATE analyzed_articles SET relevance_score=0.1")
            conn.execute("UPDATE analyzed_articles SET relevance_score=0.95 WHERE article_id=?", (other_id,))
            conn.commit()
            old_score = 0.1
            _seed(conn, aid, 0.95, "high")
        finally:
            conn.close()
        legacy_rows = client.get("/v1/articles", params={"limit": 50}, headers=HEADERS).json()["data"]
        item = next(i for i in legacy_rows if i["article_id"] == aid)
        assert item["relevance_score"] == pytest.approx(old_score)
        assert item["value_score"] is None
        assert item["value_band"] is None
        assert item["score_version"] == "legacy-v1"
        filtered = client.get("/v1/articles", params={"min_relevance": 0.9}, headers=HEADERS).json()["data"]
        assert aid not in [i["article_id"] for i in filtered]
        high_legacy = client.get(
            "/v1/articles", params={"value_band": "high", "limit": 50}, headers=HEADERS
        ).json()["data"]
        assert [i["article_id"] for i in high_legacy] == [other_id]
        ordered_legacy = client.get(
            "/v1/articles", params={"sort": "value_score_desc", "limit": 50}, headers=HEADERS
        ).json()["data"]
        assert ordered_legacy[0]["article_id"] == other_id
        detail = client.get(f"/v1/articles/{aid}", headers=HEADERS).json()["data"]
        assert detail["value_dimensions"] is None
        assert detail["value_evidence"] is None


def test_save_value_score_requires_article_and_stats(tmp_path):
    db.init_db(tmp_path / "insight.db")
    conn = db.connect(tmp_path / "insight.db")
    try:
        result = {
            "value_score": 0.8, "value_band": "high", "category_fit": 0.9,
            "dimensions": {}, "evidence": {}, "reason": "r", "engine": "llm",
            "model": "m", "prompt_version": "p", "status": "ok",
        }
        assert db.save_value_score(conn, article_id="missing", result=result) is False
        conn.execute(
            "INSERT INTO analyzed_articles(article_id, source, url, title, content_length, analyzed_at) VALUES (?,?,?,?,?,?)",
            ("a1", "s", "u", "t", 10, "2026-12-30 00:00:00"),
        )
        conn.commit()
        assert db.save_value_score(conn, article_id="a1", result=result) is True
        stats = db.value_score_stats(conn)
        assert stats["total"] == 1 and stats["bands"] == {"high": 1}
        got = db.get_value_score(conn, "a1")
        assert got["dimensions"] == {} and got["value_score"] == 0.8
        materialized = conn.execute(
            "SELECT value_score, value_band, value_score_version FROM analyzed_articles WHERE article_id='a1'"
        ).fetchone()
        assert tuple(materialized) == (0.8, "high", "value-v2")
    finally:
        conn.close()


def test_reanalysis_without_value_clears_stale_v2_but_keeps_legacy(tmp_path):
    db.init_db(tmp_path / "insight.db")
    conn = db.connect(tmp_path / "insight.db")
    base = dict(
        article_id="a1", source="s", url="u", title="t", published_at=None,
        published_at_utc=None, content_length=10, tag_engine="rules", extract_engine="none",
        tags=[], extractions=[], category="project_application", category_confidence=0.9,
        category_engine="llm", industry="", industry_confidence=None, industry_engine="",
        relevance_score=0.41, relevance_engine="llm", relevance_reason="旧理由",
    )
    value_result = {
        "category": "project_application", "value_score": 0.9, "value_band": "high",
        "category_fit": 0.9, "dimensions": {}, "evidence": {}, "reason": "新价值",
        "engine": "llm", "model": "m", "prompt_version": "value-v2.0", "status": "ok",
    }
    try:
        db.save_analysis(conn, **base, value_result=value_result)
        row = conn.execute("SELECT value_score, value_band, relevance_score FROM analyzed_articles WHERE article_id='a1'").fetchone()
        assert tuple(row) == (0.9, "high", 0.41)
        assert conn.execute("SELECT COUNT(*) FROM article_value_scores").fetchone()[0] == 1
        db.save_analysis(conn, **base, body="新正文", value_result=None)
        row2 = conn.execute("SELECT value_score, value_band, value_score_version, relevance_score FROM analyzed_articles WHERE article_id='a1'").fetchone()
        assert row2["value_score"] is None and row2["value_band"] is None and row2["value_score_version"] is None
        assert row2["relevance_score"] == 0.41  # 旧 relevance 口径不被改动
        assert conn.execute("SELECT COUNT(*) FROM article_value_scores").fetchone()[0] == 0
    finally:
        conn.close()
