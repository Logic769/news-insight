"""受控行业分类：词表、规则/LLM 分类、落库与回填、接口过滤。"""

from __future__ import annotations

import logging
import sqlite3
from dataclasses import replace

import pytest
from fastapi.testclient import TestClient

from app import backfill_industries as bi
from app import db
from app.llm import LLMError
from app.main import create_app
from app.settings import load_settings
from app.tagging import (
    CATEGORY_SYSTEM_PROMPT,
    CLASSIFY_SYSTEM_PROMPT,
    FALLBACK_CATEGORY,
    FALLBACK_INDUSTRY,
    INDUSTRY_SYSTEM_PROMPT,
    CategoryHit,
    IndustryHit,
    category_with_rules,
    classify_article_and_industry,
    classify_industry,
    industry_with_llm,
    industry_with_rules,
    load_categories,
    load_industries,
)


def _conn() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.executescript(db.SCHEMA_SQL)
    return conn


def _seed(
    conn: sqlite3.Connection,
    article_id: str,
    *,
    title: str,
    body: str = "",
    industry: str | None = None,
) -> None:
    conn.execute(
        "INSERT INTO analyzed_articles"
        " (article_id, source, url, title, published_at, content_length,"
        "  body, category, category_confidence, category_engine, industry,"
        "  tag_engine, extract_engine, analyzed_at)"
        " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            article_id,
            "svc",
            f"https://example.com/{article_id}",
            title,
            "2026-11-01 00:00:00",
            len(body),
            body,
            "other",
            0.9,
            "rules",
            industry,
            "rules",
            "rules",
            "2026-11-02 00:00:00",
        ),
    )
    conn.commit()


class _FakeLLM:
    def __init__(self, payload):
        self.payload = payload
        self.available = True

    def chat_json(self, *_args, **_kwargs):
        if isinstance(self.payload, Exception):
            raise self.payload
        return self.payload


def test_load_industries_returns_ten_controlled_options(tmp_path):
    payload, industries = load_industries(load_settings().vocab_dir)
    assert payload["version"] == 1
    assert len(industries) == 10
    ids = [item.id for item in industries]
    assert FALLBACK_INDUSTRY in ids
    assert len(set(ids)) == 10

    _, missing = load_industries(tmp_path / "empty")
    assert missing == []


def test_industry_with_rules_prefers_title_and_falls_back_to_other():
    _, industries = load_industries(load_settings().vocab_dir)
    hit = industry_with_rules(industries, "关于光伏储能项目申报的通知", "", body_chars=2000)
    assert hit.industry_id == "new_energy"
    assert hit.engine == "rules"
    assert 0.3 < hit.confidence <= 0.95

    fallback = industry_with_rules(industries, "今天天气不错", "没有行业词", body_chars=2000)
    assert fallback.industry_id == FALLBACK_INDUSTRY
    assert fallback.confidence == 0.0


def test_industry_with_llm_drops_out_of_vocabulary_id():
    _, industries = load_industries(load_settings().vocab_dir)
    hit = industry_with_llm(
        _FakeLLM({"industry": "aerospace", "confidence": 0.9, "evidence": "火箭"}),
        industries,
        "某型号火箭首飞",
        "",
        body_chars=100,
    )
    assert hit.industry_id == FALLBACK_INDUSTRY
    assert hit.confidence == 0.0

    good = industry_with_llm(
        _FakeLLM({"industry": "new_materials", "confidence": 1.7, "evidence": "碳纤维"}),
        industries,
        "碳纤维材料量产",
        "",
        body_chars=100,
    )
    assert good.industry_id == "new_materials"
    assert good.confidence == 1.0


def test_classify_industry_falls_back_to_rules_when_llm_fails():
    settings = load_settings()
    _, industries = load_industries(settings.vocab_dir)
    hit = classify_industry(
        settings, _FakeLLM(LLMError("boom")), industries, "生物医药产业园开园", ""
    )
    assert hit.industry_id == "biomedicine"
    assert hit.engine == "rules"


class _RecordingLLM:
    def __init__(self, payload, *, available=True):
        self.payload = payload
        self.available = available
        self.calls = []

    def chat_json(self, system, user, **kwargs):
        self.calls.append((system, user))
        if isinstance(self.payload, Exception):
            raise self.payload
        return self.payload


def _combo_vocab():
    settings = load_settings()
    _, categories = load_categories(settings.vocab_dir)
    _, industries = load_industries(settings.vocab_dir)
    return settings, categories, industries


def test_combined_classification_single_llm_call_and_both_dimensions():
    settings, categories, industries = _combo_vocab()
    llm = _RecordingLLM(
        {
            "category": {
                "id": "project_application",
                "confidence": 0.9,
                "evidence": "申报通知",
            },
            "industry": {"id": "new_energy", "confidence": 0.8, "evidence": "光伏储能"},
        }
    )
    combo = classify_article_and_industry(
        settings,
        llm,
        categories,
        industries,
        "关于申报光伏储能项目的通知",
        "支持光伏储能项目建设。",
    )
    assert len(llm.calls) == 1
    system, prompt = llm.calls[0]
    assert system == CLASSIFY_SYSTEM_PROMPT
    assert "可选大类" in prompt and "可选行业" in prompt
    assert "project_application" in prompt and "new_energy" in prompt
    assert prompt.count("新闻标题：") == 1
    assert prompt.count("<article>") == 1
    assert combo.category == CategoryHit("project_application", 0.9, "申报通知", "llm")
    assert combo.industry == IndustryHit("new_energy", 0.8, "光伏储能", "llm")


def test_combined_classification_truncates_body_by_settings():
    settings = replace(load_settings(), tag_body_chars=8)
    _, categories = load_categories(settings.vocab_dir)
    _, industries = load_industries(settings.vocab_dir)
    llm = _RecordingLLM(
        {
            "category": {"id": "other", "confidence": 0.2, "evidence": ""},
            "industry": {"id": "other", "confidence": 0.2, "evidence": ""},
        }
    )
    classify_article_and_industry(
        settings,
        llm,
        categories,
        industries,
        "标题",
        "KEEP1234" + "TAILMARKER" * 20,
    )
    prompt = llm.calls[0][1]
    assert "KEEP1234" in prompt
    assert "TAILMARKER" not in prompt


def test_combined_invalid_id_only_falls_back_its_own_dimension(caplog):
    settings, categories, industries = _combo_vocab()
    llm = _RecordingLLM(
        {
            "category": {"id": "invented_category", "confidence": 0.9, "evidence": "伪造"},
            "industry": {"id": "new_energy", "confidence": 0.7, "evidence": "光伏"},
        }
    )
    with caplog.at_level(logging.WARNING, logger="news_insight.tagging"):
        combo = classify_article_and_industry(
            settings, llm, categories, industries, "光伏项目", "支持光伏"
        )
    assert len(llm.calls) == 1
    assert combo.category == CategoryHit(FALLBACK_CATEGORY, 0.0, "", "llm")
    assert combo.industry == IndustryHit("new_energy", 0.7, "光伏", "llm")
    assert any("invented_category" in r.getMessage() for r in caplog.records)

    caplog.clear()
    llm2 = _RecordingLLM(
        {
            "category": {"id": "project_application", "confidence": 0.9, "evidence": "申报"},
            "industry": {"id": "invented_industry", "confidence": 0.8, "evidence": "伪造"},
        }
    )
    with caplog.at_level(logging.WARNING, logger="news_insight.tagging"):
        combo2 = classify_article_and_industry(
            settings, llm2, categories, industries, "申报通知", "项目申报"
        )
    assert len(llm2.calls) == 1
    assert combo2.category == CategoryHit("project_application", 0.9, "申报", "llm")
    assert combo2.industry == IndustryHit(FALLBACK_INDUSTRY, 0.0, "", "llm")
    assert any("invented_industry" in r.getMessage() for r in caplog.records)


def test_combined_empty_or_missing_id_and_missing_field_are_silent_llm_fallbacks(caplog):
    settings, categories, industries = _combo_vocab()
    valid_category = {"id": "project_application", "confidence": 0.9, "evidence": "申报"}
    valid_industry = {"id": "new_energy", "confidence": 0.8, "evidence": "光伏"}
    cases = [
        (
            {"category": {"id": "", "confidence": 0.9}, "industry": valid_industry},
            CategoryHit(FALLBACK_CATEGORY, 0.0, "", "llm"),
            IndustryHit("new_energy", 0.8, "光伏", "llm"),
        ),
        (
            {"category": valid_category, "industry": {}},
            CategoryHit("project_application", 0.9, "申报", "llm"),
            IndustryHit(FALLBACK_INDUSTRY, 0.0, "", "llm"),
        ),
        (
            {"category": valid_category},
            CategoryHit("project_application", 0.9, "申报", "llm"),
            IndustryHit(FALLBACK_INDUSTRY, 0.0, "", "llm"),
        ),
        (
            {"industry": valid_industry},
            CategoryHit(FALLBACK_CATEGORY, 0.0, "", "llm"),
            IndustryHit("new_energy", 0.8, "光伏", "llm"),
        ),
    ]
    for payload, expected_category, expected_industry in cases:
        caplog.clear()
        with caplog.at_level(logging.WARNING, logger="news_insight.tagging"):
            combo = classify_article_and_industry(
                settings, _RecordingLLM(payload), categories, industries, "标题", "正文"
            )
        assert combo.category == expected_category
        assert combo.industry == expected_industry
        assert not [r for r in caplog.records if r.levelname == "WARNING"]


def test_combined_confidence_clamped_evidence_truncated_and_defaults():
    settings, categories, industries = _combo_vocab()
    long_evidence = "证" * 260
    llm = _RecordingLLM(
        {
            "category": {"id": "project_application", "confidence": 7, "evidence": long_evidence},
            "industry": {"id": "new_energy", "confidence": -2, "evidence": "据" * 240},
        }
    )
    combo = classify_article_and_industry(
        settings, llm, categories, industries, "项目申报", "光伏"
    )
    assert combo.category.confidence == 1.0
    assert combo.industry.confidence == 0.0
    assert combo.category.evidence == long_evidence[:200]
    assert len(combo.category.evidence) == 200
    assert len(combo.industry.evidence) == 200

    for bad_conf in ("not-a-number", None, []):
        llm2 = _RecordingLLM(
            {
                "category": {"id": "project_application"},
                "industry": {
                    "id": "new_energy",
                    "confidence": bad_conf,
                    "evidence": 12345,
                },
            }
        )
        combo2 = classify_article_and_industry(
            settings, llm2, categories, industries, "标题", "正文"
        )
        assert combo2.category.confidence == 0.6
        assert combo2.category.evidence == ""
        assert combo2.industry.confidence == 0.6
        assert combo2.industry.evidence == "12345"


def test_combined_non_dict_payload_and_dimension_fall_back_isolated():
    settings, categories, industries = _combo_vocab()
    for payload in (None, "oops", ["not", "dict"]):
        llm = _RecordingLLM(payload)
        combo = classify_article_and_industry(
            settings, llm, categories, industries, "标题", "正文"
        )
        assert len(llm.calls) == 1
        assert combo.category == CategoryHit(FALLBACK_CATEGORY, 0.0, "", "llm")
        assert combo.industry == IndustryHit(FALLBACK_INDUSTRY, 0.0, "", "llm")

    llm = _RecordingLLM(
        {
            "category": "project_application",
            "industry": {"id": "new_energy", "confidence": 0.75, "evidence": "光伏"},
        }
    )
    combo = classify_article_and_industry(
        settings, llm, categories, industries, "标题", "正文"
    )
    assert combo.category == CategoryHit(FALLBACK_CATEGORY, 0.0, "", "llm")
    assert combo.industry == IndustryHit("new_energy", 0.75, "光伏", "llm")

    llm2 = _RecordingLLM(
        {
            "category": {"id": "project_application", "confidence": 0.85, "evidence": "申报"},
            "industry": "new_energy",
        }
    )
    combo2 = classify_article_and_industry(
        settings, llm2, categories, industries, "标题", "正文"
    )
    assert combo2.category == CategoryHit("project_application", 0.85, "申报", "llm")
    assert combo2.industry == IndustryHit(FALLBACK_INDUSTRY, 0.0, "", "llm")


def test_combined_llm_error_uses_rules_for_both_with_single_request():
    settings, categories, industries = _combo_vocab()
    llm = _RecordingLLM(LLMError("boom"))
    title = "关于光伏储能项目申报的通知"
    body = "支持光伏储能项目建设。"
    combo = classify_article_and_industry(
        settings, llm, categories, industries, title, body
    )
    assert len(llm.calls) == 1
    assert combo.category == category_with_rules(
        categories, title, body, body_chars=settings.tag_body_chars
    )
    assert combo.industry == industry_with_rules(
        industries, title, body, body_chars=settings.tag_body_chars
    )
    assert combo.category.engine == "rules"
    assert combo.industry.engine == "rules"
    assert combo.category.category_id == "project_application"
    assert combo.industry.industry_id == "new_energy"


def test_combined_unavailable_llm_uses_rules_without_request():
    settings, categories, industries = _combo_vocab()

    class _UnavailableLLM:
        available = False

        def chat_json(self, *_args, **_kwargs):
            raise AssertionError("不可用时不应请求模型")

    title = "关于光伏储能项目申报的通知"
    body = "支持光伏储能项目建设。"
    combo = classify_article_and_industry(
        settings, _UnavailableLLM(), categories, industries, title, body
    )
    assert combo.category == category_with_rules(
        categories, title, body, body_chars=settings.tag_body_chars
    )
    assert combo.industry == industry_with_rules(
        industries, title, body, body_chars=settings.tag_body_chars
    )
    assert combo.category.engine == "rules"
    assert combo.industry.engine == "rules"


def test_combined_single_dimension_falls_back_to_legacy_path():
    settings, categories, industries = _combo_vocab()
    llm = _RecordingLLM(
        {"category": "project_application", "confidence": 0.8, "evidence": "申报"}
    )
    combo = classify_article_and_industry(
        settings, llm, categories, [], "项目申报通知", "正文"
    )
    assert len(llm.calls) == 1
    assert llm.calls[0][0] == CATEGORY_SYSTEM_PROMPT
    assert combo.category == CategoryHit("project_application", 0.8, "申报", "llm")
    assert combo.industry == IndustryHit("", 0.0, "", "none")

    llm2 = _RecordingLLM(
        {"industry": "new_energy", "confidence": 0.8, "evidence": "光伏"}
    )
    combo2 = classify_article_and_industry(
        settings, llm2, [], industries, "光伏项目", "正文"
    )
    assert len(llm2.calls) == 1
    assert llm2.calls[0][0] == INDUSTRY_SYSTEM_PROMPT
    assert combo2.category == CategoryHit("", 0.0, "", "none")
    assert combo2.industry == IndustryHit("new_energy", 0.8, "光伏", "llm")


def test_save_analysis_persists_industry_and_set_industry_does_not_overwrite():
    conn = _conn()
    db.save_analysis(
        conn,
        article_id="a1",
        source="svc",
        url="https://example.com/a1",
        title="光伏项目",
        published_at="2026-11-01 00:00:00",
        published_at_utc="2026-10-31 16:00:00",
        content_length=4,
        tag_engine="rules",
        extract_engine="rules",
        tags=(),
        extractions=(),
        category="other",
        category_confidence=0.9,
        category_engine="rules",
        industry="new_energy",
        industry_confidence=0.8,
        industry_engine="rules",
    )
    row = db.get_article(conn, "a1")
    assert row["industry"] == "new_energy"
    assert row["industry_confidence"] == 0.8
    assert row["industry_engine"] == "rules"

    assert db.set_industry(conn, article_id="a1", industry="other", confidence=0.0, engine="rules") is False
    assert db.get_article(conn, "a1")["industry"] == "new_energy"

    assert db.set_industry(conn, article_id="a2", industry="other", confidence=0.0, engine="rules") is False


def test_backfill_industries_fills_only_missing_rows(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("LLM_API_KEY", "")
    settings = load_settings()
    db.init_db(settings.db_path)
    conn = sqlite3.connect(settings.db_path)
    conn.row_factory = sqlite3.Row
    _seed(conn, "new", title="光伏储能项目并网")
    _seed(conn, "kept", title="无关新闻", industry="modern_services")
    conn.close()

    result = bi.backfill_industries(settings, limit=10, workers=2)
    assert result["scanned"] == 1
    assert result["analyzed"] == 1
    assert result["errors"] == 0
    assert result["remaining"] == 0

    conn = sqlite3.connect(settings.db_path)
    conn.row_factory = sqlite3.Row
    assert conn.execute("SELECT industry FROM analyzed_articles WHERE article_id='new'").fetchone()[0] == "new_energy"
    assert conn.execute("SELECT industry FROM analyzed_articles WHERE article_id='kept'").fetchone()[0] == "modern_services"
    conn.close()


def test_backfill_industries_rejects_negative_limit():
    settings = load_settings()
    with pytest.raises(ValueError):
        bi.backfill_industries(settings, limit=-1)


def test_search_grouped_filters_by_industry():
    conn = _conn()
    _seed(conn, "energy", title="光伏项目", industry="new_energy")
    _seed(conn, "agri", title="光伏大棚", industry="modern_agriculture")
    out = db.search_grouped(conn, raw_query="光伏", tags=[], industries=["new_energy"])
    ids = [item["article_id"] for group in out["groups"] for item in group["items"]]
    assert ids == ["energy"]

    empty = db.search_grouped(conn, raw_query="光伏", tags=[], industries=[])
    assert empty["total"] == 0


@pytest.fixture()
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("INSIGHT_API_KEY", "secret")
    app = create_app(load_settings())
    with TestClient(app) as c:
        c.post("/v1/analyze", params={"limit": 5}, headers={"X-API-Key": "secret"})
        yield c


HEADERS = {"X-API-Key": "secret"}


def test_industries_endpoint_lists_counts(client):
    resp = client.get("/v1/industries", headers=HEADERS)
    assert resp.status_code == 200
    body = resp.json()
    assert body["meta"]["total"] == 10
    assert len(body["data"]) == 10
    assert sum(item["article_count"] for item in body["data"]) == 5


def test_articles_filter_by_industry(client):
    listed = client.get("/v1/industries", headers=HEADERS).json()["data"]
    target = next(item for item in listed if item["article_count"] > 0)
    resp = client.get("/v1/articles", params={"industry": target["id"]}, headers=HEADERS)
    assert resp.status_code == 200
    body = resp.json()
    assert body["meta"]["total"] == target["article_count"]
    assert all(item["industry"] == target["id"] for item in body["data"])
