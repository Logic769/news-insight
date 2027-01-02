"""End-to-end run against the bundled fixtures (no network, no LLM)."""

from __future__ import annotations

import pytest

from app import db
from app.pipeline import analyze_batch
from app.settings import load_settings


@pytest.fixture()
def settings(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    return load_settings()


def test_demo_batch_tags_and_extracts(settings):
    result = analyze_batch(settings, limit=4)
    assert result["mode"] == "demo"
    assert result["analyzed"] == 4 and result["errors"] == 0

    conn = db.connect(settings.db_path)
    try:
        # 绝对日期：2026年4月20日
        row = db.get_article(conn, "a1f0c3e2b7d94a51")
        assert row is not None
        assert row["category"] == "project_application"
        assert set(row["extractions"]) == {"project_application"}
        assert row["extractions"]["project_application"]["deadline"]["value"] == "2026-04-20"
        assert row["extractions"]["project_application"]["funding_amount"]["value"] == "500万元"

        # 相对日期：自发布之日起30日内，基准取 published_at_utc=2026-03-05
        row2 = db.get_article(conn, "b2e1d4f3c8a95b62")
        assert row2["category"] == "project_application"
        assert set(row2["extractions"]) == {"project_application"}
        assert row2["extractions"]["project_application"]["deadline"]["value"] == "2026-04-04"

        # 非申报文章不触发抽取
        row3 = db.get_article(conn, "c3a2e5f4d9b06c73")
        assert "project_application" not in row3["extractions"]
        assert row3["extractions"] == {}
        # 央行降准不属于 5 大类 → other；兜底类不做语义打标，但规则引擎仍保住行业标签
        assert row3["category"] == "other"
        assert row3["category_engine"] == "rules"
        assert {t["tag"] for t in row3["tags"]} & {"finance", "policy_release"}
        assert all(t["engine"] == "rules" for t in row3["tags"]), "兜底类不应产生 LLM 标签"

        # 语义相关性在分类之后独立打分；无 LLM 时走规则引擎，other 类也必须落分
        for article in (row, row2, row3):
            assert article["relevance_score"] is not None
            assert 0.0 <= article["relevance_score"] <= 1.0
            assert article["relevance_engine"] == "rules"
            assert "分类先验" in article["relevance_reason"]
        assert "分类先验0.95" in row["relevance_reason"]
        assert "分类先验0.20" in row3["relevance_reason"]
        assert row["relevance_score"] > row3["relevance_score"]

        # 截止时间查询
        rows = db.list_extractions(conn, schema_id="project_application", field=None,
                                   due_before="2026-04-10", limit=10)
        assert [r["article_id"] for r in rows] == ["b2e1d4f3c8a95b62"]
    finally:
        conn.close()


def test_rerun_skips_already_analyzed(settings):
    analyze_batch(settings, limit=4)
    second = analyze_batch(settings, limit=4)
    assert second["analyzed"] == 0 and second["skipped"] == 4

    forced = analyze_batch(settings, limit=4, force=True)
    assert forced["analyzed"] == 4


def test_field_and_due_before_are_orthogonal(settings):
    """field 与 due_before 同时传入时不能变成 e.field=A AND e.field=B 的恒空条件。"""
    analyze_batch(settings, limit=4)
    conn = db.connect(settings.db_path)
    try:
        same = db.list_extractions(
            conn, schema_id="project_application", field="deadline",
            due_before="2026-04-10", limit=10,
        )
        assert [r["article_id"] for r in same] == ["b2e1d4f3c8a95b62"]

        other = db.list_extractions(
            conn, schema_id="project_application", field="materials",
            due_before="2026-04-10", limit=10,
        )
        assert other == []
    finally:
        conn.close()


def test_empty_body_is_not_persisted(settings, monkeypatch):
    """详情没拿到时按失败处理：不入库，next run 才能重试（否则结论被永久定档）。"""
    import app.pipeline as pipeline
    from app.news_client import NewsArticle

    article = NewsArticle(
        id="deadbeefdeadbeef",
        source="demo",
        url="https://example.com/a.html",
        title="只有标题的新闻",
        published_at="2026-03-05 09:30:00",
        published_at_utc="2026-03-05 01:30:00",
        timezone="Asia/Shanghai",
        content="",
        raw_content=None,
        content_length=0,
        updated_at=None,
    )

    class FakeClient:
        def __init__(self, _settings):
            pass

        def list_articles(self, limit, offset=0):
            return [article], "live"

        def hydrate_bodies(self, articles, mode):
            for art in articles:
                art.body_ok = False
            return articles

        def close(self):
            pass

    monkeypatch.setattr(pipeline, "NewsClient", FakeClient)
    result = pipeline.analyze_batch(settings, limit=1)
    assert result["analyzed"] == 0
    assert result["errors"] == 1

    conn = db.connect(settings.db_path)
    try:
        assert db.is_analyzed(conn, article.id) is False
    finally:
        conn.close()


def test_one_bad_article_does_not_sink_batch(settings, monkeypatch):
    import app.pipeline as pipeline

    real = pipeline.tag_article
    calls = {"n": 0}

    def flaky(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("boom")
        return real(*args, **kwargs)

    monkeypatch.setattr(pipeline, "tag_article", flaky)
    result = pipeline.analyze_batch(settings, limit=4)
    assert result["errors"] == 1
    assert result["analyzed"] == 3


def test_failed_commit_records_only_committed_count(settings, monkeypatch):
    """中途提交失败时，runs.analyzed 只能记已 COMMIT 的篇数，不能把回滚掉的算进去。"""
    from dataclasses import replace

    import app.pipeline as pipeline

    class FlakyCommitConnection:
        def __init__(self, conn, fail_on: int):
            self._conn = conn
            self._commits = 0
            self._fail_on = fail_on

        def __getattr__(self, name):
            return getattr(self._conn, name)

        def commit(self):
            self._commits += 1
            if self._commits == self._fail_on:
                self._fail_on = 0
                raise RuntimeError("commit boom")
            return self._conn.commit()

    real_connect = db.connect
    holder = {}
    # Create schema before installing the flaky wrapper: init_db itself now
    # performs migration/norm-version commits that would shift the counter.
    db.init_db(settings.db_path)
    monkeypatch.setattr(pipeline.db, "init_db", lambda _path: None)

    def connect(path):
        wrapper = FlakyCommitConnection(real_connect(path), fail_on=4)
        holder["conn"] = wrapper
        return wrapper

    monkeypatch.setattr(pipeline.db, "connect", connect)
    crash_settings = replace(settings, analyze_write_batch=1)
    with pytest.raises(RuntimeError, match="commit boom"):
        pipeline.analyze_batch(crash_settings, limit=4)

    conn = real_connect(crash_settings.db_path)
    try:
        row = conn.execute("select analyzed from runs order by id desc limit 1").fetchone()
        assert row is not None and row["analyzed"] == 1
        assert conn.execute("select count(*) from analyzed_articles").fetchone()[0] == 1
    finally:
        conn.close()


def test_auto_fallback_reason_lands_in_run_detail(settings, monkeypatch):
    """auto 模式回退演示数据时，runs.detail 要能看出回退原因。"""
    from dataclasses import replace

    import app.pipeline as pipeline

    class FakeClient:
        fallback_reason = "连接超时"

        def __init__(self, _settings):
            pass

        def list_articles(self, limit, offset=0):
            return [], "demo"

        def hydrate_bodies(self, articles, mode):
            return articles

        def close(self):
            pass

    monkeypatch.setattr(pipeline, "NewsClient", FakeClient)
    auto = replace(settings, news_source_mode="auto")
    pipeline.analyze_batch(auto, limit=1)

    conn = db.connect(auto.db_path)
    try:
        row = conn.execute("select detail from runs order by id desc limit 1").fetchone()
        assert row is not None and "连接超时" in (row["detail"] or "")
    finally:
        conn.close()


def _scripted_combined_llm(calls, *, combined_payload=None):
    """按 system prompt 分派的假 LLM；可统计分类调用次数、验证后续阶段仍执行。"""
    from app.extraction import SYSTEM_PROMPT as EXTRACT_SYSTEM_PROMPT
    from app.relevance import RELEVANCE_SYSTEM_PROMPT
    from app.tagging import CLASSIFY_SYSTEM_PROMPT
    from app.tagging import SYSTEM_PROMPT as TAG_SYSTEM_PROMPT

    payload = combined_payload or {
        "category": {"id": "project_application", "confidence": 0.92, "evidence": "申报通知"},
        "industry": {"id": "new_energy", "confidence": 0.81, "evidence": "光伏储能"},
    }

    class ScriptedLLM:
        available = True

        def chat_json(self, system, user, **kwargs):
            calls.append((system, user))
            if system == CLASSIFY_SYSTEM_PROMPT:
                return payload
            if system == RELEVANCE_SYSTEM_PROMPT:
                return {"score": 88, "reason": "高度相关"}
            if system == TAG_SYSTEM_PROMPT:
                return {"tags": [{"id": "project_application", "confidence": 0.9, "evidence": "申报"}]}
            if system == EXTRACT_SYSTEM_PROMPT:
                return {"fields": {}}
            return {
                "value_score": 85,
                "category_fit": 90,
                "suggested_category": "project_application",
                "reason": "价值较高",
                "evidence": "申报条件",
            }

        def close(self):
            pass

    return ScriptedLLM()


def test_analyze_one_combined_classification_one_call_and_downstream_order(settings):
    from types import SimpleNamespace

    import app.pipeline as pipeline
    from app.extraction import SYSTEM_PROMPT as EXTRACT_SYSTEM_PROMPT
    from app.extraction import load_schemas
    from app.relevance import RELEVANCE_SYSTEM_PROMPT
    from app.tagging import (
        CATEGORY_SYSTEM_PROMPT,
        CLASSIFY_SYSTEM_PROMPT,
        INDUSTRY_SYSTEM_PROMPT,
        load_categories,
        load_industries,
        load_vocab,
    )
    from app.tagging import SYSTEM_PROMPT as TAG_SYSTEM_PROMPT

    _, tags = load_vocab(settings.vocab_dir)
    _, categories = load_categories(settings.vocab_dir)
    _, industries = load_industries(settings.vocab_dir)
    schemas = load_schemas(settings.vocab_dir / "schemas")
    calls = []
    llm = _scripted_combined_llm(calls)
    art = SimpleNamespace(
        id="combo1",
        source="demo",
        url="https://example.com/1",
        title="关于申报光伏储能项目的通知",
        body="申报条件明确，截止时间为2026年4月20日。" * 5,
        published_at="2026-03-05 09:30:00",
        published_at_utc="2026-03-05 01:30:00",
        body_ok=True,
    )

    result = pipeline._analyze_one(settings, llm, tags, schemas, art, categories, industries)
    assert result.error is None
    assert result.category == "project_application"
    assert result.category_confidence == 0.92
    assert result.category_engine == "llm"
    assert result.industry == "new_energy"
    assert result.industry_confidence == 0.81
    assert result.industry_engine == "llm"
    # 分类只调用一次，且没有退化成旧的两条独立分类提示词
    assert sum(1 for s, _ in calls if s == CLASSIFY_SYSTEM_PROMPT) == 1
    assert all(s not in (CATEGORY_SYSTEM_PROMPT, INDUSTRY_SYSTEM_PROMPT) for s, _ in calls)
    # 后续 relevance -> 类内打标 -> 抽取 -> 价值分 的顺序与分类先验保持不变
    assert calls[0][0] == CLASSIFY_SYSTEM_PROMPT
    assert calls[1][0] == RELEVANCE_SYSTEM_PROMPT
    assert "分类提示：project_application" in calls[1][1]
    assert calls[2][0] == TAG_SYSTEM_PROMPT
    assert calls[3][0] == EXTRACT_SYSTEM_PROMPT
    value_prompts = [
        s
        for s, _ in calls
        if s
        not in (
            CLASSIFY_SYSTEM_PROMPT,
            RELEVANCE_SYSTEM_PROMPT,
            TAG_SYSTEM_PROMPT,
            EXTRACT_SYSTEM_PROMPT,
        )
    ]
    assert len(value_prompts) == 1, "价值分 v2 仍应执行一次"
    assert result.tag_engine == "llm"
    assert [h.tag_id for h in result.hits] == ["project_application"]
    assert result.relevance_engine == "llm" and result.relevance_score == 0.88
    assert [r.schema_id for r in result.results] == ["project_application"]
    assert result.value_result is not None and result.value_result["engine"] == "llm"


def test_analyze_batch_combined_classification_persists_both_dimensions(settings, monkeypatch):
    import threading

    import app.pipeline as pipeline
    from app.tagging import CATEGORY_SYSTEM_PROMPT, CLASSIFY_SYSTEM_PROMPT, INDUSTRY_SYSTEM_PROMPT

    calls = []
    lock = threading.Lock()
    scripted = _scripted_combined_llm([])

    class FakeLLM:
        available = True

        def __init__(self, _settings):
            pass

        def chat_json(self, system, user, **kwargs):
            with lock:
                calls.append((system, user))
            return scripted.chat_json(system, user, **kwargs)

        def close(self):
            pass

    monkeypatch.setattr(pipeline, "LLMClient", FakeLLM)
    result = analyze_batch(settings, limit=4, concurrency=1)
    assert result["mode"] == "demo"
    assert result["analyzed"] == 4 and result["errors"] == 0
    assert sum(1 for s, _ in calls if s == CLASSIFY_SYSTEM_PROMPT) == 4
    assert not [s for s, _ in calls if s in (CATEGORY_SYSTEM_PROMPT, INDUSTRY_SYSTEM_PROMPT)]

    conn = db.connect(settings.db_path)
    try:
        rows = conn.execute(
            "SELECT category, category_confidence, category_engine, industry,"
            " industry_confidence, industry_engine, tag_engine, relevance_engine, value_engine"
            " FROM analyzed_articles ORDER BY article_id"
        ).fetchall()
    finally:
        conn.close()
    assert len(rows) == 4
    for row in rows:
        assert row["category"] == "project_application"
        assert row["category_confidence"] == 0.92
        assert row["category_engine"] == "llm"
        assert row["industry"] == "new_energy"
        assert row["industry_confidence"] == 0.81
        assert row["industry_engine"] == "llm"
        assert row["tag_engine"] == "llm"
        assert row["relevance_engine"] == "llm"
        assert row["value_engine"] == "llm"


def test_analyze_one_single_dimension_uses_legacy_paths_and_keeps_stored_category(settings, monkeypatch):
    from types import SimpleNamespace

    import app.pipeline as pipeline
    from app.extraction import load_schemas
    from app.tagging import (
        CategoryHit,
        ClassificationHit,
        IndustryHit,
        load_categories,
        load_industries,
        load_vocab,
    )

    _, tags = load_vocab(settings.vocab_dir)
    _, categories = load_categories(settings.vocab_dir)
    _, industries = load_industries(settings.vocab_dir)
    schemas = load_schemas(settings.vocab_dir / "schemas")
    calls = {"article": 0, "industry": 0, "combo": 0}

    def fake_article(*_args, **_kwargs):
        calls["article"] += 1
        return CategoryHit("project_application", 0.9, "申报", "llm")

    def fake_industry(*_args, **_kwargs):
        calls["industry"] += 1
        return IndustryHit("new_energy", 0.8, "光伏", "llm")

    def fake_combo(*_args, **_kwargs):
        calls["combo"] += 1
        return ClassificationHit(
            CategoryHit("project_application", 0.9, "申报", "llm"),
            IndustryHit("new_energy", 0.8, "光伏", "llm"),
        )

    monkeypatch.setattr(pipeline, "classify_article", fake_article)
    monkeypatch.setattr(pipeline, "classify_industry", fake_industry)
    monkeypatch.setattr(pipeline, "classify_article_and_industry", fake_combo)
    llm = SimpleNamespace(available=False)
    body = "支持光伏产业发展。" * 10

    cat_only = SimpleNamespace(
        id="cat1",
        title="关于支持光伏产业发展的通知",
        body=body,
        published_at_utc=None,
        published_at=None,
        body_ok=True,
        stored_category="industry_policy",
    )
    result_cat = pipeline._analyze_one(settings, llm, tags, schemas, cat_only, categories, ())
    assert calls == {"article": 1, "industry": 0, "combo": 0}
    assert result_cat.category == "project_application"
    assert result_cat.category_confidence == 0.9
    assert result_cat.industry == "" and result_cat.industry_engine == ""

    ind_only = SimpleNamespace(
        id="ind1",
        title="关于支持光伏产业发展的通知",
        body=body,
        published_at_utc=None,
        published_at=None,
        body_ok=True,
        stored_category="industry_policy",
    )
    result_ind = pipeline._analyze_one(settings, llm, tags, schemas, ind_only, (), industries)
    assert calls == {"article": 1, "industry": 1, "combo": 0}
    assert result_ind.category == "industry_policy"
    assert result_ind.category_confidence is None
    assert result_ind.category_engine == ""
    assert result_ind.industry == "new_energy"
    assert result_ind.industry_confidence == 0.8
    assert result_ind.industry_engine == "llm"
    assert [r.schema_id for r in result_ind.results] == ["industry_policy"]

    both = SimpleNamespace(
        id="both1",
        title="关于支持光伏产业发展的通知",
        body=body,
        published_at_utc=None,
        published_at=None,
        body_ok=True,
    )
    result_both = pipeline._analyze_one(settings, llm, tags, schemas, both, categories, industries)
    assert calls == {"article": 1, "industry": 1, "combo": 1}
    assert result_both.category == "project_application"
    assert result_both.industry == "new_energy"
