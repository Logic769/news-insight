"""回归测试：修复上一轮高危/中危审查问题（日期、清洗、权限、只读与统计）。"""
from __future__ import annotations

import datetime as dt
import json
import sqlite3
import threading
from dataclasses import replace
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from app import accounts, auth, db, html_sanitize, recommend
from app import main as mainmod
from app import pipeline as pipeline_mod
from app.checklist import _token_supported
from app.checklist_service import checklist_input_from_detail
from app.extraction import (
    ExtractSchema,
    _parse_base,
    extract_article,
    extract_with_llm,
    extract_with_rules,
    normalize_deadline,
)
from app.llm import LLMClient, LLMError
from app.lockfile import ProcessFileLock
from app.main import create_app
from app.news_client import NewsArticle
from app.search import WS_CHARS, _norm
from app.settings import load_settings


@pytest.fixture()
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("INSIGHT_API_KEY", "secret")
    for name in (
        "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY",
        "http_proxy", "https_proxy", "all_proxy", "no_proxy",
    ):
        monkeypatch.delenv(name, raising=False)
    app = create_app(load_settings())
    with TestClient(app) as c:
        yield c


def _schema() -> ExtractSchema:
    return ExtractSchema(
        schema_id="project_application",
        name="p",
        trigger_tags=("project_application",),
        fields=(
            {"name": "deadline", "type": "date", "description": "deadline"},
            {"name": "deadline_raw", "type": "string", "description": "raw"},
        ),
        category="project_application",
    )


class _StubLLM:
    def __init__(self, value, raw):
        self.value = value
        self.raw = raw

    def chat_json(self, system, user, **kwargs):
        return {"fields": {"deadline": {"value": self.value, "raw_text": self.raw, "confidence": 0.9}}}


def test_ambiguous_dates_do_not_override_model_value():
    raw = "培训时间2026年3月1日至2026年3月5日，截止时间另行通知"
    result = extract_with_llm(
        _StubLLM("2026-04-20", raw),
        _schema(),
        "通知",
        raw,
        base=dt.date(2026, 2, 1),
        body_chars=6000,
    )
    assert all(f.name != "deadline" for f in result.fields)


def test_model_date_without_text_evidence_is_downgraded_not_verified():
    raw = "详见附件"
    result = extract_with_llm(
        _StubLLM("2026-04-20", raw), _schema(), "通知", "报名详见附件，具体安排另行通知。",
        base=dt.date(2026, 2, 1), body_chars=6000,
    )
    field = next(f for f in result.fields if f.name == "deadline")
    assert field.value == "2026-04-20"
    assert field.confidence <= 0.4
    assert field.verified is False


def test_relative_date_must_be_anchored_and_handles_anchored_phrase():
    base = dt.date(2026, 3, 5)
    assert normalize_deadline("自发布之日起施行。请于5日内提交审核材料", base) is None
    assert normalize_deadline("自2026年1月1日起30日内", base) == "2026-01-31"
    assert normalize_deadline("即日起5日内", base) == "2026-03-10"
    assert normalize_deadline("发布之日起30日内", base) == "2026-04-04"
    # Non-publication event anchors must not borrow the publication date.
    assert normalize_deadline("自验收之日起30日内", base) is None


def test_month_end_allow_past_keeps_same_year():
    assert normalize_deadline("1月底", dt.date(2026, 9, 1), allow_past=True) == "2026-01-31"
    assert normalize_deadline("1月底", dt.date(2026, 9, 1)) == "2027-01-31"


def test_rules_engine_supports_month_end_and_relative_phrases():
    assert extract_with_rules(_schema(), "截止9月底。", dt.date(2026, 3, 5)).fields[0].value == "2026-09-30"
    assert extract_with_rules(_schema(), "截止下月底。", dt.date(2026, 3, 5)).fields[0].value == "2026-04-30"
    rel = extract_with_rules(_schema(), "即日起5日内提交。", dt.date(2026, 3, 5))
    assert {f.name: f.value for f in rel.fields}["deadline"] == "2026-03-10"


def test_rule_engine_month_end_honours_explicit_month():
    result = extract_with_rules(_schema(), "截止9月底。", dt.date(2026, 3, 5))
    assert {f.name: f.value for f in result.fields}["deadline"] == "2026-09-30"


def test_month_end_honours_stated_or_relative_month():
    base = dt.date(2026, 3, 5)
    assert normalize_deadline("9月底", base) == "2026-09-30"
    assert normalize_deadline("下月底", base) == "2026-04-30"


def test_relative_date_base_uses_local_wall_clock_day():
    assert _parse_base("2026-03-04 16:30:00", "2026-03-05 00:30:00") == dt.date(2026, 3, 5)


def test_rule_engine_does_not_cross_comma_into_review_range():
    result = extract_with_rules(_schema(), "申报截止后不再受理，评审时间3月1日至3月5日。", dt.date(2026, 2, 1))
    assert all(f.name != "deadline" for f in result.fields)
    ascii_result = extract_with_rules(
        _schema(), "申报截止后不再受理, 评审时间3月1日至3月5日。", dt.date(2026, 2, 1)
    )
    assert all(f.name != "deadline" for f in ascii_result.fields)


def test_explicit_full_date_wins_over_relative_phrase():
    assert (
        normalize_deadline("自发布之日起30日内，截止时间为2026年4月20日", dt.date(2026, 3, 5))
        == "2026-04-20"
    )
    # A publication date before the relative phrase must not mask the relative rule.
    assert (
        normalize_deadline("2026年3月1日发布，自发布之日起30日内", dt.date(2026, 3, 1))
        == "2026-03-31"
    )


def test_invalid_model_iso_date_is_dropped():
    result = extract_with_llm(
        _StubLLM("2026-02-30", "详见附件"), _schema(), "通知", "详见附件",
        base=dt.date(2026, 2, 1), body_chars=6000,
    )
    assert all(f.name != "deadline" for f in result.fields)


def test_extract_article_llm_error_falls_back_to_rules():
    class Failing:
        available = True

        def chat_json(self, *args, **kwargs):
            raise LLMError("gateway down")

    result = extract_article(
        SimpleNamespace(extract_body_chars=6000),
        Failing(),
        [_schema()],
        [],
        "通知",
        "申报截止时间为2026年4月20日。",
        published_at_utc="2026-03-05 01:30:00",
        published_at="2026-03-05 09:30:00",
        category="project_application",
    )
    assert result and result[0].engine == "rules"
    assert any(f.name == "deadline" for f in result[0].fields)


def test_checklist_fact_token_requires_numeric_boundary():
    assert _token_supported("2026-4-2", "2026-4-20") is False
    assert _token_supported("500元", "1500元") is False
    assert _token_supported("500元", "500万元") is False
    assert _token_supported("2026-04-20", "截止2026年4月20日") is True
    assert _token_supported("500万元", "500万元B类") is True
    assert _token_supported("01058882999", "咨询电话：010-58882999") is True
    assert _token_supported("01058882999", "咨询电话：010-5888299x") is False
    # 逐个候选号码比较：分机号不能被拼进号码；两个独立编号也不能被拼成号码。
    assert _token_supported("010-58882999", "咨询电话：010-58882999，分机123。") is True
    assert _token_supported("01058882999", "区域编号010，项目编码58882999。") is False
    # 数字边界：长编号不能被截成 12 位当成电话
    assert _token_supported("0571-58882999", "项目编号：0571588829991。") is False


def test_checklist_input_accepts_project_category_without_legacy_tag():
    detail = {
        "article_id": "x1",
        "title": "某课题验收通知",
        "category": "project_application",
        "tags": [{"tag": "planning", "confidence": 0.6}],
        "body": "正文",
        "extractions": {
            "project_application": {
                "deadline": {"value": "2026-04-20", "raw_text": "2026年4月20日", "verified": True}
            }
        },
    }
    assert checklist_input_from_detail(detail) is not None


def test_html_sanitizer_strips_active_content():
    dirty = (
        '<p class="x" onclick="bad()"><b>Hi</b><br>'
        '<a href="java&#x73;cript:alert(1)">link</a>'
        '<img src="/a.png" alt="ok" onerror="bad()">'
        '<iframe src="x">framebad</iframe></p><script>scriptbad</script>'
    )
    clean = html_sanitize.sanitize_body_html(dirty)
    assert clean == '<p><b>Hi</b><br /><a>link</a><img src="/a.png" alt="ok" /></p>'
    assert "bad" not in clean and "script" not in clean and "iframe" not in clean
    assert html_sanitize.sanitize_body_html(None) is None
    assert html_sanitize.sanitize_body_html(
        '<p>前</p><embed src="x"><p>后</p><svg />尾'
    ) == "<p>前</p><p>后</p>尾"
    assert "//evil.com" not in (html_sanitize.sanitize_body_html('<a href="//evil.com">x</a>') or "")
    # 输入里的 "/\evil.com" 运行时只有一个反斜线；断言完整输出，确保 href 被移除。
    assert html_sanitize.sanitize_body_html('<a href="/\\evil.com">x</a>') == "<a>x</a>"


def test_store_and_read_article_sanitizes_body_html(tmp_path):
    path = tmp_path / "s.db"
    db.init_db(path)
    conn = db.connect(path)
    try:
        db.save_analysis(
            conn, article_id="a1", source="s", url="u", title="t",
            published_at=None, published_at_utc=None, content_length=0,
            tag_engine="", extract_engine="", tags=[], extractions=[],
            body="正文", body_html="<p>ok<script>alert(1)</script></p>",
        )
        item = db.get_article(conn, "a1") or {}
        assert item["body_html"] == "<p>ok</p>"
        assert db.set_body_html(conn, article_id="a1", body_html="<script>x</script>") is False
    finally:
        conn.close()


def test_must_change_password_is_enforced(client):
    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        auth.create_user(conn, username="temp", password="Temp@12345", must_change_password=True)
    finally:
        conn.close()
    login = client.post("/v1/auth/login", json={"username": "temp", "password": "Temp@12345"})
    assert login.status_code == 200
    token = login.json()["data"]["token"]
    headers = {"Authorization": f"Bearer {token}"}
    assert client.get("/v1/auth/me", headers=headers).status_code == 200
    assert client.get("/v1/articles", headers=headers).status_code == 403
    changed = client.post(
        "/v1/auth/password",
        json={"current_password": "Temp@12345", "new_password": "Temp@54321"},
        headers=headers,
    )
    assert changed.status_code == 200
    assert client.get("/v1/articles", headers=headers).status_code == 200


def test_article_detail_survives_history_write_failure(client, monkeypatch):
    headers = {"X-API-Key": "secret"}
    assert client.post("/v1/analyze", params={"limit": 1}, headers=headers).status_code == 200
    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        auth.create_user(conn, username="u1", password="User@12345")
    finally:
        conn.close()
    token = client.post("/v1/auth/login", json={"username": "u1", "password": "User@12345"}).json()["data"]["token"]

    calls = []

    def boom(*args, **kwargs):
        calls.append(1)
        raise sqlite3.OperationalError("attempt to write a readonly database")

    monkeypatch.setattr(mainmod.accounts, "record_history", boom)
    resp = client.get("/v1/articles/a1f0c3e2b7d94a51", headers={"Authorization": f"Bearer {token}"})
    assert resp.status_code == 200
    assert calls


def test_checklist_post_requires_operator(client):
    headers = {"X-API-Key": "secret"}
    client.post("/v1/analyze", params={"limit": 1}, headers=headers)
    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        auth.create_user(conn, username="u2", password="User@12345", role="user")
    finally:
        conn.close()
    token = client.post("/v1/auth/login", json={"username": "u2", "password": "User@12345"}).json()["data"]["token"]
    # 尚无清单时，普通用户按需生成也要 403
    generate = client.post(
        "/v1/articles/a1f0c3e2b7d94a51/checklist",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert generate.status_code == 403
    resp = client.post(
        "/v1/articles/a1f0c3e2b7d94a51/checklist",
        json={"force": True},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert resp.status_code == 403


def test_checklist_post_reuses_existing_for_regular_user_without_operator_rights(client):
    """复用已有清单不写库也不调 LLM：普通登录用户默认 POST 应直接返回已有记录。"""
    headers = {"X-API-Key": "secret"}
    client.post("/v1/analyze", params={"limit": 1}, headers=headers)
    created = client.post("/v1/articles/a1f0c3e2b7d94a51/checklist", headers=headers)
    assert created.status_code == 200
    existing = client.get("/v1/articles/a1f0c3e2b7d94a51/checklist", headers=headers)
    assert existing.status_code == 200
    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        auth.create_user(conn, username="u3", password="User@12345", role="user")
    finally:
        conn.close()
    token = client.post(
        "/v1/auth/login", json={"username": "u3", "password": "User@12345"}
    ).json()["data"]["token"]
    reused = client.post(
        "/v1/articles/a1f0c3e2b7d94a51/checklist",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert reused.status_code == 200
    assert reused.json()["data"]["generated_at"] == existing.json()["data"]["generated_at"]
    # 真正需要生成（force）时仍要求操作员权限
    forced = client.post(
        "/v1/articles/a1f0c3e2b7d94a51/checklist",
        json={"force": True},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert forced.status_code == 403


def test_no_auth_mode_rejects_cross_site_post(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("INSIGHT_API_KEY", "")
    monkeypatch.setenv("INSIGHT_REQUIRE_AUTH", "0")
    app = create_app(load_settings())
    with TestClient(app) as c:
        resp = c.post("/v1/analyze", params={"limit": 1}, headers={"origin": "http://evil.example"})
        assert resp.status_code == 403
        # 同源与无 Origin（非浏览器客户端）仍应放行
        ok = c.post("/v1/analyze", params={"limit": 1}, headers={"origin": "http://testserver"})
        assert ok.status_code == 200


def test_admin_summary_does_not_double_count_job_runs(tmp_path):
    path = tmp_path / "s.db"
    db.init_db(path)
    conn = db.connect(path)
    try:
        now = db._now()
        conn.execute(
            "INSERT INTO analysis_jobs (id,status,payload,result,created_at,finished_at) VALUES (?,?,?,?,?,?)",
            ("j1", "succeeded", "{}", json.dumps({"run_id": 1}), now, now),
        )
        conn.execute(
            "INSERT INTO runs (id,started_at,finished_at,mode,errors) VALUES (?,?,?,?,?)",
            (1, now, now, "live", 0),
        )
        conn.execute(
            "INSERT INTO runs (id,started_at,finished_at,mode,errors) VALUES (?,?,?,?,?)",
            (2, now, now, "live", 0),
        )
        conn.commit()
        stats = accounts.admin_summary(conn, days=7)
        assert stats["jobs"]["succeeded"] == 2  # j1 + run2; run1 (job) not double-counted
    finally:
        conn.close()


def test_admin_summary_counts_partial_failed_job_as_failed_without_stealing_success(tmp_path):
    """单个快照分桶：succeeded 且 errors>0 的作业记失败，不影响同窗口其他成功作业。"""
    path = tmp_path / "s.db"
    db.init_db(path)
    conn = db.connect(path)
    try:
        now = db._now()
        conn.execute(
            "INSERT INTO analysis_jobs (id,status,payload,result,created_at,finished_at) VALUES (?,?,?,?,?,?)",
            ("ok1", "succeeded", "{}", json.dumps({"run_id": 1, "errors": 0}), now, now),
        )
        conn.execute(
            "INSERT INTO analysis_jobs (id,status,payload,result,created_at,finished_at) VALUES (?,?,?,?,?,?)",
            ("partial", "succeeded", "{}", json.dumps({"run_id": 2, "errors": 1}), now, now),
        )
        conn.execute(
            "INSERT INTO analysis_jobs (id,status,payload,result,created_at,finished_at) VALUES (?,?,?,?,?,?)",
            ("running", "running", "{}", None, now, None),
        )
        conn.commit()
        stats = accounts.admin_summary(conn, days=7)
        assert stats["jobs"] == {"succeeded": 1, "failed": 1, "running": 1}
    finally:
        conn.close()


def test_recommend_profile_weights_sum_to_one():
    total = (
        recommend._P_CONTENT + recommend._P_INDUSTRY + recommend._P_TAG
        + recommend._P_CATEGORY + recommend._P_SOURCE + recommend._P_SEMANTIC
        + recommend._P_SEARCH
    )
    assert abs(total - 1.0) < 1e-12


def test_demo_mode_llm_client_not_available():
    settings = replace(load_settings(), llm_api_key="fake-key", news_source_mode="demo")
    client = LLMClient(settings)
    try:
        assert client.available is False
    finally:
        client.close()


def test_whitespace_folding_includes_new_unicode_spaces():
    assert "\u202f" in WS_CHARS and "\u1680" in WS_CHARS and "\u205f" in WS_CHARS
    assert _norm("a\u202fb") == "ab"


def test_db_connect_accepts_early_busy_timeout(tmp_path):
    path = tmp_path / "s.db"
    db.init_db(path)
    conn = db.connect(path, busy_timeout_ms=200)
    try:
        assert conn.execute("PRAGMA busy_timeout").fetchone()[0] == 200
    finally:
        conn.close()


def test_process_file_lock_uses_explicit_data_dir(tmp_path):
    lock = ProcessFileLock(data_dir=tmp_path)
    assert lock.acquire(blocking=False)
    lock.release()
    assert (tmp_path / ".insight.analyze.lock").exists()


def test_get_preferences_get_does_not_insert(tmp_path):
    path = tmp_path / "s.db"
    db.init_db(path)
    conn = db.connect(path)
    try:
        before = conn.execute("SELECT COUNT(*) FROM user_preferences").fetchone()[0]
        prefs = accounts.get_preferences(conn, 999)
        after = conn.execute("SELECT COUNT(*) FROM user_preferences").fetchone()[0]
        assert prefs["industries"] == [] and before == after == 0
    finally:
        conn.close()


def test_analyze_batch_commits_before_blocking_on_next_llm(tmp_path, monkeypatch):
    """Serial path: the first result's transaction must be committed before the
    next LLM call blocks, so a second connection can write while it waits."""
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    settings = load_settings()
    second_started = threading.Event()
    release = threading.Event()
    calls = {"n": 0}
    lock = threading.Lock()

    def fake_analyze(settings_, llm, tags, schemas, art, categories, industries):
        with lock:
            calls["n"] += 1
            n = calls["n"]
        if n == 2:
            second_started.set()
            release.wait(timeout=10)
        return pipeline_mod._AnalysisResult(
            article=art, tag_engine="rules", category="other",
            category_engine="rules", relevance_score=0.5,
            relevance_engine="rules", relevance_reason="x",
        )

    monkeypatch.setattr(pipeline_mod, "_analyze_one", fake_analyze)
    holder: dict = {}

    def run():
        holder["result"] = pipeline_mod.analyze_batch(settings, limit=2, concurrency=1)

    worker = threading.Thread(target=run)
    worker.start()
    try:
        assert second_started.wait(timeout=10)
        conn = db.connect(settings.db_path, busy_timeout_ms=200)
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.rollback()
        finally:
            conn.close()
    finally:
        release.set()
        worker.join(timeout=15)
    assert holder["result"]["analyzed"] == 2


def test_analyze_batch_dedupes_duplicate_article_ids(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    settings = load_settings()
    article = NewsArticle(
        id="dup1", source="s", url="u", title="t", published_at=None,
        published_at_utc=None, timezone="Asia/Shanghai", content="正文",
        raw_content=None, content_length=2, updated_at=None,
    )

    class FakeClient:
        def __init__(self, _settings): pass
        def list_articles(self, limit, offset=0): return [article, article], "live"
        def hydrate_bodies(self, articles, mode): return list(articles)
        def close(self): pass

    monkeypatch.setattr(pipeline_mod, "NewsClient", FakeClient)

    def fake_analyze(settings_, llm, tags, schemas, art, categories, industries):
        return pipeline_mod._AnalysisResult(article=art, category="other", category_engine="rules")

    monkeypatch.setattr(pipeline_mod, "_analyze_one", fake_analyze)
    result = pipeline_mod.analyze_batch(settings, limit=2, concurrency=1)
    assert result["scanned"] == 1 and result["analyzed"] == 1
