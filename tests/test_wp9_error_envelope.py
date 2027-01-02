"""WP9 统一错误信封：旧顶层兼容 + additive error 对象 + Retry-After 头体一致。"""

from __future__ import annotations

import sqlite3

import pytest
from fastapi.testclient import TestClient

import app.main as main_mod
from app import auth, db
from app.jobs import JobQueueFull
from app.llm import LLMBudgetExceeded
from app.main import create_app
from app.settings import load_settings

API_KEY = {"X-API-Key": "secret"}
PASSWORD = "Aa1!aaaa"


@pytest.fixture()
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("INSIGHT_API_KEY", "secret")
    monkeypatch.setenv("INSIGHT_ADMIN_PASSWORD", "")
    for name in (
        "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY",
        "http_proxy", "https_proxy", "all_proxy", "no_proxy",
    ):
        monkeypatch.delenv(name, raising=False)
    app = create_app(load_settings())
    with TestClient(app) as c:
        yield c


def _create_user(client, username, *, role="user"):
    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        return auth.create_user(
            conn,
            username=username,
            password=PASSWORD,
            display_name=username,
            department="测试部",
            role=role,
        )
    finally:
        conn.close()


def _login(client, username, password=PASSWORD):
    resp = client.post("/v1/auth/login", json={"username": username, "password": password})
    assert resp.status_code == 200, resp.text
    return {"Authorization": f"Bearer {resp.json()['data']['token']}"}


def _assert_error(
    resp,
    *,
    status,
    code,
    machine,
    retryable,
    retry_after=None,
):
    assert resp.status_code == status, resp.text
    body = resp.json()
    assert body["code"] == code
    assert body["data"] is None
    assert "details" in body
    assert body["msg"]
    err = body["error"]
    assert err["code"] == machine
    assert err["status"] == status
    assert err["message"] == body["msg"]
    assert err["retryable"] is retryable
    assert "details" in err
    assert "Traceback" not in resp.text
    if retry_after is None:
        assert "retry_after_seconds" not in err
        assert "retry_after_at" not in err
        assert "Retry-After" not in resp.headers
    else:
        assert err["retry_after_seconds"] == retry_after
        assert err["retry_after_at"].endswith("Z")
        assert resp.headers.get("Retry-After") == str(retry_after)
    return body


def test_auth_route_and_validation_error_envelopes(client):
    _assert_error(
        client.get("/v1/schemas"),
        status=401,
        code=40101,
        machine="unauthorized",
        retryable=False,
    )
    _assert_error(
        client.get("/v1/does-not-exist", headers=API_KEY),
        status=404,
        code=40400,
        machine="not_found",
        retryable=False,
    )
    _assert_error(
        client.post("/v1/schemas", headers=API_KEY),
        status=405,
        code=40501,
        machine="method_not_allowed",
        retryable=False,
    )
    bad = client.get("/v1/articles", params={"limit": "abc"}, headers=API_KEY)
    body = _assert_error(
        bad,
        status=422,
        code=42201,
        machine="validation_error",
        retryable=False,
    )
    assert body["details"] == body["error"]["details"]
    assert body["details"]
    for item in body["details"]:
        assert set(item) == {"loc", "msg", "type"}

    # 校验 details 不得把用户提交的密码值/input 回显出来。
    login_bad = client.post(
        "/v1/auth/login", json={"username": "x", "password": 987654321}
    )
    _assert_error(
        login_bad,
        status=422,
        code=42201,
        machine="validation_error",
        retryable=False,
    )
    assert "987654321" not in login_bad.text
    assert "input" not in login_bad.text


def test_permission_resource_and_conflict_machine_codes(client):
    _create_user(client, "normal")
    normal_headers = _login(client, "normal")
    _assert_error(
        client.get("/v1/admin/users", headers=normal_headers),
        status=403,
        code=40301,
        machine="permission",
        retryable=False,
    )

    assert client.post("/v1/analyze", params={"limit": 4}, headers=API_KEY).status_code == 200
    _assert_error(
        client.get("/v1/articles/notexist/checklist", headers=API_KEY),
        status=404,
        code=40401,
        machine="article_not_found",
        retryable=False,
    )
    _assert_error(
        client.get("/v1/articles/c3a2e5f4d9b06c73/checklist", headers=API_KEY),
        status=404,
        code=40402,
        machine="checklist_not_found",
        retryable=False,
    )
    _assert_error(
        client.post("/v1/articles/c3a2e5f4d9b06c73/checklist", headers=API_KEY),
        status=409,
        code=40902,
        machine="checklist_not_applicable",
        retryable=False,
    )
    _assert_error(
        client.get("/v1/jobs/missing-job", headers=API_KEY),
        status=404,
        code=40403,
        machine="job_not_found",
        retryable=False,
    )
    _assert_error(
        client.post("/v1/jobs/missing-job/resume", headers=API_KEY),
        status=404,
        code=40403,
        machine="job_not_found",
        retryable=False,
    )

    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "INSERT INTO analysis_jobs (id, status, payload, created_at)"
            " VALUES ('failed-job', 'failed', '{}', '2026-01-01 00:00:00')"
        )
        conn.commit()
    finally:
        conn.close()
    _assert_error(
        client.post("/v1/jobs/failed-job/resume", headers=API_KEY),
        status=409,
        code=40903,
        machine="job_not_resumable",
        retryable=False,
    )


def test_llm_pause_and_job_queue_retry_after_header_matches_body(client, monkeypatch):
    def paused(*args, **kwargs):
        raise LLMBudgetExceeded(
            "预算保护已阻止请求（budget_pricing_missing）",
            status="budget_rejected",
            reason="budget_pricing_missing",
        )

    monkeypatch.setattr(main_mod, "analyze_batch", paused)
    resp = client.post("/v1/analyze", params={"limit": 1}, headers=API_KEY)
    body = _assert_error(
        resp,
        status=503,
        code=50301,
        machine="llm_paused",
        retryable=True,
        retry_after=60,
    )
    assert "budget_pricing_missing" in body["msg"]

    def full(**kwargs):
        raise JobQueueFull("queue full")

    monkeypatch.setattr(client.app.state.jobs, "submit", full)
    resp = client.post("/v1/jobs", json={"limit": 1}, headers=API_KEY)
    _assert_error(
        resp,
        status=429,
        code=42901,
        machine="too_many_jobs",
        retryable=True,
        retry_after=2,
    )


def test_login_rate_limited_has_no_retry_after(client, monkeypatch):
    monkeypatch.setattr(main_mod, "LOGIN_MAX_FAILURES_PER_IP", 0)
    resp = client.post("/v1/auth/login", json={"username": "nobody", "password": "x"})
    _assert_error(
        resp,
        status=429,
        code=42901,
        machine="rate_limited",
        retryable=False,
    )


def test_db_readonly_and_busy_map_to_503(client, monkeypatch):
    from app import jobs as jobs_mod

    def readonly(*args, **kwargs):
        raise sqlite3.OperationalError("attempt to write a readonly database")

    monkeypatch.setattr(jobs_mod.db, "create_analysis_job", readonly)
    resp = client.post("/v1/jobs", json={"limit": 1}, headers=API_KEY)
    body = _assert_error(
        resp,
        status=503,
        code=50301,
        machine="db_readonly",
        retryable=False,
        retry_after=60,
    )
    assert "readonly" not in body["msg"].lower()
    assert "sqlite" not in resp.text.lower()

    def busy(*args, **kwargs):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(jobs_mod.db, "create_analysis_job", busy)
    resp = client.post("/v1/jobs", json={"limit": 1}, headers=API_KEY)
    _assert_error(
        resp,
        status=503,
        code=50301,
        machine="db_busy",
        retryable=True,
        retry_after=1,
    )


def test_unhandled_exception_is_safe_500_envelope(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("INSIGHT_API_KEY", "secret")
    app = create_app(load_settings())

    @app.get("/v1/_wp9_boom")
    def boom():
        raise RuntimeError("secret-stack-probe /internal/path")

    with TestClient(app, raise_server_exceptions=False) as c:
        resp = c.get("/v1/_wp9_boom", headers=API_KEY)
    _assert_error(
        resp,
        status=500,
        code=50001,
        machine="internal_error",
        retryable=True,
    )
    assert "secret-stack-probe" not in resp.text
    assert "/internal/path" not in resp.text


def test_legacy_top_level_envelope_is_preserved_and_error_added(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("INSIGHT_API_KEY", "secret")
    app = create_app(load_settings())

    @app.get("/v1/_wp9_legacy")
    def legacy():
        from starlette.responses import JSONResponse

        return JSONResponse(
            status_code=409,
            content={"code": 40902, "msg": "旧客户端文案", "data": {"reason": "x"}},
        )

    with TestClient(app) as c:
        resp = c.get("/v1/_wp9_legacy", headers=API_KEY)
    assert resp.status_code == 409
    body = resp.json()
    assert body["code"] == 40902
    assert body["msg"] == "旧客户端文案"
    assert body["data"] == {"reason": "x"}
    assert body["error"]["code"] == "checklist_not_applicable"
    assert body["error"]["status"] == 409
    assert body["error"]["retryable"] is False


def test_non_json_error_uses_safe_bounded_message(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("INSIGHT_API_KEY", "secret")
    app = create_app(load_settings())

    from starlette.responses import PlainTextResponse

    @app.get("/v1/_wp9_plain_boom")
    def plain_boom():
        return PlainTextResponse(
            "Traceback (most recent call last): secret-token /srv/internal/path " * 80,
            status_code=502,
            media_type="text/plain",
        )

    with TestClient(app) as c:
        resp = c.get("/v1/_wp9_plain_boom", headers=API_KEY)
    assert resp.status_code == 502
    body = resp.json()
    assert body["code"] == 50201
    assert body["msg"] == "上游服务暂时不可用"
    assert body["error"]["code"] == "upstream_error"
    assert body["error"]["message"] == "上游服务暂时不可用"
    assert body["error"]["retryable"] is True
    assert len(body["msg"]) < 64
    assert "Traceback" not in resp.text
    assert "secret-token" not in resp.text
    assert "/srv/internal" not in resp.text


def test_all_401_responses_include_www_authenticate_bearer(client):
    _create_user(client, "login-user")
    unknown = client.post(
        "/v1/auth/login", json={"username": "nobody", "password": "wrong-password"}
    )
    _assert_error(
        unknown,
        status=401,
        code=40101,
        machine="unauthorized",
        retryable=False,
    )
    assert unknown.headers.get("WWW-Authenticate") == "Bearer"

    wrong = client.post(
        "/v1/auth/login", json={"username": "login-user", "password": "wrong-password"}
    )
    _assert_error(
        wrong,
        status=401,
        code=40101,
        machine="unauthorized",
        retryable=False,
    )
    assert wrong.headers.get("WWW-Authenticate") == "Bearer"

    # _current_user 抛出的 401（服务 key 访问需登录端点）同样带挑战头。
    service_only = client.post(
        "/v1/me/favorites/batch-delete",
        json={"article_ids": ["x"]},
        headers=API_KEY,
    )
    _assert_error(
        service_only,
        status=401,
        code=40101,
        machine="unauthorized",
        retryable=False,
    )
    assert service_only.headers.get("WWW-Authenticate") == "Bearer"


