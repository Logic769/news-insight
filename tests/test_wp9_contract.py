"""WP9 与冻结的 wp9-contract-v2 契约对齐检查（权威 fixture 不在时跳过）。"""

from __future__ import annotations

import json
import os
import sqlite3
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app import auth, batch_api, db, wire
from app.main import create_app
from app.settings import load_settings


def _contract_dir() -> Path:
    raw = os.environ.get("WP9_CONTRACT_DIR", "")
    if raw:
        return Path(raw)
    return (
        Path(__file__).resolve().parents[2]
        / "news"
        / "docs"
        / "implementation-reports"
        / "wp9-contract-v2"
    )


@pytest.fixture(scope="module")
def contract():
    root = _contract_dir()
    expectations_path = root / "expectations.json"
    if not expectations_path.exists():
        pytest.skip(f"wp9-contract-v2 不在本机: {root}")
    expectations = json.loads(expectations_path.read_text(encoding="utf-8"))
    return root, expectations


def test_contract_version_and_batch_limit(contract):
    _, expectations = contract
    assert expectations["contract_version"] == "2026-12-31.2"
    assert expectations["batch_delete"]["max_batch"] == batch_api.MAX_BATCH == 100


def test_error_machine_codes_match_frozen_contract(contract):
    root, expectations = contract
    for entry in expectations["errors"]:
        if entry.get("legacy_shape") != "top_level_plus_error":
            continue
        fixture = json.loads((root / entry["file"]).read_text(encoding="utf-8"))
        body = fixture["body"]
        normalized = wire.error_body(
            fixture["http_status"], body, headers=fixture.get("headers") or {}
        )
        assert normalized["code"] == entry["business_code"], entry["file"]
        assert normalized["error"]["code"] == entry["machine_code"], entry["file"]
        assert normalized["error"]["status"] == fixture["http_status"], entry["file"]
        assert normalized["error"]["retryable"] is entry["retryable"], entry["file"]
        if entry["retry_after_seconds"] is not None:
            assert (
                normalized["error"]["retry_after_seconds"]
                == entry["retry_after_seconds"]
            ), entry["file"]
            assert normalized["error"].get("retry_after_at"), entry["file"]
            header = (fixture.get("headers") or {}).get("Retry-After")
            assert header == str(entry["retry_after_seconds"]), entry["file"]
        else:
            assert "retry_after_seconds" not in normalized["error"], entry["file"]
        # 冻结契约优先级：顶层 msg/details 非空优先，error 只作缺省回填。
        assert normalized["msg"] == body["msg"], entry["file"]
        assert normalized["error"]["message"] == normalized["msg"], entry["file"]
        expected_details = (
            body.get("details")
            if body.get("details") is not None
            else body.get("error", {}).get("details")
        )
        assert normalized["details"] == expected_details, entry["file"]
        assert normalized["error"]["details"] == expected_details, entry["file"]
        assert normalized["data"] is None, entry["file"]
        assert "details" in normalized and "details" in normalized["error"], entry["file"]


def test_top_level_msg_and_details_take_priority_over_nested_error(contract):
    root, _ = contract
    fixture = json.loads((root / "error-400-msg-priority.json").read_text(encoding="utf-8"))
    normalized = wire.error_body(fixture["http_status"], fixture["body"])
    assert normalized["code"] == 40001
    assert normalized["msg"] == "顶层 msg 优先"
    assert normalized["error"]["message"] == "顶层 msg 优先"
    assert normalized["details"] is None
    assert normalized["error"]["details"] is None

    mixed = {
        "code": 42203,
        "msg": "TOP-MSG",
        "data": None,
        "details": {"top": True},
        "error": {
            "code": "batch_too_large",
            "status": 422,
            "message": "INNER-MSG",
            "details": {"inner": True},
            "retryable": False,
        },
    }
    out = wire.error_body(422, mixed)
    assert out["code"] == 42203
    assert out["msg"] == "TOP-MSG"
    assert out["details"] == {"top": True}
    assert out["error"]["message"] == "TOP-MSG"
    assert out["error"]["details"] == {"top": True}
    assert out["error"]["code"] == "batch_too_large"
    assert out["error"]["retryable"] is False


def test_legacy_shapes_still_normalize_to_envelope(contract):
    root, expectations = contract
    for entry in expectations["errors"]:
        if entry.get("legacy_shape") == "top_level_plus_error":
            continue
        fixture = json.loads((root / entry["file"]).read_text(encoding="utf-8"))
        normalized = wire.error_body(
            fixture["http_status"], fixture["body"], headers=fixture.get("headers") or {}
        )
        assert normalized["error"]["status"] == fixture["http_status"], entry["file"]
        assert normalized["error"]["retryable"] is entry["retryable"], entry["file"]
        assert normalized["msg"], entry["file"]
        if entry.get("business_code"):
            assert normalized["code"] == entry["business_code"], entry["file"]
        if entry.get("machine_code"):
            assert normalized["error"]["code"] == entry["machine_code"], entry["file"]


PASSWORD = "Passw0rd!"


def _contract_env(tmp_path, monkeypatch):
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
    return create_app(load_settings())


def _live_user_headers(client, username):
    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        auth.create_user(
            conn,
            username=username,
            password=PASSWORD,
            display_name=username,
            department="测试部",
            role="user",
        )
    finally:
        conn.close()
    resp = client.post("/v1/auth/login", json={"username": username, "password": PASSWORD})
    assert resp.status_code == 200, resp.text
    return {"Authorization": f"Bearer {resp.json()['data']['token']}"}


def _check_error_fixture(resp, entry):
    assert resp.status_code == entry["http_status"], (entry["file"], resp.text)
    body = resp.json()
    assert body["code"] == entry["business_code"], (entry["file"], body)
    assert body["data"] is None, (entry["file"], body)
    assert body["error"]["code"] == entry["machine_code"], (entry["file"], body)
    assert body["error"]["status"] == entry["http_status"], (entry["file"], body)
    assert body["error"]["retryable"] is entry["retryable"], (entry["file"], body)
    assert body["error"]["message"] == body["msg"], (entry["file"], body)
    assert "details" in body and "details" in body["error"], (entry["file"], body)
    if entry["retry_after_seconds"] is None:
        assert "retry_after_seconds" not in body["error"], entry["file"]
        assert "Retry-After" not in resp.headers, entry["file"]
    else:
        assert body["error"]["retry_after_seconds"] == entry["retry_after_seconds"], entry["file"]
        assert body["error"]["retry_after_at"].endswith("Z"), entry["file"]
        assert resp.headers.get("Retry-After") == str(entry["retry_after_seconds"]), entry["file"]


def test_live_error_routes_match_frozen_error_expectations(contract, tmp_path, monkeypatch):
    _, expectations = contract
    by_file = {entry["file"]: entry for entry in expectations["errors"]}
    app = _contract_env(tmp_path, monkeypatch)

    @app.get("/v1/_contract_boom")
    def contract_boom():
        raise RuntimeError("contract-secret-probe")

    api = {"X-API-Key": "secret"}
    with TestClient(app, raise_server_exceptions=False) as client:
        _check_error_fixture(client.get("/v1/schemas"), by_file["error-401.json"])

        user_headers = _live_user_headers(client, "contract-user")
        wrong_login = client.post(
            "/v1/auth/login",
            json={"username": "contract-user", "password": "WrongPassword!1"},
        )
        _check_error_fixture(wrong_login, by_file["error-401.json"])
        assert wrong_login.headers.get("WWW-Authenticate") == "Bearer"
        _check_error_fixture(
            client.get("/v1/admin/users", headers=user_headers),
            by_file["error-403.json"],
        )

        assert client.post("/v1/analyze", params={"limit": 4}, headers=api).status_code == 200
        rows = client.get("/v1/articles", params={"limit": 4}, headers=api).json()["data"]
        ids = [row["article_id"] for row in rows]

        _check_error_fixture(
            client.get("/v1/articles/notexist/checklist", headers=api),
            by_file["error-404-article.json"],
        )
        _check_error_fixture(
            client.get("/v1/articles/c3a2e5f4d9b06c73/checklist", headers=api),
            by_file["error-404-checklist.json"],
        )
        _check_error_fixture(
            client.get("/v1/jobs/missing-job", headers=api),
            by_file["error-404-job.json"],
        )
        _check_error_fixture(
            client.post("/v1/articles/c3a2e5f4d9b06c73/checklist", headers=api),
            by_file["error-409-not-applicable.json"],
        )

        settings = app.state.settings
        conn = db.connect(settings.db_path)
        try:
            conn.execute(
                "INSERT INTO analysis_jobs (id, status, payload, created_at)"
                " VALUES ('contract-failed', 'failed', '{}', '2026-01-01 00:00:00')"
            )
            conn.commit()
        finally:
            conn.close()
        _check_error_fixture(
            client.post("/v1/jobs/contract-failed/resume", headers=api),
            by_file["error-409-job-not-resumable.json"],
        )

        lock = app.state.analyze_lock
        assert lock.acquire(blocking=False)
        try:
            _check_error_fixture(
                client.post(
                    "/v1/articles/a1f0c3e2b7d94a51/checklist",
                    json={"force": True},
                    headers=api,
                ),
                by_file["error-409-lock.json"],
            )
        finally:
            lock.release()

        _check_error_fixture(
            client.get("/v1/articles", params={"limit": "abc"}, headers=api),
            by_file["error-422-details.json"],
        )
        _check_error_fixture(
            client.post(
                "/v1/me/favorites/batch-delete",
                json={"article_ids": [f"id-{i:03d}" for i in range(101)]},
                headers=user_headers,
            ),
            by_file["error-422-batch-too-large.json"],
        )

        idem = {**user_headers, "Idempotency-Key": "contract-batch-key-001"}
        first = client.post(
            "/v1/me/favorites/batch-delete",
            json={"article_ids": [ids[0]]},
            headers=idem,
        )
        assert first.status_code == 200, first.text
        _check_error_fixture(
            client.post(
                "/v1/me/favorites/batch-delete",
                json={"article_ids": [ids[1]]},
                headers=idem,
            ),
            by_file["error-409-idempotency-conflict.json"],
        )

        with monkeypatch.context() as m:
            def busy(*args, **kwargs):
                raise sqlite3.OperationalError("database is locked")

            m.setattr("app.accounts.delete_favorites", busy)
            _check_error_fixture(
                client.post(
                    "/v1/me/favorites/batch-delete",
                    json={"article_ids": [ids[0]]},
                    headers=user_headers,
                ),
                by_file["batch-delete-error-503.json"],
            )

        with monkeypatch.context() as m:
            def readonly(*args, **kwargs):
                raise sqlite3.OperationalError("attempt to write a readonly database")

            m.setattr("app.jobs.db.create_analysis_job", readonly)
            _check_error_fixture(
                client.post("/v1/jobs", json={"limit": 1}, headers=api),
                by_file["error-503-not-retryable.json"],
            )

        with monkeypatch.context() as m:
            from app.jobs import JobQueueFull

            def full(*args, **kwargs):
                raise JobQueueFull("queue full")

            m.setattr(app.state.jobs, "submit", full)
            _check_error_fixture(
                client.post("/v1/jobs", json={"limit": 1}, headers=api),
                by_file["error-429-retry-after.json"],
            )

        with monkeypatch.context() as m:
            from app.llm import LLMBudgetExceeded

            def paused(*args, **kwargs):
                raise LLMBudgetExceeded(
                    "budget hard limit",
                    status="budget_rejected",
                    reason="budget_pricing_missing",
                )

            m.setattr("app.main.analyze_batch", paused)
            _check_error_fixture(
                client.post("/v1/analyze", params={"limit": 1}, headers=api),
                by_file["error-503-retry-after.json"],
            )

        boom = client.get("/v1/_contract_boom", headers=api)
        _check_error_fixture(boom, by_file["error-500.json"])
        assert "contract-secret-probe" not in boom.text

        _check_error_fixture(
            client.post(
                "/v1/auth/password",
                json={"current_password": "wrong", "new_password": "NewPassw0rd!"},
                headers=user_headers,
            ),
            by_file["error-400-msg-priority.json"],
        )

        with monkeypatch.context() as m:
            m.setattr("app.main.LOGIN_MAX_FAILURES_PER_IP", 0)
            _check_error_fixture(
                client.post("/v1/auth/login", json={"username": "x", "password": "y"}),
                by_file["error-429-no-retry-after.json"],
            )


def test_live_success_shapes_match_frozen_fixtures(contract, tmp_path, monkeypatch):
    root, _ = contract
    app = _contract_env(tmp_path, monkeypatch)
    api = {"X-API-Key": "secret"}
    with TestClient(app) as client:
        assert client.post("/v1/analyze", params={"limit": 4}, headers=api).status_code == 200
        rows_resp = client.get("/v1/articles", params={"limit": 2}, headers=api)
        assert rows_resp.status_code == 200
        meta = rows_resp.json()["meta"]
        for field in ("total", "count", "limit", "offset", "has_more", "total_scope", "as_of"):
            assert field in meta
        assert meta["total_scope"] == "exact"
        assert meta["count"] == len(rows_resp.json()["data"])
        assert meta["has_more"] is (meta["offset"] + meta["count"] < meta["total"])
        ids = [
            row["article_id"]
            for row in client.get("/v1/articles", params={"limit": 4}, headers=api).json()["data"]
        ]
        user_headers = _live_user_headers(client, "contract-shape")

        detail_fixture = json.loads(
            (root / "article-detail.json").read_text(encoding="utf-8")
        )["data"]
        detail = client.get(f"/v1/articles/{ids[0]}", headers=user_headers)
        assert detail.status_code == 200
        live = detail.json()["data"]
        for field in detail_fixture:
            assert field in live, f"article-detail missing {field}"
        assert live["content"] == live["body"]
        assert live["raw_content"] == live["body"]
        assert isinstance(live["images"], list)
        assert "body" in live and "body_html" in live

        history = client.get("/v1/me/history", headers=user_headers).json()
        assert any(row["article_id"] == ids[0] for row in history["data"])
        assert history["meta"]["total_scope"] == "exact"
        skipped = client.get(
            f"/v1/articles/{ids[1]}",
            params={"record_history": "false"},
            headers=user_headers,
        )
        assert skipped.status_code == 200
        history_after = client.get("/v1/me/history", headers=user_headers).json()
        assert all(row["article_id"] != ids[1] for row in history_after["data"])

        for aid in ids[:2]:
            assert client.post(
                "/v1/me/favorites", json={"article_id": aid}, headers=user_headers
            ).status_code == 200
        batch_fixture = json.loads(
            (root / "batch-delete-success.json").read_text(encoding="utf-8")
        )
        batch_key = {**user_headers, "Idempotency-Key": "contract-shape-batch-01"}
        batch_body = {"article_ids": [ids[0], ids[1], "not a valid id!!", ids[0]]}
        first = client.post(
            "/v1/me/favorites/batch-delete", json=batch_body, headers=batch_key
        )
        assert first.status_code == 200, first.text
        assert "Idempotent-Replayed" not in first.headers
        bdata = first.json()["data"]
        for field in batch_fixture["data"]:
            assert field in bdata, f"batch-delete missing {field}"
        assert bdata["requested_count"] == 4
        assert bdata["unique_count"] == 3
        assert bdata["removed_count"] == 2
        assert bdata["not_removed_count"] == 1
        assert bdata["failed_count"] == 0
        assert bdata["favorite_total"] == 0
        assert bdata["idempotent_replay"] is False
        assert first.json()["meta"] == {"favorite_total": 0, "count": 3}
        assert [item["status"] for item in bdata["results"]] == [
            "removed", "removed", "invalid"
        ]
        assert sum(item["removed_count"] for item in bdata["results"]) == 2
        replay = client.post(
            "/v1/me/favorites/batch-delete", json=batch_body, headers=batch_key
        )
        assert replay.status_code == 200
        assert replay.headers.get("Idempotent-Replayed") == "true"
        rdata = replay.json()["data"]
        assert rdata["idempotent_replay"] is True
        assert rdata["removed_count"] == bdata["removed_count"]
        assert rdata["results"] == bdata["results"]

        jobs_fixture = json.loads(
            (root / "jobs-submit-accepted.json").read_text(encoding="utf-8")
        )["data"]
        job_headers = {**api, "Idempotency-Key": "contract-shape-job-0001"}
        job_body = {"limit": 1, "force": False, "concurrency": None}
        submitted = client.post("/v1/jobs", json=job_body, headers=job_headers)
        assert submitted.status_code == 202, submitted.text
        job = submitted.json()["data"]
        for field in jobs_fixture:
            assert field in job, f"jobs submit missing {field}"
        assert job["idempotent_replay"] is False
        assert "Idempotent-Replayed" not in submitted.headers
        replay_job = client.post("/v1/jobs", json=job_body, headers=job_headers)
        assert replay_job.status_code == 202
        assert replay_job.headers.get("Idempotent-Replayed") == "true"
        rjob = replay_job.json()["data"]
        assert rjob["id"] == job["id"]
        assert rjob["idempotent_replay"] is True
        for key in jobs_fixture["recovery"]:
            assert key in job["recovery"] and key in rjob["recovery"]

