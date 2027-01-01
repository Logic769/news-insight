"""FR WP2: stage-mode jobs from ledger, cancel/resume and restart safety."""

from __future__ import annotations

import time
from dataclasses import replace
from pathlib import Path

from fastapi.testclient import TestClient

from app import auth, db, ingest, stage_queue
from app.jobs import JobManager
from app.main import create_app
from app.settings import load_settings


def _settings(tmp_path: Path, **overrides):
    base = dict(
        data_dir=tmp_path,
        news_source_mode="live",
        llm_api_key="",
        api_key="",
        require_auth=False,
        admin_password="",
        stage_queue_mode="off",
        embedding_dim=4,
    )
    base.update(overrides)
    return replace(load_settings(), **base)


def _article(article_id: str = "a" * 32) -> dict:
    return {
        "id": article_id,
        "source": "src",
        "url": f"https://example.test/{article_id}",
        "title": "测试通知",
        "published_at": "2026-12-30 10:00:00",
        "published_at_utc": "2026-12-30 02:00:00",
        "timezone": "Asia/Shanghai",
        "content": "测试正文内容，用于阶段队列作业投影。",
        "raw_content": "测试正文内容，用于阶段队列作业投影。",
        "body_html": "<p>测试正文</p>",
        "content_length": 20,
        "updated_at": "2026-12-30 10:00:05",
    }


def _wait(predicate, timeout: float = 8.0):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(0.05)
    raise AssertionError(f"condition not met, last={last!r}")


def _submit_and_wait(client, monkeypatch, payload=None, headers=None):
    import app.jobs as jobs_mod

    monkeypatch.setattr(
        jobs_mod, "_stage_job_articles", lambda settings, limit: ([_article()], 1, 0)
    )
    response = client.post(
        "/v1/jobs", json=payload or {"limit": 1, "force": False, "concurrency": None},
        headers=headers or {},
    )
    assert response.status_code == 202, response.text
    job_id = response.json()["data"]["id"]

    def _ready():
        body = client.get(f"/v1/jobs/{job_id}/stages", headers=headers or {}).json()
        stages = body.get("data")
        if not (isinstance(stages, list) and len(stages) == len(ingest.ALL_STAGES)):
            return None
        job_body = client.get(f"/v1/jobs/{job_id}", headers=headers or {}).json()
        job = job_body.get("data") if isinstance(job_body, dict) else None
        if not isinstance(job, dict) or job.get("enqueue_complete") != 1:
            return None
        return stages
    _wait(_ready)
    return job_id, response


def _run_id(settings, job_id: str) -> int:
    conn = db.connect(settings.db_path)
    try:
        row = conn.execute(
            "SELECT analysis_run_id FROM analysis_jobs WHERE id=?", (job_id,)
        ).fetchone()
    finally:
        conn.close()
    assert row is not None and row["analysis_run_id"] is not None
    return int(row["analysis_run_id"])


def _update_stages(settings, run_id: int, where: str, sets: str, args=()):
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            f"UPDATE analysis_stage_runs SET {sets} WHERE analysis_run_id=? AND {where}",
            (run_id, *args),
        )
        conn.commit()
    finally:
        conn.close()


def _refresh(settings, run_id: int) -> None:
    conn = db.connect(settings.db_path)
    try:
        stage_queue.refresh_run_status(conn, run_id)
        conn.commit()
    finally:
        conn.close()


def test_stage_job_projects_progress_partial_and_stages(tmp_path, monkeypatch):
    settings = _settings(tmp_path, stage_queue_mode="enqueue_only")
    app = create_app(settings)
    with TestClient(app) as client:
        job_id, _ = _submit_and_wait(client, monkeypatch)
        run_id = _run_id(settings, job_id)
        job = client.get(f"/v1/jobs/{job_id}").json()["data"]
        assert job["analysis_run_id"] == run_id
        assert job["progress"]["total"] == len(ingest.ALL_STAGES)
        assert job["progress"]["queued"] == len(ingest.ALL_STAGES)
        assert job["projection"]["derived_from"] == "stage_queue"
        stages = client.get(f"/v1/jobs/{job_id}/stages").json()["data"]
        assert {row["stage"] for row in stages} == set(ingest.ALL_STAGES)
        assert all("article_id" not in row and row["article_ref"] for row in stages)
        assert all(row["status"] == "queued" for row in stages)
        # All terminal: one failed + rest succeeded -> partial projection.
        _update_stages(settings, run_id, "stage <> ?", "status='succeeded', finished_at=updated_at", ("classify",))
        _update_stages(settings, run_id, "stage = ?", "status='failed', error_category='invalid_request', error_summary='bad'", ("classify",))
        _refresh(settings, run_id)
        job = client.get(f"/v1/jobs/{job_id}").json()["data"]
        assert job["status"] == "succeeded" and job["partial"] is True
        assert job["projection"]["state"] == "partial"
        assert job["progress"]["failed"] == 1
        failed = client.get(f"/v1/jobs/{job_id}/stages", params={"status": "failed"}).json()["data"]
        assert len(failed) == 1 and failed[0]["stage"] == "classify"


def test_stage_job_paused_and_failed_projection(tmp_path, monkeypatch):
    settings = _settings(tmp_path, stage_queue_mode="enqueue_only")
    app = create_app(settings)
    with TestClient(app) as client:
        paused_id, _ = _submit_and_wait(client, monkeypatch)
        paused_run = _run_id(settings, paused_id)
        _update_stages(
            settings, paused_run, "stage = ?",
            "status='retryable', error_category='budget', error_summary='LLM budget', next_attempt_at='2099-01-01T00:00:00.000Z'",
            ("classify",),
        )
        _refresh(settings, paused_run)
        paused = client.get(f"/v1/jobs/{paused_id}").json()["data"]
        assert paused["status"] == "queued"
        assert paused["recovery"]["paused"] is True
        assert paused["recovery"]["reason_code"] == "budget_limit"
        assert paused["projection"]["paused"] is True
        # Resume paused ledger job clears retry delay and keeps succeeded stages.
        _update_stages(settings, paused_run, "stage = ?", "status='succeeded'", ("normalize",))
        resumed = client.post(f"/v1/jobs/{paused_id}/resume")
        assert resumed.status_code == 202, resumed.text
        conn = db.connect(settings.db_path)
        try:
            rows = {r["stage"]: dict(r) for r in conn.execute(
                "SELECT stage,status,next_attempt_at FROM analysis_stage_runs WHERE analysis_run_id=?",
                (paused_run,),
            )}
        finally:
            conn.close()
        assert rows["normalize"]["status"] == "succeeded"
        assert rows["classify"]["status"] == "queued"
        assert rows["classify"]["next_attempt_at"] is None

        failed_id, _ = _submit_and_wait(client, monkeypatch)
        failed_run = _run_id(settings, failed_id)
        _update_stages(settings, failed_run, "1=1", "status='failed', error_category='invalid_request'")
        _refresh(settings, failed_run)
        failed = client.get(f"/v1/jobs/{failed_id}").json()["data"]
        assert failed["status"] == "failed"
        assert client.post(f"/v1/jobs/{failed_id}/resume").status_code == 409
        cancel = client.post(f"/v1/jobs/{failed_id}/cancel")
        assert cancel.status_code == 409
        assert cancel.json()["error"]["status"] == 409


def test_cancel_and_resume_are_idempotent_and_never_rewind_success(tmp_path, monkeypatch):
    settings = _settings(tmp_path, stage_queue_mode="enqueue_only")
    app = create_app(settings)
    with TestClient(app) as client:
        job_id, _ = _submit_and_wait(client, monkeypatch)
        run_id = _run_id(settings, job_id)
        _update_stages(
            settings, run_id, "stage = ?",
            "status='succeeded', attempt=1, provider_attempts=2, engine='llm'",
            ("normalize",),
        )
        _update_stages(
            settings, run_id, "stage = ?",
            "status='running', attempt=1, provider_attempts=3, lease_owner='w1', lease_until='2099-01-01T00:00:00.000Z'",
            ("classify",),
        )
        cancelled = client.post(f"/v1/jobs/{job_id}/cancel")
        assert cancelled.status_code == 200, cancelled.text
        data = cancelled.json()["data"]
        assert data["status"] == "cancelled"
        assert data["terminal_reason"] == "cancelled"
        assert data["cancel_requested_at"] == data["finished_at"]
        assert data["recovery"]["state"] == "terminal"
        first_finished = data["finished_at"]
        again = client.post(f"/v1/jobs/{job_id}/cancel")
        assert again.status_code == 200
        assert again.json()["data"]["finished_at"] == first_finished
        conn = db.connect(settings.db_path)
        try:
            rows = {r["stage"]: dict(r) for r in conn.execute(
                "SELECT stage,status,attempt,provider_attempts,lease_owner FROM analysis_stage_runs WHERE analysis_run_id=?",
                (run_id,),
            )}
            assert rows["normalize"]["status"] == "succeeded"
            assert rows["normalize"]["attempt"] == 1
            assert rows["normalize"]["provider_attempts"] == 2
            assert rows["classify"]["status"] == "cancelled"
            assert rows["classify"]["lease_owner"] is None
            assert all(rows[s]["status"] == "cancelled" for s in ingest.ALL_STAGES if s != "normalize")
            claimed = stage_queue.claim_stages(
                conn, worker_id="w-claim", namespace="news", limit=20,
            )
            assert claimed == []
        finally:
            conn.close()
        resumed = client.post(f"/v1/jobs/{job_id}/resume")
        assert resumed.status_code == 202, resumed.text
        assert resumed.json()["data"]["status"] == "queued"
        repeated = client.post(f"/v1/jobs/{job_id}/resume")
        assert repeated.status_code == 202, repeated.text
        conn = db.connect(settings.db_path)
        try:
            rows = {r["stage"]: dict(r) for r in conn.execute(
                "SELECT stage,status,attempt,provider_attempts,result_ref FROM analysis_stage_runs WHERE analysis_run_id=?",
                (run_id,),
            )}
            assert rows["normalize"]["status"] == "succeeded"
            assert rows["normalize"]["attempt"] == 1
            assert rows["normalize"]["provider_attempts"] == 2
            assert rows["classify"]["status"] == "queued"
            assert rows["classify"]["attempt"] == 1
            assert rows["classify"]["provider_attempts"] == 3
            assert all(rows[s]["status"] == "queued" for s in ingest.ALL_STAGES if s != "normalize")
            claimed = stage_queue.claim_stages(
                conn, worker_id="w-claim", namespace="news", limit=20,
            )
            assert claimed
            assert "normalize" not in {c["stage"] for c in claimed}
            assert {c["stage"] for c in claimed} <= {"classify", "embedding"}
        finally:
            conn.close()


def test_stage_job_idempotency_key_reuse_and_resubmit_no_duplicate_stage(tmp_path, monkeypatch):
    settings = _settings(tmp_path, stage_queue_mode="enqueue_only")
    app = create_app(settings)
    with TestClient(app) as client:
        job_id, first = _submit_and_wait(
            client, monkeypatch, headers={"Idempotency-Key": "stage-job-key-1"}
        )
        replay = client.post(
            "/v1/jobs", json={"limit": 1, "force": False, "concurrency": None},
            headers={"Idempotency-Key": "stage-job-key-1"},
        )
        assert replay.status_code == 202
        assert replay.headers.get("Idempotent-Replayed") == "true"
        assert replay.json()["data"]["id"] == job_id
        conn = db.connect(settings.db_path)
        try:
            assert conn.execute("SELECT COUNT(*) FROM analysis_jobs").fetchone()[0] == 1
            assert conn.execute("SELECT COUNT(*) FROM analysis_stage_runs").fetchone()[0] == len(ingest.ALL_STAGES)
            stage_keys = {r[0] for r in conn.execute("SELECT stage_key FROM analysis_stage_runs")}
        finally:
            conn.close()
        run_id = _run_id(settings, job_id)
        _update_stages(settings, run_id, "1=1", "status='succeeded'")
        _update_stages(settings, run_id, "stage = ?", "provider_attempts=1, engine='rules'", ("classify",))
        _refresh(settings, run_id)
        assert client.get(f"/v1/jobs/{job_id}").json()["data"]["status"] == "succeeded"
        # Same payload while terminal -> new job, same stage keys reused (no rerun/rebill).
        second_id, _ = _submit_and_wait(client, monkeypatch)
        assert second_id != job_id
        conn = db.connect(settings.db_path)
        try:
            rows = list(conn.execute("SELECT stage_key,status,provider_attempts,engine FROM analysis_stage_runs"))
            assert len(rows) == len(ingest.ALL_STAGES)
            assert {r["stage_key"] for r in rows} == stage_keys
            assert all(r["status"] == "succeeded" for r in rows)
            classify = conn.execute(
                "SELECT provider_attempts,engine FROM analysis_stage_runs WHERE stage='classify'"
            ).fetchone()
            assert classify["provider_attempts"] == 1 and classify["engine"] == "rules"
        finally:
            conn.close()


def test_stage_job_restart_keeps_ledger_backed_job(tmp_path):
    settings = _settings(tmp_path, stage_queue_mode="worker")
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        db.create_analysis_job(conn, job_id="stage-job", payload={"limit": 1, "force": False, "concurrency": None})
        db.create_analysis_job(conn, job_id="legacy-job", payload={"limit": 2, "force": False, "concurrency": None})
        run_id = db.create_analysis_run(conn, trigger="job", job_id="stage-job", mode="job", status="running")
        conn.execute("UPDATE analysis_jobs SET analysis_run_id=?, status='running' WHERE id='stage-job'", (run_id,))
        conn.execute("UPDATE analysis_jobs SET status='running' WHERE id='legacy-job'")
        now_iso = db._now_utc()
        conn.execute(
            "INSERT INTO analysis_stage_runs (stage_key, namespace, article_id, content_hash,"
            " hash_version, stage, stage_version, analysis_version, stage_input_hash, status,"
            " analysis_run_id, updated_at, created_at, queued_at)"
            " VALUES ('sk-fr-restart','news',?,?,'news-analysis-input-v1','classify','v1',"
            " 'av','h','queued',?,?,?,?)",
            ("b" * 32, "sha256:x", run_id, now_iso, now_iso, now_iso),
        )
        conn.commit()
    finally:
        conn.close()
    manager = JobManager(settings)
    try:
        manager.start()
    finally:
        manager.shutdown()
    conn = db.connect(settings.db_path)
    try:
        stage_job = conn.execute("SELECT status FROM analysis_jobs WHERE id='stage-job'").fetchone()
        legacy_job = conn.execute("SELECT status FROM analysis_jobs WHERE id='legacy-job'").fetchone()
        stages = conn.execute("SELECT status FROM analysis_stage_runs WHERE analysis_run_id=?", (run_id,)).fetchall()
    finally:
        conn.close()
    assert stage_job["status"] in ("queued", "running")
    assert legacy_job["status"] == "failed"
    assert [r["status"] for r in stages] == ["queued"]


def test_cancel_auth_and_not_found(tmp_path, monkeypatch):
    settings = _settings(
        tmp_path, require_auth=True, api_key="", admin_password="",
        stage_queue_mode="enqueue_only",
    )
    app = create_app(settings)
    password = "Str0ng!Passw0rd1"
    with TestClient(app) as client:
        conn = db.connect(settings.db_path)
        try:
            auth.create_user(conn, username="admin1", password=password, display_name="Admin",
                             department="测试部", role="admin")
            auth.create_user(conn, username="user1", password=password, display_name="User",
                             department="测试部", role="user")
        finally:
            conn.close()
        admin_login = client.post("/v1/auth/login", json={"username": "admin1", "password": password})
        user_login = client.post("/v1/auth/login", json={"username": "user1", "password": password})
        assert admin_login.status_code == 200 and user_login.status_code == 200
        admin_h = {"Authorization": f"Bearer {admin_login.json()['data']['token']}"}
        user_h = {"Authorization": f"Bearer {user_login.json()['data']['token']}"}
        assert client.post("/v1/jobs/nope/cancel").status_code == 401
        denied = client.post("/v1/jobs/nope/cancel", headers=user_h)
        assert denied.status_code == 403
        missing = client.post("/v1/jobs/nope/cancel", headers=admin_h)
        assert missing.status_code == 404
        assert missing.json()["error"]["code"] == "job_not_found"
        job_id, _ = _submit_and_wait(client, monkeypatch, headers=admin_h)
        assert client.post(f"/v1/jobs/{job_id}/cancel", headers=user_h).status_code == 403
        ok = client.post(f"/v1/jobs/{job_id}/cancel", headers=admin_h)
        assert ok.status_code == 200 and ok.json()["data"]["status"] == "cancelled"
