"""FR WP2 review fixes: empty-stage terminal, run ownership, cancelled projection, lock safety."""

from __future__ import annotations

import time
from dataclasses import replace
from pathlib import Path

from fastapi.testclient import TestClient

from app import db, ingest, stage_queue
from app.main import create_app
from app.prune import prune
from app.settings import load_settings


def _settings(tmp_path: Path, **overrides):
    base = dict(
        data_dir=tmp_path,
        news_source_mode="live",
        llm_api_key="",
        api_key="",
        require_auth=False,
        admin_password="",
        stage_queue_mode="enqueue_only",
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


def _submit_and_wait(client, job_id_holder=None, payload=None, stages: int = 7):
    response = client.post(
        "/v1/jobs", json=payload or {"limit": 1, "force": False, "concurrency": None}
    )
    assert response.status_code == 202, response.text
    job_id = response.json()["data"]["id"]
    if stages > 0:
        def _ready():
            rows = client.get(f"/v1/jobs/{job_id}/stages").json().get("data") or []
            return rows if len(rows) >= stages else None
        _wait(_ready)
    return job_id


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


def _refresh(settings, run_id: int) -> None:
    conn = db.connect(settings.db_path)
    try:
        stage_queue.refresh_run_status(conn, run_id)
        conn.commit()
    finally:
        conn.close()


def test_empty_stage_job_reaches_terminal_with_result(tmp_path, monkeypatch):
    import app.jobs as jobs_mod

    settings = _settings(tmp_path)
    monkeypatch.setattr(jobs_mod, "_stage_job_articles", lambda _s, _limit: ([], 0, 0))
    app = create_app(settings)
    with TestClient(app) as client:
        job_id = _submit_and_wait(client, stages=0)
        def _terminal():
            data = client.get(f"/v1/jobs/{job_id}").json()["data"]
            return data if data["status"] in ("succeeded", "failed") else None
        done = _wait(_terminal)
        assert done["status"] == "succeeded"
        assert done["finished_at"] is not None
        assert done["progress"] is None or done["progress"].get("total", 0) == 0
        assert done["result"]["events"] == 0
        conn = db.connect(settings.db_path)
        try:
            run = conn.execute(
                "SELECT status FROM analysis_runs WHERE id=?", (done["analysis_run_id"],)
            ).fetchone()
            assert run is not None and run["status"] == "succeeded"
            assert conn.execute("SELECT COUNT(*) FROM analysis_stage_runs").fetchone()[0] == 0
        finally:
            conn.close()
    # All articles failed body extraction -> succeeded + partial + errors, never running.
    settings2 = _settings(tmp_path / "all-failed")
    monkeypatch.setattr(jobs_mod, "_stage_job_articles", lambda _s, _limit: ([], 3, 3))
    app2 = create_app(settings2)
    with TestClient(app2) as client:
        job_id = _submit_and_wait(client, stages=0)
        done = _wait(lambda: (
            lambda data: data if data["status"] in ("succeeded", "failed") else None
        )(client.get(f"/v1/jobs/{job_id}").json()["data"]))
        assert done["status"] == "succeeded"
        assert done["partial"] is True
        assert done["result"]["errors"] == 3


def test_enqueue_does_not_steal_concurrent_unrelated_run(tmp_path, monkeypatch):
    import app.jobs as jobs_mod

    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    monkeypatch.setattr(jobs_mod, "_stage_job_articles", lambda _s, _limit: ([_article()], 1, 0))
    conn = db.connect(settings.db_path)
    try:
        db.create_analysis_job(conn, job_id="decoy-job", payload={"limit": 1, "force": False, "concurrency": None})
        primary_run = db.create_analysis_run(conn, trigger="job", job_id="decoy-job", mode="job", status="queued")
        conn.execute("UPDATE analysis_jobs SET analysis_run_id=? WHERE id='decoy-job'", (primary_run,))
        conn.commit()
    finally:
        conn.close()
    original = ingest.ingest_batch
    decoy = {}

    def wrapped(conn, settings_, payload, **kwargs):
        result = original(conn, settings_, payload, **kwargs)
        # Simulate an unrelated concurrent /v1/ingest commit after our batch.
        decoy_run = db.create_analysis_run(conn, trigger="ingest", status="queued", commit=False)
        now_iso = db._now_utc()
        conn.execute(
            "INSERT INTO analysis_stage_runs (stage_key, namespace, article_id, content_hash,"
            " hash_version, stage, stage_version, analysis_version, stage_input_hash, status,"
            " analysis_run_id, updated_at, created_at, queued_at)"
            " VALUES ('decoy-stage','news',?,?,'news-analysis-input-v1','classify','v1',"
            " 'av','h','queued',?,?,?,?)",
            ("d" * 32, "sha256:decoy", decoy_run, now_iso, now_iso, now_iso),
        )
        conn.commit()
        decoy["run_id"] = decoy_run
        return result

    monkeypatch.setattr(ingest, "ingest_batch", wrapped)
    manager = jobs_mod.JobManager(settings)
    try:
        summary = manager._enqueue_stage_job(
            job_id="decoy-job", run_id=primary_run, namespace="news", limit=1, force=False
        )
    finally:
        manager.shutdown()
    decoy_run = decoy["run_id"]
    conn = db.connect(settings.db_path)
    try:
        decoy_run_row = conn.execute("SELECT status, error_category FROM analysis_runs WHERE id=?", (decoy_run,)).fetchone()
        decoy_stage = conn.execute("SELECT analysis_run_id FROM analysis_stage_runs WHERE stage_key='decoy-stage'").fetchone()
        main_stages = conn.execute("SELECT COUNT(*) FROM analysis_stage_runs WHERE analysis_run_id=?", (primary_run,)).fetchone()[0]
        events = conn.execute("SELECT DISTINCT origin FROM ingest_events").fetchall()
    finally:
        conn.close()
    assert decoy_run_row["status"] == "queued" and decoy_run_row["error_category"] is None
    assert decoy_stage["analysis_run_id"] == decoy_run
    assert main_stages == len(ingest.ALL_STAGES)
    assert summary["merged_runs"] == 0
    assert events and all(row["origin"] == "job" for row in events)


def test_overlapping_jobs_adopt_shared_run_without_stealing_owner(tmp_path, monkeypatch):
    import app.jobs as jobs_mod

    settings = _settings(tmp_path)
    monkeypatch.setattr(jobs_mod, "_stage_job_articles", lambda _s, _limit: ([_article()], 1, 0))
    app = create_app(settings)
    with TestClient(app) as client:
        job1 = _submit_and_wait(client, payload={"limit": 1, "force": False, "concurrency": None})
        run1 = _run_id(settings, job1)
        # Different payload -> new active job while job1 stages are still queued.
        job2 = _submit_and_wait(client, payload={"limit": 2, "force": False, "concurrency": None})
        assert job2 != job1
        run2 = _run_id(settings, job2)
        assert run2 == run1
        conn = db.connect(settings.db_path)
        try:
            run1_row = conn.execute("SELECT status, error_category FROM analysis_runs WHERE id=?", (run1,)).fetchone()
            stage_runs = conn.execute("SELECT DISTINCT analysis_run_id FROM analysis_stage_runs").fetchall()
            aborted = [r[0] for r in conn.execute("SELECT id FROM analysis_runs WHERE status='aborted'").fetchall()]
        finally:
            conn.close()
        assert run1_row["status"] == "queued" and run1_row["error_category"] is None
        assert [r[0] for r in stage_runs] == [run1]
        assert all(a != run1 for a in aborted)
        # Cancelling job2 while job1 is active must not cancel shared stages.
        cancelled = client.post(f"/v1/jobs/{job2}/cancel")
        assert cancelled.status_code == 200
        conn = db.connect(settings.db_path)
        try:
            statuses = [r[0] for r in conn.execute(
                "SELECT status FROM analysis_stage_runs WHERE analysis_run_id=?", (run1,)
            ).fetchall()]
            job1_status = conn.execute("SELECT status FROM analysis_jobs WHERE id=?", (job1,)).fetchone()[0]
        finally:
            conn.close()
        assert statuses and all(s == "queued" for s in statuses)
        assert job1_status in ("queued", "running")
        # Complete stages -> remaining active job1 projects silently; job2 stays terminal cancelled.
        conn = db.connect(settings.db_path)
        try:
            conn.execute("UPDATE analysis_stage_runs SET status='succeeded' WHERE analysis_run_id=?", (run1,))
            conn.commit()
        finally:
            conn.close()
        _refresh(settings, run1)
        done1 = client.get(f"/v1/jobs/{job1}").json()["data"]
        done2 = client.get(f"/v1/jobs/{job2}").json()["data"]
        assert done1["status"] == "succeeded"
        assert done2["status"] == "cancelled"
        assert done2["projection"]["state"] == "cancelled"


def test_cancelled_projection_progress_and_resume_availability(tmp_path, monkeypatch):
    import app.jobs as jobs_mod

    settings = _settings(tmp_path)
    monkeypatch.setattr(jobs_mod, "_stage_job_articles", lambda _s, _limit: ([_article()], 1, 0))
    app = create_app(settings)
    with TestClient(app) as client:
        job_id = _submit_and_wait(client)
        run_id = _run_id(settings, job_id)
        conn = db.connect(settings.db_path)
        try:
            conn.execute(
                "UPDATE analysis_stage_runs SET status='succeeded' WHERE analysis_run_id=? AND stage='normalize'",
                (run_id,),
            )
            conn.commit()
        finally:
            conn.close()
        response = client.post(f"/v1/jobs/{job_id}/cancel")
        assert response.status_code == 200
        data = response.json()["data"]
        assert data["status"] == "cancelled"
        assert data["projection"]["state"] == "cancelled"
        assert data["projection"]["derived_from"] == "stage_queue"
        assert data["progress"]["cancelled"] == len(ingest.ALL_STAGES) - 1
        assert data["progress"]["succeeded"] == 1
        assert data["progress"]["total"] == len(ingest.ALL_STAGES)
        assert data["recovery"]["state"] == "terminal"
        assert data["recovery"]["resume_available"] is True
        assert data["recovery"]["next_action"] == "manual_resume"
        listed = {r["id"]: r for r in client.get("/v1/jobs").json()["data"]}[job_id]
        assert listed["projection"]["state"] == "cancelled"
        assert listed["progress"]["cancelled"] == len(ingest.ALL_STAGES) - 1
        cancelled_stages = client.get(f"/v1/jobs/{job_id}/stages?status=cancelled").json()["data"]
        assert len(cancelled_stages) == len(ingest.ALL_STAGES) - 1
        # Resume makes the cancelled count disappear and flags resume unavailable again.
        resumed = client.post(f"/v1/jobs/{job_id}/resume")
        assert resumed.status_code == 202
        current = client.get(f"/v1/jobs/{job_id}").json()["data"]
        assert current["status"] == "queued"
        assert current["progress"]["cancelled"] == 0
        assert current["recovery"]["resume_available"] is False
        # Cancelled job with no unfinished stages is not resumable.
        conn = db.connect(settings.db_path)
        try:
            conn.execute("UPDATE analysis_stage_runs SET status='succeeded' WHERE analysis_run_id=?", (run_id,))
            conn.execute("UPDATE analysis_jobs SET status='cancelled', finished_at='2026-12-31 07:56:00' WHERE id=?", (job_id,))
            conn.commit()
        finally:
            conn.close()
        assert client.post(f"/v1/jobs/{job_id}/resume").status_code == 409
        done = client.get(f"/v1/jobs/{job_id}").json()["data"]
        assert done["recovery"]["resume_available"] is False


def test_stage_retry_at_normalized_and_finished_at_db_format_consistent(tmp_path, monkeypatch):
    import app.jobs as jobs_mod

    settings = _settings(tmp_path)
    monkeypatch.setattr(jobs_mod, "_stage_job_articles", lambda _s, _limit: ([_article()], 1, 0))
    app = create_app(settings)
    with TestClient(app) as client:
        job_id = _submit_and_wait(client)
        run_id = _run_id(settings, job_id)
        conn = db.connect(settings.db_path)
        try:
            conn.execute(
                "UPDATE analysis_stage_runs SET status='retryable', retry_after_at=NULL,"
                " next_attempt_at='2026-12-31 07:55:00' WHERE analysis_run_id=? AND stage='classify'",
                (run_id,),
            )
            conn.commit()
        finally:
            conn.close()
        stages = client.get(f"/v1/jobs/{job_id}/stages").json()["data"]
        classify = next(r for r in stages if r["stage"] == "classify")
        assert classify["next_attempt_at"] == "2026-12-31T07:55:00.000Z"
        assert classify["retry_at"] == "2026-12-31T07:55:00.000Z"
        response = client.post(f"/v1/jobs/{job_id}/cancel")
        assert response.status_code == 200
        data = response.json()["data"]
        assert data["finished_at"].endswith("Z")
        assert data["cancel_requested_at"] == data["finished_at"]
        conn = db.connect(settings.db_path)
        try:
            row = conn.execute(
                "SELECT status, finished_at, error, error_category FROM analysis_jobs WHERE id=?",
                (job_id,),
            ).fetchone()
        finally:
            conn.close()
        assert row["status"] == "cancelled"
        assert row["finished_at"].count("T") == 0 and row["finished_at"].endswith("Z") is False
        assert len(row["finished_at"]) == 19
        assert row["error"] is None and row["error_category"] is None


def test_prune_removes_old_cancelled_jobs_and_handles_mixed_time_formats(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        for job_id, status, finished in (
            ("old-cancelled-naive", "cancelled", "2000-01-01 00:00:00"),
            ("old-cancelled-rfc", "cancelled", "2000-01-01T00:00:00.000Z"),
            ("old-succeeded", "succeeded", "2000-01-01 00:00:00"),
            ("new-cancelled", "cancelled", "2099-01-01 00:00:00"),
        ):
            conn.execute(
                "INSERT INTO analysis_jobs (id,status,payload,created_at,finished_at)"
                " VALUES (?,?,?,?,?)",
                (job_id, status, "{}", "2000-01-01 00:00:00", finished),
            )
        conn.commit()
    finally:
        conn.close()
    dry = prune(settings, days=30, dry_run=True)
    assert dry["deleted"]["analysis_jobs"] == 3
    real = prune(settings, days=30)
    assert real["deleted"]["analysis_jobs"] == 3
    conn = db.connect(settings.db_path)
    try:
        ids = [r[0] for r in conn.execute("SELECT id FROM analysis_jobs").fetchall()]
    finally:
        conn.close()
    assert ids == ["new-cancelled"]


def test_stage_auto_recovery_does_not_leak_analyze_lock(tmp_path, monkeypatch):
    import app.jobs as jobs_mod

    settings = _settings(
        tmp_path, job_auto_recovery_enabled=True, job_recovery_interval_seconds=3600,
        job_recovery_max_attempts=3,
    )
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "INSERT INTO analysis_jobs (id,status,payload,error,error_category,created_at,"
            " retry_after_at) VALUES (?,?,?,?,?,?,?)",
            ("stage-paused", "queued", '{"limit":1,"force":false,"concurrency":null}',
             "LLMBudgetExceeded: budget", "budget", "2026-12-31 07:10:38",
             "2026-01-01T00:00:00.000Z"),
        )
        run_id = db.create_analysis_run(conn, trigger="job", job_id="stage-paused", mode="job", status="queued")
        conn.execute("UPDATE analysis_jobs SET analysis_run_id=? WHERE id='stage-paused'", (run_id,))
        now_iso = db._now_utc()
        conn.execute(
            "INSERT INTO analysis_stage_runs (stage_key, namespace, article_id, content_hash,"
            " hash_version, stage, stage_version, analysis_version, stage_input_hash, status,"
            " error_category, analysis_run_id, updated_at, created_at, queued_at, next_attempt_at)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("sk-stage-paused", "news", "e" * 32, "sha256:x", "news-analysis-input-v1",
             "classify", "v1", "av", "h", "retryable", "budget", run_id,
             now_iso, now_iso, now_iso, "2099-01-01T00:00:00.000Z"),
        )
        conn.commit()
    finally:
        conn.close()
    manager = jobs_mod.JobManager(settings)
    try:
        outcome = manager.recover_due_jobs(now=__import__("datetime").datetime(2027, 1, 1, 12, 0, tzinfo=__import__("datetime").timezone.utc))
        assert outcome["recovered"] == 1, outcome
        # ANALYZE_LOCK must be immediately acquirable after stage auto-recovery.
        assert manager._lock.acquire(blocking=False) is True
        manager._lock.release()
        conn = db.connect(settings.db_path)
        try:
            job = conn.execute(
                "SELECT status,error,error_category,recovery_attempts,analysis_run_id"
                " FROM analysis_jobs WHERE id='stage-paused'",
            ).fetchone()
            stage = conn.execute(
                "SELECT status,next_attempt_at,analysis_run_id FROM analysis_stage_runs"
                " WHERE stage_key='sk-stage-paused'",
            ).fetchone()
            run_count = conn.execute("SELECT COUNT(*) FROM analysis_runs").fetchone()[0]
        finally:
            conn.close()
        assert job["status"] == "queued" and job["error"] == "" and job["error_category"] is None
        assert job["recovery_attempts"] == 1 and job["analysis_run_id"] == run_id
        assert stage["status"] == "queued" and stage["next_attempt_at"] is None
        assert stage["analysis_run_id"] == run_id
        assert run_count == 1
    finally:
        manager.shutdown()


def test_legacy_resume_in_stage_mode_releases_analyze_lock(tmp_path, monkeypatch):
    import app.jobs as jobs_mod

    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "INSERT INTO analysis_jobs (id,status,payload,error,error_category,created_at)"
            " VALUES (?,?,?,?,?,?)",
            ("legacy-paused-in-stage-mode", "queued",
             '{"limit":1,"force":false,"concurrency":null}',
             "LLMBudgetExceeded: budget", "budget", "2026-12-31 07:10:38"),
        )
        conn.commit()
    finally:
        conn.close()
    monkeypatch.setattr(jobs_mod, "_stage_job_articles", lambda _s, _limit: ([], 0, 0))
    manager = jobs_mod.JobManager(settings)
    try:
        resumed = manager.resume("legacy-paused-in-stage-mode")
        assert resumed["id"] == "legacy-paused-in-stage-mode"
        deadline = time.time() + 8
        status = None
        while time.time() < deadline:
            conn = db.connect(settings.db_path)
            try:
                status = conn.execute(
                    "SELECT status FROM analysis_jobs WHERE id='legacy-paused-in-stage-mode'"
                ).fetchone()[0]
            finally:
                conn.close()
            if status == "succeeded":
                break
            time.sleep(0.05)
        assert status == "succeeded"
        assert manager._lock.acquire(blocking=False) is True
        manager._lock.release()
    finally:
        manager.shutdown()
