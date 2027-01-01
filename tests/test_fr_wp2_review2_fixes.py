"""FR WP2 second-round review fixes: lock ownership, atomic stage run ownership."""

from __future__ import annotations

import datetime as dt
import json
import threading
import time
from dataclasses import replace
from pathlib import Path

from app import db, ingest, stage_queue
from app.jobs import JobManager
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


def _insert_job(conn, job_id: str, *, status: str = "queued", error: str | None = None,
                category: str | None = None, run_id: int | None = None) -> None:
    conn.execute(
        "INSERT INTO analysis_jobs (id,status,payload,error,error_category,created_at,analysis_run_id)"
        " VALUES (?,?,?,?,?,?,?)",
        (job_id, status, json.dumps({"limit": 1, "force": False, "concurrency": None}),
         error, category, "2026-12-31 07:10:38", run_id),
    )


def test_legacy_resume_then_cancel_before_executor_runs_releases_analyze_lock(tmp_path, monkeypatch):
    import app.jobs as jobs_mod

    settings = _settings(tmp_path, stage_queue_mode="off")
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _insert_job(conn, "paused-legacy", error="LLMBudgetExceeded: budget", category="budget")
        conn.commit()
    finally:
        conn.close()
    called = {"n": 0}
    monkeypatch.setattr(
        jobs_mod, "analyze_batch",
        lambda *a, **k: called.__setitem__("n", called["n"] + 1) or {"analyzed": 0, "errors": 0},
    )
    manager = JobManager(settings)
    entered = threading.Event()
    gate = threading.Event()
    try:
        blocker = manager._executor.submit(lambda: (entered.set(), gate.wait(5)))
        assert entered.wait(5)
        resumed = manager.resume("paused-legacy")
        assert resumed["id"] == "paused-legacy"
        assert manager._lock.acquire(blocking=False) is False, "resume should hold ANALYZE_LOCK"
        cancelled = manager.cancel("paused-legacy")
        assert cancelled["status"] == "cancelled"
        gate.set()
        blocker.result(timeout=5)
        # _run was queued behind blocker and now executes; it must release the lock even
        # though _run_job returns early for the cancelled job.
        acquired = False
        deadline = time.time() + 5
        while time.time() < deadline:
            if manager._lock.acquire(blocking=False):
                acquired = True
                manager._lock.release()
                break
            time.sleep(0.02)
        assert acquired, "ANALYZE_LOCK leaked after resume+cancel before execution"
        assert called["n"] == 0
        conn = db.connect(settings.db_path)
        try:
            row = conn.execute("SELECT status FROM analysis_jobs WHERE id='paused-legacy'").fetchone()
        finally:
            conn.close()
        assert row["status"] == "cancelled"
    finally:
        gate.set()
        manager.shutdown()


def test_concurrent_interleaved_jobs_never_point_at_aborted_empty_run(tmp_path, monkeypatch):
    import app.jobs as jobs_mod

    settings = _settings(tmp_path, stage_queue_mode="enqueue_only")
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _insert_job(conn, "jobA")
        _insert_job(conn, "jobB")
        conn.commit()
    finally:
        conn.close()
    monkeypatch.setattr(jobs_mod, "_stage_job_articles", lambda _s, _limit: ([_article()], 1, 0))
    manager = JobManager(settings)
    original_ingest = ingest.ingest_batch
    state = {"interleaved": False}

    def interleaved(conn, settings_, payload, **kwargs):
        result = original_ingest(conn, settings_, payload, **kwargs)
        # Original R2 repro: A ingest_batch committed, but before A finishes
        # ownership/refresh, B runs a complete _run_stage_job.
        if not state["interleaved"] and kwargs.get("trigger") == "job":
            state["interleaved"] = True
            manager._run_stage_job("jobB", 2, False, None)
        return result

    monkeypatch.setattr(ingest, "ingest_batch", interleaved)
    try:
        manager._run_stage_job("jobA", 1, False, None)
    finally:
        manager.shutdown()
    assert state["interleaved"] is True
    conn = db.connect(settings.db_path)
    try:
        jobs = {
            r["id"]: dict(r) for r in conn.execute(
                "SELECT id, status, analysis_run_id FROM analysis_jobs"
            )
        }
        runs = {r["id"]: dict(r) for r in conn.execute("SELECT id, status, job_id FROM analysis_runs")}
        stages = {
            int(r["analysis_run_id"]): int(r["count"])
            for r in conn.execute(
                "SELECT analysis_run_id, COUNT(*) AS count FROM analysis_stage_runs GROUP BY analysis_run_id"
            )
        }
    finally:
        conn.close()
    for job_id in ("jobA", "jobB"):
        job = jobs[job_id]
        assert job["status"] in ("queued", "running"), job
        rid = job["analysis_run_id"]
        assert isinstance(rid, int)
        assert runs[rid]["status"] != "aborted", (job_id, runs.get(rid))
        assert stages.get(rid, 0) == len(ingest.ALL_STAGES), (job_id, rid, stages)
    assert jobs["jobA"]["analysis_run_id"] == jobs["jobB"]["analysis_run_id"]
    run_id = jobs["jobA"]["analysis_run_id"]
    # Completing the shared run projects both active jobs to terminal.
    conn = db.connect(settings.db_path)
    try:
        conn.execute("UPDATE analysis_stage_runs SET status='succeeded' WHERE analysis_run_id=?", (run_id,))
        conn.commit()
        stage_queue.refresh_run_status(conn, run_id)
        conn.commit()
        done = {
            r["id"]: r["status"] for r in conn.execute("SELECT id, status FROM analysis_jobs")
        }
    finally:
        conn.close()
    assert done == {"jobA": "succeeded", "jobB": "succeeded"}


def test_old_run_refresh_does_not_overwrite_job_that_adopted_another_run(tmp_path):
    settings = _settings(tmp_path, stage_queue_mode="enqueue_only")
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _insert_job(conn, "job-adopt")
        old_run = db.create_analysis_run(conn, trigger="job", job_id="job-adopt", mode="job", status="running")
        new_run = db.create_analysis_run(conn, trigger="job", job_id=None, mode="job", status="queued")
        conn.execute("UPDATE analysis_jobs SET analysis_run_id=? WHERE id='job-adopt'", (new_run,))
        now_iso = db._now_utc()
        conn.execute(
            "INSERT INTO analysis_stage_runs (stage_key, namespace, article_id, content_hash,"
            " hash_version, stage, stage_version, analysis_version, stage_input_hash, status,"
            " error_category, error_summary, analysis_run_id, updated_at, created_at, queued_at)"
            " VALUES ('old-failed-stage','news',?,?,'news-analysis-input-v1','classify','v1',"
            " 'av','h','failed','internal','old failure',?,?,?,?)",
            ("f" * 32, "sha256:old", old_run, now_iso, now_iso, now_iso),
        )
        conn.commit()
        stage_queue.refresh_run_status(conn, old_run)
        conn.commit()
        job = db.get_analysis_job(conn, "job-adopt")
        old = conn.execute("SELECT status FROM analysis_runs WHERE id=?", (old_run,)).fetchone()
    finally:
        conn.close()
    assert old["status"] == "failed"
    assert job["status"] == "queued" and job["analysis_run_id"] == new_run
    assert job.get("error") in (None, "")


def test_auto_recovery_skips_ledger_path_when_stage_queue_mode_off(tmp_path, monkeypatch):
    import app.jobs as jobs_mod

    settings = _settings(
        tmp_path, stage_queue_mode="off", job_auto_recovery_enabled=True,
        job_recovery_interval_seconds=3600, job_recovery_max_attempts=3,
    )
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _insert_job(conn, "paused-off", error="LLMBudgetExceeded: budget", category="budget")
        run_id = db.create_analysis_run(conn, trigger="job", job_id="paused-off", mode="job", status="queued")
        conn.execute("UPDATE analysis_jobs SET analysis_run_id=? WHERE id='paused-off'", (run_id,))
        now_iso = db._now_utc()
        conn.execute(
            "INSERT INTO analysis_stage_runs (stage_key, namespace, article_id, content_hash,"
            " hash_version, stage, stage_version, analysis_version, stage_input_hash, status,"
            " error_category, analysis_run_id, updated_at, created_at, queued_at, next_attempt_at)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("sk-off-paused", "news", "g" * 32, "sha256:x", "news-analysis-input-v1",
             "classify", "v1", "av", "h", "retryable", "budget", run_id,
             now_iso, now_iso, now_iso, "2099-01-01T00:00:00.000Z"),
        )
        conn.commit()
    finally:
        conn.close()
    monkeypatch.setattr(
        jobs_mod, "analyze_batch", lambda *a, **k: {"analyzed": 0, "errors": 0},
    )
    manager = JobManager(settings)
    try:
        outcome = manager.recover_due_jobs(now=dt.datetime(2027, 1, 1, 12, 0, tzinfo=dt.timezone.utc))
        assert outcome["recovered"] == 1, outcome
        deadline = time.time() + 5
        while time.time() < deadline:
            conn = db.connect(settings.db_path)
            try:
                status = conn.execute("SELECT status FROM analysis_jobs WHERE id='paused-off'").fetchone()[0]
            finally:
                conn.close()
            if status == "succeeded":
                break
            time.sleep(0.03)
        assert status == "succeeded"
        conn = db.connect(settings.db_path)
        try:
            stage = conn.execute(
                "SELECT status, next_attempt_at FROM analysis_stage_runs WHERE stage_key='sk-off-paused'"
            ).fetchone()
        finally:
            conn.close()
        assert stage["status"] == "retryable"
        assert stage["next_attempt_at"] == "2099-01-01T00:00:00.000Z"
        acquired = False
        deadline = time.time() + 5
        while time.time() < deadline:
            if manager._lock.acquire(blocking=False):
                acquired = True
                manager._lock.release()
                break
            time.sleep(0.02)
        assert acquired
    finally:
        manager.shutdown()
