"""FR WP2: analysis_jobs API timestamps normalized to RFC3339 UTC ms Z."""

from __future__ import annotations

import json
import os
import re
import time
from dataclasses import replace
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app import db
from app.jobs import format_job_time, normalize_job_times
from app.main import create_app
from app.settings import load_settings

TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")
TIME_KEYS = (
    "created_at", "started_at", "finished_at", "heartbeat_at",
    "retry_after_at", "last_recovery_at", "cancel_requested_at",
)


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


def _settings(tmp_path: Path, **overrides):
    base = dict(
        data_dir=tmp_path,
        news_source_mode="demo",
        llm_api_key="",
        api_key="",
        require_auth=False,
        admin_password="",
        stage_queue_mode="off",
    )
    base.update(overrides)
    return replace(load_settings(), **base)


def _wait_job(client, job_id: str, timeout: float = 8.0):
    deadline = time.time() + timeout
    current = None
    while time.time() < deadline:
        current = client.get(f"/v1/jobs/{job_id}").json()["data"]
        if current["status"] in ("succeeded", "failed"):
            return current
        time.sleep(0.03)
    raise AssertionError(f"job not terminal: {current}")


def test_all_eleven_jobs_fixtures_use_rfc3339_utc_millis():
    root = _contract_dir()
    files = sorted(root.glob("jobs-*.json"))
    if not files:
        pytest.skip(f"wp9-contract-v2 not available: {root}")
    assert len(files) == 11, [p.name for p in files]
    for path in files:
        data = json.loads(path.read_text(encoding="utf-8"))["data"]
        for key in TIME_KEYS:
            if key not in data or data[key] is None:
                continue
            value = data[key]
            assert TS_RE.match(value), (path.name, key, value)
            assert format_job_time(value) == value, (path.name, key)
        normalized = normalize_job_times(data)
        for key in TIME_KEYS:
            if key in data:
                assert normalized.get(key) == data.get(key), (path.name, key)
        if data["status"] == "cancelled":
            assert normalized["cancel_requested_at"] == data["cancel_requested_at"]
            assert normalized["terminal_reason"] == data["terminal_reason"]


def test_format_job_time_handles_legacy_and_invalid_values():
    assert format_job_time("2026-12-31 07:55:00") == "2026-12-31T07:55:00.000Z"
    assert format_job_time("2026-12-31T07:55:00Z") == "2026-12-31T07:55:00.000Z"
    assert format_job_time("2026-12-31T07:55:00.123456Z") == "2026-12-31T07:55:00.123Z"
    assert format_job_time(None) is None
    assert format_job_time("") == ""
    assert format_job_time("not-a-time") == "not-a-time"
    job = {"status": "cancelled", "created_at": "2026-12-31 07:55:00",
           "finished_at": "2026-12-31 07:56:00", "cancel_requested_at": None}
    out = normalize_job_times(job)
    assert out["created_at"] == "2026-12-31T07:55:00.000Z"
    assert out["finished_at"] == "2026-12-31T07:56:00.000Z"
    assert out["cancel_requested_at"] == out["finished_at"]
    assert out["terminal_reason"] == "cancelled"


def test_job_list_detail_stages_and_resume_normalize_old_timestamps(tmp_path, monkeypatch):
    settings = _settings(tmp_path)
    app = create_app(settings)
    import app.jobs as jobs_mod
    monkeypatch.setattr(jobs_mod, "analyze_batch", lambda *a, **k: {"analyzed": 0, "errors": 0})
    with TestClient(app) as client:
        conn = db.connect(settings.db_path)
        try:
            conn.execute(
                "INSERT INTO analysis_jobs (id,status,payload,created_at,started_at,finished_at)"
                " VALUES (?,?,?,?,?,?)",
                ("legacy-time", "failed", "{}", "2026-12-31 07:55:00",
                 "2026-12-31 07:55:02", "2026-12-31 07:56:00"),
            )
            conn.execute(
                "INSERT INTO analysis_jobs (id,status,payload,created_at,started_at,finished_at)"
                " VALUES (?,?,?,?,NULL,NULL)",
                ("null-times", "queued", "{}", "2026-12-31 08:00:00"),
            )
            conn.execute(
                "INSERT INTO analysis_jobs (id,status,payload,created_at,started_at,finished_at)"
                " VALUES (?,?,?,?,?,?)",
                ("cancelled-legacy", "cancelled", "{}", "2026-12-31 07:55:00",
                 "2026-12-31 07:55:02", "2026-12-31 07:56:00"),
            )
            conn.execute(
                "INSERT INTO analysis_jobs (id,status,payload,error,error_category,created_at)"
                " VALUES (?,?,?,?,?,?)",
                ("paused-legacy", "queued", json.dumps({"limit": 1, "force": False, "concurrency": None}),
                 "LLMBudgetExceeded: budget", "budget", "2026-12-31 07:50:00"),
            )
            run_id = db.create_analysis_run(
                conn, trigger="job", job_id="cancelled-legacy", mode="job", status="cancelled"
            )
            conn.execute(
                "UPDATE analysis_jobs SET analysis_run_id=? WHERE id=?", (run_id, "cancelled-legacy")
            )
            conn.execute(
                "INSERT INTO analysis_stage_runs (stage_key, namespace, article_id, content_hash,"
                " hash_version, stage, stage_version, analysis_version, stage_input_hash, status,"
                " analysis_run_id, created_at, queued_at, started_at, finished_at, updated_at)"
                " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                ("sk-time", "news", "c" * 32, "sha256:x", "news-analysis-input-v1",
                 "classify", "v1", "av", "h", "succeeded", run_id,
                 "2026-12-31 07:55:00", "2026-12-31 07:55:01",
                 "2026-12-31 07:55:02", "2026-12-31 07:56:00", "2026-12-31 07:56:00"),
            )
            conn.commit()
        finally:
            conn.close()
        detail = client.get("/v1/jobs/legacy-time").json()["data"]
        assert detail["created_at"] == "2026-12-31T07:55:00.000Z"
        assert detail["started_at"] == "2026-12-31T07:55:02.000Z"
        assert detail["finished_at"] == "2026-12-31T07:56:00.000Z"
        listed = {row["id"]: row for row in client.get("/v1/jobs").json()["data"]}
        assert listed["legacy-time"]["created_at"] == "2026-12-31T07:55:00.000Z"
        assert listed["null-times"]["started_at"] is None
        assert listed["null-times"]["finished_at"] is None
        assert listed["null-times"]["created_at"] == "2026-12-31T08:00:00.000Z"
        cancelled = listed["cancelled-legacy"]
        assert cancelled["finished_at"] == "2026-12-31T07:56:00.000Z"
        assert cancelled["cancel_requested_at"] == cancelled["finished_at"]
        assert cancelled["terminal_reason"] == "cancelled"
        stages = client.get("/v1/jobs/cancelled-legacy/stages").json()["data"]
        assert len(stages) == 1
        for key in ("created_at", "queued_at", "started_at", "finished_at", "updated_at"):
            assert TS_RE.match(stages[0][key]), (key, stages[0][key])
        # Resume response + later state also normalize old created_at.
        resumed = client.post("/v1/jobs/paused-legacy/resume")
        assert resumed.status_code == 202, resumed.text
        rjob = resumed.json()["data"]
        assert rjob["created_at"] == "2026-12-31T07:50:00.000Z"
        done = _wait_job(client, "paused-legacy")
        assert done["status"] == "succeeded"
        assert TS_RE.match(done["created_at"])
        assert TS_RE.match(done["finished_at"])
        # Submit response normalizes newly created timestamps too.
        submitted = client.post("/v1/jobs", json={"limit": 1})
        assert submitted.status_code == 202, submitted.text
        job = submitted.json()["data"]
        assert TS_RE.match(job["created_at"])
        assert job["started_at"] is None and job["finished_at"] is None
        done = _wait_job(client, job["id"])
        assert done["status"] == "succeeded"
        assert TS_RE.match(done["finished_at"])
