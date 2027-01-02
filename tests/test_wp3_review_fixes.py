"""WP3 review-fix regressions: M1/M2/M3 + S1/S2/S3/S4/S5/S8."""

from __future__ import annotations

import datetime as dt
import json
import os
import time
from dataclasses import replace
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app import concurrency, db, ingest, readiness, stage_queue, telemetry
from app import jobs as jobs_mod
from app.jobs import job_recovery_view
from app.llm import LLMBudgetExceeded, LLMClient, LLMError
from app.main import create_app
from app.prune import prune
from app.settings import load_settings
from app.stage_worker import StageWorkerPool


@pytest.fixture(autouse=True)
def _clean_env_and_state(monkeypatch):
    for name in list(os.environ):
        if name.lower() in ("http_proxy", "https_proxy", "all_proxy", "no_proxy"):
            monkeypatch.delenv(name, raising=False)
    telemetry.reset_circuit_breakers()
    concurrency.reset()
    yield
    telemetry.reset_circuit_breakers()
    concurrency.reset()


def _settings(tmp_path: Path, **overrides):
    base = dict(
        data_dir=tmp_path,
        news_source_mode="live",
        llm_api_key="sk-test-fake-key",
        llm_model="test-model",
        api_key="",
        require_auth=False,
        admin_password="",
        stage_queue_mode="off",
        embedding_dim=4,
        stage_retry_jitter=0.0,
    )
    base.update(overrides)
    return replace(load_settings(), **base)


def _rows(settings, sql: str, params=()):
    conn = db.connect(settings.db_path)
    try:
        return [dict(r) for r in conn.execute(sql, params).fetchall()]
    finally:
        conn.close()


def _pricing_file(tmp_path: Path, *, input_rate=1000.0, output_rate=1000.0):
    path = tmp_path / "pricing.json"
    path.write_text(
        json.dumps(
            {
                "version": "test-v1",
                "currency": "CNY",
                "models": {
                    "test-model": {
                        "input_per_mtok": input_rate,
                        "output_per_mtok": output_rate,
                        "cache_input_per_mtok": input_rate / 2,
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    return str(path)


def _article(article_id: str = "b" * 32, **overrides):
    data = {
        "id": article_id,
        "source": "src",
        "url": f"https://example.com/{article_id}",
        "title": "关于测试项目申报的通知",
        "list_title": "",
        "published_at": "2026-12-30 10:00:00",
        "published_at_utc": "2026-12-30 02:00:00",
        "timezone": "Asia/Shanghai",
        "content": "某项目申报通知：测试项目，截止2026年12月31日。",
        "raw_content": "某项目申报通知：测试项目，截止2026年12月31日。",
        "body_html": "<p>某项目申报通知</p>",
        "content_length": 30,
        "updated_at": "2026-12-30 10:00:05",
    }
    data.update(overrides)
    return data


def _event(*, event_id: str):
    return ingest.build_reconcile_event(
        namespace="news", article=_article(), event_id=event_id
    )


def _ingest(settings, *events):
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        return ingest.ingest_batch(
            conn, settings, {"schema_version": 1, "events": list(events)}
        )
    finally:
        conn.close()


# --- M1: probe TTL bound + single probe over long window + early exit --------

def test_m1_probe_lease_covers_timeout_and_second_probe_rejected(tmp_path):
    settings = _settings(
        tmp_path,
        llm_circuit_breaker_enabled=True,
        llm_circuit_min_requests=2,
        llm_circuit_error_rate=0.5,
        llm_circuit_window_seconds=60.0,
        llm_circuit_cooldown_seconds=10.0,
        llm_timeout=60.0,
    )
    db.init_db(settings.db_path)
    wall = 1_800_000_000.0
    telemetry.circuit_record(settings, status="5xx", now=wall)
    telemetry.circuit_record(settings, status="5xx", now=wall)
    allowed, info = telemetry.circuit_allow(settings, now=wall + 11.0)
    assert allowed is True and info["state"] == "half_open"
    # Old implementation expired the probe after min(cooldown,120)=10s; with the
    # bound to LLM_TIMEOUT (>=150s here) a second probe at +31s must be denied.
    second, info2 = telemetry.circuit_allow(settings, now=wall + 42.0)
    assert second is False and info2["state"] == "half_open"
    assert telemetry.provider_status(settings, now=wall + 42.0)["half_open_probe"] is True
    # Still held right before the bound; released once the lease truly expires.
    near, _ = telemetry.circuit_allow(settings, now=wall + 11.0 + 149.0)
    assert near is False
    expired, info3 = telemetry.circuit_allow(settings, now=wall + 11.0 + 151.0)
    assert expired is True and info3["state"] == "half_open"
    # Explicit release frees the probe for a new attempt (early-exit path).
    assert telemetry.circuit_probe_release(settings, now=wall + 11.0 + 152.0) is True
    again, info4 = telemetry.circuit_allow(settings, now=wall + 11.0 + 153.0)
    assert again is True and info4["state"] == "half_open"
    telemetry.circuit_record(settings, status="success", now=wall + 11.0 + 154.0)
    assert telemetry.provider_status(settings, now=wall + 11.0 + 155.0)["state"] == "closed"


def test_m1_early_exit_releases_probe_and_waits_before_final_allow(tmp_path):
    settings = _settings(
        tmp_path,
        llm_circuit_breaker_enabled=True,
        llm_circuit_min_requests=2,
        llm_circuit_error_rate=0.5,
        llm_circuit_window_seconds=600.0,
        llm_circuit_cooldown_seconds=10.0,
        llm_timeout=5.0,
        llm_model_max_concurrency=1,
        llm_max_concurrency=4,
    )
    db.init_db(settings.db_path)
    opened_at = time.time() - 20.0
    telemetry.circuit_record(settings, status="5xx", now=opened_at)
    telemetry.circuit_record(settings, status="5xx", now=opened_at)

    class BoomHttp:
        def __init__(self):
            self.calls = 0

        def post(self, *args, **kwargs):
            self.calls += 1
            raise RuntimeError("unexpected client crash")

        def close(self):
            pass

    client = LLMClient(settings)
    boom = BoomHttp()
    client._client = boom
    try:
        with pytest.raises(RuntimeError):
            client.chat_json("s", "u", retries=0)
    finally:
        client.close()
    assert boom.calls == 1
    # Probe granted before post() must be released in finally (not stuck/leaked).
    assert telemetry.provider_status(settings)["half_open_probe"] is False
    allowed, info = telemetry.circuit_allow(settings)
    assert allowed is True and info["state"] == "half_open"
    telemetry.circuit_probe_release(settings)
    assert telemetry.provider_status(settings)["half_open_probe"] is False

    # Budget rejection happens before final circuit_allow -> no probe is held.
    settings_hard = replace(
        settings,
        llm_pricing_file=_pricing_file(tmp_path),
        llm_budget_global_hard=0.1,
    )
    conn = db.connect(settings_hard.db_path)
    try:
        conn.execute(
            "INSERT INTO llm_attempts (created_at, trace_id, job_id, article_ref, stage,"
            " engine, model_version, prompt_version, attempt, duration_ms, status,"
            " http_status, input_chars, input_tokens, output_tokens, cache_hit,"
            " cache_tokens, estimated, usage_missing, cost, currency, cost_estimated,"
            " pricing_version, reservation_id, fallback_reason)"
            " VALUES (?, '', '', '', 'classify', 'llm', 'test-model', '', 1, 1,"
            " 'success', 200, 1, 1, 1, 0, 0, 0, 0, 0.5, 'CNY', 0, 'test-v1', '', '')",
            (telemetry._now_str(),),
        )
        conn.commit()
    finally:
        conn.close()
    telemetry.circuit_record(settings_hard, status="5xx", now=opened_at)
    telemetry.circuit_record(settings_hard, status="5xx", now=opened_at)
    client2 = LLMClient(settings_hard)
    try:
        with pytest.raises(LLMBudgetExceeded):
            client2.chat_json("s", "u", retries=0)
    finally:
        client2.close()
    assert telemetry.provider_status(settings_hard)["half_open_probe"] is False
    allowed2, info2 = telemetry.circuit_allow(settings_hard)
    assert allowed2 is True and info2["state"] == "half_open"
    telemetry.circuit_probe_release(settings_hard)

    # Concurrency wait timeout also happens before circuit_allow -> no probe held.
    model_key = f"{settings.llm_base_url or 'default'}|{settings.llm_model}"
    held = concurrency.acquire(
        settings, "llm_model", model_key, 1, timeout=1.0, lease_seconds=30
    )
    assert held is not None
    telemetry.circuit_record(settings, status="5xx", now=opened_at)
    telemetry.circuit_record(settings, status="5xx", now=opened_at)
    fast = replace(settings, llm_timeout=0.05, llm_model_max_concurrency=1)
    client3 = LLMClient(fast)
    try:
        with pytest.raises(LLMError) as exc_timeout:
            client3.chat_json("s", "u", retries=0)
    finally:
        client3.close()
        held.release()
    assert exc_timeout.value.status == "timeout"
    assert telemetry.provider_status(fast)["half_open_probe"] is False
    allowed3, info3 = telemetry.circuit_allow(fast)
    assert allowed3 is True and info3["state"] == "half_open"
    telemetry.circuit_probe_release(fast)


# --- M2: NULL reaper grace then stale; worker registers reaper_at -----------

def test_m2_null_reaper_stale_after_grace_and_ingest_rejected(tmp_path):
    settings = _settings(
        tmp_path,
        stage_queue_mode="worker",
        stage_lease_seconds=10,
        stage_heartbeat_seconds=2,
        stage_worker_stale_seconds=30,
        stage_worker_reaper_stale_seconds=30,
    )
    db.init_db(settings.db_path)
    now_dt = dt.datetime.now(dt.timezone.utc)
    now_iso = now_dt.strftime("%Y-%m-%dT%H:%M:%S.000Z")
    fresh_iso = now_iso
    old_iso = (now_dt - dt.timedelta(seconds=120)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "INSERT INTO stage_worker_heartbeats (worker_id, mode, started_at,"
            " heartbeat_at, stopped_at, pid, hostname, reaper_at, last_reaped_requeued,"
            " last_reaped_failed, last_error) VALUES ('w-compat','worker',?,?,NULL,1,'h',"
            " NULL,0,0,'')",
            (fresh_iso, fresh_iso),
        )
        conn.commit()
    finally:
        conn.close()
    # Fresh started_at within grace (legacy/manual heartbeat row): compatible ready.
    summary = readiness.operational_summary(settings)
    assert summary["healthy"] is True
    status, _data = readiness.collect_readiness(settings)
    assert status == 200

    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "UPDATE stage_worker_heartbeats SET started_at=? WHERE worker_id='w-compat'",
            (old_iso,),
        )
        conn.commit()
    finally:
        conn.close()
    summary = readiness.operational_summary(settings)
    assert summary["healthy"] is False
    assert "worker_reaper_stale" in summary["worker_reasons"]
    status, data = readiness.collect_readiness(settings)
    assert status == 503 and "worker_reaper_stale" in data["reasons"]

    app = create_app(replace(settings, stage_queue_mode="off"))
    with TestClient(app) as client:
        app.state.settings = replace(settings, stage_queue_mode="worker")
        before = len(_rows(settings, "SELECT 1 FROM ingest_events"))
        resp = client.post(
            "/v1/ingest/articles",
            json={"schema_version": 1, "events": [_event(event_id="e-null-reaper")]},
        )
        assert resp.status_code == 503
        assert len(_rows(settings, "SELECT 1 FROM ingest_events")) == before

    # Real worker registers an initial reaper_at (not NULL) at startup/run_once.
    conn = db.connect(settings.db_path)
    try:
        conn.execute("DELETE FROM stage_worker_heartbeats")
        conn.commit()
    finally:
        conn.close()

    class DummyLLM:
        def close(self):
            pass

    pool = StageWorkerPool(
        settings, llm=DummyLLM(), runtime=None, worker_id="w-null-test"
    )
    pool.run_once()
    row = _rows(settings, "SELECT * FROM stage_worker_heartbeats WHERE worker_id='w-null-test'")[0]
    assert row["reaper_at"] is not None
    assert row["started_at"] is not None


# --- M3 + S1: category-only paused contract and durable stage priority -------

def test_m3_category_only_paused_resume_stale_and_projection(tmp_path, monkeypatch):
    settings = _settings(tmp_path, stage_queue_mode="off")
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        for job_id, category in (
            ("cat-circuit", "circuit_open"),
            ("cat-budget", "budget"),
            ("cat-kill", "kill_switch"),
        ):
            conn.execute(
                "INSERT INTO analysis_jobs (id,status,payload,error,error_category,"
                " created_at) VALUES (?, 'queued', ?, '', ?, ?)",
                (job_id, json.dumps({"limit": 1, "force": False, "concurrency": None}),
                 category, db._now()),
            )
        conn.commit()
        for job_id, category in (
            ("cat-circuit", "circuit_open"),
            ("cat-budget", "budget"),
            ("cat-kill", "kill_switch"),
        ):
            job = db.get_analysis_job(conn, job_id)
            assert job["projection"]["state"] == "paused"
            assert job["projection"]["paused"] is True
            view = job_recovery_view(job, settings)
            assert view["paused"] is True and view["resume_available"] is True
            expected = {
                "circuit_open": "llm_circuit_open",
                "budget": "budget_limit",
                "kill_switch": "llm_kill_switch",
            }[category]
            assert view["reason_code"] == expected
            if category == "kill_switch":
                assert view["auto_resume"] is False
        # Startup stale cleanup must not fail any category-only paused job.
        marked = db.mark_stale_jobs_failed(conn, data_dir=settings.data_dir)
        assert marked == 0
        states = {
            r["id"]: r["status"]
            for r in conn.execute("SELECT id, status FROM analysis_jobs").fetchall()
        }
        assert states == {
            "cat-circuit": "queued", "cat-budget": "queued", "cat-kill": "queued"
        }
        candidates = db.list_paused_recovery_candidates(
            conn, max_attempts=3, now=dt.datetime.now(dt.timezone.utc), limit=10
        )
        assert {c["id"] for c in candidates} == {"cat-circuit", "cat-budget"}
    finally:
        conn.close()

    # API resume for category-only paused job returns 202 (previously 409).
    def _fake_analyze(_settings, limit=1, force=False, concurrency=None):
        return {"analyzed": 0, "skipped": 0, "errors": 0}

    monkeypatch.setattr(jobs_mod, "analyze_batch", _fake_analyze)
    app = create_app(settings)
    with TestClient(app) as client:
        resp = client.post("/v1/jobs/cat-circuit/resume")
        assert resp.status_code == 202, resp.text
        assert resp.json()["data"]["id"] == "cat-circuit"
        deadline = time.time() + 5
        while time.time() < deadline:
            current = client.get("/v1/jobs/cat-circuit").json()["data"]
            if current["status"] in ("succeeded", "failed"):
                break
            time.sleep(0.05)
        assert current["status"] == "succeeded"

    # _sync_linked_job writes pause error prefix + projection; durable stages win.
    settings2 = _settings(tmp_path / "sync", stage_queue_mode="worker")
    db.init_db(settings2.db_path)
    conn = db.connect(settings2.db_path)
    try:
        db.create_analysis_job(
            conn, job_id="sync-job",
            payload={"limit": 1, "force": False, "concurrency": None},
        )
        run_id = db.create_analysis_run(
            conn, trigger="job", job_id="sync-job", mode="job", status="running"
        )
        conn.execute(
            "UPDATE analysis_jobs SET analysis_run_id=?, status='running' WHERE id='sync-job'",
            (run_id,),
        )
        now_iso = db._now_utc()
        conn.execute(
            "INSERT INTO analysis_stage_runs (stage_key, namespace, article_id,"
            " content_hash, hash_version, stage, stage_version, analysis_version,"
            " stage_input_hash, status, error_category, error_summary, analysis_run_id,"
            " updated_at, created_at, queued_at, next_attempt_at)"
            " VALUES ('sk-sync','news',?,?, 'news-analysis-input-v1','classify','v1',"
            " 'av', 'h', 'retryable', 'circuit_open', 'LLM circuit open', ?, ?, ?, ?, ?)",
            ("c" * 32, "sha256:x", run_id, now_iso, now_iso, now_iso, now_iso),
        )
        conn.commit()
        stage_queue.refresh_run_status(conn, run_id, now=dt.datetime.now(dt.timezone.utc))
        conn.commit()
        job = db.get_analysis_job(conn, "sync-job")
        assert job["error_category"] == "circuit_open"
        assert job["error"].startswith("LLMCircuitOpen")
        assert job["projection"]["state"] == "paused"
        # S1: durable stage running overrides paused job row.
        conn.execute(
            "UPDATE analysis_stage_runs SET status='running', heartbeat_at=? WHERE stage_key='sk-sync'",
            (now_iso,),
        )
        conn.commit()
        running_job = db.get_analysis_job(conn, "sync-job")
        assert running_job["projection"]["state"] == "running"
        assert running_job["projection"]["paused"] is False
        # All stages succeeded -> succeeded even if job row still says paused.
        conn.execute(
            "UPDATE analysis_stage_runs SET status='succeeded', degraded=0 WHERE stage_key='sk-sync'"
        )
        conn.commit()
        done_job = db.get_analysis_job(conn, "sync-job")
        assert done_job["projection"]["state"] == "succeeded"
        assert done_job["projection"]["paused"] is False
        # Claiming a paused run clears paused fields on run + linked job.
        conn.execute(
            "UPDATE analysis_jobs SET status='queued', error='LLMCircuitOpen: x',"
            " error_category='circuit_open' WHERE id='sync-job'"
        )
        conn.execute(
            "UPDATE analysis_stage_runs SET status='retryable', lease_owner=NULL,"
            " lease_until=NULL, lease_epoch=0, next_attempt_at=? WHERE stage_key='sk-sync'",
            (now_iso,),
        )
        conn.execute(
            "UPDATE analysis_runs SET status='queued', error_category='circuit_open' WHERE id=?",
            (run_id,),
        )
        conn.commit()
        claimed = stage_queue.claim_stages(
            conn, worker_id="w-claim", namespace="news", limit=1,
            lease_seconds=30, now=dt.datetime.now(dt.timezone.utc),
        )
        assert len(claimed) == 1
        claimed_job = db.get_analysis_job(conn, "sync-job")
        assert claimed_job["status"] == "running"
        assert claimed_job["error"] == ""
        assert claimed_job["error_category"] is None
        run_row = conn.execute("SELECT * FROM analysis_runs WHERE id=?", (run_id,)).fetchone()
        assert run_row["status"] == "running" and run_row["error_category"] is None
    finally:
        conn.close()


# --- S2/S3/S4: fallback observability, budget TTL, settled-cost accounting ---

def test_s2_s3_s4_fallback_stats_budget_ttl_and_settled_accounting(tmp_path, monkeypatch, caplog):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    missing = replace(settings, data_dir=tmp_path / "no-db-here")
    with caplog.at_level("WARNING", logger="news_insight.concurrency"):
        handle = concurrency.acquire(missing, "llm_provider", "p", 1, timeout=0.5)
    assert handle is not None and handle.kind == "local"
    handle.release()
    stats = concurrency.fallback_stats()
    assert stats["fallback_count"] >= 1
    assert stats["degraded"] is True
    assert stats["last_reason"] == "db_missing"
    assert any("共享并发租约不可用" in rec.message for rec in caplog.records)
    summary = readiness.operational_summary(settings)
    assert summary["shared_concurrency"]["fallback_count"] >= 1
    assert summary["shared_concurrency"]["degraded"] is True
    app = create_app(settings)
    with TestClient(app) as client:
        health = client.get("/v1/health/details").json()["data"]
        assert health["stage_runtime"]["shared_concurrency"]["fallback_count"] >= 1

    # S3: reservation TTL must outlive an in-flight request (LLM_TIMEOUT*2+30).
    ttl_settings = _settings(
        tmp_path / "ttl",
        llm_pricing_file=_pricing_file(tmp_path),
        llm_budget_global_hard=1.0,
        llm_timeout=500.0,
        llm_budget_reservation_ttl_seconds=10,
    )
    db.init_db(ttl_settings.db_path)
    wall = 1_800_000_000.0
    result = telemetry.reserve_budget(ttl_settings, wall_now=wall)
    assert result["allowed"] is True
    assert result["expires_at"] - wall >= 500.0 * 2.0 + 30.0

    # S4: a failed llm_attempts insert must not let hard budget spend disappear.
    s4_settings = _settings(
        tmp_path / "s4",
        llm_pricing_file=_pricing_file(tmp_path),
        llm_budget_global_hard=0.15,
    )
    db.init_db(s4_settings.db_path)
    reservation = telemetry.reserve_budget(
        s4_settings, estimated_cost=0.2, wall_now=1_800_000_000.0
    )
    assert reservation["allowed"] is True and reservation["reservation_id"]
    original_insert = telemetry._insert_row

    def fail_attempt_insert(db_path, table, row):
        if table == "llm_attempts":
            raise RuntimeError("simulated telemetry write failure")
        return original_insert(db_path, table, row)

    monkeypatch.setattr(telemetry, "_insert_row", fail_attempt_insert)
    row = telemetry.record_attempt(
        s4_settings,
        stage="classify",
        model_version="test-model",
        status="success",
        input_chars=10,
        input_tokens=100,
        output_tokens=100,
        reservation_id=reservation["reservation_id"],
    )
    assert row["cost"] is not None and row["cost"] > 0.15
    telemetry.settle_budget(s4_settings, reservation["reservation_id"], cost=row["cost"])
    conn = db.connect(s4_settings.db_path)
    try:
        usage = telemetry.budget_usage(s4_settings.db_path)
        evaluation = telemetry.evaluate_budget(s4_settings)
        attempts_count = conn.execute("SELECT COUNT(*) FROM llm_attempts").fetchone()[0]
    finally:
        conn.close()
    assert attempts_count == 0
    assert usage["global"] == round(row["cost"], 8) or abs(usage["global"] - row["cost"]) < 1e-9
    assert usage["global_attempts"] == 1
    assert evaluation["hard_exceeded"] is True
    assert evaluation["reason"] == "budget_hard_limit"

    # When the attempt row exists, settled reservation is not double counted.
    monkeypatch.setattr(telemetry, "_insert_row", original_insert)
    s4b = _settings(
        tmp_path / "s4b",
        llm_pricing_file=_pricing_file(tmp_path),
        llm_budget_global_hard=1.0,
    )
    db.init_db(s4b.db_path)
    reservation2 = telemetry.reserve_budget(s4b, wall_now=1_800_000_000.0)
    row2 = telemetry.record_attempt(
        s4b,
        stage="classify",
        model_version="test-model",
        status="success",
        input_chars=10,
        input_tokens=100,
        output_tokens=100,
        reservation_id=reservation2["reservation_id"],
    )
    telemetry.settle_budget(s4b, reservation2["reservation_id"], cost=row2["cost"])
    usage2 = telemetry.budget_usage(s4b.db_path)
    assert abs(usage2["global"] - row2["cost"]) < 1e-9


# --- S5/S8: stages status validation without run; prune heartbeat history ----

def test_s5_s8_stages_status_validation_and_prune_heartbeat_history(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "INSERT INTO analysis_jobs (id,status,payload,created_at) VALUES"
            " ('legacy-no-run','queued','{}',?)",
            (db._now(),),
        )
        conn.commit()
    finally:
        conn.close()
    app = create_app(settings)
    with TestClient(app) as client:
        bad = client.get("/v1/jobs/legacy-no-run/stages?status=bogus")
        assert bad.status_code == 422
        ok = client.get("/v1/jobs/legacy-no-run/stages?status=queued")
        assert ok.status_code == 200 and ok.json()["data"] == []

    # S8: prune removes old stopped/expired heartbeat rows, keeps fresh active ones.
    now_iso = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "INSERT INTO stage_worker_heartbeats (worker_id,mode,started_at,heartbeat_at,"
            "stopped_at,pid,hostname,reaper_at,last_reaped_requeued,last_reaped_failed,"
            " last_error) VALUES ('old-stopped','worker','2020-01-01T00:00:00.000Z',"
            " '2020-01-01T00:00:00.000Z','2020-01-01T00:00:00.000Z',1,'h',"
            " '2020-01-01T00:00:00.000Z',0,0,'')"
        )
        conn.execute(
            "INSERT INTO stage_worker_heartbeats (worker_id,mode,started_at,heartbeat_at,"
            " stopped_at,pid,hostname,reaper_at,last_reaped_requeued,last_reaped_failed,"
            " last_error) VALUES ('old-heartbeat','worker','2020-01-01T00:00:00.000Z',"
            " '2020-01-01T00:00:00.000Z',NULL,2,'h','2020-01-01T00:00:00.000Z',0,0,'')"
        )
        conn.execute(
            "INSERT INTO stage_worker_heartbeats (worker_id,mode,started_at,heartbeat_at,"
            " stopped_at,pid,hostname,reaper_at,last_reaped_requeued,last_reaped_failed,"
            " last_error) VALUES ('fresh-active','worker',?,?,NULL,3,'h',?,0,0,'')",
            (now_iso, now_iso, now_iso),
        )
        conn.commit()
    finally:
        conn.close()
    result = prune(settings, days=30)
    assert result.get("worker_heartbeats_pruned") == 2
    remaining = {
        r["worker_id"]
        for r in _rows(settings, "SELECT worker_id FROM stage_worker_heartbeats")
    }
    assert remaining == {"fresh-active"}
