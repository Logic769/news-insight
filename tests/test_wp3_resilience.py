"""WP3 durable stage state, job projection, worker health, shared concurrency,
atomic LLM budget, persistent circuit breaker, OS-kill recovery and telemetry tests.
"""

from __future__ import annotations

import copy
import datetime as dt
import json
import os
import subprocess
import sys
import threading
import time
from dataclasses import replace
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app import concurrency, db, ingest, readiness, stage_queue, telemetry
from app.llm import LLMBudgetExceeded, LLMClient, LLMError
from app.main import create_app
from app.settings import load_settings
from app.stage_worker import StageWorkerPool

ROOT = Path(__file__).resolve().parent.parent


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


def _article(article_id: str = "a" * 32, **overrides):
    data = {
        "id": article_id,
        "source": "src",
        "url": f"https://example.com/{article_id}",
        "title": "关于测试项目申报的通知",
        "list_title": "",
        "published_at": "2026-12-30 10:00:00",
        "published_at_utc": "2026-12-30 02:00:00",
        "timezone": "Asia/Shanghai",
        "content": "某项目申报通知：测试项目，截止2026年12月31日。人工智能方向。",
        "raw_content": "某项目申报通知：测试项目，截止2026年12月31日。人工智能方向。",
        "body_html": "<p>某项目申报通知</p>",
        "content_length": 36,
        "updated_at": "2026-12-30 10:00:05",
    }
    data.update(overrides)
    return data


def _event(article: dict | None = None, *, event_id: str):
    return ingest.build_reconcile_event(
        namespace="news", article=article or _article(), event_id=event_id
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


def _rows(settings, sql: str, params=()):
    conn = db.connect(settings.db_path)
    try:
        return [dict(r) for r in conn.execute(sql, params).fetchall()]
    finally:
        conn.close()


class FakeLLM:
    DEFAULT_RESPONSES = {
        "classify": {
            "category": {"id": "project_application", "confidence": 0.9, "evidence": "申报"},
            "industry": {"id": "next_gen_it", "confidence": 0.8, "evidence": "人工智能"},
        },
        "relevance": {"score": 80, "reason": "与政策相关"},
        "tags": {"tags": [{"id": "project_application", "confidence": 0.9, "evidence": "申报"}]},
        "extract": {
            "fields": {
                "deadline": {
                    "value": "2026-12-31",
                    "raw_text": "截止2026年12月31日",
                    "confidence": 0.9,
                }
            }
        },
        "value": {
            "value_score": 85,
            "category_fit": 90,
            "suggested_category": "project_application",
            "reason": "值得关注",
            "evidence": "申报",
        },
    }

    def __init__(self, settings, *, failures: dict[str, list[dict]] | None = None):
        self.settings = settings
        self.available = True
        self.calls: list[str] = []
        self.failures = {k: list(v) for k, v in (failures or {}).items()}
        self.responses = copy.deepcopy(self.DEFAULT_RESPONSES)

    def chat_json(self, system: str, user: str, *, retries: int = 2) -> dict:
        ctx = telemetry.current_context()
        stage = ctx.get("stage") or "unknown"
        self.calls.append(stage)
        queue = self.failures.get(stage)
        spec = queue.pop(0) if queue else None
        if spec:
            kind = str(spec.get("kind") or "")
            http_status = spec.get("http_status")
            if kind == "400":
                kind, http_status = "client_error", 400
            elif kind == "429":
                http_status = 429
            elif kind == "5xx":
                http_status = 503
            telemetry.record_attempt(
                self.settings,
                stage=stage,
                prompt_version=ctx.get("prompt_version", ""),
                engine="llm",
                model_version=self.settings.llm_model,
                attempt=1,
                status=kind,
                http_status=http_status,
                input_chars=1,
                retry_after=spec.get("retry_after"),
            )
            raise LLMError(
                "fake provider failure",
                status=kind,
                http_status=http_status,
                retry_after=spec.get("retry_after"),
            )
        telemetry.record_attempt(
            self.settings,
            stage=stage,
            prompt_version=ctx.get("prompt_version", ""),
            engine="llm",
            model_version=self.settings.llm_model,
            attempt=1,
            status="success",
            input_chars=1,
            input_tokens=10,
            output_tokens=5,
        )
        return copy.deepcopy(self.responses.get(stage) or {})


class FakeRuntime:
    def __init__(self, *, dim: int = 4):
        self.available = True
        self.dim = dim
        self.calls = 0

    def embed_texts(self, texts):
        self.calls += 1
        return [[0.5] * self.dim for _ in texts]


class Clock:
    def __init__(self, current: dt.datetime | None = None):
        self.current = current or dt.datetime(2026, 12, 31, 0, 0, tzinfo=dt.timezone.utc)

    def __call__(self):
        return self.current

    def advance(self, seconds: float):
        self.current = self.current + dt.timedelta(seconds=seconds)
        return self.current


def _pool(settings, llm, runtime, *, clock=None, worker_id="worker-a"):
    return StageWorkerPool(
        settings,
        llm=llm,
        runtime=runtime,
        clock=clock or (lambda: dt.datetime.now(dt.timezone.utc)),
        worker_id=worker_id,
        rng=None,
    )


def _pricing_file(tmp_path: Path, *, input_rate=1000.0, output_rate=1000.0, currency="CNY"):
    path = tmp_path / "pricing.json"
    path.write_text(
        json.dumps(
            {
                "version": "test-v1",
                "currency": currency,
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


# --- 1. stage state model and durable job projection ------------------------

def test_stage_state_model_query_and_job_projection_partial(tmp_path):
    settings = _settings(tmp_path, stage_queue_mode="worker", stage_max_attempts=2)
    res = _ingest(settings, _event(event_id="e-wp3-state"))
    run_id = res["results"][0]["analysis_run_id"]
    conn = db.connect(settings.db_path)
    try:
        db.create_analysis_job(
            conn,
            job_id="job-partial",
            payload={"limit": 1, "force": False, "concurrency": None},
        )
        conn.execute(
            "UPDATE analysis_jobs SET analysis_run_id=?, status='running' WHERE id=?",
            (run_id, "job-partial"),
        )
        conn.execute("UPDATE analysis_runs SET job_id=? WHERE id=?", ("job-partial", run_id))
        conn.commit()
    finally:
        conn.close()
    llm = FakeLLM(settings, failures={"classify": [{"kind": "400"}]})
    runtime = FakeRuntime()
    pool = _pool(settings, llm, runtime)
    summary = pool.run_once()
    assert summary["failed"] >= 1
    rows = _rows(settings, "SELECT * FROM analysis_stage_runs WHERE analysis_run_id=?", (run_id,))
    by_stage = {r["stage"]: r for r in rows}
    assert by_stage["classify"]["status"] == "failed"
    assert by_stage["classify"]["error_category"] == "invalid_request"
    assert by_stage["classify"]["attempt"] == 1
    assert by_stage["normalize"]["status"] == "succeeded"
    assert by_stage["relevance"]["status"] == "failed"
    assert by_stage["relevance"]["error_category"] == "dependency_failed"

    conn = db.connect(settings.db_path)
    try:
        states = stage_queue.load_stage_state(conn, run_id=run_id)
        failed = stage_queue.load_stage_state(conn, run_id=run_id, status="failed")
    finally:
        conn.close()
    assert len(states) == 7 and failed
    for row in states:
        for key in (
            "stage_key", "status", "state", "attempt", "retry_count", "lease_owner",
            "lease_until", "lease_epoch", "stage_version", "stage_input_hash", "engine",
            "error_category", "next_attempt_at", "retry_after_at", "retry_at",
            "started_at", "finished_at", "analysis_run_id",
        ):
            assert key in row
    classify_row = next(r for r in states if r["stage"] == "classify")
    assert classify_row["stage_input_hash"]
    assert classify_row["started_at"] and classify_row["finished_at"]
    assert classify_row["lease_epoch"] >= 1

    app = create_app(replace(settings, stage_queue_mode="off"))
    with TestClient(app) as client:
        job = client.get("/v1/jobs/job-partial").json()["data"]
        assert job["projection"]["state"] == "partial"
        assert job["projection"]["derived_from"] == "stage_queue"
        assert job["projection"]["partial"] is True
        assert job["recovery"]["paused"] is False
        stages_resp = client.get("/v1/jobs/job-partial/stages?status=failed")
        assert stages_resp.status_code == 200
        data = stages_resp.json()["data"]
        assert data and all(item["status"] == "failed" for item in data)
        assert all("article_id" not in item and item["article_ref"] for item in data)
        assert all(item["article_ref"] != "a" * 32 for item in data)
        bad = client.get("/v1/jobs/job-partial/stages?status=bogus")
        assert bad.status_code == 422
        missing = client.get("/v1/jobs/nope/stages")
        assert missing.status_code == 404

    # Durable stage truth wins over a stale job row: all stages succeeded while
    # job row still says running -> projection succeeded.
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "UPDATE analysis_stage_runs SET status='succeeded', degraded=0,"
            " error_category=NULL, finished_at=COALESCE(finished_at, updated_at)"
            " WHERE analysis_run_id=?",
            (run_id,),
        )
        conn.execute(
            "UPDATE analysis_jobs SET status='running', partial=0, degraded=0 WHERE id=?",
            ("job-partial",),
        )
        conn.commit()
        job = db.get_analysis_job(conn, "job-partial")
    finally:
        conn.close()
    assert job["projection"]["state"] == "succeeded"
    assert job["projection"]["derived_from"] == "stage_queue"

    # Degraded stage -> degraded projection; paused job -> paused projection.
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "UPDATE analysis_stage_runs SET degraded=1 WHERE analysis_run_id=? AND stage='classify'",
            (run_id,),
        )
        conn.execute("UPDATE analysis_jobs SET status='succeeded' WHERE id=?", ("job-partial",))
        conn.commit()
        assert db.get_analysis_job(conn, "job-partial")["projection"]["state"] == "degraded"
        conn.execute(
            "INSERT INTO analysis_jobs (id,status,payload,error,error_category,created_at)"
            " VALUES ('job-paused','queued','{}','LLMCircuitOpen: open','circuit_open',?)",
            (db._now(),),
        )
        conn.commit()
        paused = db.get_analysis_job(conn, "job-paused")
        assert paused["projection"]["state"] == "paused"
        assert paused["projection"]["paused"] is True
    finally:
        conn.close()


# --- 2. worker heartbeat / reaper / readiness / ingest gate -----------------

def test_worker_heartbeat_reaper_readiness_queue_lag_and_ingest_gate(tmp_path):
    settings = _settings(tmp_path, stage_queue_mode="worker", stage_lease_seconds=10,
                         stage_heartbeat_seconds=2, stage_worker_stale_seconds=20,
                         stage_worker_reaper_stale_seconds=30)
    db.init_db(settings.db_path)
    status, data = readiness.collect_readiness(settings)
    assert status == 503
    assert "worker_heartbeat_missing" in data["reasons"]
    summary = readiness.operational_summary(settings)
    assert summary["healthy"] is False
    assert summary["worker_reasons"] == ["worker_heartbeat_missing"]

    pool = _pool(settings, FakeLLM(settings), FakeRuntime(), worker_id="w-hb")
    pool.start()
    try:
        deadline = time.time() + 5
        row = None
        while time.time() < deadline:
            rows = _rows(settings, "SELECT * FROM stage_worker_heartbeats WHERE worker_id='w-hb'")
            if rows and rows[0]["reaper_at"]:
                row = rows[0]
                break
            time.sleep(0.05)
        assert row is not None
        assert row["stopped_at"] is None
        assert row["mode"] == "worker"
        summary = readiness.operational_summary(settings)
        assert summary["healthy"] is True
        assert summary["worker"]["fresh_workers"] == 1
        assert summary["worker"]["reaper_age_seconds"] is not None
    finally:
        pool.stop()
    row = _rows(settings, "SELECT * FROM stage_worker_heartbeats WHERE worker_id='w-hb'")[0]
    assert row["stopped_at"] is not None
    summary = readiness.operational_summary(settings)
    assert summary["healthy"] is False
    assert summary["worker_reasons"] == ["worker_stopped"]

    # Reaper staleness while heartbeat fresh -> not ready.
    conn = db.connect(settings.db_path)
    try:
        old = "2020-01-01T00:00:00.000Z"
        now_iso = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
        conn.execute("DELETE FROM stage_worker_heartbeats")
        conn.execute(
            "INSERT INTO stage_worker_heartbeats (worker_id,mode,started_at,heartbeat_at,"
            "stopped_at,pid,hostname,reaper_at,last_reaped_requeued,last_reaped_failed,last_error)"
            " VALUES ('w-reaper','worker',?,?,NULL,1,'h',?,0,0,'')",
            (now_iso, now_iso, old),
        )
        conn.commit()
    finally:
        conn.close()
    status, data = readiness.collect_readiness(settings)
    assert status == 503
    assert "worker_reaper_stale" in data["reasons"]
    assert data["checks"]["stage_worker"]["ok"] is False

    # Fresh heartbeat + fresh reaper + queued old stage -> queue lag exposed.
    conn = db.connect(settings.db_path)
    try:
        now_iso = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
        conn.execute(
            "UPDATE stage_worker_heartbeats SET reaper_at=? WHERE worker_id='w-reaper'",
            (now_iso,),
        )
        conn.commit()
    finally:
        conn.close()
    _ingest(settings, _event(event_id="e-lag"))
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "UPDATE analysis_stage_runs SET queued_at='2020-01-01T00:00:00.000Z',"
            " created_at='2020-01-01T00:00:00.000Z'"
        )
        conn.commit()
    finally:
        conn.close()
    summary = readiness.operational_summary(settings)
    assert summary["queue"]["oldest_queued_age_seconds"] > summary["queue"]["max_oldest_seconds"]
    assert "queue_oldest_too_old" in summary["reasons"]
    assert summary["queue"]["ok"] is False
    status, data = readiness.collect_readiness(settings)
    assert status == 503
    assert "queue_oldest_too_old" in data["reasons"]

    # /health exposes stage runtime without failing liveness.
    app = create_app(replace(settings, stage_queue_mode="off"))
    with TestClient(app) as client:
        health = client.get("/health")
        assert health.status_code == 200
        assert "stage_runtime" not in health.json()
        details = client.get("/v1/health/details")
        assert details.status_code == 200
        runtime = details.json()["data"]["stage_runtime"]
        assert "queue" in runtime and "worker" in runtime
        assert runtime["queue"]["queued"] == 7

    # Ingest gate: mode=worker with unhealthy worker rejects (not successful consumption).
    app = create_app(replace(settings, stage_queue_mode="off"))
    with TestClient(app) as client:
        app.state.settings = replace(settings, stage_queue_mode="worker")
        # Worker unhealthy (stale heartbeat) -> ingest fails closed.
        conn = db.connect(settings.db_path)
        try:
            conn.execute(
                "UPDATE stage_worker_heartbeats SET heartbeat_at='2020-01-01T00:00:00.000Z',"
                " reaper_at='2020-01-01T00:00:00.000Z'"
            )
            conn.commit()
        finally:
            conn.close()
        before_events = len(_rows(settings, "SELECT * FROM ingest_events"))
        rejected = client.post(
            "/v1/ingest/articles",
            json={"schema_version": 1, "events": [_event(event_id="e-gate-reject")]},
        )
        assert rejected.status_code == 503
        assert "Retry-After" in rejected.headers
        assert len(_rows(settings, "SELECT * FROM ingest_events")) == before_events
        # Fresh heartbeat + reaper -> accepted.
        conn = db.connect(settings.db_path)
        try:
            now_iso = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
            conn.execute("DELETE FROM stage_worker_heartbeats")
            conn.execute(
                "INSERT INTO stage_worker_heartbeats (worker_id,mode,started_at,heartbeat_at,"
                "stopped_at,pid,hostname,reaper_at,last_reaped_requeued,last_reaped_failed,last_error)"
                " VALUES ('w-live','worker',?,?,NULL,1,'h',?,0,0,'')",
                (now_iso, now_iso, now_iso),
            )
            conn.commit()
        finally:
            conn.close()
        accepted = client.post(
            "/v1/ingest/articles",
            json={"schema_version": 1, "events": [_event(event_id="e-gate-ok")]},
        )
        assert accepted.status_code == 200
        # enqueue_only still accepts without a worker (no consumer expected).
        app.state.settings = replace(settings, stage_queue_mode="enqueue_only")
        enqueue = client.post(
            "/v1/ingest/articles",
            json={"schema_version": 1, "events": [_event(event_id="e-gate-enqueue")]},
        )
        assert enqueue.status_code == 200


# --- 3. shared concurrency leases: cross-process, release, crash expiry -----

def test_shared_concurrency_leases_cross_process_release_and_crash_expiry(tmp_path):
    settings = _settings(tmp_path, concurrency_lease_seconds=60)
    db.init_db(settings.db_path)
    first = concurrency.acquire(settings, "llm_model", "m1", 1, timeout=0.5)
    assert first is not None and first.kind == "db"
    second = concurrency.acquire(settings, "llm_model", "m1", 1, timeout=0.15)
    assert second is None
    first.release()
    second = concurrency.acquire(settings, "llm_model", "m1", 1, timeout=0.5)
    assert second is not None
    second.release()
    # Owner safety: releasing twice or with another owner does not free another's slot.
    a = concurrency.acquire(settings, "llm_provider", "p", 1, timeout=0.5)
    assert a is not None
    a.release()
    a.release()
    b = concurrency.acquire(settings, "llm_provider", "p", 1, timeout=0.5)
    assert b is not None
    b.release()
    # Crash expiry: a child process holds a lease and dies via os._exit without release.
    child_code = (
        "import os, sys; from pathlib import Path; from types import SimpleNamespace;"
        "from app import concurrency;"
        "s=SimpleNamespace(db_path=Path(sys.argv[1]), concurrency_lease_seconds=60);"
        "h=concurrency.acquire(s,'llm_provider','crash-key',1,timeout=2.0,lease_seconds=1.0);"
        "print('ok' if h is not None else 'none', flush=True);"
        "os._exit(0)"
    )
    env = {k: v for k, v in os.environ.items()
           if k.lower() not in ("http_proxy", "https_proxy", "all_proxy", "no_proxy")}
    proc = subprocess.Popen(
        [sys.executable, "-c", child_code, str(settings.db_path)],
        cwd=str(ROOT), env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    out, err = proc.communicate(timeout=30)
    assert proc.returncode == 0, err
    assert out.strip() == "ok"
    # Still within TTL -> blocked for another process.
    blocked = concurrency.acquire(settings, "llm_provider", "crash-key", 1, timeout=0.1)
    assert blocked is None
    time.sleep(1.15)
    reclaimed = concurrency.acquire(settings, "llm_provider", "crash-key", 1, timeout=1.0)
    assert reclaimed is not None
    reclaimed.release()
    # DB busy: lock held by another connection does not crash; times out cleanly.
    conn = db.connect(settings.db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        busy = concurrency.acquire(settings, "news_source", "src", 1, timeout=0.15)
        assert busy is None
        conn.rollback()
    finally:
        conn.close()
    after = concurrency.acquire(settings, "news_source", "src", 1, timeout=0.5)
    assert after is not None
    after.release()


def test_llm_client_cross_instance_shared_limit_uses_db_leases(tmp_path):
    settings = _settings(tmp_path, llm_model_max_concurrency=1, llm_max_concurrency=4)
    db.init_db(settings.db_path)
    active = {"n": 0, "max": 0, "lock": threading.Lock()}

    class FakeHttp:
        def __init__(self):
            self.calls = 0

        def post(self, *args, **kwargs):
            with active["lock"]:
                active["n"] += 1
                active["max"] = max(active["max"], active["n"])
                self.calls += 1
            time.sleep(0.08)
            with active["lock"]:
                active["n"] -= 1
            return type(
                "Resp", (),
                {"status_code": 200, "headers": {}, "text": "",
                 "json": lambda self: {"choices": [{"message": {"content": '{"ok": true}'}}]}},
            )()

        def close(self):
            pass

    clients = [LLMClient(settings), LLMClient(settings)]
    for client in clients:
        client._client = FakeHttp()
    results: list[dict] = []
    errors: list[BaseException] = []

    def call(client):
        try:
            results.append(client.chat_json("s", "u", retries=0))
        except BaseException as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=call, args=(c,)) for c in clients]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=15)
    for client in clients:
        client.close()
    assert not errors and len(results) == 2
    assert active["max"] == 1
    assert concurrency.active_lease_count(settings) == 0


# --- 4. OS kill, lease expiry, restart only unfinished stages ----------------

def test_os_kill_lease_expiry_reaps_and_restart_only_runs_unfinished(tmp_path):
    settings = _settings(
        tmp_path,
        stage_queue_mode="worker",
        stage_max_attempts=5,
        stage_lease_seconds=2,
        stage_heartbeat_seconds=1,
        stage_retry_base_seconds=0.1,
        stage_retry_max_seconds=1.0,
        stage_retry_jitter=0.0,
        embedding_dim=4,
    )
    _ingest(settings, _event(event_id="e-oskill"))
    clock = Clock()
    child_code = (
        "import os, sys, datetime as dt; from pathlib import Path; from app import db, stage_queue;"
        "conn=db.connect(Path(sys.argv[1]));"
        "rows=stage_queue.claim_stages(conn, worker_id='killed-worker', namespace='news',"
        " limit=1, lease_seconds=2, now=dt.datetime(2026,12,31,0,0,tzinfo=dt.timezone.utc));"
        "print(len(rows), flush=True); os._exit(0)"
    )
    env = {k: v for k, v in os.environ.items()
           if k.lower() not in ("http_proxy", "https_proxy", "all_proxy", "no_proxy")}
    proc = subprocess.Popen(
        [sys.executable, "-c", child_code, str(settings.db_path)],
        cwd=str(ROOT), env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    out, err = proc.communicate(timeout=30)
    assert proc.returncode == 0, err
    assert out.strip() == "1"
    killed = _rows(
        settings,
        "SELECT * FROM analysis_stage_runs WHERE lease_owner='killed-worker'",
    )
    assert len(killed) == 1 and killed[0]["status"] == "running"
    assert killed[0]["lease_epoch"] == 1 and killed[0]["attempt"] == 1

    # Lease has not expired yet -> reaper leaves it running.
    conn = db.connect(settings.db_path)
    try:
        early = stage_queue.reap_expired(
            conn, cfg=stage_queue.RetryConfig.from_settings(settings), now=clock()
        )
    finally:
        conn.close()
    assert early["requeued"] == 0 and early["failed"] == 0

    clock.advance(10)
    conn = db.connect(settings.db_path)
    try:
        reaped = stage_queue.reap_expired(
            conn, cfg=stage_queue.RetryConfig.from_settings(settings), now=clock()
        )
    finally:
        conn.close()
    assert reaped["requeued"] == 1
    row = _rows(settings, "SELECT * FROM analysis_stage_runs WHERE lease_owner IS NULL AND status='retryable'")
    assert row and row[0]["error_category"] == "lease_expired"
    assert row[0]["retry_count"] == 1

    clock.advance(5)
    llm = FakeLLM(settings)
    runtime = FakeRuntime()
    pool = _pool(settings, llm, runtime, clock=clock, worker_id="restarted")
    summary = pool.run_once()
    assert summary["failed"] == 0
    stages = _rows(settings, "SELECT * FROM analysis_stage_runs")
    assert all(s["status"] == "succeeded" for s in stages)
    assert sorted(llm.calls) == ["classify", "extract", "relevance", "tags", "value"]
    attempts = _rows(settings, "SELECT stage, COUNT(*) AS n FROM llm_attempts GROUP BY stage")
    assert {r["stage"]: r["n"] for r in attempts} == {
        "classify": 1, "extract": 1, "relevance": 1, "tags": 1, "value": 1,
    }


def test_restart_reruns_only_failed_stage_without_double_billing(tmp_path):
    settings = _settings(
        tmp_path,
        stage_queue_mode="worker",
        stage_max_attempts=3,
        stage_lease_seconds=10,
        stage_retry_base_seconds=0.1,
        stage_retry_max_seconds=1.0,
        stage_retry_jitter=0.0,
        embedding_dim=4,
    )
    _ingest(settings, _event(event_id="e-retry-only"))
    clock = Clock()
    llm1 = FakeLLM(settings, failures={"tags": [{"kind": "429", "retry_after": 1.0}]})
    runtime = FakeRuntime()
    pool1 = _pool(settings, llm1, runtime, clock=clock, worker_id="w1")
    summary = pool1.run_once()
    assert summary["retryable"] >= 1
    stages = _rows(settings, "SELECT stage, status, attempt FROM analysis_stage_runs ORDER BY stage")
    by_stage = {r["stage"]: r for r in stages}
    assert by_stage["tags"]["status"] == "retryable"
    assert by_stage["classify"]["status"] == "succeeded"
    assert by_stage["extract"]["status"] == "queued"
    assert by_stage["value"]["status"] == "queued"
    first_calls = list(llm1.calls)
    assert first_calls.count("classify") == 1 and first_calls.count("tags") == 1

    clock.advance(2)
    llm2 = FakeLLM(settings)
    pool2 = _pool(settings, llm2, runtime, clock=clock, worker_id="w2")
    summary2 = pool2.run_once()
    assert summary2["failed"] == 0
    stages = _rows(settings, "SELECT stage, status, attempt FROM analysis_stage_runs ORDER BY stage")
    by_stage = {r["stage"]: r for r in stages}
    assert all(r["status"] == "succeeded" for r in stages)
    assert by_stage["tags"]["attempt"] == 2
    assert by_stage["classify"]["attempt"] == 1
    # Succeeded stages were not re-executed / re-billed on restart.
    assert llm2.calls.count("classify") == 0
    assert llm2.calls.count("relevance") == 0
    assert llm2.calls.count("tags") == 1
    assert llm2.calls.count("extract") == 1
    assert llm2.calls.count("value") == 1
    attempts = _rows(settings, "SELECT stage, COUNT(*) AS n FROM llm_attempts GROUP BY stage")
    counts = {r["stage"]: r["n"] for r in attempts}
    assert counts == {"classify": 1, "extract": 1, "relevance": 1, "tags": 2, "value": 1}
    assert _rows(settings, "SELECT COUNT(*) AS n FROM analyzed_articles")[0]["n"] == 1


# --- 5. atomic budget reservation races --------------------------------------

def test_budget_reservation_race_reserve_settle_release(tmp_path):
    settings = _settings(
        tmp_path,
        llm_pricing_file=_pricing_file(tmp_path),
        llm_budget_global_hard=0.5,
    )
    db.init_db(settings.db_path)
    wall = 1_800_000_000.0
    now = dt.datetime(2026, 12, 31, 0, 0, tzinfo=dt.timezone.utc)
    barrier = threading.Barrier(8)
    results: list[dict] = []
    lock = threading.Lock()

    def worker():
        barrier.wait()
        result = telemetry.reserve_budget(
            settings, estimated_cost=0.1, stage="classify", wall_now=wall, now=now
        )
        with lock:
            results.append(result)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)
    allowed = [r for r in results if r.get("allowed")]
    blocked = [r for r in results if not r.get("allowed")]
    assert len(allowed) == 1, results
    assert len(blocked) == 7
    assert all(r["reason"] == "budget_hard_limit" for r in blocked)
    reservation_id = allowed[0]["reservation_id"]
    active = _rows(
        settings,
        "SELECT * FROM llm_budget_reservations WHERE status='reserved'",
    )
    assert len(active) == 1 and active[0]["reserved_global"] == 0.5
    # While the reservation is active another request is blocked.
    second = telemetry.reserve_budget(settings, estimated_cost=0.1, wall_now=wall, now=now)
    assert second["allowed"] is False
    # Release frees quota (no committed attempt).
    telemetry.release_budget(settings, reservation_id)
    assert telemetry.reserve_budget(
        settings, estimated_cost=0.1, wall_now=wall, now=now
    )["allowed"] is True
    # Expired reservation is reclaimed without leaking quota.
    active_ids = _rows(
        settings, "SELECT reservation_id FROM llm_budget_reservations WHERE status='reserved'"
    )
    assert len(active_ids) == 1
    expired = telemetry.reserve_budget(
        settings,
        estimated_cost=0.1,
        wall_now=wall + 10_000.0,
        now=now,
    )
    assert expired["allowed"] is True


def test_hard_budget_concurrent_llm_requests_only_one_attempt(tmp_path):
    settings = _settings(
        tmp_path,
        llm_pricing_file=_pricing_file(tmp_path),
        llm_budget_global_hard=1.0,
        llm_timeout=5.0,
        concurrency_lease_seconds=30,
    )
    db.init_db(settings.db_path)

    class SlowHttp:
        def __init__(self):
            self.calls = 0
            self.lock = threading.Lock()

        def post(self, *args, **kwargs):
            with self.lock:
                self.calls += 1
            time.sleep(0.25)
            return type(
                "Resp", (),
                {"status_code": 200, "headers": {}, "text": "",
                 "json": lambda self: {
                     "choices": [{"message": {"content": '{"ok": true}'}}],
                     "usage": {"prompt_tokens": 100, "completion_tokens": 100},
                 }},
            )()

        def close(self):
            pass

    client = LLMClient(settings)
    fake = SlowHttp()
    client._client = fake
    first_result: dict = {}
    first_error: list[BaseException] = []
    second_error: list[BaseException] = []

    def first():
        try:
            first_result["value"] = client.chat_json("s", "u", retries=0)
        except BaseException as exc:  # pragma: no cover
            first_error.append(exc)

    t1 = threading.Thread(target=first)
    t1.start()
    deadline = time.time() + 5
    while time.time() < deadline:
        if _rows(settings, "SELECT 1 FROM llm_budget_reservations WHERE status='reserved'"):
            break
        time.sleep(0.01)
    try:
        client.chat_json("s", "u", retries=0)
    except BaseException as exc:
        second_error.append(exc)
    t1.join(timeout=10)
    client.close()
    assert not first_error and first_result.get("value") == {"ok": True}
    assert fake.calls == 1
    assert len(second_error) == 1 and isinstance(second_error[0], LLMBudgetExceeded)
    assert getattr(second_error[0], "reason", "") == "budget_hard_limit"
    attempts = _rows(settings, "SELECT status FROM llm_attempts")
    assert len(attempts) == 1 and attempts[0]["status"] == "success"
    reservations = _rows(
        settings,
        "SELECT status, settled_cost FROM llm_budget_reservations ORDER BY id",
    )
    assert any(r["status"] == "settled" and r["settled_cost"] is not None for r in reservations)


# --- 6. persistent circuit breaker, half-open single probe, 400/429 ----------

def test_persistent_circuit_breaker_half_open_single_probe_and_400_no_retry(tmp_path):
    settings = _settings(
        tmp_path,
        llm_circuit_breaker_enabled=True,
        llm_circuit_min_requests=2,
        llm_circuit_error_rate=0.5,
        llm_circuit_window_seconds=60.0,
        llm_circuit_cooldown_seconds=10.0,
        llm_timeout=2.0,
    )
    db.init_db(settings.db_path)

    # 400 client_error is not retried and does not count as a breaker failure.
    class Bad400:
        status_code = 400
        headers = {}
        text = "bad request"

        def json(self):
            return {}

    class Fake400Http:
        def __init__(self):
            self.calls = 0

        def post(self, *args, **kwargs):
            self.calls += 1
            return Bad400()

        def close(self):
            pass

    import app.llm as llm_mod
    sleeps: list[float] = []
    original_sleep = llm_mod.time.sleep
    llm_mod.time.sleep = lambda s: sleeps.append(s)
    try:
        client = LLMClient(settings)
        fake400 = Fake400Http()
        client._client = fake400
        with pytest.raises(LLMError) as exc_info:
            client.chat_json("s", "u", retries=2)
        client.close()
    finally:
        llm_mod.time.sleep = original_sleep
    assert fake400.calls == 1
    assert exc_info.value.status == "client_error"
    assert sleeps == []
    status = telemetry.provider_status(settings)
    assert status["state"] == "closed"
    assert status["state_store"] == "sqlite"
    attempts = _rows(settings, "SELECT status, http_status FROM llm_attempts")
    assert attempts == [{"status": "client_error", "http_status": 400}]

    # Shared persistent breaker: open with wall clock, single half-open probe.
    wall = 1_800_000_000.0
    telemetry.circuit_record(settings, status="5xx", now=wall)
    telemetry.circuit_record(settings, status="5xx", now=wall)
    opened = telemetry.provider_status(settings, now=wall + 1.0)
    assert opened["state"] == "open" and opened["state_store"] == "sqlite"
    barrier = threading.Barrier(2)
    record_barrier = threading.Barrier(2)
    decisions: list[tuple[bool, dict]] = []
    lock = threading.Lock()

    def probe_worker():
        barrier.wait()
        allowed, info = telemetry.circuit_allow(settings, now=wall + 11.0)
        with lock:
            decisions.append((allowed, info))
        # Keep the window open until both workers observed the half-open state.
        record_barrier.wait(timeout=5)
        if allowed:
            # Probe owner records result in the same process/thread.
            telemetry.circuit_record(settings, status="success", now=wall + 11.0)

    threads = [threading.Thread(target=probe_worker) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)
    allowed_count = sum(1 for ok, _info in decisions if ok)
    assert allowed_count == 1, decisions
    denied = [info for ok, info in decisions if not ok]
    assert denied and denied[0]["state"] == "half_open"
    assert telemetry.provider_status(settings, now=wall + 12.0)["state"] == "closed"

    # Cross-process visibility: child process sees persisted open state, probes, closes.
    telemetry.circuit_record(settings, status="5xx", now=wall + 100.0)
    telemetry.circuit_record(settings, status="5xx", now=wall + 100.0)
    child_code = (
        "import json; from app import telemetry; from app.settings import load_settings;"
        "s=load_settings();"
        "st=telemetry.provider_status(s, now=1800000101.0);"
        "ok,info=telemetry.circuit_allow(s, now=1800000111.0);"
        "telemetry.circuit_record(s, status='success', now=1800000111.0);"
        "print(json.dumps({'state':st['state'],'store':st['state_store'],"
        "'allowed':ok,'info':info,'after':telemetry.provider_status(s, now=1800000112.0)['state']}))"
    )
    env = {k: v for k, v in os.environ.items()
           if k.lower() not in ("http_proxy", "https_proxy", "all_proxy", "no_proxy")}
    env.update(
        {
            "DATA_DIR": str(tmp_path),
            "LLM_MODEL": settings.llm_model,
            "LLM_CIRCUIT_BREAKER_ENABLED": "1",
            "LLM_CIRCUIT_MIN_REQUESTS": "2",
            "LLM_CIRCUIT_ERROR_RATE": "0.5",
            "LLM_CIRCUIT_WINDOW_SECONDS": "60",
            "LLM_CIRCUIT_COOLDOWN_SECONDS": "10",
        }
    )
    proc = subprocess.run(
        [sys.executable, "-c", child_code],
        cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=30,
    )
    assert proc.returncode == 0, proc.stderr
    payload = json.loads(proc.stdout.strip().splitlines()[-1])
    assert payload["state"] == "open" and payload["store"] == "sqlite"
    assert payload["allowed"] is True and payload["info"]["state"] == "half_open"
    assert payload["after"] == "closed"
    assert telemetry.provider_status(settings, now=wall + 112.0)["state"] == "closed"

    # 429 treats Retry-After as a strict lower bound (bounded attempts, never discounted).
    class Rate429:
        status_code = 429
        headers = {"retry-after": "5"}
        text = "slow down"

        def json(self):
            return {}

    class Fake429Http:
        def __init__(self):
            self.calls = 0

        def post(self, *args, **kwargs):
            self.calls += 1
            return Rate429()

        def close(self):
            pass

    delays: list[float] = []
    no_breaker = replace(settings, llm_circuit_breaker_enabled=False)
    original_sleep = llm_mod.time.sleep
    llm_mod.time.sleep = lambda s: delays.append(s)
    try:
        client2 = LLMClient(no_breaker)
        fake429 = Fake429Http()
        client2._client = fake429
        with pytest.raises(LLMError) as exc429:
            client2.chat_json("s", "u", retries=2)
        client2.close()
    finally:
        llm_mod.time.sleep = original_sleep
    assert fake429.calls == 3
    assert exc429.value.status == "429"
    assert len(delays) == 2
    for delay in delays:
        assert delay >= 5.0
    statuses = _rows(
        settings,
        "SELECT status FROM llm_attempts WHERE stage='unknown' AND status='429' ORDER BY id",
    )
    assert len(statuses) == 3


# --- 7. telemetry distinguishes usage/estimated/failure/cache/currency/price -

def test_stats_and_cost_report_distinguish_usage_quality_and_currency(tmp_path):
    settings = _settings(tmp_path, llm_pricing_file=_pricing_file(tmp_path, currency="CNY"))
    db.init_db(settings.db_path)
    telemetry.record_attempt(
        settings,
        stage="classify",
        engine="llm",
        model_version="test-model",
        status="success",
        input_chars=100,
        input_tokens=1000,
        output_tokens=100,
        cache_hit=True,
        cache_tokens=200,
        estimated=False,
    )
    telemetry.record_attempt(
        settings,
        stage="relevance",
        engine="llm",
        model_version="test-model",
        status="timeout",
        input_chars=80,
        input_tokens=40,
        output_tokens=0,
        estimated=True,
        usage_missing=True,
    )
    telemetry.record_attempt(
        settings,
        stage="tags",
        engine="llm",
        model_version="test-model",
        status="5xx",
        input_chars=40,
        input_tokens=20,
        output_tokens=0,
        estimated=True,
        usage_missing=True,
    )
    conn = db.connect(settings.db_path)
    try:
        stats = telemetry.collect_llm_stats(conn, settings, hours=24)
        report = telemetry.build_cost_report(conn, settings, days=7)
    finally:
        conn.close()
    assert stats["attempts"]["total"] == 3
    assert stats["attempts"]["failed"] == 2
    assert stats["attempts"]["by_status"]["success"] == 1
    assert stats["tokens"]["provider_input"] == 1000
    assert stats["tokens"]["estimated_input"] == 60
    assert stats["tokens"]["provider_usage_attempts"] == 1
    assert stats["tokens"]["estimated_attempts"] == 2
    assert stats["cache_hit"]["attempts"] == 1
    assert stats["cache_hit"]["cache_tokens"] == 200
    assert stats["cost"]["currencies"] == ["CNY"]
    assert stats["cost"]["pricing_versions"] == {"test-v1": 3}
    assert stats["cost"]["cost_by_currency"].get("CNY") is not None
    assert stats["cost"]["missing_cost_attempts"] == 0
    assert stats["cost"]["estimated_cost_attempts"] == 2
    assert "reservations" in stats["budget"]
    dumped = json.dumps(stats, ensure_ascii=False)
    for token in ("article_id", "article_ref", "trace_id", "job_id"):
        assert token not in dumped
    assert report["totals"]["attempts"] == 3
    assert report["totals"]["failed_attempts"] == 2
    assert report["totals"]["provider_usage_attempts"] == 1
    assert report["totals"]["estimated_attempts"] == 2
    assert report["totals"]["cache_hit_attempts"] == 1
    assert report["totals"]["cache_tokens"] == 200
    assert report["totals"]["currencies"] == ["CNY"]
    assert report["totals"]["cost_by_currency"].get("CNY") is not None
    assert report["totals"]["pricing_versions"] == {"test-v1": 3}
    assert report["totals"]["usage_quality"]["failed_attempts"] == 2
    assert any("物理 attempt 失败" in note for note in report["notes"])
    # Backward-compatible keys remain present.
    for key in ("cost", "cost_complete", "estimated_ratio", "missing_cost_attempts"):
        assert key in report["totals"]
    assert report["groups"] and report["currencies"] == ["CNY"]


# --- 8. worker status CLI includes runtime health ---------------------------

def test_worker_status_and_health_expose_mode_and_limits(tmp_path):
    settings = _settings(tmp_path, stage_queue_mode="off")
    db.init_db(settings.db_path)
    app = create_app(settings)
    with TestClient(app) as client:
        body = client.get("/v1/health/details").json()["data"]
        assert "stage_runtime" in body
        runtime = body["stage_runtime"]
        assert runtime["mode"] == "off"
        assert "worker_reasons" in runtime and "queue" in runtime
