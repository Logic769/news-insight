"""WP4 durable stage queue, worker lease/retry/reaper, projection and compat tests."""

from __future__ import annotations

import copy
import datetime as dt
import json
import os
import sqlite3
import threading
import time
from dataclasses import replace
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app import analysis_contract, concurrency, db, ingest, stage_queue, stage_worker, telemetry
from app.jobs import JobManager
from app.llm import LLMBudgetExceeded, LLMCircuitOpen, LLMError
from app.main import create_app
from app.settings import load_settings
from app.stage_executors import execute_stage
from app.stage_queue import LeaseHandle, RetryConfig
from app.stage_worker import StageWorkerPool, worker_status


def _settings(tmp_path: Path, **overrides):
    base = dict(
        data_dir=tmp_path,
        news_source_mode="live",
        llm_api_key="sk-test-fake-key",
        api_key="",
        require_auth=False,
        admin_password="",
        stage_queue_mode="off",
        embedding_dim=4,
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
                },
                "program_name": {"value": "测试项目", "raw_text": "测试项目", "confidence": 0.8},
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

    def __init__(
        self,
        settings,
        *,
        available: bool = True,
        failures: dict[str, list[dict]] | None = None,
        responses: dict[str, dict] | None = None,
    ):
        self.settings = settings
        self.available = available
        self.calls: list[str] = []
        self.failures = {k: list(v) for k, v in (failures or {}).items()}
        self.responses = {k: copy.deepcopy(v) for k, v in self.DEFAULT_RESPONSES.items()}
        for key, value in (responses or {}).items():
            self.responses[key] = value

    def chat_json(self, system: str, user: str, *, retries: int = 2) -> dict:
        ctx = telemetry.current_context()
        stage = ctx.get("stage") or "unknown"
        self.calls.append(stage)
        queue = self.failures.get(stage)
        spec = queue.pop(0) if queue else None
        if spec:
            kind = str(spec.get("kind") or "")
            if kind in ("429", "5xx", "timeout", "network_error", "parse_failed", "client_error"):
                http_status = spec.get("http_status")
                if http_status is None:
                    http_status = {
                        "429": 429, "5xx": 503, "client_error": 401,
                    }.get(kind)
                import app.telemetry as telemetry_mod

                telemetry_mod.record_attempt(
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
            if kind == "budget":
                raise LLMBudgetExceeded(
                    "budget hard limit", status="budget_rejected", reason="budget_hard_limit"
                )
            if kind == "circuit":
                raise LLMCircuitOpen("circuit open", status="circuit_open")
        import app.telemetry as telemetry_mod

        telemetry_mod.record_attempt(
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
    def __init__(self, *, dim: int = 4, fail_times: int = 0):
        self.available = True
        self.dim = dim
        self.calls = 0
        self.fail_times = fail_times

    def embed_texts(self, texts):
        self.calls += 1
        if self.fail_times > 0:
            self.fail_times -= 1
            raise RuntimeError("embed boom")
        return [[0.5] * self.dim for _ in texts]


class Clock:
    def __init__(self, current: dt.datetime | None = None):
        self.current = current or dt.datetime(2026, 12, 31, 0, 0, tzinfo=dt.timezone.utc)

    def __call__(self) -> dt.datetime:
        return self.current

    def advance(self, seconds: float) -> dt.datetime:
        self.current = self.current + dt.timedelta(seconds=seconds)
        return self.current


def _pool(settings, llm, runtime, *, clock=None, executor=None, worker_id="worker-a", rng=None):
    return StageWorkerPool(
        settings,
        llm=llm,
        runtime=runtime,
        clock=clock or (lambda: dt.datetime.now(dt.timezone.utc)),
        executor=executor,
        worker_id=worker_id,
        rng=rng,
    )


def _stages(settings, article_id: str = "a" * 32):
    return _rows(
        settings,
        "SELECT * FROM analysis_stage_runs WHERE article_id=? ORDER BY stage",
        (article_id,),
    )


# --- 1. migration ---------------------------------------------------------

OLD_CORE_SCHEMA = """
CREATE TABLE analyzed_articles (
    article_id TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    url TEXT NOT NULL,
    title TEXT NOT NULL,
    published_at TEXT,
    published_at_utc TEXT,
    content_length INTEGER NOT NULL DEFAULT 0,
    body TEXT,
    tag_engine TEXT,
    extract_engine TEXT,
    analyzed_at TEXT NOT NULL
);
CREATE TABLE runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    mode TEXT NOT NULL,
    scanned INTEGER NOT NULL DEFAULT 0,
    analyzed INTEGER NOT NULL DEFAULT 0,
    skipped INTEGER NOT NULL DEFAULT 0,
    errors INTEGER NOT NULL DEFAULT 0,
    detail TEXT
);
CREATE TABLE analysis_jobs (
    id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    payload TEXT NOT NULL,
    result TEXT,
    error TEXT,
    created_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT
);
"""


def test_wp4_migration_additive_idempotent_and_readonly_missing_schema(tmp_path):
    path = tmp_path / "old.db"
    raw = sqlite3.connect(path)
    raw.executescript(OLD_CORE_SCHEMA)
    raw.execute(
        "INSERT INTO analysis_jobs (id,status,payload,created_at) VALUES ('legacy','queued','{}','2026-01-01 00:00:00')"
    )
    raw.commit()
    raw.close()

    db.init_db(path)
    conn = db.connect(path)
    try:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "analysis_runs" in tables
        job_cols = {r[1] for r in conn.execute("PRAGMA table_info(analysis_jobs)")}
        assert {
            "analysis_run_id", "heartbeat_at", "retry_after_at", "error_category",
            "partial", "degraded", "progress_json",
        } <= job_cols
        run_cols = {r[1] for r in conn.execute("PRAGMA table_info(analysis_runs)")}
        assert {
            "run_uid", "job_id", "legacy_run_id", "namespace", "trigger", "params_json",
            "status", "lease_owner", "lease_until", "heartbeat_at", "attempts",
            "error_category", "error_summary", "retry_after_at", "started_at",
            "finished_at", "created_at", "updated_at",
        } <= run_cols
        indexes = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='index'")}
        assert {
            "idx_analysis_jobs_run", "idx_analysis_runs_job",
            "idx_analysis_runs_status", "idx_analysis_runs_lease",
        } <= indexes
        legacy = conn.execute("SELECT * FROM analysis_jobs WHERE id='legacy'").fetchone()
        assert legacy["status"] == "queued" and legacy["analysis_run_id"] is None
        assert conn.execute("PRAGMA user_version").fetchone()[0] == db._NORM_VERSION
    finally:
        conn.close()
    db.init_db(path)
    db.init_db(path)
    conn = db.connect(path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM analysis_jobs").fetchone()[0] == 1
    finally:
        conn.close()

    # Read-only old schema missing analysis_runs/analysis_jobs columns must fail clearly.
    bad = tmp_path / "bad.db"
    raw = sqlite3.connect(bad)
    raw.executescript(OLD_CORE_SCHEMA)
    raw.executescript("CREATE TABLE analysis_stage_runs (stage_key TEXT PRIMARY KEY);")
    raw.execute("PRAGMA journal_mode=DELETE")
    raw.commit()
    raw.close()
    os.chmod(bad, 0o444)
    try:
        with pytest.raises(RuntimeError) as ctx:
            db.init_db(bad)
        message = str(ctx.value)
        assert "analysis_runs" in message or "analysis_jobs" in message
    finally:
        os.chmod(bad, 0o666)


# --- 2. end-to-end ingest endpoint -> worker -> projection ---------------

def test_ingest_endpoint_stages_execute_and_project(tmp_path):
    settings = _settings(tmp_path)
    app = create_app(replace(settings, stage_queue_mode="off"))
    with TestClient(app) as client:
        resp = client.post(
            "/v1/ingest/articles",
            json={"schema_version": 1, "events": [_event(event_id="e-wp4-1")]},
        )
        assert resp.status_code == 200
        assert resp.json()["data"]["counts"]["accepted"] == 1
        assert client.get("/v1/jobs").json()["data"] == []
        assert _rows(settings, "SELECT status FROM analysis_stage_runs")[0]["status"] == "queued"
    llm = FakeLLM(settings)
    runtime = FakeRuntime()
    pool = _pool(settings, llm, runtime)
    summary = pool.run_once()
    assert summary["claimed"] == 7
    assert summary["succeeded"] == 7
    assert summary["failed"] == 0
    assert summary["projected"] >= 1
    assert sorted(llm.calls) == ["classify", "extract", "relevance", "tags", "value"]
    assert runtime.calls == 1
    stages = _stages(settings)
    assert all(s["status"] == "succeeded" for s in stages)
    assert all(s["degraded"] == 0 for s in stages if s["stage"] != "embedding")
    assert {s["engine"] for s in stages if s["stage"] in ("classify", "relevance", "tags", "extract", "value")} == {"llm"}
    results = _rows(settings, "SELECT stage_key, result_json FROM analysis_stage_results")
    assert len(results) == 7
    articles = _rows(settings, "SELECT * FROM analyzed_articles")
    assert len(articles) == 1
    article = articles[0]
    assert article["analysis_state"] == "complete"
    assert article["category"] == "project_application"
    assert article["category_engine"] == "llm"
    assert article["tag_engine"] == "llm"
    assert article["extract_engine"] == "llm"
    assert article["relevance_engine"] == "llm"
    assert article["value_engine"] == "llm"
    assert article["content_hash"] and article["analysis_version"]
    assert _rows(settings, "SELECT * FROM article_tags")
    assert _rows(settings, "SELECT * FROM extractions")
    assert _rows(settings, "SELECT * FROM article_embeddings")
    runs = _rows(settings, "SELECT * FROM analysis_runs")
    assert runs and runs[0]["status"] == "succeeded" and runs[0]["finished_at"]
    # Idempotent re-run: no stages claimed, no extra calls/duplicate rows.
    before = len(llm.calls)
    summary2 = pool.run_once()
    assert summary2["claimed"] == 0
    assert len(llm.calls) == before
    assert len(_rows(settings, "SELECT * FROM analyzed_articles")) == 1
    assert len(_rows(settings, "SELECT * FROM article_tags")) > 0


def test_stage_reuse_skips_llm_and_embedding_for_unchanged_content(tmp_path):
    settings = _settings(tmp_path)
    _ingest(settings, _event(event_id="e-1"))
    llm1 = FakeLLM(settings)
    runtime1 = FakeRuntime()
    pool1 = _pool(settings, llm1, runtime1)
    pool1.run_once()
    assert len(llm1.calls) == 5 and runtime1.calls == 1

    updated = _article(
        title="关于测试项目申报的通知",
        published_at="2026-12-31 10:00:00",
        published_at_utc="2026-12-31 02:00:00",
        updated_at="2026-12-31 10:00:05",
    )
    res = _ingest(settings, _event(updated, event_id="e-2"))
    assert res["results"][0]["status"] == "accepted"
    rows = _stages(settings)
    # Old + new generation rows; classify/relevance/tags/embedding reused from cache.
    queued = [r for r in rows if r["status"] == "queued"]
    assert {r["stage"] for r in queued} == {"normalize", "extract", "value"}
    new_reused = [
        r for r in rows
        if r["stage"] in ("classify", "relevance", "tags", "embedding")
        and r["engine"] == "cache"
    ]
    assert len(new_reused) == 4
    assert all(r["reuse_of"] for r in new_reused)
    llm2 = FakeLLM(settings)
    runtime2 = FakeRuntime()
    pool2 = _pool(settings, llm2, runtime2)
    summary = pool2.run_once()
    assert sorted(llm2.calls) == ["extract", "value"]
    assert runtime2.calls == 0
    assert summary["claimed"] == 3
    articles = _rows(settings, "SELECT * FROM analyzed_articles WHERE article_id=?", ("a" * 32,))
    assert len(articles) == 1
    assert articles[0]["analysis_state"] == "complete"
    assert articles[0]["published_at"] == "2026-12-31 10:00:00"


# --- 3. claim / concurrency ----------------------------------------------

def test_two_workers_compete_and_only_one_claims_each_stage(tmp_path):
    settings = _settings(tmp_path)
    _ingest(settings, _event(event_id="e-claim"))
    barrier = threading.Barrier(2)
    outcomes: list[list[dict]] = [[], []]

    def claim(index: int) -> None:
        conn = db.connect(settings.db_path)
        try:
            barrier.wait(timeout=5)
            outcomes[index] = stage_queue.claim_stages(
                conn,
                worker_id=f"w{index}",
                namespace="news",
                limit=10,
                lease_seconds=60,
                busy_retries=5,
            )
        finally:
            conn.close()

    threads = [threading.Thread(target=claim, args=(i,)) for i in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=15)
    claimed = [row for group in outcomes for row in group]
    keys = [row["stage_key"] for row in claimed]
    assert len(keys) == len(set(keys))
    assert {row["stage"] for row in claimed} <= {"normalize", "classify", "embedding"}
    assert 1 <= len(claimed) <= 3
    # Dependents must not be claimed before classify succeeds.
    assert "relevance" not in {row["stage"] for row in claimed}
    running = _rows(settings, "SELECT status, lease_owner, lease_epoch, attempt FROM analysis_stage_runs WHERE status='running'")
    assert len(running) == len(claimed)
    assert all(r["lease_owner"] in ("w0", "w1") and r["lease_epoch"] == 1 and r["attempt"] == 1 for r in running)


# --- 4. lease / heartbeat / fencing / reaper ------------------------------

def test_heartbeat_renews_lease_and_fencing_blocks_stale_worker(tmp_path):
    settings = _settings(tmp_path)
    _ingest(settings, _event(event_id="e-lease"))
    clock = Clock()
    conn = db.connect(settings.db_path)
    try:
        first = stage_queue.claim_stages(
            conn, worker_id="w1", namespace="news", limit=1, lease_seconds=10, now=clock(),
        )
        assert len(first) == 1
        row = first[0]
        key = row["stage_key"]
        handle1 = LeaseHandle(key, int(row["lease_epoch"]), row.get("analysis_run_id"))
        original_until = row["lease_until"]
        clock.advance(2)
        hb = stage_queue.heartbeat_stages(
            conn, worker_id="w1", handles=[handle1], lease_seconds=10, now=clock(),
        )
        assert hb["renewed"] == [key] and hb["lost"] == []
        renewed_until = conn.execute(
            "SELECT lease_until FROM analysis_stage_runs WHERE stage_key=?", (key,)
        ).fetchone()[0]
        assert renewed_until > original_until
        # Lease expires: reaper requeues and increments retry_count.
        clock.advance(11)
        reaped = stage_queue.reap_expired(conn, cfg=RetryConfig(max_attempts=3), now=clock(), rng=None)
        assert reaped["requeued"] >= 1
        after = conn.execute("SELECT * FROM analysis_stage_runs WHERE stage_key=?", (key,)).fetchone()
        assert after["status"] == "retryable" and after["retry_count"] == 1
        assert after["lease_owner"] is None and after["error_category"] == "lease_expired"
        # Old owner cannot commit after the lease was lost.
        clock.advance(60)
        stolen_all = stage_queue.claim_stages(
            conn, worker_id="w2", namespace="news", limit=10, lease_seconds=10, now=clock(),
        )
        stolen = [r for r in stolen_all if r["stage_key"] == key]
        assert stolen, [r["stage"] for r in stolen_all]
        stolen = stolen[0]
        stale = stage_queue.complete_stage(
            conn, handle1, worker_id="w1", result={"stale": True}, engine="llm", now=clock(),
        )
        assert stale["applied"] is False and stale["lost_lease"] is True
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_results WHERE stage_key=?", (key,)
        ).fetchone()[0] == 0
        handle2 = LeaseHandle(key, int(stolen["lease_epoch"]), stolen.get("analysis_run_id"))
        ok = stage_queue.complete_stage(
            conn, handle2, worker_id="w2", result={"fresh": True}, engine="llm", now=clock(),
        )
        assert ok["applied"] and ok["status"] == "succeeded"
        saved = conn.execute(
            "SELECT result_json FROM analysis_stage_results WHERE stage_key=?", (key,)
        ).fetchone()[0]
        assert json.loads(saved) == {"fresh": True}
        lost_hb = stage_queue.heartbeat_stages(
            conn, worker_id="w1", handles=[handle1], lease_seconds=10, now=clock(),
        )
        assert lost_hb["renewed"] == [] and lost_hb["lost"] == [key]
    finally:
        conn.close()


def test_reaper_fails_stage_at_max_attempts_and_cascades_dependents(tmp_path):
    settings = _settings(tmp_path)
    _ingest(settings, _event(event_id="e-reap"))
    clock = Clock()
    conn = db.connect(settings.db_path)
    cfg = RetryConfig(max_attempts=2, retry_base_seconds=1.0, retry_max_seconds=10.0, retry_jitter=0.0)
    try:
        ready = stage_queue.claim_stages(
            conn, worker_id="w1", namespace="news", limit=10, lease_seconds=10, now=clock(),
        )
        classify = next(r for r in ready if r["stage"] == "classify")
        clock.advance(11)
        stage_queue.reap_expired(conn, cfg=cfg, now=clock(), rng=None)
        c_row = conn.execute(
            "SELECT status, retry_count, next_attempt_at FROM analysis_stage_runs WHERE stage_key=?",
            (classify["stage_key"],),
        ).fetchone()
        assert c_row["status"] == "retryable" and c_row["retry_count"] == 1
        clock.advance(5)
        reclaimed = stage_queue.claim_stages(
            conn, worker_id="w2", namespace="news", limit=10, lease_seconds=10, now=clock(),
        )
        assert any(r["stage_key"] == classify["stage_key"] for r in reclaimed)
        clock.advance(11)
        stage_queue.reap_expired(conn, cfg=cfg, now=clock(), rng=None)
        final = conn.execute(
            "SELECT status, retry_count, error_category, finished_at FROM analysis_stage_runs WHERE stage_key=?",
            (classify["stage_key"],),
        ).fetchone()
        assert final["status"] == "failed" and final["retry_count"] == 2
        assert final["error_category"] == "lease_expired" and final["finished_at"]
        dependents = _rows(
            settings,
            "SELECT stage, status, error_category FROM analysis_stage_runs"
            " WHERE stage IN ('relevance','tags') AND analysis_version = ("
            "SELECT analysis_version FROM analysis_stage_runs WHERE stage_key=?)",
            (classify["stage_key"],),
        )
        assert dependents and all(
            d["status"] == "failed" and d["error_category"] == "dependency_failed"
            for d in dependents
        )
    finally:
        conn.close()


# --- 5. retries / errors / deferrals -------------------------------------

def test_429_backoff_retry_after_jitter_and_max_attempts(tmp_path):
    settings = _settings(tmp_path)
    _ingest(settings, _event(event_id="e-429"))
    clock = Clock()
    cfg = RetryConfig(
        max_attempts=3, retry_base_seconds=2.0, retry_max_seconds=60.0,
        retry_jitter=0.5, retry_after_max_seconds=10.0,
    )
    conn = db.connect(settings.db_path)
    try:
        row = stage_queue.claim_stages(
            conn, worker_id="w1", namespace="news", limit=1, lease_seconds=10, now=clock(),
        )[0]
        key = row["stage_key"]
        handle = LeaseHandle(key, int(row["lease_epoch"]), row.get("analysis_run_id"))
        first = stage_queue.fail_stage(
            conn, handle, worker_id="w1", error_category="rate_limit",
            error_summary="LLM rate limited", retry_after_seconds=12.0,
            provider_attempts=1, cfg=cfg, now=clock(), rng=None,
        )
        assert first["status"] == "retryable" and first["retry_count"] == 1
        # Retry-After is capped at 10s and wins over the 2s base backoff.
        delay1 = (
            analysis_contract.parse_utc(first["next_attempt_at"]) - clock()
        ).total_seconds()
        assert 9.9 <= delay1 <= 10.1
        assert first["retry_after_at"] == first["next_attempt_at"]
        assert first["provider_attempts"] == 1
        # Retry-After cap on parse via compute_backoff.
        assert stage_queue.compute_backoff(1, cfg, retry_after_seconds=999, rng=None) <= 12.0
        clock.advance(delay1 + 0.1)
        reclaimed2 = stage_queue.claim_stages(
            conn, worker_id="w2", namespace="news", limit=10, lease_seconds=10, now=clock(),
        )
        row2 = next(r for r in reclaimed2 if r["stage_key"] == key)
        assert row2["attempt"] == 2
        handle2 = LeaseHandle(key, int(row2["lease_epoch"]), row2.get("analysis_run_id"))
        second = stage_queue.fail_stage(
            conn, handle2, worker_id="w2", error_category="server_error",
            error_summary="LLM server error", provider_attempts=1, cfg=cfg,
            now=clock(), rng=None,
        )
        assert second["status"] == "retryable" and second["retry_count"] == 2
        delay2 = (
            analysis_contract.parse_utc(second["next_attempt_at"]) - clock()
        ).total_seconds()
        # base * 2^(2-1) = 4s with ±50% jitter.
        assert 1.9 <= delay2 <= 6.1
        clock.advance(delay2 + 0.1)
        reclaimed3 = stage_queue.claim_stages(
            conn, worker_id="w3", namespace="news", limit=10, lease_seconds=10, now=clock(),
        )
        row3 = next(r for r in reclaimed3 if r["stage_key"] == key)
        handle3 = LeaseHandle(key, int(row3["lease_epoch"]), row3.get("analysis_run_id"))
        third = stage_queue.fail_stage(
            conn, handle3, worker_id="w3", error_category="timeout",
            error_summary="LLM timeout", provider_attempts=1, cfg=cfg, now=clock(), rng=None,
        )
        assert third["status"] == "failed" and third["retry_count"] == 3
        assert third["next_attempt_at"] is None
        final = conn.execute("SELECT * FROM analysis_stage_runs WHERE stage_key=?", (key,)).fetchone()
        assert final["status"] == "failed" and final["finished_at"]
        assert final["provider_attempts"] == 3
    finally:
        conn.close()


def test_worker_429_retry_after_then_success(tmp_path):
    settings = _settings(tmp_path, stage_retry_jitter=0.0)
    _ingest(settings, _event(event_id="e-w429"))
    clock = Clock()
    llm = FakeLLM(settings, failures={"relevance": [{"kind": "429", "retry_after": 12.0}]})
    runtime = FakeRuntime()
    pool = _pool(settings, llm, runtime, clock=clock)
    summary = pool.run_once()
    rel = next(r for r in _stages(settings) if r["stage"] == "relevance")
    assert rel["status"] == "retryable" and rel["retry_count"] == 1
    assert rel["error_category"] == "rate_limit" and rel["provider_attempts"] == 1
    assert rel["next_attempt_at"] and rel["retry_after_at"]
    assert summary["retryable"] == 1
    articles = _rows(settings, "SELECT * FROM analyzed_articles")
    assert articles == []
    calls_before = len(llm.calls)
    # Before retry_after the stage is not claimable.
    clock.advance(5)
    pool.run_once()
    rel_mid = next(r for r in _stages(settings) if r["stage"] == "relevance")
    assert rel_mid["status"] == "retryable"
    assert len(llm.calls) == calls_before
    clock.advance(8)
    summary2 = pool.run_once()
    rel_after = next(r for r in _stages(settings) if r["stage"] == "relevance")
    assert rel_after["status"] == "succeeded" and rel_after["stage_key"] == rel["stage_key"]
    assert rel_after["attempt"] == 2 and rel_after["retry_count"] == 1
    assert rel_after["provider_attempts"] == 2 and rel_after["error_category"] is None
    assert summary2["succeeded"] >= 1
    article = _rows(settings, "SELECT * FROM analyzed_articles")[0]
    assert article["analysis_state"] == "complete"
    assert llm.calls.count("relevance") == 2


def test_schema_invalid_is_not_retried(tmp_path):
    settings = _settings(tmp_path)
    _ingest(settings, _event(event_id="e-schema"))
    llm = FakeLLM(
        settings,
        responses={"relevance": {"score": "not-a-number", "reason": "bad"}},
    )
    runtime = FakeRuntime()
    pool = _pool(settings, llm, runtime)
    pool.run_once()
    rel = next(r for r in _stages(settings) if r["stage"] == "relevance")
    assert rel["status"] == "failed"
    assert rel["error_category"] == "schema_invalid"
    assert rel["retry_count"] == 0
    assert rel["provider_attempts"] >= 1
    assert rel["next_attempt_at"] is None and rel["finished_at"]
    calls = len(llm.calls)
    pool.run_once()
    assert len(llm.calls) == calls
    assert _rows(settings, "SELECT * FROM analyzed_articles") == []


def test_result_too_large_fails_nonretryable_without_result_row(tmp_path):
    settings = _settings(tmp_path)
    _ingest(settings, _event(event_id="e-big"))
    conn = db.connect(settings.db_path)
    try:
        row = stage_queue.claim_stages(
            conn, worker_id="w1", namespace="news", limit=1, lease_seconds=10,
        )[0]
        handle = LeaseHandle(row["stage_key"], int(row["lease_epoch"]), row.get("analysis_run_id"))
        outcome = stage_queue.complete_stage(
            conn, handle, worker_id="w1", result={"blob": "x" * 2000},
            engine="llm", result_max_bytes=1024,
        )
        assert outcome["applied"] is True and outcome["status"] == "failed"
        stage = conn.execute(
            "SELECT status, error_category, retry_count FROM analysis_stage_runs WHERE stage_key=?",
            (row["stage_key"],),
        ).fetchone()
        assert stage["status"] == "failed" and stage["error_category"] == "input_invalid"
        assert stage["retry_count"] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_results WHERE stage_key=?", (row["stage_key"],)
        ).fetchone()[0] == 0
    finally:
        conn.close()


@pytest.mark.parametrize("failure_kind,expected_category", [("budget", "budget"), ("circuit", "circuit_open")])
def test_budget_circuit_pause_defers_without_retry_quota(tmp_path, failure_kind, expected_category):
    settings = _settings(tmp_path, stage_budget_defer_base_seconds=5.0, stage_budget_defer_max_seconds=60.0)
    _ingest(settings, _event(event_id=f"e-{failure_kind}"))
    clock = Clock()
    llm = FakeLLM(settings, failures={"classify": [{"kind": failure_kind}]})
    runtime = FakeRuntime()
    pool = _pool(settings, llm, runtime, clock=clock)
    pool.run_once()
    classify = next(r for r in _stages(settings) if r["stage"] == "classify")
    assert classify["status"] == "retryable"
    assert classify["error_category"] == expected_category
    assert classify["retry_count"] == 0
    assert classify["budget_deferrals"] == 1
    assert classify["provider_attempts"] == 0
    assert classify["next_attempt_at"] and classify["retry_after_at"]
    delay = (analysis_contract.parse_utc(classify["next_attempt_at"]) - clock()).total_seconds()
    if failure_kind == "circuit":
        assert delay >= 5.0
    else:
        assert 4.0 <= delay <= 6.0
    assert _rows(settings, "SELECT * FROM llm_attempts") == []
    # Normalize/embedding may have succeeded; dependents remain queued.
    dep = next(r for r in _stages(settings) if r["stage"] == "relevance")
    assert dep["status"] == "queued"
    # A retry before the defer time does nothing.
    clock.advance(1)
    calls = len(llm.calls)
    pool.run_once()
    assert len(llm.calls) == calls
    # After the defer time the stage runs without consuming retry_count.
    clock.advance(delay + 1)
    pool.run_once()
    final = next(r for r in _stages(settings) if r["stage"] == "classify")
    assert final["status"] == "succeeded" and final["retry_count"] == 0
    assert final["budget_deferrals"] == 1
    article = _rows(settings, "SELECT * FROM analyzed_articles")[0]
    assert article["analysis_state"] == "complete"


def test_budget_defer_caps_but_stays_retryable(tmp_path):
    settings = _settings(tmp_path)
    _ingest(settings, _event(event_id="e-defer-cap"))
    clock = Clock()
    cfg = RetryConfig(
        max_attempts=3, retry_base_seconds=1.0, retry_max_seconds=10.0, retry_jitter=0.0,
        budget_defer_base_seconds=2.0, budget_defer_max_seconds=8.0, budget_max_deferrals=2,
    )
    conn = db.connect(settings.db_path)
    try:
        row = stage_queue.claim_stages(
            conn, worker_id="w1", namespace="news", limit=1, lease_seconds=10, now=clock(),
        )[0]
        key = row["stage_key"]
        handle = LeaseHandle(key, int(row["lease_epoch"]), row.get("analysis_run_id"))
        for expected_deferrals, expected_delay in ((1, 2.0), (2, 4.0), (3, 8.0), (4, 8.0)):
            outcome = stage_queue.fail_stage(
                conn, handle, worker_id="w1", error_category="budget",
                error_summary="budget", cfg=cfg, now=clock(), rng=None,
            )
            assert outcome["status"] == "retryable"
            assert outcome["retry_count"] == 0
            assert outcome["budget_deferrals"] == expected_deferrals
            delay = (analysis_contract.parse_utc(outcome["next_attempt_at"]) - clock()).total_seconds()
            assert abs(delay - expected_delay) < 0.01
            clock.advance(delay + 0.1)
            if expected_deferrals < 4:
                reclaimed = stage_queue.claim_stages(
                    conn, worker_id="w1", namespace="news", limit=10, lease_seconds=10,
                    now=clock(),
                )
                row = next(r for r in reclaimed if r["stage_key"] == key)
                handle = LeaseHandle(key, int(row["lease_epoch"]), row.get("analysis_run_id"))
    finally:
        conn.close()


def test_kill_switch_degrades_explicitly_and_makes_zero_llm_calls(tmp_path):
    settings = _settings(tmp_path, llm_kill_switch=True, news_source_mode="demo")
    _ingest(settings, _event(event_id="e-kill"))
    llm = FakeLLM(settings, available=False)
    runtime = FakeRuntime()
    pool = _pool(settings, llm, runtime)
    pool.run_once()
    assert llm.calls == []
    stages = _stages(settings)
    llm_stages = [
        s for s in stages if s["stage"] in ("classify", "relevance", "tags", "extract", "value")
    ]
    assert llm_stages
    for stage in llm_stages:
        assert stage["status"] == "succeeded"
        assert stage["engine"] in ("rules", "deterministic", "none")
        assert stage["engine"] != "llm"
        assert stage["degraded"] == 1
        assert stage["fallback_reason"] in ("kill_switch", "other_rule_fallback", "other_cap_short_circuit", "demo_mode")
    article = _rows(settings, "SELECT * FROM analyzed_articles")[0]
    assert article["analysis_state"] == "degraded"
    assert article["category_engine"] != "llm"
    assert article["relevance_engine"] == "rules"
    assert _rows(settings, "SELECT * FROM llm_attempts") == []


# --- 6. kill/restart, shutdown, heartbeat thread --------------------------

def test_forced_kill_then_restart_resumes_only_unfinished_stages(tmp_path):
    settings = _settings(tmp_path)
    _ingest(settings, _event(event_id="e-killrestart"))
    clock = Clock()
    llm1 = FakeLLM(settings)
    runtime1 = FakeRuntime()

    def crashing_executor(stage, **kwargs):
        if stage == "relevance":
            raise SystemExit(9)
        return execute_stage(stage, **kwargs)

    pool1 = _pool(settings, llm1, runtime1, clock=clock, executor=crashing_executor)
    with pytest.raises(SystemExit):
        pool1.run_once()
    before = {r["stage"]: r for r in _stages(settings)}
    assert before["normalize"]["status"] == "succeeded"
    # Some stages may have been claimed in the same batch; they stay running with a lease.
    assert before["relevance"]["status"] == "running" and before["relevance"]["lease_owner"] == "worker-a"
    succeeded_before = {r["stage"] for r in before.values() if r["status"] == "succeeded"}
    assert "classify" in succeeded_before
    llm1_calls = list(llm1.calls)
    runtime_calls = runtime1.calls

    # Restart after lease expiry with a new worker: only unfinished stages run.
    # Advance past lease expiry plus the reaper's retry backoff window.
    clock.advance(settings.stage_lease_seconds + 5)
    llm2 = FakeLLM(settings)
    runtime2 = FakeRuntime()
    pool2 = _pool(settings, llm2, runtime2, clock=clock, worker_id="worker-b")
    summary = pool2.run_once()
    assert summary["reaped"] >= 1
    # Reaper requeues with retry backoff; a live loop picks it up on the next poll.
    clock.advance(5)
    summary = pool2.run_once()
    assert summary["claimed"] >= 1
    after = {r["stage"]: r for r in _stages(settings)}
    assert all(r["status"] == "succeeded" for r in after.values())
    # classify succeeded before the kill: never called again.
    assert "classify" not in llm2.calls
    assert succeeded_before.isdisjoint(llm2.calls)
    remaining_llm = {"classify", "relevance", "tags", "extract", "value"} - succeeded_before
    assert remaining_llm <= set(llm2.calls)
    assert "classify" in llm1_calls
    runtime_after = runtime2.calls
    assert runtime_calls + runtime_after == 1
    assert after["relevance"]["attempt"] == 2 and after["relevance"]["retry_count"] == 1
    assert after["relevance"]["error_category"] is None
    article = _rows(settings, "SELECT * FROM analyzed_articles")[0]
    assert article["analysis_state"] == "complete"
    assert len(_rows(settings, "SELECT * FROM analysis_stage_results")) == 7


def test_shutdown_releases_inflight_lease_without_consuming_retry(tmp_path):
    settings = _settings(
        tmp_path,
        stage_lease_seconds=10,
        stage_heartbeat_seconds=3,
        stage_shutdown_grace_seconds=0.2,
    )
    _ingest(settings, _event(event_id="e-shutdown"))
    started = threading.Event()
    release = threading.Event()
    llm = FakeLLM(settings)
    runtime = FakeRuntime()

    def blocking_executor(stage, **kwargs):
        if stage == "classify" and not started.is_set():
            started.set()
            release.wait(5)
        return execute_stage(stage, **kwargs)

    pool = _pool(settings, llm, runtime, executor=blocking_executor)
    pool.start()
    worker_threads = list(pool._threads)
    try:
        assert started.wait(5)
        conn = db.connect(settings.db_path)
        try:
            row = conn.execute(
                "SELECT * FROM analysis_stage_runs WHERE stage='classify'"
            ).fetchone()
            assert row["status"] == "running"
        finally:
            conn.close()
        outcome = pool.stop(grace_seconds=0.2)
        assert outcome["released"] >= 1
        rows = _stages(settings)
        classify = next(r for r in rows if r["stage"] == "classify")
        assert classify["status"] == "retryable"
        assert classify["error_category"] == "shutdown_released"
        assert classify["retry_count"] == 0 and classify["budget_deferrals"] == 0
        assert classify["lease_owner"] is None and classify["lease_until"] is None
        assert classify["next_attempt_at"]
    finally:
        release.set()
    for thread in worker_threads:
        thread.join(timeout=3)
    # The late worker result must be discarded by fencing (no classify result row).
    rows = _stages(settings)
    classify = next(r for r in rows if r["stage"] == "classify")
    assert classify["status"] == "retryable"
    assert _rows(
        settings,
        "SELECT stage_key FROM analysis_stage_results WHERE stage_key = ?",
        (classify["stage_key"],),
    ) == []


def test_heartbeat_thread_extends_active_lease(tmp_path):
    settings = _settings(
        tmp_path,
        stage_lease_seconds=10,
        stage_heartbeat_seconds=1,
        stage_shutdown_grace_seconds=3.0,
        stage_reaper_interval_seconds=5,
    )
    _ingest(settings, _event(event_id="e-hbthread"))
    started = threading.Event()
    release = threading.Event()
    llm = FakeLLM(settings)
    runtime = FakeRuntime()

    def blocking_executor(stage, **kwargs):
        if stage == "classify":
            started.set()
            release.wait(5)
        return execute_stage(stage, **kwargs)

    pool = _pool(settings, llm, runtime, executor=blocking_executor)
    pool.start()
    try:
        assert started.wait(5)
        conn = db.connect(settings.db_path)
        try:
            initial = conn.execute(
                "SELECT lease_until FROM analysis_stage_runs WHERE stage='classify'"
            ).fetchone()[0]
        finally:
            conn.close()
        deadline = time.time() + 4
        renewed = None
        while time.time() < deadline:
            conn = db.connect(settings.db_path)
            try:
                renewed = conn.execute(
                    "SELECT lease_until FROM analysis_stage_runs WHERE stage='classify'"
                ).fetchone()[0]
            finally:
                conn.close()
            if renewed and renewed > initial:
                break
        time.sleep(0.05)
        release.set()
        assert renewed and renewed > initial
        # After release the queued stage finishes and projects.
        deadline = time.time() + 5
        state = None
        while time.time() < deadline:
            articles = _rows(settings, "SELECT analysis_state FROM analyzed_articles")
            if articles:
                state = articles[0]["analysis_state"]
                break
            time.sleep(0.05)
        assert state in ("complete", "degraded")
    finally:
        release.set()
        pool.stop(grace_seconds=3.0)


# --- 7. jobs API / stats / settings / CLI / redaction --------------------

def test_jobs_api_keeps_legacy_fields_and_adds_compat_fields(tmp_path):
    settings = _settings(tmp_path, stage_queue_mode="off")
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "INSERT INTO analysis_jobs (id,status,payload,error,created_at,finished_at)"
            " VALUES (?,?,?,?,?,?)",
            ("legacy-job", "failed", "{}", "old failure", db._now(), db._now()),
        )
        conn.commit()
    finally:
        conn.close()
    app = create_app(settings)
    with TestClient(app) as client:
        resp = client.get("/v1/jobs/legacy-job")
        assert resp.status_code == 200
        job = resp.json()["data"]
        for key in ("id", "status", "payload", "result", "error", "created_at", "started_at", "finished_at"):
            assert key in job
        assert job["id"] == "legacy-job" and job["status"] == "failed"
        assert job["analysis_run_id"] is None and job["run_uid"] is None
        assert job["progress"] is None
        assert job["attempts"]["max_attempts"] == settings.stage_max_attempts
        assert job["attempts"]["provider_attempts"] == 0
        assert job["partial"] is False and job["degraded"] is False
        assert job["retry_after_at"] is None and job["retry_after_seconds"] is None
        assert job["error_category"] is None and job["heartbeat_at"] is None
        assert client.get("/v1/jobs").json()["data"][0]["id"] == "legacy-job"


def test_jobs_api_aggregates_linked_stage_run_progress(tmp_path):
    settings = _settings(tmp_path, stage_queue_mode="worker")
    res = _ingest(settings, _event(event_id="e-jobprogress"))
    run_id = res["results"][0]["analysis_run_id"]
    assert isinstance(run_id, int)
    clock = Clock()
    llm = FakeLLM(settings, failures={"classify": [{"kind": "429", "retry_after": 30.0}]})
    runtime = FakeRuntime()
    pool = _pool(settings, llm, runtime, clock=clock)
    pool.run_once()
    # Link a job row to this analysis run and inspect compat fields.
    conn = db.connect(settings.db_path)
    try:
        db.create_analysis_job(
            conn, job_id="linked-job", payload={"limit": 1, "force": False, "concurrency": None}
        )
        conn.execute(
            "UPDATE analysis_jobs SET analysis_run_id=?, status='running', heartbeat_at=?"
            " WHERE id=?",
            (run_id, clock().strftime("%Y-%m-%dT%H:%M:%S.000Z"), "linked-job"),
        )
        conn.commit()
    finally:
        conn.close()
    app = create_app(replace(settings, stage_queue_mode="off"))
    with TestClient(app) as client:
        resp = client.get("/v1/jobs/linked-job")
        assert resp.status_code == 200
        job = resp.json()["data"]
        assert job["analysis_run_id"] == run_id
        assert job["run_uid"]
        progress = job["progress"]
        assert progress["total"] == 7
        assert progress["retryable"] >= 1
        assert "classify" in progress["by_stage"]
        assert job["attempts"]["max_attempts"] == settings.stage_max_attempts
        assert job["attempts"]["max_retry_count"] >= 1
        assert job["attempts"]["provider_attempts"] >= 1
        assert job["attempts"]["by_category"].get("rate_limit", 0) >= 1
        assert job["retry_after_at"] is not None
        assert isinstance(job["retry_after_seconds"], int)
        assert "progress_json" not in job
        listing = client.get("/v1/jobs").json()["data"]
        assert listing[0]["id"] == "linked-job"


def test_stats_llm_adds_stage_queue_and_keeps_old_queue(tmp_path):
    settings = _settings(tmp_path)
    _ingest(settings, _event(event_id="e-stats"))
    conn = db.connect(settings.db_path)
    try:
        stats = telemetry.collect_llm_stats(conn, settings)
        assert "queue" in stats and {"queued", "running", "pending", "oldest_queued_wait_seconds"} <= set(stats["queue"])
        sq = stats["stage_queue"]
        assert sq["counts"]["queued"] == 7
        assert sq["pending"] >= 7
        assert sq["by_stage"]["classify"]["queued"] == 1
        assert sq["oldest_queued_wait_seconds"] is not None
        assert "runs" in sq
        dumped = json.dumps(stats, ensure_ascii=False)
        for forbidden in ("article_id", "article_ref", "trace_id", "job_id"):
            assert forbidden not in dumped
        disabled = replace(settings, stage_queue_stats_enabled=False)
        stats2 = telemetry.collect_llm_stats(conn, disabled)
        assert "stage_queue" not in stats2
    finally:
        conn.close()


def test_stage_queue_settings_validation_and_safe_defaults(tmp_path, monkeypatch):
    keys = [
        "STAGE_QUEUE_MODE", "STAGE_LEASE_SECONDS", "STAGE_HEARTBEAT_SECONDS",
        "STAGE_RETRY_BASE_SECONDS", "STAGE_RETRY_MAX_SECONDS", "STAGE_RETRY_JITTER",
        "STAGE_BUDGET_DEFER_BASE_SECONDS", "STAGE_BUDGET_DEFER_MAX_SECONDS",
        "STAGE_BUDGET_MAX_DEFERRALS", "STAGE_SHUTDOWN_GRACE_SECONDS",
        "STAGE_WORKER_CONCURRENCY", "STAGE_CLAIM_BATCH", "STAGE_RESULT_MAX_BYTES",
        "STAGE_CLAIM_MAX_BUSY_RETRIES",
        "STAGE_QUEUE_STATS_ENABLED", "LLM_MAX_CONCURRENCY", "LLM_MODEL_MAX_CONCURRENCY",
        "NEWS_SOURCE_MAX_CONCURRENCY", "DATA_DIR",
    ]
    for key in keys:
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    defaults = load_settings()
    assert defaults.stage_queue_mode == "off"
    assert defaults.stage_lease_seconds == 60
    assert defaults.stage_heartbeat_seconds == 20
    assert defaults.stage_max_attempts == 3
    assert defaults.stage_claim_max_busy_retries == 10
    assert defaults.llm_max_concurrency == 100
    assert defaults.llm_model_max_concurrency == 0
    assert defaults.news_source_max_concurrency == 2
    monkeypatch.setenv("STAGE_QUEUE_MODE", "bogus")
    monkeypatch.setenv("LLM_MAX_CONCURRENCY", "0")
    monkeypatch.setenv("LLM_MODEL_MAX_CONCURRENCY", "-5")
    monkeypatch.setenv("NEWS_SOURCE_MAX_CONCURRENCY", "999")
    monkeypatch.setenv("STAGE_LEASE_SECONDS", "5")
    monkeypatch.setenv("STAGE_HEARTBEAT_SECONDS", "999")
    monkeypatch.setenv("STAGE_RETRY_BASE_SECONDS", "5")
    monkeypatch.setenv("STAGE_RETRY_MAX_SECONDS", "1")
    monkeypatch.setenv("STAGE_BUDGET_DEFER_BASE_SECONDS", "10")
    monkeypatch.setenv("STAGE_BUDGET_DEFER_MAX_SECONDS", "2")
    monkeypatch.setenv("STAGE_SHUTDOWN_GRACE_SECONDS", "999")
    monkeypatch.setenv("STAGE_CLAIM_MAX_BUSY_RETRIES", "999")
    bad = load_settings()
    assert bad.stage_queue_mode == "off"
    assert bad.llm_max_concurrency == 100
    assert bad.llm_model_max_concurrency == 0
    assert bad.news_source_max_concurrency == 2
    assert bad.stage_lease_seconds == 60
    assert bad.stage_heartbeat_seconds == 20
    assert bad.stage_retry_max_seconds == 5.0
    assert bad.stage_budget_defer_max_seconds == 10.0
    assert bad.stage_shutdown_grace_seconds == 20.0
    assert bad.stage_claim_max_busy_retries == 10
    monkeypatch.setenv("STAGE_QUEUE_MODE", "worker")
    good = load_settings()
    assert good.stage_queue_mode == "worker"


def test_per_model_and_per_source_concurrency_limits(tmp_path, monkeypatch):
    concurrency.reset()
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "live")
    monkeypatch.setenv("LLM_API_KEY", "sk-test")
    settings = replace(
        load_settings(),
        llm_base_url="http://llm.test",
        llm_model="fake-model",
        llm_max_concurrency=4,
        llm_model_max_concurrency=1,
        news_source_max_concurrency=1,
        news_detail_concurrency=4,
    )
    db.init_db(settings.db_path)
    from app.llm import LLMClient
    from app.news_client import NewsArticle, NewsClient

    class FakeHttp:
        def __init__(self):
            self.active = 0
            self.max_active = 0
            self.lock = threading.Lock()
            self.calls = 0

        def post(self, *args, **kwargs):
            with self.lock:
                self.active += 1
                self.calls += 1
                self.max_active = max(self.max_active, self.active)
            time.sleep(0.05)
            with self.lock:
                self.active -= 1
            return type(
                "Resp",
                (),
                {
                    "status_code": 200,
                    "headers": {},
                    "text": "",
                    "json": lambda self: {"choices": [{"message": {"content": '{"ok": true}'}}]},
                },
            )()

        def close(self):
            pass

    clients = [LLMClient(settings), LLMClient(settings)]
    fakes = [FakeHttp(), FakeHttp()]
    for client, fake in zip(clients, fakes, strict=True):
        client._client = fake
    results: list[dict] = []
    errors: list[BaseException] = []

    def call(client):
        try:
            results.append(client.chat_json("system", "user"))
        except BaseException as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=call, args=(client,)) for client in clients]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)
    try:
        assert not errors and len(results) == 2
        # Shared per-model semaphore across independent client instances.
        assert max(f.max_active for f in fakes) <= 1
        assert sum(f.calls for f in fakes) == 2
    finally:
        for client in clients:
            client.close()

    # Per-source fetch limit: same source requests run one at a time.
    source_seen = {"active": 0, "max": 0, "lock": threading.Lock()}
    client = NewsClient(settings)

    def fake_detail(article_id):
        with source_seen["lock"]:
            source_seen["active"] += 1
            source_seen["max"] = max(source_seen["max"], source_seen["active"])
        time.sleep(0.05)
        with source_seen["lock"]:
            source_seen["active"] -= 1
        return {"data": {"content": f"body-{article_id}"}}

    monkeypatch.setattr(client, "_live_detail", fake_detail)
    articles = [
        NewsArticle(
            id=f"n{i}", source="same-source", url=f"https://e/{i}", title="t",
            published_at=None, published_at_utc=None, timezone="Asia/Shanghai",
            content="", raw_content=None, content_length=0, updated_at=None,
        )
        for i in range(4)
    ]
    out = client.hydrate_bodies(articles, "live")
    assert len(out) == 4
    assert source_seen["max"] == 1


def test_worker_redacts_error_summary_and_tables_hold_no_secret_or_title(tmp_path):
    marker = "SECRET_MARKER_WP4"
    keylike = "sk-wp4secret12345"
    settings = _settings(tmp_path, stage_max_attempts=1)
    _ingest(settings, _event(_article(title=f"标题{marker}"), event_id="e-redact"))
    llm = FakeLLM(settings)
    runtime = FakeRuntime()

    def failing_executor(stage, **kwargs):
        if stage == "classify":
            raise RuntimeError(f"{marker} token={keylike}")
        return execute_stage(stage, **kwargs)

    pool = _pool(settings, llm, runtime, executor=failing_executor)
    pool.run_once()
    rows = _stages(settings)
    classify = next(r for r in rows if r["stage"] == "classify")
    assert classify["status"] == "failed" and classify["error_category"] == "internal"
    assert marker not in json.dumps(_rows(settings, "SELECT * FROM analysis_stage_runs"))
    assert keylike not in json.dumps(_rows(settings, "SELECT * FROM analysis_stage_runs"))
    assert marker not in json.dumps(_rows(settings, "SELECT * FROM analysis_runs"))
    assert marker not in json.dumps(_rows(settings, "SELECT * FROM analysis_stage_results"))
    assert marker not in json.dumps(_rows(settings, "SELECT * FROM ingest_events"))
    assert keylike not in json.dumps(_rows(settings, "SELECT * FROM analysis_runs"))
    assert keylike not in json.dumps(_rows(settings, "SELECT * FROM analysis_stage_results"))


@pytest.mark.parametrize(
    "kind,expected",
    [
        ("timeout", "timeout"),
        ("network_error", "network"),
        ("5xx", "server_error"),
    ],
)
def test_transient_provider_errors_map_to_retryable_categories(tmp_path, kind, expected):
    settings = _settings(tmp_path, stage_retry_jitter=0.0)
    _ingest(settings, _event(event_id=f"e-{kind}"))
    llm = FakeLLM(settings, failures={"relevance": [{"kind": kind}]})
    runtime = FakeRuntime()
    pool = _pool(settings, llm, runtime)
    pool.run_once()
    rel = next(r for r in _stages(settings) if r["stage"] == "relevance")
    assert rel["status"] == "retryable"
    assert rel["error_category"] == expected
    assert rel["retry_count"] == 1
    assert rel["provider_attempts"] == 1
    assert rel["next_attempt_at"]


def test_client_error_auth_is_nonretryable(tmp_path):
    settings = _settings(tmp_path)
    _ingest(settings, _event(event_id="e-auth"))
    llm = FakeLLM(
        settings,
        failures={"relevance": [{"kind": "client_error", "http_status": 401}]},
    )
    runtime = FakeRuntime()
    _pool(settings, llm, runtime).run_once()
    rel = next(r for r in _stages(settings) if r["stage"] == "relevance")
    assert rel["status"] == "failed"
    assert rel["error_category"] == "auth_config"
    assert rel["retry_count"] == 0
    assert rel["next_attempt_at"] is None


def test_graceful_shutdown_finishes_inflight_within_grace(tmp_path):
    settings = _settings(
        tmp_path,
        stage_lease_seconds=10,
        stage_heartbeat_seconds=3,
        stage_shutdown_grace_seconds=3.0,
    )
    _ingest(settings, _event(event_id="e-grace"))
    started = threading.Event()
    release = threading.Event()
    llm = FakeLLM(settings)
    runtime = FakeRuntime()

    def blocking_executor(stage, **kwargs):
        if stage == "classify":
            started.set()
            release.wait(5)
        return execute_stage(stage, **kwargs)

    pool = _pool(settings, llm, runtime, executor=blocking_executor)
    pool.start()
    stop_result: dict[str, int] = {}

    def stopper():
        stop_result.update(pool.stop(grace_seconds=3.0))

    try:
        assert started.wait(5)
        stop_thread = threading.Thread(target=stopper)
        stop_thread.start()
        time.sleep(0.15)
        release.set()
        stop_thread.join(timeout=5)
        assert stop_result.get("released") == 0
        classify = next(r for r in _stages(settings) if r["stage"] == "classify")
        assert classify["status"] == "succeeded"
        assert classify["error_category"] is None
        assert _rows(
            settings,
            "SELECT stage_key FROM analysis_stage_results WHERE stage_key = ?",
            (classify["stage_key"],),
        )
    finally:
        release.set()
        pool.stop(grace_seconds=0.5)


def test_llm_client_propagates_retry_after_into_stage_state(tmp_path, monkeypatch):
    from app import llm as llm_mod
    from app.llm import LLMClient

    settings = _settings(tmp_path, llm_base_url="http://llm.test", llm_model="fake-model")
    db.init_db(settings.db_path)
    monkeypatch.setattr(llm_mod.time, "sleep", lambda _seconds: None)

    class RateLimited:
        status_code = 429
        headers = {"retry-after": "7"}
        text = "rate limited"

        def json(self):  # pragma: no cover - 429 never parses JSON
            return {}

    class RateLimitedHttp:
        def post(self, *args, **kwargs):
            return RateLimited()

        def close(self):
            pass

    client = LLMClient(settings)
    client._client = RateLimitedHttp()
    try:
        with telemetry.stage_scope("relevance", prompt_version="v1", settings=settings) as state:
            with pytest.raises(LLMError) as ctx:
                client.chat_json("system", "user", retries=1)
        assert ctx.value.status == "429"
        assert ctx.value.retry_after == 7.0
        assert state.last_status == "429"
        assert state.retry_after == 7.0
        assert state.attempts == 2
    finally:
        client.close()


def test_cli_stage_worker_status_and_once(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("STAGE_QUEUE_MODE", "off")
    settings = load_settings()
    _ingest(settings, _event(event_id="e-cli"))
    status = worker_status(settings)
    assert status["mode"] == "off"
    assert status["queue"]["counts"]["queued"] == 7
    assert stage_worker.main(["--status"]) == 0
    out = json.loads(capsys.readouterr().out.strip())
    assert out["queue"]["counts"]["queued"] == 7
    assert out["limits"]["max_attempts"] == settings.stage_max_attempts
    code = stage_worker.main(["--once", "--namespace", "news"])
    assert code == 0
    summary = json.loads(capsys.readouterr().out.strip())
    assert summary["claimed"] == 7
    assert summary["succeeded"] >= 6
    articles = _rows(settings, "SELECT analysis_state FROM analyzed_articles")
    assert len(articles) == 1 and articles[0]["analysis_state"] in ("complete", "degraded")
    import sys

    from app import __main__ as cli_main

    monkeypatch.setattr(sys, "argv", ["news-insight", "stage-worker", "--status"])
    assert cli_main.main() == 0
    delegated = json.loads(capsys.readouterr().out.strip())
    assert delegated["mode"] == "off"
    assert delegated["queue"]["counts"]["succeeded"] >= 6


def test_api_lifespan_worker_processes_ingested_stages_when_enabled(tmp_path):
    settings = _settings(
        tmp_path,
        stage_queue_mode="worker",
        news_source_mode="demo",
        llm_api_key="",
        stage_worker_poll_seconds=0.1,
        stage_shutdown_grace_seconds=2.0,
    )
    app = create_app(settings)
    with TestClient(app) as client:
        resp = client.post(
            "/v1/ingest/articles",
            json={"schema_version": 1, "events": [_event(event_id="e-lifespan-worker")]},
        )
        assert resp.status_code == 200
        assert app.state.stage_worker is not None
        deadline = time.time() + 8
        state = None
        while time.time() < deadline:
            articles = _rows(settings, "SELECT analysis_state FROM analyzed_articles")
            if articles:
                state = articles[0]["analysis_state"]
                break
            time.sleep(0.05)
        assert state in ("complete", "degraded")
    assert app.state.stage_worker is None
    stages = _stages(settings)
    missing = [s for s in stages if s["stage"] != "embedding"]
    assert all(s["status"] == "succeeded" for s in missing)
    assert all(s["engine"] != "llm" for s in stages)


def test_compose_and_env_example_expose_wp4_variables():
    root = Path(__file__).resolve().parent.parent
    keys = (
        "STAGE_QUEUE_MODE",
        "STAGE_LEASE_SECONDS",
        "STAGE_HEARTBEAT_SECONDS",
        "STAGE_REAPER_INTERVAL_SECONDS",
        "STAGE_CLAIM_BATCH",
        "STAGE_CLAIM_MAX_BUSY_RETRIES",
        "STAGE_CLAIM_BUSY_TIMEOUT_MS",
        "STAGE_HEARTBEAT_BUSY_TIMEOUT_MS",
        "STAGE_PERSIST_BUSY_TIMEOUT_MS",
        "STAGE_PERSIST_MAX_RETRIES",
        "STAGE_MAX_ATTEMPTS",
        "STAGE_RETRY_BASE_SECONDS",
        "STAGE_RETRY_MAX_SECONDS",
        "STAGE_RETRY_JITTER",
        "STAGE_RETRY_AFTER_MAX_SECONDS",
        "STAGE_BUDGET_DEFER_BASE_SECONDS",
        "STAGE_BUDGET_DEFER_MAX_SECONDS",
        "STAGE_BUDGET_MAX_DEFERRALS",
        "STAGE_SHUTDOWN_GRACE_SECONDS",
        "STAGE_WORKER_POLL_SECONDS",
        "STAGE_WORKER_CONCURRENCY",
        "STAGE_RESULT_MAX_BYTES",
        "STAGE_QUEUE_STATS_ENABLED",
        "LLM_MODEL_MAX_CONCURRENCY",
        "NEWS_SOURCE_MAX_CONCURRENCY",
    )
    compose = (root / "docker-compose.yml").read_text(encoding="utf-8")
    env_example = (root / ".env.example").read_text(encoding="utf-8")
    for key in keys:
        assert key in compose, key
        assert key in env_example, key
    assert "stop_grace_period: 30s" in compose


def test_batch_claimed_waiting_rows_are_heartbeated_and_not_reclaimed(tmp_path):
    settings = _settings(
        tmp_path,
        stage_claim_batch=4,
        stage_lease_seconds=10,
        stage_heartbeat_seconds=3,
        stage_retry_jitter=0.0,
        stage_max_attempts=3,
    )
    _ingest(settings, _event(event_id="e-batch-hb"))
    clock = Clock()
    llm = FakeLLM(settings)
    runtime = FakeRuntime()
    started = threading.Event()
    release = threading.Event()
    calls: list[str] = []

    def executor(stage, **kwargs):
        calls.append(stage)
        if not started.is_set():
            started.set()
            release.wait(5)
        return execute_stage(stage, **kwargs)

    pool = _pool(settings, llm, runtime, clock=clock, executor=executor)
    outcome: dict = {}

    def runner():
        try:
            outcome.update(pool.run_once())
        except BaseException as exc:  # pragma: no cover - surfaced below
            outcome["error"] = repr(exc)

    thread = threading.Thread(target=runner)
    thread.start()
    conn = db.connect(settings.db_path)
    try:
        assert started.wait(5)
        deadline = time.time() + 2
        while len(pool._active) < 3 and time.time() < deadline:
            time.sleep(0.01)
        assert len(pool._active) == 3
        rows = conn.execute(
            "SELECT stage_key, stage, lease_until FROM analysis_stage_runs WHERE status='running'"
        ).fetchall()
        assert len(rows) == 3
        assert {r["stage"] for r in rows} <= {"normalize", "classify", "embedding"}
        initial = {r["stage_key"]: r["lease_until"] for r in rows}
        clock.advance(11)
        hb = pool.heartbeat_once()
        assert len(hb["renewed"]) == 3 and hb["lost"] == []
        renewed = {
            r["stage_key"]: r["lease_until"]
            for r in conn.execute(
                "SELECT stage_key, lease_until FROM analysis_stage_runs WHERE status='running'"
            ).fetchall()
        }
        assert all(renewed[key] > initial[key] for key in initial)
        reap = stage_queue.reap_expired(
            conn, cfg=RetryConfig(max_attempts=3, retry_jitter=0.0), now=clock(), rng=None
        )
        assert reap["requeued"] == 0 and reap["failed"] == 0
        other = stage_queue.claim_stages(
            conn, worker_id="worker-b", namespace="news", limit=10, lease_seconds=10, now=clock(),
        )
        assert other == []
    finally:
        conn.close()
    release.set()
    thread.join(timeout=5)
    assert "error" not in outcome
    assert sorted(calls) == sorted(
        ["normalize", "classify", "relevance", "tags", "extract", "value", "embedding"]
    )
    assert calls.count("classify") == 1 and calls.count("embedding") == 1
    assert runtime.calls == 1
    assert all(r["status"] == "succeeded" for r in _stages(settings))


def test_lost_waiting_batch_rows_are_not_executed_by_old_worker(tmp_path):
    settings = _settings(
        tmp_path,
        stage_claim_batch=4,
        stage_lease_seconds=10,
        stage_heartbeat_seconds=3,
        stage_retry_jitter=0.0,
        stage_max_attempts=3,
    )
    _ingest(settings, _event(event_id="e-batch-lost"))
    clock = Clock()
    started = threading.Event()
    release = threading.Event()
    calls_a: list[str] = []

    def executor_a(stage, **kwargs):
        calls_a.append(stage)
        if not started.is_set():
            started.set()
            release.wait(5)
        return execute_stage(stage, **kwargs)

    pool_a = _pool(
        settings, FakeLLM(settings), FakeRuntime(), clock=clock,
        executor=executor_a, worker_id="worker-a",
    )
    outcome_a: dict = {}

    def runner_a():
        try:
            outcome_a.update(pool_a.run_once())
        except BaseException as exc:  # pragma: no cover
            outcome_a["error"] = repr(exc)

    thread_a = threading.Thread(target=runner_a)
    thread_a.start()
    try:
        assert started.wait(5)
        deadline = time.time() + 2
        while len(pool_a._active) < 3 and time.time() < deadline:
            time.sleep(0.01)
        assert len(pool_a._active) == 3
        first_stage = calls_a[0]
        conn = db.connect(settings.db_path)
        try:
            running_stages = {
                r["stage"]
                for r in conn.execute(
                    "SELECT stage FROM analysis_stage_runs WHERE status='running'"
                ).fetchall()
            }
            waiting_stages = running_stages - {first_stage}
            assert waiting_stages
            clock.advance(11)
            reap = stage_queue.reap_expired(
                conn,
                cfg=RetryConfig(
                    max_attempts=3, retry_base_seconds=1.0, retry_max_seconds=10.0, retry_jitter=0.0
                ),
                now=clock(),
                rng=None,
            )
            assert reap["requeued"] == 3
        finally:
            conn.close()
        clock.advance(2)
        llm_b = FakeLLM(settings)
        runtime_b = FakeRuntime()
        calls_b: list[str] = []

        def executor_b(stage, **kwargs):
            calls_b.append(stage)
            return execute_stage(stage, **kwargs)

        pool_b = _pool(
            settings, llm_b, runtime_b, clock=clock,
            executor=executor_b, worker_id="worker-b",
        )
        pool_b.run_once()
        release.set()
        thread_a.join(timeout=5)
    finally:
        release.set()
        thread_a.join(timeout=5)
    assert calls_a[0] == first_stage
    assert len(calls_a) == 1
    for stage in waiting_stages:
        assert calls_a.count(stage) == 0
        assert calls_b.count(stage) == 1
    assert all(r["status"] == "succeeded" for r in _stages(settings))
    articles = _rows(settings, "SELECT analysis_state FROM analyzed_articles")
    assert articles and articles[0]["analysis_state"] == "complete"


def test_stop_releases_all_claimed_waiting_rows_without_retry_penalty(tmp_path):
    settings = _settings(
        tmp_path,
        stage_claim_batch=4,
        stage_lease_seconds=10,
        stage_heartbeat_seconds=3,
        stage_shutdown_grace_seconds=2.0,
    )
    _ingest(settings, _event(event_id="e-stop-batch"))
    started = threading.Event()
    release = threading.Event()
    calls: list[str] = []

    def executor(stage, **kwargs):
        calls.append(stage)
        if not started.is_set():
            started.set()
            release.wait(5)
        return execute_stage(stage, **kwargs)

    pool = _pool(
        settings, FakeLLM(settings), FakeRuntime(),
        executor=executor, worker_id="worker-stop",
    )
    pool.start()
    worker_threads = list(pool._threads)
    active_keys: set[str] = set()
    try:
        assert started.wait(5)
        deadline = time.time() + 2
        while len(pool._active) < 3 and time.time() < deadline:
            time.sleep(0.01)
        active_keys = set(pool._active)
        assert len(active_keys) == 3
        outcome = pool.stop(grace_seconds=0.05)
        assert outcome["released"] == 3
        placeholders = ",".join("?" for _ in active_keys)
        rows = _rows(
            settings,
            "SELECT * FROM analysis_stage_runs WHERE stage_key IN (" + placeholders + ")",
            tuple(active_keys),
        )
        assert len(rows) == 3
        for row in rows:
            assert row["status"] == "retryable"
            assert row["error_category"] == "shutdown_released"
            assert row["retry_count"] == 0 and row["budget_deferrals"] == 0
            assert row["provider_attempts"] == 0
            assert row["lease_owner"] is None and row["lease_until"] is None
            assert row["next_attempt_at"]
    finally:
        release.set()
    for thread in worker_threads:
        thread.join(timeout=5)
    placeholders = ",".join("?" for _ in active_keys)
    rows = _rows(
        settings,
        "SELECT status, retry_count, lease_owner, lease_until FROM analysis_stage_runs"
        " WHERE stage_key IN (" + placeholders + ")",
        tuple(active_keys),
    )
    assert all(r["status"] == "retryable" and r["retry_count"] == 0 for r in rows)
    assert all(r["lease_owner"] is None for r in rows)
    result_rows = _rows(
        settings,
        "SELECT stage_key FROM analysis_stage_results WHERE stage_key IN (" + placeholders + ")",
        tuple(active_keys),
    )
    assert result_rows == []
    assert len(calls) == 1


def test_superseded_old_generation_run_converges_to_cancelled(tmp_path):
    settings = _settings(tmp_path)
    old = _article(content="旧正文 申报截止2026年12月31日", raw_content="旧正文 申报截止2026年12月30日", title="旧标题")
    new = _article(
        content="新正文 申报截止2027年1月15日", raw_content="新正文 申报截止2027年1月15日",
        title="新标题", updated_at="2026-12-31 12:00:00",
    )
    first = _ingest(settings, _event(old, event_id="e-old-gen"))
    run1 = first["results"][0]["analysis_run_id"]
    second = _ingest(settings, _event(new, event_id="e-new-gen"))
    run2 = second["results"][0]["analysis_run_id"]
    assert run1 != run2
    runs = {r["id"]: r for r in _rows(settings, "SELECT * FROM analysis_runs")}
    assert runs[run1]["status"] == "cancelled"
    assert runs[run1]["finished_at"] is not None
    assert runs[run1]["error_category"] == "superseded"
    assert runs[run1]["error_summary"] == "superseded_by_newer_generation"
    assert runs[run2]["status"] == "queued"
    old_stages = _rows(
        settings, "SELECT status, error_category FROM analysis_stage_runs WHERE analysis_run_id=?", (run1,)
    )
    assert len(old_stages) == 7
    assert all(
        s["status"] == "skipped" and s["error_category"] == "superseded" for s in old_stages
    )
    active = _rows(
        settings,
        "SELECT COUNT(*) AS n FROM analysis_runs WHERE status IN ('queued','running')",
    )
    assert active[0]["n"] == 1
    # Simulate a legacy orphan (old run left queued) and verify reaper convergence.
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "UPDATE analysis_runs SET status='queued', finished_at=NULL, error_category=NULL,"
            " error_summary=NULL WHERE id=?",
            (run1,),
        )
        conn.commit()
        stage_queue.reap_expired(conn, cfg=RetryConfig(), now=Clock()(), rng=None)
        repaired = conn.execute("SELECT * FROM analysis_runs WHERE id=?", (run1,)).fetchone()
        assert repaired["status"] == "cancelled"
        assert repaired["error_category"] == "superseded"
        assert repaired["finished_at"] is not None
    finally:
        conn.close()
    pool = _pool(settings, FakeLLM(settings), FakeRuntime())
    pool.run_once()
    runs_after = {r["id"]: r for r in _rows(settings, "SELECT * FROM analysis_runs")}
    assert runs_after[run2]["status"] == "succeeded"
    assert runs_after[run1]["status"] == "cancelled"
    assert _rows(settings, "SELECT analysis_state FROM analyzed_articles")[0]["analysis_state"] == "complete"
    assert worker_status(settings)["active_runs"] == 0


def test_project_generation_does_not_treat_superseded_skipped_as_complete(tmp_path):
    settings = _settings(tmp_path)
    res = _ingest(settings, _event(event_id="e-proj-superseded"))
    row = _rows(settings, "SELECT * FROM analysis_stage_runs LIMIT 1")[0]
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "UPDATE analysis_stage_runs SET status='skipped', error_category='superseded',"
            " error_summary='superseded_by_newer_generation' WHERE article_id=?",
            ("a" * 32,),
        )
        conn.commit()
        projected = ingest.project_generation(
            conn,
            namespace=row["namespace"],
            article_id=row["article_id"],
            content_hash=row["content_hash"],
            hash_version=row["hash_version"],
            analysis_version=row["analysis_version"],
        )
        assert projected["projected"] is False
        assert projected["reason"] == "stage_incomplete"
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0] == 0
    finally:
        conn.close()
    assert res["results"][0]["status"] == "accepted"


def test_stale_legacy_job_failure_syncs_linked_analysis_run(tmp_path):
    settings = _settings(tmp_path, stage_queue_mode="worker")
    db.init_db(settings.db_path)
    payload = {"limit": 1, "force": False, "concurrency": None}
    conn = db.connect(settings.db_path)
    try:
        db.create_analysis_job(conn, job_id="stale-legacy", payload=payload)
        run_id = db.create_analysis_run(
            conn, trigger="job", job_id="stale-legacy", params=payload, status="queued"
        )
        conn.execute(
            "UPDATE analysis_jobs SET analysis_run_id=? WHERE id=?", (run_id, "stale-legacy")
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
        job = conn.execute("SELECT * FROM analysis_jobs WHERE id='stale-legacy'").fetchone()
        run = conn.execute("SELECT * FROM analysis_runs WHERE id=?", (run_id,)).fetchone()
        assert job["status"] == "failed"
        assert run["status"] == "failed"
        assert run["finished_at"] is not None
        assert run["error_category"] == "legacy_job_failed"
        assert run["error_summary"] == "stale legacy job"
    finally:
        conn.close()


def test_reaper_converges_orphan_zero_stage_run(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        run_id = db.create_analysis_run(conn, trigger="worker", status="queued")
        stage_queue.reap_expired(conn, cfg=RetryConfig(), now=Clock()(), rng=None)
        row = conn.execute("SELECT * FROM analysis_runs WHERE id=?", (run_id,)).fetchone()
        assert row["status"] == "aborted"
        assert row["error_category"] == "abandoned"
        assert row["finished_at"] is not None
    finally:
        conn.close()


def test_db_busy_does_not_consume_retry_or_provider_quota(tmp_path):
    settings = _settings(tmp_path)
    _ingest(settings, _event(event_id="e-dbbusy"))
    conn = db.connect(settings.db_path)
    try:
        row = stage_queue.claim_stages(
            conn, worker_id="w1", namespace="news", limit=1, lease_seconds=10, now=Clock()(),
        )[0]
        handle = LeaseHandle(row["stage_key"], int(row["lease_epoch"]), row.get("analysis_run_id"))
        cfg = RetryConfig(max_attempts=1, retry_base_seconds=2.0, retry_max_seconds=10.0, retry_jitter=0.0)
        outcome = stage_queue.fail_stage(
            conn, handle, worker_id="w1", error_category="db_busy",
            error_summary="SQLite busy", provider_attempts=2, cfg=cfg, now=Clock()(), rng=None,
        )
        assert outcome["status"] == "retryable"
        assert outcome["retry_count"] == 0
        assert outcome["provider_attempts"] == 0
        assert outcome["next_attempt_at"] is not None
        stored = conn.execute(
            "SELECT status, retry_count, provider_attempts, error_category"
            " FROM analysis_stage_runs WHERE stage_key=?",
            (row["stage_key"],),
        ).fetchone()
        assert stored["status"] == "retryable"
        assert stored["retry_count"] == 0 and stored["provider_attempts"] == 0
        assert stored["error_category"] == "db_busy"
    finally:
        conn.close()


def test_stage_scope_events_cover_normalize_embedding_and_other_rule_tags(tmp_path):
    settings = _settings(tmp_path)
    _ingest(settings, _event(event_id="e-stage-events"))
    llm = FakeLLM(
        settings,
        responses={
            "classify": {
                "category": {"id": "other", "confidence": 0.9, "evidence": "其他"},
                "industry": {"id": "other", "confidence": 0.9, "evidence": "其他"},
            }
        },
    )
    runtime = FakeRuntime()
    _pool(settings, llm, runtime).run_once()
    events = _rows(settings, "SELECT stage, engine, status, fallback_reason FROM llm_stage_events")
    by_stage = {row["stage"]: row for row in events}
    assert set(by_stage) >= {
        "normalize", "classify", "relevance", "tags", "extract", "value", "embedding"
    }
    assert by_stage["normalize"]["engine"] == "deterministic"
    assert by_stage["normalize"]["status"] == "success"
    assert by_stage["embedding"]["engine"] == "local"
    assert by_stage["embedding"]["status"] == "success"
    assert by_stage["tags"]["engine"] in ("rules", "none")
    assert by_stage["tags"]["fallback_reason"] == "other_rule_fallback"
    assert runtime.calls == 1


def test_list_analysis_jobs_batches_run_aggregation_without_n_plus_one(tmp_path):
    settings = _settings(tmp_path)
    run_ids: list[int] = []
    for i in range(5):
        res = _ingest(
            settings,
            _event(_article(article_id=f"job{i}" + "0" * 28), event_id=f"e-batch-{i}"),
        )
        assert res["results"][0]["status"] == "accepted"
        run_ids.append(int(res["results"][0]["analysis_run_id"]))
    conn = db.connect(settings.db_path)
    try:
        for i, run_id in enumerate(run_ids):
            job_id = f"batch-job-{i}"
            db.create_analysis_job(
                conn, job_id=job_id, payload={"limit": 1, "force": False, "concurrency": i}
            )
            conn.execute(
                "UPDATE analysis_jobs SET analysis_run_id=? WHERE id=?", (run_id, job_id)
            )
        conn.commit()
        queries: list[str] = []
        conn.set_trace_callback(queries.append)
        jobs = db.list_analysis_jobs(conn, 10)
        conn.set_trace_callback(None)
        assert len(jobs) == 5
        assert all(j["progress"]["total"] == 7 for j in jobs)
        assert all(j["run_uid"] for j in jobs)
        selects = [q for q in queries if q.strip().upper().startswith("SELECT")]
        assert len(selects) <= 4, queries
        run_queries = [q for q in selects if "FROM analysis_runs" in q]
        stage_queries = [q for q in selects if "FROM analysis_stage_runs" in q]
        assert len(run_queries) == 1 and len(stage_queries) == 1
    finally:
        conn.close()


def _bulk_ingest_articles(settings, count: int = 100) -> dict:
    events = []
    for i in range(count):
        aid = f"st{i:03d}" + "x" * 27
        events.append(_event(_article(article_id=aid), event_id=f"e-bulk-{i:03d}"))
    result = _ingest(settings, *events)
    assert result["summary"]["counts"]["accepted"] == count
    return result


def test_claim_100_same_transaction_blocked_rows_do_not_starve_ready(tmp_path):
    settings = _settings(tmp_path, stage_claim_batch=4)
    _bulk_ingest_articles(settings, 100)
    rows = _rows(settings, "SELECT stage, status FROM analysis_stage_runs")
    assert len(rows) == 700
    assert all(r["status"] == "queued" for r in rows)
    conn = db.connect(settings.db_path)
    try:
        # Put all dependent (blocked) stages before the ready bucket by order key.
        conn.execute(
            "UPDATE analysis_stage_runs SET queued_at=? WHERE stage IN"
            " ('relevance','tags','extract','value')",
            ("2000-01-01T00:00:00.000Z",),
        )
        conn.execute(
            "UPDATE analysis_stage_runs SET queued_at=? WHERE stage IN"
            " ('normalize','classify','embedding')",
            ("2999-01-01T00:00:00.000Z",),
        )
        conn.commit()
        blocked_before = conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE stage IN"
            " ('relevance','tags','extract','value') AND status='queued'"
        ).fetchone()[0]
        assert blocked_before == 400
        claimed = stage_queue.claim_stages(
            conn,
            worker_id="starve-worker",
            namespace="news",
            limit=4,
            lease_seconds=30,
            now=Clock()(),
        )
        assert len(claimed) == 4
        assert {r["stage"] for r in claimed} <= {"normalize", "classify", "embedding"}
        assert len({r["stage_key"] for r in claimed}) == 4
        assert all(
            r["status"] == "running"
            and r["attempt"] == 1
            and r["lease_epoch"] == 1
            and r["lease_owner"] == "starve-worker"
            for r in claimed
        )
        running = conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE status='running'"
        ).fetchone()[0]
        assert running == 4
        blocked_queued = conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE status='queued'"
            " AND stage IN ('relevance','tags','extract','value')"
        ).fetchone()[0]
        assert blocked_queued == 400
        # A second claim keeps picking ready bucket stages, never blocked ones.
        claimed_again = stage_queue.claim_stages(
            conn,
            worker_id="starve-worker",
            namespace="news",
            limit=4,
            lease_seconds=30,
            now=Clock()(),
        )
        assert len(claimed_again) == 4
        assert {r["stage"] for r in claimed_again} <= {"normalize", "classify", "embedding"}
        assert not ({r["stage_key"] for r in claimed} & {r["stage_key"] for r in claimed_again})
    finally:
        conn.close()


def test_claim_keyset_pages_past_many_blocked_to_ready_row(tmp_path):
    settings = _settings(tmp_path)
    _bulk_ingest_articles(settings, 100)
    chosen = "st099" + "x" * 27
    now = Clock()()
    conn = db.connect(settings.db_path)
    try:
        # Bucket0 has no claimable rows: normalize/embedding succeeded; classify is
        # running for 99 articles (blocked deps) and succeeded only for chosen.
        conn.execute(
            "UPDATE analysis_stage_runs SET status='succeeded', error_category=NULL"
            " WHERE stage IN ('normalize','embedding')"
        )
        conn.execute(
            "UPDATE analysis_stage_runs SET status='running', lease_owner='busy',"
            " lease_until='2999-01-01T00:00:00.000Z'"
            " WHERE stage='classify' AND article_id<>?",
            (chosen,),
        )
        conn.execute(
            "UPDATE analysis_stage_runs SET status='succeeded', error_category=NULL,"
            " finished_at='2026-12-31T00:00:00.000Z'"
            " WHERE stage='classify' AND article_id=?",
            (chosen,),
        )
        # 198 blocked relevance/tags sort before the 2 ready rows of chosen.
        conn.execute(
            "UPDATE analysis_stage_runs SET queued_at='2000-01-01T00:00:00.000Z'"
            " WHERE stage IN ('relevance','tags') AND article_id<>?",
            (chosen,),
        )
        conn.execute(
            "UPDATE analysis_stage_runs SET queued_at='2999-01-01T00:00:00.000Z'"
            " WHERE stage IN ('relevance','tags') AND article_id=?",
            (chosen,),
        )
        conn.commit()
        blocked = conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE status='queued'"
            " AND stage IN ('relevance','tags') AND article_id<>?",
            (chosen,),
        ).fetchone()[0]
        assert blocked == 198
        first = stage_queue.claim_stages(
            conn,
            worker_id="page-worker",
            namespace="news",
            limit=1,
            lease_seconds=30,
            now=now,
        )
        assert len(first) == 1
        assert first[0]["article_id"] == chosen
        assert first[0]["stage"] in ("relevance", "tags")
        assert first[0]["status"] == "running"
        assert first[0]["attempt"] == 1 and first[0]["lease_epoch"] == 1
        # The remaining ready row of chosen is reached through keyset pages too.
        second = stage_queue.claim_stages(
            conn,
            worker_id="page-worker",
            namespace="news",
            limit=1,
            lease_seconds=30,
            now=now,
        )
        assert len(second) == 1
        assert second[0]["article_id"] == chosen
        assert second[0]["stage"] in ("relevance", "tags")
        assert second[0]["stage"] != first[0]["stage"]
    finally:
        conn.close()


def test_claim_empty_and_all_blocked_queues_return_zero_without_writes(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    now = Clock()()
    conn = db.connect(settings.db_path)
    try:
        assert stage_queue.claim_stages(
            conn, worker_id="empty-worker", namespace="news", limit=4, now=now
        ) == []
        assert conn.execute("SELECT COUNT(*) FROM analysis_stage_runs").fetchone()[0] == 0
    finally:
        conn.close()
    _bulk_ingest_articles(settings, 100)
    conn = db.connect(settings.db_path)
    try:
        # All bucket0 rows are already running with a far-future lease; the remaining
        # 400 dependent rows are queued but blocked, so nothing is claimable.
        conn.execute(
            "UPDATE analysis_stage_runs SET status='running', lease_owner='other-worker',"
            " lease_until='2999-01-01T00:00:00.000Z'"
            " WHERE stage IN ('normalize','classify','embedding')"
        )
        conn.commit()
        before = [
            tuple(r)
            for r in conn.execute(
                "SELECT stage_key, status, lease_owner, lease_until, lease_epoch, attempt"
                " FROM analysis_stage_runs ORDER BY stage_key"
            ).fetchall()
        ]
        claimed = stage_queue.claim_stages(
            conn, worker_id="blocked-worker", namespace="news", limit=4, lease_seconds=30, now=now
        )
        assert claimed == []
        after = [
            tuple(r)
            for r in conn.execute(
                "SELECT stage_key, status, lease_owner, lease_until, lease_epoch, attempt"
                " FROM analysis_stage_runs ORDER BY stage_key"
            ).fetchall()
        ]
        assert after == before
        queued = conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE status='queued'"
        ).fetchone()[0]
        assert queued == 400
    finally:
        conn.close()
