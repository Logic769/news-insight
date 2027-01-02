"""WP2：统计接口、脱敏、成本报表 CLI 与迁移兼容性。"""

from __future__ import annotations

import datetime as dt
import json
import logging
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app import db, telemetry
from app import jobs as jobs_mod
from app import main as main_mod
from app import pipeline as pipeline_mod
from app.jobs import JobManager
from app.llm import LLMBudgetExceeded
from app.main import create_app
from app.news_client import UpstreamError
from app.pipeline import analyze_batch
from app.prune import prune
from app.settings import load_settings

REPO_ROOT = Path(__file__).resolve().parent.parent


def _clear_proxy(monkeypatch):
    for name in (
        "NO_PROXY", "no_proxy", "HTTP_PROXY", "HTTPS_PROXY", "http_proxy",
        "https_proxy", "ALL_PROXY", "all_proxy",
    ):
        monkeypatch.delenv(name, raising=False)


def _now_str() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _insert_attempt(conn, **overrides):
    row = {
        "created_at": _now_str(),
        "trace_id": "",
        "job_id": "",
        "article_ref": "",
        "stage": "classify",
        "engine": "llm",
        "model_version": "test-model",
        "prompt_version": "p1",
        "attempt": 1,
        "duration_ms": 100,
        "status": "success",
        "http_status": 200,
        "input_chars": 10,
        "input_tokens": 10,
        "output_tokens": 5,
        "cache_hit": 0,
        "cache_tokens": 0,
        "estimated": 0,
        "usage_missing": 0,
        "cost": 0.5,
        "currency": "USD",
        "cost_estimated": 0,
        "pricing_version": "test-v1",
        "fallback_reason": "",
    }
    row.update(overrides)
    columns = ", ".join(row)
    marks = ", ".join("?" for _ in row)
    conn.execute(
        f"INSERT INTO llm_attempts ({columns}) VALUES ({marks})",
        list(row.values()),
    )


def _insert_stage(conn, **overrides):
    row = {
        "created_at": _now_str(),
        "trace_id": "",
        "job_id": "",
        "article_ref": "",
        "stage": "classify",
        "engine": "llm",
        "model_version": "test-model",
        "prompt_version": "p1",
        "duration_ms": 100,
        "status": "success",
        "attempts": 1,
        "input_chars": 10,
        "input_tokens": 10,
        "output_tokens": 5,
        "cache_hit": 0,
        "fallback_reason": "",
        "error_type": "",
    }
    row.update(overrides)
    columns = ", ".join(row)
    marks = ", ".join("?" for _ in row)
    conn.execute(
        f"INSERT INTO llm_stage_events ({columns}) VALUES ({marks})",
        list(row.values()),
    )


def test_pipeline_stage_events_are_pseudonymous_and_health_stats_expose_metrics(
    tmp_path, monkeypatch
):
    _clear_proxy(monkeypatch)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("INSIGHT_API_KEY", "")
    monkeypatch.setenv("INSIGHT_REQUIRE_AUTH", "0")
    monkeypatch.setenv("LLM_MODEL", "test-model")
    monkeypatch.setenv("LLM_BUDGET_DAILY_HARD", "0.4")
    # 配置有效价格（环境变量覆盖），否则 hard 成本预算会按 fail-closed 阻止批次。
    monkeypatch.setenv("LLM_PRICE_INPUT_PER_MTOK", "1")
    monkeypatch.setenv("LLM_PRICE_OUTPUT_PER_MTOK", "1")
    settings = load_settings()
    db.init_db(settings.db_path)
    result = analyze_batch(settings, limit=4, concurrency=1)
    assert result["analyzed"] == 4 and result["errors"] == 0
    conn = db.connect(settings.db_path)
    try:
        stages = [dict(r) for r in conn.execute("SELECT * FROM llm_stage_events").fetchall()]
    finally:
        conn.close()
    stage_names = {row["stage"] for row in stages}
    assert {"classify", "relevance", "tags", "extract", "value"} <= stage_names
    assert all(row["engine"] != "llm" for row in stages)
    assert all(len(row["article_ref"]) == 16 for row in stages if row["article_ref"])
    raw_ids = {"a1f0c3e2b7d94a51", "b2e1d4f3c8a95b62", "c3a2e5f4d9b06c73"}
    refs = {row["article_ref"] for row in stages}
    assert refs.isdisjoint(raw_ids)
    assert any(row["fallback_reason"] == "other_cap_short_circuit" for row in stages)

    app = create_app(settings)
    with TestClient(app) as client:
        conn = db.connect(settings.db_path)
        try:
            # 物理 attempt 遥测（2 次，其中 1 次无 usage/无价格）。
            _insert_attempt(
                conn,
                trace_id="trace-stats",
                job_id="job-stats",
                article_ref=telemetry.pseudonym("a1"),
                stage="classify",
                input_tokens=100,
                output_tokens=50,
                duration_ms=120,
                cache_hit=1,
                cache_tokens=10,
                cost=0.5,
                cost_estimated=0,
            )
            _insert_attempt(
                conn,
                job_id="job-stats",
                article_ref=telemetry.pseudonym("a2"),
                stage="classify",
                status="timeout",
                http_status=None,
                duration_ms=300,
                input_tokens=20,
                output_tokens=0,
                estimated=1,
                usage_missing=1,
                cost=None,
                cost_estimated=0,
            )
            for duration in (100, 200, 300, 400):
                _insert_stage(
                    conn,
                    trace_id="trace-stats",
                    job_id="job-stats",
                    article_ref=telemetry.pseudonym(f"probe-{duration}"),
                    stage="probe",
                    engine="llm",
                    duration_ms=duration,
                    status="success",
                    fallback_reason="",
                )
            now = dt.datetime.now(dt.timezone.utc)
            old = (now - dt.timedelta(seconds=120)).strftime("%Y-%m-%d %H:%M:%S")
            conn.execute(
                "INSERT INTO analysis_jobs (id, status, payload, created_at) VALUES (?,?,?,?)",
                ("queued-old", "queued", "{}", old),
            )
            conn.execute(
                "INSERT INTO analysis_jobs (id, status, payload, created_at) VALUES (?,?,?,?)",
                ("running-now", "running", "{}", _now_str()),
            )
            conn.commit()
        finally:
            conn.close()

        health_resp = client.get("/health")
        assert health_resp.status_code == 200
        health = health_resp.json()
        assert health["status"] == "ok"
        assert "llm_metrics" not in health and "embedding" not in health
        details_resp = client.get("/v1/health/details")
        assert details_resp.status_code == 200
        details = details_resp.json()["data"]
        assert details["llm_kill_switch"] is False
        assert "llm_metrics" in details
        metrics = details["llm_metrics"]

        stats_resp = client.get("/v1/stats/llm", params={"hours": 24})
        assert stats_resp.status_code == 200
        body = stats_resp.json()
        assert body["code"] == 0
        stats = body["data"]

    assert metrics["attempts"]["total"] == stats["attempts"]["total"] == 2
    assert stats["attempts"]["by_status"] == {"success": 1, "timeout": 1}
    assert stats["attempts"]["success_rate"] == 0.5
    assert stats["tokens"]["input"] == 120 and stats["tokens"]["output"] == 50
    assert stats["tokens"]["estimated_attempts"] == 1
    assert stats["tokens"]["usage_missing_attempts"] == 1
    assert stats["tokens"]["estimated_ratio"] == 0.5
    assert stats["cost"]["total"] == 0.5
    assert stats["cost"]["priced_attempts"] == 1
    assert stats["cost"]["missing_cost_attempts"] == 1
    assert stats["cost"]["cost_complete"] is False
    assert stats["cache_hit"]["attempts"] == 1
    assert stats["cache_hit"]["rate"] == 0.5
    probe = stats["stages"]["by_stage"]["probe"]
    assert probe["count"] == 4
    assert probe["p50_ms"] == 250.0
    assert probe["p95_ms"] == 385.0
    assert probe["p99_ms"] == 397.0
    assert stats["stages"]["fallback"]["total"] >= 1
    assert "other_cap_short_circuit" in stats["stages"]["fallback"]["by_reason"]
    assert stats["queue"]["queued"] == 1
    assert stats["queue"]["running"] == 1
    assert stats["queue"]["pending"] == 2
    assert stats["queue"]["oldest_queued_wait_seconds"] >= 119
    assert stats["provider"]["state"] == "closed"
    assert stats["provider"]["model"] == "test-model"
    assert stats["provider"]["kill_switch"] is False
    assert stats["budget"]["state"] == "hard"
    assert stats["budget"]["hard_exceeded"] is True
    dumped = json.dumps(stats, ensure_ascii=False)
    for raw_id in raw_ids:
        assert raw_id not in dumped
    for forbidden in ("article_id", "article_ref", "trace_id", "job_id"):
        assert forbidden not in dumped
    # 指标 label 只应是受控维度，不应包含任何原始文章 ID。
    health_dump = json.dumps(health, ensure_ascii=False)
    for raw_id in raw_ids:
        assert raw_id not in health_dump


def test_job_and_analyze_api_errors_are_redacted(tmp_path, monkeypatch, caplog):
    _clear_proxy(monkeypatch)
    secret_key = "sk-yaoq-WZTKQY-CJM-638312"
    body_marker = "ARTICLE_BODY_UNIQUE_78234"
    prompt_marker = "PROMPT_UNIQUE_91234"
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("LLM_MODEL", "test-model")
    monkeypatch.setenv("INSIGHT_API_KEY", "")
    monkeypatch.setenv("INSIGHT_REQUIRE_AUTH", "0")
    settings = load_settings()
    db.init_db(settings.db_path)
    caplog.set_level(logging.DEBUG)
    monkeypatch.setattr(
        jobs_mod,
        "analyze_batch",
        lambda *a, **k: (_ for _ in ()).throw(
            RuntimeError(f"{secret_key} {body_marker} {prompt_marker}")
        ),
    )
    manager = JobManager(settings)
    try:
        job = manager.submit(limit=1, force=False)
        deadline = time.time() + 10
        current = None
        while time.time() < deadline:
            conn = db.connect(settings.db_path)
            try:
                current = db.get_analysis_job(conn, job["id"])
            finally:
                conn.close()
            if current and current["status"] in ("succeeded", "failed"):
                break
            time.sleep(0.05)
        assert current is not None and current["status"] == "failed"
        assert "RuntimeError" in (current.get("error") or "")
        for marker in (secret_key, body_marker, prompt_marker):
            assert marker not in (current.get("error") or "")
            assert marker not in caplog.text
    finally:
        manager.shutdown()

    app = create_app(settings)
    with TestClient(app) as client:
        monkeypatch.setattr(
            main_mod,
            "analyze_batch",
            lambda *a, **k: (_ for _ in ()).throw(
                RuntimeError(f"{secret_key} {body_marker} {prompt_marker}")
            ),
        )
        resp = client.post("/v1/analyze", params={"limit": 1})
        assert resp.status_code == 502
        body = resp.json()
        assert body["code"] == 50201
        assert body["error"]["code"] == "upstream_error"
        assert body["error"]["status"] == 502
        assert body["error"]["retryable"] is True
        text = resp.text
        # WP9 S4: 分析失败按契约统一为 upstream_error/50201 且彻底脱敏，
        # 不再把异常类名返回给客户端。
        assert "RuntimeError" not in text
        assert body["msg"] == "分析失败，请稍后再试"
        for marker in (secret_key, body_marker, prompt_marker):
            assert marker not in text
            assert marker not in caplog.text


def test_cost_report_cli_groups_and_marks_estimated_and_missing(tmp_path, monkeypatch):
    _clear_proxy(monkeypatch)
    data_dir = tmp_path / "cost-data"
    monkeypatch.setenv("DATA_DIR", str(data_dir))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("LLM_MODEL", "test-model")
    settings = load_settings()
    db.init_db(settings.db_path)
    now = _now_str()
    ref_a1 = telemetry.pseudonym("raw-article-secret-id-a1")
    ref_a2 = telemetry.pseudonym("raw-article-secret-id-a2")
    ref_a3 = telemetry.pseudonym("raw-article-secret-id-a3")
    conn = db.connect(settings.db_path)
    try:
        _insert_attempt(conn, created_at=now, job_id="j1", article_ref=ref_a1, stage="classify", cost=0.5)
        _insert_attempt(
            conn, created_at=now, job_id="j1", article_ref=ref_a2, stage="classify",
            status="timeout", http_status=None, cost=None, estimated=1, usage_missing=1,
        )
        _insert_attempt(
            conn, created_at=now, job_id="j2", article_ref=ref_a2, stage="relevance",
            cost=0.25, estimated=1, cost_estimated=1,
        )
        _insert_stage(conn, created_at=now, job_id="j1", article_ref=ref_a1, stage="classify", engine="llm", status="success")
        _insert_stage(conn, created_at=now, job_id="j1", article_ref=ref_a2, stage="classify", engine="llm", status="success")
        _insert_stage(conn, created_at=now, job_id="j2", article_ref=ref_a2, stage="relevance", engine="llm", status="success")
        _insert_stage(conn, created_at=now, job_id="j1", article_ref=ref_a1, stage="value", engine="rules", status="local_inference", fallback_reason="other_rule_fallback")
        _insert_stage(conn, created_at=now, job_id="j2", article_ref=ref_a3, stage="value", engine="deterministic", status="local_inference", fallback_reason="other_cap_short_circuit")
        conn.commit()
    finally:
        conn.close()

    env = os.environ.copy()
    for name in (
        "NO_PROXY", "no_proxy", "HTTP_PROXY", "HTTPS_PROXY", "http_proxy",
        "https_proxy", "ALL_PROXY", "all_proxy",
    ):
        env.pop(name, None)
    env["DATA_DIR"] = str(data_dir)
    env["PYTHONPATH"] = str(REPO_ROOT) + os.pathsep + env.get("PYTHONPATH", "")
    env["LLM_MODEL"] = "test-model"
    env["PYTHONIOENCODING"] = "utf-8"
    env["LLM_API_KEY"] = ""
    proc = subprocess.run(
        [
            sys.executable, "-m", "app", "cost-report",
            "--days", "7", "--group-by", "date,job,stage,engine,model",
        ],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        encoding="utf-8",
    )
    assert proc.returncode == 0, proc.stderr
    report = json.loads(proc.stdout)
    assert report["available"] is True
    assert report["group_by"] == ["date", "job", "stage", "engine", "model"]
    totals = report["totals"]
    assert totals["attempts"] == 3
    assert totals["input_tokens"] == 30 and totals["output_tokens"] == 15
    assert totals["cost"] == pytest.approx(0.75)
    assert totals["priced_attempts"] == 2
    assert totals["missing_cost_attempts"] == 1
    assert totals["missing_cost_ratio"] == pytest.approx(1 / 3, abs=1e-4)
    assert totals["estimated_attempts"] == 2
    assert totals["estimated_ratio"] == pytest.approx(2 / 3, abs=1e-4)
    assert totals["estimated_cost_attempts"] == 1
    assert totals["cost_complete"] is False
    assert totals["success_items"] == 3
    assert totals["cost_per_success_item"] == pytest.approx(0.25)
    groups = report["groups"]
    assert len(groups) == 2
    by_stage = {row["stage"]: row for row in groups}
    classify = by_stage["classify"]
    assert classify["job"] == "j1" and classify["engine"] == "llm"
    assert classify["attempts"] == 2
    assert classify["cost"] == pytest.approx(0.5)
    assert classify["missing_cost_attempts"] == 1
    assert classify["estimated_attempts"] == 1
    assert classify["estimated_ratio"] == 0.5
    assert classify["success_items"] == 2
    assert classify["cost_per_success_item"] == pytest.approx(0.25)
    relevance = by_stage["relevance"]
    assert relevance["attempts"] == 1 and relevance["cost"] == pytest.approx(0.25)
    assert relevance["success_items"] == 1
    assert relevance["cost_per_success_item"] == pytest.approx(0.25)
    notes = " ".join(report["notes"])
    assert "缺少价格配置" in notes and "缺少 provider usage" in notes
    dumped = json.dumps(report, ensure_ascii=False)
    assert "raw-article-secret-id" not in dumped

    with pytest.raises(ValueError):
        telemetry.build_cost_report(conn=None, settings=settings, days=7, group_by=["nope"])  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        telemetry.run_cost_report(settings, days=0)


def test_init_db_creates_telemetry_tables_idempotently(tmp_path):
    path = tmp_path / "migrate.db"
    db.init_db(path)
    conn = db.connect(path)
    try:
        tables = {
            row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        assert {"llm_attempts", "llm_stage_events"} <= tables
        conn.execute("DROP TABLE llm_attempts")
        conn.execute("DROP TABLE llm_stage_events")
        conn.commit()
    finally:
        conn.close()
    db.init_db(path)
    db.init_db(path)
    conn = db.connect(path)
    try:
        tables = {
            row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        assert {"llm_attempts", "llm_stage_events"} <= tables
        indexes = {
            row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='index'")
        }
        assert "idx_llm_attempts_created" in indexes
        assert "idx_llm_stage_events_created" in indexes
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    finally:
        conn.close()


def test_runs_and_jobs_api_output_is_defensively_sanitized(tmp_path, monkeypatch):
    _clear_proxy(monkeypatch)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("INSIGHT_API_KEY", "")
    monkeypatch.setenv("INSIGHT_REQUIRE_AUTH", "0")
    settings = load_settings()
    db.init_db(settings.db_path)
    marker = "SYNTH_RESPONSE_MARKER_9911"
    keylike = "sk-utmv-PQLMHPWX-QPUA-558211"

    class BoomClient:
        def __init__(self, _settings):
            pass

        def list_articles(self, limit, offset=0):
            raise UpstreamError(f"新闻 API 返回 500: {marker} api_key={keylike}")

        def hydrate_bodies(self, items, _mode):
            return list(items)

        def close(self):
            pass

    monkeypatch.setattr(pipeline_mod, "NewsClient", BoomClient)
    with pytest.raises(UpstreamError):
        analyze_batch(settings, limit=1)
    conn = db.connect(settings.db_path)
    try:
        detail = conn.execute("SELECT detail FROM runs ORDER BY id DESC LIMIT 1").fetchone()["detail"]
        assert marker not in detail and keylike not in detail
        assert "UpstreamError" in detail
        conn.execute(
            "INSERT INTO runs (started_at, finished_at, mode, detail) VALUES (?,?,?,?)",
            (
                _now_str(),
                _now_str(),
                "live",
                f"Traceback (most recent call last):\n  File x\n{marker} token={keylike}",
            ),
        )
        conn.execute(
            "INSERT INTO analysis_jobs (id,status,payload,error,created_at,finished_at)"
            " VALUES (?,?,?,?,?,?)",
            ("legacy-job", "failed", "{}", f"{marker} token={keylike}", _now_str(), _now_str()),
        )
        conn.commit()
    finally:
        conn.close()
    app = create_app(settings)
    with TestClient(app) as client:
        runs_resp = client.get("/v1/runs")
        assert runs_resp.status_code == 200
        runs_text = runs_resp.text
        assert marker not in runs_text and keylike not in runs_text
        assert "Traceback" not in runs_text
        assert all("detail" in row for row in runs_resp.json()["data"])
        job_resp = client.get("/v1/jobs/legacy-job")
        assert job_resp.status_code == 200
        job_text = job_resp.text
        assert marker not in job_text and keylike not in job_text
        assert marker not in (job_resp.json()["data"].get("error") or "")
        list_resp = client.get("/v1/jobs")
        assert list_resp.status_code == 200
        assert marker not in list_resp.text and keylike not in list_resp.text


def test_prune_deletes_expired_telemetry_rows(tmp_path, monkeypatch):
    _clear_proxy(monkeypatch)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    settings = load_settings()
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _insert_attempt(conn, created_at="2000-01-01 00:00:00", stage="old")
        _insert_attempt(conn, created_at=_now_str(), stage="new")
        _insert_stage(conn, created_at="2000-01-01 00:00:00", stage="old")
        _insert_stage(conn, created_at=_now_str(), stage="new")
        conn.commit()
    finally:
        conn.close()
    dry = prune(settings, days=90, dry_run=True)
    assert dry["deleted"]["llm_attempts"] == 1
    assert dry["deleted"]["llm_stage_events"] == 1
    conn = db.connect(settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM llm_attempts").fetchone()[0] == 2
        assert conn.execute("SELECT COUNT(*) FROM llm_stage_events").fetchone()[0] == 2
    finally:
        conn.close()
    real = prune(settings, days=90)
    assert real["deleted"]["llm_attempts"] == 1
    assert real["deleted"]["llm_stage_events"] == 1
    conn = db.connect(settings.db_path)
    try:
        attempts = [dict(r) for r in conn.execute("SELECT stage FROM llm_attempts")]
        stages = [dict(r) for r in conn.execute("SELECT stage FROM llm_stage_events")]
    finally:
        conn.close()
    assert attempts == [{"stage": "new"}]
    assert stages == [{"stage": "new"}]


def test_paused_job_resume_endpoint_and_sync_pause_503(tmp_path, monkeypatch):
    _clear_proxy(monkeypatch)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("INSIGHT_API_KEY", "")
    monkeypatch.setenv("INSIGHT_REQUIRE_AUTH", "0")
    settings = load_settings()
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "INSERT INTO analysis_jobs (id,status,payload,error,created_at)"
            " VALUES (?,?,?,?,?)",
            (
                "paused-job",
                "queued",
                json.dumps({"limit": 1, "force": False, "concurrency": None}),
                "LLMBudgetExceeded: LLM 预算已达硬上限，已阻止新请求（budget_hard_limit）",
                _now_str(),
            ),
        )
        conn.commit()
    finally:
        conn.close()
    monkeypatch.setattr(jobs_mod, "analyze_batch", lambda *a, **k: {"analyzed": 0, "errors": 0})
    app = create_app(settings)
    with TestClient(app) as client:
        resumed = client.post("/v1/jobs/paused-job/resume")
        assert resumed.status_code == 202
        assert resumed.json()["data"]["id"] == "paused-job"
        deadline = time.time() + 10
        current = None
        while time.time() < deadline:
            current = client.get("/v1/jobs/paused-job").json()["data"]
            if current["status"] in ("succeeded", "failed"):
                break
            time.sleep(0.05)
        assert current is not None and current["status"] == "succeeded", current
        assert current.get("error") == ""
        assert client.post("/v1/jobs/not-exist/resume").status_code == 404
        assert client.post("/v1/jobs/paused-job/resume").status_code == 409
        monkeypatch.setattr(
            main_mod,
            "analyze_batch",
            lambda *a, **k: (_ for _ in ()).throw(
                LLMBudgetExceeded(
                    "LLM 预算已配置但缺少有效价格配置，无法计价，已阻止新请求（budget_pricing_missing）",
                    status="budget_rejected",
                    reason="budget_pricing_missing",
                )
            ),
        )
        paused = client.post("/v1/analyze", params={"limit": 1})
        assert paused.status_code == 503
        assert "budget_pricing_missing" in paused.text


def test_compose_and_env_example_expose_wp2_variables():
    keys = (
        "LLM_KILL_SWITCH",
        "LLM_PRICING_FILE",
        "LLM_PRICE_CURRENCY",
        "LLM_PRICE_INPUT_PER_MTOK",
        "LLM_PRICE_OUTPUT_PER_MTOK",
        "LLM_PRICE_CACHE_INPUT_PER_MTOK",
        "LLM_BUDGET_GLOBAL_SOFT",
        "LLM_BUDGET_GLOBAL_HARD",
        "LLM_BUDGET_DAILY_SOFT",
        "LLM_BUDGET_DAILY_HARD",
        "LLM_BUDGET_JOB_SOFT",
        "LLM_BUDGET_JOB_HARD",
        "LLM_BUDGET_GLOBAL_MAX_ATTEMPTS",
        "LLM_BUDGET_DAILY_MAX_ATTEMPTS",
        "LLM_BUDGET_JOB_MAX_ATTEMPTS",
        "LLM_CIRCUIT_BREAKER_ENABLED",
        "LLM_CIRCUIT_MIN_REQUESTS",
        "LLM_CIRCUIT_ERROR_RATE",
        "LLM_CIRCUIT_WINDOW_SECONDS",
        "LLM_CIRCUIT_COOLDOWN_SECONDS",
    )
    compose = (REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    env_example = (REPO_ROOT / ".env.example").read_text(encoding="utf-8")
    for key in keys:
        assert key in compose, key
        assert key in env_example, key
