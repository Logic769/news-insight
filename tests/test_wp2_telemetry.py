"""WP2：LLM attempt 遥测、定价、预算、kill switch、熔断与脱敏。"""

from __future__ import annotations

import json
import logging
import sqlite3
import time
from dataclasses import replace

import httpx
import pytest

from app import db, telemetry
from app import jobs as jobs_mod
from app import llm as llm_mod
from app import pipeline as pipeline_mod
from app.llm import LLMBudgetExceeded, LLMCircuitOpen, LLMClient, LLMError
from app.news_client import NewsArticle
from app.pipeline import analyze_batch
from app.settings import load_settings


def _clear_proxy(monkeypatch):
    for name in (
        "NO_PROXY", "no_proxy", "HTTP_PROXY", "HTTPS_PROXY", "http_proxy",
        "https_proxy", "ALL_PROXY", "all_proxy",
    ):
        monkeypatch.delenv(name, raising=False)


def _settings(tmp_path, monkeypatch, **overrides):
    _clear_proxy(monkeypatch)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "live")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("LLM_MODEL", "test-model")
    for name in (
        "LLM_KILL_SWITCH", "LLM_PRICING_FILE", "LLM_PRICE_INPUT_PER_MTOK",
        "LLM_PRICE_OUTPUT_PER_MTOK", "LLM_PRICE_CACHE_INPUT_PER_MTOK",
        "LLM_BUDGET_GLOBAL_SOFT", "LLM_BUDGET_GLOBAL_HARD",
        "LLM_BUDGET_DAILY_SOFT", "LLM_BUDGET_DAILY_HARD",
        "LLM_BUDGET_JOB_SOFT", "LLM_BUDGET_JOB_HARD",
        "LLM_CIRCUIT_BREAKER_ENABLED", "LLM_CIRCUIT_MIN_REQUESTS",
        "LLM_CIRCUIT_ERROR_RATE", "LLM_CIRCUIT_WINDOW_SECONDS",
        "LLM_CIRCUIT_COOLDOWN_SECONDS", "LLM_PRICE_CURRENCY",
    ):
        monkeypatch.delenv(name, raising=False)
    base = load_settings()
    db.init_db(base.db_path)
    return replace(
        base,
        llm_api_key="sk-test-SECRET-KEY-123456",
        llm_base_url="http://llm.test",
        **overrides,
    )


def _pricing_file(tmp_path, *, input_rate=2.0, output_rate=8.0, cache_rate=1.0):
    path = tmp_path / "pricing.json"
    path.write_text(
        json.dumps({
            "version": "test-v1",
            "currency": "USD",
            "models": {
                "test-model": {
                    "input_per_mtok": input_rate,
                    "output_per_mtok": output_rate,
                    "cache_input_per_mtok": cache_rate,
                }
            },
        }),
        encoding="utf-8",
    )
    return str(path)


class _Resp:
    def __init__(self, status_code=200, payload=None, text="", headers=None):
        self.status_code = status_code
        self._payload = payload
        self.text = text
        self.headers = headers or {}

    def json(self):
        if self._payload is None:
            return {}
        return self._payload


class _FakeHttp:
    def __init__(self, actions):
        self.actions = list(actions)
        self.calls = 0

    def post(self, *_args, **_kwargs):
        self.calls += 1
        action = self.actions[min(self.calls - 1, len(self.actions) - 1)]
        if isinstance(action, Exception):
            raise action
        return action

    def close(self):
        pass


def _chat(content='{"ok": true}', usage=None):
    body = {"choices": [{"message": {"content": content}}]}
    if usage is not None:
        body["usage"] = usage
    return _Resp(200, body)


_ALL_STAGE_PAYLOAD = json.dumps(
    {
        "category": {"id": "project_application", "confidence": 0.9, "evidence": "x"},
        "industry": {"id": "industry_policy", "confidence": 0.8, "evidence": "x"},
        "tags": [{"id": "project_application", "confidence": 0.9, "evidence": "x"}],
        "fields": {
            "deadline": {
                "value": "2026-04-20",
                "raw_text": "2026年4月20日",
                "confidence": 0.9,
            }
        },
        "value_score": 80,
        "category_fit": 0.9,
        "suggested_category": "",
        "reason": "ok",
        "evidence": ["x"],
        "score": 80,
    },
    ensure_ascii=False,
)


def _article(aid: str) -> NewsArticle:
    body = "项目申报通知：申报截止时间为2026年4月20日，请按要求提交申报材料。"
    return NewsArticle(
        id=aid,
        source="s",
        url=f"https://example.com/{aid}",
        title="项目申报通知",
        published_at="2026-03-05 09:30:00",
        published_at_utc="2026-03-05 01:30:00",
        timezone="Asia/Shanghai",
        content=body,
        raw_content=None,
        content_length=len(body),
        updated_at=None,
    )


def _news_client_class(articles):
    class _FakeNewsClient:
        def __init__(self, _settings):
            pass

        def list_articles(self, limit, offset=0):
            return list(articles)[offset : offset + limit], "live"

        def hydrate_bodies(self, items, _mode):
            return list(items)

        def close(self):
            pass

    return _FakeNewsClient


def _rows(conn, table):
    return [dict(r) for r in conn.execute(f"SELECT * FROM {table} ORDER BY id").fetchall()]


def _seed_attempt(settings, **overrides):
    row = {
        "created_at": telemetry._now_str(),
        "trace_id": "",
        "job_id": "",
        "article_ref": "",
        "stage": "classify",
        "engine": "llm",
        "model_version": "test-model",
        "prompt_version": "p1",
        "attempt": 1,
        "duration_ms": 10,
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
    telemetry._insert_row(settings.db_path, "llm_attempts", row)


def _seed_stage(settings, **overrides):
    row = {
        "created_at": telemetry._now_str(),
        "trace_id": "",
        "job_id": "",
        "article_ref": "",
        "stage": "classify",
        "engine": "llm",
        "model_version": "test-model",
        "prompt_version": "p1",
        "duration_ms": 10,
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
    telemetry._insert_row(settings.db_path, "llm_stage_events", row)


@pytest.fixture(autouse=True)
def _reset_breakers():
    telemetry.reset_circuit_breakers()
    yield
    telemetry.reset_circuit_breakers()


def test_attempt_records_provider_usage_cost_and_logical_stage(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch, llm_pricing_file=_pricing_file(tmp_path))
    monkeypatch.setattr(llm_mod.time, "sleep", lambda _s: None)
    client = LLMClient(settings)
    fake = _FakeHttp([
        _chat(
            '{"ok": true}',
            {"prompt_tokens": 100, "completion_tokens": 50, "prompt_cache_hit_tokens": 20},
        )
    ])
    client._client = fake
    try:
        with telemetry.run_scope(trace_id="trace-1", job_id="job-1", article_ref=telemetry.pseudonym("a1")):
            with telemetry.stage_scope("classify", prompt_version="classify-test", settings=settings) as state:
                assert client.chat_json("PROMPT_SECRET_MARKER", "BODY_SECRET_MARKER", retries=0) == {"ok": True}
                state.finish("llm")
    finally:
        client.close()
    conn = db.connect(settings.db_path)
    try:
        attempts = _rows(conn, "llm_attempts")
        stages = _rows(conn, "llm_stage_events")
    finally:
        conn.close()
    assert len(attempts) == 1 and len(stages) == 1
    attempt = attempts[0]
    assert attempt["status"] == "success"
    assert attempt["attempt"] == 1
    assert attempt["stage"] == "classify"
    assert attempt["engine"] == "llm"
    assert attempt["model_version"] == "test-model"
    assert attempt["prompt_version"] == "classify-test"
    assert attempt["trace_id"] == "trace-1"
    assert attempt["job_id"] == "job-1"
    assert attempt["article_ref"] == telemetry.pseudonym("a1")
    assert attempt["article_ref"] != "a1"
    assert attempt["input_tokens"] == 100 and attempt["output_tokens"] == 50
    assert attempt["cache_hit"] == 1 and attempt["cache_tokens"] == 20
    assert attempt["estimated"] == 0 and attempt["usage_missing"] == 0
    assert attempt["http_status"] == 200
    assert attempt["input_chars"] == len("PROMPT_SECRET_MARKER") + len("BODY_SECRET_MARKER")
    assert attempt["cost"] == pytest.approx(0.00058)
    assert attempt["currency"] == "USD"
    assert attempt["pricing_version"] == "test-v1"
    assert attempt["cost_estimated"] == 0
    assert "PROMPT_SECRET_MARKER" not in json.dumps(attempt, ensure_ascii=False)
    assert "BODY_SECRET_MARKER" not in json.dumps(attempt, ensure_ascii=False)
    assert "sk-test" not in json.dumps(attempt, ensure_ascii=False)
    stage = stages[0]
    assert stage["stage"] == "classify" and stage["engine"] == "llm"
    assert stage["status"] == "success" and stage["attempts"] == 1
    assert stage["input_tokens"] == 100 and stage["output_tokens"] == 50
    assert stage["prompt_version"] == "classify-test"


def test_missing_usage_is_estimated_and_flagged(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch, llm_pricing_file=_pricing_file(tmp_path))
    client = LLMClient(settings)
    client._client = _FakeHttp([_chat('{"ok": true}')])
    try:
        with telemetry.stage_scope("classify", prompt_version="p1", settings=settings) as state:
            assert client.chat_json("s" * 10, "u" * 30, retries=0) == {"ok": True}
            state.finish("llm")
    finally:
        client.close()
    conn = db.connect(settings.db_path)
    try:
        attempt = _rows(conn, "llm_attempts")[0]
    finally:
        conn.close()
    assert attempt["estimated"] == 1 and attempt["usage_missing"] == 1
    assert attempt["input_tokens"] == telemetry.estimate_tokens(40)
    assert attempt["output_tokens"] == telemetry.estimate_tokens(len('{"ok": true}'))
    assert attempt["cost"] is not None and attempt["cost_estimated"] == 1


def test_missing_pricing_leaves_cost_null_and_report_marks_missing(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch, llm_pricing_file=str(tmp_path / "missing.json"))
    client = LLMClient(settings)
    client._client = _FakeHttp([_chat(usage={"prompt_tokens": 10, "completion_tokens": 5})])
    try:
        with telemetry.run_scope(trace_id="t", article_ref=telemetry.pseudonym("a")):
            with telemetry.stage_scope("classify", settings=settings) as state:
                client.chat_json("s", "u", retries=0)
                state.finish("llm")
    finally:
        client.close()
    conn = db.connect(settings.db_path)
    try:
        attempt = _rows(conn, "llm_attempts")[0]
        report = telemetry.build_cost_report(conn, settings, days=7)
        stats = telemetry.collect_llm_stats(conn, settings)
    finally:
        conn.close()
    assert attempt["cost"] is None and attempt["pricing_version"] == ""
    assert report["totals"]["missing_cost_attempts"] == 1
    assert report["totals"]["cost"] is None
    assert report["totals"]["cost_complete"] is False
    assert stats["cost"]["missing_cost_attempts"] == 1
    assert stats["cost"]["cost_complete"] is False
    assert any("缺少价格配置" in note for note in report["notes"])


def test_usage_null_prompt_tokens_falls_back_to_input_tokens(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch, llm_pricing_file=_pricing_file(tmp_path))
    client = LLMClient(settings)
    client._client = _FakeHttp(
        [
            _chat(
                '{"ok": true}',
                {
                    "prompt_tokens": None,
                    "input_tokens": 11,
                    "completion_tokens": None,
                    "output_tokens": 7,
                },
            )
        ]
    )
    try:
        with telemetry.stage_scope("classify", settings=settings) as state:
            assert client.chat_json("s", "u", retries=0) == {"ok": True}
            state.finish("llm")
    finally:
        client.close()
    conn = db.connect(settings.db_path)
    try:
        attempt = _rows(conn, "llm_attempts")[0]
    finally:
        conn.close()
    assert attempt["input_tokens"] == 11 and attempt["output_tokens"] == 7
    assert attempt["estimated"] == 0 and attempt["usage_missing"] == 0


def test_429_5xx_retry_statuses_and_logical_vs_physical_counts(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch, llm_pricing_file=_pricing_file(tmp_path))
    monkeypatch.setattr(llm_mod.time, "sleep", lambda _s: None)
    client = LLMClient(settings)
    client._client = _FakeHttp([
        _Resp(429, text="rate limited"),
        _Resp(500, text="server error"),
        _chat('{"ok": true}', {"prompt_tokens": 7, "completion_tokens": 3}),
    ])
    try:
        with telemetry.run_scope(trace_id="trace-retry", article_ref=telemetry.pseudonym("a")):
            with telemetry.stage_scope("classify", prompt_version="p1", settings=settings) as state:
                assert client.chat_json("s", "u", retries=2) == {"ok": True}
                state.finish("llm")
    finally:
        client.close()
    conn = db.connect(settings.db_path)
    try:
        attempts = _rows(conn, "llm_attempts")
        stages = _rows(conn, "llm_stage_events")
    finally:
        conn.close()
    assert [a["status"] for a in attempts] == ["429", "5xx", "success"]
    assert [a["attempt"] for a in attempts] == [1, 2, 3]
    assert [a["http_status"] for a in attempts] == [429, 500, 200]
    assert attempts[0]["cost"] is not None and attempts[0]["estimated"] == 1
    assert len(stages) == 1 and stages[0]["attempts"] == 3
    # stage 事件汇总该逻辑阶段内全部物理 attempt 的 token（含失败 attempt 的估算值）。
    assert stages[0]["input_tokens"] == 9 and stages[0]["output_tokens"] == 3
    stats = None
    conn = db.connect(settings.db_path)
    try:
        stats = telemetry.collect_llm_stats(conn, settings)
    finally:
        conn.close()
    assert stats is not None
    assert stats["attempts"]["total"] == 3 and stats["stages"]["total"] == 1
    assert stats["attempts"]["by_status"] == {"429": 1, "5xx": 1, "success": 1}


def test_timeout_marks_attempt_and_degraded_stage_fallback(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch, llm_pricing_file=_pricing_file(tmp_path))
    monkeypatch.setattr(llm_mod.time, "sleep", lambda _s: None)
    client = LLMClient(settings)
    client._client = _FakeHttp([httpx.TimeoutException("timed out")])
    try:
        with telemetry.run_scope(trace_id="t", article_ref=telemetry.pseudonym("a")):
            with telemetry.stage_scope("relevance", prompt_version="p1", settings=settings) as state:
                with pytest.raises(LLMError) as exc_info:
                    client.chat_json("s", "u", retries=1)
                assert exc_info.value.status == "timeout"
                state.finish("rules")
    finally:
        client.close()
    conn = db.connect(settings.db_path)
    try:
        attempts = _rows(conn, "llm_attempts")
        stage = _rows(conn, "llm_stage_events")[0]
    finally:
        conn.close()
    assert [a["status"] for a in attempts] == ["timeout", "timeout"]
    assert all(a["http_status"] is None for a in attempts)
    assert stage["engine"] == "rules" and stage["status"] == "local_inference"
    assert stage["fallback_reason"] == "timeout"
    assert stage["attempts"] == 2


def test_parse_failure_retries_and_is_counted(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch, llm_pricing_file=_pricing_file(tmp_path))
    monkeypatch.setattr(llm_mod.time, "sleep", lambda _s: None)
    client = LLMClient(settings)
    client._client = _FakeHttp([_chat("not json at all"), _chat('{"ok": true}')])
    try:
        with telemetry.stage_scope("classify", prompt_version="p1", settings=settings) as state:
            assert client.chat_json("s", "u", retries=1) == {"ok": True}
            state.finish("llm")
    finally:
        client.close()
    conn = db.connect(settings.db_path)
    try:
        attempts = _rows(conn, "llm_attempts")
        stage = _rows(conn, "llm_stage_events")[0]
    finally:
        conn.close()
    assert [a["status"] for a in attempts] == ["parse_failed", "success"]
    assert attempts[0]["estimated"] == 1 and attempts[0]["usage_missing"] == 1
    assert stage["status"] == "success" and stage["attempts"] == 2


def test_401_not_retried_and_error_logs_redacted(tmp_path, monkeypatch, caplog):
    settings = _settings(tmp_path, monkeypatch, llm_pricing_file=_pricing_file(tmp_path))
    caplog.set_level(logging.DEBUG)
    secret = settings.llm_api_key
    body_marker = "BODY_UNIQUE_SECRET_98765"
    prompt_marker = "PROMPT_UNIQUE_SECRET_54321"
    client = LLMClient(settings)
    fake = _FakeHttp([_Resp(401, text=f"{secret} {body_marker} {prompt_marker}")])
    client._client = fake
    try:
        with telemetry.stage_scope("classify", settings=settings):
            with pytest.raises(LLMError) as exc_info:
                client.chat_json(prompt_marker, body_marker, retries=2)
    finally:
        client.close()
    assert fake.calls == 1
    message = str(exc_info.value)
    assert "401" in message
    for marker in (secret, body_marker, prompt_marker):
        assert marker not in message
        assert marker not in caplog.text
    conn = db.connect(settings.db_path)
    try:
        attempts = _rows(conn, "llm_attempts")
    finally:
        conn.close()
    # stage_scope 捕获了被包装的异常并记录 error；attempt 仍只有一次 client_error。
    assert [a["status"] for a in attempts] == ["client_error"]
    assert attempts[0]["http_status"] == 401


def test_kill_switch_makes_zero_provider_calls_and_pipeline_is_honest(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch, llm_kill_switch=True)
    client = LLMClient(settings)
    fake = _FakeHttp([_chat()])
    client._client = fake
    try:
        assert client.available is False
        with pytest.raises(LLMError) as exc_info:
            client.chat_json("s", "u")
        assert exc_info.value.status == "kill_switch"
        assert fake.calls == 0
    finally:
        client.close()
    # live 模式端到端：kill switch 自身（不依赖 demo 禁用）也必须零 provider 调用并显式降级。
    guard = _FakeHttp([_chat()])
    guard_client = LLMClient(settings)
    guard_client._client = guard
    monkeypatch.setattr(pipeline_mod, "LLMClient", lambda _s: guard_client)
    monkeypatch.setattr(pipeline_mod, "NewsClient", _news_client_class([_article("kill1")]))
    try:
        result = analyze_batch(settings, limit=1, concurrency=1)
    finally:
        guard_client.close()
    assert guard.calls == 0
    assert result["analyzed"] == 1 and result["errors"] == 0
    assert result["llm_enabled"] is False
    conn = db.connect(settings.db_path)
    try:
        stages = _rows(conn, "llm_stage_events")
        attempts = _rows(conn, "llm_attempts")
    finally:
        conn.close()
    assert attempts == []
    assert stages, "pipeline 应记录降级逻辑阶段"
    assert all(row["engine"] != "llm" for row in stages)
    assert any(row["status"] == "kill_switch" for row in stages)
    assert any(row["fallback_reason"] == "kill_switch" for row in stages)


def test_telemetry_write_failure_never_breaks_business(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch, llm_pricing_file=_pricing_file(tmp_path))
    before = telemetry.write_failures()
    def boom(*_args, **_kwargs):
        raise sqlite3.OperationalError("database is locked")
    monkeypatch.setattr(telemetry, "_insert_row", boom)
    client = LLMClient(settings)
    client._client = _FakeHttp([_chat(usage={"prompt_tokens": 1, "completion_tokens": 1})])
    try:
        with telemetry.stage_scope("classify", settings=settings) as state:
            assert client.chat_json("s", "u", retries=0) == {"ok": True}
            state.finish("llm")
    finally:
        client.close()
    assert telemetry.write_failures() >= before + 2


def test_budget_soft_allows_and_hard_blocks_without_http(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch, llm_pricing_file=_pricing_file(tmp_path))
    _seed_attempt(settings, cost=0.5)
    soft_settings = replace(settings, llm_budget_global_soft=0.1)
    ev = telemetry.evaluate_budget(soft_settings)
    assert ev["state"] == "soft" and ev["soft_exceeded"] and not ev["hard_exceeded"]
    client = LLMClient(soft_settings)
    fake = _FakeHttp([_chat()])
    client._client = fake
    try:
        with telemetry.stage_scope("classify", settings=soft_settings) as state:
            assert client.chat_json("s", "u", retries=0) == {"ok": True}
            state.finish("llm")
    finally:
        client.close()
    assert fake.calls == 1
    hard_settings = replace(settings, llm_budget_global_hard=0.1)
    client2 = LLMClient(hard_settings)
    fake2 = _FakeHttp([_chat()])
    client2._client = fake2
    try:
        with telemetry.stage_scope("classify", settings=hard_settings) as state:
            with pytest.raises(LLMBudgetExceeded):
                client2.chat_json("s", "u", retries=0)
            state.finish("rules")
    finally:
        client2.close()
    assert fake2.calls == 0
    conn = db.connect(hard_settings.db_path)
    try:
        attempts = _rows(conn, "llm_attempts")
        stages = _rows(conn, "llm_stage_events")
    finally:
        conn.close()
    # 1 条种子 attempt + soft limit 下放行的 1 条；hard 拒绝的请求不得再新增 attempt。
    assert len(attempts) == 2, "被拒绝的预算请求不得产生物理 attempt"
    blocked = [row for row in stages if row["status"] == "budget_rejected"]
    assert len(blocked) == 1
    assert blocked[0]["engine"] == "rules"
    assert blocked[0]["status"] == "budget_rejected"
    assert blocked[0]["fallback_reason"] == "budget_hard_limit"


def test_job_budget_scope_isolated_from_other_jobs(tmp_path, monkeypatch):
    settings = _settings(
        tmp_path,
        monkeypatch,
        llm_pricing_file=_pricing_file(tmp_path),
        llm_budget_job_hard=0.1,
    )
    _seed_attempt(settings, job_id="job-heavy", cost=0.5)
    with telemetry.run_scope(job_id="job-heavy"):
        assert telemetry.evaluate_budget(settings)["hard_exceeded"] is True
    with telemetry.run_scope(job_id="job-light"):
        assert telemetry.evaluate_budget(settings)["hard_exceeded"] is False


def test_hard_budget_job_stays_queued_not_failed(tmp_path, monkeypatch):
    settings = _settings(
        tmp_path,
        monkeypatch,
        llm_pricing_file=_pricing_file(tmp_path),
        llm_budget_global_hard=0.1,
    )
    _seed_attempt(settings, cost=0.5)
    manager = jobs_mod.JobManager(settings)
    try:
        job = manager.submit(limit=1, force=False)
        deadline = time.time() + 10
        current = None
        while time.time() < deadline:
            conn = db.connect(settings.db_path)
            try:
                current = db.get_analysis_job(conn, job["id"])
                attempts = _rows(conn, "llm_attempts")
            finally:
                conn.close()
            if current and current["status"] == "queued" and current.get("error"):
                break
            time.sleep(0.05)
        assert current is not None
        assert current["status"] == "queued", current
        assert current["finished_at"] is None
        assert "预算" in (current.get("error") or "")
        assert len(attempts) == 1, "hard limit 时不得产生新的物理 LLM attempt"
        conn = db.connect(settings.db_path)
        try:
            # 进程重启/启动回收不能把预算暂停的 queued 作业误标 failed。
            assert db.mark_stale_jobs_failed(conn, data_dir=settings.data_dir) == 0
            assert db.get_analysis_job(conn, job["id"])["status"] == "queued"
        finally:
            conn.close()
    finally:
        manager.shutdown()


def test_circuit_breaker_opens_and_blocks_new_requests(tmp_path, monkeypatch):
    settings = _settings(
        tmp_path,
        monkeypatch,
        llm_circuit_breaker_enabled=True,
        llm_circuit_min_requests=2,
        llm_circuit_error_rate=0.5,
        llm_circuit_window_seconds=60.0,
        llm_circuit_cooldown_seconds=60.0,
    )
    monkeypatch.setattr(llm_mod.time, "sleep", lambda _s: None)
    client = LLMClient(settings)
    client._client = _FakeHttp([_Resp(500, text="boom")])
    try:
        with pytest.raises(LLMError):
            client.chat_json("s", "u", retries=1)
    finally:
        client.close()
    status = telemetry.provider_status(settings)
    assert status["state"] == "open"
    assert status["window_failures"] == 2
    client2 = LLMClient(settings)
    fake2 = _FakeHttp([_chat()])
    client2._client = fake2
    try:
        with telemetry.stage_scope("classify", settings=settings) as state:
            with pytest.raises(LLMCircuitOpen):
                client2.chat_json("s", "u", retries=0)
            state.finish("rules")
    finally:
        client2.close()
    assert fake2.calls == 0
    conn = db.connect(settings.db_path)
    try:
        attempts = _rows(conn, "llm_attempts")
        stages = _rows(conn, "llm_stage_events")
    finally:
        conn.close()
    assert [a["status"] for a in attempts] == ["5xx", "5xx"]
    blocked = [row for row in stages if row["status"] == "circuit_open"]
    assert len(blocked) == 1 and blocked[0]["fallback_reason"] == "circuit_open"
    # 冷却结束后允许新的探针请求。
    now = time.monotonic() + 61.0
    allowed, _ = telemetry.circuit_allow(settings, now=now)
    assert allowed is True


def test_settings_invalid_values_fall_back_safely(tmp_path, monkeypatch):
    _clear_proxy(monkeypatch)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("LLM_API_KEY", "sk-test-key-123456")
    monkeypatch.setenv("LLM_KILL_SWITCH", "maybe")
    monkeypatch.setenv("LLM_BUDGET_GLOBAL_HARD", "-9")
    monkeypatch.setenv("LLM_BUDGET_DAILY_SOFT", "not-a-number")
    monkeypatch.setenv("LLM_CIRCUIT_ERROR_RATE", "abc")
    monkeypatch.setenv("LLM_CIRCUIT_MIN_REQUESTS", "oops")
    monkeypatch.setenv("LLM_PRICE_INPUT_PER_MTOK", "-1")
    monkeypatch.setenv("LLM_CIRCUIT_WINDOW_SECONDS", "nan")
    settings = load_settings()
    assert settings.llm_kill_switch is False
    assert settings.llm_enabled is True
    assert settings.llm_budget_global_hard == 0.0
    assert settings.llm_budget_daily_soft == 0.0
    assert settings.llm_circuit_error_rate == 0.6
    assert settings.llm_circuit_min_requests == 5
    assert settings.llm_price_input_per_mtok == 0.0
    assert settings.llm_circuit_window_seconds == 60.0
    monkeypatch.setenv("LLM_KILL_SWITCH", "1")
    killed = load_settings()
    assert killed.llm_kill_switch is True and killed.llm_enabled is False


def test_invalid_pricing_file_is_not_billed(tmp_path, monkeypatch):
    bad_pricing = tmp_path / "bad_pricing.json"
    bad_pricing.write_text(
        json.dumps(
            {
                "currency": "USD",
                "models": {"test-model": {"input_per_mtok": 2.0, "output_per_mtok": 8.0}},
            }
        ),
        encoding="utf-8",
    )
    settings = _settings(tmp_path, monkeypatch, llm_pricing_file=str(bad_pricing))
    assert telemetry.load_pricing(settings)["valid"] is False
    client = LLMClient(settings)
    client._client = _FakeHttp(
        [_chat('{"ok": true}', {"prompt_tokens": 100, "completion_tokens": 50})]
    )
    try:
        with telemetry.run_scope(trace_id="t", article_ref=telemetry.pseudonym("a")):
            with telemetry.stage_scope("classify", settings=settings) as state:
                assert client.chat_json("s", "u", retries=0) == {"ok": True}
                state.finish("llm")
    finally:
        client.close()
    conn = db.connect(settings.db_path)
    try:
        attempt = _rows(conn, "llm_attempts")[0]
        stats = telemetry.collect_llm_stats(conn, settings)
        report = telemetry.build_cost_report(conn, settings, days=7)
    finally:
        conn.close()
    assert attempt["cost"] is None
    assert attempt["pricing_version"] == ""
    assert attempt["currency"] == ""
    assert attempt["cost_estimated"] == 0
    assert stats["cost"]["total"] == 0.0
    assert stats["cost"]["missing_cost_attempts"] == 1
    assert stats["cost"]["cost_complete"] is False
    assert report["totals"]["cost"] is None
    assert report["totals"]["missing_cost_attempts"] == 1
    assert report["totals"]["cost_complete"] is False
    assert any("缺少价格配置" in note for note in report["notes"])


def test_hard_cost_budget_fails_closed_when_pricing_missing(tmp_path, monkeypatch):
    # 覆盖默认空价格表（models: {}）与价格文件缺失两种配置。
    for pricing in ("", str(tmp_path / "missing.json")):
        case_dir = tmp_path / ("default" if not pricing else "missing")
        case_dir.mkdir()
        settings = _settings(
            case_dir,
            monkeypatch,
            llm_pricing_file=pricing,
            llm_budget_global_hard=0.000001,
        )
        evaluation = telemetry.evaluate_budget(settings)
        assert evaluation["hard_exceeded"] is True
        assert evaluation["reason"] == "budget_pricing_missing"
        assert evaluation["pricing_ready"] is False
        client = LLMClient(settings)
        fake = _FakeHttp([_chat()])
        client._client = fake
        try:
            with telemetry.run_scope(trace_id="t", article_ref=telemetry.pseudonym("a")):
                with telemetry.stage_scope("classify", settings=settings) as state:
                    with pytest.raises(LLMBudgetExceeded) as exc_info:
                        client.chat_json("s", "u", retries=0)
                    assert exc_info.value.reason == "budget_pricing_missing"
                    assert "budget_pricing_missing" in str(exc_info.value)
                    state.finish("rules")
        finally:
            client.close()
        assert fake.calls == 0
        conn = db.connect(settings.db_path)
        try:
            assert _rows(conn, "llm_attempts") == []
            stages = _rows(conn, "llm_stage_events")
        finally:
            conn.close()
        blocked = [row for row in stages if row["status"] == "budget_rejected"]
        assert len(blocked) == 1
        assert blocked[0]["fallback_reason"] == "budget_pricing_missing"


def test_unpriced_attempt_blocks_hard_cost_budget(tmp_path, monkeypatch):
    settings = _settings(
        tmp_path,
        monkeypatch,
        llm_pricing_file=_pricing_file(tmp_path),
        llm_budget_global_hard=0.5,
    )
    _seed_attempt(settings, cost=None, currency="", estimated=1, usage_missing=1)
    evaluation = telemetry.evaluate_budget(settings)
    assert evaluation["hard_exceeded"] is True
    assert evaluation["reason"] == "budget_unpriced_attempts"
    client = LLMClient(settings)
    fake = _FakeHttp([_chat()])
    client._client = fake
    try:
        with telemetry.stage_scope("classify", settings=settings) as state:
            with pytest.raises(LLMBudgetExceeded) as exc_info:
                client.chat_json("s", "u", retries=0)
            assert exc_info.value.reason == "budget_unpriced_attempts"
            state.finish("rules")
    finally:
        client.close()
    assert fake.calls == 0


def test_attempt_cap_blocks_without_pricing(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch, llm_budget_global_max_attempts=1)
    initial = telemetry.evaluate_budget(settings)
    assert initial["hard_exceeded"] is False and initial["pricing_ready"] is False
    client = LLMClient(settings)
    fake = _FakeHttp([_chat(), _chat()])
    client._client = fake
    try:
        with telemetry.stage_scope("classify", settings=settings) as state:
            assert client.chat_json("s", "u", retries=0) == {"ok": True}
            state.finish("llm")
        blocked = telemetry.evaluate_budget(settings)
        assert blocked["hard_exceeded"] is True
        assert blocked["reason"] == "budget_attempts_limit"
        with telemetry.stage_scope("classify", settings=settings) as state:
            with pytest.raises(LLMBudgetExceeded) as exc_info:
                client.chat_json("s", "u", retries=0)
            assert exc_info.value.reason == "budget_attempts_limit"
            state.finish("rules")
    finally:
        client.close()
    assert fake.calls == 1
    conn = db.connect(settings.db_path)
    try:
        attempts = _rows(conn, "llm_attempts")
    finally:
        conn.close()
    assert len(attempts) == 1 and attempts[0]["cost"] is None


def test_budget_currency_mismatch_fails_closed(tmp_path, monkeypatch):
    settings = _settings(
        tmp_path,
        monkeypatch,
        llm_pricing_file=_pricing_file(tmp_path),
        llm_budget_global_hard=1.0,
    )
    _seed_attempt(settings, cost=0.25, currency="EUR")
    evaluation = telemetry.evaluate_budget(settings)
    assert evaluation["hard_exceeded"] is True
    assert evaluation["reason"] == "budget_currency_mismatch"
    client = LLMClient(settings)
    fake = _FakeHttp([_chat()])
    client._client = fake
    try:
        with telemetry.stage_scope("classify", settings=settings) as state:
            with pytest.raises(LLMBudgetExceeded):
                client.chat_json("s", "u", retries=0)
            state.finish("rules")
    finally:
        client.close()
    assert fake.calls == 0


def test_circuit_half_open_allows_only_one_probe(tmp_path, monkeypatch):
    settings = _settings(
        tmp_path,
        monkeypatch,
        llm_circuit_breaker_enabled=True,
        llm_circuit_min_requests=2,
        llm_circuit_error_rate=0.5,
        llm_circuit_window_seconds=60.0,
        llm_circuit_cooldown_seconds=10.0,
    )
    telemetry.circuit_record(settings, status="5xx", now=0.0)
    telemetry.circuit_record(settings, status="5xx", now=0.0)
    allowed, info = telemetry.circuit_allow(settings, now=11.0)
    assert allowed is True and info["state"] == "half_open"
    second, info2 = telemetry.circuit_allow(settings, now=11.0)
    assert second is False and info2["state"] == "half_open"
    assert telemetry.provider_status(settings, now=11.0)["state"] == "half_open"
    telemetry.circuit_record(settings, status="success", now=11.0)
    closed, info3 = telemetry.circuit_allow(settings, now=12.0)
    assert closed is True and info3["state"] == "closed"


def test_mid_batch_hard_budget_pauses_job_and_keeps_completed_article(tmp_path, monkeypatch):
    settings = _settings(
        tmp_path,
        monkeypatch,
        llm_pricing_file=_pricing_file(tmp_path, input_rate=1000, output_rate=1000),
        llm_budget_global_hard=1.35,
    )
    client = LLMClient(settings)
    fake = _FakeHttp(
        [
            _chat(_ALL_STAGE_PAYLOAD, {"prompt_tokens": 100, "completion_tokens": 100})
            for _ in range(10)
        ]
    )
    client._client = fake
    monkeypatch.setattr(pipeline_mod, "LLMClient", lambda _s: client)
    monkeypatch.setattr(
        pipeline_mod,
        "NewsClient",
        _news_client_class([_article("mid1"), _article("mid2")]),
    )
    manager = jobs_mod.JobManager(settings)
    try:
        job = manager.submit(limit=2, force=False, concurrency=1)
        deadline = time.time() + 15
        current = None
        while time.time() < deadline:
            conn = db.connect(settings.db_path)
            try:
                current = db.get_analysis_job(conn, job["id"])
            finally:
                conn.close()
            if current and current["status"] == "queued" and current.get("error"):
                break
            time.sleep(0.05)
        assert current is not None
        assert current["status"] == "queued", current
        assert current["finished_at"] is None
        assert (current.get("error") or "").startswith("LLMBudgetExceeded")
        assert "budget_hard_limit" in (current.get("error") or "")
        conn = db.connect(settings.db_path)
        try:
            analyzed = [
                r["article_id"]
                for r in conn.execute("SELECT article_id FROM analyzed_articles ORDER BY article_id")
            ]
            run = dict(conn.execute("SELECT * FROM runs ORDER BY id DESC LIMIT 1").fetchone())
            attempts = _rows(conn, "llm_attempts")
            stages = _rows(conn, "llm_stage_events")
            assert db.mark_stale_jobs_failed(conn, data_dir=settings.data_dir) == 0
            assert db.get_analysis_job(conn, job["id"])["status"] == "queued"
        finally:
            conn.close()
    finally:
        manager.shutdown()
        client.close()
    assert analyzed == ["mid1"], "只应提交中途暂停前已完成的文章"
    assert fake.calls == 7, "暂停后不得再发新的 provider 请求"
    assert len(attempts) == 7
    assert run["analyzed"] == 1 and run["errors"] >= 1
    assert "LLMBudgetExceeded" in (run["detail"] or "")
    assert "budget_hard_limit" in (run["detail"] or "")
    mid2_ref = telemetry.pseudonym("mid2")
    blocked = [
        row
        for row in stages
        if row["article_ref"] == mid2_ref and row["status"] == "budget_rejected"
    ]
    assert blocked and blocked[-1]["fallback_reason"] == "budget_hard_limit"


def test_stats_empty_window_cost_complete_is_false(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch)
    conn = db.connect(settings.db_path)
    try:
        stats = telemetry.collect_llm_stats(conn, settings)
        report = telemetry.build_cost_report(conn, settings, days=7)
    finally:
        conn.close()
    assert stats["attempts"]["total"] == 0
    assert stats["cost"]["cost_complete"] is False
    assert report["totals"]["attempts"] == 0
    assert report["totals"]["cost_complete"] is False
