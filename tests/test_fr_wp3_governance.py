"""WP3 T4a/T4b: strict Retry-After and per-stage LLM kill switches."""

from __future__ import annotations

import json
import os
from dataclasses import replace
from pathlib import Path

import pytest

from app import db, telemetry
from app.llm import LLMClient, LLMError
from app.news_client import NewsArticle
from app.settings import load_settings


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for name in list(os.environ):
        if name.lower() in ("http_proxy", "https_proxy", "all_proxy", "no_proxy"):
            monkeypatch.delenv(name, raising=False)
    for stage in ("CLASSIFY", "RELEVANCE", "TAGS", "EXTRACT", "VALUE"):
        monkeypatch.delenv(f"LLM_KILL_SWITCH_{stage}", raising=False)
    telemetry.reset_circuit_breakers()
    yield
    telemetry.reset_circuit_breakers()


def _settings(tmp_path: Path, **overrides):
    base = dict(
        data_dir=tmp_path,
        news_source_mode="live",
        llm_api_key="sk-test-fake-key",
        llm_model="test-model",
        llm_base_url="https://api.example.test/v1",
        api_key="",
        require_auth=False,
        admin_password="",
        stage_queue_mode="off",
        embedding_dim=4,
        llm_circuit_breaker_enabled=False,
        llm_retry_after_max_seconds=30.0,
        llm_pricing_file="",
        llm_price_input_per_mtok=0.0,
        llm_price_output_per_mtok=0.0,
        stage_cache_enabled=True,
    )
    base.update(overrides)
    return replace(load_settings(), **base)


class _Resp:
    def __init__(self, status_code: int, *, headers=None, body=None):
        self.status_code = status_code
        self.headers = headers or {}
        self._body = body or {}
        self.text = ""

    def json(self):
        return self._body


class _SeqHttp:
    def __init__(self, responses):
        self._responses = list(responses)
        self.calls = 0

    def post(self, *args, **kwargs):
        self.calls += 1
        if self._responses:
            return self._responses.pop(0)
        return _Resp(500, body={})

    def close(self):
        pass


class _OkHttp:
    def __init__(self, payload: dict):
        self.payload = payload
        self.calls = 0

    def post(self, *args, **kwargs):
        self.calls += 1
        body = {
            "choices": [{"message": {"content": json.dumps(self.payload)}}],
            "usage": {"prompt_tokens": 12, "completion_tokens": 4},
        }
        return _Resp(200, body=body)

    def close(self):
        pass


UNIVERSAL = {
    "category": {"id": "project_application", "confidence": 0.9, "evidence": "申报"},
    "industry": {"id": "next_gen_it", "confidence": 0.8, "evidence": "人工智能"},
    "score": 80,
    "reason": "与政策相关",
    "tags": [{"id": "project_application", "confidence": 0.9, "evidence": "申报"}],
    "fields": {
        "deadline": {
            "value": "2026-12-31",
            "raw_text": "截止2026年12月31日",
            "confidence": 0.9,
        },
        "program_name": {"value": "测试项目", "raw_text": "测试项目", "confidence": 0.8},
    },
    "value_score": 85,
    "category_fit": 90,
    "suggested_category": "project_application",
    "evidence": "申报",
}


def test_retry_after_is_strict_lower_bound_and_exhausts(tmp_path, monkeypatch):
    import app.llm as llm_mod

    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    sleeps: list[float] = []
    monkeypatch.setattr(llm_mod.time, "sleep", lambda s: sleeps.append(float(s)))
    client = LLMClient(settings)
    http = _SeqHttp([_Resp(429, headers={"retry-after": "5"}) for _ in range(3)])
    client._client = http
    try:
        with pytest.raises(LLMError) as exc:
            client.chat_json("s", "u", retries=2)
    finally:
        client.close()
    assert http.calls == 3
    assert exc.value.status == "429" and exc.value.retry_after == 5.0
    assert len(sleeps) == 2 and all(d >= 5.0 for d in sleeps), sleeps
    conn = db.connect(settings.db_path)
    try:
        rows = [dict(r) for r in conn.execute("SELECT * FROM llm_attempts ORDER BY id")]
    finally:
        conn.close()
    assert len(rows) == 3 and all(r["status"] == "429" for r in rows)
    assert all(r["provider"] == "api.example.test" for r in rows)
    assert all(r["operation"] == "chat_json" for r in rows)


def test_retry_after_over_max_does_not_retry_early(tmp_path, monkeypatch):
    import app.llm as llm_mod

    settings = _settings(tmp_path, llm_retry_after_max_seconds=2.0)
    db.init_db(settings.db_path)
    sleeps: list[float] = []
    monkeypatch.setattr(llm_mod.time, "sleep", lambda s: sleeps.append(float(s)))
    client = LLMClient(settings)
    http = _SeqHttp([_Resp(429, headers={"retry-after": "10"})])
    client._client = http
    try:
        with pytest.raises(LLMError) as exc:
            client.chat_json("s", "u", retries=2)
    finally:
        client.close()
    assert http.calls == 1
    assert sleeps == []
    assert exc.value.status == "429"
    assert exc.value.retry_after == 10.0
    assert exc.value.reason == "retry_after_exceeds_max"
    conn = db.connect(settings.db_path)
    try:
        rows = [dict(r) for r in conn.execute("SELECT * FROM llm_attempts ORDER BY id")]
    finally:
        conn.close()
    assert len(rows) == 1 and rows[0]["status"] == "429" and rows[0]["http_status"] == 429


def test_no_retry_after_uses_exponential_backoff_with_jitter(tmp_path, monkeypatch):
    import app.llm as llm_mod

    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    sleeps: list[float] = []
    monkeypatch.setattr(llm_mod.time, "sleep", lambda s: sleeps.append(float(s)))
    monkeypatch.setattr(llm_mod.random, "random", lambda: 0.5)
    client = LLMClient(settings)
    http = _SeqHttp([_Resp(429) for _ in range(3)])
    client._client = http
    try:
        with pytest.raises(LLMError):
            client.chat_json("s", "u", retries=2)
    finally:
        client.close()
    assert http.calls == 3
    assert sleeps == [0.5, 1.0], sleeps


def test_non_retryable_4xx_is_not_retried(tmp_path, monkeypatch):
    import app.llm as llm_mod

    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    sleeps: list[float] = []
    monkeypatch.setattr(llm_mod.time, "sleep", lambda s: sleeps.append(float(s)))
    client = LLMClient(settings)
    http = _SeqHttp([_Resp(400, body={})])
    client._client = http
    try:
        with pytest.raises(LLMError) as exc:
            client.chat_json("s", "u", retries=2)
    finally:
        client.close()
    assert http.calls == 1 and sleeps == []
    assert exc.value.status == "client_error" and exc.value.http_status == 400


@pytest.mark.parametrize("stage", ["classify", "relevance", "tags", "extract", "value"])
def test_per_stage_kill_switch_blocks_only_that_stage(tmp_path, stage):
    settings = _settings(tmp_path, **{f"llm_kill_switch_{stage}": True})
    db.init_db(settings.db_path)
    http = _OkHttp({"ok": True})
    client = LLMClient(settings)
    client._client = http
    try:
        with telemetry.stage_scope(stage, settings=settings):
            with pytest.raises(LLMError) as exc:
                client.chat_json("s", "u", retries=1)
        assert exc.value.status == "kill_switch"
        assert exc.value.reason == f"kill_switch:{stage}"
        assert http.calls == 0
        other = "tags" if stage != "tags" else "classify"
        with telemetry.stage_scope(other, settings=settings):
            assert client.chat_json("s", "u", retries=0) == {"ok": True}
        assert http.calls == 1
    finally:
        client.close()


def test_global_kill_switch_still_blocks_every_stage(tmp_path):
    settings = _settings(tmp_path, llm_kill_switch=True)
    db.init_db(settings.db_path)
    http = _OkHttp({"ok": True})
    client = LLMClient(settings)
    client._client = http
    try:
        with telemetry.stage_scope("tags", settings=settings):
            with pytest.raises(LLMError) as exc:
                client.chat_json("s", "u", retries=0)
        assert exc.value.status == "kill_switch" and exc.value.reason == "kill_switch"
        assert http.calls == 0
    finally:
        client.close()


class _ArticleClient:
    articles = [
        NewsArticle(
            id="a" * 32,
            source="src",
            url="https://example.com/a",
            title="关于测试项目申报的通知",
            published_at="2026-12-30 10:00:00",
            published_at_utc="2026-12-30 02:00:00",
            timezone="Asia/Shanghai",
            content="某项目申报通知：测试项目，截止2026年12月31日。人工智能方向。",
            raw_content="某项目申报通知：测试项目，截止2026年12月31日。人工智能方向。",
            content_length=36,
            updated_at="2026-12-30 10:00:05",
            body_html="<p>某项目申报通知</p>",
        )
    ]

    def __init__(self, settings):
        self.settings = settings

    def list_articles(self, limit, offset=0):
        return list(self.articles[:limit]), "live"

    def hydrate_bodies(self, articles, mode):
        return list(articles)

    def close(self):
        pass


@pytest.mark.parametrize("stage", ["classify", "relevance", "tags", "extract", "value"])
def test_pipeline_per_stage_kill_switch_zero_provider_calls_and_result_kept(tmp_path, monkeypatch, stage):
    import app.pipeline as pipeline

    settings = _settings(tmp_path, **{f"llm_kill_switch_{stage}": True})
    db.init_db(settings.db_path)
    http = _OkHttp(UNIVERSAL)
    client = LLMClient(settings)
    client._client = http
    monkeypatch.setattr(pipeline, "LLMClient", lambda _s: client)
    monkeypatch.setattr(pipeline, "NewsClient", _ArticleClient)
    result = pipeline.analyze_batch(settings, limit=1, concurrency=1)
    assert result["analyzed"] == 1 and result["errors"] == 0
    assert http.calls == 4
    conn = db.connect(settings.db_path)
    try:
        attempted = {
            r["stage"] for r in conn.execute("SELECT DISTINCT stage FROM llm_attempts")
        }
        events = [dict(r) for r in conn.execute(
            "SELECT stage, status, fallback_reason, engine FROM llm_stage_events WHERE stage=?",
            (stage,),
        )]
        row = dict(conn.execute("SELECT * FROM analyzed_articles WHERE article_id=?", ("a" * 32,)).fetchone())
    finally:
        conn.close()
    assert stage not in attempted, (stage, attempted)
    assert any(e["status"] == "kill_switch" for e in events), events
    assert all(e["engine"] != "llm" for e in events), events
    killed = [e for e in events if e["status"] == "kill_switch"]
    assert killed and all(str(e["fallback_reason"]).startswith("kill_switch") for e in killed), events
    meta = json.loads(row["engine_metadata_json"])
    if stage == "classify":
        assert meta["classify"]["category"]["engine"] != "llm"
    elif stage == "extract":
        assert row["extract_engine"] != "llm"
    elif stage in ("relevance", "tags", "value"):
        assert meta[stage]["engine"] != "llm"


def test_pipeline_stage_kill_switch_preserves_recovery_and_existing_results(tmp_path, monkeypatch):
    import app.pipeline as pipeline

    settings = _settings(tmp_path, llm_kill_switch_tags=True)
    db.init_db(settings.db_path)
    http1 = _OkHttp(UNIVERSAL)
    client1 = LLMClient(settings)
    client1._client = http1
    monkeypatch.setattr(pipeline, "LLMClient", lambda _s: client1)
    monkeypatch.setattr(pipeline, "NewsClient", _ArticleClient)
    first = pipeline.analyze_batch(settings, limit=1, concurrency=1)
    assert first["analyzed"] == 1 and first["errors"] == 0
    assert http1.calls == 4
    conn = db.connect(settings.db_path)
    try:
        row1 = dict(conn.execute("SELECT * FROM analyzed_articles WHERE article_id=?", ("a" * 32,)).fetchone())
        cached_stages = {r["stage"] for r in conn.execute("SELECT stage FROM stage_cache")}
        hit_events = [dict(r) for r in conn.execute(
            "SELECT stage, status, fallback_reason, engine FROM llm_stage_events WHERE stage='tags'"
        )]
    finally:
        conn.close()
    assert row1["tag_engine"] == "rules"
    assert any(e["status"] == "kill_switch" for e in hit_events), hit_events
    assert "tags" not in cached_stages
    # tags is non-primary (kill switch fallback) -> downstream extract/value stores are guarded.
    assert {"classify", "relevance"} <= cached_stages
    assert not ({"tags", "extract", "value"} & cached_stages), cached_stages

    # Recover: kill switch off -> tags/extract/value call provider; prior successful stages hit cache.
    recovered = replace(settings, llm_kill_switch_tags=False)
    http2 = _OkHttp(UNIVERSAL)
    client2 = LLMClient(recovered)
    client2._client = http2
    monkeypatch.setattr(pipeline, "LLMClient", lambda _s: client2)
    second = pipeline.analyze_batch(recovered, limit=1, force=True, concurrency=1)
    assert second["analyzed"] == 1 and second["errors"] == 0
    assert http2.calls == 3
    conn = db.connect(recovered.db_path)
    try:
        row2 = dict(conn.execute("SELECT * FROM analyzed_articles WHERE article_id=?", ("a" * 32,)).fetchone())
        cached2 = {r["stage"] for r in conn.execute("SELECT stage FROM stage_cache")}
    finally:
        conn.close()
    assert row2["tag_engine"] == "llm"
    assert "tags" in cached2
    assert row2["category"] == row1["category"]

    # Re-enable kill switch: existing successful cached results remain usable, nothing lost.
    killed_again = replace(recovered, llm_kill_switch_tags=True)
    http3 = _OkHttp(UNIVERSAL)
    client3 = LLMClient(killed_again)
    client3._client = http3
    monkeypatch.setattr(pipeline, "LLMClient", lambda _s: client3)
    third = pipeline.analyze_batch(killed_again, limit=1, force=True, concurrency=1)
    assert third["analyzed"] == 1 and third["errors"] == 0
    assert http3.calls == 0
    conn = db.connect(killed_again.db_path)
    try:
        row3 = dict(conn.execute("SELECT * FROM analyzed_articles WHERE article_id=?", ("a" * 32,)).fetchone())
        cached3 = {r["stage"] for r in conn.execute("SELECT stage FROM stage_cache")}
    finally:
        conn.close()
    assert row3["tag_engine"] == "llm"
    assert "tags" in cached3
