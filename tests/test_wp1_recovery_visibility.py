"""WP1: visibility reconciliation, embedding compensation, search status, and job recovery."""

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

import numpy as np
import pytest
from fastapi.testclient import TestClient

from app import backfill_embeddings, db, model_runtime, telemetry
from app import jobs as jobs_mod
from app import pipeline as pipeline_mod
from app.llm import LLMCircuitOpen, LLMClient, LLMPauseError
from app.lockfile import ProcessFileLock
from app.main import create_app
from app.settings import load_settings


def _clear_env(monkeypatch):
    for name in (
        "NO_PROXY", "no_proxy", "HTTP_PROXY", "HTTPS_PROXY", "http_proxy",
        "https_proxy", "ALL_PROXY", "all_proxy", "LLM_MODEL", "LLM_BASE_URL",
        "LLM_KILL_SWITCH", "LLM_PRICING_FILE", "LLM_PRICE_INPUT_PER_MTOK",
        "LLM_BUDGET_GLOBAL_SOFT", "LLM_BUDGET_GLOBAL_HARD", "LLM_BUDGET_DAILY_SOFT",
        "LLM_BUDGET_DAILY_HARD", "LLM_BUDGET_JOB_SOFT", "LLM_BUDGET_JOB_HARD",
        "LLM_CIRCUIT_BREAKER_ENABLED", "LLM_CIRCUIT_MIN_REQUESTS",
        "LLM_CIRCUIT_ERROR_RATE", "LLM_CIRCUIT_COOLDOWN_SECONDS",
        "EMBEDDING_TAIL_LIMIT", "EMBEDDING_RETRY_MAX_ATTEMPTS",
        "EMBEDDING_RETRY_BASE_SECONDS", "EMBEDDING_RETRY_MAX_SECONDS",
        "JOB_AUTO_RECOVERY_ENABLED", "JOB_RECOVERY_INTERVAL_SECONDS",
        "JOB_RECOVERY_MAX_ATTEMPTS", "STAGE_QUEUE_MODE", "STAGE_CACHE_ENABLED",
        "VALUE_SCORE_ACTIVE", "SEARCH_MODE", "RERANK_ENABLED",
    ):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture(autouse=True)
def _restore_global_analyze_lock(monkeypatch):
    """Keep WP1 tests order-independent w.r.t. the process-global CLI lock."""
    lock = jobs_mod.ANALYZE_LOCK
    original = getattr(lock, "_data_dir", None)
    yield
    monkeypatch.setattr(lock, "_data_dir", original)


def _settings(tmp_path, monkeypatch, **overrides):
    _clear_env(monkeypatch)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("INSIGHT_API_KEY", "")
    monkeypatch.setenv("INSIGHT_REQUIRE_AUTH", "0")
    monkeypatch.setenv("EMBEDDING_BACKEND", "local")
    monkeypatch.setenv("EMBEDDING_DIM", "2")
    monkeypatch.setenv("LOCAL_EMBED_MODEL", "wp1-embed-model")
    monkeypatch.setenv("EMBEDDING_PREPROCESS_VERSION", "article-embed-v1")
    base = dict(data_dir=tmp_path, embedding_dim=2, local_embed_model="wp1-embed-model")
    base.update(overrides)
    return replace(load_settings(), **base)


def _seed_article(conn, aid: str, *, title: str = "标题", body: str = "正文内容",
                  category: str = "other", analyzed_at: str | None = None):
    db.save_analysis(
        conn, article_id=aid, source="src", url=f"https://example.com/{aid}",
        title=title, published_at="2026-12-01 09:00:00",
        published_at_utc="2026-12-01 01:00:00", content_length=len(body),
        tag_engine="rules", extract_engine="rules", tags=[], extractions=[],
        category=category, category_confidence=0.8, category_engine="rules",
        body=body, body_html="<p>x</p>",
    )
    ch, hv = db.embedding_source_signature(
        content_hash=None, hash_version=None, title=title, body=body
    )
    conn.execute(
        "UPDATE analyzed_articles SET content_hash=?, hash_version=? WHERE article_id=?",
        (ch, hv, aid),
    )
    if analyzed_at:
        conn.execute(
            "UPDATE analyzed_articles SET analyzed_at=? WHERE article_id=?",
            (analyzed_at, aid),
        )
    conn.commit()
    return ch, hv


def _embed(conn, aid: str, *, model: str = "wp1-embed-model", vec=(1.0, 0.0),
           title: str = "标题", body: str = "正文内容"):
    arr = np.asarray(vec, dtype="<f4")
    db.save_embedding(
        conn, article_id=aid, model=model, dim=int(arr.shape[0]),
        vector=arr.tobytes(),
        text_hash=db.embedding_text_hash(db.article_embed_text(title, body)),
    )


class FakeEmbedRuntime:
    def __init__(self, *, dim: int = 2, available: bool = True, fail_times: int = 0,
                 error: str = "runtime boom"):
        self.dim = dim
        self.available = available
        self.fail_times = fail_times
        self.error = error
        self.calls = 0
        self.texts: list[str] = []

    def load(self):
        return self.available

    def embed_texts(self, texts):
        self.calls += 1
        self.texts.extend(str(t) for t in texts)
        if self.fail_times > 0:
            self.fail_times -= 1
            raise RuntimeError(self.error)
        return [[1.0, 0.0][: self.dim] for _ in texts]


class SearchRuntime:
    def __init__(self, *, query_vector=(1.0, 0.0), available=True, error: str | None = None):
        self.available = available
        self.rerank_available = False
        self.embed_model = "wp1-embed-model"
        self.query_vector = list(query_vector)
        self.error = error
        self.calls = 0

    def load(self):
        return self.available

    def embed_texts(self, texts):
        self.calls += 1
        if self.error:
            raise RuntimeError(self.error)
        return [list(self.query_vector) for _ in texts]


# --- 1. read-only reconciliation ------------------------------------------------

def _make_crawler_db(path: Path, *, ok_ids, outbox_ids, secret: str = "SECRET") -> None:
    raw = sqlite3.connect(path)
    raw.executescript(
        "CREATE TABLE articles (article_id TEXT, source TEXT, url TEXT, title TEXT,"
        " content TEXT, status TEXT, analysis_hash TEXT, updated_at TEXT);"
        "CREATE TABLE article_outbox (seq INTEGER PRIMARY KEY, namespace TEXT, article_id TEXT,"
        " status TEXT, attempts INTEGER, change_kind TEXT, created_at TEXT, updated_at TEXT);"
    )
    for i, aid in enumerate(ok_ids, start=1):
        raw.execute(
            "INSERT INTO articles VALUES (?,?,?,?,?,?,?,?)",
            (aid, "src", f"https://example.com/{aid}?{secret}_URL", f"{secret}_TITLE",
             f"{secret}_BODY", "ok", f"sha256:{i:064x}", f"2026-12-31 15:0{i}:00"),
        )
    for seq, aid in enumerate(outbox_ids, start=1):
        raw.execute(
            "INSERT INTO article_outbox VALUES (?,?,?,?,?,?,?,?)",
            (seq, "news", aid, "pending", 0, "created",
             "2026-12-31T07:02:46.923Z", "2026-12-31T07:02:46.923Z"),
        )
    raw.commit()
    raw.close()


def test_reconciliation_readonly_audit_masks_ids_and_never_leaks_content(tmp_path, capsys):
    from app import reconcile_health

    crawler = tmp_path / "news.db"
    insight = tmp_path / "insight.db"
    settings = replace(load_settings(), data_dir=tmp_path, embedding_dim=2,
                       local_embed_model="wp1-embed-model", news_source_mode="demo",
                       llm_api_key="", api_key="", require_auth=False)
    db.init_db(settings.db_path)
    a1 = "1" * 32
    a2 = "2" * 32
    a3 = "3" * 32
    a4 = "4" * 32
    conn = db.connect(settings.db_path)
    try:
        _seed_article(conn, a1, title="SECRET_TITLE_1", body="SECRET_BODY_1",
                      analyzed_at="2026-12-31 07:10:48")
        _seed_article(conn, a2, title="SECRET_TITLE_2", body="SECRET_BODY_2",
                      analyzed_at="2026-12-31 07:11:48")
        _seed_article(conn, a4, title="SECRET_TITLE_4", body="SECRET_BODY_4",
                      analyzed_at="2026-12-30 09:00:00")
        _embed(conn, a2, title="SECRET_TITLE_2", body="SECRET_BODY_2")
        _embed(conn, a4, title="SECRET_TITLE_4", body="SECRET_BODY_4")
        conn.execute(
            "UPDATE article_embeddings SET created_at=? WHERE article_id=?",
            ("2026-12-31T02:00:00Z", a2),
        )
        conn.execute(
            "UPDATE article_embeddings SET created_at=? WHERE article_id=?",
            ("2026-12-31T02:00:00Z", a4),
        )
        conn.execute(
            "INSERT INTO analysis_jobs (id,status,payload,error,created_at,started_at,"
            " heartbeat_at, retry_after_at, error_category)"
            " VALUES (?,?,?,?,?,?,?,?,?)",
            ("job-1234567890", "queued", "{}",
             "LLMCircuitOpen: SECRET_ERROR provider detail",
             "2026-12-31 07:10:38", "2026-12-31 07:10:38",
             "2026-12-31T07:18:44.876Z", "2026-12-31T07:19:44.000Z", "circuit_open"),
        )
        conn.commit()
    finally:
        conn.close()
    _make_crawler_db(crawler, ok_ids=[a1, a2, a3], outbox_ids=[a1, a2, a3])
    now = dt.datetime(2026, 12, 31, 8, 0, tzinfo=dt.timezone.utc)
    mtimes = {p: (os.stat(p).st_mtime_ns, os.stat(p).st_size) for p in (crawler, insight)}
    report = reconcile_health.collect_visibility_audit(
        insight, crawler, now=now, sample_limit=5
    )
    assert {p: (os.stat(p).st_mtime_ns, os.stat(p).st_size) for p in (crawler, insight)} == mtimes
    dumped = json.dumps(report, ensure_ascii=False)
    for secret in ("SECRET_TITLE", "SECRET_BODY", "SECRET_URL", "SECRET_ERROR", "provider detail"):
        assert secret not in dumped
    assert a1 not in dumped and a2 not in dumped and a3 not in dumped and a4 not in dumped
    assert "11111111…" in dumped
    link = report["linkage"]
    assert link["crawler_ok_total"] == 3
    assert link["insight_analyzed_total"] == 3
    assert link["crawler_ok_not_in_insight"] == 1
    assert link["insight_analyzed_not_in_crawler_ok"] == 1
    assert link["outbox_pending_total"] == 3
    assert link["outbox_pending_analyzed"] == 2
    assert link["outbox_pending_not_analyzed"] == 1
    assert link["analyzed_without_embedding"] == 1
    assert link["missing_embedding_after_last_embedding"] == 1
    assert link["embedding_without_analyzed"] == 0
    job = report["insight"]["analysis_jobs"]["latest"]
    assert job["id_prefix"] == "job-1234…"
    assert job["status"] == "queued" and job["error_category"] == "circuit_open"
    assert job["retry_after_expired"] is True
    codes = {f["code"] for f in report["findings"]}
    assert {"outbox_pending_unconsumed", "crawler_ok_not_analyzed",
            "analyzed_embedding_missing", "analysis_job_paused"}.issubset(codes)
    assert any("paused" in r or "circuit" in r for r in report["reasons"])
    # CLI JSON mode is also read-only and mask-only.
    rc = reconcile_health.main([
        "--insight-db", str(insight), "--crawler-db", str(crawler), "--format", "json",
    ])
    assert rc == 0
    cli_report = json.loads(capsys.readouterr().out)
    assert cli_report["linkage"]["analyzed_without_embedding"] == 1
    assert a1 not in json.dumps(cli_report, ensure_ascii=False)


def test_reconciliation_handles_missing_tables_and_stage_queue_aggregates(tmp_path):
    from app import reconcile_health

    insight = tmp_path / "old-insight.db"
    raw = sqlite3.connect(insight)
    raw.execute("CREATE TABLE analyzed_articles (article_id TEXT PRIMARY KEY, category TEXT, analyzed_at TEXT)")
    raw.commit()
    raw.close()
    report = reconcile_health.collect_visibility_audit(insight, None)
    assert report["insight"]["analyzed_total"] == 0
    assert report["crawler"]["available"] is False
    # Stage queue aggregate must work without leaking IDs or content.
    db_path = tmp_path / "insight2.db"
    db.init_db(db_path)
    conn = db.connect(db_path)
    try:
        _seed_article(conn, "5" * 32, analyzed_at="2026-12-31 07:10:48")
        conn.execute(
            "INSERT INTO analysis_stage_runs (stage_key, namespace, article_id, content_hash,"
            " hash_version, stage, stage_version, analysis_version, stage_input_hash, status,"
            " updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            ("sk1", "news", "5" * 32, "ch", "hv", "embedding", "v1", "av", "sih",
             "retryable", "2026-12-31T07:10:48.000Z"),
        )
        conn.commit()
    finally:
        conn.close()
    report2 = reconcile_health.collect_visibility_audit(db_path, None)
    assert report2["insight"]["stage_runs"]["total"] == 1
    assert report2["insight"]["stage_runs"]["by_stage_status"]["embedding"]["retryable"] == 1


# --- 2. embedding health and compensation --------------------------------------

def test_embedding_health_and_bounded_retryable_compensation(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch)
    db.init_db(settings.db_path)
    now = dt.datetime(2026, 12, 31, 8, 0, tzinfo=dt.timezone.utc)
    conn = db.connect(settings.db_path)
    try:
        _seed_article(conn, "e1", title="标题一", body="正文一", category="other")
        _seed_article(conn, "e2", title="标题二", body="正文二", category="other")
        _seed_article(conn, "e3", title="标题三", body="正文三", category="industry_policy")
        _embed(conn, "e1", title="标题一", body="正文一")
    finally:
        conn.close()
    working = FakeEmbedRuntime()
    health = backfill_embeddings.embedding_health(settings, runtime=working)
    assert health["model"] == "wp1-embed-model"
    assert health["total"] == 3 and health["covered"] == 1
    assert health["missing"] == 2 and health["backlog"] == 2
    assert health["state"] == "updating"
    assert health["coverage"] == pytest.approx(1 / 3, abs=1e-4)
    assert health["runtime"] == {"available": True, "reason": ""}
    assert health["backlog_by_category"] == {"other": 1, "industry_policy": 1}
    # Failing runtime -> retryable state, bounded limit=1, no secret/provider text stored.
    failing = FakeEmbedRuntime(fail_times=99, error="SECRET_PROVIDER_STACK")
    first = backfill_embeddings.compensate_embeddings(
        settings, runtime=failing, limit=1, batch=1, max_attempts=3,
        retry_base_seconds=60.0, retry_max_seconds=300.0, now=now,
    )
    assert first["embedded"] == 0 and first["failed"] == 1 and first["attempted"] == 1
    assert first["remaining"] == 2 and first["skipped_backoff"] == 0
    assert first["status"] == "ok" and first["retryable"] == 1
    assert failing.calls == 1
    conn = db.connect(settings.db_path)
    try:
        states = [dict(r) for r in conn.execute("SELECT * FROM embedding_backfill_state")]
        assert len(states) == 1
        st = states[0]
        assert st["article_id"] in ("e2", "e3") and st["status"] == "retryable"
        assert st["attempts"] == 1
        assert st["last_error_category"] == "embedding_runtime_error"
        parsed_retry = dt.datetime.fromisoformat(st["retry_after_at"].replace("Z", "+00:00"))
        assert parsed_retry == now + dt.timedelta(seconds=60)
        assert "SECRET_PROVIDER_STACK" not in json.dumps(st, ensure_ascii=False)
        assert conn.execute("SELECT COUNT(*) FROM llm_attempts").fetchone()[0] == 0
    finally:
        conn.close()
    # Before retry_after: e2 is skipped (backoff), e3 is still attempted within bound.
    second = backfill_embeddings.compensate_embeddings(
        settings, runtime=failing, limit=2, batch=1, max_attempts=3,
        retry_base_seconds=60.0, retry_max_seconds=300.0,
        now=now + dt.timedelta(seconds=10),
    )
    assert second["skipped_backoff"] == 1 and second["attempted"] == 1
    assert failing.calls == 2 and second["remaining"] == 2
    # After backoff, both succeed; states cleared; coverage restored; idempotent rerun.
    later = now + dt.timedelta(seconds=1000)
    third = backfill_embeddings.compensate_embeddings(
        settings, runtime=working, limit=10, batch=2, max_attempts=3,
        retry_base_seconds=60.0, retry_max_seconds=300.0, now=later,
    )
    assert third["embedded"] == 2 and third["failed"] == 0 and third["remaining"] == 0
    assert third["retryable"] == 0 and working.calls == 1
    conn = db.connect(settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM embedding_backfill_state").fetchone()[0] == 0
    finally:
        conn.close()
    health2 = backfill_embeddings.embedding_health(settings, runtime=working)
    assert health2["state"] == "ready" and health2["backlog"] == 0
    assert health2["coverage"] == 1.0
    calls_before = working.calls
    fourth = backfill_embeddings.compensate_embeddings(
        settings, runtime=working, limit=10, batch=2, now=later,
    )
    assert fourth["embedded"] == 0 and fourth["remaining"] == 0
    assert working.calls == calls_before


def test_embedding_compensation_max_attempts_model_version_and_unavailable(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch)
    db.init_db(settings.db_path)
    now = dt.datetime(2026, 12, 31, 8, 0, tzinfo=dt.timezone.utc)
    conn = db.connect(settings.db_path)
    try:
        _seed_article(conn, "m1", title="标题", body="正文")
    finally:
        conn.close()
    failing = FakeEmbedRuntime(fail_times=99)
    for i in range(3):
        res = backfill_embeddings.compensate_embeddings(
            settings, runtime=failing, limit=1, batch=1, max_attempts=3,
            retry_base_seconds=10.0, retry_max_seconds=60.0,
            now=now + dt.timedelta(seconds=i * 100),
        )
        assert res["failed"] == 1
    calls_at_cap = failing.calls
    capped = backfill_embeddings.compensate_embeddings(
        settings, runtime=failing, limit=1, batch=1, max_attempts=3,
        retry_base_seconds=10.0, retry_max_seconds=60.0,
        now=now + dt.timedelta(seconds=1000),
    )
    assert capped["skipped_exhausted"] == 1 and failing.calls == calls_at_cap
    conn = db.connect(settings.db_path)
    try:
        st = dict(conn.execute("SELECT * FROM embedding_backfill_state").fetchone())
        assert st["status"] == "retryable" and st["attempts"] == 3
    finally:
        conn.close()
    forced = backfill_embeddings.compensate_embeddings(
        settings, runtime=FakeEmbedRuntime(), limit=1, batch=1, max_attempts=3,
        force=True, now=now + dt.timedelta(seconds=2000),
    )
    assert forced["embedded"] == 1 and forced["remaining"] == 0
    # Model version change must not be blocked by another model's retry state.
    conn = db.connect(settings.db_path)
    try:
        _seed_article(conn, "m2", title="标题二", body="正文二")
        conn.execute("DELETE FROM article_embeddings")
        conn.commit()
    finally:
        conn.close()
    failing2 = FakeEmbedRuntime(fail_times=99)
    backfill_embeddings.compensate_embeddings(
        settings, runtime=failing2, limit=1, batch=1, max_attempts=3,
        retry_base_seconds=3600.0, now=now,
    )
    other_model = replace(settings, local_embed_model="wp1-embed-model-v2")
    res2 = backfill_embeddings.compensate_embeddings(
        other_model, runtime=FakeEmbedRuntime(), limit=10, batch=2, max_attempts=3,
        retry_base_seconds=3600.0, now=now + dt.timedelta(seconds=10),
    )
    assert res2["embedded"] == 2 and res2["remaining"] == 0
    # Unavailable backend/model reports structured status, never raises.
    disabled = replace(settings, embedding_backend="none")
    health = backfill_embeddings.embedding_health(disabled, runtime=None)
    assert health["state"] == "unavailable"
    assert health["runtime"]["available"] is False
    assert health["runtime"]["reason"] == "embedding_backend_disabled"
    out = backfill_embeddings.compensate_embeddings(
        disabled, runtime=FakeEmbedRuntime(), limit=10, now=now,
    )
    assert out["status"] == "unavailable"
    assert out["unavailable_reason"] == "embedding_backend_disabled"
    assert out["embedded"] == 0 and out["remaining"] == 2
    health_missing = backfill_embeddings.embedding_health(
        settings, runtime=FakeEmbedRuntime(available=False)
    )
    assert health_missing["runtime"]["reason"] == "embedding_model_unavailable"


# --- 3. pipeline pause branch embeds committed articles ------------------------

def test_pause_path_embeds_committed_articles_bounded_without_extra_llm_calls(tmp_path, monkeypatch):
    settings = _settings(
        tmp_path, monkeypatch, embedding_tail_limit=1,
    )
    db.init_db(settings.db_path)
    fake_runtime = FakeEmbedRuntime()
    real_analyze_one = pipeline_mod._analyze_one
    calls = {"n": 0}

    def flaky(settings, llm, tags, schemas, art, categories=(), industries=(), **kwargs):
        calls["n"] += 1
        if calls["n"] >= 2:
            raise LLMCircuitOpen("circuit open", status="circuit_open")
        return real_analyze_one(
            settings, llm, tags, schemas, art, categories, industries, **kwargs
        )

    monkeypatch.setattr(pipeline_mod, "_analyze_one", flaky)
    with pytest.raises(LLMPauseError):
        pipeline_mod.analyze_batch(
            settings, limit=3, concurrency=1, runtime=fake_runtime,
        )
    conn = db.connect(settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM article_embeddings").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM llm_attempts").fetchone()[0] == 0
    finally:
        conn.close()
    assert fake_runtime.calls == 1
    health = backfill_embeddings.embedding_health(settings, runtime=fake_runtime)
    assert health["total"] == 1 and health["covered"] == 1 and health["state"] == "ready"


# --- 4. job recovery protocol ---------------------------------------------------

class _Resp:
    def __init__(self, status_code=200, payload=None, headers=None):
        self.status_code = status_code
        self._payload = payload or {}
        self.text = ""
        self.headers = headers or {}

    def json(self):
        return self._payload


class _FakeHttp:
    def __init__(self, content: str, calls: int = 200):
        self.content = content
        self.calls = 0
        self.limit = calls

    def post(self, *_args, **_kwargs):
        self.calls += 1
        return _Resp(200, {
            "choices": [{"message": {"content": self.content}}],
            "usage": {"prompt_tokens": 20, "completion_tokens": 10},
        })

    def close(self):
        pass


ALL_STAGE_PAYLOAD = json.dumps({
    "category": {"id": "project_application", "confidence": 0.9, "evidence": "x"},
    "industry": {"id": "industry_policy", "confidence": 0.8, "evidence": "x"},
    "tags": [{"id": "project_application", "confidence": 0.9, "evidence": "x"}],
    "fields": {"deadline": {"value": "2026-04-20", "raw_text": "2026年4月20日", "confidence": 0.9}},
    "value_score": 80, "category_fit": 0.9, "suggested_category": "",
    "reason": "ok", "evidence": ["x"], "score": 80,
}, ensure_ascii=False)


def _live_settings(tmp_path, monkeypatch, **overrides):
    _clear_env(monkeypatch)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "live")
    monkeypatch.setenv("LLM_API_KEY", "sk-test-fake")
    monkeypatch.setenv("INSIGHT_API_KEY", "")
    monkeypatch.setenv("INSIGHT_REQUIRE_AUTH", "0")
    monkeypatch.setenv("EMBEDDING_BACKEND", "local")
    monkeypatch.setenv("EMBEDDING_DIM", "2")
    monkeypatch.setenv("LOCAL_EMBED_MODEL", "wp1-embed-model")
    base = dict(
        data_dir=tmp_path, embedding_dim=2, local_embed_model="wp1-embed-model",
        llm_api_key="sk-test-fake", llm_base_url="http://llm.test",
        llm_model="test-model", llm_kill_switch=False,
        llm_circuit_breaker_enabled=False, stage_queue_mode="off",
    )
    base.update(overrides)
    return replace(load_settings(), **base)


def _news_article(aid: str):
    from app.news_client import NewsArticle

    body = "项目申报通知：申报截止时间为2026年4月20日，请按要求提交申报材料。"
    return NewsArticle(
        id=aid, source="s", url=f"https://example.com/{aid}", title="项目申报通知",
        published_at="2026-03-05 09:30:00", published_at_utc="2026-03-05 01:30:00",
        timezone="Asia/Shanghai", content=body, raw_content=None,
        content_length=len(body), updated_at=None,
    )


def test_job_pause_restart_auto_recovery_embeds_and_does_not_rebill_completed(tmp_path, monkeypatch):
    settings = _live_settings(
        tmp_path, monkeypatch, job_auto_recovery_enabled=True,
        job_recovery_interval_seconds=3600, job_recovery_max_attempts=2,
    )
    db.init_db(settings.db_path)
    llm_client = __import__("app.llm", fromlist=["LLMClient"]).LLMClient(settings)
    llm_client._client = _FakeHttp(ALL_STAGE_PAYLOAD)
    monkeypatch.setattr(pipeline_mod, "LLMClient", lambda _s: llm_client)
    articles = [_news_article("a1" + "0" * 30), _news_article("a2" + "0" * 30)]

    class FakeNewsClient:
        def __init__(self, _s):
            pass

        def list_articles(self, limit, offset=0):
            return list(articles)[offset:offset + limit], "live"

        def hydrate_bodies(self, items, _mode):
            return list(items)

        def close(self):
            pass

    monkeypatch.setattr(pipeline_mod, "NewsClient", FakeNewsClient)
    real_analyze_one = pipeline_mod._analyze_one
    per_article = {}
    real_calls = {}
    allow_second = {"ok": False}

    def wrapper(settings, llm, tags, schemas, art, categories=(), industries=(), **kwargs):
        per_article[art.id] = per_article.get(art.id, 0) + 1
        if art.id == articles[1].id and not allow_second["ok"]:
            raise LLMCircuitOpen("circuit open", status="circuit_open")
        real_calls[art.id] = real_calls.get(art.id, 0) + 1
        return real_analyze_one(
            settings, llm, tags, schemas, art, categories, industries, **kwargs
        )

    monkeypatch.setattr(pipeline_mod, "_analyze_one", wrapper)
    fake_runtime = FakeEmbedRuntime()
    model_runtime.set_active_runtime(fake_runtime)
    manager = jobs_mod.JobManager(settings)
    try:
        job = manager.submit(limit=2, force=False, concurrency=1)
        deadline = time.time() + 20
        current = None
        while time.time() < deadline:
            conn = db.connect(settings.db_path)
            try:
                current = db.get_analysis_job(conn, job["id"])
            finally:
                conn.close()
            if current and current["status"] == "queued" and str(current.get("error") or "").startswith("LLMCircuitOpen"):
                break
            time.sleep(0.05)
        assert current is not None and current["status"] == "queued", current
        conn = db.connect(settings.db_path)
        try:
            analyzed = [r["article_id"] for r in conn.execute("SELECT article_id FROM analyzed_articles")]
            embeddings = [r["article_id"] for r in conn.execute("SELECT article_id FROM article_embeddings")]
            a1_ref = telemetry.pseudonym(articles[0].id)
            a1_attempts_before = conn.execute(
                "SELECT COUNT(*) FROM llm_attempts WHERE article_ref=?", (a1_ref,)
            ).fetchone()[0]
            assert conn.execute("SELECT COUNT(*) FROM llm_attempts").fetchone()[0] > 0
            conn.execute(
                "UPDATE analysis_jobs SET retry_after_at=? WHERE id=?",
                ("2026-01-01T00:00:00.000Z", job["id"]),
            )
            conn.commit()
        finally:
            conn.close()
        assert analyzed == [articles[0].id]
        assert embeddings == [articles[0].id]
        assert a1_attempts_before > 0
    finally:
        manager.shutdown()
    allow_second["ok"] = True
    restarted = jobs_mod.JobManager(settings)
    try:
        outcome = restarted.recover_due_jobs()
        assert outcome["enabled"] is True and outcome["recovered"] == 1, outcome
        deadline = time.time() + 20
        final = None
        while time.time() < deadline:
            conn = db.connect(settings.db_path)
            try:
                final = db.get_analysis_job(conn, job["id"])
            finally:
                conn.close()
            if final and final["status"] in ("succeeded", "failed"):
                break
            time.sleep(0.05)
        assert final is not None and final["status"] == "succeeded", final
        assert real_calls[articles[0].id] == 1, "completed article must not be re-analyzed"
        assert real_calls[articles[1].id] == 1
        conn = db.connect(settings.db_path)
        try:
            assert conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0] == 2
            assert conn.execute("SELECT COUNT(*) FROM article_embeddings").fetchone()[0] == 2
            assert conn.execute(
                "SELECT COUNT(*) FROM llm_attempts WHERE article_ref=?",
                (telemetry.pseudonym(articles[0].id),),
            ).fetchone()[0] == a1_attempts_before
            assert conn.execute(
                "SELECT recovery_attempts FROM analysis_jobs WHERE id=?", (job["id"],)
            ).fetchone()[0] == 1
        finally:
            conn.close()
        assert restarted.recover_due_jobs()["recovered"] == 0
        view = jobs_mod.job_recovery_view(final, settings)
        assert view["paused"] is False and view["next_action"] == "none"
        assert view["resume_available"] is False
    finally:
        restarted.shutdown()
        model_runtime.set_active_runtime(None)
        llm_client.close()


def test_auto_recovery_loop_resumes_due_paused_job_once(tmp_path, monkeypatch):
    settings = _settings(
        tmp_path, monkeypatch, job_auto_recovery_enabled=True,
        job_recovery_interval_seconds=1, job_recovery_max_attempts=2,
    )
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "INSERT INTO analysis_jobs (id,status,payload,error,created_at,retry_after_at,error_category)"
            " VALUES (?,?,?,?,?,?,?)",
            ("paused-due", "queued", json.dumps({"limit": 1, "force": False, "concurrency": None}),
             "LLMCircuitOpen: circuit", "2026-12-31 07:10:38",
             "2026-01-01T00:00:00.000Z", "circuit_open"),
        )
        conn.commit()
    finally:
        conn.close()
    calls = []
    monkeypatch.setattr(
        jobs_mod, "analyze_batch",
        lambda *a, **k: calls.append(1) or {"analyzed": 0, "errors": 0},
    )
    manager = jobs_mod.JobManager(settings)
    manager.start()
    try:
        deadline = time.time() + 6
        status = None
        while time.time() < deadline:
            conn = db.connect(settings.db_path)
            try:
                status = conn.execute(
                    "SELECT status FROM analysis_jobs WHERE id=?", ("paused-due",)
                ).fetchone()[0]
            finally:
                conn.close()
            if status == "succeeded":
                break
            time.sleep(0.1)
        assert status == "succeeded", status
        time.sleep(1.4)
        assert len(calls) == 1, "auto recovery must be single-probe/bounded"
    finally:
        manager.shutdown()


def test_concurrent_resume_runs_only_once(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch, job_auto_recovery_enabled=False)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "INSERT INTO analysis_jobs (id,status,payload,error,created_at,error_category)"
            " VALUES (?,?,?,?,?,?)",
            ("paused-race", "queued", json.dumps({"limit": 1, "force": False, "concurrency": None}),
             "LLMCircuitOpen: circuit", "2026-12-31 07:10:38", "circuit_open"),
        )
        conn.commit()
    finally:
        conn.close()
    started = threading.Event()
    release = threading.Event()
    calls = {"n": 0}

    def blocking(*_a, **_k):
        calls["n"] += 1
        started.set()
        release.wait(10)
        return {"analyzed": 0, "errors": 0}

    monkeypatch.setattr(jobs_mod, "analyze_batch", blocking)
    m1 = jobs_mod.JobManager(settings)
    m2 = jobs_mod.JobManager(settings)
    try:
        first = m1.resume("paused-race")
        assert first["id"] == "paused-race"
        assert started.wait(5)
        with pytest.raises((ValueError, RuntimeError)):
            m2.resume("paused-race")
        assert calls["n"] == 1
        release.set()
        deadline = time.time() + 10
        while time.time() < deadline:
            conn = db.connect(settings.db_path)
            try:
                status = conn.execute(
                    "SELECT status FROM analysis_jobs WHERE id=?", ("paused-race",)
                ).fetchone()[0]
            finally:
                conn.close()
            if status == "succeeded":
                break
            time.sleep(0.05)
        assert status == "succeeded" and calls["n"] == 1
        with pytest.raises(ValueError):
            m1.resume("paused-race")
    finally:
        release.set()
        m1.shutdown()
        m2.shutdown()


def test_job_recovery_view_and_api_are_user_safe(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch)
    db.init_db(settings.db_path)
    now = dt.datetime(2026, 12, 31, 8, 0, tzinfo=dt.timezone.utc)
    retry_at = "2026-12-31T08:02:00.000Z"
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "INSERT INTO analysis_jobs (id,status,payload,error,created_at,started_at,"
            " heartbeat_at, retry_after_at, error_category, recovery_attempts, last_recovery_at)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            ("paused-api", "queued", "{}",
             "LLMCircuitOpen: provider stack traceback sk-secret-detail",
             "2026-12-31 07:10:38", "2026-12-31 07:10:38",
             "2026-12-31T07:18:44.876Z", retry_at, "circuit_open", 1, None),
        )
        conn.execute(
            "INSERT INTO analysis_jobs (id,status,payload,error,created_at,finished_at)"
            " VALUES (?,?,?,?,?,?)",
            ("failed-api", "failed", "{}", "Traceback (most recent call last) sk-secret-detail",
             "2026-12-31 07:00:00", "2026-12-31 07:01:00"),
        )
        conn.commit()
        job = db.get_analysis_job(conn, "paused-api")
    finally:
        conn.close()
    view = jobs_mod.job_recovery_view(job, settings, now=now)
    assert view["paused"] is True
    assert view["state"] == "paused"
    assert view["reason_code"] == "llm_circuit_open"
    assert "暂停" in view["reason"] or "不可用" in view["reason"]
    assert view["retry_after"] == retry_at
    assert view["retry_after_seconds"] == 120
    assert view["next_action"] == "manual_resume"
    assert view["resume_available"] is True
    assert view["auto_resume_enabled"] is False
    assert view["auto_resume_attempts"] == 1 and view["auto_resume_max_attempts"] == 3
    dumped_view = json.dumps(view, ensure_ascii=False)
    for secret in ("Traceback", "sk-secret", "LLMCircuitOpen", "provider"):
        assert secret not in dumped_view
    auto = replace(settings, job_auto_recovery_enabled=True, job_recovery_max_attempts=2)
    later = now + dt.timedelta(seconds=180)
    due_view = jobs_mod.job_recovery_view(job, auto, now=later)
    assert due_view["auto_resume_enabled"] is True
    assert due_view["auto_resume"] is True and due_view["next_action"] == "auto_resume"
    exhausted_job = {**job, "recovery_attempts": 2}
    exhausted = jobs_mod.job_recovery_view(exhausted_job, auto, now=later)
    assert exhausted["auto_resume"] is False
    assert exhausted["next_action"] == "manual_resume"
    assert exhausted["resume_available"] is True
    app = create_app(settings)
    with TestClient(app) as client:
        resp = client.get("/v1/jobs/paused-api")
        assert resp.status_code == 200
        data = resp.json()["data"]
        assert data["recovery"]["paused"] is True
        assert data["recovery"]["reason_code"] == "llm_circuit_open"
        assert data["recovery"]["next_action"] == "manual_resume"
        text = resp.text
        assert "Traceback" not in text and "sk-secret" not in text
        failed = client.get("/v1/jobs/failed-api").json()["data"]
        assert failed["recovery"]["paused"] is False
        assert failed["recovery"]["state"] == "terminal"
        assert failed["recovery"]["next_action"] == "none"
        assert failed["recovery"]["resume_available"] is False
        listing = client.get("/v1/jobs").json()["data"]
        assert all("recovery" in row for row in listing)
        assert "sk-secret" not in json.dumps(listing, ensure_ascii=False)


# --- 5. search API status / complement ----------------------------------------

def _search_env(tmp_path, monkeypatch, *, backend: str = "none"):
    settings = _settings(tmp_path, monkeypatch, embedding_backend=backend)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _seed_article(conn, "s1", title="企业补贴政策", body="补贴政策正文", category="funding_subsidy")
        _seed_article(conn, "s2", title="企业补贴申报指南", body="补贴申报指南", category="funding_subsidy")
        _seed_article(conn, "s3", title="体育新闻", body="无关体育新闻", category="other")
        _embed(conn, "s1", title="企业补贴政策", body="补贴政策正文")
        _embed(conn, "s3", vec=(0.0, 1.0), title="体育新闻", body="无关体育新闻")
    finally:
        conn.close()
    return settings


def test_search_api_reports_coverage_and_adds_keyword_complement_without_backfill(tmp_path, monkeypatch):
    settings = _search_env(tmp_path, monkeypatch)
    monkeypatch.setenv("INSIGHT_API_KEY", "secret")
    app = create_app(replace(settings, local_embed_model="wp1-embed-model"))
    app.state.model_runtime = SearchRuntime()
    headers = {"X-API-Key": "secret"}
    with TestClient(app) as client:
        resp = client.get("/v1/search", params={"q": "补贴", "mode": "semantic"}, headers=headers)
        assert resp.status_code == 200
        data = resp.json()["data"]
        assert data["mode"] == "semantic"
        assert data["semantic_status"] == "ok"
        assert data["fallback_reason"] == "" and data["fallback_message"] == ""
        cov = data["embedding_coverage"]
        assert cov["model"] == "wp1-embed-model"
        assert cov["total"] == 3 and cov["covered"] == 2 and cov["missing"] == 1
        assert cov["coverage"] == pytest.approx(2 / 3, abs=1e-4)
        assert cov["index_state"] == "updating" and cov["runtime_available"] is True
        assert isinstance(data["semantic_candidates_truncated"], bool)
        assert data["semantic"]["keyword_complement_candidates"] == 1
        items = [i for g in data["groups"] for i in g["items"]]
        by_id = {i["article_id"]: i for i in items}
        assert set(by_id) == {"s1", "s2"}
        assert by_id["s1"]["retrieval"] == "semantic"
        assert by_id["s2"]["retrieval"] == "keyword_complement"
        assert by_id["s2"]["relevance"]["semantic_score"] is None
        assert by_id["s2"]["relevance"]["score"] > 0
        conn = db.connect(settings.db_path)
        try:
            assert conn.execute("SELECT COUNT(*) FROM article_embeddings").fetchone()[0] == 2
        finally:
            conn.close()
        kw = client.get("/v1/search", params={"q": "补贴", "mode": "keyword"}, headers=headers).json()["data"]
        assert kw["mode"] == "keyword" and "semantic" not in kw
        assert kw["semantic_status"] == "not_requested" and kw["fallback_reason"] == ""
        assert kw["embedding_coverage"]["missing"] == 1
        assert kw["semantic_candidates_truncated"] is False


def test_search_api_fallback_is_user_safe_and_reports_index_updating(tmp_path, monkeypatch):
    settings = _search_env(tmp_path, monkeypatch)
    monkeypatch.setenv("INSIGHT_API_KEY", "secret")
    headers = {"X-API-Key": "secret"}
    # Runtime that raises an internal error: response must stay safe.
    app = create_app(settings)
    app.state.model_runtime = SearchRuntime(error="SECRET_INTERNAL_STACK provider detail")
    with TestClient(app) as client:
        resp = client.get("/v1/search", params={"q": "补贴", "mode": "semantic"}, headers=headers)
        assert resp.status_code == 200
        data = resp.json()["data"]
        assert data["mode"] == "keyword"
        assert data["semantic_status"] == "fallback"
        assert data["fallback_reason"] == "semantic_error"
        assert data["fallback_message"]
        assert data["semantic"]["fallback_reason"]
        assert data["semantic"]["fallback_code"] == "semantic_error"
        assert "SECRET_INTERNAL_STACK" not in resp.text and "RuntimeError" not in resp.text
        assert data["embedding_coverage"]["index_state"] == "updating"
        assert data["embedding_coverage"]["runtime_available"] is True
        ids = {i["article_id"] for g in data["groups"] for i in g["items"]}
        assert {"s1", "s2"}.issubset(ids)
    # Runtime unavailable -> safe code and message.
    app2 = create_app(replace(settings, search_mode="semantic"))
    app2.state.model_runtime = SearchRuntime(available=False)
    with TestClient(app2) as client:
        data = client.get(
            "/v1/search", params={"q": "补贴", "mode": "semantic"}, headers=headers
        ).json()["data"]
        assert data["mode"] == "keyword"
        assert data["semantic_status"] == "fallback"
        assert data["fallback_reason"] in ("local_model_unavailable", "embedding_backend_disabled")
        assert data["embedding_coverage"]["runtime_available"] is False
        assert data["semantic"]["fallback_code"] == data["fallback_reason"]


def test_search_semantic_candidate_truncation_flags(tmp_path, monkeypatch):
    from app import search_semantic

    settings = _search_env(tmp_path, monkeypatch)
    conn = db.connect(settings.db_path)
    try:
        _seed_article(conn, "s4", title="补贴政策二", body="补贴政策正文二", category="funding_subsidy")
        _embed(conn, "s4", vec=(0.9, 0.1), title="补贴政策二", body="补贴政策正文二")
        # per-category top-K=1 truncates the semantic candidate set.
        out = search_semantic.search_semantic(
            conn, raw_query="补贴", tags=[], runtime=SearchRuntime(),
            embedding_model="wp1-embed-model", rerank_enabled=False,
            rerank_max_per_category=1, per_category=20, keyword_top=0,
        )
        assert out["truncated"] is True
        assert out["semantic_candidates_truncated"] is True
        assert out["semantic"]["candidates_truncated"] is True
        assert out["embedding_coverage"]["missing"] == 1
        # Hybrid keyword cap only: semantic candidates themselves are not truncated.
        rt = SearchRuntime()
        rt.rerank_available = True
        rt.rerank = lambda _q, docs: [0.5 for _ in docs]
        out2 = search_semantic.search_semantic(
            conn, raw_query="补贴", tags=[], runtime=rt,
            embedding_model="wp1-embed-model", rerank_enabled=True,
            rerank_max_per_category=10, per_category=20,
            hybrid=True, keyword_top=0,
        )
        assert out2["semantic_candidates_truncated"] is False
        assert out2["semantic"]["keyword_truncated"] is True
    finally:
        conn.close()


# --- 6. stage queue on/off embedding health ------------------------------------

def test_stage_queue_on_embedding_failure_is_retryable_and_coverage_recovers(tmp_path, monkeypatch):
    from app import ingest
    from app.stage_worker import StageWorkerPool

    settings = _settings(
        tmp_path, monkeypatch, stage_queue_mode="worker", embedding_dim=2,
        local_embed_model="wp1-embed-model", stage_retry_base_seconds=1.0,
        stage_retry_max_seconds=5.0, stage_retry_jitter=0.0,
    )
    db.init_db(settings.db_path)
    article = {
        "id": "a" * 32, "source": "src", "url": "https://example.com/a",
        "title": "关于测试项目申报的通知", "list_title": "",
        "published_at": "2026-12-30 10:00:00", "published_at_utc": "2026-12-30 02:00:00",
        "timezone": "Asia/Shanghai", "content": "某项目申报通知：截止2026年12月31日。",
        "raw_content": "某项目申报通知：截止2026年12月31日。",
        "body_html": "<p>某项目申报通知</p>", "content_length": 20,
        "updated_at": "2026-12-30 10:00:05",
    }
    event = ingest.build_reconcile_event(namespace="news", article=article, event_id="e-wp1")
    conn = db.connect(settings.db_path)
    try:
        ingest.ingest_batch(conn, settings, {"schema_version": 1, "events": [event]})
    finally:
        conn.close()

    responses = {
        "classify": {
            "category": {"id": "project_application", "confidence": 0.9, "evidence": "申报"},
            "industry": {"id": "next_gen_it", "confidence": 0.8, "evidence": "人工智能"},
        },
        "relevance": {"score": 80, "reason": "相关"},
        "tags": {"tags": [{"id": "project_application", "confidence": 0.9, "evidence": "申报"}]},
        "extract": {"fields": {"deadline": {"value": "2026-12-31", "raw_text": "截止2026年12月31日", "confidence": 0.9}}},
        "value": {"value_score": 85, "category_fit": 90, "suggested_category": "project_application",
                  "reason": "ok", "evidence": "申报"},
    }

    class FakeLLM:
        available = True

        def __init__(self):
            self.calls: list[str] = []

        def chat_json(self, system, user, *, retries=2):
            stage = telemetry.current_context().get("stage") or "unknown"
            self.calls.append(stage)
            telemetry.record_attempt(
                settings, stage=stage, prompt_version="", engine="llm",
                model_version="test-model", attempt=1, status="success",
                input_chars=1, input_tokens=10, output_tokens=5,
            )
            return copy.deepcopy(responses.get(stage) or {})

    class Clock:
        def __init__(self):
            self.now = dt.datetime(2026, 12, 31, 0, 0, tzinfo=dt.timezone.utc)

        def __call__(self):
            return self.now

    clock = Clock()
    fail_runtime = FakeEmbedRuntime(fail_times=1, dim=2)
    pool = StageWorkerPool(
        settings, llm=FakeLLM(), runtime=fail_runtime, clock=clock, worker_id="w1",
    )
    summary = pool.run_once()
    assert summary["succeeded"] == 6 and summary["failed"] == 0, summary
    conn = db.connect(settings.db_path)
    try:
        stages = [dict(r) for r in conn.execute("SELECT * FROM analysis_stage_runs")]
        emb = next(s for s in stages if s["stage"] == "embedding")
        assert emb["status"] == "retryable" and emb["error_category"] == "internal"
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0] == 1
    finally:
        conn.close()
    health = backfill_embeddings.embedding_health(
        settings, runtime=FakeEmbedRuntime(dim=2)
    )
    assert health["total"] == 1 and health["covered"] == 0 and health["backlog"] == 1
    assert health["stage_retryable"] == 1 and health["state"] == "updating"
    clock.now += dt.timedelta(seconds=60)
    working_runtime = FakeEmbedRuntime(dim=2)
    pool2 = StageWorkerPool(
        settings, llm=FakeLLM(), runtime=working_runtime, clock=clock, worker_id="w2",
    )
    summary2 = pool2.run_once()
    assert summary2["succeeded"] >= 1
    assert working_runtime.calls == 1
    conn = db.connect(settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM article_embeddings").fetchone()[0] == 1
        row = dict(conn.execute(
            "SELECT status FROM analysis_stage_runs WHERE stage='embedding'"
        ).fetchone())
        assert row["status"] == "succeeded"
    finally:
        conn.close()
    health2 = backfill_embeddings.embedding_health(
        settings, runtime=FakeEmbedRuntime(dim=2)
    )
    assert health2["covered"] == 1 and health2["backlog"] == 0 and health2["state"] == "ready"
    assert health2["stage_retryable"] == 0


def test_embedding_health_endpoint_and_cli(tmp_path, monkeypatch, capsys):
    settings = _settings(tmp_path, monkeypatch)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _seed_article(conn, "h1", title="标题", body="正文")
    finally:
        conn.close()
    monkeypatch.setenv("INSIGHT_API_KEY", "")
    monkeypatch.setenv("INSIGHT_REQUIRE_AUTH", "0")
    app = create_app(settings)
    with TestClient(app) as client:
        resp = client.get("/v1/stats/embeddings")
        assert resp.status_code == 200
        data = resp.json()["data"]
        assert data["total"] == 1 and data["backlog"] == 1
        health = client.get("/v1/health/details").json()["data"]
        assert health["embedding"]["backlog"] == 1
        assert "h1" not in resp.text
    from app import __main__ as cli

    monkeypatch.setattr("sys.argv", ["news-insight", "embedding-health"])
    rc = cli.main()
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["total"] == 1 and out["backlog"] == 1

def test_recovery_disabled_and_attempt_cap_do_not_auto_resume(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch, job_auto_recovery_enabled=False)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "INSERT INTO analysis_jobs (id,status,payload,error,created_at,retry_after_at,"
            " error_category, recovery_attempts) VALUES (?,?,?,?,?,?,?,?)",
            ("paused-cap", "queued", json.dumps({"limit": 1, "force": False, "concurrency": None}),
             "LLMCircuitOpen: circuit", "2026-12-31 07:10:38",
             "2026-01-01T00:00:00.000Z", "circuit_open", 2),
        )
        conn.commit()
    finally:
        conn.close()
    calls = {"n": 0}
    monkeypatch.setattr(
        jobs_mod, "analyze_batch",
        lambda *a, **k: calls.__setitem__("n", calls["n"] + 1) or {"analyzed": 0, "errors": 0},
    )
    manager = jobs_mod.JobManager(settings)
    try:
        disabled = manager.recover_due_jobs()
        assert disabled["enabled"] is False and disabled["recovered"] == 0
        assert calls["n"] == 0
    finally:
        manager.shutdown()
    capped_settings = replace(settings, job_auto_recovery_enabled=True, job_recovery_max_attempts=2)
    capped = jobs_mod.JobManager(capped_settings)
    try:
        assert capped.recover_due_jobs()["recovered"] == 0
        assert calls["n"] == 0
        conn = db.connect(settings.db_path)
        try:
            job = db.get_analysis_job(conn, "paused-cap")
            assert job["status"] == "queued" and job["error_category"] == "circuit_open"
        finally:
            conn.close()
        view = jobs_mod.job_recovery_view(job, capped_settings)
        assert view["next_action"] == "manual_resume"
        assert view["resume_available"] is True and view["auto_resume"] is False
        # Explicit admin resume remains available after the auto cap.
        capped.resume("paused-cap")
        deadline = time.time() + 10
        while time.time() < deadline:
            conn = db.connect(settings.db_path)
            try:
                status = conn.execute(
                    "SELECT status FROM analysis_jobs WHERE id=?", ("paused-cap",)
                ).fetchone()[0]
            finally:
                conn.close()
            if status == "succeeded":
                break
            time.sleep(0.05)
        assert status == "succeeded" and calls["n"] == 1
    finally:
        capped.shutdown()


# --- 7. WP1 review fixes (M1/M2/S1-S5) ------------------------------------------------

def _insert_paused_job(settings, job_id: str, *, attempts: int = 0, retry_after: str | None = None):
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "INSERT INTO analysis_jobs (id,status,payload,error,created_at,started_at,"
            " heartbeat_at, retry_after_at, error_category, recovery_attempts)"
            " VALUES (?,?,?,?,?,?,?,?,?,?)",
            (
                job_id, "queued",
                json.dumps({"limit": 1, "force": False, "concurrency": None}),
                "LLMCircuitOpen: circuit open", "2026-12-31 07:10:38",
                "2026-12-31 07:10:38", "2026-12-31T07:18:44.876Z",
                retry_after or "2026-01-01T00:00:00.000Z",
                "circuit_open", int(attempts),
            ),
        )
        conn.commit()
    finally:
        conn.close()


def test_recovered_job_holds_analyze_lock_until_completion_and_blocks_others(tmp_path, monkeypatch):
    settings = _settings(
        tmp_path, monkeypatch, job_auto_recovery_enabled=True,
        job_recovery_interval_seconds=3600, job_recovery_max_attempts=3,
    )
    _insert_paused_job(settings, "paused-lock")
    started = threading.Event()
    release = threading.Event()
    calls = {"n": 0}

    def blocking(*_a, **_k):
        calls["n"] += 1
        started.set()
        release.wait(10)
        return {"analyzed": 0, "errors": 0}

    monkeypatch.setattr(jobs_mod, "analyze_batch", blocking)
    manager = jobs_mod.JobManager(settings)
    other = ProcessFileLock(data_dir=settings.data_dir)
    try:
        outcome = manager.recover_due_jobs()
        assert outcome["enabled"] is True and outcome["recovered"] == 1, outcome
        assert started.wait(5), "recovered analyze_batch did not start"
        # M1: while the recovered job is running the global analyze lock must
        # remain held (an independent lock object cannot acquire it).
        assert other.acquire(blocking=False) is False
        # A concurrent recovery probe must report busy and not launch a second run.
        second = jobs_mod.JobManager(settings)
        try:
            busy = second.recover_due_jobs()
            assert busy["reason"] == "busy" and busy["recovered"] == 0
        finally:
            second.shutdown()
        # Concurrent manual resume of the same (now active) job must be rejected.
        with pytest.raises((ValueError, RuntimeError)):
            manager.resume("paused-lock")
        assert calls["n"] == 1
        release.set()
        deadline = time.time() + 10
        status = None
        while time.time() < deadline:
            conn = db.connect(settings.db_path)
            try:
                status = conn.execute(
                    "SELECT status FROM analysis_jobs WHERE id=?", ("paused-lock",)
                ).fetchone()[0]
            finally:
                conn.close()
            if status == "succeeded":
                break
            time.sleep(0.05)
        assert status == "succeeded", status
        assert calls["n"] == 1
        # After completion the lock is acquirable exactly once (no stale/double release).
        # Terminal status is committed just before _run()'s finally releases the
        # lock, so an immediate non-blocking probe can legitimately race the
        # worker thread on a loaded runner; wait briefly for the release.
        probe = ProcessFileLock(data_dir=settings.data_dir)
        acquired = False
        try:
            lock_deadline = time.time() + 5
            while time.time() < lock_deadline:
                if probe.acquire(blocking=False):
                    acquired = True
                    break
                time.sleep(0.02)
            assert acquired is True
        finally:
            if acquired:
                probe.release()
        assert manager._lock.acquire(blocking=False) is True
        manager._lock.release()
        conn = db.connect(settings.db_path)
        try:
            row = conn.execute(
                "SELECT recovery_attempts FROM analysis_jobs WHERE id=?", ("paused-lock",)
            ).fetchone()
            assert int(row[0]) == 1
        finally:
            conn.close()
    finally:
        release.set()
        other.release()
        manager.shutdown()


def test_resume_when_analyze_lock_busy_keeps_paused_and_api_returns_409(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch, job_auto_recovery_enabled=False)
    _insert_paused_job(settings, "paused-busy", retry_after="2026-12-31T07:19:44.000Z")
    calls = {"n": 0}
    monkeypatch.setattr(
        jobs_mod, "analyze_batch",
        lambda *a, **k: calls.__setitem__("n", calls["n"] + 1) or {"analyzed": 0, "errors": 0},
    )
    blocker = ProcessFileLock(data_dir=settings.data_dir)
    assert blocker.acquire(blocking=False) is True
    try:
        manager = jobs_mod.JobManager(settings)
        try:
            with pytest.raises(RuntimeError):
                manager.resume("paused-busy")
            assert calls["n"] == 0
        finally:
            manager.shutdown()
        conn = db.connect(settings.db_path)
        try:
            job = db.get_analysis_job(conn, "paused-busy")
            assert job["status"] == "queued"
            assert job["error_category"] == "circuit_open"
            assert str(job["error"]).startswith("LLMCircuitOpen")
            assert job["retry_after_at"] == "2026-12-31T07:19:44.000Z"
            assert job["finished_at"] is None
        finally:
            conn.close()
        monkeypatch.setenv("INSIGHT_API_KEY", "")
        monkeypatch.setenv("INSIGHT_REQUIRE_AUTH", "0")
        app = create_app(settings)
        with TestClient(app) as client:
            resp = client.post("/v1/jobs/paused-busy/resume")
            assert resp.status_code == 409
            conn = db.connect(settings.db_path)
            try:
                job = db.get_analysis_job(conn, "paused-busy")
                assert job["status"] == "queued" and job["error_category"] == "circuit_open"
                assert job["retry_after_at"] == "2026-12-31T07:19:44.000Z"
            finally:
                conn.close()
            assert calls["n"] == 0
    finally:
        blocker.release()
    manager = jobs_mod.JobManager(settings)
    try:
        resumed = manager.resume("paused-busy")
        assert resumed["id"] == "paused-busy"
        deadline = time.time() + 10
        status = None
        while time.time() < deadline:
            conn = db.connect(settings.db_path)
            try:
                status = conn.execute(
                    "SELECT status FROM analysis_jobs WHERE id=?", ("paused-busy",)
                ).fetchone()[0]
            finally:
                conn.close()
            if status == "succeeded":
                break
            time.sleep(0.05)
        assert status == "succeeded" and calls["n"] == 1
    finally:
        manager.shutdown()


@pytest.mark.parametrize("pause_delay", [0.0, 0.6])
def test_parallel_pause_persists_completed_results_and_does_not_rebill(tmp_path, monkeypatch, pause_delay):
    settings = _live_settings(tmp_path, monkeypatch, embedding_dim=2)
    db.init_db(settings.db_path)
    llm_client = LLMClient(settings)
    llm_client._client = _FakeHttp(ALL_STAGE_PAYLOAD)
    monkeypatch.setattr(pipeline_mod, "LLMClient", lambda _s: llm_client)
    articles = [_news_article("b1" + "0" * 30), _news_article("b2" + "0" * 30)]

    class FakeNewsClient:
        def __init__(self, _s):
            pass

        def list_articles(self, limit, offset=0):
            return list(articles)[offset:offset + limit], "live"

        def hydrate_bodies(self, items, _mode):
            return list(items)

        def close(self):
            pass

    monkeypatch.setattr(pipeline_mod, "NewsClient", FakeNewsClient)
    real_analyze_one = pipeline_mod._analyze_one
    calls: dict[str, int] = {}
    real_calls: dict[str, int] = {}
    allow_second = {"ok": False}

    def wrapper(settings, llm, tags, schemas, art, categories=(), industries=(), **kwargs):
        calls[art.id] = calls.get(art.id, 0) + 1
        if art.id == articles[1].id and not allow_second["ok"]:
            time.sleep(pause_delay)
            raise LLMCircuitOpen("circuit open", status="circuit_open")
        if art.id == articles[0].id:
            time.sleep(0.4)
        real_calls[art.id] = real_calls.get(art.id, 0) + 1
        return real_analyze_one(
            settings, llm, tags, schemas, art, categories, industries, **kwargs
        )

    monkeypatch.setattr(pipeline_mod, "_analyze_one", wrapper)
    fake_runtime = FakeEmbedRuntime(dim=2)
    model_runtime.set_active_runtime(fake_runtime)
    try:
        with pytest.raises(LLMPauseError):
            pipeline_mod.analyze_batch(settings, limit=2, concurrency=2)
        conn = db.connect(settings.db_path)
        try:
            analyzed = [r["article_id"] for r in conn.execute("SELECT article_id FROM analyzed_articles")]
            assert analyzed == [articles[0].id], analyzed
            a1_ref = telemetry.pseudonym(articles[0].id)
            a1_attempts = conn.execute(
                "SELECT COUNT(*) FROM llm_attempts WHERE article_ref=? AND status='success'",
                (a1_ref,),
            ).fetchone()[0]
            assert a1_attempts > 0
            run = dict(conn.execute("SELECT * FROM runs ORDER BY id DESC LIMIT 1").fetchone())
            assert run["analyzed"] == 1 and run["errors"] >= 1
            assert conn.execute("SELECT COUNT(*) FROM article_embeddings").fetchone()[0] == 1
        finally:
            conn.close()
        assert real_calls.get(articles[0].id) == 1
        assert articles[1].id not in real_calls
        allow_second["ok"] = True
        result = pipeline_mod.analyze_batch(settings, limit=2, concurrency=2)
        assert result["analyzed"] == 1 and result["skipped"] == 1, result
        conn = db.connect(settings.db_path)
        try:
            analyzed = sorted(r["article_id"] for r in conn.execute("SELECT article_id FROM analyzed_articles"))
            assert analyzed == sorted([articles[0].id, articles[1].id])
            a1_ref = telemetry.pseudonym(articles[0].id)
            assert conn.execute(
                "SELECT COUNT(*) FROM llm_attempts WHERE article_ref=? AND status='success'",
                (a1_ref,),
            ).fetchone()[0] == a1_attempts
            assert conn.execute("SELECT COUNT(*) FROM article_embeddings").fetchone()[0] == 2
        finally:
            conn.close()
        assert real_calls.get(articles[0].id) == 1
        assert real_calls.get(articles[1].id) == 1
    finally:
        model_runtime.set_active_runtime(None)
        llm_client.close()


def test_embedding_health_and_dry_run_missing_db_is_readonly_and_structured(tmp_path, monkeypatch, capsys):
    base = _settings(tmp_path, monkeypatch)
    missing_dir = tmp_path / "missing" / "nested"
    settings = replace(base, data_dir=missing_dir)
    runtime = FakeEmbedRuntime()
    health = backfill_embeddings.embedding_health(settings, runtime=runtime)
    assert health["state"] == "unavailable"
    assert health["database_available"] is False
    assert health["error_code"] == "database_missing"
    assert not settings.db_path.exists() and not missing_dir.exists()
    dry = backfill_embeddings.compensate_embeddings(settings, dry_run=True, runtime=runtime)
    assert dry["status"] == "unavailable"
    assert dry["unavailable_reason"] == "database_missing"
    assert dry["dry_run"] is True
    assert not settings.db_path.exists() and not missing_dir.exists()
    # Uninitialized existing DB is also read-only and does not get modified.
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()
    empty_settings = replace(base, data_dir=empty_dir)
    sqlite3.connect(empty_settings.db_path).close()
    stat_before = (os.stat(empty_settings.db_path).st_size, os.stat(empty_settings.db_path).st_mtime_ns)
    empty_health = backfill_embeddings.embedding_health(empty_settings, runtime=runtime)
    assert empty_health["state"] == "unavailable"
    assert empty_health["error_code"] == "database_uninitialized"
    empty_dry = backfill_embeddings.compensate_embeddings(
        empty_settings, dry_run=True, runtime=runtime
    )
    assert empty_dry["status"] == "unavailable"
    assert empty_dry["unavailable_reason"] == "database_uninitialized"
    assert (os.stat(empty_settings.db_path).st_size, os.stat(empty_settings.db_path).st_mtime_ns) == stat_before
    # CLI does not create the DB and exits with structured output + code 2.
    monkeypatch.setenv("DATA_DIR", str(missing_dir))
    from app import __main__ as cli
    monkeypatch.setattr("sys.argv", ["news-insight", "embedding-health", "--no-probe"])
    assert cli.main() == 2
    out = json.loads(capsys.readouterr().out)
    assert out["database_available"] is False and out["error_code"] == "database_missing"
    assert not missing_dir.exists()
    monkeypatch.setattr("sys.argv", ["news-insight", "backfill-embeddings", "--dry-run"])
    assert cli.main() == 2
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "unavailable" and out["unavailable_reason"] == "database_missing"
    assert not missing_dir.exists()
    # Direct backfill_embeddings() failure is structured too.
    disabled = replace(base, embedding_backend="none")
    direct = backfill_embeddings.backfill_embeddings(disabled, limit=1)
    assert direct["status"] == "unavailable"
    assert direct["unavailable_reason"] == "embedding_backend_disabled"
    assert direct["embedded"] == 0 and direct["remaining"] == -1


def test_concurrent_embedding_success_then_slow_failure_leaves_no_stale_retryable_state(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _seed_article(conn, "race1", title="并发标题", body="并发正文")
    finally:
        conn.close()
    now = dt.datetime(2026, 12, 31, 8, 0, tzinfo=dt.timezone.utc)
    started = threading.Event()
    b_done = threading.Event()

    class SlowFailRuntime(FakeEmbedRuntime):
        def embed_texts(self, texts):
            started.set()
            assert b_done.wait(5)
            raise RuntimeError("slow failure")

    slow = SlowFailRuntime()
    good = FakeEmbedRuntime()
    results: list[dict] = []

    def run_slow():
        results.append(backfill_embeddings.compensate_embeddings(
            settings, runtime=slow, limit=10, batch=1, now=now,
        ))

    thread = threading.Thread(target=run_slow)
    thread.start()
    try:
        assert started.wait(5)
        success = backfill_embeddings.compensate_embeddings(
            settings, runtime=good, limit=10, batch=1, now=now,
        )
        assert success["embedded"] == 1 and success["remaining"] == 0
        b_done.set()
        thread.join(10)
        assert not thread.is_alive()
        assert results and results[0]["failed"] == 1
        conn = db.connect(settings.db_path)
        try:
            assert conn.execute("SELECT COUNT(*) FROM article_embeddings").fetchone()[0] == 1
            assert conn.execute("SELECT COUNT(*) FROM embedding_backfill_state").fetchone()[0] == 0
        finally:
            conn.close()
        health = backfill_embeddings.embedding_health(settings, runtime=FakeEmbedRuntime())
        assert health["state"] == "ready"
        assert health["backlog"] == 0 and health["retryable"] == 0
        # Defensive summary: even a legacy/forced stale state row must not keep
        # health/search in updating once a valid embedding exists.
        conn = db.connect(settings.db_path)
        try:
            db.record_embedding_failure(
                conn, article_id="race1", model=settings.local_embed_model,
                preprocess_version=settings.embedding_preprocess_version,
                content_hash="", hash_version="", error_category="forced_stale",
                retry_after_at="2026-12-31T09:00:00.000Z", text_hash="", commit=True,
            )
        finally:
            conn.close()
        health2 = backfill_embeddings.embedding_health(settings, runtime=FakeEmbedRuntime())
        assert health2["state"] == "ready" and health2["backlog"] == 0
        assert health2["retryable"] == 0
    finally:
        b_done.set()
        thread.join(10)


def test_wp1_env_exposed_in_compose_and_env_example():
    root = Path(__file__).resolve().parents[1]
    compose = (root / "docker-compose.yml").read_text(encoding="utf-8")
    env_example = (root / ".env.example").read_text(encoding="utf-8")
    for key in (
        "EMBEDDING_TAIL_LIMIT", "EMBEDDING_RETRY_MAX_ATTEMPTS",
        "EMBEDDING_RETRY_BASE_SECONDS", "EMBEDDING_RETRY_MAX_SECONDS",
        "JOB_AUTO_RECOVERY_ENABLED", "JOB_RECOVERY_INTERVAL_SECONDS",
        "JOB_RECOVERY_MAX_ATTEMPTS",
    ):
        assert key in compose, f"{key} missing from news-insight docker-compose.yml"
        assert key in env_example, f"{key} missing from .env.example"
