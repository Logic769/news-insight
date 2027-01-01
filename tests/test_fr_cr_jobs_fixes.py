"""Regression tests for CodeRabbit job/LLM/cache/reconcile findings."""

from __future__ import annotations

import copy
import datetime as dt
import json
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

from app import db, ingest, pipeline, reconcile, stage_executors, stage_queue, stage_worker
from app.jobs import JobManager
from app.llm import LLMBudgetExceeded, LLMError
from app.news_client import NewsArticle
from app.settings import load_settings

NOW = dt.datetime(2026, 12, 30, 12, 0, tzinfo=dt.timezone.utc)


def _settings(tmp_path: Path, **overrides):
    base = dict(
        data_dir=tmp_path,
        news_source_mode="live",
        llm_api_key="",
        llm_base_url="https://api.example.test/v1",
        llm_model="test-model",
        api_key="",
        require_auth=False,
        admin_password="",
        stage_queue_mode="enqueue_only",
        embedding_dim=4,
    )
    base.update(overrides)
    return replace(load_settings(), **base)


def _article(article_id: str = "a" * 32, content: str | None = None) -> dict:
    text = content or f"测试正文内容，用于阶段队列作业投影 {article_id}"
    return {
        "id": article_id,
        "source": "src",
        "url": f"https://example.test/{article_id}",
        "title": "测试通知",
        "published_at": "2026-12-30 10:00:00",
        "published_at_utc": "2026-12-30 02:00:00",
        "timezone": "Asia/Shanghai",
        "content": text,
        "raw_content": text,
        "body_html": f"<p>{text}</p>",
        "content_length": len(text),
        "updated_at": "2026-12-30 10:00:05",
    }


def _news_article(article_id: str = "a" * 32, *, body_html: str | None = None) -> NewsArticle:
    text = "某项目申报通知：测试项目，截止2026年12月31日。人工智能方向。"
    return NewsArticle(
        id=article_id,
        source="src",
        url=f"https://example.com/{article_id}",
        title="关于测试项目申报的通知",
        published_at="2026-12-30 10:00:00",
        published_at_utc="2026-12-30 02:00:00",
        timezone="Asia/Shanghai",
        content=text,
        raw_content=text,
        content_length=len(text),
        updated_at="2026-12-30 10:00:05",
        body_html=body_html or "<p>某项目申报通知</p>",
    )


def _create_job(settings, job_id: str, payload=None) -> None:
    conn = db.connect(settings.db_path)
    try:
        db.create_analysis_job(
            conn,
            job_id=job_id,
            payload=payload or {"limit": 1, "force": False, "concurrency": None},
        )
    finally:
        conn.close()


def _ingest_event(settings, article: dict, event_id: str, *, namespace: str = "news") -> dict:
    ev = ingest.build_reconcile_event(
        namespace=namespace, article=article, event_id=event_id, origin="test"
    )
    conn = db.connect(settings.db_path)
    try:
        ingest.ingest_batch(conn, settings, {"schema_version": 1, "events": [ev]}, namespace=namespace)
    finally:
        conn.close()
    return ev


def test_stage_job_partial_flag_preserved_after_stage_refresh(tmp_path, monkeypatch):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    _create_job(settings, "partial-job")
    import app.jobs as jobs_mod

    monkeypatch.setattr(
        jobs_mod, "_stage_job_articles", lambda _s, _limit: ([_article()], 2, 1)
    )
    manager = JobManager(settings)
    try:
        manager._run_stage_job("partial-job", 2, False, None)
        conn = db.connect(settings.db_path)
        try:
            job = dict(conn.execute("SELECT * FROM analysis_jobs WHERE id='partial-job'").fetchone())
            assert job["status"] in ("queued", "running")
            assert int(job["partial"]) == 1
            assert int(job["enqueue_complete"]) == 1
            summary = json.loads(job["result"])
            assert summary["scanned"] == 2 and summary["errors"] == 1
            run_id = int(job["analysis_run_id"])
            conn.execute(
                "UPDATE analysis_stage_runs SET status='succeeded', finished_at=updated_at"
                " WHERE analysis_run_id=?",
                (run_id,),
            )
            conn.commit()
            stage_queue.refresh_run_status(conn, run_id)
            done = dict(conn.execute("SELECT * FROM analysis_jobs WHERE id='partial-job'").fetchone())
            assert done["status"] == "succeeded"
            assert int(done["partial"]) == 1
        finally:
            conn.close()
    finally:
        manager.shutdown()


def test_enqueue_marker_prevents_premature_job_terminal(tmp_path, monkeypatch):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    _create_job(settings, "chunk-job", {"limit": 101, "force": False, "concurrency": None})
    articles = [_article(f"{i:032x}") for i in range(101)]
    import app.jobs as jobs_mod

    monkeypatch.setattr(
        jobs_mod, "_stage_job_articles", lambda _s, _limit: (articles, 101, 0)
    )
    original_ingest = ingest.ingest_batch
    seen = {"chunks": 0, "after_first": None, "after_second": None}

    def _wrapped_ingest(conn, settings_, payload, **kwargs):
        result = original_ingest(conn, settings_, payload, **kwargs)
        seen["chunks"] += 1
        worker_conn = db.connect(settings.db_path)
        try:
            run_row = worker_conn.execute(
                "SELECT analysis_run_id FROM analysis_jobs WHERE id='chunk-job'"
            ).fetchone()
            rid = int(run_row["analysis_run_id"])
            worker_conn.execute(
                "UPDATE analysis_stage_runs SET status='succeeded', finished_at=updated_at"
                " WHERE analysis_run_id=?",
                (rid,),
            )
            worker_conn.commit()
            stage_queue.refresh_run_status(worker_conn, rid)
            status_now = worker_conn.execute(
                "SELECT status FROM analysis_jobs WHERE id='chunk-job'"
            ).fetchone()[0]
            if seen["chunks"] == 1:
                seen["after_first"] = status_now
            else:
                seen["after_second"] = status_now
        finally:
            worker_conn.close()
        return result

    monkeypatch.setattr(ingest, "ingest_batch", _wrapped_ingest)
    manager = JobManager(settings)
    try:
        manager._run_stage_job("chunk-job", 101, False, None)
        assert seen["chunks"] == 2
        assert seen["after_first"] in ("queued", "running") and seen["after_first"] != "succeeded"
        assert seen["after_second"] in ("queued", "running") and seen["after_second"] != "succeeded"
        conn = db.connect(settings.db_path)
        try:
            job = dict(conn.execute("SELECT * FROM analysis_jobs WHERE id='chunk-job'").fetchone())
            assert job["status"] == "succeeded"
            assert int(job["enqueue_complete"]) == 1
            assert conn.execute("SELECT COUNT(*) FROM analysis_stage_runs").fetchone()[0] == 101 * len(ingest.ALL_STAGES)
        finally:
            conn.close()
    finally:
        manager.shutdown()


def test_force_job_requeues_existing_degraded_generation(tmp_path, monkeypatch):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    art = _article()
    import app.jobs as jobs_mod

    monkeypatch.setattr(jobs_mod, "_stage_job_articles", lambda _s, _limit: ([art], 1, 0))
    manager = JobManager(settings)
    try:
        _create_job(settings, "force-j1")
        manager._run_stage_job("force-j1", 1, False, None)
        versions = ingest.stage_versions(settings)
        av = ingest.analysis_version_for(versions)
        ev = ingest.build_reconcile_event(namespace="news", article=art, origin="job")
        conn = db.connect(settings.db_path)
        try:
            run1 = int(conn.execute(
                "SELECT analysis_run_id FROM analysis_jobs WHERE id='force-j1'"
            ).fetchone()[0])
            conn.execute(
                "UPDATE analysis_stage_runs SET status='succeeded', engine='rules', degraded=1,"
                " finished_at=updated_at WHERE analysis_run_id=?",
                (run1,),
            )
            conn.execute(
                "INSERT OR REPLACE INTO analyzed_articles (article_id, source, url, title,"
                " content_length, analyzed_at, content_hash, hash_version, analysis_version,"
                " analysis_state, source_updated_at, ingested_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (art["id"], "src", art["url"], art["title"], art["content_length"],
                 "2026-12-30 11:00:00", ev["content_hash"], ev["hash_version"], av,
                 "degraded", "2026-12-30 10:00:05", "2026-12-30T10:10:00.000Z"),
            )
            conn.commit()
            stage_queue.refresh_run_status(conn, run1)
            assert conn.execute(
                "SELECT status FROM analysis_jobs WHERE id='force-j1'"
            ).fetchone()[0] == "succeeded"
        finally:
            conn.close()
        # force=False still reuses the completed generation (no rerun/rebill).
        _create_job(settings, "force-j2")
        manager._run_stage_job("force-j2", 1, False, None)
        conn = db.connect(settings.db_path)
        try:
            assert conn.execute(
                "SELECT status FROM analysis_jobs WHERE id='force-j2'"
            ).fetchone()[0] == "succeeded"
            assert conn.execute(
                "SELECT COUNT(*) FROM analysis_stage_runs WHERE status='succeeded'"
            ).fetchone()[0] == len(ingest.ALL_STAGES)
        finally:
            conn.close()
        # force=True requeues the existing stage rows instead of returning duplicate.
        _create_job(settings, "force-j3")
        manager._run_stage_job("force-j3", 1, True, None)
        conn = db.connect(settings.db_path)
        try:
            job3 = dict(conn.execute("SELECT * FROM analysis_jobs WHERE id='force-j3'").fetchone())
            assert job3["status"] in ("queued", "running")
            rows = [dict(r) for r in conn.execute(
                "SELECT stage, status, engine, degraded, analysis_run_id FROM analysis_stage_runs"
            )]
            assert len(rows) == len(ingest.ALL_STAGES)
            assert all(r["status"] == "queued" for r in rows)
            assert all(r["engine"] is None and int(r["degraded"]) == 0 for r in rows)
            assert all(int(r["analysis_run_id"]) == int(job3["analysis_run_id"]) for r in rows)
            state = conn.execute(
                "SELECT analysis_state FROM analyzed_articles WHERE article_id=?", (art["id"],)
            ).fetchone()[0]
            assert state == "refreshing"
            run3 = int(job3["analysis_run_id"])
            conn.execute(
                "UPDATE analysis_stage_runs SET status='succeeded', engine='llm', degraded=0,"
                " finished_at=updated_at WHERE analysis_run_id=?",
                (run3,),
            )
            conn.commit()
            stage_queue.refresh_run_status(conn, run3)
            assert conn.execute(
                "SELECT status FROM analysis_jobs WHERE id='force-j3'"
            ).fetchone()[0] == "succeeded"
        finally:
            conn.close()
    finally:
        manager.shutdown()


def test_cancel_during_stage_fetch_prevents_new_stages(tmp_path, monkeypatch):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    _create_job(settings, "cancel-job")
    manager = JobManager(settings)
    import app.jobs as jobs_mod

    def _fetch_then_cancel(_settings, _limit):
        manager.cancel("cancel-job")
        return ([_article()], 1, 0)

    monkeypatch.setattr(jobs_mod, "_stage_job_articles", _fetch_then_cancel)
    try:
        manager._run_stage_job("cancel-job", 1, False, None)
        conn = db.connect(settings.db_path)
        try:
            job = dict(conn.execute("SELECT * FROM analysis_jobs WHERE id='cancel-job'").fetchone())
            assert job["status"] == "cancelled"
            assert conn.execute("SELECT COUNT(*) FROM analysis_stage_runs").fetchone()[0] == 0
            assert conn.execute("SELECT COUNT(*) FROM ingest_events").fetchone()[0] == 0
        finally:
            conn.close()
    finally:
        manager.shutdown()


def test_partial_overlap_job_waits_for_all_runs_and_cancel_preserves_shared(tmp_path, monkeypatch):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    import app.jobs as jobs_mod

    art_a = _article("a" * 32, content="A 文章正文内容")
    art_b = _article("b" * 32, content="B 文章正文内容")
    manager = JobManager(settings)
    try:
        _create_job(settings, "overlap-j1", {"limit": 1, "force": False, "concurrency": None})
        monkeypatch.setattr(
            jobs_mod, "_stage_job_articles", lambda _s, _limit: ([art_a], 1, 0)
        )
        manager._run_stage_job("overlap-j1", 1, False, None)
        conn = db.connect(settings.db_path)
        try:
            run1 = int(conn.execute(
                "SELECT analysis_run_id FROM analysis_jobs WHERE id='overlap-j1'"
            ).fetchone()[0])
        finally:
            conn.close()
        _create_job(settings, "overlap-j2", {"limit": 2, "force": False, "concurrency": None})
        monkeypatch.setattr(
            jobs_mod, "_stage_job_articles", lambda _s, _limit: ([art_a, art_b], 2, 0)
        )
        manager._run_stage_job("overlap-j2", 2, False, None)
        conn = db.connect(settings.db_path)
        try:
            job2 = dict(conn.execute("SELECT * FROM analysis_jobs WHERE id='overlap-j2'").fetchone())
            run2 = int(job2["analysis_run_id"])
            assert run2 != run1 and job2["status"] in ("queued", "running")
            links = {
                int(r[0])
                for r in conn.execute(
                    "SELECT analysis_run_id FROM analysis_job_runs WHERE job_id='overlap-j2'"
                )
            }
            assert {run1, run2} <= links
            assert conn.execute(
                "SELECT COUNT(*) FROM analysis_stage_runs WHERE analysis_run_id=?", (run1,)
            ).fetchone()[0] >= 6
            assert conn.execute(
                "SELECT COUNT(*) FROM analysis_stage_runs WHERE analysis_run_id=?", (run2,)
            ).fetchone()[0] >= 6
        finally:
            conn.close()
        manager.cancel("overlap-j1")
        conn = db.connect(settings.db_path)
        try:
            assert conn.execute(
                "SELECT status FROM analysis_jobs WHERE id='overlap-j1'"
            ).fetchone()[0] == "cancelled"
            run1_status = conn.execute(
                "SELECT status FROM analysis_runs WHERE id=?", (run1,)
            ).fetchone()[0]
            assert run1_status in ("queued", "running")
            a_statuses = {
                str(r[0])
                for r in conn.execute(
                    "SELECT status FROM analysis_stage_runs WHERE analysis_run_id=?", (run1,)
                )
            }
            assert "cancelled" not in a_statuses
            for rid in (run1, run2):
                conn.execute(
                    "UPDATE analysis_stage_runs SET status='succeeded', finished_at=updated_at"
                    " WHERE analysis_run_id=?",
                    (rid,),
                )
            conn.commit()
            stage_queue.refresh_run_status(conn, run1)
            stage_queue.refresh_run_status(conn, run2)
            assert conn.execute(
                "SELECT status FROM analysis_jobs WHERE id='overlap-j2'"
            ).fetchone()[0] == "succeeded"
        finally:
            conn.close()
    finally:
        manager.shutdown()


def test_cancelled_job_not_overwritten_by_late_success_failure_or_pause(tmp_path, monkeypatch):
    settings = _settings(tmp_path, stage_queue_mode="off")
    db.init_db(settings.db_path)
    manager = JobManager(settings)
    try:
        _create_job(settings, "race-ok")
        conn = db.connect(settings.db_path)
        try:
            run_id = db.create_analysis_run(
                conn, trigger="job", job_id="race-ok", namespace="news",
                mode="job", status="queued", commit=False,
            )
            conn.execute(
                "UPDATE analysis_jobs SET analysis_run_id=? WHERE id='race-ok'", (run_id,)
            )
            conn.commit()
        finally:
            conn.close()
        import app.jobs as jobs_mod

        def _analyze_then_cancel(_settings, *, limit, force, concurrency):
            manager.cancel("race-ok")
            return {"errors": 0, "analyzed": 1}

        monkeypatch.setattr(jobs_mod, "analyze_batch", _analyze_then_cancel)
        manager._run_job("race-ok", 1, False, None)
        conn = db.connect(settings.db_path)
        try:
            assert conn.execute(
                "SELECT status FROM analysis_jobs WHERE id='race-ok'"
            ).fetchone()[0] == "cancelled"
            assert conn.execute(
                "SELECT status FROM analysis_runs WHERE id=?", (run_id,)
            ).fetchone()[0] == "cancelled"
        finally:
            conn.close()
        for job_id in ("race-fail", "race-pause"):
            _create_job(settings, job_id)
        manager.cancel("race-fail")
        manager.cancel("race-pause")
        manager._finish_failed("race-fail", RuntimeError("boom"))
        manager._pause_for_llm("race-pause", LLMBudgetExceeded("budget exceeded"))
        conn = db.connect(settings.db_path)
        try:
            for job_id in ("race-fail", "race-pause"):
                row = dict(conn.execute(
                    "SELECT status, error_category FROM analysis_jobs WHERE id=?", (job_id,)
                ).fetchone())
                assert row["status"] == "cancelled", row
        finally:
            conn.close()
    finally:
        manager.shutdown()


def test_5xx_failure_conversions_preserve_retry_after(tmp_path):
    settings = _settings(tmp_path, llm_api_key="sk-test")
    exc = LLMError("LLM 返回 503", status="5xx", http_status=503, retry_after=60.0)
    state = SimpleNamespace(
        attempts=2, duration_ms=10, engine="rules", last_status="5xx",
        retry_after=60.0, last_http_status=503, last_error="LLM 返回 503",
    )
    llm = SimpleNamespace(available=True)
    direct = stage_executors._exception_category(exc, state, settings, llm)
    assert direct.category == "server_error" and direct.retry_after_seconds == 60.0
    fallback = stage_executors._provider_failure_from_state(state, settings, llm)
    assert fallback is not None
    assert fallback.category == "server_error" and fallback.retry_after_seconds == 60.0
    worker = stage_worker._classify_unexpected(exc)
    assert worker.category == "server_error" and worker.retry_after_seconds == 60.0


def test_legacy_cache_key_tracks_llm_endpoint_without_credentials(tmp_path):
    base = _settings(
        tmp_path,
        llm_api_key="sk-secret-result-key",
        llm_model="same-model",
        stage_cache_enabled=True,
        stage_queue_mode="off",
    )
    s_a = replace(
        base, llm_base_url="https://user:pass@llm-a.example:8443/v1?api_key=leak-secret"
    )
    s_b = replace(base, llm_base_url="https://llm-b.example:8443/v1")
    s_a_same = replace(base, llm_base_url="https://llm-a.example:8443/v1/")
    db.init_db(base.db_path)
    art = _news_article()
    ctx_a = pipeline._LegacyStageCache(s_a, "news")
    ctx_a_same = pipeline._LegacyStageCache(s_a_same, "news")
    ctx_b = pipeline._LegacyStageCache(s_b, "news")
    inputs = ctx_a.article_inputs(art)
    key_a = ctx_a.make_key("classify", inputs, article_id=art.id, source=art.source)
    key_a_same = ctx_a_same.make_key("classify", inputs, article_id=art.id, source=art.source)
    key_b = ctx_b.make_key("classify", inputs, article_id=art.id, source=art.source)
    assert key_a.cache_key == key_a_same.cache_key
    assert key_a.cache_key != key_b.cache_key
    assert key_a.config_hash != key_b.config_hash
    assert "leak-secret" not in key_a.config_hash
    assert "pass" not in key_a.config_hash and "user" not in key_a.config_hash


class _FakeLLM:
    RESPONSES = {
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

    def __init__(self, settings):
        self.settings = settings
        self.available = True
        self.calls: list[str] = []
        self.extract_prompts: list[str] = []

    def chat_json(self, system: str, user: str, *, retries: int = 2) -> dict:
        from app import telemetry

        stage = telemetry.current_context().get("stage") or "unknown"
        self.calls.append(stage)
        if stage == "extract":
            self.extract_prompts.append(user)
        return copy.deepcopy(self.RESPONSES.get(stage, {}))

    def close(self) -> None:
        pass


class _FakeNewsClient:
    articles: list[NewsArticle] = []

    def __init__(self, settings):
        self.settings = settings

    def list_articles(self, limit, offset=0):
        return list(self.articles[:limit]), "live"

    def hydrate_bodies(self, articles, mode):
        return list(articles)

    def close(self):
        pass


def test_extract_cache_key_tracks_body_html_only_change(tmp_path, monkeypatch):
    settings = _settings(
        tmp_path,
        llm_api_key="sk-test-fake-key",
        llm_model="test-model",
        stage_queue_mode="off",
        stage_cache_enabled=True,
        input_normalize_mode="html",
    )
    import app.pipeline as pipeline_mod

    first_article = _news_article(body_html="<html><body><p>旧 HTML 内容 OLD_ONLY_MARKER</p></body></html>")
    first_llm = _FakeLLM(settings)
    _FakeNewsClient.articles = [first_article]
    monkeypatch.setattr(pipeline_mod, "NewsClient", _FakeNewsClient)
    monkeypatch.setattr(pipeline_mod, "LLMClient", lambda _s: first_llm)
    first = pipeline_mod.analyze_batch(settings, limit=1, concurrency=1)
    assert first["analyzed"] == 1 and first["errors"] == 0
    assert "extract" in first_llm.calls

    second_article = _news_article(body_html="<html><body><p>新 HTML 内容 NEW_ONLY_MARKER</p></body></html>")
    second_llm = _FakeLLM(settings)
    _FakeNewsClient.articles = [second_article]
    monkeypatch.setattr(pipeline_mod, "LLMClient", lambda _s: second_llm)
    second = pipeline_mod.analyze_batch(settings, limit=1, force=True, concurrency=1)
    assert second["analyzed"] == 1 and second["errors"] == 0
    assert "extract" in second_llm.calls
    assert "classify" not in second_llm.calls
    assert any("NEW_ONLY_MARKER" in prompt for prompt in second_llm.extract_prompts)
    assert all("OLD_ONLY_MARKER" not in prompt for prompt in second_llm.extract_prompts)


def test_compensation_rejects_superseded_event(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    old_art = _article("c" * 32, content="旧版本正文内容 OLD_BODY")
    old_ev = _ingest_event(settings, old_art, "ev-old-generation")
    new_art = _article("c" * 32, content="新版本正文内容 NEW_BODY")
    _ingest_event(settings, new_art, "ev-new-generation")
    conn = db.connect(settings.db_path)
    try:
        result = reconcile.compensate_stages(
            conn, settings, namespace="news", event_ids=[old_ev["event_id"]],
            stages=["embedding"], limit=10, apply=True, now=NOW,
        )
        assert result["written"] == 0 and result["planned"] == 0
        assert any(
            item.get("reason") == "event_superseded" for item in result["missing"]
        )
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=? AND stage='embedding'"
            " AND content_hash=? AND status='queued'",
            ("c" * 32, old_ev["content_hash"]),
        ).fetchone()[0] == 0
    finally:
        conn.close()


def test_stale_embedding_completion_does_not_overwrite_current_vector(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    old_ch = "sha256:" + "1" * 64
    old_hv = "news-analysis-input-v1"
    new_ch = "sha256:" + "2" * 64
    new_hv = "news-analysis-input-v1"
    aid = "d" * 32
    conn = db.connect(settings.db_path)
    try:
        run_id = db.create_analysis_run(
            conn, trigger="test", namespace="news", mode="reconcile", status="queued",
            commit=False,
        )
        now_iso = dt.datetime(2026, 12, 30, 12, 0, tzinfo=dt.timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%S.000Z"
        )
        conn.execute(
            "INSERT INTO analysis_stage_runs (stage_key, namespace, article_id,"
            " content_hash, hash_version, stage, stage_version, analysis_version,"
            " stage_input_hash, status, lease_owner, lease_epoch, analysis_run_id,"
            " updated_at, created_at, queued_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("old-emb-stage", "news", aid, old_ch, old_hv, "embedding", "v1", "av-old",
             "hash-old", "running", "w1", 5, run_id, now_iso, now_iso, now_iso),
        )
        conn.execute(
            "INSERT INTO analyzed_articles (article_id, source, url, title, content_length,"
            " analyzed_at, content_hash, hash_version, analysis_version, analysis_state)"
            " VALUES (?,?,?,?,?,?,?,?,?,?)",
            (aid, "src", f"https://example.test/{aid}", "测试", 10,
             "2026-12-30 11:00:00", new_ch, new_hv, "av-new", "complete"),
        )
        conn.commit()
        db.save_embedding(
            conn, article_id=aid, model="m", dim=4, vector=b"\x00" * 16,
            text_hash="new-text-hash", content_hash=new_ch, hash_version=new_hv,
            created_at=now_iso, preprocess_version="article-embed-v1",
        )
        outcome = stage_queue.complete_stage(
            conn,
            stage_queue.LeaseHandle(stage_key="old-emb-stage", lease_epoch=5, analysis_run_id=run_id),
            worker_id="w1",
            result={"ok": True},
            embedding={
                "model": "m", "dim": 4, "vector": b"\x01" * 16, "text_hash": "old-text-hash",
                "content_hash": old_ch, "hash_version": old_hv,
                "preprocess_version": "article-embed-v1",
            },
            status="succeeded",
            now=NOW,
        )
        assert outcome.get("stale_generation") is True
        assert outcome.get("status") == "skipped"
        emb = conn.execute(
            "SELECT content_hash, text_hash FROM article_embeddings WHERE article_id=?", (aid,)
        ).fetchone()
        assert emb["content_hash"] == new_ch and emb["text_hash"] == "new-text-hash"
        stage = conn.execute(
            "SELECT status, error_category FROM analysis_stage_runs WHERE stage_key='old-emb-stage'"
        ).fetchone()
        assert stage["status"] == "skipped" and stage["error_category"] == "superseded"
    finally:
        conn.close()


def test_compensation_aligns_missing_stage_to_dependency_version_and_rejects_unbuildable(tmp_path):
    settings = _settings(tmp_path, embedding_dim=4)
    db.init_db(settings.db_path)
    aid = "e" * 32
    _ingest_event(settings, _article(aid, content="补偿版本对齐正文"), "ev-align")
    conn = db.connect(settings.db_path)
    try:
        versions = ingest.stage_versions(settings)
        old_av = ingest.analysis_version_for(versions)
        conn.execute(
            "UPDATE analysis_stage_runs SET status='succeeded', finished_at=updated_at"
            " WHERE article_id=?",
            (aid,),
        )
        conn.commit()
        new_settings = replace(settings, embedding_dim=8)
        new_versions = ingest.stage_versions(new_settings)
        assert ingest.analysis_version_for(new_versions) != old_av
        # Delete only relevance; its classify dependency keeps the old generation version.
        conn.execute(
            "DELETE FROM analysis_stage_runs WHERE article_id=? AND stage='relevance'", (aid,)
        )
        conn.commit()
        applied = reconcile.compensate_stages(
            conn, new_settings, namespace="news", article_ids=[aid],
            stages=["relevance"], limit=10, apply=True, now=NOW,
        )
        assert applied["written"] == 1
        item = applied["items"][0]
        assert item["action"] == "enqueue" and item["written"] is True
        row = conn.execute(
            "SELECT analysis_version, status FROM analysis_stage_runs"
            " WHERE article_id=? AND stage='relevance'",
            (aid,),
        ).fetchone()
        assert row["analysis_version"] == old_av and row["status"] == "queued"
        conn.commit()
        claimed = stage_queue.claim_stages(
            conn, worker_id="w-claim", namespace="news", limit=10, now=NOW,
        )
        assert [c["stage"] for c in claimed] == ["relevance"]
        # Missing dependency cannot be built from the selected stages: reject, do not queue.
        conn.execute("UPDATE analysis_stage_runs SET status='succeeded' WHERE stage_key=?", (claimed[0]["stage_key"],))
        conn.commit()
        aid2 = "f" * 32
        _ingest_event(settings, _article(aid2, content="缺少依赖正文内容"), "ev-missing-dep")
        conn.execute("DELETE FROM analysis_stage_runs WHERE article_id=?", (aid2,))
        conn.commit()
        rejected = reconcile.compensate_stages(
            conn, settings, namespace="news", article_ids=[aid2],
            stages=["relevance"], limit=10, apply=True, now=NOW,
        )
        assert rejected["written"] == 0 and rejected["planned"] == 0
        assert rejected["items"][0]["action"] == "reject"
        assert rejected["items"][0]["reason"] == "dependency_missing:classify"
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=?", (aid2,)
        ).fetchone()[0] == 0
    finally:
        conn.close()


def test_compensation_rejects_inconsistent_dependency_versions(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    aid = "1" * 32
    _ingest_event(settings, _article(aid, content="依赖版本不一致正文"), "ev-mismatch")
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "UPDATE analysis_stage_runs SET status='succeeded', finished_at=updated_at"
            " WHERE article_id=?",
            (aid,),
        )
        conn.execute(
            "UPDATE analysis_stage_runs SET analysis_version='av-other'"
            " WHERE article_id=? AND stage='tags'",
            (aid,),
        )
        conn.execute(
            "DELETE FROM analysis_stage_runs WHERE article_id=? AND stage='extract'", (aid,)
        )
        conn.commit()
        result = reconcile.compensate_stages(
            conn, settings, namespace="news", article_ids=[aid],
            stages=["extract"], limit=10, apply=True, now=NOW,
        )
        assert result["written"] == 0 and result["planned"] == 0
        assert result["items"][0]["action"] == "reject"
        assert result["items"][0]["reason"] == "dependency_version_mismatch"
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=? AND stage='extract'",
            (aid,),
        ).fetchone()[0] == 0
    finally:
        conn.close()
