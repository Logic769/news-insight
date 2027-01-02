"""Round-2 CodeRabbit regressions: enqueue recovery, run deps, resume, cache conn, reconcile."""

from __future__ import annotations

import datetime as dt
import json
import sqlite3
import threading
from dataclasses import replace
from pathlib import Path

import pytest

from app import db, ingest, pipeline, reconcile, stage_queue
from app.jobs import JobManager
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
        stage_cache_enabled=True,
        stage_cache_ttl_seconds=60,
    )
    base.update(overrides)
    return replace(load_settings(), **base)


def _article(
    article_id: str = "a" * 32,
    content: str | None = None,
    *updated_at: str,
) -> dict:
    text = content or f"测试正文内容，用于阶段队列作业投影 {article_id}"
    updated = updated_at[0] if updated_at else "2026-12-30 10:00:05"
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
        "updated_at": updated,
    }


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


def _stage_statuses(conn, run_id: int) -> dict[str, str]:
    return {
        str(r["stage"]): str(r["status"])
        for r in conn.execute(
            "SELECT stage, status FROM analysis_stage_runs WHERE analysis_run_id=?",
            (int(run_id),),
        )
    }


def test_interrupted_enqueue_marker_is_marked_failed_not_completed(tmp_path, monkeypatch):
    import app.jobs as jobs_mod

    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    articles = [_article(f"{i:032x}") for i in range(101)]
    _create_job(settings, "crash-job", {"limit": 101, "force": False, "concurrency": None})
    monkeypatch.setattr(
        jobs_mod, "_stage_job_articles", lambda _s, _limit: (articles, 101, 0)
    )
    original_ingest = ingest.ingest_batch
    calls = {"n": 0}

    def _crash_after_first_chunk(conn, settings_, payload, **kwargs):
        result = original_ingest(conn, settings_, payload, **kwargs)
        calls["n"] += 1
        if calls["n"] == 1:
            raise KeyboardInterrupt("simulated process exit before second chunk")
        return result

    monkeypatch.setattr(ingest, "ingest_batch", _crash_after_first_chunk)
    manager = JobManager(settings)
    try:
        with pytest.raises(KeyboardInterrupt):
            manager._run_stage_job("crash-job", 101, False, None)
        conn = db.connect(settings.db_path)
        try:
            job = dict(conn.execute(
                "SELECT * FROM analysis_jobs WHERE id='crash-job'"
            ).fetchone())
            run_id = int(job["analysis_run_id"])
            assert int(job["enqueue_complete"]) == 0
            assert job["result"] is None
            assert conn.execute("SELECT COUNT(*) FROM analysis_stage_runs").fetchone()[0] == 100 * len(ingest.ALL_STAGES)
            jobs_mod._mark_stale_legacy_jobs(conn, settings, settings.data_dir)
            recovered = dict(conn.execute(
                "SELECT * FROM analysis_jobs WHERE id='crash-job'"
            ).fetchone())
            assert recovered["status"] == "failed"
            assert recovered["error_category"] == "enqueue_interrupted"
            assert "enqueue_interrupted" in str(recovered["error"] or "")
            assert int(recovered["partial"]) == 1
            assert int(recovered["enqueue_complete"]) == 1
            assert recovered["finished_at"] is not None
            summary = json.loads(recovered["result"])
            assert summary["interrupted"] is True and summary["reason"] == "enqueue_interrupted"
            assert conn.execute("SELECT COUNT(*) FROM analysis_stage_runs").fetchone()[0] == 100 * len(ingest.ALL_STAGES)
            conn.execute(
                "UPDATE analysis_stage_runs SET status='succeeded', finished_at=updated_at"
                " WHERE analysis_run_id=?",
                (run_id,),
            )
            conn.commit()
            stage_queue.refresh_run_status(conn, run_id)
            after = conn.execute(
                "SELECT status FROM analysis_jobs WHERE id='crash-job'"
            ).fetchone()[0]
            assert after == "failed", after
        finally:
            conn.close()
    finally:
        manager.shutdown()


def test_dependency_linked_before_ingest_commit_blocks_cancel_race(tmp_path, monkeypatch):
    import app.jobs as jobs_mod

    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    art_a = _article("a" * 32, content="A 正文内容")
    art_b = _article("b" * 32, content="B 正文内容")
    manager = JobManager(settings)
    try:
        _create_job(settings, "race-j1", {"limit": 1, "force": False, "concurrency": None})
        monkeypatch.setattr(
            jobs_mod, "_stage_job_articles", lambda _s, _limit: ([art_a], 1, 0)
        )
        manager._run_stage_job("race-j1", 1, False, None)
        conn = db.connect(settings.db_path)
        try:
            run1 = int(conn.execute(
                "SELECT analysis_run_id FROM analysis_jobs WHERE id='race-j1'"
            ).fetchone()[0])
        finally:
            conn.close()
        _create_job(settings, "race-j2", {"limit": 2, "force": False, "concurrency": None})
        monkeypatch.setattr(
            jobs_mod, "_stage_job_articles", lambda _s, _limit: ([art_a, art_b], 2, 0)
        )
        original_ingest = ingest.ingest_batch
        seen = {"cancel": None, "calls": 0}

        def _cancel_after_ingest_commit(conn, settings_, payload, **kwargs):
            result = original_ingest(conn, settings_, payload, **kwargs)
            seen["calls"] += 1
            if seen["calls"] == 1:
                # Real ingest transaction has already committed; the reused
                # run dependency must already be visible to cancel(job1).
                seen["cancel"] = manager.cancel("race-j1")
            return result

        monkeypatch.setattr(ingest, "ingest_batch", _cancel_after_ingest_commit)
        manager._run_stage_job("race-j2", 2, False, None)
        assert seen["cancel"] is not None and seen["cancel"]["status"] == "cancelled"
        conn = db.connect(settings.db_path)
        try:
            job2 = dict(conn.execute(
                "SELECT * FROM analysis_jobs WHERE id='race-j2'"
            ).fetchone())
            run2 = int(job2["analysis_run_id"])
            assert job2["status"] in ("queued", "running")
            links = {
                int(r[0]) for r in conn.execute(
                    "SELECT analysis_run_id FROM analysis_job_runs WHERE job_id='race-j2'"
                )
            }
            assert {run1, run2} <= links
            assert conn.execute(
                "SELECT status FROM analysis_runs WHERE id=?", (run1,)
            ).fetchone()[0] in ("queued", "running")
            statuses_a = _stage_statuses(conn, run1)
            assert "cancelled" not in statuses_a.values(), statuses_a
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
                "SELECT status FROM analysis_jobs WHERE id='race-j2'"
            ).fetchone()[0] == "succeeded"
        finally:
            conn.close()
    finally:
        manager.shutdown()


def test_resume_requeues_and_counts_all_linked_stage_runs(tmp_path, monkeypatch):
    import app.jobs as jobs_mod

    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    art_a = _article("a" * 32, content="A 正文内容")
    art_b = _article("b" * 32, content="B 正文内容")
    manager = JobManager(settings)
    try:
        _create_job(settings, "resume-j1", {"limit": 1, "force": False, "concurrency": None})
        monkeypatch.setattr(
            jobs_mod, "_stage_job_articles", lambda _s, _limit: ([art_a], 1, 0)
        )
        manager._run_stage_job("resume-j1", 1, False, None)
        conn = db.connect(settings.db_path)
        try:
            run1 = int(conn.execute(
                "SELECT analysis_run_id FROM analysis_jobs WHERE id='resume-j1'"
            ).fetchone()[0])
            # Keep one finished stage to prove resume never reruns successes.
            conn.execute(
                "UPDATE analysis_stage_runs SET status='succeeded', finished_at=updated_at"
                " WHERE analysis_run_id=? AND stage='normalize'",
                (run1,),
            )
            conn.commit()
        finally:
            conn.close()
        _create_job(settings, "resume-j2", {"limit": 2, "force": False, "concurrency": None})
        monkeypatch.setattr(
            jobs_mod, "_stage_job_articles", lambda _s, _limit: ([art_a, art_b], 2, 0)
        )
        manager._run_stage_job("resume-j2", 2, False, None)
        conn = db.connect(settings.db_path)
        try:
            run2 = int(conn.execute(
                "SELECT analysis_run_id FROM analysis_jobs WHERE id='resume-j2'"
            ).fetchone()[0])
        finally:
            conn.close()
        manager.cancel("resume-j1")
        manager.cancel("resume-j2")
        resumed = manager.resume("resume-j2")
        assert resumed["status"] == "queued"
        conn = db.connect(settings.db_path)
        try:
            assert conn.execute(
                "SELECT status FROM analysis_runs WHERE id=?", (run1,)
            ).fetchone()[0] == "queued"
            assert conn.execute(
                "SELECT status FROM analysis_runs WHERE id=?", (run2,)
            ).fetchone()[0] == "queued"
            statuses1 = _stage_statuses(conn, run1)
            assert statuses1["normalize"] == "succeeded"
            assert all(statuses1[s] == "queued" for s in ingest.ALL_STAGES if s != "normalize")
            assert all(_stage_statuses(conn, run2)[s] == "queued" for s in ingest.ALL_STAGES)
        finally:
            conn.close()
        # Cancel again, then finish run2 entirely while run1 still has pending
        # stages: resume must count pending stages across all linked runs.
        manager.cancel("resume-j2")
        conn = db.connect(settings.db_path)
        try:
            conn.execute(
                "UPDATE analysis_stage_runs SET status='succeeded', finished_at=updated_at"
                " WHERE analysis_run_id=?",
                (run2,),
            )
            conn.execute("UPDATE analysis_runs SET status='succeeded' WHERE id=?", (run2,))
            conn.commit()
        finally:
            conn.close()
        resumed_again = manager.resume("resume-j2")
        assert resumed_again["status"] == "queued"
        conn = db.connect(settings.db_path)
        try:
            statuses1 = _stage_statuses(conn, run1)
            assert statuses1["normalize"] == "succeeded"
            assert all(statuses1[s] == "queued" for s in ingest.ALL_STAGES if s != "normalize")
            assert all(_stage_statuses(conn, run2)[s] == "succeeded" for s in ingest.ALL_STAGES)
            conn.execute(
                "UPDATE analysis_stage_runs SET status='succeeded', finished_at=updated_at"
                " WHERE analysis_run_id=?",
                (run1,),
            )
            conn.commit()
            stage_queue.refresh_run_status(conn, run1)
            stage_queue.refresh_run_status(conn, run2)
            assert conn.execute(
                "SELECT status FROM analysis_jobs WHERE id='resume-j2'"
            ).fetchone()[0] == "succeeded"
        finally:
            conn.close()
    finally:
        manager.shutdown()


def test_legacy_stage_cache_closes_worker_connections_from_main_thread(tmp_path):
    settings = _settings(tmp_path, stage_queue_mode="off")
    db.init_db(settings.db_path)
    cache = pipeline._LegacyStageCache(settings, "news")
    conns: list[sqlite3.Connection] = []
    barrier = threading.Barrier(3)

    def _worker() -> None:
        conns.append(cache._conn())
        barrier.wait(timeout=5)

    threads = [threading.Thread(target=_worker) for _ in range(3)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)
        assert not thread.is_alive()
    assert len(conns) == 3 and len(cache._conns) == 3
    cache.close()
    assert cache._conns == []
    for conn in conns:
        with pytest.raises(sqlite3.ProgrammingError):
            conn.execute("SELECT 1")


def test_reconcile_accepts_latest_event_despite_refreshing_old_projection(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    aid = "c" * 32
    old_art = _article(aid, content="旧版本正文 A")
    new_art = _article(aid, "新版本正文 B", "2026-12-30 10:00:06")
    old_ev = ingest.build_reconcile_event(namespace="news", article=old_art, event_id="ev-old")
    new_ev = ingest.build_reconcile_event(namespace="news", article=new_art, event_id="ev-new")
    conn = db.connect(settings.db_path)
    try:
        ingest.ingest_batch(conn, settings, {"schema_version": 1, "events": [old_ev]})
        ingest.ingest_batch(conn, settings, {"schema_version": 1, "events": [new_ev]})
        # Lagging projection still carries A hashes while refreshing for B.
        conn.execute(
            "INSERT OR REPLACE INTO analyzed_articles (article_id, source, url, title,"
            " content_length, analyzed_at, content_hash, hash_version, analysis_version,"
            " analysis_state) VALUES (?,?,?,?,?,?,?,?,?,?)",
            (aid, "src", old_art["url"], old_art["title"], old_art["content_length"],
             "2026-12-30 11:00:00", old_ev["content_hash"], old_ev["hash_version"],
             "av-old", "refreshing"),
        )
        conn.execute("DELETE FROM analysis_stage_runs WHERE article_id=?", (aid,))
        conn.commit()
        result = reconcile.compensate_stages(
            conn, settings, namespace="news", event_ids=[new_ev["event_id"]],
            stages=["embedding"], limit=10, apply=True, now=NOW,
        )
        assert not any(
            item.get("reason") == "event_superseded" for item in result["missing"]
        ), result
        assert result["targets"] == 1 and result["written"] == 1
        row = conn.execute(
            "SELECT content_hash FROM analysis_stage_runs"
            " WHERE article_id=? AND stage='embedding'",
            (aid,),
        ).fetchone()
        assert row is not None and row["content_hash"] == new_ev["content_hash"]
    finally:
        conn.close()


def test_reconcile_aba_same_batch_selects_current_event_input(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    aid = "d" * 32
    art_a1 = _article(aid, "同一批次 A 正文", "2026-12-30 10:00:01")
    art_b = _article(aid, "同一批次 B 正文", "2026-12-30 10:00:02")
    art_a2 = _article(aid, "同一批次 A 正文", "2026-12-30 10:00:03")
    ev_a1 = ingest.build_reconcile_event(namespace="news", article=art_a1, event_id="ev-a1")
    ev_b = ingest.build_reconcile_event(namespace="news", article=art_b, event_id="ev-b")
    ev_a2 = ingest.build_reconcile_event(namespace="news", article=art_a2, event_id="ev-a2")
    conn = db.connect(settings.db_path)
    try:
        ingest.ingest_batch(
            conn, settings, {"schema_version": 1, "events": [ev_a1, ev_b, ev_a2]},
            namespace="news", now=NOW,
        )
        latest = conn.execute(
            "SELECT content_hash FROM ingest_events WHERE namespace='news'"
            " AND article_id=? AND status IN ('accepted','duplicate')"
            " ORDER BY rowid DESC LIMIT 1",
            (aid,),
        ).fetchone()
        assert latest is not None and latest["content_hash"] == ev_a2["content_hash"]
        # Even though input B has a newer rowid than input A (A succeeded via
        # upsert without changing rowid), article-id resolution must use A.
        targets, missing = reconcile._resolve_compensation_targets(
            conn, "news", [aid], [],
        )
        assert not missing and len(targets) == 1
        assert targets[0]["content_hash"] == ev_a2["content_hash"]
        targets_ev, missing_ev = reconcile._resolve_compensation_targets(
            conn, "news", [], [ev_a2["event_id"], ev_b["event_id"]],
        )
        assert len(targets_ev) == 1 and targets_ev[0]["content_hash"] == ev_a2["content_hash"]
        assert any(item.get("reason") == "event_superseded" for item in missing_ev)
        conn.execute("DELETE FROM analysis_stage_runs WHERE article_id=?", (aid,))
        conn.commit()
        result = reconcile.compensate_stages(
            conn, settings, namespace="news", article_ids=[aid],
            stages=["embedding"], limit=10, apply=True, now=NOW,
        )
        assert result["written"] == 1
        row = conn.execute(
            "SELECT content_hash FROM analysis_stage_runs"
            " WHERE article_id=? AND stage='embedding'",
            (aid,),
        ).fetchone()
        assert row is not None and row["content_hash"] == ev_a2["content_hash"]
    finally:
        conn.close()


def test_compensate_apply_holds_write_tx_for_resolution_and_dry_run_is_readonly(
    tmp_path, monkeypatch,
):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    aid = "e" * 32
    ev = ingest.build_reconcile_event(
        namespace="news", article=_article(aid, content="事务边界正文"), event_id="ev-tx"
    )
    conn = db.connect(settings.db_path)
    try:
        ingest.ingest_batch(conn, settings, {"schema_version": 1, "events": [ev]})
        conn.execute("DELETE FROM analysis_stage_runs WHERE article_id=?", (aid,))
        conn.commit()
    finally:
        conn.close()
    observed: dict[str, bool] = {}
    original_resolve = reconcile._resolve_compensation_targets

    def _spy(conn, ns, aids, eids):
        observed["in_tx"] = bool(conn.in_transaction)
        other = sqlite3.connect(str(settings.db_path), timeout=0.05)
        try:
            try:
                other.execute("BEGIN IMMEDIATE")
                observed["blocked"] = False
                other.rollback()
            except sqlite3.OperationalError:
                observed["blocked"] = True
        finally:
            other.close()
        return original_resolve(conn, ns, aids, eids)

    monkeypatch.setattr(reconcile, "_resolve_compensation_targets", _spy)
    conn = db.connect(settings.db_path)
    try:
        applied = reconcile.compensate_stages(
            conn, settings, namespace="news", article_ids=[aid],
            stages=["embedding"], limit=10, apply=True, now=NOW,
        )
        assert applied["written"] == 1
        assert observed == {"in_tx": True, "blocked": True}
        assert not conn.in_transaction
    finally:
        conn.close()
    observed.clear()
    ro = reconcile._ro_connect(settings.db_path)
    try:
        dry = reconcile.compensate_stages(
            ro, settings, namespace="news", article_ids=[aid],
            stages=["value"], limit=10, apply=False, now=NOW,
        )
        assert dry["dry_run"] is True and dry["written"] == 0
        assert observed == {"in_tx": False, "blocked": False}
    finally:
        ro.close()
    # A failure inside apply rolls the write transaction back.
    conn = db.connect(settings.db_path)
    try:
        def _boom(*_a, **_k):
            raise RuntimeError("resolution failed")

        monkeypatch.setattr(reconcile, "_resolve_compensation_targets", _boom)
        with pytest.raises(RuntimeError):
            reconcile.compensate_stages(
                conn, settings, namespace="news", article_ids=[aid],
                stages=["embedding"], limit=10, apply=True, now=NOW,
            )
        assert not conn.in_transaction
    finally:
        conn.close()


def test_embedding_completion_accepts_current_event_despite_stale_projection(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    aid = "f" * 32
    ev = ingest.build_reconcile_event(
        namespace="news",
        article=_article(aid, "当前代次 B 正文", "2026-12-30 10:00:07"),
        event_id="ev-current-b",
    )
    conn = db.connect(settings.db_path)
    try:
        ingest.ingest_batch(conn, settings, {"schema_version": 1, "events": [ev]})
        stage_row = conn.execute(
            "SELECT stage_key, analysis_run_id FROM analysis_stage_runs"
            " WHERE article_id=? AND stage='embedding'",
            (aid,),
        ).fetchone()
        assert stage_row is not None
        run_id = (
            int(stage_row["analysis_run_id"])
            if stage_row["analysis_run_id"] is not None else None
        )
        conn.execute(
            "UPDATE analysis_stage_runs SET status='running', lease_owner='w1',"
            " lease_epoch=5 WHERE stage_key=?",
            (stage_row["stage_key"],),
        )
        conn.execute(
            "INSERT OR REPLACE INTO analyzed_articles (article_id, source, url, title,"
            " content_length, analyzed_at, content_hash, hash_version, analysis_version,"
            " analysis_state) VALUES (?,?,?,?,?,?,?,?,?,?)",
            (aid, "src", "https://example.test/" + aid, "测试", 10,
             "2026-12-30 11:00:00", "sha256:" + "a" * 64, "news-analysis-input-v1",
             "av-old", "refreshing"),
        )
        conn.commit()
        outcome = stage_queue.complete_stage(
            conn,
            stage_queue.LeaseHandle(
                stage_key=str(stage_row["stage_key"]), lease_epoch=5,
                analysis_run_id=run_id,
            ),
            worker_id="w1",
            result={"ok": True},
            embedding={
                "model": "m", "dim": 4, "vector": b"\x02" * 16, "text_hash": "b-text",
                "content_hash": ev["content_hash"], "hash_version": ev["hash_version"],
                "preprocess_version": "article-embed-v1",
            },
            status="succeeded",
            now=NOW,
        )
        assert outcome.get("applied") is True
        assert outcome.get("status") == "succeeded"
        assert not outcome.get("stale_generation")
        emb = conn.execute(
            "SELECT content_hash, text_hash FROM article_embeddings WHERE article_id=?",
            (aid,),
        ).fetchone()
        assert emb is not None and emb["content_hash"] == ev["content_hash"]
        # A lagging stage from the previous generation is still rejected.
        old_key = "old-embedding-stage"
        now_iso = NOW.strftime("%Y-%m-%dT%H:%M:%S.000Z")
        conn.execute(
            "INSERT INTO analysis_stage_runs (stage_key, namespace, article_id,"
            " content_hash, hash_version, stage, stage_version, analysis_version,"
            " stage_input_hash, status, lease_owner, lease_epoch, analysis_run_id,"
            " updated_at, created_at, queued_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (old_key, "news", aid, "sha256:" + "0" * 64, "news-analysis-input-v1",
             "embedding", "v1", "av-old", "old-hash", "running", "w1", 3, run_id,
             now_iso, now_iso, now_iso),
        )
        conn.commit()
        stale = stage_queue.complete_stage(
            conn,
            stage_queue.LeaseHandle(stage_key=old_key, lease_epoch=3, analysis_run_id=run_id),
            worker_id="w1",
            result={"ok": True},
            embedding={
                "model": "m", "dim": 4, "vector": b"\x03" * 16, "text_hash": "old-text",
                "content_hash": "sha256:" + "0" * 64,
                "hash_version": "news-analysis-input-v1",
                "preprocess_version": "article-embed-v1",
            },
            status="succeeded",
            now=NOW,
        )
        assert stale.get("stale_generation") is True
        emb_after = conn.execute(
            "SELECT content_hash, text_hash FROM article_embeddings WHERE article_id=?",
            (aid,),
        ).fetchone()
        assert emb_after["content_hash"] == ev["content_hash"]
        assert emb_after["text_hash"] == "b-text"
    finally:
        conn.close()
