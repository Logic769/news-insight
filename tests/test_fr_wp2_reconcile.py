"""FR WP2: reconcile embedding/AUX gaps and explicit single-stage compensation."""

from __future__ import annotations

import datetime as dt
import json
import sqlite3
from dataclasses import replace
from pathlib import Path

import pytest

from app import db, ingest, reconcile
from app.settings import load_settings

NOW = dt.datetime(2026, 12, 30, 12, 0, tzinfo=dt.timezone.utc)
FROM = dt.datetime(2026, 12, 30, 0, 0, tzinfo=dt.timezone.utc)
TO = dt.datetime(2026, 12, 30, 12, 0, tzinfo=dt.timezone.utc)


def _settings(tmp_path: Path):
    return replace(
        load_settings(),
        data_dir=tmp_path / "insight",
        news_source_mode="demo",
        llm_api_key="",
        api_key="test-key",
        require_auth=False,
        admin_password="",
        embedding_dim=4,
    )


def _article(article_id: str, content: str = "BODY_MARKER") -> dict:
    return {
        "id": article_id,
        "source": "src",
        "url": f"https://example.com/{article_id}",
        "title": "测试标题",
        "list_title": "",
        "published_at": "2026-12-30 10:00:00",
        "published_at_utc": "2026-12-30 02:00:00",
        "timezone": "Asia/Shanghai",
        "content": content,
        "raw_content": content,
        "body_html": f"<p>{content}</p>",
        "content_length": len(content),
        "updated_at": "2026-12-30 10:00:00",
    }


def _make_crawler_db(path: Path, rows: list[dict]) -> None:
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE articles (
            article_id TEXT, source TEXT, url TEXT, title TEXT, list_title TEXT,
            publish_time TEXT, publish_time_utc TEXT, timezone TEXT, content TEXT,
            raw_content TEXT, body_html TEXT, content_length INTEGER,
            updated_at TEXT, first_seen_at TEXT, status TEXT, last_run_id TEXT
        );
        """
    )
    for row in rows:
        conn.execute(
            "INSERT INTO articles VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (row["article_id"], "src", row["url"], "测试标题", "", "2026-12-30 10:00:00",
             "2026-12-30 02:00:00", "Asia/Shanghai", row["content"], row["content"],
             f"<p>{row['content']}</p>", len(row["content"]), "2026-12-30 10:00:00",
             "2026-12-30 10:00:00", "ok", "run-1"),
        )
    conn.commit()
    conn.close()


def _seed_ingested(settings, tmp_path: Path, article_ids: list[str]):
    db.init_db(settings.db_path)
    articles = [_article(aid) for aid in article_ids]
    events = [
        ingest.build_reconcile_event(namespace="news", article=a, event_id=f"ev-{a['id'][0]}")
        for a in articles
    ]
    versions = ingest.stage_versions(settings)
    av = ingest.analysis_version_for(versions)
    conn = db.connect(settings.db_path)
    try:
        res = ingest.ingest_batch(conn, settings, {"schema_version": 1, "events": events})
        for ev in events:
            conn.execute(
                "INSERT OR REPLACE INTO analyzed_articles (article_id, source, url, title,"
                " content_length, analyzed_at, content_hash, hash_version, analysis_version,"
                " analysis_state, source_updated_at, ingested_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (ev["article_id"], "src", f"https://example.com/{ev['article_id']}", "测试标题",
                 11, "2026-12-30 11:00:00", ev["content_hash"], ev["hash_version"], av,
                 "complete", "2026-12-30 10:00:00", "2026-12-30T10:10:00.000Z"),
            )
        conn.commit()
    finally:
        conn.close()
    crawler_db = tmp_path / "crawler.db"
    _make_crawler_db(crawler_db, [{"article_id": a["id"], "url": a["url"], "content": a["content"]} for a in articles])
    return crawler_db, events, res, av


def test_reconcile_includes_embedding_gap_and_stage_counts_without_leaks(tmp_path, capsys, monkeypatch):
    settings = _settings(tmp_path)
    crawler_db, events, _res, _av = _seed_ingested(settings, tmp_path, ["a" * 32])
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "UPDATE analysis_stage_runs SET status='succeeded' WHERE stage <> 'embedding'"
        )
        conn.execute("DELETE FROM analysis_stage_runs WHERE stage='embedding'")
        conn.commit()
    finally:
        conn.close()
    report = reconcile.run_reconcile(
        insight_db=settings.db_path,
        settings=settings,
        namespace="news",
        from_dt=FROM,
        to_dt=TO,
        crawler_db=crawler_db,
        stale_minutes=60,
        apply=False,
        now=NOW,
    )
    assert report["dry_run"] is True
    assert report["categories"]["embedding_missing"]["count"] == 1
    assert report["categories"]["stage_incomplete"]["count"] == 0
    sc = report["stage_counts"]
    assert sc["embedding"]["checked"] == 1 and sc["embedding"]["missing"] == 1
    assert sc["classify"]["succeeded"] == 1
    assert sc["normalize"]["checked"] == 1
    dumped = json.dumps(report, ensure_ascii=False)
    assert "https://example.com" not in dumped
    assert "BODY_MARKER" not in dumped
    # CLI dry-run JSON uses the same gap classification.
    monkeypatch.setattr(reconcile, "load_settings", lambda: settings)
    rc = reconcile.main([
        "--insight-db", str(settings.db_path), "--crawler-db", str(crawler_db),
        "--from", "2026-12-30T00:00:00Z", "--to", "2026-12-30T12:00:00Z",
        "--namespace", "news", "--json",
    ])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["categories"]["embedding_missing"]["count"] == 1
    assert "BODY_MARKER" not in json.dumps(out)


def test_compensate_stages_dry_run_apply_requeue_and_cli(tmp_path, capsys, monkeypatch):
    settings = _settings(tmp_path)
    crawler_db, events, _res, _av = _seed_ingested(settings, tmp_path, ["a" * 32, "b" * 32])
    event_a, event_b = events
    aid_a = "a" * 32
    aid_b = "b" * 32
    conn = db.connect(settings.db_path)
    try:
        conn.execute("UPDATE analysis_stage_runs SET status='succeeded'")
        conn.execute("DELETE FROM analysis_stage_runs WHERE stage='embedding'")
        conn.commit()
    finally:
        conn.close()
    # Dry-run via read-only connection: planned only, no writes.
    ro = reconcile._ro_connect(settings.db_path)
    try:
        dry = reconcile.compensate_stages(
            ro, settings, namespace="news", article_ids=[aid_a], stages=["embedding"],
            limit=10, apply=False, now=NOW,
        )
    finally:
        ro.close()
    assert dry["dry_run"] is True and dry["written"] == 0 and dry["planned"] == 1
    assert dry["items"][0]["action"] == "enqueue" and dry["items"][0]["written"] is False
    conn = db.connect(settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM analysis_stage_runs WHERE stage='embedding'").fetchone()[0] == 0
    finally:
        conn.close()
    # CLI default is dry-run; must be explicit with ids; rejects whole-db scan.
    monkeypatch.setattr(reconcile, "load_settings", lambda: settings)
    base_args = ["--insight-db", str(settings.db_path), "--namespace", "news", "--compensate", "--json"]
    assert reconcile.main(base_args + ["--apply"]) == 2
    assert reconcile.main(base_args + ["--ids", aid_a, "--stage", "embedding"] + ["--fail-on-findings"]) == 1
    cli_out = json.loads(capsys.readouterr().out)
    assert cli_out["written"] == 0 and cli_out["planned"] == 1
    assert "https://example.com" not in json.dumps(cli_out) and "BODY_MARKER" not in json.dumps(cli_out)
    # Apply only the requested article/stage; other missing embedding untouched.
    conn = db.connect(settings.db_path)
    try:
        applied = reconcile.compensate_stages(
            conn, settings, namespace="news", article_ids=[aid_a], stages=["embedding"],
            limit=10, apply=True, now=NOW,
        )
        assert applied["written"] == 1 and applied["items"][0]["written"] is True
        row = conn.execute(
            "SELECT status, attempt FROM analysis_stage_runs WHERE article_id=? AND stage='embedding'",
            (aid_a,),
        ).fetchone()
        assert row is not None and row["status"] == "queued" and row["attempt"] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=? AND stage='embedding'",
            (aid_b,),
        ).fetchone()[0] == 0
        again = reconcile.compensate_stages(
            conn, settings, namespace="news", article_ids=[aid_a], stages=["embedding"],
            limit=10, apply=True, now=NOW,
        )
        assert again["planned"] == 0 and again["written"] == 0
        assert again["items"][0]["action"] == "skip" and again["items"][0]["reason"] == "already_pending"
        # Failed stage is requeued with lease cleared but provider attempts retained.
        conn.execute(
            "UPDATE analysis_stage_runs SET status='failed', error_category='internal',"
            " provider_attempts=2, lease_owner='w', lease_until='2099-01-01T00:00:00.000Z'"
            " WHERE article_id=? AND stage='embedding'", (aid_a,),
        )
        conn.commit()
        requeued = reconcile.compensate_stages(
            conn, settings, namespace="news", event_ids=[event_a["event_id"]],
            stages=["embedding"], limit=10, apply=True, now=NOW,
        )
        assert requeued["items"][0]["action"] == "requeue" and requeued["written"] == 1
        row = conn.execute(
            "SELECT status, lease_owner, provider_attempts, error_category FROM analysis_stage_runs"
            " WHERE article_id=? AND stage='embedding'", (aid_a,),
        ).fetchone()
        assert row["status"] == "queued" and row["lease_owner"] is None
        assert row["provider_attempts"] == 2 and row["error_category"] is None
        # event_id resolution creates a missing required stage.
        conn.execute("DELETE FROM analysis_stage_runs WHERE article_id=?", (aid_b,))
        conn.commit()
        by_event = reconcile.compensate_stages(
            conn, settings, namespace="news", event_ids=[event_b["event_id"]],
            stages=["classify"], limit=10, apply=True, now=NOW,
        )
        assert by_event["items"][0]["action"] == "enqueue" and by_event["written"] == 1
        # Succeeded stage is never rewritten or re-enqueued.
        conn.execute("UPDATE analysis_stage_runs SET status='succeeded', engine='llm' WHERE article_id=? AND stage='embedding'", (aid_a,))
        conn.commit()
        keep = reconcile.compensate_stages(
            conn, settings, namespace="news", article_ids=[aid_a], stages=["embedding"],
            limit=10, apply=True, now=NOW,
        )
        assert keep["planned"] == 0 and keep["written"] == 0
        assert keep["items"][0]["action"] == "skip" and keep["items"][0]["reason"] == "already_complete"
        assert conn.execute(
            "SELECT engine FROM analysis_stage_runs WHERE article_id=? AND stage='embedding'",
            (aid_a,),
        ).fetchone()[0] == "llm"
    finally:
        conn.close()
    # Missing ids and unknown stages are reported/rejected explicitly.
    conn = db.connect(settings.db_path)
    try:
        missing = reconcile.compensate_stages(
            conn, settings, namespace="news", article_ids=["nope"], stages=["embedding"],
            limit=10, apply=False, now=NOW,
        )
        assert missing["planned"] == 0 and missing["missing"][0]["reason"] == "input_missing"
        with pytest.raises(reconcile.ReconcileError):
            reconcile.compensate_stages(
                conn, settings, namespace="news", article_ids=[aid_a], stages=["bogus"],
                limit=10, apply=False, now=NOW,
            )
    finally:
        conn.close()
    # CLI apply works and is idempotent.
    rc = reconcile.main(base_args + ["--ids", aid_a, "--stage", "embedding", "--apply"])
    assert rc == 0
    applied_out = json.loads(capsys.readouterr().out)
    assert applied_out["dry_run"] is False and applied_out["written"] == 0
