"""WP3 reconciliation dry-run/apply, classification and API-mode tests."""

from __future__ import annotations

import datetime as dt
import json
import sqlite3
import threading
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from app import analysis_contract, db, ingest, reconcile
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
    )


def _make_crawler_db(path: Path, rows: list[dict], outbox: list[dict] | None = None,
                     crawl_jobs: list[dict] | None = None) -> None:
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE articles (
            article_id TEXT, source TEXT, url TEXT, title TEXT, list_title TEXT,
            publish_time TEXT, publish_time_utc TEXT, timezone TEXT, content TEXT,
            raw_content TEXT, body_html TEXT, content_length INTEGER,
            updated_at TEXT, first_seen_at TEXT, status TEXT, last_run_id TEXT
        );
        CREATE TABLE article_outbox (
            seq INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT, namespace TEXT,
            article_id TEXT, content_hash TEXT, hash_version TEXT, created_at TEXT,
            status TEXT, lease_until TEXT, attempts INTEGER DEFAULT 0
        );
        CREATE TABLE crawl_jobs (
            id TEXT PRIMARY KEY, type TEXT, status TEXT, created_at TEXT, started_at TEXT
        );
        """
    )
    for row in rows:
        conn.execute(
            "INSERT INTO articles (article_id, source, url, title, list_title, publish_time,"
            " publish_time_utc, timezone, content, raw_content, body_html, content_length,"
            " updated_at, first_seen_at, status, last_run_id) VALUES"
            " (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                row.get("article_id"), row.get("source", "src"), row.get("url", "https://example.com/x"),
                row.get("title", "标题"), row.get("list_title", ""),
                row.get("publish_time", "2026-12-30 10:00:00"),
                row.get("publish_time_utc", "2026-12-30 02:00:00"),
                row.get("timezone", "Asia/Shanghai"), row.get("content", "正文"),
                row.get("raw_content", "正文"), row.get("body_html", "<p>正文</p>"),
                row.get("content_length", 2), row.get("updated_at", "2026-12-30 10:00:00"),
                row.get("first_seen_at", "2026-12-30 10:00:00"),
                row.get("status", "ok"), row.get("last_run_id", "run-1"),
            ),
        )
    for item in outbox or []:
        conn.execute(
            "INSERT INTO article_outbox (event_id, namespace, article_id, content_hash,"
            " hash_version, created_at, status, lease_until, attempts)"
            " VALUES (?,?,?,?,?,?,?,?,?)",
            (
                item.get("event_id", "ev"), item.get("namespace", "news"),
                item.get("article_id", "x"), item.get("content_hash", ""),
                item.get("hash_version", analysis_contract.HASH_VERSION),
                item.get("created_at", "2026-12-30T10:00:00.000Z"),
                item.get("status", "pending"), item.get("lease_until"), 1,
            ),
        )
    for job in crawl_jobs or []:
        conn.execute(
            "INSERT INTO crawl_jobs (id, type, status, created_at, started_at)"
            " VALUES (?,?,?,?,?)",
            (job["id"], job.get("type", "crawl"), job.get("status", "queued"),
             job.get("created_at", "2020-01-01 00:00:00"), job.get("started_at")),
        )
    conn.commit()
    conn.close()


def _crawler_article(article_id: str, **overrides) -> dict:
    data = {
        "article_id": article_id,
        "source": "src",
        "url": f"https://example.com/{article_id}",
        "title": "标题",
        "list_title": "",
        "publish_time": "2026-12-30 10:00:00",
        "publish_time_utc": "2026-12-30 02:00:00",
        "timezone": "Asia/Shanghai",
        "content": "正文内容",
        "raw_content": "正文内容",
        "body_html": "<p>正文内容</p>",
        "content_length": 4,
        "updated_at": "2026-12-30 10:00:00",
        "status": "ok",
    }
    data.update(overrides)
    return data


def _event_hash(article_id: str, article_row: dict) -> dict:
    article = {
        "id": article_id,
        "source": article_row.get("source", "src"),
        "url": article_row.get("url", ""),
        "title": article_row.get("title", "标题"),
        "list_title": article_row.get("list_title", ""),
        "published_at": article_row.get("publish_time", ""),
        "published_at_utc": article_row.get("publish_time_utc", ""),
        "content": article_row.get("content", ""),
        "raw_content": article_row.get("raw_content", ""),
        "body_html": article_row.get("body_html", ""),
        "content_length": article_row.get("content_length", 0),
        "updated_at": article_row.get("updated_at", ""),
    }
    return ingest.build_reconcile_event(namespace="news", article=article)


def _insert_analyzed(conn, article_id: str, *, source: str = "src",
                     content_hash: str | None = None,
                     hash_version: str | None = None,
                     analysis_version: str | None = None,
                     state: str = "legacy",
                     analyzed_at: str = "2026-12-30 11:00:00") -> None:
    conn.execute(
        "INSERT INTO analyzed_articles (article_id, source, url, title, content_length,"
        " analyzed_at, content_hash, hash_version, analysis_version, analysis_state,"
        " source_updated_at, ingested_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            article_id, source, f"https://example.com/{article_id}", f"标题-{article_id}",
            4, analyzed_at, content_hash, hash_version, analysis_version, state,
            "2026-12-30 10:00:00", "2026-12-30T10:10:00.000Z",
        ),
    )
    conn.commit()


def test_reconcile_dry_run_and_apply_only_enqueue_idempotently(tmp_path):
    settings = _settings(tmp_path)
    insight_db = settings.db_path
    db.init_db(insight_db)
    crawler_db = tmp_path / "crawler.db"
    rows = [
        _crawler_article("a" * 32, content="BODY_MARKER_ONE", updated_at="2026-12-30 10:00:00"),
        _crawler_article("b" * 32, title="TITLE_MARKER_TWO", updated_at="2026-12-30 10:05:00"),
    ]
    _make_crawler_db(crawler_db, rows, outbox=[
        {"article_id": "a" * 32, "status": "pending", "created_at": "2026-12-30T10:00:01.000Z"},
        {"article_id": "b" * 32, "status": "dead", "created_at": "2026-12-30T10:05:01.000Z"},
    ])
    crawler_before = crawler_db.read_bytes()

    dry = reconcile.run_reconcile(
        insight_db=insight_db,
        settings=settings,
        namespace="news",
        from_dt=FROM,
        to_dt=TO,
        crawler_db=crawler_db,
        apply=False,
        now=NOW,
    )
    assert dry["dry_run"] is True
    assert dry["categories"]["missing_in_insight"]["count"] == 2
    assert dry["categories"]["outbox_backlog"]["count"] == 2
    assert dry["totals"]["repairable"] == 2
    serialized = json.dumps(dry, ensure_ascii=False)
    assert "BODY_MARKER_ONE" not in serialized
    assert "TITLE_MARKER_TWO" not in serialized
    conn = db.connect(insight_db)
    try:
        assert conn.execute("SELECT COUNT(*) FROM ingest_events").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM analysis_stage_runs").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0] == 0
    finally:
        conn.close()

    first = reconcile.run_reconcile(
        insight_db=insight_db, settings=settings, namespace="news",
        from_dt=FROM, to_dt=TO, crawler_db=crawler_db, apply=True,
        max_enqueue=1, now=NOW,
    )
    assert first["applied"]["selected"] == 1
    assert first["applied"]["events_created"] == 1
    assert first["applied"]["stages_created"] == 7
    assert first["applied"]["skipped_due_to_limit"] == 1
    replay = reconcile.run_reconcile(
        insight_db=insight_db, settings=settings, namespace="news",
        from_dt=FROM, to_dt=TO, crawler_db=crawler_db, apply=True,
        max_enqueue=1, now=NOW,
    )
    assert replay["applied"]["events_created"] == 0
    assert replay["applied"]["stages_created"] == 0
    assert replay["applied"]["replayed"] == 1
    both = reconcile.run_reconcile(
        insight_db=insight_db, settings=settings, namespace="news",
        from_dt=FROM, to_dt=TO, crawler_db=crawler_db, apply=True,
        max_enqueue=10, now=NOW,
    )
    assert both["applied"]["selected"] == 2
    assert both["applied"]["events_created"] == 1
    assert both["applied"]["stages_created"] == 7
    assert both["applied"]["replayed"] == 1
    conn = db.connect(insight_db)
    try:
        assert conn.execute("SELECT COUNT(*) FROM ingest_events").fetchone()[0] == 2
        assert conn.execute("SELECT COUNT(*) FROM analysis_stage_runs").fetchone()[0] == 14
        assert conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0] == 2
    finally:
        conn.close()
    # --apply 只写 insight，不修改 crawler 库。
    assert crawler_db.read_bytes() == crawler_before


def test_reconcile_classifies_all_finding_kinds(tmp_path):
    settings = _settings(tmp_path)
    insight_db = settings.db_path
    db.init_db(insight_db)
    av = ingest.analysis_version_for(ingest.stage_versions(settings))
    crawler_db = tmp_path / "crawler.db"
    a1 = _crawler_article("a1" * 16, content="new body", updated_at="2026-12-30 10:00:00")
    a2 = _crawler_article("a2" * 16, content="body2", updated_at="2026-12-30 10:01:00")
    legacy = _crawler_article("le" * 16, content="legacy body", updated_at="2026-12-30 10:02:00")
    rows = [a1, a2, legacy, _crawler_article("ol" * 16, status="old", updated_at="2026-12-30 10:03:00")]
    _make_crawler_db(crawler_db, rows, outbox=[
        {"article_id": "a1" * 16, "status": "pending", "created_at": "2026-12-30T10:00:01.000Z"},
        {"article_id": "a2" * 16, "status": "inflight", "created_at": "2026-12-30T10:01:01.000Z",
         "lease_until": "2026-12-30T10:02:00.000Z"},
        {"article_id": "le" * 16, "status": "dead", "created_at": "2026-12-30T10:02:01.000Z"},
    ], crawl_jobs=[{"id": "job-stale", "status": "queued", "created_at": "2020-01-01 00:00:00"}])
    conn = db.connect(insight_db)
    try:
        old_ev = _event_hash("a1" * 16, {**a1, "content": "old body", "raw_content": "old body"})
        _insert_analyzed(
            conn, "a1" * 16, content_hash=old_ev["content_hash"],
            hash_version=old_ev["hash_version"], analysis_version=av, state="complete",
        )
        cur_ev = _event_hash("a2" * 16, a2)
        _insert_analyzed(
            conn, "a2" * 16, content_hash=cur_ev["content_hash"],
            hash_version=cur_ev["hash_version"], analysis_version=av, state="complete",
        )
        _insert_analyzed(conn, "le" * 16, state="legacy")
        _insert_analyzed(conn, "or" * 16, content_hash="sha256:" + "f" * 64,
                         hash_version=analysis_contract.HASH_VERSION,
                         analysis_version=av, state="complete")
        _insert_analyzed(conn, "ol" * 16, content_hash="sha256:" + "e" * 64,
                         hash_version=analysis_contract.HASH_VERSION,
                         analysis_version=av, state="complete")
        # stale queued stage + stale analysis job
        conn.execute(
            "INSERT INTO analysis_stage_runs (stage_key, namespace, article_id, content_hash,"
            " hash_version, input_parts_json, stage, stage_version, analysis_version,"
            " stage_input_hash, status, updated_at, created_at, queued_at)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("stale-stage", "news", "a2" * 16, cur_ev["content_hash"],
             cur_ev["hash_version"], "{}", "classify", "classify-v1", av,
             "sha256:" + "a" * 64, "queued", "2020-01-01T00:00:00.000Z",
             "2020-01-01T00:00:00.000Z", "2020-01-01T00:00:00.000Z"),
        )
        conn.execute(
            "INSERT INTO analysis_jobs (id, status, payload, created_at)"
            " VALUES ('old-job', 'queued', '{}', '2020-01-01 00:00:00')"
        )
        conn.commit()
    finally:
        conn.close()
    report = reconcile.run_reconcile(
        insight_db=insight_db, settings=settings, namespace="news",
        from_dt=FROM, to_dt=TO, crawler_db=crawler_db, apply=False,
        stale_minutes=60, now=NOW,
    )
    cats = report["categories"]
    assert cats["missing_in_insight"]["count"] == 0
    assert cats["hash_mismatch"]["count"] == 1
    assert cats["hash_mismatch"]["samples"][0]["article_id"] == "a1" * 16
    assert cats["stage_incomplete"]["count"] == 1
    assert cats["stage_incomplete"]["samples"][0]["article_id"] == "a2" * 16
    assert cats["legacy"]["count"] == 1
    assert cats["legacy"]["samples"][0]["article_id"] == "le" * 16
    assert cats["orphan"]["count"] == 2
    orphan_ids = {s["article_id"] for s in cats["orphan"]["samples"]}
    assert {"or" * 16, "ol" * 16} <= orphan_ids
    assert cats["outbox_backlog"]["count"] == 3
    assert cats["queued_stale"]["count"] == 3
    kinds = {s.get("kind") for s in cats["queued_stale"]["samples"]}
    assert {"stage", "analysis_job", "crawl_job"} <= kinds
    # include_legacy 才把 legacy 纳入修复计划
    plan_default = reconcile.run_reconcile(
        insight_db=insight_db, settings=settings, namespace="news",
        from_dt=FROM, to_dt=TO, crawler_db=crawler_db, apply=False,
        include_legacy=False, now=NOW,
    )
    # 修复数 = hash_mismatch + stage_incomplete（legacy 默认不计）
    assert plan_default["totals"]["repairable"] == 2
    plan_legacy = reconcile.run_reconcile(
        insight_db=insight_db, settings=settings, namespace="news",
        from_dt=FROM, to_dt=TO, crawler_db=crawler_db, apply=False,
        include_legacy=True, now=NOW,
    )
    assert plan_legacy["totals"]["repairable"] == 3
    serialized = json.dumps(report, ensure_ascii=False)
    assert "标题-" not in serialized and "正文" not in serialized


def test_reconcile_api_mode_reads_changes_without_touching_network(tmp_path):
    settings = _settings(tmp_path)
    insight_db = settings.db_path
    db.init_db(insight_db)
    entry = {
        "id": "c" * 32, "article_id": "c" * 32, "source": "src",
        "url": "https://example.com/c", "title": "API标题", "list_title": "",
        "published_at": "2026-12-30 10:00:00", "published_at_utc": "2026-12-30 02:00:00",
        "timezone": "Asia/Shanghai", "content": "API正文", "raw_content": "API正文",
        "body_html": "<p>API正文</p>", "content_length": 5,
        "updated_at": "2026-12-30 10:00:00",
    }
    seen_paths: list[str] = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            seen_paths.append(self.path)
            payload = {
                "data": [entry],
                "meta": {"has_more": False, "last_key": {
                    "updated_at": "2026-12-30 10:00:00", "article_id": "c" * 32,
                }},
            }
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, fmt, *args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        url = f"http://127.0.0.1:{server.server_address[1]}"
        report = reconcile.run_reconcile(
            insight_db=insight_db, settings=settings, namespace="news",
            from_dt=FROM, to_dt=TO, crawler_url=url, apply=False, now=NOW,
        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    assert seen_paths and "/v1/articles/changes" in seen_paths[0]
    assert report["crawler_source"] == "api"
    assert report["crawler_rows"] == 1
    assert report["categories"]["missing_in_insight"]["count"] == 1
    assert any("orphan" in note for note in report["notes"])
    assert any("outbox_backlog" in note for note in report["notes"])


def test_reconcile_cli_exit_codes_and_json(tmp_path, capsys):
    settings = _settings(tmp_path)
    insight_db = settings.db_path
    db.init_db(insight_db)
    crawler_db = tmp_path / "crawler.db"
    _make_crawler_db(crawler_db, [_crawler_article("d" * 32)])
    args = [
        "--insight-db", str(insight_db),
        "--crawler-db", str(crawler_db),
        "--from", "2026-12-30 00:00:00",
        "--to", "2026-12-30 12:00:00",
        "--json",
    ]
    assert reconcile.main(args) == 0
    out = capsys.readouterr().out
    parsed = json.loads(out)
    assert parsed["categories"]["missing_in_insight"]["count"] == 1
    assert reconcile.main(args + ["--fail-on-findings"]) == 1
    capsys.readouterr()
    assert reconcile.main(["--insight-db", str(insight_db)]) == 2
    assert "error" in capsys.readouterr().err
    bad = [
        "--insight-db", str(insight_db), "--crawler-db", str(crawler_db),
        "--from", "not-a-date", "--to", "2026-12-30 12:00:00",
    ]
    assert reconcile.main(bad) == 2
    assert "error" in capsys.readouterr().err

def test_reconcile_uses_crawler_local_wall_clock_for_window_and_stale(tmp_path):
    settings = _settings(tmp_path)
    insight_db = settings.db_path
    db.init_db(insight_db)
    crawler_db = tmp_path / "crawler.db"
    # now=2026-12-30T12:00Z -> 上海本地 20:00；24h 窗口本地 2026-12-29 20:00..2026-12-30 20:00
    fresh = _crawler_article("f" * 32, updated_at="2026-12-30 19:00:00")
    old = _crawler_article("o" * 32, updated_at="2026-12-29 19:00:00")
    _make_crawler_db(
        crawler_db,
        [fresh, old],
        crawl_jobs=[
            {"id": "job-fresh", "status": "queued", "created_at": "2026-12-30 19:20:00"},
            {"id": "job-old", "status": "queued", "created_at": "2020-01-01 00:00:00"},
        ],
    )
    window_from = dt.datetime(2026, 12, 29, 12, 0, tzinfo=dt.timezone.utc)
    window_to = NOW
    report = reconcile.run_reconcile(
        insight_db=insight_db, settings=settings, namespace="news",
        from_dt=window_from, to_dt=window_to, crawler_db=crawler_db,
        apply=False, stale_minutes=60, now=NOW, crawler_tz="Asia/Shanghai",
    )
    assert report["window"]["crawler_tz"] == "Asia/Shanghai"
    assert report["crawler_rows"] == 1
    missing = report["categories"]["missing_in_insight"]
    assert missing["count"] == 1
    assert missing["samples"][0]["article_id"] == "f" * 32
    stale = report["categories"]["queued_stale"]
    assert stale["count"] == 1
    assert stale["samples"][0]["job_id"] == "job-old"


def test_reconcile_api_mode_uses_crawler_local_window(tmp_path):
    settings = _settings(tmp_path)
    insight_db = settings.db_path
    db.init_db(insight_db)
    seen_params: list[dict[str, list[str]]] = []
    from urllib.parse import parse_qs, urlsplit

    def _entry(article_id: str, local_ts: str) -> dict:
        row = _crawler_article(article_id, updated_at=local_ts)
        return {
            "id": article_id, "article_id": article_id, "source": "src",
            "url": row["url"], "title": row["title"], "list_title": "",
            "published_at": row["publish_time"],
            "published_at_utc": row["publish_time_utc"],
            "timezone": row["timezone"], "content": row["content"],
            "raw_content": row["raw_content"], "body_html": row["body_html"],
            "content_length": row["content_length"], "updated_at": local_ts,
        }

    entries = [
        _entry("o" * 32, "2026-12-29 19:00:00"),
        _entry("f" * 32, "2026-12-30 19:00:00"),
        _entry("b" * 32, "2026-12-30 20:00:00"),  # 恰好等于本地窗口上界（排除）
    ]

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            params = parse_qs(urlsplit(self.path).query)
            seen_params.append(params)
            payload = {"data": entries, "meta": {"has_more": False}}
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, fmt, *args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        url = f"http://127.0.0.1:{server.server_address[1]}"
        report = reconcile.run_reconcile(
            insight_db=insight_db, settings=settings, namespace="news",
            from_dt=dt.datetime(2026, 12, 29, 12, 0, tzinfo=dt.timezone.utc),
            to_dt=NOW, crawler_url=url, apply=False, now=NOW,
            crawler_tz="Asia/Shanghai",
        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
    assert seen_params and seen_params[0]["updated_since"] == ["2026-12-29 20:00:00"]
    assert report["crawler_rows"] == 1
    assert report["categories"]["missing_in_insight"]["count"] == 1
    assert report["categories"]["missing_in_insight"]["samples"][0]["article_id"] == "f" * 32


def test_reconcile_cross_version_reused_stages_not_false_incomplete(tmp_path):
    settings = _settings(tmp_path)
    insight_db = settings.db_path
    db.init_db(insight_db)
    av = ingest.analysis_version_for(ingest.stage_versions(settings))
    versions = ingest.stage_versions(settings)
    row = _crawler_article("7" * 16, updated_at="2026-12-30 10:00:00")
    crawler_db = tmp_path / "crawler.db"
    _make_crawler_db(crawler_db, [row])
    event = _event_hash("7" * 16, row)
    conn = db.connect(insight_db)
    try:
        _insert_analyzed(
            conn, "7" * 16, content_hash=event["content_hash"],
            hash_version=event["hash_version"], analysis_version=av, state="complete",
        )
        for stage in ingest.STAGES_REQUIRED:
            # 模拟跨 analysis_version 复用：部分行保留旧 analysis_version，
            # 但 stage_version 与当前目标一致。
            stage_av = "old-av" if stage in ("normalize", "classify") else av
            conn.execute(
                "INSERT INTO analysis_stage_runs (stage_key, namespace, article_id,"
                " content_hash, hash_version, input_parts_json, stage, stage_version,"
                " analysis_version, stage_input_hash, status, updated_at)"
                " VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    f"7{stage}", "news", "7" * 16, event["content_hash"],
                    event["hash_version"], "{}", stage, versions[stage], stage_av,
                    "sha256:" + "a" * 64, "succeeded",
                    "2026-12-30T10:00:00.000Z",
                ),
            )
        conn.commit()
    finally:
        conn.close()
    report = reconcile.run_reconcile(
        insight_db=insight_db, settings=settings, namespace="news",
        from_dt=FROM, to_dt=TO, crawler_db=crawler_db, apply=False, now=NOW,
    )
    assert report["categories"]["stage_incomplete"]["count"] == 0
    # 把 value 的阶段版本改成旧版本（不在当前目标）→ 必须报 stage_incomplete。
    conn = db.connect(insight_db)
    try:
        conn.execute(
            "UPDATE analysis_stage_runs SET stage_version='old-value-v'"
            " WHERE article_id=? AND stage='value'",
            ("7" * 16,),
        )
        conn.commit()
    finally:
        conn.close()
    report2 = reconcile.run_reconcile(
        insight_db=insight_db, settings=settings, namespace="news",
        from_dt=FROM, to_dt=TO, crawler_db=crawler_db, apply=False, now=NOW,
    )
    assert report2["categories"]["stage_incomplete"]["count"] == 1
    assert report2["categories"]["stage_incomplete"]["samples"][0]["missing_stages"] == ["value"]
