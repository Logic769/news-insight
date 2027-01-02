"""WP3 freshness report: segments, quantiles, anomalies, quiet windows and CLI."""

from __future__ import annotations

import datetime as dt
import json
import sqlite3
import tracemalloc
from dataclasses import replace
from pathlib import Path

from app import analysis_contract, db, freshness
from app.settings import load_settings

NOW = dt.datetime(2026, 12, 30, 12, 0, tzinfo=dt.timezone.utc)
SINCE = dt.datetime(2026, 12, 30, 0, 0, tzinfo=dt.timezone.utc)
UNTIL = dt.datetime(2026, 12, 30, 12, 0, tzinfo=dt.timezone.utc)
H1 = "sha256:" + "1" * 64
H2 = "sha256:" + "2" * 64
H3 = "sha256:" + "3" * 64
H4 = "sha256:" + "4" * 64
H5 = "sha256:" + "5" * 64
H6 = "sha256:" + "6" * 64
H8 = "sha256:" + "8" * 64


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


def _insert_row(conn, article_id: str, *, source: str, state: str,
                content_hash: str | None, analyzed_at: str,
                published_at_utc: str | None = None,
                ingested_at: str | None = None) -> None:
    conn.execute(
        "INSERT INTO analyzed_articles (article_id, source, url, title, content_length,"
        " analyzed_at, content_hash, hash_version, analysis_version, analysis_state,"
        " published_at_utc, ingested_at)"
        " VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            article_id, source, f"https://example.com/{article_id}",
            f"TITLE_MARKER_{article_id}", 10, analyzed_at, content_hash,
            analysis_contract.HASH_VERSION if content_hash else None,
            "av-test" if content_hash else None, state,
            published_at_utc, ingested_at,
        ),
    )


def _insert_stage(conn, article_id: str, content_hash: str, *, stage: str = "classify",
                  status: str = "succeeded", engine: str = "llm",
                  queued_at: str, started_at: str, finished_at: str) -> None:
    conn.execute(
        "INSERT INTO analysis_stage_runs (stage_key, namespace, article_id, content_hash,"
        " hash_version, input_parts_json, stage, stage_version, analysis_version,"
        " stage_input_hash, status, engine, updated_at, queued_at, created_at,"
        " started_at, finished_at)"
        " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            f"{article_id}-{stage}", "news", article_id, content_hash,
            analysis_contract.HASH_VERSION, "{}", stage, "classify-v1", "av-test",
            "sha256:" + "a" * 64, status, engine, finished_at, queued_at, queued_at,
            started_at, finished_at,
        ),
    )


def _make_crawler_db(path: Path, outbox: list[tuple[str, str, str, str]],
                     articles: list[tuple[str, str, str]] | None = None) -> None:
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE article_outbox (
            article_id TEXT, content_hash TEXT, hash_version TEXT,
            created_at TEXT, status TEXT
        );
        CREATE TABLE articles (
            article_id TEXT, first_seen_at TEXT, timezone TEXT
        );
        """
    )
    for article_id, content_hash, created_at, status in outbox:
        conn.execute(
            "INSERT INTO article_outbox VALUES (?,?,?,?,?)",
            (article_id, content_hash, analysis_contract.HASH_VERSION, created_at, status),
        )
    for article_id, first_seen_at, tz_name in articles or []:
        conn.execute("INSERT INTO articles VALUES (?,?,?)", (article_id, first_seen_at, tz_name))
    conn.commit()
    conn.close()


def _seed(tmp_path: Path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        # r1: 完整主样本
        _insert_row(
            conn, "r1", source="srcA", state="complete", content_hash=H1,
            analyzed_at="2026-12-30 08:07:00",
            published_at_utc="2026-12-30T08:00:00Z",
            ingested_at="2026-12-30T08:06:00.000Z",
        )
        _insert_stage(
            conn, "r1", H1, queued_at="2026-12-30T08:06:00.000Z",
            started_at="2026-12-30T08:06:10.000Z",
            finished_at="2026-12-30T08:06:40.000Z",
        )
        # r2: degraded
        _insert_row(
            conn, "r2", source="srcA", state="degraded", content_hash=H2,
            analyzed_at="2026-12-30 09:03:00",
            published_at_utc="2026-12-30T09:00:00Z",
            ingested_at="2026-12-30T09:02:00.000Z",
        )
        # r3: 无发布时间 -> discovered 起点
        _insert_row(
            conn, "r3", source="srcB", state="complete", content_hash=H3,
            analyzed_at="2026-12-30 10:02:00",
            published_at_utc=None,
            ingested_at="2026-12-30T10:01:00.000Z",
        )
        # r4: 未来发布时间 -> suspect_published，降级 discovered
        _insert_row(
            conn, "r4", source="srcB", state="complete", content_hash=H4,
            analyzed_at="2026-12-30 10:32:00",
            published_at_utc="2026-12-31T00:00:00Z",
            ingested_at="2026-12-30T10:31:00.000Z",
        )
        # r5: legacy
        _insert_row(
            conn, "r5", source="srcC", state="legacy", content_hash=None,
            analyzed_at="2026-12-30 11:00:00", ingested_at=None,
        )
        # r6: 负时长（发布时间晚于 commit）-> clock_anomaly
        _insert_row(
            conn, "r6", source="srcC", state="complete", content_hash=H5,
            analyzed_at="2026-12-30 07:00:00",
            published_at_utc="2026-12-30T06:58:00Z",
            ingested_at="2026-12-30T06:56:00Z",
        )
        # r7: 非法时间戳
        _insert_row(
            conn, "r7", source="srcC", state="complete", content_hash=H6,
            analyzed_at="not-a-date",
            published_at_utc="2026-12-30T06:00:00Z",
            ingested_at="2026-12-30T06:01:00Z",
        )
        # r8: 无 outbox / first_seen -> missing_commit
        _insert_row(
            conn, "r8", source="srcC", state="complete", content_hash=H8,
            analyzed_at="2026-12-30 11:30:00",
            published_at_utc="2026-12-30T11:20:00Z",
            ingested_at="2026-12-30T11:25:00Z",
        )
        conn.commit()
    finally:
        conn.close()
    crawler_db = tmp_path / "crawler.db"
    _make_crawler_db(
        crawler_db,
        [
            ("r1", H1, "2026-12-30T08:05:00.000Z", "delivered"),
            ("r2", H2, "2026-12-30T09:01:00.000Z", "delivered"),
            ("r3", H3, "2026-12-30T10:00:00.000Z", "delivered"),
            ("r4", H4, "2026-12-30T10:30:00.000Z", "delivered"),
            ("r5", "sha256:" + "9" * 64, "2026-12-30T10:50:00.000Z", "delivered"),
            ("r6", H5, "2026-12-30T06:55:00Z", "delivered"),
        ],
        [("r5", "2026-12-30 10:50:00", "Asia/Shanghai")],
    )
    return settings, crawler_db


def test_freshness_segments_quantiles_anomalies_and_groups(tmp_path):
    settings, crawler_db = _seed(tmp_path)
    report = freshness.run_freshness_report(
        settings.db_path,
        settings=settings,
        since=SINCE,
        until=UNTIL,
        group_by=("source",),
        crawler_db=crawler_db,
        now=NOW,
    )
    counts = report["counts"]
    assert counts["rows"] == 7
    assert counts["available"] == 6
    assert counts["complete"] == 5
    assert counts["degraded"] == 1
    assert counts["legacy"] == 1
    assert counts["missing_published"] == 2  # r3 无发布时间 + r5 legacy 无发布时间
    assert counts["missing_commit"] == 1
    assert counts["missing_ingest"] == 1
    assert counts["invalid_timestamp"] == 1
    assert counts["suspect_published"] == 1
    assert counts["clock_anomaly"] == 1
    raw = report["raw"]
    groups = {entry["group"]["source"]: entry for entry in raw["groups"]}
    assert set(groups) == {"srcA", "srcB", "srcC"}
    assert groups["srcA"]["count"] == 2
    assert groups["srcA"]["counts"]["rows"] == 2
    assert groups["srcA"]["counts"]["degraded"] == 1
    assert groups["srcA"]["counts"]["missing_commit"] == 0
    assert groups["srcA"]["counts"]["missing_ingest"] == 0
    assert groups["srcA"]["counts"]["suspect_published"] == 0
    assert groups["srcA"]["error_rate"] == 0.0
    assert groups["srcB"]["count"] == 2
    assert groups["srcC"]["count"] == 3
    a_e2e = groups["srcA"]["metrics"]["end_to_end_published"]
    assert a_e2e["count"] == 2
    assert a_e2e["mean_s"] == 300.0
    assert a_e2e["p50_s"] == 180.0
    assert a_e2e["p95_s"] == 420.0
    a_commit = groups["srcA"]["metrics"]["published_to_commit"]
    assert a_commit == {"count": 2, "mean_s": 180.0, "p50_s": 60.0, "p95_s": 300.0, "p99_s": 300.0}
    assert groups["srcA"]["metrics"]["ingest_to_analyzed"]["mean_s"] == 60.0
    # 无发布时间的 r3：end_to_end_discovered = 120s
    assert groups["srcB"]["metrics"]["end_to_end_discovered"]["count"] == 2
    assert groups["srcB"]["metrics"]["end_to_end_discovered"]["mean_s"] == 120.0
    assert "end_to_end_published" not in groups["srcB"]["metrics"]
    # r5 legacy 不计入 available 指标；r6 的负 commit 时长被计入 anomaly，但正的总时长仍可计算
    c_e2e = groups["srcC"]["metrics"].get("end_to_end_published", {})
    assert c_e2e["count"] == 2
    assert c_e2e["mean_s"] == 360.0
    # r6 的 published_to_commit 为负被 anomaly 排除；r8 无 commit。
    assert "published_to_commit" not in groups["srcC"]["metrics"]
    assert groups["srcC"]["metrics"]["commit_to_ingest"]["count"] == 1
    stage_groups = report["raw"]["stage_groups"]
    classify = [g for g in stage_groups if g["stage"] == "classify"]
    assert len(classify) == 1
    metrics = classify[0]["metrics"]
    assert classify[0]["count"] == 1
    assert classify[0]["stage_rows"] == 1
    assert classify[0]["metric_sample_count"] == 3
    assert classify[0]["missing"] == 0
    assert classify[0]["degraded"] == 0
    assert classify[0]["error_count"] == 0
    assert classify[0]["error_rate"] == 0.0
    assert metrics["stage_exec"]["mean_s"] == 30.0
    assert metrics["ingest_to_stage_done"]["mean_s"] == 40.0
    assert metrics["stage_queue_wait"]["mean_s"] == 10.0
    # 静音窗口：08:00-09:00 UTC 只排除 r1，raw 不变、adjusted 少 1 条。
    quiet = freshness.run_freshness_report(
        settings.db_path,
        settings=settings,
        since=SINCE,
        until=UNTIL,
        group_by=("source",),
        crawler_db=crawler_db,
        quiet_windows=freshness.parse_quiet_windows(["08:00-09:00"]),
        timezone="UTC",
        now=NOW,
    )
    assert quiet["adjusted"]["excluded"] == 1
    assert quiet["counts"]["rows"] == report["counts"]["rows"]
    raw_a = {
        entry["group"]["source"]: entry for entry in report["raw"]["groups"]
    }["srcA"]
    adj_a = {
        entry["group"]["source"]: entry for entry in quiet["adjusted"]["groups"]
    }["srcA"]
    assert adj_a["metrics"]["end_to_end_published"]["count"] == raw_a["metrics"]["end_to_end_published"]["count"] - 1
    assert quiet["quiet_window"]["windows"] == ["08:00-09:00"]


def test_freshness_without_crawler_marks_commit_missing_and_group_by_state(tmp_path):
    settings, _ = _seed(tmp_path)
    report = freshness.run_freshness_report(
        settings.db_path,
        settings=settings,
        since=SINCE,
        until=UNTIL,
        group_by=("state",),
        crawler_db=None,
        now=NOW,
    )
    assert report["counts"]["missing_commit"] == 7
    assert any("crawler" in note for note in report["notes"])
    groups = {entry["group"]["state"]: entry for entry in report["raw"]["groups"]}
    assert set(groups) == {"complete", "degraded", "legacy"}
    assert groups["legacy"]["count"] == 1
    # 无 crawler 时 discovered 起点缺失，但 published 样本的 ingest_to_analyzed 仍可计算。
    assert groups["complete"]["metrics"]["ingest_to_analyzed"]["count"] >= 1
    assert "published_to_commit" not in groups["complete"]["metrics"]


def test_freshness_cli_json_table_errors_and_no_sensitive_output(tmp_path, capsys):
    settings, crawler_db = _seed(tmp_path)
    args = [
        "--insight-db", str(settings.db_path),
        "--crawler-db", str(crawler_db),
        "--since", "2026-12-30T00:00:00Z",
        "--until", "2026-12-30T12:00:00Z",
        "--group-by", "source",
        "--quiet-window", "08:00-09:00",
        "--timezone", "UTC",
        "--format", "json",
    ]
    assert freshness.main(args) == 0
    out = capsys.readouterr().out
    parsed = json.loads(out)
    assert parsed["adjusted"]["excluded"] == 1
    for marker in ("TITLE_MARKER_", "https://example.com/", "正文"):
        assert marker not in out
    assert freshness.main(args[:-1] + ["table"]) == 0
    table = capsys.readouterr().out
    assert "freshness window" in table
    assert freshness.main(args + ["--timezone", "Not/AZone"]) == 2
    assert "error" in capsys.readouterr().err
    assert freshness.main(args + ["--quiet-window", "bad"]) == 2
    assert "error" in capsys.readouterr().err
    assert freshness.main(args + ["--group-by", "nope"]) == 2
    assert "error" in capsys.readouterr().err


def test_freshness_report_cli_wrapper_exists():
    from app import freshness_report

    assert callable(freshness_report.main)

def test_freshness_group_and_stage_missing_degraded_error_rates(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        h1 = "sha256:" + "a" * 64
        h2 = "sha256:" + "b" * 64
        _insert_row(
            conn, "s1", source="S", state="complete", content_hash=h1,
            analyzed_at="2026-12-30 08:00:00",
            published_at_utc="2026-12-30T07:50:00Z",
            ingested_at="2026-12-30T07:55:00.000Z",
        )
        _insert_stage(
            conn, "s1", h1, queued_at="2026-12-30T07:55:00.000Z",
            started_at="2026-12-30T07:55:10.000Z",
            finished_at="2026-12-30T07:55:30.000Z",
        )
        _insert_row(
            conn, "s2", source="S", state="degraded", content_hash=h2,
            analyzed_at="2026-12-30 09:00:00",
            published_at_utc="2026-12-31T00:00:00Z",
            ingested_at=None,
        )
        conn.execute(
            "INSERT INTO analysis_stage_runs (stage_key, namespace, article_id,"
            " content_hash, hash_version, input_parts_json, stage, stage_version,"
            " analysis_version, stage_input_hash, status, engine, degraded,"
            " updated_at, queued_at, created_at)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                "s2-classify", "news", "s2", h2, analysis_contract.HASH_VERSION,
                "{}", "classify", "classify-v1", "av-test", "sha256:" + "c" * 64,
                "failed", "rules", 1, "2026-12-30T09:00:00.000Z",
                "2026-12-30T08:59:00.000Z", "2026-12-30T08:59:00.000Z",
            ),
        )
        conn.commit()
    finally:
        conn.close()
    report = freshness.run_freshness_report(
        settings.db_path, settings=settings, since=SINCE, until=UNTIL,
        group_by=("source",), crawler_db=None, now=NOW,
    )
    group = report["raw"]["groups"][0]
    assert group["group"] == {"source": "S"}
    assert group["count"] == 2
    assert group["counts"] == {
        "rows": 2, "missing_commit": 2, "missing_ingest": 1,
        "missing_published": 0, "degraded": 1, "suspect_published": 1, "legacy": 0,
    }
    assert group["missing_commit"] == 2
    assert group["missing_ingest"] == 1
    assert group["degraded"] == 1
    assert group["suspect_published"] == 1
    assert group["error_rate"] == 0.5
    classify_groups = {
        g["engine"]: g for g in report["raw"]["stage_groups"] if g["stage"] == "classify"
    }
    assert set(classify_groups) == {"llm", "rules"}
    llm = classify_groups["llm"]
    assert llm["count"] == 1 and llm["stage_rows"] == 1
    assert llm["degraded"] == 0 and llm["error_count"] == 0
    assert llm["error_rate"] == 0.0 and llm["missing"] == 0
    assert llm["metric_sample_count"] == 3
    rules = classify_groups["rules"]
    assert rules["count"] == 1 and rules["stage_rows"] == 1
    assert rules["degraded"] == 1 and rules["error_count"] == 1
    assert rules["error_rate"] == 1.0 and rules["missing"] == 1
    assert rules["metric_sample_count"] == 0


def test_freshness_projects_small_columns_and_streams_rows(tmp_path):
    """ISSUE-02：analyzed_articles 只查询报告实际读取的列，不能 SELECT *。"""
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _insert_row(
            conn, "small", source="srcS", state="complete", content_hash=H1,
            analyzed_at="2026-12-30 08:00:00",
            published_at_utc="2026-12-30T07:50:00Z",
            ingested_at="2026-12-30T07:55:00.000Z",
        )
        conn.execute(
            "UPDATE analyzed_articles SET body=?, body_html=?, input_parts_json=?,"
            " engine_metadata_json=? WHERE article_id=?",
            ("正文", "<p>body_html</p>", "{}", "{}", "small"),
        )
        conn.commit()
        statements: list[str] = []
        conn.set_trace_callback(statements.append)
        report = freshness.build_freshness_report(
            conn, since=SINCE, until=UNTIL, crawler=None, now=NOW
        )
    finally:
        conn.close()
    assert report["counts"]["rows"] == 1
    analyzed_sql = [
        sql for sql in statements
        if " from analyzed_articles" in " ".join(sql.lower().split())
    ]
    assert len(analyzed_sql) == 1
    projected = analyzed_sql[0].lower()
    assert "select *" not in projected
    for column in (
        "body", "body_html", "body_norm", "raw_content",
        "input_parts_json", "engine_metadata_json",
    ):
        assert column not in projected


def test_freshness_huge_body_html_never_enters_memory(tmp_path):
    """ISSUE-02：超大 body_html 不应被拉进 Python 内存，计数仍正确。"""
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _insert_row(
            conn, "big", source="srcBig", state="complete", content_hash=H2,
            analyzed_at="2026-12-30 08:00:00",
            published_at_utc="2026-12-30T07:50:00Z",
            ingested_at="2026-12-30T07:55:00.000Z",
        )
        conn.execute(
            "UPDATE analyzed_articles SET body_html=? WHERE article_id=?",
            ("x" * (8 * 1024 * 1024), "big"),
        )
        conn.commit()
        tracemalloc.start()
        try:
            report = freshness.build_freshness_report(
                conn, since=SINCE, until=UNTIL, crawler=None, now=NOW
            )
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
    finally:
        conn.close()
    assert report["counts"]["rows"] == 1
    assert report["counts"]["complete"] == 1
    assert report["raw"]["groups"][0]["group"] == {"source": "srcBig"}
    assert peak < 2 * 1024 * 1024, f"peak Python memory too high: {peak}"


def test_freshness_tolerates_old_table_missing_analysis_state(tmp_path):
    """ISSUE-02 边界：旧库缺 analysis_state 等列时按实际列投影，不抛 OperationalError。"""
    db_path = tmp_path / "old.db"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE analyzed_articles (
            article_id TEXT PRIMARY KEY,
            source TEXT NOT NULL,
            analyzed_at TEXT NOT NULL,
            ingested_at TEXT,
            published_at TEXT,
            published_at_utc TEXT,
            content_hash TEXT,
            hash_version TEXT,
            analysis_version TEXT,
            body_html TEXT
        );
        CREATE TABLE analysis_stage_runs (
            article_id TEXT, stage TEXT, status TEXT, engine TEXT,
            degraded INTEGER, content_hash TEXT, hash_version TEXT,
            queued_at TEXT, created_at TEXT, started_at TEXT,
            finished_at TEXT, updated_at TEXT
        );
        """
    )
    conn.execute(
        "INSERT INTO analyzed_articles (article_id, source, analyzed_at,"
        " ingested_at, published_at_utc, content_hash, hash_version,"
        " analysis_version, body_html) VALUES (?,?,?,?,?,?,?,?,?)",
        (
            "old1", "srcOld", "2026-12-30 08:00:00",
            "2026-12-30T07:55:00.000Z", "2026-12-30T07:50:00Z",
            H1, analysis_contract.HASH_VERSION, "av-old", "<p>old</p>",
        ),
    )
    conn.commit()
    conn.row_factory = sqlite3.Row
    try:
        report = freshness.build_freshness_report(
            conn, since=SINCE, until=UNTIL, crawler=None, now=NOW
        )
    finally:
        conn.close()
    counts = report["counts"]
    assert counts["rows"] == 1
    assert counts["legacy"] == 1
    assert counts["complete"] == 0
    assert counts["available"] == 0
    assert counts["missing_commit"] == 1
    assert counts["missing_ingest"] == 0
    assert counts["missing_published"] == 0
    group = report["raw"]["groups"][0]
    assert group["group"] == {"source": "srcOld"}
    assert group["count"] == 1
    assert group["counts"]["legacy"] == 1
