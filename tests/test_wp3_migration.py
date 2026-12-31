"""WP3 additive schema/migration and read-only failure behavior."""

from __future__ import annotations

import os
import sqlite3
import stat

import pytest

from app import db

OLD_SCHEMA = """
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
"""


def test_wp3_migration_is_additive_idempotent_and_keeps_norm_version(tmp_path):
    path = tmp_path / "old.db"
    raw = sqlite3.connect(path)
    raw.executescript(OLD_SCHEMA)
    raw.execute(
        "INSERT INTO analyzed_articles (article_id, source, url, title, body, analyzed_at)"
        " VALUES ('legacy', 's', 'https://example.com/legacy', '旧标题', '旧正文', '2026-01-01 00:00:00')"
    )
    raw.execute("INSERT INTO runs (started_at, mode) VALUES ('2026-01-01 00:00:00', 'demo')")
    raw.commit()
    raw.close()

    db.init_db(path)
    conn = db.connect(path)
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(analyzed_articles)")}
        assert {
            "content_hash", "hash_version", "analysis_version", "input_parts_json",
            "source_updated_at", "source_run_id", "ingested_at", "analysis_state",
        } <= cols
        run_cols = {r[1] for r in conn.execute("PRAGMA table_info(runs)")}
        assert {
            "run_key", "trigger", "namespace", "analysis_version", "cursor_from",
            "cursor_to", "heartbeat_at", "error_category",
        } <= run_cols
        tables = {
            r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        assert {
            "ingest_events", "analysis_article_inputs", "analysis_stage_runs",
            "analysis_stage_results",
        } <= tables
        indexes = {
            r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='index'")
        }
        assert {
            "idx_ingest_events_article", "idx_article_inputs_article",
            "idx_stage_runs_article", "idx_stage_runs_reuse", "idx_stage_runs_lease",
            "idx_stage_runs_claim", "idx_stage_runs_run_status", "idx_stage_runs_generation",
            "idx_analyzed_content_hash", "idx_analyzed_state", "idx_runs_started",
        } <= indexes
        stage_cols = {r[1] for r in conn.execute("PRAGMA table_info(analysis_stage_runs)")}
        assert {
            "lease_owner", "lease_until", "heartbeat_at", "lease_epoch", "reuse_of",
            "degraded", "fallback_reason", "duration_ms", "queued_at", "retry_count",
            "provider_attempts", "budget_deferrals", "retry_after_at",
        } <= stage_cols
        row = conn.execute(
            "SELECT analysis_state, content_hash, ingested_at, source_run_id"
            " FROM analyzed_articles WHERE article_id='legacy'"
        ).fetchone()
        assert tuple(row) == ("legacy", None, None, None)
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0] == 1
        # user_version 仍是检索归一版本，不是 WP3 schema 版本。
        assert conn.execute("PRAGMA user_version").fetchone()[0] == db._NORM_VERSION == 2
    finally:
        conn.close()

    db.init_db(path)
    db.init_db(path)
    conn = db.connect(path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0] == 1
        assert conn.execute("PRAGMA user_version").fetchone()[0] == db._NORM_VERSION
    finally:
        conn.close()


def test_wp3_readonly_missing_new_table_fails_with_clear_message(tmp_path):
    db_path = tmp_path / "insight.db"
    db.init_db(db_path)
    conn = db.connect(db_path)
    conn.execute("DROP TABLE analysis_stage_runs")
    conn.execute("PRAGMA journal_mode=DELETE")
    conn.commit()
    conn.close()
    os.chmod(db_path, stat.S_IREAD)
    try:
        with pytest.raises(RuntimeError) as ctx:
            db.init_db(db_path)
        assert "analysis_stage_runs" in str(ctx.value)
        assert "表" in str(ctx.value)
    finally:
        os.chmod(db_path, stat.S_IWRITE | stat.S_IREAD)


def test_wp3_readonly_missing_new_column_fails_with_clear_message(tmp_path):
    db_path = tmp_path / "insight.db"
    db.init_db(db_path)
    conn = db.connect(db_path)
    conn.execute("DROP INDEX IF EXISTS idx_analyzed_state")
    conn.execute("ALTER TABLE analyzed_articles DROP COLUMN analysis_state")
    conn.execute("PRAGMA journal_mode=DELETE")
    conn.commit()
    conn.close()
    os.chmod(db_path, stat.S_IREAD)
    try:
        with pytest.raises(RuntimeError) as ctx:
            db.init_db(db_path)
        assert "analysis_state" in str(ctx.value)
        assert "列" in str(ctx.value)
    finally:
        os.chmod(db_path, stat.S_IWRITE | stat.S_IREAD)


def test_wp3_complete_schema_readonly_init_is_noop(tmp_path):
    db_path = tmp_path / "insight.db"
    db.init_db(db_path)
    conn = db.connect(db_path)
    conn.execute("PRAGMA journal_mode=DELETE")
    conn.commit()
    conn.close()
    os.chmod(db_path, stat.S_IREAD)
    try:
        db.init_db(db_path)
    finally:
        os.chmod(db_path, stat.S_IWRITE | stat.S_IREAD)
