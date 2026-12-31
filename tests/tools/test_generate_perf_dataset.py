"""性能数据生成器：规模、覆盖、确定性、隔离目录与 SQLite 结构回归。"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest


@pytest.fixture(scope="module")
def generated(tmp_path_factory, perf_mod):
    out_dir = tmp_path_factory.mktemp("perf-eval") / "data"
    meta = perf_mod.generate_dataset(out_dir, seed=perf_mod.DEFAULT_SEED, count=5000)
    return out_dir, meta


def test_generates_5000_rows_with_required_coverage(generated, perf_mod) -> None:
    out_dir, meta = generated
    assert meta["rows"] == 5000
    assert meta["below_required_scale"] is False
    assert meta["sources"]["count"] == 60
    assert len(meta["timezones"]) >= 4
    assert all(count > 0 for count in meta["length_buckets"].values())
    assert all(count > 0 for count in meta["html_noise"].values())
    assert all(count > 0 for count in meta["content_quality"].values())
    for category in ("project_application", "industry_policy", "talent_application",
                     "enterprise_certification", "funding_subsidy", "other", "<null>"):
        assert meta["categories"].get(category, 0) > 0
    for key in ("body_null", "body_empty", "published_at_null", "published_at_utc_null",
                "category_null", "industry_null", "relevance_null", "value_null", "tags_empty"):
        assert meta["missing"][key] > 0, key
    assert meta["duplicates"]["duplicate_body_groups"] > 0
    assert meta["duplicates"]["duplicate_rows_in_groups"] > 0
    assert meta["chinese_punctuation"]["rows_with_punctuation"] > 1000
    assert len(meta["chinese_punctuation"]["distinct_punctuation"]) >= 8
    assert meta["body_length"]["min"] < 200 < meta["body_length"]["max"]
    assert meta["related_rows"]["article_tags"] > 0
    assert meta["related_rows"]["extractions"] > 0
    assert meta["related_rows"]["article_value_scores"] > 0
    assert meta["database_digest"].startswith("sha256:")
    schema = meta["sqlite_schema"]
    assert schema["user_version"] >= 1
    assert schema["journal_mode"] == "wal"
    assert schema["sqlite_version"]
    assert {"analyzed_articles", "article_tags", "extractions", "article_value_scores"} <= set(schema["tables"])
    assert schema["table_count"] == len(schema["tables"]) == len(schema["columns"])
    assert "body_html" in schema["columns"]["analyzed_articles"]
    assert "value_band" in schema["columns"]["analyzed_articles"]
    for index_name in ("idx_analyzed_category", "idx_analyzed_recency_utc", "idx_value_scores_version_band"):
        assert index_name in schema["indexes"], index_name
    assert schema["index_count"] == len(schema["indexes"])

    meta_file = json.loads((out_dir / perf_mod.META_FILENAME).read_text(encoding="utf-8"))
    assert meta_file == meta


def test_generated_database_matches_meta_and_features(generated, perf_mod) -> None:
    out_dir, meta = generated
    conn = sqlite3.connect(out_dir / perf_mod.DB_FILENAME)
    try:
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0] == 5000
        assert conn.execute("SELECT COUNT(*) FROM article_tags").fetchone()[0] == meta["related_rows"]["article_tags"]
        assert conn.execute("SELECT COUNT(*) FROM extractions").fetchone()[0] == meta["related_rows"]["extractions"]
        assert conn.execute("SELECT COUNT(*) FROM article_value_scores").fetchone()[0] == meta["related_rows"]["article_value_scores"]
        assert conn.execute("SELECT COUNT(*) FROM article_checklists").fetchone()[0] == meta["related_rows"]["article_checklists"]
        sources = conn.execute("SELECT COUNT(DISTINCT source) FROM analyzed_articles").fetchone()[0]
        assert sources == 60
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles WHERE body IS NULL").fetchone()[0] > 0
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles WHERE body = ''").fetchone()[0] > 0
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles WHERE published_at IS NULL").fetchone()[0] > 0
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles WHERE published_at_utc IS NULL").fetchone()[0] > 0
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles WHERE category IS NULL").fetchone()[0] > 0
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles WHERE industry IS NULL").fetchone()[0] > 0
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles WHERE value_score IS NULL").fetchone()[0] > 0
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles WHERE title_norm IS NULL").fetchone()[0] == 0
        # 超长正文与短正文都存在，中文标点已写入
        assert conn.execute("SELECT MAX(content_length) FROM analyzed_articles").fetchone()[0] >= 5000
        assert conn.execute("SELECT MIN(content_length) FROM analyzed_articles WHERE body IS NOT NULL AND body <> ''").fetchone()[0] < 200
        punct_row = conn.execute("SELECT body FROM analyzed_articles WHERE body LIKE '%？%' OR body LIKE '%《%' LIMIT 1").fetchone()
        assert punct_row is not None
        noisy_html = conn.execute("SELECT body_html FROM analyzed_articles WHERE body_html LIKE '%advertisement%' LIMIT 1").fetchone()
        assert noisy_html is not None
        script_html = conn.execute("SELECT body_html FROM analyzed_articles WHERE body_html LIKE '%__perf_track%' LIMIT 1").fetchone()
        assert script_html is not None
        bad_url = conn.execute("SELECT COUNT(*) FROM analyzed_articles WHERE url NOT LIKE 'https://perf.invalid/%'").fetchone()[0]
        assert bad_url == 0
        # 重复正文组
        dup_groups = conn.execute(
            "SELECT COUNT(*) FROM (SELECT body FROM analyzed_articles WHERE body IS NOT NULL AND body <> '' "
            "GROUP BY body HAVING COUNT(*) > 1)"
        ).fetchone()[0]
        assert dup_groups == meta["duplicates"]["duplicate_body_groups"]
        # 多时区体现在 published_at 与 published_at_utc 的差值不同（例如 America/New_York 为 -5 小时 + 5 小时）
        offsets = conn.execute(
            "SELECT DISTINCT substr(published_at, 12, 2) FROM analyzed_articles "
            "WHERE published_at IS NOT NULL AND published_at_utc IS NOT NULL LIMIT 200"
        ).fetchall()
        assert len(offsets) > 6
    finally:
        conn.close()


def test_same_seed_rebuilds_identically(generated, perf_mod, tmp_path: Path) -> None:
    _, meta = generated
    out2 = tmp_path / "again"
    meta2 = perf_mod.generate_dataset(out2, seed=perf_mod.DEFAULT_SEED, count=5000)
    assert meta2["database_digest"] == meta["database_digest"]
    assert meta2 == meta
    assert (out2 / perf_mod.META_FILENAME).read_bytes() == (
        generated[0] / perf_mod.META_FILENAME
    ).read_bytes()
    conn1 = sqlite3.connect(generated[0] / perf_mod.DB_FILENAME)
    conn2 = sqlite3.connect(out2 / perf_mod.DB_FILENAME)
    try:
        q = "SELECT article_id, source, title, body, published_at, published_at_utc, value_score FROM analyzed_articles ORDER BY article_id LIMIT 200"
        assert conn1.execute(q).fetchall() == conn2.execute(q).fetchall()
    finally:
        conn1.close()
        conn2.close()


def test_different_seed_changes_dataset(perf_mod, tmp_path: Path) -> None:
    meta_a = perf_mod.generate_dataset(tmp_path / "a", seed=1, count=300)
    meta_b = perf_mod.generate_dataset(tmp_path / "b", seed=2, count=300)
    assert meta_a["database_digest"] != meta_b["database_digest"]


def test_refuses_protected_paths_and_requires_force(perf_mod, repo_root: Path, tmp_path: Path) -> None:
    for protected in (repo_root / "data", repo_root / "data_live", repo_root / "backups", repo_root / "fixtures"):
        with pytest.raises(perf_mod.PerfDatasetError):
            perf_mod.generate_dataset(protected, count=5, force=True)
    with pytest.raises(perf_mod.PerfDatasetError):
        perf_mod.generate_dataset(repo_root / "tracked-output", count=5, force=True)
    target = tmp_path / "small"
    perf_mod.generate_dataset(target, seed=7, count=12)
    with pytest.raises(perf_mod.PerfDatasetError):
        perf_mod.generate_dataset(target, seed=7, count=12)
    meta = perf_mod.generate_dataset(target, seed=7, count=12, force=True)
    assert meta["rows"] == 12
    assert meta["below_required_scale"] is True


def test_cli_safety_and_output(perf_mod, repo_root: Path, tmp_path: Path, capsys) -> None:
    assert perf_mod.main(["--out-dir", str(repo_root / "data_live"), "--count", "5", "--force"]) == 2
    out_dir = tmp_path / "cli-out"
    assert perf_mod.main(["--out-dir", str(out_dir), "--count", "24", "--seed", "3"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["rows"] == 24
    assert (out_dir / "insight.db").exists()
    assert (out_dir / "dataset-meta.json").exists()

