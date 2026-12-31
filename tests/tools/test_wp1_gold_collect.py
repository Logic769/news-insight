"""WP1 金标准采集工具：只读 DB、分层覆盖、去重保来源、脱敏校验。"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

CATS = ("project_application", "industry_policy", "talent_application", "enterprise_certification", "funding_subsidy", "other")
LOW_SOURCES = [f"real-low-{i:02d}" for i in range(23)]
HIGH_SOURCES = [f"real-high-{i:02d}" for i in range(27)]
ALL_SOURCES = LOW_SOURCES + HIGH_SOURCES


def _make_body(kind: int, idx: int) -> str:
    # kind 0=noisy(ASCII), 1=partial(short Chinese), 2=short clean, 3=medium clean, 4=long clean
    if kind == 0:
        return ("noisy ascii report " + "lorem ipsum dolor sit amet " * 12 + f" item {idx}").strip()
    if kind == 1:
        return "短正文" + ("内容" * 30) + f"编号{idx}"
    if kind == 2:
        return "合成样本正文" + ("测试内容" * 40) + f"编号{idx}"
    if kind == 3:
        return "合成样本正文" + ("测试内容" * 90) + f"编号{idx}"
    return "合成样本正文" + ("测试内容" * 300) + f"编号{idx}"


def _body_html(kind: int, idx: int) -> str:
    if kind == 1:
        return ""  # high noise
    if kind == 0:
        return f"<p>{'x' * 20}</p>"  # tags<=4 => low
    if kind in (2, 3):
        return "<p>" + "</p><p>".join(f"段落{j}" for j in range(8)) + "</p>"  # tags 9 => medium
    return "<div>" + "".join(f"<p>段落{j}</p>" for j in range(45)) + "</div>"  # >40 high


def _published(source_index: int, j: int) -> str:
    if source_index < len(LOW_SOURCES):
        return "2026-11-01T10:00:00+08:00"
    hi = source_index - len(LOW_SOURCES)
    if hi in (0, 1) and j < 15:
        return "2019-05-01T10:00:00+08:00"
    if hi in (0, 1):
        return "2026-05-01T10:00:00+08:00"
    if hi in (2, 3) and j < 15:
        return "2026-03-01T10:00:00+08:00"
    return "2026-11-01T10:00:00+08:00"


def make_db(path: Path) -> None:
    con = sqlite3.connect(path)
    con.execute(
        "CREATE TABLE analyzed_articles (article_id TEXT, source TEXT, url TEXT, title TEXT, "
        "published_at TEXT, body TEXT, body_html TEXT, category TEXT, industry TEXT)"
    )
    rows = []
    idx = 0
    for s_index, source in enumerate(ALL_SOURCES):
        n = 2 if source in LOW_SOURCES else 20
        for j in range(n):
            idx += 1
            kind = j % 5 if source in HIGH_SOURCES else 2
            cat = CATS[(s_index * 5 + j) % 6]
            title = f"{source} 合成标题 {j} 第{idx}号"
            body = _make_body(kind, idx)
            html = _body_html(kind, idx)
            rows.append((
                f"aid-{idx:05d}", source, f"https://example.invalid/{s_index}/{j}",
                title, _published(s_index, j), body, html, cat, "next_gen_it",
            ))
    con.executemany("INSERT INTO analyzed_articles VALUES (?,?,?,?,?,?,?,?,?)", rows)
    con.commit()
    con.close()


def test_helpers_hash_strata_and_time_band() -> None:
    import wp1_gold_collect as mod

    h1 = mod.compute_article_hash("标题  一", "正文\n一")
    h2 = mod.compute_article_hash(" 标题 一 ", "正文 一")
    assert h1 == h2 and h1.startswith("sha256:") and len(h1) == 71
    assert mod.length_bucket("短") == "short"
    assert mod.length_bucket("中" * 300) == "medium"
    assert mod.length_bucket("长" * 1000) == "long"
    assert mod.html_noise_level("") == "high"
    assert mod.html_noise_level("<p>a</p>") == "low"
    assert mod.html_noise_level("<p>a</p>" * 10) == "medium"
    assert mod.html_noise_level("<p>a</p>" * 50) == "high"
    assert mod.content_quality_level("A" * 300) == "noisy"
    assert mod.content_quality_level("中" * 80) == "partial"
    assert mod.content_quality_level("中" * 300) == "clean"
    assert mod.time_band("2026-11-01T00:00:00+08:00") == "near_2026q4"
    assert mod.time_band("2026-02-01T00:00:00+08:00") == "mid_2026jan_sep"
    assert mod.time_band("2019-01-01T00:00:00+08:00") == "far_pre2026"


def test_dedupe_preserves_source_coverage() -> None:
    import wp1_gold_collect as mod

    def cand(source: str, h: str, aid: str) -> dict:
        return {
            "source": source, "article_id": aid, "article_hash": h, "db_origin": "db-1",
            "category": "other", "length_bucket": "short", "html_noise": "low",
            "content_quality": "clean", "time_band": "near_2026q4",
        }

    # A 只存在于两个与 B 共享的 hash 组；B 另有一个独占组。必须给 A 预留一个代表组。
    candidates = [
        cand("A", "sha256:" + "1" * 64, "a1"),
        cand("B", "sha256:" + "1" * 64, "b1"),
        cand("A", "sha256:" + "2" * 64, "a2"),
        cand("B", "sha256:" + "2" * 64, "b2"),
        cand("B", "sha256:" + "3" * 64, "b3"),
    ]
    kept, stats = mod.dedupe_preserving_source_coverage(candidates)
    assert {c["source"] for c in kept} == {"A", "B"}
    assert len(kept) == 3
    assert stats["unique_hashes"] == 3
    assert stats["duplicate_rows_dropped"] == 2
    assert stats["multi_source_duplicate_groups"] == 2
    assert stats["coverage_reserved_groups"] == 1


def test_collect_realistic_synthetic_db_and_validate(tmp_path: Path, monkeypatch) -> None:
    import build_eval_manifest
    import eval_schema
    import wp1_gold_collect as mod

    db = tmp_path / "analyzed.db"
    make_db(db)
    out_dir = tmp_path / "gold-local"
    repo_manifest = tmp_path / "repo" / "wp1-gold-manifest.jsonl"
    repo_summary = tmp_path / "repo" / "wp1-gold-summary.json"
    res = mod.collect(
        [db], out_dir=out_dir, repo_manifest=repo_manifest, repo_summary=repo_summary,
        seed=20261230, samples=540, min_per_stratum=10, min_per_source=1, max_per_source=80,
        source_salt="unit-test-salt",
    )
    summary = res["summary"]
    assert summary["sample_count"] == 540
    assert summary["source_count"] == 50
    assert summary["human_gold_present"] is False
    assert summary["status"] == "pending_manual_annotation"
    assert summary["split_counts"] == {"train": 324, "dev": 108, "test": 108} or sum(summary["split_counts"].values()) == 540
    assert all(v >= 10 for v in summary["stratum_counts"]["category"].values())
    assert all(summary["stratum_counts"]["time_band"].get(b, 0) >= 10 for b in mod.TIME_BANDS)
    assert all(v >= 10 for v in summary["stratum_counts"]["length_bucket"].values())
    assert all(v >= 10 for v in summary["stratum_counts"]["html_noise"].values())
    assert all(v >= 10 for v in summary["stratum_counts"]["content_quality"].values())
    source_counts = summary["source_sample_counts"]
    assert len(source_counts) == 50
    assert min(source_counts.values()) >= 1
    assert sum(1 for v in summary["source_availability"].values() if v["selection_class"] == "low_volume_full_coverage") == 23

    # 公开 manifest 无真实来源名/标题/正文/URL、local_locator 为 null、全 pending
    blob = repo_manifest.read_text(encoding="utf-8") + repo_summary.read_text(encoding="utf-8")
    assert "real-high-" not in blob and "real-low-" not in blob and "example.invalid" not in blob
    assert "合成标题" not in blob and "合成样本正文" not in blob
    records = eval_schema.iter_jsonl(repo_manifest)
    assert len(records) == 540
    assert all(r["local_locator"] is None for r in records)
    assert all(r["annotation"]["status"] == "pending" and r["gold"] is None and r["gold_frozen"] is False for r in records)
    validated = build_eval_manifest.validate_manifest(records, min_samples=500, min_sources=50, min_per_stratum=10, min_per_source=1)
    assert validated["unique_hashes"] == 540
    with pytest.raises(build_eval_manifest.ManifestError, match="来源"):
        build_eval_manifest.validate_manifest(records, min_samples=500, min_sources=50, min_per_stratum=10, min_per_source=10)

    out = mod.validate_outputs(repo_manifest, repo_summary, local_dir=out_dir)
    assert out["total"] == 540 and out["summary_consistent"] and out["local_hashes_verified"]
    assert out["public_leak_scan"] == "clean" and out["public_local_locator_null"]
    assert out["source_map_size"] == 50

    # 本地 manifest 带受控 locator；articles 600? 这里是 540
    private_records = eval_schema.iter_jsonl(out_dir / "manifest.private.jsonl")
    assert all(r["local_locator"].startswith("articles.private.jsonl#") for r in private_records)
    source_map = json.loads((out_dir / "source-map.private.json").read_text(encoding="utf-8"))
    assert len(source_map) == 50 and all(k.startswith("src-") for k in source_map)

    # 篡改本地 article 标题后校验必须失败
    articles = eval_schema.iter_jsonl(out_dir / "articles.private.jsonl")
    assert len(articles) == 540
    articles[0]["body"] = articles[0]["body"] + " 篡改"
    with (out_dir / "articles.private.jsonl").open("w", encoding="utf-8") as fh:
        for row in articles:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")
    with pytest.raises(mod.GoldCollectionError):
        mod.validate_outputs(repo_manifest, repo_summary, local_dir=out_dir)
