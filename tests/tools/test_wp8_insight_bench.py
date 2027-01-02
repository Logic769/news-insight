"""WP8 insight 基准脚本：隔离输出守卫、必需场景、正确性断言与无正文报告。"""

from __future__ import annotations

import json

import pytest


@pytest.fixture(scope="module")
def wp8_bench():
    import wp8_insight_bench

    return wp8_insight_bench


def test_guard_out_dir_allows_tmp_and_local_only(wp8_bench, tmp_path, repo_root):
    assert wp8_bench._guard_out_dir(tmp_path / "reports") == (tmp_path / "reports").resolve()
    for protected in (repo_root / "data", repo_root / "data_live", repo_root / "backups"):
        with pytest.raises(wp8_bench.BenchError):
            wp8_bench._guard_out_dir(protected / "wp8")
    with pytest.raises(wp8_bench.BenchError):
        wp8_bench._guard_out_dir(repo_root / "app")


def test_run_benchmark_small_dataset_and_report_has_no_content(wp8_bench, tmp_path):
    report = wp8_bench.run_benchmark(rows=360, iterations=1, warmup=0, write_rounds=1)
    errors = report["correctness"]
    assert errors["passed"] is True
    assert errors["checks"]["default_pagination_equals_snapshot"] is True
    assert errors["checks"]["page10_and_boundaries_match"] is True
    assert errors["checks"]["tie_breaker_article_id_desc"] is True
    assert errors["checks"]["filtered_pagination_and_totals"]["category_date"]["rows"] >= 1
    assert errors["checks"]["semantic_candidate_metadata_equivalence"][
        "metadata_equal_with_and_without_body"
    ] is True
    assert errors["checks"]["semantic_candidate_metadata_equivalence"]["candidate_rows"] == 360
    assert errors["checks"]["permission_isolation"]["favorites_isolated"] is True
    assert errors["checks"]["permission_isolation"]["history_isolated"] is True
    assert errors["checks"]["permission_isolation"]["search_history_isolated"] is True
    assert errors["write_batch"]["inserted_rows"] == 10
    assert errors["write_batch"]["replay_idempotent"] is True
    assert errors["write_batch"]["tags_replaced_not_accumulated"] is True

    assert report["meta"]["rows"] == 360
    assert report["meta"]["embedding"]["deterministic_fake"] is True
    assert report["database_size"]["with_new_indexes"]["db_bytes"] > 0
    assert report["migration"]["verified_indexes_present"] is True
    assert report["migration"]["init_db_ms"] >= 0

    required = {
        "list_default", "detail", "list_page10", "filter_category_date",
        "filter_source_date", "filter_band", "filter_industry", "keyword_2char",
        "keyword_4char", "keyword_no_result", "offset_past_end_new",
        "offset_past_end_legacy_select", "semantic_candidates_light",
        "semantic_candidates_with_body", "batch_write_10",
    }
    assert required <= set(report["timings_ms"]["before"])
    assert required <= set(report["timings_ms"]["after"])
    assert {"list_default", "filter_category_date", "filter_source_date", "filter_band",
            "filter_industry", "semantic_candidates_light",
            "semantic_candidates_with_body"} <= set(report["explain"]["before"])
    assert set(report["explain"]["before"]) == set(report["explain"]["after"])
    for stats in report["timings_ms"]["after"].values():
        assert {"min_ms", "median_ms", "p95_ms", "samples"} <= set(stats)

    files = wp8_bench.write_reports(report, tmp_path / "reports")
    json_path = tmp_path / "reports" / "wp8-insight-bench.json"
    md_path = tmp_path / "reports" / "wp8-insight-bench.md"
    assert files["json"] == str(json_path) and files["markdown"] == str(md_path)
    loaded = json.loads(json_path.read_text(encoding="utf-8"))
    assert loaded == report
    markdown = md_path.read_text(encoding="utf-8")
    assert "WP8 insight DB" in markdown and "| scenario |" in markdown

    serialized = json_path.read_text(encoding="utf-8") + "\n" + markdown
    # 报告只含聚合指标/计划：不得出现合成正文、标题、URL 或筛选词。
    for forbidden in (
        "wp8 benchmark write payload", "bench.invalid", "WP8 标题",
        "perf-src-", "2026-12-30T", "tmpdir",
    ):
        assert forbidden not in serialized, forbidden
