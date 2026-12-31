"""WP6 offline stage evaluator tests (hand-computed metrics, slices, CI, gates)."""

from __future__ import annotations

import json
import math
from pathlib import Path

import eval_stage_strategies as ev
import pytest


def _record(rid, source, category, industry, tags, relevance, band, *, length="medium", html="low", cq="clean", split="test", frozen=True):
    gold = {
        "clean_body": f"sentinel-body-{rid} should never be emitted",
        "category": category,
        "industry": industry,
        "tags": list(tags),
        "relevance": relevance,
        "value_band": band,
        "extractions": {},
    }
    annotation = {
        "status": "arbitrated",
        "annotator_a": {"annotator_id": "a", "annotated_at": "2026-01-01T00:00:00Z", "labels": gold},
        "annotator_b": {"annotator_id": "b", "annotated_at": "2026-01-01T00:00:00Z", "labels": gold},
        "arbitration": {
            "arbitrator_id": "c", "resolved_at": "2026-01-02T00:00:00Z",
            "labels": gold, "disagreements": [],
        },
        "agreement": None,
    }
    return {
        "schema_version": "gold-1",
        "record_id": rid,
        "article_hash": "sha256:" + f"{abs(hash(rid)) % (16 ** 64):064x}",
        "source_id": source,
        "split": split,
        "stratum": {
            "source": source, "category": category, "length_bucket": length,
            "html_noise": html, "content_quality": cq,
        },
        "local_locator": None,
        "annotation": annotation,
        "gold": gold,
        "gold_frozen": frozen,
    }


def _write_jsonl(path: Path, rows) -> Path:
    path.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")
    return path


def _four_records():
    return [
        _record("rec-0001", "src-aaa1", "project_application", "next_gen_it", ["project_application", "ai"], 90, "high", length="short"),
        _record("rec-0002", "src-aaa2", "project_application", "new_energy", ["ai"], 70, "medium", length="medium"),
        _record("rec-0003", "src-aaa1", "industry_policy", "next_gen_it", ["finance"], 40, "low", length="long"),
        _record("rec-0004", "src-aaa2", "industry_policy", "new_energy", [], 20, "low", length="short"),
    ]


def _baseline_rows():
    return [
        {"record_id": "rec-0001", "predictions": {
            "category": "project_application", "industry": "next_gen_it",
            "tags": ["project_application", "ai"], "relevance": 60, "value_band": "high", "value_score": 0.9,
        }},
        {"record_id": "rec-0002", "predictions": {
            "category": "industry_policy", "industry": "new_energy",
            "tags": ["project_application"],
        }},
        {"record_id": "rec-0003", "predictions": {
            "category": "industry_policy", "industry": "next_gen_it",
            "tags": ["finance"], "relevance": 70, "value_band": "low", "value_score": 0.3,
        }},
        {"record_id": "rec-0004", "predictions": {
            "category": "industry_policy", "industry": "new_energy",
            "tags": [], "relevance": 10, "value_band": "medium", "value_score": 0.1,
        }},
    ]


def test_hand_computed_stage_metrics_slices_ci_and_comparison(tmp_path):
    gold = _write_jsonl(tmp_path / "gold.jsonl", _four_records())
    base = _write_jsonl(tmp_path / "base.jsonl", _baseline_rows())
    candidate_rows = [{"record_id": r["record_id"], "predictions": {
        k: v for k, v in r["predictions"].items() if k != "industry"
    }} for r in _baseline_rows()]
    cand = _write_jsonl(tmp_path / "candidate.jsonl", candidate_rows)
    empty_rows = [{"record_id": r["record_id"], "predictions": {}} for r in _baseline_rows()]
    empty = _write_jsonl(tmp_path / "empty.jsonl", empty_rows)
    slice_map = {
        "rec-0001": {"published_at": "2026-01-05T10:00:00Z"},
        "rec-0002": {"published_at": "2026-01-20T10:00:00Z"},
        "rec-0003": {"published_at": "2026-02-01T10:00:00Z"},
        "rec-0004": {"published_at": "2026-02-18T10:00:00Z"},
    }
    slice_path = tmp_path / "slices.json"
    slice_path.write_text(json.dumps(slice_map), encoding="utf-8")
    targets_path = tmp_path / "targets.json"
    targets = {"rec-0001": 0.9, "rec-0002": 0.6, "rec-0003": 0.3, "rec-0004": 0.1}
    targets_path.write_text(json.dumps(targets), encoding="utf-8")
    result = ev.evaluate(
        gold_path=gold, baseline_pred=base, baseline_name="llm",
        candidates=[("rules", cand), ("empty", empty)],
        split="test", include_unfrozen=False, bootstrap=20, seed=20261230,
        ndcg_k=3, relevant_threshold=60.0, tolerance=10.0,
        slice_map=slice_map, value_targets=targets,
    )
    assert result["dataset"]["kind"] == "gold"
    assert result["dataset"]["n_records"] == 4
    assert result["dataset"]["acceptance_eligible"] is False
    assert any(b == "sample_size_below_500" for b in result["dataset"]["blockers"])
    llm = result["strategies"]["llm"]["stages"]
    # category: 3/4 correct; confusion matrix hand counts
    cat = llm["category"]
    assert cat["available"] is True and cat["coverage"] == 1.0
    assert cat["metrics"]["accuracy"]["value"] == pytest.approx(0.75)
    assert cat["confusion_matrix"]["project_application"] == {
        "industry_policy": 1, "project_application": 1,
    }
    assert cat["confusion_matrix"]["industry_policy"]["industry_policy"] == 2
    assert cat["metrics"]["macro_f1"]["ci_low"] is not None
    # industry: all correct
    assert llm["industry"]["metrics"]["accuracy"]["value"] == pytest.approx(1.0)
    # tags: micro P/R/F1=.75, exact=.75
    tags = llm["tags"]["metrics"]
    assert tags["micro_precision"]["value"] == pytest.approx(0.75)
    assert tags["micro_recall"]["value"] == pytest.approx(0.75)
    assert tags["micro_f1"]["value"] == pytest.approx(0.75)
    assert tags["exact_match"]["value"] == pytest.approx(0.75)
    assert tags["macro_precision"]["ci_low"] is not None
    assert tags["macro_recall"]["ci_low"] is not None
    # relevance: missing r2 penalised as 100 for MAE, excluded from ranking metrics
    rel = llm["relevance"]
    assert rel["coverage"] == pytest.approx(0.75)
    assert rel["present"] == 3 and rel["missing"] == 1
    rm = rel["metrics"]
    assert rm["mae"]["value"] == pytest.approx(42.5)
    assert rm["mae_non_null"]["value"] == pytest.approx(70.0 / 3.0, abs=1e-5)
    assert rm["within_tolerance"]["value"] == pytest.approx(0.25)
    assert rm["spearman"]["value"] == pytest.approx(0.5)
    assert rm["kendall"]["value"] == pytest.approx(1.0 / 3.0, abs=1e-5)
    assert rm["mrr_at_k"]["value"] == pytest.approx(0.5)
    assert rm["exact_match"]["ci_low"] is not None
    g90 = 2.0 ** 0.9 - 1
    g40 = 2.0 ** 0.4 - 1
    g20 = 2.0 ** 0.2 - 1
    dcg = g40 / math.log2(2) + g90 / math.log2(3) + g20 / math.log2(4)
    idcg = g90 / math.log2(2) + g40 / math.log2(3) + g20 / math.log2(4)
    assert rm["ndcg_at_k"]["value"] == pytest.approx(dcg / idcg, abs=1e-5)
    # value: band accuracy 2/4, ordinal MAE=1/3, Spearman=0.866025; numeric targets present
    val = llm["value"]
    vm = val["metrics"]
    assert vm["accuracy"]["value"] == pytest.approx(0.5)
    assert vm["band_accuracy"]["value"] == pytest.approx(0.5)
    assert vm["band_mae"]["value"] == pytest.approx(1.0 / 3.0)
    assert vm["band_spearman"]["value"] == pytest.approx(math.sqrt(3) / 2, abs=1e-5)
    assert vm["value_score"]["available"] is True
    assert vm["value_score"]["mae"]["value"] == pytest.approx(0.0)
    assert vm["value_score"]["spearman"]["value"] == pytest.approx(1.0)
    assert vm["mae_unit"] == "value_score"
    # candidate missing industry predictions: explicit unavailable/coverage, comparison unavailable
    rules = result["strategies"]["rules"]["stages"]
    assert rules["industry"]["available"] is False
    assert rules["industry"]["reason"] == "no_predictions"
    assert rules["industry"]["coverage"] == 0.0
    assert result["comparisons"]["rules"]["stages"]["industry"]["available"] is False
    assert result["comparisons"]["rules"]["stages"]["category"]["available"] is True
    # empty predictions: every stage explicitly unavailable, not silently zero
    for stage in ("category", "industry", "tags", "relevance", "value"):
        assert result["strategies"]["empty"]["stages"][stage]["available"] is False
        assert result["strategies"]["empty"]["stages"][stage]["coverage"] == 0.0
    # slices: source/category/length/date/html_quality/industry groups present
    slices = result["strategies"]["llm"]["slices"]
    assert slices["date"]["available"] is True
    assert slices["date"]["groups"]["2026-01"]["n"] == 2
    assert slices["date"]["groups"]["2026-02"]["n"] == 2
    slice_cat = slices["category"]["groups"]["project_application"]["stages"]["category"]
    assert slice_cat["metrics"]["accuracy"]["ci_low"] is not None
    assert slices["source"]["groups"]["src-aaa1"]["n"] == 2
    assert slices["category"]["groups"]["project_application"]["n"] == 2
    assert slices["length"]["groups"]["short"]["n"] == 2
    assert slices["html_quality"]["groups"]["low"]["n"] == 4
    assert slices["industry"]["groups"]["next_gen_it"]["n"] == 2
    # no body sentinel in aggregate JSON
    assert "sentinel-body" not in json.dumps(result, ensure_ascii=False)
    # deterministic metrics with same seed (ignore generated_at)
    result2 = ev.evaluate(
        gold_path=gold, baseline_pred=base, baseline_name="llm",
        candidates=[("rules", cand), ("empty", empty)],
        split="test", include_unfrozen=False, bootstrap=20, seed=20261230,
        ndcg_k=3, relevant_threshold=60.0, tolerance=10.0,
        slice_map=slice_map, value_targets=value_targets_from(targets_path),
    )
    a, b = dict(result), dict(result2)
    a.pop("generated_at"), b.pop("generated_at")
    assert a == b


def value_targets_from(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def test_missing_date_slice_and_missing_value_targets_are_explicit(tmp_path):
    gold = _write_jsonl(tmp_path / "gold.jsonl", _four_records())
    base = _write_jsonl(tmp_path / "base.jsonl", _baseline_rows())
    result = ev.evaluate(
        gold_path=gold, baseline_pred=base, baseline_name="llm", candidates=[],
        split="test", include_unfrozen=False, bootstrap=0, seed=1,
        ndcg_k=3, relevant_threshold=60.0, tolerance=10.0,
    )
    llm = result["strategies"]["llm"]
    assert llm["slices"]["date"]["available"] is False
    assert llm["slices"]["date"]["reason"] == "date_slice_source_missing"
    vm = llm["stages"]["value"]["metrics"]
    assert vm["value_score"]["available"] is False
    assert vm["value_score"]["reason"] == "gold_value_target_missing"
    assert vm["mae_unit"].startswith("band_ordinal")
    assert vm["spearman_unit"].startswith("band_ordinal")
    assert "sentinel-body" not in json.dumps(result, ensure_ascii=False)


def test_synthetic_selftest_cli_reports_not_acceptance_eligible(tmp_path):
    out_json = tmp_path / "synthetic.json"
    out_md = tmp_path / "synthetic.md"
    code = ev.main([
        "--bootstrap", "20", "--out-json", str(out_json), "--out-md", str(out_md),
    ])
    assert code == 0
    result = json.loads(out_json.read_text(encoding="utf-8"))
    assert result["dataset"]["kind"] == "builtin_synthetic"
    assert result["dataset"]["acceptance_eligible"] is False
    assert result["dataset"]["final_report_eligible"] is False
    assert "synthetic_selftest_not_acceptance_data" in result["dataset"]["blockers"]
    assert "sample_size_below_500" in result["dataset"]["blockers"]
    assert result["strategies"]["synthetic_rules_candidate"]["stages"]["relevance"]["coverage"] == pytest.approx(11 / 12)
    assert result["strategies"]["synthetic_rules_candidate"]["stages"]["relevance"]["missing"] == 1
    text_json = out_json.read_text(encoding="utf-8")
    text_md = out_md.read_text(encoding="utf-8")
    assert "synthetic stage evaluation sample" not in text_json
    assert "synthetic stage evaluation sample" not in text_md
    assert "acceptance_eligible：False" in text_md
    assert "confusion" in text_md.lower() or "混淆矩阵" in text_md


def _gate_records(n=500, sources=50, per_source=10):
    cats = ev.EXPECTED_STRATA["category"]
    lengths = ev.EXPECTED_STRATA["length_bucket"]
    noises = ev.EXPECTED_STRATA["html_noise"]
    cqs = ev.EXPECTED_STRATA["content_quality"]
    records = []
    for i in range(n):
        src_index = i % sources
        records.append({
            "record_id": f"r-{i:04d}",
            "source_id": f"src-{src_index:04d}",
            "split": "test",
            "gold_frozen": True,
            "stratum": {
                "source": f"src-{src_index:04d}",
                "category": cats[i % len(cats)],
                "length_bucket": lengths[i % len(lengths)],
                "html_noise": noises[i % len(noises)],
                "content_quality": cqs[i % len(cqs)],
            },
        })
    return records


def test_acceptance_gate_checks_real_gold_shape_without_claiming_quality():
    records = _gate_records()
    # 500 records, 50 sources (10 each), every stratum value >= 10
    ok = ev._acceptance_checks(
        records, dataset_kind="gold", split="test", include_unfrozen=False, stats={},
    )
    assert ok["acceptance_eligible"] is True
    assert ok["blockers"] == []
    small = ev._acceptance_checks(
        records[:499], dataset_kind="gold", split="test", include_unfrozen=False, stats={},
    )
    assert small["acceptance_eligible"] is False
    assert "sample_size_below_500" in small["blockers"]
    assert "min_per_source_below_10" in small["blockers"]
    not_test = ev._acceptance_checks(
        records, dataset_kind="gold", split="dev", include_unfrozen=False, stats={},
    )
    assert "split_not_frozen_test" in not_test["blockers"]
    unfrozen = ev._acceptance_checks(
        records, dataset_kind="gold", split="test", include_unfrozen=True, stats={},
    )
    assert "unfrozen_gold_included" in unfrozen["blockers"]
    synthetic = ev._acceptance_checks(
        records, dataset_kind="builtin_synthetic", split="test", include_unfrozen=False, stats={},
    )
    assert "synthetic_selftest_not_acceptance_data" in synthetic["blockers"]
    skewed = _gate_records()
    for i in range(10):
        skewed[i]["source_id"] = "src-0001"
        skewed[i]["stratum"]["source"] = "src-0001"
    skewed_gate = ev._acceptance_checks(
        skewed, dataset_kind="gold", split="test", include_unfrozen=False, stats={},
    )
    assert "min_per_source_below_10" in skewed_gate["blockers"]
    one_cat = _gate_records()
    for rec in one_cat:
        rec["stratum"]["category"] = "project_application"
    layer_gate = ev._acceptance_checks(
        one_cat, dataset_kind="gold", split="test", include_unfrozen=False, stats={},
    )
    assert any(b.startswith("min_per_layer_below_10:category:") for b in layer_gate["blockers"])


def test_cli_rejects_invalid_arguments(tmp_path):
    assert ev.main(["--bootstrap", "-1"]) == 2
    assert ev.main(["--gold", str(tmp_path / "missing.jsonl"), "--pred", str(tmp_path / "p.jsonl")]) == 2


def test_missing_tags_prediction_is_penalised_not_perfect(tmp_path):
    gold = _write_jsonl(tmp_path / "gold.jsonl", _four_records())
    rows = [
        {"record_id": "rec-0001", "predictions": {"category": "project_application", "industry": "next_gen_it", "tags": ["project_application", "ai"], "relevance": 90, "value_band": "high"}},
        {"record_id": "rec-0002", "predictions": {"category": "project_application", "industry": "new_energy", "tags": ["ai"], "relevance": 70, "value_band": "medium"}},
        {"record_id": "rec-0003", "predictions": {"category": "industry_policy", "industry": "next_gen_it", "tags": ["finance"], "relevance": 40, "value_band": "low"}},
        {"record_id": "rec-0004", "predictions": {"category": "industry_policy", "industry": "new_energy", "relevance": 20, "value_band": "low"}},
    ]
    pred = _write_jsonl(tmp_path / "pred.jsonl", rows)
    result = ev.evaluate(
        gold_path=gold, baseline_pred=pred, baseline_name="llm", candidates=[],
        split="test", include_unfrozen=False, bootstrap=0, seed=1,
        ndcg_k=3, relevant_threshold=60.0, tolerance=10.0,
    )
    tags = result["strategies"]["llm"]["stages"]["tags"]
    assert tags["present"] == 3 and tags["missing"] == 1
    assert tags["coverage"] == pytest.approx(0.75)
    assert tags["available"] is True
    assert tags["missing_policy"] == "missing_prediction_counted_as_wrong_sentinel"
    # Missing row 4 is a wrong sentinel prediction: micro P=4/5, R=1, F1=8/9, exact=3/4.
    assert tags["metrics"]["micro_precision"]["value"] == pytest.approx(0.8)
    assert tags["metrics"]["micro_recall"]["value"] == pytest.approx(1.0)
    assert tags["metrics"]["micro_f1"]["value"] == pytest.approx(8.0 / 9.0)
    assert tags["metrics"]["exact_match"]["value"] == pytest.approx(0.75)
    assert tags["metrics"]["exact_match"]["value"] < 1.0
    assert ev.MISSING_PREDICTION_CLASS in tags["per_tag"]
    assert tags["per_tag"][ev.MISSING_PREDICTION_CLASS]["pred_count"] == 1
    assert tags["per_tag"][ev.MISSING_PREDICTION_CLASS]["f1"] == 0.0


def test_article_hash_prediction_keys_are_matched(tmp_path):
    records = _four_records()
    gold = _write_jsonl(tmp_path / "gold.jsonl", records)
    base_rows = []
    for rec, pred in zip(records, _baseline_rows(), strict=True):
        base_rows.append({
            "article_hash": rec["article_hash"],
            "predictions": pred["predictions"],
        })
    base = _write_jsonl(tmp_path / "hash-pred.jsonl", base_rows)
    result = ev.evaluate(
        gold_path=gold, baseline_pred=base, baseline_name="llm", candidates=[],
        split="test", include_unfrozen=False, bootstrap=0, seed=1,
        ndcg_k=3, relevant_threshold=60.0, tolerance=10.0,
    )
    llm = result["strategies"]["llm"]
    assert llm["prediction_rows"] == 4
    assert llm["prediction_key_map"]["mapped_article_hash_keys"] == 4
    assert llm["stages"]["category"]["available"] is True
    assert llm["stages"]["category"]["coverage"] == 1.0
    assert llm["stages"]["category"]["metrics"]["accuracy"]["value"] == pytest.approx(0.75)


def test_acceptance_requires_complete_prediction_coverage(tmp_path):
    gold = _write_jsonl(tmp_path / "gold.jsonl", _four_records())
    one_row = _write_jsonl(tmp_path / "one.jsonl", [{
        "record_id": "rec-0001",
        "predictions": {
            "category": "project_application", "industry": "next_gen_it",
            "tags": ["project_application", "ai"], "relevance": 90, "value_band": "high",
        },
    }])
    result = ev.evaluate(
        gold_path=gold, baseline_pred=one_row, baseline_name="llm", candidates=[],
        split="test", include_unfrozen=False, bootstrap=0, seed=1,
        ndcg_k=3, relevant_threshold=60.0, tolerance=10.0,
    )
    assert result["dataset"]["acceptance_eligible"] is False
    assert "prediction_rows_incomplete:llm" in result["dataset"]["blockers"]
    assert any(b.startswith("prediction_coverage_incomplete:llm:") for b in result["dataset"]["blockers"])
    full = {
        "llm": {
            "prediction_rows": 4,
            "stages": {s: {"available": True, "coverage": 1.0, "missing": 0} for s in ("category", "industry", "relevance", "tags", "value")},
        }
    }
    assert ev._prediction_coverage_blockers(full, 4) == []
    partial = {
        "llm": {
            "prediction_rows": 1,
            "stages": {s: {"available": True, "coverage": 0.25, "missing": 3} for s in ("category", "industry", "relevance", "tags", "value")},
        }
    }
    blockers = ev._prediction_coverage_blockers(partial, 4)
    assert "prediction_rows_incomplete:llm" in blockers
    assert "prediction_coverage_incomplete:llm:relevance" in blockers


def test_provenance_records_hashes_baseline_version_prompt_temperature(tmp_path):
    gold = _write_jsonl(tmp_path / "gold.jsonl", _four_records())
    base = _write_jsonl(tmp_path / "base.jsonl", _baseline_rows())
    out_json = tmp_path / "out.json"
    code = ev.main([
        "--gold", str(gold), "--baseline-pred", str(base),
        "--baseline-version", "llm-baseline-v1", "--prompt-version", "prompt-v2",
        "--temperature", "0.15", "--bootstrap", "0", "--out-json", str(out_json),
    ])
    assert code == 0
    result = json.loads(out_json.read_text(encoding="utf-8"))
    prov = result["provenance"]
    assert prov["tool_version"] == ev.TOOL_VERSION
    assert prov["baseline"]["name"] == "llm"
    assert prov["baseline"]["version"] == "llm-baseline-v1"
    assert prov["baseline"]["prompt_version"] == "prompt-v2"
    assert prov["baseline"]["temperature"] == pytest.approx(0.15)
    assert prov["inputs"]["gold"] == ev._sha256_file(gold)
    assert prov["inputs"]["baseline_pred"] == ev._sha256_file(base)
    assert prov["inputs"]["gold"].startswith("sha256:")
    assert prov["snapshot_hash"] == result["dataset"]["snapshot_hash"]
    assert len(prov["snapshot_hash"]) == len("sha256:") + 64
