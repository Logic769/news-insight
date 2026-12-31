"""质量评分脚本：手算小样例的精确指标、bootstrap 确定性、防泄漏与校验。"""
from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path

import pytest


def make_labels(
    body: str,
    category: str,
    industry: str,
    tags: list[str],
    relevance: int,
    value_band: str | None,
    deadline: tuple,
) -> dict:
    """deadline = (value, raw_text, spans, null_reason)"""
    return {
        "clean_body": body,
        "category": category,
        "industry": industry,
        "tags": tags,
        "relevance": relevance,
        "value_band": value_band,
        "extractions": {
            "project_application.deadline": {
                "value": deadline[0],
                "raw_text": deadline[1],
                "spans": deadline[2],
                "null_reason": deadline[3],
            }
        },
    }


def make_record(index: int, labels: dict | None, *, split: str = "test", frozen: bool = True) -> dict:
    record_id = f"rec-{index}"
    source_id = f"src-test-000{index}"
    stratum_cat = labels["category"] if labels else "other"
    annotation = {
        "status": "pending",
        "annotator_a": None,
        "annotator_b": None,
        "arbitration": None,
    }
    if labels is not None:
        annotation = {
            "status": "arbitrated",
            "annotator_a": {"annotator_id": "a", "annotated_at": "2026-12-30", "labels": copy.deepcopy(labels)},
            "annotator_b": {"annotator_id": "b", "annotated_at": "2026-12-30", "labels": copy.deepcopy(labels)},
            "arbitration": {
                "arbitrator_id": "c",
                "resolved_at": "2026-12-30",
                "labels": copy.deepcopy(labels),
                "disagreements": [],
            },
        }
    return {
        "schema_version": "gold-1",
        "record_id": record_id,
        "article_hash": "sha256:" + hashlib.sha256(record_id.encode()).hexdigest(),
        "source_id": source_id,
        "split": split,
        "stratum": {
            "source": source_id,
            "category": stratum_cat,
            "length_bucket": "short",
            "html_noise": "low",
            "content_quality": "clean",
        },
        "local_locator": None,
        "annotation": annotation,
        "gold": copy.deepcopy(labels) if labels is not None else None,
        "gold_frozen": bool(labels is not None and frozen),
    }


def write_jsonl(path: Path, rows: list[dict]) -> Path:
    with path.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")
    return path


def manual_sample():
    labels = [
        make_labels("BODY_SECRET_你好，世界。", "project_application", "next_gen_it", ["project_application"], 90, "high",
                    ("2026-04-20", "2026年4月20日", [{"start": 0, "end": 10}], None)),
        make_labels("BODY_SECRET_第二条，正文。", "project_application", "other", ["subsidy"], 40, "low",
                    (None, None, [], "absent")),
        make_labels("BODY_SECRET_第三条；内容。", "other", "other", [], 70, "medium",
                    ("2026-05-01", "2026年5月1日", [{"start": 1, "end": 8}], None)),
        make_labels("BODY_SECRET_第四条：测试！", "other", "other", ["project_application"], 20, "low",
                    (None, None, [], "parse_failed")),
    ]
    records = [make_record(i + 1, lab) for i, lab in enumerate(labels)]
    predictions = [
        {"schema_version": "gold-1", "record_id": "rec-1", "predictions": {
            "clean_body": "BODY_SECRET_你好，世界。", "category": "project_application",
            "industry": "next_gen_it", "tags": ["project_application"], "relevance": 88, "value_band": "high",
            "extractions": {"project_application.deadline": {
                "value": "2026-04-20", "raw_text": "2026年4月20日",
                "spans": [{"start": 0, "end": 10}], "null_reason": None}},
        }},
        {"schema_version": "gold-1", "record_id": "rec-2", "predictions": {
            "clean_body": "BODY_SECRET_第二条，正文。", "category": "funding_subsidy",
            "industry": "other", "tags": [], "relevance": 40, "value_band": "low",
            "extractions": {"project_application.deadline": {
                "value": None, "raw_text": "", "spans": [], "null_reason": "absent"}},
        }},
        {"schema_version": "gold-1", "record_id": "rec-3", "predictions": {
            "clean_body": "BODY_SECRET_第三条内容。", "category": "other", "industry": "other",
            "tags": [], "relevance": 50, "value_band": "medium",
            "extractions": {"project_application.deadline": {
                "value": "2026-05-02", "raw_text": "x", "spans": [], "null_reason": None}},
        }},
        {"schema_version": "gold-1", "record_id": "rec-4", "predictions": {
            "clean_body": "BODY_SECRET_第四条：测试！", "category": "project_application",
            "industry": "other", "tags": ["project_application"], "relevance": 20, "value_band": "low",
            "extractions": {"project_application.deadline": {
                "value": "2026-06-01", "raw_text": "y", "spans": [], "null_reason": None}},
        }},
    ]
    return records, predictions


def test_metrics_match_hand_computed_sample(score_mod, tmp_path: Path) -> None:
    records, predictions = manual_sample()
    gold_path = write_jsonl(tmp_path / "gold.jsonl", records)
    pred_path = write_jsonl(tmp_path / "pred.jsonl", predictions)
    result = score_mod.score_eval(gold_path, pred_path, split="test", bootstrap=200, seed=20261230, tolerance=10)
    assert result["dataset"]["n_scored"] == 4
    assert result["dataset"]["split_filter"] == "test"
    assert result["dataset"]["n_missing_predictions"] == 0

    category = result["fields"]["classification"]["category"]
    assert category["accuracy"] == 0.5
    assert category["exact_match"] == 0.5
    assert category["macro_precision"] == 0.5
    assert category["macro_recall"] == 0.333333
    assert category["macro_f1"] == 0.388889
    assert category["micro_f1"] == 0.5
    assert category["classes"]["project_application"]["precision"] == 0.5
    assert category["classes"]["project_application"]["recall"] == 0.5
    assert category["classes"]["project_application"]["f1"] == 0.5
    assert category["classes"]["funding_subsidy"]["precision"] == 0.0
    assert category["classes"]["other"]["recall"] == 0.5
    assert category["confusion_matrix"]["project_application"] == {
        "funding_subsidy": 1, "other": 0, "project_application": 1
    }
    assert category["labels"] == ["funding_subsidy", "other", "project_application"]
    assert 0.0 <= category["accuracy_ci_95"][0] <= category["accuracy"] <= category["accuracy_ci_95"][1] <= 1.0
    assert category["null_rate"] == 0.0 and category["coverage"] == 1.0

    industry = result["fields"]["classification"]["industry"]
    assert industry["accuracy"] == 1.0
    assert industry["macro_f1"] == 1.0

    tags = result["fields"]["tags"]
    assert tags["exact_match"] == 0.75
    assert tags["macro_f1"] == 0.5
    assert tags["tags"]["project_application"]["precision"] == 1.0
    assert tags["tags"]["project_application"]["recall"] == 1.0
    assert tags["tags"]["subsidy"]["support"] == 1
    assert tags["tags"]["subsidy"]["recall"] == 0.0

    extraction = result["fields"]["extraction"]["fields"]["project_application.deadline"]
    assert extraction["support"] == 2
    assert extraction["pred_count"] == 3
    assert extraction["tp"] == 1
    assert extraction["precision"] == 0.333333
    assert extraction["recall"] == 0.5
    assert extraction["f1"] == 0.4
    assert extraction["exact_match"] == 0.5
    assert extraction["null_rate"] == 0.25
    assert extraction["coverage"] == 0.75
    assert extraction["gold_null_rate"] == 0.5
    assert extraction["gold_null_reasons"] == {"absent": 1, "parse_failed": 1, "not_applicable": 0}

    text = result["fields"]["text"]["clean_body"]
    assert text["exact_match"] == 0.75
    assert text["normalized_exact_match"] == 0.75
    assert text["null_rate"] == 0.0 and text["coverage"] == 1.0

    numeric = result["fields"]["numeric"]["relevance"]
    assert numeric["exact_match"] == 0.5
    assert numeric["within_tolerance"] == 0.75
    assert numeric["mae"] == 5.5
    assert numeric["mae_non_null"] == 5.5
    assert numeric["mae_non_null_count"] == 4
    assert numeric["mae_missing_count"] == 0
    assert numeric["mae_missing_policy"] == "missing_prediction_penalized_as_100"
    assert numeric["bands"]["accuracy"] == 0.5


def test_bootstrap_is_deterministic_and_can_be_disabled(score_mod, tmp_path: Path) -> None:
    records, predictions = manual_sample()
    gold_path = write_jsonl(tmp_path / "gold.jsonl", records)
    pred_path = write_jsonl(tmp_path / "pred.jsonl", predictions)
    a = score_mod.score_eval(gold_path, pred_path, bootstrap=120, seed=99)
    b = score_mod.score_eval(gold_path, pred_path, bootstrap=120, seed=99)
    assert a == b
    c = score_mod.score_eval(gold_path, pred_path, bootstrap=120, seed=100)
    assert c["fields"]["classification"]["category"]["accuracy_ci_95"][0] <= 0.5 <= c["fields"]["classification"]["category"]["accuracy_ci_95"][1]
    no_boot = score_mod.score_eval(gold_path, pred_path, bootstrap=0)
    assert "accuracy_ci_95" not in no_boot["fields"]["classification"]["category"]
    assert no_boot["fields"]["classification"]["category"]["accuracy"] == 0.5


def test_pending_unfrozen_split_and_missing_predictions(score_mod, tmp_path: Path) -> None:
    records, predictions = manual_sample()
    records.append(make_record(10, None))  # pending gold 无标签
    frozen_labels = records[0]["gold"]
    rec_unfrozen = make_record(11, frozen_labels, frozen=False)
    records.append(rec_unfrozen)
    rec_train = make_record(12, frozen_labels, split="train")
    records.append(rec_train)
    # 删除一条预测，验证按空值计分并统计缺失
    predictions = predictions[:3]
    gold_path = write_jsonl(tmp_path / "gold.jsonl", records)
    pred_path = write_jsonl(tmp_path / "pred.jsonl", predictions)
    result = score_mod.score_eval(gold_path, pred_path, split="test", bootstrap=20)
    ds = result["dataset"]
    assert ds["n_scored"] == 4
    assert ds["n_missing_predictions"] == 1
    assert ds["n_pending_gold_skipped"] == 1
    assert ds["n_unfrozen_skipped"] == 1
    assert ds["n_split_skipped"] == 1
    # 第 4 条预测缺失：category 预测为空，accuracy 下降
    assert result["fields"]["classification"]["category"]["accuracy"] == 0.5
    assert result["fields"]["classification"]["category"]["null_rate"] == 0.25
    assert result["fields"]["classification"]["category"]["classes"]["<null>"]["pred_count"] == 1
    unfrozen = score_mod.score_eval(gold_path, pred_path, split="test", include_unfrozen=True, bootstrap=20)
    assert unfrozen["dataset"]["n_scored"] == 5
    assert unfrozen["dataset"]["n_unfrozen_skipped"] == 0
    assert unfrozen["dataset"]["final_report_eligible"] is False
    assert "warning" in unfrozen["dataset"]


def test_extraction_value_normalization(score_mod) -> None:
    pairs = [
        ({"project_application.materials": {"value": ["b", "a"], "raw_text": "", "spans": [], "null_reason": None}},
         {"project_application.materials": {"value": [" a ", "b"], "raw_text": "", "spans": [], "null_reason": None}}),
        ({"funding_subsidy.contact": {"value": "  王工   电话 ", "raw_text": "", "spans": [], "null_reason": None}},
         {"funding_subsidy.contact": {"value": "王工 电话", "raw_text": "", "spans": [], "null_reason": None}}),
    ]
    result = score_mod.score_extractions(pairs, idx=None)
    assert result["fields"]["project_application.materials"]["precision"] == 1.0
    assert result["fields"]["project_application.materials"]["recall"] == 1.0
    assert result["fields"]["funding_subsidy.contact"]["f1"] == 1.0


def test_invalid_inputs_raise_score_error(score_mod, tmp_path: Path) -> None:
    records, predictions = manual_sample()
    bad = copy.deepcopy(records)
    bad[0]["gold"]["extractions"]["project_application.deadline"]["null_reason"] = "absent"
    bad[0]["annotation"]["arbitration"]["labels"]["extractions"]["project_application.deadline"]["null_reason"] = "absent"
    bad_path = write_jsonl(tmp_path / "bad.jsonl", bad)
    pred_path = write_jsonl(tmp_path / "pred.jsonl", predictions)
    with pytest.raises(score_mod.ScoreError):
        score_mod.score_eval(bad_path, pred_path, bootstrap=10)
    empty_path = tmp_path / "empty.jsonl"
    empty_path.write_text("", encoding="utf-8")
    with pytest.raises(score_mod.ScoreError):
        score_mod.score_eval(empty_path, pred_path, bootstrap=10)
    good_path = write_jsonl(tmp_path / "gold.jsonl", records)
    bad_pred_path = tmp_path / "bad-pred.jsonl"
    bad_pred_path.write_text(json.dumps({"record_id": "rec-1", "predictions": []}) + "\n", encoding="utf-8")
    with pytest.raises(score_mod.ScoreError):
        score_mod.score_eval(good_path, bad_pred_path, bootstrap=10)
    with pytest.raises(score_mod.ScoreError):
        score_mod.score_eval(good_path, pred_path, bootstrap=-1)
    with pytest.raises(score_mod.ScoreError):
        score_mod.score_eval(good_path, pred_path, split="dev", bootstrap=10)


def test_reports_do_not_leak_body_and_cli_writes_files(score_mod, tmp_path: Path, capsys) -> None:
    records, predictions = manual_sample()
    gold_path = write_jsonl(tmp_path / "gold.jsonl", records)
    pred_path = write_jsonl(tmp_path / "pred.jsonl", predictions)
    out_json = tmp_path / "out" / "q.json"
    out_md = tmp_path / "out" / "q.md"
    rc = score_mod.main([
        "--gold", str(gold_path), "--pred", str(pred_path), "--split", "test",
        "--bootstrap", "40", "--out-json", str(out_json), "--out-md", str(out_md),
    ])
    assert rc == 0
    json_text = out_json.read_text(encoding="utf-8")
    md_text = out_md.read_text(encoding="utf-8")
    assert "BODY_SECRET" not in json_text
    assert "BODY_SECRET" not in md_text
    assert "第三条内容" not in md_text
    result = json.loads(json_text)
    assert result["dataset"]["n_scored"] == 4
    assert "## 抽取字段" in md_text
    assert "混淆矩阵" in md_text
    assert json.loads(capsys.readouterr().out)["n_scored"] == 4


def test_relevance_missing_prediction_mae_is_explicit(score_mod) -> None:
    result = score_mod.score_relevance([(90, 90), (90, None)], idx=None)
    assert result["exact_match"] == 0.5
    assert result["within_tolerance"] == 0.5
    assert result["null_rate"] == 0.5
    assert result["coverage"] == 0.5
    assert result["mae_missing_policy"] == "missing_prediction_penalized_as_100"
    assert result["mae_missing_penalty"] == 100.0
    # 缺失预测按 100 惩罚：(0 + 100) / 2 = 50；不再误报为 0.0
    assert result["mae"] == 50.0
    assert result["mae_non_null"] == 0.0
    assert result["mae_non_null_count"] == 1
    assert result["mae_missing_count"] == 1
    all_missing = score_mod.score_relevance([(90, None)], idx=None)
    assert all_missing["coverage"] == 0.0
    assert all_missing["mae"] == 100.0
    assert all_missing["mae_non_null"] is None
    assert all_missing["mae_non_null_count"] == 0
    assert all_missing["mae_missing_count"] == 1
    import numpy as np
    with_boot = score_mod.score_relevance(
        [(90, 90), (90, None)],
        idx=np.array([[0, 1], [1, 0], [0, 0]]),
    )
    assert with_boot["mae"] == 50.0
    assert "mae_ci_95" in with_boot
    assert "mae_non_null_ci_95" in with_boot


def test_extraction_bool_is_not_equal_to_number(score_mod) -> None:
    def label(value):
        return {"value": value, "raw_text": "", "spans": [], "null_reason": None}

    pairs = [
        ({"project_application.flag": label(True)}, {"project_application.flag": label(1)}),
        ({"project_application.flag": label(False)}, {"project_application.flag": label(False)}),
        ({"project_application.count": label(1)}, {"project_application.count": label(1.0)}),
        ({"project_application.ratio": label(1)}, {"project_application.ratio": label(True)}),
    ]
    result = score_mod.score_extractions(pairs, idx=None)
    flag = result["fields"]["project_application.flag"]
    assert flag["support"] == 2
    assert flag["pred_count"] == 2
    assert flag["tp"] == 1
    assert flag["precision"] == 0.5
    assert flag["recall"] == 0.5
    count = result["fields"]["project_application.count"]
    assert count["tp"] == 1 and count["precision"] == 1.0
    ratio = result["fields"]["project_application.ratio"]
    assert ratio["tp"] == 0 and ratio["precision"] == 0.0 and ratio["recall"] == 0.0


def test_default_split_is_test_and_all_is_not_final(score_mod, tmp_path: Path) -> None:
    records, predictions = manual_sample()
    train_record = make_record(20, records[0]["gold"], split="train")
    records.append(train_record)
    predictions.append({"schema_version": "gold-1", "record_id": "rec-20", "predictions": predictions[0]["predictions"]})
    gold_path = write_jsonl(tmp_path / "gold.jsonl", records)
    pred_path = write_jsonl(tmp_path / "pred.jsonl", predictions)

    default = score_mod.score_eval(gold_path, pred_path, bootstrap=20)
    assert default["dataset"]["n_scored"] == 4
    assert default["dataset"]["split_filter"] == "test"
    assert default["dataset"]["n_split_skipped"] == 1
    assert default["dataset"]["final_report_eligible"] is True
    assert "warning" not in default["dataset"]

    all_splits = score_mod.score_eval(gold_path, pred_path, split="all", bootstrap=20)
    assert all_splits["dataset"]["n_scored"] == 5
    assert all_splits["dataset"]["split_filter"] == "all"
    assert all_splits["dataset"]["final_report_eligible"] is False
    assert "warning" in all_splits["dataset"]

    with pytest.raises(score_mod.ScoreError):
        score_mod.score_eval(gold_path, pred_path, split="bogus")

    out_json = tmp_path / "cli.json"
    out_md = tmp_path / "cli.md"
    rc = score_mod.main([
        "--gold", str(gold_path), "--pred", str(pred_path),
        "--bootstrap", "10", "--out-json", str(out_json), "--out-md", str(out_md),
    ])
    assert rc == 0
    cli_result = json.loads(out_json.read_text(encoding="utf-8"))
    assert cli_result["dataset"]["n_scored"] == 4
    assert cli_result["dataset"]["split_filter"] == "test"
    assert "final_report_eligible=True" in out_md.read_text(encoding="utf-8")


def test_extract_timeout_missing_policy_and_slices(score_mod, tmp_path: Path) -> None:
    labels = make_labels(
        "正文。", "project_application", "next_gen_it", ["project_application"], 90, "high",
        ("2026-04-20", "2026年4月20日", [{"start": 0, "end": 10}], None),
    )
    rec1 = make_record(1, labels)
    rec2 = make_record(2, labels)
    rec2["stratum"]["length_bucket"] = "long"
    records = [rec1, rec2]
    payload = {
        "category": "project_application", "industry": "next_gen_it",
        "tags": ["project_application"], "relevance": 90, "value_band": "high",
        "extractions": {"project_application.deadline": {
            "value": "2026-04-20", "raw_text": "2026年4月20日",
            "spans": [{"start": 2, "end": 5}], "null_reason": None}},
    }
    predictions = [
        {"schema_version": "gold-1", "record_id": "rec-1", "predictions": copy.deepcopy(payload)},
        {"schema_version": "gold-1", "record_id": "rec-2", "predictions": copy.deepcopy(payload)},
    ]
    gold_path = write_jsonl(tmp_path / "gold.jsonl", records)
    pred_path = write_jsonl(tmp_path / "pred.jsonl", predictions)
    results_path = write_jsonl(tmp_path / "results.jsonl", [
        {"article_hash": rec1["article_hash"], "stage": "extract", "status": "success",
         "error_category": None, "finished_at": "2026-12-31T10:00:00"},
        {"article_hash": rec2["article_hash"], "stage": "extract", "status": "failure",
         "error_category": "timeout", "finished_at": "2026-12-31T10:01:00"},
    ])
    result = score_mod.score_eval(
        gold_path, pred_path, bootstrap=20, seed=7, extract_results_path=results_path,
    )
    ds = result["dataset"]
    assert ds["n_missing_extraction_predictions"] == 1
    assert ds["extract_status_counts"] == {"failure:timeout": 1, "success": 1}
    deadline = result["fields"]["extraction"]["fields"]["project_application.deadline"]
    assert deadline["support"] == 2
    assert deadline["pred_count"] == 1
    assert deadline["tp"] == 1
    assert deadline["recall"] == 0.5
    assert deadline["missing_prediction_count"] == 1
    assert deadline["missing_prediction_rate"] == 0.5
    # 预测 span [2,5) 与 gold span [0,10) 重叠但不完全相等。
    assert deadline["span_exact_rate"] == 0.0
    assert deadline["span_present_rate"] == 1.0
    assert deadline["span_overlap_rate"] == 1.0
    assert deadline["span_wellformed_rate"] == 1.0
    assert "span_present_rate_ci_95" in deadline
    assert "span_overlap_rate_ci_95" in deadline
    slices = result["slices"]
    assert set(slices) == {"source", "length_bucket", "category"}
    assert set(slices["length_bucket"]) == {"long", "short"}
    long_slice = slices["length_bucket"]["long"]
    assert long_slice["n"] == 1
    assert long_slice["n_missing_extraction_predictions"] == 1
    long_field = long_slice["extraction"]["fields"]["project_application.deadline"]
    assert long_field["pred_count"] == 0
    assert long_field["missing_prediction_count"] == 1
    assert result["slices_bootstrap"]["samples"] == 20
    overall_keys = set(result["fields"]["extraction"]["fields"])
    for dimension in ("source", "length_bucket", "category"):
        for item in result["slices"][dimension].values():
            assert set(item["extraction"]["fields"]) == overall_keys


def test_schema_version_mismatch_is_rejected(score_mod, tmp_path: Path) -> None:
    records, predictions = manual_sample()
    gold_path = write_jsonl(tmp_path / "gold.jsonl", records)
    pred_path = write_jsonl(tmp_path / "pred.jsonl", predictions)
    bad_gold = copy.deepcopy(records)
    bad_gold[0]["schema_version"] = "gold-2"
    bad_gold_path = write_jsonl(tmp_path / "bad-gold.jsonl", bad_gold)
    with pytest.raises(score_mod.ScoreError, match="schema_version"):
        score_mod.score_eval(bad_gold_path, pred_path, bootstrap=10)
    bad_pred = copy.deepcopy(predictions)
    bad_pred[0]["schema_version"] = "gold-2"
    bad_pred_path = write_jsonl(tmp_path / "bad-pred.jsonl", bad_pred)
    with pytest.raises(score_mod.ScoreError, match="schema_version"):
        score_mod.score_eval(gold_path, bad_pred_path, bootstrap=10)


def test_missing_schema_version_is_rejected_unless_explicitly_allowed(score_mod, tmp_path: Path) -> None:
    records, predictions = manual_sample()
    legacy = copy.deepcopy(predictions)
    for row in legacy:
        row.pop("schema_version", None)
    gold_path = write_jsonl(tmp_path / "gold.jsonl", records)
    pred_path = write_jsonl(tmp_path / "pred.jsonl", legacy)
    with pytest.raises(score_mod.ScoreError, match="缺少 schema_version"):
        score_mod.score_eval(gold_path, pred_path, bootstrap=10)
    compat = score_mod.score_eval(
        gold_path, pred_path, bootstrap=10, allow_missing_schema_version=True,
    )
    assert compat["dataset"]["n_scored"] == 4


def test_span_present_rate_ci_uses_conditional_denominator(score_mod) -> None:
    import numpy as np

    def label(value, spans):
        return {"value": value, "raw_text": "", "spans": spans, "null_reason": None}

    span = [{"start": 0, "end": 2}]
    pairs = [
        ({"x.f": label("a", span)}, {"x.f": label("a", span)}),
        ({"x.f": label("a", span)}, {"x.f": label("a", [])}),
        ({"x.f": label("a", span)}, {"x.f": label(None, [])}),
        ({"x.f": label("a", span)}, {"x.f": label(None, [])}),
    ]
    result = score_mod.score_extractions(pairs, idx=np.array([[0, 1, 2, 3]]))
    field = result["fields"]["x.f"]
    assert field["span_present_rate"] == 0.5
    # 条件于“预测非空”：1/2 = 0.5；若错误地除以全部 n 会得到 0.25。
    assert field["span_present_rate_ci_95"] == [0.5, 0.5]
    all_present = [
        ({"x.f": label("a", span)}, {"x.f": label("a", span)}) for _ in range(4)
    ]
    full = score_mod.score_extractions(all_present, idx=np.zeros((2, 4), dtype=int))
    full_field = full["fields"]["x.f"]
    assert full_field["span_present_rate"] == 1.0
    assert full_field["span_present_rate_ci_95"] == [1.0, 1.0]


def test_span_length_validation_flags_invalid_and_out_of_bounds_spans(score_mod) -> None:
    def label(value, spans):
        return {"value": value, "raw_text": "", "spans": spans, "null_reason": None}

    pairs = [
        (
            {"x.f": label("a", [{"start": 0, "end": 10}])},
            {"x.f": label("a", [{"start": 8, "end": 12}])},
        ),
        (
            {"x.f": label("b", [{"start": 0, "end": 20}])},
            {"x.f": label("b", [{"start": 0, "end": 5}])},
        ),
    ]
    result = score_mod.score_extractions(pairs, idx=None, span_lengths=[10, 10])
    field = result["fields"]["x.f"]
    assert field["pred_span_invalid_count"] == 1
    assert field["gold_span_invalid_count"] == 1
    assert field["span_present_rate"] == 0.5
    assert field["span_wellformed_rate"] == 0.5
    assert field["span_overlap_rate"] == 0.0

    negative = [
        (
            {"x.f": label("a", [{"start": 0, "end": 5}])},
            {"x.f": label("a", [{"start": -1, "end": 3}])},
        ),
    ]
    neg = score_mod.score_extractions(negative, idx=None, span_lengths=[10])
    assert neg["fields"]["x.f"]["pred_span_invalid_count"] == 1


def test_score_eval_span_lengths_file(score_mod, tmp_path: Path) -> None:
    records, predictions = manual_sample()
    gold_path = write_jsonl(tmp_path / "gold.jsonl", records)
    pred_path = write_jsonl(tmp_path / "pred.jsonl", predictions)
    lengths = {
        f"rec-{i}": len(records[i - 1]["gold"]["clean_body"]) for i in range(1, 5)
    }
    lengths["rec-3"] = 4  # rec-3 gold span 为 [1, 8)，故意越界
    lengths_path = tmp_path / "lengths.json"
    lengths_path.write_text(json.dumps(lengths), encoding="utf-8")
    result = score_mod.score_eval(
        gold_path, pred_path, bootstrap=10, span_lengths_path=lengths_path,
    )
    assert result["dataset"]["span_validity_checked"] is True
    assert result["dataset"]["span_lengths_records"] == 4
    assert result["dataset"]["span_lengths_missing_records"] == 0
    field = result["fields"]["extraction"]["fields"]["project_application.deadline"]
    assert field["gold_span_invalid_count"] == 1


def test_span_metrics_hand_computed(score_mod) -> None:
    def label(value, spans):
        return {"value": value, "raw_text": "", "spans": spans, "null_reason": None}

    gold_a = label("a", [{"start": 0, "end": 10}])
    pairs = [
        ({"x.f": gold_a}, {"x.f": label("a", [{"start": 2, "end": 5}])}),
        ({"x.f": gold_a}, {"x.f": label("a", [{"start": 10, "end": 20}])}),
        ({"x.f": gold_a}, {"x.f": label("a", [])}),
        ({"x.f": gold_a}, {"x.f": label("a", [{"start": 5, "end": 5}])}),
    ]
    result = score_mod.score_extractions(pairs, idx=None)
    field = result["fields"]["x.f"]
    assert field["pred_count"] == 4
    assert field["span_present_rate"] == 0.5
    assert field["span_overlap_rate"] == 0.25
    # 4 条中 3 条带非空 spans，其中第 4 条 start==end 属格式错误 -> 2/3 格式正确。
    assert field["span_wellformed_rate"] == 0.666667
    assert field["span_exact_rate"] == 0.0
    assert field["pred_null_reasons"] == {"absent": 0, "parse_failed": 0, "not_applicable": 0}
