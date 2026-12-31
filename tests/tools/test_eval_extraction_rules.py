"""WP5 离线抽取评估脚本：手算指标、归一统计、合成自测标记与 gold/LLM 对比。"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest


def _label(value: Any) -> dict[str, Any]:
    if value is None:
        return {"value": None, "raw_text": None, "spans": [], "null_reason": "absent"}
    return {"value": value, "raw_text": None, "spans": [], "null_reason": None}


def test_score_extraction_pairs_hand_calculated() -> None:
    import eval_extraction_rules as ev

    gold_pairs = [
        {
            "project_application.deadline": _label("2026-04-20"),
            "project_application.contact": _label("A"),
        },
        {
            "project_application.deadline": _label(None),
            "project_application.contact": _label("B"),
        },
    ]
    pred_pairs = [
        {
            "project_application.deadline": _label("2026-04-20"),
            "project_application.contact": _label("A"),
        },
        {
            "project_application.deadline": _label(None),
            "project_application.contact": _label("C"),
        },
    ]
    scored = ev.score_extraction_pairs(gold_pairs, pred_pairs, bootstrap=20, seed=1)
    deadline = scored["fields"]["project_application.deadline"]
    assert deadline["support"] == 1
    assert deadline["pred_count"] == 1
    assert deadline["tp"] == 1
    assert deadline["precision"] == pytest.approx(1.0)
    assert deadline["recall"] == pytest.approx(1.0)
    assert deadline["f1"] == pytest.approx(1.0)
    assert deadline["exact_match"] == pytest.approx(1.0)
    assert deadline["null_rate"] == pytest.approx(0.5)
    assert deadline["coverage"] == pytest.approx(0.5)
    assert "f1_ci_95" in deadline
    contact = scored["fields"]["project_application.contact"]
    assert contact["support"] == 2
    assert contact["pred_count"] == 2
    assert contact["tp"] == 1
    assert contact["precision"] == pytest.approx(0.5)
    assert contact["recall"] == pytest.approx(0.5)
    assert contact["f1"] == pytest.approx(0.5)
    assert contact["exact_match"] == pytest.approx(0.5)
    assert contact["null_rate"] == pytest.approx(0.0)
    assert contact["coverage"] == pytest.approx(1.0)
    assert scored["macro"]["precision"] == pytest.approx(0.75)
    assert scored["macro"]["recall"] == pytest.approx(0.75)
    assert scored["macro"]["f1"] == pytest.approx(0.75)
    assert scored["micro"]["precision"] == pytest.approx(2 / 3)
    assert scored["micro"]["recall"] == pytest.approx(2 / 3)
    assert scored["micro"]["f1"] == pytest.approx(2 / 3)
    assert scored["micro"]["exact_match"] == pytest.approx(0.75)


def test_compare_metrics_hand_calculated() -> None:
    import eval_extraction_rules as ev

    rules_fields = {
        "k": {"precision": 0.8, "recall": 0.8, "f1": 0.8, "exact_match": 0.8, "null_rate": 0.2, "coverage": 0.8},
    }
    llm_fields = {
        "k": {"precision": 0.6, "recall": 0.6, "f1": 0.6, "exact_match": 0.6, "null_rate": 0.4, "coverage": 0.6},
        "other": {"precision": 0.5, "recall": 0.5, "f1": 0.5, "exact_match": 0.5, "null_rate": 0.5, "coverage": 0.5},
    }
    comparison = ev.compare_metrics(rules_fields, llm_fields)
    assert comparison["available"] is True
    assert comparison["summary"] == {
        "rules_better_fields": 1,
        "llm_better_fields": 1,
        "tie_fields": 0,
        "n_fields": 2,
    }
    assert comparison["fields"]["k"]["f1_delta"] == pytest.approx(0.2)
    assert comparison["fields"]["other"]["f1_delta"] == pytest.approx(-0.5)
    assert comparison["fields"]["k"]["rules"]["f1"] == 0.8
    assert comparison["fields"]["k"]["llm"]["f1"] == 0.6


def test_compute_normalization_accuracy_hand_calculated() -> None:
    import eval_extraction_rules as ev

    gold_records = [
        {
            "gold": {
                "extractions": {
                    "project_application.deadline": _label("2026-04-20"),
                    "project_application.funding_amount": _label("500万元"),
                    "project_application.funding_standard": _label("按30%给予补助"),
                    "project_application.contact": _label("A"),
                }
            }
        }
    ]
    pred_records = [
        {
            "project_application.deadline": {
                "value": "2026-04-20",
                "normalized_value": "2026-04-20",
            },
            "project_application.funding_amount": {
                "value": "500万元",
                "normalized_value": {"currency": "CNY", "unit": "yuan", "amount": 5000000.0},
            },
            "project_application.funding_standard": {
                "value": "按30%给予补助",
                "normalized_value": {"kind": "ratio", "percent": 30.0},
            },
        }
    ]
    result = ev.compute_normalization_accuracy(gold_records, pred_records)
    assert result["date"]["evaluated"] == 1
    assert result["date"]["covered"] == 1
    assert result["date"]["accuracy"] == pytest.approx(1.0)
    assert result["amount_unit"]["evaluated"] == 1
    assert result["amount_unit"]["accuracy"] == pytest.approx(1.0)
    assert result["ratio"]["evaluated"] == 1
    assert result["ratio"]["accuracy"] == pytest.approx(1.0)

    bad_pred = [
        {
            "project_application.deadline": {"value": "2026/04/20", "normalized_value": "2026/04/20"},
            "project_application.funding_amount": {
                "value": "500万元",
                "normalized_value": {"currency": "USD", "unit": "usd", "amount": 500.0},
            },
            "project_application.funding_standard": {"value": "按30%给予补助", "normalized_value": {}},
        }
    ]
    bad = ev.compute_normalization_accuracy(gold_records, bad_pred)
    assert bad["date"]["accuracy"] == pytest.approx(0.0)
    assert bad["date"]["format_valid"] == 0
    assert bad["amount_unit"]["accuracy"] == pytest.approx(0.0)
    assert bad["ratio"]["accuracy"] == pytest.approx(0.0)


def test_normalization_accuracy_is_semantic_not_raw_string() -> None:
    import eval_extraction_rules as ev

    gold_records = [
        {
            "gold": {
                "extractions": {
                    "project_application.deadline": _label("2026-04-20"),
                    "project_application.funding_amount": _label("500万元"),
                    "project_application.funding_standard": _label("按30%给予补助"),
                }
            }
        },
        {
            "gold": {
                "extractions": {
                    "project_application.funding_amount": _label("百万元"),
                    "project_application.funding_standard": _label("按百分之百给予补助"),
                }
            }
        },
    ]
    preds = [
        {
            # 非 ISO 文本但 normalized_value 正确：语义正确、text_exact 为 0。
            "project_application.deadline": {
                "value": "2026-4-20",
                "normalized_value": "2026-04-20",
            },
            "project_application.funding_amount": {
                "value": "500 万元",
                "normalized_value": {"currency": "CNY", "unit": "yuan", "kind": "single", "amount": 5000000.0},
            },
            "project_application.funding_standard": {
                "value": "按 30 %给予补助",
                "normalized_value": {"kind": "ratio", "percent": 30.0},
            },
        },
        {
            # M2 旧缺陷：value 与 gold 相同但归一金额为 0.0 -> 必须判错。
            "project_application.funding_amount": {
                "value": "百万元",
                "normalized_value": {"currency": "CNY", "unit": "yuan", "kind": "single", "amount": 0.0},
            },
            "project_application.funding_standard": {
                "value": "按百分之百给予补助",
                "normalized_value": {"kind": "ratio", "percent": 0.0},
            },
        },
    ]
    result = ev.compute_normalization_accuracy(gold_records, preds)
    assert result["date"]["evaluated"] == 1
    assert result["date"]["accuracy"] == pytest.approx(1.0)
    assert result["date"]["text_exact"] == 0
    assert result["date"]["text_exact_rate"] == pytest.approx(0.0)
    assert result["amount_unit"]["evaluated"] == 2
    assert result["amount_unit"]["normalized_correct"] == 1
    assert result["amount_unit"]["accuracy"] == pytest.approx(0.5)
    assert result["amount_unit"]["text_exact"] == 1
    assert result["ratio"]["evaluated"] == 2
    assert result["ratio"]["normalized_correct"] == 1
    assert result["ratio"]["accuracy"] == pytest.approx(0.5)


def test_synthetic_mode_marks_not_acceptance() -> None:
    import eval_extraction_rules as ev

    result = ev.evaluate_synthetic(bootstrap=50, seed=1)
    dataset = result["dataset"]
    assert dataset["source"] == "builtin_synthetic"
    assert dataset["acceptance_eligible"] is False
    assert dataset["final_report_eligible"] is False
    assert "不是 500 篇" in dataset["warning"]
    assert result["rule_version"] == "rules-v2"
    assert result["llm"] is None
    assert result["comparison"]["available"] is False
    assert result["rules"]["fields"]
    assert result["rules"]["latency_ms"]["count"] == len(ev.SYNTHETIC_CASES)
    assert result["rules"]["latency_ms"]["p95_ms"] >= result["rules"]["latency_ms"]["p50_ms"]
    assert result["rules"]["latency_ms"]["p99_ms"] >= result["rules"]["latency_ms"]["p95_ms"]
    assert result["rules"]["latency_ms"]["error_count"] == 0
    assert result["rules"]["latency_ms"]["error_rate"] == pytest.approx(0.0)
    expected = result["rules"]["expected_normalized_check"]
    assert expected["date_total"] == 3
    assert expected["date_accuracy"] == pytest.approx(1.0)
    assert expected["unit_total"] == 6
    assert expected["unit_accuracy"] == pytest.approx(1.0)
    normalization = result["rules"]["normalization"]
    assert normalization["date"]["accuracy"] == pytest.approx(1.0)
    assert normalization["amount_unit"]["accuracy"] == pytest.approx(1.0)
    assert normalization["ratio"]["accuracy"] == pytest.approx(1.0)
    assert "project_application.deadline" in result["rules"]["fields"]
    assert "project_application.funding_amount" in result["rules"]["fields"]
    assert "industry_policy.document_number" in result["rules"]["fields"]


def test_cli_synthetic_writes_reports_without_article_body(tmp_path: Path) -> None:
    import eval_extraction_rules as ev

    out_json = tmp_path / "rules.json"
    out_md = tmp_path / "rules.md"
    code = ev.main(["--bootstrap", "20", "--out-json", str(out_json), "--out-md", str(out_md)])
    assert code == 0
    payload = json.loads(out_json.read_text(encoding="utf-8"))
    assert payload["dataset"]["acceptance_eligible"] is False
    md = out_md.read_text(encoding="utf-8")
    assert "抽取规则离线评估报告" in md
    assert "规则 vs LLM" in md
    assert "项目总投资5000万元" not in md
    assert "SENSITIVE" not in json.dumps(payload, ensure_ascii=False)


def _valid_gold_record() -> dict[str, Any]:
    labels = {
        "clean_body": (
            "申报截止时间为2026年4月20日，资助经费不超过500万元，"
            "联系人：王工 电话：0571-88886666。"
        ),
        "category": "project_application",
        "industry": "other",
        "tags": [],
        "relevance": 60,
        "value_band": "medium",
        "extractions": {
            "project_application.deadline": _label("2026-04-20"),
            "project_application.funding_amount": _label("500万元"),
            "project_application.contact": _label("王工 电话：0571-88886666"),
        },
    }
    annotation = {
        "status": "arbitrated",
        "annotator_a": {"annotator_id": "a", "annotated_at": "2026-12-30T00:00:00Z", "labels": labels},
        "annotator_b": {"annotator_id": "b", "annotated_at": "2026-12-30T00:00:00Z", "labels": labels},
        "arbitration": {
            "arbitrator_id": "c",
            "resolved_at": "2026-12-30T00:00:00Z",
            "labels": labels,
            "disagreements": [],
        },
    }
    return {
        "schema_version": "gold-1",
        "record_id": "eval-wp5-0001",
        "article_hash": "sha256:" + "a" * 64,
        "source_id": "src-wp5-demo",
        "split": "test",
        "stratum": {
            "source": "src-wp5-demo",
            "category": "project_application",
            "length_bucket": "medium",
            "html_noise": "low",
            "content_quality": "clean",
        },
        "local_locator": None,
        "annotation": annotation,
        "gold": labels,
        "gold_frozen": True,
    }


def _write_jsonl(path: Path, rows: list[dict[str, Any]]) -> None:
    path.write_text("\n".join(json.dumps(row, ensure_ascii=False) for row in rows) + "\n", encoding="utf-8")


def test_gold_mode_evaluates_rules_and_compares_llm(tmp_path: Path) -> None:
    import eval_extraction_rules as ev

    gold_path = tmp_path / "gold.jsonl"
    pred_path = tmp_path / "pred.jsonl"
    _write_jsonl(gold_path, [_valid_gold_record()])
    llm_predictions = {
        "record_id": "eval-wp5-0001",
        "predictions": {
            "extractions": {
                "project_application.deadline": _label("2026-04-20"),
                "project_application.funding_amount": _label("500万元"),
                "project_application.contact": _label("李工 电话：0571-00000000"),
            }
        },
    }
    _write_jsonl(pred_path, [llm_predictions])
    result = ev.evaluate_gold(gold_path, pred_path=pred_path, split="test", bootstrap=20, seed=1)
    assert result["dataset"]["source"] == "gold_jsonl"
    assert result["dataset"]["n_scored"] == 1
    assert result["dataset"]["acceptance_eligible"] is False
    assert result["dataset"]["final_report_eligible"] is False
    assert "验收门槛未满足" in result["dataset"]["warning"]
    checks = result["dataset"]["acceptance_checks"]
    assert checks["eligible"] is False
    assert checks["n_records"] == 1
    assert checks["distinct_sources"] == 1
    assert any("样本数 1 < 500" in item for item in checks["blockers"])
    assert result["llm_availability"]["available"] is True
    assert result["llm_availability"]["coverage"] == pytest.approx(1.0)
    rules_fields = result["rules"]["fields"]
    assert rules_fields["project_application.deadline"]["f1"] == pytest.approx(1.0)
    assert rules_fields["project_application.funding_amount"]["f1"] == pytest.approx(1.0)
    assert rules_fields["project_application.contact"]["f1"] == pytest.approx(1.0)
    assert result["llm"] is not None
    assert result["llm"]["fields"]["project_application.contact"]["f1"] == pytest.approx(0.0)
    comparison = result["comparison"]
    assert comparison["available"] is True
    assert comparison["prediction_coverage"] == pytest.approx(1.0)
    assert comparison["summary"]["rules_better_fields"] == 1
    assert comparison["summary"]["llm_better_fields"] == 0
    # 规则额外产出 deadline_raw（gold 未标注），与 LLM 同为 F1=0，因此平局 3 个字段。
    assert comparison["summary"]["tie_fields"] == 3
    normalization = result["rules"]["normalization"]
    assert normalization["date"]["evaluated"] == 1
    assert normalization["date"]["accuracy"] == pytest.approx(1.0)
    assert normalization["amount_unit"]["evaluated"] == 1
    assert normalization["amount_unit"]["accuracy"] == pytest.approx(1.0)
    assert result["rules"]["latency_ms"]["count"] == 1


def test_llm_predictions_missing_marks_comparison_unavailable(tmp_path: Path) -> None:
    import eval_extraction_rules as ev

    gold_path = tmp_path / "gold.jsonl"
    pred_path = tmp_path / "pred.jsonl"
    _write_jsonl(gold_path, [_valid_gold_record()])
    _write_jsonl(
        pred_path,
        [
            {
                "record_id": "some-other-record",
                "predictions": {"extractions": {"project_application.deadline": _label("2026-04-20")}},
            }
        ],
    )
    result = ev.evaluate_gold(gold_path, pred_path=pred_path, split="test", bootstrap=20, seed=1)
    availability = result["llm_availability"]
    assert availability["provided"] is True
    assert availability["n_predicted"] == 0
    assert availability["coverage"] == pytest.approx(0.0)
    assert availability["available"] is False
    assert availability["reason"] == "insufficient_prediction_coverage"
    assert result["comparison"]["available"] is False
    assert result["comparison"]["reason"] == "insufficient_prediction_coverage"
    assert "fields" not in (result["llm"] or {})


def test_acceptance_eligibility_requires_500_50_sources_and_layers() -> None:
    import eval_extraction_rules as ev

    categories = ev.DIMENSION_VALUES["category"]
    lengths = ev.DIMENSION_VALUES["length_bucket"]
    noises = ev.DIMENSION_VALUES["html_noise"]
    qualities = ev.DIMENSION_VALUES["content_quality"]
    records: list[dict[str, Any]] = []
    for index in range(500):
        source_id = f"src-{index % 50:04d}"
        records.append(
            {
                "source_id": source_id,
                "split": "test",
                "stratum": {
                    "source": source_id,
                    "category": categories[index % len(categories)],
                    "length_bucket": lengths[index % len(lengths)],
                    "html_noise": noises[index % len(noises)],
                    "content_quality": qualities[index % len(qualities)],
                },
            }
        )
    ok = ev.check_acceptance_eligibility(records, split="test", include_unfrozen=False)
    assert ok["eligible"] is True
    assert ok["blockers"] == []
    assert ok["n_records"] == 500
    assert ok["distinct_sources"] == 50
    assert ok["layer_shortfalls"] == {}
    assert ev.check_acceptance_eligibility(records, split="dev", include_unfrozen=False)["eligible"] is False
    assert ev.check_acceptance_eligibility(records, split="test", include_unfrozen=True)["eligible"] is False
    broken = list(records)
    broken[0] = {**records[0], "stratum": {**records[0]["stratum"], "content_quality": "clean"}}
    # 把 1 条 clean 改成 noisy 后，clean 层不足 10。
    for i in range(len(broken)):
        if i != 0 and broken[i]["stratum"]["content_quality"] == "clean":
            broken[i] = {
                **broken[i],
                "stratum": {**broken[i]["stratum"], "content_quality": "noisy"},
            }
    failed = ev.check_acceptance_eligibility(broken, split="test", include_unfrozen=False)
    assert failed["eligible"] is False
    assert any("content_quality=clean" in blocker for blocker in failed["blockers"])
    assert ev.check_acceptance_eligibility(records[:499], split="test", include_unfrozen=False)["eligible"] is False


def test_cli_errors_when_pred_without_gold(tmp_path: Path) -> None:
    import eval_extraction_rules as ev

    assert ev.main(["--pred", str(tmp_path / "pred.jsonl")]) == 2


def test_clean_body_to_input_body_span_mapping() -> None:
    import eval_extraction_rules as ev

    clean = "申报截止时间为2026年4月20日，资助500万元。"
    prefix = "导航噪声\n"
    body = prefix + clean + "\n页脚"
    mapping = ev._clean_to_body_positions(clean, body)
    assert mapping is not None
    assert mapping[0] == body.index(clean)
    assert all(mapping[i] == body.index(clean) + i for i in range(len(clean)))
    start = clean.index("2026年4月20日")
    end = start + len("2026年4月20日")
    extractions = {
        "project_application.deadline": {
            "value": "2026-04-20",
            "raw_text": "2026年4月20日",
            "spans": [{"start": start, "end": end}],
            "null_reason": None,
        }
    }
    mapped, dropped = ev._remap_extractions_spans(extractions, clean, body)
    assert dropped == 0
    span = mapped["project_application.deadline"]["spans"][0]
    assert body[span["start"]:span["end"]] == "2026年4月20日"
    assert 0 <= span["start"] < span["end"] <= len(body)

    bad, bad_dropped = ev._remap_extractions_spans(extractions, "不存在的正文", body)
    assert bad["project_application.deadline"]["spans"] == []
    assert bad_dropped == 1


def test_out_pred_with_packet_maps_spans_and_writes_lengths(tmp_path: Path) -> None:
    import eval_extraction_rules as ev

    gold = _valid_gold_record()
    clean = gold["gold"]["clean_body"]
    prefix = "开头的导航噪声。\n"
    body = prefix + clean + "\n页脚。"
    gold_path = tmp_path / "gold.jsonl"
    packet_path = tmp_path / "packet.jsonl"
    pred_path = tmp_path / "rules.jsonl"
    lengths_path = tmp_path / "lengths.json"
    out_json = tmp_path / "rules.json"
    _write_jsonl(gold_path, [gold])
    _write_jsonl(packet_path, [{"record_id": gold["record_id"], "input": {"body": body}}])
    code = ev.main([
        "--gold", str(gold_path),
        "--split", "test",
        "--bootstrap", "5",
        "--packet", str(packet_path),
        "--out-pred", str(pred_path),
        "--out-span-lengths", str(lengths_path),
        "--out-json", str(out_json),
    ])
    assert code == 0
    rows = [json.loads(line) for line in pred_path.read_text(encoding="utf-8").splitlines() if line]
    assert len(rows) == 1
    row = rows[0]
    assert row["schema_version"] == "gold-1"
    assert row["record_id"] == gold["record_id"]
    assert row["span_reference"] == "input.body"
    extractions = row["predictions"]["extractions"]
    deadline = extractions["project_application.deadline"]
    assert deadline["spans"], "rules deadline must carry evidence span"
    span = deadline["spans"][0]
    assert span["start"] >= len(prefix)
    assert 0 <= span["start"] < span["end"] <= len(body)
    assert body[span["start"]:span["end"]] == deadline["raw_text"]
    assert json.loads(lengths_path.read_text(encoding="utf-8")) == {gold["record_id"]: len(body)}
    result = json.loads(out_json.read_text(encoding="utf-8"))
    assert result["dataset"]["span_reference"] == "input.body"
    assert result["dataset"]["span_remap"]["records_with_body"] == 1
    assert result["dataset"]["span_remap"]["records_remapped"] == 1
    assert result["dataset"]["span_remap"]["spans_dropped"] == 0
    assert "routing_note" in result["dataset"]
