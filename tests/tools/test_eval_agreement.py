"""双标注一致性统计：Cohen kappa 手算值、字段/标签/抽取统计、schema 兼容与防泄漏。"""
from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path

import pytest


def make_labels(category: str, tags: list[str], relevance: int, deadline, body: str) -> dict:
    return {
        "clean_body": body,
        "category": category,
        "industry": "next_gen_it",
        "tags": tags,
        "relevance": relevance,
        "value_band": "high",
        "extractions": {
            "project_application.deadline": {
                "value": deadline,
                "raw_text": "" if deadline is not None else None,
                "spans": [],
                "null_reason": None if deadline is not None else "absent",
            }
        },
    }


def make_pair_record(index: int, labels_a: dict, labels_b: dict) -> dict:
    record_id = f"pair-{index:04d}"
    source_id = f"src-pair-{index:04d}"
    return {
        "schema_version": "gold-1",
        "record_id": record_id,
        "article_hash": "sha256:" + hashlib.sha256(record_id.encode()).hexdigest(),
        "source_id": source_id,
        "split": "test",
        "stratum": {
            "source": source_id,
            "category": labels_a["category"],
            "length_bucket": "short",
            "html_noise": "low",
            "content_quality": "clean",
        },
        "local_locator": None,
        "annotation": {
            "status": "annotator_b_done",
            "annotator_a": {"annotator_id": "alice", "annotated_at": "2026-12-30", "labels": labels_a},
            "annotator_b": {"annotator_id": "bob", "annotated_at": "2026-12-30", "labels": labels_b},
            "arbitration": None,
        },
        "gold": None,
        "gold_frozen": False,
    }


def sample_records() -> list[dict]:
    return [
        make_pair_record(1,
            make_labels("project_application", ["project_application"], 90, "2026-04-20", "正文甲"),
            make_labels("project_application", ["project_application"], 90, "2026-04-20", "正文甲")),
        make_pair_record(2,
            make_labels("project_application", ["subsidy"], 40, None, "正文 乙"),
            make_labels("other", ["subsidy"], 50, "2026-05-01", "正文  乙")),
        make_pair_record(3,
            make_labels("other", [], 70, None, "正文丙"),
            make_labels("other", [], 72, None, "正文丙")),
        make_pair_record(4,
            make_labels("project_application", ["project_application"], 20, "2026-06-01", "正文丁"),
            make_labels("project_application", ["planning"], 20, "2026-06-01", "完全不同的正文")),
    ]


def test_cohen_kappa_hand_computed() -> None:
    import eval_agreement

    result = eval_agreement.cohen_kappa([
        ("project", "project"), ("project", "other"), ("other", "other"), ("project", "project"),
    ])
    assert result["n"] == 4
    assert result["agreements"] == 3
    assert result["observed_agreement"] == 0.75
    assert result["expected_agreement"] == 0.5
    assert result["kappa"] == 0.5
    asym = eval_agreement.cohen_kappa([
        ("a", "a"), ("a", "a"), ("b", "b"), ("b", "b"), ("a", "b"),
    ])
    assert asym["observed_agreement"] == 0.8
    assert asym["expected_agreement"] == 0.48
    assert asym["kappa"] == 0.615385
    perfect = eval_agreement.cohen_kappa([("a", "a"), ("b", "b"), ("a", "a")])
    assert perfect["observed_agreement"] == 1.0
    assert perfect["kappa"] == 1.0
    negative = eval_agreement.cohen_kappa([("a", "b"), ("b", "a")])
    assert negative["observed_agreement"] == 0.0
    assert negative["expected_agreement"] == 0.5
    assert negative["kappa"] == -1.0
    empty = eval_agreement.cohen_kappa([])
    assert empty["n"] == 0 and empty["kappa"] is None and empty["observed_agreement"] is None


def test_compute_agreement_fields_and_schema_compat() -> None:
    import eval_agreement
    import eval_schema

    records = sample_records()
    stats = eval_agreement.compute_agreement(records, computed_at="2026-12-30T00:00:00+00:00")
    assert stats["computed_at"] == "2026-12-30T00:00:00+00:00"
    assert stats["n_records"] == 4
    assert stats["annotator_a_id"] == "alice"
    assert stats["annotator_b_id"] == "bob"
    assert stats["tool_version"] == "agreement-1"
    fields = stats["fields"]
    assert fields["category"]["observed_agreement"] == 0.75
    assert fields["category"]["kappa"] == 0.5
    assert fields["industry"]["observed_agreement"] == 1.0
    assert fields["industry"]["kappa"] == 1.0
    assert fields["relevance"]["observed_agreement"] == 0.5
    assert fields["relevance"]["mean_abs_diff"] == 3.0
    assert fields["relevance"]["within_tolerance_agreement"] == 1.0
    assert fields["relevance"]["tolerance"] == 10
    tags = fields["tags"]
    assert tags["exact_agreement"] == 0.75
    assert tags["tags"]["project_application"]["observed_agreement"] == 0.75
    assert fields["clean_body"]["normalized_exact_agreement"] == 0.75
    deadline = fields["extractions"]["project_application.deadline"]
    assert deadline["presence_agreement"] == 0.75
    assert deadline["value_agreement"] == 0.75
    assert deadline["n"] == 4

    # 统计结果可作为 annotation.agreement 写入记录并通过 schema 校验
    record = copy.deepcopy(records[0])
    record["annotation"]["agreement"] = stats
    eval_schema.validate_record(record)


def test_compute_agreement_skips_pending_and_requires_pairs() -> None:
    import eval_agreement
    import eval_schema

    records = sample_records()
    pending = copy.deepcopy(records[0])
    pending["record_id"] = "pair-pending"
    pending["annotation"] = {"status": "pending", "annotator_a": None, "annotator_b": None, "arbitration": None}
    eval_schema.validate_record(pending)
    stats = eval_agreement.compute_agreement(records + [pending], computed_at="2026-12-30T00:00:00+00:00")
    assert stats["n_records"] == 4
    with pytest.raises(eval_agreement.AgreementError):
        eval_agreement.compute_agreement([pending])
    invalid = copy.deepcopy(records[0])
    invalid["article_hash"] = "not-a-hash"
    with pytest.raises(eval_agreement.AgreementError):
        eval_agreement.compute_agreement([invalid])


def test_agreement_cli_does_not_leak_body_text(tmp_path: Path, capsys) -> None:
    import eval_agreement

    gold_path = tmp_path / "annotated.jsonl"
    with gold_path.open("w", encoding="utf-8") as fh:
        for record in sample_records():
            fh.write(json.dumps(record, ensure_ascii=False) + "\n")
    out_json = tmp_path / "agreement.json"
    out_md = tmp_path / "agreement.md"
    rc = eval_agreement.main([
        "--gold", str(gold_path),
        "--out-json", str(out_json),
        "--out-md", str(out_md),
        "--computed-at", "2026-12-30T00:00:00+00:00",
    ])
    assert rc == 0
    summary = json.loads(capsys.readouterr().out)
    assert summary["n_records"] == 4
    json_text = out_json.read_text(encoding="utf-8")
    md_text = out_md.read_text(encoding="utf-8")
    for marker in ("正文甲", "完全不同的正文"):
        assert marker not in json_text
        assert marker not in md_text
    assert json.loads(json_text)["fields"]["category"]["kappa"] == 0.5
    assert "双标注一致性统计" in md_text
    assert "Cohen kappa" in md_text
    rc_bad = eval_agreement.main(["--gold", str(tmp_path / "missing.jsonl")])
    assert rc_bad == 2
