"""fixtures/eval：schema、模板 manifest、校验器与 CLI 的回归。"""
from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path

import pytest

FORBIDDEN_CONTENT_KEYS = {"body", "content", "raw_content", "body_html", "title", "url"}


def _labels() -> dict:
    return {
        "clean_body": "示例正文，含中文标点。",
        "category": "project_application",
        "industry": "next_gen_it",
        "tags": ["project_application", "planning"],
        "relevance": 88,
        "value_band": "high",
        "extractions": {
            "project_application.deadline": {
                "value": "2026-04-20",
                "raw_text": "2026年4月20日",
                "spans": [{"start": 0, "end": 10}],
                "null_reason": None,
            },
            "project_application.contact": {
                "value": None,
                "raw_text": None,
                "spans": [],
                "null_reason": "absent",
            },
        },
    }


def _frozen_record(record_id: str = "eval-test-0001") -> dict:
    labels = _labels()
    return {
        "schema_version": "gold-1",
        "record_id": record_id,
        "article_hash": "sha256:" + hashlib.sha256(record_id.encode()).hexdigest(),
        "source_id": "src-test-0001",
        "split": "test",
        "stratum": {
            "source": "src-test-0001",
            "category": "project_application",
            "length_bucket": "short",
            "html_noise": "low",
            "content_quality": "clean",
        },
        "local_locator": None,
        "annotation": {
            "status": "arbitrated",
            "annotator_a": {"annotator_id": "a", "annotated_at": "2026-12-30", "labels": copy.deepcopy(labels)},
            "annotator_b": {"annotator_id": "b", "annotated_at": "2026-12-30", "labels": copy.deepcopy(labels)},
            "arbitration": {
                "arbitrator_id": "c",
                "resolved_at": "2026-12-30",
                "labels": copy.deepcopy(labels),
                "disagreements": [],
            },
        },
        "gold": labels,
        "gold_frozen": True,
    }


def test_schema_declares_required_contract(eval_schema_mod) -> None:
    schema = eval_schema_mod.load_schema()
    assert schema["properties"]["schema_version"]["const"] == "gold-1"
    for key in ("record_id", "article_hash", "source_id", "split", "stratum", "annotation", "gold", "gold_frozen"):
        assert key in schema["properties"]
    reason_enum = schema["$defs"]["field_label"]["properties"]["null_reason"]["enum"]
    assert {"absent", "parse_failed", "not_applicable", None} <= set(reason_enum)
    assert schema["$defs"]["labels"]["properties"]["extractions"]["additionalProperties"] == {
        "$ref": "#/$defs/field_label"
    }
    assert "agreement" in schema["$defs"]["annotation"]["properties"]
    assert "agreement_stats" in schema["$defs"]
    assert schema["$defs"]["agreement_stats"]["required"] == ["computed_at", "n_records", "fields"]


def test_example_manifest_is_valid_pending_template(eval_schema_mod, manifest_mod, repo_root: Path) -> None:
    path = repo_root / "fixtures" / "eval" / "manifest.example.jsonl"
    records = eval_schema_mod.iter_jsonl(path)
    assert len(records) == 6
    for rec in records:
        eval_schema_mod.validate_record(rec)
        assert rec["annotation"]["status"] == "pending"
        assert rec["gold"] is None and rec["gold_frozen"] is False
        assert rec["local_locator"] is None
        assert not (set(rec) & FORBIDDEN_CONTENT_KEYS)
    summary = manifest_mod.validate_manifest(records, min_samples=6, min_sources=6, min_per_stratum=1)
    assert summary["source_count"] == 6
    assert summary["split_counts"] == {"train": 2, "dev": 2, "test": 2}
    for counts in summary["dimension_counts"].values():
        assert min(counts.values()) >= 1


def test_record_schema_accepts_frozen_gold_and_rejects_violations(eval_schema_mod) -> None:
    eval_schema_mod.validate_record(_frozen_record())

    missing_hash = _frozen_record()
    del missing_hash["article_hash"]
    with pytest.raises(eval_schema_mod.SchemaValidationError):
        eval_schema_mod.validate_record(missing_hash)

    bad_null_reason = _frozen_record()
    bad_null_reason["gold"]["extractions"]["project_application.contact"]["null_reason"] = None
    with pytest.raises(eval_schema_mod.SchemaValidationError):
        eval_schema_mod.validate_record(bad_null_reason)

    missing_reason = _frozen_record()
    missing_reason["gold"]["extractions"]["project_application.contact"]["null_reason"] = "absent"
    missing_reason["gold"]["extractions"]["project_application.contact"]["value"] = "王工"
    with pytest.raises(eval_schema_mod.SchemaValidationError):
        eval_schema_mod.validate_record(missing_reason)

    unknown_field = _frozen_record()
    unknown_field["gold"]["extractions"]["project_application.not_a_field"] = {
        "value": "x",
        "raw_text": "x",
        "spans": [],
        "null_reason": None,
    }
    with pytest.raises(eval_schema_mod.SchemaValidationError):
        eval_schema_mod.validate_record(unknown_field)

    frozen_without_gold = _frozen_record()
    frozen_without_gold["gold"] = None
    with pytest.raises(eval_schema_mod.SchemaValidationError):
        eval_schema_mod.validate_record(frozen_without_gold)


def test_example_manifest_cli_and_validator_cli_return_zero(eval_schema_mod, repo_root: Path, capsys) -> None:
    path = repo_root / "fixtures" / "eval" / "manifest.example.jsonl"
    assert eval_schema_mod.main(["--validate", str(path)]) == 0
    assert "6" in capsys.readouterr().out


def test_fixture_files_do_not_embed_real_content_or_secrets(repo_root: Path) -> None:
    import re

    eval_dir = repo_root / "fixtures" / "eval"
    secret_patterns = [
        re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
        re.compile(r"sk-[A-Za-z0-9_-]{16,}"),
        re.compile(r"Bearer\s+[A-Za-z0-9._-]{16,}"),
        re.compile(r"(?i)(?:api[_-]?key|password|secret|token)\s*[:=]\s*[\"\x27]?[A-Za-z0-9._-]{12,}"),
    ]
    for name in ("README.md", "schema.json", "manifest.example.jsonl"):
        text = (eval_dir / name).read_text(encoding="utf-8")
        for pattern in secret_patterns:
            assert pattern.search(text) is None, (name, pattern.pattern)
    example = (eval_dir / "manifest.example.jsonl").read_text(encoding="utf-8")
    assert "合成占位" in example
    # manifest 模板每条记录只能有白名单字段
    for line in example.splitlines():
        rec = json.loads(line)
        assert set(rec) == {
            "schema_version", "record_id", "article_hash", "source_id", "split", "stratum",
            "local_locator", "annotation", "gold", "gold_frozen", "notes",
        }


def test_annotation_agreement_stats_are_schema_valid(eval_schema_mod) -> None:
    stats = {
        "computed_at": "2026-12-30T00:00:00+00:00",
        "n_records": 100,
        "annotator_a_id": "a",
        "annotator_b_id": "b",
        "tool_version": "agreement-1",
        "fields": {"category": {"observed_agreement": 0.9, "kappa": 0.8}},
    }
    record = _frozen_record()
    record["annotation"]["agreement"] = stats
    eval_schema_mod.validate_record(record)
    bad = _frozen_record()
    bad["annotation"]["agreement"] = {"n_records": 1}
    with pytest.raises(eval_schema_mod.SchemaValidationError):
        eval_schema_mod.validate_record(bad)
