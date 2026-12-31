"""本地模型候选准入校验：离线权重/hash/license/资源/benchmark/fail-closed。"""
from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path


def _candidate() -> dict:
    return {
        "candidate_id": "cand-a",
        "model_family": "demo-encoder",
        "repository": "https://example.invalid/demo/model",
        "revision": "0123456789abcdef",
        "admission": {"requested_mode": "shadow_candidate"},
        "license": {
            "spdx": "MIT",
            "license_file": "LICENSE",
            "review_status": "approved",
            "reviewed_by": "owner",
            "reviewed_at": "2026-12-31",
            "commercial_use_allowed": True,
            "redistribution_allowed": True,
        },
        "weights": {
            "offline_required": True,
            "download_at_runtime": False,
            "offline_verified": True,
            "files": [
                {"path": "model.bin", "sha256": "a" * 64, "size_bytes": 4},
            ],
        },
        "runtime": {
            "python_packages": [],
            "cpu_cores": 4,
            "rss_mb": 512,
            "startup_ms": 300,
            "p50_ms": 20,
            "p95_ms": 55,
            "gpu": "not_used",
            "requires_network": False,
        },
        "benchmark": {
            "dataset": {
                "name": "frozen-test",
                "sha256": "b" * 64,
                "n_records": 500,
                "n_sources": 50,
                "split": "test",
                "frozen": True,
                "acceptance_eligible": True,
            },
            "macro_f1": 0.91,
            "micro_f1": 0.92,
            "p50_ms": 20,
            "p95_ms": 55,
            "error_rate": 0.01,
            "evidence_path": "docs/implementation-reports/example-benchmark.md",
        },
    }


def _manifest(candidate: dict | None = None) -> dict:
    return {
        "manifest_version": "local-model-admission-1",
        "policy": {
            "network_download_allowed": False,
            "image_include_requires_admitted": True,
        },
        "candidates": [candidate or _candidate()],
    }


def test_example_manifest_is_fail_closed(tmp_path: Path) -> None:
    import local_model_admission as gate

    example = Path(__file__).resolve().parents[2] / "fixtures" / "eval" / "local-model-admission.example.json"
    result = gate.evaluate_manifest(json.loads(example.read_text(encoding="utf-8")))
    assert result["gate_ok"] is True
    assert result["any_eligible"] is False
    assert result["admitted_candidates"] == []
    cand = result["candidates"][0]
    assert cand["eligible"] is False and cand["status"] == "not_admitted"
    for blocker in (
        "license_not_approved",
        "weights_files_missing",
        "runtime_requires_network",
        "benchmark_not_frozen_test",
    ):
        assert blocker in cand["blockers"]
    assert any(item.startswith("benchmark_sample_size_below_500") for item in cand["blockers"])


def test_complete_candidate_requires_all_gates(tmp_path: Path) -> None:
    import local_model_admission as gate

    result = gate.evaluate_manifest(_manifest())
    assert result["any_eligible"] is True
    cand = result["candidates"][0]
    assert cand["eligible"] is True and cand["status"] == "admitted_shadow_candidate"
    assert cand["blockers"] == []


def test_offline_weight_hash_and_path_verification(tmp_path: Path) -> None:
    import local_model_admission as gate

    payload = b"demo"
    weight = tmp_path / "weights" / "model.bin"
    weight.parent.mkdir(parents=True)
    weight.write_bytes(payload)
    candidate = _candidate()
    candidate["weights"]["files"] = [
        {
            "path": "model.bin",
            "sha256": hashlib.sha256(payload).hexdigest(),
            "size_bytes": len(payload),
        }
    ]
    candidate["weights"]["offline_verified"] = False
    ok = gate.evaluate_candidate(candidate, weights_root=tmp_path / "weights")
    assert ok["eligible"] is True
    assert ok["checks"]["weights"]["verified_files"] == 1

    wrong = copy.deepcopy(candidate)
    wrong["weights"]["files"][0]["sha256"] = "0" * 64
    bad = gate.evaluate_candidate(wrong, weights_root=tmp_path / "weights")
    assert bad["eligible"] is False
    assert "weights_files[0]_sha256_mismatch" in bad["blockers"]
    assert bad["checks"]["weights"]["verified_files"] == 0

    missing = copy.deepcopy(candidate)
    missing["weights"]["files"][0]["path"] = "missing.bin"
    missing_result = gate.evaluate_candidate(missing, weights_root=tmp_path / "weights")
    assert "weights_files[0]_file_missing" in missing_result["blockers"]

    escape = copy.deepcopy(candidate)
    escape["weights"]["files"][0]["path"] = "../outside.bin"
    escape_result = gate.evaluate_candidate(escape, weights_root=tmp_path / "weights")
    assert "weights_files[0]_path_escape" in escape_result["blockers"]

    unverified = copy.deepcopy(candidate)
    unverified["weights"]["offline_verified"] = False
    unverified_result = gate.evaluate_manifest(_manifest(unverified))
    assert unverified_result["any_eligible"] is False
    assert "weights_not_offline_verified" in unverified_result["candidates"][0]["blockers"]


def test_network_download_and_policy_are_rejected() -> None:
    import local_model_admission as gate

    candidate = _candidate()
    candidate["weights"]["download_at_runtime"] = True
    candidate["runtime"]["requires_network"] = True
    result = gate.evaluate_manifest(_manifest(candidate))
    blockers = result["candidates"][0]["blockers"]
    assert "runtime_download_forbidden" in blockers
    assert "runtime_requires_network" in blockers
    assert result["any_eligible"] is False

    policy_bad = _manifest()
    policy_bad["policy"]["network_download_allowed"] = True
    policy_bad["policy"]["image_include_requires_admitted"] = False
    policy_result = gate.evaluate_manifest(policy_bad)
    assert "policy_allows_network_download" in policy_result["policy_blockers"]
    assert "policy_image_include_not_gated" in policy_result["policy_blockers"]
    assert policy_result["any_eligible"] is False


def test_license_runtime_and_benchmark_gates() -> None:
    import local_model_admission as gate

    cases = []
    not_approved = _candidate()
    not_approved["license"]["review_status"] = "pending"
    cases.append((not_approved, "license_not_approved"))
    no_record = _candidate()
    no_record["license"]["reviewed_by"] = ""
    cases.append((no_record, "license_review_record_missing"))
    small = _candidate()
    small["benchmark"]["dataset"]["n_records"] = 499
    cases.append((small, "benchmark_sample_size_below_500"))
    few_sources = _candidate()
    few_sources["benchmark"]["dataset"]["n_sources"] = 49
    cases.append((few_sources, "benchmark_sources_below_50"))
    unfrozen = _candidate()
    unfrozen["benchmark"]["dataset"]["frozen"] = False
    cases.append((unfrozen, "benchmark_not_frozen_test"))
    not_eligible = _candidate()
    not_eligible["benchmark"]["dataset"]["acceptance_eligible"] = False
    cases.append((not_eligible, "benchmark_not_acceptance_eligible"))
    no_evidence = _candidate()
    no_evidence["benchmark"]["evidence_path"] = ""
    cases.append((no_evidence, "benchmark_evidence_missing"))
    no_budget = _candidate()
    no_budget["runtime"]["rss_mb"] = 0
    cases.append((no_budget, "runtime_rss_mb_invalid"))
    for candidate, expected in cases:
        result = gate.evaluate_candidate(candidate)
        assert result["eligible"] is False, expected
        assert expected in result["blockers"], (expected, result["blockers"])


def test_cli_exit_codes_and_manifest_version(tmp_path: Path, capsys) -> None:
    import local_model_admission as gate

    example = Path(__file__).resolve().parents[2] / "fixtures" / "eval" / "local-model-admission.example.json"
    assert gate.main(["--manifest", str(example)]) == 0
    assert gate.main(["--manifest", str(example), "--require-admitted"]) == 1
    good_path = tmp_path / "good.json"
    good_path.write_text(json.dumps(_manifest()), encoding="utf-8")
    assert gate.main(["--manifest", str(good_path), "--require-admitted"]) == 0
    out = tmp_path / "out.json"
    assert gate.main(["--manifest", str(good_path), "--out-json", str(out)]) == 0
    assert json.loads(out.read_text(encoding="utf-8"))["admitted_candidates"] == ["cand-a"]
    bad = _manifest()
    bad["manifest_version"] = "v0"
    bad_result = gate.evaluate_manifest(bad)
    assert bad_result["gate_ok"] is False
    assert "manifest_version_mismatch:'v0'" in bad_result["policy_blockers"]
    capsys.readouterr()
