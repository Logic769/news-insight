"""本地模型候选准入门（离线、fail-closed、不联网、不下载权重）。

只校验 manifest 与本地文件，不安装依赖、不访问网络、不修改镜像/Dockerfile。
任何一项准入条件缺失都返回 eligible=false 与 blockers；模板示例始终不通过。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from pathlib import Path
from typing import Any, TypeGuard

MANIFEST_VERSION = "local-model-admission-1"
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
MIN_BENCHMARK_RECORDS = 500
MIN_BENCHMARK_SOURCES = 50


def _is_number(value: Any) -> TypeGuard[int | float]:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _check_license(candidate: dict[str, Any], blockers: list[str]) -> dict[str, Any]:
    lic = candidate.get("license")
    if not isinstance(lic, dict):
        blockers.append("license_missing")
        return {"ok": False}
    ok = True
    if not str(lic.get("spdx") or "").strip():
        blockers.append("license_spdx_missing")
        ok = False
    if not str(lic.get("license_file") or "").strip():
        blockers.append("license_file_missing")
        ok = False
    if str(lic.get("review_status") or "").strip().lower() != "approved":
        blockers.append("license_not_approved")
        ok = False
    if not str(lic.get("reviewed_by") or "").strip() or not str(lic.get("reviewed_at") or "").strip():
        blockers.append("license_review_record_missing")
        ok = False
    return {"ok": ok, "spdx": str(lic.get("spdx") or ""), "review_status": str(lic.get("review_status") or "")}


def _check_weights(
    candidate: dict[str, Any],
    blockers: list[str],
    *,
    weights_root: Path | None,
) -> dict[str, Any]:
    weights = candidate.get("weights")
    if not isinstance(weights, dict):
        blockers.append("weights_missing")
        return {"ok": False, "files": 0, "verified_files": 0}
    if weights.get("offline_required") is not True:
        blockers.append("weights_offline_not_required")
    if weights.get("download_at_runtime") is not False:
        blockers.append("runtime_download_forbidden")
    files = weights.get("files")
    if not isinstance(files, list) or not files:
        blockers.append("weights_files_missing")
        return {"ok": False, "files": 0, "verified_files": 0}
    if weights_root is None and weights.get("offline_verified") is not True:
        blockers.append("weights_not_offline_verified")
    ok = True
    verified = 0
    seen_paths: set[str] = set()
    for index, item in enumerate(files):
        if not isinstance(item, dict):
            blockers.append(f"weights_files[{index}]_invalid")
            ok = False
            continue
        rel = str(item.get("path") or "").strip()
        digest = str(item.get("sha256") or "").strip().lower()
        size = item.get("size_bytes")
        if not rel:
            blockers.append(f"weights_files[{index}]_path_missing")
            ok = False
            continue
        if rel in seen_paths:
            blockers.append(f"weights_files[{index}]_duplicate_path")
            ok = False
        seen_paths.add(rel)
        file_ok = True
        if not SHA256_RE.match(digest):
            blockers.append(f"weights_files[{index}]_sha256_invalid")
            ok = False
            file_ok = False
        if not isinstance(size, int) or isinstance(size, bool) or size <= 0:
            blockers.append(f"weights_files[{index}]_size_invalid")
            ok = False
            file_ok = False
        if weights_root is not None:
            target = (weights_root / rel).resolve()
            root = weights_root.resolve()
            if root not in target.parents and target != root:
                blockers.append(f"weights_files[{index}]_path_escape")
                ok = False
                continue
            if not target.is_file():
                blockers.append(f"weights_files[{index}]_file_missing")
                ok = False
                continue
            if target.stat().st_size != size:
                blockers.append(f"weights_files[{index}]_size_mismatch")
                ok = False
                file_ok = False
            if _sha256_file(target) != digest:
                blockers.append(f"weights_files[{index}]_sha256_mismatch")
                ok = False
                file_ok = False
            if file_ok:
                verified += 1
    return {
        "ok": ok,
        "files": len(files),
        "verified_files": verified,
        "offline_verified": bool(weights.get("offline_verified")),
    }


def _check_runtime(candidate: dict[str, Any], blockers: list[str]) -> dict[str, Any]:
    runtime = candidate.get("runtime")
    if not isinstance(runtime, dict):
        blockers.append("runtime_budget_missing")
        return {"ok": False}
    ok = True
    if runtime.get("requires_network") is not False:
        blockers.append("runtime_requires_network")
        ok = False
    for key in ("startup_ms", "p50_ms", "p95_ms"):
        value = runtime.get(key)
        if not _is_number(value) or value < 0:
            blockers.append(f"runtime_{key}_invalid")
            ok = False
    for key in ("cpu_cores", "rss_mb"):
        value = runtime.get(key)
        if not _is_number(value) or value <= 0:
            blockers.append(f"runtime_{key}_invalid")
            ok = False
    if not isinstance(runtime.get("python_packages"), list):
        blockers.append("runtime_python_packages_missing")
        ok = False
    return {"ok": ok}


def _check_benchmark(
    candidate: dict[str, Any],
    blockers: list[str],
    *,
    min_records: int,
    min_sources: int,
) -> dict[str, Any]:
    bench = candidate.get("benchmark")
    if not isinstance(bench, dict):
        blockers.append("benchmark_missing")
        return {"ok": False}
    ok = True
    dataset = bench.get("dataset")
    if not isinstance(dataset, dict):
        blockers.append("benchmark_dataset_missing")
        return {"ok": False}
    n_records = dataset.get("n_records")
    n_sources = dataset.get("n_sources")
    if not isinstance(n_records, int) or n_records < min_records:
        blockers.append(f"benchmark_sample_size_below_{min_records}")
        ok = False
    if not isinstance(n_sources, int) or n_sources < min_sources:
        blockers.append(f"benchmark_sources_below_{min_sources}")
        ok = False
    if dataset.get("split") != "test" or dataset.get("frozen") is not True:
        blockers.append("benchmark_not_frozen_test")
        ok = False
    if dataset.get("acceptance_eligible") is not True:
        blockers.append("benchmark_not_acceptance_eligible")
        ok = False
    if not SHA256_RE.match(str(dataset.get("sha256") or "").lower()):
        blockers.append("benchmark_dataset_hash_missing")
        ok = False
    for key in ("macro_f1", "micro_f1", "error_rate"):
        value = bench.get(key)
        if not _is_number(value) or not 0.0 <= float(value) <= 1.0:
            blockers.append(f"benchmark_{key}_invalid")
            ok = False
    for key in ("p50_ms", "p95_ms"):
        value = bench.get(key)
        if not _is_number(value) or value < 0:
            blockers.append(f"benchmark_{key}_invalid")
            ok = False
    if not str(bench.get("evidence_path") or "").strip():
        blockers.append("benchmark_evidence_missing")
        ok = False
    return {"ok": ok}


def evaluate_candidate(
    candidate: dict[str, Any],
    *,
    weights_root: Path | None = None,
    min_records: int = MIN_BENCHMARK_RECORDS,
    min_sources: int = MIN_BENCHMARK_SOURCES,
) -> dict[str, Any]:
    blockers: list[str] = []
    for key in ("candidate_id", "model_family", "repository", "revision"):
        if not str(candidate.get(key) or "").strip():
            blockers.append(f"{key}_missing")
    checks = {
        "license": _check_license(candidate, blockers),
        "weights": _check_weights(candidate, blockers, weights_root=weights_root),
        "runtime": _check_runtime(candidate, blockers),
        "benchmark": _check_benchmark(
            candidate, blockers, min_records=min_records, min_sources=min_sources
        ),
    }
    eligible = not blockers
    return {
        "candidate_id": str(candidate.get("candidate_id") or ""),
        "eligible": eligible,
        "status": "admitted_shadow_candidate" if eligible else "not_admitted",
        "blockers": blockers,
        "checks": checks,
        "requested_mode": str((candidate.get("admission") or {}).get("requested_mode") or "shadow_candidate"),
    }


def evaluate_manifest(
    manifest: dict[str, Any],
    *,
    weights_root: Path | None = None,
    min_records: int = MIN_BENCHMARK_RECORDS,
    min_sources: int = MIN_BENCHMARK_SOURCES,
) -> dict[str, Any]:
    blockers: list[str] = []
    if not isinstance(manifest, dict):
        raise ValueError("manifest 必须是 JSON object")
    if manifest.get("manifest_version") != MANIFEST_VERSION:
        blockers.append(f"manifest_version_mismatch:{manifest.get('manifest_version')!r}")
    policy = manifest.get("policy")
    if isinstance(policy, dict):
        if policy.get("network_download_allowed") is not False:
            blockers.append("policy_allows_network_download")
        if policy.get("image_include_requires_admitted") is not True:
            blockers.append("policy_image_include_not_gated")
    else:
        blockers.append("policy_missing")
    candidates = manifest.get("candidates")
    results: list[dict[str, Any]] = []
    if not isinstance(candidates, list) or not candidates:
        blockers.append("candidates_missing")
    else:
        for candidate in candidates:
            if not isinstance(candidate, dict):
                blockers.append("candidate_invalid")
                continue
            results.append(
                evaluate_candidate(
                    candidate,
                    weights_root=weights_root,
                    min_records=min_records,
                    min_sources=min_sources,
                )
            )
    admitted = [item["candidate_id"] for item in results if item["eligible"]]
    return {
        "manifest_version": manifest.get("manifest_version"),
        "policy_blockers": blockers,
        "candidates": results,
        "admitted_candidates": admitted,
        "any_eligible": bool(admitted) and not blockers,
        "gate_ok": not blockers,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="本地抽取模型候选离线准入门校验（不联网/不下载）")
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--weights-root", default="", help="可选：离线权重目录，逐文件校验 sha256/size")
    parser.add_argument("--min-records", type=int, default=MIN_BENCHMARK_RECORDS)
    parser.add_argument("--min-sources", type=int, default=MIN_BENCHMARK_SOURCES)
    parser.add_argument("--out-json", default="")
    parser.add_argument("--require-admitted", action="store_true", help="没有任何 eligible 候选时退出 1")
    args = parser.parse_args(argv)
    try:
        manifest = json.loads(Path(args.manifest).read_text(encoding="utf-8"))
        result = evaluate_manifest(
            manifest,
            weights_root=Path(args.weights_root) if args.weights_root else None,
            min_records=args.min_records,
            min_sources=args.min_sources,
        )
    except (OSError, json.JSONDecodeError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    payload = json.dumps(result, ensure_ascii=False, indent=2)
    if args.out_json:
        out = Path(args.out_json)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(payload + "\n", encoding="utf-8")
    else:
        print(payload)
    if args.require_admitted and not result["any_eligible"]:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
