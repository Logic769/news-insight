"""500 篇分层抽样 manifest 构建工具：确定性、约束、去标识与防泄漏校验。"""
from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path

import pytest

CATEGORIES = (
    "project_application", "industry_policy", "talent_application",
    "enterprise_certification", "funding_subsidy", "other",
)
LENGTHS = ("short", "medium", "long")
HTMLS = ("low", "medium", "high")
QUALS = ("clean", "noisy", "partial")


def make_candidates(n_sources: int = 52, per_source: int = 12) -> list[dict]:
    candidates: list[dict] = []
    for s in range(n_sources):
        for j in range(per_source):
            candidates.append(
                {
                    "article_hash": hashlib.sha256(f"cand-{s}-{j}".encode()).hexdigest(),
                    "source": f"real-source-{s:03d}",
                    "category": CATEGORIES[(s * 7 + j) % 6],
                    "length_bucket": LENGTHS[(s + j) % 3],
                    "html_noise": HTMLS[(s * 2 + j) % 3],
                    "content_quality": QUALS[(s + j * 2) % 3],
                    "local_path": f"private/{s}/{j}.html",
                }
            )
    return candidates


def write_jsonl(path: Path, rows: list[dict]) -> Path:
    with path.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")
    return path


def test_build_manifest_meets_scale_and_strata(manifest_mod) -> None:
    records, summary, source_map = manifest_mod.build_manifest(make_candidates())
    assert len(records) == 500
    assert summary["source_count"] == 50
    assert summary["split_counts"] == {"train": 300, "dev": 100, "test": 100}
    assert summary["status"] == "pending_manual_annotation"
    assert summary["min_per_stratum"] >= 10
    assert len(source_map) == 50
    assert all(record["annotation"]["status"] == "pending" for record in records)
    assert all(record["gold"] is None and record["gold_frozen"] is False for record in records)
    assert all(record["local_locator"] is None for record in records)
    assert all(record["stratum"]["source"] == record["source_id"] for record in records)

    source_counts: dict[str, int] = {}
    source_splits: dict[str, set[str]] = {}
    for record in records:
        source_counts[record["source_id"]] = source_counts.get(record["source_id"], 0) + 1
        source_splits.setdefault(record["source_id"], set()).add(record["split"])
    assert len(source_counts) == 50
    assert min(source_counts.values()) >= 10
    assert all(len(splits) == 1 for splits in source_splits.values())
    for dim in manifest_mod.STRATUM_DIMENSIONS:
        counts: dict[str, int] = {}
        for record in records:
            value = record["stratum"][dim]
            counts[value] = counts.get(value, 0) + 1
        for value in manifest_mod.DIMENSION_VALUES[dim]:
            assert counts.get(value, 0) >= 10, (dim, value)

    validated = manifest_mod.validate_manifest(records)
    assert validated["unique_hashes"] == 500
    assert validated["source_count"] == 50


def test_manifest_is_deterministic_and_deidentified(manifest_mod, tmp_path: Path) -> None:
    candidates = make_candidates()
    records_a, summary_a, map_a = manifest_mod.build_manifest(candidates, seed=20261230)
    records_b, summary_b, map_b = manifest_mod.build_manifest(candidates, seed=20261230)
    assert records_a == records_b
    assert summary_a == summary_b
    assert map_a == map_b
    blob = "\n".join(json.dumps(record, ensure_ascii=False) for record in records_a)
    assert "real-source-" not in blob
    assert "private/" not in blob
    assert "body" not in json.dumps(records_a[0], ensure_ascii=False)
    # 不同 seed 产生不同样本/映射
    records_c, _, _ = manifest_mod.build_manifest(candidates, seed=7)
    assert records_c != records_a
    # CLI 写出文件与 source map（受控路径：仓库外 tmp）
    candidates_path = write_jsonl(tmp_path / "candidates.jsonl", candidates)
    out_path = tmp_path / "manifest.jsonl"
    summary_path = tmp_path / "summary.json"
    map_path = tmp_path / "source-map.json"
    rc = manifest_mod.main([
        "build", "--candidates", str(candidates_path), "--out", str(out_path),
        "--summary", str(summary_path), "--source-map-out", str(map_path),
    ])
    assert rc == 0
    assert len(out_path.read_text(encoding="utf-8").splitlines()) == 500
    assert json.loads(summary_path.read_text(encoding="utf-8"))["total"] == 500
    mapping = json.loads(map_path.read_text(encoding="utf-8"))
    assert len(mapping) == 50
    assert all(key.startswith("src-") and value.startswith("real-source-") for key, value in mapping.items())
    assert manifest_mod.main(["validate", str(out_path)]) == 0
    # 受控映射写入仓库内非 .local 路径必须被拒绝
    with pytest.raises(manifest_mod.ManifestError):
        manifest_mod._ensure_private_map_path(Path(manifest_mod._ROOT) / "leaked-source-map.json")


def test_local_locators_only_with_flag_and_secret_source_map(manifest_mod) -> None:
    records, summary, _ = manifest_mod.build_manifest(
        make_candidates(52, 12), include_local_locators=True
    )
    assert summary["local_locators_included"] is True
    assert all(record["local_locator"].startswith("private/") for record in records)


def test_content_fields_rejected_unless_strip_content(manifest_mod, tmp_path: Path) -> None:
    candidates = make_candidates(52, 12)
    candidates[0]["body"] = "真实正文不应进入 manifest"
    path = write_jsonl(tmp_path / "contaminated.jsonl", candidates)
    with pytest.raises(manifest_mod.ManifestError):
        manifest_mod._read_candidates(path, strip_content=False)
    stripped = manifest_mod._read_candidates(path, strip_content=True)
    assert "body" not in stripped[0]
    records, _, _ = manifest_mod.build_manifest(stripped)
    assert len(records) == 500
    blob = json.dumps(records, ensure_ascii=False)
    assert "真实正文不应进入" not in blob


def test_dedupes_duplicate_article_hash(manifest_mod) -> None:
    candidates = make_candidates(52, 12)
    duplicated = copy.deepcopy(candidates[0])
    duplicated["source"] = "another-source"
    extra = candidates + [duplicated]
    records, summary, _ = manifest_mod.build_manifest(extra)
    assert len(records) == 500
    assert summary["duplicate_hash_groups_dropped"] == 1
    hashes = [record["article_hash"] for record in records]
    assert len(set(hashes)) == len(hashes)


def test_validate_detects_leakage_duplicates_and_shortfalls(manifest_mod) -> None:
    records, _, _ = manifest_mod.build_manifest(make_candidates())
    # 同源跨 split
    broken = copy.deepcopy(records)
    broken[0]["split"] = "test" if broken[0]["split"] != "test" else "train"
    with pytest.raises(manifest_mod.ManifestError, match="跨多个 split"):
        manifest_mod.validate_manifest(broken)
    # 重复 article_hash
    dup = copy.deepcopy(records)
    dup[1]["article_hash"] = dup[0]["article_hash"]
    with pytest.raises(manifest_mod.ManifestError, match="重复"):
        manifest_mod.validate_manifest(dup)
    # 样本不足
    with pytest.raises(manifest_mod.ManifestError):
        manifest_mod.validate_manifest(records[:100])
    # 单层不足
    only_other = make_candidates(52, 12)
    for item in only_other:
        item["category"] = "other"
    with pytest.raises(manifest_mod.ManifestError, match="分层样本不足"):
        manifest_mod.build_manifest(only_other)
    with pytest.raises(manifest_mod.ManifestError, match="来源"):
        manifest_mod.build_manifest(make_candidates(49, 12))


def test_include_local_locators_restricts_out_path(manifest_mod, tmp_path: Path, monkeypatch) -> None:
    candidates_path = write_jsonl(tmp_path / "candidates.jsonl", make_candidates(52, 12))
    # 仓库外输出允许（私有本地 manifest）
    out_ok = tmp_path / "private-manifest.jsonl"
    rc = manifest_mod.main([
        "build", "--candidates", str(candidates_path), "--out", str(out_ok),
        "--include-local-locators",
    ])
    assert rc == 0
    records = [json.loads(line) for line in out_ok.read_text(encoding="utf-8").splitlines()]
    assert len(records) == 500
    assert all(record["local_locator"].startswith("private/") for record in records)

    # 受控根（用例注入/模块根）内：fixtures/tracked 等非 .local 路径拒绝，.local 允许。
    fake_repo = tmp_path / "fakerepo"
    fake_repo.mkdir()
    monkeypatch.setattr(manifest_mod, "_ROOT", fake_repo)
    for bad_rel in ("fixtures/leak.jsonl", "tracked/leak.jsonl", "leak.jsonl"):
        bad_out = fake_repo / bad_rel
        rc_bad = manifest_mod.main([
            "build", "--candidates", str(candidates_path), "--out", str(bad_out),
            "--include-local-locators",
        ])
        assert rc_bad == 2
        assert not bad_out.exists()
    ok_local = fake_repo / ".local" / "manifest.private.jsonl"
    rc_local = manifest_mod.main([
        "build", "--candidates", str(candidates_path), "--out", str(ok_local),
        "--include-local-locators",
    ])
    assert rc_local == 0
    assert ok_local.exists()
    assert json.loads(ok_local.read_text(encoding="utf-8").splitlines()[0])["local_locator"].startswith("private/")

    # 防伪造 _ROOT：即使 _ROOT 被改到别处，真实仓库根仍受保护。
    real_fixtures_out = manifest_mod._CODE_ROOT / "fixtures" / "eval" / "should-not-write.jsonl"
    with pytest.raises(manifest_mod.ManifestError):
        manifest_mod._ensure_private_output_path(real_fixtures_out)
    assert not real_fixtures_out.exists()

    # 显式注入受控根（独立于全局 _ROOT）
    controlled = tmp_path / "controlled"
    with pytest.raises(manifest_mod.ManifestError):
        manifest_mod._ensure_private_output_path(controlled / "fixtures" / "leak.jsonl", repo_root=controlled)
    manifest_mod._ensure_private_output_path(controlled / ".local" / "ok.jsonl", repo_root=controlled)
    manifest_mod._ensure_private_output_path(tmp_path / "outside.jsonl", repo_root=controlled)

    # 不开启 --include-local-locators 时不写 local_locator，输出允许写到受控根外/内
    plain_out = fake_repo / "fixtures" / "plain.jsonl"
    rc_plain = manifest_mod.main([
        "build", "--candidates", str(candidates_path), "--out", str(plain_out),
    ])
    assert rc_plain == 0
    plain_records = [json.loads(line) for line in plain_out.read_text(encoding="utf-8").splitlines()]
    assert all(record["local_locator"] is None for record in plain_records)
