"""盲标包/仲裁包工具：隐藏模型输出、顺序隔离、合并、一致性与仲裁冻结流程。"""
from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path

import pytest

INPUT_KEYS = ["body", "body_html", "published_at", "title"]


def _hash(rid: str) -> str:
    return "sha256:" + hashlib.sha256(rid.encode()).hexdigest()


def _make_manifest_and_articles(tmp_path: Path) -> tuple[Path, Path]:
    specs = [
        ("eval-0001", "src-aaaa", "test", "project_application"),
        ("eval-0002", "src-aaaa", "test", "other"),
        ("eval-0003", "src-bbbb", "dev", "project_application"),
        ("eval-0004", "src-bbbb", "dev", "industry_policy"),
    ]
    records = []
    articles = []
    for rid, src, split, cat in specs:
        records.append({
            "schema_version": "gold-1",
            "record_id": rid,
            "article_hash": _hash(rid),
            "source_id": src,
            "split": split,
            "stratum": {"source": src, "category": cat, "length_bucket": "short", "html_noise": "low", "content_quality": "clean"},
            "local_locator": None,
            "annotation": {"status": "pending", "annotator_a": None, "annotator_b": None, "arbitration": None},
            "gold": None,
            "gold_frozen": False,
            "notes": "unit-test pending",
        })
        articles.append({
            "record_id": rid, "article_hash": _hash(rid), "source_id": src,
            "title": f"合成标题 {rid}", "published_at": "2026-11-01T00:00:00+08:00",
            "body": f"合成正文 {rid} 内容测试", "body_html": f"<p>合成正文 {rid} 内容测试</p>",
        })
    manifest = tmp_path / "manifest.private.jsonl"
    arts = tmp_path / "articles.private.jsonl"
    _write_jsonl(manifest, records)
    _write_jsonl(arts, articles)
    return manifest, arts


def _write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")


def _read_jsonl(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def _label_project(tag: str = "project_application", rel: int = 90, band: str = "high", body: str = "清洗正文甲") -> dict:
    return {
        "clean_body": body,
        "category": "project_application",
        "industry": "next_gen_it",
        "tags": [tag],
        "relevance": rel,
        "value_band": band,
        "extractions": {
            "project_application.deadline": {
                "value": "2026-04-20", "raw_text": "2026年4月20日", "spans": [{"start": 0, "end": 10}], "null_reason": None,
            },
            "project_application.contact": {
                "value": None, "raw_text": None, "spans": [], "null_reason": "absent",
            },
        },
    }


def _label_other(rel: int = 20, body: str = "清洗正文乙") -> dict:
    return {
        "clean_body": body, "category": "other", "industry": "other", "tags": [],
        "relevance": rel, "value_band": "low", "extractions": {},
    }


def _label_policy(rel: int = 70, body: str = "清洗正文丙") -> dict:
    return {
        "clean_body": body, "category": "industry_policy", "industry": "next_gen_it",
        "tags": ["policy_release"], "relevance": rel, "value_band": "medium",
        "extractions": {
            "industry_policy.document_number": {"value": None, "raw_text": None, "spans": [], "null_reason": "absent"},
        },
    }


def _labels_for(rid: str, which: str) -> dict:
    if rid == "eval-0001":
        return _label_project()
    if rid == "eval-0002":
        return _label_other()
    if rid == "eval-0003":
        if which == "a":
            return _label_project(rel=80, band="medium", body="正文丙-A")
        return _label_policy(rel=60, body="正文丙-B")
    return _label_policy()


def _fill_packet(path: Path, which: str) -> None:
    rows = _read_jsonl(path)
    for row in rows:
        labels = _labels_for(row["record_id"], which)
        row["annotation"]["annotated_at"] = "2026-12-31T10:00:00+08:00"
        row["annotation"]["labels"] = labels
    _write_jsonl(path, rows)


def test_build_validate_merge_agreement_arbiter_and_freeze(tmp_path: Path) -> None:
    import build_annotation_packets as mod
    import eval_agreement

    manifest, articles = _make_manifest_and_articles(tmp_path)
    out = tmp_path
    stats = mod.build_packets(manifest, articles, out_dir=out, seed=7)
    assert stats["packet_count"] == 4 and stats["orders_differ"]
    assert stats["annotations_filled"] == 0

    # 盲标包字段只含 input 四键 + 待填模板；不含模型输出/来源/split
    for aid in ("annotator-a", "annotator-b"):
        rows = _read_jsonl(out / aid / "packet.jsonl")
        assert [r["presentation_index"] for r in rows] == [1, 2, 3, 4]
        assert all(set(r["input"]) == set(INPUT_KEYS) for r in rows)
        assert all(r["annotation"] == {"annotator_id": aid, "annotated_at": None, "labels": None} for r in rows)
        assert "source_id" not in rows[0] and "split" not in rows[0]
        assert "category" not in rows[0]["input"]
    assert (out / "annotator-a" / "label-schema.json").exists()
    assert (out / "annotator-a" / "label-empty.template.json").exists()
    assert (out / "arbiter" / "arbitration-template.jsonl").exists()

    v0 = mod.validate_packets(manifest, out)
    assert v0["orders_differ"] and v0["filled_counts"] == {"annotator-a": 0, "annotator-b": 0}
    assert v0["inputs_match_local"] and not v0["model_outputs_present"]

    # 填充两份独立标注后，默认 validate 拒绝（需 --allow-filled），allow-filled 通过
    _fill_packet(out / "annotator-a" / "packet.jsonl", "a")
    _fill_packet(out / "annotator-b" / "packet.jsonl", "b")
    with pytest.raises(mod.AnnotationPacketError, match="已填标签"):
        mod.validate_packets(manifest, out)
    v1 = mod.validate_packets(manifest, out, allow_filled=True)
    assert v1["filled_counts"] == {"annotator-a": 4, "annotator-b": 4}

    # 仅 B 完成 -> merge 拒绝（schema 无 B-only 状态）
    # 用未填的 A 副本与已填 B 合并，验证 B-only 拒绝
    a_unfilled = _read_jsonl(out / "annotator-a" / "packet.jsonl")
    for row in a_unfilled:
        row["annotation"] = {"annotator_id": "annotator-a", "annotated_at": None, "labels": None}
    unfilled_a = tmp_path / "a-unfilled.jsonl"
    _write_jsonl(unfilled_a, a_unfilled)
    with pytest.raises(mod.AnnotationPacketError, match="仅 annotator-b"):
        mod.merge_packets(manifest, unfilled_a, out / "annotator-b" / "packet.jsonl", out_path=tmp_path / "bad.jsonl")

    merged = tmp_path / "merged.gold.jsonl"
    m = mod.merge_packets(manifest, out / "annotator-a" / "packet.jsonl", out / "annotator-b" / "packet.jsonl", out_path=merged)
    assert m["counts"] == {"both_done": 4}
    merged_rows = _read_jsonl(merged)
    assert all(r["annotation"]["status"] == "annotator_b_done" and r["annotation"]["annotator_b"] is not None for r in merged_rows)
    assert all(r["gold"] is None and r["gold_frozen"] is False for r in merged_rows)

    # agreement: 按 eval_agreement 计算，4 条中 3 条 category 一致
    stats_path = tmp_path / "agreement.json"
    md_path = tmp_path / "agreement.md"
    ag = mod.compute_agreement_file(merged, out_json=stats_path, out_md=md_path, computed_at="2026-12-31T00:00:00+00:00")
    assert ag["n_records"] == 4
    assert ag["fields"]["category"]["agreements"] == 3
    assert abs(ag["fields"]["category"]["observed_agreement"] - 0.75) < 1e-9
    assert stats_path.exists() and md_path.exists()
    direct = eval_agreement.compute_agreement(merged_rows, computed_at="2026-12-31T00:00:00+00:00")
    assert direct["fields"]["category"]["agreements"] == 3

    # 生成带差异的仲裁包
    arb_filled = tmp_path / "arbiter-template.jsonl"
    ar = mod.build_arbiter_pack(manifest, articles, out / "annotator-a" / "packet.jsonl", out / "annotator-b" / "packet.jsonl", out_path=arb_filled)
    assert ar["rows"] == 4 and ar["with_both_annotations"] == 4
    assert ar["with_disagreements"] >= 1
    arb_rows = _read_jsonl(arb_filled)
    diff_row = next(r for r in arb_rows if r["record_id"] == "eval-0003")
    assert "category" in diff_row["disagreements"] and "tags" in diff_row["disagreements"]
    assert "relevance" in diff_row["disagreements"] and "clean_body" in diff_row["disagreements"]
    assert diff_row["annotator_a"]["labels"]["category"] == "project_application"
    assert diff_row["annotator_b"]["labels"]["category"] == "industry_policy"
    assert all(r["arbitration"]["labels"] is None for r in arb_rows)

    # 仲裁者填写最终 labels：采用 A 的标签；仅 test 冻结
    for row in arb_rows:
        resolved = copy.deepcopy(row["annotator_a"]["labels"])
        row["arbitration"] = {
            "arbitrator_id": "arb-1", "resolved_at": "2026-12-31T12:00:00+08:00",
            "labels": resolved, "disagreements": list(row["disagreements"]), "summary": "unit-test",
        }
    _write_jsonl(arb_filled, arb_rows)
    frozen = tmp_path / "gold.frozen.jsonl"
    fr = mod.apply_arbitration(merged, arb_filled, out_path=frozen, freeze_test=True)
    assert fr["arbitrated"] == 4 and fr["frozen_test"] == 2
    frozen_rows = _read_jsonl(frozen)
    for row in frozen_rows:
        assert row["annotation"]["status"] == "arbitrated" and row["gold"] is not None
        assert row["gold"] == row["annotation"]["arbitration"]["labels"]
        assert row["gold_frozen"] is (row["split"] == "test")
    import eval_schema
    for row in frozen_rows:
        eval_schema.validate_record(row)


def test_apply_arbitration_requires_completed_arbitration(tmp_path: Path) -> None:
    import build_annotation_packets as mod

    manifest, articles = _make_manifest_and_articles(tmp_path)
    out = tmp_path / "gold"
    mod.build_packets(manifest, articles, out_dir=out, seed=7)
    _fill_packet(out / "annotator-a" / "packet.jsonl", "a")
    _fill_packet(out / "annotator-b" / "packet.jsonl", "b")
    merged = tmp_path / "merged.jsonl"
    mod.merge_packets(manifest, out / "annotator-a" / "packet.jsonl", out / "annotator-b" / "packet.jsonl", out_path=merged)
    arb = out / "arbiter" / "arbitration-template.jsonl"  # 初始仲裁结果为空
    with pytest.raises(mod.AnnotationPacketError, match="仲裁结果未填完整"):
        mod.apply_arbitration(merged, arb, out_path=tmp_path / "out.jsonl", freeze_test=True)
