"""WP1 双标注盲标包 / 仲裁包 / 合并与一致性流程工具。

- build: 从受控本地 manifest+articles 生成 annotator-a/annotator-b 独立盲标包、仲裁模板与字段 schema；
- validate: 校验两套包与 manifest/本地数据一致、顺序不同、无模型输出/对方标签；
- merge: 把两份已完成标注合并成含 annotator_a/annotator_b 的 gold-1 JSONL（供 eval_agreement）；
- agreement: 调用 tools/eval_agreement.py 计算 Cohen kappa / 一致率；
- arbiter: 生成含双方标注与差异字段的仲裁包；
- apply-arbitration: 应用仲裁结果，生成 gold（默认仅 test 冻结）。

初始包中 annotation.labels=null、annotated_at=null；不生成任何人工 gold。
"""

from __future__ import annotations

import argparse
import collections
import copy
import hashlib
import json
import random
import re
import sys
from pathlib import Path
from typing import Any

_TOOLS_DIR = Path(__file__).resolve().parent
_ROOT = _TOOLS_DIR.parent
if str(_TOOLS_DIR) not in sys.path:
    sys.path.insert(0, str(_TOOLS_DIR))

import build_eval_manifest  # noqa: E402
import eval_agreement  # noqa: E402
import eval_schema  # noqa: E402

PACKET_VERSION = "wp1-blind-1"
ARBITER_PACKET_VERSION = "wp1-arbiter-1"
GUIDE_VERSION = "wp1-annotation-guide-1"
ANNOTATOR_IDS = ("annotator-a", "annotator-b")
INPUT_KEYS = ("title", "body", "body_html", "published_at")
PACKET_TOP_KEYS = {"packet_version", "annotator_id", "presentation_index", "record_id", "article_hash", "input", "annotation"}
ARBITER_TOP_KEYS = {"packet_version", "record_id", "article_hash", "source_id", "split", "time_band", "input", "annotator_a", "annotator_b", "disagreements", "arbitration"}
FORBIDDEN_MODEL_KEYS = frozenset({
    "category", "industry", "tags", "relevance", "value_band", "extractions",
    "relevance_score", "value_score", "category_confidence", "industry_confidence",
    "relevance_engine", "tag_engine", "extract_engine", "value_engine",
    "value_reason", "relevance_reason", "analyzed_at", "category_fit",
})
VALUE_BANDS = ("high", "medium", "low", None)
CATEGORIES = build_eval_manifest.DIMENSION_VALUES["category"]
INDUSTRIES = ("next_gen_it", "high_end_equipment", "new_materials", "biomedicine", "new_energy", "energy_saving", "digital_creative", "modern_agriculture", "modern_services", "other")


class AnnotationPacketError(ValueError):
    """盲标/仲裁包生成或校验失败。"""


def _write_jsonl(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    return eval_schema.iter_jsonl(path)


def _load_articles(path: Path) -> dict[str, dict[str, Any]]:
    rows = _read_jsonl(path)
    by_id: dict[str, dict[str, Any]] = {}
    for row in rows:
        rid = row.get("record_id")
        if not isinstance(rid, str) or not rid:
            raise AnnotationPacketError("articles 行缺少 record_id")
        if rid in by_id:
            raise AnnotationPacketError(f"articles 存在重复 record_id: {rid}")
        by_id[rid] = row
    return by_id


def _time_band(published_at: Any) -> str:
    text = published_at if isinstance(published_at, str) else ""
    if text >= "2026-10-01":
        return "near_2026q4"
    if text >= "2026-01-01":
        return "mid_2026jan_sep"
    if len(text) >= 10 and text[:4].isdigit():
        return "far_pre2026"
    return "unknown_time"


def _sha256_text(text: str) -> str:
    return "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest()


def _vocab_path(name: str) -> Path:
    return _ROOT / "app" / "vocab" / name


def build_label_schema() -> dict[str, Any]:
    """从受控词表生成字段级标注说明；不含真实样本、模型输出或人工标签。"""
    schemas_dir = _ROOT / "app" / "vocab" / "schemas"
    extraction_fields: dict[str, list[dict[str, Any]]] = {}
    for path in sorted(schemas_dir.glob("*.json")):
        data = json.loads(path.read_text(encoding="utf-8"))
        extraction_fields[data["schema_id"]] = [
            {"name": f["name"], "type": f["type"], "description": f["description"]}
            for f in data["fields"]
        ]
    categories = json.loads(_vocab_path("categories.json").read_text(encoding="utf-8"))
    industries = json.loads(_vocab_path("industries.json").read_text(encoding="utf-8"))
    tags = json.loads(_vocab_path("tags.json").read_text(encoding="utf-8"))
    return {
        "schema_version": "gold-1",
        "guide_version": GUIDE_VERSION,
        "notes": [
            "在 packet.jsonl 每行的 annotation.annotated_at（ISO-8601）与 annotation.labels 中填写标签；不要改动 input。",
            "extractions 只填写与所选 category 对应的 schema_id 字段；category=other 时 extractions 留空对象 {}。",
            "value_band 可为 high/medium/low/null；其余字段必须给出合法闭集值。",
            "所有抽取字段都必须出现标准值结构：value/raw_text/spans/null_reason；value=null 时 null_reason 属于 absent|parse_failed|not_applicable，value 非空时 null_reason=null。",
            "禁止参考模型输出、另一标注者标签或来源元数据；盲标完成前不要查看另一包。",
        ],
        "labels": {
            "clean_body": "string，清洗后的正文纯文本（保留中文标点，去除 HTML 标签/脚本/导航/广告等噪声，折叠多余空白）",
            "category": CATEGORIES,
            "industry": INDUSTRIES,
            "tags": "从 tags 闭集里选，数组且不重复；一级类相关标签见 categories[].tags",
            "relevance": "0-100 整数，口径见 app/relevance.py 提示词",
            "value_band": VALUE_BANDS,
            "extractions": "object；键为 <schema_id>.<field>，仅 category 对应的 schema_id",
        },
        "field_label": {
            "value": "标准化值（string/number/boolean/array/null）",
            "raw_text": "原文证据片段或 null",
            "spans": [{"start": "int >= 0（相对 input 中用于抽取的文本，默认 body 或 clean_body）", "end": "int >= start"}],
            "null_reason": ["absent", "parse_failed", "not_applicable", None],
        },
        "null_reason_definitions": {
            "absent": "原文没有该信息",
            "parse_failed": "原文有相关信息但无法解析/归一",
            "not_applicable": "字段不适用于该文章/该 schema",
        },
        "categories": categories["categories"],
        "industries": industries["industries"],
        "tags": tags["tags"],
        "extraction_fields": extraction_fields,
        "value_rubric_source": "app/vocab/value_rubrics.json",
        "source_vocab_files": [
            "app/vocab/categories.json", "app/vocab/industries.json",
            "app/vocab/tags.json", "app/vocab/value_rubrics.json",
            "app/vocab/schemas/*.json",
        ],
    }


def _empty_label_template() -> dict[str, Any]:
    return {
        "clean_body": None,
        "category": None,
        "industry": None,
        "tags": [],
        "relevance": None,
        "value_band": None,
        "extractions": {},
    }


def _packet_annotation(annotator_id: str) -> dict[str, Any]:
    return {"annotator_id": annotator_id, "annotated_at": None, "labels": None}


def _packet_input(art: dict[str, Any]) -> dict[str, Any]:
    return {
        "title": str(art.get("title") or ""),
        "body": str(art.get("body") or ""),
        "body_html": str(art.get("body_html") or ""),
        "published_at": str(art.get("published_at") or ""),
    }


def _shuffled_records(manifest_records: list[dict[str, Any]], *, seed: int, annotator_id: str, other_order: list[str] | None = None) -> list[dict[str, Any]]:
    index = ANNOTATOR_IDS.index(annotator_id)
    order_records = list(manifest_records)
    rng = random.Random(seed * 97 + index + 17)
    rng.shuffle(order_records)
    record_order = [r["record_id"] for r in order_records]
    if other_order is not None and record_order == other_order and len(record_order) > 1:
        record_order = record_order[1:] + record_order[:1]
        rng.shuffle(record_order)
        if record_order == other_order:
            record_order = list(reversed(record_order))
        by_id = {r["record_id"]: r for r in manifest_records}
        order_records = [by_id[rid] for rid in record_order]
    return order_records


def build_packets(
    manifest_path: Path,
    articles_path: Path,
    *,
    out_dir: Path,
    seed: int = 20261230,
) -> dict[str, Any]:
    manifest_records = _read_jsonl(manifest_path)
    articles = _load_articles(articles_path)
    if {r["record_id"] for r in manifest_records} != set(articles):
        raise AnnotationPacketError("manifest 与 articles.record_id 集合不一致")
    for rec in manifest_records:
        if rec.get("annotation", {}).get("status") != "pending" or rec.get("gold") is not None:
            raise AnnotationPacketError("build 仅接受全 pending、无 gold 的 manifest")
    out_dir = out_dir.resolve()
    build_eval_manifest._ensure_private_output_path(out_dir, purpose="盲标包目录")
    out_dir.mkdir(parents=True, exist_ok=True)
    schema_doc = build_label_schema()
    orders: dict[str, list[str]] = {}
    for annotator_id in ANNOTATOR_IDS:
        other_order = orders.get(ANNOTATOR_IDS[0]) if annotator_id == ANNOTATOR_IDS[1] else None
        ordered = _shuffled_records(manifest_records, seed=seed, annotator_id=annotator_id, other_order=other_order)
        orders[annotator_id] = [r["record_id"] for r in ordered]
        rows: list[dict[str, Any]] = []
        for idx, rec in enumerate(ordered, 1):
            art = articles[rec["record_id"]]
            rows.append({
                "packet_version": PACKET_VERSION,
                "annotator_id": annotator_id,
                "presentation_index": idx,
                "record_id": rec["record_id"],
                "article_hash": rec["article_hash"],
                "input": _packet_input(art),
                "annotation": _packet_annotation(annotator_id),
            })
        adir = out_dir / annotator_id
        adir.mkdir(parents=True, exist_ok=True)
        _write_jsonl(adir / "packet.jsonl", rows)
        (adir / "label-schema.json").write_text(json.dumps(schema_doc, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        (adir / "label-empty.template.json").write_text(json.dumps(_empty_label_template(), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        (adir / "README.md").write_text(_annotator_readme(annotator_id), encoding="utf-8")
    arb_rows = _build_arbiter_rows(manifest_records, articles, annotator_records={}, order_ids=orders[ANNOTATOR_IDS[0]])
    arb_path = out_dir / "arbiter" / "arbitration-template.jsonl"
    _write_jsonl(arb_path, arb_rows)
    (out_dir / "arbiter" / "README.md").write_text(_arbiter_readme(), encoding="utf-8")
    stats = {
        "packet_count": len(manifest_records),
        "annotators": list(ANNOTATOR_IDS),
        "orders_digest": {aid: _sha256_text(",".join(ids)) for aid, ids in orders.items()},
        "orders_differ": orders[ANNOTATOR_IDS[0]] != orders[ANNOTATOR_IDS[1]],
        "arbiter_rows": len(arb_rows),
        "annotations_filled": 0,
        "out_dir": str(out_dir),
    }
    if not stats["orders_differ"]:
        raise AnnotationPacketError("两套盲标包顺序未打乱为不同顺序")
    return stats


def _annotator_readme(annotator_id: str) -> str:
    return "\n".join([
        f"# {annotator_id} 盲标包",
        "",
        f"- packet.jsonl：{annotator_id} 的独立盲标输入；每行含 input（标题/正文纯文本/清洗 HTML/发布时间）与待填的 annotation 模板。",
        "- label-schema.json：gold-1 标签闭集、抽取字段定义、空值三态说明。",
        "- label-empty.template.json：labels 的空模板（仅示意结构，填写前不是合法标签）。",
        "",
        "## 填写规则",
        "1. 只读本目录；不要打开另一位标注者的目录或任何模型分析结果。",
        "2. 在每行 annotation.annotated_at 填 ISO-8601 时间，在 annotation.labels 填完整标签（结构见 label-schema.json）。",
        "3. 保持 record_id/article_hash/input 不变；不要删除或重排记录。",
        "4. extractions 仅填你选择的 category 对应 schema 的字段；value=null 时必须给出 null_reason（absent / parse_failed / not_applicable），非空时 null_reason=null。",
        "5. 不要使用模型输出、对方标签或来源信息；不要声称任何非人工生成的内容为 human gold。",
        "",
        "## 提交",
        "- 直接把填好的 packet.jsonl 回传/放入本目录；运行 tools/build_annotation_packets.py validate --allow-filled 与 merge 做格式校验和一致性统计。",
        "- 标注者 ID 记录在每行 annotation.annotator_id，请勿改动。",
        "",
    ])


def _arbiter_readme() -> str:
    return "\n".join([
        "# 仲裁包（待双方标注完成后填写）",
        "",
        "- arbitration-template.jsonl 由 build（初始，双方为 null）或 arbiter 子命令（填入双方标签与差异字段）生成。",
        "- 仲裁者逐行阅读 input 与 annotator_a / annotator_b 标签，在 arbitration 中填写 arbitrator_id、resolved_at、最终 labels、disagreements 与可选 summary。",
        "- 仲裁前请先运行 agreement 查看逐字段一致率/Cohen kappa；差异字段见行内 disagreements。",
        "- 完成后运行 apply-arbitration --freeze-test 生成 gold；只有 gold_frozen=true 的 test 才可用于最终评分。",
        "- 非人工仲裁不得写入为 human gold；若使用任何模型辅助，必须如实记录身份与来源，且不得冒充人工。",
        "",
    ])


def _build_arbiter_rows(
    manifest_records: list[dict[str, Any]],
    articles: dict[str, dict[str, Any]],
    *,
    annotator_records: dict[str, tuple[dict[str, Any] | None, dict[str, Any] | None]],
    order_ids: list[str],
) -> list[dict[str, Any]]:
    by_id = {r["record_id"]: r for r in manifest_records}
    ordered_ids = [rid for rid in order_ids if rid in by_id] + sorted(set(by_id) - set(order_ids))
    rows: list[dict[str, Any]] = []
    for rid in ordered_ids:
        rec = by_id[rid]
        art = articles[rid]
        a_rec, b_rec = annotator_records.get(rid, (None, None))
        a_labels = a_rec.get("labels") if isinstance(a_rec, dict) else None
        b_labels = b_rec.get("labels") if isinstance(b_rec, dict) else None
        disagreements = compute_disagreements(a_labels, b_labels) if a_labels is not None and b_labels is not None else []
        rows.append({
            "packet_version": ARBITER_PACKET_VERSION,
            "record_id": rid,
            "article_hash": rec["article_hash"],
            "source_id": rec["source_id"],
            "split": rec["split"],
            "time_band": _time_band(art.get("published_at")),
            "input": _packet_input(art),
            "annotator_a": a_rec,
            "annotator_b": b_rec,
            "disagreements": disagreements,
            "arbitration": {"arbitrator_id": None, "resolved_at": None, "labels": None, "disagreements": [], "summary": ""},
        })
    return rows


def _norm_ws(text: Any) -> str:
    return re.sub(r"\s+", " ", str(text or "")).strip()


def _canon_value(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _extract_labels_for_diff(label: Any) -> tuple[Any, Any, Any]:
    if not isinstance(label, dict):
        return None, None, None
    return _canon_value(label.get("value")), label.get("raw_text"), _canon_value(label.get("spans"))


def compute_disagreements(labels_a: dict[str, Any] | None, labels_b: dict[str, Any] | None, *, tolerance: int = 10) -> list[str]:
    if not isinstance(labels_a, dict) or not isinstance(labels_b, dict):
        return []
    out: list[str] = []
    for field in ("category", "industry", "value_band"):
        if labels_a.get(field) != labels_b.get(field):
            out.append(field)
    ra, rb = labels_a.get("relevance"), labels_b.get("relevance")
    if not (isinstance(ra, (int, float)) and not isinstance(ra, bool) and isinstance(rb, (int, float)) and not isinstance(rb, bool) and abs(float(ra) - float(rb)) <= tolerance):
        out.append("relevance")
    if set(labels_a.get("tags") or []) != set(labels_b.get("tags") or []):
        out.append("tags")
    if _norm_ws(labels_a.get("clean_body")) != _norm_ws(labels_b.get("clean_body")):
        out.append("clean_body")
    ea_raw = labels_a.get("extractions")
    eb_raw = labels_b.get("extractions")
    ea: dict[str, Any] = ea_raw if isinstance(ea_raw, dict) else {}
    eb: dict[str, Any] = eb_raw if isinstance(eb_raw, dict) else {}
    for key in sorted(set(ea) | set(eb)):
        if _extract_labels_for_diff(ea.get(key)) != _extract_labels_for_diff(eb.get(key)):
            out.append(f"extractions.{key}")
    return out


def _packet_annotations(path: Path, annotator_id: str) -> dict[str, dict[str, Any] | None]:
    rows = _read_jsonl(path)
    result: dict[str, dict[str, Any] | None] = {}
    for row in rows:
        if row.get("packet_version") != PACKET_VERSION or row.get("annotator_id") != annotator_id:
            raise AnnotationPacketError(f"packet 元数据不匹配: {path}")
        ann = row.get("annotation")
        if not isinstance(ann, dict):
            raise AnnotationPacketError(f"packet 行缺少 annotation 模板: {row.get('record_id')}")
        if ann.get("annotator_id") != annotator_id:
            raise AnnotationPacketError(f"annotation.annotator_id 不匹配: {row.get('record_id')}")
        labels = ann.get("labels")
        annotated_at = ann.get("annotated_at")
        if labels is None:
            if annotated_at not in (None, ""):
                raise AnnotationPacketError(f"标注时间为空但 labels=null: {row.get('record_id')}")
            result[row["record_id"]] = None
        else:
            if not isinstance(annotated_at, str) or not annotated_at.strip():
                raise AnnotationPacketError(f"有 labels 但缺少 annotated_at: {row.get('record_id')}")
            result[row["record_id"]] = {"annotator_id": annotator_id, "annotated_at": annotated_at, "labels": labels}
    return result


def merge_packets(
    manifest_path: Path,
    annotator_a_path: Path,
    annotator_b_path: Path,
    *,
    out_path: Path,
) -> dict[str, Any]:
    records = _read_jsonl(manifest_path)
    a_by_id = _packet_annotations(annotator_a_path, ANNOTATOR_IDS[0])
    b_by_id = _packet_annotations(annotator_b_path, ANNOTATOR_IDS[1])
    expected = {r["record_id"] for r in records}
    if set(a_by_id) != expected or set(b_by_id) != expected:
        raise AnnotationPacketError("标注包 record_id 集合与 manifest 不一致")
    merged: list[dict[str, Any]] = []
    counts: collections.Counter[str] = collections.Counter()
    for rec in records:
        rid = rec["record_id"]
        a_rec = a_by_id[rid]
        b_rec = b_by_id[rid]
        new = copy.deepcopy(rec)
        if a_rec is not None and b_rec is not None:
            new["annotation"] = {"status": "annotator_b_done", "annotator_a": copy.deepcopy(a_rec), "annotator_b": copy.deepcopy(b_rec), "arbitration": None}
            counts["both_done"] += 1
        elif a_rec is not None and b_rec is None:
            new["annotation"] = {"status": "annotator_a_done", "annotator_a": copy.deepcopy(a_rec), "annotator_b": None, "arbitration": None}
            counts["a_only"] += 1
        elif a_rec is None and b_rec is not None:
            raise AnnotationPacketError(f"仅 annotator-b 完成而 annotator-a 未完成，gold-1 无法表示该状态: {rid}")
        else:
            new["annotation"] = {"status": "pending", "annotator_a": None, "annotator_b": None, "arbitration": None}
            counts["pending"] += 1
        new["gold"] = None
        new["gold_frozen"] = False
        eval_schema.validate_record(new)
        merged.append(new)
    _write_jsonl(out_path, merged)
    return {"total": len(merged), "counts": dict(counts), "out": str(out_path)}


def compute_agreement_file(gold_path: Path, *, out_json: Path | None, out_md: Path | None, tolerance: int = 10, computed_at: str | None = None) -> dict[str, Any]:
    records = _read_jsonl(gold_path)
    stats = eval_agreement.compute_agreement(records, computed_at=computed_at, tolerance=tolerance)
    if out_json is not None:
        out_json.parent.mkdir(parents=True, exist_ok=True)
        out_json.write_text(json.dumps(stats, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    if out_md is not None:
        out_md.parent.mkdir(parents=True, exist_ok=True)
        out_md.write_text(eval_agreement.render_markdown(stats), encoding="utf-8")
    return stats


def build_arbiter_pack(
    manifest_path: Path,
    articles_path: Path,
    annotator_a_path: Path,
    annotator_b_path: Path,
    *,
    out_path: Path,
) -> dict[str, Any]:
    records = _read_jsonl(manifest_path)
    articles = _load_articles(articles_path)
    a_by_id = _packet_annotations(annotator_a_path, ANNOTATOR_IDS[0])
    b_by_id = _packet_annotations(annotator_b_path, ANNOTATOR_IDS[1])
    expected = {r["record_id"] for r in records}
    if set(a_by_id) != expected or set(b_by_id) != expected:
        raise AnnotationPacketError("标注包 record_id 集合与 manifest 不一致")
    pair = {rid: (a_by_id.get(rid), b_by_id.get(rid)) for rid in expected}
    order_ids = [r["record_id"] for r in records]
    rows = _build_arbiter_rows(records, articles, annotator_records=pair, order_ids=order_ids)
    _write_jsonl(out_path, rows)
    return {
        "rows": len(rows),
        "with_both_annotations": sum(1 for a, b in pair.values() if a is not None and b is not None),
        "with_disagreements": sum(1 for row in rows if row["disagreements"]),
        "out": str(out_path),
    }


def _validate_labels_semantics(labels: Any, label: str) -> None:
    errors: list[str] = []
    eval_schema._check_labels_semantics(labels, label, errors)
    if errors:
        raise AnnotationPacketError("；".join(errors[:8]))


def validate_packets(
    manifest_path: Path,
    local_dir: Path,
    *,
    allow_filled: bool = False,
) -> dict[str, Any]:
    records = _read_jsonl(manifest_path)
    expected = {r["record_id"] for r in records}
    by_rid = {r["record_id"]: r for r in records}
    articles = _load_articles(local_dir / "articles.private.jsonl")
    if set(articles) != expected:
        raise AnnotationPacketError("articles 与 manifest record_id 集合不一致")
    orders: dict[str, list[str]] = {}
    filled_counts: dict[str, int] = {}
    for annotator_id in ANNOTATOR_IDS:
        path = local_dir / annotator_id / "packet.jsonl"
        rows = _read_jsonl(path)
        if len(rows) != len(records):
            raise AnnotationPacketError(f"{annotator_id} packet 行数 {len(rows)} != {len(records)}")
        seen: set[str] = set()
        order: list[str] = []
        filled = 0
        for row in rows:
            if set(row) != PACKET_TOP_KEYS:
                raise AnnotationPacketError(f"{annotator_id} packet 顶层字段不符: {sorted(set(row) ^ PACKET_TOP_KEYS)}")
            if row.get("packet_version") != PACKET_VERSION or row.get("annotator_id") != annotator_id:
                raise AnnotationPacketError(f"{annotator_id} packet 版本/标注者不符")
            rid = row.get("record_id")
            if not isinstance(rid, str) or rid not in expected or rid in seen:
                raise AnnotationPacketError(f"{annotator_id} packet record_id 非法或重复: {rid}")
            seen.add(rid)
            rec = by_rid[rid]
            if row.get("article_hash") != rec["article_hash"]:
                raise AnnotationPacketError(f"{annotator_id} packet article_hash 与 manifest 不一致: {rid}")
            inp = row.get("input")
            if not isinstance(inp, dict) or set(inp) != set(INPUT_KEYS):
                raise AnnotationPacketError(f"{annotator_id} packet input 字段必须且只能是 {INPUT_KEYS}")
            art = articles[rid]
            for key in INPUT_KEYS:
                if inp.get(key) != str(art.get(key) or ""):
                    raise AnnotationPacketError(f"{annotator_id} packet input.{key} 与本地文章不一致: {rid}")
            ann = row.get("annotation")
            if not isinstance(ann, dict) or set(ann) != {"annotator_id", "annotated_at", "labels"}:
                raise AnnotationPacketError(f"{annotator_id} packet annotation 模板字段不符: {rid}")
            if ann.get("annotator_id") != annotator_id:
                raise AnnotationPacketError(f"{annotator_id} packet annotation.annotator_id 不符: {rid}")
            labels = ann.get("labels")
            annotated_at = ann.get("annotated_at")
            if labels is None:
                if annotated_at not in (None, ""):
                    raise AnnotationPacketError(f"{annotator_id} packet labels=null 但 annotated_at 非空: {rid}")
            else:
                if not allow_filled:
                    raise AnnotationPacketError(f"{annotator_id} packet 仍含已填标签（若为验收请加 --allow-filled）: {rid}")
                if not isinstance(annotated_at, str) or not annotated_at.strip():
                    raise AnnotationPacketError(f"{annotator_id} packet 填了 labels 但缺 annotated_at: {rid}")
                if not isinstance(labels, dict):
                    raise AnnotationPacketError(f"{annotator_id} packet labels 必须是 object: {rid}")
                _validate_labels_semantics(labels, f"{annotator_id}.labels")
                filled += 1
            order.append(rid)
        orders[annotator_id] = order
        filled_counts[annotator_id] = filled
    if orders[ANNOTATOR_IDS[0]] == orders[ANNOTATOR_IDS[1]]:
        raise AnnotationPacketError("两套盲标包顺序相同（未独立打乱）")
    arb_path = local_dir / "arbiter" / "arbitration-template.jsonl"
    arb_rows = _read_jsonl(arb_path)
    if {r["record_id"] for r in arb_rows} != expected or len(arb_rows) != len(records):
        raise AnnotationPacketError("仲裁模板 record_id 集合/行数与 manifest 不一致")
    for row in arb_rows:
        if set(row) != ARBITER_TOP_KEYS or row.get("packet_version") != ARBITER_PACKET_VERSION:
            raise AnnotationPacketError(f"仲裁模板字段/版本不符: {row.get('record_id')}")
        if set(row.get("input") or {}) != set(INPUT_KEYS):
            raise AnnotationPacketError("仲裁模板 input 字段不符")
        if not allow_filled:
            if row.get("annotator_a") is not None or row.get("annotator_b") is not None:
                raise AnnotationPacketError("初始仲裁模板中双方标注必须为 null")
            arb = row.get("arbitration")
            if not isinstance(arb, dict) or arb.get("labels") is not None or arb.get("arbitrator_id") is not None:
                raise AnnotationPacketError("初始仲裁模板未填写仲裁结果")
    return {
        "packet_count": len(records),
        "filled_counts": filled_counts,
        "orders_differ": orders[ANNOTATOR_IDS[0]] != orders[ANNOTATOR_IDS[1]],
        "order_digest": {aid: _sha256_text(",".join(order)) for aid, order in orders.items()},
        "inputs_match_local": True,
        "model_outputs_present": False,
        "arbiter_rows": len(arb_rows),
        "allow_filled": allow_filled,
    }


def apply_arbitration(
    merged_path: Path,
    arbiter_path: Path,
    *,
    out_path: Path,
    freeze_test: bool = False,
) -> dict[str, Any]:
    records = _read_jsonl(merged_path)
    arb_rows = _read_jsonl(arbiter_path)
    arb_by_id = {r["record_id"]: r for r in arb_rows}
    if len(arb_by_id) != len(arb_rows):
        raise AnnotationPacketError("仲裁包存在重复 record_id")
    if {r["record_id"] for r in records} != set(arb_by_id):
        raise AnnotationPacketError("仲裁包与合并 gold 的 record_id 集合不一致")
    out: list[dict[str, Any]] = []
    frozen = 0
    for rec in records:
        row = arb_by_id[rec["record_id"]]
        if rec.get("annotation", {}).get("status") != "annotator_b_done":
            raise AnnotationPacketError(f"记录尚未完成双标注，不能仲裁: {rec['record_id']}")
        arbitration = row.get("arbitration")
        if not isinstance(arbitration, dict):
            raise AnnotationPacketError(f"仲裁行缺少 arbitration: {rec['record_id']}")
        if not arbitration.get("arbitrator_id") or not arbitration.get("resolved_at") or arbitration.get("labels") is None:
            raise AnnotationPacketError(f"仲裁结果未填完整: {rec['record_id']}")
        if not isinstance(arbitration.get("disagreements"), list):
            raise AnnotationPacketError(f"arbitration.disagreements 必须为数组: {rec['record_id']}")
        new = copy.deepcopy(rec)
        new["annotation"]["status"] = "arbitrated"
        new["annotation"]["arbitration"] = {
            "arbitrator_id": arbitration["arbitrator_id"],
            "resolved_at": arbitration["resolved_at"],
            "labels": copy.deepcopy(arbitration["labels"]),
            "disagreements": list(arbitration.get("disagreements") or []),
            **({"summary": arbitration["summary"]} if isinstance(arbitration.get("summary"), str) and arbitration.get("summary") else {}),
        }
        new["gold"] = copy.deepcopy(arbitration["labels"])
        new["gold_frozen"] = bool(freeze_test and new["split"] == "test")
        if new["gold_frozen"]:
            frozen += 1
        eval_schema.validate_record(new)
        out.append(new)
    _write_jsonl(out_path, out)
    return {"total": len(out), "arbitrated": len(out), "frozen_test": frozen, "out": str(out_path)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="WP1 盲标包 / 仲裁包工具")
    sub = parser.add_subparsers(dest="command", required=True)

    b = sub.add_parser("build", help="生成 annotator-a/annotator-b 盲标包、仲裁模板与字段 schema")
    b.add_argument("--manifest", required=True, help="私有 manifest JSONL（annotation.pending）")
    b.add_argument("--articles", required=True, help="受控本地 articles.private.jsonl")
    b.add_argument("--out-dir", required=True, help="受控本地 eval/gold 目录")
    b.add_argument("--seed", type=int, default=20261230)

    v = sub.add_parser("validate", help="校验两套盲标包/仲裁模板与 manifest/本地数据一致")
    v.add_argument("--manifest", required=True)
    v.add_argument("--local-dir", required=True)
    v.add_argument("--allow-filled", action="store_true", help="验收已填标签（仍不把非人工当 human gold）")

    m = sub.add_parser("merge", help="合并两份标注成 gold-1 JSONL（annotation.annotator_a/b）")
    m.add_argument("--manifest", required=True)
    m.add_argument("--annotator-a", required=True)
    m.add_argument("--annotator-b", required=True)
    m.add_argument("--out", required=True)

    g = sub.add_parser("agreement", help="调用 eval_agreement 计算逐字段一致率/Cohen kappa")
    g.add_argument("--gold", required=True)
    g.add_argument("--out-json", default="")
    g.add_argument("--out-md", default="")
    g.add_argument("--tolerance", type=int, default=10)
    g.add_argument("--computed-at", default="")

    a = sub.add_parser("arbiter", help="用双方已完成标注生成带差异字段的仲裁包")
    a.add_argument("--manifest", required=True)
    a.add_argument("--articles", required=True)
    a.add_argument("--annotator-a", required=True)
    a.add_argument("--annotator-b", required=True)
    a.add_argument("--out", required=True)

    f = sub.add_parser("apply-arbitration", help="应用完成的仲裁结果，写入 gold 并按需冻结 test")
    f.add_argument("--merged", required=True)
    f.add_argument("--arbiter", required=True)
    f.add_argument("--out", required=True)
    f.add_argument("--freeze-test", action="store_true", help="仅对 split=test 设置 gold_frozen=true")

    args = parser.parse_args(argv)
    try:
        if args.command == "build":
            res = build_packets(Path(args.manifest), Path(args.articles), out_dir=Path(args.out_dir), seed=args.seed)
            print(json.dumps({"ok": True, **res}, ensure_ascii=False, indent=2))
            return 0
        if args.command == "validate":
            res = validate_packets(Path(args.manifest), Path(args.local_dir).resolve(), allow_filled=args.allow_filled)
            print(json.dumps({"ok": True, **res}, ensure_ascii=False, indent=2))
            return 0
        if args.command == "merge":
            res = merge_packets(Path(args.manifest), Path(args.annotator_a), Path(args.annotator_b), out_path=Path(args.out))
            print(json.dumps({"ok": True, **res}, ensure_ascii=False, indent=2))
            return 0
        if args.command == "agreement":
            res = compute_agreement_file(
                Path(args.gold),
                out_json=Path(args.out_json) if args.out_json else None,
                out_md=Path(args.out_md) if args.out_md else None,
                tolerance=args.tolerance,
                computed_at=args.computed_at or None,
            )
            print(json.dumps({"ok": True, "n_records": res.get("n_records"), "computed_at": res.get("computed_at"), "out_json": args.out_json or None, "out_md": args.out_md or None}, ensure_ascii=False, indent=2))
            return 0
        if args.command == "arbiter":
            res = build_arbiter_pack(Path(args.manifest), Path(args.articles), Path(args.annotator_a), Path(args.annotator_b), out_path=Path(args.out))
            print(json.dumps({"ok": True, **res}, ensure_ascii=False, indent=2))
            return 0
        if args.command == "apply-arbitration":
            res = apply_arbitration(Path(args.merged), Path(args.arbiter), out_path=Path(args.out), freeze_test=args.freeze_test)
            print(json.dumps({"ok": True, **res}, ensure_ascii=False, indent=2))
            return 0
        raise AnnotationPacketError("未知命令")
    except (AnnotationPacketError, eval_agreement.AgreementError, eval_schema.SchemaValidationError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
