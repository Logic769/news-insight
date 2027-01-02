"""双标注一致性统计（一致率 + Cohen kappa，按字段/类别可选）。

读取 gold-1 记录中同时含 annotator_a/annotator_b 的记录，输出与
fixtures/eval/schema.json 的 $defs.agreement_stats 兼容的 JSON，并可渲染 Markdown。
不输出正文文本。
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import sys
from collections import Counter
from pathlib import Path
from typing import Any

_TOOLS_DIR = Path(__file__).resolve().parent
if str(_TOOLS_DIR) not in sys.path:
    sys.path.insert(0, str(_TOOLS_DIR))

import eval_schema  # noqa: E402

TOOL_VERSION = "agreement-1"
CLASSIFICATION_FIELDS = ("category", "industry", "value_band")


class AgreementError(ValueError):
    """缺少双标注记录或输入不合法。"""


def _canonical(value: Any) -> str:
    if value is None:
        return "<null>"
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False, sort_keys=True, default=str)


def _present(value: Any) -> bool:
    if value is None:
        return False
    if isinstance(value, str):
        return value.strip() != ""
    if isinstance(value, list):
        return len(value) > 0
    return True


def _norm_ws(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()


def cohen_kappa(pairs: list[tuple[Any, Any]]) -> dict[str, Any]:
    """计算 observed agreement 与 Cohen kappa；n=0 时返回 None 值。"""
    n = len(pairs)
    if n == 0:
        return {"n": 0, "agreements": 0, "observed_agreement": None, "expected_agreement": None, "kappa": None}
    a_vals = [_canonical(a) for a, _ in pairs]
    b_vals = [_canonical(b) for _, b in pairs]
    agreements = sum(1 for a, b in zip(a_vals, b_vals, strict=False) if a == b)
    p_o = agreements / n
    count_a = Counter(a_vals)
    count_b = Counter(b_vals)
    categories = set(count_a) | set(count_b)
    p_e = sum((count_a[c] / n) * (count_b[c] / n) for c in categories)
    if abs(1.0 - p_e) < 1e-12:
        kappa = 1.0 if p_o >= 1.0 else 0.0
    else:
        kappa = (p_o - p_e) / (1.0 - p_e)
    return {"n": n, "agreements": agreements, "observed_agreement": round(p_o, 6), "expected_agreement": round(p_e, 6), "kappa": round(kappa, 6)}


def _binary_kappa(a_flags: list[bool], b_flags: list[bool]) -> dict[str, Any]:
    return cohen_kappa(list(zip(a_flags, b_flags, strict=False)))


def compute_agreement(records: list[dict[str, Any]], *, computed_at: str | None = None, tolerance: int = 10) -> dict[str, Any]:
    schema = eval_schema.load_schema()
    eligible: list[tuple[dict[str, Any], dict[str, Any]]] = []
    annotator_a_ids: set[str] = set()
    annotator_b_ids: set[str] = set()
    for i, rec in enumerate(records):
        try:
            eval_schema.validate_record(rec, kind=f"record[{i}]", schema=schema)
        except eval_schema.SchemaValidationError as exc:
            raise AgreementError(f"记录不符合 gold-1 schema: {exc}") from exc
        annotation_raw = rec.get("annotation")
        annotation: dict[str, Any] = annotation_raw if isinstance(annotation_raw, dict) else {}
        a_rec = annotation.get("annotator_a")
        b_rec = annotation.get("annotator_b")
        if not isinstance(a_rec, dict) or not isinstance(b_rec, dict):
            continue
        a_labels = a_rec.get("labels")
        b_labels = b_rec.get("labels")
        if not isinstance(a_labels, dict) or not isinstance(b_labels, dict):
            continue
        annotator_a_ids.add(str(a_rec.get("annotator_id", "")))
        annotator_b_ids.add(str(b_rec.get("annotator_id", "")))
        eligible.append((a_labels, b_labels))
    if not eligible:
        raise AgreementError("没有同时包含 annotator_a 与 annotator_b 标注的记录")

    fields: dict[str, Any] = {}
    for field in CLASSIFICATION_FIELDS:
        pairs = [(a.get(field), b.get(field)) for a, b in eligible]
        entry = cohen_kappa(pairs)
        entry["type"] = "categorical"
        fields[field] = entry

    relevance_pairs = [(a.get("relevance"), b.get("relevance")) for a, b in eligible]
    rel = cohen_kappa(relevance_pairs)
    rel["type"] = "numeric"
    numeric_diffs: list[float] = []
    within = 0
    for a, b in eligible:
        av, bv = a.get("relevance"), b.get("relevance")
        if isinstance(av, (int, float)) and not isinstance(av, bool) and isinstance(bv, (int, float)) and not isinstance(bv, bool):
            diff = abs(float(av) - float(bv))
            numeric_diffs.append(diff)
            if diff <= float(tolerance):
                within += 1
    rel["mean_abs_diff"] = round(sum(numeric_diffs) / len(numeric_diffs), 6) if numeric_diffs else None
    rel["within_tolerance_agreement"] = round(within / len(eligible), 6)
    rel["tolerance"] = tolerance
    fields["relevance"] = rel

    tag_a_sets = [set(x for x in (a.get("tags") or []) if isinstance(x, str)) for a, _ in eligible]
    tag_b_sets = [set(x for x in (b.get("tags") or []) if isinstance(x, str)) for _, b in eligible]
    tag_exact = sum(1 for sa, sb in zip(tag_a_sets, tag_b_sets, strict=False) if sa == sb)
    jaccard_sum = 0.0
    for sa, sb in zip(tag_a_sets, tag_b_sets, strict=False):
        union = sa | sb
        jaccard_sum += (len(sa & sb) / len(union)) if union else 1.0
    all_tags = sorted({tag for s in tag_a_sets + tag_b_sets for tag in s})
    per_tag: dict[str, Any] = {}
    for tag in all_tags:
        per_tag[tag] = _binary_kappa([tag in s for s in tag_a_sets], [tag in s for s in tag_b_sets])
    fields["tags"] = {"type": "multilabel", "n": len(eligible), "exact_agreement": round(tag_exact / len(eligible), 6), "mean_jaccard": round(jaccard_sum / len(eligible), 6), "tags": per_tag}

    body_a = [str(a.get("clean_body", "")) for a, _ in eligible]
    body_b = [str(b.get("clean_body", "")) for _, b in eligible]
    norm_exact = sum(1 for x, y in zip(body_a, body_b, strict=False) if _norm_ws(x) == _norm_ws(y))
    jaccard_chars = 0.0
    for x, y in zip(body_a, body_b, strict=False):
        sx, sy = set(_norm_ws(x)), set(_norm_ws(y))
        union = sx | sy
        jaccard_chars += (len(sx & sy) / len(union)) if union else 1.0
    fields["clean_body"] = {"type": "text", "n": len(eligible), "normalized_exact_agreement": round(norm_exact / len(eligible), 6), "mean_char_jaccard": round(jaccard_chars / len(eligible), 6)}

    extraction_keys = sorted({key for a, b in eligible for key in list((a.get("extractions") or {}).keys()) + list((b.get("extractions") or {}).keys())})
    extraction_stats: dict[str, Any] = {}
    for key in extraction_keys:
        a_vals: list[Any] = []
        b_vals: list[Any] = []
        a_present: list[bool] = []
        b_present: list[bool] = []
        for a, b in eligible:
            a_label = (a.get("extractions") or {}).get(key)
            b_label = (b.get("extractions") or {}).get(key)
            av = a_label.get("value") if isinstance(a_label, dict) else None
            bv = b_label.get("value") if isinstance(b_label, dict) else None
            a_vals.append(av)
            b_vals.append(bv)
            a_present.append(_present(av))
            b_present.append(_present(bv))
        presence = _binary_kappa(a_present, b_present)
        value_agree = cohen_kappa(list(zip(a_vals, b_vals, strict=False)))
        extraction_stats[key] = {"presence_agreement": presence["observed_agreement"], "presence_kappa": presence["kappa"], "value_agreement": value_agree["observed_agreement"], "value_kappa": value_agree["kappa"], "n": len(eligible)}
    fields["extractions"] = extraction_stats

    computed = computed_at or dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    return {"computed_at": computed, "n_records": len(eligible), "annotator_a_id": ",".join(sorted(annotator_a_ids)) or None, "annotator_b_id": ",".join(sorted(annotator_b_ids)) or None, "tool_version": TOOL_VERSION, "fields": fields}


def render_markdown(stats: dict[str, Any]) -> str:
    fields = stats.get("fields", {})
    lines = ["# 双标注一致性统计", "", f"- 记录数: {stats.get('n_records')}；标注者 A/B: {stats.get('annotator_a_id')} / {stats.get('annotator_b_id')}；工具: {stats.get('tool_version')}", f"- 计算时间: {stats.get('computed_at')}", "", "## 分类 / 数值字段", "", "| 字段 | n | 一致数 | 一致率 | 期望一致率 | Cohen kappa |", "| --- | --- | --- | --- | --- | --- |"]
    for name in ("category", "industry", "value_band", "relevance"):
        entry = fields.get(name)
        if isinstance(entry, dict):
            lines.append(f"| {name} | {entry.get('n')} | {entry.get('agreements')} | {entry.get('observed_agreement')} | {entry.get('expected_agreement')} | {entry.get('kappa')} |")
    rel = fields.get("relevance", {})
    if isinstance(rel, dict):
        lines.extend(["", f"- relevance 平均绝对差={rel.get('mean_abs_diff')}；容差 ±{rel.get('tolerance')} 内一致率={rel.get('within_tolerance_agreement')}"])
    tags = fields.get("tags", {})
    if isinstance(tags, dict):
        lines.extend(["", "## 标签 tags", "", f"- 集合完全一致率={tags.get('exact_agreement')}；平均 Jaccard={tags.get('mean_jaccard')}", ""])
        per_tag = tags.get("tags", {})
        if per_tag:
            lines.extend(["| 标签 | 一致数 | 一致率 | kappa |", "| --- | --- | --- | --- |"])
            for tag, entry in per_tag.items():
                lines.append(f"| {tag} | {entry.get('agreements')} | {entry.get('observed_agreement')} | {entry.get('kappa')} |")
    body = fields.get("clean_body", {})
    if isinstance(body, dict):
        lines.extend(["", "## 清洗正文 clean_body", "", f"- 空白归一后完全一致率={body.get('normalized_exact_agreement')}；平均字符 Jaccard={body.get('mean_char_jaccard')}", ""])
    extraction = fields.get("extractions", {})
    if extraction:
        lines.extend(["## 抽取字段", "", "| 字段 | presence 一致率 | presence kappa | value 一致率 | value kappa |", "| --- | --- | --- | --- | --- |"])
        for key, entry in extraction.items():
            lines.append(f"| {key} | {entry.get('presence_agreement')} | {entry.get('presence_kappa')} | {entry.get('value_agreement')} | {entry.get('value_kappa')} |")
    lines.append("")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="双标注一致性统计（agreement / Cohen kappa）")
    parser.add_argument("--gold", required=True, help="含双标注的 gold-1 JSONL（可含 pending/未仲裁记录）")
    parser.add_argument("--out-json", default="", help="输出 JSON 路径（与 agreement_stats schema 兼容）")
    parser.add_argument("--out-md", default="", help="输出 Markdown 路径")
    parser.add_argument("--tolerance", type=int, default=10, help="relevance 一致容差（默认 ±10）")
    parser.add_argument("--computed-at", default="", help="可选：固定计算时间（便于可复现测试）")
    args = parser.parse_args(argv)
    try:
        records = eval_schema.iter_jsonl(Path(args.gold))
        stats = compute_agreement(records, computed_at=args.computed_at or None, tolerance=args.tolerance)
    except (AgreementError, eval_schema.SchemaValidationError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    text_json = json.dumps(stats, ensure_ascii=False, indent=2)
    if args.out_json:
        out = Path(args.out_json)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(text_json + "\n", encoding="utf-8")
    if args.out_md:
        out_md = Path(args.out_md)
        out_md.parent.mkdir(parents=True, exist_ok=True)
        out_md.write_text(render_markdown(stats), encoding="utf-8")
    if not args.out_json and not args.out_md:
        print(text_json)
    else:
        print(json.dumps({"n_records": stats["n_records"], "out_json": args.out_json or None, "out_md": args.out_md or None}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
