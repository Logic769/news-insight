"""WP5 离线抽取规则基准 / 评估脚本。

对给定 gold JSONL（fixtures/eval/schema.json gold-1）运行确定性规则抽取，按字段计算
P/R/F1、exact、空值率、覆盖率与 bootstrap 95% CI，并报告日期/金额单位归一正确率与
p50/p95 延迟；给定 --pred（LLM 预测 JSONL）时输出规则 vs LLM 对比。

未提供 --gold 时运行内置合成样例自测，结果明确标记 acceptance_eligible=false，
不能当作 500+ 篇真实金标准验收。

用法：
    python tools/eval_extraction_rules.py --gold .local/eval/gold.frozen.jsonl \
      --pred .local/eval/predictions.jsonl --split test --bootstrap 1000 \
      --out-json .local/eval/rules.json --out-md .local/eval/rules.md
    python tools/eval_extraction_rules.py --out-json .local/eval/synthetic.json  # 仅自测
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import sys
import time
from pathlib import Path
from typing import Any

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
for _p in (str(ROOT), str(Path(__file__).resolve().parent)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import eval_schema  # noqa: E402
import score_quality_eval as sqe  # noqa: E402

from app import extraction as app_extraction  # noqa: E402
from app.extractors.amounts import normalize_amount_value, parse_percent_value  # noqa: E402
from app.extractors.base import RULE_VERSION  # noqa: E402

DEFAULT_BOOTSTRAP = 1000
DEFAULT_SEED = 20261230
TOOL_VERSION = 1
# 规范验收门槛：>=500 篇、>=50 来源、每层/每来源 >=10。
ACCEPT_MIN_SAMPLES = 500
ACCEPT_MIN_SOURCES = 50
ACCEPT_MIN_PER_LAYER = 10
ACCEPT_MIN_PER_SOURCE = 10
MIN_LLM_PREDICTION_COVERAGE = 0.5
STRATUM_DIMENSIONS = ("category", "length_bucket", "html_noise", "content_quality")
DIMENSION_VALUES = {
    "category": (
        "project_application",
        "industry_policy",
        "talent_application",
        "enterprise_certification",
        "funding_subsidy",
        "other",
    ),
    "length_bucket": ("short", "medium", "long"),
    "html_noise": ("low", "medium", "high"),
    "content_quality": ("clean", "noisy", "partial"),
}


class EvalError(ValueError):
    """输入或参数不合法。"""


# 内置合成样例：覆盖金额中文单位/区间/上限/比例、日期区间右端/工作日/长期有效、
# 联系人/电话/邮箱上下文区分、文号、生效日期与有效期。非验收集。
SYNTHETIC_CASES: list[dict[str, Any]] = [
    {
        "id": "syn-01",
        "schema_id": "project_application",
        "text": "申报截止时间为2026年3月1日至2026年4月20日，资助经费不超过500万元，联系人：王工 电话：0571-88886666。",
        "base": "2026-03-01",
        "gold": {
            "deadline": "2026-04-20",
            "funding_amount": "500万元",
            "contact": "王工 电话：0571-88886666",
        },
        "expected_normalized": {
            "deadline": "2026-04-20",
            "funding_amount": {"currency": "CNY", "unit": "yuan", "kind": "single", "amount": 5000000.0, "limit": "upper"},
        },
    },
    {
        "id": "syn-02",
        "schema_id": "talent_application",
        "text": "自发布之日起10个工作日内提交申报材料。",
        "base": "2026-03-05",
        "gold": {"deadline": "2026-03-19"},
        "expected_normalized": {"deadline": "2026-03-19"},
    },
    {
        "id": "syn-03",
        "schema_id": "funding_subsidy",
        "text": "对首次认定企业给予10万元至50万元奖励，按实际投入的30%给予补助，电子邮箱：contact@example.com。",
        "base": "2026-03-05",
        "gold": {
            "funding_amount": "10万元至50万元",
            "funding_standard": "按实际投入的30%给予补助",
            "contact": "contact@example.com",
        },
        "expected_normalized": {
            "funding_amount": {"currency": "CNY", "unit": "yuan", "kind": "range", "min": 100000.0, "max": 500000.0},
            "funding_standard": {"kind": "ratio", "percent": 30.0},
        },
    },
    {
        "id": "syn-04",
        "schema_id": "industry_policy",
        "text": "文号：国办发〔2026〕1号。本政策自2026年1月1日起施行，有效期5年。",
        "base": "2025-12-20",
        "gold": {
            "document_number": "国办发〔2026〕1号",
            "effective_date": "2026-01-01",
            "validity_period": "自2026年1月1日起施行，有效期5年",
        },
        "expected_normalized": {
            "document_number": "国办发〔2026〕1号",
            "effective_date": "2026-01-01",
            "validity_period": {"kind": "fixed", "months": 60},
        },
    },
    {
        "id": "syn-05",
        "schema_id": "enterprise_certification",
        "text": "本资质长期有效，申报截止日期另行通知。",
        "base": "2026-03-05",
        "gold": {"validity_period": "长期有效"},
        "expected_normalized": {"validity_period": {"kind": "long_term"}},
    },
    {
        "id": "syn-06",
        "schema_id": "project_application",
        "text": "项目总投资5000万元，监督电话：0571-12345，举报邮箱：jubao@example.com。",
        "base": "2026-03-05",
        "gold": {},
        "expected_normalized": {},
    },
]


def _iso_date(raw: str | None) -> dt.date | None:
    if not raw:
        return None
    try:
        return dt.date.fromisoformat(str(raw)[:10])
    except ValueError:
        return None


def _result_to_extractions(result: Any, schema_id: str, text: str) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for field_value in result.fields:
        spans: list[dict[str, int]] = []
        span = getattr(field_value, "evidence_span", None)
        if isinstance(span, (tuple, list)) and len(span) == 2:
            start, end = int(span[0]), int(span[1])
            if 0 <= start < end <= len(text):
                spans.append({"start": start, "end": end})
        out[f"{schema_id}.{field_value.name}"] = {
            "value": field_value.value,
            "raw_text": field_value.raw_text,
            "spans": spans,
            "null_reason": None,
            "engine": getattr(field_value, "engine", ""),
            "version": getattr(field_value, "version", ""),
            "confidence": field_value.confidence,
            "warnings": list(getattr(field_value, "warnings", ()) or ()),
            "normalized_value": getattr(field_value, "normalized_value", None),
        }
    return out


def _clean_to_body_positions(clean_text: str, body: str) -> list[int] | None:
    """把 clean_body 字符下标映射到 input.body 码点下标（忽略空白差异的子序列对齐）。

    标注规范规定 gold spans 基准为 input.body；规则在 clean_body 上抽取，因此
    输出预测前必须按同一坐标基准重映射。若 clean_body 非 body（去空白后）的
    子序列则返回 None，由调用方 fail-closed 丢弃 span，绝不跨坐标比较。
    """
    if clean_text == body:
        return list(range(len(clean_text)))
    body_positions = [i for i, ch in enumerate(body) if not ch.isspace()]
    mapping: list[int] = []
    ptr = 0
    for ch in clean_text:
        if ch.isspace():
            mapping.append(body_positions[ptr] if ptr < len(body_positions) else len(body))
            continue
        while ptr < len(body_positions) and body[body_positions[ptr]] != ch:
            ptr += 1
        if ptr >= len(body_positions):
            return None
        mapping.append(body_positions[ptr])
        ptr += 1
    return mapping


def _map_span_to_body(
    clean_text: str, body: str, start: int, end: int, mapping: list[int] | None
) -> tuple[int, int] | None:
    if clean_text == body:
        return (start, end) if 0 <= start < end <= len(body) else None
    if mapping is None or not (0 <= start < end <= len(clean_text)):
        return None
    positions = [mapping[i] for i in range(start, end) if not clean_text[i].isspace()]
    if not positions:
        return None
    b_start, b_end = min(positions), max(positions) + 1
    if 0 <= b_start < b_end <= len(body):
        return (b_start, b_end)
    return None


def _remap_extractions_spans(
    extractions: dict[str, Any], clean_text: str, body: str
) -> tuple[dict[str, Any], int]:
    """把规则预测 spans 从 clean_body 坐标映射到 input.body 坐标；失败项丢弃并计数。"""
    mapping = None if body == clean_text else _clean_to_body_positions(clean_text, body)
    out: dict[str, Any] = {}
    dropped = 0
    for key, label in extractions.items():
        if not isinstance(label, dict):
            out[key] = label
            continue
        raw_spans = label.get("spans")
        new_spans: list[dict[str, int]] = []
        if isinstance(raw_spans, list):
            for span in raw_spans:
                if not isinstance(span, dict):
                    dropped += 1
                    continue
                start, end = span.get("start"), span.get("end")
                if (
                    isinstance(start, bool)
                    or isinstance(end, bool)
                    or not isinstance(start, int)
                    or not isinstance(end, int)
                ):
                    dropped += 1
                    continue
                mapped = _map_span_to_body(clean_text, body, start, end, mapping)
                if mapped is None:
                    dropped += 1
                    continue
                item = {"start": mapped[0], "end": mapped[1]}
                if item not in new_spans:
                    new_spans.append(item)
        copied = dict(label)
        copied["spans"] = new_spans
        out[key] = copied
    return out, dropped


def _latency_summary(latencies_ms: list[float], *, errors: int = 0) -> dict[str, Any]:
    count = len(latencies_ms)
    error_rate = round(errors / count, 6) if count else None
    if not latencies_ms:
        return {
            "count": 0,
            "mean_ms": None,
            "p50_ms": None,
            "p95_ms": None,
            "p99_ms": None,
            "max_ms": None,
            "error_count": errors,
            "error_rate": error_rate,
        }
    arr = np.asarray(latencies_ms, dtype=float)
    return {
        "count": count,
        "mean_ms": round(float(arr.mean()), 4),
        "p50_ms": round(float(np.percentile(arr, 50)), 4),
        "p95_ms": round(float(np.percentile(arr, 95)), 4),
        "p99_ms": round(float(np.percentile(arr, 99)), 4),
        "max_ms": round(float(arr.max()), 4),
        "error_count": errors,
        "error_rate": error_rate,
    }


def _gold_value(label: Any) -> Any:
    return label.get("value") if isinstance(label, dict) else None


def _pred_present(label: Any) -> bool:
    return isinstance(label, dict) and not sqe._is_empty_value(label.get("value"))


def _semantic_date(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    text = value.strip()
    match = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})", text)
    if match is None:
        return None
    try:
        return dt.date(int(match.group(1)), int(match.group(2)), int(match.group(3))).isoformat()
    except ValueError:
        return None


def _semantic_gold_date(value: Any) -> str | None:
    parsed = _semantic_date(value)
    if parsed is not None:
        return parsed
    if isinstance(value, str):
        return app_extraction.normalize_deadline(value, None, allow_past=True)
    return None


def _semantic_amount(label: dict[str, Any]) -> dict[str, Any] | None:
    normalized = label.get("normalized_value")
    if isinstance(normalized, dict):
        return normalized
    return normalize_amount_value(str(label.get("value") or ""))


def _amount_kind(normalized: dict[str, Any]) -> str | None:
    kind = normalized.get("kind")
    if kind in ("single", "range"):
        return str(kind)
    if "min" in normalized and "max" in normalized:
        return "range"
    if "amount" in normalized:
        return "single"
    return None


def _amounts_equal(expected: dict[str, Any] | None, actual: dict[str, Any] | None) -> bool:
    if not isinstance(expected, dict) or not isinstance(actual, dict):
        return False
    if actual.get("currency") != "CNY" or actual.get("unit") != "yuan":
        return False
    kind = _amount_kind(expected)
    if kind != _amount_kind(actual):
        return False
    def _num_close(first: Any, second: Any, *, base: Any = None) -> bool:
        if not isinstance(first, (int, float)) or not isinstance(second, (int, float)):
            return False
        scale = max(1.0, abs(float(first)), abs(float(base or 0.0)))
        return abs(float(first) - float(second)) <= 1e-6 * scale
    if kind == "single":
        return _num_close(expected.get("amount"), actual.get("amount"))
    if kind == "range":
        return _num_close(expected.get("min"), actual.get("min")) and _num_close(
            expected.get("max"), actual.get("max")
        )
    return False


def _semantic_ratio(label: dict[str, Any]) -> float | None:
    normalized = label.get("normalized_value")
    if isinstance(normalized, dict):
        if normalized.get("kind") == "ratio" and isinstance(normalized.get("percent"), (int, float)):
            return float(normalized["percent"])
        return None
    return parse_percent_value(str(label.get("value") or ""))


def compute_normalization_accuracy(
    gold_records: list[dict[str, Any]],
    pred_records: list[dict[str, Any]],
    field_types: dict[str, str] | None = None,
) -> dict[str, Any]:
    """按 gold 非空字段比较语义归一值（数值+单位/日期/百分比），非原字符串。"""
    stats: dict[str, dict[str, int]] = {
        "date": {"evaluated": 0, "covered": 0, "format_valid": 0, "text_exact": 0, "normalized_correct": 0},
        "amount_unit": {"evaluated": 0, "covered": 0, "format_valid": 0, "text_exact": 0, "normalized_correct": 0},
        "ratio": {"evaluated": 0, "covered": 0, "format_valid": 0, "text_exact": 0, "normalized_correct": 0},
    }
    date_fields = {"deadline", "effective_date"}
    for rec, pred in zip(gold_records, pred_records, strict=False):
        gold_obj = rec.get("gold") if isinstance(rec.get("gold"), dict) else {}
        gold_labels = gold_obj.get("extractions") if gold_obj else rec.get("gold_labels", {})
        if not isinstance(gold_labels, dict):
            continue
        for key, gold_label in gold_labels.items():
            gold_value = _gold_value(gold_label)
            if sqe._is_empty_value(gold_value):
                continue
            field_name = str(key).split(".", 1)[-1]
            if field_name in date_fields or (field_types or {}).get(str(key)) == "date":
                bucket = "date"
            elif field_name in ("funding_amount",):
                bucket = "amount_unit"
            elif field_name in ("funding_standard",):
                bucket = "ratio"
            else:
                continue
            entry = stats[bucket]
            entry["evaluated"] += 1
            pred_label = pred.get(key) if isinstance(pred, dict) else None
            if not _pred_present(pred_label):
                continue
            pred_obj = pred_label if isinstance(pred_label, dict) else {}
            entry["covered"] += 1
            pred_value = pred_obj.get("value")
            if sqe._extract_value_eq(gold_value, pred_value):
                entry["text_exact"] += 1
            if bucket == "date":
                expected_value = _semantic_gold_date(gold_value)
                normalized = pred_obj.get("normalized_value")
                if isinstance(normalized, str) and normalized.strip():
                    actual_value = _semantic_date(normalized)
                else:
                    actual_value = _semantic_date(pred_value)
                format_valid = actual_value is not None
                semantic_match = expected_value is not None and actual_value == expected_value
            elif bucket == "amount_unit":
                expected_norm = normalize_amount_value(str(gold_value))
                actual_norm = _semantic_amount(pred_obj)
                format_valid = _amounts_equal(expected_norm, actual_norm) or (
                    isinstance(actual_norm, dict)
                    and actual_norm.get("currency") == "CNY"
                    and actual_norm.get("unit") == "yuan"
                    and _amount_kind(actual_norm) in ("single", "range")
                )
                semantic_match = _amounts_equal(expected_norm, actual_norm)
            else:
                expected_percent = parse_percent_value(str(gold_value))
                actual_percent = _semantic_ratio(pred_obj)
                format_valid = actual_percent is not None
                semantic_match = (
                    expected_percent is not None
                    and actual_percent is not None
                    and abs(expected_percent - actual_percent) <= 1e-6
                )
            if format_valid:
                entry["format_valid"] += 1
            if semantic_match:
                entry["normalized_correct"] += 1
    out: dict[str, Any] = {}
    for bucket, entry in stats.items():
        evaluated = entry["evaluated"]
        out[bucket] = {
            **entry,
            "exact": entry["normalized_correct"],
            "accuracy": round(entry["normalized_correct"] / evaluated, 6) if evaluated else None,
            "coverage": round(entry["covered"] / evaluated, 6) if evaluated else None,
            "exact_rate": round(entry["normalized_correct"] / evaluated, 6) if evaluated else None,
            "text_exact_rate": round(entry["text_exact"] / evaluated, 6) if evaluated else None,
        }
    out["denominator"] = "gold 非空字段数（未覆盖/未解析计错；correct 按归一语义比较，空格差异不算错）"
    return out


def check_acceptance_eligibility(
    records: list[dict[str, Any]],
    *,
    split: str,
    include_unfrozen: bool = False,
    min_samples: int = ACCEPT_MIN_SAMPLES,
    min_sources: int = ACCEPT_MIN_SOURCES,
    min_per_layer: int = ACCEPT_MIN_PER_LAYER,
    min_per_source: int = ACCEPT_MIN_PER_SOURCE,
) -> dict[str, Any]:
    """按规范门校验最终验收资格：冻结 test、>=500 篇、>=50 来源、每层/每来源>=10。"""
    from collections import Counter

    blockers: list[str] = []
    if split != "test":
        blockers.append(f"split={split} 不是 test")
    if include_unfrozen:
        blockers.append("包含 gold_frozen=false 试标记录")
    n_records = len(records)
    if n_records < min_samples:
        blockers.append(f"样本数 {n_records} < {min_samples}")
    source_counts: Counter[str] = Counter()
    layer_counts: dict[str, dict[str, int]] = {dim: {} for dim in STRATUM_DIMENSIONS}
    for record in records:
        stratum_obj = record.get("stratum")
        stratum: dict[str, Any] = stratum_obj if isinstance(stratum_obj, dict) else {}
        source_id = str(record.get("source_id") or stratum.get("source") or "")
        if source_id:
            source_counts[source_id] += 1
        for dim in STRATUM_DIMENSIONS:
            value = stratum.get(dim, record.get(dim))
            if value is not None:
                key = str(value)
                layer_counts[dim][key] = layer_counts[dim].get(key, 0) + 1
    distinct_sources = len(source_counts)
    if distinct_sources < min_sources:
        blockers.append(f"来源数 {distinct_sources} < {min_sources}")
    source_shortfalls = {
        source_id: count
        for source_id, count in sorted(source_counts.items())
        if count < min_per_source
    }
    if source_shortfalls:
        preview = ", ".join(f"{sid}={count}" for sid, count in list(source_shortfalls.items())[:8])
        blockers.append(f"来源样本不足(<{min_per_source}): {len(source_shortfalls)} 个（{preview}）")
    layer_shortfalls: dict[str, int] = {}
    for dim in STRATUM_DIMENSIONS:
        for value in DIMENSION_VALUES[dim]:
            count = layer_counts[dim].get(value, 0)
            if count < min_per_layer:
                layer_shortfalls[f"{dim}={value}"] = count
    if layer_shortfalls:
        preview = ", ".join(f"{key}={value}" for key, value in list(layer_shortfalls.items())[:12])
        blockers.append(f"分层样本不足(<{min_per_layer}): {len(layer_shortfalls)} 层（{preview}）")
    return {
        "eligible": not blockers,
        "blockers": blockers,
        "n_records": n_records,
        "required_min_samples": min_samples,
        "distinct_sources": distinct_sources,
        "required_min_sources": min_sources,
        "required_min_per_layer": min_per_layer,
        "required_min_per_source": min_per_source,
        "layer_counts": layer_counts,
        "layer_shortfalls": layer_shortfalls,
        "source_shortfalls": source_shortfalls,
    }


def _expected_normalized_check(
    expected: dict[str, Any],
    predictions: dict[str, Any],
    record_id: str,
) -> dict[str, int]:
    counts = {"date_total": 0, "date_correct": 0, "unit_total": 0, "unit_correct": 0}
    for field_name, expected_value in expected.items():
        if field_name in ("deadline", "effective_date"):
            counts["date_total"] += 1
            pred = predictions.get(field_name)
            if pred is not None and pred.get("value") == expected_value:
                counts["date_correct"] += 1
        else:
            counts["unit_total"] += 1
            pred = predictions.get(field_name)
            if pred is not None and pred.get("normalized_value") == expected_value:
                counts["unit_correct"] += 1
    return counts


def compare_metrics(rules_fields: dict[str, Any], llm_fields: dict[str, Any]) -> dict[str, Any]:
    keys = sorted(set(rules_fields) | set(llm_fields))
    rules_better = 0
    llm_better = 0
    tie = 0
    per_field: dict[str, Any] = {}
    for key in keys:
        rule_entry = rules_fields.get(key, {})
        llm_entry = llm_fields.get(key, {})
        r_f1 = float(rule_entry.get("f1") or 0.0)
        l_f1 = float(llm_entry.get("f1") or 0.0)
        if r_f1 > l_f1 + 1e-9:
            rules_better += 1
        elif l_f1 > r_f1 + 1e-9:
            llm_better += 1
        else:
            tie += 1
        per_field[key] = {
            "rules": {
                k: rule_entry.get(k)
                for k in ("precision", "recall", "f1", "exact_match", "null_rate", "coverage")
            },
            "llm": {
                k: llm_entry.get(k)
                for k in ("precision", "recall", "f1", "exact_match", "null_rate", "coverage")
            },
            "f1_delta": round(r_f1 - l_f1, 6),
        }
    return {
        "available": True,
        "fields": per_field,
        "summary": {
            "rules_better_fields": rules_better,
            "llm_better_fields": llm_better,
            "tie_fields": tie,
            "n_fields": len(keys),
        },
    }


def score_extraction_pairs(
    gold_pairs: list[dict[str, Any]],
    pred_pairs: list[dict[str, Any]],
    *,
    bootstrap: int = DEFAULT_BOOTSTRAP,
    seed: int = DEFAULT_SEED,
) -> dict[str, Any]:
    """复用 score_quality_eval 的抽取字段评分（手算样例可直接调用）。"""
    if bootstrap < 0:
        raise EvalError("bootstrap 必须 >= 0")
    n = len(gold_pairs)
    idx: np.ndarray | None = None
    if bootstrap > 0 and n > 0:
        rng = np.random.default_rng(seed)
        idx = rng.integers(0, n, size=(bootstrap, n))
    pairs = list(zip(gold_pairs, pred_pairs, strict=False))
    return sqe.score_extractions(pairs, idx=idx)


def _compute_gold_field_types(records: list[dict[str, Any]], schema_by_id: dict[str, Any]) -> dict[str, str]:
    out: dict[str, str] = {}
    for schema_id, schema in schema_by_id.items():
        for spec in schema.fields:
            out[f"{schema_id}.{spec.get('name', '')}"] = str(spec.get("type", "string"))
    return out


def _load_gold_records(path: Path, *, split: str, include_unfrozen: bool) -> list[dict[str, Any]]:
    if split not in ("train", "dev", "test", "all"):
        raise EvalError("split 必须是 train/dev/test/all")
    try:
        rows = eval_schema.iter_jsonl(path)
    except eval_schema.SchemaValidationError as exc:
        raise EvalError(str(exc)) from exc
    if not rows:
        raise EvalError(f"gold 文件为空: {path}")
    schema = eval_schema.load_schema()
    selected: list[dict[str, Any]] = []
    for index, row in enumerate(rows):
        try:
            eval_schema.validate_record(row, kind=f"gold[{index}]", schema=schema)
        except eval_schema.SchemaValidationError as exc:
            raise EvalError(f"gold 记录不符合 schema: {exc}") from exc
        if split != "all" and row.get("split") != split:
            continue
        if row.get("gold") is None:
            continue
        if not row.get("gold_frozen") and not include_unfrozen:
            continue
        selected.append(row)
    if not selected:
        raise EvalError("没有可评分的金标准记录（需要 gold 非空且 gold_frozen=true；试标可加 --include-unfrozen）")
    return selected


def _load_base_map(path: str | None) -> dict[str, dt.date]:
    if not path:
        return {}
    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise EvalError("--base-map 必须是 JSON object：record_id -> YYYY-MM-DD")
    out: dict[str, dt.date] = {}
    for key, value in payload.items():
        parsed = _iso_date(str(value))
        if parsed is not None:
            out[str(key)] = parsed
    return out


def _load_packet_bodies(path: str | None) -> dict[str, str]:
    """读取盲标 packet（record_id -> input.body），用于把说明性 spans 映射回标注基准 input.body。"""
    if not path:
        return {}
    try:
        rows = eval_schema.iter_jsonl(Path(path))
    except eval_schema.SchemaValidationError as exc:
        raise EvalError(str(exc)) from exc
    out: dict[str, str] = {}
    for row in rows:
        record_id = row.get("record_id")
        input_obj = row.get("input")
        body = input_obj.get("body") if isinstance(input_obj, dict) else None
        if isinstance(record_id, str) and record_id and isinstance(body, str):
            out[record_id] = body
    return out


def _load_llm_predictions(path: Path) -> dict[str, dict[str, Any]]:
    try:
        rows = eval_schema.iter_jsonl(path)
    except eval_schema.SchemaValidationError as exc:
        raise EvalError(str(exc)) from exc
    preds: dict[str, dict[str, Any]] = {}
    for index, row in enumerate(rows, 1):
        key = row.get("record_id") or row.get("article_hash")
        if not isinstance(key, str) or not key:
            raise EvalError(f"预测第 {index} 行缺少 record_id/article_hash")
        payload = row.get("predictions")
        if not isinstance(payload, dict):
            raise EvalError(f"预测第 {index} 行 predictions 必须是 JSON object")
        preds[key] = payload
    return preds


def evaluate_synthetic(*, bootstrap: int = DEFAULT_BOOTSTRAP, seed: int = DEFAULT_SEED) -> dict[str, Any]:
    schema_dir = ROOT / "app" / "vocab" / "schemas"
    schemas = {schema.schema_id: schema for schema in app_extraction.load_schemas(schema_dir)}
    gold_pairs: list[dict[str, Any]] = []
    pred_pairs: list[dict[str, Any]] = []
    pred_by_case: list[dict[str, Any]] = []
    latencies: list[float] = []
    errors = 0
    expected = {"date_total": 0, "date_correct": 0, "unit_total": 0, "unit_correct": 0}
    for case in SYNTHETIC_CASES:
        schema = schemas.get(case["schema_id"])
        if schema is None:
            raise EvalError(f"未知 schema_id: {case['schema_id']}")
        base = _iso_date(case.get("base"))
        start = time.perf_counter()
        try:
            result = app_extraction.extract_with_rules_v2(schema, case["text"], base)
        except Exception:
            errors += 1
            latencies.append((time.perf_counter() - start) * 1000.0)
            result = app_extraction.ExtractionResult(schema_id=schema.schema_id, engine="rules")
        else:
            latencies.append((time.perf_counter() - start) * 1000.0)
        pred = _result_to_extractions(result, schema.schema_id, case["text"])
        gold = {
            f"{schema.schema_id}.{name}": {
                "value": value,
                "raw_text": None,
                "spans": [],
                "null_reason": None,
            }
            for name, value in case["gold"].items()
        }
        gold_pairs.append(gold)
        pred_pairs.append(pred)
        pred_by_case.append({name: label for name, label in pred.items()})
        short_pred = {key.split(".", 1)[1]: label for key, label in pred.items()}
        check = _expected_normalized_check(case.get("expected_normalized", {}), short_pred, case["id"])
        for key in expected:
            expected[key] += check[key]
    scored = score_extraction_pairs(gold_pairs, pred_pairs, bootstrap=bootstrap, seed=seed)
    records = [
        {"record_id": case["id"], "gold": {"extractions": gold}}
        for case, gold in zip(SYNTHETIC_CASES, gold_pairs, strict=False)
    ]
    normalization = compute_normalization_accuracy(records, pred_by_case)
    expected_check = {
        "date_total": expected["date_total"],
        "date_correct": expected["date_correct"],
        "date_accuracy": round(expected["date_correct"] / expected["date_total"], 6) if expected["date_total"] else None,
        "unit_total": expected["unit_total"],
        "unit_correct": expected["unit_correct"],
        "unit_accuracy": round(expected["unit_correct"] / expected["unit_total"], 6) if expected["unit_total"] else None,
        "note": "按内置合成样例的 expected_normalized 手算校验，非真实验收",
    }
    return {
        "tool": "eval_extraction_rules",
        "tool_version": TOOL_VERSION,
        "rule_version": RULE_VERSION,
        "dataset": {
            "source": "builtin_synthetic",
            "n_scored": len(SYNTHETIC_CASES),
            "split": "synthetic",
            "acceptance_eligible": False,
            "final_report_eligible": False,
            "warning": "内置合成样例仅用于脚本自测，不是 500 篇 gold 质量验收；不得据此宣称规范达标",
        },
        "bootstrap": {"samples": bootstrap, "seed": seed, "ci_level": 0.95},
        "rules": {
            "fields": scored["fields"],
            "macro": scored["macro"],
            "micro": scored["micro"],
            "latency_ms": _latency_summary(latencies, errors=errors),
            "normalization": normalization,
            "expected_normalized_check": expected_check,
        },
        "llm": None,
        "comparison": {"available": False, "reason": "synthetic_mode_no_llm_predictions"},
    }


def evaluate_gold(
    gold_path: Path,
    *,
    pred_path: Path | None = None,
    split: str = "test",
    include_unfrozen: bool = False,
    base_map_path: str | None = None,
    bootstrap: int = DEFAULT_BOOTSTRAP,
    seed: int = DEFAULT_SEED,
    out_pred_path: Path | None = None,
    packet_path: str | None = None,
    out_span_lengths: Path | None = None,
) -> dict[str, Any]:
    records = _load_gold_records(gold_path, split=split, include_unfrozen=include_unfrozen)
    base_map = _load_base_map(base_map_path)
    packet_bodies = _load_packet_bodies(packet_path)
    llm_predictions = _load_llm_predictions(pred_path) if pred_path is not None else None
    schema_dir = ROOT / "app" / "vocab" / "schemas"
    schemas = app_extraction.load_schemas(schema_dir)
    by_category = {schema.category: schema for schema in schemas}
    by_id = {schema.schema_id: schema for schema in schemas}
    gold_pairs: list[dict[str, Any]] = []
    rules_pairs: list[dict[str, Any]] = []
    prediction_rows: list[dict[str, Any]] = []
    llm_pairs: list[dict[str, Any]] = []
    latencies: list[float] = []
    rule_errors = 0
    matched_llm_predictions = 0
    records_with_body = 0
    records_remapped = 0
    spans_dropped = 0
    for record in records:
        gold_obj = record.get("gold")
        gold = gold_obj if isinstance(gold_obj, dict) else {}
        ex_obj = gold.get("extractions")
        gold_extractions: dict[str, Any] = ex_obj if isinstance(ex_obj, dict) else {}
        gold_pairs.append(gold_extractions)
        category = str(gold.get("category") or record.get("stratum", {}).get("category") or "")
        schema = by_category.get(category)
        text = str(gold.get("clean_body") or "")
        base = base_map.get(str(record.get("record_id", "")))
        start = time.perf_counter()
        if schema is not None and text:
            try:
                rule_result = app_extraction.extract_with_rules_v2(schema, text, base)
                rules_extractions = _result_to_extractions(rule_result, schema.schema_id, text)
            except Exception:
                rule_errors += 1
                rules_extractions = {}
        else:
            rules_extractions = {}
        record_id = str(record.get("record_id", ""))
        body = packet_bodies.get(record_id)
        span_reference = "gold.clean_body"
        if body is not None:
            records_with_body += 1
            span_reference = "input.body"
            if body != text:
                records_remapped += 1
            rules_extractions, dropped = _remap_extractions_spans(rules_extractions, text, body)
            spans_dropped += dropped
        latencies.append((time.perf_counter() - start) * 1000.0)
        rules_pairs.append(rules_extractions)
        prediction_rows.append(
            {
                "schema_version": eval_schema.SCHEMA_VERSION,
                "record_id": record_id,
                "span_reference": span_reference,
                "predictions": {"extractions": rules_extractions},
            }
        )
        if llm_predictions is not None:
            payload = llm_predictions.get(str(record.get("record_id", "")))
            if payload is None:
                payload = llm_predictions.get(str(record.get("article_hash", "")))
            if isinstance(payload, dict):
                matched_llm_predictions += 1
                llm_extractions = payload.get("extractions")
            else:
                llm_extractions = {}
            llm_pairs.append(llm_extractions if isinstance(llm_extractions, dict) else {})
    rules_scored = score_extraction_pairs(gold_pairs, rules_pairs, bootstrap=bootstrap, seed=seed)
    field_types = _compute_gold_field_types(records, by_id)
    normalization = compute_normalization_accuracy(
        [{"gold": r.get("gold")} for r in records],
        rules_pairs,
        field_types,
    )
    n_records = len(records)
    acceptance = check_acceptance_eligibility(
        records, split=split, include_unfrozen=include_unfrozen
    )
    result: dict[str, Any] = {
        "tool": "eval_extraction_rules",
        "tool_version": TOOL_VERSION,
        "rule_version": RULE_VERSION,
        "dataset": {
            "source": "gold_jsonl",
            "n_scored": n_records,
            "split": split,
            "include_unfrozen": bool(include_unfrozen),
            "acceptance_eligible": acceptance["eligible"],
            "final_report_eligible": acceptance["eligible"],
            "acceptance_checks": acceptance,
            "base_map_records": len(base_map),
            "base_date_available": bool(base_map),
            "span_reference": (
                "input.body"
                if n_records and records_with_body == n_records
                else ("mixed" if records_with_body else "gold.clean_body")
            ),
            "span_remap": {
                "records_with_body": records_with_body,
                "records_remapped": records_remapped,
                "spans_dropped": spans_dropped,
            },
            "routing_note": (
                "rules 使用 gold.category 路由 schema；baseline/LLM 预测按其自身预测分类路由，"
                "两者 schema 路由不对称"
            ),
            "diagnostic_scope": (
                "同集开发诊断（unfrozen 单人参考，rules 与评估同集）；非泛化估计、非规范验收"
            ),
            "acceptance_eligible_source": (
                "本工具 acceptance 关卡（冻结 test + >=500 篇 + >=50 来源 + 每来源/每层>=10）；"
                "score_quality_eval 仅输出 final_report_eligible"
            ),
        },
        "bootstrap": {"samples": bootstrap, "seed": seed, "ci_level": 0.95},
        "rules": {
            "fields": rules_scored["fields"],
            "macro": rules_scored["macro"],
            "micro": rules_scored["micro"],
            "latency_ms": _latency_summary(latencies, errors=rule_errors),
            "normalization": normalization,
        },
        "llm": None,
        "llm_availability": {
            "provided": False,
            "n_records": n_records,
            "n_predicted": 0,
            "n_missing": n_records,
            "coverage": None,
            "min_coverage": MIN_LLM_PREDICTION_COVERAGE,
            "available": False,
            "reason": "no_pred_file",
        },
        "comparison": {"available": False, "reason": "no_pred_file"},
    }
    warnings: list[str] = []
    if split != "test":
        warnings.append("当前 split 不是冻结 test，仅用于诊断/调参")
    if include_unfrozen:
        warnings.append("包含 gold_frozen=false 试标记录，不得作为最终验收报告")
    if not acceptance["eligible"]:
        warnings.append("验收门槛未满足: " + "；".join(acceptance["blockers"][:8]))
    if warnings:
        result["dataset"]["warning"] = "；".join(warnings)
    if llm_predictions is not None:
        coverage = round(matched_llm_predictions / n_records, 6) if n_records else 0.0
        llm_available = matched_llm_predictions > 0 and coverage >= MIN_LLM_PREDICTION_COVERAGE
        availability = {
            "provided": True,
            "n_records": n_records,
            "n_predicted": matched_llm_predictions,
            "n_missing": n_records - matched_llm_predictions,
            "coverage": coverage,
            "min_coverage": MIN_LLM_PREDICTION_COVERAGE,
            "available": llm_available,
            "reason": "" if llm_available else "insufficient_prediction_coverage",
        }
        result["llm_availability"] = availability
        if not llm_available:
            result["llm"] = {"availability": availability}
            result["comparison"] = {
                "available": False,
                "reason": "insufficient_prediction_coverage",
                "prediction_coverage": coverage,
                "warning": "LLM 预测缺失过多，拒绝给出公平的规则 vs LLM 对比结论",
            }
        else:
            llm_scored = score_extraction_pairs(gold_pairs, llm_pairs, bootstrap=bootstrap, seed=seed)
            result["llm"] = {
                "availability": availability,
                "fields": llm_scored["fields"],
                "macro": llm_scored["macro"],
                "micro": llm_scored["micro"],
            }
            result["comparison"] = compare_metrics(rules_scored["fields"], llm_scored["fields"])
            result["comparison"]["prediction_coverage"] = coverage
            result["comparison"]["macro_f1_delta"] = round(
                float(rules_scored["macro"].get("f1") or 0.0)
                - float(llm_scored["macro"].get("f1") or 0.0),
                6,
            )
            result["comparison"]["micro_f1_delta"] = round(
                float(rules_scored["micro"].get("f1") or 0.0)
                - float(llm_scored["micro"].get("f1") or 0.0),
                6,
            )
            if matched_llm_predictions < n_records:
                result["comparison"]["warning"] = (
                    f"LLM 预测覆盖 {matched_llm_predictions}/{n_records}，缺失记录按空值评分，结论需谨慎"
                )
    if out_pred_path is not None:
        out_pred_path.parent.mkdir(parents=True, exist_ok=True)
        lines = [json.dumps(row, ensure_ascii=False) for row in prediction_rows]
        out_pred_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        result["dataset"]["rules_prediction_rows"] = len(prediction_rows)
    if out_span_lengths is not None:
        out_span_lengths.parent.mkdir(parents=True, exist_ok=True)
        lengths = {
            str(record.get("record_id", "")): len(packet_bodies[str(record.get("record_id", ""))])
            for record in records
            if str(record.get("record_id", "")) in packet_bodies
        }
        out_span_lengths.write_text(json.dumps(lengths, ensure_ascii=False, indent=2), encoding="utf-8")
        result["dataset"]["span_lengths_records"] = len(lengths)
    return result


def _fmt(value: Any, ci: Any = None) -> str:
    if value is None:
        return "—"
    text = f"{float(value):.4f}" if isinstance(value, (int, float)) and not isinstance(value, bool) else str(value)
    if isinstance(ci, list) and len(ci) == 2:
        text += f" [{float(ci[0]):.4f}, {float(ci[1]):.4f}]"
    return text


def _render_fields_block(title: str, block: dict[str, Any]) -> list[str]:
    lines = [f"## {title}", ""]
    macro = block.get("macro", {})
    micro = block.get("micro", {})
    lines.append(
        f"- macro: P={_fmt(macro.get('precision'), macro.get('precision_ci_95'))}，"
        f"R={_fmt(macro.get('recall'), macro.get('recall_ci_95'))}，"
        f"F1={_fmt(macro.get('f1'), macro.get('f1_ci_95'))}，exact={_fmt(macro.get('exact_match'))}"
    )
    lines.append(
        f"- micro: P={_fmt(micro.get('precision'), micro.get('precision_ci_95'))}，"
        f"R={_fmt(micro.get('recall'), micro.get('recall_ci_95'))}，"
        f"F1={_fmt(micro.get('f1'), micro.get('f1_ci_95'))}，exact={_fmt(micro.get('exact_match'), micro.get('exact_match_ci_95'))}"
    )
    lines.append("")
    if block.get("fields"):
        lines.append("| 字段 | support | pred | P | R | F1 | exact | 空值率 | 覆盖率 |")
        lines.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
        for key, entry in block["fields"].items():
            lines.append(
                "| "
                + " | ".join(
                    [
                        key,
                        str(entry.get("support")),
                        str(entry.get("pred_count")),
                        _fmt(entry.get("precision"), entry.get("precision_ci_95")),
                        _fmt(entry.get("recall"), entry.get("recall_ci_95")),
                        _fmt(entry.get("f1"), entry.get("f1_ci_95")),
                        _fmt(entry.get("exact_match"), entry.get("exact_match_ci_95")),
                        _fmt(entry.get("null_rate"), entry.get("null_rate_ci_95")),
                        _fmt(entry.get("coverage"), entry.get("coverage_ci_95")),
                    ]
                )
                + " |"
            )
        lines.append("")
    return lines


def render_markdown(result: dict[str, Any]) -> str:
    lines: list[str] = ["# 抽取规则离线评估报告", ""]
    dataset = result.get("dataset", {})
    lines.append(
        f"- source={dataset.get('source')}；n_scored={dataset.get('n_scored')}；"
        f"split={dataset.get('split')}；acceptance_eligible={dataset.get('acceptance_eligible')}；"
        f"rule_version={result.get('rule_version')}"
    )
    if dataset.get("warning"):
        lines.append(f"- 警告: {dataset.get('warning')}")
    checks = dataset.get("acceptance_checks")
    if isinstance(checks, dict):
        lines.append(
            f"- 验收门槛: eligible={checks.get('eligible')}；样本 {checks.get('n_records')}/"
            f"{checks.get('required_min_samples')}；来源 {checks.get('distinct_sources')}/"
            f"{checks.get('required_min_sources')}；每层/每来源>="
            f"{checks.get('required_min_per_layer')}/{checks.get('required_min_per_source')}"
        )
        blockers = checks.get("blockers") or []
        if blockers:
            lines.append("- 未满足项: " + "；".join(str(item) for item in blockers[:8]))
    if dataset.get("base_date_available") is False and dataset.get("source") == "gold_jsonl":
        lines.append("- 提示: 未提供 --base-map，相对日期（如「自发布之日起30日内」）无法按发布时间归一。")
    lines.append("")
    rules = result.get("rules", {})
    lines.extend(_render_fields_block("规则引擎 rules", rules))
    latency = rules.get("latency_ms", {})
    lines.append("## 延迟（规则抽取，单位 ms）")
    lines.append("")
    lines.append(
        f"- count={latency.get('count')}，mean={latency.get('mean_ms')}，p50={latency.get('p50_ms')}，"
        f"p95={latency.get('p95_ms')}，p99={latency.get('p99_ms')}，max={latency.get('max_ms')}，"
        f"errors={latency.get('error_count')}，error_rate={latency.get('error_rate')}"
    )
    lines.append("")
    lines.append("## 归一正确率")
    lines.append("")
    normalization = rules.get("normalization", {})
    for bucket in ("date", "amount_unit", "ratio"):
        entry = normalization.get(bucket, {})
        lines.append(
            f"- {bucket}: evaluated={entry.get('evaluated')}，covered={entry.get('covered')}，"
            f"accuracy={_fmt(entry.get('accuracy'))}，format_valid={entry.get('format_valid')}，"
            f"text_exact_rate={_fmt(entry.get('text_exact_rate'))}"
        )
    expected = rules.get("expected_normalized_check")
    if expected:
        lines.append(
            f"- 合成 expected_normalized: 日期 {expected.get('date_correct')}/{expected.get('date_total')}，"
            f"单位/比例 {expected.get('unit_correct')}/{expected.get('unit_total')}"
        )
    lines.append("")
    llm_availability = result.get("llm_availability")
    if isinstance(llm_availability, dict):
        lines.append(
            f"- LLM 预测可用性: provided={llm_availability.get('provided')}，"
            f"predicted={llm_availability.get('n_predicted')}/{llm_availability.get('n_records')}，"
            f"coverage={llm_availability.get('coverage')}，"
            f"available={llm_availability.get('available')}，reason={llm_availability.get('reason')}"
        )
        lines.append("")
    if result.get("llm") and result["llm"].get("fields"):
        lines.extend(_render_fields_block("LLM 预测", result["llm"]))
    comparison = result.get("comparison", {})
    lines.append("## 规则 vs LLM")
    lines.append("")
    if comparison.get("available"):
        summary = comparison.get("summary", {})
        lines.append(
            f"- 按字段 F1：规则更好 {summary.get('rules_better_fields')}，LLM 更好 {summary.get('llm_better_fields')}，"
            f"持平 {summary.get('tie_fields')}；macro F1 差 {comparison.get('macro_f1_delta')}；"
            f"micro F1 差 {comparison.get('micro_f1_delta')}"
        )
    else:
        lines.append(f"- 不可用: {comparison.get('reason')}")
    lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="WP5 抽取规则离线基准（规则 vs LLM / 归一 / 延迟）")
    parser.add_argument("--gold", default="", help="冻结金标准 JSONL（gold-1）；缺省运行内置合成自测")
    parser.add_argument("--pred", default="", help="LLM 预测 JSONL（record_id + predictions）")
    parser.add_argument("--split", default="test", help="只评分某个 split（train/dev/test/all）；默认 test")
    parser.add_argument("--include-unfrozen", action="store_true", help="试标用：纳入 gold_frozen=false")
    parser.add_argument("--base-map", default="", help="可选 JSON：record_id -> 发布时间基准 YYYY-MM-DD（用于相对日期）")
    parser.add_argument("--bootstrap", type=int, default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--out-json", default="", help="输出 JSON 报告路径")
    parser.add_argument("--out-md", default="", help="输出 Markdown 报告路径")
    parser.add_argument("--out-pred", default="", help="输出规则预测 JSONL（供 score_quality_eval 逐字段/切片/span 评分）")
    parser.add_argument("--packet", default="", help="可选盲标 packet JSONL：把 clean_body 坐标的规则 span 映射到 input.body")
    parser.add_argument("--out-span-lengths", default="", help="可选输出 record_id -> input.body 长度 JSON（配合 score_quality_eval --span-lengths）")
    args = parser.parse_args(argv)
    if args.pred and not args.gold:
        print("ERROR: --pred 需要同时提供 --gold", file=sys.stderr)
        return 2
    try:
        if args.gold:
            result = evaluate_gold(
                Path(args.gold),
                pred_path=Path(args.pred) if args.pred else None,
                split=args.split,
                include_unfrozen=args.include_unfrozen,
                base_map_path=args.base_map or None,
                bootstrap=args.bootstrap,
                seed=args.seed,
                out_pred_path=Path(args.out_pred) if args.out_pred else None,
                packet_path=args.packet or None,
                out_span_lengths=Path(args.out_span_lengths) if args.out_span_lengths else None,
            )
        else:
            result = evaluate_synthetic(bootstrap=args.bootstrap, seed=args.seed)
    except (EvalError, eval_schema.SchemaValidationError, OSError, json.JSONDecodeError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    text_json = json.dumps(result, ensure_ascii=False, indent=2)
    text_md = render_markdown(result)
    if args.out_json:
        out = Path(args.out_json)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(text_json + "\n", encoding="utf-8")
    if args.out_md:
        out_md = Path(args.out_md)
        out_md.parent.mkdir(parents=True, exist_ok=True)
        out_md.write_text(text_md, encoding="utf-8")
    if not args.out_json and not args.out_md:
        print(text_json)
    else:
        print(
            json.dumps(
                {
                    "source": result["dataset"]["source"],
                    "n_scored": result["dataset"]["n_scored"],
                    "acceptance_eligible": result["dataset"]["acceptance_eligible"],
                    "rules_macro_f1": result["rules"]["macro"].get("f1"),
                    "p95_ms": result["rules"]["latency_ms"].get("p95_ms"),
                    "p99_ms": result["rules"]["latency_ms"].get("p99_ms"),
                    "error_rate": result["rules"]["latency_ms"].get("error_rate"),
                    "out_json": args.out_json or None,
                    "out_md": args.out_md or None,
                    "out_pred": args.out_pred or None,
                    "span_reference": result["dataset"].get("span_reference"),
                },
                ensure_ascii=False,
            )
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
