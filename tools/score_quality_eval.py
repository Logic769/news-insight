"""评测质量评分：per-field/per-class P/R/F1、exact、空值率、覆盖率、混淆矩阵与 bootstrap 95% CI。

评分对象：fixtures/eval/schema.json（gold-1）冻结金标准记录与模型预测 JSONL。
默认只统计 golden gold_frozen=true 的记录；--include-unfrozen 仅用于试标。
输出不包含正文文本，只包含标签、计数与指标。

用法：
    python tools/score_quality_eval.py \
      --gold .local/eval/gold.frozen.jsonl --pred .local/eval/predictions.jsonl \
      --split test --bootstrap 1000 --out-json .local/eval/quality.json --out-md .local/eval/quality.md
"""

from __future__ import annotations

import argparse
import json
import math
import re
import sys
from collections import Counter
from pathlib import Path
from typing import Any

import numpy as np

_TOOLS_DIR = Path(__file__).resolve().parent
if str(_TOOLS_DIR) not in sys.path:
    sys.path.insert(0, str(_TOOLS_DIR))

import eval_schema  # noqa: E402

DEFAULT_BOOTSTRAP = 1000
DEFAULT_SEED = 20261230
DEFAULT_TOLERANCE = 10
DEFAULT_SPLIT = "test"
VALID_SPLITS = ("train", "dev", "test", "all")
MAE_MISSING_PENALTY = 100.0
CI_LEVEL = 0.95
CLASSIFICATION_FIELDS = ("category", "industry", "value_band")
NULL_CLASS = "<null>"


class ScoreError(ValueError):
    """金标准/预测输入不合法或没有可评分样本。"""


def _round(value: float | None, digits: int = 6) -> float | None:
    if value is None or (isinstance(value, float) and not math.isfinite(value)):
        return None
    return round(float(value), digits)


def _div(num: Any, den: Any) -> float:
    den_f = float(den)
    return float(num) / den_f if den_f else 0.0


def _safe_div_arr(num: np.ndarray, den: np.ndarray) -> np.ndarray:
    num_arr = np.asarray(num, dtype=float)
    den_arr = np.asarray(den, dtype=float)
    out = np.zeros_like(num_arr, dtype=float)
    np.divide(num_arr, den_arr, out=out, where=den_arr > 0)
    return out


def _f1_arr(precision: np.ndarray, recall: np.ndarray) -> np.ndarray:
    denom = precision + recall
    out = np.zeros_like(precision, dtype=float)
    np.divide(2 * precision * recall, denom, out=out, where=denom > 0)
    return out


def _ci(values: np.ndarray, alpha: float = 1.0 - CI_LEVEL) -> list[float] | None:
    if values.size == 0:
        return None
    lo, hi = np.percentile(values, [100.0 * alpha / 2.0, 100.0 * (1.0 - alpha / 2.0)])
    return [_round(float(lo)) or 0.0, _round(float(hi)) or 0.0]


def _put(result: dict[str, Any], name: str, point: float | None, boot: np.ndarray | None = None) -> None:
    result[name] = _round(point)
    if boot is not None:
        result[f"{name}_ci_95"] = _ci(boot)


def _norm_ws(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()


def _is_empty_value(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, str):
        return value.strip() == ""
    if isinstance(value, list):
        return len(value) == 0
    return False


def _norm_extract_value(value: Any) -> Any:
    """带类型标签的归一化：bool 与 int/float、字符串与数字不会互相混淆。"""
    if value is None:
        return ("null", None)
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, (int, float)):
        return ("number", round(float(value), 6))
    if isinstance(value, str):
        return ("string", _norm_ws(value))
    if isinstance(value, list):
        items = [_norm_extract_value(item) for item in value]
        return ("array", sorted(json.dumps(item, ensure_ascii=False, sort_keys=True) for item in items))
    if isinstance(value, dict):
        return (
            "object",
            {str(k): _norm_extract_value(v) for k, v in sorted(value.items(), key=lambda kv: str(kv[0]))},
        )
    return ("other", str(value))


def _extract_value_eq(gold: Any, pred: Any) -> bool:
    return _norm_extract_value(gold) == _norm_extract_value(pred)


def _band_of_relevance(value: int) -> str:
    if value >= 90:
        return "very_high"
    if value >= 70:
        return "high"
    if value >= 40:
        return "medium"
    return "low"


def _load_gold_records(
    path: Path,
    *,
    split: str,
    include_unfrozen: bool,
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    if split not in VALID_SPLITS:
        raise ScoreError(f"split 必须是 {list(VALID_SPLITS)} 之一，实际 {split!r}")
    split_filter = None if split == "all" else split
    try:
        raw_records = eval_schema.iter_jsonl(path)
    except eval_schema.SchemaValidationError as exc:
        raise ScoreError(str(exc)) from exc
    if not raw_records:
        raise ScoreError(f"gold 文件为空: {path}")
    schema = eval_schema.load_schema()
    selected: list[dict[str, Any]] = []
    stats = {"n_gold_records": 0, "n_pending_gold_skipped": 0, "n_unfrozen_skipped": 0, "n_split_skipped": 0}
    for i, rec in enumerate(raw_records):
        version = rec.get("schema_version")
        if version != eval_schema.SCHEMA_VERSION:
            raise ScoreError(
                f"gold[{i}] schema_version={version!r} 不受支持（需要 {eval_schema.SCHEMA_VERSION!r}）"
            )
        try:
            eval_schema.validate_record(rec, kind=f"gold[{i}]", schema=schema)
        except eval_schema.SchemaValidationError as exc:
            raise ScoreError(f"gold 记录不符合 schema: {exc}") from exc
        stats["n_gold_records"] += 1
        if split_filter and rec.get("split") != split_filter:
            stats["n_split_skipped"] += 1
            continue
        if rec.get("gold") is None:
            stats["n_pending_gold_skipped"] += 1
            continue
        if not rec.get("gold_frozen") and not include_unfrozen:
            stats["n_unfrozen_skipped"] += 1
            continue
        selected.append(rec)
    if not selected:
        raise ScoreError(
            "没有可评分的金标准记录（需要 gold 非空且 gold_frozen=true；试标可加 --include-unfrozen）"
        )
    return selected, stats


def _load_predictions(path: Path, *, allow_missing_schema_version: bool = False) -> dict[str, dict[str, Any]]:
    try:
        rows = eval_schema.iter_jsonl(path)
    except eval_schema.SchemaValidationError as exc:
        raise ScoreError(str(exc)) from exc
    preds: dict[str, dict[str, Any]] = {}
    for i, row in enumerate(rows, 1):
        version = row.get("schema_version")
        if version is None:
            if not allow_missing_schema_version:
                raise ScoreError(
                    f"预测第 {i} 行缺少 schema_version（需要 {eval_schema.SCHEMA_VERSION!r}；"
                    "旧 legacy 预测产物可显式加 --allow-missing-schema-version）"
                )
        elif version != eval_schema.SCHEMA_VERSION:
            raise ScoreError(
                f"预测第 {i} 行 schema_version={version!r} 不受支持（需要 {eval_schema.SCHEMA_VERSION!r}）"
            )
        key = row.get("record_id") or row.get("article_hash")
        if not isinstance(key, str) or not key:
            raise ScoreError(f"预测第 {i} 行缺少 record_id/article_hash")
        payload = row.get("predictions")
        if not isinstance(payload, dict):
            raise ScoreError(f"预测第 {i} 行 predictions 必须是 JSON object")
        if key in preds:
            raise ScoreError(f"预测第 {i} 行 {key} 重复")
        preds[key] = payload
    return preds


def _valid_spans(spans: Any, text_length: int | None = None) -> list[tuple[int, int]]:
    """只接受 start/end 为整数且 0 <= start < end 的 span；给定 text_length 时校验越界。"""
    out: list[tuple[int, int]] = []
    if not isinstance(spans, list):
        return out
    for span in spans:
        if not isinstance(span, dict):
            continue
        start, end = span.get("start"), span.get("end")
        if isinstance(start, bool) or isinstance(end, bool):
            continue
        if not (isinstance(start, int) and isinstance(end, int)):
            continue
        if not (0 <= start < end):
            continue
        if text_length is not None and end > text_length:
            continue
        out.append((start, end))
    return out


def _spans_equal(gold_spans: Any, pred_spans: Any, text_length: int | None = None) -> bool:
    gold = sorted(_valid_spans(gold_spans, text_length))
    pred = sorted(_valid_spans(pred_spans, text_length))
    return bool(gold) and gold == pred


def _spans_overlap(gold_spans: Any, pred_spans: Any, text_length: int | None = None) -> bool:
    gold = _valid_spans(gold_spans, text_length)
    pred = _valid_spans(pred_spans, text_length)
    for g_start, g_end in gold:
        for p_start, p_end in pred:
            if p_start < g_end and g_start < p_end:
                return True
    return False


def _load_extract_status(path: Path) -> dict[str, dict[str, str]]:
    """读取冻结 baseline 结果，按 article_hash 取最后一次 extract 阶段状态。"""
    try:
        rows = eval_schema.iter_jsonl(path)
    except eval_schema.SchemaValidationError as exc:
        raise ScoreError(str(exc)) from exc
    if not rows:
        raise ScoreError(f"extract 结果文件为空: {path}")
    latest: dict[str, dict[str, Any]] = {}
    for row in rows:
        if row.get("stage") != "extract":
            continue
        key = row.get("article_hash")
        if not isinstance(key, str) or not key:
            continue
        prev = latest.get(key)
        if prev is None or str(row.get("finished_at") or "") >= str(prev.get("finished_at") or ""):
            latest[key] = row
    out: dict[str, dict[str, str]] = {}
    for key, row in latest.items():
        out[key] = {
            "status": str(row.get("status") or ""),
            "error_category": str(row.get("error_category") or ""),
        }
    return out


def _load_span_lengths(path: Path) -> dict[str, int]:
    """读取 record_id -> 文本长度（通常为 input.body 的码点数）用于 span 越界校验。"""
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ScoreError(f"span lengths 文件读取失败: {path}: {exc}") from exc
    if not isinstance(payload, dict):
        raise ScoreError("--span-lengths 必须是 JSON object：record_id -> 非负整数长度")
    out: dict[str, int] = {}
    for key, value in payload.items():
        length = value.get("body_length") if isinstance(value, dict) else value
        if isinstance(length, bool) or not isinstance(length, int) or length < 0:
            raise ScoreError(f"span lengths[{key!r}] 必须是非负整数")
        out[str(key)] = length
    return out


def score_classification(
    pairs: list[tuple[Any, Any]],
    *,
    idx: np.ndarray | None,
    alpha: float = 1.0 - CI_LEVEL,
) -> dict[str, Any]:
    n = len(pairs)
    gold_vals = [p[0] for p in pairs]
    pred_vals = [p[1] for p in pairs]
    display = lambda v: NULL_CLASS if v is None else str(v)  # noqa: E731
    classes = sorted({display(v) for v in gold_vals + pred_vals}, key=lambda c: (c == NULL_CLASS, c))
    index = {name: i for i, name in enumerate(classes)}
    k = len(classes)
    g_idx = np.array([index[display(v)] for v in gold_vals], dtype=np.int64)
    p_idx = np.array([index[display(v)] for v in pred_vals], dtype=np.int64)
    cm = np.zeros((k, k), dtype=np.int64)
    for gi, pi in zip(g_idx.tolist(), p_idx.tolist(), strict=False):
        cm[gi, pi] += 1
    tp = np.diag(cm).astype(float)
    support = cm.sum(axis=1).astype(float)
    pred_count = cm.sum(axis=0).astype(float)
    fp = pred_count - tp
    fn = support - tp
    precision = _safe_div_arr(tp, tp + fp)
    recall = _safe_div_arr(tp, tp + fn)
    f1 = _f1_arr(precision, recall)
    accuracy = float(np.trace(cm)) / n if n else 0.0
    pred_null = np.array([v is None for v in pred_vals], dtype=bool)
    result: dict[str, Any] = {"n": n}
    cm_boot: np.ndarray | None = None
    accuracy_b: np.ndarray | None = None
    macro_p_b: np.ndarray | None = None
    macro_r_b: np.ndarray | None = None
    macro_f1_b: np.ndarray | None = None
    micro_p_b: np.ndarray | None = None
    micro_r_b: np.ndarray | None = None
    micro_f1_b: np.ndarray | None = None
    null_b: np.ndarray | None = None
    precision_b: np.ndarray | None = None
    recall_b: np.ndarray | None = None
    f1_b: np.ndarray | None = None
    if idx is not None and idx.shape[0] > 0:
        boot_count = idx.shape[0]
        cm_boot = np.empty((boot_count, k, k), dtype=np.int64)
        for b in range(boot_count):
            flat = g_idx[idx[b]] * k + p_idx[idx[b]]
            cm_boot[b] = np.bincount(flat, minlength=k * k).reshape(k, k)
        tp_b = np.diagonal(cm_boot, axis1=1, axis2=2).astype(float)
        support_b = cm_boot.sum(axis=2).astype(float)
        pred_b = cm_boot.sum(axis=1).astype(float)
        fp_b = pred_b - tp_b
        fn_b = support_b - tp_b
        precision_b = _safe_div_arr(tp_b, tp_b + fp_b)
        recall_b = _safe_div_arr(tp_b, tp_b + fn_b)
        f1_b = _f1_arr(precision_b, recall_b)
        accuracy_b = np.trace(cm_boot, axis1=1, axis2=2).astype(float) / n
        macro_p_b = precision_b.mean(axis=1)
        macro_r_b = recall_b.mean(axis=1)
        macro_f1_b = f1_b.mean(axis=1)
        micro_p_b = _safe_div_arr(tp_b.sum(axis=1), pred_b.sum(axis=1))
        micro_r_b = _safe_div_arr(tp_b.sum(axis=1), support_b.sum(axis=1))
        micro_f1_b = _f1_arr(micro_p_b, micro_r_b)
        null_b = pred_null[idx].mean(axis=1)
    _put(result, "accuracy", accuracy, accuracy_b)
    _put(result, "exact_match", accuracy, accuracy_b)
    _put(result, "macro_precision", float(precision.mean()) if k else 0.0, macro_p_b)
    _put(result, "macro_recall", float(recall.mean()) if k else 0.0, macro_r_b)
    _put(result, "macro_f1", float(f1.mean()) if k else 0.0, macro_f1_b)
    micro_p = _div(tp.sum(), pred_count.sum())
    micro_r = _div(tp.sum(), support.sum())
    micro_f1 = _div(2 * micro_p * micro_r, micro_p + micro_r)
    _put(result, "micro_precision", micro_p, micro_p_b)
    _put(result, "micro_recall", micro_r, micro_r_b)
    _put(result, "micro_f1", micro_f1, micro_f1_b)
    _put(result, "null_rate", float(pred_null.mean()) if n else 0.0, null_b)
    _put(result, "coverage", 1.0 - (float(pred_null.mean()) if n else 0.0), 1.0 - null_b if null_b is not None else None)
    result["gold_null_rate"] = _round(float(np.mean([v is None for v in gold_vals])) if n else 0.0)
    per_class: dict[str, Any] = {}
    for i, name in enumerate(classes):
        entry: dict[str, Any] = {
            "support": int(support[i]),
            "pred_count": int(pred_count[i]),
            "tp": int(tp[i]),
            "fp": int(fp[i]),
            "fn": int(fn[i]),
        }
        boot_p = precision_b[:, i] if precision_b is not None else None
        boot_r = recall_b[:, i] if recall_b is not None else None
        boot_f = f1_b[:, i] if f1_b is not None else None
        _put(entry, "precision", float(precision[i]), boot_p)
        _put(entry, "recall", float(recall[i]), boot_r)
        _put(entry, "f1", float(f1[i]), boot_f)
        per_class[name] = entry
    result["classes"] = per_class
    result["labels"] = classes
    result["confusion_matrix"] = {
        gold_name: {pred_name: int(cm[i, j]) for j, pred_name in enumerate(classes)}
        for i, gold_name in enumerate(classes)
    }
    return result


def score_tags(
    pairs: list[tuple[list[str], list[str]]],
    *,
    idx: np.ndarray | None,
) -> dict[str, Any]:
    n = len(pairs)
    gold_sets = [set(p[0]) for p in pairs]
    pred_sets = [set(p[1]) for p in pairs]
    tags = sorted({tag for s in gold_sets + pred_sets for tag in s})
    result: dict[str, Any] = {"n": n}
    exact_arr = np.array([g == p for g, p in zip(gold_sets, pred_sets, strict=False)], dtype=bool)
    pred_empty = np.array([len(p) == 0 for p in pred_sets], dtype=bool)
    gold_empty = np.array([len(g) == 0 for g in gold_sets], dtype=bool)
    boot_exact = exact_arr[idx].mean(axis=1) if idx is not None else None
    boot_empty = pred_empty[idx].mean(axis=1) if idx is not None else None
    _put(result, "exact_match", float(exact_arr.mean()) if n else 0.0, boot_exact)
    _put(result, "null_rate", float(pred_empty.mean()) if n else 0.0, boot_empty)
    _put(
        result,
        "coverage",
        1.0 - (float(pred_empty.mean()) if n else 0.0),
        1.0 - boot_empty if boot_empty is not None else None,
    )
    result["gold_null_rate"] = _round(float(gold_empty.mean()) if n else 0.0)
    per_tag: dict[str, Any] = {}
    boot_precision: list[np.ndarray] = []
    boot_recall: list[np.ndarray] = []
    boot_f1: list[np.ndarray] = []
    tp_total = np.zeros(n, dtype=np.int64)
    pp_total = np.zeros(n, dtype=np.int64)
    gp_total = np.zeros(n, dtype=np.int64)
    for tag in tags:
        gp = np.array([tag in s for s in gold_sets], dtype=bool)
        pp = np.array([tag in s for s in pred_sets], dtype=bool)
        tp_arr = gp & pp
        support = int(gp.sum())
        pred_count = int(pp.sum())
        tp = int(tp_arr.sum())
        precision = _div(tp, pred_count)
        recall = _div(tp, support)
        f1 = _div(2 * precision * recall, precision + recall)
        entry: dict[str, Any] = {"support": support, "pred_count": pred_count, "tp": tp}
        if idx is not None:
            gp_b = gp[idx].sum(axis=1).astype(float)
            pp_b = pp[idx].sum(axis=1).astype(float)
            tp_b = tp_arr[idx].sum(axis=1).astype(float)
            p_b = _safe_div_arr(tp_b, pp_b)
            r_b = _safe_div_arr(tp_b, gp_b)
            f_b = _f1_arr(p_b, r_b)
            _put(entry, "precision", precision, p_b)
            _put(entry, "recall", recall, r_b)
            _put(entry, "f1", f1, f_b)
            boot_precision.append(p_b)
            boot_recall.append(r_b)
            boot_f1.append(f_b)
        else:
            entry["precision"] = _round(precision)
            entry["recall"] = _round(recall)
            entry["f1"] = _round(f1)
        per_tag[tag] = entry
        tp_total += tp_arr.astype(np.int64)
        pp_total += pp.astype(np.int64)
        gp_total += gp.astype(np.int64)
    result["tags"] = per_tag
    micro_p = _div(tp_total.sum(), pp_total.sum())
    micro_r = _div(tp_total.sum(), gp_total.sum())
    micro_f1 = _div(2 * micro_p * micro_r, micro_p + micro_r)
    macro_p = float(np.mean([entry["precision"] for entry in per_tag.values()])) if per_tag else 0.0
    macro_r = float(np.mean([entry["recall"] for entry in per_tag.values()])) if per_tag else 0.0
    macro_f1 = float(np.mean([entry["f1"] for entry in per_tag.values()])) if per_tag else 0.0
    mp_b: np.ndarray | None = None
    mr_b: np.ndarray | None = None
    mf_b: np.ndarray | None = None
    macro_p_b: np.ndarray | None = None
    macro_r_b: np.ndarray | None = None
    macro_f1_b: np.ndarray | None = None
    if idx is not None and per_tag:
        tp_b_all = tp_total[idx].sum(axis=1).astype(float)
        pp_b_all = pp_total[idx].sum(axis=1).astype(float)
        gp_b_all = gp_total[idx].sum(axis=1).astype(float)
        mp_b = _safe_div_arr(tp_b_all, pp_b_all)
        mr_b = _safe_div_arr(tp_b_all, gp_b_all)
        mf_b = _f1_arr(mp_b, mr_b)
        macro_p_b = np.mean(np.stack(boot_precision, axis=1), axis=1)
        macro_r_b = np.mean(np.stack(boot_recall, axis=1), axis=1)
        macro_f1_b = np.mean(np.stack(boot_f1, axis=1), axis=1)
    _put(result, "micro_precision", micro_p, mp_b)
    _put(result, "micro_recall", micro_r, mr_b)
    _put(result, "micro_f1", micro_f1, mf_b)
    _put(result, "macro_precision", macro_p, macro_p_b)
    _put(result, "macro_recall", macro_r, macro_r_b)
    _put(result, "macro_f1", macro_f1, macro_f1_b)
    return result


def score_extractions(
    pairs: list[tuple[dict[str, Any], dict[str, Any]]],
    *,
    idx: np.ndarray | None,
    missing: list[bool] | None = None,
    field_keys: list[str] | None = None,
    span_lengths: list[int | None] | None = None,
) -> dict[str, Any]:
    n = len(pairs)
    gold_ex = [p[0] if isinstance(p[0], dict) else {} for p in pairs]
    pred_ex = [p[1] if isinstance(p[1], dict) else {} for p in pairs]
    missing_flags = [bool(x) for x in missing] if missing is not None and len(missing) == n else [False] * n
    missing_count = int(sum(1 for flag in missing_flags if flag))
    keys = (
        sorted(set(field_keys))
        if field_keys is not None
        else sorted({k for d in gold_ex + pred_ex for k in d})
    )
    fields: dict[str, Any] = {}
    boot_p: list[np.ndarray] = []
    boot_r: list[np.ndarray] = []
    boot_f: list[np.ndarray] = []
    micro_gp = np.zeros(n, dtype=np.int64)
    micro_pp = np.zeros(n, dtype=np.int64)
    micro_tp = np.zeros(n, dtype=np.int64)
    micro_exact = np.zeros(n, dtype=np.int64)
    for key in keys:
        gp = np.zeros(n, dtype=bool)
        pp = np.zeros(n, dtype=bool)
        tp = np.zeros(n, dtype=bool)
        exact = np.zeros(n, dtype=bool)
        raw_den = np.zeros(n, dtype=bool)
        raw_tp = np.zeros(n, dtype=bool)
        span_den = np.zeros(n, dtype=bool)
        span_tp = np.zeros(n, dtype=bool)
        span_present = np.zeros(n, dtype=bool)
        pred_span_den = np.zeros(n, dtype=bool)
        span_wellformed = np.zeros(n, dtype=bool)
        overlap_den = np.zeros(n, dtype=bool)
        overlap_tp = np.zeros(n, dtype=bool)
        gold_span_invalid = 0
        pred_span_invalid = 0
        reasons: Counter[str] = Counter()
        pred_reasons: Counter[str] = Counter()
        for i in range(n):
            gl = gold_ex[i].get(key)
            pl = pred_ex[i].get(key)
            max_len = (
                span_lengths[i]
                if span_lengths is not None and i < len(span_lengths)
                else None
            )
            g_val = gl.get("value") if isinstance(gl, dict) else None
            p_val = pl.get("value") if isinstance(pl, dict) else None
            g_present = not _is_empty_value(g_val)
            p_present = not _is_empty_value(p_val)
            gp[i] = g_present
            pp[i] = p_present
            same = g_present and p_present and _extract_value_eq(g_val, p_val)
            tp[i] = same
            exact[i] = (not g_present and not p_present) or same
            p_spans = pl.get("spans") if isinstance(pl, dict) else None
            p_valid = _valid_spans(p_spans, max_len)
            if p_present:
                span_present[i] = bool(p_valid)
                if isinstance(p_spans, list) and p_spans:
                    pred_span_den[i] = True
                    span_wellformed[i] = len(p_valid) == len(p_spans)
                    if not span_wellformed[i]:
                        pred_span_invalid += 1
            if g_present and isinstance(gl, dict):
                g_raw = gl.get("raw_text")
                if isinstance(g_raw, str) and g_raw.strip() != "":
                    raw_den[i] = True
                    p_raw = pl.get("raw_text") if isinstance(pl, dict) else None
                    raw_tp[i] = isinstance(p_raw, str) and _norm_ws(p_raw) == _norm_ws(g_raw)
                g_spans = gl.get("spans")
                g_valid = _valid_spans(g_spans, max_len)
                if isinstance(g_spans, list) and g_spans and len(g_valid) != len(g_spans):
                    gold_span_invalid += 1
                if g_valid:
                    span_den[i] = True
                    span_tp[i] = _spans_equal(g_spans, p_spans, max_len)
                    if p_present:
                        overlap_den[i] = True
                        overlap_tp[i] = _spans_overlap(g_spans, p_spans, max_len)
            if not g_present and isinstance(gl, dict):
                reason = gl.get("null_reason")
                if reason in eval_schema.NULL_REASONS:
                    reasons[str(reason)] += 1
            if not p_present and isinstance(pl, dict):
                pred_reason = pl.get("null_reason")
                if pred_reason in eval_schema.NULL_REASONS:
                    pred_reasons[str(pred_reason)] += 1
        support = int(gp.sum())
        pred_count = int(pp.sum())
        tp_count = int(tp.sum())
        precision = _div(tp_count, pred_count)
        recall = _div(tp_count, support)
        f1 = _div(2 * precision * recall, precision + recall)
        exact_rate = _div(int(exact.sum()), n)
        span_present_rate = _div(int(span_present.sum()), pred_count) if pred_count else None
        span_overlap_rate = (
            _div(int(overlap_tp.sum()), int(overlap_den.sum())) if overlap_den.any() else None
        )
        span_wellformed_rate = (
            _div(int(span_wellformed.sum()), int(pred_span_den.sum())) if pred_span_den.any() else None
        )
        entry: dict[str, Any] = {
            "support": support,
            "pred_count": pred_count,
            "tp": tp_count,
            "fp": pred_count - tp_count,
            "fn": support - tp_count,
            "exact_count": int(exact.sum()),
            "missing_prediction_count": missing_count,
            "missing_prediction_rate": _round(_div(missing_count, n)),
            "gold_null_reasons": {reason: int(reasons.get(reason, 0)) for reason in eval_schema.NULL_REASONS},
            "pred_null_reasons": {reason: int(pred_reasons.get(reason, 0)) for reason in eval_schema.NULL_REASONS},
            "gold_span_invalid_count": gold_span_invalid,
            "pred_span_invalid_count": pred_span_invalid,
        }
        if idx is not None:
            gp_b = gp[idx].sum(axis=1).astype(float)
            pp_b = pp[idx].sum(axis=1).astype(float)
            tp_b = tp[idx].sum(axis=1).astype(float)
            p_b = _safe_div_arr(tp_b, pp_b)
            r_b = _safe_div_arr(tp_b, gp_b)
            f_b = _f1_arr(p_b, r_b)
            exact_b = exact[idx].mean(axis=1)
            _put(entry, "precision", precision, p_b)
            _put(entry, "recall", recall, r_b)
            _put(entry, "f1", f1, f_b)
            _put(entry, "exact_match", exact_rate, exact_b)
            _put(entry, "null_rate", 1.0 - _div(pred_count, n), 1.0 - pp[idx].mean(axis=1))
            _put(entry, "coverage", _div(pred_count, n), pp[idx].mean(axis=1))
            raw_d_b = raw_den[idx].sum(axis=1).astype(float)
            raw_t_b = raw_tp[idx].sum(axis=1).astype(float)
            span_d_b = span_den[idx].sum(axis=1).astype(float)
            span_t_b = span_tp[idx].sum(axis=1).astype(float)
            raw_rate = _div(int(raw_tp.sum()), int(raw_den.sum())) if raw_den.any() else None
            span_rate = _div(int(span_tp.sum()), int(span_den.sum())) if span_den.any() else None
            _put(entry, "raw_text_exact_rate", raw_rate, _safe_div_arr(raw_t_b, raw_d_b) if raw_den.any() else None)
            _put(entry, "span_exact_rate", span_rate, _safe_div_arr(span_t_b, span_d_b) if span_den.any() else None)
            if pred_count:
                _put(
                    entry,
                    "span_present_rate",
                    span_present_rate,
                    _safe_div_arr(
                        span_present[idx].sum(axis=1).astype(float),
                        pp[idx].sum(axis=1).astype(float),
                    ),
                )
            else:
                entry["span_present_rate"] = None
            if overlap_den.any():
                overlap_b = _safe_div_arr(
                    overlap_tp[idx].sum(axis=1).astype(float),
                    overlap_den[idx].sum(axis=1).astype(float),
                )
                _put(entry, "span_overlap_rate", span_overlap_rate, overlap_b)
            else:
                entry["span_overlap_rate"] = None
            if pred_span_den.any():
                wellformed_b = _safe_div_arr(
                    span_wellformed[idx].sum(axis=1).astype(float),
                    pred_span_den[idx].sum(axis=1).astype(float),
                )
                _put(entry, "span_wellformed_rate", span_wellformed_rate, wellformed_b)
            else:
                entry["span_wellformed_rate"] = None
            boot_p.append(p_b)
            boot_r.append(r_b)
            boot_f.append(f_b)
        else:
            entry.update(
                {
                    "precision": _round(precision),
                    "recall": _round(recall),
                    "f1": _round(f1),
                    "exact_match": _round(exact_rate),
                    "null_rate": _round(1.0 - _div(pred_count, n)),
                    "coverage": _round(_div(pred_count, n)),
                    "raw_text_exact_rate": _round(
                        _div(int(raw_tp.sum()), int(raw_den.sum())) if raw_den.any() else None
                    ),
                    "span_exact_rate": _round(
                        _div(int(span_tp.sum()), int(span_den.sum())) if span_den.any() else None
                    ),
                    "span_present_rate": _round(span_present_rate),
                    "span_overlap_rate": _round(span_overlap_rate),
                    "span_wellformed_rate": _round(span_wellformed_rate),
                }
            )
        entry["gold_null_rate"] = _round(1.0 - _div(support, n))
        entry["gold_null_reasons"] = {k: v for k, v in entry["gold_null_reasons"].items()}
        fields[key] = entry
        micro_gp += gp.astype(np.int64)
        micro_pp += pp.astype(np.int64)
        micro_tp += tp.astype(np.int64)
        micro_exact += exact.astype(np.int64)

    macro: dict[str, Any] = {}
    if fields:
        for metric in (
            "precision", "recall", "f1", "exact_match", "null_rate", "coverage",
            "span_present_rate", "span_overlap_rate",
            "span_wellformed_rate",
        ):
            values = [entry[metric] for entry in fields.values() if entry.get(metric) is not None]
            macro[metric] = _round(float(np.mean(values))) if values else None
        if idx is not None and boot_p:
            macro["precision_ci_95"] = _ci(np.mean(np.stack(boot_p, axis=1), axis=1))
            macro["recall_ci_95"] = _ci(np.mean(np.stack(boot_r, axis=1), axis=1))
            macro["f1_ci_95"] = _ci(np.mean(np.stack(boot_f, axis=1), axis=1))
    micro: dict[str, Any] = {}
    if fields:
        if idx is not None:
            gp_b = micro_gp[idx].sum(axis=1).astype(float)
            pp_b = micro_pp[idx].sum(axis=1).astype(float)
            tp_b = micro_tp[idx].sum(axis=1).astype(float)
            p_b = _safe_div_arr(tp_b, pp_b)
            r_b = _safe_div_arr(tp_b, gp_b)
            f_b = _f1_arr(p_b, r_b)
            exact_b = micro_exact[idx].mean(axis=1) / len(fields)
            _put(micro, "precision", _div(micro_tp.sum(), micro_pp.sum()), p_b)
            _put(micro, "recall", _div(micro_tp.sum(), micro_gp.sum()), r_b)
            _put(micro, "f1", _div(2 * _div(micro_tp.sum(), micro_pp.sum()) * _div(micro_tp.sum(), micro_gp.sum()), _div(micro_tp.sum(), micro_pp.sum()) + _div(micro_tp.sum(), micro_gp.sum())), f_b)
            _put(micro, "exact_match", _div(micro_exact.sum(), n * len(fields)), exact_b)
        else:
            mp = _div(micro_tp.sum(), micro_pp.sum())
            mr = _div(micro_tp.sum(), micro_gp.sum())
            micro["precision"] = _round(mp)
            micro["recall"] = _round(mr)
            micro["f1"] = _round(_div(2 * mp * mr, mp + mr))
            micro["exact_match"] = _round(_div(micro_exact.sum(), n * len(fields)))
        micro["n_fields"] = len(fields)
        micro["missing_prediction_count"] = missing_count
    return {"n": n, "fields": fields, "macro": macro, "micro": micro}

def score_text(
    pairs: list[tuple[str, str | None]],
    *,
    idx: np.ndarray | None,
) -> dict[str, Any]:
    n = len(pairs)
    exact = np.zeros(n, dtype=bool)
    norm_exact = np.zeros(n, dtype=bool)
    char_p = np.zeros(n, dtype=float)
    char_r = np.zeros(n, dtype=float)
    char_f = np.zeros(n, dtype=float)
    pred_missing = np.zeros(n, dtype=bool)
    gold_chars = 0
    for i, (gold, pred) in enumerate(pairs):
        pred_text = pred if isinstance(pred, str) else None
        if pred_text is None:
            pred_missing[i] = True
            pred_text = ""
        exact[i] = pred is not None and pred == gold
        norm_exact[i] = pred is not None and _norm_ws(pred) == _norm_ws(gold)
        cg = Counter(gold)
        cp = Counter(pred_text)
        tp = sum((cg & cp).values())
        total_g = sum(cg.values())
        total_p = sum(cp.values())
        char_p[i] = _div(tp, total_p)
        char_r[i] = _div(tp, total_g)
        char_f[i] = _div(2 * char_p[i] * char_r[i], char_p[i] + char_r[i])
        gold_chars += total_g
    result: dict[str, Any] = {"n": n, "gold_chars": gold_chars}
    if idx is not None:
        _put(result, "exact_match", float(exact.mean()) if n else 0.0, exact[idx].mean(axis=1))
        _put(result, "normalized_exact_match", float(norm_exact.mean()) if n else 0.0, norm_exact[idx].mean(axis=1))
        _put(result, "char_precision_macro", float(char_p.mean()) if n else 0.0, char_p[idx].mean(axis=1))
        _put(result, "char_recall_macro", float(char_r.mean()) if n else 0.0, char_r[idx].mean(axis=1))
        _put(result, "char_f1_macro", float(char_f.mean()) if n else 0.0, char_f[idx].mean(axis=1))
        _put(result, "null_rate", float(pred_missing.mean()) if n else 0.0, pred_missing[idx].mean(axis=1))
        _put(
            result,
            "coverage",
            1.0 - (float(pred_missing.mean()) if n else 0.0),
            1.0 - pred_missing[idx].mean(axis=1),
        )
    else:
        result.update(
            {
                "exact_match": _round(float(exact.mean()) if n else 0.0),
                "normalized_exact_match": _round(float(norm_exact.mean()) if n else 0.0),
                "char_precision_macro": _round(float(char_p.mean()) if n else 0.0),
                "char_recall_macro": _round(float(char_r.mean()) if n else 0.0),
                "char_f1_macro": _round(float(char_f.mean()) if n else 0.0),
                "null_rate": _round(float(pred_missing.mean()) if n else 0.0),
                "coverage": _round(1.0 - (float(pred_missing.mean()) if n else 0.0)),
            }
        )
    result["gold_chars"] = gold_chars
    return result


def score_relevance(
    pairs: list[tuple[int, Any]],
    *,
    idx: np.ndarray | None,
    tolerance: int = DEFAULT_TOLERANCE,
) -> dict[str, Any]:
    n = len(pairs)
    gold_vals = np.array([float(p[0]) for p in pairs], dtype=float)
    pred_vals = np.full(n, np.nan, dtype=float)
    for i, (_, pred) in enumerate(pairs):
        if isinstance(pred, (int, float)) and not isinstance(pred, bool) and math.isfinite(float(pred)):
            pred_vals[i] = float(pred)
    both = ~np.isnan(pred_vals)
    diff = np.abs(gold_vals - np.where(both, pred_vals, 0.0))
    exact = both & (diff == 0)
    within = both & (diff <= float(tolerance))
    err_present = np.where(both, diff, 0.0)
    err_all = np.where(both, diff, MAE_MISSING_PENALTY)
    result: dict[str, Any] = {
        "n": n,
        "tolerance": tolerance,
        "mae_missing_policy": "missing_prediction_penalized_as_100",
        "mae_missing_penalty": MAE_MISSING_PENALTY,
        "mae_non_null_count": int(both.sum()),
        "mae_missing_count": int((~both).sum()),
    }
    if idx is not None:
        _put(result, "exact_match", float(exact.mean()) if n else 0.0, exact[idx].mean(axis=1))
        _put(result, "within_tolerance", float(within.mean()) if n else 0.0, within[idx].mean(axis=1))
        _put(result, "mae", _div(err_all.sum(), n) if n else None, err_all[idx].mean(axis=1))
        both_b = both[idx].sum(axis=1).astype(float)
        err_b = err_present[idx].sum(axis=1)
        _put(
            result,
            "mae_non_null",
            _div(err_present.sum(), both.sum()) if both.any() else None,
            _safe_div_arr(err_b, both_b) if both.any() else None,
        )
        _put(result, "null_rate", float((~both).mean()) if n else 0.0, (~both)[idx].mean(axis=1))
        _put(result, "coverage", float(both.mean()) if n else 0.0, both[idx].mean(axis=1))
    else:
        result.update(
            {
                "exact_match": _round(float(exact.mean()) if n else 0.0),
                "within_tolerance": _round(float(within.mean()) if n else 0.0),
                "mae": _round(_div(err_all.sum(), n) if n else None),
                "mae_non_null": _round(_div(err_present.sum(), both.sum()) if both.any() else None),
                "null_rate": _round(float((~both).mean()) if n else 0.0),
                "coverage": _round(float(both.mean()) if n else 0.0),
            }
        )
    result["gold_null_rate"] = 0.0
    band_pairs: list[tuple[Any, Any]] = []
    for i, (gold, _pred) in enumerate(pairs):
        pred_val = None if np.isnan(pred_vals[i]) else int(round(pred_vals[i]))
        band_pairs.append((_band_of_relevance(int(gold)), _band_of_relevance(pred_val) if pred_val is not None else None))
    result["bands"] = score_classification(band_pairs, idx=idx)
    return result


def score_records(
    gold_records: list[dict[str, Any]],
    predictions: dict[str, dict[str, Any]],
    *,
    bootstrap: int = DEFAULT_BOOTSTRAP,
    seed: int = DEFAULT_SEED,
    tolerance: int = DEFAULT_TOLERANCE,
    extraction_missing_ids: set[str] | None = None,
    field_keys: list[str] | None = None,
    span_lengths_by_id: dict[str, int] | None = None,
) -> dict[str, Any]:
    if bootstrap < 0:
        raise ScoreError("bootstrap 必须 >= 0")
    n = len(gold_records)
    pred_payloads: list[dict[str, Any]] = []
    missing = 0
    extraction_missing: list[bool] = []
    for rec in gold_records:
        pred = predictions.get(rec["record_id"])
        if pred is None:
            pred = predictions.get(rec["article_hash"])
        if pred is None:
            missing += 1
            pred = {}
        pred_payloads.append(pred)
        extraction_missing.append(bool(extraction_missing_ids and rec["record_id"] in extraction_missing_ids))
    if bootstrap > 0:
        rng = np.random.default_rng(seed)
        idx: np.ndarray | None = rng.integers(0, n, size=(bootstrap, n))
    else:
        idx = None

    classification_pairs: dict[str, list[tuple[Any, Any]]] = {field: [] for field in CLASSIFICATION_FIELDS}
    tag_pairs: list[tuple[list[str], list[str]]] = []
    extraction_pairs: list[tuple[dict[str, Any], dict[str, Any]]] = []
    extraction_span_lengths: list[int | None] = [
        span_lengths_by_id.get(str(rec.get("record_id"))) if span_lengths_by_id is not None else None
        for rec in gold_records
    ]
    text_pairs: list[tuple[str, str | None]] = []
    relevance_pairs: list[tuple[int, Any]] = []
    for rec, pred, ex_missing in zip(gold_records, pred_payloads, extraction_missing, strict=False):
        gold = rec["gold"]
        for field in CLASSIFICATION_FIELDS:
            classification_pairs[field].append((gold.get(field), pred.get(field)))
        gold_tags = [t for t in (gold.get("tags") or []) if isinstance(t, str)]
        pred_tags = [t for t in (pred.get("tags") or []) if isinstance(t, str)] if isinstance(pred.get("tags"), list) else []
        tag_pairs.append((gold_tags, pred_tags))
        g_ex_raw = gold.get("extractions")
        p_ex_raw = pred.get("extractions")
        g_ex: dict[str, Any] = g_ex_raw if isinstance(g_ex_raw, dict) else {}
        p_ex: dict[str, Any] = {} if ex_missing else (p_ex_raw if isinstance(p_ex_raw, dict) else {})
        extraction_pairs.append((g_ex, p_ex))
        text_pairs.append((str(gold.get("clean_body", "")), pred.get("clean_body") if isinstance(pred.get("clean_body"), str) else None))
        relevance_pairs.append((int(gold.get("relevance", 0)), pred.get("relevance")))

    result: dict[str, Any] = {
        "schema_version": eval_schema.SCHEMA_VERSION,
        "dataset": {
            "n_scored": n,
            "n_missing_predictions": missing,
            "n_missing_extraction_predictions": int(sum(1 for flag in extraction_missing if flag)),
            "span_validity_checked": span_lengths_by_id is not None,
        },
        "bootstrap": {"samples": bootstrap, "seed": seed, "ci_level": CI_LEVEL},
        "fields": {
            "classification": {
                field: score_classification(classification_pairs[field], idx=idx)
                for field in CLASSIFICATION_FIELDS
            },
            "tags": score_tags(tag_pairs, idx=idx),
            "extraction": score_extractions(
                extraction_pairs,
                idx=idx,
                missing=extraction_missing,
                field_keys=field_keys,
                span_lengths=extraction_span_lengths,
            ),
            "text": {"clean_body": score_text(text_pairs, idx=idx)},
            "numeric": {"relevance": score_relevance(relevance_pairs, idx=idx, tolerance=tolerance)},
        },
    }
    return result


def _slice_key(record: dict[str, Any], dimension: str) -> str:
    stratum_raw = record.get("stratum")
    stratum: dict[str, Any] = stratum_raw if isinstance(stratum_raw, dict) else {}
    gold_raw = record.get("gold")
    gold: dict[str, Any] = gold_raw if isinstance(gold_raw, dict) else {}
    if dimension == "source":
        return str(record.get("source_id") or stratum.get("source") or "unknown")
    if dimension == "length_bucket":
        return str(stratum.get("length_bucket") or "unknown")
    if dimension == "category":
        return str(gold.get("category") or stratum.get("category") or "unknown")
    return "unknown"


def score_slices(
    gold_records: list[dict[str, Any]],
    predictions: dict[str, dict[str, Any]],
    *,
    bootstrap: int = DEFAULT_BOOTSTRAP,
    seed: int = DEFAULT_SEED,
    tolerance: int = DEFAULT_TOLERANCE,
    extraction_missing_ids: set[str] | None = None,
    field_keys: list[str] | None = None,
    span_lengths_by_id: dict[str, int] | None = None,
) -> dict[str, dict[str, Any]]:
    """按来源/正文长度/类别分组的抽取切片；每切片带与总体一致的 bootstrap CI。"""
    if not gold_records:
        return {}
    slice_bootstrap = bootstrap
    out: dict[str, dict[str, Any]] = {}
    for dimension in ("source", "length_bucket", "category"):
        grouped: dict[str, list[dict[str, Any]]] = {}
        for record in gold_records:
            grouped.setdefault(_slice_key(record, dimension), []).append(record)
        buckets: dict[str, Any] = {}
        for key in sorted(grouped):
            group_records = grouped[key]
            if not group_records:
                continue
            scored = score_records(
                group_records,
                predictions,
                bootstrap=slice_bootstrap,
                seed=seed,
                tolerance=tolerance,
                extraction_missing_ids=extraction_missing_ids,
                field_keys=field_keys,
                span_lengths_by_id=span_lengths_by_id,
            )
            buckets[key] = {
                "n": len(group_records),
                "n_missing_extraction_predictions": scored["dataset"]["n_missing_extraction_predictions"],
                "extraction": scored["fields"]["extraction"],
            }
        out[dimension] = buckets
    return out


def score_eval(
    gold_path: Path,
    pred_path: Path,
    *,
    split: str = DEFAULT_SPLIT,
    include_unfrozen: bool = False,
    bootstrap: int = DEFAULT_BOOTSTRAP,
    seed: int = DEFAULT_SEED,
    tolerance: int = DEFAULT_TOLERANCE,
    extract_results_path: Path | None = None,
    slice_bootstrap: int | None = None,
    span_lengths_path: Path | None = None,
    allow_missing_schema_version: bool = False,
) -> dict[str, Any]:
    gold_records, load_stats = _load_gold_records(gold_path, split=split, include_unfrozen=include_unfrozen)
    predictions = _load_predictions(pred_path, allow_missing_schema_version=allow_missing_schema_version)
    span_lengths_by_id: dict[str, int] | None = None
    if span_lengths_path is not None:
        span_lengths_by_id = _load_span_lengths(span_lengths_path)
    missing_extraction_ids: set[str] = set()
    status_counts: Counter[str] = Counter()
    if extract_results_path is not None:
        status_map = _load_extract_status(extract_results_path)
        for rec in gold_records:
            info = status_map.get(str(rec.get("article_hash") or ""))
            if info is None:
                status_counts["no_extract_record"] += 1
                continue
            label = info["status"] + (f":{info['error_category']}" if info["error_category"] else "")
            status_counts[label] += 1
            if info["status"] == "failure" and info["error_category"] == "timeout":
                missing_extraction_ids.add(str(rec["record_id"]))
    result = score_records(
        gold_records,
        predictions,
        bootstrap=bootstrap,
        seed=seed,
        tolerance=tolerance,
        extraction_missing_ids=missing_extraction_ids,
        span_lengths_by_id=span_lengths_by_id,
    )
    if extract_results_path is not None:
        result["dataset"]["extract_status_counts"] = dict(sorted(status_counts.items()))
        result["dataset"]["extraction_missing_policy"] = (
            "extract timeout 记录按缺失预测处理：整条 extraction 置空参与评分（不删除记录），"
            "并在每字段 missing_prediction_count 中计数"
        )
    if span_lengths_path is not None:
        missing_lengths = [
            str(rec.get("record_id"))
            for rec in gold_records
            if str(rec.get("record_id")) not in (span_lengths_by_id or {})
        ]
        result["dataset"]["span_lengths_records"] = len(span_lengths_by_id or {})
        result["dataset"]["span_lengths_missing_records"] = len(missing_lengths)
    effective_slice_bootstrap = bootstrap if slice_bootstrap is None else slice_bootstrap
    if effective_slice_bootstrap < 0:
        raise ScoreError("slice_bootstrap 必须 >= 0")
    overall_field_keys = list(result["fields"]["extraction"]["fields"].keys())
    result["slices"] = score_slices(
        gold_records,
        predictions,
        bootstrap=effective_slice_bootstrap,
        seed=seed,
        tolerance=tolerance,
        extraction_missing_ids=missing_extraction_ids,
        field_keys=overall_field_keys,
        span_lengths_by_id=span_lengths_by_id,
    )
    result["slices_bootstrap"] = {"samples": effective_slice_bootstrap, "seed": seed, "ci_level": CI_LEVEL}
    result["dataset"].update(load_stats)
    result["dataset"]["split_filter"] = split
    result["dataset"]["final_report_eligible"] = split == "test" and not include_unfrozen
    result["dataset"]["split_policy"] = "final_metrics_only_on_frozen_test"
    if split != "test":
        result["dataset"]["warning"] = (
            f"当前 split={split}，不是冻结 test 最终报告口径；仅用于诊断/调参"
        )
    elif include_unfrozen:
        result["dataset"]["warning"] = "包含 gold_frozen=false 试标记录，不得作为最终报告"
    result["dataset"]["include_unfrozen"] = bool(include_unfrozen)
    return result


def _fmt(value: Any, ci: Any = None) -> str:
    if value is None:
        return "—"
    text = f"{float(value):.4f}" if isinstance(value, (int, float)) and not isinstance(value, bool) else str(value)
    if isinstance(ci, list) and len(ci) == 2:
        text += f" [{float(ci[0]):.4f}, {float(ci[1]):.4f}]"
    return text


def _render_confusion(cm: dict[str, dict[str, int]], labels: list[str]) -> list[str]:
    lines = ["| gold \\ pred | " + " | ".join(labels) + " |", "| --- | " + " | ".join("---" for _ in labels) + " |"]
    for gold in labels:
        row = [str(cm.get(gold, {}).get(pred, 0)) for pred in labels]
        lines.append(f"| {gold} | " + " | ".join(row) + " |")
    return lines


def render_markdown(result: dict[str, Any]) -> str:
    lines: list[str] = []
    lines.append("# 质量评测报告")
    lines.append("")
    ds = result.get("dataset", {})
    boot = result.get("bootstrap", {})
    lines.append(
        f"- schema: {result.get('schema_version')}；评分记录 {ds.get('n_scored')} 条；"
        f"缺失预测 {ds.get('n_missing_predictions')} 条；split={ds.get('split_filter')}；"
        f"pending_gold={ds.get('n_pending_gold_skipped')}；unfrozen={ds.get('n_unfrozen_skipped')}"
    )
    if "n_missing_extraction_predictions" in ds:
        lines.append(
            f"- 抽取缺失口径: n_missing_extraction_predictions={ds.get('n_missing_extraction_predictions')}；"
            f"extract_status_counts={ds.get('extract_status_counts') or {}}；"
            f"policy={ds.get('extraction_missing_policy') or '未提供 extract 状态文件'}"
        )
    lines.append(
        f"- 最终报告口径: final_report_eligible={ds.get('final_report_eligible')}；"
        f"split_policy={ds.get('split_policy')}；warning={ds.get('warning') or '无'}"
    )
    lines.append(
        f"- bootstrap: {boot.get('samples')} 次，seed={boot.get('seed')}，95% 百分位置信区间；"
        "缺失预测按空值参与评分；分母为 0 的指标记 0。"
    )
    if "span_validity_checked" in ds:
        lines.append(
            f"- span 边界校验: checked={ds.get('span_validity_checked')}；"
            f"records_with_length={ds.get('span_lengths_records', 0)}；"
            f"missing_lengths={ds.get('span_lengths_missing_records', 0)}（0<=start<end<=len）"
        )
    lines.append("")
    lines.append("## 分类字段（category / industry / value_band）")
    lines.append("")
    lines.append("| 字段 | exact/accuracy | macro F1 | macro P | macro R | micro F1 | 空值率 | 覆盖率 |")
    lines.append("| --- | --- | --- | --- | --- | --- | --- | --- |")
    classification = result.get("fields", {}).get("classification", {})
    for field, data in classification.items():
        lines.append(
            "| "
            + " | ".join(
                [
                    field,
                    _fmt(data.get("accuracy"), data.get("accuracy_ci_95")),
                    _fmt(data.get("macro_f1"), data.get("macro_f1_ci_95")),
                    _fmt(data.get("macro_precision"), data.get("macro_precision_ci_95")),
                    _fmt(data.get("macro_recall"), data.get("macro_recall_ci_95")),
                    _fmt(data.get("micro_f1"), data.get("micro_f1_ci_95")),
                    _fmt(data.get("null_rate"), data.get("null_rate_ci_95")),
                    _fmt(data.get("coverage"), data.get("coverage_ci_95")),
                ]
            )
            + " |"
        )
    lines.append("")
    for field, data in classification.items():
        lines.append(f"### {field} 每类指标")
        lines.append("")
        lines.append("| 类别 | support | pred | precision | recall | F1 |")
        lines.append("| --- | --- | --- | --- | --- | --- |")
        for name, entry in data.get("classes", {}).items():
            lines.append(
                "| "
                + " | ".join(
                    [
                        name,
                        str(entry.get("support")),
                        str(entry.get("pred_count")),
                        _fmt(entry.get("precision"), entry.get("precision_ci_95")),
                        _fmt(entry.get("recall"), entry.get("recall_ci_95")),
                        _fmt(entry.get("f1"), entry.get("f1_ci_95")),
                    ]
                )
                + " |"
            )
        lines.append("")
        lines.append(f"#### {field} 混淆矩阵")
        lines.append("")
        lines.extend(_render_confusion(data.get("confusion_matrix", {}), data.get("labels", [])))
        lines.append("")

    tags = result.get("fields", {}).get("tags", {})
    lines.append("## 多标签 tags")
    lines.append("")
    lines.append("| 指标 | 数值 |")
    lines.append("| --- | --- |")
    for name in ("exact_match", "micro_precision", "micro_recall", "micro_f1", "macro_precision", "macro_recall", "macro_f1", "null_rate", "coverage"):
        lines.append(f"| {name} | {_fmt(tags.get(name), tags.get(name + '_ci_95'))} |")
    lines.append("")
    if tags.get("tags"):
        lines.append("| 标签 | support | pred | precision | recall | F1 |")
        lines.append("| --- | --- | --- | --- | --- | --- |")
        for tag, entry in tags.get("tags", {}).items():
            lines.append(
                "| "
                + " | ".join(
                    [
                        tag,
                        str(entry.get("support")),
                        str(entry.get("pred_count")),
                        _fmt(entry.get("precision"), entry.get("precision_ci_95")),
                        _fmt(entry.get("recall"), entry.get("recall_ci_95")),
                        _fmt(entry.get("f1"), entry.get("f1_ci_95")),
                    ]
                )
                + " |"
            )
        lines.append("")

    extraction = result.get("fields", {}).get("extraction", {})
    lines.append("## 抽取字段（<schema_id>.<field>）")
    lines.append("")
    macro = extraction.get("macro", {})
    micro = extraction.get("micro", {})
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
    if extraction.get("fields"):
        lines.append("| 字段 | support | pred | P | R | F1 | exact | 空值率 | 覆盖率 | raw精确 | span精确 | span存在率 | span重叠率 | gold span异常 | pred span异常 | 超时缺失 | gold空值原因 |")
        lines.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
        for key, entry in extraction.get("fields", {}).items():
            reasons = ", ".join(f"{k}={v}" for k, v in entry.get("gold_null_reasons", {}).items() if v)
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
                        _fmt(entry.get("raw_text_exact_rate"), entry.get("raw_text_exact_rate_ci_95")),
                        _fmt(entry.get("span_exact_rate"), entry.get("span_exact_rate_ci_95")),
                        _fmt(entry.get("span_present_rate"), entry.get("span_present_rate_ci_95")),
                        _fmt(entry.get("span_overlap_rate"), entry.get("span_overlap_rate_ci_95")),
                        str(entry.get("gold_span_invalid_count", 0)),
                        str(entry.get("pred_span_invalid_count", 0)),
                        str(entry.get("missing_prediction_count", 0)),
                        reasons or "—",
                    ]
                )
                + " |"
            )
        lines.append("")

    slices = result.get("slices", {})
    if slices:
        slice_boot = result.get("slices_bootstrap", {})
        lines.append("## 抽取误差切片（来源 / 类别 / 正文长度）")
        lines.append("")
        lines.append(
            f"- 每个切片独立 bootstrap（{slice_boot.get('samples')} 次，seed={slice_boot.get('seed')}，95% CI）；"
            "所有切片与总体使用相同的 54 字段集合（不随切片预测字段并集变化）；"
            "完整逐字段切片指标（P/R/F1/exact/coverage/CI/空值原因）见 JSON 的 slices.<维度>.<值>.extraction.fields。"
        )
        lines.append("")
        for dimension, title in (
            ("source", "按来源（去标识 source_id）"),
            ("length_bucket", "按正文长度"),
            ("category", "按类别"),
        ):
            bucket_data = slices.get(dimension) or {}
            if not bucket_data:
                continue
            lines.append(f"### {title}")
            lines.append("")
            lines.append("| 切片 | n | macro P | macro R | macro F1 | micro F1 | exact | coverage | 超时缺失 |")
            lines.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
            for slice_key in sorted(bucket_data):
                item = bucket_data[slice_key]
                ex = item.get("extraction", {})
                m = ex.get("macro", {})
                mi = ex.get("micro", {})
                lines.append(
                    "| "
                    + " | ".join(
                        [
                            str(slice_key),
                            str(item.get("n")),
                            _fmt(m.get("precision"), m.get("precision_ci_95")),
                            _fmt(m.get("recall"), m.get("recall_ci_95")),
                            _fmt(m.get("f1"), m.get("f1_ci_95")),
                            _fmt(mi.get("f1"), mi.get("f1_ci_95")),
                            _fmt(mi.get("exact_match"), mi.get("exact_match_ci_95")),
                            _fmt(m.get("coverage")),
                            str(item.get("n_missing_extraction_predictions", 0)),
                        ]
                    )
                    + " |"
                )
            lines.append("")
        length_slices = slices.get("length_bucket") or {}
        if length_slices:
            buckets = sorted(length_slices)
            lines.append("### 长度切片逐字段 F1")
            lines.append("")
            lines.append("| 字段 | " + " | ".join(f"{bucket} F1 (n/p)" for bucket in buckets) + " |")
            lines.append("| --- | " + " | ".join("---" for _ in buckets) + " |")
            all_fields = sorted(
                {
                    field_name
                    for item in length_slices.values()
                    for field_name in (item.get("extraction", {}).get("fields") or {})
                }
            )
            for field_name in all_fields:
                cells = [field_name]
                for bucket in buckets:
                    entry = ((length_slices[bucket].get("extraction", {}).get("fields") or {}).get(field_name) or {})
                    cells.append(
                        f"{_fmt(entry.get('f1'), entry.get('f1_ci_95'))} "
                        f"({entry.get('support', 0)}/{entry.get('pred_count', 0)})"
                    )
                lines.append("| " + " | ".join(cells) + " |")
            lines.append("")

    text = result.get("fields", {}).get("text", {}).get("clean_body", {})
    lines.append("## 清洗正文 clean_body")
    lines.append("")
    lines.append("| 指标 | 数值 |")
    lines.append("| --- | --- |")
    for name in ("exact_match", "normalized_exact_match", "char_precision_macro", "char_recall_macro", "char_f1_macro", "null_rate", "coverage"):
        lines.append(f"| {name} | {_fmt(text.get(name), text.get(name + '_ci_95'))} |")
    lines.append("")

    numeric = result.get("fields", {}).get("numeric", {}).get("relevance", {})
    lines.append("## 数值相关性 relevance（0-100）")
    lines.append("")
    lines.append(
        f"- MAE 口径: {numeric.get('mae_missing_policy')}（缺失预测按 "
        f"{numeric.get('mae_missing_penalty')} 计惩罚）；"
        f"mae_non_null 仅统计非空预测（count={numeric.get('mae_non_null_count')}，"
        f"missing={numeric.get('mae_missing_count')}）；coverage 见下表。"
    )
    lines.append("")
    lines.append("| 指标 | 数值 |")
    lines.append("| --- | --- |")
    for name in ("exact_match", "within_tolerance", "mae", "null_rate", "coverage"):
        lines.append(f"| {name} | {_fmt(numeric.get(name), numeric.get(name + '_ci_95'))} |")
    lines.append(f"| mae_non_null | {_fmt(numeric.get('mae_non_null'), numeric.get('mae_non_null_ci_95'))} |")
    lines.append(f"| mae_non_null_count | {numeric.get('mae_non_null_count')} |")
    lines.append(f"| mae_missing_count | {numeric.get('mae_missing_count')} |")
    lines.append(f"| tolerance | {numeric.get('tolerance')} |")
    lines.append("")
    bands = numeric.get("bands", {})
    if bands:
        lines.append("### relevance 分档混淆矩阵")
        lines.append("")
        lines.append("| 分档 accuracy | macro F1 |")
        lines.append("| --- | --- |")
        lines.append(
            f"| {_fmt(bands.get('accuracy'), bands.get('accuracy_ci_95'))} | "
            f"{_fmt(bands.get('macro_f1'), bands.get('macro_f1_ci_95'))} |"
        )
        lines.append("")
        lines.extend(_render_confusion(bands.get("confusion_matrix", {}), bands.get("labels", [])))
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="离线质量评分（金标准 vs 模型预测）")
    parser.add_argument("--gold", required=True, help="冻结金标准 JSONL（gold-1 schema）")
    parser.add_argument("--pred", required=True, help="预测 JSONL：{record_id/article_hash, predictions}")
    parser.add_argument("--out-json", default="", help="输出 JSON 报告路径")
    parser.add_argument("--out-md", default="", help="输出 Markdown 报告路径")
    parser.add_argument(
        "--split",
        default=DEFAULT_SPLIT,
        help="只评分某个 split（train/dev/test/all）；默认 test；all 仅作诊断，不作为最终报告",
    )
    parser.add_argument("--include-unfrozen", action="store_true", help="试标用：纳入 gold_frozen=false 的记录")
    parser.add_argument("--bootstrap", type=int, default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--tolerance", type=int, default=DEFAULT_TOLERANCE, help="relevance 容差（默认 ±10）")
    parser.add_argument(
        "--extract-results",
        default="",
        help="可选：冻结 baseline results.jsonl，用于按 article_hash 识别 extract timeout（计缺失预测）",
    )
    parser.add_argument(
        "--slice-bootstrap",
        type=int,
        default=None,
        help="切片 bootstrap 次数（默认与 --bootstrap 相同；0 表示关闭切片 CI）",
    )
    parser.add_argument(
        "--span-lengths",
        default="",
        help="可选 JSON：record_id -> 文本码点长度，用于校验 span 0<=start<end<=len",
    )
    parser.add_argument(
        "--allow-missing-schema-version",
        action="store_true",
        help="兼容旧预测产物：允许预测行缺 schema_version（默认强制要求 gold-1）",
    )
    args = parser.parse_args(argv)
    try:
        result = score_eval(
            Path(args.gold),
            Path(args.pred),
            split=args.split,
            include_unfrozen=args.include_unfrozen,
            bootstrap=args.bootstrap,
            seed=args.seed,
            tolerance=args.tolerance,
            extract_results_path=Path(args.extract_results) if args.extract_results else None,
            slice_bootstrap=args.slice_bootstrap,
            span_lengths_path=Path(args.span_lengths) if args.span_lengths else None,
            allow_missing_schema_version=args.allow_missing_schema_version,
        )
    except (ScoreError, eval_schema.SchemaValidationError, OSError) as exc:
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
        categories = result["fields"]["classification"]
        print(
            json.dumps(
                {
                    "n_scored": result["dataset"]["n_scored"],
                    "split_filter": result["dataset"]["split_filter"],
                    "final_report_eligible": result["dataset"]["final_report_eligible"],
                    "category_accuracy": categories["category"].get("accuracy"),
                    "category_macro_f1": categories["category"].get("macro_f1"),
                    "extraction_macro_f1": result["fields"]["extraction"].get("macro", {}).get("f1"),
                    "out_json": args.out_json or None,
                    "out_md": args.out_md or None,
                },
                ensure_ascii=False,
            )
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
