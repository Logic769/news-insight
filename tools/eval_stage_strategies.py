"""WP6 offline stage-strategy evaluator.

Reads WP1 gold-1 JSONL (fixtures/eval/schema.json) and one or more prediction
JSONL files, then reports per-stage metrics for category, industry, relevance,
tags and value, including confusion matrices, ranking metrics, slices and
bootstrap 95% confidence intervals. Outputs are aggregate and redacted (no
article body, title, URL, prompt or per-record prediction is emitted).

When --gold is omitted, a small synthetic self-test runs with
acceptance_eligible=false; it never represents the 500+ human blind-labelled
gold set or the specification acceptance threshold.

Usage:
    python tools/eval_stage_strategies.py --gold .local/eval/gold.frozen.jsonl \
      --baseline-pred .local/eval/llm.jsonl \
      --candidate-pred rules=.local/eval/rules.jsonl \
      --out-json .local/eval/wp6.json --out-md .local/eval/wp6.md
    python tools/eval_stage_strategies.py --out-json .local/eval/wp6-synthetic.json
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import math
import re
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
for _p in (str(ROOT), str(Path(__file__).resolve().parent)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import eval_schema  # noqa: E402

from app import valuation  # noqa: E402

TOOL_VERSION = 1
DEFAULT_BOOTSTRAP = 1000
DEFAULT_SEED = 20261230
CI_LEVEL = 0.95
NULL_CLASS = "<null>"
MISSING_PREDICTION_CLASS = "<missing>"
MISSING_PENALTY = 100.0
VALUE_BAND_ORDINAL = {"low": 0, "medium": 1, "high": 2}
ACCEPT_MIN_SAMPLES = 500
ACCEPT_MIN_SOURCES = 50
ACCEPT_MIN_PER_LAYER = 10
ACCEPT_MIN_PER_SOURCE = 10
STRATUM_DIMENSIONS = ("category", "length_bucket", "html_noise", "content_quality")
EXPECTED_STRATA = {
    "category": (
        "project_application", "industry_policy", "talent_application",
        "enterprise_certification", "funding_subsidy", "other",
    ),
    "length_bucket": ("short", "medium", "long"),
    "html_noise": ("low", "medium", "high"),
    "content_quality": ("clean", "noisy", "partial"),
}
SLICE_DIMENSIONS = (
    "category", "source", "length", "date", "html_quality", "content_quality", "industry",
)


class EvalError(ValueError):
    """Invalid input or CLI arguments."""


def _num(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _r(value: Any, digits: int = 6) -> float | None:
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number):
        return None
    return round(number, digits)


def _metric(value: Any, boot: Any = None) -> dict[str, Any]:
    val = _r(value)
    low = high = None
    if val is not None and boot is not None:
        arr = np.asarray(boot, dtype=float)
        arr = arr[np.isfinite(arr)]
        if arr.size:
            low, high = np.percentile(arr, [(1 - CI_LEVEL) / 2 * 100, (1 + CI_LEVEL) / 2 * 100])
    return {"value": val, "ci_low": _r(low), "ci_high": _r(high)}


def _boot_indices(n: int, boot: int, seed: int) -> np.ndarray | None:
    if boot <= 0 or n <= 0:
        return None
    rng = np.random.default_rng(seed)
    return rng.integers(0, n, size=(boot, n))


def _training_indices(idx: np.ndarray | None, b: int) -> np.ndarray | None:
    return idx[b] if idx is not None else None


def _safe_div(num: float, den: float) -> float:
    return float(num) / float(den) if den else 0.0


def _cm_stats(cm: np.ndarray) -> dict[str, Any]:
    tp = np.diag(cm).astype(float)
    support = cm.sum(axis=1).astype(float)
    pred_count = cm.sum(axis=0).astype(float)
    fp = pred_count - tp
    fn = support - tp
    precision = np.where((tp + fp) > 0, tp / np.maximum(tp + fp, 1e-12), 0.0)
    recall = np.where((tp + fn) > 0, tp / np.maximum(tp + fn, 1e-12), 0.0)
    f1 = np.where((precision + recall) > 0, 2 * precision * recall / np.maximum(precision + recall, 1e-12), 0.0)
    total = float(cm.sum())
    return {
        "accuracy": _safe_div(float(np.trace(cm)), total),
        "macro_precision": float(precision.mean()) if precision.size else 0.0,
        "macro_recall": float(recall.mean()) if recall.size else 0.0,
        "macro_f1": float(f1.mean()) if f1.size else 0.0,
        "micro_precision": _safe_div(float(tp.sum()), float(pred_count.sum())),
        "micro_recall": _safe_div(float(tp.sum()), float(support.sum())),
        "micro_f1": _safe_div(2 * float(tp.sum()), float(support.sum()) + float(pred_count.sum())),
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "support": support,
        "pred_count": pred_count,
        "tp": tp,
        "fp": fp,
        "fn": fn,
    }


def classification_metrics(
    gold: Sequence[Any],
    pred: Sequence[Any],
    present: Sequence[bool],
    *,
    boot: int = 0,
    seed: int = DEFAULT_SEED,
) -> dict[str, Any]:
    n = len(gold)
    present_count = int(sum(bool(x) for x in present))
    if present_count == 0:
        return {
            "available": False,
            "reason": "no_predictions",
            "n": n,
            "present": 0,
            "missing": n,
            "coverage": 0.0,
        }
    display = lambda v: NULL_CLASS if v is None else str(v)  # noqa: E731
    classes = sorted({display(v) for v in list(gold) + list(pred)}, key=lambda c: (c == NULL_CLASS, c))
    index = {name: i for i, name in enumerate(classes)}
    k = len(classes)
    g_idx = np.array([index[display(v)] for v in gold], dtype=np.int64)
    p_idx = np.array([index[display(v)] for v in pred], dtype=np.int64)
    cm = np.zeros((k, k), dtype=np.int64)
    if n:
        flat = g_idx * k + p_idx
        cm = np.bincount(flat, minlength=k * k).reshape(k, k)
    stats = _cm_stats(cm)
    boot_acc: list[float] = []
    boot_macro_f1: list[float] = []
    boot_micro_f1: list[float] = []
    boot_macro_p: list[float] = []
    boot_macro_r: list[float] = []
    boot_micro_p: list[float] = []
    boot_micro_r: list[float] = []
    boot_per_f1: list[list[float]] = []
    boot_per_p: list[list[float]] = []
    boot_per_r: list[list[float]] = []
    idx = _boot_indices(n, boot, seed)
    if idx is not None:
        for b in range(idx.shape[0]):
            flat = g_idx[idx[b]] * k + p_idx[idx[b]]
            cm_b = np.bincount(flat, minlength=k * k).reshape(k, k)
            sb = _cm_stats(cm_b)
            boot_acc.append(sb["accuracy"])
            boot_macro_f1.append(sb["macro_f1"])
            boot_micro_f1.append(sb["micro_f1"])
            boot_macro_p.append(sb["macro_precision"])
            boot_macro_r.append(sb["macro_recall"])
            boot_micro_p.append(sb["micro_precision"])
            boot_micro_r.append(sb["micro_recall"])
            boot_per_f1.append([float(x) for x in sb["f1"]])
            boot_per_p.append([float(x) for x in sb["precision"]])
            boot_per_r.append([float(x) for x in sb["recall"]])
    metrics: dict[str, Any] = {
        "accuracy": _metric(stats["accuracy"], boot_acc),
        "exact_match": _metric(stats["accuracy"], boot_acc),
        "macro_precision": _metric(stats["macro_precision"], boot_macro_p),
        "macro_recall": _metric(stats["macro_recall"], boot_macro_r),
        "macro_f1": _metric(stats["macro_f1"], boot_macro_f1),
        "micro_precision": _metric(stats["micro_precision"], boot_micro_p),
        "micro_recall": _metric(stats["micro_recall"], boot_micro_r),
        "micro_f1": _metric(stats["micro_f1"], boot_micro_f1),
        "null_rate": _metric(float(np.mean([p is None for p in pred])) if n else 0.0),
        "coverage": _metric(present_count / n if n else 0.0),
        "gold_null_rate": _r(float(np.mean([g is None for g in gold])) if n else 0.0),
    }
    per_class: dict[str, Any] = {}
    for i, name in enumerate(classes):
        entry: dict[str, Any] = {
            "support": int(stats["support"][i]),
            "pred_count": int(stats["pred_count"][i]),
            "tp": int(stats["tp"][i]),
            "fp": int(stats["fp"][i]),
            "fn": int(stats["fn"][i]),
            "precision": _metric(
                float(stats["precision"][i]),
                [row[i] for row in boot_per_p] if boot_per_p else None,
            ),
            "recall": _metric(
                float(stats["recall"][i]),
                [row[i] for row in boot_per_r] if boot_per_r else None,
            ),
            "f1": _metric(
                float(stats["f1"][i]),
                [row[i] for row in boot_per_f1] if boot_per_f1 else None,
            ),
        }
        per_class[name] = entry
    return {
        "available": True,
        "n": n,
        "present": present_count,
        "missing": n - present_count,
        "coverage": _r(present_count / n if n else 0.0),
        "missing_policy": "missing_or_null_prediction_is_null_class",
        "labels": classes,
        "metrics": metrics,
        "per_class": per_class,
        "confusion_matrix": {
            gname: {pname: int(cm[i, j]) for j, pname in enumerate(classes)}
            for i, gname in enumerate(classes)
        },
    }


def _tags_micro(gold_mat: np.ndarray, pred_mat: np.ndarray) -> dict[str, Any]:
    tp = float((gold_mat & pred_mat).sum())
    gsum = float(gold_mat.sum())
    psum = float(pred_mat.sum())
    precision = _safe_div(tp, psum)
    recall = _safe_div(tp, gsum)
    f1 = _safe_div(2 * precision * recall, precision + recall) if (precision + recall) else 0.0
    per_precision = []
    per_recall = []
    per_f1 = []
    for j in range(gold_mat.shape[1]):
        g = gold_mat[:, j]
        p = pred_mat[:, j]
        tpj = float((g & p).sum())
        gj = float(g.sum())
        pj = float(p.sum())
        pr = _safe_div(tpj, pj)
        rc = _safe_div(tpj, gj)
        per_precision.append(pr)
        per_recall.append(rc)
        per_f1.append(_safe_div(2 * pr * rc, pr + rc) if (pr + rc) else 0.0)
    return {
        "micro_precision": precision,
        "micro_recall": recall,
        "micro_f1": f1,
        "macro_precision": float(np.mean(per_precision)) if per_precision else 0.0,
        "macro_recall": float(np.mean(per_recall)) if per_recall else 0.0,
        "macro_f1": float(np.mean(per_f1)) if per_f1 else 0.0,
        "per_f1": per_f1,
    }


def tags_metrics(
    gold_sets: Sequence[set[str]],
    pred_sets: Sequence[set[str]],
    present: Sequence[bool],
    *,
    boot: int = 0,
    seed: int = DEFAULT_SEED,
) -> dict[str, Any]:
    n = len(gold_sets)
    present_count = int(sum(bool(x) for x in present))
    if present_count == 0:
        return {
            "available": False,
            "reason": "no_predictions",
            "n": n,
            "present": 0,
            "missing": n,
            "coverage": 0.0,
        }
    present_sets = [pred_sets[i] for i in range(n) if bool(present[i])]
    label_set = {t for s in list(gold_sets) + present_sets for t in s}
    if present_count < n:
        label_set.add(MISSING_PREDICTION_CLASS)
    labels = sorted(label_set)
    index = {t: i for i, t in enumerate(labels)}
    m = len(labels)
    gold_mat = np.zeros((n, m), dtype=bool)
    pred_mat = np.zeros((n, m), dtype=bool)
    for i in range(n):
        for tag in gold_sets[i]:
            if tag in index:
                gold_mat[i, index[tag]] = True
        if bool(present[i]):
            for tag in pred_sets[i]:
                if tag in index:
                    pred_mat[i, index[tag]] = True
        elif MISSING_PREDICTION_CLASS in index:
            # Missing tags prediction is a wrong prediction, never a perfect
            # empty-set match (especially when gold tags are empty).
            pred_mat[i, index[MISSING_PREDICTION_CLASS]] = True
    eq = np.array(
        [
            1.0 if bool(present[i]) and gold_sets[i] == pred_sets[i] else 0.0
            for i in range(n)
        ],
        dtype=float,
    )
    stats = _tags_micro(gold_mat, pred_mat)
    boot_micro: list[float] = []
    boot_macro: list[float] = []
    boot_exact: list[float] = []
    boot_p: list[float] = []
    boot_r: list[float] = []
    boot_macro_p: list[float] = []
    boot_macro_r: list[float] = []
    idx = _boot_indices(n, boot, seed)
    if idx is not None:
        for b in range(idx.shape[0]):
            sel = idx[b]
            sb = _tags_micro(gold_mat[sel], pred_mat[sel])
            boot_micro.append(sb["micro_f1"])
            boot_macro.append(sb["macro_f1"])
            boot_p.append(sb["micro_precision"])
            boot_r.append(sb["micro_recall"])
            boot_macro_p.append(sb["macro_precision"])
            boot_macro_r.append(sb["macro_recall"])
            boot_exact.append(float(eq[sel].mean()))
    per_tag: dict[str, Any] = {}
    for i, tag in enumerate(labels):
        gcol = gold_mat[:, i]
        pcol = pred_mat[:, i]
        tp = float((gcol & pcol).sum())
        support = int(gcol.sum())
        pred_count = int(pcol.sum())
        precision = _safe_div(tp, pred_count)
        recall = _safe_div(tp, support)
        f1 = _safe_div(2 * precision * recall, precision + recall) if (precision + recall) else 0.0
        per_tag[tag] = {
            "support": support,
            "pred_count": pred_count,
            "precision": _r(precision),
            "recall": _r(recall),
            "f1": _r(f1),
        }
    return {
        "available": True,
        "n": n,
        "present": present_count,
        "missing": n - present_count,
        "coverage": _r(present_count / n if n else 0.0),
        "missing_policy": "missing_prediction_counted_as_wrong_sentinel",
        "labels": labels,
        "metrics": {
            "micro_precision": _metric(stats["micro_precision"], boot_p),
            "micro_recall": _metric(stats["micro_recall"], boot_r),
            "micro_f1": _metric(stats["micro_f1"], boot_micro),
            "macro_precision": _metric(stats["macro_precision"], boot_macro_p),
            "macro_recall": _metric(stats["macro_recall"], boot_macro_r),
            "macro_f1": _metric(stats["macro_f1"], boot_macro),
            "exact_match": _metric(float(eq.mean()) if n else 0.0, boot_exact),
            "coverage": _metric(present_count / n if n else 0.0),
        },
        "per_tag": per_tag,
    }


def _rankdata(values: np.ndarray) -> np.ndarray:
    n = values.shape[0]
    order = np.argsort(values, kind="mergesort")
    ranks = np.empty(n, dtype=float)
    sorted_vals = values[order]
    i = 0
    while i < n:
        j = i + 1
        while j < n and sorted_vals[j] == sorted_vals[i]:
            j += 1
        avg = (i + 1 + j) / 2.0
        ranks[order[i:j]] = avg
        i = j
    return ranks


def _pearson(x: np.ndarray, y: np.ndarray) -> float | None:
    if x.shape[0] < 2:
        return None
    xm = x - x.mean()
    ym = y - y.mean()
    denom = math.sqrt(float((xm * xm).sum()) * float((ym * ym).sum()))
    if denom <= 1e-15:
        return None
    return float((xm * ym).sum() / denom)


def _spearman(x: np.ndarray, y: np.ndarray) -> float | None:
    if x.shape[0] < 2:
        return None
    return _pearson(_rankdata(x), _rankdata(y))


def _kendall_tau_b(x: np.ndarray, y: np.ndarray) -> float | None:
    n = x.shape[0]
    if n < 2:
        return None
    ii, jj = np.triu_indices(n, 1)
    dx = x[ii] - x[jj]
    dy = y[ii] - y[jj]
    sx = np.sign(dx)
    sy = np.sign(dy)
    concordant = float(((sx * sy) > 0).sum())
    discordant = float(((sx * sy) < 0).sum())
    n0 = n * (n - 1) / 2.0
    ties_x = float((sx == 0).sum())
    ties_y = float((sy == 0).sum())
    denom = math.sqrt((n0 - ties_x) * (n0 - ties_y))
    if denom <= 1e-15:
        return None
    return (concordant - discordant) / denom


def _ndcg_at_k(gold_rel: np.ndarray, pred_rel: np.ndarray, k: int) -> float | None:
    n = gold_rel.shape[0]
    if n == 0 or k <= 0:
        return None
    order = np.argsort(-pred_rel, kind="mergesort")
    top = order[: min(k, n)]
    gains = 2.0 ** (gold_rel / 100.0) - 1.0
    discounts = 1.0 / np.log2(np.arange(2, len(top) + 2, dtype=float))
    dcg = float((gains[top] * discounts).sum())
    ideal_vals = np.sort(gold_rel)[::-1][: min(k, n)]
    ideal_gains = 2.0 ** (ideal_vals / 100.0) - 1.0
    ideal_disc = 1.0 / np.log2(np.arange(2, len(ideal_vals) + 2, dtype=float))
    idcg = float((ideal_gains * ideal_disc).sum())
    if idcg <= 1e-15:
        return None
    return dcg / idcg


def _mrr_at_k(gold_rel: np.ndarray, pred_rel: np.ndarray, k: int, threshold: float) -> float | None:
    n = gold_rel.shape[0]
    if n == 0 or k <= 0:
        return None
    relevant = gold_rel >= threshold
    if not bool(relevant.any()):
        return None
    order = np.argsort(-pred_rel, kind="mergesort")[: min(k, n)]
    hits = np.where(relevant[order])[0]
    if hits.size == 0:
        return 0.0
    return float(1.0 / (int(hits[0]) + 1))


def relevance_metrics(
    gold: Sequence[float],
    pred: Sequence[float | None],
    present: Sequence[bool],
    *,
    boot: int = 0,
    seed: int = DEFAULT_SEED,
    ndcg_k: int = 10,
    relevant_threshold: float = 60.0,
    tolerance: float = 10.0,
) -> dict[str, Any]:
    n = len(gold)
    present_count = int(sum(bool(x) for x in present))
    if present_count == 0:
        return {
            "available": False,
            "reason": "no_predictions",
            "n": n,
            "present": 0,
            "missing": n,
            "coverage": 0.0,
        }
    g_arr = np.asarray(gold, dtype=np.float64)
    abs_list: list[float] = []
    tol_list: list[float] = []
    exact_list: list[float] = []
    for i in range(n):
        pi = pred[i]
        if pi is None:
            abs_list.append(MISSING_PENALTY)
            tol_list.append(0.0)
            exact_list.append(0.0)
        else:
            pv = float(pi)
            abs_list.append(abs(pv - float(g_arr[i])))
            tol_list.append(1.0 if abs(pv - float(g_arr[i])) <= tolerance else 0.0)
            exact_list.append(1.0 if abs(pv - float(g_arr[i])) <= 1e-9 else 0.0)
    abs_errors = np.asarray(abs_list, dtype=np.float64)
    tol_ok = np.asarray(tol_list, dtype=np.float64)
    exact_ok = np.asarray(exact_list, dtype=np.float64)
    valid_idx = np.array([i for i in range(n) if pred[i] is not None], dtype=np.int64)
    valid_g = g_arr[valid_idx]
    valid_p = np.asarray(
        [float(pred[int(i)] or 0.0) for i in valid_idx], dtype=np.float64
    )

    def _rank_scores(g: np.ndarray, p: np.ndarray) -> tuple[float | None, float | None, float | None, float | None]:
        return (
            _spearman(p, g),
            _kendall_tau_b(p, g),
            _ndcg_at_k(g, p, ndcg_k),
            _mrr_at_k(g, p, ndcg_k, relevant_threshold),
        )

    sp, kd, nd, mr = _rank_scores(valid_g, valid_p)
    boot_mae: list[float] = []
    boot_non_null: list[float] = []
    boot_tol: list[float] = []
    boot_exact: list[float] = []
    boot_sp: list[float] = []
    boot_kd: list[float] = []
    boot_nd: list[float] = []
    boot_mr: list[float] = []
    idx = _boot_indices(n, boot, seed)
    if idx is not None:
        for b in range(idx.shape[0]):
            sel = idx[b]
            boot_mae.append(float(abs_errors[sel].mean()))
            boot_tol.append(float(tol_ok[sel].mean()))
            boot_exact.append(float(exact_ok[sel].mean()))
        if valid_idx.size > 0:
            v_idx = _boot_indices(valid_idx.size, boot, seed + 17)
            if v_idx is not None:
                for b in range(v_idx.shape[0]):
                    sel = v_idx[b]
                    gs = valid_g[sel]
                    ps = valid_p[sel]
                    boot_non_null.append(float(np.abs(ps - gs).mean()))
                    sp_b, kd_b, nd_b, mr_b = _rank_scores(gs, ps)
                    if sp_b is not None:
                        boot_sp.append(sp_b)
                    if nd_b is not None:
                        boot_nd.append(nd_b)
                    if mr_b is not None:
                        boot_mr.append(mr_b)
                # Kendall tau-b is O(n^2); cap resamples for larger sets.
                k_boot = min(boot, 200)
                if k_boot > 0:
                    v_idx_k = _boot_indices(valid_idx.size, k_boot, seed + 31)
                    if v_idx_k is not None:
                        for b in range(v_idx_k.shape[0]):
                            sel = v_idx_k[b]
                            kd_b = _kendall_tau_b(valid_p[sel], valid_g[sel])
                            if kd_b is not None:
                                boot_kd.append(kd_b)
    non_null_errors = (
        np.abs(valid_p - valid_g) if valid_idx.size else np.asarray([], dtype=np.float64)
    )
    return {
        "available": True,
        "n": n,
        "present": present_count,
        "missing": n - present_count,
        "coverage": _r(present_count / n if n else 0.0),
        "missing_policy": "missing_prediction_penalised_as_100_for_MAE_excluded_from_ranking",
        "metrics": {
            "mae": _metric(float(abs_errors.mean()) if n else 0.0, boot_mae),
            "mae_non_null": _metric(float(non_null_errors.mean()) if non_null_errors.size else None, boot_non_null),
            "mae_missing_policy": "missing_prediction_counts_as_100",
            "mae_present_count": int(valid_idx.size),
            "missing_count": n - present_count,
            "exact_match": _metric(float(exact_ok.mean()) if n else 0.0, boot_exact),
            "within_tolerance": _metric(float(tol_ok.mean()) if n else 0.0, boot_tol),
            "tolerance": tolerance,
            "spearman": _metric(sp, boot_sp),
            "kendall": _metric(kd, boot_kd),
            "kendall_ci_resamples": min(boot, 200) if boot > 0 else 0,
            "ndcg_at_k": _metric(nd, boot_nd),
            "mrr_at_k": _metric(mr, boot_mr),
            "ndcg_k": ndcg_k,
            "mrr_k": ndcg_k,
            "relevant_threshold": relevant_threshold,
            "ranking_present_count": int(valid_idx.size),
            "coverage": _metric(present_count / n if n else 0.0),
        },
    }


def _band_for_score(score: float) -> str:
    try:
        rubric = valuation.load_value_rubric(ROOT / "app" / "vocab")
    except Exception:
        rubric = {}
    return valuation.band_for_score(score, rubric)


def value_metrics(
    gold_bands: Sequence[str | None],
    pred_bands: Sequence[str | None],
    band_present: Sequence[bool],
    *,
    gold_value_targets: Mapping[str, float] | None,
    record_ids: Sequence[str],
    pred_scores: Sequence[float | None],
    score_present: Sequence[bool],
    boot: int = 0,
    seed: int = DEFAULT_SEED,
) -> dict[str, Any]:
    n = len(gold_bands)
    band_metrics = classification_metrics(
        list(gold_bands), list(pred_bands), band_present, boot=boot, seed=seed
    )
    band_mae: dict[str, Any] = _metric(None)
    band_spearman: dict[str, Any] = _metric(None)
    valid_pairs = [
        i for i in range(n)
        if gold_bands[i] in VALUE_BAND_ORDINAL
        and pred_bands[i] in VALUE_BAND_ORDINAL
    ]
    if valid_pairs:
        g_ord = np.asarray(
            [VALUE_BAND_ORDINAL[str(gold_bands[i])] for i in valid_pairs], dtype=np.float64
        )
        p_ord = np.asarray(
            [VALUE_BAND_ORDINAL[str(pred_bands[i])] for i in valid_pairs], dtype=np.float64
        )
        diffs = np.abs(g_ord - p_ord)
        boot_mae: list[float] = []
        boot_sp: list[float] = []
        idx = _boot_indices(len(valid_pairs), boot, seed + 7)
        if idx is not None:
            for b in range(idx.shape[0]):
                sel = idx[b]
                boot_mae.append(float(diffs[sel].mean()))
                sp_b = _spearman(p_ord[sel], g_ord[sel])
                if sp_b is not None:
                    boot_sp.append(sp_b)
        band_mae = _metric(float(diffs.mean()), boot_mae)
        band_spearman = _metric(_spearman(p_ord, g_ord), boot_sp)
    band_mae["count"] = len(valid_pairs)
    band_mae["unit"] = "band_ordinal(high=2,medium=1,low=0)"

    value_score_info: dict[str, Any]
    targets = gold_value_targets or {}
    numeric_pairs: list[tuple[float, float]] = []
    for i, rid in enumerate(record_ids):
        target = targets.get(rid)
        if target is None or not score_present[i]:
            continue
        score = pred_scores[i]
        if score is None:
            continue
        target_num = _num(target)
        if target_num is None:
            continue
        numeric_pairs.append((target_num, float(score)))
    if not targets:
        value_score_info = {
            "available": False,
            "reason": "gold_value_target_missing",
            "coverage": 0.0,
            "present": 0,
        }
    elif not numeric_pairs:
        value_score_info = {
            "available": False,
            "reason": "no_value_score_predictions",
            "coverage": _r(sum(bool(x) for x in score_present) / n if n else 0.0),
            "present": 0,
        }
    else:
        gv = np.asarray([g for g, _ in numeric_pairs], dtype=np.float64)
        pv = np.asarray([p for _, p in numeric_pairs], dtype=np.float64)
        errs = np.abs(pv - gv)
        boot_vm: list[float] = []
        boot_vs: list[float] = []
        vidx = _boot_indices(len(numeric_pairs), boot, seed + 13)
        if vidx is not None:
            for b in range(vidx.shape[0]):
                sel = vidx[b]
                boot_vm.append(float(errs[sel].mean()))
                sp_b = _spearman(pv[sel], gv[sel])
                if sp_b is not None:
                    boot_vs.append(sp_b)
        value_score_info = {
            "available": True,
            "coverage": _r(sum(bool(x) for x in score_present) / n if n else 0.0),
            "present": len(numeric_pairs),
            "target_coverage": _r(len(targets) / n if n else 0.0),
            "mae": _metric(float(errs.mean()), boot_vm),
            "spearman": _metric(_spearman(pv, gv), boot_vs),
        }

    present_count = sum(1 for x in band_present if x)
    if present_count == 0 and not (score_present and any(score_present)):
        return {
            "available": False,
            "reason": "no_predictions",
            "n": n,
            "present": 0,
            "missing": n,
            "coverage": 0.0,
        }
    metrics = dict(band_metrics.get("metrics") or {})
    metrics["band_accuracy"] = metrics.get("accuracy", _metric(None))
    metrics["band_mae"] = band_mae
    metrics["band_spearman"] = band_spearman
    if value_score_info.get("available"):
        metrics["value_score_mae"] = value_score_info["mae"]
        metrics["value_score_spearman"] = value_score_info["spearman"]
        metrics["mae"] = value_score_info["mae"]
        metrics["spearman"] = value_score_info["spearman"]
        metrics["mae_unit"] = "value_score"
        metrics["spearman_unit"] = "value_score"
    else:
        metrics["mae"] = band_mae
        metrics["spearman"] = band_spearman
        metrics["mae_unit"] = "band_ordinal(high=2,medium=1,low=0)"
        metrics["spearman_unit"] = "band_ordinal(high=2,medium=1,low=0)"
    metrics["value_score"] = value_score_info
    present_total = max(present_count, sum(1 for x in score_present if x))
    return {
        "available": True,
        "n": n,
        "present": present_total,
        "missing": n - present_total,
        "coverage": _r(present_total / n if n else 0.0),
        "missing_policy": "missing_or_null_band_is_null_class_value_score_excluded_from_numeric_pairs",
        "labels": band_metrics.get("labels") or [],
        "metrics": metrics,
        "per_class": band_metrics.get("per_class") or {},
        "confusion_matrix": band_metrics.get("confusion_matrix") or {},
    }


def _payload_presence(payload: Mapping[str, Any]) -> dict[str, bool]:
    return {
        "category": "category" in payload,
        "industry": "industry" in payload,
        "tags": "tags" in payload,
        "relevance": "relevance" in payload or "relevance_score" in payload,
        "value": "value_band" in payload or _num(payload.get("value_score")) is not None,
    }


def _eval_stages(
    records: Sequence[dict[str, Any]],
    preds: Mapping[str, Mapping[str, Any]],
    value_targets: Mapping[str, float] | None,
    *,
    boot: int,
    seed: int,
    ndcg_k: int,
    relevant_threshold: float,
    tolerance: float,
) -> dict[str, Any]:
    n = len(records)
    gold_cat = [str((r.get("gold") or {}).get("category")) for r in records]
    gold_ind = [str((r.get("gold") or {}).get("industry")) for r in records]
    gold_tags = [set((r.get("gold") or {}).get("tags") or []) for r in records]
    gold_rel = [float((r.get("gold") or {}).get("relevance") or 0) for r in records]
    gold_bands = [
        None if (r.get("gold") or {}).get("value_band") is None
        else str((r.get("gold") or {}).get("value_band"))
        for r in records
    ]
    record_ids = [str(r.get("record_id") or "") for r in records]
    payloads = [dict(preds.get(rid) or {}) for rid in record_ids]
    presence = [_payload_presence(p) for p in payloads]
    has_row = [rid in preds for rid in record_ids]

    pred_cat = [p.get("category") if "category" in p else None for p in payloads]
    pred_ind = [p.get("industry") if "industry" in p else None for p in payloads]
    pred_tags: list[set[str]] = []
    for p in payloads:
        raw = p.get("tags") if "tags" in p else []
        pred_tags.append({str(t) for t in raw} if isinstance(raw, list) else set())
    pred_rel: list[float | None] = []
    for p in payloads:
        if "relevance" in p:
            val = _num(p.get("relevance"))
        elif "relevance_score" in p:
            raw = _num(p.get("relevance_score"))
            val = raw * 100.0 if raw is not None and 0.0 <= raw <= 1.0 else None
        else:
            val = None
        pred_rel.append(val)
    pred_scores = [_num(p.get("value_score")) for p in payloads]
    score_present = [pred_scores[i] is not None for i in range(n)]
    pred_bands: list[str | None] = []
    for i, p in enumerate(payloads):
        score_i = pred_scores[i]
        if "value_band" in p:
            raw_band = p.get("value_band")
            pred_bands.append(None if raw_band is None else str(raw_band))
        elif score_present[i] and score_i is not None:
            pred_bands.append(_band_for_score(float(score_i)))
        else:
            pred_bands.append(None)
    band_present = [
        "value_band" in payloads[i] or (score_present[i] and pred_bands[i] is not None)
        for i in range(n)
    ]
    stage_category = classification_metrics(
        gold_cat, pred_cat, [presence[i]["category"] for i in range(n)], boot=boot, seed=seed
    )
    stage_industry = classification_metrics(
        gold_ind, pred_ind, [presence[i]["industry"] for i in range(n)], boot=boot, seed=seed + 1
    )
    stage_tags = tags_metrics(
        gold_tags, pred_tags, [presence[i]["tags"] for i in range(n)], boot=boot, seed=seed + 2
    )
    stage_relevance = relevance_metrics(
        gold_rel, pred_rel, [presence[i]["relevance"] for i in range(n)],
        boot=boot, seed=seed + 3, ndcg_k=ndcg_k,
        relevant_threshold=relevant_threshold, tolerance=tolerance,
    )
    stage_value = value_metrics(
        gold_bands, pred_bands, band_present,
        gold_value_targets=value_targets,
        record_ids=record_ids,
        pred_scores=pred_scores,
        score_present=score_present,
        boot=boot,
        seed=seed + 4,
    )
    return {
        "category": stage_category,
        "industry": stage_industry,
        "relevance": stage_relevance,
        "tags": stage_tags,
        "value": stage_value,
        "_meta": {"prediction_rows": sum(1 for x in has_row if x), "n": n},
    }


def _slice_groups(
    records: Sequence[dict[str, Any]],
    slice_map: Mapping[str, Mapping[str, Any]],
) -> dict[str, dict[str, list[int]]]:
    groups: dict[str, dict[str, list[int]]] = {dim: {} for dim in SLICE_DIMENSIONS}
    for i, rec in enumerate(records):
        gold = rec.get("gold") or {}
        stratum = rec.get("stratum") or {}
        rid = str(rec.get("record_id") or "")
        values: dict[str, str] = {
            "category": str(gold.get("category")),
            "source": str(rec.get("source_id") or ""),
            "length": str(stratum.get("length_bucket") or ""),
            "html_quality": str(stratum.get("html_noise") or ""),
            "content_quality": str(stratum.get("content_quality") or ""),
            "industry": str(gold.get("industry")),
        }
        date_raw = None
        meta = slice_map.get(rid)
        if isinstance(meta, Mapping):
            date_raw = meta.get("published_at") or meta.get("date")
        values["date"] = _month_bucket(date_raw)
        for dim, key in values.items():
            groups[dim].setdefault(key, []).append(i)
    return groups


def _month_bucket(raw: Any) -> str:
    text = str(raw or "").strip()
    if not text:
        return "unknown"
    match = re.search(r"(\d{4})\D+(\d{1,2})", text)
    if not match:
        return "unknown"
    return f"{match.group(1)}-{int(match.group(2)):02d}"


def evaluate_strategy(
    records: Sequence[dict[str, Any]],
    preds: Mapping[str, Mapping[str, Any]],
    value_targets: Mapping[str, float] | None,
    slice_map: Mapping[str, Mapping[str, Any]],
    *,
    boot: int,
    seed: int,
    ndcg_k: int,
    relevant_threshold: float,
    tolerance: float,
    slice_bootstrap: int = 0,
) -> dict[str, Any]:
    stages_full = _eval_stages(
        records, preds, value_targets, boot=boot, seed=seed,
        ndcg_k=ndcg_k, relevant_threshold=relevant_threshold, tolerance=tolerance,
    )
    meta = stages_full.pop("_meta")
    result: dict[str, Any] = {
        "n": meta["n"],
        "prediction_rows": meta["prediction_rows"],
        "stages": stages_full,
    }
    groups = _slice_groups(records, slice_map)
    slices: dict[str, Any] = {}
    for dim in SLICE_DIMENSIONS:
        dim_groups: dict[str, Any] = {}
        if dim == "date" and not slice_map:
            slices[dim] = {
                "available": False,
                "reason": "date_slice_source_missing",
                "groups": {},
            }
            continue
        for key, indices in sorted(groups.get(dim, {}).items()):
            sub_records = [records[i] for i in indices]
            sub_stages = _eval_stages(
                sub_records, preds, value_targets, boot=slice_bootstrap, seed=seed + 101,
                ndcg_k=ndcg_k, relevant_threshold=relevant_threshold, tolerance=tolerance,
            )
            sub_stages.pop("_meta", None)
            dim_groups[key] = {"n": len(indices), "stages": sub_stages}
        slices[dim] = {"available": True, "groups": dim_groups}
    result["slices"] = slices
    return result


def _comparison_deltas(baseline: Mapping[str, Any], candidate: Mapping[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {"available": True, "stages": {}}
    for stage in ("category", "industry", "relevance", "tags", "value"):
        b_stage = baseline.get(stage) or {}
        c_stage = candidate.get(stage) or {}
        if not b_stage.get("available") or not c_stage.get("available"):
            out["stages"][stage] = {
                "available": False,
                "reason": "baseline_or_candidate_unavailable",
                "baseline_available": bool(b_stage.get("available")),
                "candidate_available": bool(c_stage.get("available")),
                "baseline_coverage": b_stage.get("coverage"),
                "candidate_coverage": c_stage.get("coverage"),
            }
            continue
        b_metrics = b_stage.get("metrics") or {}
        c_metrics = c_stage.get("metrics") or {}
        keys = {
            "category": ("accuracy", "macro_f1", "micro_f1", "coverage"),
            "industry": ("accuracy", "macro_f1", "micro_f1", "coverage"),
            "relevance": ("mae", "spearman", "kendall", "ndcg_at_k", "mrr_at_k", "coverage"),
            "tags": ("micro_f1", "macro_f1", "exact_match", "coverage"),
            "value": ("accuracy", "band_accuracy", "band_mae", "band_spearman", "mae", "spearman", "coverage"),
        }[stage]
        deltas: dict[str, Any] = {}
        for key in keys:
            b_item = b_metrics.get(key)
            c_item = c_metrics.get(key)
            b_val = b_item.get("value") if isinstance(b_item, Mapping) else None
            c_val = c_item.get("value") if isinstance(c_item, Mapping) else None
            if b_val is None or c_val is None:
                deltas[key] = {"baseline": b_val, "candidate": c_val, "delta": None}
            else:
                deltas[key] = {
                    "baseline": b_val,
                    "candidate": c_val,
                    "delta": _r(float(c_val) - float(b_val)),
                }
        out["stages"][stage] = {
            "available": True,
            "baseline_coverage": b_stage.get("coverage"),
            "candidate_coverage": c_stage.get("coverage"),
            "metric_deltas": deltas,
        }
    return out


def _load_gold_records(
    path: Path, *, split: str, include_unfrozen: bool
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    if split not in ("train", "dev", "test", "all"):
        raise EvalError(f"split 必须是 train/dev/test/all，实际 {split!r}")
    try:
        raw_records = eval_schema.iter_jsonl(path)
    except eval_schema.SchemaValidationError as exc:
        raise EvalError(str(exc)) from exc
    if not raw_records:
        raise EvalError("gold 文件为空")
    schema = eval_schema.load_schema()
    selected: list[dict[str, Any]] = []
    stats = {"n_gold_records": 0, "n_pending_gold_skipped": 0, "n_unfrozen_skipped": 0, "n_split_skipped": 0}
    for i, rec in enumerate(raw_records):
        try:
            eval_schema.validate_record(rec, kind=f"gold[{i}]", schema=schema)
        except eval_schema.SchemaValidationError as exc:
            raise EvalError(f"gold 记录不符合 schema: {exc}") from exc
        stats["n_gold_records"] += 1
        if split != "all" and rec.get("split") != split:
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
        raise EvalError("没有可评分的金标准记录（需要 gold 非空且 gold_frozen=true；试标可加 --include-unfrozen）")
    return selected, stats


def _load_predictions(path: Path) -> dict[str, dict[str, Any]]:
    try:
        rows = eval_schema.iter_jsonl(path)
    except eval_schema.SchemaValidationError as exc:
        raise EvalError(str(exc)) from exc
    preds: dict[str, dict[str, Any]] = {}
    for i, row in enumerate(rows, 1):
        key = row.get("record_id") or row.get("article_hash")
        if not isinstance(key, str) or not key:
            raise EvalError(f"预测第 {i} 行缺少 record_id/article_hash")
        payload = row.get("predictions")
        if not isinstance(payload, dict):
            raise EvalError(f"预测第 {i} 行 predictions 必须是 JSON object")
        if key in preds:
            raise EvalError(f"预测第 {i} 行 {key} 重复")
        preds[key] = payload
    return preds


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return "sha256:" + digest.hexdigest()


def _normalize_prediction_keys(
    records: Sequence[dict[str, Any]],
    preds: Mapping[str, Mapping[str, Any]],
) -> tuple[dict[str, Mapping[str, Any]], dict[str, int]]:
    """Map article_hash-keyed predictions to record_id; drop unknown keys with counts."""
    record_ids = {str(r.get("record_id") or "") for r in records}
    hash_to_id = {
        str(r.get("article_hash") or ""): str(r.get("record_id") or "")
        for r in records
        if r.get("article_hash") and r.get("record_id")
    }
    out: dict[str, Mapping[str, Any]] = {}
    mapped = 0
    unmatched = 0
    for key, payload in preds.items():
        rid = key if key in record_ids else hash_to_id.get(key)
        if not rid:
            unmatched += 1
            continue
        if rid in out:
            if dict(out[rid]) != dict(payload):
                raise EvalError(f"预测键冲突（record_id/article_hash 映射到同一记录）: {rid}")
            continue
        out[rid] = payload
        if key != rid:
            mapped += 1
    return out, {"mapped_article_hash_keys": mapped, "unmatched_prediction_keys": unmatched}


def _prediction_coverage_blockers(
    evaluated: Mapping[str, Any], n_records: int
) -> list[str]:
    blockers: list[str] = []
    for name, result in evaluated.items():
        if int(result.get("prediction_rows") or 0) < n_records:
            blockers.append(f"prediction_rows_incomplete:{name}")
        stages = result.get("stages") or {}
        for stage in ("category", "industry", "relevance", "tags", "value"):
            info = stages.get(stage) or {}
            coverage = info.get("coverage")
            missing = info.get("missing")
            if (
                not info.get("available")
                or coverage is None
                or float(coverage) < 1.0 - 1e-9
                or (isinstance(missing, (int, float)) and int(missing) > 0)
            ):
                blockers.append(f"prediction_coverage_incomplete:{name}:{stage}")
    return blockers


def _gold_snapshot_hash(records: Sequence[dict[str, Any]]) -> str:
    payload = [
        {"record_id": str(r.get("record_id") or ""), "article_hash": str(r.get("article_hash") or "")}
        for r in records
    ]
    material = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return "sha256:" + hashlib.sha256(material.encode()).hexdigest()


def _load_map_file(path: Path, *, value_key: str | None = None) -> dict[str, Any]:
    raw = path.read_text(encoding="utf-8").strip()
    if not raw:
        raise EvalError(f"映射文件为空: {path.name}")
    result: dict[str, Any] = {}
    try:
        obj = json.loads(raw)
    except json.JSONDecodeError:
        obj = None
    if isinstance(obj, dict):
        if "record_id" in obj and ("published_at" in obj or "date" in obj or "value" in obj or value_key):
            obj = [obj]
        else:
            return obj
    rows: list[Any]
    if isinstance(obj, list):
        rows = obj
    else:
        try:
            rows = eval_schema.iter_jsonl(path)
        except eval_schema.SchemaValidationError as exc:
            raise EvalError(str(exc)) from exc
    for i, row in enumerate(rows, 1):
        if not isinstance(row, dict):
            raise EvalError(f"映射第 {i} 行必须是 JSON object")
        rid = row.get("record_id")
        if not isinstance(rid, str) or not rid:
            raise EvalError(f"映射第 {i} 行缺少 record_id")
        if value_key:
            raw_val = row.get(value_key)
            if raw_val is None:
                raw_val = row.get("value")
            if raw_val is None:
                raise EvalError(f"映射第 {i} 行缺少 {value_key}")
            result[rid] = raw_val
        else:
            result[rid] = row
    return result


def _acceptance_checks(
    records: Sequence[dict[str, Any]],
    *,
    dataset_kind: str,
    split: str,
    include_unfrozen: bool,
    stats: Mapping[str, int],
) -> dict[str, Any]:
    n = len(records)
    sources = [str(r.get("source_id") or "") for r in records]
    source_counts: dict[str, int] = {}
    for source in sources:
        source_counts[source] = source_counts.get(source, 0) + 1
    stratum_counts: dict[str, dict[str, int]] = {dim: {} for dim in STRATUM_DIMENSIONS}
    for rec in records:
        stratum = rec.get("stratum") or {}
        for dim in STRATUM_DIMENSIONS:
            value = str(stratum.get(dim) or "")
            stratum_counts[dim][value] = stratum_counts[dim].get(value, 0) + 1
    blockers: list[str] = []
    if dataset_kind != "gold":
        blockers.append("synthetic_selftest_not_acceptance_data")
    if split != "test":
        blockers.append("split_not_frozen_test")
    if include_unfrozen or any(not bool(r.get("gold_frozen")) for r in records):
        blockers.append("unfrozen_gold_included")
    if n < ACCEPT_MIN_SAMPLES:
        blockers.append("sample_size_below_500")
    if len(source_counts) < ACCEPT_MIN_SOURCES:
        blockers.append("sources_below_50")
    if any(count < ACCEPT_MIN_PER_SOURCE for count in source_counts.values()):
        blockers.append("min_per_source_below_10")
    for dim in STRATUM_DIMENSIONS:
        for expected in EXPECTED_STRATA[dim]:
            if stratum_counts[dim].get(expected, 0) < ACCEPT_MIN_PER_LAYER:
                blockers.append(f"min_per_layer_below_10:{dim}:{expected}")
    return {
        "acceptance_eligible": not blockers,
        "final_report_eligible": not blockers,
        "blockers": blockers,
        "n_records": n,
        "n_sources": len(source_counts),
        "n_stratum_dimensions": len(STRATUM_DIMENSIONS),
        "stats": dict(stats),
    }


def _synthetic_records() -> tuple[list[dict[str, Any]], dict[str, dict[str, Mapping[str, Any]]]]:
    specs = [
        ("project_application", "next_gen_it", ["project_application", "ai"], 90, "high", 2026, 1),
        ("industry_policy", "new_energy", ["policy_release", "new_energy"], 80, "high", 2026, 1),
        ("talent_application", "biomedicine", ["talent_application", "biomedicine"], 70, "medium", 2026, 2),
        ("enterprise_certification", "high_end_equipment", ["certification"], 65, "medium", 2026, 2),
        ("funding_subsidy", "modern_agriculture", ["subsidy", "agriculture"], 75, "medium", 2026, 3),
        ("other", "modern_services", ["finance"], 30, "low", 2026, 3),
        ("project_application", "new_materials", ["project_application"], 88, "high", 2026, 4),
        ("industry_policy", "digital_creative", ["policy_release"], 62, "medium", 2026, 4),
        ("talent_application", "next_gen_it", ["talent_application"], 72, "medium", 2026, 5),
        ("enterprise_certification", "new_energy", ["certification", "new_energy"], 58, "low", 2026, 5),
        ("funding_subsidy", "biomedicine", ["subsidy"], 77, "medium", 2026, 6),
        ("other", "other", ["society"], 25, "low", 2026, 6),
    ]
    records: list[dict[str, Any]] = []
    baseline: dict[str, Mapping[str, Any]] = {}
    candidate: dict[str, Mapping[str, Any]] = {}
    for i, (cat, ind, tags, rel, band, _year, _month) in enumerate(specs, 1):
        rid = f"syn-{i:04d}"
        source = "src-syn-a" if i % 2 else "src-syn-b"
        gold = {
            "clean_body": f"synthetic stage evaluation sample {i}",
            "category": cat,
            "industry": ind,
            "tags": tags,
            "relevance": rel,
            "value_band": band,
            "extractions": {},
        }
        labels_for_annotator = dict(gold)
        record = {
            "schema_version": "gold-1",
            "record_id": rid,
            "article_hash": "sha256:" + f"{i:064x}",
            "source_id": source,
            "split": "test",
            "stratum": {
                "source": source,
                "category": cat,
                "length_bucket": ("short", "medium", "long")[i % 3],
                "html_noise": ("low", "medium", "high")[i % 3],
                "content_quality": ("clean", "noisy", "partial")[i % 3],
            },
            "local_locator": None,
            "annotation": {
                "status": "arbitrated",
                "annotator_a": {
                    "annotator_id": "syn-a",
                    "annotated_at": "2026-01-01T00:00:00Z",
                    "labels": labels_for_annotator,
                },
                "annotator_b": {
                    "annotator_id": "syn-b",
                    "annotated_at": "2026-01-01T00:00:00Z",
                    "labels": labels_for_annotator,
                },
                "arbitration": {
                    "arbitrator_id": "syn-arb",
                    "resolved_at": "2026-01-02T00:00:00Z",
                    "labels": labels_for_annotator,
                    "disagreements": [],
                    "summary": "synthetic self-test",
                },
                "agreement": None,
            },
            "gold": gold,
            "gold_frozen": True,
        }
        records.append(record)
        baseline_payload: dict[str, Any] = {
            "category": cat if i not in (4, 9) else "other",
            "industry": ind if i != 7 else "other",
            "tags": tags if i != 6 else ["finance", "policy_release"],
            "relevance": max(0, rel + (5 if i % 3 else -8)),
            "value_band": band if i not in (10, 12) else "medium",
        }
        if i != 12:
            baseline_payload["value_score"] = 0.7 if band == "high" else (0.5 if band == "medium" else 0.2)
        baseline[rid] = baseline_payload
        candidate_payload: dict[str, Any] = {
            "category": cat,
            "industry": ind if i != 8 else "modern_services",
            "tags": tags,
            "relevance": rel + (2 if i % 2 else -2),
            "value_band": band,
            "value_score": 0.75 if band == "high" else (0.55 if band == "medium" else 0.25),
        }
        if i == 10:
            candidate_payload["tags"] = ["certification"]
        if i == 11:
            candidate_payload.pop("relevance", None)
        candidate[rid] = candidate_payload
    preds = {
        "synthetic_llm_baseline": baseline,
        "synthetic_rules_candidate": candidate,
    }
    return records, preds


def _fmt_ci(metric: Any) -> str:
    if not isinstance(metric, Mapping):
        return "-"
    val = metric.get("value")
    if val is None:
        return "N/A"
    low, high = metric.get("ci_low"), metric.get("ci_high")
    if low is None or high is None:
        return str(val)
    return f"{val} [{low}, {high}]"


def render_markdown(result: Mapping[str, Any]) -> str:
    lines: list[str] = []
    lines.append("# WP6 分阶段策略离线评估")
    lines.append("")
    dataset = result.get("dataset") or {}
    lines.append(f"- 数据集类型：{dataset.get('kind')}；记录数：{dataset.get('n_records')}；来源数：{dataset.get('n_sources')}")
    lines.append(f"- split：{dataset.get('split')}；acceptance_eligible：{dataset.get('acceptance_eligible')}；final_report_eligible：{dataset.get('final_report_eligible')}")
    blockers = dataset.get("blockers") or []
    lines.append(f"- 阻塞项：{', '.join(str(b) for b in blockers) if blockers else '无'}")
    lines.append(f"- bootstrap：{result.get('config', {}).get('bootstrap')}；seed：{result.get('config', {}).get('seed')}；NDCG k：{result.get('config', {}).get('ndcg_k')}")
    lines.append("")
    lines.append("## 1. 各策略阶段指标（总体，含 bootstrap 95% CI）")
    strategies = result.get("strategies") or {}
    for name, strategy in strategies.items():
        lines.append("")
        lines.append(f"### {name}")
        stages = strategy.get("stages") or {}
        cat_stages = stages.get("category") or {}
        ind_stages = stages.get("industry") or {}
        for stage_name, stage in (("category", cat_stages), ("industry", ind_stages)):
            lines.append("")
            lines.append(f"#### {stage_name}")
            if not stage.get("available"):
                lines.append(f"不可用：{stage.get('reason')}；coverage={stage.get('coverage')}")
                continue
            m = stage.get("metrics") or {}
            lines.append(f"n={stage.get('n')}；coverage={stage.get('coverage')}；missing={stage.get('missing')}")
            lines.append("")
            lines.append("| 指标 | 值 [95% CI] |")
            lines.append("| --- | --- |")
            for key in ("accuracy", "macro_precision", "macro_recall", "macro_f1", "micro_precision", "micro_recall", "micro_f1", "coverage"):
                lines.append(f"| {key} | {_fmt_ci(m.get(key))} |")
            cm = stage.get("confusion_matrix") or {}
            if cm:
                labels = stage.get("labels") or []
                lines.append("")
                lines.append("混淆矩阵（行=gold，列=pred）：" + ", ".join(str(x) for x in labels))
                lines.append("")
                header = "| gold\\pred | " + " | ".join(str(x) for x in labels) + " |"
                lines.append(header)
                lines.append("| --- | " + " | ".join("---" for _ in labels) + " |")
                for g in labels:
                    row = cm.get(g) or {}
                    lines.append("| " + str(g) + " | " + " | ".join(str(row.get(p, 0)) for p in labels) + " |")
        rel = stages.get("relevance") or {}
        lines.append("")
        lines.append("#### relevance")
        if not rel.get("available"):
            lines.append(f"不可用：{rel.get('reason')}；coverage={rel.get('coverage')}")
        else:
            m = rel.get("metrics") or {}
            lines.append(f"n={rel.get('n')}；coverage={rel.get('coverage')}；missing={rel.get('missing')}")
            lines.append("")
            lines.append("| 指标 | 值 [95% CI] |")
            lines.append("| --- | --- |")
            for key in ("mae", "mae_non_null", "exact_match", "within_tolerance", "spearman", "kendall", "ndcg_at_k", "mrr_at_k", "coverage"):
                lines.append(f"| {key} | {_fmt_ci(m.get(key))} |")
        tags = stages.get("tags") or {}
        lines.append("")
        lines.append("#### tags")
        if not tags.get("available"):
            lines.append(f"不可用：{tags.get('reason')}；coverage={tags.get('coverage')}")
        else:
            m = tags.get("metrics") or {}
            lines.append(f"n={tags.get('n')}；coverage={tags.get('coverage')}；missing={tags.get('missing')}")
            lines.append("")
            lines.append("| 指标 | 值 [95% CI] |")
            lines.append("| --- | --- |")
            for key in ("micro_precision", "micro_recall", "micro_f1", "macro_f1", "exact_match", "coverage"):
                lines.append(f"| {key} | {_fmt_ci(m.get(key))} |")
        val = stages.get("value") or {}
        lines.append("")
        lines.append("#### value")
        if not val.get("available"):
            lines.append(f"不可用：{val.get('reason')}；coverage={val.get('coverage')}")
        else:
            m = val.get("metrics") or {}
            lines.append(f"n={val.get('n')}；coverage={val.get('coverage')}；mae_unit={m.get('mae_unit')}；spearman_unit={m.get('spearman_unit')}")
            lines.append("")
            lines.append("| 指标 | 值 [95% CI] |")
            lines.append("| --- | --- |")
            for key in ("accuracy", "band_accuracy", "band_mae", "band_spearman", "mae", "spearman", "coverage"):
                lines.append(f"| {key} | {_fmt_ci(m.get(key))} |")
            cm = val.get("confusion_matrix") or {}
            if cm:
                labels = val.get("labels") or []
                lines.append("")
                lines.append("value 混淆矩阵（行=gold，列=pred）：" + ", ".join(str(x) for x in labels))
                lines.append("")
                lines.append("| gold\\pred | " + " | ".join(str(x) for x in labels) + " |")
                lines.append("| --- | " + " | ".join("---" for _ in labels) + " |")
                for g in labels:
                    row = cm.get(g) or {}
                    lines.append("| " + str(g) + " | " + " | ".join(str(row.get(p, 0)) for p in labels) + " |")
    comparisons = result.get("comparisons") or {}
    if comparisons:
        lines.append("")
        lines.append("## 2. 与 baseline 对比（candidate - baseline）")
        for name, comp in comparisons.items():
            lines.append("")
            lines.append(f"### {name} vs {comp.get('baseline')}")
            for stage, info in (comp.get("stages") or {}).items():
                if not info.get("available"):
                    lines.append(f"- {stage}: 不可用（{info.get('reason')}），coverage baseline={info.get('baseline_coverage')} candidate={info.get('candidate_coverage')}")
                    continue
                parts = []
                for metric, delta in (info.get("metric_deltas") or {}).items():
                    parts.append(f"{metric}={delta.get('delta')}")
                lines.append(f"- {stage}: " + ", ".join(parts))
    lines.append("")
    lines.append("## 3. 切片可用性")
    first: Mapping[str, Any] = next(iter(strategies.values()), {})
    slices = first.get("slices") or {}
    for dim in SLICE_DIMENSIONS:
        info = slices.get(dim) or {}
        if not info.get("available"):
            lines.append(f"- {dim}: 不可用（{info.get('reason')}）")
        else:
            groups = info.get("groups") or {}
            preview = []
            for key, value in list(groups.items())[:8]:
                preview.append(f"{key}={value.get('n')}")
            lines.append(f"- {dim}: {len(groups)} 组（{', '.join(preview)}）")
    lines.append("")
    lines.append("> 说明：合成自测永远 acceptance_eligible=false；真实 500+ 人工盲标冻结 test 未提供时不得宣称达标。")
    return "\n".join(lines) + "\n"


def evaluate(
    *,
    gold_path: Path | None,
    baseline_pred: Path | None,
    baseline_name: str,
    candidates: Sequence[tuple[str, Path]],
    split: str,
    include_unfrozen: bool,
    bootstrap: int,
    seed: int,
    ndcg_k: int,
    relevant_threshold: float,
    tolerance: float,
    slice_map: Mapping[str, Mapping[str, Any]] | None = None,
    value_targets: Mapping[str, float] | None = None,
    slice_bootstrap: int | None = None,
    baseline_version: str = "",
    baseline_prompt_version: str = "",
    baseline_temperature: float | None = None,
    source_hashes: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    effective_slice_boot = (
        min(bootstrap, 200) if slice_bootstrap is None else int(slice_bootstrap)
    )
    if bootstrap < 0 or effective_slice_boot < 0:
        raise EvalError("bootstrap 不能为负数")
    if ndcg_k < 1:
        raise EvalError("ndcg-k 必须 >= 1")
    if baseline_temperature is not None and not math.isfinite(float(baseline_temperature)):
        raise EvalError("temperature 必须是有限数值")
    synthetic = gold_path is None
    if synthetic:
        records, synthetic_preds = _synthetic_records()
        schema = eval_schema.load_schema()
        for i, rec in enumerate(records):
            try:
                eval_schema.validate_record(rec, kind=f"synthetic[{i}]", schema=schema)
            except eval_schema.SchemaValidationError as exc:
                raise EvalError(f"内置合成记录不符合 schema: {exc}") from exc
        strategies: dict[str, tuple[Mapping[str, Mapping[str, Any]], Mapping[str, Any]]] = {
            name: (preds, {}) for name, preds in synthetic_preds.items()
        }
        stats: dict[str, int] = {
            "n_gold_records": len(records),
            "n_pending_gold_skipped": 0,
            "n_unfrozen_skipped": 0,
            "n_split_skipped": 0,
        }
        dataset_kind = "builtin_synthetic"
        baseline_label = "synthetic_llm_baseline"
        comparison_candidates = ["synthetic_rules_candidate"]
    else:
        assert gold_path is not None
        records, stats = _load_gold_records(
            gold_path, split=split, include_unfrozen=include_unfrozen
        )
        if baseline_pred is None and not candidates:
            raise EvalError("至少提供 --baseline-pred 或 --candidate-pred/--pred")
        strategies = {}
        if baseline_pred is not None:
            strategies[baseline_name] = (_load_predictions(baseline_pred), {})
        for name, path in candidates:
            if name in strategies:
                raise EvalError(f"策略名重复: {name}")
            strategies[name] = (_load_predictions(path), {})
        dataset_kind = "gold"
        baseline_label = baseline_name if baseline_pred is not None else ""
        comparison_candidates = [name for name, _ in candidates if baseline_pred is not None]
    checks = _acceptance_checks(
        records, dataset_kind=dataset_kind, split=split,
        include_unfrozen=include_unfrozen, stats=stats,
    )
    smap = slice_map or {}
    vtargets = value_targets if not synthetic else None
    evaluated: dict[str, Any] = {}
    for name, (preds, _meta) in strategies.items():
        normalized, key_stats = _normalize_prediction_keys(records, preds)
        evaluated[name] = evaluate_strategy(
            records, normalized, vtargets, smap,
            boot=bootstrap, seed=seed, ndcg_k=ndcg_k,
            relevant_threshold=relevant_threshold, tolerance=tolerance,
            slice_bootstrap=effective_slice_boot,
        )
        evaluated[name]["prediction_key_map"] = key_stats
    coverage_blockers = _prediction_coverage_blockers(evaluated, len(records))
    all_blockers = list(dict.fromkeys([*checks["blockers"], *coverage_blockers]))
    checks["prediction_coverage_blockers"] = coverage_blockers
    checks["blockers"] = all_blockers
    checks["acceptance_eligible"] = not all_blockers
    checks["final_report_eligible"] = not all_blockers
    comparisons: dict[str, Any] = {}
    if baseline_label:
        for candidate in comparison_candidates:
            if candidate not in evaluated or baseline_label not in evaluated:
                continue
            base_stages = evaluated[baseline_label]["stages"]
            cand_stages = evaluated[candidate]["stages"]
            comparisons[candidate] = {
                "baseline": baseline_label,
                "candidate": candidate,
                **_comparison_deltas(base_stages, cand_stages),
            }
    source_ids = sorted({str(r.get("source_id") or "") for r in records})
    snapshot_hash = _gold_snapshot_hash(records)
    input_hashes: dict[str, Any] = dict(source_hashes or {})
    if gold_path is not None and "gold" not in input_hashes:
        input_hashes["gold"] = _sha256_file(gold_path)
    if baseline_pred is not None and "baseline_pred" not in input_hashes:
        input_hashes["baseline_pred"] = _sha256_file(baseline_pred)
    for name, path in candidates:
        key = f"candidate_pred:{name}"
        if key not in input_hashes:
            input_hashes[key] = _sha256_file(path)
    generated = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    top_slices: dict[str, Any] = {}
    if evaluated:
        first_scored: Mapping[str, Any] = next(iter(evaluated.values()))
        all_slices = first_scored.get("slices") or {}
        for dim in SLICE_DIMENSIONS:
            top_slices[dim] = all_slices.get(dim, {})
    return {
        "tool_version": TOOL_VERSION,
        "generated_at": generated,
        "dataset": {
            "kind": dataset_kind,
            "split": split,
            "n_records": len(records),
            "n_sources": len(source_ids),
            "acceptance_eligible": checks["acceptance_eligible"],
            "final_report_eligible": checks["final_report_eligible"],
            "blockers": checks["blockers"],
            "checks": checks,
            "stats": dict(stats),
            "snapshot_hash": snapshot_hash,
            "schema_version": "gold-1",
        },
        "config": {
            "bootstrap": bootstrap,
            "seed": seed,
            "ndcg_k": ndcg_k,
            "relevant_threshold": relevant_threshold,
            "tolerance": tolerance,
            "slice_bootstrap": effective_slice_boot,
        },
        "baseline": baseline_label or None,
        "provenance": {
            "tool_version": TOOL_VERSION,
            "baseline": {
                "name": baseline_label or None,
                "version": baseline_version,
                "prompt_version": baseline_prompt_version,
                "temperature": baseline_temperature,
            },
            "inputs": input_hashes,
            "snapshot_hash": snapshot_hash,
        },
        "strategies": evaluated,
        "comparisons": comparisons,
        "slices": top_slices,
        "notes": [
            "aggregate outputs only; no article body/title/URL/prompt/per-record predictions are emitted",
            "missing prediction policy: classification/value-band missing-> <null> class; tags missing-> <missing> wrong sentinel (lowers micro/macro/exact); relevance missing-> penalised as 100 for MAE and excluded from ranking metrics; value_score missing excluded from numeric pairs with coverage",
            "relevance missing predictions are penalised as 100 for MAE; ranking metrics use available predictions only",
            "value numeric MAE/Spearman require --value-targets; alias otherwise uses ordinal band metrics (see mae_unit/spearman_unit)",
            "bootstrap CI is percentile 95% for all stage metrics and slices (slice default caps at min(bootstrap,200)); Kendall tau-b bootstrap caps at 200 resamples for cost",
            "acceptance_eligible requires frozen test gold with >=500 records, >=50 sources, >=10/source, >=10 per stratum value AND complete prediction coverage for baseline/candidates across all stages",
        ],
    }


def _parse_candidate(spec: str) -> tuple[str, Path]:
    if "=" in spec:
        name, raw_path = spec.split("=", 1)
        name = name.strip()
        raw_path = raw_path.strip()
        if not name or not raw_path:
            raise EvalError("--candidate-pred 需要 NAME=PATH")
        return name, Path(raw_path)
    return "candidate", Path(spec.strip())


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="WP6 分阶段策略离线评估（聚合、脱敏；合成自测非验收）")
    parser.add_argument("--gold", help="WP1 gold-1 JSONL；省略时运行内置合成自测")
    parser.add_argument("--split", default="test", choices=("train", "dev", "test", "all"))
    parser.add_argument("--include-unfrozen", action="store_true")
    parser.add_argument("--baseline-pred", help="baseline 预测 JSONL（如 LLM）")
    parser.add_argument("--baseline-name", default="llm")
    parser.add_argument("--baseline-version", default="", help="baseline 模型/版本标识（写入 provenance）")
    parser.add_argument(
        "--prompt-version", "--baseline-prompt-version",
        dest="baseline_prompt_version", default="",
        help="baseline 提示词版本（写入 provenance）",
    )
    parser.add_argument(
        "--temperature", "--baseline-temperature",
        dest="baseline_temperature", type=float, default=None,
        help="baseline 采样温度（写入 provenance）",
    )
    parser.add_argument("--candidate-pred", action="append", default=[], help="候选预测 NAME=PATH，可重复")
    parser.add_argument("--pred", action="append", default=[], help="候选预测 PATH 的便捷写法")
    parser.add_argument("--slice-map", help="可选切片映射 JSON/JSONL（record_id -> published_at/date）")
    parser.add_argument("--value-targets", help="可选 value_score 目标 JSON/JSONL（record_id -> value_score）")
    parser.add_argument("--bootstrap", type=int, default=DEFAULT_BOOTSTRAP)
    parser.add_argument("--slice-bootstrap", type=int, default=None)
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--ndcg-k", type=int, default=10)
    parser.add_argument("--relevant-threshold", type=float, default=60.0)
    parser.add_argument("--tolerance", type=float, default=10.0)
    parser.add_argument("--out-json")
    parser.add_argument("--out-md")
    args = parser.parse_args(argv)
    try:
        candidates: list[tuple[str, Path]] = []
        for spec in args.candidate_pred:
            candidates.append(_parse_candidate(spec))
        for raw in args.pred:
            candidates.append(("candidate", Path(raw)))
        slice_map = _load_map_file(Path(args.slice_map)) if args.slice_map else None
        value_targets = (
            _load_map_file(Path(args.value_targets), value_key="value_score")
            if args.value_targets else None
        )
        if value_targets is not None:
            for rid, raw in value_targets.items():
                if _num(raw) is None:
                    raise EvalError(f"value_targets 中 {rid} 不是数值")
            value_targets = {rid: float(_num(raw) or 0.0) for rid, raw in value_targets.items()}
        source_hashes: dict[str, str] = {}
        if args.gold:
            source_hashes["gold"] = _sha256_file(Path(args.gold))
        if args.baseline_pred:
            source_hashes["baseline_pred"] = _sha256_file(Path(args.baseline_pred))
        for name, path in candidates:
            source_hashes[f"candidate_pred:{name}"] = _sha256_file(path)
        if args.slice_map:
            source_hashes["slice_map"] = _sha256_file(Path(args.slice_map))
        if args.value_targets:
            source_hashes["value_targets"] = _sha256_file(Path(args.value_targets))
        result = evaluate(
            gold_path=Path(args.gold) if args.gold else None,
            baseline_pred=Path(args.baseline_pred) if args.baseline_pred else None,
            baseline_name=args.baseline_name,
            candidates=candidates,
            split=args.split,
            include_unfrozen=args.include_unfrozen,
            bootstrap=args.bootstrap,
            seed=args.seed,
            ndcg_k=args.ndcg_k,
            relevant_threshold=args.relevant_threshold,
            tolerance=args.tolerance,
            slice_map=slice_map,
            value_targets=value_targets,
            slice_bootstrap=args.slice_bootstrap,
            baseline_version=args.baseline_version,
            baseline_prompt_version=args.baseline_prompt_version,
            baseline_temperature=args.baseline_temperature,
            source_hashes=source_hashes,
        )
    except (EvalError, OSError) as exc:
        print(f"错误: {exc}", file=sys.stderr)
        return 2
    if args.out_json:
        out = Path(args.out_json)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    if args.out_md:
        out_md = Path(args.out_md)
        out_md.parent.mkdir(parents=True, exist_ok=True)
        out_md.write_text(render_markdown(result), encoding="utf-8")
    summary = {
        "dataset_kind": result["dataset"]["kind"],
        "n_records": result["dataset"]["n_records"],
        "acceptance_eligible": result["dataset"]["acceptance_eligible"],
        "blockers": result["dataset"]["blockers"],
        "strategies": list(result["strategies"].keys()),
    }
    print(json.dumps(summary, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
