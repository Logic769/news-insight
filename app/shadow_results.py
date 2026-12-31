"""WP6 redacted shadow comparison storage (analysis_shadow_results).

Only closed-set labels, scores, engine/version/confidence metadata and an
irreversible article pseudonym are stored. Titles, bodies, URLs, prompts and
evidence snippets are never written. Any write failure is caught and must not
break the primary analysis path.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import hmac
import json
import logging
import math
from collections.abc import Mapping
from typing import Any

from app.stage_routing import (
    CATEGORY_RULE_VERSION,
    INDUSTRY_RULE_VERSION,
    RELEVANCE_RULE_VERSION,
    TAGS_RULE_VERSION,
    VALUE_RULE_VERSION,
)

LOG = logging.getLogger("news_insight.shadow_results")
AGREE_TOLERANCE = 0.05

COLUMNS: tuple[str, ...] = (
    "created_at",
    "namespace",
    "article_ref",
    "source",
    "stage",
    "dimension",
    "mode",
    "baseline_engine",
    "baseline_version",
    "baseline_prompt_version",
    "baseline_confidence",
    "baseline_label",
    "baseline_value_json",
    "candidate_engine",
    "candidate_version",
    "candidate_confidence",
    "candidate_label",
    "candidate_value_json",
    "agree",
    "fallback_reason",
)


def _now_sql(now: dt.datetime | None = None) -> str:
    current = now or dt.datetime.now(dt.timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=dt.timezone.utc)
    return current.astimezone(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _conf(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number):
        return None
    return round(max(0.0, min(1.0, number)), 4)


def _text(value: Any, limit: int = 120) -> str:
    return str(value or "")[:limit]


def _json(payload: Mapping[str, Any]) -> str:
    return json.dumps(dict(payload), ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def article_ref(article_id: Any, *, key: str = "") -> str:
    """De-identified article reference: 128-bit HMAC-SHA256 (keyed) or SHA-256.

    With a configured key the ref is a keyed HMAC; without a key it is a longer
    128-bit unsalted hash pseudonym (a known article_id can still confirm membership).
    """
    material = f"article:{article_id or ''}".encode()
    if key:
        digest = hmac.new(key.encode(), material, hashlib.sha256).hexdigest()
    else:
        digest = hashlib.sha256(material).hexdigest()
    return digest[:32]


def _base_row(
    *,
    namespace: str,
    article_id: str,
    source: str,
    stage: str,
    dimension: str,
    baseline_engine: str,
    baseline_version: str,
    baseline_prompt_version: str,
    baseline_confidence: float | None,
    baseline_label: str,
    baseline_value: Mapping[str, Any],
    candidate_engine: str,
    candidate_version: str,
    candidate_confidence: float | None,
    candidate_label: str,
    candidate_value: Mapping[str, Any],
    agree: bool,
    fallback_reason: str,
    ref_key: str = "",
) -> dict[str, Any]:
    return {
        "namespace": _text(namespace or "news", 64),
        "article_ref": article_ref(article_id, key=ref_key),
        "source": _text(source, 128),
        "stage": _text(stage, 32),
        "dimension": _text(dimension, 32),
        "mode": "shadow",
        "baseline_engine": _text(baseline_engine, 32),
        "baseline_version": _text(baseline_version, 100),
        "baseline_prompt_version": _text(baseline_prompt_version, 100),
        "baseline_confidence": _conf(baseline_confidence),
        "baseline_label": _text(baseline_label, 256),
        "baseline_value_json": _json(baseline_value),
        "candidate_engine": _text(candidate_engine, 32),
        "candidate_version": _text(candidate_version, 100),
        "candidate_confidence": _conf(candidate_confidence),
        "candidate_label": _text(candidate_label, 256),
        "candidate_value_json": _json(candidate_value),
        "agree": 1 if agree else 0,
        "fallback_reason": _text(fallback_reason, 120),
    }


def build_classify_shadow_rows(
    *,
    namespace: str,
    article_id: str,
    source: str,
    baseline_category: Any = None,
    baseline_industry: Any = None,
    candidate_category: Any = None,
    candidate_industry: Any = None,
    baseline_engine: str = "",
    baseline_model: str = "",
    baseline_prompt_version: str = "",
    baseline_rule_version: str = "",
    baseline_fallback_reason: str = "",
    ref_key: str = "",
) -> list[dict[str, Any]]:
    """Build two dimension rows for classification; no evidence text is stored."""
    rows: list[dict[str, Any]] = []
    specs = (
        ("category", "category_id", baseline_category, candidate_category, CATEGORY_RULE_VERSION),
        ("industry", "industry_id", baseline_industry, candidate_industry, INDUSTRY_RULE_VERSION),
    )
    for dim, attr, base, cand, rule_version in specs:
        if base is None and cand is None:
            continue
        base_engine = str(getattr(base, "engine", "") or baseline_engine or "")
        base_label = str(getattr(base, attr, "") or "")
        base_conf = _conf(getattr(base, "confidence", None))
        cand_label = str(getattr(cand, attr, "") or "")
        cand_conf = _conf(getattr(cand, "confidence", None))
        base_version = (
            baseline_model
            if base_engine == "llm"
            else (baseline_rule_version or rule_version)
        )
        base_prompt = baseline_prompt_version if base_engine == "llm" else ""
        agree = bool(base_label and cand_label and base_label == cand_label)
        rows.append(
            _base_row(
                namespace=namespace,
                article_id=article_id,
                source=source,
                stage="classify",
                dimension=dim,
                baseline_engine=base_engine,
                baseline_version=base_version,
                baseline_prompt_version=base_prompt,
                baseline_confidence=base_conf,
                baseline_label=base_label,
                baseline_value={"label": base_label, "confidence": base_conf},
                candidate_engine="rules",
                candidate_version=rule_version,
                candidate_confidence=cand_conf,
                candidate_label=cand_label,
                candidate_value={"label": cand_label, "confidence": cand_conf},
                agree=agree,
                fallback_reason=baseline_fallback_reason,
                ref_key=ref_key,
            )
        )
    return rows


def build_relevance_shadow_row(
    *,
    namespace: str,
    article_id: str,
    source: str,
    baseline: Any,
    candidate: Any,
    baseline_model: str = "",
    baseline_prompt_version: str = "",
    baseline_fallback_reason: str = "",
    ref_key: str = "",
) -> dict[str, Any] | None:
    if baseline is None or candidate is None:
        return None
    base_engine = str(getattr(baseline, "engine", "") or "")
    base_score = float(getattr(baseline, "score", 0.0) or 0.0)
    cand_score = float(getattr(candidate, "score", 0.0) or 0.0)
    base_version = baseline_model if base_engine == "llm" else RELEVANCE_RULE_VERSION
    base_prompt = baseline_prompt_version if base_engine == "llm" else ""
    return _base_row(
        namespace=namespace,
        article_id=article_id,
        source=source,
        stage="relevance",
        dimension="",
        baseline_engine=base_engine,
        baseline_version=base_version,
        baseline_prompt_version=base_prompt,
        baseline_confidence=_conf(base_score),
        baseline_label="",
        baseline_value={"score": round(base_score, 4)},
        candidate_engine="rules",
        candidate_version=RELEVANCE_RULE_VERSION,
        candidate_confidence=_conf(cand_score),
        candidate_label="",
        candidate_value={"score": round(cand_score, 4)},
        agree=abs(base_score - cand_score) <= AGREE_TOLERANCE + 1e-9,
        fallback_reason=baseline_fallback_reason,
        ref_key=ref_key,
    )


def _tag_ids(hits: Any) -> list[str]:
    items = list(hits or [])
    return sorted(str(getattr(h, "tag_id", "") or "") for h in items if getattr(h, "tag_id", ""))


def _tag_payload(hits: Any) -> dict[str, Any]:
    items = sorted(
        (
            (str(getattr(h, "tag_id", "") or ""), _conf(getattr(h, "confidence", None)))
            for h in (hits or [])
            if getattr(h, "tag_id", "")
        ),
        key=lambda pair: pair[0],
    )
    return {"tags": [{"tag": tag, "confidence": conf} for tag, conf in items]}


def build_tags_shadow_row(
    *,
    namespace: str,
    article_id: str,
    source: str,
    baseline_hits: Any,
    candidate_hits: Any,
    baseline_engine: str = "llm",
    baseline_model: str = "",
    baseline_prompt_version: str = "",
    baseline_fallback_reason: str = "",
    ref_key: str = "",
) -> dict[str, Any]:
    base_ids = _tag_ids(baseline_hits)
    cand_ids = _tag_ids(candidate_hits)
    base_confs = [float(getattr(h, "confidence", 0.0) or 0.0) for h in (baseline_hits or [])]
    cand_confs = [float(getattr(h, "confidence", 0.0) or 0.0) for h in (candidate_hits or [])]
    base_engine = str(baseline_engine or "llm")
    base_version = baseline_model if base_engine == "llm" else TAGS_RULE_VERSION
    base_prompt = baseline_prompt_version if base_engine == "llm" else ""
    return _base_row(
        namespace=namespace,
        article_id=article_id,
        source=source,
        stage="tags",
        dimension="",
        baseline_engine=base_engine,
        baseline_version=base_version,
        baseline_prompt_version=base_prompt,
        baseline_confidence=_conf(max(base_confs) if base_confs else 0.0),
        baseline_label=",".join(base_ids),
        baseline_value=_tag_payload(baseline_hits),
        candidate_engine="rules",
        candidate_version=TAGS_RULE_VERSION,
        candidate_confidence=_conf(max(cand_confs) if cand_confs else 0.0),
        candidate_label=",".join(cand_ids),
        candidate_value=_tag_payload(candidate_hits),
        agree=set(base_ids) == set(cand_ids),
        fallback_reason=baseline_fallback_reason,
        ref_key=ref_key,
    )


def build_value_shadow_row(
    *,
    namespace: str,
    article_id: str,
    source: str,
    baseline: Mapping[str, Any],
    candidate: Mapping[str, Any],
    baseline_model: str = "",
    baseline_prompt_version: str = "",
    baseline_fallback_reason: str = "",
    ref_key: str = "",
) -> dict[str, Any] | None:
    if not baseline or not candidate:
        return None
    base_raw = baseline.get("value_score")
    cand_raw = candidate.get("value_score")
    try:
        if base_raw is None or cand_raw is None:
            return None
        base_score = float(base_raw)
        cand_score = float(cand_raw)
    except (TypeError, ValueError):
        return None
    base_engine = str(baseline.get("engine") or "")
    base_band = str(baseline.get("value_band") or "")
    cand_band = str(candidate.get("value_band") or "")
    base_version = baseline_model if base_engine == "llm" else VALUE_RULE_VERSION
    base_prompt = baseline_prompt_version if base_engine == "llm" else ""
    agree = base_band == cand_band and abs(base_score - cand_score) <= AGREE_TOLERANCE + 1e-9
    return _base_row(
        namespace=namespace,
        article_id=article_id,
        source=source,
        stage="value",
        dimension="",
        baseline_engine=base_engine,
        baseline_version=base_version,
        baseline_prompt_version=base_prompt,
        baseline_confidence=_conf(base_score),
        baseline_label=base_band,
        baseline_value={"value_score": round(base_score, 4), "value_band": base_band},
        candidate_engine="rules",
        candidate_version=VALUE_RULE_VERSION,
        candidate_confidence=_conf(cand_score),
        candidate_label=cand_band,
        candidate_value={"value_score": round(cand_score, 4), "value_band": cand_band},
        agree=agree,
        fallback_reason=baseline_fallback_reason,
        ref_key=ref_key,
    )


def insert_shadow_rows(
    conn: Any, rows: list[dict[str, Any]] | None, *, now: dt.datetime | None = None
) -> int:
    """Best-effort insert into analysis_shadow_results; never raises to caller."""
    if not rows:
        return 0
    created = _now_sql(now)
    values: list[tuple[Any, ...]] = []
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        item = dict(row)
        item["created_at"] = item.get("created_at") or created
        values.append(tuple(item.get(column) for column in COLUMNS))
    if not values:
        return 0
    placeholders = ",".join("?" for _ in COLUMNS)
    columns = ",".join(COLUMNS)
    savepoint = "wp6_shadow_insert"
    try:
        conn.execute(f"SAVEPOINT {savepoint}")
        conn.executemany(
            f"INSERT INTO analysis_shadow_results ({columns}) VALUES ({placeholders})",
            values,
        )
        conn.execute(f"RELEASE {savepoint}")
        return len(values)
    except Exception as exc:
        try:
            conn.execute(f"ROLLBACK TO {savepoint}")
            conn.execute(f"RELEASE {savepoint}")
        except Exception:
            pass
        LOG.warning("shadow 结果写入失败（忽略，不影响主路径）: %s", type(exc).__name__)
        return 0
