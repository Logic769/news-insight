"""WP4 search budget configuration shared by settings and semantic search."""

from __future__ import annotations

import math
from typing import Any

# 0 means "legacy automatic value": min(per_category, rerank_max_per_category).
DEFAULT_CANDIDATE_K = 0
DEFAULT_RERANK_K = 0
MAX_CANDIDATE_K = 500
MAX_RERANK_K = 500
DEFAULT_RERANK_TIMEOUT_SECONDS = 2.0
MIN_RERANK_TIMEOUT_SECONDS = 0.01
MAX_RERANK_TIMEOUT_SECONDS = 60.0


def normalize_k(value: object, *, maximum: int) -> int:
    """Return a positive bounded int, or 0 when unset/invalid (safe legacy fallback)."""
    if value is None or isinstance(value, bool):
        return 0
    raw: Any = value
    try:
        parsed = int(raw)
    except (TypeError, ValueError):
        return 0
    if parsed <= 0 or parsed > maximum:
        return 0
    return parsed


def resolve_top_k(
    *,
    per_category: int,
    rerank_max_per_category: int,
    candidate_k: object = DEFAULT_CANDIDATE_K,
    rerank_k: object = DEFAULT_RERANK_K,
) -> tuple[int, int]:
    """Resolve (cosine candidate top-K, rerank top-K), both per category.

    Defaults preserve the legacy single k = min(per_category, rerank_max_per_category).
    An explicit candidate_k widens only the cosine candidate pool. An explicit
    rerank_k caps how many candidates per category enter rerank and is clamped to
    k_candidate. When rerank_k is unset the legacy limit (also clamped to
    k_candidate) is used instead of inheriting an enlarged candidate_k, so raising
    SEARCH_CANDIDATE_K alone can never silently expand the cross-encoder budget.
    """
    per = max(0, int(per_category or 0))
    legacy = max(0, min(per, int(rerank_max_per_category or 0)))
    explicit_candidate = normalize_k(candidate_k, maximum=MAX_CANDIDATE_K)
    explicit_rerank = normalize_k(rerank_k, maximum=MAX_RERANK_K)
    k_candidate = explicit_candidate if explicit_candidate > 0 else legacy
    if explicit_rerank > 0:
        k_rerank = min(explicit_rerank, k_candidate)
    else:
        k_rerank = min(legacy, k_candidate)
    return k_candidate, k_rerank


def normalize_rerank_timeout(
    value: object, default: float = DEFAULT_RERANK_TIMEOUT_SECONDS
) -> float:
    """Finite timeout in [MIN, MAX]; unset/invalid/out-of-range falls back safely."""
    if value is None or isinstance(value, bool):
        return default
    raw: Any = value
    try:
        parsed = float(raw)
    except (TypeError, ValueError):
        return default
    if not math.isfinite(parsed) or parsed < MIN_RERANK_TIMEOUT_SECONDS or parsed > MAX_RERANK_TIMEOUT_SECONDS:
        return default
    return parsed
