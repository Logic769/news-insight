"""WP9 收藏批量删除的验证与结果整形辅助（纯函数，不直接写库）。"""

from __future__ import annotations

import re
from typing import Any

from app import wire

MAX_BATCH = 100
_ARTICLE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$")


def is_valid_article_id(value: str) -> bool:
    return bool(isinstance(value, str) and _ARTICLE_ID_RE.match(value))


def normalize_article_ids(raw_ids: list[str]) -> list[str]:
    """按首次出现顺序去重；空数组/超限抛统一错误信封。"""
    if not raw_ids:
        raise wire.http_error(
            422,
            "article_ids 不能为空",
            code="validation_error",
            details=[{"loc": ["body", "article_ids"], "msg": "至少需要 1 个 article_id", "type": "value_error"}],
            retryable=False,
        )
    if len(raw_ids) > MAX_BATCH:
        raise wire.http_error(
            422,
            f"批量操作最多 {MAX_BATCH} 条",
            code="batch_too_large",
            details={"max_batch": MAX_BATCH, "requested": len(raw_ids)},
            retryable=False,
        )
    seen: set[str] = set()
    unique: list[str] = []
    for item in raw_ids:
        if item in seen:
            continue
        seen.add(item)
        unique.append(item)
    return unique


def build_results(unique_ids: list[str], existing: set[str]) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    for article_id in unique_ids:
        if not is_valid_article_id(article_id):
            results.append(
                {
                    "article_id": article_id,
                    "status": "invalid",
                    "removed": False,
                    "removed_count": 0,
                    "code": "invalid_article_id",
                    "retryable": False,
                }
            )
        elif article_id in existing:
            results.append(
                {
                    "article_id": article_id,
                    "status": "removed",
                    "removed": True,
                    "removed_count": 1,
                    "code": None,
                    "retryable": False,
                }
            )
        else:
            results.append(
                {
                    "article_id": article_id,
                    "status": "already_absent",
                    "removed": False,
                    "removed_count": 0,
                    "code": "not_favorited",
                    "retryable": False,
                }
            )
    return results
