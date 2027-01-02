"""WP5 字段级抽取的统一内部结构与共享工具。

统一结构（字段级）::

    {value, normalized_value, evidence_span, confidence, engine, version, warnings}

外部 `app.extraction.FieldValue` / `ExtractionResult` 保持向后兼容：新增属性均有默认值，
旧调用按位置构造仍然有效。
"""

from __future__ import annotations

import datetime as dt
import re
from dataclasses import dataclass
from typing import Any

RULE_ENGINE = "rules"
# 规则实现变更时同步提升版本，便于 shadow 对比与离线基准追溯。
RULE_VERSION = "rules-v2"


@dataclass(frozen=True)
class FieldExtraction:
    """单个字段的确定性抽取结果（内部统一结构）。"""

    value: Any
    normalized_value: Any = None
    evidence_span: tuple[int, int] | None = None
    confidence: float = 0.0
    engine: str = RULE_ENGINE
    version: str = RULE_VERSION
    warnings: tuple[str, ...] = ()

    def is_empty(self) -> bool:
        value = self.value
        if value is None:
            return True
        if isinstance(value, str):
            return value.strip() == ""
        if isinstance(value, (list, tuple, dict)):
            return len(value) == 0
        return False

    def to_dict(self) -> dict[str, Any]:
        span: dict[str, int] | None = None
        if self.evidence_span is not None:
            span = {"start": self.evidence_span[0], "end": self.evidence_span[1]}
        return {
            "value": self.value,
            "normalized_value": self.normalized_value,
            "evidence_span": span,
            "confidence": self.confidence,
            "engine": self.engine,
            "version": self.version,
            "warnings": list(self.warnings),
        }


@dataclass(frozen=True)
class ExtractorContext:
    """字段抽取上下文：发布时间基准与 schema 标识。"""

    base: dt.date | None = None
    schema_id: str = ""


class FieldExtractor:
    """字段级 extractor 基类。"""

    field_names: tuple[str, ...] = ()
    version: str = RULE_VERSION

    def extract(
        self,
        text: str,
        fields: dict[str, dict[str, Any]],
        context: ExtractorContext,
    ) -> dict[str, FieldExtraction]:
        raise NotImplementedError


def locate_span(text: str, needle: str) -> tuple[int, int] | None:
    """定位原文片段，返回 [start, end)；先精确匹配，再忽略空白匹配。"""
    if not text or not needle:
        return None
    idx = text.find(needle)
    if idx >= 0:
        return idx, idx + len(needle)
    compact_needle = re.sub(r"\s+", "", needle)
    if not compact_needle:
        return None
    positions = [i for i, ch in enumerate(text) if not ch.isspace()]
    compact = "".join(text[i] for i in positions)
    found = compact.find(compact_needle)
    if found < 0:
        return None
    start = positions[found]
    end = positions[found + len(compact_needle) - 1] + 1
    return start, end


def clamp_confidence(value: float) -> float:
    return max(0.0, min(1.0, float(value)))
