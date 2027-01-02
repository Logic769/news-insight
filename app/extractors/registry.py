"""字段级 extractor 注册表。"""

from __future__ import annotations

import datetime as dt
from typing import Any

from app.extractors.amounts import AmountExtractor, FundingStandardExtractor
from app.extractors.base import (
    RULE_ENGINE,
    RULE_VERSION,
    ExtractorContext,
    FieldExtraction,
    FieldExtractor,
)
from app.extractors.contacts import ContactExtractor
from app.extractors.dates import (
    DeadlineExtractor,
    EffectiveDateExtractor,
    ValidityPeriodExtractor,
)
from app.extractors.document_numbers import DocumentNumberExtractor
from app.extractors.organizations import OrganizationExtractor

_EXTRACTORS: tuple[FieldExtractor, ...] = (
    DeadlineExtractor(),
    EffectiveDateExtractor(),
    AmountExtractor(),
    ContactExtractor(),
    DocumentNumberExtractor(),
    ValidityPeriodExtractor(),
    FundingStandardExtractor(),
    OrganizationExtractor(),
)


def extract_field_extractions(
    schema: Any,
    text: str,
    base: dt.date | None,
) -> dict[str, FieldExtraction]:
    """按 schema 允许字段运行所有字段级 extractor，返回 name -> FieldExtraction。"""
    allowed = {str(field["name"]): field for field in getattr(schema, "fields", ())}
    if not allowed or not text:
        return {}
    context = ExtractorContext(base=base, schema_id=str(getattr(schema, "schema_id", "")))
    out: dict[str, FieldExtraction] = {}
    for extractor in _EXTRACTORS:
        if not any(name in allowed for name in extractor.field_names):
            continue
        produced = extractor.extract(text, allowed, context)
        for name, extraction in produced.items():
            if name in allowed and not extraction.is_empty():
                out[name] = extraction
    return out


def extractor_version() -> str:
    return RULE_VERSION


__all__ = [
    "RULE_ENGINE",
    "RULE_VERSION",
    "extract_field_extractions",
    "extractor_version",
]
