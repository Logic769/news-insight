"""字段级确定性 extractor 与候选模型适配器（WP5）。"""

from app.extractors.base import (
    RULE_ENGINE,
    RULE_VERSION,
    ExtractorContext,
    FieldExtraction,
    FieldExtractor,
    clamp_confidence,
    locate_span,
)

__all__ = [
    "RULE_ENGINE",
    "RULE_VERSION",
    "ExtractorContext",
    "FieldExtraction",
    "FieldExtractor",
    "clamp_confidence",
    "locate_span",
]
