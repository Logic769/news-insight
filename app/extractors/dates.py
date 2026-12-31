"""日期类字段 extractor：deadline / deadline_raw / validity_period。"""

from __future__ import annotations

import re
from typing import Any

from app.extractors.base import (
    RULE_ENGINE,
    RULE_VERSION,
    ExtractorContext,
    FieldExtraction,
    FieldExtractor,
    clamp_confidence,
    locate_span,
)

_RELATIVE_CONFIDENCE = 0.80
_ABS_CONFIDENCE = 0.85
_MONTH_DAY_CONFIDENCE = 0.78
_MONTH_END_CONFIDENCE = 0.75
_RANGE_CONFIDENCE = 0.82
_EXTENSION_CONFIDENCE = 0.85
_WORKDAY_CONFIDENCE_CAP = 0.65
_AMBIGUOUS_CONFIDENCE_CAP = 0.45


def _overlaps(first: tuple[int, int], second: tuple[int, int]) -> bool:
    return not (first[1] <= second[0] or first[0] >= second[1])


def _collect_deadline_mentions(
    text: str, base: Any
) -> list[tuple[int, int, str]]:
    from app import extraction as ext

    mentions: list[tuple[int, int, str]] = []
    range_spans: list[tuple[int, int]] = []
    for match in ext._DEADLINE_RANGE_RE.finditer(text):
        span = (match.start(), match.end())
        range_spans.append(span)
        value = ext._resolve_range_end(match.group(1), match.group(2), base)
        if value:
            mentions.append((span[0], span[1], value))
    for _, pattern in ext._RULE_PATTERNS:
        for match in re.finditer(pattern, text):
            span = (match.start(), match.end())
            if any(_overlaps(span, range_span) for range_span in range_spans):
                continue
            raw = match.group(0).strip()
            value = ext.normalize_deadline(raw, base, count_workdays=True)
            if value:
                mentions.append((span[0], span[1], value))
    mentions.sort(key=lambda item: (item[0], -(item[1] - item[0])))
    deduped: list[tuple[int, int, str]] = []
    for item in mentions:
        if any(_overlaps((item[0], item[1]), (other[0], other[1])) for other in deduped):
            continue
        deduped.append(item)
    return deduped


class DeadlineExtractor(FieldExtractor):
    """沿用既有高精度截止日期规则，输出 deadline 与 deadline_raw。

    原有顺序保持不变：延期/延长 -> 截止区间右端 -> 单日期模式（相对/绝对/月日/月底）。
    工作日按周一至周五推进（未建模法定节假日，降低 confidence 并标 warning）；
    跨分支（多个日期/相对vs绝对/区间vs单日期）出现不同截止候选时保留首个但降置信、
    标 multiple_deadline_candidates，不猜。
    """

    field_names = ("deadline", "deadline_raw")
    version = RULE_VERSION

    def extract(
        self,
        text: str,
        fields: dict[str, dict[str, Any]],
        context: ExtractorContext,
    ) -> dict[str, FieldExtraction]:
        if "deadline" not in fields or not text:
            return {}
        from app import extraction as ext

        deadline: str | None = None
        raw = ""
        span: tuple[int, int] | None = None
        confidence = 0.0
        warnings: list[str] = []
        branch = ""
        superseded_value: str | None = None

        extension = ext._extension_match(text)
        if extension is not None:
            deadline = ext._resolve_range_end(
                extension.source, extension.target, context.base
            )
            if deadline:
                raw = extension.raw
                span = locate_span(text, raw)
                confidence = _EXTENSION_CONFIDENCE
                branch = "extension"
                if extension.source:
                    superseded_value = ext.normalize_deadline(
                        extension.source, context.base, count_workdays=True
                    )
        else:
            range_match = ext._DEADLINE_RANGE_RE.search(text)
            if range_match is not None:
                deadline = ext._resolve_range_end(
                    range_match.group(1), range_match.group(2), context.base
                )
                if deadline:
                    raw = range_match.group(0).strip()
                    span = (range_match.start(), range_match.end())
                    confidence = _RANGE_CONFIDENCE
                    branch = "range"
            else:
                for label, pattern in ext._RULE_PATTERNS:
                    match = re.search(pattern, text)
                    if not match:
                        continue
                    raw = match.group(0).strip()
                    value = ext.normalize_deadline(raw, context.base, count_workdays=True)
                    if value is None:
                        continue
                    deadline = value
                    span = (match.start(), match.end())
                    confidence = {
                        "relative": _RELATIVE_CONFIDENCE,
                        "absolute": _ABS_CONFIDENCE,
                        "month_day": _MONTH_DAY_CONFIDENCE,
                        "month_end": _MONTH_END_CONFIDENCE,
                    }.get(label, _MONTH_END_CONFIDENCE)
                    branch = label
                    break

        if deadline is None:
            return {}
        if span is None:
            span = locate_span(text, raw)
        if branch == "relative" and "工作日" in raw:
            warnings.append("workday_holidays_not_modeled")
            confidence = min(confidence, _WORKDAY_CONFIDENCE_CAP)

        # M4：跨分支收集所有截止候选，排除已选分支自身、区间内部日期以及延期公告
        # 被明确取代的原截止日；只要存在不同日期就降置信并标冲突 warning。
        mentions = _collect_deadline_mentions(text, context.base)
        if branch == "extension" and span is not None:
            mentions = [
                item
                for item in mentions
                if not _overlaps((item[0], item[1]), span)
            ]
        if superseded_value:
            mentions = [item for item in mentions if item[2] != superseded_value]
        distinct_values = {deadline}
        for item in mentions:
            if item[2] != deadline:
                distinct_values.add(item[2])
        if len(distinct_values) > 1:
            if "multiple_deadline_candidates" not in warnings:
                warnings.append("multiple_deadline_candidates")
            confidence = min(confidence, _AMBIGUOUS_CONFIDENCE_CAP)

        confidence = clamp_confidence(confidence)
        warning_tuple = tuple(warnings)
        out: dict[str, FieldExtraction] = {
            "deadline": FieldExtraction(
                value=deadline,
                normalized_value=deadline,
                evidence_span=span,
                confidence=confidence,
                engine=RULE_ENGINE,
                version=RULE_VERSION,
                warnings=warning_tuple,
            )
        }
        if "deadline_raw" in fields:
            out["deadline_raw"] = FieldExtraction(
                value=raw,
                normalized_value=raw,
                evidence_span=span,
                confidence=confidence,
                engine=RULE_ENGINE,
                version=RULE_VERSION,
                warnings=warning_tuple,
            )
        return out

_VALIDITY_FULL_RE = re.compile(
    r"自[^。；\n]{0,40}?起(?:施行|实施|执行|生效)[^。；\n]{0,12}?"
    r"有效期(?:为|是|：|:)?\s*[^。；\n，,]{1,20}"
)
_VALIDITY_SIMPLE_RE = re.compile(
    r"有效期(?:为|是|：|:)?\s*(?:长期|(?:\d+|[一二三四五六七八九十]+)\s*(?:年|个月|月))"
)
_VALIDITY_LONG_RE = re.compile(r"(?<!非)(?<!不)长期有效")
_VALIDITY_PERIOD_RE = re.compile(r"(\d+|[一二三四五六七八九十]+)\s*(年|个月|月)")
_CN_DIGITS = {
    "一": 1, "二": 2, "三": 3, "四": 4, "五": 5,
    "六": 6, "七": 7, "八": 8, "九": 9, "十": 10,
}


def _cn_number(token: str) -> int | None:
    token = token.strip()
    if token.isdigit():
        return int(token)
    if not token:
        return None
    if token == "十":
        return 10
    if "十" in token:
        head, _, tail = token.partition("十")
        tens = (_CN_DIGITS.get(head, 0) or 1) if head else 1
        ones = _CN_DIGITS.get(tail, 0) if tail else 0
        return tens * 10 + ones
    return _CN_DIGITS.get(token)


def _normalize_validity(raw: str) -> dict[str, Any] | None:
    if "长期" in raw:
        return {"kind": "long_term"}
    matches = list(_VALIDITY_PERIOD_RE.finditer(raw))
    if not matches:
        return None
    # 「自2026年1月1日起施行，有效期5年」取最后一段（有效期后的期间），
    # 避免把施行年份误当成有效期长度。
    match = matches[-1]
    count = _cn_number(match.group(1))
    if not count:
        return None
    months = count * 12 if match.group(2) == "年" else count
    return {"kind": "fixed", "months": months}


class ValidityPeriodExtractor(FieldExtractor):
    """有效期原文表述：长期有效 / 有效期N年 / 自...施行，有效期...。"""

    field_names = ("validity_period",)
    version = RULE_VERSION

    def extract(
        self,
        text: str,
        fields: dict[str, dict[str, Any]],
        context: ExtractorContext,
    ) -> dict[str, FieldExtraction]:
        if "validity_period" not in fields or not text:
            return {}
        candidates: list[tuple[int, int, str]] = []
        for pattern in (_VALIDITY_FULL_RE, _VALIDITY_SIMPLE_RE, _VALIDITY_LONG_RE):
            for match in pattern.finditer(text):
                candidates.append((match.start(), match.end(), match.group(0).strip()))
        if not candidates:
            return {}
        # 重叠片段保留更长者（完整「自...施行，有效期N年」优先于「有效期N年」）。
        candidates.sort(key=lambda item: (item[0], -(item[1] - item[0])))
        chosen: list[tuple[int, int, str]] = []
        for item in candidates:
            if chosen and item[0] < chosen[-1][1]:
                if (item[1] - item[0]) > (chosen[-1][1] - chosen[-1][0]):
                    chosen[-1] = item
                continue
            chosen.append(item)
        first_start, first_end, first_raw = chosen[0]
        normalized = _normalize_validity(first_raw)
        if normalized is None:
            return {}
        warnings: list[str] = []
        confidence = 0.80
        distinct: list[str] = []
        for _, _, raw in chosen:
            norm = _normalize_validity(raw)
            if norm is not None:
                key = str(sorted(norm.items()))
                if key not in distinct:
                    distinct.append(key)
        if len(distinct) > 1:
            warnings.append("multiple_validity_candidates")
            confidence = _AMBIGUOUS_CONFIDENCE_CAP
        return {
            "validity_period": FieldExtraction(
                value=first_raw,
                normalized_value=normalized,
                evidence_span=(first_start, first_end),
                confidence=clamp_confidence(confidence),
                engine=RULE_ENGINE,
                version=RULE_VERSION,
                warnings=tuple(warnings),
            )
        }

_EFFECTIVE_FULL_RE = re.compile(
    r"(?:自|于)\s*(\d{4}\s*[-/年]\s*\d{1,2}\s*[-/月]\s*\d{1,2}\s*日?)\s*(?:起)?\s*"
    r"(?:施行|实施|执行|生效)"
)
_EFFECTIVE_MD_RE = re.compile(
    r"(?:自|于)\s*(\d{1,2}\s*月\s*\d{1,2}\s*日)\s*(?:起)?\s*(?:施行|实施|执行|生效)"
)


class EffectiveDateExtractor(FieldExtractor):
    """施行/生效日期：自YYYY年M月D日起施行，允许早于发布日（allow_past）。"""

    field_names = ("effective_date",)
    version = RULE_VERSION

    def extract(
        self,
        text: str,
        fields: dict[str, dict[str, Any]],
        context: ExtractorContext,
    ) -> dict[str, FieldExtraction]:
        if "effective_date" not in fields or not text:
            return {}
        from app import extraction as ext

        found: list[tuple[int, int, str, float, tuple[str, ...]]] = []
        for match in _EFFECTIVE_FULL_RE.finditer(text):
            normalized = ext.normalize_deadline(match.group(1), context.base, allow_past=True)
            if normalized:
                found.append((match.start(), match.end(), normalized, 0.88, ()))
        if not found:
            for match in _EFFECTIVE_MD_RE.finditer(text):
                if context.base is None:
                    continue
                normalized = ext.normalize_deadline(match.group(1), context.base, allow_past=True)
                if normalized:
                    found.append(
                        (match.start(), match.end(), normalized, 0.68, ("year_inferred",))
                    )
        if not found:
            return {}
        found.sort(key=lambda item: item[0])
        first_start, first_end, first_value, first_conf, first_warnings = found[0]
        warnings = list(first_warnings)
        confidence = first_conf
        distinct = {item[2] for item in found}
        if len(distinct) > 1:
            warnings.append("multiple_effective_date_candidates")
            confidence = min(confidence, _AMBIGUOUS_CONFIDENCE_CAP)
        return {
            "effective_date": FieldExtraction(
                value=first_value,
                normalized_value=first_value,
                evidence_span=(first_start, first_end),
                confidence=clamp_confidence(confidence),
                engine=RULE_ENGINE,
                version=RULE_VERSION,
                warnings=tuple(warnings),
            )
        }
