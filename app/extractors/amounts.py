"""金额类字段 extractor：funding_amount / funding_standard。"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

from app.extractors.base import (
    RULE_ENGINE,
    RULE_VERSION,
    ExtractorContext,
    FieldExtraction,
    FieldExtractor,
    clamp_confidence,
)

_NUM = r"(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?|[零〇一二两三四五六七八九十百千壹贰叁肆伍陆柒捌玖拾佰仟]+"
_UNIT = r"(?:亿元|万元|亿|万|元)"
_UNIT_NEG = r"(?!元?(?:美|欧|港|台|日|英|外|澳|加|瑞|韩|新|卢|泰|俄))"
_ATOM_RE = re.compile(rf"(?<![\d.,])(?:人民币)?\s*({_NUM})\s*({_UNIT}){_UNIT_NEG}")
_RANGE_RE = re.compile(
    rf"(?<![\d.,])(?:人民币)?\s*({_NUM})\s*({_UNIT})?\s*(?:至|到|—|–|－|-|~|～)\s*"
    rf"(?:人民币)?\s*({_NUM})\s*({_UNIT}){_UNIT_NEG}"
)
_CN_DIGIT = {
    "零": 0, "〇": 0, "一": 1, "二": 2, "两": 2, "三": 3, "四": 4,
    "五": 5, "六": 6, "七": 7, "八": 8, "九": 9,
    "壹": 1, "贰": 2, "叁": 3, "肆": 4, "伍": 5, "陆": 6, "柒": 7,
    "捌": 8, "玖": 9,
}
_CN_SMALL_UNIT = {"十": 10, "拾": 10, "百": 100, "佰": 100, "千": 1000, "仟": 1000}
_UNIT_MULTIPLIER = {"亿元": 100_000_000.0, "万元": 10_000.0, "亿": 100_000_000.0, "万": 10_000.0, "元": 1.0}
_CLAUSE_SEPS = "，,；;。\n"
_FUNDING_KEYWORDS = (
    "资助", "补贴", "补助", "经费", "扶持", "支持", "奖励", "奖补", "资金",
    "额度", "标准", "给予", "最高", "一次性", "专项资金", "项目资金", "贴息", "返还",
)
_NEGATIVE_KEYWORDS = (
    "总投资", "投资总额", "投资额", "注册资本", "营业收入", "营收", "产值",
    "销售额", "纳税", "资产总额", "固定资产", "研发投入", "研发费用", "利润", "税收",
)
_UPPER_LIMIT_WORDS = ("不超过", "不高于", "不得超过", "最高", "上限", "至多", "最多")
_LOWER_LIMIT_WORDS = ("不低于", "不少于", "最低", "至少")
_PERCENT_RE = re.compile(r"(\d+(?:\.\d+)?)\s*%|百分之([零〇一二两三四五六七八九十百千壹贰叁肆伍陆柒捌玖拾佰仟]+)")
_RATIO_FUNDING_WORDS = ("补助", "补贴", "奖励", "资助", "支持", "贴息", "返还", "给予")


@dataclass(frozen=True)
class _AmountCandidate:
    start: int
    end: int
    value: str
    normalized: dict[str, Any]
    confidence: float
    warnings: tuple[str, ...]


def _parse_number(token: str) -> float | None:
    token = token.strip().replace(",", "")
    if not token:
        return None
    if token[0].isdigit():
        try:
            return float(token)
        except ValueError:
            return None
    section = 0
    number = 0
    for ch in token:
        if ch in _CN_DIGIT:
            number = _CN_DIGIT[ch]
        elif ch in _CN_SMALL_UNIT:
            unit = _CN_SMALL_UNIT[ch]
            if number == 0:
                number = 1
            section += number * unit
            number = 0
        else:
            return None
    return float(section + number)


def _to_yuan(number_token: str, unit: str) -> float | None:
    number = _parse_number(number_token)
    if number is None:
        return None
    multiplier = _UNIT_MULTIPLIER.get(unit)
    if multiplier is None:
        return None
    return round(number * multiplier, 6)


def _clause_bounds(text: str, start: int, end: int) -> tuple[int, int]:
    left = max(text.rfind(ch, 0, start) for ch in _CLAUSE_SEPS) + 1
    rights = [text.find(ch, end) for ch in _CLAUSE_SEPS]
    right = min([pos for pos in rights if pos >= 0] + [len(text)])
    return left, right


def _funding_qualified(text: str, start: int, end: int) -> bool:
    clause_start, clause_end = _clause_bounds(text, start, end)
    prefix = text[clause_start:start]
    suffix = text[end:clause_end]
    last_neg = max((prefix.rfind(word) for word in _NEGATIVE_KEYWORDS), default=-1)
    last_pos = max((prefix.rfind(word) for word in _FUNDING_KEYWORDS), default=-1)
    if last_pos >= 0 and last_pos > last_neg:
        return True
    if last_neg == -1 and suffix.lstrip().startswith(("的", "，", ",")):
        suffix = suffix.lstrip().lstrip("的，,").lstrip()
    if last_neg == -1 and any(suffix.startswith(word) for word in _FUNDING_KEYWORDS):
        return True
    # 同一句（未跨句号/分号）前面分句已有资助语境时，允许「单个企业不超过200万元」
    # 这类承接分句，但当前分句不得带投资/营收等否定词，且需有上下限/单个主体等限定。
    if last_neg == -1:
        sentence_start = max(
            (text.rfind(ch, 0, clause_start) for ch in "。；;\n"), default=-1
        ) + 1
        preceding = text[sentence_start:clause_start]
        if any(word in preceding for word in _FUNDING_KEYWORDS) and not any(
            word in preceding for word in _NEGATIVE_KEYWORDS
        ):
            if any(word in prefix for word in _UPPER_LIMIT_WORDS + _LOWER_LIMIT_WORDS) or any(
                word in prefix for word in ("单个", "每家", "每人", "最高")
            ):
                return True
    return False


def _limit_of(text: str, start: int, end: int) -> str | None:
    clause_start, _ = _clause_bounds(text, start, end)
    prefix = text[max(clause_start, start - 10):start]
    for word in _UPPER_LIMIT_WORDS:
        if word in prefix:
            return "upper"
    for word in _LOWER_LIMIT_WORDS:
        if word in prefix:
            return "lower"
    return None


def _collect_amount_candidates(text: str) -> list[_AmountCandidate]:
    candidates: list[_AmountCandidate] = []
    range_spans: list[tuple[int, int]] = []
    for match in _RANGE_RE.finditer(text):
        range_spans.append((match.start(), match.end()))
        left_num, left_unit, right_num, right_unit = match.groups()
        unit = left_unit or right_unit
        minimum = _to_yuan(left_num, unit)
        maximum = _to_yuan(right_num, right_unit)
        if minimum is None or maximum is None or minimum > maximum:
            continue
        if not _funding_qualified(text, match.start(), match.end()):
            continue
        left_unit_text = left_unit or ""
        value = f"{left_num}{left_unit_text}至{right_num}{right_unit}"
        normalized = {
            "currency": "CNY",
            "unit": "yuan",
            "kind": "range",
            "min": minimum,
            "max": maximum,
        }
        candidates.append(
            _AmountCandidate(
                start=match.start(),
                end=match.end(),
                value=value,
                normalized=normalized,
                confidence=0.76,
                warnings=("range_amount",),
            )
        )
    for match in _ATOM_RE.finditer(text):
        if any(start <= match.start() and match.end() <= end for start, end in range_spans):
            continue
        num, unit = match.groups()
        yuan = _to_yuan(num, unit)
        if yuan is None:
            continue
        if not _funding_qualified(text, match.start(), match.end()):
            continue
        limit = _limit_of(text, match.start(), match.end())
        normalized = {
            "currency": "CNY",
            "unit": "yuan",
            "kind": "single",
            "amount": yuan,
        }
        warnings: list[str] = []
        if limit:
            normalized["limit"] = limit
            warnings.append("upper_limit" if limit == "upper" else "lower_limit")
        value = f"{num}{unit}"
        confidence = 0.78 if limit == "upper" else 0.75
        candidates.append(
            _AmountCandidate(
                start=match.start(),
                end=match.end(),
                value=value,
                normalized=normalized,
                confidence=confidence,
                warnings=tuple(warnings),
            )
        )
    candidates.sort(key=lambda item: item.start)
    return candidates


class AmountExtractor(FieldExtractor):
    """资助金额：支持中文单位（万/亿/元）、区间、上下限与多金额歧义降级。"""

    field_names = ("funding_amount",)
    version = RULE_VERSION

    def extract(
        self,
        text: str,
        fields: dict[str, dict[str, Any]],
        context: ExtractorContext,
    ) -> dict[str, FieldExtraction]:
        if "funding_amount" not in fields or not text:
            return {}
        candidates = _collect_amount_candidates(text)
        if not candidates:
            return {}
        chosen = candidates[0]
        warnings = list(chosen.warnings)
        confidence = chosen.confidence
        distinct = {
            (
                cand.normalized.get("kind"),
                cand.normalized.get("amount"),
                cand.normalized.get("min"),
                cand.normalized.get("max"),
            )
            for cand in candidates
        }
        if len(distinct) > 1:
            warnings.append("multiple_amount_candidates")
            confidence = min(confidence, 0.45)
        return {
            "funding_amount": FieldExtraction(
                value=chosen.value,
                normalized_value=chosen.normalized,
                evidence_span=(chosen.start, chosen.end),
                confidence=clamp_confidence(confidence),
                engine=RULE_ENGINE,
                version=RULE_VERSION,
                warnings=tuple(warnings),
            )
        }


def _parse_percent(match: re.Match[str]) -> float | None:
    if match.group(1) is not None:
        try:
            return float(match.group(1))
        except ValueError:
            return None
    token = match.group(2) or ""
    if not token:
        return None
    section = 0
    number = 0
    for ch in token:
        if ch in _CN_DIGIT:
            number = _CN_DIGIT[ch]
        elif ch in _CN_SMALL_UNIT:
            unit = _CN_SMALL_UNIT[ch]
            if number == 0:
                number = 1
            section += number * unit
            number = 0
        else:
            return None
    return float(section + number)


def normalize_amount_value(raw: str) -> dict[str, Any] | None:
    """把独立金额文本（gold 标准值或预测值）归一为数值+单位语义，供评估比较。"""
    text = (raw or "").strip()
    if not text:
        return None
    range_match = _RANGE_RE.search(text)
    if range_match is not None:
        left_num, left_unit, right_num, right_unit = range_match.groups()
        unit = left_unit or right_unit
        minimum = _to_yuan(left_num, unit)
        maximum = _to_yuan(right_num, right_unit)
        if minimum is not None and maximum is not None and minimum <= maximum:
            return {
                "currency": "CNY",
                "unit": "yuan",
                "kind": "range",
                "min": minimum,
                "max": maximum,
            }
    atom_match = _ATOM_RE.search(text)
    if atom_match is not None:
        num, unit = atom_match.groups()
        amount = _to_yuan(num, unit)
        if amount is not None:
            return {
                "currency": "CNY",
                "unit": "yuan",
                "kind": "single",
                "amount": amount,
            }
    return None


def parse_percent_value(raw: str) -> float | None:
    """从文本中提取百分比数值（支持 30%、百分之三十、百分之百）。"""
    match = _PERCENT_RE.search(raw or "")
    if match is None:
        return None
    return _parse_percent(match)


class FundingStandardExtractor(FieldExtractor):
    """补助比例/计算方式：按实际投入的30%给予补助等。"""

    field_names = ("funding_standard",)
    version = RULE_VERSION

    def extract(
        self,
        text: str,
        fields: dict[str, dict[str, Any]],
        context: ExtractorContext,
    ) -> dict[str, FieldExtraction]:
        if "funding_standard" not in fields or not text:
            return {}
        found: list[tuple[int, int, str, dict[str, Any]]] = []
        for match in re.finditer(r"[^。；;\n，,]+", text):
            clause = match.group(0)
            pct_match = _PERCENT_RE.search(clause)
            if pct_match is None:
                continue
            if not any(word in clause for word in _RATIO_FUNDING_WORDS):
                continue
            percent = _parse_percent(pct_match)
            if percent is None:
                continue
            start_in_clause = 0
            end_in_clause = len(clause)
            # 去掉「对符合条件企业」这类主语前缀，从「按/按照/依据/根据」开始，
            # 与 schema 示例「按实际投入的30%给予补助」保持一致。
            anchor_positions = [
                pos
                for anchor in ("按照", "依据", "根据", "按")
                if (pos := clause.rfind(anchor, 0, pct_match.start())) >= 0
            ]
            if anchor_positions:
                start_in_clause = min(anchor_positions)
            if end_in_clause - start_in_clause > 80:
                start_in_clause = max(start_in_clause, pct_match.start() - 30)
                end_in_clause = min(end_in_clause, pct_match.end() + 30)
            segment = clause[start_in_clause:end_in_clause]
            leading = len(segment) - len(segment.lstrip())
            trailing = len(segment) - len(segment.rstrip())
            raw_start = start_in_clause + leading
            raw_end = end_in_clause - trailing
            raw = clause[raw_start:raw_end]
            found.append(
                (
                    match.start() + raw_start,
                    match.start() + raw_end,
                    raw,
                    {"kind": "ratio", "percent": percent},
                )
            )
        if not found:
            return {}
        first_start, first_end, first_raw, first_norm = found[0]
        warnings: list[str] = []
        confidence = 0.75
        distinct = {str(sorted(item[3].items())) for item in found}
        if len(distinct) > 1:
            warnings.append("multiple_ratio_candidates")
            confidence = 0.45
        return {
            "funding_standard": FieldExtraction(
                value=first_raw,
                normalized_value=first_norm,
                evidence_span=(first_start, first_end),
                confidence=clamp_confidence(confidence),
                engine=RULE_ENGINE,
                version=RULE_VERSION,
                warnings=tuple(warnings),
            )
        }
