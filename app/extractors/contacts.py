"""联系人类字段 extractor：区分联系人/电话/邮箱上下文，排除监督举报等非联系渠道。"""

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
)

_LABEL_RE = re.compile(
    r"(?:电子邮箱|电子邮件|联系电话|咨询电话|联系方式|联系人|邮箱|E-?mail|email)"
    r"\s*[：:]\s*([^\n。；;]{2,80})",
    re.IGNORECASE,
)
_NEGATIVE_CONTEXT_RE = re.compile(r"投诉|举报|监督|纪检|传真|控告|申诉|信访")
_CONTEXT_DELIMS = "，,。；;\n"
_PHONE_RE = re.compile(
    r"(?<!\d)(?:\+?86[-\s]?)?"
    r"(?:1[3-9]\d{9}"
    r"|0\d{2,3}[-\s]?\d{7,8}(?:转\d+)?"
    r"|400[-\s]?\d{3}[-\s]?\d{4})(?!\d)"
)
_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_PERSON_RE = re.compile(
    r"联系人\s*[：:]\s*"
    r"([\u4e00-\u9fa5A-Za-z·]{2,8}"
    r"(?:\s*[、,，和及]\s*[\u4e00-\u9fa5A-Za-z·]{2,8})*)"
)
_PERSON_SPLIT_RE = re.compile(r"\s*[、,，和及]\s*")
_PERSON_SUFFIXES = ("联系电话", "联系方式", "电话", "手机", "邮箱", "联系")
_NON_PERSON = {"电话", "联系", "手机", "邮箱", "联系人"}


def _clean_person(raw: str) -> str:
    person = raw.strip()
    for suffix in _PERSON_SUFFIXES:
        if person.endswith(suffix) and len(person) > len(suffix):
            person = person[: -len(suffix)]
            break
    person = person.strip()
    if not person or person in _NON_PERSON:
        return ""
    return person


def _extract_persons(value: str) -> list[str]:
    persons: list[str] = []
    for match in _PERSON_RE.finditer(value):
        for token in _PERSON_SPLIT_RE.split(match.group(1)):
            person = _clean_person(token)
            if person and person not in persons:
                persons.append(person)
    return persons


def _has_negative_context(text: str, start: int) -> bool:
    """同句内标签前 16 字出现投诉/举报/监督/纪检/传真等即视为非联系渠道。"""
    window_start = max(0, start - 16)
    context_start = window_start
    for index in range(start - 1, window_start - 1, -1):
        if text[index] in _CONTEXT_DELIMS:
            context_start = index + 1
            break
    return _NEGATIVE_CONTEXT_RE.search(text[context_start:start]) is not None


class ContactExtractor(FieldExtractor):
    """联系人及联系电话/邮箱上下文。监督、举报、投诉、纪检、传真渠道不算联系人。"""

    field_names = ("contact",)
    version = RULE_VERSION

    def extract(
        self,
        text: str,
        fields: dict[str, dict[str, Any]],
        context: ExtractorContext,
    ) -> dict[str, FieldExtraction]:
        if "contact" not in fields or not text:
            return {}
        matches: list[re.Match[str]] = []
        pos = 0
        while pos < len(text):
            match = _LABEL_RE.search(text, pos)
            if match is None:
                break
            if _has_negative_context(text, match.start()):
                # 只跳过当前标签，避免吞掉同一行后面出现的正常联系人标签。
                pos = match.start() + 1
                continue
            matches.append(match)
            pos = match.end()
        if not matches:
            return {}
        pieces: list[str] = []
        for match in matches:
            piece = match.group(1).strip()
            if piece and piece not in pieces:
                pieces.append(piece)
        if not pieces:
            return {}
        value = "；".join(pieces)
        span = (matches[0].start(), matches[-1].end())
        combined = " ".join(pieces)
        window = text[span[0]:span[1]]
        persons = _extract_persons(window)
        person = persons[0] if persons else None
        phones: list[str] = []
        for phone in _PHONE_RE.findall(combined):
            if phone not in phones:
                phones.append(phone)
        emails: list[str] = []
        for email in _EMAIL_RE.findall(combined):
            if email not in emails:
                emails.append(email)
        if not persons and not phones and not emails:
            # 纯编号/统一社会信用代码/无法解析的占位文本不当作联系人，避免高置信误报。
            return {}
        warnings: list[str] = []
        if phones or emails:
            confidence = 0.82
        else:
            warnings.append("no_phone_or_email")
            confidence = 0.55
        # 多行「联系人/联系电话/邮箱」同一人只算一个联系人；仅多个人名、多号码
        # 或多邮箱才提示歧义。
        if len(persons) > 1 or len(phones) > 1 or len(emails) > 1:
            warnings.append("multiple_contact_candidates")
            confidence = min(confidence, 0.50)
        normalized = {
            "person": person,
            "phones": phones,
            "emails": emails,
        }
        return {
            "contact": FieldExtraction(
                value=value,
                normalized_value=normalized,
                evidence_span=span,
                confidence=clamp_confidence(confidence),
                engine=RULE_ENGINE,
                version=RULE_VERSION,
                warnings=tuple(warnings),
            )
        }
