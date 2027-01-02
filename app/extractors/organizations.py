"""机构类字段 extractor：issuing_authority（发文/发布/组织单位）。"""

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

# 机构名后缀：只接受明确带机关/单位后缀的名称，避免把普通名词当机构。
_ORG_SUFFIX = (
    r"(?:人民政府|政府|办公厅|办公室|委员会|管理委员会|管理局|监督管理局|"
    r"服务中心|研究院|研究所|中心|协会|学会|联合会|基金会|银行|信用社|"
    r"学校|大学|集团|厅|局|委|部|院|所)"
)
_ORG_NAME = rf"[\u4e00-\u9fa5]{{2,34}}?{_ORG_SUFFIX}"

# 明确标签：「发文机关：XX省科学技术厅」等。
_LABEL_RE = re.compile(
    r"(?:发文机关|发文单位|发文机构|发布机关|发布单位|发布机构|印发机关|印发单位|"
    r"制定机关|制定单位|组织单位|主办单位|承办单位|主管单位|主管部门|受理单位|"
    r"申报组织单位)\s*[：:]\s*([^\n。；;，,]{2,60})"
)

# 红头/标题开头：「XX省科学技术厅关于…」「XX省科学技术厅\n关于…」。
_HEADER_RE = re.compile(
    rf"(?m)^[ \t]*([\u4e00-\u9fa5]{{2,34}}?{_ORG_SUFFIX})[ \t]*\r?\n?[ \t]*关于"
)

# 落款：机构单独一行，下一行是完整日期（允许「（盖章）」后缀）。
_SIGNATURE_RE = re.compile(
    rf"(?m)^[ \t]*([\u4e00-\u9fa5]{{2,34}}?{_ORG_SUFFIX})"
    r"(?:[ \t]*[（(](?:盖章|代章)[）)])?[ \t]*\r?\n[ \t]*"
    r"\d{4}[ \t]*年[ \t]*\d{1,2}[ \t]*月[ \t]*\d{1,2}[ \t]*日"
)

_GENERIC_NAMES = {
    "人民政府", "政府", "办公厅", "办公室", "委员会", "管理委员会", "管理局",
    "监督管理局", "服务中心", "研究院", "研究所", "中心", "协会", "学会",
    "联合会", "基金会", "银行", "信用社", "学校", "大学", "集团", "厅", "局",
    "委", "部", "院", "所", "主管部门", "主管单位", "组织单位", "主办单位",
    "承办单位", "发文机关", "发文单位", "发布机关", "发布单位", "申报单位",
    "有关单位", "相关部门", "有关部门", "各级政府", "各部门", "各单位",
}
_RECIPIENT_PREFIXES = ("各", "有关", "相关", "各级", "全市", "全县", "全区", "本单位", "我", "贵", "该")
_ANNOTATION_RE = re.compile(r"[（(](?:盖章|代章|试行|征求意见稿)[）)]")
_JOIN_SPLIT_RE = re.compile(r"\s*[、和及]\s*")


def _looks_like_org(value: str) -> bool:
    name = value.strip()
    if not name or name in _GENERIC_NAMES:
        return False
    if any(name.startswith(prefix) for prefix in _RECIPIENT_PREFIXES):
        return False
    if len(name) > 34:
        return False
    if "关于" in name or "申报单位" in name or "有关" in name:
        return False
    if re.search(_ORG_SUFFIX + r"$", name) is None:
        return False
    # 允许「国务院」「科技部」这类三字机构；两字及以下只保留明确白名单。
    if len(name) < 3 and name not in {"中办", "国办"}:
        return False
    return True


def _clean_org(value: str) -> str:
    name = _ANNOTATION_RE.sub("", value or "").strip()
    name = re.sub(r"\s+", "", name)
    return name.strip("：:，,。；;、（）()《》<>")


def _split_joint(name: str) -> list[str]:
    if not any(sep in name for sep in "、和及"):
        return [name]
    parts = [part for part in _JOIN_SPLIT_RE.split(name) if part]
    if len(parts) > 1 and all(_looks_like_org(part) for part in parts):
        return parts
    return [name]


def _candidate(name: str) -> tuple[str, list[str]] | None:
    raw = (name or "").strip()
    if not raw or raw.endswith(("、", "和", "及", "，", ",")):
        return None
    cleaned = _clean_org(raw)
    if not cleaned:
        return None
    for sep in ("、", "及", "和"):
        if sep in cleaned:
            head, tail = cleaned.rsplit(sep, 1)
            if head and tail and _looks_like_org(head) and not _looks_like_org(tail):
                return None
    parts = _split_joint(cleaned)
    if not all(_looks_like_org(part) for part in parts):
        return None
    return cleaned, parts


class OrganizationExtractor(FieldExtractor):
    """发文/发布/组织单位：支持标签、红头标题与落款三种高精度来源。

    只对 schema 声明了 issuing_authority 的类生效。来源不明、收文对象（各市局）、
    泛称（有关部门/有关单位）不产出；多个不同机构候选保留首个但降置信并标
    multiple_organization_candidates；联合发文标 joint_issuers 并降置信。
    """

    field_names = ("issuing_authority",)
    version = RULE_VERSION

    def extract(
        self,
        text: str,
        fields: dict[str, dict[str, Any]],
        context: ExtractorContext,
    ) -> dict[str, FieldExtraction]:
        if "issuing_authority" not in fields or not text:
            return {}
        found: list[tuple[int, int, str, float, tuple[str, ...]]] = []
        for match in _LABEL_RE.finditer(text):
            candidate = _candidate(match.group(1))
            if candidate is None:
                continue
            name, parts = candidate
            warnings: tuple[str, ...] = ("joint_issuers",) if len(parts) > 1 else ()
            confidence = 0.80 if len(parts) > 1 else 0.86
            start = match.start(1)
            end = start + len(match.group(1).rstrip())
            found.append((start, end, name, confidence, warnings))
        for match in _HEADER_RE.finditer(text):
            candidate = _candidate(match.group(1))
            if candidate is None:
                continue
            name, parts = candidate
            warnings = ("joint_issuers",) if len(parts) > 1 else ()
            confidence = 0.62 if len(parts) > 1 else 0.72
            found.append((match.start(1), match.end(1), name, confidence, warnings))
        for match in _SIGNATURE_RE.finditer(text):
            candidate = _candidate(match.group(1))
            if candidate is None:
                continue
            name, parts = candidate
            warnings = ("joint_issuers",) if len(parts) > 1 else ()
            confidence = 0.68 if len(parts) > 1 else 0.80
            found.append((match.start(1), match.end(1), name, confidence, warnings))
        if not found:
            return {}
        found.sort(key=lambda item: item[0])
        first = found[0]
        start, end, name, confidence, warnings = first
        warning_list = list(warnings)
        distinct = {item[2] for item in found}
        if len(distinct) > 1:
            warning_list.append("multiple_organization_candidates")
            confidence = min(confidence, 0.45)
        return {
            "issuing_authority": FieldExtraction(
                value=name,
                normalized_value=name,
                evidence_span=(start, end),
                confidence=clamp_confidence(confidence),
                engine=RULE_ENGINE,
                version=RULE_VERSION,
                warnings=tuple(warning_list),
            )
        }

