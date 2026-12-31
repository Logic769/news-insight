"""文号模式 extractor：国办发〔2026〕1号、浙科发[2026]12号、国务院令第123号。"""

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

_BRACKET_CORE_RE = re.compile(
    r"[〔\[【(（]\s*((?:19|20)\d{2})\s*[〕\]】)）]\s*第?\s*(\d{1,4})\s*号"
)
_ORDER_CORE_RE = re.compile(r"令\s*第\s*(\d{1,4})\s*号")
# 按长度倒序裁剪前缀中的介词/动词/泛称，避免把上下文吞进文号。
_PREFIX_TRIM = tuple(
    sorted(
        {
            "认真学习贯彻", "深入学习贯彻", "贯彻落实", "贯彻执行", "认真贯彻",
            "认真学习", "认真落实", "贯彻实施", "现将", "现予", "详见", "参见",
            "参照", "引用", "印发", "发布", "转发", "关于", "文号", "编号",
            "文件", "通知", "公告", "报告", "方案", "意见", "办法", "规定",
            "计划", "精神", "根据", "按照", "依据", "遵照", "依照", "落实",
            "贯彻", "执行", "学习", "宣传", "制订", "制定", "出台", "各地",
            "各部门", "各单位", "各级", "有关", "相关", "务必", "切实", "认真",
            "深入", "广泛", "积极", "及时", "迅速", "扎实", "全面", "严格",
            "请", "经", "现", "将", "于", "在", "是", "为", "由", "以", "并",
            "其", "要", "应", "须", "需",
        },
        key=len,
        reverse=True,
    )
)
_GENERIC_PREFIXES = {
    "文件", "通知", "公告", "报告", "方案", "意见", "办法", "规定", "计划",
    "精神", "材料", "表格", "证明", "说明", "名单", "目录", "事项", "项目",
    "年度", "总结", "请示", "批复", "复函", "附件",
}
_GENERIC_SUFFIXES = (
    "文件", "通知", "公告", "报告", "方案", "意见", "办法", "规定", "计划",
    "精神", "材料", "表格", "证明", "说明", "名单", "目录", "事项", "项目",
    "年度", "总结", "请示", "批复",
)
# 只按标点/空白断句，不把「和/与/及/的」当边界（机关名如「中华人民共和国」含「和」）。
_BOUNDARY_CHARS = set("。；;，,、：:（）()《》<>【】[]〔〕“”\"' \t\n\r")


def _scan_prefix(text: str, start: int) -> tuple[str, int]:
    index = start
    chars: list[str] = []
    while index > 0 and len(chars) < 16:
        ch = text[index - 1]
        if not ("\u4e00" <= ch <= "\u9fff") or ch in _BOUNDARY_CHARS:
            break
        chars.append(ch)
        index -= 1
    raw_prefix = "".join(reversed(chars))
    prefix = raw_prefix
    changed = True
    while changed and prefix:
        changed = False
        for trim in _PREFIX_TRIM:
            if prefix.startswith(trim):
                prefix = prefix[len(trim):]
                changed = True
                break
    trimmed_chars = len(raw_prefix) - len(prefix)
    return prefix, index + trimmed_chars


def _valid_prefix(prefix: str) -> bool:
    if not prefix:
        return False
    if prefix in _GENERIC_PREFIXES:
        return False
    if any(prefix.endswith(suffix) for suffix in _GENERIC_SUFFIXES):
        return False
    return True


class DocumentNumberExtractor(FieldExtractor):
    """高精度文号：机关代字 + 〔年份〕序号号，或令第N号。"""

    field_names = ("document_number",)
    version = RULE_VERSION

    def extract(
        self,
        text: str,
        fields: dict[str, dict[str, Any]],
        context: ExtractorContext,
    ) -> dict[str, FieldExtraction]:
        if "document_number" not in fields or not text:
            return {}
        candidates: list[tuple[int, int, str, str]] = []
        for match in _BRACKET_CORE_RE.finditer(text):
            year, seq = match.group(1), match.group(2)
            prefix, prefix_start = _scan_prefix(text, match.start())
            if not _valid_prefix(prefix):
                continue
            raw = re.sub(r"\s+", "", text[prefix_start:match.end()])
            canonical = f"{prefix}〔{year}〕{seq}号"
            candidates.append((prefix_start, match.end(), raw, canonical))
        for match in _ORDER_CORE_RE.finditer(text):
            seq = match.group(1)
            prefix, prefix_start = _scan_prefix(text, match.start())
            if not _valid_prefix(prefix):
                continue
            raw = re.sub(r"\s+", "", text[prefix_start:match.end()])
            canonical = f"{prefix}令第{seq}号"
            candidates.append((prefix_start, match.end(), raw, canonical))
        if not candidates:
            return {}
        candidates.sort(key=lambda item: item[0])
        # 同一文号重复引用去重。
        unique: list[tuple[int, int, str, str]] = []
        seen: set[str] = set()
        for item in candidates:
            if item[3] in seen:
                continue
            seen.add(item[3])
            unique.append(item)
        first_start, first_end, first_raw, first_canonical = unique[0]
        warnings: list[str] = []
        confidence = 0.90
        if len(unique) > 1:
            warnings.append("multiple_document_numbers")
            confidence = 0.50
        return {
            "document_number": FieldExtraction(
                value=first_raw,
                normalized_value=first_canonical,
                evidence_span=(first_start, first_end),
                confidence=clamp_confidence(confidence),
                engine=RULE_ENGINE,
                version=RULE_VERSION,
                warnings=tuple(warnings),
            )
        }
