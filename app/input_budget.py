"""WP7 deterministic input normalization and per-stage input budgets.

This module is deliberately dependency-free (stdlib only) and deterministic:
the same title/body/html/settings always produce the same normalized text,
segment spans and input hash.  It never mutates stored `content`,
`raw_content` or `body_html`; it only derives bounded stage input.

Default compatibility:
* `STAGE_INPUT_BUDGET_MODE=legacy` reproduces the old `body[:limit]` cut.
* `STAGE_INPUT_BUDGET_MODE=segmented` (opt-in via env) is a no-op for inputs
  that already fit the stage budget, so ordinary short announcements behave
  exactly like before.  Longer texts are split into traceable segments
  (original character spans) and selected by a deterministic relevance
  heuristic (head/tail + policy keyword density), rather than blindly
  dropping everything after the first N chars.  Tiny budgets fall back to the
  legacy head slice so content is never displaced by a marker.
* `STAGE_INPUT_NORMALIZE_MODE=off` is the default (conservative): HTML/nav/
  footer normalization is opt-in via `text`, `html` or `auto`.
"""

from __future__ import annotations

import hashlib
import math
import re
from dataclasses import dataclass
from html.parser import HTMLParser
from typing import Any

STAGE_INPUT_BUDGET_MODES = ("legacy", "segmented")
STAGE_INPUT_NORMALIZE_MODES = ("off", "text", "html", "auto")

# Stage aliases share one budget: classify uses the same short body window as tags.
_STAGE_BUDGET_ALIASES: dict[str, str] = {
    "classify": "tag",
    "tags": "tag",
    "tag": "tag",
    "relevance": "relevance",
    "extract": "extract",
    "value": "value",
    "embedding": "embedding",
}

_BASELINE_ATTRS: dict[str, tuple[str, int]] = {
    "tag": ("tag_body_chars", 1200),
    "relevance": ("relevance_body_chars", 4000),
    "extract": ("extract_body_chars", 6000),
    "value": ("value_body_chars", 4000),
    "embedding": ("embed_max_chars", 500),
}

# Safe policy keywords: anything likely to matter for classification/tagging/
# extraction/value scoring.  Used only when a document exceeds its budget.
_KEYWORDS: tuple[str, ...] = (
    "申报", "截止", "时间", "日期", "条件", "对象", "范围", "要求", "材料",
    "流程", "方式", "地点", "联系", "电话", "邮箱", "地址", "资金", "经费",
    "补贴", "补助", "资助", "奖励", "金额", "万元", "亿元", "比例", "支持",
    "扶持", "项目", "计划", "专项", "指南", "通知", "公告", "受理", "评审",
    "公示", "标准", "资格", "企业", "单位", "人才", "申报条件", "截止时间",
    "申报截止", "联系人", "联系电话", "资助标准", "申报材料", "支持方式",
)
_KEYWORD_WEIGHTS: tuple[tuple[str, int], ...] = (
    ("截止", 4), ("申报截止", 5), ("截止时间", 5), ("申报条件", 4),
    ("联系电话", 4), ("联系人", 4), ("资助标准", 4), ("申报材料", 4),
    ("支持方式", 4), ("资金", 3), ("补贴", 3), ("补助", 3), ("资助", 3),
    ("奖励", 3), ("金额", 3), ("万元", 3), ("亿元", 3), ("申报", 2),
)

_BOILERPLATE_TAGS = frozenset({
    "script", "style", "noscript", "template", "svg", "canvas", "iframe",
    "nav", "footer", "header", "aside", "form", "button", "select", "input",
    "textarea",
})
_VOID_TAGS = frozenset({
    "area", "base", "br", "col", "embed", "hr", "img", "input", "link",
    "meta", "param", "source", "track", "wbr",
})
_BLOCK_TAGS = frozenset({
    "article", "section", "main", "div", "p", "li", "ul", "ol", "tr", "td",
    "th", "table", "h1", "h2", "h3", "h4", "h5", "h6", "blockquote", "pre",
    "title", "br", "hr",
})
_BOILERPLATE_ATTR_RE = re.compile(
    r"(^|[-_\s])("
    r"nav|navbar|navigation|menu|footer|breadcrumb|crumb|share|social|"
    r"related|recommend|comment|copyright|sidebar|toolbar|pagination|pager|"
    r"advert|ads?|banner|login|subscribe|signup|popup|modal"
    r")($|[-_\s])",
    re.IGNORECASE,
)
_BOILERPLATE_LINE_RE = re.compile(
    r"^(?:"
    r"版权所有|版权声明|免责声明|责任编辑[:：]?|分享到[:：]?|扫一扫|扫码关注|"
    r"关注我们|点击查看|上一篇|下一篇|相关阅读|相关推荐|返回顶部|"
    r"ICP[-\s]?备|京ICP|沪ICP|粤ICP|公网安备|Copyright|All Rights Reserved|"
    r"本站所有内容|转载请联系|违法和不良信息举报"
    r")",
    re.IGNORECASE,
)


def _safe_int(value: Any, default: int) -> int:
    if isinstance(value, bool):
        return default
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return default
    return parsed if parsed >= 0 else default


def estimate_tokens(chars: int) -> int:
    """Conservative char->token estimate; matches telemetry's no-usage estimate."""
    if chars <= 0:
        return 0
    return max(1, math.ceil(chars / 2.0))


# --- deterministic HTML / text normalization -


class _VisibleTextParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self._skip_stack: list[str] = []

    def _skipping(self) -> bool:
        return bool(self._skip_stack)

    def _is_boilerplate(self, tag: str, attrs: list[tuple[str, str | None]]) -> bool:
        if tag in _BOILERPLATE_TAGS:
            return True
        values: list[str] = []
        for key, value in attrs:
            name = (key or "").lower()
            if name in ("id", "class", "role", "aria-label") and value:
                values.append(value)
        if values:
            joined = " ".join(values)
            if _BOILERPLATE_ATTR_RE.search(joined):
                return True
        return False

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        tag = (tag or "").lower()
        if self._skipping():
            if tag not in _VOID_TAGS:
                self._skip_stack.append(tag)
            return
        if self._is_boilerplate(tag, attrs):
            if tag not in _VOID_TAGS:
                self._skip_stack.append(tag)
            return
        if tag in _BLOCK_TAGS:
            self.parts.append("\n")

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        tag = (tag or "").lower()
        if self._skipping():
            return
        if tag in _BLOCK_TAGS or tag == "br":
            self.parts.append("\n")

    def handle_endtag(self, tag: str) -> None:
        tag = (tag or "").lower()
        if self._skipping():
            # Close the nearest matching open skipped tag; tolerate malformed HTML.
            if tag in self._skip_stack:
                while self._skip_stack:
                    popped = self._skip_stack.pop()
                    if popped == tag:
                        break
            return
        if tag in _BLOCK_TAGS:
            self.parts.append("\n")

    def handle_data(self, data: str) -> None:
        if not self._skipping() and data:
            self.parts.append(data)

    def handle_comment(self, data: str) -> None:
        # Comments are never visible article content.
        return


def _clean_lines(text: str, *, drop_boilerplate: bool = True) -> str:
    raw = (text or "").replace("\r\n", "\n").replace("\r", "\n")
    lines: list[str] = []
    seen: set[str] = set()
    for line in raw.split("\n"):
        cleaned = re.sub(r"[ \t\u3000]+", " ", line).strip()
        if not cleaned:
            if lines and lines[-1] != "":
                lines.append("")
            continue
        if drop_boilerplate and _BOILERPLATE_LINE_RE.search(cleaned):
            continue
        # Repeated footer/boilerplate lines: keep only the first occurrence.
        # Very short lines can legitimately repeat (e.g. "一、"), so only
        # deduplicate non-trivial lines.
        if len(cleaned) >= 8 and cleaned in seen:
            continue
        seen.add(cleaned)
        lines.append(cleaned)
    while lines and lines[-1] == "":
        lines.pop()
    while lines and lines[0] == "":
        lines.pop(0)
    return "\n".join(lines).strip()


def _align_line_to_original(
    line: str, cleaned: str, line_start: int, norm_map: list[int]
) -> list[int]:
    """Map each cleaned character back to its original source index."""
    if not cleaned:
        return []
    if not line:
        return [norm_map[line_start] if line_start < len(norm_map) else 0] * len(cleaned)
    positions: list[int] = []
    cursor = 0
    n = len(line)
    last_idx = len(norm_map) - 1 if norm_map else 0
    for ch in cleaned:
        if ch == " ":
            while cursor < n and line[cursor] not in " \t\u3000":
                cursor += 1
            if cursor < n:
                src = line_start + cursor
                positions.append(norm_map[src] if src <= last_idx else norm_map[last_idx] if norm_map else 0)
                cursor += 1
            else:
                src = min(line_start + max(0, n - 1), last_idx)
                positions.append(norm_map[src] if norm_map else 0)
            continue
        idx = line.find(ch, cursor)
        if idx < 0:
            idx = min(cursor, max(0, n - 1))
        src = line_start + idx
        positions.append(norm_map[src] if src <= last_idx else norm_map[last_idx] if norm_map else 0)
        cursor = idx + 1
    return positions


def _clean_lines_with_map(
    text: Any, *, drop_boilerplate: bool = True
) -> tuple[str, list[int]]:
    """Same output as _clean_lines plus per-output-char original indices."""
    original = "" if text is None else str(text)
    norm_chars: list[str] = []
    norm_map: list[int] = []
    i = 0
    while i < len(original):
        ch = original[i]
        if ch == "\r":
            if i + 1 < len(original) and original[i + 1] == "\n":
                i += 1
                continue
            norm_chars.append("\n")
            norm_map.append(i)
        else:
            norm_chars.append(ch)
            norm_map.append(i)
        i += 1
    raw = "".join(norm_chars)
    raw_lines = raw.split("\n")
    starts: list[int] = []
    pos = 0
    for line in raw_lines:
        starts.append(pos)
        pos += len(line) + 1
    lines: list[str] = []
    maps: list[list[int]] = []
    seen: set[str] = set()
    for line, start in zip(raw_lines, starts, strict=False):
        cleaned = re.sub(r"[ \t\u3000]+", " ", line).strip()
        if not cleaned:
            if lines and lines[-1] != "":
                lines.append("")
                maps.append([])
            continue
        if drop_boilerplate and _BOILERPLATE_LINE_RE.search(cleaned):
            continue
        if len(cleaned) >= 8 and cleaned in seen:
            continue
        seen.add(cleaned)
        lines.append(cleaned)
        maps.append(_align_line_to_original(line, cleaned, start, norm_map))
    while lines and lines[-1] == "":
        lines.pop()
        maps.pop()
    while lines and lines[0] == "":
        lines.pop(0)
        maps.pop(0)
    out_chars: list[str] = []
    out_positions: list[int] = []
    for idx, (line, cmap) in enumerate(zip(lines, maps, strict=False)):
        if idx > 0:
            out_chars.append("\n")
            out_positions.append(out_positions[-1] if out_positions else (cmap[0] if cmap else 0))
        for ch, original_idx in zip(line, cmap, strict=False):
            out_chars.append(ch)
            out_positions.append(original_idx)
    return "".join(out_chars), out_positions


def normalize_html(html: Any, *, title: str = "") -> str:
    """Extract visible article text, dropping nav/header/footer/scripts/noise.

    Malformed HTML never raises; the parser is tolerant.  Repeated footer lines
    and obvious copyright/ICP/share boilerplate lines are removed.  The title is
    preserved (prepended only when the HTML itself did not contain it).
    """
    if html is None:
        raw = ""
    elif isinstance(html, bytes):
        raw = html.decode("utf-8", errors="replace")
    else:
        raw = str(html)
    parser = _VisibleTextParser()
    try:
        parser.feed(raw)
        parser.close()
    except Exception:
        # HTMLParser is already tolerant; if an exotic input breaks it, fall
        # back to a conservative tag strip instead of failing the stage.
        plain = re.sub(r"<[^>]{0,2000}>", " ", raw)
        return _clean_lines(plain)
    text = _clean_lines("".join(parser.parts))
    title_s = re.sub(r"\s+", " ", str(title or "")).strip()
    if title_s and title_s not in text:
        text = f"{title_s}\n{text}".strip()
    return text


def normalize_plain_text(text: Any) -> str:
    """Normalize already-extracted plain text without changing its meaning.

    Only line endings/indentation, obvious copyright/share boilerplate lines and
    exact repeated non-trivial lines are touched; article paragraphs stay in
    order.  Stored `content`/`raw_content` are never modified by this helper.
    """
    if text is None:
        return ""
    if isinstance(text, bytes):
        text = text.decode("utf-8", errors="replace")
    return _clean_lines(str(text))


def normalize_plain_text_with_map(text: Any) -> tuple[str, list[int]]:
    return _clean_lines_with_map(text)


def normalize_text(text: Any, *, mode: str = "off", body_html: Any = None, title: str = "") -> str:
    return normalize_text_with_map(
        text, mode=mode, body_html=body_html, title=title
    )[0]


def normalize_text_with_map(
    text: Any, *, mode: str = "off", body_html: Any = None, title: str = ""
) -> tuple[str, list[int] | None]:
    """Normalize text and keep an original-index map when the transform is lossless."""
    selected = (mode or "off").strip().lower()
    if selected not in STAGE_INPUT_NORMALIZE_MODES:
        selected = "off"
    if selected == "off":
        if text is None:
            return "", []
        raw = text if isinstance(text, str) else str(text)
        return raw, list(range(len(raw)))
    body_s = "" if text is None else (text if isinstance(text, str) else str(text))
    html_s = "" if body_html is None else str(body_html)
    if selected == "html":
        return normalize_html(html_s or body_s, title=title), None
    if selected == "text":
        return normalize_plain_text_with_map(body_s)
    # auto: prefer sanitized body_html when it carries meaningful content,
    # otherwise normalize the extracted plain body.
    if html_s.strip():
        from_html = normalize_html(html_s, title=title)
        if from_html and (not body_s or len(from_html) >= min(80, max(1, len(body_s) // 2))):
            return from_html, None
    return normalize_plain_text_with_map(body_s)


# --- per-stage budgets --------


def stage_char_limit(stage: str, settings: Any) -> int:
    """Effective character budget for a stage.

    Priority: explicit STAGE_BUDGET_<STAGE>_CHARS override (>0) -> the existing
    stage setting (TAG_BODY_CHARS / RELEVANCE_BODY_CHARS / ...).  Therefore
    unconfigured defaults never shrink the existing effective limit.
    """
    alias = _STAGE_BUDGET_ALIASES.get((stage or "").strip().lower(), "")
    if not alias:
        return 0
    attr, default = _BASELINE_ATTRS[alias]
    baseline = _safe_int(getattr(settings, attr, default), default)
    override = _safe_int(getattr(settings, f"stage_budget_{alias}_chars", 0), 0)
    if override > 0:
        return override
    return max(1, baseline)


def stage_token_limit(stage: str, settings: Any) -> int:
    alias = _STAGE_BUDGET_ALIASES.get((stage or "").strip().lower(), "")
    if not alias:
        return 0
    explicit = _safe_int(getattr(settings, f"stage_budget_{alias}_tokens", 0), 0)
    if explicit > 0:
        return explicit
    return estimate_tokens(stage_char_limit(stage, settings))


def stage_budget(stage: str, settings: Any) -> dict[str, int]:
    """Declared char/token budget for a stage (safe defaults inherit old caps)."""
    alias = _STAGE_BUDGET_ALIASES.get((stage or "").strip().lower(), "")
    chars = stage_char_limit(stage, settings)
    tokens = stage_token_limit(stage, settings)
    return {
        "chars": chars,
        "tokens": tokens,
        "effective_chars": min(chars, tokens * 2) if tokens > 0 else chars,
        "alias": 0 if not alias else 1,
    }


def effective_stage_chars(stage: str, settings: Any) -> int:
    """Effective char budget after explicit tokens cap: min(chars, tokens*2)."""
    budget = stage_budget(stage, settings)
    effective = int(budget.get("effective_chars") or 0)
    if effective > 0:
        return effective
    return stage_char_limit(stage, settings)


def has_explicit_stage_budget(stage: str, settings: Any) -> bool:
    alias = _STAGE_BUDGET_ALIASES.get((stage or "").strip().lower(), "")
    if not alias:
        return False
    return (
        _safe_int(getattr(settings, f"stage_budget_{alias}_chars", 0), 0) > 0
        or _safe_int(getattr(settings, f"stage_budget_{alias}_tokens", 0), 0) > 0
    )


def effective_embed_chars(settings: Any) -> int:
    """Embedding input char limit shared by backfill, search and stage executor.

    Respects both STAGE_BUDGET_EMBEDDING_CHARS and the explicit token cap
    (effective = min(chars, tokens*2)) so declared budgets match runtime input.
    """
    effective = effective_stage_chars("embedding", settings)
    if effective > 0:
        return effective
    return _safe_int(getattr(settings, "embed_max_chars", 500), 500) or 500


def body_for_extract(
    settings: Any,
    *,
    title: str,
    body: Any,
    body_html: Any = None,
) -> str:
    """Prepare extraction body while keeping rule/local extractors complete.

    * legacy/default (no normalize, no explicit extract budget): return the full
      original body — WP5 rules/local extractors historically saw the full body
      and only the LLM prompt is truncated internally by extract_body_chars.
    * explicit normalize mode (text/html/auto): normalize the full text for both
      rules and LLM (LLM still truncates its prompt internally in legacy mode).
    * explicit segmented budget mode or explicit stage budget override: apply
      the configured traceable/bounded input (rules see selected segments).
    """
    return prepare_extract_input(
        settings, title=title, body=body, body_html=body_html
    ).text


# --- traceable segmentation ---


@dataclass(frozen=True)
class BudgetedInput:
    text: str
    original_chars: int
    budget_chars: int
    budget_tokens: int
    method: str = "verbatim"  # verbatim | legacy_slice | segmented
    truncated: bool = False
    normalized: bool = False
    normalization_mode: str = "off"
    segments: tuple[dict[str, Any], ...] = ()
    selected_segments: tuple[int, ...] = ()
    positions: tuple[int, ...] | None = None
    output_spans: tuple[tuple[int, int, int, int], ...] = ()
    mapping_kind: str = "identity"  # identity | mapped | unavailable

    @property
    def input_hash(self) -> str:
        return hashlib.sha256(self.text.encode("utf-8")).hexdigest()

    def as_meta(self) -> dict[str, Any]:
        """Safe metadata for cache/report: no body text, only spans/hashes."""
        return {
            "method": self.method,
            "truncated": self.truncated,
            "normalized": self.normalized,
            "normalization_mode": self.normalization_mode,
            "original_chars": self.original_chars,
            "budget_chars": self.budget_chars,
            "budget_tokens": self.budget_tokens,
            "input_hash": self.input_hash,
            "selected_segments": list(self.selected_segments),
            "segments": [
                {
                    "index": seg.get("index"),
                    "start": seg.get("start"),
                    "end": seg.get("end"),
                    "chars": seg.get("chars"),
                    "score": seg.get("score"),
                    "selected": seg.get("selected"),
                }
                for seg in self.segments
            ],
        }

    def map_span(self, start: int, end: int) -> tuple[int, int] | None:
        """Map an output-text span back to original body coordinates when possible."""
        try:
            start_i, end_i = int(start), int(end)
        except (TypeError, ValueError):
            return None
        if start_i < 0 or end_i <= start_i or end_i > len(self.text):
            return None
        if self.mapping_kind == "identity":
            return (start_i, end_i)
        if self.positions is not None:
            if not self.positions or start_i >= len(self.positions):
                return None
            end_idx = min(end_i, len(self.positions)) - 1
            orig_start = int(self.positions[start_i])
            orig_end = int(self.positions[end_idx]) + 1
            if 0 <= orig_start < orig_end:
                return (orig_start, orig_end)
            return None
        if self.output_spans:
            def _map_point(pos: int, *, is_end: bool) -> int | None:
                for out_start, out_end, orig_start, _orig_end in self.output_spans:
                    if is_end:
                        if out_start < pos <= out_end:
                            return orig_start + (pos - out_start)
                    else:
                        if out_start <= pos < out_end:
                            return orig_start + (pos - out_start)
                # A span endpoint inside a marker/gap: snap to the nearest content edge.
                best: tuple[int, int] | None = None
                for out_start, out_end, orig_start, _orig_end in self.output_spans:
                    if is_end:
                        if out_end <= pos:
                            dist = pos - out_end
                            if best is None or dist < best[0]:
                                best = (dist, orig_start + (out_end - out_start))
                    else:
                        if out_start >= pos:
                            dist = out_start - pos
                            if best is None or dist < best[0]:
                                best = (dist, orig_start)
                return None if best is None else best[1]

            mapped_start = _map_point(start_i, is_end=False)
            mapped_end = _map_point(end_i, is_end=True)
            if mapped_start is not None and mapped_end is not None and mapped_start < mapped_end:
                return (mapped_start, mapped_end)
        return None


def _split_segments(text: str, *, max_segment_chars: int = 400) -> list[dict[str, Any]]:
    """Split text into ordered segments with exact source character spans."""
    raw_bounds: list[tuple[int, int]] = []
    n = len(text)
    start = 0
    for i, ch in enumerate(text):
        if ch in "\n。！？!?；;":
            end = i + 1
            if end > start:
                raw_bounds.append((start, end))
            start = end
    if start < n:
        raw_bounds.append((start, n))
    if not raw_bounds:
        raw_bounds = [(0, n)]

    bounds: list[tuple[int, int]] = []
    for seg_start, seg_end in raw_bounds:
        while seg_end - seg_start > max_segment_chars:
            # Prefer a whitespace boundary near the window end.
            cut = seg_start + max_segment_chars
            space = text.rfind(" ", seg_start + max_segment_chars // 2, cut)
            if space > seg_start:
                cut = space + 1
            bounds.append((seg_start, cut))
            seg_start = cut
        bounds.append((seg_start, seg_end))

    segments: list[dict[str, Any]] = []
    for seg_start, seg_end in bounds:
        raw = text[seg_start:seg_end]
        stripped = raw.strip()
        if not stripped:
            continue
        lead = len(raw) - len(raw.lstrip())
        trail = len(raw) - len(raw.rstrip())
        real_start = seg_start + lead
        real_end = seg_end - trail
        score = _score_segment(stripped)
        segments.append(
            {
                "index": len(segments),
                "start": real_start,
                "end": real_end,
                "chars": real_end - real_start,
                "text": stripped,
                "score": score,
                "selected": False,
            }
        )
    return segments


def _score_segment(text: str) -> int:
    score = 0
    for word, weight in _KEYWORD_WEIGHTS:
        if word in text:
            score += weight
    for word in _KEYWORDS:
        if word in text:
            score += 1
    # Information-dense paragraphs (numbers/dates/amounts) are useful for
    # extraction and value scoring.
    score += min(6, len(re.findall(r"\d", text)))
    return score


def _marker(index: int, total: int, seg: dict[str, Any]) -> str:
    return f"[段{index + 1}/{total} 原文{seg['start']}-{seg['end']}] "


def _segment_selection(
    text: str, max_chars: int
) -> tuple[str, bool, list[dict[str, Any]], tuple[int, ...], list[tuple[int, int, int, int]]]:
    segments = _split_segments(text)
    if not segments:
        return "", False, [], (), []
    total = len(segments)
    if len(text) <= max_chars:
        for seg in segments:
            seg["selected"] = True
        spans = [(0, len(text), 0, len(text))]
        return text, False, segments, tuple(s["index"] for s in segments), spans

    budget = max(1, int(max_chars))
    # Priority: first segment (announcement title/date/intro), last segment
    # (deadlines/contacts often at the end), then keyword-rich segments.
    head_idx = segments[0]["index"]
    tail_idx = segments[-1]["index"]

    def _priority(seg: dict[str, Any]) -> tuple[int, int, int]:
        idx = int(seg["index"])
        if idx == head_idx:
            band = 0
        elif idx == tail_idx:
            band = 1
        else:
            band = 2
        return (band, -int(seg["score"]), idx)

    chosen: list[int] = []
    used = 0

    def _try_add(idx: int, *, allow_crop: bool = False) -> bool:
        nonlocal used
        seg = segments[idx]
        marker = _marker(idx, total, seg)
        overhead = len(marker) + (1 if chosen else 0)  # newline between segments
        full_cost = len(seg["text"]) + overhead
        if used + full_cost <= budget:
            chosen.append(idx)
            used += full_cost
            return True
        if allow_crop:
            room = budget - used - overhead
            if room >= 16:
                crop = seg["text"][:room]
                # Recompute the marker after cropping so its declared original
                # range matches the characters actually included (never 0-400
                # while only 84 chars are present).
                for _ in range(4):
                    seg["text"] = crop
                    seg["chars"] = len(crop)
                    seg["end"] = seg["start"] + len(crop)
                    seg["crop_end"] = seg["end"]
                    marker = _marker(idx, total, seg)
                    overhead_new = len(marker) + (1 if chosen else 0)
                    room_new = budget - used - overhead_new
                    if room_new >= len(crop) or room_new < 16:
                        break
                    crop = crop[:room_new]
                chosen.append(idx)
                final_marker = _marker(idx, total, seg)
                used += len(seg["text"]) + len(final_marker) + (1 if len(chosen) > 1 else 0)
                return True
        return False

    # Always keep the head (crop only if the first segment alone exceeds budget).
    _try_add(head_idx, allow_crop=True)
    if tail_idx != head_idx:
        _try_add(tail_idx, allow_crop=budget - used > 64)
    remaining = sorted(
        (s for s in segments if s["index"] not in chosen),
        key=_priority,
    )
    for seg in remaining:
        _try_add(int(seg["index"]))
    if not chosen:
        # Degenerate tiny budget: deterministic cropped prefix with marker.
        seg = segments[0]
        marker = _marker(head_idx, total, seg)
        room = max(0, budget - len(marker))
        seg["text"] = seg["text"][:room]
        seg["chars"] = len(seg["text"])
        seg["end"] = seg["start"] + len(seg["text"])
        seg["crop_end"] = seg["end"]
        chosen = [head_idx]

    chosen_sorted = sorted(set(chosen))
    parts: list[str] = []
    output_spans: list[tuple[int, int, int, int]] = []
    pos = 0
    for idx in chosen_sorted:
        seg = segments[idx]
        seg["selected"] = True
        marker = _marker(idx, total, seg)
        content = seg["text"]
        out_start = pos + len(marker)
        out_end = out_start + len(content)
        output_spans.append((out_start, out_end, int(seg["start"]), int(seg["start"]) + len(content)))
        part = marker + content
        parts.append(part)
        pos += len(part) + 1  # `\n`.join between parts
    out = "\n".join(parts)
    if len(out) > budget:
        out = out[:budget]
    output_spans = [sp for sp in output_spans if sp[0] < len(out)]
    clipped: list[tuple[int, int, int, int]] = []
    for out_start, out_end, src_start, _src_end in output_spans:
        if out_start >= len(out):
            continue
        clipped_end = min(out_end, len(out))
        clipped.append((out_start, clipped_end, src_start, src_start + (clipped_end - out_start)))
    return out, True, segments, tuple(chosen_sorted), clipped


def prepare_stage_input(
    settings: Any,
    stage: str,
    *,
    title: str = "",
    body: Any = "",
    body_html: Any = None,
    max_chars: int | None = None,
    max_tokens: int | None = None,
    mode: str | None = None,
    normalize_mode: str | None = None,
) -> BudgetedInput:
    """Normalize + budget one stage input deterministically.

    The resulting text is always <= the effective character budget.  When the
    input already fits, the method is `verbatim` and the text is byte-for-byte
    the same as legacy slicing (for default off normalization).
    """
    body_s = "" if body is None else (body if isinstance(body, str) else str(body))
    budget_alias = _STAGE_BUDGET_ALIASES.get((stage or "").strip().lower(), "")
    base = stage_char_limit(stage, settings)
    if max_chars is not None:
        base = max(1, _safe_int(max_chars, base or 1))
    if base <= 0:
        base = max(1, len(body_s))
    explicit_tokens = stage_token_limit(stage, settings) if budget_alias else 0
    tokens = _safe_int(max_tokens, explicit_tokens) if max_tokens is not None else explicit_tokens
    if tokens <= 0:
        tokens = estimate_tokens(base)
    else:
        # An explicit token budget must not enlarge the configured char budget,
        # and is applied as an additional upper bound (2 chars/token estimate).
        base = min(base, max(1, tokens * 2))
    chosen_mode = (mode or getattr(settings, "input_budget_mode", "legacy") or "legacy").strip().lower()
    if chosen_mode not in STAGE_INPUT_BUDGET_MODES:
        chosen_mode = "legacy"
    chosen_norm = (
        normalize_mode
        or getattr(settings, "input_normalize_mode", "off")
        or "off"
    ).strip().lower()
    if chosen_norm not in STAGE_INPUT_NORMALIZE_MODES:
        chosen_norm = "off"
    original_chars = len(body_s)
    # Normalization is an independent switch: it applies even when the budget
    # mode is legacy (default off keeps byte-for-byte old behavior).  Tiny
    # budgets cannot fit a traceable marker; never let the marker consume the
    # whole content budget — fall back to the normalized legacy head slice there.
    normalized = chosen_norm != "off"
    if normalized:
        normalized_text, norm_positions = normalize_text_with_map(
            body_s, mode=chosen_norm, body_html=body_html, title=title
        )
    else:
        normalized_text, norm_positions = body_s, None
    norm_map_list: list[int] | None = (
        list(norm_positions) if norm_positions is not None else None
    )
    if chosen_mode == "legacy" or base < 64:
        text = normalized_text[:base]
        truncated = len(normalized_text) > base
        if not normalized:
            positions = None
            mapping_kind = "identity"
        elif norm_map_list is not None:
            positions = tuple(norm_map_list[: len(text)])
            mapping_kind = "mapped"
        else:
            positions = None
            mapping_kind = "unavailable"
        return BudgetedInput(
            text=text,
            original_chars=original_chars,
            budget_chars=base,
            budget_tokens=tokens,
            method="legacy_slice" if truncated else "verbatim",
            truncated=truncated,
            normalized=normalized,
            normalization_mode=chosen_norm if normalized else "off",
            segments=(),
            selected_segments=(),
            positions=positions,
            mapping_kind=mapping_kind,
        )
    out_text, truncated, segments, selected, raw_spans = _segment_selection(normalized_text, base)
    output_spans: list[tuple[int, int, int, int]] = []
    mapping_kind = "identity"
    positions = None
    if not normalized:
        mapping_kind = "mapped"
        output_spans = list(raw_spans)
    elif norm_map_list is not None:
        mapping_kind = "mapped"
        last_idx = len(norm_map_list) - 1
        for out_start, out_end, src_start, src_end in raw_spans:
            if not norm_map_list or src_start > last_idx:
                continue
            a = norm_map_list[max(0, min(src_start, last_idx))]
            b = norm_map_list[max(0, min(src_end - 1, last_idx))] + 1
            if 0 <= a < b:
                output_spans.append((out_start, out_end, a, b))
    else:
        mapping_kind = "unavailable"
    return BudgetedInput(
        text=out_text,
        original_chars=original_chars,
        budget_chars=base,
        budget_tokens=tokens,
        method="segmented" if truncated else "verbatim",
        truncated=truncated,
        normalized=normalized,
        normalization_mode=chosen_norm,
        segments=tuple(segments),
        selected_segments=selected,
        positions=positions,
        output_spans=tuple(output_spans),
        mapping_kind=mapping_kind,
    )


def prepare_extract_input(
    settings: Any,
    *,
    title: str,
    body: Any,
    body_html: Any = None,
) -> BudgetedInput:
    """Extraction input + original-offset map (legacy/segmented/normalize)."""
    body_s = "" if body is None else (body if isinstance(body, str) else str(body))
    mode = (getattr(settings, "input_budget_mode", "legacy") or "legacy").strip().lower()
    if mode not in STAGE_INPUT_BUDGET_MODES:
        mode = "legacy"
    norm_mode = (
        getattr(settings, "input_normalize_mode", "off") or "off"
    ).strip().lower()
    if norm_mode not in STAGE_INPUT_NORMALIZE_MODES:
        norm_mode = "off"
    explicit = has_explicit_stage_budget("extract", settings)
    if mode == "legacy" and norm_mode == "off" and not explicit:
        return BudgetedInput(
            text=body_s,
            original_chars=len(body_s),
            budget_chars=max(1, len(body_s)),
            budget_tokens=estimate_tokens(len(body_s)),
            method="verbatim",
            truncated=False,
            normalized=False,
            normalization_mode="off",
            mapping_kind="identity",
        )
    if mode == "segmented" or explicit:
        # Explicit extract budget (even under default legacy mode) must not
        # blindly head-truncate: use traceable segment selection so tail facts
        # (deadline/contact/funding) remain visible to rules/LLM.
        limit = effective_stage_chars("extract", settings)
        return prepare_stage_input(
            settings,
            "extract",
            title=title,
            body=body_s,
            body_html=body_html,
            max_chars=limit,
            mode="segmented",
            normalize_mode=norm_mode,
        )
    normalized_text, norm_positions = normalize_text_with_map(
        body_s, mode=norm_mode, body_html=body_html, title=title
    )
    return BudgetedInput(
        text=normalized_text,
        original_chars=len(body_s),
        budget_chars=max(1, len(normalized_text)),
        budget_tokens=estimate_tokens(len(normalized_text)),
        method="verbatim",
        truncated=False,
        normalized=True,
        normalization_mode=norm_mode,
        positions=tuple(norm_positions) if norm_positions is not None else None,
        mapping_kind="mapped" if norm_positions is not None else "unavailable",
    )


def body_for_stage(
    settings: Any,
    stage: str,
    title: str,
    body: Any,
    *,
    body_html: Any = None,
    max_chars: int | None = None,
) -> str:
    """Convenience string result for business helpers/prompt builders."""
    return prepare_stage_input(
        settings,
        stage,
        title=title,
        body=body,
        body_html=body_html,
        max_chars=max_chars,
    ).text
