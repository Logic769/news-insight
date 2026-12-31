"""Allow-list sanitizer for scraped ``body_html``.

The upstream crawler returns raw article HTML.  ``body_html`` is documented as
sanitized HTML for rich-text rendering, so scrub it before it is stored or
returned.  Only a small set of presentational tags/attributes is kept; all
text is escaped and dangerous elements (script/style/etc.) are dropped
together with their content.  Pure stdlib so no new runtime dependency.
"""

from __future__ import annotations

import html
import re
from html.parser import HTMLParser
from urllib.parse import urlsplit

_ALLOWED_TAGS = {
    "p", "br", "strong", "b", "em", "i", "u", "s", "sub", "sup", "ul", "ol", "li",
    "blockquote", "code", "pre", "h1", "h2", "h3", "h4", "h5", "h6",
    "table", "thead", "tbody", "tr", "th", "td", "a", "img", "hr", "span", "div",
}
_DROP_CONTENT_TAGS = {"script", "style", "iframe", "object", "embed", "template", "svg", "math"}
_VOID_DROP_TAGS = {"embed"}
_SELF_CLOSED_DROP_IGNORE = {"embed", "svg", "math"}
_ALLOWED_ATTRS = {
    "a": {"href", "title"},
    "img": {"src", "alt", "title"},
    "th": {"colspan", "rowspan"},
    "td": {"colspan", "rowspan"},
}
_VOID_TAGS = {"br", "hr", "img"}
_SAFE_SCHEMES = {"http", "https", "mailto", "tel"}
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]")


def _safe_url(value: str) -> bool:
    # 控制字符（NUL、换行、DEL 等）既不是合法 URL 内容，也会让 urlsplit 与
    # 浏览器对 scheme 的判断不一致；必须在任何短路判断（含 # 片段）之前拒绝，
    # 否则 "#\x00x" 这类值会绕过检查并原样输出控制字符。
    if _CONTROL_CHARS_RE.search(value):
        return False
    raw = value.strip()
    if not raw or raw.startswith("#"):
        return True
    if raw.startswith("//") or raw.startswith("\\") or raw.startswith("/\\"):
        return False  # protocol-relative URLs can point at arbitrary hosts
    if raw.startswith("/") or raw.startswith("./") or raw.startswith("../"):
        return True
    try:
        scheme = urlsplit(raw).scheme.lower()
    except ValueError:
        return False
    return not scheme or scheme in _SAFE_SCHEMES


class _Sanitizer(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.out: list[str] = []
        self._drop_stack: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        tag = tag.lower()
        if tag in _DROP_CONTENT_TAGS:
            if tag not in _VOID_DROP_TAGS:
                self._drop_stack.append(tag)
            return
        if self._drop_stack or tag not in _ALLOWED_TAGS:
            return
        self._emit_start(tag, attrs, closed=tag in _VOID_TAGS)

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        tag = tag.lower()
        if tag in _DROP_CONTENT_TAGS:
            # HTMLParser treats <script/> as self-closing but still emits the
            # following text until the matching close; keep dropping it.
            # Void/foreign self-closing tags (embed/svg/math) have no close tag,
            # so pushing them would drop the rest of the document.
            if tag not in _SELF_CLOSED_DROP_IGNORE:
                self._drop_stack.append(tag)
            return
        if self._drop_stack or tag not in _ALLOWED_TAGS:
            return
        self._emit_start(tag, attrs, closed=True)

    def _emit_start(self, tag: str, attrs: list[tuple[str, str | None]], *, closed: bool) -> None:
        allowed = _ALLOWED_ATTRS.get(tag, set())
        parts = [tag]
        for name, value in attrs:
            name = (name or "").lower()
            if name not in allowed or value is None:
                continue
            if name in {"href", "src"} and not _safe_url(value):
                continue
            parts.append(f'{name}="{html.escape(value, quote=True)}"')
        self.out.append("<" + " ".join(parts) + (" />" if closed else ">"))

    def handle_endtag(self, tag: str) -> None:
        tag = tag.lower()
        if self._drop_stack:
            # Only the tag that opened the drop block can close it; a stray
            # </script> inside <object> must not re-enable output early.
            if self._drop_stack[-1] == tag:
                self._drop_stack.pop()
            return
        if tag not in _ALLOWED_TAGS or tag in _VOID_TAGS:
            return
        self.out.append(f"</{tag}>")

    def handle_data(self, data: str) -> None:
        if not self._drop_stack and data:
            self.out.append(html.escape(data))

    def handle_comment(self, data: str) -> None:  # noqa: ARG002 - drop comments
        return

    def handle_decl(self, decl: str) -> None:  # noqa: ARG002 - drop declarations
        return

    def handle_pi(self, data: str) -> None:  # noqa: ARG002 - drop processing instructions
        return


def sanitize_body_html(value: str | None) -> str | None:
    """Return an allow-listed, escaped HTML fragment (None stays None)."""
    if value is None:
        return None
    if not isinstance(value, str):
        value = str(value)
    parser = _Sanitizer()
    try:
        parser.feed(value)
        parser.close()
    except Exception:  # noqa: BLE001 - malformed input must never pass through raw
        return html.escape(value)
    return "".join(parser.out)
