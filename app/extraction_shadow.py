"""Shadow 对比结果的脱敏落盘：只记录字段名、得分、哈希与 span 偏移。

不记录正文、标题、URL、raw_text、value 原文或规范化值原文；保留期可配置。
落盘失败只记 warning，绝不影响正式抽取路径或用户响应。
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
import re
import threading
from pathlib import Path
from typing import Any

LOG = logging.getLogger("news_insight.extraction.shadow")
_WRITE_LOCK = threading.Lock()
_SHADOW_FILE_RE = re.compile(r"^shadow-(\d{4})-(\d{2})-(\d{2})\.jsonl$")


def _digest(value: Any) -> str | None:
    if value is None:
        return None
    try:
        canonical = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)
    except (TypeError, ValueError):
        return "sha256:unserializable"
    return "sha256:" + hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def shadow_dir_for(settings: Any) -> Path:
    configured = str(getattr(settings, "extraction_shadow_dir", "") or "").strip()
    if configured:
        return Path(configured)
    data_dir = Path(getattr(settings, "data_dir", "data"))
    return data_dir / "extraction_shadow"


def _prune(
    root: Path, retention_days: int, now: dt.datetime, *, dry_run: bool = False
) -> int:
    if retention_days <= 0:
        return 0
    cutoff = (now - dt.timedelta(days=retention_days)).date()
    removed = 0
    try:
        entries = list(root.iterdir())
    except OSError:
        return 0
    for path in entries:
        match = _SHADOW_FILE_RE.match(path.name)
        if not match or not path.is_file():
            continue
        try:
            file_date = dt.date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
        except ValueError:
            continue
        if file_date < cutoff:
            if dry_run:
                removed += 1
                continue
            try:
                path.unlink()
                removed += 1
            except OSError:
                LOG.warning("shadow 过期文件清理失败: %s", path.name)
    return removed


def prune_shadow_files(
    settings: Any, *, now: dt.datetime | None = None, dry_run: bool = False
) -> int:
    """清理过期 shadow 文件；不创建目录、不影响主路径，返回删除/将删除文件数。"""
    retention = int(getattr(settings, "extraction_shadow_retention_days", 7) or 0)
    if retention <= 0:
        return 0
    current = now or dt.datetime.now(dt.timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=dt.timezone.utc)
    root = shadow_dir_for(settings)
    if not root.exists():
        return 0
    try:
        with _WRITE_LOCK:
            return _prune(root, retention, current, dry_run=dry_run)
    except OSError:
        LOG.warning("shadow 过期文件清理失败（忽略）")
        return 0


def _field_map(result: Any) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for field_value in getattr(result, "fields", ()) or ():
        name = str(getattr(field_value, "name", ""))
        if name and name not in out:
            out[name] = field_value
    return out


def build_shadow_rows(
    schema_id: str,
    baseline: Any,
    candidates: list[Any],
) -> list[dict[str, Any]]:
    base_fields = _field_map(baseline)
    base_engine = str(getattr(baseline, "engine", "") or "")
    rows: list[dict[str, Any]] = []
    for candidate in candidates:
        if candidate is None:
            continue
        candidate_fields = _field_map(candidate)
        candidate_engine = str(getattr(candidate, "engine", "") or "")
        names = sorted(set(base_fields) | set(candidate_fields))
        for name in names:
            base_field = base_fields.get(name)
            cand_field = candidate_fields.get(name)
            base_value = getattr(base_field, "value", None) if base_field is not None else None
            cand_value = getattr(cand_field, "value", None) if cand_field is not None else None
            base_present = base_field is not None and base_value not in (None, "", [], {})
            cand_present = cand_field is not None and cand_value not in (None, "", [], {})
            span = getattr(cand_field, "evidence_span", None) if cand_field is not None else None
            span_obj = None
            evidence_len = 0
            if isinstance(span, (tuple, list)) and len(span) == 2:
                span_obj = {"start": int(span[0]), "end": int(span[1])}
                evidence_len = max(0, int(span[1]) - int(span[0]))
            warnings = getattr(cand_field, "warnings", ()) if cand_field is not None else ()
            rows.append(
                {
                    "event": "field_compare",
                    "schema_id": schema_id,
                    "field": name,
                    "candidate_engine": candidate_engine,
                    "candidate_version": str(getattr(cand_field, "version", "") or "") if cand_field else "",
                    "candidate_present": cand_present,
                    "candidate_confidence": getattr(cand_field, "confidence", None) if cand_field else None,
                    "candidate_value_sha256": _digest(cand_value) if cand_present else None,
                    "candidate_normalized_sha256": _digest(getattr(cand_field, "normalized_value", None)) if cand_field else None,
                    "evidence_span": span_obj,
                    "evidence_len": evidence_len,
                    "warnings": list(warnings) if isinstance(warnings, (tuple, list)) else [],
                    "baseline_engine": base_engine,
                    "baseline_present": base_present,
                    "baseline_confidence": getattr(base_field, "confidence", None) if base_field else None,
                    "baseline_value_sha256": _digest(base_value) if base_present else None,
                    "agree": bool(
                        base_present and cand_present and _digest(base_value) == _digest(cand_value)
                    ),
                }
            )
    return rows


def record_shadow_rows(
    settings: Any,
    rows: list[dict[str, Any]],
    *,
    now: dt.datetime | None = None,
) -> int:
    """追加写入受控 JSONL；返回写入行数，失败返回 0 且不抛出。"""
    if not rows:
        return 0
    current = now or dt.datetime.now(dt.timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=dt.timezone.utc)
    retention = int(getattr(settings, "extraction_shadow_retention_days", 7) or 0)
    root = shadow_dir_for(settings)
    payload = []
    for row in rows:
        item = {"ts": current.isoformat(), "mode": "shadow", **row}
        payload.append(json.dumps(item, ensure_ascii=False, separators=(",", ":")))
    try:
        with _WRITE_LOCK:
            root.mkdir(parents=True, exist_ok=True)
            _prune(root, retention, current)
            path = root / f"shadow-{current.date().isoformat()}.jsonl"
            with path.open("a", encoding="utf-8") as fh:
                for line in payload:
                    fh.write(line + "\n")
        return len(payload)
    except OSError:
        LOG.warning("shadow 摘要写入失败，已忽略（不影响正式抽取）")
        return 0
