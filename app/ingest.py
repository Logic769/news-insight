"""WP3 insight-side ingest: idempotent events, stage enqueue/reuse and projection.

This module intentionally does not start workers or call any LLM. Ingest only
validates, deduplicates, stores the current generation input snapshot and
enqueues missing/affected stage rows; WP4 owns lease/worker/reaper execution.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
import re
import sqlite3
from pathlib import Path
from typing import Any, TypeGuard

from app import (
    analysis_contract,
    db,
    extraction,
    input_budget,
    namespace_guard,
    relevance,
    stage_queue,
    tagging,
    telemetry,
    valuation,
)

LOG = logging.getLogger("news_insight.ingest")

STAGES_REQUIRED = ("normalize", "classify", "relevance", "tags", "extract", "value")
STAGES_AUX = ("embedding",)
ALL_STAGES = STAGES_REQUIRED + STAGES_AUX

MAX_EVENTS_PER_BATCH = 100
DEFAULT_MAX_BODY_BYTES = 8 * 1024 * 1024
MAX_BODY_BYTES = DEFAULT_MAX_BODY_BYTES
ORDERED_PAYLOAD_VERSION = 2
SUPPORTED_PAYLOAD_VERSIONS = (1, ORDERED_PAYLOAD_VERSION)
MAX_OUTBOX_SEQ = 9223372036854775807


def effective_max_body_bytes(settings: Any = None) -> int:
    """Effective ingest body limit shared by middleware, route, capabilities/readiness.

    Module constant monkeypatching (existing tests) wins over settings; otherwise
    INSIGHT_MAX_BODY_BYTES (Settings.insight_max_body_bytes) applies.
    """
    if MAX_BODY_BYTES != DEFAULT_MAX_BODY_BYTES:
        return int(MAX_BODY_BYTES)
    value = (
        getattr(settings, "insight_max_body_bytes", DEFAULT_MAX_BODY_BYTES)
        if settings is not None
        else DEFAULT_MAX_BODY_BYTES
    )
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        parsed = DEFAULT_MAX_BODY_BYTES
    return parsed if parsed > 0 else DEFAULT_MAX_BODY_BYTES


def _valid_seq_value(value: Any) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)

_STAGE_INPUT_GROUPS: dict[str, tuple[str, ...]] = {
    "normalize": ("title", "body", "published_at", "source"),
    "classify": ("title", "body"),
    "relevance": ("title", "body"),
    "tags": ("title", "body"),
    "extract": ("title", "body", "published_at"),
    "value": ("title", "body", "published_at", "source"),
    "embedding": ("title", "body"),
}
_STAGE_DEPS: dict[str, tuple[str, ...]] = {
    "normalize": (),
    "classify": (),
    "relevance": ("classify",),
    "tags": ("classify",),
    "extract": ("classify", "tags"),
    "value": ("classify", "tags", "extract"),
    "embedding": (),
}
_ARTICLE_ID_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")
_EVENT_ID_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")
_SAFE_CODE_RE = re.compile(r"^[a-zA-Z0-9_.:-]{1,128}$")


class IngestRequestError(Exception):
    """Top-level request error mapped to the unified error envelope."""

    def __init__(self, status_code: int, message: str, *, reason: str = "invalid_request"):
        super().__init__(message)
        self.status_code = status_code
        self.reason = reason
        self.message = message


class _Reject(Exception):
    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


def _short_digest(*parts: Any) -> str:
    material = "\x1f".join(str(part) for part in parts)
    return hashlib.sha256(material.encode("utf-8")).hexdigest()[:16]


def _file_digest(path: Path) -> str:
    try:
        return hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError:
        return "missing"


def _schemas_digest(vocab_dir: Path) -> str:
    root = vocab_dir / "schemas"
    digest = hashlib.sha256()
    if root.is_dir():
        for path in sorted(root.glob("*.json")):
            digest.update(path.name.encode("utf-8"))
            digest.update(b"\0")
            try:
                digest.update(path.read_bytes())
            except OSError:
                digest.update(b"missing")
            digest.update(b"\0")
    else:
        digest.update(b"missing")
    return digest.hexdigest()


def vocab_digests(settings: Any) -> dict[str, str]:
    vocab_dir = Path(settings.vocab_dir)
    return {
        "categories": _file_digest(vocab_dir / "categories.json"),
        "industries": _file_digest(vocab_dir / "industries.json"),
        "tags": _file_digest(vocab_dir / "tags.json"),
        "schemas": _schemas_digest(vocab_dir),
        "rubric": _file_digest(vocab_dir / "value_rubrics.json"),
    }


def stage_versions(settings: Any) -> dict[str, str]:
    """Deterministic per-stage version fingerprints (prompts + vocab + config)."""
    d = vocab_digests(settings)
    base = "pipeline-contract-v1"
    # WP7: input budget/normalize mode, effective per-stage limits and model
    # version are part of stage versions so WP3/WP4 reuse and the persistent
    # stage cache invalidate on the same important input changes.
    budget_cfg = (
        str(getattr(settings, "input_budget_mode", "legacy")),
        str(getattr(settings, "input_normalize_mode", "off")),
    )
    llm_model = str(getattr(settings, "llm_model", "") or "")
    try:
        llm_available = bool(settings.llm_enabled)
    except Exception:
        llm_available = bool(getattr(settings, "llm_api_key", ""))
    llm_cfg = (llm_model, llm_available)
    def _routing_cfg(*stages: str) -> tuple[Any, ...]:
        items: list[Any] = [
            getattr(settings, "stage_engine_canary_percent", None),
            tuple(getattr(settings, "stage_engine_canary_sources", ()) or ()),
        ]
        for name in stages:
            items.extend([
                str(getattr(settings, f"{name}_engine_mode", "legacy") or "legacy"),
                getattr(settings, f"{name}_canary_percent", None),
                tuple(getattr(settings, f"{name}_canary_sources", ()) or ()),
            ])
        return tuple(items)

    tag_limit = input_budget.stage_char_limit("tag", settings)
    relevance_limit = input_budget.stage_char_limit("relevance", settings)
    extract_limit = input_budget.stage_char_limit("extract", settings)
    value_limit = input_budget.stage_char_limit("value", settings)
    normalize_v = f"normalize-v1;{_short_digest(base)}"
    classify_v = (
        "classify-v1;"
        + _short_digest(
            base,
            d["categories"],
            d["industries"],
            tagging.CLASSIFY_PROMPT_VERSION,
            tagging.CATEGORY_PROMPT_VERSION,
            tagging.INDUSTRY_PROMPT_VERSION,
            budget_cfg,
            llm_cfg,
            _routing_cfg("classify"),
        )
    )
    relevance_v = (
        "relevance-v1;"
        + _short_digest(
            base,
            classify_v,
            d["categories"],
            relevance.RELEVANCE_PROMPT_VERSION,
            relevance_limit,
            budget_cfg,
            llm_cfg,
            _routing_cfg("classify", "relevance"),
        )
    )
    tags_v = (
        "tags-v1;"
        + _short_digest(
            base,
            classify_v,
            d["categories"],
            d["tags"],
            tagging.TAGGING_PROMPT_VERSION,
            settings.max_tags_per_article,
            tag_limit,
            budget_cfg,
            llm_cfg,
            _routing_cfg("classify", "tags"),
        )
    )
    extract_v = (
        "extract-v1;"
        + _short_digest(
            base,
            classify_v,
            tags_v,
            d["categories"],
            d["tags"],
            d["schemas"],
            extraction.EXTRACTION_PROMPT_VERSION,
            extract_limit,
            budget_cfg,
            llm_cfg,
            getattr(settings, "extraction_engine_mode", "legacy"),
            getattr(settings, "extraction_rule_min_confidence", 0.75),
            getattr(settings, "extraction_local_min_confidence", 0.80),
            getattr(settings, "extraction_local_model_backend", ""),
            getattr(settings, "extraction_local_model_path", ""),
            _routing_cfg("classify", "tags"),
        )
    )
    value_v = (
        "value-v1;"
        + _short_digest(
            base,
            classify_v,
            tags_v,
            extract_v,
            d["categories"],
            d["industries"],
            d["tags"],
            d["schemas"],
            d["rubric"],
            valuation.SCORE_VERSION,
            valuation.PROMPT_VERSION,
            value_limit,
            budget_cfg,
            llm_cfg,
            getattr(settings, "value_score_active", "legacy"),
            _routing_cfg("classify", "tags", "value"),
        )
    )
    embedding_v = (
        "embedding-v1;"
        + _short_digest(
            base,
            settings.local_embed_model,
            input_budget.effective_embed_chars(settings),
            settings.embedding_dim,
            settings.embedding_backend,
            str(getattr(settings, "embedding_preprocess_version", "article-embed-v1")),
        )
    )
    return {
        "normalize": normalize_v,
        "classify": classify_v,
        "relevance": relevance_v,
        "tags": tags_v,
        "extract": extract_v,
        "value": value_v,
        "embedding": embedding_v,
    }


def analysis_version_for(versions: dict[str, str]) -> str:
    return "pipeline-contract-v1;" + ";".join(
        f"{stage}={_short_digest(versions[stage])}" for stage in ALL_STAGES
    )


def stage_input_hash(stage: str, input_parts: dict[str, str], versions: dict[str, str]) -> str:
    groups = _STAGE_INPUT_GROUPS[stage]
    deps = {dep: _short_digest(versions[dep]) for dep in _STAGE_DEPS[stage]}
    payload = {
        "stage": stage,
        "stage_version": versions[stage],
        "parts": {group: input_parts.get(group, "") for group in groups},
        "upstream": deps,
    }
    return analysis_contract.sha256_prefixed(analysis_contract.canonical_json(payload))


def _now_dt() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def _string_field(value: Any, name: str) -> str:
    if value is None:
        return ""
    if not isinstance(value, str):
        raise _Reject("invalid_event")
    return value


def _optional_token(value: Any, name: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise _Reject("invalid_event")
    if len(value) > 128 or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        raise _Reject("invalid_event")
    return value


def _validate_event(raw: Any, namespace: str) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise _Reject("invalid_event")
    event_id = raw.get("event_id")
    if not isinstance(event_id, str) or not _EVENT_ID_RE.match(event_id):
        raise _Reject("invalid_event")
    payload_version = raw.get("payload_version", 1)
    if isinstance(payload_version, bool) or not isinstance(payload_version, int):
        raise _Reject("invalid_event")
    if payload_version not in SUPPORTED_PAYLOAD_VERSIONS:
        raise _Reject("unsupported_payload_version")
    raw_ns = raw.get("namespace")
    if not isinstance(raw_ns, str):
        raise _Reject("invalid_namespace")
    try:
        ev_ns = analysis_contract.validate_namespace(raw_ns)
    except ValueError as exc:
        raise _Reject("invalid_namespace") from exc
    if ev_ns != namespace:
        raise _Reject("namespace_mismatch")
    article_id = raw.get("article_id")
    if not isinstance(article_id, str) or not _ARTICLE_ID_RE.match(article_id):
        raise _Reject("invalid_event")
    hash_version = raw.get("hash_version")
    if hash_version != analysis_contract.HASH_VERSION:
        raise _Reject("unsupported_hash_version")
    article = raw.get("article")
    if not isinstance(article, dict):
        raise _Reject("invalid_event")
    article_pk = article.get("id")
    if article_pk is not None and str(article_pk) != article_id:
        raise _Reject("invalid_event")
    fields = {}
    for key in (
        "source", "url", "title", "list_title", "published_at", "published_at_utc",
        "timezone", "content", "raw_content", "body_html", "updated_at",
    ):
        fields[key] = _string_field(article.get(key), key)
    raw_length = article.get("content_length")
    if raw_length is None:
        content_length = len(analysis_contract.effective_body(fields["content"], fields["raw_content"]))
    elif isinstance(raw_length, bool) or not isinstance(raw_length, (int, float)):
        raise _Reject("invalid_event")
    else:
        content_length = max(0, int(raw_length))
    if raw.get("source") is not None and str(raw.get("source")) != fields["source"]:
        raise _Reject("source_mismatch")
    run_id = _optional_token(raw.get("run_id"), "run_id")
    origin = _optional_token(raw.get("origin"), "origin")
    trace_id = _optional_token(raw.get("trace_id"), "trace_id")
    has_outbox_seq = "outbox_seq" in raw
    has_seq_alias = "seq" in raw
    raw_outbox_seq = raw.get("outbox_seq")
    raw_seq_alias = raw.get("seq")
    if payload_version == ORDERED_PAYLOAD_VERSION:
        # v2 顺序契约：outbox_seq 必填，非 bool 正整数（SQLite INTEGER 上限）。
        if (
            not has_outbox_seq
            or not _valid_seq_value(raw_outbox_seq)
            or raw_outbox_seq < 1
            or raw_outbox_seq > MAX_OUTBOX_SEQ
        ):
            raise _Reject("invalid_outbox_seq")
        if has_seq_alias and (
            not _valid_seq_value(raw_seq_alias) or raw_seq_alias != raw_outbox_seq
        ):
            raise _Reject("invalid_outbox_seq")
        source_seq: int | None = int(raw_outbox_seq)
    else:
        # v1 旧客户端兼容：保留既有宽松解析（非整数按 None），避免破坏旧行为；
        # 但 outbox_seq 与别名 seq 同时出现且不相等视为冲突。
        if (
            has_outbox_seq
            and has_seq_alias
            and _valid_seq_value(raw_outbox_seq)
            and _valid_seq_value(raw_seq_alias)
            and raw_outbox_seq != raw_seq_alias
        ):
            raise _Reject("invalid_outbox_seq")
        if has_outbox_seq:
            raw_seq = raw_outbox_seq
        elif has_seq_alias:
            raw_seq = raw_seq_alias
        else:
            raw_seq = None
        source_seq = (
            int(raw_seq)
            if _valid_seq_value(raw_seq) and 0 <= raw_seq <= MAX_OUTBOX_SEQ
            else None
        )
    try:
        snapshot = analysis_contract.compute_analysis_snapshot(
            namespace=namespace,
            source=fields["source"],
            title=fields["title"],
            list_title=fields["list_title"],
            content=fields["content"],
            raw_content=fields["raw_content"],
            publish_time=fields["published_at"],
            publish_time_utc=fields["published_at_utc"],
        )
    except ValueError as exc:
        raise _Reject("invalid_namespace") from exc
    content_hash = raw.get("content_hash")
    if not isinstance(content_hash, str) or content_hash != snapshot["content_hash"]:
        raise _Reject("hash_mismatch")
    parts = raw.get("input_parts")
    expected_parts = snapshot["input_parts"]
    if not isinstance(parts, dict):
        raise _Reject("input_parts_mismatch")
    for key, expected in expected_parts.items():
        if parts.get(key) != expected:
            raise _Reject("input_parts_mismatch")
    if len(parts) != len(expected_parts):
        raise _Reject("input_parts_mismatch")
    article_fields = {
        "id": article_id,
        "source": fields["source"],
        "url": fields["url"],
        "title": fields["title"],
        "list_title": fields["list_title"],
        "published_at": fields["published_at"],
        "published_at_utc": fields["published_at_utc"],
        "timezone": fields["timezone"],
        "content": fields["content"],
        "raw_content": fields["raw_content"],
        "body_html": fields["body_html"],
        "content_length": content_length,
        "updated_at": fields["updated_at"],
    }
    return {
        "event_id": event_id,
        "payload_version": payload_version,
        "namespace": namespace,
        "article_id": article_id,
        "content_hash": content_hash,
        "hash_version": hash_version,
        "input_parts": expected_parts,
        "input_parts_json": json.dumps(
            expected_parts, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ),
        "run_id": run_id,
        "origin": origin,
        "trace_id": trace_id,
        "source_seq": source_seq,
        "article": article_fields,
        "snapshot": snapshot,
    }


def _safe_identity(raw: Any, namespace: str) -> dict[str, Any]:
    data = raw if isinstance(raw, dict) else {}
    event_id = data.get("event_id")
    namespace_val = data.get("namespace")
    try:
        if isinstance(namespace_val, str):
            namespace_val = analysis_contract.validate_namespace(namespace_val)
        else:
            namespace_val = namespace
    except ValueError:
        namespace_val = namespace
    article_id = data.get("article_id")
    content_hash = data.get("content_hash")
    hash_version = data.get("hash_version")
    parts = data.get("input_parts")
    try:
        parts_json = json.dumps(
            parts if isinstance(parts, dict) else {},
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
    except (TypeError, ValueError):
        parts_json = "{}"
    payload_version = data.get("payload_version", 1)
    if isinstance(payload_version, bool) or not isinstance(payload_version, int):
        payload_version = 0
    safe_outbox = data.get("outbox_seq")
    safe_alias = data.get("seq")
    safe_seq: int | None = None
    if payload_version == ORDERED_PAYLOAD_VERSION:
        if (
            _valid_seq_value(safe_outbox)
            and 1 <= safe_outbox <= MAX_OUTBOX_SEQ
            and (
                "seq" not in data
                or (_valid_seq_value(safe_alias) and safe_alias == safe_outbox)
            )
        ):
            safe_seq = int(safe_outbox)
    else:
        raw_seq = safe_outbox if "outbox_seq" in data else safe_alias
        if _valid_seq_value(raw_seq) and 0 <= raw_seq <= MAX_OUTBOX_SEQ:
            safe_seq = int(raw_seq)
    def _safe_token(value: Any) -> str | None:
        if not isinstance(value, str):
            return None
        if len(value) > 128 or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
            return None
        return value

    if len(parts_json) > 20000:
        parts_json = "{}"
    return {
        "event_id": event_id if isinstance(event_id, str) else None,
        "namespace": namespace_val,
        "article_id": article_id[:128] if isinstance(article_id, str) else "",
        "content_hash": content_hash[:128] if isinstance(content_hash, str) else "",
        "hash_version": hash_version[:128] if isinstance(hash_version, str) else "",
        "input_parts_json": parts_json[:20000],
        "run_id": _safe_token(data.get("run_id")),
        "origin": _safe_token(data.get("origin")),
        "payload_version": payload_version,
        "source_seq": safe_seq,
        "trace_id": _safe_token(data.get("trace_id")),
    }


def _insert_ingest_event(
    conn: sqlite3.Connection,
    *,
    event_id: str,
    namespace: str,
    article_id: str,
    content_hash: str,
    hash_version: str,
    input_parts_json: str,
    run_id: str | None,
    origin: str | None,
    payload_version: int,
    received_at: str,
    status: str,
    analysis_run_id: int | None,
    trace_id: str | None,
    result_summary: dict[str, Any],
    source_seq: int | None = None,
) -> None:
    conn.execute(
        "INSERT INTO ingest_events (event_id, namespace, article_id, content_hash,"
        " hash_version, input_parts_json, run_id, origin, payload_version, source_seq,"
        " received_at, status, analysis_run_id, trace_id, result_summary)"
        " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            event_id,
            namespace,
            article_id,
            content_hash,
            hash_version,
            input_parts_json,
            run_id,
            origin,
            payload_version,
            source_seq,
            received_at,
            status,
            analysis_run_id,
            trace_id,
            json.dumps(result_summary, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
        ),
    )


def _existing_event_response(row: sqlite3.Row) -> dict[str, Any]:
    summary: dict[str, Any] = {}
    try:
        parsed = json.loads(row["result_summary"] or "{}")
        if isinstance(parsed, dict):
            summary = parsed
    except (TypeError, ValueError):
        summary = {}
    reason = summary.get("reason")
    item: dict[str, Any] = {
        "event_id": str(row["event_id"]),
        "article_id": str(row["article_id"] or ""),
        "status": str(row["status"]),
        "reason": str(reason) if isinstance(reason, str) and reason else None,
        "analysis_run_id": row["analysis_run_id"],
    }
    if int(row["payload_version"] or 0) == ORDERED_PAYLOAD_VERSION:
        existing_seq = _row_source_seq(row)
        if existing_seq is not None:
            item["outbox_seq"] = existing_seq
    return item


def _row_source_seq(row: sqlite3.Row) -> int | None:
    """source_seq 新列优先，旧行回退 result_summary JSON 兼容读取。"""
    try:
        keys = row.keys()
    except AttributeError:
        keys = []
    if "source_seq" in keys:
        value = row["source_seq"]
        if _valid_seq_value(value):
            return int(value)
    return _summary_source_seq(row["result_summary"])


def _existing_payload_conflict(existing: sqlite3.Row, ev: dict[str, Any]) -> bool:
    """同 event_id 重放但已校验负载不一致（身份/内容/v2 seq）→ payload conflict。"""
    if str(existing["namespace"] or "") != str(ev["namespace"] or ""):
        return True
    if str(existing["article_id"] or "") != str(ev["article_id"] or ""):
        return True
    if str(existing["content_hash"] or "") != str(ev["content_hash"] or ""):
        return True
    if str(existing["hash_version"] or "") != str(ev["hash_version"] or ""):
        return True
    if ev.get("payload_version") == ORDERED_PAYLOAD_VERSION:
        existing_seq = _row_source_seq(existing)
        if existing_seq is not None and int(ev["source_seq"]) != existing_seq:
            return True
    return False


def _persisted_source_seq(ev: dict[str, Any]) -> int | None:
    """source_seq 列只持久化 v2 顺序契约事件；v1 别名 seq 仅留作旧 tie-break 兼容。"""
    if ev.get("payload_version") != ORDERED_PAYLOAD_VERSION:
        return None
    value = ev.get("source_seq")
    return int(value) if _valid_seq_value(value) else None


def _get_seq_state(
    conn: sqlite3.Connection, namespace: str, article_id: str
) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM ingest_article_seq_state WHERE namespace = ? AND article_id = ?",
        (namespace, article_id),
    ).fetchone()


def _advance_seq_state(
    conn: sqlite3.Connection,
    *,
    namespace: str,
    article_id: str,
    seq: int,
    event_id: str,
    content_hash: str,
    hash_version: str,
    now_iso: str,
) -> None:
    conn.execute(
        "INSERT INTO ingest_article_seq_state (namespace, article_id, max_accepted_seq,"
        " max_seq_event_id, max_seq_content_hash, max_seq_hash_version, updated_at)"
        " VALUES (?,?,?,?,?,?,?)"
        " ON CONFLICT(namespace, article_id) DO UPDATE SET"
        " max_accepted_seq=excluded.max_accepted_seq,"
        " max_seq_event_id=excluded.max_seq_event_id,"
        " max_seq_content_hash=excluded.max_seq_content_hash,"
        " max_seq_hash_version=excluded.max_seq_hash_version,"
        " updated_at=excluded.updated_at",
        (
            namespace,
            article_id,
            int(seq),
            event_id,
            content_hash,
            hash_version,
            now_iso,
        ),
    )


def _event_result_item(
    ev: dict[str, Any],
    *,
    status: str,
    reason: str | None,
    analysis_run_id: int | None,
) -> dict[str, Any]:
    item: dict[str, Any] = {
        "event_id": ev["event_id"],
        "article_id": ev["article_id"],
        "status": status,
        "reason": reason,
        "analysis_run_id": analysis_run_id,
    }
    if (
        ev.get("payload_version") == ORDERED_PAYLOAD_VERSION
        and ev.get("source_seq") is not None
    ):
        item["outbox_seq"] = ev["source_seq"]
    return item


def _upsert_article_input(
    conn: sqlite3.Connection, ev: dict[str, Any], input_parts_json: str, now_iso: str
) -> None:
    art = ev["article"]
    body = analysis_contract.effective_body(art["content"], art["raw_content"])
    title = analysis_contract.effective_title(art["title"], art["list_title"])
    conn.execute(
        "INSERT INTO analysis_article_inputs (namespace, article_id, content_hash,"
        " hash_version, input_parts_json, source, url, title, body, body_html,"
        " published_at, published_at_utc, timezone, content_length, source_updated_at,"
        " created_at, updated_at)"
        " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
        " ON CONFLICT(namespace, article_id, content_hash, hash_version) DO UPDATE SET"
        " input_parts_json=excluded.input_parts_json, source=excluded.source,"
        " url=excluded.url, title=excluded.title, body=excluded.body,"
        " body_html=excluded.body_html, published_at=excluded.published_at,"
        " published_at_utc=excluded.published_at_utc, timezone=excluded.timezone,"
        " content_length=excluded.content_length,"
        " source_updated_at=excluded.source_updated_at, updated_at=excluded.updated_at",
        (
            ev["namespace"],
            ev["article_id"],
            ev["content_hash"],
            ev["hash_version"],
            input_parts_json,
            art["source"],
            art["url"],
            title,
            body,
            art["body_html"],
            art["published_at"],
            art["published_at_utc"],
            art["timezone"],
            int(art["content_length"]),
            art["updated_at"],
            now_iso,
            now_iso,
        ),
    )


def _ensure_run(
    conn: sqlite3.Connection,
    state: dict[str, Any],
    *,
    trigger: str,
    namespace: str,
    analysis_version: str,
    now_iso: str | None = None,
) -> int:
    if state.get("run_id") is not None:
        return int(state["run_id"])
    cur = conn.execute(
        "INSERT INTO runs (started_at, mode, trigger, namespace, analysis_version,"
        " scanned, analyzed, skipped, errors, detail)"
        " VALUES (?,?,?,?,?,?,?,?,?,?)",
        (db._now(), "ingest", trigger, namespace, analysis_version, 0, 0, 0, 0, ""),
    )
    assert cur.lastrowid is not None
    legacy_run_id = int(cur.lastrowid)
    # WP4: stage runs/events reference analysis_runs.id; keep legacy runs row for
    # /v1/runs and result.run_id compatibility.
    run_id = db.create_analysis_run(
        conn,
        trigger=trigger,
        namespace=namespace,
        legacy_run_id=legacy_run_id,
        analysis_version=analysis_version,
        mode="ingest",
        params={"trigger": trigger},
        status="queued",
        now=now_iso,
        commit=False,
    )
    state["run_id"] = run_id
    state["legacy_run_id"] = legacy_run_id
    return run_id


def _resolve_result_key(
    conn: sqlite3.Connection,
    stage_key: str,
    result_ref: str | None,
    *,
    allow_empty: bool = False,
) -> str | None:
    key = result_ref or stage_key
    visited: set[str] = set()
    while key and key not in visited:
        visited.add(key)
        if conn.execute(
            "SELECT 1 FROM analysis_stage_results WHERE stage_key = ?", (key,)
        ).fetchone() is not None:
            return key
        row = conn.execute(
            "SELECT result_ref FROM analysis_stage_runs WHERE stage_key = ?", (key,)
        ).fetchone()
        nxt = str(row["result_ref"]) if row is not None and row["result_ref"] else ""
        if nxt and nxt != key:
            key = nxt
            continue
        break
    if allow_empty and not result_ref:
        return None
    return None


def ensure_stages(
    conn: sqlite3.Connection,
    *,
    namespace: str,
    article_id: str,
    content_hash: str,
    hash_version: str,
    analysis_version: str,
    versions: dict[str, str],
    input_parts_json: str,
    analysis_run_id: int | None,
    trace_id: str | None,
    now_iso: str,
) -> dict[str, Any]:
    """Create missing/affected stage rows and reuse matching completed stages.

    No LLM call is made here. Existing rows for the same stage_key are never
    overwritten (terminal states stay terminal; running rows are not duplicated).
    """
    input_parts = json.loads(input_parts_json) if input_parts_json else {}
    created = 0
    reused = 0
    created_keys: list[str] = []
    reused_keys: list[str] = []
    for stage in ALL_STAGES:
        stage_ver = versions[stage]
        stage_hash = stage_input_hash(stage, input_parts, versions)
        stage_key = analysis_contract.stage_key_for(
            namespace=namespace,
            article_id=article_id,
            content_hash=content_hash,
            hash_version=hash_version,
            stage=stage,
            stage_version=stage_ver,
        )
        existing_row = conn.execute(
            "SELECT status, error_category FROM analysis_stage_runs WHERE stage_key = ?",
            (stage_key,),
        ).fetchone()
        if existing_row is not None:
            status = str(existing_row["status"])
            superseded_skip = (
                status == "skipped"
                and str(existing_row["error_category"] or "") == "superseded"
            )
            if status in ("succeeded", "skipped") and not superseded_skip:
                # 同一 stage_key 的终态行是当前 generation 可复用的结果；把
                # analysis_version 归到当前目标，并把复用阶段归属到当前 run。
                conn.execute(
                    "UPDATE analysis_stage_runs SET analysis_version = ?,"
                    " analysis_run_id = COALESCE(?, analysis_run_id) WHERE stage_key = ?",
                    (analysis_version, analysis_run_id, stage_key),
                )
                reused += 1
                reused_keys.append(stage_key)
            elif superseded_skip or status == "cancelled":
                # 旧 generation 被退役为 skipped/superseded，或被用户取消：stage_key
                # 仍属于当前目标（同 stage_version/输入）时重新排队，不能当完成。
                conn.execute(
                    "UPDATE analysis_stage_runs SET status='queued', error_category=NULL,"
                    " error_summary='', result_ref=NULL, engine=NULL, model=NULL,"
                    " prompt_version=NULL, fallback_reason='', degraded=0,"
                    " analysis_version=?, analysis_run_id=COALESCE(?, analysis_run_id),"
                    " updated_at=?, queued_at=?, finished_at=NULL,"
                    " next_attempt_at=NULL, lease_owner=NULL, lease_until=NULL,"
                    " heartbeat_at=NULL, retry_after_at=NULL"
                    " WHERE stage_key=?",
                    (analysis_version, analysis_run_id, now_iso, now_iso, stage_key),
                )
                created += 1
                created_keys.append(stage_key)
            else:
                # queued/running/retryable/failed：同一 stage_key 仍在当前目标中；
                # 归到当前 analysis_version，保留其未完成状态（投影会拒绝）。
                conn.execute(
                    "UPDATE analysis_stage_runs SET analysis_version = ?,"
                    " analysis_run_id = COALESCE(?, analysis_run_id) WHERE stage_key = ?",
                    (analysis_version, analysis_run_id, stage_key),
                )
            continue
        reuse_candidates = conn.execute(
            "SELECT stage_key, status, engine, model, prompt_version, result_ref, degraded"
            " FROM analysis_stage_runs WHERE namespace = ? AND article_id = ? AND stage = ?"
            " AND stage_version = ? AND stage_input_hash = ?"
            " AND status IN ('succeeded','skipped') AND stage_key <> ?"
            " AND NOT (status='skipped' AND COALESCE(error_category,'')='superseded')"
            " ORDER BY CASE status WHEN 'succeeded' THEN 0 ELSE 1 END, updated_at DESC",
            (namespace, article_id, stage, stage_ver, stage_hash, stage_key),
        ).fetchall()
        reused_row: sqlite3.Row | None = None
        canonical_ref: str | None = None
        for candidate in reuse_candidates:
            if candidate["status"] == "succeeded":
                canonical_ref = _resolve_result_key(
                    conn,
                    str(candidate["stage_key"]),
                    str(candidate["result_ref"]) if candidate["result_ref"] else None,
                    allow_empty=(stage == "embedding"),
                )
                if canonical_ref is None and stage != "embedding":
                    continue
            else:
                canonical_ref = (
                    str(candidate["result_ref"]) if candidate["result_ref"] else None
                )
            reused_row = candidate
            break
        if reused_row is not None:
            status = "succeeded" if reused_row["status"] == "succeeded" else "skipped"
            engine = "cache" if status == "succeeded" else (str(reused_row["engine"] or "") or "cache")
            cur = conn.execute(
                "INSERT OR IGNORE INTO analysis_stage_runs (stage_key, namespace,"
                " article_id, content_hash, hash_version, input_parts_json, stage,"
                " stage_version, analysis_version, stage_input_hash, status, attempt,"
                " engine, model, prompt_version, result_ref, analysis_run_id, trace_id,"
                " finished_at, updated_at, created_at, queued_at, reuse_of, degraded,"
                " fallback_reason, duration_ms)"
                " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    stage_key, namespace, article_id, content_hash, hash_version,
                    input_parts_json, stage, stage_ver, analysis_version, stage_hash,
                    status, 0, engine, str(reused_row["model"] or ""),
                    str(reused_row["prompt_version"] or ""), canonical_ref,
                    analysis_run_id, trace_id, now_iso, now_iso, now_iso, now_iso,
                    str(reused_row["stage_key"]), int(reused_row["degraded"] or 0),
                    "stage_reuse", 0,
                ),
            )
            if cur.rowcount > 0:
                reused += 1
                reused_keys.append(stage_key)
            continue
        cur = conn.execute(
            "INSERT OR IGNORE INTO analysis_stage_runs (stage_key, namespace,"
            " article_id, content_hash, hash_version, input_parts_json, stage,"
            " stage_version, analysis_version, stage_input_hash, status, attempt,"
            " analysis_run_id, trace_id, updated_at, created_at, queued_at)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                stage_key, namespace, article_id, content_hash, hash_version,
                input_parts_json, stage, stage_ver, analysis_version, stage_hash,
                "queued", 0, analysis_run_id, trace_id, now_iso, now_iso, now_iso,
            ),
        )
        if cur.rowcount > 0:
            created += 1
            created_keys.append(stage_key)
    return {
        "created": created,
        "reused": reused,
        "created_keys": created_keys,
        "reused_keys": reused_keys,
    }


def _latest_generation_event(
    conn: sqlite3.Connection, namespace: str, article_id: str
) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT e.event_id, e.namespace, e.article_id, e.content_hash, e.hash_version,"
        " e.run_id, e.analysis_run_id, e.received_at, e.status, e.result_summary,"
        " e.source_seq, e.payload_version,"
        " e.rowid AS _rowid, i.source_updated_at AS input_source_updated_at"
        " FROM ingest_events e LEFT JOIN analysis_article_inputs i"
        " ON i.namespace = e.namespace AND i.article_id = e.article_id"
        " AND i.content_hash = e.content_hash AND i.hash_version = e.hash_version"
        " WHERE e.namespace = ? AND e.article_id = ?"
        " AND e.status IN ('accepted','duplicate')"
        " ORDER BY e.rowid DESC LIMIT 1",
        (namespace, article_id),
    ).fetchone()


def _latest_legacy_generation_event(
    conn: sqlite3.Connection, namespace: str, article_id: str
) -> sqlite3.Row | None:
    """滚动升级引导：最近一条 accepted/duplicate 的 legacy（source_seq IS NULL）事件。"""
    return conn.execute(
        "SELECT e.event_id, e.namespace, e.article_id, e.content_hash, e.hash_version,"
        " e.run_id, e.analysis_run_id, e.received_at, e.status, e.result_summary,"
        " e.source_seq, e.payload_version, e.rowid AS _rowid,"
        " i.source_updated_at AS input_source_updated_at"
        " FROM ingest_events e LEFT JOIN analysis_article_inputs i"
        " ON i.namespace = e.namespace AND i.article_id = e.article_id"
        " AND i.content_hash = e.content_hash AND i.hash_version = e.hash_version"
        " WHERE e.namespace = ? AND e.article_id = ?"
        " AND e.status IN ('accepted','duplicate') AND e.source_seq IS NULL"
        " ORDER BY e.rowid DESC LIMIT 1",
        (namespace, article_id),
    ).fetchone()


def _requeue_generation_for_force(
    conn: sqlite3.Connection,
    *,
    namespace: str,
    article_id: str,
    content_hash: str,
    hash_version: str,
    versions: dict[str, str],
    now_iso: str,
) -> int:
    """Requeue terminal stages of the current generation for an explicit force run.

    Running stages keep their lease owner/epoch so completion fencing is
    unaffected; only terminal/retryable rows are reset to queued.
    """
    changed = 0
    for stage in ALL_STAGES:
        stage_key = analysis_contract.stage_key_for(
            namespace=namespace,
            article_id=article_id,
            content_hash=content_hash,
            hash_version=hash_version,
            stage=stage,
            stage_version=versions[stage],
        )
        cur = conn.execute(
            "UPDATE analysis_stage_runs SET status='queued', error_category=NULL,"
            " error_summary='', result_ref=NULL, engine=NULL, model=NULL,"
            " prompt_version=NULL, fallback_reason='', degraded=0,"
            " lease_owner=NULL, lease_until=NULL, lease_epoch=lease_epoch+1,"
            " next_attempt_at=NULL, retry_after_at=NULL, finished_at=NULL,"
            " retry_count=0, budget_deferrals=0, updated_at=?, queued_at=?"
            " WHERE stage_key=? AND status IN"
            " ('succeeded','skipped','failed','cancelled','retryable')",
            (now_iso, now_iso, stage_key),
        )
        changed += int(cur.rowcount or 0)
    return changed


def _generation_required_stages_ready(
    conn: sqlite3.Connection,
    *,
    namespace: str,
    article_id: str,
    content_hash: str,
    hash_version: str,
    analysis_version: str,
) -> bool:
    """当前代际的必需 6 阶段是否均已终态（排除 skipped/superseded）。"""
    rows = conn.execute(
        "SELECT stage, status, error_category FROM analysis_stage_runs"
        " WHERE namespace=? AND article_id=? AND content_hash=? AND hash_version=?"
        " AND analysis_version=? AND stage IN (?,?,?,?,?,?)"
        " ORDER BY updated_at ASC, rowid ASC",
        (
            namespace,
            article_id,
            content_hash,
            hash_version,
            analysis_version,
            *STAGES_REQUIRED,
        ),
    ).fetchall()
    by_stage = {str(row["stage"]): row for row in rows}
    if len(by_stage) < len(STAGES_REQUIRED):
        return False
    for stage in STAGES_REQUIRED:
        row = by_stage.get(stage)
        if row is None:
            return False
        stage_status = str(row["status"] or "")
        if stage_status not in ("succeeded", "skipped"):
            return False
        if stage_status == "skipped" and str(row["error_category"] or "") == "superseded":
            return False
    return True


def _summary_analysis_version(raw: str | None) -> str:
    try:
        parsed = json.loads(raw or "{}")
    except (TypeError, ValueError):
        return ""
    return str(parsed.get("analysis_version") or "") if isinstance(parsed, dict) else ""


def _summary_source_seq(raw: str | None) -> int | None:
    try:
        parsed = json.loads(raw or "{}")
    except (TypeError, ValueError):
        return None
    if not isinstance(parsed, dict):
        return None
    value = parsed.get("source_seq")
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _is_superseded(
    ev: dict[str, Any],
    latest: sqlite3.Row | None,
    analyzed: sqlite3.Row | None,
    seq_state: sqlite3.Row | None = None,
) -> str | None:
    """Legacy (v1) ordering check; returns superseded reason or None.

    When a v2 watermark exists, v1 events must not overwrite it at the same or
    earlier timestamp (deterministic rolling-upgrade protection).
    """
    incoming = analysis_contract.parse_utc(ev["article"]["updated_at"])
    existing = None
    if latest is not None:
        existing = analysis_contract.parse_utc(latest["input_source_updated_at"])
    if existing is None and analyzed is not None:
        existing = analysis_contract.parse_utc(analyzed["source_updated_at"])
    incoming_seq = ev.get("source_seq")
    existing_seq = _row_source_seq(latest) if latest is not None else None
    if seq_state is not None and ev.get("payload_version") != ORDERED_PAYLOAD_VERSION:
        if incoming is not None and existing is not None:
            if incoming < existing:
                return "superseded_by_newer_generation"
            if incoming == existing:
                existing_hash = str(
                    latest["content_hash"]
                    if latest is not None
                    else (analyzed["content_hash"] if analyzed else "")
                    or ""
                )
                existing_hv = str(
                    latest["hash_version"]
                    if latest is not None
                    else (analyzed["hash_version"] if analyzed else "")
                    or ""
                )
                if existing_hash == ev["content_hash"] and existing_hv == ev["hash_version"]:
                    return None
                return "superseded_by_outbox_seq"
            return None
    if incoming is not None and existing is not None:
        if incoming < existing:
            return "superseded_by_newer_generation"
        if incoming > existing:
            return None
        existing_hash = str(
            latest["content_hash"] if latest is not None else (analyzed["content_hash"] if analyzed else "")
            or ""
        )
        existing_hv = str(
            latest["hash_version"] if latest is not None else (analyzed["hash_version"] if analyzed else "")
            or ""
        )
        if existing_hash == ev["content_hash"] and existing_hv == ev["hash_version"]:
            return None
        if incoming_seq is not None and existing_seq is not None and incoming_seq != existing_seq:
            return "superseded_by_newer_generation" if incoming_seq < existing_seq else None
        # 同秒不同 hash 且无 seq：按规范化 hash 做确定性 tie-break，保证两种
        # 到达顺序收敛到同一目标，避免后到的旧版本覆盖新版本。
        existing_key = (existing_hash, existing_hv)
        incoming_key = (ev["content_hash"], ev["hash_version"])
        return (
            "superseded_by_newer_generation"
            if bool(existing_hash) and incoming_key < existing_key
            else None
        )
    if incoming is None:
        if incoming_seq is not None and existing_seq is not None and incoming_seq != existing_seq:
            return "superseded_by_newer_generation" if incoming_seq < existing_seq else None
    return None


def _retire_old_stages(
    conn: sqlite3.Connection,
    *,
    namespace: str,
    article_id: str,
    content_hash: str,
    hash_version: str,
    stage_versions: dict[str, str],
    now_iso: str,
) -> tuple[int, set[int]]:
    affected_runs: set[int] = set()
    candidates = conn.execute(
        "SELECT stage, stage_version, content_hash, hash_version, analysis_run_id"
        " FROM analysis_stage_runs WHERE namespace=? AND article_id=?"
        " AND status IN ('queued','retryable') AND analysis_run_id IS NOT NULL",
        (namespace, article_id),
    ).fetchall()
    for cand in candidates:
        same_generation = (
            str(cand["content_hash"] or "") == content_hash
            and str(cand["hash_version"] or "") == hash_version
        )
        if not same_generation:
            affected_runs.add(int(cand["analysis_run_id"]))
            continue
        expected = stage_versions.get(str(cand["stage"]))
        if expected is not None and str(cand["stage_version"] or "") != expected:
            affected_runs.add(int(cand["analysis_run_id"]))
    changed = 0
    cur = conn.execute(
        "UPDATE analysis_stage_runs SET status='skipped', error_category='superseded',"
        " error_summary='superseded_by_newer_generation', updated_at=?,"
        " finished_at=COALESCE(finished_at, ?) WHERE namespace=? AND article_id=?"
        " AND status IN ('queued','retryable')"
        " AND NOT (content_hash=? AND hash_version=?)",
        (
            now_iso, now_iso, namespace, article_id,
            content_hash, hash_version,
        ),
    )
    changed += int(cur.rowcount)
    # 同 content_hash/hash_version 但受影响阶段 stage_version 变化的旧行：
    # 其 stage_key 不属于当前目标，退役其 queued/retryable；未受影响阶段的
    # stage_version 相同，保留给当前 generation 复用（M1）。
    for stage, stage_ver in stage_versions.items():
        cur = conn.execute(
            "UPDATE analysis_stage_runs SET status='skipped', error_category='superseded',"
            " error_summary='superseded_by_newer_generation', updated_at=?,"
            " finished_at=COALESCE(finished_at, ?) WHERE namespace=? AND article_id=?"
            " AND content_hash=? AND hash_version=? AND stage=? AND stage_version<>?"
            " AND status IN ('queued','retryable')",
            (
                now_iso, now_iso, namespace, article_id,
                content_hash, hash_version, stage, stage_ver,
            ),
        )
        changed += int(cur.rowcount)
    return changed, affected_runs


def _supersede_old_events(
    conn: sqlite3.Connection,
    *,
    namespace: str,
    article_id: str,
    content_hash: str,
    hash_version: str,
    analysis_version: str,
) -> int:
    rows = conn.execute(
        "SELECT event_id, content_hash, hash_version, result_summary"
        " FROM ingest_events WHERE namespace = ? AND article_id = ?"
        " AND status IN ('accepted','duplicate')",
        (namespace, article_id),
    ).fetchall()
    changed = 0
    for row in rows:
        if (
            row["content_hash"] == content_hash
            and row["hash_version"] == hash_version
            and _summary_analysis_version(row["result_summary"]) == analysis_version
        ):
            continue
        cur = conn.execute(
            "UPDATE ingest_events SET status='superseded' WHERE event_id = ?",
            (row["event_id"],),
        )
        changed += int(cur.rowcount)
    return changed


def _project_guard(
    conn: sqlite3.Connection, namespace: str, article_id: str,
    content_hash: str, hash_version: str, analysis_version: str
) -> str | None:
    latest = _latest_generation_event(conn, namespace, article_id)
    if latest is None:
        return None
    latest_av = _summary_analysis_version(latest["result_summary"])
    if (
        latest["content_hash"] != content_hash
        or latest["hash_version"] != hash_version
        or (latest_av and latest_av != analysis_version)
    ):
        return "superseded"
    return None


def _resolve_required_results(
    conn: sqlite3.Connection, rows_by_stage: dict[str, sqlite3.Row]
) -> tuple[dict[str, Any] | None, str | None]:
    results: dict[str, Any] = {}
    for stage in STAGES_REQUIRED:
        row = rows_by_stage.get(stage)
        if row is None or row["status"] not in ("succeeded", "skipped"):
            return None, None
        if row["status"] == "skipped" and str(row["error_category"] or "") == "superseded":
            return None, None
        if row["status"] == "skipped":
            continue
        key = _resolve_result_key(
            conn, str(row["stage_key"]), str(row["result_ref"]) if row["result_ref"] else None
        )
        if key is None:
            return None, f"result_missing:{stage}"
        raw = conn.execute(
            "SELECT result_json FROM analysis_stage_results WHERE stage_key = ?", (key,)
        ).fetchone()
        try:
            parsed = json.loads(raw["result_json"]) if raw is not None else None
        except (TypeError, ValueError):
            return None, f"result_invalid:{stage}"
        if not isinstance(parsed, dict):
            return None, f"result_invalid:{stage}"
        results[stage] = parsed
    return results, None


def _as_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def project_generation(
    conn: sqlite3.Connection,
    *,
    namespace: str,
    article_id: str,
    content_hash: str,
    hash_version: str,
    analysis_version: str,
    commit: bool = True,
) -> dict[str, Any]:
    """Project completed required stages into analyzed_articles (no LLM calls).

    Called by tests/WP4 hook after stages reach terminal state. Projection is
    idempotent and refuses to overwrite a newer accepted generation.
    """
    namespace_guard.assert_bound_namespace(conn, namespace)
    guard = _project_guard(
        conn, namespace, article_id, content_hash, hash_version, analysis_version
    )
    if guard:
        return {"projected": False, "reason": guard}
    # 当前 generation 的阶段集：同 stage_key 的未受影响行会被 ensure_stages
    # 归到目标 analysis_version，受影响阶段生成新行；按目标版本取最新行。
    rows = conn.execute(
        "SELECT * FROM analysis_stage_runs WHERE namespace = ? AND article_id = ?"
        " AND content_hash = ? AND hash_version = ? AND analysis_version = ?"
        " AND stage IN (?,?,?,?,?,?) ORDER BY updated_at ASC",
        (namespace, article_id, content_hash, hash_version, analysis_version, *STAGES_REQUIRED),
    ).fetchall()
    rows_by_stage: dict[str, sqlite3.Row] = {}
    for row in rows:
        rows_by_stage[str(row["stage"])] = row
    missing = [s for s in STAGES_REQUIRED if s not in rows_by_stage]
    incomplete = [
        s for s in STAGES_REQUIRED
        if s in rows_by_stage and (
            rows_by_stage[s]["status"] not in ("succeeded", "skipped")
            or (
                rows_by_stage[s]["status"] == "skipped"
                and str(rows_by_stage[s]["error_category"] or "") == "superseded"
            )
        )
    ]
    if missing or incomplete:
        return {
            "projected": False,
            "reason": "stage_incomplete",
            "missing": missing,
            "incomplete": {s: rows_by_stage[s]["status"] for s in incomplete},
        }
    results, error = _resolve_required_results(conn, rows_by_stage)
    if error or results is None:
        return {"projected": False, "reason": error or "result_invalid"}
    input_row = conn.execute(
        "SELECT * FROM analysis_article_inputs WHERE namespace = ? AND article_id = ?"
        " AND content_hash = ? AND hash_version = ?",
        (namespace, article_id, content_hash, hash_version),
    ).fetchone()
    if input_row is None:
        return {"projected": False, "reason": "input_missing"}

    classify = results.get("classify", {})
    relevance_res = results.get("relevance", {})
    tags_res = results.get("tags", {})
    extract_res = results.get("extract", {})
    value_res = results.get("value", {})
    from app import stage_routing

    engine_metadata = stage_routing.build_projection_metadata(rows_by_stage, results)
    if "value" in results:
        if not all(k in value_res for k in ("value_score", "value_band", "category_fit")):
            return {"projected": False, "reason": "result_invalid:value"}
    tags_hits = tags_res.get("hits") if isinstance(tags_res.get("hits"), list) else []
    tag_tuples: list[tuple[str, float, str, str]] = []
    for hit in tags_hits:
        if not isinstance(hit, dict) or not hit.get("tag"):
            continue
        tag_tuples.append(
            (
                str(hit.get("tag")),
                _as_float(hit.get("confidence"), 0.0),
                str(hit.get("evidence") or ""),
                str(hit.get("engine") or "rules"),
            )
        )
    raw_extract_items = extract_res.get("results")
    extract_items: list[Any] = (
        raw_extract_items if isinstance(raw_extract_items, list) else []
    )
    extraction_tuples: list[tuple[str, str, Any, str, float, bool]] = []
    for item in extract_items:
        if not isinstance(item, dict):
            continue
        schema_id = str(item.get("schema_id") or "")
        raw_fields = item.get("fields")
        fields: list[Any] = raw_fields if isinstance(raw_fields, list) else []
        for fld in fields:
            if not isinstance(fld, dict):
                continue
            name = fld.get("name")
            if not name:
                continue
            extraction_tuples.append(
                (
                    schema_id,
                    str(name),
                    fld.get("value"),
                    str(fld.get("raw_text") or ""),
                    _as_float(fld.get("confidence"), 0.0),
                    bool(fld.get("verified")),
                )
            )
    tag_engine = str(tags_res.get("tag_engine") or "")
    extract_engine = str(extract_res.get("extract_engine") or "")
    if not extract_engine:
        first_engine = extract_items[0].get("engine") if extract_items and isinstance(extract_items[0], dict) else ""
        extract_engine = str(first_engine or ("none" if not extract_items else "rules"))
    category = str(classify.get("category") or "")
    degraded = False
    for stage, row in rows_by_stage.items():
        if stage == "normalize":
            continue
        if int(row["degraded"] or 0) == 1:
            degraded = True
        if row["status"] == "succeeded" and stage in (
            "classify", "relevance", "tags", "extract", "value"
        ) and str(row["engine"] or "") in ("rules", "deterministic", "local"):
            degraded = True
    state = "degraded" if degraded else "complete"
    own_tx = False
    if commit and not conn.in_transaction:
        conn.execute("BEGIN IMMEDIATE")
        own_tx = True
    try:
        body = input_row["body"]
        db.save_analysis(
            conn,
            article_id=article_id,
            source=str(input_row["source"] or ""),
            url=str(input_row["url"] or ""),
            title=str(input_row["title"] or ""),
            published_at=input_row["published_at"],
            published_at_utc=input_row["published_at_utc"],
            content_length=int(input_row["content_length"] or len(body or "")),
            tag_engine=tag_engine,
            extract_engine=extract_engine,
            tags=tag_tuples,
            extractions=extraction_tuples,
            category=category,
            category_confidence=(
                _as_float(classify["category_confidence"])
                if classify.get("category_confidence") is not None
                else None
            ),
            category_engine=str(classify.get("category_engine") or ""),
            industry=str(classify.get("industry") or ""),
            industry_confidence=(
                _as_float(classify["industry_confidence"])
                if classify.get("industry_confidence") is not None
                else None
            ),
            industry_engine=str(classify.get("industry_engine") or ""),
            relevance_score=(
                _as_float(relevance_res["relevance_score"])
                if relevance_res.get("relevance_score") is not None
                else None
            ),
            relevance_engine=str(relevance_res.get("relevance_engine") or ""),
            relevance_reason=str(relevance_res.get("relevance_reason") or ""),
            value_result=value_res if "value" in results else None,
            body=body,
            body_html=input_row["body_html"],
            engine_metadata=engine_metadata or None,
            commit=False,
            namespace=namespace,
        )
        if category != "project_application":
            try:
                if db.get_checklist(conn, article_id) is not None:
                    db.delete_checklist(conn, article_id, commit=False)
            except Exception as exc:
                LOG.warning(
                    "projection 删除旧清单失败 article_ref=%s error=%s",
                    telemetry.pseudonym(article_id),
                    type(exc).__name__,
                )
        else:
            try:
                db.create_notification(
                    conn,
                    article_id=article_id,
                    kind="project_application",
                    title="新增项目申报公告",
                    message=str(input_row["title"] or ""),
                    commit=False,
                )
            except Exception as exc:
                LOG.warning(
                    "projection 创建通知失败 article_ref=%s error=%s",
                    telemetry.pseudonym(article_id),
                    type(exc).__name__,
                )
        latest = _latest_generation_event(conn, namespace, article_id)
        ingested_at = (
            str(latest["received_at"])
            if latest is not None and latest["content_hash"] == content_hash
            and latest["hash_version"] == hash_version and latest["received_at"]
            else None
        )
        if not ingested_at:
            current = conn.execute(
                "SELECT ingested_at FROM analyzed_articles WHERE article_id = ?",
                (article_id,),
            ).fetchone()
            ingested_at = str(current["ingested_at"]) if current and current["ingested_at"] else analysis_contract.format_utc()
        source_run_id = (
            str(latest["run_id"]) if latest is not None and latest["run_id"] else None
        )
        conn.execute(
            "UPDATE analyzed_articles SET content_hash=?, hash_version=?,"
            " analysis_version=?, input_parts_json=?, source_updated_at=?,"
            " source_run_id=?, ingested_at=?, analysis_state=? WHERE article_id=?",
            (
                content_hash,
                hash_version,
                analysis_version,
                str(input_row["input_parts_json"] or "{}"),
                input_row["source_updated_at"],
                source_run_id if source_run_id is not None else None,
                ingested_at,
                state,
                article_id,
            ),
        )
        if own_tx:
            conn.commit()
    except BaseException:
        if own_tx:
            conn.rollback()
        raise
    return {"projected": True, "analysis_state": state, "article_id": article_id}


def on_generation_ready(
    conn: sqlite3.Connection,
    namespace: str,
    article_id: str,
    content_hash: str,
    hash_version: str,
    analysis_version: str,
) -> dict[str, Any]:
    """WP4 hook: project a generation once all required stages are terminal."""
    return project_generation(
        conn,
        namespace=namespace,
        article_id=article_id,
        content_hash=content_hash,
        hash_version=hash_version,
        analysis_version=analysis_version,
        commit=not conn.in_transaction,
    )


def _parse_payload(payload: Any) -> list[Any]:
    if not isinstance(payload, dict):
        raise IngestRequestError(422, "请求体必须是 JSON 对象")
    schema_version = payload.get("schema_version")
    if isinstance(schema_version, bool) or schema_version != 1:
        raise IngestRequestError(422, "仅支持 schema_version=1")
    events = payload.get("events")
    if not isinstance(events, list) or not events:
        raise IngestRequestError(422, "events 必须是非空数组")
    if len(events) > MAX_EVENTS_PER_BATCH:
        raise IngestRequestError(422, f"单批事件数不能超过 {MAX_EVENTS_PER_BATCH}")
    return events


def ingest_batch(
    conn: sqlite3.Connection,
    settings: Any,
    payload: Any,
    *,
    now: dt.datetime | None = None,
    trigger: str | None = None,
    namespace: str | None = None,
    analysis_run_id: int | None = None,
    force: bool = False,
    guard: Any = None,
) -> dict[str, Any]:
    events = _parse_payload(payload)
    now_dt = now or _now_dt()
    if now_dt.tzinfo is None:
        now_dt = now_dt.replace(tzinfo=dt.timezone.utc)
    now_iso = analysis_contract.format_utc(now_dt)
    try:
        ns = analysis_contract.validate_namespace(
            namespace if namespace is not None else analysis_contract.configured_namespace()
        )
    except ValueError as exc:
        raise IngestRequestError(422, str(exc), reason="invalid_namespace") from exc
    try:
        namespace_guard.ensure_namespace_binding(conn, ns)
    except namespace_guard.NamespaceBindingError as exc:
        status_code = 409 if exc.reason == namespace_guard.REASON_CONFLICT else 503
        raise IngestRequestError(status_code, str(exc), reason=exc.reason) from exc
    versions = stage_versions(settings)
    analysis_version = analysis_version_for(versions)
    trigger_value = trigger or "ingest"
    state: dict[str, Any] = {"run_id": None, "legacy_run_id": None}
    if analysis_run_id is not None:
        owner_run = conn.execute(
            "SELECT 1 FROM analysis_runs WHERE id = ?", (int(analysis_run_id),)
        ).fetchone()
        if owner_run is None:
            raise ValueError(f"unknown analysis_run_id: {analysis_run_id}")
        state["run_id"] = int(analysis_run_id)
    retired_runs: set[int] = set()
    results: list[dict[str, Any]] = []
    internal: list[dict[str, Any]] = []
    counts = {
        "accepted": 0,
        "duplicate": 0,
        "superseded": 0,
        "conflict": 0,
        "rejected": 0,
        "replayed": 0,
    }
    reason: str | None = None
    metrics = {"events_created": 0, "stages_created": 0, "stages_reused": 0}
    overall = 200
    own_tx = not conn.in_transaction
    if own_tx:
        conn.execute("BEGIN IMMEDIATE")
    if guard is not None and not bool(guard(conn)):
        if own_tx:
            conn.rollback()
        return {
            "results": [],
            "internal": [],
            "summary": {
                "schema_version": 1,
                "namespace": ns,
                "batch_size": 0,
                "counts": counts,
                "analysis_version": analysis_version,
                "received_at": now_iso,
            },
            "metrics": metrics,
            "http_status": 200,
            "aborted": True,
        }

    def _emit_terminal(
        ev: dict[str, Any],
        *,
        status: str,
        reason_value: str | None,
        analysis_run_id: int | None = None,
        advance_seq: bool = False,
        extra_summary: dict[str, Any] | None = None,
    ) -> None:
        summary: dict[str, Any] = {
            "reason": reason_value,
            "analysis_version": analysis_version,
            "source_seq": ev.get("source_seq"),
        }
        if extra_summary:
            summary.update(extra_summary)
        _insert_ingest_event(
            conn,
            event_id=ev["event_id"],
            namespace=ns,
            article_id=ev["article_id"],
            content_hash=ev["content_hash"],
            hash_version=ev["hash_version"],
            input_parts_json=ev["input_parts_json"],
            run_id=ev["run_id"],
            origin=ev["origin"],
            payload_version=ev["payload_version"],
            received_at=now_iso,
            status=status,
            analysis_run_id=analysis_run_id,
            trace_id=ev["trace_id"],
            result_summary=summary,
            source_seq=_persisted_source_seq(ev),
        )
        if (
            advance_seq
            and ev.get("payload_version") == ORDERED_PAYLOAD_VERSION
            and ev.get("source_seq") is not None
        ):
            _advance_seq_state(
                conn,
                namespace=ns,
                article_id=ev["article_id"],
                seq=int(ev["source_seq"]),
                event_id=ev["event_id"],
                content_hash=ev["content_hash"],
                hash_version=ev["hash_version"],
                now_iso=now_iso,
            )

    def _append_simple(
        ev: dict[str, Any],
        *,
        status: str,
        reason_value: str | None,
        analysis_run_id: int | None = None,
        advance_seq: bool = False,
        extra_summary: dict[str, Any] | None = None,
    ) -> None:
        _emit_terminal(
            ev,
            status=status,
            reason_value=reason_value,
            analysis_run_id=analysis_run_id,
            advance_seq=advance_seq,
            extra_summary=extra_summary,
        )
        metrics["events_created"] += 1
        counts[status] += 1
        item = _event_result_item(
            ev, status=status, reason=reason_value, analysis_run_id=analysis_run_id
        )
        results.append(item)
        internal.append(
            {
                **item,
                "_replayed": False,
                "_new_event": True,
                "_stages_created": 0,
                "_stages_reused": 0,
            }
        )

    def _project_if_ready(ev: dict[str, Any]) -> bool:
        """阶段全部复用/复活为终态时在 ingest 同事务内完成投影（M1）。"""
        analyzed_row = conn.execute(
            "SELECT content_hash, hash_version, analysis_version, analysis_state"
            " FROM analyzed_articles WHERE article_id = ?",
            (ev["article_id"],),
        ).fetchone()
        if (
            analyzed_row is not None
            and str(analyzed_row["content_hash"] or "") == ev["content_hash"]
            and str(analyzed_row["hash_version"] or "") == ev["hash_version"]
            and str(analyzed_row["analysis_version"] or "") == analysis_version
            and str(analyzed_row["analysis_state"] or "") in ("complete", "degraded")
        ):
            return False
        if not _generation_required_stages_ready(
            conn,
            namespace=ns,
            article_id=ev["article_id"],
            content_hash=ev["content_hash"],
            hash_version=ev["hash_version"],
            analysis_version=analysis_version,
        ):
            return False
        projected = project_generation(
            conn,
            namespace=ns,
            article_id=ev["article_id"],
            content_hash=ev["content_hash"],
            hash_version=ev["hash_version"],
            analysis_version=analysis_version,
            commit=False,
        )
        if not projected.get("projected"):
            LOG.info(
                "ingest generation ready but projection skipped: article=%s reason=%s",
                ev["article_id"],
                projected.get("reason"),
            )
            return False
        return True

    try:
        for raw in events:
            raw_eid = raw.get("event_id") if isinstance(raw, dict) else None
            existing = None
            if isinstance(raw_eid, str) and raw_eid:
                existing = conn.execute(
                    "SELECT * FROM ingest_events WHERE event_id = ?", (raw_eid,)
                ).fetchone()
            if existing is not None and str(existing["status"]) == "rejected":
                # 旧版本曾把可重试拒绝永久写入；忽略该历史行，允许修正后
                # 复用同一 event_id 自愈（新拒绝不再落表）。
                conn.execute("DELETE FROM ingest_events WHERE event_id = ?", (raw_eid,))
                existing = None
            try:
                ev = _validate_event(raw, ns)
            except _Reject as rej:
                identity = _safe_identity(raw, ns)
                reason = rej.reason
                eid = identity["event_id"]
                item = {
                    "event_id": eid or (str(raw_eid) if isinstance(raw_eid, str) else ""),
                    "article_id": identity["article_id"],
                    "status": "rejected",
                    "reason": reason,
                    "analysis_run_id": None,
                }
                if (
                    identity.get("payload_version") == ORDERED_PAYLOAD_VERSION
                    and reason != "invalid_outbox_seq"
                    and identity.get("source_seq") is not None
                ):
                    item["outbox_seq"] = identity["source_seq"]
                counts["rejected"] += 1
                if reason in (
                    "unsupported_hash_version",
                    "unsupported_payload_version",
                ) and overall != 422:
                    overall = 422
                results.append(item)
                internal.append({**item, "_replayed": False, "_new_event": False,
                                 "_stages_created": 0, "_stages_reused": 0})
                continue

            if existing is not None:
                if _existing_payload_conflict(existing, ev):
                    base_item = _existing_event_response(existing)
                    item = {
                        "event_id": base_item["event_id"],
                        "article_id": base_item["article_id"],
                        "status": "conflict",
                        "reason": "event_id_payload_conflict",
                        "analysis_run_id": None,
                    }
                    if int(existing["payload_version"] or 0) == ORDERED_PAYLOAD_VERSION:
                        existing_seq = _row_source_seq(existing)
                        if existing_seq is not None:
                            item["outbox_seq"] = existing_seq
                    counts["conflict"] += 1
                    results.append(item)
                    internal.append({**item, "_replayed": False, "_new_event": False,
                                     "_stages_created": 0, "_stages_reused": 0})
                    continue
                item = _existing_event_response(existing)
                counts["replayed"] += 1
                counts[item["status"]] = counts.get(item["status"], 0) + 1
                results.append(item)
                internal.append({**item, "_replayed": True, "_new_event": False,
                                 "_stages_created": 0, "_stages_reused": 0})
                continue

            latest = _latest_generation_event(conn, ns, ev["article_id"])
            analyzed = conn.execute(
                "SELECT article_id, content_hash, hash_version, analysis_version,"
                " analysis_state, source_updated_at, ingested_at, source_run_id"
                " FROM analyzed_articles WHERE article_id = ?",
                (ev["article_id"],),
            ).fetchone()
            seq_state = _get_seq_state(conn, ns, ev["article_id"])
            is_ordered = ev["payload_version"] == ORDERED_PAYLOAD_VERSION
            if is_ordered:
                seq = int(ev["source_seq"])
                if seq_state is not None:
                    max_seq = int(seq_state["max_accepted_seq"])
                    if seq < max_seq:
                        _append_simple(
                            ev,
                            status="superseded",
                            reason_value="superseded_by_higher_outbox_seq",
                        )
                        continue
                    if seq == max_seq:
                        same_content = (
                            str(seq_state["max_seq_content_hash"] or "")
                            == ev["content_hash"]
                            and str(seq_state["max_seq_hash_version"] or "")
                            == ev["hash_version"]
                        )
                        if same_content:
                            dup_run_id = (
                                int(latest["analysis_run_id"])
                                if latest is not None
                                and latest["analysis_run_id"] is not None
                                else None
                            )
                            _append_simple(
                                ev,
                                status="duplicate",
                                reason_value="duplicate_seq_generation",
                                analysis_run_id=dup_run_id,
                            )
                            _project_if_ready(ev)
                        else:
                            _append_simple(
                                ev,
                                status="conflict",
                                reason_value="outbox_seq_content_conflict",
                            )
                        continue
                else:
                    # 滚动升级引导：已有 legacy（source_seq IS NULL）accepted/duplicate。
                    legacy_latest = _latest_legacy_generation_event(
                        conn, ns, ev["article_id"]
                    )
                    if legacy_latest is not None:
                        incoming_ts = analysis_contract.parse_utc(
                            ev["article"]["updated_at"]
                        )
                        legacy_ts = analysis_contract.parse_utc(
                            legacy_latest["input_source_updated_at"]
                        )
                        if incoming_ts is not None and legacy_ts is not None:
                            if incoming_ts < legacy_ts:
                                _append_simple(
                                    ev,
                                    status="superseded",
                                    reason_value="superseded_by_newer_legacy_event",
                                )
                                continue
                            if (
                                incoming_ts == legacy_ts
                                and str(legacy_latest["content_hash"] or "")
                                == ev["content_hash"]
                                and str(legacy_latest["hash_version"] or "")
                                == ev["hash_version"]
                            ):
                                dup_run_id = (
                                    int(latest["analysis_run_id"])
                                    if latest is not None
                                    and latest["analysis_run_id"] is not None
                                    else None
                                )
                                _append_simple(
                                    ev,
                                    status="duplicate",
                                    reason_value="duplicate_generation",
                                    analysis_run_id=dup_run_id,
                                    advance_seq=True,
                                )
                                _project_if_ready(ev)
                                continue
            else:
                sup_reason = _is_superseded(ev, latest, analyzed, seq_state)
                if sup_reason:
                    _append_simple(
                        ev, status="superseded", reason_value=sup_reason
                    )
                    continue

            force_requeue = False
            if force and (
                (
                    latest is not None
                    and str(latest["content_hash"]) == ev["content_hash"]
                    and str(latest["hash_version"]) == ev["hash_version"]
                )
                or (
                    analyzed is not None
                    and str(analyzed["content_hash"] or "") == ev["content_hash"]
                    and str(analyzed["hash_version"] or "") == ev["hash_version"]
                )
            ):
                # Explicit force rerun: requeue terminal stages of the current
                # generation instead of returning duplicate_generation. Running
                # stages are left untouched so lease fencing stays intact.
                _requeue_generation_for_force(
                    conn,
                    namespace=ns,
                    article_id=ev["article_id"],
                    content_hash=ev["content_hash"],
                    hash_version=ev["hash_version"],
                    versions=versions,
                    now_iso=now_iso,
                )
                force_requeue = True

            projected_complete = bool(
                analyzed is not None
                and (analyzed["content_hash"] or "") == ev["content_hash"]
                and (analyzed["hash_version"] or "") == ev["hash_version"]
                and (analyzed["analysis_version"] or "") == analysis_version
                and (analyzed["analysis_state"] or "") in ("complete", "degraded")
            )
            latest_av = _summary_analysis_version(
                latest["result_summary"] if latest is not None else None
            )
            same_target = bool(
                latest is not None
                and latest["content_hash"] == ev["content_hash"]
                and latest["hash_version"] == ev["hash_version"]
                and latest_av == analysis_version
            )
            if projected_complete and not force_requeue:
                _upsert_article_input(conn, ev, ev["input_parts_json"], now_iso)
                conn.execute(
                    "UPDATE analyzed_articles SET source_updated_at = ?,"
                    " ingested_at = ?, source_run_id = COALESCE(?, source_run_id)"
                    " WHERE article_id = ?",
                    (
                        ev["article"]["updated_at"] or None,
                        now_iso,
                        ev["run_id"],
                        ev["article_id"],
                    ),
                )
                analysis_run_id = latest["analysis_run_id"] if latest is not None else None
                reason = "duplicate_generation"
                _append_simple(
                    ev,
                    status="duplicate",
                    reason_value=reason,
                    analysis_run_id=analysis_run_id,
                    advance_seq=is_ordered,
                    extra_summary={"stages_created": 0, "stages_reused": 0},
                )
                continue

            if same_target and latest is not None and not force_requeue:
                status = "duplicate"
                reason = "duplicate_generation"
                analysis_run_id = (
                    int(latest["analysis_run_id"]) if latest["analysis_run_id"] is not None else None
                )
            else:
                status = "accepted"
                reason = None
                analysis_run_id = _ensure_run(
                    conn,
                    state,
                    trigger=trigger_value,
                    namespace=ns,
                    analysis_version=analysis_version,
                    now_iso=now_iso,
                )
            _upsert_article_input(conn, ev, ev["input_parts_json"], now_iso)
            if status == "accepted":
                _supersede_old_events(
                    conn,
                    namespace=ns,
                    article_id=ev["article_id"],
                    content_hash=ev["content_hash"],
                    hash_version=ev["hash_version"],
                    analysis_version=analysis_version,
                )
                _retired, affected_runs = _retire_old_stages(
                    conn,
                    namespace=ns,
                    article_id=ev["article_id"],
                    content_hash=ev["content_hash"],
                    hash_version=ev["hash_version"],
                    stage_versions=versions,
                    now_iso=now_iso,
                )
                retired_runs.update(affected_runs)
            stage_result = ensure_stages(
                conn,
                namespace=ns,
                article_id=ev["article_id"],
                content_hash=ev["content_hash"],
                hash_version=ev["hash_version"],
                analysis_version=analysis_version,
                versions=versions,
                input_parts_json=ev["input_parts_json"],
                analysis_run_id=analysis_run_id,
                trace_id=ev["trace_id"],
                now_iso=now_iso,
            )
            if analysis_run_id is None and stage_result["created"] > 0:
                analysis_run_id = _ensure_run(
                    conn,
                    state,
                    trigger=trigger_value,
                    namespace=ns,
                    analysis_version=analysis_version,
                    now_iso=now_iso,
                )
                if stage_result["created_keys"]:
                    placeholders = ",".join("?" for _ in stage_result["created_keys"])
                    conn.execute(
                        "UPDATE analysis_stage_runs SET analysis_run_id = ?"
                        f" WHERE stage_key IN ({placeholders}) AND analysis_run_id IS NULL",
                        (analysis_run_id, *stage_result["created_keys"]),
                    )
            metrics["stages_created"] += stage_result["created"]
            metrics["stages_reused"] += stage_result["reused"]
            if analyzed is not None:
                if status == "accepted":
                    conn.execute(
                        "UPDATE analyzed_articles SET analysis_state = 'refreshing',"
                        " source_updated_at = ?, ingested_at = ?, source_run_id = ?"
                        " WHERE article_id = ?",
                        (
                            ev["article"]["updated_at"] or None,
                            now_iso,
                            ev["run_id"],
                            ev["article_id"],
                        ),
                    )
                else:
                    conn.execute(
                        "UPDATE analyzed_articles SET source_updated_at = ?,"
                        " ingested_at = ?, source_run_id = COALESCE(?, source_run_id)"
                        " WHERE article_id = ?",
                        (
                            ev["article"]["updated_at"] or None,
                            now_iso,
                            ev["run_id"],
                            ev["article_id"],
                        ),
                    )
            _emit_terminal(
                ev,
                status=status,
                reason_value=reason,
                analysis_run_id=analysis_run_id,
                advance_seq=is_ordered,
                extra_summary={
                    "stages_created": stage_result["created"],
                    "stages_reused": stage_result["reused"],
                },
            )
            _project_if_ready(ev)
            metrics["events_created"] += 1
            counts[status] += 1
            item = _event_result_item(
                ev, status=status, reason=reason, analysis_run_id=analysis_run_id
            )
            results.append(item)
            internal.append(
                {
                    **item,
                    "_replayed": False,
                    "_new_event": True,
                    "_stages_created": stage_result["created"],
                    "_stages_reused": stage_result["reused"],
                }
            )
        if state.get("run_id") is not None and state.get("legacy_run_id") is not None:
            run_id = int(state["legacy_run_id"])
            detail = json.dumps(
                {
                    "trigger": trigger_value,
                    "accepted": counts["accepted"],
                    "duplicate": counts["duplicate"],
                    "superseded": counts["superseded"],
                    "conflict": counts["conflict"],
                    "rejected": counts["rejected"],
                    "events_created": metrics["events_created"],
                    "stages_created": metrics["stages_created"],
                    "stages_reused": metrics["stages_reused"],
                },
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            )
            conn.execute(
                "UPDATE runs SET finished_at = ?, scanned = ?, analyzed = ?,"
                " skipped = ?, errors = ?, detail = ?, error_category = ? WHERE id = ?",
                (
                    db._now(),
                    len(events),
                    counts["accepted"],
                    counts["duplicate"] + counts["superseded"] + counts["conflict"],
                    counts["rejected"],
                    detail[:2000],
                    "unsupported_version" if overall == 422 else None,
                    run_id,
                ),
            )
        touched_runs = {
            int(item["analysis_run_id"])
            for item in results
            if isinstance(item.get("analysis_run_id"), int)
        }
        touched_runs.update(retired_runs)
        for touched in sorted(touched_runs):
            stage_queue.refresh_run_status(conn, touched, now=now_dt)
        if own_tx:
            conn.commit()
    except BaseException:
        if own_tx:
            conn.rollback()
        raise
    return {
        "results": results,
        "internal": internal,
        "summary": {
            "schema_version": 1,
            "namespace": ns,
            "batch_size": len(events),
            "counts": counts,
            "analysis_version": analysis_version,
            "received_at": now_iso,
        },
        "metrics": metrics,
        "http_status": overall,
    }


def ingest_payload(
    conn: sqlite3.Connection,
    settings: Any,
    payload: Any,
    **kwargs: Any,
) -> dict[str, Any]:
    return ingest_batch(conn, settings, payload, **kwargs)


def public_ingest_response(result: dict[str, Any]) -> dict[str, Any]:
    return {"data": {"results": result["results"], **result["summary"]}}


def _build_snapshot_event(
    *, namespace: str, article: dict[str, Any], event_id: str, origin: str = "reconcile"
) -> dict[str, Any]:
    snapshot = analysis_contract.compute_analysis_snapshot(
        namespace=namespace,
        source=article.get("source") or "",
        title=article.get("title"),
        list_title=article.get("list_title"),
        content=article.get("content"),
        raw_content=article.get("raw_content"),
        publish_time=article.get("published_at") or article.get("publish_time"),
        publish_time_utc=article.get("published_at_utc") or article.get("publish_time_utc"),
    )
    raw_content_length = article.get("content_length")
    if raw_content_length is None:
        resolved_length = len(
            analysis_contract.effective_body(
                article.get("content"), article.get("raw_content")
            )
        )
    else:
        resolved_length = int(raw_content_length)
    return {
        "event_id": event_id,
        "payload_version": analysis_contract.PAYLOAD_VERSION,
        "namespace": namespace,
        "run_id": article.get("run_id"),
        "origin": origin,
        "article_id": str(article.get("id") or article.get("article_id") or ""),
        "source": str(article.get("source") or ""),
        "content_hash": snapshot["content_hash"],
        "hash_version": snapshot["hash_version"],
        "input_parts": snapshot["input_parts"],
        "trace_id": None,
        "article": {
            "id": str(article.get("id") or article.get("article_id") or ""),
            "source": str(article.get("source") or ""),
            "url": str(article.get("url") or ""),
            "title": str(article.get("title") or ""),
            "list_title": str(article.get("list_title") or ""),
            "published_at": str(article.get("published_at") or article.get("publish_time") or ""),
            "published_at_utc": str(
                article.get("published_at_utc") or article.get("publish_time_utc") or ""
            ),
            "timezone": str(article.get("timezone") or ""),
            "content": str(article.get("content") or ""),
            "raw_content": str(article.get("raw_content") or ""),
            "body_html": str(article.get("body_html") or ""),
            "content_length": resolved_length,
            "updated_at": str(article.get("updated_at") or ""),
        },
    }


def build_reconcile_event(
    *,
    namespace: str,
    article: dict[str, Any],
    event_id: str | None = None,
    origin: str = "reconcile",
) -> dict[str, Any]:
    snapshot = analysis_contract.compute_analysis_snapshot(
        namespace=namespace,
        source=article.get("source") or "",
        title=article.get("title"),
        list_title=article.get("list_title"),
        content=article.get("content"),
        raw_content=article.get("raw_content"),
        publish_time=article.get("published_at") or article.get("publish_time"),
        publish_time_utc=article.get("published_at_utc") or article.get("publish_time_utc"),
    )
    aid = str(article.get("id") or article.get("article_id") or "")
    eid = event_id or (
        "reconcile-"
        + hashlib.sha256(
            f"v1|{namespace}|{aid}|{snapshot['content_hash']}|{snapshot['hash_version']}".encode()
        ).hexdigest()[:40]
    )
    return _build_snapshot_event(namespace=namespace, article=article, event_id=eid, origin=origin)
