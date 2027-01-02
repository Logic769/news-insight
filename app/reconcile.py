"""WP3 reconciliation: dry-run plan / idempotent insight-side enqueue.

Default is a read-only audit. --apply only writes idempotent ingest events and
stage rows on the insight database; it never writes the crawler database and
never deletes data. No LLM or network call is made unless --crawler-url is
explicitly selected (tests use a local mock or --crawler-db).
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sqlite3
import sys
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit

from app import analysis_contract, db, ingest, namespace_guard, stage_queue
from app.settings import load_settings

SAMPLE_LIMIT = 20
REQUIRED_STAGES = ingest.STAGES_REQUIRED
AUX_STAGES = ingest.STAGES_AUX
ALL_STAGES = ingest.ALL_STAGES


class ReconcileError(RuntimeError):
    pass


def _ro_connect(path: Path) -> sqlite3.Connection:
    resolved = Path(path).resolve()
    uri = "file:" + quote(resolved.as_posix(), safe="/:") + "?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    return conn


def _tables(conn: sqlite3.Connection) -> set[str]:
    return {
        str(row[0])
        for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
    }


def _article_from_crawler_row(row: sqlite3.Row) -> dict[str, Any]:
    keys = set(row.keys())
    content = row["content"] if "content" in keys else ""
    raw_content = row["raw_content"] if "raw_content" in keys else ""
    body_html = row["body_html"] if "body_html" in keys else ""
    content_length = row["content_length"] if "content_length" in keys else None
    return {
        "id": str(row["article_id"] or ""),
        "source": str(row["source"] or ""),
        "url": str(row["url"] or ""),
        "title": str(row["title"] or ""),
        "list_title": str(row["list_title"] or ""),
        "published_at": str(row["publish_time"] or ""),
        "published_at_utc": str(row["publish_time_utc"] or ""),
        "timezone": str(row["timezone"] or ""),
        "content": str(content or ""),
        "raw_content": str(raw_content or ""),
        "body_html": str(body_html or ""),
        "content_length": (
            int(content_length)
            if content_length is not None
            else len(analysis_contract.effective_body(content, raw_content))
        ),
        "updated_at": str(row["updated_at"] or ""),
        "run_id": str(row["last_run_id"]) if "last_run_id" in keys and row["last_run_id"] else None,
    }


def _outbox_summary(conn: sqlite3.Connection, tables: set[str], now_dt: dt.datetime) -> dict[str, Any] | None:
    if "article_outbox" not in tables:
        return None
    now_iso = analysis_contract.format_utc(now_dt)
    try:
        counts = {
            str(r[0]): int(r[1])
            for r in conn.execute(
                "SELECT status, COUNT(*) FROM article_outbox GROUP BY status"
            )
        }
        oldest = conn.execute(
            "SELECT MIN(created_at) FROM article_outbox WHERE status IN ('pending','inflight')"
        ).fetchone()[0]
        dead = conn.execute(
            "SELECT COUNT(*) FROM article_outbox WHERE status = 'dead'"
        ).fetchone()[0]
        expired = conn.execute(
            "SELECT COUNT(*) FROM article_outbox WHERE status = 'inflight'"
            " AND lease_until IS NOT NULL AND lease_until < ?",
            (now_iso,),
        ).fetchone()[0]
    except sqlite3.Error as exc:
        return {"error": "outbox_unreadable", "detail": type(exc).__name__}
    oldest_dt = analysis_contract.parse_utc(oldest)
    oldest_age = int((now_dt - oldest_dt).total_seconds()) if oldest_dt else None
    return {
        "pending": counts.get("pending", 0),
        "inflight": counts.get("inflight", 0),
        "dead": int(dead),
        "expired_inflight": int(expired),
        "oldest_pending_at": str(oldest) if oldest else None,
        "oldest_pending_age_seconds": oldest_age,
    }


def _crawler_stale_jobs(
    conn: sqlite3.Connection,
    tables: set[str],
    cutoff: dt.datetime,
    now_dt: dt.datetime,
    crawler_tz: str,
) -> list[dict[str, Any]]:
    if "crawl_jobs" not in tables:
        return []
    out: list[dict[str, Any]] = []
    try:
        for row in conn.execute(
            "SELECT id, type, status, created_at, started_at FROM crawl_jobs"
            " WHERE status IN ('queued','running') ORDER BY created_at LIMIT ?",
            (SAMPLE_LIMIT,),
        ):
            created = analysis_contract.parse_local_utc(row["created_at"], crawler_tz)
            if created is None:
                continue
            age = int((now_dt - created).total_seconds())
            if created < cutoff:
                out.append(
                    {
                        "kind": "crawl_job",
                        "job_id": str(row["id"]),
                        "status": str(row["status"]),
                        "type": str(row["type"]),
                        "age_seconds": age,
                    }
                )
    except sqlite3.Error:
        return []
    return out


def _crawler_window_bounds(
    from_dt: dt.datetime, to_dt: dt.datetime, crawler_tz: str
) -> tuple[str, str]:
    tz = analysis_contract.resolve_timezone(crawler_tz)
    if tz is None:
        raise ReconcileError(f"未知 crawler 时区: {crawler_tz}")
    return (
        from_dt.astimezone(tz).strftime("%Y-%m-%d %H:%M:%S"),
        to_dt.astimezone(tz).strftime("%Y-%m-%d %H:%M:%S"),
    )


def load_crawler_db(
    path: Path,
    *,
    namespace: str,
    from_dt: dt.datetime,
    to_dt: dt.datetime,
    source: str | None,
    stale_minutes: int,
    now_dt: dt.datetime,
    crawler_tz: str,
) -> dict[str, Any]:
    if not Path(path).exists():
        raise ReconcileError("crawler 数据库不存在")
    try:
        conn = _ro_connect(Path(path))
    except sqlite3.Error as exc:
        raise ReconcileError(f"无法只读打开 crawler 数据库: {type(exc).__name__}") from exc
    try:
        tables = _tables(conn)
        if "articles" not in tables:
            raise ReconcileError("crawler 数据库缺少 articles 表")
        from_crawl, to_crawl = _crawler_window_bounds(from_dt, to_dt, crawler_tz)
        sql = (
            "SELECT * FROM articles WHERE status = 'ok'"
            " AND updated_at >= ? AND updated_at < ?"
        )
        args: list[Any] = [from_crawl, to_crawl]
        if source:
            sql += " AND source = ?"
            args.append(source)
        sql += " ORDER BY updated_at ASC, article_id ASC"
        items: list[dict[str, Any]] = []
        for row in conn.execute(sql, args):
            article = _article_from_crawler_row(row)
            if not article["id"]:
                continue
            try:
                event = ingest.build_reconcile_event(namespace=namespace, article=article)
            except ValueError as exc:
                raise ReconcileError(f"无法计算 crawler 快照 hash: {type(exc).__name__}") from exc
            items.append(
                {
                    "article_id": article["id"],
                    "source": article["source"],
                    "updated_at": article["updated_at"],
                    "content_hash": event["content_hash"],
                    "hash_version": event["hash_version"],
                    "event": event,
                }
            )
        status_map = {
            str(r["article_id"]): str(r["status"])
            for r in conn.execute("SELECT article_id, status FROM articles")
            if r["article_id"]
        }
        outbox = _outbox_summary(conn, tables, now_dt)
        cutoff = now_dt - dt.timedelta(minutes=stale_minutes)
        stale_jobs = _crawler_stale_jobs(conn, tables, cutoff, now_dt, crawler_tz)
        return {
            "source": "db",
            "items": items,
            "crawler_status_map": status_map,
            "outbox": outbox,
            "stale_jobs": stale_jobs,
        }
    except sqlite3.Error as exc:
        raise ReconcileError(f"读取 crawler 数据库失败: {type(exc).__name__}") from exc
    finally:
        conn.close()


def load_crawler_api(
    base_url: str,
    *,
    namespace: str,
    from_dt: dt.datetime,
    to_dt: dt.datetime,
    source: str | None,
    settings: Any,
    crawler_tz: str,
    max_pages: int = 500,
) -> dict[str, Any]:
    import httpx

    parts = urlsplit(base_url)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ReconcileError("--crawler-url 必须是 http(s)://host 形式")
    if parts.username is not None or parts.password is not None:
        raise ReconcileError("--crawler-url 不允许包含用户信息")
    headers = {"Accept": "application/json"}
    if settings.news_api_key:
        headers["X-API-Key"] = settings.news_api_key
    from_crawl, to_crawl = _crawler_window_bounds(from_dt, to_dt, crawler_tz)
    items: list[dict[str, Any]] = []
    after_updated_at = ""
    after_article_id = ""
    try:
        with httpx.Client(timeout=settings.news_timeout) as client:
            for _ in range(max_pages):
                params: dict[str, Any] = {
                    "updated_since": from_crawl,
                    "limit": 500,
                    "status": "ok",
                    "include_content": "true",
                    "overlap_seconds": 0,
                    "namespace": namespace,
                }
                if after_updated_at:
                    params["after_updated_at"] = after_updated_at
                    params["after_article_id"] = after_article_id
                resp = client.get(
                    f"{base_url.rstrip('/')}/v1/articles/changes",
                    params=params,
                    headers=headers,
                )
                if resp.status_code >= 400:
                    raise ReconcileError(f"crawler API 返回 {resp.status_code}")
                try:
                    payload = resp.json()
                except ValueError as exc:
                    raise ReconcileError("crawler API 返回非 JSON") from exc
                rows = payload.get("data") if isinstance(payload, dict) else None
                if not isinstance(rows, list):
                    raise ReconcileError("crawler API 响应格式不正确")
                done_window = False
                for entry in rows:
                    if not isinstance(entry, dict):
                        continue
                    updated_at = str(entry.get("updated_at") or "")
                    if updated_at and updated_at < from_crawl:
                        continue
                    if updated_at and updated_at >= to_crawl:
                        done_window = True
                        break
                    if source and str(entry.get("source") or "") != source:
                        continue
                    article = {
                        "id": str(entry.get("id") or entry.get("article_id") or ""),
                        "source": str(entry.get("source") or ""),
                        "url": str(entry.get("url") or ""),
                        "title": str(entry.get("title") or ""),
                        "list_title": str(entry.get("list_title") or ""),
                        "published_at": str(entry.get("published_at") or ""),
                        "published_at_utc": str(entry.get("published_at_utc") or ""),
                        "timezone": str(entry.get("timezone") or ""),
                        "content": str(entry.get("content") or ""),
                        "raw_content": str(entry.get("raw_content") or ""),
                        "body_html": str(entry.get("body_html") or ""),
                        "content_length": entry.get("content_length"),
                        "updated_at": updated_at,
                    }
                    if not article["id"]:
                        continue
                    event = ingest.build_reconcile_event(namespace=namespace, article=article)
                    items.append(
                        {
                            "article_id": article["id"],
                            "source": article["source"],
                            "updated_at": updated_at,
                            "content_hash": event["content_hash"],
                            "hash_version": event["hash_version"],
                            "event": event,
                        }
                    )
                if done_window:
                    break
                meta = payload.get("meta") if isinstance(payload, dict) else {}
                if not isinstance(meta, dict) or not meta.get("has_more"):
                    break
                last_key = meta.get("last_key")
                if not isinstance(last_key, dict) or not last_key.get("updated_at"):
                    break
                after_updated_at = str(last_key.get("updated_at"))
                after_article_id = str(last_key.get("article_id") or "")
    except ReconcileError:
        raise
    except httpx.HTTPError as exc:
        raise ReconcileError(f"crawler API 请求失败: {type(exc).__name__}") from exc
    return {
        "source": "api",
        "items": items,
        "crawler_status_map": None,
        "outbox": None,
        "stale_jobs": [],
    }


def _require_insight_schema(conn: sqlite3.Connection) -> None:
    tables = _tables(conn)
    required = {
        "analyzed_articles", "runs", "analysis_jobs", "ingest_events",
        "analysis_article_inputs", "analysis_stage_runs", "analysis_stage_results",
    }
    missing = sorted(required - tables)
    if missing:
        raise ReconcileError(
            "insight 库缺少 WP3 schema（表: " + ", ".join(missing) + "），请先以可写方式运行 init 完成迁移"
        )
    cols = {str(r["name"]) for r in conn.execute("PRAGMA table_info(analyzed_articles)")}
    need = {"content_hash", "hash_version", "analysis_version", "analysis_state"}
    miss_cols = sorted(need - cols)
    if miss_cols:
        raise ReconcileError(
            "insight 库缺少 WP3 schema（列: " + ", ".join(miss_cols) + "），请先以可写方式运行 init 完成迁移"
        )


def _samples_add(category: dict[str, Any], sample: dict[str, Any], limit: int = SAMPLE_LIMIT) -> None:
    if len(category["samples"]) < limit:
        category["samples"].append(sample)


def build_plan(
    conn: sqlite3.Connection,
    settings: Any,
    crawler_data: dict[str, Any],
    *,
    namespace: str,
    include_legacy: bool,
    stale_minutes: int,
    now_dt: dt.datetime,
) -> dict[str, Any]:
    categories: dict[str, dict[str, Any]] = {
        key: {"count": 0, "samples": []}
        for key in (
            "missing_in_insight", "hash_mismatch", "stage_incomplete",
            "embedding_missing", "queued_stale", "outbox_backlog", "orphan", "legacy",
        )
    }
    repairs: list[dict[str, Any]] = []
    stage_counts: dict[str, dict[str, int]] = {
        stage: {
            "checked": 0, "missing": 0, "succeeded": 0, "skipped": 0,
            "failed": 0, "queued": 0, "running": 0, "retryable": 0, "cancelled": 0,
        }
        for stage in ALL_STAGES
    }
    analyzed_rows = {
        str(r["article_id"]): dict(r)
        for r in conn.execute(
            "SELECT article_id, source, content_hash, hash_version, analysis_version,"
            " analysis_state, source_updated_at, ingested_at, analyzed_at"
            " FROM analyzed_articles"
        )
    }
    versions = ingest.stage_versions(settings)
    current_av = ingest.analysis_version_for(versions)
    # 跨 analysis_version 的复用行：按 (article,content_hash,hash_version,stage)
    # 收集同当前 stage_version 的行，选 updated_at 最新且非 superseded skipped 的。
    stage_rows: dict[tuple[str, str, str], list[dict[str, str]]] = {}
    for r in conn.execute(
        "SELECT article_id, content_hash, hash_version, stage, stage_version, status,"
        " error_category, updated_at"
        " FROM analysis_stage_runs WHERE namespace = ?",
        (namespace,),
    ):
        key = (
            str(r["article_id"]),
            str(r["content_hash"] or ""),
            str(r["hash_version"] or ""),
        )
        stage_rows.setdefault(key, []).append(
            {
                "stage": str(r["stage"]),
                "stage_version": str(r["stage_version"] or ""),
                "status": str(r["status"] or ""),
                "error_category": str(r["error_category"] or ""),
                "updated_at": str(r["updated_at"] or ""),
            }
        )
    crawler_items = crawler_data.get("items") or []
    by_article = {str(item["article_id"]): item for item in crawler_items}
    legacy_ids: set[str] = set()
    for aid, row in analyzed_rows.items():
        ch = str(row.get("content_hash") or "")
        av = str(row.get("analysis_version") or "")
        if not ch or not av or str(row.get("analysis_state") or "") == "legacy":
            legacy_ids.add(aid)
            cat = categories["legacy"]
            cat["count"] += 1
            _samples_add(cat, {"article_id": aid, "source": str(row.get("source") or ""), "reason": "unversioned"})
            if include_legacy:
                item = by_article.get(aid)
                if item is not None:
                    repairs.append({"kind": "legacy", "article_id": aid, "reason": "legacy_unversioned", "event": item["event"]})
                else:
                    _samples_add(cat, {"article_id": aid, "source": str(row.get("source") or ""), "reason": "outside_crawler_snapshot"})
    for item in crawler_items:
        aid = str(item["article_id"])
        arow = analyzed_rows.get(aid)
        if arow is None:
            cat = categories["missing_in_insight"]
            cat["count"] += 1
            _samples_add(cat, {"article_id": aid, "source": str(item["source"]), "reason": "no_analyzed_row", "crawler_hash_prefix": item["content_hash"][:19]})
            repairs.append({"kind": "missing_in_insight", "article_id": aid, "reason": "no_analyzed_row", "event": item["event"]})
            continue
        if aid in legacy_ids:
            continue
        row_hash = str(arow.get("content_hash") or "")
        row_hv = str(arow.get("hash_version") or "")
        row_av = str(arow.get("analysis_version") or "")
        if row_hash != item["content_hash"] or (row_hv and row_hv != item["hash_version"]):
            cat = categories["hash_mismatch"]
            cat["count"] += 1
            _samples_add(
                cat,
                {
                    "article_id": aid,
                    "source": str(item["source"]),
                    "insight_hash_prefix": row_hash[:19],
                    "crawler_hash_prefix": item["content_hash"][:19],
                },
            )
            repairs.append({"kind": "hash_mismatch", "article_id": aid, "reason": "content_hash_mismatch", "event": item["event"]})
            continue
        candidates_by_stage = stage_rows.get(
            (aid, row_hash, row_hv or item["hash_version"]), []
        )
        stages: dict[str, str] = {}
        missing_stages: list[str] = []
        incomplete_stages: list[str] = []
        aux_missing: list[str] = []
        aux_incomplete: list[str] = []
        for stage in ALL_STAGES:
            target_version = versions[stage]
            bucket = stage_counts[stage]
            bucket["checked"] += 1
            matches = [
                r for r in candidates_by_stage
                if r["stage"] == stage
                and r["stage_version"] == target_version
                and not (r["status"] == "skipped" and r["error_category"] == "superseded")
            ]
            if not matches:
                bucket["missing"] += 1
                if stage in REQUIRED_STAGES:
                    missing_stages.append(stage)
                else:
                    aux_missing.append(stage)
                continue
            latest = max(matches, key=lambda r: r["updated_at"])
            stage_status = latest["status"]
            stages[stage] = stage_status
            bucket[stage_status] = bucket.get(stage_status, 0) + 1
            if stage_status not in ("succeeded", "skipped"):
                if stage in REQUIRED_STAGES:
                    incomplete_stages.append(stage)
                else:
                    aux_incomplete.append(stage)
        if aux_missing or aux_incomplete:
            cat_aux = categories["embedding_missing"]
            cat_aux["count"] += 1
            _samples_add(
                cat_aux,
                {
                    "article_id": aid,
                    "source": str(item["source"]),
                    "missing_stages": aux_missing,
                    "incomplete_stages": aux_incomplete,
                    "reason": "aux_stage_missing_or_incomplete",
                },
            )
        state = str(arow.get("analysis_state") or "")
        projection_pending = not missing_stages and not incomplete_stages and state not in ("complete", "degraded")
        if row_av != current_av or missing_stages or incomplete_stages or projection_pending:
            cat = categories["stage_incomplete"]
            cat["count"] += 1
            reason = (
                "projection_pending" if projection_pending and row_av == current_av
                else "analysis_version_outdated" if row_av != current_av
                else "stages_missing_or_incomplete"
            )
            _samples_add(
                cat,
                {
                    "article_id": aid,
                    "source": str(item["source"]),
                    "reason": reason,
                    "missing_stages": missing_stages,
                    "incomplete_stages": incomplete_stages,
                    "analysis_version_outdated": row_av != current_av,
                },
            )
            repairs.append({"kind": "stage_incomplete", "article_id": aid, "reason": reason, "event": item["event"]})
    # orphan (only when we have full crawler status map; API window mode cannot know)
    status_map = crawler_data.get("crawler_status_map")
    notes: list[str] = []
    if status_map is None:
        notes.append("orphan 检查需要完整 crawler 快照；API 窗口模式跳过")
    else:
        cat = categories["orphan"]
        for aid, row in analyzed_rows.items():
            status = status_map.get(aid)
            if status != "ok":
                cat["count"] += 1
                _samples_add(
                    cat,
                    {
                        "article_id": aid,
                        "source": str(row.get("source") or ""),
                        "reason": "crawler_missing" if status is None else f"crawler_status_{status}",
                    },
                )
    # queued_stale
    cat_q = categories["queued_stale"]
    now_iso = analysis_contract.format_utc(now_dt)
    cutoff_dt = now_dt - dt.timedelta(minutes=stale_minutes)
    cutoff_iso = analysis_contract.format_utc(cutoff_dt)
    for r in conn.execute(
        "SELECT article_id, stage, status, queued_at, created_at, updated_at, lease_until"
        " FROM analysis_stage_runs WHERE namespace = ?"
        " AND status IN ('queued','running','retryable')",
        (namespace,),
    ):
        stamp = str(r["queued_at"] or r["created_at"] or r["updated_at"] or "")
        lease_expired = bool(
            r["status"] == "running" and r["lease_until"] and str(r["lease_until"]) < now_iso
        )
        if stamp and stamp < cutoff_iso:
            cat_q["count"] += 1
            parsed = analysis_contract.parse_utc(stamp)
            age = int((now_dt - parsed).total_seconds()) if parsed else None
            _samples_add(
                cat_q,
                {
                    "kind": "stage",
                    "article_id": str(r["article_id"]),
                    "stage": str(r["stage"]),
                    "status": str(r["status"]),
                    "age_seconds": age,
                    "lease_expired": lease_expired,
                },
            )
        elif lease_expired:
            cat_q["count"] += 1
            _samples_add(
                cat_q,
                {
                    "kind": "stage",
                    "article_id": str(r["article_id"]),
                    "stage": str(r["stage"]),
                    "status": str(r["status"]),
                    "age_seconds": None,
                    "lease_expired": True,
                },
            )
    cutoff_naive = cutoff_dt.strftime("%Y-%m-%d %H:%M:%S")
    for r in conn.execute(
        "SELECT id, status, created_at, started_at FROM analysis_jobs"
        " WHERE status IN ('queued','running')"
    ):
        stamp = str(r["started_at"] or r["created_at"] or "")
        if stamp and stamp < cutoff_naive:
            cat_q["count"] += 1
            parsed = analysis_contract.parse_utc(stamp)
            age = int((now_dt - parsed).total_seconds()) if parsed else None
            _samples_add(
                cat_q,
                {
                    "kind": "analysis_job",
                    "job_id": str(r["id"]),
                    "status": str(r["status"]),
                    "age_seconds": age,
                },
            )
    for sample in crawler_data.get("stale_jobs") or []:
        cat_q["count"] += 1
        _samples_add(cat_q, sample)
    # outbox backlog
    outbox = crawler_data.get("outbox")
    if outbox is not None:
        cat_o = categories["outbox_backlog"]
        backlog_count = int(outbox.get("pending", 0)) + int(outbox.get("inflight", 0))
        dead_count = int(outbox.get("dead", 0))
        cat_o["count"] = backlog_count + dead_count
        if backlog_count:
            _samples_add(
                cat_o,
                {
                    "reason": "outbox_pending",
                    "count": backlog_count,
                    "inflight": int(outbox.get("inflight", 0)),
                    "expired_inflight": int(outbox.get("expired_inflight", 0)),
                    "oldest_pending_age_seconds": outbox.get("oldest_pending_age_seconds"),
                },
            )
        if dead_count:
            _samples_add(cat_o, {"reason": "outbox_dead", "count": dead_count})
    elif crawler_data.get("source") == "api":
        notes.append("outbox_backlog 需要 crawler 数据库；API 模式跳过")
    repairable = len(repairs)
    total_findings = sum(int(cat["count"]) for cat in categories.values())
    return {
        "categories": categories,
        "repairs": repairs,
        "stage_counts": stage_counts,
        "totals": {"findings": total_findings, "repairable": repairable},
        "notes": notes,
        "current_analysis_version": current_av,
    }


def apply_repairs(
    conn: sqlite3.Connection,
    settings: Any,
    repairs: list[dict[str, Any]],
    *,
    namespace: str,
    max_enqueue: int,
    now: dt.datetime | None = None,
) -> dict[str, Any]:
    selected = repairs[: max(0, int(max_enqueue))]
    try:
        namespace_guard.ensure_namespace_binding(conn, namespace)
    except namespace_guard.NamespaceBindingError as exc:
        raise ReconcileError(str(exc)) from exc
    skipped_limit = len(repairs) - len(selected)
    if not selected:
        return {
            "selected": 0,
            "skipped_due_to_limit": skipped_limit,
            "events_created": 0,
            "stages_created": 0,
            "stages_reused": 0,
            "replayed": 0,
            "counts": {},
        }
    payload = {
        "schema_version": 1,
        "events": [item["event"] for item in selected],
    }
    result = ingest.ingest_batch(
        conn,
        settings,
        payload,
        trigger="reconcile",
        namespace=namespace,
        now=now,
    )
    counts = dict(result["summary"]["counts"])
    return {
        "selected": len(selected),
        "skipped_due_to_limit": skipped_limit,
        "events_created": int(result["metrics"]["events_created"]),
        "stages_created": int(result["metrics"]["stages_created"]),
        "stages_reused": int(result["metrics"]["stages_reused"]),
        "replayed": int(counts.get("replayed", 0)),
        "counts": counts,
        "http_status": int(result.get("http_status") or 200),
    }


def _latest_active_event(
    conn: sqlite3.Connection, namespace: str, article_id: str
) -> sqlite3.Row | None:
    """Latest valid generation event (the source of truth for generation)."""
    try:
        return conn.execute(
            "SELECT event_id, content_hash, hash_version, status FROM ingest_events"
            " WHERE namespace=? AND article_id=?"
            " AND status IN ('accepted','duplicate')"
            " ORDER BY rowid DESC LIMIT 1",
            (namespace, article_id),
        ).fetchone()
    except sqlite3.OperationalError:
        return None


def _event_superseded_reason(
    conn: sqlite3.Connection,
    namespace: str,
    ev: sqlite3.Row,
    article_id: str,
    content_hash: str,
    hash_version: str,
) -> str | None:
    """Reject compensating an ingest event replaced by a newer generation."""
    status = str(ev["status"] or "")
    if status == "superseded":
        return "event_superseded"
    if status in ("conflict", "rejected"):
        return "event_not_active"
    latest = _latest_active_event(conn, namespace, article_id)
    if latest is not None:
        lch = str(latest["content_hash"] or "")
        lhv = str(latest["hash_version"] or "")
        if (lch and lch != content_hash) or (lhv and lhv != hash_version):
            return "event_superseded"
        # Valid event is authoritative even while analyzed_articles is still
        # the previous generation marked refreshing.
        return None
    # No active event: only then fall back to a settled article projection.
    try:
        analyzed = conn.execute(
            "SELECT content_hash, hash_version, analysis_state FROM analyzed_articles"
            " WHERE article_id=?",
            (article_id,),
        ).fetchone()
    except sqlite3.OperationalError:
        analyzed = None
    if analyzed is not None and str(analyzed["analysis_state"] or "") != "refreshing":
        ach = str(analyzed["content_hash"] or "")
        ahv = str(analyzed["hash_version"] or "")
        if (ach and ach != content_hash) or (ahv and ahv != hash_version):
            return "event_superseded"
    return None



def _resolve_compensation_targets(
    conn: sqlite3.Connection,
    namespace: str,
    article_ids: list[str],
    event_ids: list[str],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    targets: list[dict[str, Any]] = []
    missing: list[dict[str, Any]] = []
    seen: set[tuple[str, str, str]] = set()

    def _add(article_id: str, content_hash: str | None, hash_version: str | None) -> None:
        if not (content_hash and hash_version):
            latest = _latest_active_event(conn, namespace, article_id)
            if latest is not None:
                content_hash = str(latest["content_hash"] or "")
                hash_version = str(latest["hash_version"] or "")
            else:
                try:
                    analyzed = conn.execute(
                        "SELECT content_hash, hash_version FROM analyzed_articles"
                        " WHERE article_id=?",
                        (article_id,),
                    ).fetchone()
                except sqlite3.OperationalError:
                    analyzed = None
                if analyzed is not None:
                    content_hash = str(analyzed["content_hash"] or "")
                    hash_version = str(analyzed["hash_version"] or "")
        if content_hash and hash_version:
            row = conn.execute(
                "SELECT * FROM analysis_article_inputs WHERE namespace=? AND article_id=?"
                " AND content_hash=? AND hash_version=?",
                (namespace, article_id, content_hash, hash_version),
            ).fetchone()
        else:
            # Legacy fallback only when neither events nor projection identify
            # a generation (updated_at/rowid never decide a current generation).
            row = conn.execute(
                "SELECT * FROM analysis_article_inputs WHERE namespace=? AND article_id=?"
                " ORDER BY updated_at DESC, rowid DESC LIMIT 1",
                (namespace, article_id),
            ).fetchone()
        if row is None:
            entry: dict[str, Any] = {"article_id": article_id, "reason": "input_missing"}
            if article_id not in {m.get("article_id") for m in missing}:
                missing.append(entry)
            return
        key = (article_id, str(row["content_hash"]), str(row["hash_version"]))
        if key in seen:
            return
        seen.add(key)
        targets.append(dict(row))

    for event_id in event_ids:
        ev = conn.execute(
            "SELECT article_id, content_hash, hash_version, status FROM ingest_events"
            " WHERE namespace=? AND event_id=?",
            (namespace, event_id),
        ).fetchone()
        if ev is None:
            missing.append({"event_id": event_id, "reason": "event_not_found"})
            continue
        aid = str(ev["article_id"])
        ch = str(ev["content_hash"])
        hv = str(ev["hash_version"])
        reason = _event_superseded_reason(conn, namespace, ev, aid, ch, hv)
        if reason:
            missing.append({"event_id": event_id, "article_id": aid, "reason": reason})
            continue
        _add(aid, ch, hv)
    for article_id in article_ids:
        _add(article_id, None, None)
    return targets, missing


def compensate_stages(
    conn: sqlite3.Connection,
    settings: Any,
    *,
    namespace: str,
    article_ids: list[str] | None = None,
    event_ids: list[str] | None = None,
    stages: list[str] | None = None,
    limit: int = 100,
    apply: bool = False,
    now: dt.datetime | None = None,
) -> dict[str, Any]:
    """Explicit single-item stage compensation (default dry-run).

    Selects only explicitly supplied article ids / event ids (bounded by limit),
    never scans or re-crawls the whole database. Succeeded/skipped stages are
    never rerun; a matching completed result is reused instead of paid again.
    Output never contains body/url/secret values.
    """
    try:
        ns = analysis_contract.validate_namespace(namespace)
    except ValueError as exc:
        raise ReconcileError(str(exc)) from exc
    try:
        if apply:
            namespace_guard.ensure_namespace_binding(conn, ns)
        else:
            namespace_guard.assert_bound_namespace(conn, ns)
    except namespace_guard.NamespaceBindingError as exc:
        raise ReconcileError(str(exc)) from exc
    aids = [str(x).strip() for x in (article_ids or []) if str(x).strip()]
    eids = [str(x).strip() for x in (event_ids or []) if str(x).strip()]
    if not aids and not eids:
        raise ReconcileError("补偿必须显式指定 --ids 或 --event-id（不自动全库重抓）")
    if int(limit) < 0:
        raise ReconcileError("limit 不能为负数")
    selected_stages = [str(s).strip() for s in (stages or []) if str(s).strip()]
    if not selected_stages:
        selected_stages = list(AUX_STAGES)
    for stage in selected_stages:
        if stage not in ALL_STAGES:
            raise ReconcileError(f"未知阶段: {stage}")
    now_dt = now or dt.datetime.now(dt.timezone.utc)
    if now_dt.tzinfo is None:
        now_dt = now_dt.replace(tzinfo=dt.timezone.utc)
    now_iso = analysis_contract.format_utc(now_dt)
    if apply and not conn.in_transaction:
        conn.execute("BEGIN IMMEDIATE")
    try:
        targets, missing = _resolve_compensation_targets(conn, ns, aids, eids)
        selected_targets = targets[: max(0, int(limit))]
        versions = ingest.stage_versions(settings)
        analysis_version = ingest.analysis_version_for(versions)
        ordered_stages = [s for s in ALL_STAGES if s in set(selected_stages)]
        items: list[dict[str, Any]] = []
        planned = 0
        written = 0
        run_id: int | None = None
        touched_runs: set[int] = set()

        def _resolve_stage_analysis_version(
            stage: str,
            *,
            aid: str,
            ch: str,
            hv: str,
            planned_versions: dict[str, str],
        ) -> tuple[str | None, str | None]:
            """Pick a dependency-consistent analysis_version or reject explicitly."""
            deps = stage_queue.STAGE_DEPENDENCIES.get(stage, ())
            if not deps:
                return analysis_version, None
            seen: set[str] = set()
            for dep in deps:
                if dep in planned_versions:
                    seen.add(planned_versions[dep])
                    continue
                dep_key = analysis_contract.stage_key_for(
                    namespace=ns,
                    article_id=aid,
                    content_hash=ch,
                    hash_version=hv,
                    stage=dep,
                    stage_version=versions[dep],
                )
                dep_row = conn.execute(
                    "SELECT status, error_category, analysis_version"
                    " FROM analysis_stage_runs WHERE stage_key=?",
                    (dep_key,),
                ).fetchone()
                if dep_row is None:
                    return None, f"dependency_missing:{dep}"
                dstatus = str(dep_row["status"] or "")
                dcat = str(dep_row["error_category"] or "")
                usable = (
                    (dstatus in ("succeeded", "skipped") and not (dstatus == "skipped" and dcat == "superseded"))
                    or dstatus in ("queued", "running", "retryable")
                )
                if not usable:
                    return None, f"dependency_not_ready:{dep}"
                seen.add(str(dep_row["analysis_version"] or ""))
            if len(seen) != 1:
                return None, "dependency_version_mismatch"
            return next(iter(seen)), None

        def _ensure_run() -> int:
            nonlocal run_id
            if run_id is None:
                run_id = db.create_analysis_run(
                    conn,
                    trigger="reconcile-compensate",
                    namespace=ns,
                    mode="reconcile",
                    analysis_version=analysis_version,
                    params={"source": "reconcile-compensate"},
                    status="queued",
                    now=now_iso,
                    commit=False,
                )
                touched_runs.add(run_id)
            return run_id

        for target in selected_targets:
            aid = str(target["article_id"])
            ch = str(target["content_hash"])
            hv = str(target["hash_version"])
            raw_parts = target.get("input_parts_json") or "{}"
            try:
                input_parts = json.loads(raw_parts)
            except (TypeError, ValueError):
                input_parts = {}
            if not isinstance(input_parts, dict):
                input_parts = {}
            planned_versions: dict[str, str] = {}
            for stage in ordered_stages:
                stage_ver = versions[stage]
                stage_hash = ingest.stage_input_hash(stage, input_parts, versions)
                stage_key = analysis_contract.stage_key_for(
                    namespace=ns,
                    article_id=aid,
                    content_hash=ch,
                    hash_version=hv,
                    stage=stage,
                    stage_version=stage_ver,
                )
                existing = conn.execute(
                    "SELECT status, error_category, analysis_run_id, result_ref, analysis_version"
                    " FROM analysis_stage_runs WHERE stage_key=?",
                    (stage_key,),
                ).fetchone()
                item: dict[str, Any] = {"article_id": aid, "stage": stage, "written": False}
                if existing is not None:
                    status = str(existing["status"])
                    category = str(existing["error_category"] or "")
                    superseded_skip = status == "skipped" and category == "superseded"
                    if status in ("succeeded", "skipped") and not superseded_skip:
                        planned_versions[stage] = str(
                            existing["analysis_version"] or analysis_version
                        )
                        item.update(action="skip", reason="already_complete", status=status)
                        items.append(item)
                        continue
                    if status in ("queued", "running", "retryable"):
                        planned_versions[stage] = str(
                            existing["analysis_version"] or analysis_version
                        )
                        item.update(action="skip", reason="already_pending", status=status)
                        items.append(item)
                        continue
                    target_av, dep_error = _resolve_stage_analysis_version(
                        stage, aid=aid, ch=ch, hv=hv, planned_versions=planned_versions
                    )
                    if dep_error or target_av is None:
                        item.update(action="reject", reason=dep_error or "dependency_missing")
                        items.append(item)
                        continue
                    planned += 1
                    planned_versions[stage] = target_av
                    item.update(action="requeue", reason=f"stage_{status}", status=status)
                    if apply:
                        comp_run = _ensure_run()
                        old_run = existing["analysis_run_id"]
                        link_run = comp_run
                        if old_run is not None:
                            run_row = conn.execute(
                                "SELECT status FROM analysis_runs WHERE id=?", (int(old_run),)
                            ).fetchone()
                            if run_row is not None and str(run_row["status"]) in ("queued", "running"):
                                link_run = int(old_run)
                        cur = conn.execute(
                            "UPDATE analysis_stage_runs SET status='queued', error_category=NULL,"
                            " error_summary='', result_ref=NULL, engine=NULL, model=NULL,"
                            " prompt_version=NULL, fallback_reason='', degraded=0,"
                            " lease_owner=NULL, lease_until=NULL, lease_epoch=lease_epoch+1,"
                            " next_attempt_at=NULL, retry_after_at=NULL, finished_at=NULL,"
                            " retry_count=0, budget_deferrals=0, updated_at=?, queued_at=?,"
                            " analysis_version=?, analysis_run_id=?"
                            " WHERE stage_key=? AND status=?",
                            (now_iso, now_iso, target_av, int(link_run), stage_key, status),
                        )
                        item["written"] = cur.rowcount > 0
                        item["run_id"] = int(link_run)
                        if cur.rowcount > 0:
                            written += 1
                            touched_runs.add(int(link_run))
                    items.append(item)
                    continue
                target_av, dep_error = _resolve_stage_analysis_version(
                    stage, aid=aid, ch=ch, hv=hv, planned_versions=planned_versions
                )
                if dep_error or target_av is None:
                    item.update(action="reject", reason=dep_error or "dependency_missing")
                    items.append(item)
                    continue
                planned_versions[stage] = target_av
                candidates = conn.execute(
                    "SELECT stage_key, status, engine, model, prompt_version, result_ref, degraded"
                    " FROM analysis_stage_runs WHERE namespace=? AND article_id=? AND stage=?"
                    " AND stage_version=? AND stage_input_hash=?"
                    " AND status IN ('succeeded','skipped') AND stage_key<>?"
                    " AND NOT (status='skipped' AND COALESCE(error_category,'')='superseded')"
                    " ORDER BY CASE status WHEN 'succeeded' THEN 0 ELSE 1 END, updated_at DESC LIMIT 20",
                    (ns, aid, stage, stage_ver, stage_hash, stage_key),
                ).fetchall()
                candidate = None
                candidate_ref: str | None = None
                for cand in candidates:
                    if str(cand["status"]) == "succeeded":
                        candidate_ref = ingest._resolve_result_key(
                            conn,
                            str(cand["stage_key"]),
                            str(cand["result_ref"]) if cand["result_ref"] else None,
                            allow_empty=(stage == "embedding"),
                        )
                        if candidate_ref is None and stage != "embedding":
                            continue
                    else:
                        candidate_ref = (
                            str(cand["result_ref"]) if cand["result_ref"] else None
                        )
                    candidate = cand
                    break
                planned += 1
                if candidate is not None:
                    item.update(action="reuse", reason="matching_stage_result", reused=True)
                    if apply:
                        comp_run = _ensure_run()
                        reused_status = "succeeded" if str(candidate["status"]) == "succeeded" else "skipped"
                        cur = conn.execute(
                            "INSERT OR IGNORE INTO analysis_stage_runs (stage_key, namespace,"
                            " article_id, content_hash, hash_version, input_parts_json, stage,"
                            " stage_version, analysis_version, stage_input_hash, status, attempt,"
                            " engine, model, prompt_version, result_ref, analysis_run_id, trace_id,"
                            " finished_at, updated_at, created_at, queued_at, reuse_of, degraded,"
                            " fallback_reason, duration_ms)"
                            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            (
                                stage_key, ns, aid, ch, hv, raw_parts, stage, stage_ver,
                                target_av, stage_hash, reused_status, 0, "cache",
                                str(candidate["model"] or ""), str(candidate["prompt_version"] or ""),
                                candidate_ref, comp_run, None, now_iso, now_iso,
                                now_iso, now_iso, str(candidate["stage_key"]),
                                int(candidate["degraded"] or 0), "stage_reuse", 0,
                            ),
                        )
                        item["written"] = cur.rowcount > 0
                        item["run_id"] = comp_run
                        if cur.rowcount > 0:
                            written += 1
                    items.append(item)
                    continue
                item.update(action="enqueue", reason="stage_missing")
                if apply:
                    comp_run = _ensure_run()
                    cur = conn.execute(
                        "INSERT OR IGNORE INTO analysis_stage_runs (stage_key, namespace,"
                        " article_id, content_hash, hash_version, input_parts_json, stage,"
                        " stage_version, analysis_version, stage_input_hash, status, attempt,"
                        " analysis_run_id, trace_id, updated_at, created_at, queued_at)"
                        " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            stage_key, ns, aid, ch, hv, raw_parts, stage, stage_ver,
                            target_av, stage_hash, "queued", 0, comp_run, None,
                            now_iso, now_iso, now_iso,
                        ),
                    )
                    item["written"] = cur.rowcount > 0
                    item["run_id"] = comp_run
                    if cur.rowcount > 0:
                        written += 1
                items.append(item)
        if apply:
            for rid in sorted(touched_runs):
                stage_queue.refresh_run_status(conn, rid, now=now_dt)
            conn.commit()
        return {
            "dry_run": not apply,
            "apply": bool(apply),
            "namespace": ns,
            "stages": selected_stages,
            "limit": int(limit),
            "targets": len(selected_targets),
            "planned": planned,
            "written": written,
            "items": items,
            "missing": missing,
            "run_id": run_id,
        }
    except BaseException:
        if apply and conn.in_transaction:
            conn.rollback()
        raise


def run_reconcile(
    *,
    insight_db: Path,
    settings: Any,
    namespace: str,
    from_dt: dt.datetime,
    to_dt: dt.datetime,
    crawler_db: Path | None = None,
    crawler_url: str | None = None,
    source: str | None = None,
    include_legacy: bool = False,
    stale_minutes: int = 60,
    max_enqueue: int = 100,
    apply: bool = False,
    now: dt.datetime | None = None,
    crawler_tz: str = "Asia/Shanghai",
) -> dict[str, Any]:
    try:
        ns = analysis_contract.validate_namespace(namespace)
    except ValueError as exc:
        raise ReconcileError(str(exc)) from exc
    if stale_minutes <= 0:
        raise ReconcileError("stale_minutes 必须大于 0")
    if max_enqueue < 0:
        raise ReconcileError("max_enqueue 不能为负数")
    if (crawler_db is None) == (crawler_url is None):
        raise ReconcileError("必须且只能指定 --crawler-db 或 --crawler-url 之一")
    if analysis_contract.resolve_timezone(crawler_tz) is None:
        raise ReconcileError(f"未知 crawler 时区: {crawler_tz}")
    now_dt = now or dt.datetime.now(dt.timezone.utc)
    if now_dt.tzinfo is None:
        now_dt = now_dt.replace(tzinfo=dt.timezone.utc)
    if from_dt.tzinfo is None:
        from_dt = from_dt.replace(tzinfo=dt.timezone.utc)
    if to_dt.tzinfo is None:
        to_dt = to_dt.replace(tzinfo=dt.timezone.utc)
    if from_dt >= to_dt:
        raise ReconcileError("时间窗无效：from 必须早于 to")
    started_at = analysis_contract.format_utc(now_dt)
    if crawler_db is not None:
        crawler_data = load_crawler_db(
            Path(crawler_db),
            namespace=ns,
            from_dt=from_dt,
            to_dt=to_dt,
            source=source,
            stale_minutes=stale_minutes,
            now_dt=now_dt,
            crawler_tz=crawler_tz,
        )
    else:
        crawler_data = load_crawler_api(
            str(crawler_url),
            namespace=ns,
            from_dt=from_dt,
            to_dt=to_dt,
            source=source,
            settings=settings,
            crawler_tz=crawler_tz,
        )
    insight_path = Path(insight_db)
    if not insight_path.exists():
        raise ReconcileError("insight 数据库不存在")
    conn: sqlite3.Connection | None = None
    try:
        if apply:
            conn = db.connect(insight_path, busy_timeout_ms=5000)
        else:
            conn = _ro_connect(insight_path)
        _require_insight_schema(conn)
        try:
            if apply:
                namespace_guard.ensure_namespace_binding(conn, ns)
            else:
                namespace_guard.assert_bound_namespace(conn, ns)
        except namespace_guard.NamespaceBindingError as exc:
            raise ReconcileError(str(exc)) from exc
        plan = build_plan(
            conn,
            settings,
            crawler_data,
            namespace=ns,
            include_legacy=include_legacy,
            stale_minutes=stale_minutes,
            now_dt=now_dt,
        )
        applied: dict[str, Any] = {}
        if apply:
            applied = apply_repairs(
                conn,
                settings,
                plan["repairs"],
                namespace=ns,
                max_enqueue=max_enqueue,
                now=now_dt,
            )
        # Do not return full event payloads (no article title/body/url).
        plan_public = {
            "categories": plan["categories"],
            "totals": plan["totals"],
            "notes": plan["notes"],
            "current_analysis_version": plan["current_analysis_version"],
            "stage_counts": plan.get("stage_counts", {}),
        }
        return {
            "dry_run": not apply,
            "apply": bool(apply),
            "window": {
                "from": analysis_contract.format_utc(from_dt),
                "to": analysis_contract.format_utc(to_dt),
                "source": source,
                "namespace": ns,
                "crawler_tz": crawler_tz,
            },
            "crawler_source": crawler_data["source"],
            "crawler_rows": len(crawler_data["items"]),
            "categories": plan_public["categories"],
            "totals": plan_public["totals"],
            "notes": plan_public["notes"],
            "current_analysis_version": plan_public["current_analysis_version"],
            "stage_counts": plan_public["stage_counts"],
            "applied": applied,
            "started_at": started_at,
            "finished_at": analysis_contract.format_utc(),
        }
    except sqlite3.Error as exc:
        raise ReconcileError(f"读取/写入 insight 数据库失败: {type(exc).__name__}") from exc
    finally:
        if conn is not None:
            conn.close()


def _parse_window_bound(value: str, name: str) -> dt.datetime:
    parsed = analysis_contract.parse_utc(value)
    if parsed is None:
        raise ReconcileError(f"{name} 时间格式无效（支持 RFC3339 或 YYYY-MM-DD HH:MM:SS）")
    return parsed


def _format_table(report: dict[str, Any]) -> str:
    lines = [
        f"reconcile dry_run={report['dry_run']} crawler_source={report['crawler_source']} "
        f"window={report['window']['from']}..{report['window']['to']} rows={report['crawler_rows']}",
        f"totals findings={report['totals']['findings']} repairable={report['totals']['repairable']}",
    ]
    for name, cat in report["categories"].items():
        lines.append(f"  {name}: {cat['count']}")
    for stage, counts in (report.get("stage_counts") or {}).items():
        lines.append(f"  stage[{stage}]: {counts}")
    if report.get("applied"):
        ap = report["applied"]
        lines.append(
            "applied: selected={} events_created={} stages_created={} stages_reused={} replayed={} skipped_limit={}".format(
                ap.get("selected", 0), ap.get("events_created", 0), ap.get("stages_created", 0),
                ap.get("stages_reused", 0), ap.get("replayed", 0), ap.get("skipped_due_to_limit", 0),
            )
        )
    for note in report.get("notes", []):
        lines.append(f"  note: {note}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m app reconcile")
    parser.add_argument("--insight-db", default=None)
    parser.add_argument("--crawler-db", default=None)
    parser.add_argument("--crawler-url", default=None)
    parser.add_argument("--namespace", default=None)
    parser.add_argument("--source", default=None)
    parser.add_argument("--from", dest="from_", default=None)
    parser.add_argument("--to", default=None)
    parser.add_argument("--window-minutes", type=int, default=1440)
    parser.add_argument("--stale-minutes", type=int, default=60)
    parser.add_argument(
        "--crawler-tz", default=os.getenv("CRAWLER_TZ", "").strip() or "Asia/Shanghai"
    )
    parser.add_argument("--include-legacy", action="store_true")
    parser.add_argument("--max-enqueue", type=int, default=100)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--format", choices=("json", "table"), default="json")
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--fail-on-findings", action="store_true")
    parser.add_argument(
        "--compensate", action="store_true",
        help="单项阶段补偿（默认 dry-run）；需显式 --ids 或 --event-id",
    )
    parser.add_argument("--ids", default=None, help="逗号分隔的 article_id（补偿）")
    parser.add_argument("--event-id", action="append", default=None, help="ingest event_id，可重复")
    parser.add_argument("--stage", action="append", default=None, help="补偿阶段，可重复，默认 embedding")
    parser.add_argument("--limit", type=int, default=100, help="补偿最多处理的文章数（默认 100）")
    args = parser.parse_args(argv)
    try:
        if args.apply and args.dry_run:
            raise ReconcileError("--apply 与 --dry-run 不能同时指定")
        if args.window_minutes <= 0:
            raise ReconcileError("window_minutes 必须大于 0")
        if args.stale_minutes <= 0:
            raise ReconcileError("stale_minutes 必须大于 0")
        if args.max_enqueue < 0:
            raise ReconcileError("max_enqueue 不能为负数")
        settings = load_settings()
        namespace = analysis_contract.validate_namespace(
            args.namespace if args.namespace is not None else analysis_contract.configured_namespace()
        )
        now_dt = dt.datetime.now(dt.timezone.utc)
        if args.compensate:
            if args.limit < 0:
                raise ReconcileError("limit 不能为负数")
            insight_path = Path(args.insight_db) if args.insight_db else settings.db_path
            if not insight_path.exists():
                raise ReconcileError("insight 数据库不存在")
            ids = [x.strip() for x in (args.ids or "").split(",") if x.strip()]
            event_ids = [str(x).strip() for x in (args.event_id or []) if str(x).strip()]
            conn = None
            try:
                if args.apply:
                    conn = db.connect(insight_path, busy_timeout_ms=5000)
                else:
                    conn = _ro_connect(insight_path)
                _require_insight_schema(conn)
                report = compensate_stages(
                    conn,
                    settings,
                    namespace=namespace,
                    article_ids=ids,
                    event_ids=event_ids,
                    stages=args.stage,
                    limit=args.limit,
                    apply=args.apply,
                    now=now_dt,
                )
            except sqlite3.Error as exc:
                raise ReconcileError(
                    f"读取/写入 insight 数据库失败: {type(exc).__name__}"
                ) from exc
            finally:
                if conn is not None:
                    conn.close()
            print(json.dumps(report, ensure_ascii=False, sort_keys=True))
            if args.fail_on_findings and report["planned"] > 0:
                return 1
            return 0
        if args.from_ or args.to:
            to_dt = _parse_window_bound(args.to, "--to") if args.to else now_dt
            from_dt = (
                _parse_window_bound(args.from_, "--from")
                if args.from_
                else to_dt - dt.timedelta(minutes=args.window_minutes)
            )
        else:
            to_dt = now_dt
            from_dt = now_dt - dt.timedelta(minutes=args.window_minutes)
        report = run_reconcile(
            insight_db=Path(args.insight_db) if args.insight_db else settings.db_path,
            settings=settings,
            namespace=namespace,
            from_dt=from_dt,
            to_dt=to_dt,
            crawler_db=Path(args.crawler_db) if args.crawler_db else None,
            crawler_url=args.crawler_url,
            source=args.source,
            include_legacy=args.include_legacy,
            stale_minutes=args.stale_minutes,
            max_enqueue=args.max_enqueue,
            apply=args.apply,
            now=now_dt,
            crawler_tz=args.crawler_tz,
        )
    except (ReconcileError, ValueError) as exc:
        print(json.dumps({"error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 2
    out_format = "json" if args.json else args.format
    if out_format == "table":
        print(_format_table(report))
    else:
        print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    if args.fail_on_findings and report["totals"]["findings"] > 0:
        return 1
    return 0
