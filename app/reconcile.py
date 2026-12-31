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

from app import analysis_contract, db, ingest
from app.settings import load_settings

SAMPLE_LIMIT = 20
REQUIRED_STAGES = ingest.STAGES_REQUIRED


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
            "queued_stale", "outbox_backlog", "orphan", "legacy",
        )
    }
    repairs: list[dict[str, Any]] = []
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
        for stage in REQUIRED_STAGES:
            target_version = versions[stage]
            matches = [
                r for r in candidates_by_stage
                if r["stage"] == stage
                and r["stage_version"] == target_version
                and not (r["status"] == "skipped" and r["error_category"] == "superseded")
            ]
            if not matches:
                missing_stages.append(stage)
                continue
            latest = max(matches, key=lambda r: r["updated_at"])
            stages[stage] = latest["status"]
            if latest["status"] not in ("succeeded", "skipped"):
                incomplete_stages.append(stage)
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
