"""WP1 read-only data visibility reconciliation (crawler <-> insight).

Read-only by construction: opens both SQLite files with ``mode=ro`` +
``PRAGMA query_only=ON``, never initializes/migrates, never writes, never makes
network calls. Output contains aggregate counts and masked IDs only (never
titles, bodies, URLs, error text, payloads or secrets).
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sqlite3
import sys
from collections import Counter
from pathlib import Path
from typing import Any
from urllib.parse import quote

from app import analysis_contract
from app.settings import load_settings


class ReconcileHealthError(RuntimeError):
    pass


def _ro_connect(path: Path) -> sqlite3.Connection:
    resolved = Path(path).resolve()
    if not resolved.exists():
        raise ReconcileHealthError(f"数据库不存在: {resolved.name}")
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


def _columns(conn: sqlite3.Connection, table: str) -> set[str]:
    try:
        return {str(row["name"]) for row in conn.execute(f"PRAGMA table_info({table})")}
    except sqlite3.Error:
        return set()


def _mask(value: Any) -> str:
    text = str(value or "")
    if not text:
        return ""
    return text[:8] + "…" if len(text) > 8 else text


def _masked(ids: Any, limit: int) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for raw in sorted({str(x) for x in ids if x}):
        masked = _mask(raw)
        if masked in seen:
            continue
        seen.add(masked)
        out.append(masked)
        if len(out) >= max(0, int(limit)):
            break
    return out


def _count_by(conn: sqlite3.Connection, table: str, column: str) -> dict[str, int]:
    try:
        return {
            str(row[0] if row[0] is not None else ""): int(row[1])
            for row in conn.execute(
                f"SELECT {column}, COUNT(*) FROM {table} GROUP BY {column}"
            )
        }
    except sqlite3.Error:
        return {}


def _parse_ts(value: Any) -> dt.datetime | None:
    if value in (None, ""):
        return None
    try:
        parsed = analysis_contract.parse_utc(str(value))
    except Exception:
        return None
    return parsed


def _age_seconds(value: Any, now: dt.datetime) -> int | None:
    parsed = _parse_ts(value)
    if parsed is None:
        return None
    return max(0, int((now - parsed).total_seconds()))


def _load_insight(conn: sqlite3.Connection, now: dt.datetime, sample_limit: int) -> dict[str, Any]:
    tables = _tables(conn)
    analyzed: dict[str, dict[str, Any]] = {}
    if "analyzed_articles" in tables:
        cols = _columns(conn, "analyzed_articles")
        select = ["article_id"]
        for name in ("category", "analyzed_at", "analysis_state", "content_hash"):
            select.append(name if name in cols else f"NULL AS {name}")
        try:
            for row in conn.execute(
                "SELECT " + ", ".join(select) + " FROM analyzed_articles"
            ):
                aid = str(row["article_id"] or "")
                if aid:
                    analyzed[aid] = {
                        "category": str(row["category"] or "unknown"),
                        "analyzed_at": row["analyzed_at"],
                        "analysis_state": str(row["analysis_state"] or ""),
                        "content_hash": str(row["content_hash"] or ""),
                    }
        except sqlite3.Error:
            analyzed = {}
    analyzed_ids = set(analyzed)
    embeddings: dict[str, dict[str, Any]] = {}
    if "article_embeddings" in tables:
        ecols = _columns(conn, "article_embeddings")
        select = ["article_id", "model"]
        for name in ("dim", "created_at"):
            select.append(name if name in ecols else f"NULL AS {name}")
        try:
            for row in conn.execute(
                "SELECT " + ", ".join(select) + " FROM article_embeddings"
            ):
                aid = str(row["article_id"] or "")
                if aid:
                    embeddings[aid] = {
                        "model": str(row["model"] or ""),
                        "dim": row["dim"],
                        "created_at": row["created_at"],
                    }
        except sqlite3.Error:
            embeddings = {}
    embedding_ids = set(embeddings)
    embedding_models = Counter(str(v["model"] or "") for v in embeddings.values())
    embedding_dims = Counter(str(v["dim"]) for v in embeddings.values())
    embedding_created = [v["created_at"] for v in embeddings.values() if v["created_at"]]
    latest_embedding_at = max((str(x) for x in embedding_created), default=None)
    missing_embedding_ids = analyzed_ids - embedding_ids
    missing_after_last_embedding = 0
    latest_embedding_dt = _parse_ts(latest_embedding_at)
    if latest_embedding_dt is not None:
        for aid in missing_embedding_ids:
            analyzed_dt = _parse_ts(analyzed[aid].get("analyzed_at"))
            if analyzed_dt is not None and analyzed_dt > latest_embedding_dt:
                missing_after_last_embedding += 1
    missing_analyzed_times = [
        str(analyzed[a]["analyzed_at"]) for a in missing_embedding_ids
        if analyzed[a].get("analyzed_at")
    ]
    missing_by_category = dict(sorted(Counter(
        str(analyzed[a]["category"] or "unknown") for a in missing_embedding_ids
    ).items()))
    # Projections (counts only; never read title/body/value/evidence columns).
    projection: dict[str, Any] = {}
    projection_ids: dict[str, set[str]] = {}
    for table in ("article_value_scores", "article_tags", "extractions"):
        if table not in tables:
            continue
        try:
            row = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
            projection[f"{table}_rows"] = int(row[0]) if row else 0
            ids = {
                str(r[0]) for r in conn.execute(f"SELECT DISTINCT article_id FROM {table}")
                if r[0]
            }
            projection_ids[table] = ids
            projection[f"analyzed_with_{table}"] = len(analyzed_ids & ids)
            projection[f"missing_embedding_with_{table}"] = len(missing_embedding_ids & ids)
        except sqlite3.Error:
            continue
    # Jobs: never select error/payload/result text.
    jobs: dict[str, Any] = {"total": 0, "by_status": {}, "latest": None}
    if "analysis_jobs" in tables:
        jcols = _columns(conn, "analysis_jobs")
        jobs["by_status"] = _count_by(conn, "analysis_jobs", "status")
        jobs["total"] = int(sum(jobs["by_status"].values()))
        select = ["id", "status", "created_at"]
        for name in (
            "started_at", "finished_at", "heartbeat_at", "retry_after_at",
            "error_category", "recovery_attempts", "last_recovery_at",
        ):
            select.append(name if name in jcols else f"NULL AS {name}")
        try:
            row = conn.execute(
                "SELECT " + ", ".join(select) + " FROM analysis_jobs"
                " ORDER BY created_at DESC, id DESC LIMIT 1"
            ).fetchone()
            if row is not None:
                latest: dict[str, Any] = {
                    "id_prefix": _mask(row["id"]),
                    "status": str(row["status"] or ""),
                    "error_category": str(row["error_category"] or ""),
                    "created_at": row["created_at"],
                    "started_at": row["started_at"],
                    "finished_at": row["finished_at"],
                    "heartbeat_at": row["heartbeat_at"],
                    "retry_after_at": row["retry_after_at"],
                    "retry_after_expired": None,
                    "recovery_attempts": int(row["recovery_attempts"] or 0),
                    "last_recovery_at": row["last_recovery_at"],
                    "paused": False,
                }
                retry_dt = _parse_ts(row["retry_after_at"])
                if retry_dt is not None:
                    latest["retry_after_expired"] = retry_dt <= now
                latest["paused"] = bool(
                    latest["status"] == "queued"
                    and (
                        latest["error_category"] in ("circuit_open", "budget")
                        # error is not selected; error_category is the safe signal.
                    )
                )
                jobs["latest"] = latest
        except sqlite3.Error:
            pass
    # Runs
    runs: dict[str, Any] = {"total": 0, "latest": None}
    if "runs" in tables:
        runs["total"] = int(conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0])
        rcols = _columns(conn, "runs")
        select = ["id"]
        for name in (
            "mode", "scanned", "analyzed", "skipped", "errors",
            "started_at", "finished_at", "error_category",
        ):
            select.append(name if name in rcols else f"NULL AS {name}")
        try:
            row = conn.execute(
                "SELECT " + ", ".join(select) + " FROM runs ORDER BY id DESC LIMIT 1"
            ).fetchone()
            if row is not None:
                runs["latest"] = {
                    "id": int(row["id"]),
                    "mode": row["mode"],
                    "scanned": row["scanned"],
                    "analyzed": row["analyzed"],
                    "skipped": row["skipped"],
                    "errors": row["errors"],
                    "started_at": row["started_at"],
                    "finished_at": row["finished_at"],
                    "error_category": str(row["error_category"] or ""),
                }
        except sqlite3.Error:
            pass
    ingest: dict[str, Any] = {"total": 0, "by_status": {}}
    if "ingest_events" in tables:
        ingest["by_status"] = _count_by(conn, "ingest_events", "status")
        ingest["total"] = int(conn.execute("SELECT COUNT(*) FROM ingest_events").fetchone()[0])
    analysis_runs: dict[str, Any] = {"total": 0, "by_status": {}}
    if "analysis_runs" in tables:
        analysis_runs["by_status"] = _count_by(conn, "analysis_runs", "status")
        analysis_runs["total"] = int(
            conn.execute("SELECT COUNT(*) FROM analysis_runs").fetchone()[0]
        )
    inputs_total = 0
    if "analysis_article_inputs" in tables:
        inputs_total = int(
            conn.execute("SELECT COUNT(*) FROM analysis_article_inputs").fetchone()[0]
        )
    stage_runs: dict[str, Any] = {
        "total": 0, "by_status": {}, "by_stage_status": {}, "distinct_articles": 0,
        "embedding_retryable": 0,
    }
    if "analysis_stage_runs" in tables:
        try:
            for row in conn.execute(
                "SELECT stage, status, COUNT(*) AS n FROM analysis_stage_runs"
                " GROUP BY stage, status"
            ):
                stage = str(row["stage"] or "unknown")
                status = str(row["status"] or "unknown")
                n = int(row["n"])
                stage_runs["by_stage_status"].setdefault(stage, {})[status] = n
                stage_runs["by_status"][status] = stage_runs["by_status"].get(status, 0) + n
                stage_runs["total"] += n
            stage_runs["distinct_articles"] = int(conn.execute(
                "SELECT COUNT(DISTINCT article_id) FROM analysis_stage_runs"
            ).fetchone()[0])
            stage_runs["embedding_retryable"] = int(
                stage_runs["by_stage_status"].get("embedding", {}).get("retryable", 0)
            )
        except sqlite3.Error:
            pass
    return {
        "analyzed_total": len(analyzed_ids),
        "analyzed_by_analysis_state": dict(sorted(Counter(
            v["analysis_state"] or "unknown" for v in analyzed.values()
        ).items())),
        "analyzed_by_category": dict(sorted(Counter(
            v["category"] or "unknown" for v in analyzed.values()
        ).items())),
        "embeddings": {
            "total": len(embedding_ids),
            "by_model": dict(sorted(embedding_models.items())),
            "by_dim": dict(sorted(embedding_dims.items())),
            "latest_created_at": latest_embedding_at,
        },
        "embedding_backlog": {
            "missing_total": len(missing_embedding_ids),
            "by_category": missing_by_category,
            "analyzed_after_last_embedding": missing_after_last_embedding,
            "analyzed_at_min": min(missing_analyzed_times) if missing_analyzed_times else None,
            "analyzed_at_max": max(missing_analyzed_times) if missing_analyzed_times else None,
        },
        "projections": projection,
        "analysis_jobs": jobs,
        "runs": runs,
        "ingest_events": ingest,
        "analysis_runs": analysis_runs,
        "analysis_article_inputs": inputs_total,
        "stage_runs": stage_runs,
        "_internal": {
            "analyzed": analyzed,
            "embedding_ids": embedding_ids,
            "missing_embedding_ids": missing_embedding_ids,
            "projection_ids": projection_ids,
        },
    }


def _load_crawler(conn: sqlite3.Connection, now: dt.datetime) -> dict[str, Any]:
    tables = _tables(conn)
    out: dict[str, Any] = {
        "available": False,
        "reason": "",
        "articles": {"total": 0, "by_status": {}, "ok_total": 0,
                     "ok_with_analysis_hash": 0, "ok_without_analysis_hash": 0,
                     "ok_updated_at_max": None},
        "outbox": {"available": False, "total": 0, "by_status": {}, "pending": 0,
                   "pending_by_change_kind": {}, "pending_attempts_zero": 0,
                   "seq_min": None, "seq_max": None, "oldest_pending_created_at": None,
                   "newest_pending_created_at": None, "oldest_pending_age_seconds": None},
        "_internal": {"ok_ids": set(), "outbox_pending_ids": set(),
                      "outbox_pending_rows": [], "outbox_all_ids": set()},
    }
    if "articles" not in tables:
        out["reason"] = "articles_table_missing"
        return out
    acols = _columns(conn, "articles")
    select = ["article_id"]
    for name in ("status", "analysis_hash", "updated_at"):
        select.append(name if name in acols else f"NULL AS {name}")
    ok_ids: set[str] = set()
    ok_with_hash = 0
    ok_without_hash = 0
    by_status: Counter[str] = Counter()
    updated_max: str | None = None
    try:
        for row in conn.execute("SELECT " + ", ".join(select) + " FROM articles"):
            aid = str(row["article_id"] or "")
            status = str(row["status"] or "")
            by_status[status] += 1
            if status != "ok" or not aid:
                continue
            ok_ids.add(aid)
            if str(row["analysis_hash"] or ""):
                ok_with_hash += 1
            else:
                ok_without_hash += 1
            updated = str(row["updated_at"] or "")
            if updated and (updated_max is None or updated > updated_max):
                updated_max = updated
        out["available"] = True
    except sqlite3.Error:
        out["reason"] = "articles_unreadable"
        return out
    out["articles"] = {
        "total": int(sum(by_status.values())),
        "by_status": dict(sorted(by_status.items())),
        "ok_total": len(ok_ids),
        "ok_with_analysis_hash": ok_with_hash,
        "ok_without_analysis_hash": ok_without_hash,
        "ok_updated_at_max": updated_max,
    }
    out["_internal"]["ok_ids"] = ok_ids
    if "article_outbox" in tables:
        ocols = _columns(conn, "article_outbox")
        select = ["seq"]
        for name in ("article_id", "status", "attempts", "change_kind",
                     "created_at", "updated_at", "content_hash", "hash_version"):
            select.append(name if name in ocols else f"NULL AS {name}")
        outbox = {
            "available": True, "total": 0, "by_status": {}, "pending": 0,
            "pending_by_change_kind": {}, "pending_attempts_zero": 0,
            "seq_min": None, "seq_max": None, "oldest_pending_created_at": None,
            "newest_pending_created_at": None, "oldest_pending_age_seconds": None,
        }
        pending_ids: set[str] = set()
        all_ids: set[str] = set()
        pending_rows: list[dict[str, Any]] = []
        seqs: list[int] = []
        pending_created: list[str] = []
        pending_kind: Counter[str] = Counter()
        by_status_outbox: Counter[str] = Counter()
        attempts_zero = 0
        try:
            order = "seq" if "seq" in ocols else "rowid"
            for row in conn.execute("SELECT " + ", ".join(select) + f" FROM article_outbox ORDER BY {order}"):
                seq = row["seq"]
                if seq is not None:
                    seqs.append(int(seq))
                aid = str(row["article_id"] or "")
                if aid:
                    all_ids.add(aid)
                status = str(row["status"] or "")
                by_status_outbox[status] += 1
                if status != "pending":
                    continue
                if aid:
                    pending_ids.add(aid)
                pending_kind[str(row["change_kind"] or "")] += 1
                if int(row["attempts"] or 0) == 0:
                    attempts_zero += 1
                created = str(row["created_at"] or "")
                if created:
                    pending_created.append(created)
                pending_rows.append({
                    "seq": seq, "article_id": aid,
                    "content_hash": str(row["content_hash"] or ""),
                    "hash_version": str(row["hash_version"] or ""),
                    "created_at": created,
                })
        except sqlite3.Error:
            outbox["available"] = False
        outbox.update({
            "total": int(sum(by_status_outbox.values())),
            "by_status": dict(sorted(by_status_outbox.items())),
            "pending": len(pending_rows),
            "pending_by_change_kind": dict(sorted(pending_kind.items())),
            "pending_attempts_zero": attempts_zero,
            "seq_min": min(seqs) if seqs else None,
            "seq_max": max(seqs) if seqs else None,
            "oldest_pending_created_at": min(pending_created) if pending_created else None,
            "newest_pending_created_at": max(pending_created) if pending_created else None,
            "oldest_pending_age_seconds": (
                _age_seconds(min(pending_created), now) if pending_created else None
            ),
        })
        out["outbox"] = outbox
        out["_internal"]["outbox_pending_ids"] = pending_ids
        out["_internal"]["outbox_pending_rows"] = pending_rows
        out["_internal"]["outbox_all_ids"] = all_ids
    else:
        out["outbox"]["available"] = False
        out["outbox"]["reason"] = "article_outbox_table_missing"
    return out


def collect_visibility_audit(
    insight_db: str | Path,
    crawler_db: str | Path | None = None,
    *,
    now: dt.datetime | None = None,
    sample_limit: int = 10,
) -> dict[str, Any]:
    current = now or dt.datetime.now(dt.timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=dt.timezone.utc)
    insight_path = Path(insight_db)
    ins_conn = _ro_connect(insight_path)
    try:
        insight = _load_insight(ins_conn, current, sample_limit)
    finally:
        ins_conn.close()
    crawler: dict[str, Any] = {
        "available": False, "reason": "not_provided",
        "articles": {"total": 0, "by_status": {}, "ok_total": 0,
                     "ok_with_analysis_hash": 0, "ok_without_analysis_hash": 0,
                     "ok_updated_at_max": None},
        "outbox": {"available": False, "total": 0, "by_status": {}, "pending": 0,
                   "pending_by_change_kind": {}, "pending_attempts_zero": 0,
                   "seq_min": None, "seq_max": None, "oldest_pending_created_at": None,
                   "newest_pending_created_at": None, "oldest_pending_age_seconds": None},
        "_internal": {"ok_ids": set(), "outbox_pending_ids": set(),
                      "outbox_pending_rows": [], "outbox_all_ids": set()},
    }
    if crawler_db is not None:
        crawl_conn = _ro_connect(Path(crawler_db))
        try:
            crawler = _load_crawler(crawl_conn, current)
        finally:
            crawl_conn.close()
    i_int = insight.pop("_internal")
    c_int = crawler.pop("_internal", {"ok_ids": set(), "outbox_pending_ids": set(),
                                      "outbox_pending_rows": [], "outbox_all_ids": set()})
    analyzed = i_int["analyzed"]
    analyzed_ids = set(analyzed)
    embedding_ids = i_int["embedding_ids"]
    missing_embedding_ids = i_int["missing_embedding_ids"]
    ok_ids = set(c_int.get("ok_ids") or set())
    outbox_pending_ids = set(c_int.get("outbox_pending_ids") or set())
    outbox_pending_rows = list(c_int.get("outbox_pending_rows") or [])
    crawler_ok_not_analyzed = ok_ids - analyzed_ids
    analyzed_not_crawler_ok = analyzed_ids - ok_ids
    outbox_pending_analyzed = outbox_pending_ids & analyzed_ids
    outbox_pending_not_analyzed = outbox_pending_ids - analyzed_ids
    outbox_pending_analyzed_no_embedding = outbox_pending_analyzed - embedding_ids
    hash_match = 0
    hash_mismatch = 0
    hash_unknown = 0
    for row in outbox_pending_rows:
        aid = str(row.get("article_id") or "")
        if aid not in analyzed_ids:
            continue
        out_hash = str(row.get("content_hash") or "")
        ins_hash = str(analyzed[aid].get("content_hash") or "")
        if not out_hash or not ins_hash:
            hash_unknown += 1
        elif out_hash == ins_hash:
            hash_match += 1
        else:
            hash_mismatch += 1
    latest_job = insight["analysis_jobs"].get("latest") or {}
    linkage: dict[str, Any] = {
        "crawler_ok_total": (
            crawler["articles"]["ok_total"] if crawler.get("available") else None
        ),
        "insight_analyzed_total": insight["analyzed_total"],
        "crawler_ok_not_in_insight": (
            len(crawler_ok_not_analyzed) if crawler.get("available") else None
        ),
        "insight_analyzed_not_in_crawler_ok": (
            len(analyzed_not_crawler_ok) if crawler.get("available") else None
        ),
        "outbox_total": (
            crawler["outbox"]["total"] if crawler.get("outbox", {}).get("available") else None
        ),
        "outbox_pending_total": (
            crawler["outbox"]["pending"] if crawler.get("outbox", {}).get("available") else None
        ),
        "outbox_pending_analyzed": (
            len(outbox_pending_analyzed) if crawler.get("available") else None
        ),
        "outbox_pending_not_analyzed": (
            len(outbox_pending_not_analyzed) if crawler.get("available") else None
        ),
        "outbox_pending_analyzed_without_embedding": (
            len(outbox_pending_analyzed_no_embedding) if crawler.get("available") else None
        ),
        "outbox_pending_analyzed_hash_match": hash_match if crawler.get("available") else None,
        "outbox_pending_analyzed_hash_mismatch": hash_mismatch if crawler.get("available") else None,
        "outbox_pending_analyzed_hash_unknown": hash_unknown if crawler.get("available") else None,
        "analyzed_without_embedding": len(missing_embedding_ids),
        "embedding_without_analyzed": len(embedding_ids - analyzed_ids),
        "missing_embedding_after_last_embedding": insight["embedding_backlog"].get(
            "analyzed_after_last_embedding", 0
        ),
        "missing_embedding_with_value_scores": (
            insight["projections"].get("missing_embedding_with_article_value_scores", 0)
        ),
        "analysis_job_paused": bool(latest_job.get("paused")),
        "analysis_job_retry_after_expired": latest_job.get("retry_after_expired"),
    }
    findings: list[dict[str, Any]] = []
    reasons: list[str] = []
    outbox_available = bool(crawler.get("outbox", {}).get("available"))
    outbox_pending = int(crawler["outbox"]["pending"]) if outbox_available else 0
    if outbox_pending > 0:
        findings.append({
            "code": "outbox_pending_unconsumed",
            "severity": "P0",
            "count": outbox_pending,
            "summary": (
                f"article_outbox 有 {outbox_pending} 条 pending，ingest_events="
                f"{insight['ingest_events']['total']}；已分析 {len(outbox_pending_analyzed)} 条、"
                f"未分析 {len(outbox_pending_not_analyzed)} 条"
            ),
            "sample_ids": _masked(outbox_pending_ids, sample_limit),
        })
        if insight["ingest_events"]["total"] == 0 or outbox_pending_not_analyzed:
            reasons.append(
                f"outbox_pending={outbox_pending} 未进入 insight（ingest_events="
                f"{insight['ingest_events']['total']}）；其中 "
                f"{len(outbox_pending_not_analyzed)} 条 ok 文章从未被分析（outbox drain 未消费）"
            )
    if crawler.get("available") and len(crawler_ok_not_analyzed) > 0:
        findings.append({
            "code": "crawler_ok_not_analyzed",
            "severity": "P0",
            "count": len(crawler_ok_not_analyzed),
            "summary": (
                f"crawler ok 文章 {len(ok_ids)} 篇，其中 {len(crawler_ok_not_analyzed)} 篇未进入 insight analyzed_articles"
            ),
            "sample_ids": _masked(crawler_ok_not_analyzed, sample_limit),
        })
        reasons.append(
            f"crawler_ok={len(ok_ids)} > insight_analyzed={len(analyzed_ids)}，缺 "
            f"{len(crawler_ok_not_analyzed)} 篇分析投影"
        )
    if missing_embedding_ids:
        findings.append({
            "code": "analyzed_embedding_missing",
            "severity": "P0",
            "count": len(missing_embedding_ids),
            "summary": (
                f"analyzed_articles={len(analyzed_ids)}，article_embeddings={len(embedding_ids)}，缺 "
                f"{len(missing_embedding_ids)} 条向量（按分类: "
                f"{json.dumps(insight['embedding_backlog']['by_category'], ensure_ascii=False)}）"
            ),
            "sample_ids": _masked(missing_embedding_ids, sample_limit),
        })
        if (
            latest_job.get("paused")
            and insight["embeddings"]["latest_created_at"]
            and insight["embedding_backlog"]["analyzed_after_last_embedding"] == len(missing_embedding_ids)
        ):
            reasons.append(
                f"analyzed_without_embedding={len(missing_embedding_ids)} 均在最后一条 embedding 写入（"
                f"{insight['embeddings']['latest_created_at']}）之后分析；最新分析 job 处于 "
                f"{latest_job.get('status')}/{latest_job.get('error_category')}（paused/circuit）"
                "，暂停分支未执行/未完成补嵌入"
            )
        else:
            reasons.append(
                f"analyzed_without_embedding={len(missing_embedding_ids)}（覆盖率缺口，需有界补嵌入）"
            )
    if latest_job.get("paused"):
        findings.append({
            "code": "analysis_job_paused",
            "severity": "P0",
            "count": 1,
            "summary": (
                f"最新分析 job {latest_job.get('id_prefix')} 状态 {latest_job.get('status')}/"
                f"{latest_job.get('error_category')}，retry_after_expired={latest_job.get('retry_after_expired')}"
            ),
            "sample_ids": [str(latest_job.get("id_prefix") or "")],
        })
        reasons.append(
            f"最新分析 job {latest_job.get('id_prefix')} 处于 {latest_job.get('status')}/"
            f"{latest_job.get('error_category')}（paused），retry_after_at="
            f"{latest_job.get('retry_after_at')} expired={latest_job.get('retry_after_expired')}，未自动恢复"
        )
    if hash_mismatch > 0:
        findings.append({
            "code": "outbox_pending_hash_mismatch",
            "severity": "P1",
            "count": hash_mismatch,
            "summary": f"pending outbox 与 analyzed_articles 的 content_hash 不一致 {hash_mismatch} 条",
            "sample_ids": [],
        })
    if insight["stage_runs"].get("embedding_retryable", 0) > 0:
        findings.append({
            "code": "stage_embedding_retryable",
            "severity": "P1",
            "count": int(insight["stage_runs"]["embedding_retryable"]),
            "summary": "analysis_stage_runs 中 embedding 阶段存在 retryable 行",
            "sample_ids": [],
        })
    if not findings:
        reasons.append("未发现 outbox/分析/向量可见性缺口")
    samples = {
        "missing_embedding_ids": _masked(missing_embedding_ids, sample_limit),
        "crawler_ok_not_analyzed_ids": _masked(crawler_ok_not_analyzed, sample_limit)
        if crawler.get("available") else [],
        "outbox_pending_ids": _masked(outbox_pending_ids, sample_limit)
        if outbox_available else [],
        "outbox_pending_analyzed_ids": _masked(outbox_pending_analyzed, sample_limit)
        if outbox_available else [],
        "outbox_pending_not_analyzed_ids": _masked(outbox_pending_not_analyzed, sample_limit)
        if outbox_available else [],
    }
    return {
        "schema_version": 1,
        "generated_at": analysis_contract.format_utc(current),
        "read_only": True,
        "insight_db": str(insight_path),
        "crawler_db": str(crawler_db) if crawler_db is not None else None,
        "crawler": crawler,
        "insight": insight,
        "linkage": linkage,
        "findings": findings,
        "reasons": reasons,
        "samples": samples,
    }


def _format_table(report: dict[str, Any]) -> str:
    lines = [
        f"generated_at: {report.get('generated_at')}  (read_only={report.get('read_only')})",
        f"findings: {len(report.get('findings') or [])}",
    ]
    for finding in report.get("findings") or []:
        lines.append(
            f"- [{finding['severity']}] {finding['code']}: {finding['count']} | {finding['summary']}"
        )
    lines.append("linkage:")
    for key, value in (report.get("linkage") or {}).items():
        lines.append(f"  {key}: {value}")
    lines.append("reasons:")
    for reason in report.get("reasons") or []:
        lines.append(f"  - {reason}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m app reconcile-health",
        description="Read-only crawler/insight visibility reconciliation (counts + masked IDs)",
    )
    parser.add_argument("--insight-db", default=None)
    parser.add_argument("--crawler-db", default=None)
    parser.add_argument("--sample", type=int, default=10)
    parser.add_argument("--format", choices=("json", "table"), default="json")
    parser.add_argument("--fail-on-findings", action="store_true")
    args = parser.parse_args(argv)
    insight_db = args.insight_db or str(load_settings().db_path)
    try:
        report = collect_visibility_audit(
            insight_db, args.crawler_db, sample_limit=args.sample
        )
    except Exception as exc:
        print(json.dumps({"error": type(exc).__name__, "message": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 2
    if args.format == "table":
        print(_format_table(report))
    else:
        print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    if args.fail_on_findings and report.get("findings"):
        return 1
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
