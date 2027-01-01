"""WP4 durable stage queue: transactional claim, lease heartbeat, fenced completion,
retry classification/backoff, reaper and run aggregation.

All functions run short SQLite transactions and never perform network/LLM I/O.
Timestamps for WP4 tables/columns are RFC3339 UTC with milliseconds `Z`.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import random
import sqlite3
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from app import analysis_contract, namespace_guard

LOG = logging.getLogger("news_insight.stage_queue")


def _iso(now: dt.datetime) -> str:
    return analysis_contract.format_utc(now)

def _parse_iso(value: Any) -> dt.datetime | None:
    return analysis_contract.parse_utc(value)

def _utc(now: dt.datetime | None = None) -> dt.datetime:
    current = now or dt.datetime.now(dt.timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=dt.timezone.utc)
    return current.astimezone(dt.timezone.utc)

def _is_busy_error(exc: BaseException) -> bool:
    message = str(exc).lower()
    return "locked" in message or "busy" in message

# Mirrors app.ingest._STAGE_DEPS (kept local so the queue has no import cycle).
STAGE_DEPENDENCIES: dict[str, tuple[str, ...]] = {
    "normalize": (),
    "classify": (),
    "relevance": ("classify",),
    "tags": ("classify",),
    "extract": ("classify", "tags"),
    "value": ("classify", "tags", "extract"),
    "embedding": (),
}

@dataclass(frozen=True)
class LeaseHandle:
    stage_key: str
    lease_epoch: int
    analysis_run_id: int | None = None

@dataclass(frozen=True)
class RetryConfig:
    max_attempts: int = 3
    retry_base_seconds: float = 2.0
    retry_max_seconds: float = 300.0
    retry_jitter: float = 0.2
    retry_after_max_seconds: float = 600.0
    budget_defer_base_seconds: float = 30.0
    budget_defer_max_seconds: float = 900.0
    budget_max_deferrals: int = 0
    circuit_cooldown_seconds: float = 30.0
    result_max_bytes: int = 65536

    @classmethod
    def from_settings(cls, settings: Any) -> RetryConfig:
        return cls(
            max_attempts=max(1, int(getattr(settings, "stage_max_attempts", 3))),
            retry_base_seconds=float(getattr(settings, "stage_retry_base_seconds", 2.0)),
            retry_max_seconds=float(getattr(settings, "stage_retry_max_seconds", 300.0)),
            retry_jitter=float(getattr(settings, "stage_retry_jitter", 0.2)),
            retry_after_max_seconds=float(getattr(settings, "stage_retry_after_max_seconds", 600.0)),
            budget_defer_base_seconds=float(getattr(settings, "stage_budget_defer_base_seconds", 30.0)),
            budget_defer_max_seconds=float(getattr(settings, "stage_budget_defer_max_seconds", 900.0)),
            budget_max_deferrals=int(getattr(settings, "stage_budget_max_deferrals", 0)),
            circuit_cooldown_seconds=float(getattr(settings, "llm_circuit_cooldown_seconds", 30.0)),
            result_max_bytes=int(getattr(settings, "stage_result_max_bytes", 65536)),
        )

DEFER_CATEGORIES = ("budget", "circuit_open", "kill_switch")
NON_RETRYABLE_CATEGORIES = (
    "schema_invalid",
    "input_invalid",
    "auth_config",
    "invalid_request",
    "dependency_failed",
    "result_too_large",
)


def _uniform(rng: Any, low: float, high: float) -> float:
    if rng is not None and hasattr(rng, "uniform"):
        return float(rng.uniform(low, high))
    return float(random.uniform(low, high))


def compute_backoff(
    retry_count: int,
    cfg: RetryConfig,
    *,
    retry_after_seconds: float | None = None,
    rng: Any = None,
) -> float:
    base = cfg.retry_base_seconds * (2 ** max(0, int(retry_count) - 1))
    delay = min(cfg.retry_max_seconds, base)
    if cfg.retry_jitter > 0:
        delay *= 1.0 + _uniform(rng, -cfg.retry_jitter, cfg.retry_jitter)
        delay = min(cfg.retry_max_seconds, delay)
    if retry_after_seconds is not None and retry_after_seconds >= 0:
        delay = max(delay, min(float(retry_after_seconds), cfg.retry_after_max_seconds))
    return max(0.1, float(delay))


def compute_defer_delay(deferrals: int, cfg: RetryConfig, *, kind: str, rng: Any = None) -> float:
    base = cfg.budget_defer_base_seconds
    if kind == "circuit_open":
        base = max(base, cfg.circuit_cooldown_seconds)
    if cfg.budget_max_deferrals > 0 and int(deferrals) > cfg.budget_max_deferrals:
        return max(0.1, float(cfg.budget_defer_max_seconds))
    delay = min(cfg.budget_defer_max_seconds, base * (2 ** max(0, int(deferrals) - 1)))
    if cfg.retry_jitter > 0:
        delay *= 1.0 + _uniform(rng, -cfg.retry_jitter, cfg.retry_jitter)
        delay = min(cfg.budget_defer_max_seconds, delay)
    return max(0.1, float(delay))


def _begin(conn: sqlite3.Connection) -> None:
    if conn.in_transaction:
        raise RuntimeError("stage_queue functions require a connection without an open transaction")
    conn.execute("BEGIN IMMEDIATE")


def _resolve_result_key(conn: sqlite3.Connection, stage_key: str, result_ref: str | None) -> str | None:
    key = result_ref or stage_key
    visited: set[str] = set()
    while key and key not in visited:
        visited.add(key)
        if conn.execute("SELECT 1 FROM analysis_stage_results WHERE stage_key = ?", (key,)).fetchone():
            return key
        row = conn.execute("SELECT result_ref FROM analysis_stage_runs WHERE stage_key = ?", (key,)).fetchone()
        nxt = str(row["result_ref"]) if row is not None and row["result_ref"] else ""
        if nxt and nxt != key:
            key = nxt
            continue
        break
    return None


def _dep_satisfied(status: str, error_category: str | None) -> bool:
    if status not in ("succeeded", "skipped"):
        return False
    if status == "skipped" and str(error_category or "") == "superseded":
        return False
    return True


def _cascade_dependents(conn: sqlite3.Connection, row: Any, now_iso: str) -> int:
    """Mark queued/retryable stages depending on failed stages in the same generation failed."""
    gen = (row["namespace"], row["article_id"], row["content_hash"], row["hash_version"], row["analysis_version"])
    rows = conn.execute(
        "SELECT stage_key, stage, status, error_category FROM analysis_stage_runs"
        " WHERE namespace=? AND article_id=? AND content_hash=? AND hash_version=?"
        " AND analysis_version=?",
        gen,
    ).fetchall()
    failed_stages = {str(r["stage"]) for r in rows if str(r["status"]) == "failed"}
    failed_stages.add(str(row["stage"]))
    total = 0
    changed = True
    while changed:
        changed = False
        for r in rows:
            status = str(r["status"])
            stage = str(r["stage"])
            if status not in ("queued", "retryable") or stage in failed_stages:
                continue
            deps = STAGE_DEPENDENCIES.get(stage, ())
            failed_dep = next((d for d in deps if d in failed_stages), None)
            if failed_dep is None:
                continue
            cur = conn.execute(
                "UPDATE analysis_stage_runs SET status='failed', error_category='dependency_failed',"
                " error_summary=?, lease_owner=NULL, lease_until=NULL, next_attempt_at=NULL,"
                " retry_after_at=NULL, finished_at=?, updated_at=?"
                " WHERE stage_key=? AND status IN ('queued','retryable')",
                (f"dependency:{failed_dep}"[:400], now_iso, now_iso, r["stage_key"]),
            )
            if cur.rowcount:
                total += int(cur.rowcount)
                failed_stages.add(stage)
                changed = True
    return total


def _job_old_now(now_dt: dt.datetime) -> str:
    return now_dt.strftime("%Y-%m-%d %H:%M:%S")


def _summarize_stage_rows(
    rows: list[Any], max_attempts: int = 3
) -> dict[str, Any]:
    counts = {k: 0 for k in ("queued", "running", "retryable", "succeeded", "failed", "skipped", "cancelled")}
    by_stage: dict[str, dict[str, int]] = {}
    max_retry = 0
    total_retries = 0
    provider_attempts = 0
    budget_deferrals = 0
    degraded = 0
    by_category: dict[str, int] = {}
    next_retry_at: str | None = None
    for raw in rows:
        row = dict(raw)
        status = str(row.get("status") or "unknown")
        stage = str(row.get("stage") or "unknown")
        counts[status] = counts.get(status, 0) + 1
        stage_bucket = by_stage.setdefault(
            stage,
            {"total": 0, "queued": 0, "running": 0, "retryable": 0, "succeeded": 0, "failed": 0, "skipped": 0},
        )
        stage_bucket["total"] += 1
        stage_bucket[status] = stage_bucket.get(status, 0) + 1
        retry_count = int(row.get("retry_count") or 0)
        max_retry = max(max_retry, retry_count)
        total_retries += retry_count
        provider_attempts += int(row.get("provider_attempts") or 0)
        budget_deferrals += int(row.get("budget_deferrals") or 0)
        degraded += int(row.get("degraded") or 0)
        category = str(row.get("error_category") or "")
        if category:
            by_category[category] = by_category.get(category, 0) + 1
        nxt = row.get("next_attempt_at")
        if status in ("queued", "retryable") and nxt and (next_retry_at is None or str(nxt) < next_retry_at):
            next_retry_at = str(nxt)
    total = len(rows)
    completed = counts["succeeded"] + counts["skipped"]
    percent = round(completed * 100.0 / total, 1) if total else 0.0
    progress = {
        "total": total,
        "succeeded": counts["succeeded"],
        "running": counts["running"],
        "queued": counts["queued"],
        "retryable": counts["retryable"],
        "failed": counts["failed"],
        "skipped": counts["skipped"],
        "cancelled": counts.get("cancelled", 0),
        "percent": percent,
        "by_stage": by_stage,
    }
    attempts = {
        "max_attempts": int(max_attempts),
        "max_retry_count": max_retry,
        "total_retries": total_retries,
        "provider_attempts": provider_attempts,
        "budget_deferrals": budget_deferrals,
        "by_category": by_category,
    }
    return {
        "total": total,
        "progress": progress,
        "attempts": attempts,
        "degraded": degraded,
        "retry_after_at": next_retry_at,
    }


def load_run_progress_many(
    conn: sqlite3.Connection, run_ids: list[int], *, max_attempts: int = 3
) -> dict[int, dict[str, Any]]:
    """Batch-aggregate stage progress for many analysis_runs ids with one IN query."""
    ids = [int(run_id) for run_id in dict.fromkeys(run_ids) if run_id is not None]
    if not ids:
        return {}
    grouped: dict[int, list[Any]] = {run_id: [] for run_id in ids}
    placeholders = ",".join("?" for _ in ids)
    rows = conn.execute(
        "SELECT analysis_run_id, stage, status, retry_count, provider_attempts,"
        " budget_deferrals, error_category, degraded, next_attempt_at"
        f" FROM analysis_stage_runs WHERE analysis_run_id IN ({placeholders})",
        tuple(ids),
    ).fetchall()
    for row in rows:
        run_id = row["analysis_run_id"]
        if run_id is not None and int(run_id) in grouped:
            grouped[int(run_id)].append(row)
    return {
        run_id: _summarize_stage_rows(grouped[run_id], max_attempts)
        for run_id in ids
    }


def load_run_progress(
    conn: sqlite3.Connection, run_id: int, *, max_attempts: int = 3
) -> dict[str, Any]:
    """Aggregate stage progress / attempts for one analysis_runs row."""
    return load_run_progress_many(conn, [int(run_id)], max_attempts=max_attempts)[int(run_id)]


def _refresh_run_status(conn: sqlite3.Connection, run_id: int | None, now_iso: str, now_dt: dt.datetime) -> None:
    if run_id is None:
        return
    run = conn.execute("SELECT * FROM analysis_runs WHERE id = ?", (int(run_id),)).fetchone()
    if run is None:
        return
    rows = conn.execute(
        "SELECT stage, status, next_attempt_at, error_category, error_summary, degraded"
        " FROM analysis_stage_runs WHERE analysis_run_id = ?",
        (int(run_id),),
    ).fetchall()
    if not rows:
        if str(run["status"]) == "running" and run["lease_until"] and str(run["lease_until"]) < now_iso:
            conn.execute(
                "UPDATE analysis_runs SET status='aborted', finished_at=?, error_category='lease_expired',"
                " error_summary='run lease expired', lease_owner=NULL, lease_until=NULL, updated_at=?"
                " WHERE id=? AND status='running'",
                (now_iso, now_iso, int(run_id)),
            )
        return
    counts = {k: 0 for k in ("queued", "running", "retryable", "succeeded", "failed", "skipped", "cancelled")}
    for r in rows:
        counts[str(r["status"])] = counts.get(str(r["status"]), 0) + 1
    superseded = sum(
        1
        for r in rows
        if str(r["status"]) == "skipped" and str(r["error_category"] or "") == "superseded"
    )
    effective_skipped = counts["skipped"] - superseded
    active = counts["queued"] + counts["running"] + counts["retryable"]
    degraded = 1 if any(int(r["degraded"] or 0) for r in rows) else 0
    final_error_category: str | None = None
    if active:
        if counts["running"] > 0:
            status = "running"
        else:
            status = "queued"
        next_at = None
        error_category = None
        error_summary = ""
        retry_rows = [r for r in rows if str(r["status"]) in ("queued", "retryable")]
        for r in retry_rows:
            nxt = r["next_attempt_at"]
            if nxt and (next_at is None or str(nxt) < next_at):
                next_at = str(nxt)
        if status == "queued":
            for r in retry_rows:
                if str(r["error_category"] or ""):
                    error_category = str(r["error_category"])
                    error_summary = str(r["error_summary"] or "")[:400]
                    break
        conn.execute(
            "UPDATE analysis_runs SET status=?, heartbeat_at=?, error_category=?,"
            " error_summary=?, retry_after_at=?, finished_at=NULL, lease_owner=NULL, lease_until=NULL,"
            " started_at=CASE WHEN ?='running' THEN COALESCE(started_at, ?) ELSE started_at END,"
            " updated_at=? WHERE id=?",
            (status, now_iso, error_category, error_summary, next_at, status, now_iso, now_iso, int(run_id)),
        )
        final_status = status
        final_error = error_summary
        final_error_category = error_category
    else:
        completed = counts["succeeded"] + effective_skipped
        final_error = ""
        cancelled_count = counts.get("cancelled", 0)
        if counts["failed"] > 0:
            final_status = "failed" if completed == 0 else "partial"
            first_failed = next((r for r in rows if str(r["status"]) == "failed"), None)
            if first_failed is not None:
                final_error_category = str(first_failed["error_category"] or "stage_failed")
                final_error = str(first_failed["error_summary"] or "")[:400]
        elif cancelled_count > 0:
            final_status = "cancelled"
            final_error_category = "cancelled"
            final_error = "job_cancelled"
        elif superseded > 0:
            final_status = "cancelled"
            final_error_category = "superseded"
            final_error = "superseded_by_newer_generation"
        else:
            final_status = "succeeded"
        conn.execute(
            "UPDATE analysis_runs SET status=?, finished_at=COALESCE(finished_at, ?), error_category=?, error_summary=?,"
            " retry_after_at=NULL, lease_owner=NULL, lease_until=NULL, updated_at=?,"
            " started_at=COALESCE(started_at, ?) WHERE id=?",
            (final_status, now_iso, final_error_category, final_error, now_iso, now_iso, int(run_id)),
        )
    _sync_linked_job(
        conn, run, final_status, now_iso, now_dt, final_error, counts, degraded,
        final_error_category,
    )


def _row_get(row: Any, key: str, default: Any = None) -> Any:
    try:
        return row[key]
    except (KeyError, IndexError):
        return default


def link_job_run(
    conn: sqlite3.Connection, job_id: str | None, run_id: int | None,
    now_iso: str | None = None,
) -> None:
    """Record that a job depends on stages owned by this run (idempotent)."""
    if job_id is None or run_id is None:
        return
    conn.execute(
        "INSERT OR IGNORE INTO analysis_job_runs (job_id, analysis_run_id, created_at)"
        " VALUES (?,?,?)",
        (str(job_id), int(run_id), now_iso or analysis_contract.format_utc()),
    )


def job_run_ids(
    conn: sqlite3.Connection, job_id: str, primary_run_id: int | None = None
) -> list[int]:
    ids: set[int] = set()
    if primary_run_id is not None:
        try:
            ids.add(int(primary_run_id))
        except (TypeError, ValueError):
            pass
    try:
        rows = conn.execute(
            "SELECT analysis_run_id FROM analysis_job_runs WHERE job_id = ?",
            (str(job_id),),
        ).fetchall()
        for row in rows:
            if row[0] is not None:
                ids.add(int(row[0]))
    except sqlite3.OperationalError:
        pass
    return sorted(ids)


def linked_job_ids_for_run(conn: sqlite3.Connection, run_id: int) -> list[str]:
    try:
        rows = conn.execute(
            "SELECT id FROM analysis_jobs WHERE analysis_run_id=?"
            " UNION SELECT job_id FROM analysis_job_runs WHERE analysis_run_id=?"
            " ORDER BY 1",
            (int(run_id), int(run_id)),
        ).fetchall()
    except sqlite3.OperationalError:
        rows = conn.execute(
            "SELECT id FROM analysis_jobs WHERE analysis_run_id=? ORDER BY id",
            (int(run_id),),
        ).fetchall()
    return [str(row[0]) for row in rows if row[0]]


def _enqueue_incomplete_for_run(conn: sqlite3.Connection, run_id: int) -> bool:
    try:
        row = conn.execute(
            "SELECT 1 FROM analysis_jobs j WHERE j.status IN ('queued','running')"
            " AND COALESCE(j.enqueue_complete, 1) = 0 AND (j.analysis_run_id=?"
            " OR EXISTS (SELECT 1 FROM analysis_job_runs l"
            "   WHERE l.job_id=j.id AND l.analysis_run_id=?)) LIMIT 1",
            (int(run_id), int(run_id)),
        ).fetchone()
    except sqlite3.OperationalError:
        return False
    return row is not None


def _sync_linked_job(
    conn: sqlite3.Connection,
    run: Any,
    run_status: str,
    now_iso: str,
    now_dt: dt.datetime,
    error_summary: str,
    counts: dict[str, int],
    degraded: int,
    linked_error_category: str | None = None,
) -> None:
    """Project terminal/active run state onto every job linked to this run.

    A job may depend on stages spread across multiple runs (reused generations);
    aggregate all linked runs and defer terminal states until enqueue completes.
    """
    run_pk = _row_get(run, "id")
    if run_pk is not None:
        job_ids = linked_job_ids_for_run(conn, int(run_pk))
    else:
        primary_job = str(_row_get(run, "job_id", "") or "")
        job_ids = [primary_job] if primary_job else []
    for job_id in job_ids:
        job = conn.execute(
            "SELECT * FROM analysis_jobs WHERE id = ?", (job_id,)
        ).fetchone()
        if job is None:
            continue
        current_status = str(job["status"] or "")
        if current_status in ("succeeded", "failed", "cancelled"):
            continue
        primary_run = job["analysis_run_id"] if "analysis_run_id" in job.keys() else None
        run_ids = job_run_ids(conn, job_id, primary_run)
        if run_pk is not None and int(run_pk) not in run_ids:
            run_ids.append(int(run_pk))
        run_rows: list[Any] = []
        if run_ids:
            placeholders = ",".join("?" for _ in run_ids)
            run_rows = conn.execute(
                f"SELECT * FROM analysis_runs WHERE id IN ({placeholders}) ORDER BY id",
                tuple(run_ids),
            ).fetchall()
        usable = [
            r for r in run_rows
            if not (
                str(r["status"] or "") == "aborted"
                and str(r["error_category"] or "") == "merged_into_job_run"
            )
        ]
        if not usable:
            usable = list(run_rows) or [run]
        statuses = [str(r["status"] or "") for r in usable]
        active = [r for r in usable if str(r["status"] or "") in ("queued", "running")]
        run_partial = any(s == "partial" for s in statuses)
        job_error_category: str | None = None
        job_error_summary = ""
        if active:
            job_status = "running" if any(s == "running" for s in statuses) else "queued"
            for r in usable:
                cat = str(r["error_category"] or "")
                if str(r["status"] or "") == "queued" and cat in (
                    "circuit_open", "budget", "kill_switch"
                ):
                    job_error_category = cat
                    job_error_summary = str(r["error_summary"] or "")
                    break
            if job_error_category is None and str(linked_error_category or "") in (
                "circuit_open", "budget", "kill_switch"
            ):
                job_error_category = str(linked_error_category)
                job_error_summary = str(error_summary or "")
        else:
            if any(s in ("failed", "aborted") for s in statuses):
                job_status = "failed"
                first = next(
                    r for r in usable if str(r["status"] or "") in ("failed", "aborted")
                )
                job_error_category = str(first["error_category"] or "stage_failed")
                job_error_summary = str(first["error_summary"] or "")[:400]
            elif any(s == "cancelled" for s in statuses):
                job_status = "cancelled"
                job_error_category = "cancelled"
                job_error_summary = "job_cancelled"
            else:
                job_status = "succeeded"
        agg_counts = {
            k: 0 for k in (
                "queued", "running", "retryable", "succeeded",
                "failed", "skipped", "cancelled",
            )
        }
        agg_degraded = 0
        if run_ids:
            placeholders = ",".join("?" for _ in run_ids)
            try:
                for row in conn.execute(
                    "SELECT status, COUNT(*) AS n FROM analysis_stage_runs"
                    f" WHERE analysis_run_id IN ({placeholders}) GROUP BY status",
                    tuple(run_ids),
                ):
                    key = str(row["status"])
                    agg_counts[key] = agg_counts.get(key, 0) + int(row["n"] or 0)
                drow = conn.execute(
                    "SELECT COALESCE(MAX(degraded), 0) FROM analysis_stage_runs"
                    f" WHERE analysis_run_id IN ({placeholders})",
                    tuple(run_ids),
                ).fetchone()
                agg_degraded = int(drow[0] or 0) if drow is not None else 0
            except sqlite3.OperationalError:
                pass
        total = sum(agg_counts.values())
        done = (
            agg_counts["succeeded"] + agg_counts["failed"] + agg_counts["skipped"]
        )
        progress = {
            "total": total,
            "succeeded": agg_counts["succeeded"],
            "running": agg_counts["running"],
            "queued": agg_counts["queued"],
            "retryable": agg_counts["retryable"],
            "failed": agg_counts["failed"],
            "skipped": agg_counts["skipped"],
            "cancelled": agg_counts["cancelled"],
            "percent": round(done * 100.0 / total, 1) if total else 0.0,
        }
        progress_json = json.dumps(progress, ensure_ascii=False, sort_keys=True)
        existing_partial = int(job["partial"] or 0) if "partial" in job.keys() else 0
        partial = 1 if run_partial else 0
        if job_status in ("succeeded", "queued", "running") and existing_partial:
            partial = 1
        enqueue_complete = 1
        if "enqueue_complete" in job.keys():
            raw_complete = job["enqueue_complete"]
            enqueue_complete = 1 if raw_complete is None else int(raw_complete)
        terminal = job_status in ("succeeded", "failed", "cancelled")
        if terminal and enqueue_complete == 0:
            # Enqueue is still accepting chunks; keep the job active while
            # stages already accepted continue to run and report progress.
            conn.execute(
                "UPDATE analysis_jobs SET heartbeat_at=?, degraded=?, progress_json=?"
                " WHERE id=? AND status IN ('queued','running')",
                (now_iso, 1 if agg_degraded else 0, progress_json, job_id),
            )
            continue
        pause_message = ""
        if job_status == "queued" and str(job_error_category or "") in (
            "circuit_open", "budget", "kill_switch"
        ):
            from app import db as db_mod

            prefix = db_mod.pause_error_prefix(job_error_category)
            pause_message = (
                f"{prefix}: {job_error_summary or job_error_category}"[:400]
            )
        conn.execute(
            "UPDATE analysis_jobs SET status=?, heartbeat_at=?, partial=?, degraded=?,"
            " error_category=COALESCE(?, error_category), progress_json=?,"
            " retry_after_at=CASE WHEN ? IN ('succeeded','failed','cancelled') THEN NULL ELSE retry_after_at END,"
            " finished_at=CASE WHEN ? THEN COALESCE(finished_at, ?) ELSE finished_at END,"
            " error=CASE WHEN ?='failed' THEN COALESCE(NULLIF(?, ''), error, 'stage_failed')"
            " WHEN ?='cancelled' THEN NULL"
            " WHEN ?='queued' AND ?<>'' THEN ? ELSE error END"
            " WHERE id=? AND status IN ('queued','running')",
            (
                job_status, now_iso, partial, 1 if agg_degraded else 0,
                job_error_category, progress_json,
                job_status, 1 if terminal else 0, _job_old_now(now_dt),
                job_status, job_error_summary[:400],
                job_status,
                job_status, pause_message, pause_message,
                job_id,
            ),
        )


def refresh_run_status(
    conn: sqlite3.Connection, run_id: int | None, *, now: dt.datetime | None = None
) -> None:
    """Public aggregate refresh; marks a stage-less queued run succeeded."""
    if run_id is None:
        return
    current = _utc(now)
    now_iso = _iso(current)
    auto = not conn.in_transaction
    if auto:
        _begin(conn)
    try:
        run_row = conn.execute(
            "SELECT * FROM analysis_runs WHERE id = ?", (int(run_id),)
        ).fetchone()
        if run_row is None:
            if auto:
                conn.rollback()
            return
        has_stage = conn.execute(
            "SELECT 1 FROM analysis_stage_runs WHERE analysis_run_id = ? LIMIT 1",
            (int(run_id),),
        ).fetchone()
        if has_stage is None:
            if _enqueue_incomplete_for_run(conn, int(run_id)):
                # The enqueue loop has not closed its marker yet; an empty run
                # is not final until then.
                current_run = conn.execute(
                    "SELECT * FROM analysis_runs WHERE id = ?", (int(run_id),)
                ).fetchone()
                if current_run is not None:
                    _sync_linked_job(
                        conn, current_run, str(current_run["status"]), now_iso, current,
                        str(current_run["error_summary"] or ""), {}, 0,
                        current_run["error_category"],
                    )
            else:
                conn.execute(
                    "UPDATE analysis_runs SET status='succeeded',"
                    " finished_at=COALESCE(finished_at, ?), updated_at=?"
                    " WHERE id=? AND status='queued'"
                    " AND NOT EXISTS (SELECT 1 FROM analysis_stage_runs"
                    " WHERE analysis_run_id = analysis_runs.id)",
                    (now_iso, now_iso, int(run_id)),
                )
                updated_run = conn.execute(
                    "SELECT * FROM analysis_runs WHERE id = ?", (int(run_id),)
                ).fetchone()
                if updated_run is not None:
                    empty_counts = {
                        key: 0
                        for key in (
                            "queued", "running", "retryable", "succeeded",
                            "failed", "skipped", "cancelled",
                        )
                    }
                    _sync_linked_job(
                        conn,
                        updated_run,
                        str(updated_run["status"]),
                        now_iso,
                        current,
                        str(updated_run["error_summary"] or ""),
                        empty_counts,
                        int(updated_run["degraded"] or 0)
                        if "degraded" in updated_run.keys()
                        else 0,
                        updated_run["error_category"],
                    )
        else:
            _refresh_run_status(conn, int(run_id), now_iso, current)
        if auto:
            conn.commit()
    except BaseException:
        if auto and conn.in_transaction:
            conn.rollback()
        raise


def claim_stages(
    conn: sqlite3.Connection,
    *,
    worker_id: str,
    namespace: str,
    limit: int = 4,
    lease_seconds: int = 60,
    now: dt.datetime | None = None,
    busy_retries: int = 0,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> list[dict[str, Any]]:
    """Atomically claim up to `limit` dependency-ready queued/retryable stages."""
    namespace_guard.assert_bound_namespace(conn, namespace)
    batch = max(1, min(int(limit), 100))
    attempt = 0
    while True:
        try:
            return _claim_once(conn, worker_id=worker_id, namespace=namespace, batch=batch,
                               lease_seconds=lease_seconds, now=_utc(now))
        except sqlite3.OperationalError as exc:
            if conn.in_transaction:
                conn.rollback()
            if not _is_busy_error(exc) or attempt >= int(busy_retries):
                raise
            sleep_fn(min(2.0, 0.1 * (2 ** attempt)))
            attempt += 1


def _claim_once(
    conn: sqlite3.Connection,
    *,
    worker_id: str,
    namespace: str,
    batch: int,
    lease_seconds: int,
    now: dt.datetime,
) -> list[dict[str, Any]]:
    now_iso = _iso(now)
    lease_until = _iso(now + dt.timedelta(seconds=max(1, int(lease_seconds))))
    claimed: list[dict[str, Any]] = []
    _begin(conn)
    try:
        # WP11 fix: scan candidates in dependency-priority buckets with keyset
        # pagination until the batch is filled or the queue is exhausted. A fixed
        # LIMIT window could be filled entirely by queued stages whose dependencies
        # are not ready yet, starving ready stages that sort later (e.g. 100
        # articles enqueued in one transaction). Dependency-free stages are always
        # scanned first so the common path stays one short index read.
        page_size = max(64, min(int(batch) * 8, 200))
        order_expr = "COALESCE(next_attempt_at, queued_at, created_at, '')"
        base_sql = (
            "SELECT * FROM analysis_stage_runs WHERE namespace=? AND status IN ('queued','retryable')"
            " AND (next_attempt_at IS NULL OR next_attempt_at <= ?)"
            " AND (lease_until IS NULL OR lease_until <= ?)"
        )
        buckets: tuple[tuple[str, ...], ...] = (
            ("normalize", "classify", "embedding"),
            ("relevance", "tags"),
            ("extract",),
            ("value",),
        )
        for bucket_stages in buckets:
            if len(claimed) >= batch:
                break
            placeholders = ",".join("?" for _ in bucket_stages)
            stage_sql = f" AND stage IN ({placeholders})"
            stage_args: list[Any] = list(bucket_stages)
            last_order = ""
            last_key = ""
            first_page = True
            while len(claimed) < batch:
                if first_page:
                    candidates = conn.execute(
                        base_sql + stage_sql + f" ORDER BY {order_expr} ASC, stage_key ASC LIMIT ?",
                        (namespace, now_iso, now_iso, *stage_args, page_size),
                    ).fetchall()
                    first_page = False
                else:
                    candidates = conn.execute(
                        base_sql
                        + stage_sql
                        + f" AND ({order_expr} > ? OR ({order_expr} = ? AND stage_key > ?))"
                        + f" ORDER BY {order_expr} ASC, stage_key ASC LIMIT ?",
                        (namespace, now_iso, now_iso, *stage_args, last_order, last_order, last_key, page_size),
                    ).fetchall()
                if not candidates:
                    break
                for row in candidates:
                    last_order = str(row["next_attempt_at"] or row["queued_at"] or row["created_at"] or "")
                    last_key = str(row["stage_key"])
                    if len(claimed) >= batch:
                        break
                    status = str(row["status"])
                    if status not in ("queued", "retryable"):
                        continue
                    next_at = row["next_attempt_at"]
                    if next_at and str(next_at) > now_iso:
                        continue
                    deps = STAGE_DEPENDENCIES.get(str(row["stage"]), ())
                    dep_failed = False
                    failed_dep = ""
                    blocked = False
                    if deps:
                        dep_placeholders = ",".join("?" for _ in deps)
                        dep_rows = conn.execute(
                            "SELECT stage, status, error_category FROM analysis_stage_runs"
                            " WHERE namespace=? AND article_id=? AND content_hash=? AND hash_version=?"
                            f" AND analysis_version=? AND stage IN ({dep_placeholders})",
                            (row["namespace"], row["article_id"], row["content_hash"], row["hash_version"],
                             row["analysis_version"], *deps),
                        ).fetchall()
                        dep_map = {str(r["stage"]): (str(r["status"]), r["error_category"]) for r in dep_rows}
                        for dep in deps:
                            info = dep_map.get(dep)
                            if info is None:
                                blocked = True
                                break
                            dep_status, dep_error = info
                            if dep_status == "failed":
                                dep_failed = True
                                if not failed_dep:
                                    failed_dep = dep
                            if not _dep_satisfied(dep_status, dep_error):
                                blocked = True
                                if dep_status != "failed":
                                    break
                        if dep_failed:
                            conn.execute(
                                "UPDATE analysis_stage_runs SET status='failed', error_category='dependency_failed',"
                                " error_summary=?, lease_owner=NULL, lease_until=NULL,"
                                " next_attempt_at=NULL, retry_after_at=NULL, finished_at=?, updated_at=?"
                                " WHERE stage_key=? AND status IN ('queued','retryable')",
                                (f"dependency:{failed_dep or 'failed'}"[:400], now_iso, now_iso, row["stage_key"]),
                            )
                            _cascade_dependents(conn, row, now_iso)
                            _refresh_run_status(conn, row["analysis_run_id"], now_iso, now)
                            continue
                        if blocked:
                            continue
                    expected_epoch = int(row["lease_epoch"] or 0)
                    cur = conn.execute(
                        "UPDATE analysis_stage_runs SET status='running', lease_owner=?, lease_until=?,"
                        " heartbeat_at=?, lease_epoch=lease_epoch+1, attempt=attempt+1,"
                        " started_at=COALESCE(started_at, ?), error_category=NULL, error_summary='',"
                        " updated_at=? WHERE stage_key=? AND status IN ('queued','retryable') AND lease_epoch=?",
                        (worker_id, lease_until, now_iso, now_iso, now_iso, row["stage_key"], expected_epoch),
                    )
                    if cur.rowcount != 1:
                        continue
                    if row["analysis_run_id"] is not None:
                        conn.execute(
                            "UPDATE analysis_runs SET status='running', started_at=COALESCE(started_at, ?),"
                            " heartbeat_at=?, attempts=attempts+1, error_category=NULL,"
                            " error_summary='', retry_after_at=NULL, updated_at=?"
                            " WHERE id=? AND status IN ('queued','running')",
                            (now_iso, now_iso, now_iso, int(row["analysis_run_id"])),
                        )
                        conn.execute(
                            "UPDATE analysis_jobs SET status='running', heartbeat_at=?,"
                            " error='', error_category=NULL, retry_after_at=NULL,"
                            " finished_at=NULL"
                            " WHERE (id=(SELECT job_id FROM analysis_runs WHERE id=?)"
                            " OR analysis_run_id=?) AND status IN ('queued','running')"
                            ,
                            (now_iso, int(row["analysis_run_id"]), int(row["analysis_run_id"])),
                        )
                    item = dict(row)
                    item["status"] = "running"
                    item["lease_owner"] = worker_id
                    item["lease_until"] = lease_until
                    item["lease_epoch"] = expected_epoch + 1
                    item["attempt"] = int(row["attempt"] or 0) + 1
                    item["heartbeat_at"] = now_iso
                    item["started_at"] = row["started_at"] or now_iso
                    claimed.append(item)
                if len(candidates) < page_size:
                    break
        conn.commit()
    except BaseException:
        if conn.in_transaction:
            conn.rollback()
        raise
    return claimed

def heartbeat_stages(
    conn: sqlite3.Connection,
    *,
    worker_id: str,
    handles: list[LeaseHandle],
    lease_seconds: int = 60,
    now: dt.datetime | None = None,
) -> dict[str, list[str]]:
    current = _utc(now)
    now_iso = _iso(current)
    lease_until = _iso(current + dt.timedelta(seconds=max(1, int(lease_seconds))))
    renewed: list[str] = []
    lost: list[str] = []
    run_ids: set[int] = set()
    _begin(conn)
    try:
        for handle in handles:
            cur = conn.execute(
                "UPDATE analysis_stage_runs SET lease_until=?, heartbeat_at=?, updated_at=?"
                " WHERE stage_key=? AND status='running' AND lease_owner=? AND lease_epoch=?",
                (lease_until, now_iso, now_iso, handle.stage_key, worker_id, int(handle.lease_epoch)),
            )
            if cur.rowcount == 1:
                renewed.append(handle.stage_key)
                if handle.analysis_run_id is not None:
                    run_ids.add(int(handle.analysis_run_id))
            else:
                lost.append(handle.stage_key)
        for run_id in run_ids:
            conn.execute(
                "UPDATE analysis_runs SET heartbeat_at=?, updated_at=?"
                " WHERE id=? AND status IN ('queued','running')",
                (now_iso, now_iso, run_id),
            )
        conn.commit()
    except BaseException:
        if conn.in_transaction:
            conn.rollback()
        raise
    return {"renewed": renewed, "lost": lost}


def _check_lease(conn: sqlite3.Connection, handle: LeaseHandle, worker_id: str) -> sqlite3.Row | None:
    row = conn.execute("SELECT * FROM analysis_stage_runs WHERE stage_key = ?", (handle.stage_key,)).fetchone()
    if row is None:
        return None
    namespace_guard.assert_bound_namespace(conn, str(row["namespace"] or ""))
    if str(row["status"]) != "running":
        return None
    if str(row["lease_owner"] or "") != worker_id:
        return None
    if int(row["lease_epoch"] or 0) != int(handle.lease_epoch):
        return None
    return row


def _stage_generation_is_stale(conn: sqlite3.Connection, row: Any) -> bool:
    """True when a newer accepted generation superseded this stage's input."""
    article_id = str(row["article_id"])
    content_hash = str(row["content_hash"] or "")
    hash_version = str(row["hash_version"] or "")
    namespace = str(row["namespace"] or "news")
    try:
        latest = conn.execute(
            "SELECT content_hash, hash_version FROM ingest_events"
            " WHERE namespace=? AND article_id=? AND status IN ('accepted','duplicate')"
            " ORDER BY rowid DESC LIMIT 1",
            (namespace, article_id),
        ).fetchone()
    except sqlite3.OperationalError:
        latest = None
    if latest is not None:
        lch = str(latest["content_hash"] or "")
        lhv = str(latest["hash_version"] or "")
        if lch or lhv:
            # Valid event is authoritative even while analyzed_articles still
            # holds the previous generation (analysis_state=refreshing).
            return bool(
                (lch and lch != content_hash) or (lhv and lhv != hash_version)
            )
    # Fallback projection only when no active ingest event exists.
    try:
        analyzed = conn.execute(
            "SELECT content_hash, hash_version FROM analyzed_articles WHERE article_id=?",
            (article_id,),
        ).fetchone()
    except sqlite3.OperationalError:
        analyzed = None
    if analyzed is not None:
        ach = str(analyzed["content_hash"] or "")
        ahv = str(analyzed["hash_version"] or "")
        if (ach and ach != content_hash) or (ahv and ahv != hash_version):
            return True
    return False


def complete_stage(
    conn: sqlite3.Connection,
    handle: LeaseHandle,
    *,
    worker_id: str,
    result: dict[str, Any] | None = None,
    engine: str = "",
    model: str = "",
    prompt_version: str = "",
    degraded: bool = False,
    fallback_reason: str = "",
    duration_ms: int = 0,
    provider_attempts: int = 0,
    rule_version: str = "",
    confidence: float | None = None,
    shadow_rows: list[dict[str, Any]] | None = None,
    status: str = "succeeded",
    embedding: dict[str, Any] | None = None,
    cache_entry: dict[str, Any] | None = None,
    result_max_bytes: int = 65536,
    now: dt.datetime | None = None,
) -> dict[str, Any]:
    """Fenced UPDATE first, then write stage result (and optional embedding) in one tx."""
    if status not in ("succeeded", "skipped"):
        raise ValueError("complete_stage only accepts succeeded/skipped")
    current = _utc(now)
    now_iso = _iso(current)
    serialized = ""
    result_hash = None
    too_large = False
    if result is not None:
        serialized = analysis_contract.canonical_json(result)
        if len(serialized.encode("utf-8")) > int(result_max_bytes):
            too_large = True
        else:
            result_hash = analysis_contract.sha256_prefixed(serialized)
    _begin(conn)
    try:
        row = _check_lease(conn, handle, worker_id)
        if row is None:
            conn.rollback()
            return {"applied": False, "lost_lease": True, "status": "lost"}
        if embedding is not None and _stage_generation_is_stale(conn, row):
            # The article moved on to a newer generation after this stage was
            # claimed; never let a historical vector overwrite the current one.
            cur = conn.execute(
                "UPDATE analysis_stage_runs SET status='skipped', error_category='superseded',"
                " error_summary='generation_superseded', lease_owner=NULL, lease_until=NULL,"
                " next_attempt_at=NULL, retry_after_at=NULL, finished_at=?, updated_at=?"
                " WHERE stage_key=? AND status='running' AND lease_owner=? AND lease_epoch=?",
                (now_iso, now_iso, handle.stage_key, worker_id, int(handle.lease_epoch)),
            )
            if cur.rowcount == 1:
                _refresh_run_status(conn, row["analysis_run_id"], now_iso, current)
            conn.commit()
            return {
                "applied": cur.rowcount == 1,
                "status": "skipped",
                "reason": "generation_superseded",
                "lost_lease": cur.rowcount != 1,
                "stale_generation": True,
            }
        if too_large:
            outcome = _apply_failure(
                conn, row, worker_id=worker_id, handle=handle,
                error_category="input_invalid", error_summary="result_too_large",
                provider_attempts=provider_attempts, degraded=degraded,
                fallback_reason=fallback_reason, duration_ms=duration_ms,
                retry_after_seconds=None,
                cfg=RetryConfig(result_max_bytes=int(result_max_bytes)), now=current, rng=None,
            )
            conn.commit()
            return outcome
        new_provider = int(row["provider_attempts"] or 0) + max(0, int(provider_attempts or 0))
        ref = handle.stage_key if (status == "succeeded" or result is not None) else None
        confidence_value = (
            float(confidence)
            if isinstance(confidence, (int, float)) and not isinstance(confidence, bool)
            else None
        )
        cur = conn.execute(
            "UPDATE analysis_stage_runs SET status=?, engine=?, model=?, prompt_version=?,"
            " result_ref=?, error_category=NULL, error_summary='', degraded=?, fallback_reason=?,"
            " duration_ms=?, provider_attempts=?, next_attempt_at=NULL, retry_after_at=NULL,"
            " lease_owner=NULL, lease_until=NULL, finished_at=?, updated_at=?,"
            " rule_version=?, confidence=?"
            " WHERE stage_key=? AND status='running' AND lease_owner=? AND lease_epoch=?",
            (
                status, engine or "", model or "", prompt_version or "", ref,
                1 if degraded else 0, (fallback_reason or "")[:120],
                max(0, int(duration_ms or 0)), new_provider, now_iso, now_iso,
                (rule_version or "")[:100], confidence_value,
                handle.stage_key, worker_id, int(handle.lease_epoch),
            ),
        )
        if cur.rowcount != 1:
            conn.rollback()
            return {"applied": False, "lost_lease": True, "status": "lost"}
        if result is not None:
            conn.execute(
                "INSERT INTO analysis_stage_results (stage_key, result_json, result_hash, created_at, updated_at)"
                " VALUES (?,?,?,?,?)"
                " ON CONFLICT(stage_key) DO UPDATE SET result_json=excluded.result_json,"
                " result_hash=excluded.result_hash, updated_at=excluded.updated_at",
                (handle.stage_key, serialized, result_hash, now_iso, now_iso),
            )
        if embedding is not None:
            from app import db

            db.save_embedding(
                conn,
                article_id=str(row["article_id"]),
                model=str(embedding.get("model") or ""),
                dim=int(embedding.get("dim") or 0),
                vector=bytes(embedding.get("vector") or b""),
                text_hash=str(embedding.get("text_hash") or ""),
                created_at=now_iso,
                content_hash=str(embedding.get("content_hash") or ""),
                hash_version=str(embedding.get("hash_version") or ""),
                preprocess_version=str(embedding.get("preprocess_version") or ""),
                commit=False,
            )
        if cache_entry is not None and result is not None:
            # WP7: cache write shares the result transaction (idempotent);
            # cache failure must never fail the stage result.
            try:
                from app import stage_cache

                stage_cache.store_stage_cache(
                    conn,
                    key=cache_entry.get("key"),
                    namespace=str(row["namespace"] or "news"),
                    article_id=str(row["article_id"]),
                    content_hash=str(cache_entry.get("content_hash") or row["content_hash"] or ""),
                    stage=str(cache_entry.get("stage") or row["stage"] or ""),
                    stage_version=str(
                        cache_entry.get("stage_version") or row["stage_version"] or ""
                    ),
                    hash_version=str(cache_entry.get("hash_version") or row["hash_version"] or ""),
                    schema_version=str(cache_entry.get("schema_version") or ""),
                    prompt_version=str(cache_entry.get("prompt_version") or prompt_version or ""),
                    model_version=str(cache_entry.get("model_version") or ""),
                    config_hash=str(cache_entry.get("config_hash") or ""),
                    stage_input_hash=str(
                        cache_entry.get("stage_input_hash") or row["stage_input_hash"] or ""
                    ),
                    stage_key_ref=str(cache_entry.get("stage_key_ref") or row["stage_key"] or ""),
                    result=result,
                    engine=engine,
                    model=model,
                    degraded=degraded,
                    fallback_reason=fallback_reason,
                    meta=cache_entry.get("meta") if isinstance(cache_entry.get("meta"), dict) else None,
                    avoided_tokens_est=int(cache_entry.get("avoided_tokens_est") or 0),
                    settings=cache_entry.get("settings"),
                    now=current,
                    commit=False,
                    enforce_capacity=True,
                )
            except Exception:
                LOG.warning("stage_cache 写入失败（不影响阶段结果）", exc_info=False)
        if shadow_rows:
            try:
                from app import shadow_results

                shadow_results.insert_shadow_rows(conn, shadow_rows, now=current)
            except Exception:
                LOG.warning("shadow 结果写入失败（不影响阶段结果）", exc_info=False)
        _refresh_run_status(conn, row["analysis_run_id"], now_iso, current)
        conn.commit()
    except BaseException:
        if conn.in_transaction:
            conn.rollback()
        raise
    return {
        "applied": True,
        "status": status,
        "provider_attempts": new_provider,
        "result_bytes": len(serialized.encode("utf-8")) if result is not None else 0,
    }


def _apply_failure(
    conn: sqlite3.Connection,
    row: sqlite3.Row,
    *,
    worker_id: str,
    handle: LeaseHandle,
    error_category: str,
    error_summary: str,
    provider_attempts: int,
    degraded: bool,
    fallback_reason: str,
    duration_ms: int,
    retry_after_seconds: float | None,
    cfg: RetryConfig,
    now: dt.datetime,
    rng: Any,
) -> dict[str, Any]:
    now_iso = _iso(now)
    retry_count = int(row["retry_count"] or 0)
    budget_deferrals = int(row["budget_deferrals"] or 0)
    prior_provider = int(row["provider_attempts"] or 0)
    attempt_provider = max(0, int(provider_attempts or 0))
    new_provider = prior_provider + attempt_provider
    next_attempt_at: str | None = None
    retry_after_at: str | None = None
    finished_at: str | None = None
    category = str(error_category or "internal")
    if category in DEFER_CATEGORIES:
        budget_deferrals += 1
        delay = compute_defer_delay(budget_deferrals, cfg, kind=category, rng=rng)
        status = "retryable"
        target = now + dt.timedelta(seconds=delay)
        next_attempt_at = _iso(target)
        retry_after_at = next_attempt_at
    elif category == "input_missing":
        status = "retryable"
        delay = max(0.1, min(60.0, cfg.retry_base_seconds * 2.0))
        next_attempt_at = _iso(now + dt.timedelta(seconds=delay))
    elif category == "db_busy":
        # SQLite busy is a short retry without consuming retry/provider quota.
        status = "retryable"
        new_provider = prior_provider
        delay = max(0.1, min(30.0, cfg.retry_base_seconds))
        next_attempt_at = _iso(now + dt.timedelta(seconds=delay))
    elif category in NON_RETRYABLE_CATEGORIES:
        status = "failed"
        finished_at = now_iso
    else:
        retry_count += 1
        if retry_count >= cfg.max_attempts:
            status = "failed"
            finished_at = now_iso
        else:
            delay = compute_backoff(
                retry_count, cfg, retry_after_seconds=retry_after_seconds, rng=rng
            )
            status = "retryable"
            next_attempt_at = _iso(now + dt.timedelta(seconds=delay))
            if retry_after_seconds is not None:
                capped = min(max(0.0, float(retry_after_seconds)), cfg.retry_after_max_seconds)
                retry_after_at = _iso(now + dt.timedelta(seconds=capped))
    cur = conn.execute(
        "UPDATE analysis_stage_runs SET status=?, engine=NULL, model=NULL, prompt_version=NULL,"
        " result_ref=NULL, error_category=?, error_summary=?, degraded=?, fallback_reason=?,"
        " duration_ms=?, retry_count=?, provider_attempts=?, budget_deferrals=?,"
        " next_attempt_at=?, retry_after_at=?, lease_owner=NULL, lease_until=NULL,"
        " finished_at=?, updated_at=? WHERE stage_key=? AND status='running'"
        " AND lease_owner=? AND lease_epoch=?",
        (
            status, category, (error_summary or category)[:400], 1 if degraded else 0,
            (fallback_reason or "")[:120], max(0, int(duration_ms or 0)), retry_count,
            new_provider, budget_deferrals, next_attempt_at, retry_after_at, finished_at,
            now_iso, handle.stage_key, worker_id, int(handle.lease_epoch),
        ),
    )
    if cur.rowcount != 1:
        return {"applied": False, "lost_lease": True, "status": "lost"}
    cascaded = 0
    if status == "failed":
        cascaded = _cascade_dependents(conn, row, now_iso)
    _refresh_run_status(conn, row["analysis_run_id"], now_iso, now)
    return {
        "applied": True,
        "status": status,
        "retry_count": retry_count,
        "provider_attempts": new_provider,
        "budget_deferrals": budget_deferrals,
        "next_attempt_at": next_attempt_at,
        "retry_after_at": retry_after_at,
        "cascaded": cascaded,
        "error_category": category,
    }


def fail_stage(
    conn: sqlite3.Connection,
    handle: LeaseHandle,
    *,
    worker_id: str,
    error_category: str,
    error_summary: str = "",
    retry_after_seconds: float | None = None,
    provider_attempts: int = 0,
    degraded: bool = False,
    fallback_reason: str = "",
    duration_ms: int = 0,
    cfg: RetryConfig | None = None,
    now: dt.datetime | None = None,
    rng: Any = None,
) -> dict[str, Any]:
    """Fenced failure transition: retry with backoff, deferral, or terminal failed."""
    current = _utc(now)
    cfg = cfg or RetryConfig()
    _begin(conn)
    try:
        row = _check_lease(conn, handle, worker_id)
        if row is None:
            conn.rollback()
            return {"applied": False, "lost_lease": True, "status": "lost"}
        outcome = _apply_failure(
            conn, row, worker_id=worker_id, handle=handle,
            error_category=error_category, error_summary=error_summary,
            provider_attempts=provider_attempts, degraded=degraded,
            fallback_reason=fallback_reason, duration_ms=duration_ms,
            retry_after_seconds=retry_after_seconds, cfg=cfg, now=current, rng=rng,
        )
        if not outcome.get("applied"):
            conn.rollback()
            return outcome
        conn.commit()
    except BaseException:
        if conn.in_transaction:
            conn.rollback()
        raise
    return outcome


def release_stage_on_shutdown(
    conn: sqlite3.Connection,
    handle: LeaseHandle,
    *,
    worker_id: str,
    now: dt.datetime | None = None,
) -> bool:
    current = _utc(now)
    now_iso = _iso(current)
    _begin(conn)
    try:
        cur = conn.execute(
            "UPDATE analysis_stage_runs SET status='retryable', lease_owner=NULL,"
            " lease_until=NULL, next_attempt_at=?, retry_after_at=NULL,"
            " error_category='shutdown_released', error_summary='shutdown released', updated_at=?"
            " WHERE stage_key=? AND status='running' AND lease_owner=? AND lease_epoch=?",
            (now_iso, now_iso, handle.stage_key, worker_id, int(handle.lease_epoch)),
        )
        applied = cur.rowcount == 1
        if applied:
            row = conn.execute("SELECT * FROM analysis_stage_runs WHERE stage_key=?", (handle.stage_key,)).fetchone()
            if row is not None:
                _refresh_run_status(conn, row["analysis_run_id"], now_iso, current)
        conn.commit()
    except BaseException:
        if conn.in_transaction:
            conn.rollback()
        raise
    return applied


def reap_expired(
    conn: sqlite3.Connection,
    *,
    cfg: RetryConfig,
    now: dt.datetime | None = None,
    rng: Any = None,
    namespace: str | None = None,
) -> dict[str, int]:
    """Recover running stages whose lease expired; never touches succeeded/skipped/results."""
    if namespace is not None:
        namespace_guard.assert_bound_namespace(conn, namespace)
    current = _utc(now)
    now_iso = _iso(current)
    requeued = 0
    failed = 0
    refreshed: set[int] = set()
    _begin(conn)
    try:
        expired_sql = (
            "SELECT * FROM analysis_stage_runs WHERE status='running'"
            " AND (lease_until IS NULL OR lease_until < ?)"
        )
        expired_args: tuple[Any, ...] = (now_iso,)
        if namespace is not None:
            expired_sql += " AND namespace=?"
            expired_args = (now_iso, namespace)
        expired = conn.execute(expired_sql, expired_args).fetchall()
        for row in expired:
            new_retry = int(row["retry_count"] or 0) + 1
            if new_retry >= cfg.max_attempts:
                status = "failed"
                finished_at: str | None = now_iso
                next_at: str | None = None
                failed += 1
            else:
                status = "retryable"
                finished_at = None
                delay = compute_backoff(new_retry, cfg, rng=rng)
                next_at = _iso(current + dt.timedelta(seconds=delay))
                requeued += 1
            cur = conn.execute(
                "UPDATE analysis_stage_runs SET status=?, retry_count=?, error_category='lease_expired',"
                " error_summary='lease expired', lease_owner=NULL, lease_until=NULL,"
                " next_attempt_at=?, retry_after_at=NULL, finished_at=?, updated_at=?"
                " WHERE stage_key=? AND status='running' AND lease_epoch=?",
                (status, new_retry, next_at, finished_at, now_iso, row["stage_key"], int(row["lease_epoch"] or 0)),
            )
            if cur.rowcount and status == "failed":
                _cascade_dependents(conn, row, now_iso)
            if row["analysis_run_id"] is not None:
                refreshed.add(int(row["analysis_run_id"]))
        # Runs with an expired lease but no stages are aborted; runs with stages are aggregated.
        stuck_sql = (
            "SELECT id FROM analysis_runs WHERE status='running'"
            " AND lease_until IS NOT NULL AND lease_until < ?"
        )
        stuck_args: tuple[Any, ...] = (now_iso,)
        if namespace is not None:
            stuck_sql += " AND namespace=?"
            stuck_args = (now_iso, namespace)
        stuck_runs = conn.execute(stuck_sql, stuck_args).fetchall()
        for r in stuck_runs:
            refreshed.add(int(r["id"]))
        active_sql = (
            "SELECT DISTINCT analysis_run_id FROM analysis_stage_runs"
            " WHERE analysis_run_id IS NOT NULL"
            " AND status IN ('queued','running','retryable')"
        )
        active_args: tuple[Any, ...] = ()
        if namespace is not None:
            active_sql += " AND namespace=?"
            active_args = (namespace,)
        active_sql += " LIMIT 200"
        active_runs = conn.execute(active_sql, active_args).fetchall()
        for r in active_runs:
            refreshed.add(int(r[0]))
        orphan_sql = (
            "SELECT r.id, r.job_id FROM analysis_runs r WHERE r.status IN ('queued','running')"
            " AND NOT EXISTS (SELECT 1 FROM analysis_stage_runs s"
            "   WHERE s.analysis_run_id = r.id AND s.status IN ('queued','running','retryable')"
        )
        orphan_args: tuple[Any, ...] = ()
        if namespace is not None:
            orphan_sql += " AND s.namespace=?"
            orphan_args = (namespace,)
        orphan_sql += ")"
        if namespace is not None:
            orphan_sql += " AND r.namespace=?"
            orphan_args = (*orphan_args, namespace)
        orphan_sql += " ORDER BY r.id LIMIT 200"
        orphan_runs = conn.execute(orphan_sql, orphan_args).fetchall()
        zero_stage_runs: list[sqlite3.Row] = []
        for r in orphan_runs:
            has_any = conn.execute(
                "SELECT 1 FROM analysis_stage_runs WHERE analysis_run_id = ? LIMIT 1",
                (int(r["id"]),),
            ).fetchone()
            if has_any is not None:
                refreshed.add(int(r["id"]))
            else:
                zero_stage_runs.append(r)
        for run_id in sorted(refreshed):
            _refresh_run_status(conn, run_id, now_iso, current)
        for run_row in zero_stage_runs:
            _converge_zero_stage_run(conn, run_row, now_iso)
        conn.commit()
    except BaseException:
        if conn.in_transaction:
            conn.rollback()
        raise
    return {"requeued": requeued, "failed": failed, "runs_refreshed": len(refreshed)}


def _converge_zero_stage_run(
    conn: sqlite3.Connection, run_row: sqlite3.Row, now_iso: str
) -> bool:
    """Terminal convergence for runs with no stages at all (never active on their own)."""
    run_id = int(run_row["id"])
    job_id = run_row["job_id"]
    status_out: str | None = None
    error_category: str | None = None
    error_summary = ""
    if job_id:
        job = conn.execute(
            "SELECT status, error_category FROM analysis_jobs WHERE id = ?", (job_id,)
        ).fetchone()
        if job is None:
            status_out = "aborted"
            error_category = "abandoned"
            error_summary = "job missing"
        elif str(job["status"]) in ("succeeded", "failed"):
            status_out = "succeeded" if str(job["status"]) == "succeeded" else "failed"
            if status_out == "failed":
                error_category = str(job["error_category"] or "legacy_job_failed")
                error_summary = "legacy job failed"
        else:
            # Live legacy batch owns the run while its job is queued/running.
            return False
    else:
        status_out = "aborted"
        error_category = "abandoned"
        error_summary = "no active or terminal stages"
    cur = conn.execute(
        "UPDATE analysis_runs SET status=?, finished_at=COALESCE(finished_at, ?),"
        " error_category=?, error_summary=?, retry_after_at=NULL,"
        " lease_owner=NULL, lease_until=NULL, updated_at=?"
        " WHERE id=? AND status IN ('queued','running')",
        (status_out, now_iso, error_category, error_summary, now_iso, run_id),
    )
    return bool(cur.rowcount)


def load_queue_stats(
    conn: sqlite3.Connection, *, now: dt.datetime | None = None, mode: str = ""
) -> dict[str, Any]:
    """Backlog/lease summary for /v1/stats/llm stage_queue (no ids/正文/密钥)."""
    current = _utc(now)
    now_iso = _iso(current)
    counts = {k: 0 for k in ("queued", "running", "retryable", "succeeded", "failed", "skipped")}
    by_stage: dict[str, dict[str, int]] = {}
    runs_counts: dict[str, int] = {}
    oldest_queued: str | None = None
    next_retry_at: str | None = None
    try:
        for row in conn.execute("SELECT status, COUNT(*) AS n FROM analysis_stage_runs GROUP BY status"):
            counts[str(row["status"])] = int(row["n"])
        for row in conn.execute(
            "SELECT stage, status, COUNT(*) AS n FROM analysis_stage_runs GROUP BY stage, status"
        ):
            stage = str(row["stage"])
            by_stage.setdefault(stage, {})[str(row["status"])] = int(row["n"])
        for row in conn.execute("SELECT status, COUNT(*) AS n FROM analysis_runs GROUP BY status"):
            runs_counts[str(row["status"])] = int(row["n"])
        row = conn.execute(
            "SELECT MIN(COALESCE(queued_at, created_at, updated_at)) FROM analysis_stage_runs"
            " WHERE status='queued'"
        ).fetchone()
        oldest_queued = str(row[0]) if row and row[0] else None
        row = conn.execute(
            "SELECT MIN(next_attempt_at) FROM analysis_stage_runs"
            " WHERE status IN ('queued','retryable') AND next_attempt_at IS NOT NULL"
        ).fetchone()
        next_retry_at = str(row[0]) if row and row[0] else None
    except sqlite3.Error:
        pass
    oldest_age: float | None = None
    if oldest_queued:
        parsed = _parse_iso(oldest_queued)
        if parsed is not None:
            oldest_age = round(max(0.0, (current - parsed).total_seconds()), 2)
    pending = counts["queued"] + counts["running"] + counts["retryable"]
    active_leases = 0
    try:
        row = conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE status='running'"
            " AND lease_owner IS NOT NULL AND lease_until IS NOT NULL AND lease_until >= ?",
            (now_iso,),
        ).fetchone()
        active_leases = int(row[0]) if row else 0
    except sqlite3.Error:
        pass
    return {
        "mode": mode,
        "counts": counts,
        "pending": pending,
        "by_stage": by_stage,
        "oldest_queued_wait_seconds": oldest_age,
        "next_retry_at": next_retry_at,
        "active_leases": active_leases,
        "runs": runs_counts,
    }


def load_prior_results(conn: sqlite3.Connection, stage_row: dict[str, Any]) -> dict[str, Any]:
    """Resolve dependency results for one claimed stage within its exact generation."""
    stage = str(stage_row["stage"])
    deps = STAGE_DEPENDENCIES.get(stage, ())
    out: dict[str, Any] = {}
    for dep in deps:
        row = conn.execute(
            "SELECT * FROM analysis_stage_runs WHERE namespace=? AND article_id=? AND content_hash=?"
            " AND hash_version=? AND analysis_version=? AND stage=?",
            (stage_row["namespace"], stage_row["article_id"], stage_row["content_hash"],
             stage_row["hash_version"], stage_row["analysis_version"], dep),
        ).fetchone()
        if row is None:
            raise LookupError(f"dependency_missing:{dep}")
        status = str(row["status"])
        if status == "skipped" and str(row["error_category"] or "") == "superseded":
            raise LookupError(f"dependency_superseded:{dep}")
        if status == "skipped":
            out[dep] = {}
            continue
        if status != "succeeded":
            raise LookupError(f"dependency_not_ready:{dep}")
        key = _resolve_result_key(conn, str(row["stage_key"]), str(row["result_ref"]) if row["result_ref"] else None)
        if key is None:
            raise LookupError(f"dependency_result_missing:{dep}")
        raw = conn.execute("SELECT result_json FROM analysis_stage_results WHERE stage_key=?", (key,)).fetchone()
        try:
            parsed = json.loads(raw["result_json"]) if raw is not None else None
        except (TypeError, ValueError):
            parsed = None
        if not isinstance(parsed, dict):
            raise LookupError(f"dependency_result_invalid:{dep}")
        out[dep] = parsed
    return out

STAGE_STATES = ("queued", "running", "succeeded", "retryable", "failed", "skipped", "cancelled")


def _stage_state_row(raw: Any) -> dict[str, Any]:
    row = dict(raw)
    return {
        "stage_key": str(row.get("stage_key") or ""),
        "namespace": str(row.get("namespace") or ""),
        "article_id": str(row.get("article_id") or ""),
        "content_hash": str(row.get("content_hash") or ""),
        "hash_version": str(row.get("hash_version") or ""),
        "analysis_version": str(row.get("analysis_version") or ""),
        "stage": str(row.get("stage") or ""),
        "stage_version": str(row.get("stage_version") or ""),
        "stage_input_hash": str(row.get("stage_input_hash") or ""),
        "status": str(row.get("status") or ""),
        "state": str(row.get("status") or ""),
        "attempt": int(row.get("attempt") or 0),
        "retry_count": int(row.get("retry_count") or 0),
        "lease_owner": row.get("lease_owner"),
        "lease_until": row.get("lease_until"),
        "lease_epoch": int(row.get("lease_epoch") or 0),
        "engine": row.get("engine"),
        "model": row.get("model"),
        "prompt_version": row.get("prompt_version"),
        "rule_version": row.get("rule_version") or "",
        "error_category": row.get("error_category"),
        "error_summary": row.get("error_summary") or "",
        "next_attempt_at": row.get("next_attempt_at"),
        "retry_after_at": row.get("retry_after_at"),
        "retry_at": row.get("retry_after_at") or row.get("next_attempt_at"),
        "started_at": row.get("started_at"),
        "finished_at": row.get("finished_at"),
        "queued_at": row.get("queued_at"),
        "updated_at": row.get("updated_at"),
        "created_at": row.get("created_at"),
        "duration_ms": row.get("duration_ms"),
        "provider_attempts": int(row.get("provider_attempts") or 0),
        "budget_deferrals": int(row.get("budget_deferrals") or 0),
        "degraded": bool(row.get("degraded") or 0),
        "fallback_reason": row.get("fallback_reason") or "",
        "analysis_run_id": row.get("analysis_run_id"),
        "trace_id": row.get("trace_id"),
    }


def load_stage_state(
    conn: sqlite3.Connection,
    *,
    run_id: int | None = None,
    namespace: str | None = None,
    article_id: str | None = None,
    status: str | None = None,
    stage: str | None = None,
    limit: int = 200,
    offset: int = 0,
) -> list[dict[str, Any]]:
    """Query the durable stage state model (WP3).

    Filters are additive; returns normalized rows with lease/attempt/hash/
    engine/error/retry/timestamps. Callers exposing rows via HTTP must mask
    article_id (use telemetry.pseudonym) and never include body/prompt.
    """
    clauses: list[str] = []
    args: list[Any] = []
    if run_id is not None:
        clauses.append("analysis_run_id = ?")
        args.append(int(run_id))
    if namespace:
        clauses.append("namespace = ?")
        args.append(str(namespace))
    if article_id:
        clauses.append("article_id = ?")
        args.append(str(article_id))
    if status:
        normalized = str(status).strip().lower()
        if normalized not in STAGE_STATES:
            raise ValueError(f"unknown stage status: {status}")
        clauses.append("status = ?")
        args.append(normalized)
    if stage:
        clauses.append("stage = ?")
        args.append(str(stage))
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    safe_limit = max(1, min(int(limit), 1000))
    safe_offset = max(0, int(offset))
    rows = conn.execute(
        "SELECT * FROM analysis_stage_runs"
        + where
        + " ORDER BY COALESCE(queued_at, created_at, '') ASC, stage_key ASC"
        + " LIMIT ? OFFSET ?",
        (*args, safe_limit, safe_offset),
    ).fetchall()
    return [_stage_state_row(r) for r in rows]
