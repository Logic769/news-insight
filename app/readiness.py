"""WP2 insight receive capabilities and read-only readiness checks.

The readiness endpoint is intentionally side-effect free for business data: it
opens the SQLite main DB with `mode=ro` + `PRAGMA query_only=ON`, never runs
DDL/migrations, never initializes the file and never starts a worker. It only
reports numbers/timestamps/enum reason codes (no secrets/URLs/body/paths).

WAL note: SQLite read-only access to a WAL-mode database may create/use
`-shm`/`-wal` sidecar files (the main DB bytes are unchanged), so the DB
directory must be writable, matching the existing WAL read connections. A
strictly read-only mount should use a checkpointed copy restored to
`journal_mode=DELETE`.
"""

from __future__ import annotations

import datetime as dt
import json
import sqlite3
from pathlib import Path
from typing import Any
from urllib.parse import quote

from app import analysis_contract, ingest, namespace_guard

SCHEMA_VERSIONS = [1]
PAYLOAD_VERSIONS = [1, 2]
ORDERING = "outbox_seq"
REQUIRED_STAGES = ("normalize", "classify", "relevance", "tags", "extract", "value")

READINESS_REASONS = (
    "db_unavailable",
    "stage_queue_mode_not_worker",
    "worker_heartbeat_missing",
    "worker_heartbeat_stale",
    "worker_stopped",
    "worker_reaper_stale",
    "queue_oldest_too_old",
    "queue_no_consumption",
    "projection_stalled",
    "failed_stages_threshold",
    "legacy_jobs_active",
    "capability_unsupported_payload_version",
    "namespace_binding_conflict",
    "namespace_binding_missing",
)


def capabilities(settings: Any) -> dict[str, Any]:
    """GET /v1/ingest/capabilities payload (data envelope is added by caller)."""
    return {
        "service": "news-insight",
        "ingest": {
            "schema_versions": list(SCHEMA_VERSIONS),
            "payload_versions": list(PAYLOAD_VERSIONS),
            "ordering": ORDERING,
            "max_body_bytes": int(ingest.effective_max_body_bytes(settings)),
            "max_events_per_batch": int(ingest.MAX_EVENTS_PER_BATCH),
        },
    }


def _connect_readonly(db_path: Path) -> sqlite3.Connection:
    """Open existing SQLite main DB with mode=ro + query_only.

    Never writes the main DB or runs DDL; WAL sidecars may be created/accessed
    by SQLite as described in the module docstring.
    """
    resolved = Path(db_path).resolve()
    if not resolved.exists():
        raise sqlite3.OperationalError("database missing")
    uri = "file:" + quote(resolved.as_posix(), safe="/:") + "?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    return conn


def _parse_ts(value: Any) -> dt.datetime | None:
    parsed = analysis_contract.parse_utc(value)
    if parsed is None:
        return None
    return parsed


def _age_seconds(current: dt.datetime, then: dt.datetime | None) -> float | None:
    if then is None:
        return None
    return round(max(0.0, (current - then).total_seconds()), 2)


def _summary_analysis_version(raw: Any) -> str:
    try:
        parsed = json.loads(raw or "{}")
    except (TypeError, ValueError):
        return ""
    if not isinstance(parsed, dict):
        return ""
    return str(parsed.get("analysis_version") or "")


def _thresholds(settings: Any) -> dict[str, Any]:
    return {
        "mode": str(getattr(settings, "stage_queue_mode", "off")),
        "stale_after_seconds": int(getattr(settings, "stage_worker_stale_seconds", 60)),
        "reaper_stale_after_seconds": int(
            getattr(settings, "stage_worker_reaper_stale_seconds", 120)
        ),
        "max_body_bytes": int(ingest.effective_max_body_bytes(settings)),
        "max_events_per_batch": int(ingest.MAX_EVENTS_PER_BATCH),
        "max_oldest_seconds": int(
            getattr(settings, "readiness_queue_max_oldest_seconds", 300)
        ),
        "queue_stall_seconds": int(
            getattr(settings, "readiness_queue_stall_seconds", 120)
        ),
        "projection_stall_seconds": int(
            getattr(settings, "readiness_projection_stall_seconds", 180)
        ),
        "failed_window_seconds": int(
            getattr(settings, "readiness_failed_stages_window_seconds", 300)
        ),
        "max_failed_stages": int(getattr(settings, "readiness_max_failed_stages", 10)),
        "max_active_legacy_jobs": int(
            getattr(settings, "readiness_max_active_legacy_jobs", 0)
        ),
    }


def _db_unavailable_data(
    *,
    checked_at: str,
    thresholds: dict[str, int],
) -> dict[str, Any]:
    checks = {
        "ingest": {
            "ok": False,
            "db": False,
            "schema_versions": list(SCHEMA_VERSIONS),
            "payload_versions": list(PAYLOAD_VERSIONS),
            "max_body_bytes": thresholds["max_body_bytes"],
            "max_events_per_batch": thresholds["max_events_per_batch"],
        },
        "stage_worker": {
            "ok": False,
            "mode": thresholds["mode"],
            "fresh_workers": 0,
            "stale_workers": 0,
            "latest_heartbeat_at": None,
            "heartbeat_age_seconds": None,
            "stale_after_seconds": thresholds["stale_after_seconds"],
            "reaper_age_seconds": None,
            "reaper_stale_after_seconds": thresholds["reaper_stale_after_seconds"],
        },
        "queue": {
            "ok": False,
            "queued": 0,
            "retryable": 0,
            "running": 0,
            "oldest_queued_age_seconds": None,
            "consumed_in_window": 0,
            "max_oldest_seconds": thresholds["max_oldest_seconds"],
        },
        "projection": {
            "ok": False,
            "pending": 0,
            "oldest_pending_age_seconds": None,
            "last_progress_at": None,
            "progress_age_seconds": None,
            "stall_seconds": thresholds["projection_stall_seconds"],
        },
        "failures": {
            "ok": False,
            "failed_stages_in_window": 0,
            "window_seconds": thresholds["failed_window_seconds"],
            "max_failed_stages": thresholds["max_failed_stages"],
        },
        "legacy_handoff": {
            "ok": False,
            "active_legacy_jobs": 0,
            "max_active_legacy_jobs": thresholds["max_active_legacy_jobs"],
        },
    }
    return {
        "ready": False,
        "checked_at": checked_at,
        "reasons": ["db_unavailable"],
        "checks": checks,
        "thresholds": {
            "max_body_bytes": thresholds["max_body_bytes"],
            "max_events_per_batch": thresholds["max_events_per_batch"],
        },
    }


def _compute_projection(
    conn: sqlite3.Connection,
    current: dt.datetime,
) -> tuple[int, float | None, dt.datetime | None]:
    """SQL-side aggregation of complete generations awaiting projection."""
    placeholders = ",".join("?" for _ in REQUIRED_STAGES)
    try:
        pending_rows = conn.execute(
            "WITH complete AS ("
            " SELECT namespace, article_id, content_hash, hash_version, analysis_version,"
            " MAX(COALESCE(finished_at, updated_at)) AS last_finished"
            " FROM analysis_stage_runs"
            f" WHERE stage IN ({placeholders})"
            " AND status IN ('succeeded','skipped')"
            " AND NOT (status='skipped' AND COALESCE(error_category,'')='superseded')"
            " GROUP BY namespace, article_id, content_hash, hash_version, analysis_version"
            " HAVING COUNT(DISTINCT stage) = ?"
            "), active_gens AS ("
            " SELECT g.namespace, g.article_id, g.content_hash, g.hash_version,"
            " g.analysis_version, g.last_finished"
            " FROM complete g"
            " WHERE EXISTS ("
            "  SELECT 1 FROM ingest_events e"
            "  WHERE e.namespace = g.namespace AND e.article_id = g.article_id"
            "   AND e.content_hash = g.content_hash AND e.hash_version = g.hash_version"
            "   AND e.status IN ('accepted','duplicate')"
            "   AND json_extract(e.result_summary, '$.analysis_version') = g.analysis_version"
            " )"
            ")"
            " SELECT a.article_id, a.last_finished FROM active_gens a"
            " LEFT JOIN analyzed_articles ar ON ar.article_id = a.article_id"
            "  AND ar.content_hash = a.content_hash"
            "  AND ar.hash_version = a.hash_version"
            "  AND ar.analysis_version = a.analysis_version"
            "  AND ar.analysis_state IN ('complete','degraded')"
            " WHERE ar.article_id IS NULL",
            (*REQUIRED_STAGES, len(REQUIRED_STAGES)),
        ).fetchall()
    except sqlite3.OperationalError as exc:
        message = str(exc).lower()
        if "json_extract" not in message and "no such function" not in message:
            raise
        return _compute_projection_fallback(conn, current)
    pending = len(pending_rows)
    oldest_pending_finish: dt.datetime | None = None
    for row in pending_rows:
        parsed = _parse_ts(row["last_finished"])
        if parsed is not None and (
            oldest_pending_finish is None or parsed < oldest_pending_finish
        ):
            oldest_pending_finish = parsed
    oldest_age = _age_seconds(current, oldest_pending_finish)
    return pending, oldest_age, oldest_pending_finish


def _compute_projection_fallback(
    conn: sqlite3.Connection,
    current: dt.datetime,
) -> tuple[int, float | None, dt.datetime | None]:
    """Fallback for SQLite builds without JSON1: only complete generations are joined."""
    placeholders = ",".join("?" for _ in REQUIRED_STAGES)
    complete_rows = conn.execute(
        "SELECT namespace, article_id, content_hash, hash_version, analysis_version,"
        " MAX(COALESCE(finished_at, updated_at)) AS last_finished"
        " FROM analysis_stage_runs"
        f" WHERE stage IN ({placeholders})"
        " AND status IN ('succeeded','skipped')"
        " AND NOT (status='skipped' AND COALESCE(error_category,'')='superseded')"
        " GROUP BY namespace, article_id, content_hash, hash_version, analysis_version"
        " HAVING COUNT(DISTINCT stage) = ?",
        (*REQUIRED_STAGES, len(REQUIRED_STAGES)),
    ).fetchall()
    pending = 0
    oldest_pending_finish: dt.datetime | None = None
    for row in complete_rows:
        events = conn.execute(
            "SELECT result_summary FROM ingest_events"
            " WHERE namespace=? AND article_id=? AND content_hash=?"
            " AND hash_version=? AND status IN ('accepted','duplicate')",
            (
                row["namespace"],
                row["article_id"],
                row["content_hash"],
                row["hash_version"],
            ),
        ).fetchall()
        if not any(
            _summary_analysis_version(ev["result_summary"]) == str(row["analysis_version"])
            for ev in events
        ):
            continue
        analyzed = conn.execute(
            "SELECT 1 FROM analyzed_articles WHERE article_id=?"
            " AND content_hash=? AND hash_version=? AND analysis_version=?"
            " AND analysis_state IN ('complete','degraded')",
            (
                row["article_id"],
                row["content_hash"],
                row["hash_version"],
                row["analysis_version"],
            ),
        ).fetchone()
        if analyzed is not None:
            continue
        pending += 1
        parsed = _parse_ts(row["last_finished"])
        if parsed is not None and (
            oldest_pending_finish is None or parsed < oldest_pending_finish
        ):
            oldest_pending_finish = parsed
    return pending, _age_seconds(current, oldest_pending_finish), oldest_pending_finish


def _worker_health_rows(
    rows: list[Any],
    current: dt.datetime,
    *,
    stale_after_seconds: int,
    reaper_stale_after_seconds: int,
) -> dict[str, Any]:
    fresh = stale = stopped = 0
    latest_heartbeat: dt.datetime | None = None
    latest_reaper: dt.datetime | None = None
    reaper_invalid = False
    reaper_null_stale = False
    for raw in rows:
        try:
            row = dict(raw)
        except (TypeError, ValueError):
            continue
        heartbeat_dt = _parse_ts(row.get("heartbeat_at"))
        if heartbeat_dt is not None and (
            latest_heartbeat is None or heartbeat_dt > latest_heartbeat
        ):
            latest_heartbeat = heartbeat_dt
        if row.get("stopped_at"):
            stopped += 1
            continue
        age = _age_seconds(current, heartbeat_dt)
        if age is not None and age <= stale_after_seconds:
            fresh += 1
            raw_reaper = row.get("reaper_at")
            if raw_reaper:
                parsed = _parse_ts(raw_reaper)
                if parsed is None:
                    reaper_invalid = True
                elif latest_reaper is None or parsed > latest_reaper:
                    latest_reaper = parsed
            elif str(row.get("mode") or "worker") == "worker":
                # WP3 fix M2: a real worker must prove reaper progress. Rows from
                # old/manual heartbeats get a bounded grace window from started_at;
                # once past the reaper threshold a NULL reaper is stale.
                started_dt = _parse_ts(row.get("started_at"))
                started_age = (
                    _age_seconds(current, started_dt) if started_dt is not None else None
                )
                if started_age is None or started_age > reaper_stale_after_seconds:
                    reaper_null_stale = True
        else:
            stale += 1
    reasons: list[str] = []
    worker_ok = True
    if fresh > 0:
        pass
    elif not rows:
        reasons.append("worker_heartbeat_missing")
        worker_ok = False
    elif stale > 0:
        reasons.append("worker_heartbeat_stale")
        worker_ok = False
    else:
        reasons.append("worker_stopped")
        worker_ok = False
    reaper_age = _age_seconds(current, latest_reaper) if latest_reaper is not None else None
    reaper_ok = True
    if fresh > 0 and (
        reaper_invalid
        or reaper_null_stale
        or (reaper_age is not None and reaper_age > reaper_stale_after_seconds)
    ):
        reasons.append("worker_reaper_stale")
        reaper_ok = False
    return {
        "fresh_workers": fresh,
        "stale_workers": stale,
        "stopped_workers": stopped,
        "latest_heartbeat": latest_heartbeat,
        "reaper_age_seconds": reaper_age,
        "worker_ok": worker_ok,
        "reaper_ok": reaper_ok,
        "reasons": reasons,
    }


def operational_summary(
    settings: Any, *, now: dt.datetime | None = None
) -> dict[str, Any]:
    """Lightweight read-only worker/reaper/queue summary for /health and ingest gate."""
    current = now or dt.datetime.now(dt.timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=dt.timezone.utc)
    current = current.astimezone(dt.timezone.utc)
    thresholds = _thresholds(settings)
    mode = thresholds["mode"]
    try:
        from app import concurrency

        concurrency_stats = concurrency.fallback_stats()
    except Exception:
        concurrency_stats = {"fallback_count": 0, "degraded": False}
    base: dict[str, Any] = {
        "available": False,
        "checked_at": analysis_contract.format_utc(current),
        "mode": mode,
        "healthy": False,
        "reasons": [],
        "worker_reasons": [],
        "stale_after_seconds": thresholds["stale_after_seconds"],
        "reaper_stale_after_seconds": thresholds["reaper_stale_after_seconds"],
        "shared_concurrency": concurrency_stats,
        "worker": {
            "ok": False,
            "fresh_workers": 0,
            "stale_workers": 0,
            "stopped_workers": 0,
            "latest_heartbeat_at": None,
            "heartbeat_age_seconds": None,
            "reaper_age_seconds": None,
        },
        "queue": {
            "ok": False,
            "queued": 0,
            "retryable": 0,
            "running": 0,
            "oldest_queued_age_seconds": None,
            "max_oldest_seconds": thresholds["max_oldest_seconds"],
            "consumed_in_window": 0,
            "next_retry_at": None,
        },
    }
    conn: sqlite3.Connection | None = None
    try:
        conn = _connect_readonly(settings.db_path)
        conn.execute("BEGIN")
        ns_diag = namespace_guard.namespace_binding_diagnostics(
            conn,
            expected_namespace=analysis_contract.configured_namespace(),
            deep=False,
        )
        namespace_ok = ns_diag.get("state") == "bound_matching"
        namespace_reason = None
        if not namespace_ok:
            namespace_reason = (
                "namespace_binding_conflict"
                if ns_diag.get("conflict_type")
                else "namespace_binding_missing"
            )
        try:
            heartbeat_rows = conn.execute("SELECT * FROM stage_worker_heartbeats").fetchall()
        except sqlite3.OperationalError as exc:
            if "no such table" in str(exc).lower():
                heartbeat_rows = []
            else:
                raise
        hb = _worker_health_rows(
            heartbeat_rows,
            current,
            stale_after_seconds=thresholds["stale_after_seconds"],
            reaper_stale_after_seconds=thresholds["reaper_stale_after_seconds"],
        )
        worker_reasons = list(hb["reasons"])
        if mode != "worker":
            worker_reasons.insert(0, "stage_queue_mode_not_worker")
        worker_healthy = (
            mode == "worker" and hb["worker_ok"] and hb["reaper_ok"] and namespace_ok
        )
        counts = {"queued": 0, "running": 0, "retryable": 0}
        for row in conn.execute(
            "SELECT status, COUNT(*) AS n FROM analysis_stage_runs"
            " WHERE status IN ('queued','running','retryable') GROUP BY status"
        ):
            counts[str(row["status"])] = int(row["n"])
        oldest_row = conn.execute(
            "SELECT MIN(COALESCE(queued_at, created_at)) FROM analysis_stage_runs"
            " WHERE status IN ('queued','retryable')"
        ).fetchone()
        oldest_dt = _parse_ts(oldest_row[0]) if oldest_row is not None else None
        oldest_age = (
            _age_seconds(current, oldest_dt)
            if (counts["queued"] + counts["retryable"]) > 0
            else None
        )
        next_row = conn.execute(
            "SELECT MIN(next_attempt_at) FROM analysis_stage_runs"
            " WHERE status IN ('queued','retryable') AND next_attempt_at IS NOT NULL"
        ).fetchone()
        next_retry = str(next_row[0]) if next_row is not None and next_row[0] else None
        consumed_cutoff = analysis_contract.format_utc(
            current - dt.timedelta(seconds=max(0, thresholds["queue_stall_seconds"]))
        )
        consumed = int(
            conn.execute(
                "SELECT COUNT(*) FROM analysis_stage_runs"
                " WHERE status IN ('succeeded','failed','skipped')"
                " AND COALESCE(finished_at, updated_at, '') >= ?",
                (consumed_cutoff,),
            ).fetchone()[0]
        )
        running_fresh = False
        for row in conn.execute(
            "SELECT heartbeat_at FROM analysis_stage_runs WHERE status='running'"
        ):
            age = _age_seconds(current, _parse_ts(row["heartbeat_at"]))
            if age is not None and age <= thresholds["stale_after_seconds"]:
                running_fresh = True
                break
        queue_reasons: list[str] = []
        if (counts["queued"] + counts["retryable"]) > 0:
            if oldest_age is not None and oldest_age > thresholds["max_oldest_seconds"]:
                queue_reasons.append("queue_oldest_too_old")
            if consumed == 0 and not running_fresh:
                queue_reasons.append("queue_no_consumption")
        worker_block = {
            "ok": bool(hb["worker_ok"] and hb["reaper_ok"]),
            "fresh_workers": hb["fresh_workers"],
            "stale_workers": hb["stale_workers"],
            "stopped_workers": hb["stopped_workers"],
            "latest_heartbeat_at": (
                analysis_contract.format_utc(hb["latest_heartbeat"])
                if hb["latest_heartbeat"] is not None
                else None
            ),
            "heartbeat_age_seconds": _age_seconds(current, hb["latest_heartbeat"]),
            "reaper_age_seconds": hb["reaper_age_seconds"],
        }
        reasons = list(dict.fromkeys(worker_reasons + queue_reasons))
        if namespace_reason is not None:
            reasons.append(namespace_reason)
        return {
            **base,
            "available": True,
            "healthy": worker_healthy,
            "reasons": reasons,
            "worker_reasons": list(dict.fromkeys(worker_reasons)),
            "worker": worker_block,
            "queue": {
                "ok": not queue_reasons,
                "queued": counts["queued"],
                "retryable": counts["retryable"],
                "running": counts["running"],
                "oldest_queued_age_seconds": oldest_age,
                "max_oldest_seconds": thresholds["max_oldest_seconds"],
                "consumed_in_window": consumed,
                "next_retry_at": next_retry,
            },
        }
    except (sqlite3.Error, OSError):
        return {**base, "reasons": ["db_unavailable"], "worker_reasons": ["db_unavailable"]}
    finally:
        if conn is not None:
            try:
                conn.rollback()
            except sqlite3.Error:
                pass
            try:
                conn.close()
            except sqlite3.Error:
                pass


def collect_readiness(
    settings: Any,
    *,
    now: dt.datetime | None = None,
) -> tuple[int, dict[str, Any]]:
    """Compute readiness inside one read-only snapshot; returns (http_status, data)."""
    current = now or dt.datetime.now(dt.timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=dt.timezone.utc)
    current = current.astimezone(dt.timezone.utc)
    checked_at = analysis_contract.format_utc(current)
    thresholds = _thresholds(settings)
    conn: sqlite3.Connection | None = None
    try:
        conn = _connect_readonly(settings.db_path)
        conn.execute("BEGIN")
        conn.execute("SELECT 1 FROM ingest_events LIMIT 1").fetchone()
        ns_diag = namespace_guard.namespace_binding_diagnostics(
            conn, expected_namespace=analysis_contract.configured_namespace()
        )
        namespace_ok = ns_diag.get("state") == "bound_matching"
        namespace_reason = None
        if not namespace_ok:
            namespace_reason = (
                "namespace_binding_conflict"
                if ns_diag.get("conflict_type")
                else "namespace_binding_missing"
            )
        # --- ingest capability ---
        payload_versions = list(PAYLOAD_VERSIONS)
        ordering = ORDERING
        capability_ok = (
            1 in payload_versions
            and 2 in payload_versions
            and ordering == ORDERING
        )
        reasons: list[str] = []
        if not capability_ok:
            reasons.append("capability_unsupported_payload_version")
        if namespace_reason is not None:
            reasons.append(namespace_reason)
        ingest_ok = capability_ok and namespace_ok

        # --- stage_worker heartbeat ---
        mode = thresholds["mode"]
        stale_after = thresholds["stale_after_seconds"]
        reaper_stale_after = thresholds["reaper_stale_after_seconds"]
        try:
            heartbeat_rows = conn.execute(
                "SELECT * FROM stage_worker_heartbeats"
            ).fetchall()
        except sqlite3.OperationalError as exc:
            if "no such table" in str(exc).lower():
                heartbeat_rows = []
            else:
                raise
        hb = _worker_health_rows(
            heartbeat_rows,
            current,
            stale_after_seconds=stale_after,
            reaper_stale_after_seconds=reaper_stale_after,
        )
        fresh_workers = hb["fresh_workers"]
        stale_workers = hb["stale_workers"]
        latest_heartbeat = hb["latest_heartbeat"]
        worker_ok = mode == "worker" and hb["worker_ok"] and hb["reaper_ok"]
        if mode != "worker":
            reasons.append("stage_queue_mode_not_worker")
        reasons.extend(hb["reasons"])

        # --- queue backlog / consumption ---
        stage_counts = {
            "queued": 0, "running": 0, "retryable": 0,
            "succeeded": 0, "failed": 0, "skipped": 0,
        }
        for row in conn.execute(
            "SELECT status, COUNT(*) AS n FROM analysis_stage_runs GROUP BY status"
        ):
            stage_counts[str(row["status"])] = int(row["n"])
        queued = stage_counts.get("queued", 0)
        retryable = stage_counts.get("retryable", 0)
        running = stage_counts.get("running", 0)
        oldest_row = conn.execute(
            "SELECT MIN(COALESCE(queued_at, created_at)) AS oldest"
            " FROM analysis_stage_runs WHERE status IN ('queued','retryable')"
        ).fetchone()
        oldest_raw = oldest_row["oldest"] if oldest_row is not None else None
        oldest_dt = _parse_ts(oldest_raw)
        oldest_age = (
            _age_seconds(current, oldest_dt)
            if (queued + retryable) > 0
            else None
        )
        queue_window = thresholds["queue_stall_seconds"]
        consumed_cutoff = analysis_contract.format_utc(
            current - dt.timedelta(seconds=max(0, queue_window))
        )
        consumed_in_window = int(
            conn.execute(
                "SELECT COUNT(*) FROM analysis_stage_runs"
                " WHERE status IN ('succeeded','failed','skipped')"
                " AND COALESCE(finished_at, updated_at, '') >= ?",
                (consumed_cutoff,),
            ).fetchone()[0]
        )
        running_fresh = False
        for row in conn.execute(
            "SELECT heartbeat_at FROM analysis_stage_runs WHERE status='running'"
        ):
            hb_dt = _parse_ts(row["heartbeat_at"])
            age = _age_seconds(current, hb_dt)
            if age is not None and age <= stale_after:
                running_fresh = True
                break
        queue_ok = True
        if queued + retryable > 0:
            if oldest_age is not None and oldest_age > thresholds["max_oldest_seconds"]:
                reasons.append("queue_oldest_too_old")
                queue_ok = False
            if consumed_in_window == 0 and not running_fresh:
                reasons.append("queue_no_consumption")
                queue_ok = False

        # --- projection progress ---
        pending, oldest_pending_age, _ = _compute_projection(conn, current)
        progress_row = conn.execute("SELECT MAX(analyzed_at) FROM analyzed_articles").fetchone()
        progress_raw = progress_row[0] if progress_row is not None else None
        progress_dt = _parse_ts(progress_raw)
        last_progress_at = (
            analysis_contract.format_utc(progress_dt) if progress_dt is not None else None
        )
        progress_age = _age_seconds(current, progress_dt)
        projection_ok = True
        if pending > 0 and (
            progress_age is None or progress_age > thresholds["projection_stall_seconds"]
        ):
            reasons.append("projection_stalled")
            projection_ok = False

        # --- failed stages threshold ---
        failed_window = thresholds["failed_window_seconds"]
        failed_cutoff = analysis_contract.format_utc(
            current - dt.timedelta(seconds=max(0, failed_window))
        )
        failed_count = int(
            conn.execute(
                "SELECT COUNT(*) FROM analysis_stage_runs WHERE status='failed'"
                " AND COALESCE(finished_at, updated_at, '') >= ?",
                (failed_cutoff,),
            ).fetchone()[0]
        )
        failures_ok = failed_count <= thresholds["max_failed_stages"]
        if not failures_ok:
            reasons.append("failed_stages_threshold")

        # --- legacy job handoff ---
        active_legacy = int(
            conn.execute(
                "SELECT COUNT(*) FROM analysis_jobs WHERE status IN ('queued','running')"
            ).fetchone()[0]
        )
        legacy_ok = active_legacy <= thresholds["max_active_legacy_jobs"]
        if not legacy_ok:
            reasons.append("legacy_jobs_active")

        checks: dict[str, dict[str, Any]] = {
            "ingest": {
                "ok": ingest_ok,
                "db": True,
                "schema_versions": list(SCHEMA_VERSIONS),
                "payload_versions": payload_versions,
                "max_body_bytes": thresholds["max_body_bytes"],
                "max_events_per_batch": thresholds["max_events_per_batch"],
                "namespace_binding": {
                    "ok": namespace_ok,
                    "state": ns_diag.get("state"),
                    "namespace_count": ns_diag.get("namespace_count"),
                    "conflict_type": ns_diag.get("conflict_type"),
                },
            },
            "stage_worker": {
                "ok": worker_ok,
                "mode": mode,
                "fresh_workers": fresh_workers,
                "stale_workers": stale_workers,
                "latest_heartbeat_at": (
                    analysis_contract.format_utc(latest_heartbeat)
                    if latest_heartbeat is not None
                    else None
                ),
                "heartbeat_age_seconds": _age_seconds(current, latest_heartbeat),
                "stale_after_seconds": stale_after,
                "reaper_age_seconds": hb["reaper_age_seconds"],
                "reaper_stale_after_seconds": reaper_stale_after,
            },
            "queue": {
                "ok": queue_ok,
                "queued": queued,
                "retryable": retryable,
                "running": running,
                "oldest_queued_age_seconds": oldest_age,
                "consumed_in_window": consumed_in_window,
                "max_oldest_seconds": thresholds["max_oldest_seconds"],
            },
            "projection": {
                "ok": projection_ok,
                "pending": pending,
                "oldest_pending_age_seconds": oldest_pending_age,
                "last_progress_at": last_progress_at,
                "progress_age_seconds": progress_age,
                "stall_seconds": thresholds["projection_stall_seconds"],
            },
            "failures": {
                "ok": failures_ok,
                "failed_stages_in_window": failed_count,
                "window_seconds": failed_window,
                "max_failed_stages": thresholds["max_failed_stages"],
            },
            "legacy_handoff": {
                "ok": legacy_ok,
                "active_legacy_jobs": active_legacy,
                "max_active_legacy_jobs": thresholds["max_active_legacy_jobs"],
            },
        }
        # 去重并保持确定性顺序（能力 -> worker -> 队列 -> 投影 -> failed -> legacy）。
        deduped: list[str] = []
        for reason in reasons:
            if reason not in deduped:
                deduped.append(reason)
        ready = all(bool(check.get("ok")) for check in checks.values())
        data = {
            "ready": ready,
            "checked_at": checked_at,
            "reasons": deduped,
            "checks": checks,
            "thresholds": {
                "max_body_bytes": thresholds["max_body_bytes"],
                "max_events_per_batch": thresholds["max_events_per_batch"],
            },
        }
        return (200 if ready else 503), data
    except (sqlite3.Error, OSError):
        return 503, _db_unavailable_data(checked_at=checked_at, thresholds=thresholds)
    finally:
        if conn is not None:
            try:
                conn.rollback()
            except sqlite3.Error:
                pass
            try:
                conn.close()
            except sqlite3.Error:
                pass
