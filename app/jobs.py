"""In-process async analyze jobs backed by the analysis_jobs table.

SQLite has one writer, so the executor is deliberately single-threaded: the
pipeline itself fans out LLM calls, while persistence stays on one thread.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
import math
import sqlite3
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from app import analysis_contract, db, idempotency, stage_queue, telemetry
from app.llm import LLMBudgetExceeded, LLMError, LLMPauseError
from app.lockfile import ProcessFileLock, job_lease_lock
from app.pipeline import analyze_batch
from app.prune import prune
from app.settings import Settings

LOG = logging.getLogger("news_insight.jobs")


class JobQueueFull(RuntimeError):
    """排队作业达到上限；调用方应返回 429，而不是无限堆任务。"""


# 同步 /v1/analyze 与后台 job 共享：同一时刻只允许一个分析批次，避免重复烧 token。
# 使用文件锁而不是纯 threading.Lock：API 多 worker 时，锁必须跨进程生效。
ANALYZE_LOCK = ProcessFileLock()

# 提交作业只是几行 INSERT/UPDATE，等 30 秒写锁没有意义：拿不到锁就该立刻告诉
# 客户端稍后重试（main 的 OperationalError 处理器把它映射成 503 + Retry-After）。
# 真正跑批次的连接仍走 db.connect 的 30s——长任务抢不到锁时等待更合理。
_SUBMIT_BUSY_TIMEOUT_MS = 3000

_JOB_TIME_FIELDS = (
    "created_at",
    "started_at",
    "finished_at",
    "heartbeat_at",
    "retry_after_at",
    "last_recovery_at",
    "cancel_requested_at",
)


def format_job_time(value: Any) -> Any:
    """API boundary: legacy SQL timestamps / RFC3339 -> RFC3339 UTC ms Z.

    DB values and SQL ordering are untouched; null/invalid values are preserved.
    """
    if value is None or not str(value).strip():
        return value
    parsed = analysis_contract.parse_utc(value)
    if parsed is None:
        return value
    return analysis_contract.format_utc(parsed)


def normalize_job_times(job: dict[str, Any]) -> dict[str, Any]:
    out = dict(job)
    for key in _JOB_TIME_FIELDS:
        if key in out and out[key] is not None:
            out[key] = format_job_time(out[key])
    if str(out.get("status") or "") == "cancelled":
        if out.get("cancel_requested_at") is None:
            out["cancel_requested_at"] = out.get("finished_at")
        out["cancel_requested_at"] = format_job_time(out.get("cancel_requested_at"))
        out["terminal_reason"] = "cancelled"
    return out


def _cancel_unfinished_stages(
    conn: sqlite3.Connection, run_id: int, now_iso: str
) -> int:
    cur = conn.execute(
        "UPDATE analysis_stage_runs SET status='cancelled', error_category='cancelled',"
        " error_summary='job cancelled', lease_owner=NULL, lease_until=NULL,"
        " next_attempt_at=NULL, retry_after_at=NULL, finished_at=COALESCE(finished_at, ?),"
        " updated_at=? WHERE analysis_run_id=? AND status IN ('queued','retryable','running')",
        (now_iso, now_iso, int(run_id)),
    )
    return int(cur.rowcount)


def _other_active_jobs_on_run(
    conn: sqlite3.Connection, run_id: int, exclude_job_id: str
) -> int:
    try:
        row = conn.execute(
            "SELECT COUNT(DISTINCT j.id) FROM analysis_jobs j"
            " WHERE j.id<>? AND j.status IN ('queued','running')"
            " AND (j.analysis_run_id=? OR EXISTS ("
            "   SELECT 1 FROM analysis_job_runs l"
            "   WHERE l.job_id=j.id AND l.analysis_run_id=?))",
            (exclude_job_id, int(run_id), int(run_id)),
        ).fetchone()
    except sqlite3.OperationalError:
        row = conn.execute(
            "SELECT COUNT(*) FROM analysis_jobs WHERE analysis_run_id=? AND id<>?"
            " AND status IN ('queued','running')",
            (int(run_id), exclude_job_id),
        ).fetchone()
    return int(row[0] or 0) if row is not None else 0


def _stage_run_ids_for_job(
    conn: sqlite3.Connection, job_id: str, primary_run_id: int | None = None
) -> list[int]:
    """Linked runs of this job that currently own at least one stage row."""
    linked = stage_queue.job_run_ids(conn, job_id, primary_run_id)
    if not linked:
        return []
    placeholders = ",".join("?" for _ in linked)
    rows = conn.execute(
        "SELECT DISTINCT analysis_run_id FROM analysis_stage_runs"
        f" WHERE analysis_run_id IN ({placeholders})"
        " ORDER BY analysis_run_id",
        tuple(linked),
    ).fetchall()
    return [int(row[0]) for row in rows if row[0] is not None]


def _prelink_reused_run_dependencies(
    conn: sqlite3.Connection,
    *,
    job_id: str,
    namespace: str,
    events: list[dict[str, Any]],
    run_id: int,
    force: bool,
    now_iso: str,
) -> set[int]:
    """Register reused run dependencies before ingest commits (closes cancel race)."""
    linked: set[int] = set()
    if force:
        # Explicit force reruns go to the job's own primary run.
        return linked
    for ev in events:
        article_id = str(ev.get("article_id") or "")
        if not article_id:
            continue
        row = conn.execute(
            "SELECT content_hash, hash_version, analysis_run_id FROM ingest_events"
            " WHERE namespace=? AND article_id=?"
            " AND status IN ('accepted','duplicate') ORDER BY rowid DESC LIMIT 1",
            (namespace, article_id),
        ).fetchone()
        if row is None or row["analysis_run_id"] is None:
            continue
        if (
            str(row["content_hash"] or "") != str(ev.get("content_hash") or "")
            or str(row["hash_version"] or "") != str(ev.get("hash_version") or "")
        ):
            continue
        reused_run = int(row["analysis_run_id"])
        if reused_run == int(run_id):
            continue
        stage_queue.link_job_run(conn, job_id, reused_run, now_iso)
        linked.add(reused_run)
    return linked


_UNSET = object()


def _update_job_row(
    conn: sqlite3.Connection,
    job_id: str,
    *,
    allowed_statuses: tuple[str, ...] | None = None,
    status: str | None = None,
    result: dict[str, Any] | None = None,
    error: str | None = None,
    started: bool = False,
    finished: bool = False,
    analysis_run_id: int | None = None,
    heartbeat: bool = False,
    retry_after_at: Any = _UNSET,
    error_category: str | None = None,
    partial: bool | None = None,
    degraded: bool | None = None,
    progress: dict[str, Any] | None = None,
    recovery_attempts: int | None = None,
    last_recovery_at: Any = _UNSET,
    enqueue_complete: int | None = None,
) -> bool:
    """State-conditioned job update; delegates to db.update_analysis_job.

    Returns False when the row was already cancelled/terminal, and leaves the
    transaction open so linked run writes share the same boundary.
    """
    kwargs: dict[str, Any] = {
        "status": status,
        "result": result,
        "error": error,
        "started": started,
        "finished": finished,
        "analysis_run_id": analysis_run_id,
        "heartbeat": heartbeat,
        "error_category": error_category,
        "partial": partial,
        "degraded": degraded,
        "progress": progress,
        "recovery_attempts": recovery_attempts,
        "enqueue_complete": enqueue_complete,
        "allowed_statuses": allowed_statuses,
        "commit": False,
    }
    if retry_after_at is not _UNSET:
        kwargs["retry_after_at"] = retry_after_at
    if last_recovery_at is not _UNSET:
        kwargs["last_recovery_at"] = last_recovery_at
    return db.update_analysis_job(conn, job_id, **kwargs)


def _stage_job_articles(settings: Settings, limit: int) -> tuple[list[dict[str, Any]], int, int]:
    """Pull upstream articles for a stage-mode job (network only, no LLM)."""
    from app.news_client import NewsClient

    client = NewsClient(settings)
    try:
        fetched, mode = client.list_articles(limit=limit)
        unique = []
        seen: set[str] = set()
        for art in fetched:
            if not art.id or not art.title or art.id in seen:
                continue
            seen.add(art.id)
            unique.append(art)
        hydrated = (
            {art.id: art for art in client.hydrate_bodies(unique, mode)} if unique else {}
        )
    finally:
        client.close()
    scanned = len(unique)
    errors = 0
    out: list[dict[str, Any]] = []
    for art in unique:
        current = hydrated.get(art.id, art)
        if not current.body_ok or not current.body.strip():
            errors += 1
            continue
        out.append(
            {
                "id": current.id,
                "source": current.source,
                "url": current.url,
                "title": current.title,
                "published_at": current.published_at,
                "published_at_utc": current.published_at_utc,
                "timezone": current.timezone,
                "content": current.content,
                "raw_content": current.raw_content,
                "body_html": current.body_html,
                "content_length": current.content_length,
                "updated_at": current.updated_at,
            }
        )
    return out, scanned, errors


def _mark_stale_legacy_jobs(
    conn: sqlite3.Connection, settings: Settings, data_dir: str | Path
) -> int:
    """Mark interrupted legacy jobs failed; never clobber ledger-backed stage jobs."""
    rows = conn.execute(
        "SELECT id, status, error, error_category, analysis_run_id FROM analysis_jobs"
        " WHERE status IN ('queued','running')"
    ).fetchall()
    marked = 0
    for row in rows:
        job_id = str(row["id"])
        if db.is_paused_job(row["status"], row["error"], row["error_category"]):
            continue
        run_id = row["analysis_run_id"]
        if settings.stage_queue_mode != "off" and run_id is not None:
            has_stage = conn.execute(
                "SELECT 1 FROM analysis_stage_runs WHERE analysis_run_id=? LIMIT 1",
                (int(run_id),),
            ).fetchone()
            if has_stage is not None:
                # A free lease proves the enqueue owner died, not that every
                # chunk was enqueued. Record an explicit interruption instead
                # of silently closing the marker as a complete batch.
                lease = job_lease_lock(Path(data_dir), job_id)
                if lease.acquire(blocking=False):
                    try:
                        job_row = conn.execute(
                            "SELECT enqueue_complete FROM analysis_jobs WHERE id=?",
                            (job_id,),
                        ).fetchone()
                        incomplete = (
                            job_row is not None
                            and job_row["enqueue_complete"] is not None
                            and int(job_row["enqueue_complete"]) == 0
                        )
                        if incomplete:
                            result = json.dumps(
                                {
                                    "interrupted": True,
                                    "reason": "enqueue_interrupted",
                                    "run_id": int(run_id) if run_id is not None else None,
                                },
                                ensure_ascii=False,
                            )
                            changed = conn.execute(
                                "UPDATE analysis_jobs SET status='failed', error=?,"
                                " error_category='enqueue_interrupted', result=?, partial=1,"
                                " finished_at=?, heartbeat_at=?, enqueue_complete=1"
                                " WHERE id=? AND status IN ('queued','running')"
                                " AND COALESCE(enqueue_complete,1)=0",
                                (
                                    "enqueue_interrupted: 入队进程异常退出，批次未完整入队",
                                    result,
                                    db._now(),
                                    db._now_utc(),
                                    job_id,
                                ),
                            )
                            if changed.rowcount:
                                LOG.warning(
                                    "标记入队中断的作业为 failed %s",
                                    job_id[:8],
                                )
                                conn.commit()
                    finally:
                        lease.release()
                stage_queue.refresh_run_status(conn, int(run_id))
                continue
        lease = job_lease_lock(Path(data_dir), job_id)
        if not lease.acquire(blocking=False):
            continue
        try:
            cur = conn.execute(
                "UPDATE analysis_jobs SET status='failed',"
                " error=COALESCE(error, '进程重启，任务中断'), finished_at=?"
                " WHERE id=? AND status IN ('queued','running')",
                (db._now(), job_id),
            )
            if cur.rowcount and run_id is not None:
                stamp = analysis_contract.format_utc()
                conn.execute(
                    "UPDATE analysis_runs SET status='failed',"
                    " finished_at=COALESCE(finished_at, ?),"
                    " error_category=COALESCE(NULLIF(error_category,''),'legacy_job_failed'),"
                    " error_summary=COALESCE(NULLIF(error_summary,''),'stale legacy job'),"
                    " retry_after_at=NULL, lease_owner=NULL, lease_until=NULL, updated_at=?"
                    " WHERE id=? AND status IN ('queued','running')",
                    (stamp, stamp, int(run_id)),
                )
            conn.commit()
            marked += int(cur.rowcount)
        finally:
            lease.release()
    return marked


class JobManager:
    def __init__(self, settings: Settings, lock: ProcessFileLock | None = None) -> None:
        self.settings = settings
        # 每个 app/JobManager 持有自己的锁实例（路径绑定本实例的 data_dir）：
        # 同一进程多次 create_app 时，不会因为全局 ANALYZE_LOCK 被后一次
        # bind_data_dir 改写而让先创建的 app 锁到别的目录。
        self._lock = lock or ProcessFileLock(data_dir=settings.data_dir)
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="analyze-job")
        self._submit_lock = threading.Lock()
        self._recovery_stop = threading.Event()
        self._recovery_thread: threading.Thread | None = None

    def start(self) -> None:
        """Mark jobs interrupted by a previous process as failed, not silently stuck."""
        self._start_recovery_thread()
        # 多 worker 下每个进程都会启动；只有拿到分析锁的进程才能确认没有
        # 其他 worker 正在跑批次，此时标记 stale 才安全。拿不到锁就跳过，
        # 避免滚动重启/崩溃重生时把别人正在运行的 job 误标为 failed。
        if not self._lock.acquire(blocking=False):
            LOG.info("已有分析批次在运行，跳过中断任务标记")
            return
        try:
            conn = db.connect(self.settings.db_path)
            try:
                count = _mark_stale_legacy_jobs(conn, self.settings, self.settings.data_dir)
                if count:
                    LOG.warning("标记 %d 个中断的旧分析任务为 failed", count)
            except sqlite3.OperationalError as exc:
                # 只读部署下这里是一次 UPDATE，必然失败。它的作用只是把上次进程
                # 崩溃留下的 running 任务标成 failed；库都只读了，本来就跑不了新的
                # 分析任务，跳过不影响可用性。冒泡出去会让 lifespan 直接失败，
                # 整个服务（含只读检索）起不来。
                if db.is_readonly_error(exc):
                    LOG.debug("数据库只读，跳过中断任务标记：%s", exc)
                else:
                    raise
            finally:
                conn.close()
        finally:
            self._lock.release()

    def shutdown(self) -> None:
        self._recovery_stop.set()
        thread = self._recovery_thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=2.0)
        self._recovery_thread = None
        self._executor.shutdown(wait=False, cancel_futures=True)

    def _start_recovery_thread(self) -> None:
        if not bool(getattr(self.settings, "job_auto_recovery_enabled", False)):
            return
        existing = self._recovery_thread
        if existing is not None and existing.is_alive():
            return
        self._recovery_stop.clear()
        thread = threading.Thread(
            target=self._recovery_loop, name="news-insight-job-recovery", daemon=True
        )
        thread.start()
        self._recovery_thread = thread

    def _recovery_loop(self) -> None:
        interval = max(1.0, float(getattr(self.settings, "job_recovery_interval_seconds", 15.0)))
        while not self._recovery_stop.wait(interval):
            try:
                self.recover_due_jobs()
            except Exception:
                LOG.exception("自动恢复暂停作业失败")

    def submit(
        self,
        *,
        limit: int,
        force: bool,
        concurrency: int | None = None,
        idempotency_ctx: idempotency.IdempotencyContext | None = None,
        response_builder: Any = None,
    ) -> Any:
        """提交作业；带 idempotency_ctx 时返回 (job, replay_record) 并在同事务落键。"""
        payload = {"limit": limit, "force": force, "concurrency": concurrency}
        job_lock: ProcessFileLock | None = None
        with self._submit_lock:
            conn = db.connect(self.settings.db_path, busy_timeout_ms=_SUBMIT_BUSY_TIMEOUT_MS)
            try:
                # BEGIN IMMEDIATE serialises the read-check-insert across all
                # uvicorn workers (the in-process lock only covers one worker).
                conn.execute("BEGIN IMMEDIATE")
                if idempotency_ctx is not None:
                    hit = idempotency.lookup(conn, idempotency_ctx)
                    if hit is not None:
                        conn.rollback()
                        return None, hit
                existing = db.find_active_job(conn, payload)
                if existing is not None:
                    if idempotency_ctx is not None:
                        body = (
                            response_builder(existing)
                            if response_builder is not None
                            else {"code": 0, "msg": "ok", "data": existing}
                        )
                        idempotency.store(
                            conn, idempotency_ctx, status_code=202, body=body
                        )
                        conn.commit()
                        return existing, None
                    conn.rollback()
                    return existing
                active = db.count_active_analysis_jobs(conn)
                if active >= self.settings.max_pending_jobs:
                    raise JobQueueFull(
                        f"排队作业已达上限 {self.settings.max_pending_jobs}，请稍后重试"
                    )
                job_id = uuid.uuid4().hex
                # 所属权租约：从 INSERT 前一直持有到终态写完。stale 回收只有
                # 在确认这把锁没人持有时才敢动，排队窗口的活作业不会被误标。
                lease = job_lease_lock(self.settings.data_dir, job_id)
                if not lease.acquire(blocking=False):
                    raise RuntimeError(f"无法获取分析作业 {job_id} 的所属权租约")
                job_lock = lease
                db.create_analysis_job(conn, job_id=job_id, payload=payload, commit=False)
                job = db.get_analysis_job(conn, job_id)
                if idempotency_ctx is not None:
                    body = (
                        response_builder(job)
                        if response_builder is not None
                        else {"code": 0, "msg": "ok", "data": job}
                    )
                    idempotency.store(
                        conn, idempotency_ctx, status_code=202, body=body
                    )
                conn.commit()
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                if job_lock is not None:
                    job_lock.release()
                raise
            finally:
                conn.close()
        assert job_lock is not None
        try:
            future = self._executor.submit(
                self._run, job_id, limit, force, concurrency, job_lock
            )
        except BaseException:
            job_lock.release()
            raise
        future.add_done_callback(lambda f: job_lock.release() if f.cancelled() else None)
        assert job is not None
        if idempotency_ctx is not None:
            return job, None
        return job

    def _run(
        self,
        job_id: str,
        limit: int,
        force: bool,
        concurrency: int | None,
        job_lock: ProcessFileLock | None = None,
        lock_held: bool = False,
    ) -> None:
        stage_mode = self.settings.stage_queue_mode != "off"
        lock_owned = bool(lock_held)
        try:
            if stage_mode:
                self._run_stage_job(job_id, limit, force, concurrency)
            else:
                if not lock_owned:
                    if not self._lock.acquire(blocking=False):
                        self._finish_failed(
                            job_id, JobQueueFull("已有分析任务在运行，请稍后重试")
                        )
                        return
                    lock_owned = True
                self._run_job(job_id, limit, force, concurrency)
        finally:
            if job_lock is not None:
                job_lock.release()
            if lock_owned:
                try:
                    self._lock.release()
                except Exception:
                    LOG.debug("释放预持有分析锁失败", exc_info=False)

    def _run_stage_job(
        self, job_id: str, limit: int, force: bool, concurrency: int | None
    ) -> None:
        """STAGE_QUEUE_MODE != off: enqueue durable stages and project from ledger.

        The legacy analyze_batch path is never used here; stage executors do the
        paid work and stage_queue._sync_linked_job updates this job row.
        """
        from app import ingest

        namespace = analysis_contract.configured_namespace()
        versions = ingest.stage_versions(self.settings)
        analysis_version = ingest.analysis_version_for(versions)
        now_iso = analysis_contract.format_utc()
        conn = db.connect(self.settings.db_path)
        try:
            cur = conn.execute(
                "UPDATE analysis_jobs SET status='running',"
                " started_at=COALESCE(started_at, ?), heartbeat_at=?,"
                " enqueue_complete=0"
                " WHERE id=? AND status='queued'",
                (db._now(), now_iso, job_id),
            )
            conn.commit()
            if cur.rowcount != 1:
                row = conn.execute(
                    "SELECT status FROM analysis_jobs WHERE id=?", (job_id,)
                ).fetchone()
                if row is None or str(row["status"]) != "running":
                    return
            run_id = db.create_analysis_run(
                conn,
                trigger="job",
                job_id=job_id,
                namespace=namespace,
                mode="job",
                analysis_version=analysis_version,
                params={"limit": limit, "force": force, "concurrency": concurrency},
                status="queued",
                now=now_iso,
                commit=False,
            )
            stage_queue.link_job_run(conn, job_id, run_id, now_iso)
            conn.execute(
                "UPDATE analysis_jobs SET analysis_run_id=? WHERE id=? AND status<>'cancelled'",
                (run_id, job_id),
            )
            conn.commit()
        finally:
            conn.close()
        try:
            summary = self._enqueue_stage_job(
                job_id=job_id,
                run_id=run_id,
                namespace=namespace,
                limit=limit,
                force=force,
            )
        except Exception as exc:
            self._finish_failed(job_id, exc)
            return
        effective_run_id = int(summary.get("adopted_run_id") or run_id)
        summary_json = (
            json.dumps(summary, ensure_ascii=False)
            if summary.get("scanned") is not None else None
        )
        conn = db.connect(self.settings.db_path)
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT status, partial FROM analysis_jobs WHERE id=?", (job_id,)
            ).fetchone()
            now_iso = analysis_contract.format_utc()
            if row is not None and str(row["status"]) == "cancelled":
                if summary_json is not None:
                    conn.execute(
                        "UPDATE analysis_jobs SET enqueue_complete=1, result=? WHERE id=?",
                        (summary_json, job_id),
                    )
                else:
                    conn.execute(
                        "UPDATE analysis_jobs SET enqueue_complete=1 WHERE id=?", (job_id,)
                    )
                target_runs = set(stage_queue.job_run_ids(conn, job_id, effective_run_id))
                target_runs.update({int(run_id), int(effective_run_id)})
                for target_run in sorted(target_runs):
                    if _other_active_jobs_on_run(conn, target_run, job_id):
                        continue
                    _cancel_unfinished_stages(conn, target_run, now_iso)
                    conn.execute(
                        "UPDATE analysis_runs SET status='cancelled',"
                        " finished_at=COALESCE(finished_at, ?), error_category='cancelled',"
                        " error_summary='job cancelled', retry_after_at=NULL, lease_owner=NULL,"
                        " lease_until=NULL, updated_at=? WHERE id=? AND status IN ('queued','running')",
                        (now_iso, now_iso, target_run),
                    )
                conn.commit()
                return
            run_row = conn.execute(
                "SELECT status FROM analysis_runs WHERE id=?", (effective_run_id,)
            ).fetchone()
            if run_row is None or str(run_row["status"]) == "aborted":
                fallback_row = None
                if effective_run_id != run_id:
                    fallback_row = conn.execute(
                        "SELECT status FROM analysis_runs WHERE id=?", (run_id,)
                    ).fetchone()
                if (
                    effective_run_id != run_id
                    and fallback_row is not None
                    and str(fallback_row["status"]) != "aborted"
                ):
                    effective_run_id = run_id
                    conn.execute(
                        "UPDATE analysis_jobs SET analysis_run_id=?"
                        " WHERE id=? AND status<>'cancelled'",
                        (effective_run_id, job_id),
                    )
                else:
                    _update_job_row(
                        conn,
                        job_id,
                        allowed_statuses=("queued", "running"),
                        status="failed",
                        error="stage_run_unavailable",
                        finished=True,
                        heartbeat=True,
                        retry_after_at="",
                        error_category="internal",
                        enqueue_complete=1,
                    )
                    conn.commit()
                    return
            if effective_run_id != run_id:
                conn.execute(
                    "UPDATE analysis_jobs SET analysis_run_id=? WHERE id=? AND status<>'cancelled'",
                    (effective_run_id, job_id),
                )
            rejected = int((summary.get("counts") or {}).get("rejected", 0) or 0)
            partial = bool((row["partial"] if row is not None else 0) or int(
                summary.get("errors") or 0
            ) > 0 or rejected > 0)
            sets = ["enqueue_complete = 1", "partial = ?"]
            args: list[Any] = [1 if partial else 0]
            if summary_json is not None:
                sets.append("result = ?")
                args.append(summary_json)
            args.extend([job_id, "queued", "running"])
            conn.execute(
                f"UPDATE analysis_jobs SET {', '.join(sets)}"
                " WHERE id=? AND status IN (?,?)",
                args,
            )
            conn.commit()
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()
        # Enqueue marker is closed; refresh every dependent run so terminal
        # aggregation can now project the final job state.
        conn = db.connect(self.settings.db_path)
        try:
            refresh_runs = stage_queue.job_run_ids(conn, job_id, effective_run_id)
            if int(effective_run_id) not in refresh_runs:
                refresh_runs.append(int(effective_run_id))
            for target_run in refresh_runs:
                stage_queue.refresh_run_status(conn, int(target_run))
        finally:
            conn.close()

    def _enqueue_stage_job(
        self,
        *,
        job_id: str,
        run_id: int,
        namespace: str,
        limit: int,
        force: bool,
    ) -> dict[str, Any]:
        from app import ingest

        articles, scanned, errors = _stage_job_articles(self.settings, limit)
        events: list[dict[str, Any]] = []
        for article in articles:
            ev = ingest.build_reconcile_event(
                namespace=namespace, article=article, origin="job"
            )
            ev["event_id"] = "job-" + hashlib.sha256(
                f"{job_id}|{ev['article_id']}|{ev['content_hash']}|{ev['hash_version']}".encode()
            ).hexdigest()[:40]
            events.append(ev)
        counts: dict[str, int] = {}
        existing_candidates: set[int] = set()
        for offset in range(0, len(events), ingest.MAX_EVENTS_PER_BATCH):
            chunk = events[offset : offset + ingest.MAX_EVENTS_PER_BATCH]
            # Register reused-run dependencies before ingest's own commit so
            # cancel(job1) can never observe the new job without its link.
            pre_conn = db.connect(self.settings.db_path)
            try:
                pre_conn.execute("BEGIN IMMEDIATE")
                status_row = pre_conn.execute(
                    "SELECT status FROM analysis_jobs WHERE id=?", (job_id,)
                ).fetchone()
                if status_row is not None and str(status_row["status"]) in (
                    "queued", "running"
                ):
                    prelinked = _prelink_reused_run_dependencies(
                        pre_conn,
                        job_id=job_id,
                        namespace=namespace,
                        events=chunk,
                        run_id=int(run_id),
                        force=bool(force),
                        now_iso=analysis_contract.format_utc(),
                    )
                    existing_candidates.update(prelinked)
                pre_conn.commit()
            except BaseException:
                if pre_conn.in_transaction:
                    pre_conn.rollback()
                raise
            finally:
                pre_conn.close()
            conn = db.connect(self.settings.db_path)
            try:
                def _job_still_active(check_conn: sqlite3.Connection) -> bool:
                    # Runs inside ingest_batch's own BEGIN IMMEDIATE transaction,
                    # so cancel() cannot interleave between check and enqueue.
                    status_row = check_conn.execute(
                        "SELECT status FROM analysis_jobs WHERE id=?", (job_id,)
                    ).fetchone()
                    return status_row is not None and str(status_row["status"]) in (
                        "queued", "running"
                    )

                result = ingest.ingest_batch(
                    conn,
                    self.settings,
                    {"schema_version": 1, "events": chunk},
                    trigger="job",
                    namespace=namespace,
                    analysis_run_id=int(run_id),
                    force=bool(force),
                    guard=_job_still_active,
                )
                if result.get("aborted"):
                    break
                for key, value in (result.get("summary", {}).get("counts") or {}).items():
                    counts[str(key)] = counts.get(str(key), 0) + int(value)
                link_now = analysis_contract.format_utc()
                for item in result.get("results") or []:
                    if not isinstance(item, dict):
                        continue
                    rid = item.get("analysis_run_id")
                    if isinstance(rid, int):
                        stage_queue.link_job_run(conn, job_id, rid, link_now)
                        if rid != int(run_id):
                            existing_candidates.add(rid)
                conn.commit()
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise
            finally:
                conn.close()
        adopted_run_id: int | None = None
        conn = db.connect(self.settings.db_path)
        try:
            conn.execute("BEGIN IMMEDIATE")
            now_iso = analysis_contract.format_utc()
            status_row = conn.execute(
                "SELECT status FROM analysis_jobs WHERE id=?", (job_id,)
            ).fetchone()
            job_active = (
                status_row is not None
                and str(status_row["status"]) in ("queued", "running")
            )
            if job_active:
                primary_has_stage = conn.execute(
                    "SELECT 1 FROM analysis_stage_runs WHERE analysis_run_id=? LIMIT 1",
                    (int(run_id),),
                ).fetchone()
                if primary_has_stage is None and existing_candidates:
                    scored: list[tuple[int, int]] = []
                    for candidate_id in sorted(existing_candidates):
                        candidate_run = conn.execute(
                            "SELECT status FROM analysis_runs WHERE id=?",
                            (candidate_id,),
                        ).fetchone()
                        if candidate_run is None or str(candidate_run["status"]) == "aborted":
                            continue
                        count_row = conn.execute(
                            "SELECT COUNT(*) FROM analysis_stage_runs WHERE analysis_run_id=?",
                            (candidate_id,),
                        ).fetchone()
                        count = int(count_row[0] or 0) if count_row is not None else 0
                        if count > 0:
                            scored.append((count, candidate_id))
                    if scored:
                        scored.sort()
                        adopted_run_id = int(scored[-1][1])
                requeue_run_id = adopted_run_id if adopted_run_id is not None else int(run_id)
                stage_queue.link_job_run(conn, job_id, requeue_run_id, now_iso)
                conn.execute(
                    "UPDATE analysis_stage_runs SET status='queued', error_category=NULL,"
                    " error_summary='', result_ref=NULL, engine=NULL, model=NULL, prompt_version=NULL,"
                    " fallback_reason='', degraded=0, lease_owner=NULL, lease_until=NULL,"
                    " lease_epoch=lease_epoch+1, next_attempt_at=NULL, retry_after_at=NULL,"
                    " finished_at=NULL, retry_count=0, budget_deferrals=0, updated_at=?,"
                    " queued_at=COALESCE(queued_at, ?)"
                    " WHERE analysis_run_id=? AND status='cancelled'",
                    (now_iso, now_iso, requeue_run_id),
                )
                if adopted_run_id is not None:
                    conn.execute(
                        "UPDATE analysis_runs SET status='queued', finished_at=NULL,"
                        " error_category=NULL, error_summary='', retry_after_at=NULL,"
                        " lease_owner=NULL, lease_until=NULL, updated_at=?"
                        " WHERE id=? AND status='cancelled'",
                        (now_iso, adopted_run_id),
                    )
                    conn.execute(
                        "UPDATE analysis_jobs SET analysis_run_id=?"
                        " WHERE id=? AND status<>'cancelled'",
                        (adopted_run_id, job_id),
                    )
                    conn.execute(
                        "UPDATE analysis_runs SET status='aborted', error_category='merged_into_job_run',"
                        " error_summary='merged into adopted job run',"
                        " finished_at=COALESCE(finished_at, ?), updated_at=?"
                        " WHERE id=? AND status IN ('queued','running')",
                        (now_iso, now_iso, int(run_id)),
                    )
                conn.commit()
            else:
                conn.rollback()
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()
        return {
            "run_id": int(run_id),
            "adopted_run_id": adopted_run_id,
            "job_id": job_id,
            "scanned": scanned,
            "errors": errors,
            "events": len(events),
            "merged_runs": 0,
            "counts": counts,
        }

    def _run_job(
        self,
        job_id: str,
        limit: int,
        force: bool,
        concurrency: int | None,
    ) -> None:
        run_id: int | None = None
        try:
            conn = db.connect(self.settings.db_path)
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT analysis_run_id FROM analysis_jobs WHERE id = ?", (job_id,)
                ).fetchone()
                run_id = (
                    int(row["analysis_run_id"])
                    if row is not None and row["analysis_run_id"] is not None
                    else None
                )
                status_row = conn.execute(
                    "SELECT status FROM analysis_jobs WHERE id=?", (job_id,)
                ).fetchone()
                if status_row is None or str(status_row["status"]) == "cancelled":
                    conn.rollback()
                    return
                if str(status_row["status"]) != "running":
                    if not _update_job_row(
                        conn,
                        job_id,
                        allowed_statuses=("queued", "running"),
                        status="running",
                        started=True,
                        heartbeat=True,
                        enqueue_complete=1,
                    ):
                        conn.rollback()
                        return
                if run_id is not None:
                    db.update_analysis_run(
                        conn,
                        run_id,
                        status="running",
                        started=True,
                        heartbeat=True,
                        error_category="",
                        error_summary="",
                        retry_after_at="",
                        attempts_delta=1,
                        commit=False,
                    )
                conn.commit()
            finally:
                conn.close()
        except Exception as exc:  # a DB error here used to leave the job queued forever
            LOG.error("设置任务运行状态失败 %s: %s", job_id, type(exc).__name__)
            try:
                conn = db.connect(self.settings.db_path)
                try:
                    conn.execute("BEGIN IMMEDIATE")
                    ok = _update_job_row(
                        conn,
                        job_id,
                        allowed_statuses=("queued", "running"),
                        status="failed",
                        error=self._error_text(exc),
                        finished=True,
                        error_category="internal",
                        heartbeat=True,
                        enqueue_complete=1,
                    )
                    if ok and run_id is not None:
                        db.update_analysis_run(
                            conn,
                            run_id,
                            status="failed",
                            finished=True,
                            error_category="internal",
                            commit=False,
                        )
                    conn.commit()
                except BaseException:
                    if conn.in_transaction:
                        conn.rollback()
                    raise
                finally:
                    conn.close()
            except Exception as exc2:
                LOG.error("回写任务失败状态也失败 %s: %s", job_id, type(exc2).__name__)
            return
        # 分析锁由 _run 统一持有到本函数返回（含终态写入）；不用阻塞等待：
        # 同步 /v1/analyze 正在跑长批时，job 若一直等锁会长时间显示 running。
        try:
            with telemetry.run_scope(job_id=job_id):
                result = analyze_batch(
                    self.settings, limit=limit, force=force, concurrency=concurrency
                )
        except LLMPauseError as exc:
            # 预算/熔断暂停：不把 job 标 failed/删除，保留 queued 状态等待恢复
            # 后由后续恢复流程（WP4）继续处理；已完成的阶段结果与 run 记录保留。
            self._pause_for_llm(job_id, exc)
            return
        except Exception as exc:  # job failure must be visible, never retried silently
            self._finish_failed(job_id, exc)
            return
        conn = db.connect(self.settings.db_path)
        try:
            # error="" 清掉可能残留的中断文案（例如被误标后又成功写回的旧实现）。
            partial = bool(isinstance(result, dict) and int(result.get("errors") or 0) > 0)
            conn.execute("BEGIN IMMEDIATE")
            # Condition the terminal write on an active status so a concurrent
            # cancel() (another worker/process) cannot be overwritten back to
            # succeeded/running.
            ok = _update_job_row(
                conn,
                job_id,
                allowed_statuses=("queued", "running"),
                status="succeeded",
                result=result if isinstance(result, dict) else None,
                error="",
                finished=True,
                heartbeat=True,
                retry_after_at="",
                error_category="",
                partial=partial,
                enqueue_complete=1,
            )
            if ok and run_id is not None:
                db.update_analysis_run(
                    conn,
                    run_id,
                    status="partial" if partial else "succeeded",
                    finished=True,
                    heartbeat=True,
                    error_category="partial" if partial else "",
                    error_summary="",
                    retry_after_at="",
                    commit=False,
                )
            conn.commit()
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()
        # 每批成功后顺手清理过期数据，长驻服务无需等重启
        try:
            prune(self.settings)
        except Exception:
            LOG.exception("批次成功后的定期清理失败")

    def _finish_failed(self, job_id: str, exc: BaseException) -> None:
        message = self._error_text(exc)
        LOG.error("分析任务失败 %s: %s", job_id, message)
        conn = db.connect(self.settings.db_path)
        try:
            run_id = getattr(exc, "run_id", None)
            conn.execute("BEGIN IMMEDIATE")
            ok = _update_job_row(
                conn,
                job_id,
                allowed_statuses=("queued", "running"),
                status="failed",
                error=message,
                result={"run_id": run_id} if run_id is not None else None,
                finished=True,
                heartbeat=True,
                retry_after_at="",
                error_category="internal",
                enqueue_complete=1,
            )
            if ok:
                self._finish_linked_run_failed(conn, job_id, message)
            conn.commit()
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()

    def _pause_for_llm(self, job_id: str, exc: BaseException) -> None:
        message = self._error_text(exc)
        LOG.warning("分析任务因 LLM 预算/熔断暂停并保留排队状态 %s: %s", job_id, message)
        category = "budget" if isinstance(exc, LLMBudgetExceeded) else "circuit_open"
        retry_at = (
            dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=60)
        ).strftime("%Y-%m-%dT%H:%M:%S.000Z")
        conn = db.connect(self.settings.db_path)
        try:
            conn.execute("BEGIN IMMEDIATE")
            # Never write a delayed pause back over a terminal cancelled job.
            ok = _update_job_row(
                conn,
                job_id,
                allowed_statuses=("queued", "running"),
                status="queued",
                error=message,
                heartbeat=True,
                retry_after_at=retry_at,
                error_category=category,
            )
            if ok:
                row = conn.execute(
                    "SELECT analysis_run_id FROM analysis_jobs WHERE id = ?", (job_id,)
                ).fetchone()
                if row is not None and row["analysis_run_id"] is not None:
                    db.update_analysis_run(
                        conn,
                        int(row["analysis_run_id"]),
                        status="queued",
                        heartbeat=True,
                        error_category=category,
                        error_summary=telemetry.sanitize_stored_error(message, self.settings),
                        retry_after_at=retry_at,
                        commit=False,
                    )
            conn.commit()
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()

    def _finish_linked_run_failed(
        self, conn: sqlite3.Connection, job_id: str, message: str
    ) -> None:
        row = conn.execute(
            "SELECT analysis_run_id FROM analysis_jobs WHERE id = ?", (job_id,)
        ).fetchone()
        if row is None or row["analysis_run_id"] is None:
            return
        db.update_analysis_run(
            conn,
            int(row["analysis_run_id"]),
            status="failed",
            finished=True,
            heartbeat=True,
            error_category="internal",
            error_summary=telemetry.sanitize_stored_error(message, self.settings),
            retry_after_at="",
            commit=False,
        )

    def cancel(self, job_id: str) -> dict:
        """Cancel an active job. Idempotent for already-cancelled jobs.

        Successful/skipped/failed stages are never rewound; unfinished stages
        become cancelled and are no longer claimable. The job row is terminal.
        """
        with self._submit_lock:
            conn = db.connect(self.settings.db_path, busy_timeout_ms=_SUBMIT_BUSY_TIMEOUT_MS)
            try:
                conn.execute("BEGIN IMMEDIATE")
                job = db.get_analysis_job(conn, job_id)
                if job is None:
                    raise LookupError(job_id)
                status = str(job.get("status") or "")
                if status == "cancelled":
                    conn.rollback()
                    return job
                if status not in ("queued", "running"):
                    raise ValueError("作业已结束，不能取消")
                now_iso = analysis_contract.format_utc()
                finished_old = db._now()
                run_id = job.get("analysis_run_id")
                linked_runs = stage_queue.job_run_ids(
                    conn, job_id, int(run_id) if run_id is not None else None
                )
                for target_run in linked_runs:
                    if _other_active_jobs_on_run(conn, target_run, job_id) == 0:
                        _cancel_unfinished_stages(conn, target_run, now_iso)
                        conn.execute(
                            "UPDATE analysis_runs SET status='cancelled',"
                            " finished_at=COALESCE(finished_at, ?), error_category='cancelled',"
                            " error_summary='job cancelled', retry_after_at=NULL, lease_owner=NULL,"
                            " lease_until=NULL, updated_at=? WHERE id=? AND status IN ('queued','running')",
                            (now_iso, now_iso, target_run),
                        )
                conn.execute(
                    "UPDATE analysis_jobs SET status='cancelled', finished_at=?, heartbeat_at=?,"
                    " error=NULL, error_category=NULL, retry_after_at=NULL, enqueue_complete=1"
                    " WHERE id=? AND status IN ('queued','running')",
                    (finished_old, now_iso, job_id),
                )
                conn.commit()
                job = db.get_analysis_job(conn, job_id)
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise
            finally:
                conn.close()
        return job or {}

    def _resume_stage_job_locked(
        self,
        conn: sqlite3.Connection,
        job_id: str,
        run_id: int,
        job: dict[str, Any],
        *,
        reset_recovery: bool = True,
        stage_run_ids: list[int] | None = None,
    ) -> dict[str, Any]:
        """Re-queue unfinished stage rows across every linked ledger run."""
        now_iso = analysis_contract.format_utc()
        now_dt = analysis_contract.parse_utc(now_iso) or dt.datetime.now(dt.timezone.utc)
        linked_runs = (
            [int(r) for r in stage_run_ids]
            if stage_run_ids is not None
            else _stage_run_ids_for_job(conn, job_id, int(run_id))
        )
        if not linked_runs:
            linked_runs = [int(run_id)]
        for target_run in linked_runs:
            conn.execute(
                "UPDATE analysis_stage_runs SET status='queued', error_category=NULL,"
                " error_summary='', result_ref=NULL, engine=NULL, model=NULL, prompt_version=NULL,"
                " fallback_reason='', degraded=0, lease_owner=NULL, lease_until=NULL,"
                " lease_epoch=lease_epoch+1, next_attempt_at=NULL, retry_after_at=NULL,"
                " finished_at=NULL, updated_at=?, queued_at=COALESCE(queued_at, ?)"
                " WHERE analysis_run_id=? AND status IN ('cancelled','queued','retryable')",
                (now_iso, now_iso, int(target_run)),
            )
        for target_run in linked_runs:
            conn.execute(
                "UPDATE analysis_runs SET status='queued', finished_at=NULL, error_category=NULL,"
                " error_summary='', retry_after_at=NULL, lease_owner=NULL, lease_until=NULL,"
                " started_at=COALESCE(started_at, ?), updated_at=? WHERE id=?",
                (now_iso, now_iso, int(target_run)),
            )
        conn.execute(
            "UPDATE analysis_jobs SET status='queued', finished_at=NULL, error='',"
            " error_category=NULL, retry_after_at=NULL, heartbeat_at=? WHERE id=?",
            (now_iso, job_id),
        )
        if reset_recovery:
            conn.execute(
                "UPDATE analysis_jobs SET recovery_attempts=0, last_recovery_at=NULL"
                " WHERE id=?",
                (job_id,),
            )
        for target_run in linked_runs:
            stage_queue.refresh_run_status(conn, int(target_run), now=now_dt)
        conn.commit()
        return db.get_analysis_job(conn, job_id) or job

    def resume(self, job_id: str) -> dict:
        """显式恢复被预算/熔断暂停的 queued 作业；不是暂停态时拒绝。

        分析锁在 claim 前以非阻塞方式取得并移交给后台执行线程：锁被其他批次
        占用时返回可重试错误且数据库保持 paused（不伪造 failed）。
        """
        job_lock: ProcessFileLock | None = None
        analyze_lock_held = False
        lock_handed_off = False
        original: dict[str, Any] | None = None
        with self._submit_lock:
            conn = db.connect(self.settings.db_path, busy_timeout_ms=_SUBMIT_BUSY_TIMEOUT_MS)
            try:
                conn.execute("BEGIN IMMEDIATE")
                job = db.get_analysis_job(conn, job_id)
                if job is None:
                    raise LookupError(job_id)
                status = str(job.get("status") or "")
                error = str(job.get("error") or "")
                category = str(job.get("error_category") or "")
                run_id_raw = job.get("analysis_run_id")
                stage_run_id: int | None = (
                    int(run_id_raw) if run_id_raw is not None else None
                )
                stage_run_ids = _stage_run_ids_for_job(conn, job_id, stage_run_id)
                if stage_run_ids:
                    if status in ("succeeded", "failed"):
                        raise ValueError("作业已结束，不能恢复")
                    if status not in ("cancelled", "queued", "running"):
                        raise ValueError("作业不是可恢复的暂停/取消状态")
                    if status == "cancelled":
                        placeholders = ",".join("?" for _ in stage_run_ids)
                        pending_row = conn.execute(
                            "SELECT COUNT(*) FROM analysis_stage_runs"
                            f" WHERE analysis_run_id IN ({placeholders})"
                            " AND status IN ('cancelled','queued','retryable')",
                            tuple(stage_run_ids),
                        ).fetchone()
                        pending_count = int(pending_row[0] or 0) if pending_row is not None else 0
                        if pending_count <= 0:
                            raise ValueError("作业没有可恢复的未完成阶段")
                    primary_run = (
                        stage_run_id if stage_run_id in stage_run_ids else stage_run_ids[0]
                    )
                    return self._resume_stage_job_locked(
                        conn, job_id, primary_run, job, stage_run_ids=stage_run_ids
                    )
                if not db.is_paused_job(status, error, category):
                    raise ValueError("作业不是可恢复的预算/熔断暂停状态")
                if not self._lock.acquire(blocking=False):
                    raise RuntimeError("已有分析任务在运行，请稍后再试")
                analyze_lock_held = True
                original = dict(job)
                lease = job_lease_lock(self.settings.data_dir, job_id)
                if not lease.acquire(blocking=False):
                    raise RuntimeError(f"无法获取分析作业 {job_id} 的所属权租约")
                job_lock = lease
                run_row = conn.execute(
                    "SELECT analysis_run_id FROM analysis_jobs WHERE id = ?", (job_id,)
                ).fetchone()
                db.update_analysis_job(
                    conn,
                    job_id,
                    status="queued",
                    error="",
                    error_category="",
                    retry_after_at="",
                    recovery_attempts=0,
                    last_recovery_at=None,
                )
                if run_row is not None and run_row["analysis_run_id"] is not None:
                    db.update_analysis_run(
                        conn,
                        int(run_row["analysis_run_id"]),
                        status="queued",
                        error_category="",
                        error_summary="",
                        retry_after_at="",
                        commit=True,
                    )
                conn.commit()
                payload = job.get("payload") or {}
                limit = int(payload.get("limit") or 1)
                force = bool(payload.get("force"))
                concurrency = payload.get("concurrency")
                job = db.get_analysis_job(conn, job_id)
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                if job_lock is not None:
                    job_lock.release()
                if analyze_lock_held and not lock_handed_off:
                    self._lock.release()
                raise
            finally:
                conn.close()
        assert job_lock is not None
        try:
            future = self._executor.submit(
                self._run, job_id, limit, force, concurrency, job_lock, True
            )
        except BaseException:
            job_lock.release()
            if analyze_lock_held:
                self._lock.release()
            if original is not None:
                self._restore_paused_fields(original)
            raise
        lock_handed_off = True

        def _release_if_cancelled(fut: Any) -> None:
            if fut.cancelled():
                job_lock.release()
                try:
                    self._lock.release()
                except Exception:
                    LOG.debug("释放预持有分析锁失败", exc_info=False)

        future.add_done_callback(_release_if_cancelled)
        return job or {}

    def _restore_paused_fields(self, original: dict[str, Any]) -> None:
        """Best-effort rollback when a resumed job could not be submitted."""
        job_id = str(original.get("id") or "")
        if not job_id:
            return
        try:
            conn = db.connect(self.settings.db_path)
            try:
                conn.execute(
                    "UPDATE analysis_jobs SET status = 'queued', error = ?, error_category = ?,"
                    " retry_after_at = ?, recovery_attempts = ?, last_recovery_at = ?"
                    " WHERE id = ?",
                    (
                        original.get("error"),
                        original.get("error_category"),
                        original.get("retry_after_at"),
                        int(original.get("recovery_attempts") or 0),
                        original.get("last_recovery_at"),
                        job_id,
                    ),
                )
                conn.commit()
            finally:
                conn.close()
        except Exception:
            LOG.exception("恢复暂停作业提交失败后的状态回滚失败 %s", job_id[:8])

    def _recover_due_stage_job(
        self, *, current: dt.datetime, limit: int, enabled: bool
    ) -> dict[str, Any] | None:
        """Auto-recover a ledger-backed paused job by re-queueing stages only.

        Returns None when the first due candidate is a legacy job (no stage rows)
        so the caller can keep the original ANALYZE_LOCK-protected path.
        """
        if not enabled or self.settings.stage_queue_mode == "off":
            return None
        conn = db.connect(self.settings.db_path, busy_timeout_ms=_SUBMIT_BUSY_TIMEOUT_MS)
        try:
            candidates = db.list_paused_recovery_candidates(
                conn,
                max_attempts=int(getattr(self.settings, "job_recovery_max_attempts", 3)),
                now=current,
                limit=max(1, int(limit)),
            )
            if not candidates:
                return None
            candidate = candidates[0]
            job_id = str(candidate["id"])
            run_id = candidate.get("analysis_run_id")
            primary_run = int(run_id) if run_id is not None else None
            stage_run_ids = _stage_run_ids_for_job(conn, job_id, primary_run)
            if not stage_run_ids:
                return None
            if primary_run is None or primary_run not in stage_run_ids:
                primary_run = stage_run_ids[0]
        finally:
            conn.close()
        result: dict[str, Any] = {
            "enabled": True, "recovered": 0, "job_ids": [], "reason": "",
        }
        lease = job_lease_lock(self.settings.data_dir, job_id)
        if not lease.acquire(blocking=False):
            result["reason"] = "lease_held"
            return result
        try:
            conn = db.connect(self.settings.db_path, busy_timeout_ms=_SUBMIT_BUSY_TIMEOUT_MS)
            try:
                now_iso = analysis_contract.format_utc(current)
                conn.execute("BEGIN IMMEDIATE")
                claimed = db.claim_paused_job_recovery(
                    conn,
                    job_id=job_id,
                    expected_attempts=int(candidate.get("recovery_attempts") or 0),
                    now_iso=now_iso,
                )
                if not claimed:
                    conn.rollback()
                    result["reason"] = "lost_claim"
                    return result
                self._resume_stage_job_locked(
                    conn, job_id, int(primary_run), candidate, reset_recovery=False
                )
                result["recovered"] = 1
                result["job_ids"] = [job_id[:8] + "…"]
                return result
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise
            finally:
                conn.close()
        finally:
            lease.release()

    def recover_due_jobs(
        self, *, now: dt.datetime | None = None, limit: int = 1
    ) -> dict[str, Any]:
        """Auto-resume at most one due paused job (cross-process single probe)."""
        enabled = bool(getattr(self.settings, "job_auto_recovery_enabled", False))
        result: dict[str, Any] = {
            "enabled": enabled, "recovered": 0, "job_ids": [], "reason": "",
        }
        if not enabled:
            result["reason"] = "disabled"
            return result
        current = now or dt.datetime.now(dt.timezone.utc)
        stage_recovered = self._recover_due_stage_job(
            current=current, limit=limit, enabled=enabled
        )
        if stage_recovered is not None:
            return stage_recovered
        if not self._lock.acquire(blocking=False):
            result["reason"] = "busy"
            return result
        lease: ProcessFileLock | None = None
        lock_handed_off = False
        try:
            conn = db.connect(self.settings.db_path, busy_timeout_ms=_SUBMIT_BUSY_TIMEOUT_MS)
            try:
                candidates = db.list_paused_recovery_candidates(
                    conn,
                    max_attempts=int(getattr(self.settings, "job_recovery_max_attempts", 3)),
                    now=current,
                    limit=max(1, int(limit)),
                )
                if not candidates:
                    result["reason"] = "none_due"
                    return result
                candidate = candidates[0]
                job_id = str(candidate["id"])
                lease = job_lease_lock(self.settings.data_dir, job_id)
                if not lease.acquire(blocking=False):
                    result["reason"] = "lease_held"
                    return result
                now_iso = analysis_contract.format_utc(current)
                conn.execute("BEGIN IMMEDIATE")
                claimed = db.claim_paused_job_recovery(
                    conn,
                    job_id=job_id,
                    expected_attempts=int(candidate.get("recovery_attempts") or 0),
                    now_iso=now_iso,
                )
                if not claimed:
                    conn.rollback()
                    result["reason"] = "lost_claim"
                    return result
                conn.commit()
                payload = candidate.get("payload") or {}
                limit_arg = int(payload.get("limit") or 1)
                force = bool(payload.get("force"))
                concurrency = payload.get("concurrency")
            finally:
                conn.close()
            job_lease = lease
            lease = None
            try:
                future = self._executor.submit(
                    self._run, job_id, limit_arg, force, concurrency, job_lease, True
                )
            except BaseException:
                job_lease.release()
                self._restore_paused_job(candidate)
                result["reason"] = "submit_failed"
                LOG.exception("自动恢复提交失败 %s", job_id[:8])
                return result
            # Lock ownership is handed to the background job thread; the
            # finally block must NOT release it. The job releases it once when
            # it finishes, or the cancellation callback releases it if the
            # future is cancelled before it ever starts.
            lock_handed_off = True

            def _release_if_cancelled(fut: Any) -> None:
                if fut.cancelled():
                    job_lease.release()
                    try:
                        self._lock.release()
                    except Exception:
                        LOG.debug("释放预持有分析锁失败", exc_info=False)

            future.add_done_callback(_release_if_cancelled)
            result["recovered"] = 1
            result["job_ids"] = [job_id[:8] + "…"]
            return result
        finally:
            if lease is not None:
                lease.release()
            if not lock_handed_off:
                self._lock.release()

    def _restore_paused_job(self, candidate: dict[str, Any]) -> None:
        """Best-effort rollback of a claimed recovery when submit fails."""
        job_id = str(candidate.get("id") or "")
        if not job_id:
            return
        try:
            conn = db.connect(self.settings.db_path)
            try:
                conn.execute(
                    "UPDATE analysis_jobs SET error = ?, error_category = ?, retry_after_at = ?,"
                    " recovery_attempts = ?, last_recovery_at = NULL WHERE id = ?",
                    (
                        candidate.get("error") or "LLMCircuitOpen: auto recovery failed",
                        candidate.get("error_category") or "circuit_open",
                        candidate.get("retry_after_at"),
                        int(candidate.get("recovery_attempts") or 0),
                        job_id,
                    ),
                )
                conn.commit()
            finally:
                conn.close()
        except Exception:
            LOG.exception("恢复暂停作业状态失败 %s", job_id[:8])

    def _error_text(self, exc: BaseException) -> str:
        keep = isinstance(exc, (LLMError, JobQueueFull))
        return telemetry.safe_error_summary(exc, self.settings, keep_message=keep)


def job_recovery_view(
    job: dict[str, Any] | None,
    settings: Any,
    *,
    now: dt.datetime | None = None,
) -> dict[str, Any]:
    """User-safe recovery projection for job API (no provider/stack/error text)."""
    data = job if isinstance(job, dict) else {}
    current = now or dt.datetime.now(dt.timezone.utc)
    status = str(data.get("status") or "")
    category = str(data.get("error_category") or "")
    error = str(data.get("error") or "")
    retry_at = data.get("retry_after_at")
    retry_dt = analysis_contract.parse_utc(retry_at) if retry_at else None
    retry_seconds: int | None = None
    if retry_dt is not None:
        retry_seconds = max(0, int(math.ceil((retry_dt - current).total_seconds())))
    attempts = int(data.get("recovery_attempts") or 0)
    max_attempts = int(getattr(settings, "job_recovery_max_attempts", 3))
    auto_enabled = bool(getattr(settings, "job_auto_recovery_enabled", False))
    paused = db.is_paused_job(status, error, category)
    auto_eligible = db.is_auto_recoverable_paused_job(status, error, category)
    reason_code = ""
    reason = ""
    if paused:
        if category == "budget" or error.startswith("LLMBudgetExceeded"):
            reason_code = "budget_limit"
            reason = "已触及 LLM 预算限制，作业已暂停，请在调整预算或额度后恢复"
        elif category == "kill_switch" or error.startswith("LLMKillSwitch"):
            reason_code = "llm_kill_switch"
            reason = "LLM 已被全局开关停用，作业已暂停，请在恢复 LLM 后手动恢复"
        else:
            reason_code = "llm_circuit_open"
            reason = "LLM 服务暂时不可用，作业已暂停，将在冷却结束后重试"
    elif status == "failed":
        reason_code = "job_failed"
        reason = "分析任务未完成，请查看任务状态后重新提交"
    state = "queued"
    if paused:
        state = "paused"
    elif status in ("succeeded", "failed", "cancelled"):
        state = "terminal"
    elif status == "running":
        state = "active"
    auto_resume = bool(paused and auto_eligible and auto_enabled and attempts < max_attempts)
    progress_data = data.get("progress")
    ledger_resumable = bool(
        status == "cancelled"
        and isinstance(progress_data, dict)
        and int(progress_data.get("cancelled") or 0) > 0
    )
    resume_available = bool(paused or ledger_resumable)
    if paused and auto_resume:
        due = retry_dt is None or retry_dt <= current
        next_action = "auto_resume" if due else "wait"
    elif paused or ledger_resumable:
        next_action = "manual_resume"
    else:
        next_action = "none"
    return {
        "state": state,
        "paused": paused,
        "reason_code": reason_code,
        "reason": reason,
        "retry_after": retry_at,
        "retry_after_seconds": retry_seconds,
        "next_action": next_action,
        "resume_available": resume_available,
        "auto_resume": auto_resume,
        "auto_resume_enabled": auto_enabled,
        "auto_resume_attempts": attempts,
        "auto_resume_max_attempts": max_attempts,
        "auto_resume_exhausted": bool(
            paused and auto_eligible and auto_enabled and attempts >= max_attempts
        ),
    }
