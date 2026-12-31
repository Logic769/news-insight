"""In-process async analyze jobs backed by the analysis_jobs table.

SQLite has one writer, so the executor is deliberately single-threaded: the
pipeline itself fans out LLM calls, while persistence stays on one thread.
"""

from __future__ import annotations

import datetime as dt
import logging
import math
import sqlite3
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from app import analysis_contract, db, idempotency, telemetry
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
                count = db.mark_stale_jobs_failed(conn, data_dir=self.settings.data_dir)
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
                if self.settings.stage_queue_mode != "off":
                    run_id = db.create_analysis_run(
                        conn,
                        trigger="job",
                        job_id=job_id,
                        mode="job",
                        params=payload,
                        status="queued",
                        commit=False,
                    )
                    conn.execute(
                        "UPDATE analysis_jobs SET analysis_run_id = ? WHERE id = ?",
                        (run_id, job_id),
                    )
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
        try:
            self._run_job(job_id, limit, force, concurrency, lock_held=lock_held)
        finally:
            if job_lock is not None:
                job_lock.release()

    def _run_job(
        self,
        job_id: str,
        limit: int,
        force: bool,
        concurrency: int | None,
        *,
        lock_held: bool = False,
    ) -> None:
        run_id: int | None = None
        try:
            conn = db.connect(self.settings.db_path)
            try:
                row = conn.execute(
                    "SELECT analysis_run_id FROM analysis_jobs WHERE id = ?", (job_id,)
                ).fetchone()
                run_id = (
                    int(row["analysis_run_id"])
                    if row is not None and row["analysis_run_id"] is not None
                    else None
                )
                db.update_analysis_job(
                    conn, job_id, status="running", started=True, heartbeat=True
                )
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
                    db.update_analysis_job(
                        conn,
                        job_id,
                        status="failed",
                        error=self._error_text(exc),
                        finished=True,
                        error_category="internal",
                        heartbeat=True,
                    )
                    if run_id is not None:
                        db.update_analysis_run(
                            conn,
                            run_id,
                            status="failed",
                            finished=True,
                            error_category="internal",
                            commit=True,
                        )
                finally:
                    conn.close()
            except Exception as exc2:
                LOG.error("回写任务失败状态也失败 %s: %s", job_id, type(exc2).__name__)
            if lock_held:
                try:
                    self._lock.release()
                except Exception:
                    LOG.exception("释放预持有分析锁失败")
            return
        # 拿到锁后一直持有到终态写入完成：释放锁与写 succeeded 之间的空档里，
        # CLI/新进程的 stale 清理会把这个仍在收尾的作业误标为 failed 并留下
        # 「进程重启，任务中断」的错误文案。锁覆盖整个生命周期即可消除该竞态。
        # 不用阻塞等待：同步 /v1/analyze 正在跑长批时，job 若一直等锁会长时间
        # 显示 running。直接失败，语义与同步端点的 409 对齐。
        if not lock_held:
            if not self._lock.acquire(blocking=False):
                self._finish_failed(job_id, JobQueueFull("已有分析任务在运行，请稍后重试"))
                return
        try:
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
                db.update_analysis_job(
                    conn,
                    job_id,
                    status="succeeded",
                    result=result,
                    error="",
                    finished=True,
                    heartbeat=True,
                    retry_after_at="",
                    error_category="",
                    partial=partial,
                )
                if run_id is not None:
                    db.update_analysis_run(
                        conn,
                        run_id,
                        status="partial" if partial else "succeeded",
                        finished=True,
                        heartbeat=True,
                        error_category="partial" if partial else "",
                        error_summary="",
                        retry_after_at="",
                        commit=True,
                    )
            finally:
                conn.close()
        finally:
            self._lock.release()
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
            db.update_analysis_job(
                conn,
                job_id,
                status="failed",
                error=message,
                result={"run_id": run_id} if run_id is not None else None,
                finished=True,
                heartbeat=True,
                retry_after_at="",
                error_category="internal",
            )
            self._finish_linked_run_failed(conn, job_id, message)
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
            db.update_analysis_job(
                conn,
                job_id,
                status="queued",
                error=message,
                heartbeat=True,
                retry_after_at=retry_at,
                error_category=category,
            )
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
                    commit=True,
                )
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
            commit=True,
        )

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
    elif status == "succeeded" or status == "failed":
        state = "terminal"
    elif status == "running":
        state = "active"
    auto_resume = bool(paused and auto_eligible and auto_enabled and attempts < max_attempts)
    resume_available = bool(paused)
    if not paused:
        next_action = "none"
    elif auto_resume:
        due = retry_dt is None or retry_dt <= current
        next_action = "auto_resume" if due else "wait"
    else:
        next_action = "manual_resume"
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
