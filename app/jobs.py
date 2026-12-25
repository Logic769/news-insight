"""In-process async analyze jobs backed by the analysis_jobs table.

SQLite has one writer, so the executor is deliberately single-threaded: the
pipeline itself fans out LLM calls, while persistence stays on one thread.
"""

from __future__ import annotations

import logging
import sqlite3
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor

from app import db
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

    def start(self) -> None:
        """Mark jobs interrupted by a previous process as failed, not silently stuck."""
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
        self._executor.shutdown(wait=False, cancel_futures=True)

    def submit(self, *, limit: int, force: bool, concurrency: int | None = None) -> dict:
        payload = {"limit": limit, "force": force, "concurrency": concurrency}
        job_lock: ProcessFileLock | None = None
        with self._submit_lock:
            conn = db.connect(self.settings.db_path, busy_timeout_ms=_SUBMIT_BUSY_TIMEOUT_MS)
            try:
                # BEGIN IMMEDIATE serialises the read-check-insert across all
                # uvicorn workers (the in-process lock only covers one worker).
                conn.execute("BEGIN IMMEDIATE")
                existing = db.find_active_job(conn, payload)
                if existing is not None:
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
                conn.commit()
                job = db.get_analysis_job(conn, job_id)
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
        return job

    def _run(
        self,
        job_id: str,
        limit: int,
        force: bool,
        concurrency: int | None,
        job_lock: ProcessFileLock | None = None,
    ) -> None:
        try:
            self._run_job(job_id, limit, force, concurrency)
        finally:
            if job_lock is not None:
                job_lock.release()

    def _run_job(self, job_id: str, limit: int, force: bool, concurrency: int | None) -> None:
        try:
            conn = db.connect(self.settings.db_path)
            try:
                db.update_analysis_job(conn, job_id, status="running", started=True)
            finally:
                conn.close()
        except Exception as exc:  # a DB error here used to leave the job queued forever
            LOG.exception("设置任务运行状态失败 %s", job_id)
            try:
                conn = db.connect(self.settings.db_path)
                try:
                    db.update_analysis_job(
                        conn, job_id, status="failed", error=f"{type(exc).__name__}: {exc}", finished=True
                    )
                finally:
                    conn.close()
            except Exception:
                LOG.exception("回写任务失败状态也失败 %s", job_id)
            return
        # 拿到锁后一直持有到终态写入完成：释放锁与写 succeeded 之间的空档里，
        # CLI/新进程的 stale 清理会把这个仍在收尾的作业误标为 failed 并留下
        # 「进程重启，任务中断」的错误文案。锁覆盖整个生命周期即可消除该竞态。
        # 不用阻塞等待：同步 /v1/analyze 正在跑长批时，job 若一直等锁会长时间
        # 显示 running。直接失败，语义与同步端点的 409 对齐。
        if not self._lock.acquire(blocking=False):
            self._finish_failed(job_id, JobQueueFull("已有分析任务在运行，请稍后重试"))
            return
        try:
            try:
                result = analyze_batch(
                    self.settings, limit=limit, force=force, concurrency=concurrency
                )
            except Exception as exc:  # job failure must be visible, never retried silently
                self._finish_failed(job_id, exc)
                return
            conn = db.connect(self.settings.db_path)
            try:
                # error="" 清掉可能残留的中断文案（例如被误标后又成功写回的旧实现）。
                db.update_analysis_job(
                    conn, job_id, status="succeeded", result=result, error="", finished=True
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
        LOG.error("分析任务失败 %s: %s", job_id, exc, exc_info=exc)
        conn = db.connect(self.settings.db_path)
        try:
            run_id = getattr(exc, "run_id", None)
            db.update_analysis_job(
                conn,
                job_id,
                status="failed",
                error=f"{type(exc).__name__}: {exc}",
                result={"run_id": run_id} if run_id is not None else None,
                finished=True,
            )
        finally:
            conn.close()
