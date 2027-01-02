"""WP4 stage worker: claim batches, execute stages, heartbeat lease, reap and project."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
import random
import socket
import sqlite3
import sys
import threading
import time
import uuid
from collections.abc import Callable
from typing import Any

from app import analysis_contract, db, ingest, namespace_guard, stage_cache, stage_queue, telemetry
from app.llm import LLMBudgetExceeded, LLMCircuitOpen, LLMClient, LLMError, LLMPauseError
from app.settings import Settings, load_settings, normalize_stage_settings
from app.stage_executors import (
    StageExecutionError,
    StageExecutionResult,
    cached_stage_extra,
    execute_stage,
    load_article_input,
)
from app.stage_queue import LeaseHandle, RetryConfig

LOG = logging.getLogger("news_insight.stage_worker")


def make_worker_id() -> str:
    return f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"


def _default_clock() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def _classify_unexpected(exc: BaseException) -> StageExecutionError:
    if isinstance(exc, StageExecutionError):
        return exc
    if isinstance(exc, LLMBudgetExceeded) or getattr(exc, "status", "") == "budget_rejected":
        return StageExecutionError("budget", "LLM budget blocked", retryable=True)
    if isinstance(exc, LLMCircuitOpen) or getattr(exc, "status", "") == "circuit_open":
        return StageExecutionError("circuit_open", "LLM circuit open", retryable=True)
    if isinstance(exc, LLMError):
        status = str(getattr(exc, "status", "") or "")
        if status == "kill_switch":
            return StageExecutionError("kill_switch", "LLM kill switch", retryable=True)
        if status == "429" or getattr(exc, "http_status", None) == 429:
            return StageExecutionError(
                "rate_limit", "LLM rate limited", retryable=True,
                retry_after_seconds=getattr(exc, "retry_after", None),
            )
        if status == "timeout":
            return StageExecutionError(
                "timeout", "LLM timeout", retryable=True,
                retry_after_seconds=getattr(exc, "retry_after", None),
            )
        if status == "network_error":
            return StageExecutionError("network", "LLM network error", retryable=True)
        if status == "5xx":
            return StageExecutionError(
                "server_error", "LLM server error", retryable=True,
                retry_after_seconds=getattr(exc, "retry_after", None),
            )
        if status == "parse_failed":
            return StageExecutionError(
                "schema_invalid", "LLM response schema invalid", retryable=False
            )
        if status == "client_error":
            http_status = getattr(exc, "http_status", None)
            category = "auth_config" if http_status in (401, 403) else "invalid_request"
            return StageExecutionError(
                category, f"LLM HTTP {http_status or 0}", retryable=False
            )
        return StageExecutionError("internal", f"LLM {status or 'error'}", retryable=True)
    if isinstance(exc, LLMPauseError):
        return StageExecutionError("budget", "LLM paused", retryable=True)
    if isinstance(exc, LookupError):
        return StageExecutionError("input_missing", str(exc)[:200] or "input_missing", retryable=True)
    if isinstance(exc, sqlite3.OperationalError):
        message = str(exc).lower()
        if "locked" in message or "busy" in message:
            return StageExecutionError("db_busy", "SQLite busy", retryable=True)
    return StageExecutionError("internal", type(exc).__name__, retryable=True)


class StageWorkerPool:
    """Threaded stage worker pool; safe to run one `run_once` per process/worker."""

    def __init__(
        self,
        settings: Settings,
        *,
        worker_id: str | None = None,
        worker_count: int | None = None,
        llm: Any | None = None,
        runtime: Any | None = None,
        executor: Callable[..., StageExecutionResult] | None = None,
        clock: Callable[[], dt.datetime] = _default_clock,
        rng: Any | None = None,
        namespace: str | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.settings = normalize_stage_settings(settings)
        self.worker_id = worker_id or make_worker_id()
        self.worker_count = max(1, int(worker_count or self.settings.stage_worker_concurrency))
        self._llm = llm
        self._owns_llm = llm is None
        self._runtime = runtime
        self._executor = executor or execute_stage
        self._clock = clock
        self._rng = rng if rng is not None else random.Random()
        self._namespace = analysis_contract.validate_namespace(
            namespace if namespace is not None else analysis_contract.configured_namespace()
        )
        self._sleep = sleep_fn
        self._cfg = RetryConfig.from_settings(self.settings)
        self._stop = threading.Event()
        bind_conn = db.connect(self.settings.db_path)
        try:
            namespace_guard.ensure_namespace_binding(bind_conn, self._namespace)
        finally:
            bind_conn.close()
        self._lock = threading.Lock()
        self._active: dict[str, dict[str, Any]] = {}
        self._threads: list[threading.Thread] = []
        self._heartbeat_thread: threading.Thread | None = None
        self._reaper_thread: threading.Thread | None = None
        self._started = False
        self._last_cache_prune_at = 0.0

    # --- clock / connections ---
    def _now(self) -> dt.datetime:
        current = self._clock()
        if current.tzinfo is None:
            current = current.replace(tzinfo=dt.timezone.utc)
        return current.astimezone(dt.timezone.utc)

    def _connect(self, busy_timeout_ms: int) -> sqlite3.Connection:
        return db.connect(self.settings.db_path, busy_timeout_ms=busy_timeout_ms)

    def _ensure_llm(self) -> Any:
        if self._llm is None:
            self._llm = LLMClient(self.settings)
            self._owns_llm = True
        return self._llm

    def close(self) -> None:
        if self._owns_llm and self._llm is not None:
            try:
                self._llm.close()
            except Exception:
                LOG.debug("关闭 stage worker LLM 客户端失败", exc_info=False)
            self._llm = None

    # --- WP3 worker heartbeat / reaper persistence (stage_worker_heartbeats) ---
    def _hb_connect(self) -> sqlite3.Connection:
        return db.connect(
            self.settings.db_path,
            busy_timeout_ms=max(500, int(self.settings.stage_heartbeat_busy_timeout_ms)),
        )

    def _heartbeat_register(self) -> None:
        now_iso = analysis_contract.format_utc(self._now())
        try:
            conn = self._hb_connect()
            try:
                try:
                    conn.execute(
                        "INSERT INTO stage_worker_heartbeats"
                        " (worker_id, mode, started_at, heartbeat_at, stopped_at, pid,"
                        "  hostname, reaper_at, last_reaped_requeued, last_reaped_failed,"
                        "  last_error)"
                        " VALUES (?,?,?,?,NULL,?,?,?,0,0,'')"
                        " ON CONFLICT(worker_id) DO UPDATE SET mode=excluded.mode,"
                        "  started_at=excluded.started_at, heartbeat_at=excluded.heartbeat_at,"
                        "  stopped_at=NULL, pid=excluded.pid, hostname=excluded.hostname,"
                        "  last_error=''",
                        (
                            self.worker_id,
                            "worker",
                            now_iso,
                            now_iso,
                            os.getpid(),
                            socket.gethostname(),
                            now_iso,
                        ),
                    )
                except sqlite3.OperationalError as exc:
                    # 老库只读/未迁移新列时退回最小列写入，readiness 仍能判定心跳。
                    if "no such column" not in str(exc).lower():
                        raise
                    conn.rollback()
                    conn.execute(
                        "INSERT INTO stage_worker_heartbeats"
                        " (worker_id, mode, started_at, heartbeat_at, stopped_at, pid, hostname)"
                        " VALUES (?,?,?,?,NULL,?,?)"
                        " ON CONFLICT(worker_id) DO UPDATE SET mode=excluded.mode,"
                        "  started_at=excluded.started_at, heartbeat_at=excluded.heartbeat_at,"
                        "  stopped_at=NULL, pid=excluded.pid, hostname=excluded.hostname",
                        (
                            self.worker_id,
                            "worker",
                            now_iso,
                            now_iso,
                            os.getpid(),
                            socket.gethostname(),
                        ),
                    )
                conn.commit()
            finally:
                conn.close()
        except sqlite3.Error as exc:
            LOG.warning("写入 worker 心跳注册失败：%s", type(exc).__name__)

    def _heartbeat_touch(self, now: dt.datetime | None = None) -> None:
        now_iso = analysis_contract.format_utc(now or self._now())
        need_register = False
        try:
            conn = self._hb_connect()
            try:
                cur = conn.execute(
                    "UPDATE stage_worker_heartbeats SET heartbeat_at=?"
                    " WHERE worker_id=? AND stopped_at IS NULL",
                    (now_iso, self.worker_id),
                )
                if cur.rowcount == 0:
                    exists = conn.execute(
                        "SELECT 1 FROM stage_worker_heartbeats WHERE worker_id=?",
                        (self.worker_id,),
                    ).fetchone()
                    need_register = exists is None
                conn.commit()
            finally:
                conn.close()
        except sqlite3.Error as exc:
            LOG.debug("刷新 worker 心跳失败：%s", type(exc).__name__)
        if need_register:
            self._heartbeat_register()

    def _heartbeat_stopped(self, error: str = "") -> None:
        now_iso = analysis_contract.format_utc(self._now())
        message = telemetry.redact_text(error, self.settings, max_chars=240) if error else ""
        try:
            conn = self._hb_connect()
            try:
                try:
                    conn.execute(
                        "UPDATE stage_worker_heartbeats SET heartbeat_at=?, stopped_at=?,"
                        " last_error=CASE WHEN ?='' THEN last_error ELSE ? END"
                        " WHERE worker_id=?",
                        (now_iso, now_iso, message, message, self.worker_id),
                    )
                except sqlite3.OperationalError as exc:
                    if "no such column" not in str(exc).lower():
                        raise
                    conn.rollback()
                    conn.execute(
                        "UPDATE stage_worker_heartbeats SET heartbeat_at=?, stopped_at=?"
                        " WHERE worker_id=?",
                        (now_iso, now_iso, self.worker_id),
                    )
                conn.commit()
            finally:
                conn.close()
        except sqlite3.Error as exc:
            LOG.debug("标记 worker 停止失败：%s", type(exc).__name__)

    def _heartbeat_reaper(self, requeued: int, failed: int) -> None:
        now_iso = analysis_contract.format_utc(self._now())
        try:
            conn = self._hb_connect()
            try:
                try:
                    conn.execute(
                        "UPDATE stage_worker_heartbeats SET reaper_at=?,"
                        " last_reaped_requeued=?, last_reaped_failed=? WHERE worker_id=?",
                        (now_iso, int(requeued), int(failed), self.worker_id),
                    )
                except sqlite3.OperationalError as exc:
                    if "no such column" not in str(exc).lower():
                        raise
                    return
                conn.commit()
            finally:
                conn.close()
        except sqlite3.Error as exc:
            LOG.debug("记录 reaper 状态失败：%s", type(exc).__name__)

    def _heartbeat_error(self, exc: BaseException) -> None:
        message = telemetry.redact_text(
            f"{type(exc).__name__}: {exc}", self.settings, max_chars=240
        )
        now_iso = analysis_contract.format_utc(self._now())
        try:
            conn = self._hb_connect()
            try:
                try:
                    conn.execute(
                        "UPDATE stage_worker_heartbeats SET heartbeat_at=?, last_error=?"
                        " WHERE worker_id=?",
                        (now_iso, message, self.worker_id),
                    )
                except sqlite3.OperationalError as exc:
                    if "no such column" not in str(exc).lower():
                        raise
                    return
                conn.commit()
            finally:
                conn.close()
        except sqlite3.Error:
            LOG.debug("记录 worker 异常失败", exc_info=False)

    # --- queue operations ---
    def _claim_batch(self, *, limit: int | None = None) -> list[dict[str, Any]]:
        conn = self._connect(self.settings.stage_claim_busy_timeout_ms)
        try:
            return stage_queue.claim_stages(
                conn,
                worker_id=self.worker_id,
                namespace=self._namespace,
                limit=min(self.settings.stage_claim_batch, limit) if limit else self.settings.stage_claim_batch,
                lease_seconds=self.settings.stage_lease_seconds,
                now=self._now(),
                busy_retries=self.settings.stage_claim_max_busy_retries,
                sleep_fn=self._sleep,
            )
        except sqlite3.OperationalError as exc:
            LOG.debug("claim 遇到数据库错误：%s", type(exc).__name__)
            return []
        finally:
            conn.close()

    def _reap_once(self, totals: dict[str, int]) -> None:
        conn = self._connect(self.settings.stage_persist_busy_timeout_ms)
        try:
            result = stage_queue.reap_expired(
                conn, cfg=self._cfg, now=self._now(), rng=self._rng,
                namespace=self._namespace,
            )
            totals["reaped"] = totals.get("reaped", 0) + int(result.get("requeued", 0)) + int(result.get("failed", 0))
            totals["reaped_requeued"] = totals.get("reaped_requeued", 0) + int(result.get("requeued", 0))
            totals["reaped_failed"] = totals.get("reaped_failed", 0) + int(result.get("failed", 0))
            self._heartbeat_reaper(
                int(result.get("requeued", 0)), int(result.get("failed", 0))
            )
        except sqlite3.OperationalError as exc:
            LOG.debug("reaper 数据库繁忙：%s", type(exc).__name__)
        except Exception as exc:
            LOG.warning("reaper 失败：%s", type(exc).__name__)
        finally:
            conn.close()

    def _project_generation(self, row: dict[str, Any], totals: dict[str, int]) -> None:
        if str(row.get("namespace") or "") != self._namespace:
            return
        conn = db.connect(self.settings.db_path)
        try:
            result = ingest.on_generation_ready(
                conn,
                self._namespace,
                str(row["article_id"]),
                str(row["content_hash"]),
                str(row["hash_version"]),
                str(row["analysis_version"]),
            )
            if isinstance(result, dict) and result.get("projected"):
                totals["projected"] = totals.get("projected", 0) + 1
                if bool(getattr(self.settings, "near_duplicate_hints_enabled", True)):
                    try:
                        from app import similarity

                        row_in = conn.execute(
                            "SELECT title, body, content_hash FROM analyzed_articles"
                            " WHERE article_id = ?",
                            (str(row["article_id"]),),
                        ).fetchone()
                        if row_in is not None:
                            similarity.detect_with_settings(
                                conn, self.settings,
                                article_id=str(row["article_id"]),
                                title=str(row_in["title"] or ""),
                                body=str(row_in["body"] or ""),
                                namespace=self._namespace,
                                max_candidates=200,
                                content_hash=str(row_in["content_hash"] or "") or None,
                            )
                    except Exception:
                        LOG.debug("近重复提示检测失败（忽略）", exc_info=False)
        except sqlite3.OperationalError as exc:
            LOG.debug("投影遇到数据库繁忙：%s", type(exc).__name__)
        except Exception as exc:
            LOG.warning("阶段投影失败：%s", type(exc).__name__)
        finally:
            conn.close()

    def _project_completed(self, totals: dict[str, int]) -> None:
        """Sweep generations whose required stages are all terminal but not yet projected."""
        conn = db.connect(self.settings.db_path)
        try:
            rows = conn.execute(
                "SELECT namespace, article_id, content_hash, hash_version, analysis_version"
                " FROM analysis_stage_runs"
                " WHERE namespace = ? AND status IN ('succeeded','skipped')"
                " GROUP BY namespace, article_id, content_hash, hash_version, analysis_version"
                " HAVING COUNT(DISTINCT CASE WHEN stage IN"
                " ('normalize','classify','relevance','tags','extract','value')"
                " AND status IN ('succeeded','skipped')"
                " AND NOT (status='skipped' AND COALESCE(error_category,'')='superseded')"
                " THEN stage END) = 6 LIMIT 50",
                (self._namespace,),
            ).fetchall()
        except sqlite3.Error:
            rows = []
        finally:
            conn.close()
        for raw in rows:
            row = dict(raw)
            conn = db.connect(self.settings.db_path)
            try:
                analyzed = conn.execute(
                    "SELECT analysis_state, content_hash, hash_version, analysis_version"
                    " FROM analyzed_articles WHERE article_id = ?",
                    (row["article_id"],),
                ).fetchone()
            except sqlite3.Error:
                analyzed = None
            finally:
                conn.close()
            if analyzed is not None and (
                str(analyzed["content_hash"] or "") == str(row["content_hash"])
                and str(analyzed["hash_version"] or "") == str(row["hash_version"])
                and str(analyzed["analysis_version"] or "") == str(row["analysis_version"])
                and str(analyzed["analysis_state"] or "") in ("complete", "degraded")
            ):
                continue
            self._project_generation(row, totals)

    # --- heartbeat ---
    def heartbeat_once(self) -> dict[str, list[str]]:
        """Renew all active leases once; mark lost handles so results are discarded."""
        now = self._now()
        # 空闲也必须刷新 worker 心跳（readiness 判定“空闲但健康”）。
        self._heartbeat_touch(now)
        with self._lock:
            entries = [
                (key, entry, entry["handle"])
                for key, entry in self._active.items()
                if not entry.get("lost") and not entry.get("finished")
            ]
        if not entries:
            return {"renewed": [], "lost": []}
        handles = [handle for _key, _entry, handle in entries]
        try:
            conn = self._connect(self.settings.stage_heartbeat_busy_timeout_ms)
            try:
                outcome = stage_queue.heartbeat_stages(
                    conn,
                    worker_id=self.worker_id,
                    handles=handles,
                    lease_seconds=self.settings.stage_lease_seconds,
                    now=now,
                )
            finally:
                conn.close()
        except sqlite3.OperationalError:
            # Busy/readonly: retry next cycle; cancel if lease is about to expire.
            lost_keys: list[str] = []
            with self._lock:
                for key, entry, _handle in entries:
                    until = entry.get("lease_until")
                    parsed = analysis_contract.parse_utc(until) if until else None
                    interval = max(1, int(self.settings.stage_heartbeat_seconds))
                    if parsed is None or now + dt.timedelta(seconds=interval) >= parsed:
                        entry["lost"] = True
                        lost_keys.append(key)
            return {"renewed": [], "lost": lost_keys}
        renewed = set(outcome.get("renewed", []))
        lost = set(outcome.get("lost", []))
        new_until = analysis_contract.format_utc(
            now + dt.timedelta(seconds=max(1, int(self.settings.stage_lease_seconds)))
        )
        with self._lock:
            for key, entry, _handle in entries:
                if key in lost:
                    entry["lost"] = True
                elif key in renewed:
                    entry["lease_until"] = new_until
        return {"renewed": sorted(renewed), "lost": sorted(lost)}

    def _heartbeat_loop(self) -> None:
        interval = max(1, int(self.settings.stage_heartbeat_seconds))
        while not self._stop.wait(interval):
            try:
                self.heartbeat_once()
            except Exception as exc:
                LOG.debug("heartbeat 失败：%s", type(exc).__name__)

    def _reaper_loop(self) -> None:
        interval = max(1, int(self.settings.stage_reaper_interval_seconds))
        while not self._stop.wait(interval):
            totals: dict[str, int] = {}
            self._reap_once(totals)
            self._project_completed(totals)

    # --- execution ---
    def _register_claimed(self, rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
        """Register every claimed row (including waiting rows) for heartbeat/stop tracking."""
        entries: dict[str, dict[str, Any]] = {}
        with self._lock:
            for row in rows:
                handle = LeaseHandle(
                    stage_key=str(row["stage_key"]),
                    lease_epoch=int(row["lease_epoch"]),
                    analysis_run_id=(
                        int(row["analysis_run_id"]) if row.get("analysis_run_id") is not None else None
                    ),
                )
                entry = {
                    "handle": handle,
                    "lost": False,
                    "finished": False,
                    "lease_until": row.get("lease_until"),
                }
                self._active[handle.stage_key] = entry
                entries[handle.stage_key] = entry
        return entries

    def _unregister(self, stage_key: str) -> None:
        with self._lock:
            self._active.pop(stage_key, None)

    def _lease_still_owned(self, handle: LeaseHandle) -> bool:
        """Touch+verify lease immediately before executing a (possibly waiting) claimed row."""
        conn = self._connect(self.settings.stage_heartbeat_busy_timeout_ms)
        try:
            outcome = stage_queue.heartbeat_stages(
                conn,
                worker_id=self.worker_id,
                handles=[handle],
                lease_seconds=self.settings.stage_lease_seconds,
                now=self._now(),
            )
        except sqlite3.OperationalError:
            return False
        except Exception:
            return False
        finally:
            conn.close()
        return handle.stage_key in outcome.get("renewed", [])

    def _release_handle(self, handle: LeaseHandle) -> None:
        conn = self._connect(self.settings.stage_persist_busy_timeout_ms)
        try:
            stage_queue.release_stage_on_shutdown(
                conn, handle, worker_id=self.worker_id, now=self._now()
            )
        except Exception as exc:
            LOG.debug("释放 stage lease 失败：%s", type(exc).__name__)
        finally:
            conn.close()

    def _complete_stage(
        self,
        handle: LeaseHandle,
        execution: StageExecutionResult,
        totals: dict[str, int],
        cache_entry: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        conn = self._connect(self.settings.stage_persist_busy_timeout_ms)
        try:
            for attempt in range(self.settings.stage_persist_max_retries + 1):
                try:
                    outcome = stage_queue.complete_stage(
                        conn,
                        handle,
                        worker_id=self.worker_id,
                        result=execution.result,
                        engine=execution.engine,
                        model=execution.model,
                        prompt_version=execution.prompt_version,
                        degraded=execution.degraded,
                        fallback_reason=execution.fallback_reason,
                        duration_ms=execution.duration_ms,
                        provider_attempts=execution.provider_attempts,
                        rule_version=str(execution.extra.get("rule_version") or ""),
                        confidence=execution.extra.get("confidence"),
                        shadow_rows=execution.extra.get("shadow_rows"),
                        status=execution.status,
                        embedding=execution.embedding,
                        cache_entry=cache_entry,
                        result_max_bytes=self.settings.stage_result_max_bytes,
                        now=self._now(),
                    )
                    break
                except sqlite3.OperationalError as exc:
                    message = str(exc).lower()
                    if "locked" not in message and "busy" not in message:
                        raise
                    if attempt >= self.settings.stage_persist_max_retries:
                        LOG.warning("阶段结果持久化持续繁忙，交由 lease 过期恢复")
                        outcome = {"applied": False, "lost_lease": True, "status": "busy"}
                        break
                    self._sleep(min(1.0, 0.05 * (2 ** attempt)))
            status = str(outcome.get("status") or "")
            if outcome.get("applied"):
                if status == "succeeded":
                    totals["succeeded"] = totals.get("succeeded", 0) + 1
                elif status == "skipped":
                    totals["skipped"] = totals.get("skipped", 0) + 1
                elif status == "failed":
                    totals["failed"] = totals.get("failed", 0) + 1
                elif status == "retryable":
                    totals["retryable"] = totals.get("retryable", 0) + 1
            else:
                totals["lost_leases"] = totals.get("lost_leases", 0) + 1
        finally:
            conn.close()
        return outcome

    def _fail_stage(
        self, handle: LeaseHandle, error: StageExecutionError, totals: dict[str, int]
    ) -> dict[str, Any]:
        summary = telemetry.redact_text(
            error.summary or error.category, self.settings, max_chars=400
        )
        conn = self._connect(self.settings.stage_persist_busy_timeout_ms)
        try:
            for attempt in range(self.settings.stage_persist_max_retries + 1):
                try:
                    outcome = stage_queue.fail_stage(
                        conn,
                        handle,
                        worker_id=self.worker_id,
                        error_category=error.category,
                        error_summary=summary,
                        retry_after_seconds=error.retry_after_seconds,
                        provider_attempts=error.provider_attempts,
                        degraded=error.degraded,
                        fallback_reason=error.fallback_reason,
                        duration_ms=error.duration_ms,
                        cfg=self._cfg,
                        now=self._now(),
                        rng=self._rng,
                    )
                    break
                except sqlite3.OperationalError as exc:
                    message = str(exc).lower()
                    if "locked" not in message and "busy" not in message:
                        raise
                    if attempt >= self.settings.stage_persist_max_retries:
                        LOG.warning("阶段失败状态持久化持续繁忙，交由 lease 过期恢复")
                        outcome = {"applied": False, "lost_lease": True, "status": "busy"}
                        break
                    self._sleep(min(1.0, 0.05 * (2 ** attempt)))
        finally:
            conn.close()
        if outcome.get("applied"):
            status = str(outcome.get("status") or "")
            if status == "retryable":
                totals["retryable"] = totals.get("retryable", 0) + 1
            elif status == "failed":
                totals["failed"] = totals.get("failed", 0) + 1
                totals["cascaded"] = totals.get("cascaded", 0) + int(outcome.get("cascaded", 0))
        else:
            totals["lost_leases"] = totals.get("lost_leases", 0) + 1
        return outcome

    def _execute_claimed(
        self,
        row: dict[str, Any],
        totals: dict[str, int],
        entry: dict[str, Any] | None = None,
    ) -> None:
        stage = str(row["stage"])
        if entry is None:
            entries = self._register_claimed([row])
            entry = entries[str(row["stage_key"])]
        handle = entry["handle"]
        try:
            if entry.get("lost") or entry.get("finished"):
                return
            if self._stop.is_set():
                self._release_handle(handle)
                totals["released"] = totals.get("released", 0) + 1
                return
            existing_embedding: dict[str, Any] | None = None
            cache_hit: stage_cache.StageCacheEntry | None = None
            cache_key_obj: stage_cache.StageCacheKey | None = None
            try:
                conn = db.connect(self.settings.db_path)
                try:
                    input_row = load_article_input(conn, row)
                    if input_row is None:
                        raise StageExecutionError(
                            "input_missing", "article_input_missing", retryable=True
                        )
                    prior_results = stage_queue.load_prior_results(conn, row)
                    if stage == "embedding":
                        try:
                            existing_embedding = db.get_embedding(conn, str(row["article_id"]))
                        except Exception:
                            existing_embedding = None
                    if (
                        bool(getattr(self.settings, "stage_cache_enabled", True))
                        and stage in stage_cache.CACHEABLE_STAGES
                    ):
                        try:
                            cache_key_obj = stage_cache.cache_key_for_stage_row(
                                self.settings,
                                row,
                                source=str(getattr(input_row, "source", "") or ""),
                            )
                            cache_hit = stage_cache.lookup_stage_cache(
                                conn,
                                key=cache_key_obj,
                                article_id=str(row["article_id"]),
                                settings=self.settings,
                                now=self._now(),
                            )
                            if cache_hit is not None and not stage_cache.cache_hit_route_compatible(
                                stage,
                                self.settings,
                                article_id=str(row.get("article_id") or ""),
                                source=str(getattr(input_row, "source", "") or ""),
                                cached_engine=str(cache_hit.engine or ""),
                            ):
                                cache_hit = None
                        except Exception:
                            LOG.debug("stage_cache 查询失败（回退正常执行）", exc_info=False)
                            cache_hit = None
                except LookupError as exc:
                    raise StageExecutionError(
                        "input_missing", str(exc)[:200] or "input_missing", retryable=True
                    ) from exc
                finally:
                    conn.close()
                if cache_hit is not None:
                    with telemetry.stage_scope(
                        stage,
                        prompt_version=str(cache_hit.prompt_version or ""),
                        settings=self.settings,
                    ) as hit_state:
                        # engine=cache & cache_hit=True; no degraded/fallback marker
                        hit_state.finish("cache")
                    try:
                        hit_extra = cached_stage_extra(
                            stage,
                            settings=self.settings,
                            input_row=input_row,
                            prior_results=prior_results,
                            result=cache_hit.result,
                            cached_engine=cache_hit.engine,
                            cached_model=cache_hit.model,
                            cached_prompt_version=cache_hit.prompt_version,
                            cached_fallback_reason=cache_hit.fallback_reason,
                            meta=cache_hit.meta if isinstance(cache_hit.meta, dict) else {},
                        )
                    except Exception:
                        LOG.warning("cache hit shadow/metadata 重建失败（忽略）", exc_info=False)
                        hit_extra = {}
                    execution = StageExecutionResult(
                        result=cache_hit.result,
                        engine="cache",
                        model=cache_hit.model,
                        prompt_version=cache_hit.prompt_version,
                        degraded=bool(cache_hit.degraded),
                        fallback_reason=str(cache_hit.fallback_reason or ""),
                        duration_ms=int(hit_state.duration_ms or 0),
                        provider_attempts=0,
                        status="succeeded",
                        extra=hit_extra,
                    )
                else:
                    llm_obj = self._ensure_llm()
                    trace_id = str(row.get("trace_id") or "") or str(row["stage_key"])
                    job_ref = (
                        str(row["analysis_run_id"])
                        if row.get("analysis_run_id") is not None
                        else ""
                    )
                    exec_kwargs: dict[str, Any] = {
                        "settings": self.settings,
                        "llm": llm_obj,
                        "input_row": input_row,
                        "prior_results": prior_results,
                        "runtime": self._runtime,
                    }
                    if stage == "embedding":
                        exec_kwargs["existing_embedding"] = existing_embedding
                    with telemetry.run_scope(
                        trace_id=trace_id,
                        job_id=job_ref,
                        article_ref=telemetry.pseudonym(row["article_id"]),
                    ):
                        execution = self._executor(stage, **exec_kwargs)
            except Exception as exc:
                error = _classify_unexpected(exc)
                if error.duration_ms == 0 and error.provider_attempts == 0:
                    pass
                outcome = self._fail_stage(handle, error, totals)
                entry["finished"] = True
                if outcome.get("applied") and outcome.get("status") in ("failed", "retryable"):
                    self._project_generation(row, totals)
                return
            cache_entry: dict[str, Any] | None = None
            if (
                cache_hit is None
                and bool(getattr(self.settings, "stage_cache_enabled", True))
                and stage in stage_cache.CACHEABLE_STAGES
                and execution.status == "succeeded"
                and execution.result is not None
            ):
                try:
                    key_obj = cache_key_obj or stage_cache.cache_key_for_stage_row(
                        self.settings,
                        row,
                        source=str(getattr(input_row, "source", "") or ""),
                    )
                    # store_stage_cache performs schema + non-degraded primary
                    # checks and records skip/schema_invalid metrics on rejection.
                    cache_entry = {
                        "key": key_obj,
                        "settings": self.settings,
                        "avoided_tokens_est": stage_cache.estimate_avoided_tokens(
                            stage,
                            self.settings,
                            title=str(getattr(input_row, "title", "") or ""),
                            body=str(getattr(input_row, "body", "") or ""),
                        ),
                        "meta": {
                            "rule_version": str(execution.extra.get("rule_version") or ""),
                            "confidence": execution.extra.get("confidence"),
                            "wp6": {
                                "engine": execution.engine,
                                "model": execution.model,
                                "prompt_version": execution.prompt_version,
                                "fallback_reason": execution.fallback_reason,
                            },
                        },
                    }
                except Exception:
                    cache_entry = None
            outcome = self._complete_stage(handle, execution, totals, cache_entry=cache_entry)
            entry["finished"] = True
            if outcome.get("applied"):
                self._project_generation(row, totals)
        finally:
            self._unregister(handle.stage_key)

    def run_once(self, *, max_stages: int | None = None) -> dict[str, int]:
        totals: dict[str, int] = {
            "claimed": 0, "succeeded": 0, "skipped": 0, "failed": 0, "retryable": 0,
            "reaped": 0, "projected": 0, "released": 0, "lost_leases": 0,
        }
        temp_stop = threading.Event()
        temp_heartbeat: threading.Thread | None = None
        if not self._started:
            self._heartbeat_register()
            def _temp_heartbeat_loop() -> None:
                interval = max(1, int(self.settings.stage_heartbeat_seconds))
                while not temp_stop.wait(interval):
                    try:
                        self.heartbeat_once()
                    except Exception as exc:
                        LOG.debug("临时 heartbeat 失败：%s", type(exc).__name__)

            temp_heartbeat = threading.Thread(
                target=_temp_heartbeat_loop, name="stage-heartbeat-temp", daemon=True
            )
            temp_heartbeat.start()
        try:
            self._ensure_llm()
            self._reap_once(totals)
            processed = 0
            while not self._stop.is_set():
                remaining = None if max_stages is None else max_stages - processed
                if remaining is not None and remaining <= 0:
                    break
                claimed = self._claim_batch(limit=remaining)
                if not claimed:
                    break
                entries = self._register_claimed(claimed)
                for row in claimed:
                    key = str(row["stage_key"])
                    entry = entries.get(key)
                    if entry is None:
                        continue
                    if entry.get("lost") or entry.get("finished"):
                        self._unregister(key)
                        continue
                    if self._stop.is_set():
                        self._release_handle(entry["handle"])
                        entry["finished"] = True
                        totals["released"] = totals.get("released", 0) + 1
                        self._unregister(key)
                        continue
                    if not self._lease_still_owned(entry["handle"]):
                        entry["lost"] = True
                        totals["lost_leases"] = totals.get("lost_leases", 0) + 1
                        self._unregister(key)
                        continue
                    totals["claimed"] += 1
                    self._execute_claimed(row, totals, entry)
                    processed += 1
                    if max_stages is not None and processed >= max_stages:
                        break
                if max_stages is not None and processed >= max_stages:
                    break
            self._project_completed(totals)
        finally:
            temp_stop.set()
            if temp_heartbeat is not None:
                temp_heartbeat.join(timeout=2.0)
            if not self._started and self._owns_llm:
                self.close()
            if not self._started:
                self._heartbeat_stopped()
        # WP7: bound cache events/expired rows, throttled so idle polling does
        # not create a write transaction every 2 seconds.
        try:
            interval = float(
                getattr(self.settings, "stage_cache_prune_interval_seconds", 60) or 60
            )
            now_mono = time.monotonic()
            if now_mono - self._last_cache_prune_at >= max(1.0, interval):
                self._last_cache_prune_at = now_mono
                prune_conn = db.connect(self.settings.db_path)
                try:
                    stage_cache.prune_stage_cache(
                        prune_conn, settings=self.settings, now=self._now(), commit=True
                    )
                finally:
                    prune_conn.close()
        except Exception:
            LOG.debug("WP7 stage cache prune 失败（忽略）", exc_info=False)
        return totals

    # --- loop lifecycle ---
    def start(self) -> None:
        if self._started:
            return
        self._stop.clear()
        self._ensure_llm()
        self._heartbeat_register()
        self._reap_once({})
        self._started = True
        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop, name="stage-heartbeat", daemon=True
        )
        self._heartbeat_thread.start()
        self._reaper_thread = threading.Thread(
            target=self._reaper_loop, name="stage-reaper", daemon=True
        )
        self._reaper_thread.start()
        for index in range(self.worker_count):
            thread = threading.Thread(
                target=self._worker_loop, name=f"stage-worker-{index}", daemon=True
            )
            thread.start()
            self._threads.append(thread)

    def _worker_loop(self) -> None:
        poll = max(0.1, float(self.settings.stage_worker_poll_seconds))
        while not self._stop.is_set():
            try:
                summary = self.run_once()
            except Exception as exc:
                LOG.warning("stage worker 循环异常：%s", type(exc).__name__)
                self._heartbeat_error(exc)
                summary = {"claimed": 0}
            if summary.get("claimed", 0) == 0:
                jitter = 0.8 + 0.4 * self._rng.random()
                self._stop.wait(poll * jitter)

    def stop(self, *, grace_seconds: float | None = None) -> dict[str, int]:
        grace = (
            float(self.settings.stage_shutdown_grace_seconds)
            if grace_seconds is None else max(0.0, float(grace_seconds))
        )
        self._stop.set()
        deadline = time.monotonic() + grace
        for thread in list(self._threads):
            remaining = max(0.0, deadline - time.monotonic())
            thread.join(timeout=remaining)
        released = 0
        with self._lock:
            leftovers = [entry for entry in self._active.values() if not entry.get("finished")]
        for entry in leftovers:
            self._release_handle(entry["handle"])
            entry["lost"] = True
            released += 1
        if self._heartbeat_thread is not None:
            self._heartbeat_thread.join(timeout=2.0)
        if self._reaper_thread is not None:
            self._reaper_thread.join(timeout=2.0)
        self._started = False
        self._threads = []
        self._heartbeat_stopped()
        self.close()
        return {"released": released}

    def run_forever(self) -> None:
        self.start()
        try:
            while not self._stop.wait(0.5):
                pass
        finally:
            self.stop()


def worker_status(settings: Settings) -> dict[str, Any]:
    settings = normalize_stage_settings(settings)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        stats = stage_queue.load_queue_stats(
            conn, now=_default_clock(), mode=settings.stage_queue_mode
        )
        runs_active = conn.execute(
            "SELECT COUNT(*) FROM analysis_runs WHERE status IN ('queued','running')"
        ).fetchone()[0]
    finally:
        conn.close()
    return {
        "mode": settings.stage_queue_mode,
        "queue": stats,
        "active_runs": int(runs_active or 0),
        "runtime": _runtime_health(settings),
        "limits": {
            "worker_concurrency": settings.stage_worker_concurrency,
            "claim_batch": settings.stage_claim_batch,
            "lease_seconds": settings.stage_lease_seconds,
            "heartbeat_seconds": settings.stage_heartbeat_seconds,
            "max_attempts": settings.stage_max_attempts,
            "llm_max_concurrency": settings.llm_max_concurrency,
            "llm_model_max_concurrency": settings.llm_model_max_concurrency,
            "news_source_max_concurrency": settings.news_source_max_concurrency,
        },
    }


def _runtime_health(settings: Settings) -> dict[str, Any]:
    try:
        from app import readiness

        return readiness.operational_summary(settings)
    except Exception:
        return {"available": False, "healthy": False}


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="news-insight stage-worker", description="WP4 阶段队列 worker")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--once", action="store_true", help="处理当前可领取阶段后退出")
    group.add_argument("--loop", action="store_true", help="常驻循环处理阶段")
    group.add_argument("--status", action="store_true", help="输出队列状态 JSON")
    parser.add_argument("--namespace", default=None, help="命名空间（默认取 NEWS_NAMESPACE）")
    parser.add_argument("--max-stages", type=int, default=None, help="--once 最多执行阶段数")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    settings = load_settings()
    if args.status or (not args.once and not args.loop):
        try:
            print(json.dumps(worker_status(settings), ensure_ascii=False))
        except (RuntimeError, OSError, sqlite3.Error) as exc:
            print(json.dumps({"error": type(exc).__name__}, ensure_ascii=False), file=sys.stderr)
            return 2
        return 0
    try:
        namespace = analysis_contract.validate_namespace(
            args.namespace or analysis_contract.configured_namespace()
        )
    except ValueError as exc:
        print(json.dumps({"error": str(exc)}, ensure_ascii=False), file=sys.stderr)
        return 2
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    db.init_db(settings.db_path)
    try:
        pool = StageWorkerPool(settings, namespace=namespace)
    except namespace_guard.NamespaceBindingError as exc:
        print(json.dumps({"error": exc.reason}, ensure_ascii=False), file=sys.stderr)
        return 2
    if args.once:
        try:
            result = pool.run_once(max_stages=args.max_stages)
        except Exception as exc:
            print(json.dumps({"error": type(exc).__name__}, ensure_ascii=False), file=sys.stderr)
            return 2
        print(json.dumps(result, ensure_ascii=False))
        return 0
    pool.start()
    try:
        while True:
            time.sleep(0.5)
    except KeyboardInterrupt:
        pass
    finally:
        pool.stop()
    print(json.dumps({"stopped": True}, ensure_ascii=False))
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
