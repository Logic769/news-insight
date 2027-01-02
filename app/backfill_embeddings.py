"""Backfill article embeddings for already analyzed articles (semantic search).

``python -m app backfill-embeddings --limit 500 --batch 32 [--force]``

只写 article_embeddings 表（以及失败时的 embedding_backfill_state retryable 状态），
不碰任何其它派生字段；可重复运行。`--force` 重算所有已分析文章（换模型/改
EMBED_MAX_CHARS 后用）。`download-models` 把两个模型下载到 LOCAL_MODEL_CACHE
（Docker build 用，不碰 DB）。
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import sqlite3
import time
from pathlib import Path
from typing import Any
from urllib.parse import quote

from app import analysis_contract, db, input_budget, model_runtime
from app.settings import Settings

LOG = logging.getLogger("news_insight.backfill_embeddings")

_ERROR_RUNTIME = "embedding_runtime_error"
_ERROR_DIM = "embedding_dim_mismatch"
_ERROR_PERSIST = "embedding_persist_error"


class _ReadOnlyUnavailable(RuntimeError):
    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def _ro_connect(path: Path) -> sqlite3.Connection:
    """Open an existing SQLite file strictly read-only; never creates files/WAL."""
    resolved = Path(path).resolve()
    if not resolved.exists():
        raise _ReadOnlyUnavailable("database_missing")
    uri = "file:" + quote(resolved.as_posix(), safe="/:") + "?mode=ro"
    conn = sqlite3.connect(uri, uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    return conn


def _has_table(conn: Any, table: str) -> bool:
    try:
        row = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (table,)
        ).fetchone()
    except sqlite3.Error:
        return False
    return row is not None


def _health_unavailable(
    settings: Settings, runtime_state: dict[str, Any], *, error_code: str
) -> dict[str, Any]:
    return {
        "model": _model(settings),
        "preprocess_version": _preprocess_version(settings),
        "embed_max_chars": input_budget.effective_embed_chars(settings),
        "total": 0,
        "covered": 0,
        "missing": 0,
        "stale": 0,
        "backlog": 0,
        "coverage": 0.0,
        "backlog_by_category": {},
        "retryable": 0,
        "retry_waiting": 0,
        "attempts_total": 0,
        "stage_retryable": 0,
        "state": "unavailable",
        "runtime": runtime_state,
        "database_available": False,
        "error_code": error_code,
        "backlog_exact": True,
    }


def _compensate_unavailable_report(
    settings: Settings, *, reason: str, dry_run: bool
) -> dict[str, Any]:
    model = _model(settings)
    base = float(getattr(settings, "embedding_retry_base_seconds", 300.0))
    cap = float(getattr(settings, "embedding_retry_max_seconds", 3600.0))
    return {
        "status": "unavailable",
        "embedded": 0,
        "skipped": 0,
        "failed": 0,
        "remaining": 0,
        "attempted": 0,
        "skipped_backoff": 0,
        "skipped_exhausted": 0,
        "retryable": 0,
        "unavailable_reason": reason,
        "model": model,
        "preprocess_version": _preprocess_version(settings),
        "max_attempts": int(getattr(settings, "embedding_retry_max_attempts", 3)),
        "retry_base_seconds": base,
        "retry_max_seconds": cap,
        "backlog_before": 0,
        "backlog_after": 0,
        "coverage_after": 0.0,
        "dry_run": bool(dry_run),
        "runtime_available": False,
        "error_code": reason,
    }


def _now(now: dt.datetime | None = None) -> dt.datetime:
    return now if now is not None else dt.datetime.now(dt.timezone.utc)


def _fetch_rows(conn: Any, ids: list[str]) -> list[dict[str, Any]]:
    """按 ids 取 title/body，顺序与 ids 一致。"""
    by_id: dict[str, dict[str, Any]] = {}
    for i in range(0, len(ids), 500):
        chunk = ids[i : i + 500]
        placeholders = ",".join("?" for _ in chunk)
        for row in conn.execute(
            "SELECT article_id, title, body, content_hash, hash_version FROM analyzed_articles"
            " WHERE article_id IN (" + placeholders + ")",
            chunk,
        ):
            by_id[row["article_id"]] = dict(row)
    return [by_id[i] for i in ids if i in by_id]


def _preprocess_version(settings: Settings) -> str:
    return str(
        getattr(settings, "embedding_preprocess_version", db.EMBEDDING_PREPROCESS_VERSION)
        or db.EMBEDDING_PREPROCESS_VERSION
    )


def _model(settings: Settings) -> str:
    return str(settings.local_embed_model)


def _runtime_state(
    settings: Settings, runtime: Any | None, *, probe_model: bool = False
) -> tuple[dict[str, Any], Any | None]:
    if getattr(settings, "embedding_backend", "local") == "none":
        return {"available": False, "reason": "embedding_backend_disabled"}, runtime
    rt = runtime
    if rt is None and probe_model:
        try:
            rt = model_runtime.build_model_runtime(settings)
        except Exception:
            LOG.warning("构造本地嵌入 runtime 失败", exc_info=False)
            rt = None
    if rt is None:
        return {"available": False, "reason": "embedding_runtime_uninitialized"}, None
    if not getattr(rt, "available", False) and probe_model:
        try:
            loader = getattr(rt, "load", None)
            if callable(loader):
                loader()
        except Exception:
            LOG.warning("加载本地嵌入模型失败", exc_info=False)
    if getattr(rt, "available", False):
        return {"available": True, "reason": ""}, rt
    return {"available": False, "reason": "embedding_model_unavailable"}, rt


def _backlog_by_category(conn: Any, missing_ids: list[str]) -> dict[str, int]:
    by_category: dict[str, int] = {}
    for start in range(0, len(missing_ids), 500):
        chunk = missing_ids[start : start + 500]
        placeholders = ",".join("?" for _ in chunk)
        try:
            rows = conn.execute(
                "SELECT category FROM analyzed_articles"
                f" WHERE article_id IN ({placeholders})",
                chunk,
            ).fetchall()
        except Exception:
            continue
        for row in rows:
            key = str(row["category"] or "unknown")
            by_category[key] = by_category.get(key, 0) + 1
    return dict(sorted(by_category.items()))


def _stage_embedding_retryable(conn: Any) -> int:
    try:
        row = conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs"
            " WHERE stage = 'embedding' AND status = 'retryable'"
        ).fetchone()
        return int(row[0]) if row else 0
    except Exception:
        return 0


def embedding_health(
    settings: Settings,
    *,
    conn: Any | None = None,
    runtime: Any | None = None,
    probe_model: bool = False,
    now: dt.datetime | None = None,
    lightweight: bool = False,
) -> dict[str, Any]:
    """Read-only embedding backlog/coverage health (no body/title/ID output).

    ``lightweight=True`` uses cheap SQL coverage/state counts (no body scan) for
    the unauthenticated ``/health`` hot path; the exact signature backlog scan is
    exposed by ``/v1/stats/embeddings`` and the ``embedding-health`` CLI.
    """
    rt_rt, _rt_out = _runtime_state(settings, runtime, probe_model=probe_model)
    own_conn = conn is None
    active: Any = conn
    if active is None:
        try:
            active = _ro_connect(settings.db_path)
        except _ReadOnlyUnavailable as exc:
            return _health_unavailable(settings, rt_rt, error_code=exc.code)
        except sqlite3.Error:
            return _health_unavailable(settings, rt_rt, error_code="database_error")
    try:
        if not _has_table(active, "analyzed_articles"):
            return _health_unavailable(settings, rt_rt, error_code="database_uninitialized")
        model = _model(settings)
        preprocess_version = _preprocess_version(settings)
        max_chars = input_budget.effective_embed_chars(settings)
        try:
            if lightweight:
                base = db.embedding_coverage_summary(active, model=model)
                total = int(base["total"])
                covered = int(base["covered"])
                missing_rows = int(base["missing"])
                backlog = missing_rows
                coverage = float(base["coverage"])
                backlog_by_category: dict[str, int] = {}
                retry = db.embedding_retry_summary(active, model=model, now=now)
                backlog_exact = False
            else:
                total = int(
                    active.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0]
                )
                missing_ids = db.missing_embedding_ids(
                    active, model=model, max_chars=max_chars,
                    preprocess_version=preprocess_version,
                )
                backlog = len(missing_ids)
                covered = max(0, total - backlog)
                base = db.embedding_coverage_summary(active, model=model)
                missing_rows = int(base["missing"])
                backlog_by_category = (
                    _backlog_by_category(active, missing_ids) if backlog else {}
                )
                retry = db.embedding_retry_summary(
                    active, model=model, now=now, article_ids=missing_ids,
                )
                coverage = round(covered / total, 6) if total else 0.0
                backlog_exact = True
            if not rt_rt["available"]:
                state = "unavailable"
            elif total == 0:
                state = "empty"
            elif backlog == 0 and retry["retryable"] == 0:
                state = "ready"
            else:
                state = "updating"
            return {
                "model": model,
                "preprocess_version": preprocess_version,
                "embed_max_chars": max_chars,
                "total": total,
                "covered": covered,
                "missing": missing_rows,
                "stale": max(0, backlog - missing_rows) if backlog_exact else 0,
                "backlog": backlog,
                "coverage": coverage,
                "backlog_by_category": backlog_by_category,
                "retryable": int(retry["retryable"]),
                "retry_waiting": int(retry["retry_waiting"]),
                "attempts_total": int(retry["attempts_total"]),
                "stage_retryable": _stage_embedding_retryable(active),
                "state": state,
                "runtime": rt_rt,
                "database_available": True,
                "error_code": "",
                "backlog_exact": backlog_exact,
            }
        except sqlite3.Error as exc:
            code = "database_uninitialized" if "no such table" in str(exc).lower() else "database_error"
            LOG.warning("embedding health 查询失败: %s", type(exc).__name__)
            return _health_unavailable(settings, rt_rt, error_code=code)
    finally:
        if own_conn:
            active.close()


def _select_eligible(
    conn: Any,
    settings: Settings,
    candidate_ids: list[str],
    *,
    batch: int,
    limit: int,
    force: bool,
    max_attempts: int,
    now: dt.datetime,
    respect_backoff: bool = True,
) -> tuple[list[dict[str, Any]], int, int]:
    """Return bounded eligible rows + counts of backoff/exhausted skips."""
    model = _model(settings)
    preprocess_version = _preprocess_version(settings)
    chunk_size = max(16, int(batch))
    selected: list[dict[str, Any]] = []
    skipped_backoff = 0
    skipped_exhausted = 0
    for start in range(0, len(candidate_ids), chunk_size):
        chunk = candidate_ids[start : start + chunk_size]
        rows = _fetch_rows(conn, chunk)
        if not rows:
            continue
        states = (
            db.get_embedding_backfill_states(
                conn, [str(r["article_id"]) for r in rows],
                model=model, preprocess_version=preprocess_version,
            )
            if respect_backoff and not force
            else {}
        )
        for row in rows:
            aid = str(row["article_id"])
            if respect_backoff and not force:
                st = states.get(aid)
                if st:
                    ch, hv = db.embedding_source_signature(
                        content_hash=row.get("content_hash"),
                        hash_version=row.get("hash_version"),
                        title=row.get("title"),
                        body=row.get("body"),
                    )
                    same_sig = (
                        str(st.get("content_hash") or "") == str(ch)
                        and str(st.get("hash_version") or "") == str(hv)
                    )
                    if same_sig:
                        attempts = int(st.get("attempts") or 0)
                        if attempts >= max_attempts:
                            skipped_exhausted += 1
                            continue
                        retry_at = analysis_contract.parse_utc(st.get("retry_after_at"))
                        if retry_at is not None and retry_at > now:
                            skipped_backoff += 1
                            continue
            selected.append(row)
            if limit and len(selected) >= limit:
                return selected, skipped_backoff, skipped_exhausted
    return selected, skipped_backoff, skipped_exhausted


def _failure_backoff(attempts: int, base: float, cap: float) -> float:
    exponent = max(0, int(attempts) - 1)
    return min(float(cap), float(base) * (2 ** exponent))


def _mark_failures(
    conn: Any,
    settings: Settings,
    rows: list[dict[str, Any]],
    error_category: str,
    *,
    retry_base_seconds: float,
    retry_max_seconds: float,
    now: dt.datetime,
) -> None:
    model = _model(settings)
    preprocess_version = _preprocess_version(settings)
    max_chars = input_budget.effective_embed_chars(settings)
    stamp = analysis_contract.format_utc(now)
    try:
        states = db.get_embedding_backfill_states(
            conn, [str(r["article_id"]) for r in rows],
            model=model, preprocess_version=preprocess_version,
        )
        for row in rows:
            aid = str(row["article_id"])
            ch, hv = db.embedding_source_signature(
                content_hash=row.get("content_hash"),
                hash_version=row.get("hash_version"),
                title=row.get("title"),
                body=row.get("body"),
            )
            existing = states.get(aid)
            same_sig = (
                existing is not None
                and str(existing.get("content_hash") or "") == str(ch)
                and str(existing.get("hash_version") or "") == str(hv)
            )
            attempts = 1
            if existing is not None and same_sig:
                attempts = int(existing.get("attempts") or 0) + 1
            retry_at = analysis_contract.format_utc(
                now + dt.timedelta(seconds=_failure_backoff(
                    attempts, retry_base_seconds, retry_max_seconds
                ))
            )
            text_hash = db.embedding_text_hash(
                db.article_embed_text(
                    row.get("title"), row.get("body"), max_chars=max_chars
                )
            )
            db.record_embedding_failure(
                conn,
                article_id=aid,
                model=model,
                preprocess_version=preprocess_version,
                content_hash=ch,
                hash_version=hv,
                error_category=error_category,
                retry_after_at=retry_at,
                text_hash=text_hash,
                now=stamp,
                commit=False,
            )
        conn.commit()
    except Exception:
        LOG.exception("记录 embedding retryable 状态失败")
        try:
            conn.rollback()
        except Exception:
            LOG.debug("回滚 embedding 状态失败", exc_info=False)


def _embed_and_save(
    conn: Any,
    settings: Settings,
    runtime: Any,
    rows: list[dict[str, Any]],
    *,
    retry_base_seconds: float | None = None,
    retry_max_seconds: float | None = None,
    now: dt.datetime | None = None,
) -> tuple[int, int]:
    """一批 embed 并落库；失败保留 retryable 状态。返回 (embedded, failed)。"""
    if not rows:
        return 0, 0
    max_chars = input_budget.effective_embed_chars(settings)
    preprocess_version = _preprocess_version(settings)
    base = float(
        retry_base_seconds
        if retry_base_seconds is not None
        else getattr(settings, "embedding_retry_base_seconds", 300.0)
    )
    cap = float(
        retry_max_seconds
        if retry_max_seconds is not None
        else getattr(settings, "embedding_retry_max_seconds", 3600.0)
    )
    current = _now(now)
    texts = [
        db.article_embed_text(r.get("title"), r.get("body"), max_chars=max_chars)
        for r in rows
    ]
    try:
        vectors = runtime.embed_texts(texts)
    except Exception:
        LOG.exception("嵌入一批失败（%d 篇）", len(rows))
        try:
            conn.rollback()
        except Exception:
            LOG.debug("回滚失败", exc_info=False)
        _mark_failures(
            conn, settings, rows, _ERROR_RUNTIME,
            retry_base_seconds=base, retry_max_seconds=cap, now=current,
        )
        return 0, len(rows)
    if len(vectors) != len(rows):
        LOG.error("嵌入返回 %d 条，期望 %d 条", len(vectors), len(rows))
        _mark_failures(
            conn, settings, rows, _ERROR_DIM,
            retry_base_seconds=base, retry_max_seconds=cap, now=current,
        )
        return 0, len(rows)
    try:
        for row, vec in zip(rows, vectors, strict=True):
            text = db.article_embed_text(
                row.get("title"), row.get("body"), max_chars=max_chars
            )
            content_hash, hash_version = db.embedding_source_signature(
                content_hash=row.get("content_hash"),
                hash_version=row.get("hash_version"),
                title=row.get("title"),
                body=row.get("body"),
            )
            import numpy as np

            db.save_embedding(
                conn,
                article_id=row["article_id"],
                model=_model(settings),
                dim=len(vec),
                vector=np.asarray(vec, dtype="<f4").tobytes(),
                text_hash=db.embedding_text_hash(text),
                content_hash=content_hash,
                hash_version=hash_version,
                preprocess_version=preprocess_version,
                commit=False,
            )
        conn.commit()
    except Exception:
        LOG.exception("写入 embedding 失败（%d 篇）", len(rows))
        try:
            conn.rollback()
        except Exception:
            LOG.debug("回滚 embedding 写入失败", exc_info=False)
        _mark_failures(
            conn, settings, rows, _ERROR_PERSIST,
            retry_base_seconds=base, retry_max_seconds=cap, now=current,
        )
        return 0, len(rows)
    return len(rows), 0


def _resolve_runtime(settings: Settings, runtime: Any | None) -> Any | None:
    if getattr(settings, "embedding_backend", "local") == "none":
        return None
    rt = runtime
    if rt is None:
        rt = model_runtime.build_model_runtime(settings)
    if rt is not None and not getattr(rt, "available", False):
        try:
            loader = getattr(rt, "load", None)
            if callable(loader):
                loader()
        except Exception:
            LOG.warning("加载本地嵌入模型失败", exc_info=False)
    return rt


def _candidate_ids(conn: Any, *, model: str, max_chars: int, preprocess_version: str,
                   force: bool) -> tuple[int, list[str], int]:
    total = int(conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0])
    missing = db.missing_embedding_ids(
        conn, model=model, max_chars=max_chars, preprocess_version=preprocess_version,
    )
    skipped = max(0, total - len(missing))
    if force:
        ids = [
            str(row["article_id"])
            for row in conn.execute(
                "SELECT article_id FROM analyzed_articles"
                " ORDER BY COALESCE(published_at, analyzed_at) DESC, article_id DESC"
            )
        ]
        return total, ids, 0
    return total, missing, skipped


def backfill_embeddings(
    settings: Settings,
    *,
    limit: int = 500,
    batch: int = 32,
    force: bool = False,
    max_attempts: int | None = None,
    retry_base_seconds: float | None = None,
    retry_max_seconds: float | None = None,
    runtime: Any | None = None,
    now: dt.datetime | None = None,
) -> dict[str, Any]:
    """补嵌入 CLI 主体：返回 {"embedded","skipped","failed","remaining"}。"""
    if limit < 0:
        raise ValueError(f"limit 不能为负数（收到 {limit}）")
    if getattr(settings, "embedding_backend", "local") == "none":
        return {
            "embedded": 0, "skipped": 0, "failed": 0, "remaining": -1,
            "status": "unavailable", "unavailable_reason": "embedding_backend_disabled",
        }
    rt = _resolve_runtime(settings, runtime)
    if rt is None or not getattr(rt, "available", False):
        return {
            "embedded": 0, "skipped": 0, "failed": 0, "remaining": -1,
            "status": "unavailable", "unavailable_reason": "embedding_model_unavailable",
        }
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        model = _model(settings)
        max_chars = input_budget.effective_embed_chars(settings)
        pv = _preprocess_version(settings)
        total, candidate_ids, skipped = _candidate_ids(
            conn, model=model, max_chars=max_chars, preprocess_version=pv, force=force,
        )
        effective_max = (
            int(max_attempts)
            if max_attempts is not None
            else int(getattr(settings, "embedding_retry_max_attempts", 3))
        )
        base = (
            float(retry_base_seconds)
            if retry_base_seconds is not None
            else float(getattr(settings, "embedding_retry_base_seconds", 300.0))
        )
        cap = (
            float(retry_max_seconds)
            if retry_max_seconds is not None
            else float(getattr(settings, "embedding_retry_max_seconds", 3600.0))
        )
        now_dt = _now(now)
        step = max(1, int(batch))
        rows, _skip_backoff, _skip_exhausted = _select_eligible(
            conn, settings, candidate_ids, batch=step, limit=limit, force=force,
            max_attempts=effective_max, now=now_dt, respect_backoff=True,
        )
        embedded = 0
        failed = 0
        for i in range(0, len(rows), step):
            got_embedded, got_failed = _embed_and_save(
                conn, settings, rt, rows[i : i + step],
                retry_base_seconds=base, retry_max_seconds=cap, now=now_dt,
            )
            embedded += got_embedded
            failed += got_failed
        remaining = len(
            db.missing_embedding_ids(
                conn, model=model, max_chars=max_chars, preprocess_version=pv,
            )
        )
        return {
            "embedded": embedded,
            "skipped": skipped,
            "failed": failed,
            "remaining": remaining,
        }
    finally:
        conn.close()


def compensate_embeddings(
    settings: Settings,
    *,
    limit: int = 500,
    batch: int = 32,
    force: bool = False,
    max_attempts: int | None = None,
    retry_base_seconds: float | None = None,
    retry_max_seconds: float | None = None,
    dry_run: bool = False,
    runtime: Any | None = None,
    now: dt.datetime | None = None,
) -> dict[str, Any]:
    """Bounded, retry-aware embedding compensation with structured report.

    ``dry_run=True`` is strictly read-only (mode=ro, no mkdir/WAL/DDL); a missing
    or uninitialized database returns a structured ``status=unavailable`` report.
    """
    if limit < 0:
        raise ValueError(f"limit 不能为负数（收到 {limit}）")
    model = _model(settings)
    max_chars = input_budget.effective_embed_chars(settings)
    pv = _preprocess_version(settings)
    max_attempt = (
        int(max_attempts)
        if max_attempts is not None
        else int(getattr(settings, "embedding_retry_max_attempts", 3))
    )
    base = (
        float(retry_base_seconds)
        if retry_base_seconds is not None
        else float(getattr(settings, "embedding_retry_base_seconds", 300.0))
    )
    cap = (
        float(retry_max_seconds)
        if retry_max_seconds is not None
        else float(getattr(settings, "embedding_retry_max_seconds", 3600.0))
    )
    now_dt = _now(now)
    rt: Any | None = None
    if dry_run:
        try:
            conn = _ro_connect(settings.db_path)
        except _ReadOnlyUnavailable as exc:
            return _compensate_unavailable_report(settings, reason=exc.code, dry_run=True)
        except sqlite3.Error:
            return _compensate_unavailable_report(settings, reason="database_error", dry_run=True)
        if not _has_table(conn, "analyzed_articles"):
            conn.close()
            return _compensate_unavailable_report(
                settings, reason="database_uninitialized", dry_run=True
            )
        rt_info, _ = _runtime_state(settings, runtime, probe_model=False)
        rt_available = bool(rt_info["available"])
        unavailable_reason = "" if rt_available else str(
            rt_info.get("reason") or "embedding_model_unavailable"
        )
    else:
        db.init_db(settings.db_path)
        conn = db.connect(settings.db_path)
        rt = _resolve_runtime(settings, runtime)
        if getattr(settings, "embedding_backend", "local") == "none":
            unavailable_reason = "embedding_backend_disabled"
            rt_available = False
        elif rt is None or not getattr(rt, "available", False):
            unavailable_reason = "embedding_model_unavailable"
            rt_available = False
        else:
            unavailable_reason = ""
            rt_available = True
    try:
        if not _has_table(conn, "analyzed_articles"):
            return _compensate_unavailable_report(
                settings, reason="database_uninitialized", dry_run=dry_run
            )
        total, candidate_ids, skipped = _candidate_ids(
            conn, model=model, max_chars=max_chars, preprocess_version=pv, force=force,
        )
        backlog_before_ids = db.missing_embedding_ids(
            conn, model=model, max_chars=max_chars, preprocess_version=pv,
        )
        backlog_before = len(backlog_before_ids)
        report: dict[str, Any] = {
            "status": "ok",
            "embedded": 0,
            "skipped": skipped,
            "failed": 0,
            "remaining": backlog_before,
            "attempted": 0,
            "skipped_backoff": 0,
            "skipped_exhausted": 0,
            "retryable": 0,
            "unavailable_reason": unavailable_reason,
            "model": model,
            "preprocess_version": pv,
            "max_attempts": max_attempt,
            "retry_base_seconds": base,
            "retry_max_seconds": cap,
            "backlog_before": backlog_before,
            "backlog_after": backlog_before,
            "coverage_after": (
                round((total - backlog_before) / total, 6) if total else 0.0
            ),
            "dry_run": bool(dry_run),
            "runtime_available": rt_available,
        }

        def _retryable(ids: list[str]) -> int:
            return int(
                db.embedding_retry_summary(
                    conn, model=model, now=now_dt, article_ids=ids
                )["retryable"]
            )

        if backlog_before == 0:
            report["retryable"] = _retryable(backlog_before_ids)
            report["status"] = "dry_run" if dry_run else "ok"
            return report
        if not rt_available and not dry_run:
            report["status"] = "unavailable"
            report["retryable"] = _retryable(backlog_before_ids)
            return report
        step = max(1, int(batch))
        rows, skipped_backoff, skipped_exhausted = _select_eligible(
            conn, settings, candidate_ids, batch=step, limit=limit, force=force,
            max_attempts=max_attempt, now=now_dt, respect_backoff=True,
        )
        report["skipped_backoff"] = skipped_backoff
        report["skipped_exhausted"] = skipped_exhausted
        if dry_run:
            report["status"] = "dry_run"
            report["attempted"] = 0
            report["eligible"] = len(rows)
            report["retryable"] = _retryable(backlog_before_ids)
            return report
        assert rt is not None
        embedded = 0
        failed = 0
        for i in range(0, len(rows), step):
            got_embedded, got_failed = _embed_and_save(
                conn, settings, rt, rows[i : i + step],
                retry_base_seconds=base, retry_max_seconds=cap, now=now_dt,
            )
            embedded += got_embedded
            failed += got_failed
        remaining_ids = db.missing_embedding_ids(
            conn, model=model, max_chars=max_chars, preprocess_version=pv,
        )
        remaining = len(remaining_ids)
        report.update({
            "embedded": embedded,
            "failed": failed,
            "attempted": embedded + failed,
            "remaining": remaining,
            "backlog_after": remaining,
            "coverage_after": round((total - remaining) / total, 6) if total else 0.0,
            "retryable": _retryable(remaining_ids),
        })
        return report
    finally:
        conn.close()


def embed_missing(
    settings: Settings,
    *,
    runtime: Any | None = None,
    limit: int | None = None,
    respect_backoff: bool = True,
    max_attempts: int | None = None,
    retry_base_seconds: float | None = None,
    retry_max_seconds: float | None = None,
    now: dt.datetime | None = None,
) -> dict[str, Any]:
    """analyze_batch 收尾调用：给缺向量/过期的已分析文章补嵌入（有界 best-effort）。

    任何异常只记日志，不影响分析结果；返回同 backfill 的统计形状。
    """
    try:
        if getattr(settings, "embedding_backend", "local") == "none":
            return {"embedded": 0, "skipped": 0, "failed": 0, "remaining": -1}
        rt = runtime
        if rt is None:
            rt = model_runtime.get_active_runtime()
        if rt is None:
            rt = model_runtime.build_model_runtime(settings)
        if rt is None:
            return {"embedded": 0, "skipped": 0, "failed": 0, "remaining": -1}
        if not getattr(rt, "available", False):
            try:
                rt.load()
            except Exception:
                pass
        if not getattr(rt, "available", False):
            return {"embedded": 0, "skipped": 0, "failed": 0, "remaining": -1}
        conn = db.connect(settings.db_path)
        try:
            model = _model(settings)
            max_chars = input_budget.effective_embed_chars(settings)
            pv = _preprocess_version(settings)
            ids = db.missing_embedding_ids(
                conn, model=model, max_chars=max_chars, preprocess_version=pv,
            )
            if limit is None:
                limit = int(getattr(settings, "embedding_tail_limit", 64))
            if limit <= 0 or not ids:
                return {
                    "embedded": 0, "skipped": 0, "failed": 0,
                    "remaining": max(0, len(ids)),
                }
            max_attempt = (
                int(max_attempts)
                if max_attempts is not None
                else int(getattr(settings, "embedding_retry_max_attempts", 3))
            )
            base = (
                float(retry_base_seconds)
                if retry_base_seconds is not None
                else float(getattr(settings, "embedding_retry_base_seconds", 300.0))
            )
            cap = (
                float(retry_max_seconds)
                if retry_max_seconds is not None
                else float(getattr(settings, "embedding_retry_max_seconds", 3600.0))
            )
            now_dt = _now(now)
            step = 32
            rows, _sb, _se = _select_eligible(
                conn, settings, ids, batch=step, limit=limit, force=False,
                max_attempts=max_attempt, now=now_dt,
                respect_backoff=respect_backoff,
            )
            embedded = 0
            failed = 0
            for i in range(0, len(rows), step):
                got_embedded, got_failed = _embed_and_save(
                    conn, settings, rt, rows[i : i + step],
                    retry_base_seconds=base, retry_max_seconds=cap, now=now_dt,
                )
                embedded += got_embedded
                failed += got_failed
            return {
                "embedded": embedded,
                "skipped": 0,
                "failed": failed,
                "remaining": max(0, len(ids) - embedded),
            }
        finally:
            conn.close()
    except Exception:
        LOG.exception("补嵌入失败（不影响分析结果）")
        return {"embedded": 0, "skipped": 0, "failed": 0, "remaining": -1}


def download_models(settings: Settings) -> dict[str, Any]:
    """把嵌入 + 重排模型下载到 LOCAL_MODEL_CACHE（Docker build 阶段用，不碰 DB）。

    仓库根目录的 MODEL_MANIFEST.json 是唯一受信清单：Dockerfile 会在下载前把它
    复制到 /app/models/MODEL_MANIFEST.json。下载完成后逐文件按清单校验 size+sha256，
    不匹配/缺文件即抛 RuntimeError（构建失败，fail-closed）。未提供完整清单时
    （本地开发/旧流程）只写 MODEL_DOWNLOAD_META.json 构建元数据，不伪造清单，并
    在配置了 LOCAL_*_SHA256 / LOCAL_*_REVISION 时同样强制校验。
    """
    from fastembed import TextEmbedding
    from fastembed.rerank.cross_encoder import TextCrossEncoder

    cache = Path(settings.local_model_cache)
    cache.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    TextEmbedding(
        model_name=settings.local_embed_model,
        cache_dir=str(cache),
        threads=settings.local_model_threads,
    )
    TextCrossEncoder(
        model_name=settings.local_rerank_model,
        cache_dir=str(cache),
        threads=settings.local_model_threads,
    )
    meta = {
        "embed_model": settings.local_embed_model,
        "embed_revision": getattr(settings, "local_embed_revision", ""),
        "embed_sha256": getattr(settings, "local_embed_sha256", ""),
        "rerank_model": settings.local_rerank_model,
        "rerank_revision": getattr(settings, "local_rerank_revision", ""),
        "rerank_sha256": getattr(settings, "local_rerank_sha256", ""),
        "cache_dir": str(cache),
        "seconds": round(time.time() - t0, 1),
    }
    manifest_file = cache / model_runtime.MANIFEST_FILENAME
    if manifest_file.is_file():
        try:
            verification = model_runtime.verify_model_cache(
                str(cache),
                manifest_path=str(manifest_file),
                embed_model=settings.local_embed_model,
                rerank_model=settings.local_rerank_model,
                rerank_enabled=settings.rerank_enabled,
                embed_sha256=getattr(settings, "local_embed_sha256", ""),
                rerank_sha256=getattr(settings, "local_rerank_sha256", ""),
                embed_revision=getattr(settings, "local_embed_revision", ""),
                rerank_revision=getattr(settings, "local_rerank_revision", ""),
                require_manifest=True,
            )
        except model_runtime.ModelIntegrityError as exc:
            raise RuntimeError(f"model manifest verification failed: {exc}") from exc
        meta["manifest"] = "MODEL_MANIFEST.json"
        meta["verification"] = verification
        return meta
    # 无受信清单：写单独的构建元数据（切勿占用 MODEL_MANIFEST.json，避免运行期
    # 把非完整清单误当受信清单或出现旧格式绕过校验）。
    try:
        (cache / "MODEL_DOWNLOAD_META.json").write_text(
            json.dumps(meta, ensure_ascii=False, sort_keys=True, indent=2),
            encoding="utf-8",
        )
    except OSError as exc:
        LOG.warning("写入模型下载元数据失败（不影响下载）: %s", type(exc).__name__)
    try:
        meta["verification"] = model_runtime.verify_model_cache(
            str(cache),
            embed_model=settings.local_embed_model,
            rerank_model=settings.local_rerank_model,
            rerank_enabled=settings.rerank_enabled,
            embed_sha256=getattr(settings, "local_embed_sha256", ""),
            rerank_sha256=getattr(settings, "local_rerank_sha256", ""),
            embed_revision=getattr(settings, "local_embed_revision", ""),
            rerank_revision=getattr(settings, "local_rerank_revision", ""),
        )
    except model_runtime.ModelIntegrityError as exc:
        raise RuntimeError(f"model hash verification failed: {exc}") from exc
    return meta
