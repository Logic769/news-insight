"""Single-namespace binding guard for the shared analysis store."""

from __future__ import annotations

import logging
import sqlite3
from typing import Any

from app import analysis_contract

LOG = logging.getLogger("news_insight.namespace_guard")

IDENTITY_TABLE = "analysis_store_identity"
REASON_MISSING = "namespace_binding_missing"
REASON_CONFLICT = "namespace_binding_conflict"
REASON_INVALID = "invalid_namespace"

_MESSAGES = {
    REASON_MISSING: "namespace 绑定尚未初始化或数据库只读，请先在可写副本完成迁移",
    REASON_CONFLICT: "namespace 绑定冲突：当前库已绑定其他 namespace 或历史数据归属冲突",
    REASON_INVALID: "namespace 格式非法",
}

_CREATE_IDENTITY_SQL = """
CREATE TABLE IF NOT EXISTS analysis_store_identity (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    namespace TEXT NOT NULL,
    created_at TEXT NOT NULL
)
"""

# Only real receipts and stage/input/run ownership count toward namespace
# discovery. Rejected audit rows may carry deliberately wrong namespaces.
_HISTORY_SOURCES: tuple[tuple[str, str], ...] = (
    ("ingest_events", "status <> 'rejected'"),
    ("ingest_article_seq_state", ""),
    ("analysis_article_inputs", ""),
    ("analysis_stage_runs", ""),
    ("analysis_runs", ""),
    ("runs", ""),
)


class NamespaceBindingError(RuntimeError):
    """Fail-closed namespace binding error with a stable machine reason."""

    def __init__(self, reason: str, *, readonly: bool = False) -> None:
        self.reason = reason
        self.readonly = readonly
        detail = _MESSAGES.get(reason, reason)
        super().__init__(f"{reason}: {detail}")


def _validate(namespace: str) -> str:
    try:
        return analysis_contract.validate_namespace(namespace)
    except ValueError as exc:
        raise NamespaceBindingError(REASON_INVALID) from exc


def _is_readonly_error(exc: BaseException) -> bool:
    message = str(exc).lower()
    return "readonly" in message or "read-only" in message


def _table_exists(conn: sqlite3.Connection, table: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (table,)
    ).fetchone()
    return row is not None


def _read_binding(conn: sqlite3.Connection) -> tuple[bool, str | None]:
    """Return (table_present, bound_namespace); read-only, never issues DDL/DML."""
    if not _table_exists(conn, IDENTITY_TABLE):
        return False, None
    row = conn.execute(
        f"SELECT namespace FROM {IDENTITY_TABLE} WHERE singleton = 1"
    ).fetchone()
    if row is None:
        return True, None
    value = str(row[0] or "").strip()
    return True, value or None


def _history_namespaces(conn: sqlite3.Connection) -> set[str]:
    found: set[str] = set()
    for table, extra_where in _HISTORY_SOURCES:
        if not _table_exists(conn, table):
            continue
        columns = {str(row[1]) for row in conn.execute(f"PRAGMA table_info({table})")}
        if "namespace" not in columns:
            continue
        where = "namespace IS NOT NULL AND TRIM(namespace) <> ''"
        if extra_where:
            if "status" not in columns:
                continue
            where += f" AND {extra_where}"
        try:
            rows = conn.execute(
                f"SELECT DISTINCT namespace FROM {table} WHERE {where}"
            ).fetchall()
        except sqlite3.OperationalError as exc:
            message = str(exc).lower()
            if "no such table" in message or "no such column" in message:
                continue
            raise
        for row in rows:
            value = str(row[0] or "").strip()
            if value:
                found.add(value)
    return found


def _insert_binding(conn: sqlite3.Connection, namespace: str, history: set[str]) -> None:
    bound = _read_binding(conn)[1]
    if bound is not None:
        if bound != namespace:
            raise NamespaceBindingError(REASON_CONFLICT)
        return
    if len(history) > 1:
        raise NamespaceBindingError(REASON_CONFLICT)
    if history:
        unique = next(iter(history))
        if unique != namespace:
            raise NamespaceBindingError(REASON_CONFLICT)
        note = "唯一历史有效 namespace 与当前实例配置一致，完成首次绑定"
    else:
        note = "库内无有效 namespace 历史（空库或仅 legacy 行），按当前实例配置首次绑定"
    try:
        conn.execute(
            f"INSERT INTO {IDENTITY_TABLE} (singleton, namespace, created_at) VALUES (1, ?, ?)",
            (namespace, analysis_contract.format_utc()),
        )
    except sqlite3.IntegrityError:
        bound = _read_binding(conn)[1]
        if bound == namespace:
            return
        raise NamespaceBindingError(REASON_CONFLICT) from None
    LOG.info("namespace_guard: %s", note)


def _ensure_locked(conn: sqlite3.Connection, namespace: str) -> None:
    if not _table_exists(conn, IDENTITY_TABLE):
        conn.execute(_CREATE_IDENTITY_SQL)
    _insert_binding(conn, namespace, _history_namespaces(conn))


def ensure_namespace_binding(conn: sqlite3.Connection, namespace: str) -> None:
    """Check or first-bind the unique namespace; never commits caller work."""
    requested = _validate(namespace)
    present, bound = _read_binding(conn)
    if present and bound is not None:
        if bound != requested:
            raise NamespaceBindingError(REASON_CONFLICT)
        return
    if conn.in_transaction:
        savepoint = "namespace_binding_guard"
        created = False
        try:
            conn.execute(f"SAVEPOINT {savepoint}")
            created = True
            _ensure_locked(conn, requested)
            conn.execute(f"RELEASE {savepoint}")
        except NamespaceBindingError:
            if created:
                conn.execute(f"ROLLBACK TO {savepoint}")
                conn.execute(f"RELEASE {savepoint}")
            raise
        except sqlite3.OperationalError as exc:
            if created:
                conn.execute(f"ROLLBACK TO {savepoint}")
                conn.execute(f"RELEASE {savepoint}")
            if _is_readonly_error(exc):
                raise NamespaceBindingError(REASON_MISSING, readonly=True) from exc
            raise
        except BaseException:
            if created:
                conn.execute(f"ROLLBACK TO {savepoint}")
                conn.execute(f"RELEASE {savepoint}")
            raise
        return
    try:
        conn.execute("BEGIN IMMEDIATE")
        try:
            _ensure_locked(conn, requested)
            conn.commit()
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
    except sqlite3.OperationalError as exc:
        if _is_readonly_error(exc):
            raise NamespaceBindingError(REASON_MISSING, readonly=True) from exc
        raise


def assert_bound_namespace(conn: sqlite3.Connection, namespace: str) -> None:
    """Read-only check of the existing binding; missing or mismatch fails closed."""
    requested = _validate(namespace)
    present, bound = _read_binding(conn)
    if not present or bound is None:
        raise NamespaceBindingError(REASON_MISSING)
    if bound != requested:
        raise NamespaceBindingError(REASON_CONFLICT)


def namespace_binding_diagnostics(
    conn: sqlite3.Connection,
    *,
    expected_namespace: str | None = None,
    deep: bool = True,
) -> dict[str, Any]:
    """Sanitized diagnostics: namespace count and conflict type only."""
    expected = _validate(expected_namespace) if expected_namespace else None
    try:
        present, bound = _read_binding(conn)
        # Hot-path callers (ingest gate / worker heartbeat) only need the
        # authoritative binding when it already matches the instance. Once a
        # store is bound, all guarded writes fail closed on mismatch, so rescanning
        # every historical table on each request adds latency without changing
        # enforcement. Deep diagnostics (readiness endpoint) still scan history.
        if not deep and present and bound is not None and (
            expected is None or bound == expected
        ):
            return {
                "state": "bound_matching" if expected is not None else "bound",
                "namespace_count": 1,
                "conflict_type": None,
                "table_present": True,
            }
        history = _history_namespaces(conn)
    except sqlite3.Error:
        return {
            "state": "unavailable",
            "namespace_count": 0,
            "conflict_type": "db_unavailable",
            "table_present": False,
        }
    values = set(history)
    if bound:
        values.add(bound)
    conflict_type: str | None = None
    if not present:
        state = "missing"
    elif bound is None:
        state = "unbound"
    elif expected is not None and bound != expected:
        state = "conflict"
        conflict_type = "binding_mismatch"
    else:
        state = "bound_matching" if expected is not None else "bound"
    foreign = history - ({bound} if bound else set())
    if bound is None:
        if len(values) > 1:
            state = "conflict"
            conflict_type = "multiple_historical_namespaces"
        elif len(values) == 1 and expected is not None and next(iter(values)) != expected:
            state = "conflict"
            conflict_type = "namespace_config_mismatch"
    elif foreign:
        state = "conflict"
        conflict_type = conflict_type or "multiple_historical_namespaces"
    return {
        "state": state,
        "namespace_count": len(values),
        "conflict_type": conflict_type,
        "table_present": present,
    }
