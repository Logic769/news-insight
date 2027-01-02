"""I1: single-store namespace binding guard and write-entry protection."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import stat
import threading
from dataclasses import replace
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app import analysis_contract, db, ingest, namespace_guard, readiness
from app.main import create_app
from app.settings import load_settings
from app.stage_worker import StageWorkerPool


def _settings(tmp_path: Path, **overrides):
    base = dict(
        data_dir=tmp_path,
        news_source_mode="demo",
        llm_api_key="",
        api_key="",
        require_auth=False,
        admin_password="",
    )
    base.update(overrides)
    return replace(load_settings(), **base)


def _article(article_id: str, *, title: str = "合成标题", body: str = "合成正文") -> dict:
    return {
        "id": article_id,
        "source": "synthetic-src",
        "url": f"https://example.test/{article_id}",
        "title": title,
        "list_title": "",
        "published_at": "2026-12-30 10:00:00",
        "published_at_utc": "2026-12-30 02:00:00",
        "timezone": "Asia/Shanghai",
        "content": body,
        "raw_content": body,
        "body_html": f"<p>{body}</p>",
        "content_length": len(body),
        "updated_at": "2026-12-30 10:00:05",
    }


def _event(article: dict, *, event_id: str, namespace: str = "news", seq: int | None = None):
    event = ingest.build_reconcile_event(
        namespace=namespace, article=article, event_id=event_id
    )
    if seq is not None:
        event["payload_version"] = 2
        event["outbox_seq"] = seq
        event["seq"] = seq
    return event


def _batch(*events: dict) -> dict:
    return {"schema_version": 1, "events": list(events)}


def _default_result(stage: str) -> dict:
    if stage == "normalize":
        return {}
    if stage == "classify":
        return {
            "category": "other",
            "category_confidence": 0.9,
            "category_engine": "llm",
            "industry": "",
            "industry_confidence": None,
            "industry_engine": "",
        }
    if stage == "relevance":
        return {"relevance_score": 0.5, "relevance_engine": "llm", "relevance_reason": "r"}
    if stage == "tags":
        return {"hits": [], "tag_engine": "llm"}
    if stage == "extract":
        return {"results": [], "extract_engine": "none"}
    return {
        "score_version": "value-v2",
        "value_score": 0.4,
        "value_band": "low",
        "category_fit": 0.5,
        "dimensions": {},
        "evidence": {},
        "reason": "r",
        "engine": "llm",
        "model": "test-model",
        "prompt_version": "v1",
        "status": "ok",
    }


def _insert_stage_row(
    conn: sqlite3.Connection,
    *,
    namespace: str,
    article_id: str,
    content_hash: str,
    hash_version: str,
    analysis_version: str,
    stage: str,
    status: str,
    stage_version: str = "test-v1",
    lease_until: str | None = None,
    result: dict | None = None,
) -> str:
    now = analysis_contract.format_utc()
    key = analysis_contract.stage_key_for(
        namespace=namespace,
        article_id=article_id,
        content_hash=content_hash,
        hash_version=hash_version,
        stage=stage,
        stage_version=stage_version,
    )
    conn.execute(
        "INSERT INTO analysis_stage_runs (stage_key, namespace, article_id, content_hash,"
        " hash_version, input_parts_json, stage, stage_version, analysis_version,"
        " stage_input_hash, status, attempt, engine, result_ref, lease_until,"
        " updated_at, created_at, queued_at, started_at, finished_at)"
        " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            key, namespace, article_id, content_hash, hash_version, "{}", stage,
            stage_version, analysis_version, "stage-hash", status, 0, "llm", key,
            lease_until, now, now, now, now, now,
        ),
    )
    if result is not None:
        conn.execute(
            "INSERT OR REPLACE INTO analysis_stage_results"
            " (stage_key, result_json, created_at, result_hash, updated_at)"
            " VALUES (?,?,?,?,?)",
            (key, json.dumps(result, ensure_ascii=False), now, "result-hash", now),
        )
    return key


def _seed_generation(
    conn: sqlite3.Connection,
    *,
    namespace: str,
    article_id: str,
    content_hash: str,
    hash_version: str = analysis_contract.HASH_VERSION,
    analysis_version: str = "av-test",
) -> None:
    now = analysis_contract.format_utc()
    article = _article(article_id)
    conn.execute(
        "INSERT OR REPLACE INTO analysis_article_inputs (namespace, article_id,"
        " content_hash, hash_version, input_parts_json, source, url, title, body,"
        " body_html, published_at, published_at_utc, timezone, content_length,"
        " source_updated_at, created_at, updated_at)"
        " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            namespace, article_id, content_hash, hash_version, "{}", "synthetic-src",
            article["url"], article["title"], article["content"], article["body_html"],
            article["published_at"], article["published_at_utc"], article["timezone"],
            article["content_length"], article["updated_at"], now, now,
        ),
    )
    for stage in ingest.STAGES_REQUIRED:
        _insert_stage_row(
            conn, namespace=namespace, article_id=article_id, content_hash=content_hash,
            hash_version=hash_version, analysis_version=analysis_version, stage=stage,
            status="succeeded", result=_default_result(stage),
        )
    conn.commit()


def _snapshot(conn: sqlite3.Connection) -> dict[str, list[dict]]:
    tables = (
        "analysis_store_identity", "ingest_events", "ingest_article_seq_state",
        "analysis_article_inputs", "analysis_stage_runs", "analysis_stage_results",
        "analysis_runs", "analyzed_articles", "article_tags", "extractions", "runs",
    )
    out: dict[str, list[dict]] = {}
    for table in tables:
        rows = conn.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall()
        out[table] = [dict(row) for row in rows]
    return out


def _raw_schema_db(path: Path) -> None:
    raw = sqlite3.connect(path)
    try:
        raw.executescript(db.SCHEMA_SQL)
        raw.commit()
    finally:
        raw.close()


def test_first_binding_is_idempotent(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        for _ in range(3):
            namespace_guard.ensure_namespace_binding(conn, "news")
        conn.commit()
        rows = conn.execute(
            "SELECT singleton, namespace FROM analysis_store_identity"
        ).fetchall()
        assert [(r["singleton"], r["namespace"]) for r in rows] == [(1, "news")]
    finally:
        conn.close()
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_store_identity"
        ).fetchone()[0] == 1
    finally:
        conn.close()


def test_other_namespace_is_rejected_before_ingest(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        article = _article("a" * 32)
        first = ingest.ingest_batch(
            conn, settings,
            _batch(_event(article, event_id="e-a-1", namespace="news", seq=1)),
        )
        assert first["results"][0]["status"] == "accepted"
        before = _snapshot(conn)
        with pytest.raises(ingest.IngestRequestError) as exc:
            ingest.ingest_batch(
                conn, settings,
                _batch(_event(article, event_id="e-b-1", namespace="other", seq=1)),
                namespace="other",
            )
        assert exc.value.reason == namespace_guard.REASON_CONFLICT
        assert _snapshot(conn) == before
        assert conn.execute(
            "SELECT COUNT(*) FROM analyzed_articles"
        ).fetchone()[0] == 0
    finally:
        conn.close()


def test_direct_projection_cannot_replace_other_namespace(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        article = _article("b" * 32)
        event = _event(article, event_id="e-a-proj")
        ingest.ingest_batch(conn, settings, _batch(event))
        av = ingest.analysis_version_for(ingest.stage_versions(settings))
        _seed_generation(
            conn, namespace="news", article_id=article["id"],
            content_hash=event["content_hash"], analysis_version=av,
        )
        projected = ingest.project_generation(
            conn, namespace="news", article_id=article["id"],
            content_hash=event["content_hash"], hash_version=event["hash_version"],
            analysis_version=av,
        )
        assert projected["projected"] is True
        before = _snapshot(conn)["analyzed_articles"]
        _seed_generation(
            conn, namespace="other", article_id=article["id"],
            content_hash="sha256:" + "1" * 64, analysis_version="av-b",
        )
        before_total = _snapshot(conn)
        with pytest.raises(namespace_guard.NamespaceBindingError) as exc:
            ingest.project_generation(
                conn, namespace="other", article_id=article["id"],
                content_hash="sha256:" + "1" * 64,
                hash_version=analysis_contract.HASH_VERSION,
                analysis_version="av-b",
            )
        assert exc.value.reason == namespace_guard.REASON_CONFLICT
        after = _snapshot(conn)
        assert after["analyzed_articles"] == before
        assert after["analyzed_articles"] == before_total["analyzed_articles"]
    finally:
        conn.close()


def test_two_connections_race_to_bind(tmp_path: Path) -> None:
    path = tmp_path / "race.db"
    _raw_schema_db(path)
    barrier = threading.Barrier(2)
    outcomes: list[tuple[str, str]] = []
    lock = threading.Lock()

    def _runner(namespace: str) -> None:
        conn = sqlite3.connect(str(path), timeout=30.0)
        try:
            barrier.wait(timeout=10)
            try:
                namespace_guard.ensure_namespace_binding(conn, namespace)
                result = ("ok", namespace)
            except namespace_guard.NamespaceBindingError as exc:
                result = ("error", exc.reason)
            with lock:
                outcomes.append(result)
        finally:
            conn.close()

    threads = [
        threading.Thread(target=_runner, args=("ns-a",)),
        threading.Thread(target=_runner, args=("ns-b",)),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=20)
    assert sorted(outcomes) == [
        ("error", namespace_guard.REASON_CONFLICT),
        ("ok", "ns-a"),
    ] or sorted(outcomes) == [
        ("error", namespace_guard.REASON_CONFLICT),
        ("ok", "ns-b"),
    ]
    conn = sqlite3.connect(str(path))
    try:
        rows = conn.execute(
            "SELECT singleton, namespace FROM analysis_store_identity"
        ).fetchall()
        assert len(rows) == 1 and rows[0][0] == 1 and rows[0][1] in ("ns-a", "ns-b")
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    finally:
        conn.close()


def test_rejected_audit_namespace_does_not_poison_binding(tmp_path: Path) -> None:
    path = tmp_path / "audit.db"
    _raw_schema_db(path)
    conn = sqlite3.connect(str(path))
    conn.row_factory = sqlite3.Row
    try:
        now = analysis_contract.format_utc()
        conn.execute(
            "INSERT INTO ingest_events (event_id, namespace, article_id, content_hash,"
            " hash_version, payload_version, received_at, status)"
            " VALUES (?,?,?,?,?,?,?,?)",
            ("e-a", "news", "a" * 32, "sha256:" + "a" * 64,
             analysis_contract.HASH_VERSION, 1, now, "accepted"),
        )
        conn.execute(
            "INSERT INTO ingest_events (event_id, namespace, article_id, content_hash,"
            " hash_version, payload_version, received_at, status)"
            " VALUES (?,?,?,?,?,?,?,?)",
            ("e-rejected", "other", "b" * 32, "sha256:" + "b" * 64,
             analysis_contract.HASH_VERSION, 1, now, "rejected"),
        )
        conn.commit()
        namespace_guard.ensure_namespace_binding(conn, "news")
        conn.commit()
        row = conn.execute(
            "SELECT namespace FROM analysis_store_identity WHERE singleton=1"
        ).fetchone()
        assert row["namespace"] == "news"
        rejected = conn.execute(
            "SELECT namespace, status FROM ingest_events WHERE event_id='e-rejected'"
        ).fetchone()
        assert (rejected["namespace"], rejected["status"]) == ("other", "rejected")
        diag = namespace_guard.namespace_binding_diagnostics(
            conn, expected_namespace="news"
        )
        assert diag["state"] == "bound_matching"
        assert diag["namespace_count"] == 1
    finally:
        conn.close()


def test_mixed_accepted_history_is_reported_without_mutation(tmp_path: Path) -> None:
    path = tmp_path / "mixed.db"
    _raw_schema_db(path)
    conn = sqlite3.connect(str(path))
    conn.row_factory = sqlite3.Row
    try:
        now = analysis_contract.format_utc()
        for idx, namespace in enumerate(("ns-a", "ns-b")):
            conn.execute(
                "INSERT INTO ingest_events (event_id, namespace, article_id, content_hash,"
                " hash_version, payload_version, received_at, status)"
                " VALUES (?,?,?,?,?,?,?,?)",
                (f"e-{idx}", namespace, str(idx) * 32, "sha256:" + str(idx) * 64,
                 analysis_contract.HASH_VERSION, 1, now, "accepted"),
            )
        conn.commit()
        before = _snapshot(conn)
        with pytest.raises(namespace_guard.NamespaceBindingError) as exc:
            namespace_guard.ensure_namespace_binding(conn, "ns-a")
        assert exc.value.reason == namespace_guard.REASON_CONFLICT
        assert _snapshot(conn) == before
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_store_identity"
        ).fetchone()[0] == 0
        diag = namespace_guard.namespace_binding_diagnostics(
            conn, expected_namespace="ns-a"
        )
        assert diag["state"] == "conflict"
        assert diag["namespace_count"] == 2
        assert diag["conflict_type"] == "multiple_historical_namespaces"
        assert "ns-a" not in json.dumps(diag) and "ns-b" not in json.dumps(diag)
    finally:
        conn.close()


def test_binding_does_not_commit_outer_transaction(tmp_path: Path) -> None:
    path = tmp_path / "tx.db"
    _raw_schema_db(path)
    conn = sqlite3.connect(str(path))
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("BEGIN")
        conn.execute(
            "INSERT INTO runs (started_at, mode) VALUES ('outer', 'test')"
        )
        namespace_guard.ensure_namespace_binding(conn, "news")
        assert conn.in_transaction
        conn.rollback()
        assert conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_store_identity"
        ).fetchone()[0] == 0
        conn.execute("BEGIN")
        conn.execute(
            "INSERT INTO runs (started_at, mode) VALUES ('outer2', 'test2')"
        )
        namespace_guard.ensure_namespace_binding(conn, "news")
        with pytest.raises(namespace_guard.NamespaceBindingError) as exc:
            namespace_guard.ensure_namespace_binding(conn, "other")
        assert exc.value.reason == namespace_guard.REASON_CONFLICT
        assert conn.in_transaction
        assert conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0] == 1
        conn.commit()
        assert conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0] == 1
        assert conn.execute(
            "SELECT namespace FROM analysis_store_identity WHERE singleton=1"
        ).fetchone()[0] == "news"
    finally:
        conn.close()


def test_readonly_bound_database_remains_readable(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        db.save_analysis(
            conn,
            article_id="r" * 32,
            source="synthetic-src",
            url="https://example.test/readonly",
            title="合成只读检索词标题",
            published_at="2026-12-30 10:00:00",
            published_at_utc="2026-12-30 02:00:00",
            content_length=8,
            tag_engine="rules",
            extract_engine="rules",
            tags=[],
            extractions=[],
            body="合成只读检索词正文",
        )
        conn.execute("PRAGMA journal_mode=DELETE")
        conn.commit()
    finally:
        conn.close()
    before = hashlib.sha256(settings.db_path.read_bytes()).hexdigest()
    os.chmod(settings.db_path, stat.S_IREAD)
    try:
        db.init_db(settings.db_path)
        app = create_app(settings)
        with TestClient(app) as client:
            response = client.get("/v1/search", params={"q": "合成只读检索词"})
            assert response.status_code == 200, response.text
            assert "r" * 32 in response.text
            assert client.get("/health").status_code == 200
    finally:
        os.chmod(settings.db_path, stat.S_IWRITE | stat.S_IREAD)
    after = hashlib.sha256(settings.db_path.read_bytes()).hexdigest()
    assert after == before
    conn = db.connect(settings.db_path)
    try:
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_store_identity"
        ).fetchone()[0] == 1
    finally:
        conn.close()


def test_worker_recovery_is_scoped_to_bound_namespace(tmp_path: Path) -> None:
    settings = _settings(tmp_path, stage_queue_mode="worker")
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        foreign_hash = "sha256:" + "f" * 64
        _seed_generation(
            conn, namespace="other", article_id="d" * 32,
            content_hash=foreign_hash, analysis_version="av-other",
        )
        _insert_stage_row(
            conn, namespace="other", article_id="d" * 32,
            content_hash=foreign_hash, hash_version=analysis_contract.HASH_VERSION,
            analysis_version="av-other", stage="embedding", status="running",
            lease_until="2000-01-01T00:00:00.000Z",
        )
        _insert_stage_row(
            conn, namespace="other", article_id="e" * 32,
            content_hash="sha256:" + "e" * 64,
            hash_version=analysis_contract.HASH_VERSION,
            analysis_version="av-other", stage="normalize", status="queued",
        )
        conn.commit()
        before = _snapshot(conn)
    finally:
        conn.close()
    pool = StageWorkerPool(
        settings, namespace="news", llm=object(), runtime=object(),
        executor=lambda *a, **k: None,
    )
    summary = pool.run_once()
    assert summary["claimed"] == 0
    assert summary["reaped"] == 0
    assert summary["projected"] == 0
    conn = db.connect(settings.db_path)
    try:
        after = _snapshot(conn)
        assert after["analysis_stage_runs"] == before["analysis_stage_runs"]
        assert after["analyzed_articles"] == before["analyzed_articles"]
    finally:
        conn.close()


def test_restart_with_new_namespace_fails_closed(tmp_path: Path, monkeypatch) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        article = _article("9" * 32)
        event = _event(article, event_id="e-a")
        ingest.ingest_batch(conn, settings, _batch(event))
        av = ingest.analysis_version_for(ingest.stage_versions(settings))
        _seed_generation(
            conn, namespace="news", article_id=article["id"],
            content_hash=event["content_hash"], analysis_version=av,
        )
        ingest.project_generation(
            conn, namespace="news", article_id=article["id"],
            content_hash=event["content_hash"], hash_version=event["hash_version"],
            analysis_version=av,
        )
        before = _snapshot(conn)
    finally:
        conn.close()
    monkeypatch.setenv("NEWS_NAMESPACE", "other-ns")
    with pytest.raises(namespace_guard.NamespaceBindingError) as exc:
        db.init_db(settings.db_path)
    assert exc.value.reason == namespace_guard.REASON_CONFLICT
    with pytest.raises(namespace_guard.NamespaceBindingError) as exc2:
        StageWorkerPool(settings, namespace="other-ns", llm=object(), runtime=object())
    assert exc2.value.reason == namespace_guard.REASON_CONFLICT
    conn = db.connect(settings.db_path)
    try:
        with pytest.raises(namespace_guard.NamespaceBindingError) as exc3:
            db.save_analysis(
                conn,
                article_id="8" * 32,
                source="synthetic-src",
                url="https://example.test/legacy-write",
                title="合成历史写入",
                published_at="2026-12-30 10:00:00",
                published_at_utc="2026-12-30 02:00:00",
                content_length=4,
                tag_engine="rules",
                extract_engine="rules",
                tags=[],
                extractions=[],
                body="合成正文",
            )
        assert exc3.value.reason == namespace_guard.REASON_CONFLICT
        assert _snapshot(conn) == before
    finally:
        conn.close()


def test_readonly_unbound_legacy_reports_readiness_reason(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        conn.execute("DELETE FROM analysis_store_identity")
        conn.execute("PRAGMA journal_mode=DELETE")
        conn.commit()
    finally:
        conn.close()
    os.chmod(settings.db_path, stat.S_IREAD)
    try:
        db.init_db(settings.db_path)
        status, data = readiness.collect_readiness(settings)
        assert status == 503
        assert "namespace_binding_missing" in data["reasons"]
        check = data["checks"]["ingest"]["namespace_binding"]
        assert check["ok"] is False
        assert check["state"] == "unbound"
        app = create_app(settings)
        with TestClient(app) as client:
            assert client.get("/v1/search", params={"q": "合成"}).status_code == 200
    finally:
        os.chmod(settings.db_path, stat.S_IWRITE | stat.S_IREAD)


def test_operational_hot_path_uses_bound_identity_without_history_scan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)

    def _forbidden_scan(_conn: sqlite3.Connection) -> set[str]:
        raise AssertionError("bound operational summary must not rescan history tables")

    monkeypatch.setattr(namespace_guard, "_history_namespaces", _forbidden_scan)
    summary = readiness.operational_summary(settings)
    assert summary["available"] is True
    assert "namespace_binding_missing" not in summary["reasons"]
    assert "namespace_binding_conflict" not in summary["reasons"]
