"""WP2 insight-side capabilities/readiness contract tests (T-RDY-01..09).

Uses temporary SQLite DBs, TestClient and manually injected heartbeat/queue rows
only; never starts a production worker or touches production data.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import sqlite3
import time
from dataclasses import replace
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from app import analysis_contract, auth, db, ingest, readiness
from app.main import create_app
from app.settings import load_settings

API_KEY = "test-key"
HEADERS = {"X-API-Key": API_KEY}
USER_PASSWORD = "TestPassw0rd!123"


def _settings(tmp_path: Path, **overrides: Any):
    base = dict(
        data_dir=tmp_path,
        news_source_mode="demo",
        llm_api_key="",
        api_key=API_KEY,
        require_auth=False,
        admin_password="",
        stage_queue_mode="off",
    )
    base.update(overrides)
    return replace(load_settings(), **base)


def _now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def _iso(value: dt.datetime) -> str:
    return analysis_contract.format_utc(value)


def _article(article_id: str = "a" * 32, **overrides: Any) -> dict[str, Any]:
    data: dict[str, Any] = {
        "id": article_id,
        "source": "src",
        "url": f"https://example.com/{article_id}",
        "title": "测试标题",
        "list_title": "",
        "published_at": "2026-12-30 10:00:00",
        "published_at_utc": "2026-12-30 02:00:00",
        "timezone": "Asia/Shanghai",
        "content": "测试正文内容",
        "raw_content": "测试正文内容",
        "body_html": "<p>测试正文内容</p>",
        "content_length": 6,
        "updated_at": "2026-12-30 10:00:05",
    }
    data.update(overrides)
    return data


def _insert_heartbeat(
    conn: Any,
    *,
    worker_id: str = "worker-test-1",
    heartbeat_at: str,
    stopped_at: str | None = None,
    started_at: str | None = None,
    mode: str = "worker",
) -> None:
    conn.execute(
        "INSERT INTO stage_worker_heartbeats (worker_id, mode, started_at,"
        " heartbeat_at, stopped_at, pid, hostname) VALUES (?,?,?,?,?,?,?)",
        (
            worker_id,
            mode,
            started_at or heartbeat_at,
            heartbeat_at,
            stopped_at,
            1234,
            "test-host",
        ),
    )
    conn.commit()


def _worker_ready(app: Any, *, heartbeat_age_seconds: float = 0.0) -> None:
    settings = app.state.settings
    app.state.settings = replace(settings, stage_queue_mode="worker")
    conn = db.connect(settings.db_path)
    try:
        _insert_heartbeat(
            conn,
            heartbeat_at=_iso(_now() - dt.timedelta(seconds=heartbeat_age_seconds)),
        )
    finally:
        conn.close()


def _default_result(stage: str) -> dict[str, Any]:
    if stage == "normalize":
        return {}
    if stage == "classify":
        return {
            "category": "other", "category_confidence": 0.9, "category_engine": "llm",
            "industry": "", "industry_confidence": None, "industry_engine": "",
        }
    if stage == "relevance":
        return {"relevance_score": 0.5, "relevance_engine": "llm", "relevance_reason": "r"}
    if stage == "tags":
        return {"hits": [], "tag_engine": "llm"}
    if stage == "extract":
        return {"results": [], "extract_engine": "none"}
    if stage == "value":
        return {
            "score_version": "value-v2", "value_score": 0.4, "value_band": "low",
            "category_fit": 0.5, "dimensions": {}, "evidence": {}, "reason": "r",
            "engine": "llm", "model": "test-model", "prompt_version": "v1", "status": "ok",
        }
    return {"model": "test-model", "dim": 512, "text_hash": "t"}


def _complete_stages(
    conn: Any,
    *,
    namespace: str,
    article_id: str,
    content_hash: str,
    hash_version: str,
    analysis_version: str,
    finished_at: str | None = None,
) -> int:
    rows = conn.execute(
        "SELECT * FROM analysis_stage_runs WHERE namespace=? AND article_id=?"
        " AND content_hash=? AND hash_version=? AND analysis_version=?",
        (namespace, article_id, content_hash, hash_version, analysis_version),
    ).fetchall()
    stamp = finished_at or _iso(_now())
    for row in rows:
        stage = str(row["stage"])
        if stage == "embedding":
            conn.execute(
                "UPDATE analysis_stage_runs SET status='succeeded', engine='local',"
                " finished_at=?, updated_at=? WHERE stage_key=?",
                (stamp, stamp, row["stage_key"]),
            )
            continue
        result = _default_result(stage)
        conn.execute(
            "INSERT INTO analysis_stage_results (stage_key, result_json, created_at,"
            " result_hash, updated_at) VALUES (?,?,?,?,?)"
            " ON CONFLICT(stage_key) DO UPDATE SET result_json=excluded.result_json,"
            " result_hash=excluded.result_hash, updated_at=excluded.updated_at",
            (row["stage_key"], json.dumps(result, ensure_ascii=False), stamp, "hash", stamp),
        )
        conn.execute(
            "UPDATE analysis_stage_runs SET status='succeeded', engine=?, degraded=0,"
            " result_ref=?, started_at=COALESCE(started_at, ?), finished_at=?,"
            " updated_at=? WHERE stage_key=?",
            (
                "deterministic" if stage == "normalize" else "llm",
                row["stage_key"],
                stamp,
                stamp,
                stamp,
                row["stage_key"],
            ),
        )
    conn.commit()
    return len(rows)


def _ingest_article(client: TestClient, article: dict[str, Any], event_id: str) -> dict[str, Any]:
    ev = ingest.build_reconcile_event(
        namespace="news", article=article, event_id=event_id
    )
    resp = client.post(
        "/v1/ingest/articles",
        json={"schema_version": 1, "events": [ev]},
        headers=HEADERS,
    )
    assert resp.status_code == 200, resp.text
    data = resp.json()["data"]
    assert data["results"][0]["status"] == "accepted"
    return ev


def _complete_and_project(
    conn: Any,
    settings: Any,
    article_id: str,
    ev: dict[str, Any],
    *,
    project: bool = True,
) -> None:
    av = ingest.analysis_version_for(ingest.stage_versions(settings))
    _complete_stages(
        conn,
        namespace="news",
        article_id=article_id,
        content_hash=ev["content_hash"],
        hash_version=ev["hash_version"],
        analysis_version=av,
    )
    if project:
        projected = ingest.project_generation(
            conn,
            namespace="news",
            article_id=article_id,
            content_hash=ev["content_hash"],
            hash_version=ev["hash_version"],
            analysis_version=av,
        )
        assert projected["projected"] is True


def test_trdy_01_auth_capabilities_and_readiness_shape(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    app = create_app(settings)
    with TestClient(app) as client:
        assert client.get("/v1/ingest/capabilities").status_code == 401
        assert client.get("/v1/ingest/readiness").status_code == 401
        wrong = {"X-API-Key": "wrong"}
        assert client.get("/v1/ingest/capabilities", headers=wrong).status_code == 401
        assert client.get("/v1/ingest/readiness", headers=wrong).status_code == 401

        _worker_ready(app)
        caps = client.get("/v1/ingest/capabilities", headers=HEADERS)
        assert caps.status_code == 200
        body = caps.json()
        assert body["code"] == 0
        assert body["msg"] == "ok"
        assert body["data"]["service"] == "news-insight"
        assert body["data"]["ingest"] == {
            "schema_versions": [1],
            "payload_versions": [1, 2],
            "ordering": "outbox_seq",
            "max_body_bytes": 8 * 1024 * 1024,
            "max_events_per_batch": 100,
        }

        ready = client.get("/v1/ingest/readiness", headers=HEADERS)
        assert ready.status_code == 200
        rbody = ready.json()
        assert rbody["code"] == 0
        assert rbody["msg"] == "ok"
        data = rbody["data"]
        assert data["ready"] is True
        assert data["reasons"] == []
        assert data["thresholds"] == {
            "max_body_bytes": 8 * 1024 * 1024,
            "max_events_per_batch": 100,
        }
        assert set(data["checks"]) == {
            "ingest", "stage_worker", "queue", "projection", "failures", "legacy_handoff",
        }
        for text in (caps.text, ready.text):
            assert API_KEY not in text
            assert str(tmp_path) not in text
            assert "测试标题" not in text
            assert "测试正文内容" not in text

        conn = db.connect(settings.db_path)
        try:
            auth.create_user(conn, username="normal", password=USER_PASSWORD, role="user")
        finally:
            conn.close()
        login = client.post(
            "/v1/auth/login",
            json={"username": "normal", "password": USER_PASSWORD},
        )
        assert login.status_code == 200
        token = login.json()["data"]["token"]
        user_headers = {"Authorization": f"Bearer {token}"}
        assert client.get("/v1/ingest/capabilities", headers=user_headers).status_code == 403
        assert client.get("/v1/ingest/readiness", headers=user_headers).status_code == 403


def test_trdy_02_worker_not_started_returns_503(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    app = create_app(settings)
    with TestClient(app) as client:
        app.state.settings = replace(settings, stage_queue_mode="worker")
        resp = client.get("/v1/ingest/readiness", headers=HEADERS)
        assert resp.status_code == 503
        body = resp.json()
        assert body["code"] == 50301
        assert body["msg"] == "ingest 未就绪"
        data = body["data"]
        assert data["ready"] is False
        assert data["reasons"] == ["worker_heartbeat_missing"]
        worker = data["checks"]["stage_worker"]
        assert worker["ok"] is False
        assert worker["mode"] == "worker"
        assert worker["fresh_workers"] == 0
        assert worker["stale_workers"] == 0
        assert worker["latest_heartbeat_at"] is None
        assert worker["heartbeat_age_seconds"] is None
        assert worker["stale_after_seconds"] == 60
        assert data["checks"]["ingest"]["ok"] is True
        assert data["checks"]["ingest"]["db"] is True


def test_trdy_03_worker_stopped_and_stale_heartbeat(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    app = create_app(settings)
    with TestClient(app) as client:
        app.state.settings = replace(settings, stage_queue_mode="worker")
        conn = db.connect(settings.db_path)
        try:
            now = _now()
            _insert_heartbeat(
                conn,
                worker_id="w-stopped",
                heartbeat_at=_iso(now),
                stopped_at=_iso(now),
            )
            stopped = client.get("/v1/ingest/readiness", headers=HEADERS)
            assert stopped.status_code == 503
            assert stopped.json()["data"]["reasons"] == ["worker_stopped"]
            assert stopped.json()["data"]["checks"]["stage_worker"]["fresh_workers"] == 0

            conn.execute("DELETE FROM stage_worker_heartbeats")
            conn.commit()
            _insert_heartbeat(
                conn,
                worker_id="w-stale",
                heartbeat_at=_iso(now - dt.timedelta(seconds=120)),
            )
            stale = client.get("/v1/ingest/readiness", headers=HEADERS)
            assert stale.status_code == 503
            sdata = stale.json()["data"]
            assert sdata["reasons"] == ["worker_heartbeat_stale"]
            sw = sdata["checks"]["stage_worker"]
            assert sw["ok"] is False
            assert sw["fresh_workers"] == 0
            assert sw["stale_workers"] == 1
            assert sw["heartbeat_age_seconds"] >= 60
            assert sw["latest_heartbeat_at"] is not None

            # 新心跳加入后 fresh_workers>0 -> 恢复就绪（旧 stale 仍计入 stale_workers）。
            _insert_heartbeat(conn, worker_id="w-fresh", heartbeat_at=_iso(now))
            fresh = client.get("/v1/ingest/readiness", headers=HEADERS)
            assert fresh.status_code == 200
            fdata = fresh.json()["data"]
            assert fdata["ready"] is True
            assert fdata["reasons"] == []
            assert fdata["checks"]["stage_worker"]["fresh_workers"] == 1
            assert fdata["checks"]["stage_worker"]["stale_workers"] == 1
        finally:
            conn.close()


def test_trdy_04_healthy_idle_and_mode_requirement(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    app = create_app(settings)
    with TestClient(app) as client:
        _worker_ready(app)
        ok = client.get("/v1/ingest/readiness", headers=HEADERS)
        assert ok.status_code == 200
        data = ok.json()["data"]
        assert data["ready"] is True
        assert data["reasons"] == []
        for name, check in data["checks"].items():
            assert check["ok"] is True, name
        sw = data["checks"]["stage_worker"]
        assert sw["mode"] == "worker"
        assert sw["fresh_workers"] == 1
        assert sw["stale_workers"] == 0
        assert sw["latest_heartbeat_at"] is not None
        assert sw["heartbeat_age_seconds"] is not None
        assert sw["stale_after_seconds"] == 60
        queue = data["checks"]["queue"]
        assert queue["queued"] == 0
        assert queue["retryable"] == 0
        assert queue["running"] == 0
        assert queue["oldest_queued_age_seconds"] is None
        assert queue["consumed_in_window"] == 0
        assert queue["max_oldest_seconds"] == 300
        projection = data["checks"]["projection"]
        assert projection["pending"] == 0
        assert projection["oldest_pending_age_seconds"] is None
        assert projection["stall_seconds"] == 180
        failures = data["checks"]["failures"]
        assert failures["failed_stages_in_window"] == 0
        assert failures["window_seconds"] == 300
        assert failures["max_failed_stages"] == 10
        legacy = data["checks"]["legacy_handoff"]
        assert legacy["active_legacy_jobs"] == 0
        assert legacy["max_active_legacy_jobs"] == 0

        for mode in ("off", "enqueue_only"):
            app.state.settings = replace(app.state.settings, stage_queue_mode=mode)
            resp = client.get("/v1/ingest/readiness", headers=HEADERS)
            assert resp.status_code == 503
            mdata = resp.json()["data"]
            assert mdata["reasons"] == ["stage_queue_mode_not_worker"]
            assert mdata["checks"]["stage_worker"]["ok"] is False
            assert mdata["checks"]["stage_worker"]["mode"] == mode
            # 心跳本身仍是新鲜的，但 mode 不满足。
            assert mdata["checks"]["stage_worker"]["fresh_workers"] == 1


def test_trdy_05_worker_consumes_queue_and_projection_progress(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    app = create_app(settings)
    with TestClient(app) as client:
        _worker_ready(app)
        aid = "5" * 32
        ev = _ingest_article(client, _article(aid), "e-rdy-05")

        backlog = client.get("/v1/ingest/readiness", headers=HEADERS)
        assert backlog.status_code == 503
        assert "queue_no_consumption" in backlog.json()["data"]["reasons"]

        conn = db.connect(app.state.settings.db_path)
        try:
            _complete_and_project(conn, app.state.settings, aid, ev)
        finally:
            conn.close()

        done = client.get("/v1/ingest/readiness", headers=HEADERS)
        assert done.status_code == 200, done.text
        data = done.json()["data"]
        assert data["ready"] is True
        assert data["reasons"] == []
        queue = data["checks"]["queue"]
        assert queue["ok"] is True
        assert queue["queued"] == 0
        assert queue["retryable"] == 0
        assert queue["running"] == 0
        assert queue["consumed_in_window"] >= 7
        projection = data["checks"]["projection"]
        assert projection["ok"] is True
        assert projection["pending"] == 0
        assert projection["last_progress_at"] is not None
        assert projection["progress_age_seconds"] is not None
        assert projection["progress_age_seconds"] < 180


def test_trdy_06_queue_backlog_stall_and_active_running(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    app = create_app(settings)
    with TestClient(app) as client:
        _worker_ready(app)
        aid = "6" * 32
        _ingest_article(client, _article(aid), "e-rdy-06")
        conn = db.connect(app.state.settings.db_path)
        try:
            now = _now()
            old_stamp = _iso(now - dt.timedelta(seconds=600))
            conn.execute(
                "UPDATE analysis_stage_runs SET queued_at=?, created_at=?"
                " WHERE status='queued'",
                (old_stamp, old_stamp),
            )
            conn.commit()
            resp = client.get("/v1/ingest/readiness", headers=HEADERS)
            assert resp.status_code == 503
            data = resp.json()["data"]
            assert "queue_oldest_too_old" in data["reasons"]
            assert "queue_no_consumption" in data["reasons"]
            q = data["checks"]["queue"]
            assert q["ok"] is False
            assert q["queued"] == 7
            assert q["oldest_queued_age_seconds"] > 300
            assert q["max_oldest_seconds"] == 300

            fresh_stamp = _iso(_now())
            conn.execute(
                "UPDATE analysis_stage_runs SET queued_at=?, created_at=?"
                " WHERE status='queued'",
                (fresh_stamp, fresh_stamp),
            )
            conn.commit()
            stalled = client.get("/v1/ingest/readiness", headers=HEADERS)
            assert stalled.status_code == 503
            assert stalled.json()["data"]["reasons"] == ["queue_no_consumption"]
            assert (
                stalled.json()["data"]["checks"]["queue"]["oldest_queued_age_seconds"]
                <= 300
            )

            # 一个 running 且心跳新鲜的 stage 视为有活跃消费，不再报 no_consumption。
            row = conn.execute(
                "SELECT stage_key FROM analysis_stage_runs WHERE status='queued'"
                " ORDER BY stage_key LIMIT 1"
            ).fetchone()
            conn.execute(
                "UPDATE analysis_stage_runs SET status='running', heartbeat_at=?,"
                " started_at=?, lease_owner='test-worker', lease_until=?"
                " WHERE stage_key=?",
                (
                    _iso(_now()),
                    _iso(_now()),
                    _iso(_now() + dt.timedelta(seconds=60)),
                    row["stage_key"],
                ),
            )
            conn.commit()
            active = client.get("/v1/ingest/readiness", headers=HEADERS)
            assert active.status_code == 200, active.text
            assert active.json()["data"]["ready"] is True
            assert active.json()["data"]["checks"]["queue"]["running"] == 1
            assert active.json()["data"]["checks"]["queue"]["queued"] == 6

            # 仍有活跃 running，但最老 queued 年龄超阈值 -> 只报 queue_oldest_too_old。
            old_again = _iso(_now() - dt.timedelta(seconds=600))
            conn.execute(
                "UPDATE analysis_stage_runs SET queued_at=?, created_at=?"
                " WHERE status='queued'",
                (old_again, old_again),
            )
            conn.commit()
            oldest = client.get("/v1/ingest/readiness", headers=HEADERS)
            assert oldest.status_code == 503
            assert oldest.json()["data"]["reasons"] == ["queue_oldest_too_old"]
        finally:
            conn.close()


def test_trdy_07_projection_stall_and_recovery(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    app = create_app(settings)
    with TestClient(app) as client:
        _worker_ready(app)
        aid = "7" * 32
        ev = _ingest_article(client, _article(aid), "e-rdy-07")
        conn = db.connect(app.state.settings.db_path)
        try:
            _complete_and_project(conn, app.state.settings, aid, ev, project=False)
            stalled = client.get("/v1/ingest/readiness", headers=HEADERS)
            assert stalled.status_code == 503
            data = stalled.json()["data"]
            assert data["reasons"] == ["projection_stalled"]
            p = data["checks"]["projection"]
            assert p["ok"] is False
            assert p["pending"] == 1
            assert p["oldest_pending_age_seconds"] is not None
            assert p["last_progress_at"] is None
            assert p["progress_age_seconds"] is None
            assert p["stall_seconds"] == 180

            av = ingest.analysis_version_for(ingest.stage_versions(app.state.settings))
            projected = ingest.project_generation(
                conn,
                namespace="news",
                article_id=aid,
                content_hash=ev["content_hash"],
                hash_version=ev["hash_version"],
                analysis_version=av,
            )
            assert projected["projected"] is True
            recovered = client.get("/v1/ingest/readiness", headers=HEADERS)
            assert recovered.status_code == 200, recovered.text
            p2 = recovered.json()["data"]["checks"]["projection"]
            assert p2["ok"] is True
            assert p2["pending"] == 0
            assert p2["last_progress_at"] is not None
            assert p2["progress_age_seconds"] is not None
            assert p2["progress_age_seconds"] < 180

            # 新代际已完成阶段但尚未投影：最近仍有投影进展 -> 不报停滞。
            ev2 = _ingest_article(
                client,
                _article(aid, content="第二版正文", raw_content="第二版正文"),
                "e-rdy-07-b",
            )
            _complete_and_project(conn, app.state.settings, aid, ev2, project=False)
            recent = client.get("/v1/ingest/readiness", headers=HEADERS)
            assert recent.status_code == 200, recent.text
            rp = recent.json()["data"]["checks"]["projection"]
            assert rp["pending"] == 1
            assert rp["ok"] is True
            assert rp["progress_age_seconds"] < 180

            # 最后投影时间超过停滞阈值 -> projection_stalled。
            old_stamp = _iso(_now() - dt.timedelta(seconds=600))
            conn.execute(
                "UPDATE analyzed_articles SET analyzed_at=? WHERE article_id=?",
                (old_stamp, aid),
            )
            conn.commit()
            old = client.get("/v1/ingest/readiness", headers=HEADERS)
            assert old.status_code == 503
            odata = old.json()["data"]
            assert odata["reasons"] == ["projection_stalled"]
            assert odata["checks"]["projection"]["progress_age_seconds"] >= 180
        finally:
            conn.close()


def test_trdy_08_failed_stage_and_legacy_job_thresholds(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    app = create_app(settings)
    with TestClient(app) as client:
        _worker_ready(app)
        conn = db.connect(app.state.settings.db_path)
        try:
            now_iso = _iso(_now())
            for index in range(11):
                conn.execute(
                    "INSERT INTO analysis_stage_runs (stage_key, namespace, article_id,"
                    " content_hash, hash_version, stage, stage_version, analysis_version,"
                    " stage_input_hash, status, finished_at, updated_at, created_at)"
                    " VALUES (?, 'news', ?, 'sha256:x',"
                    " 'news-analysis-input-v1', 'classify', 'v1', 'av-fail', 'h',"
                    " 'failed', ?, ?, ?)",
                    (
                        f"fail-stage-{index}",
                        f"fail-article-{index}",
                        now_iso,
                        now_iso,
                        now_iso,
                    ),
                )
            conn.commit()
            failed = client.get("/v1/ingest/readiness", headers=HEADERS)
            assert failed.status_code == 503
            fdata = failed.json()["data"]
            assert fdata["reasons"] == ["failed_stages_threshold"]
            failures = fdata["checks"]["failures"]
            assert failures["ok"] is False
            assert failures["failed_stages_in_window"] == 11
            assert failures["max_failed_stages"] == 10
            assert failures["window_seconds"] == 300

            # 阈值边界：等于 11 通过（> 才失败）。
            app.state.settings = replace(
                app.state.settings, readiness_max_failed_stages=11
            )
            equal = client.get("/v1/ingest/readiness", headers=HEADERS)
            assert equal.status_code == 200, equal.text
            app.state.settings = replace(
                app.state.settings, readiness_max_failed_stages=10
            )

            # 窗口外的 failed 不计入。
            old_stamp = _iso(_now() - dt.timedelta(seconds=600))
            conn.execute(
                "UPDATE analysis_stage_runs SET finished_at=?, updated_at=?"
                " WHERE status='failed'",
                (old_stamp, old_stamp),
            )
            conn.commit()
            outside = client.get("/v1/ingest/readiness", headers=HEADERS)
            assert outside.status_code == 200, outside.text
            assert (
                outside.json()["data"]["checks"]["failures"][
                    "failed_stages_in_window"
                ] == 0
            )

            # legacy job queued/running 默认阻止切换；阈值可放宽。
            conn.execute(
                "INSERT INTO analysis_jobs (id, status, payload, created_at)"
                " VALUES ('legacy-job-1', 'queued', '{}', ?)",
                (_iso(_now()),),
            )
            conn.commit()
            legacy = client.get("/v1/ingest/readiness", headers=HEADERS)
            assert legacy.status_code == 503
            ldata = legacy.json()["data"]
            assert ldata["reasons"] == ["legacy_jobs_active"]
            handoff = ldata["checks"]["legacy_handoff"]
            assert handoff["ok"] is False
            assert handoff["active_legacy_jobs"] == 1
            assert handoff["max_active_legacy_jobs"] == 0

            conn.execute(
                "UPDATE analysis_jobs SET status='running' WHERE id='legacy-job-1'"
            )
            conn.commit()
            running = client.get("/v1/ingest/readiness", headers=HEADERS)
            assert running.status_code == 503
            assert running.json()["data"]["checks"]["legacy_handoff"][
                "active_legacy_jobs"
            ] == 1

            app.state.settings = replace(
                app.state.settings, readiness_max_active_legacy_jobs=1
            )
            allowed = client.get("/v1/ingest/readiness", headers=HEADERS)
            assert allowed.status_code == 200, allowed.text
            app.state.settings = replace(
                app.state.settings, readiness_max_active_legacy_jobs=0
            )

            conn.execute(
                "UPDATE analysis_jobs SET status='succeeded' WHERE id='legacy-job-1'"
            )
            conn.commit()
            cleared = client.get("/v1/ingest/readiness", headers=HEADERS)
            assert cleared.status_code == 200, cleared.text
            assert cleared.json()["data"]["checks"]["legacy_handoff"][
                "active_legacy_jobs"
            ] == 0
        finally:
            conn.close()


def test_trdy_09_db_unavailable_returns_503_and_empty_db_is_not_false_alarm(
    tmp_path: Path, monkeypatch: Any
) -> None:
    settings = _settings(tmp_path)
    app = create_app(settings)
    with TestClient(app) as client:
        _worker_ready(app)
        empty = client.get("/v1/ingest/readiness", headers=HEADERS)
        assert empty.status_code == 200, empty.text
        assert empty.json()["data"]["ready"] is True
        assert empty.json()["data"]["reasons"] == []

        def _fail_connect(_path: Path) -> Any:
            raise sqlite3.OperationalError("unable to open database file")

        monkeypatch.setattr(readiness, "_connect_readonly", _fail_connect)
        broken = client.get("/v1/ingest/readiness", headers=HEADERS)
        assert broken.status_code == 503
        body = broken.json()
        assert body["code"] == 50301
        data = body["data"]
        assert data["ready"] is False
        assert data["reasons"] == ["db_unavailable"]
        for name, check in data["checks"].items():
            assert check["ok"] is False, name
        assert data["checks"]["ingest"]["ok"] is False
        assert data["checks"]["ingest"]["db"] is False
        assert data["checks"]["stage_worker"]["ok"] is False
        assert data["checks"]["queue"]["ok"] is False
        assert data["checks"]["projection"]["ok"] is False
        assert data["checks"]["failures"]["ok"] is False
        assert data["checks"]["legacy_handoff"]["ok"] is False

    missing_settings = replace(settings, data_dir=tmp_path / "missing")
    status, direct = readiness.collect_readiness(missing_settings)
    assert status == 503
    assert direct["ready"] is False
    assert direct["reasons"] == ["db_unavailable"]
    assert not (tmp_path / "missing" / "insight.db").exists()


def test_capabilities_and_readiness_reflect_configured_max_body_bytes(
    tmp_path: Path, monkeypatch: Any
) -> None:
    monkeypatch.setenv("INSIGHT_MAX_BODY_BYTES", "65536")
    settings = _settings(tmp_path)
    assert settings.insight_max_body_bytes == 65536
    app = create_app(settings)
    with TestClient(app) as client:
        caps = client.get("/v1/ingest/capabilities", headers=HEADERS)
        assert caps.status_code == 200
        assert caps.json()["data"]["ingest"]["max_body_bytes"] == 65536
        resp = client.get("/v1/ingest/readiness", headers=HEADERS)
        data = resp.json()["data"]
        assert data["thresholds"]["max_body_bytes"] == 65536
        assert data["checks"]["ingest"]["max_body_bytes"] == 65536
        over = client.post(
            "/v1/ingest/articles",
            content=b"{" + b" " * 70000 + b"}",
            headers={**HEADERS, "content-type": "application/json"},
        )
        assert over.status_code == 413
        assert over.json()["code"] == 41301


def test_stage_worker_stale_threshold_respects_heartbeat(monkeypatch: Any) -> None:
    monkeypatch.setenv("STAGE_HEARTBEAT_SECONDS", "20")
    monkeypatch.setenv("STAGE_WORKER_STALE_SECONDS", "10")
    settings = load_settings()
    assert settings.stage_worker_stale_seconds >= 40


def test_s3_wal_readonly_main_db_unchanged_and_only_sidecars(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        mode = str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
        assert mode == "wal"
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        conn.close()
    for suffix in ("-wal", "-shm"):
        Path(str(settings.db_path) + suffix).unlink(missing_ok=True)
    before_hash = hashlib.sha256(settings.db_path.read_bytes()).hexdigest()
    status, data = readiness.collect_readiness(settings)
    assert status in (200, 503)
    assert data["checks"]["ingest"]["db"] is True
    assert hashlib.sha256(settings.db_path.read_bytes()).hexdigest() == before_hash
    # WAL 只读连接可能创建/访问 -shm/-wal sidecar，但不得改动主库或产生其他文件。
    allowed = {"insight.db", "insight.db-wal", "insight.db-shm"}
    files = {p.name for p in tmp_path.iterdir() if p.is_file()}
    assert files <= allowed


def test_s4_projection_readiness_scales_with_unrelated_rows(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _insert_heartbeat(conn, heartbeat_at=_iso(_now()))
        aid = "9" * 32
        ev = ingest.build_reconcile_event(
            namespace="news", article=_article(aid), event_id="e-scale"
        )
        res = ingest.ingest_batch(
            conn, settings, {"schema_version": 1, "events": [ev]}
        )
        assert res["results"][0]["status"] == "accepted"
        av = ingest.analysis_version_for(ingest.stage_versions(settings))
        _complete_stages(
            conn,
            namespace="news",
            article_id=aid,
            content_hash=ev["content_hash"],
            hash_version=ev["hash_version"],
            analysis_version=av,
        )
        now_iso = _iso(_now())
        conn.executemany(
            "INSERT INTO ingest_events (event_id, namespace, article_id, content_hash,"
            " hash_version, input_parts_json, payload_version, received_at, status)"
            " VALUES (?,?,?,?,?,?,?,?,?)",
            [
                (
                    f"scale-e-{i}",
                    "news",
                    f"scale-{i}",
                    "sha256:old",
                    "news-analysis-input-v1",
                    "{}",
                    1,
                    now_iso,
                    "superseded",
                )
                for i in range(2000)
            ],
        )
        conn.executemany(
            "INSERT INTO analysis_stage_runs (stage_key, namespace, article_id,"
            " content_hash, hash_version, stage, stage_version, analysis_version,"
            " stage_input_hash, status, error_category, finished_at, updated_at,"
            " created_at) VALUES (?, 'news', ?, 'sha256:sk',"
            " 'news-analysis-input-v1', 'classify', 'v1', 'av-skip', 'h',"
            " 'skipped', 'superseded', ?, ?, ?)",
            [
                (f"scale-skip-{i}", f"skip-{i}", now_iso, now_iso, now_iso)
                for i in range(1000)
            ],
        )
        orphan_rows = []
        for i in range(100):
            article_id = f"orphan-{i}"
            for stage in ingest.STAGES_REQUIRED:
                orphan_rows.append(
                    (
                        f"orphan-{i}-{stage}",
                        article_id,
                        f"sha256:orphan-{i}",
                        stage,
                        f"av-orphan-{i}",
                        now_iso,
                        now_iso,
                        now_iso,
                    )
                )
        conn.executemany(
            "INSERT INTO analysis_stage_runs (stage_key, namespace, article_id,"
            " content_hash, hash_version, stage, stage_version, analysis_version,"
            " stage_input_hash, status, finished_at, updated_at, created_at)"
            " VALUES (?, 'news', ?, ?, 'news-analysis-input-v1', ?, 'v1', ?, 'h',"
            " 'succeeded', ?, ?, ?)",
            orphan_rows,
        )
        conn.commit()
    finally:
        conn.close()
    started = time.perf_counter()
    status, data = readiness.collect_readiness(
        replace(settings, stage_queue_mode="worker")
    )
    elapsed = time.perf_counter() - started
    assert elapsed < 5.0, elapsed
    assert status == 503
    assert data["checks"]["projection"]["pending"] == 1
    assert data["checks"]["projection"]["ok"] is False
    assert data["reasons"] == ["projection_stalled"]


def test_s6_readiness_missing_tables_corrupt_empty_and_garbage_heartbeat(
    tmp_path: Path,
) -> None:
    for table in ("analysis_stage_runs", "ingest_events", "analysis_jobs"):
        settings = _settings(tmp_path / f"drop-{table}")
        db.init_db(settings.db_path)
        conn = db.connect(settings.db_path)
        try:
            conn.execute(f"DROP TABLE {table}")
            conn.commit()
        finally:
            conn.close()
        status, data = readiness.collect_readiness(settings)
        assert status == 503
        assert data["ready"] is False
        assert data["reasons"] == ["db_unavailable"]
        assert data["checks"]["ingest"]["ok"] is False
        assert data["checks"]["ingest"]["db"] is False
        assert all(not check["ok"] for check in data["checks"].values())

    no_hb = _settings(tmp_path / "no-hb")
    db.init_db(no_hb.db_path)
    conn = db.connect(no_hb.db_path)
    try:
        conn.execute("DROP TABLE stage_worker_heartbeats")
        conn.commit()
    finally:
        conn.close()
    status, data = readiness.collect_readiness(
        replace(no_hb, stage_queue_mode="worker")
    )
    assert status == 503
    assert data["checks"]["ingest"]["db"] is True
    assert "worker_heartbeat_missing" in data["reasons"]

    bad_hb = _settings(tmp_path / "bad-hb")
    db.init_db(bad_hb.db_path)
    conn = db.connect(bad_hb.db_path)
    try:
        _insert_heartbeat(conn, heartbeat_at="not-a-timestamp")
    finally:
        conn.close()
    status, data = readiness.collect_readiness(
        replace(bad_hb, stage_queue_mode="worker")
    )
    assert status == 503
    assert "worker_heartbeat_stale" in data["reasons"]
    assert data["checks"]["stage_worker"]["fresh_workers"] == 0

    for label, payload in (
        ("corrupt", b"this is not a sqlite database" * 8),
        ("empty", b""),
    ):
        case_dir = tmp_path / label
        case_dir.mkdir()
        (case_dir / "insight.db").write_bytes(payload)
        settings = _settings(case_dir)
        status, data = readiness.collect_readiness(settings)
        assert status == 503
        assert data["ready"] is False
        assert data["reasons"] == ["db_unavailable"]
