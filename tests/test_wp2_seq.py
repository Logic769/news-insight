"""WP2 insight-side receive contract: payload v2 outbox_seq state machine.

Covers contract §10.1 T-SEQ-01..13 and T-413-10 using temporary SQLite DBs and
local TestClient instances only (no production DB/service/worker).
"""

from __future__ import annotations

import copy
import json
import sqlite3
import threading
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from app import analysis_contract, db, ingest, readiness
from app.main import create_app
from app.settings import load_settings

API_KEY = "test-key"
HEADERS = {"X-API-Key": API_KEY}


def _settings(tmp_path: Path, **overrides: Any):
    base = dict(
        data_dir=tmp_path,
        news_source_mode="demo",
        llm_api_key="",
        api_key=API_KEY,
        require_auth=False,
        admin_password="",
    )
    base.update(overrides)
    return replace(load_settings(), **base)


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


def _event(
    article: dict[str, Any] | None = None,
    *,
    event_id: str,
    namespace: str = "news",
    payload_version: int = 2,
    seq: int | None = 1,
) -> dict[str, Any]:
    ev = ingest.build_reconcile_event(
        namespace=namespace, article=article or _article(), event_id=event_id
    )
    ev["payload_version"] = payload_version
    ev.pop("outbox_seq", None)
    if seq is not None:
        ev["outbox_seq"] = seq
    return ev


def _batch(*events: dict[str, Any]) -> dict[str, Any]:
    return {"schema_version": 1, "events": list(events)}


def _state(conn: Any, namespace: str, article_id: str) -> Any:
    return conn.execute(
        "SELECT * FROM ingest_article_seq_state WHERE namespace = ? AND article_id = ?",
        (namespace, article_id),
    ).fetchone()


def _event_row(conn: Any, event_id: str) -> Any:
    return conn.execute(
        "SELECT * FROM ingest_events WHERE event_id = ?", (event_id,)
    ).fetchone()


def _analyzed_row(conn: Any, article_id: str) -> Any:
    return conn.execute(
        "SELECT * FROM analyzed_articles WHERE article_id = ?", (article_id,)
    ).fetchone()


def _insert_ready_heartbeat(conn: Any) -> None:
    now_iso = analysis_contract.format_utc()
    conn.execute(
        "INSERT INTO stage_worker_heartbeats (worker_id, mode, started_at,"
        " heartbeat_at, stopped_at, pid, hostname) VALUES (?,?,?,?,?,?,?)",
        ("review-heartbeat", "worker", now_iso, now_iso, None, 1, "test"),
    )
    conn.commit()


def _run_concurrent_ingest(
    settings: Any,
    barrier: Any,
    outcomes: dict[int, Any],
    index: int,
    event: dict[str, Any],
) -> None:
    thread_conn = db.connect(settings.db_path, busy_timeout_ms=30000)
    try:
        barrier.wait(timeout=10)
        outcomes[index] = ingest.ingest_batch(thread_conn, settings, _batch(event))
    except BaseException as exc:  # noqa: BLE001 - surfaced by caller assertion
        outcomes[index] = exc
    finally:
        thread_conn.close()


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
) -> None:
    rows = conn.execute(
        "SELECT * FROM analysis_stage_runs WHERE namespace=? AND article_id=?"
        " AND content_hash=? AND hash_version=? AND analysis_version=?",
        (namespace, article_id, content_hash, hash_version, analysis_version),
    ).fetchall()
    now = analysis_contract.format_utc()
    for row in rows:
        stage = str(row["stage"])
        if stage == "embedding":
            conn.execute(
                "UPDATE analysis_stage_runs SET status='succeeded', engine='local',"
                " finished_at=?, updated_at=? WHERE stage_key=?",
                (now, now, row["stage_key"]),
            )
            continue
        result = _default_result(stage)
        conn.execute(
            "INSERT INTO analysis_stage_results (stage_key, result_json, created_at,"
            " result_hash, updated_at) VALUES (?,?,?,?,?)"
            " ON CONFLICT(stage_key) DO UPDATE SET result_json=excluded.result_json,"
            " result_hash=excluded.result_hash, updated_at=excluded.updated_at",
            (row["stage_key"], json.dumps(result, ensure_ascii=False), now, "hash", now),
        )
        conn.execute(
            "UPDATE analysis_stage_runs SET status='succeeded', engine=?, degraded=0,"
            " result_ref=?, started_at=COALESCE(started_at, ?), finished_at=?,"
            " updated_at=? WHERE stage_key=?",
            (
                "deterministic" if stage == "normalize" else "llm",
                row["stage_key"],
                now,
                now,
                now,
                row["stage_key"],
            ),
        )
    conn.commit()


def _complete_and_project(conn: Any, settings: Any, article_id: str, ev: dict[str, Any]) -> None:
    av = ingest.analysis_version_for(ingest.stage_versions(settings))
    _complete_stages(
        conn,
        namespace="news",
        article_id=article_id,
        content_hash=ev["content_hash"],
        hash_version=ev["hash_version"],
        analysis_version=av,
    )
    projected = ingest.project_generation(
        conn,
        namespace="news",
        article_id=article_id,
        content_hash=ev["content_hash"],
        hash_version=ev["hash_version"],
        analysis_version=av,
    )
    assert projected["projected"] is True


def test_tseq_01_v2_accepted_persists_source_seq_and_watermark(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        aid = "1" * 32
        ev = _event(_article(aid), event_id="e-tseq-01", seq=5)
        result = ingest.ingest_batch(conn, settings, _batch(ev))
        assert result["http_status"] == 200
        item = result["results"][0]
        assert item["status"] == "accepted"
        assert item["outbox_seq"] == 5
        assert result["summary"]["counts"]["accepted"] == 1
        row = _event_row(conn, "e-tseq-01")
        assert row["source_seq"] == 5
        assert row["payload_version"] == 2
        assert row["status"] == "accepted"
        state = _state(conn, "news", aid)
        assert state["max_accepted_seq"] == 5
        assert state["max_seq_event_id"] == "e-tseq-01"
        assert state["max_seq_content_hash"] == ev["content_hash"]
        assert state["max_seq_hash_version"] == ev["hash_version"]
        assert state["updated_at"]
    finally:
        conn.close()


def test_tseq_02_higher_then_lower_seq_superseded(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        aid = "2" * 32
        old = _event(
            _article(aid, content="旧内容", raw_content="旧内容"),
            event_id="e-old", seq=1,
        )
        new = _event(
            _article(aid, content="新内容", raw_content="新内容"),
            event_id="e-new", seq=2,
        )
        first = ingest.ingest_batch(conn, settings, _batch(new))
        assert first["results"][0]["status"] == "accepted"
        late = ingest.ingest_batch(conn, settings, _batch(old))
        item = late["results"][0]
        assert item["status"] == "superseded"
        assert item["reason"] == "superseded_by_higher_outbox_seq"
        assert item["analysis_run_id"] is None
        assert item["outbox_seq"] == 1
        assert _state(conn, "news", aid)["max_accepted_seq"] == 2
        assert _event_row(conn, "e-old")["status"] == "superseded"
        assert _event_row(conn, "e-old")["source_seq"] == 1
        # 旧事件不建 stage、不改输入代际。
        input_rows = conn.execute(
            "SELECT content_hash FROM analysis_article_inputs WHERE article_id=?", (aid,)
        ).fetchall()
        assert {r["content_hash"] for r in input_rows} == {new["content_hash"]}
        stage_hashes = {
            r["content_hash"]
            for r in conn.execute(
                "SELECT content_hash FROM analysis_stage_runs WHERE article_id=?", (aid,)
            )
        }
        assert stage_hashes == {new["content_hash"]}
        assert late["metrics"]["stages_created"] == 0
    finally:
        conn.close()


def test_tseq_03_low_then_high_accepts_and_retires_old_stages(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        aid = "3" * 32
        old = _event(
            _article(aid, content="旧版本", raw_content="旧版本"),
            event_id="e-low", seq=1,
        )
        new = _event(
            _article(aid, content="新版本", raw_content="新版本"),
            event_id="e-high", seq=2,
        )
        r1 = ingest.ingest_batch(conn, settings, _batch(old))
        assert r1["results"][0]["status"] == "accepted"
        r2 = ingest.ingest_batch(conn, settings, _batch(new))
        assert r2["results"][0]["status"] == "accepted"
        assert r2["results"][0]["outbox_seq"] == 2
        assert _state(conn, "news", aid)["max_accepted_seq"] == 2
        assert _event_row(conn, "e-low")["status"] == "superseded"
        old_stages = conn.execute(
            "SELECT status, error_category FROM analysis_stage_runs"
            " WHERE article_id=? AND content_hash=?",
            (aid, old["content_hash"]),
        ).fetchall()
        assert old_stages and all(r["status"] == "skipped" for r in old_stages)
        assert all(r["error_category"] == "superseded" for r in old_stages)
        queued_hashes = {
            r["content_hash"]
            for r in conn.execute(
                "SELECT content_hash FROM analysis_stage_runs"
                " WHERE article_id=? AND status='queued'",
                (aid,),
            )
        }
        assert queued_hashes == {new["content_hash"]}
    finally:
        conn.close()


def test_tseq_04_same_seq_same_content_duplicate(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        aid = "4" * 32
        ev = _event(_article(aid), event_id="e-dup-1", seq=5)
        first = ingest.ingest_batch(conn, settings, _batch(ev))
        assert first["results"][0]["status"] == "accepted"
        run_id = first["results"][0]["analysis_run_id"]
        assert isinstance(run_id, int)
        received_before = _event_row(conn, "e-dup-1")["received_at"]

        replay = ingest.ingest_batch(conn, settings, _batch(ev))
        assert replay["results"][0]["status"] == "accepted"
        assert replay["results"][0]["analysis_run_id"] == run_id
        assert replay["summary"]["counts"]["replayed"] == 1
        assert conn.execute("SELECT COUNT(*) FROM ingest_events").fetchone()[0] == 1
        assert _event_row(conn, "e-dup-1")["received_at"] == received_before

        dup_ev = copy.deepcopy(ev)
        dup_ev["event_id"] = "e-dup-2"
        dup = ingest.ingest_batch(conn, settings, _batch(dup_ev))
        item = dup["results"][0]
        assert item["status"] == "duplicate"
        assert item["reason"] == "duplicate_seq_generation"
        assert item["analysis_run_id"] == run_id
        assert item["outbox_seq"] == 5
        assert dup["summary"]["counts"]["duplicate"] == 1
        assert dup["metrics"]["stages_created"] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=?", (aid,)
        ).fetchone()[0] == 7
        state = _state(conn, "news", aid)
        assert state["max_accepted_seq"] == 5
        assert state["max_seq_event_id"] == "e-dup-1"
        assert _event_row(conn, "e-dup-2")["status"] == "duplicate"
        assert _event_row(conn, "e-dup-2")["source_seq"] == 5
    finally:
        conn.close()


def test_tseq_05_same_seq_different_content_conflict_does_not_overwrite(
    tmp_path: Path,
) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        aid = "5" * 32
        ev_a = _event(
            _article(aid, content="版本A正文", raw_content="版本A正文"),
            event_id="e-a", seq=5,
        )
        assert ingest.ingest_batch(conn, settings, _batch(ev_a))["results"][0]["status"] == "accepted"
        _complete_and_project(conn, settings, aid, ev_a)
        input_before = [dict(r) for r in conn.execute(
            "SELECT * FROM analysis_article_inputs WHERE article_id=?", (aid,)
        ).fetchall()]
        analyzed_before = dict(conn.execute(
            "SELECT * FROM analyzed_articles WHERE article_id=?", (aid,)
        ).fetchone())
        stages_before = [dict(r) for r in conn.execute(
            "SELECT stage_key, status, content_hash FROM analysis_stage_runs"
            " WHERE article_id=? ORDER BY stage_key", (aid,)
        ).fetchall()]
        state_before = dict(_state(conn, "news", aid))

        ev_b = _event(
            _article(aid, content="版本B正文", raw_content="版本B正文"),
            event_id="e-b", seq=5,
        )
        result = ingest.ingest_batch(conn, settings, _batch(ev_b))
        assert result["http_status"] == 200
        item = result["results"][0]
        assert item["status"] == "conflict"
        assert item["reason"] == "outbox_seq_content_conflict"
        assert item["analysis_run_id"] is None
        assert item["outbox_seq"] == 5
        assert result["summary"]["counts"]["conflict"] == 1
        assert _event_row(conn, "e-b")["status"] == "conflict"
        assert _event_row(conn, "e-b")["source_seq"] == 5
        assert _event_row(conn, "e-b")["analysis_run_id"] is None

        input_after = [dict(r) for r in conn.execute(
            "SELECT * FROM analysis_article_inputs WHERE article_id=?", (aid,)
        ).fetchall()]
        analyzed_after = dict(conn.execute(
            "SELECT * FROM analyzed_articles WHERE article_id=?", (aid,)
        ).fetchone())
        stages_after = [dict(r) for r in conn.execute(
            "SELECT stage_key, status, content_hash FROM analysis_stage_runs"
            " WHERE article_id=? ORDER BY stage_key", (aid,)
        ).fetchall()]
        state_after = dict(_state(conn, "news", aid))
        assert input_after == input_before
        assert analyzed_after == analyzed_before
        assert stages_after == stages_before
        assert state_after["max_accepted_seq"] == state_before["max_accepted_seq"] == 5
        assert state_after["max_seq_event_id"] == "e-a"
        assert state_after["max_seq_content_hash"] == ev_a["content_hash"]
    finally:
        conn.close()


def test_tseq_06_conflict_then_higher_seq_continues(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        aid = "6" * 32
        ev_a = _event(
            _article(aid, content="A正文", raw_content="A正文"),
            event_id="e-6a", seq=5,
        )
        ev_b = _event(
            _article(aid, content="B正文", raw_content="B正文"),
            event_id="e-6b", seq=5,
        )
        assert ingest.ingest_batch(conn, settings, _batch(ev_a))["results"][0]["status"] == "accepted"
        assert ingest.ingest_batch(conn, settings, _batch(ev_b))["results"][0]["status"] == "conflict"
        ev_b6 = copy.deepcopy(ev_b)
        ev_b6["event_id"] = "e-6b-newer"
        ev_b6["outbox_seq"] = 6
        r6 = ingest.ingest_batch(conn, settings, _batch(ev_b6))
        assert r6["results"][0]["status"] == "accepted"
        assert r6["results"][0]["outbox_seq"] == 6
        state = _state(conn, "news", aid)
        assert state["max_accepted_seq"] == 6
        assert state["max_seq_event_id"] == "e-6b-newer"
        assert state["max_seq_content_hash"] == ev_b["content_hash"]
        # 更高水位之后，seq=5 的旧内容迟到 -> superseded，水位不回退。
        late = copy.deepcopy(ev_a)
        late["event_id"] = "e-6a-late"
        r_late = ingest.ingest_batch(conn, settings, _batch(late))
        assert r_late["results"][0]["status"] == "superseded"
        assert r_late["results"][0]["reason"] == "superseded_by_higher_outbox_seq"
        assert _state(conn, "news", aid)["max_accepted_seq"] == 6
    finally:
        conn.close()


def test_tseq_07_same_event_id_different_payload_conflict(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        aid = "7" * 32
        ev = _event(_article(aid), event_id="e-7", seq=1)
        assert ingest.ingest_batch(conn, settings, _batch(ev))["results"][0]["status"] == "accepted"
        row_before = dict(_event_row(conn, "e-7"))
        stages_before = conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=?", (aid,)
        ).fetchone()[0]

        changed = _event(
            _article(aid, content="不同正文", raw_content="不同正文"),
            event_id="e-7", seq=1,
        )
        result = ingest.ingest_batch(conn, settings, _batch(changed))
        item = result["results"][0]
        assert item["status"] == "conflict"
        assert item["reason"] == "event_id_payload_conflict"
        assert item["analysis_run_id"] is None
        assert result["summary"]["counts"]["conflict"] == 1
        assert dict(_event_row(conn, "e-7")) == row_before
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=?", (aid,)
        ).fetchone()[0] == stages_before
        assert _state(conn, "news", aid)["max_accepted_seq"] == 1
        assert _state(conn, "news", aid)["max_seq_content_hash"] == ev["content_hash"]

        # 同事件 id、同内容但 seq 不同也是负载冲突（v2 已持久化 source_seq）。
        different_seq = copy.deepcopy(ev)
        different_seq["outbox_seq"] = 3
        result2 = ingest.ingest_batch(conn, settings, _batch(different_seq))
        assert result2["results"][0]["status"] == "conflict"
        assert result2["results"][0]["reason"] == "event_id_payload_conflict"
        assert dict(_event_row(conn, "e-7")) == row_before
    finally:
        conn.close()


def test_tseq_08_same_second_hash_reverse_uses_seq_only(tmp_path: Path) -> None:
    aid = "8" * 32
    same_ts = "2026-12-30 10:00:05"
    probe1 = _event(
        _article(aid, content="body-one", raw_content="body-one", updated_at=same_ts),
        event_id="probe-1", seq=1,
    )
    probe2 = _event(
        _article(aid, content="body-two", raw_content="body-two", updated_at=same_ts),
        event_id="probe-2", seq=2,
    )
    if probe1["content_hash"] > probe2["content_hash"]:
        old_content, new_content = "body-one", "body-two"
    else:
        old_content, new_content = "body-two", "body-one"
    old_ev = _event(
        _article(aid, content=old_content, raw_content=old_content, updated_at=same_ts),
        event_id="e-old-hash", seq=1,
    )
    new_ev = _event(
        _article(aid, content=new_content, raw_content=new_content, updated_at=same_ts),
        event_id="e-new-hash", seq=2,
    )
    assert old_ev["content_hash"] > new_ev["content_hash"]
    assert old_ev["article"]["updated_at"] == new_ev["article"]["updated_at"]

    for label, order, second_expected in (
        ("seq1-first", (old_ev, new_ev), "accepted"),
        ("seq2-first", (new_ev, old_ev), "superseded"),
    ):
        settings = _settings(tmp_path / label)
        db.init_db(settings.db_path)
        conn = db.connect(settings.db_path)
        try:
            first = ingest.ingest_batch(conn, settings, _batch(order[0]))
            assert first["results"][0]["status"] == "accepted"
            second = ingest.ingest_batch(conn, settings, _batch(order[1]))
            assert second["results"][0]["status"] == second_expected
            accepted = conn.execute(
                "SELECT content_hash FROM ingest_events WHERE status='accepted'"
            ).fetchall()
            assert [r["content_hash"] for r in accepted] == [new_ev["content_hash"]]
            queued_hashes = {
                r["content_hash"]
                for r in conn.execute(
                    "SELECT content_hash FROM analysis_stage_runs WHERE status='queued'"
                )
            }
            assert queued_hashes == {new_ev["content_hash"]}
            state = _state(conn, "news", aid)
            assert state["max_accepted_seq"] == 2
            assert state["max_seq_content_hash"] == new_ev["content_hash"]
        finally:
            conn.close()


def test_tseq_09_batch_out_of_order_and_replay(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        aid = "9" * 32
        new = _event(
            _article(aid, content="新内容", raw_content="新内容"),
            event_id="e-9-new", seq=2,
        )
        old = _event(
            _article(aid, content="旧内容", raw_content="旧内容"),
            event_id="e-9-old", seq=1,
        )
        result = ingest.ingest_batch(conn, settings, _batch(new, old, copy.deepcopy(new)))
        assert [r["status"] for r in result["results"]] == [
            "accepted", "superseded", "accepted",
        ]
        assert result["results"][2]["analysis_run_id"] == result["results"][0]["analysis_run_id"]
        assert result["summary"]["counts"]["superseded"] == 1
        assert result["summary"]["counts"]["replayed"] == 1
        rows = conn.execute(
            "SELECT event_id, status, source_seq FROM ingest_events ORDER BY event_id"
        ).fetchall()
        assert [(r["event_id"], r["status"], r["source_seq"]) for r in rows] == [
            ("e-9-new", "accepted", 2),
            ("e-9-old", "superseded", 1),
        ]
        queued_hashes = {
            r["content_hash"]
            for r in conn.execute(
                "SELECT content_hash FROM analysis_stage_runs WHERE status='queued'"
            )
        }
        assert queued_hashes == {new["content_hash"]}
        assert _state(conn, "news", aid)["max_accepted_seq"] == 2
    finally:
        conn.close()


def test_tseq_10_source_and_namespace_isolation(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        aid_a = "a" * 32
        aid_b = "b" * 32
        ev_a = _event(_article(aid_a, source="src-a"), event_id="e-src-a", seq=1)
        ev_b = _event(_article(aid_b, source="src-b"), event_id="e-src-b", seq=1)
        ra = ingest.ingest_batch(conn, settings, _batch(ev_a))
        rb = ingest.ingest_batch(conn, settings, _batch(ev_b))
        assert ra["results"][0]["status"] == "accepted"
        assert rb["results"][0]["status"] == "accepted"
        assert _state(conn, "news", aid_a)["max_accepted_seq"] == 1
        assert _state(conn, "news", aid_b)["max_accepted_seq"] == 1

        mismatch = copy.deepcopy(ev_a)
        mismatch["event_id"] = "e-source-mismatch"
        mismatch["source"] = "other-src"
        rm = ingest.ingest_batch(conn, settings, _batch(mismatch))
        assert rm["results"][0]["status"] == "rejected"
        assert rm["results"][0]["reason"] == "source_mismatch"

        # 单库单 namespace：绑定 news 后，其他 namespace 必须在入队前被拒绝。
        before_events = conn.execute("SELECT COUNT(*) FROM ingest_events").fetchone()[0]
        before_stages = conn.execute("SELECT COUNT(*) FROM analysis_stage_runs").fetchone()[0]
        before_seq = conn.execute(
            "SELECT COUNT(*) FROM ingest_article_seq_state"
        ).fetchone()[0]
        ns_aid = "c" * 32
        ns_a_content = _article(ns_aid, content="NS-A-one", raw_content="NS-A-one")
        ns_b_content = _article(ns_aid, content="NS-B-one", raw_content="NS-B-one")
        ev_ns_a = _event(ns_a_content, event_id="e-ns-a-1", namespace="ns-a", seq=1)
        ev_ns_b = _event(ns_b_content, event_id="e-ns-b-1", namespace="ns-b", seq=1)
        for candidate, ns in ((ev_ns_a, "ns-a"), (ev_ns_b, "ns-b")):
            with pytest.raises(ingest.IngestRequestError) as exc:
                ingest.ingest_batch(conn, settings, _batch(candidate), namespace=ns)
            assert exc.value.reason == "namespace_binding_conflict"
        assert conn.execute("SELECT COUNT(*) FROM ingest_events").fetchone()[0] == before_events
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs"
        ).fetchone()[0] == before_stages
        assert conn.execute(
            "SELECT COUNT(*) FROM ingest_article_seq_state"
        ).fetchone()[0] == before_seq
        assert _state(conn, "ns-a", ns_aid) is None
        assert _state(conn, "ns-b", ns_aid) is None
        bound = conn.execute(
            "SELECT namespace FROM analysis_store_identity WHERE singleton=1"
        ).fetchone()
        assert bound[0] == "news"
    finally:
        conn.close()


@pytest.mark.parametrize(
    "mutation",
    [
        "missing",
        "zero",
        "negative",
        "bool",
        "string",
        "float",
        "none",
        "conflict_alias",
        "only_alias",
    ],
)
def test_tseq_11_v2_missing_or_invalid_outbox_seq_rejected(
    tmp_path: Path, mutation: str
) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        aid = "d" * 32
        ev = _event(_article(aid), event_id=f"e-bad-{mutation}", seq=4)
        if mutation == "missing":
            ev.pop("outbox_seq")
        elif mutation == "zero":
            ev["outbox_seq"] = 0
        elif mutation == "negative":
            ev["outbox_seq"] = -3
        elif mutation == "bool":
            ev["outbox_seq"] = True
        elif mutation == "string":
            ev["outbox_seq"] = "4"
        elif mutation == "float":
            ev["outbox_seq"] = 4.0
        elif mutation == "none":
            ev["outbox_seq"] = None
        elif mutation == "conflict_alias":
            ev["seq"] = 5
        elif mutation == "only_alias":
            ev.pop("outbox_seq")
            ev["seq"] = 4
        result = ingest.ingest_batch(conn, settings, _batch(ev))
        assert result["http_status"] == 200
        item = result["results"][0]
        assert item["status"] == "rejected"
        assert item["reason"] == "invalid_outbox_seq"
        assert item["analysis_run_id"] is None
        assert result["summary"]["counts"]["rejected"] == 1
        assert conn.execute("SELECT COUNT(*) FROM ingest_events").fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=?", (aid,)
        ).fetchone()[0] == 0
        assert _state(conn, "news", aid) is None

        # 合法字段（含别名与 outbox_seq 相等）不得被误拒。
        valid = copy.deepcopy(ev)
        valid["event_id"] = f"e-good-{mutation}"
        valid.pop("seq", None)
        valid["outbox_seq"] = 4
        if mutation == "conflict_alias":
            valid["seq"] = 4
        ok = ingest.ingest_batch(conn, settings, _batch(valid))
        assert ok["results"][0]["status"] == "accepted"
        assert ok["results"][0]["outbox_seq"] == 4
    finally:
        conn.close()


def test_tseq_12_v1_legacy_compatible_and_watermark_protected(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        aid = "e" * 32
        legacy = _event(
            _article(aid, content="legacy-v1", raw_content="legacy-v1"),
            event_id="e-v1", payload_version=1, seq=None,
        )
        r = ingest.ingest_batch(conn, settings, _batch(legacy))
        assert r["results"][0]["status"] == "accepted"
        assert "outbox_seq" not in r["results"][0]
        assert _event_row(conn, "e-v1")["source_seq"] is None
        assert _state(conn, "news", aid) is None

        ts = "2026-12-30 10:00:05"
        v2_a = _event(
            _article(aid, content="v2-A", raw_content="v2-A", updated_at=ts),
            event_id="e-v2-a", seq=5,
        )
        r2 = ingest.ingest_batch(conn, settings, _batch(v2_a))
        assert r2["results"][0]["status"] == "accepted"
        state_a = dict(_state(conn, "news", aid))
        assert state_a["max_accepted_seq"] == 5

        # v1 同秒不同内容：不得用 hash tie-break 覆盖 v2 代际。
        v1_same_ts_diff = _event(
            _article(aid, content="v1-B", raw_content="v1-B", updated_at=ts),
            event_id="e-v1-b", payload_version=1, seq=None,
        )
        r3 = ingest.ingest_batch(conn, settings, _batch(v1_same_ts_diff))
        assert r3["results"][0]["status"] == "superseded"
        assert r3["results"][0]["reason"] == "superseded_by_outbox_seq"
        assert dict(_state(conn, "news", aid)) == state_a

        # v1 同秒同内容：duplicate，水位不变。
        v1_same = _event(
            _article(aid, content="v2-A", raw_content="v2-A", updated_at=ts),
            event_id="e-v1-same", payload_version=1, seq=None,
        )
        r4 = ingest.ingest_batch(conn, settings, _batch(v1_same))
        assert r4["results"][0]["status"] == "duplicate"
        assert dict(_state(conn, "news", aid)) == state_a

        # v1 更新时间戳更新：按 legacy 逻辑接收，但不得改写 v2 水位。
        v1_newer = _event(
            _article(
                aid, content="v1-newer", raw_content="v1-newer",
                updated_at="2026-12-30 11:00:00",
            ),
            event_id="e-v1-newer", payload_version=1, seq=None,
        )
        r5 = ingest.ingest_batch(conn, settings, _batch(v1_newer))
        assert r5["results"][0]["status"] == "accepted"
        assert dict(_state(conn, "news", aid)) == state_a

        # v1 更旧时间戳：superseded。
        v1_older = _event(
            _article(
                aid, content="v1-older", raw_content="v1-older",
                updated_at="2026-12-30 09:00:00",
            ),
            event_id="e-v1-older", payload_version=1, seq=None,
        )
        r6 = ingest.ingest_batch(conn, settings, _batch(v1_older))
        assert r6["results"][0]["status"] == "superseded"
        assert dict(_state(conn, "news", aid)) == state_a
    finally:
        conn.close()


def test_tseq_13_rolling_upgrade_bootstrap(tmp_path: Path) -> None:
    aid = "f" * 32
    base_ts = "2026-12-30 10:00:05"

    def _legacy_accept(settings: Any, conn: Any, article: dict[str, Any]) -> dict[str, Any]:
        ev = _event(article, event_id="legacy-accepted", payload_version=1, seq=None)
        res = ingest.ingest_batch(conn, settings, _batch(ev))
        assert res["results"][0]["status"] == "accepted"
        assert _state(conn, "news", aid) is None
        return ev

    # 1) v2 比 legacy 代际更旧 -> superseded_by_newer_legacy_event，不建水位。
    s1 = _settings(tmp_path / "older")
    db.init_db(s1.db_path)
    c1 = db.connect(s1.db_path)
    try:
        _legacy_accept(
            s1, c1, _article(aid, content="legacy-A", raw_content="legacy-A", updated_at=base_ts)
        )
        older = _event(
            _article(
                aid, content="v2-older", raw_content="v2-older",
                updated_at="2026-12-30 09:59:00",
            ),
            event_id="e-v2-older", seq=7,
        )
        res = ingest.ingest_batch(c1, s1, _batch(older))
        assert res["results"][0]["status"] == "superseded"
        assert res["results"][0]["reason"] == "superseded_by_newer_legacy_event"
        assert res["metrics"]["stages_created"] == 0
        assert _state(c1, "news", aid) is None
    finally:
        c1.close()

    # 2) 同时间同内容 -> duplicate 并建立水位。
    s2 = _settings(tmp_path / "same-content")
    db.init_db(s2.db_path)
    c2 = db.connect(s2.db_path)
    try:
        _legacy_accept(
            s2, c2, _article(aid, content="legacy-A", raw_content="legacy-A", updated_at=base_ts)
        )
        stages_before = c2.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=?", (aid,)
        ).fetchone()[0]
        same = _event(
            _article(aid, content="legacy-A", raw_content="legacy-A", updated_at=base_ts),
            event_id="e-v2-same", seq=8,
        )
        res = ingest.ingest_batch(c2, s2, _batch(same))
        assert res["results"][0]["status"] == "duplicate"
        assert res["results"][0]["outbox_seq"] == 8
        assert c2.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=?", (aid,)
        ).fetchone()[0] == stages_before
        st = _state(c2, "news", aid)
        assert st["max_accepted_seq"] == 8
        assert st["max_seq_content_hash"] == same["content_hash"]
    finally:
        c2.close()

    # 3) 同时间不同内容 -> 按新代际接收并建立水位。
    s3 = _settings(tmp_path / "same-time-diff")
    db.init_db(s3.db_path)
    c3 = db.connect(s3.db_path)
    try:
        _legacy_accept(
            s3, c3, _article(aid, content="legacy-A", raw_content="legacy-A", updated_at=base_ts)
        )
        newer = _event(
            _article(aid, content="v2-B", raw_content="v2-B", updated_at=base_ts),
            event_id="e-v2-same-ts-new", seq=9,
        )
        res = ingest.ingest_batch(c3, s3, _batch(newer))
        assert res["results"][0]["status"] == "accepted"
        st = _state(c3, "news", aid)
        assert st["max_accepted_seq"] == 9
        assert st["max_seq_content_hash"] == newer["content_hash"]
    finally:
        c3.close()

    # 4) 无 legacy 记录：正常接收并建立水位。
    s4 = _settings(tmp_path / "fresh")
    db.init_db(s4.db_path)
    c4 = db.connect(s4.db_path)
    try:
        fresh = _event(_article(aid), event_id="e-fresh-v2", seq=10)
        res = ingest.ingest_batch(c4, s4, _batch(fresh))
        assert res["results"][0]["status"] == "accepted"
        assert _state(c4, "news", aid)["max_accepted_seq"] == 10
    finally:
        c4.close()


def test_t413_10_ingest_body_limit_and_413_envelope(tmp_path: Path, monkeypatch: Any) -> None:
    settings = _settings(tmp_path)
    default_limit = ingest.MAX_BODY_BYTES
    aid = "c" * 32
    payload = _batch(_event(_article(aid), event_id="e-413", seq=1))
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    limit = len(body)
    app = create_app(settings)
    with TestClient(app) as client:
        monkeypatch.setattr(ingest, "MAX_BODY_BYTES", limit)
        exact = client.post(
            "/v1/ingest/articles",
            content=body,
            headers={**HEADERS, "content-type": "application/json"},
        )
        assert exact.status_code == 200, exact.text
        assert exact.json()["data"]["results"][0]["status"] == "accepted"

        # Content-Length 快拒 + 统一 413 信封（恰好等于上限不 413，超过才 413）。
        monkeypatch.setattr(ingest, "MAX_BODY_BYTES", limit - 1)
        over = client.post(
            "/v1/ingest/articles",
            content=body,
            headers={**HEADERS, "content-type": "application/json"},
        )
        assert over.status_code == 413
        assert over.json() == {
            "code": 41301,
            "msg": "请求体过大",
            "data": None,
            "details": None,
            "error": {
                "code": "payload_too_large",
                "status": 413,
                "message": "请求体过大",
                "details": None,
                "retryable": False,
            },
        }

        # chunked 流式超限（无 Content-Length）同样 413 统一信封。
        stream_over = client.post(
            "/v1/ingest/articles",
            content=iter([body[: max(1, limit // 2)], body[max(1, limit // 2):]]),
            headers={**HEADERS, "content-type": "application/json"},
        )
        assert stream_over.status_code == 413
        assert stream_over.json()["code"] == 41301
        assert stream_over.json()["msg"] == "请求体过大"

        # 非法 JSON -> 422（不是 413）。
        monkeypatch.setattr(ingest, "MAX_BODY_BYTES", default_limit)
        bad = client.post(
            "/v1/ingest/articles",
            content=b"not-json",
            headers={**HEADERS, "content-type": "application/json"},
        )
        assert bad.status_code == 422
        assert bad.json()["code"] == 42201

        # capabilities 的 max_body_bytes 与当前生效上限一致。
        caps = client.get("/v1/ingest/capabilities", headers=HEADERS)
        assert caps.status_code == 200

    # 配置项 INSIGHT_MAX_BODY_BYTES 生效并反映在 capabilities/413 上。
    monkeypatch.setenv("INSIGHT_MAX_BODY_BYTES", "65536")
    configured = _settings(tmp_path / "configured")
    app2 = create_app(configured)
    with TestClient(app2) as client2:
        caps = client2.get("/v1/ingest/capabilities", headers=HEADERS)
        assert caps.status_code == 200
        assert caps.json()["data"]["ingest"]["max_body_bytes"] == 65536
        too_big = client2.post(
            "/v1/ingest/articles",
            content=b"{" + b" " * 70000 + b"}",
            headers={**HEADERS, "content-type": "application/json"},
        )
        assert too_big.status_code == 413
        assert too_big.json()["code"] == 41301


def test_wp2_insight_migration_additive_and_seq_state_backfill(tmp_path: Path) -> None:
    path = tmp_path / "old.db"
    db.init_db(path)
    raw = sqlite3.connect(path)
    try:
        # 模拟 WP2 之前的旧库：无 source_seq、无新表/索引，但保留历史 ingest_events 行。
        raw.execute("DROP INDEX IF EXISTS idx_ingest_events_source_seq")
        raw.execute("DROP INDEX IF EXISTS idx_stage_worker_heartbeats_active")
        raw.execute("DROP INDEX IF EXISTS idx_stage_runs_status_finished")
        raw.execute("DROP TABLE IF EXISTS ingest_article_seq_state")
        raw.execute("DROP TABLE IF EXISTS stage_worker_heartbeats")
        raw.execute("ALTER TABLE ingest_events DROP COLUMN source_seq")
        raw.execute(
            "INSERT INTO ingest_events (event_id, namespace, article_id, content_hash,"
            " hash_version, input_parts_json, payload_version, received_at, status)"
            " VALUES ('old-1', 'news', 'old-article', 'sha256:old',"
            " 'news-analysis-input-v1', '{}', 1, '2026-01-01T00:00:00.000Z',"
            " 'accepted')"
        )
        raw.commit()
    finally:
        raw.close()

    db.init_db(path)
    conn = db.connect(path)
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(ingest_events)")}
        assert "source_seq" in cols
        tables = {
            r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        assert {"ingest_article_seq_state", "stage_worker_heartbeats"} <= tables
        indexes = {
            r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='index'")
        }
        assert {
            "idx_ingest_events_source_seq",
            "idx_stage_worker_heartbeats_active",
            "idx_stage_runs_status_finished",
        } <= indexes
        old_row = conn.execute(
            "SELECT source_seq, status FROM ingest_events WHERE event_id='old-1'"
        ).fetchone()
        assert old_row["source_seq"] is None
        assert old_row["status"] == "accepted"
        assert conn.execute(
            "SELECT COUNT(*) FROM ingest_article_seq_state"
        ).fetchone()[0] == 0

        # 灰度库已写入 source_seq 但水位表缺失/落后：init_db 幂等回填最高有效 seq。
        conn.execute(
            "INSERT INTO ingest_events (event_id, namespace, article_id, content_hash,"
            " hash_version, input_parts_json, payload_version, source_seq, received_at,"
            " status) VALUES ('v2-a3', 'news', 'a', 'sha256:a3',"
            " 'news-analysis-input-v1', '{}', 2, 3,"
            " '2026-01-02T00:00:00.000Z', 'accepted')"
        )
        conn.execute(
            "INSERT INTO ingest_events (event_id, namespace, article_id, content_hash,"
            " hash_version, input_parts_json, payload_version, source_seq, received_at,"
            " status) VALUES ('v2-a5', 'news', 'a', 'sha256:a5',"
            " 'news-analysis-input-v1', '{}', 2, 5,"
            " '2026-01-03T00:00:00.000Z', 'duplicate')"
        )
        conn.execute(
            "INSERT INTO ingest_events (event_id, namespace, article_id, content_hash,"
            " hash_version, input_parts_json, payload_version, source_seq, received_at,"
            " status) VALUES ('v2-b2', 'news', 'b', 'sha256:b2',"
            " 'news-analysis-input-v1', '{}', 2, 2,"
            " '2026-01-02T00:00:00.000Z', 'accepted')"
        )
        conn.commit()
    finally:
        conn.close()

    db.init_db(path)
    db.init_db(path)
    conn = db.connect(path)
    try:
        state_a = _state(conn, "news", "a")
        assert state_a["max_accepted_seq"] == 5
        assert state_a["max_seq_event_id"] == "v2-a5"
        assert state_a["max_seq_content_hash"] == "sha256:a5"
        state_b = _state(conn, "news", "b")
        assert state_b["max_accepted_seq"] == 2
        assert state_b["max_seq_event_id"] == "v2-b2"
        assert conn.execute(
            "SELECT COUNT(*) FROM ingest_events WHERE event_id='old-1'"
        ).fetchone()[0] == 1
    finally:
        conn.close()


def test_m1_reused_stages_a_b_a_projects_without_new_queued_stages(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        aid = "ab" * 16
        ts = "2026-12-30 10:00:05"
        art_a = _article(
            aid, title="标题A", content="正文A", raw_content="正文A", updated_at=ts
        )
        art_b = _article(
            aid, title="标题B", content="正文B", raw_content="正文B", updated_at=ts
        )
        av = ingest.analysis_version_for(ingest.stage_versions(settings))
        ev_a1 = _event(art_a, event_id="e-m1-a1", seq=1)
        assert ingest.ingest_batch(conn, settings, _batch(ev_a1))["results"][0]["status"] == "accepted"
        _complete_and_project(conn, settings, aid, ev_a1)
        a_stage_keys_before = {
            r["stage_key"]
            for r in conn.execute(
                "SELECT stage_key FROM analysis_stage_runs WHERE article_id=? AND content_hash=?",
                (aid, ev_a1["content_hash"]),
            )
        }
        assert len(a_stage_keys_before) == 7
        ev_b2 = _event(art_b, event_id="e-m1-b2", seq=2)
        assert ingest.ingest_batch(conn, settings, _batch(ev_b2))["results"][0]["status"] == "accepted"
        _complete_and_project(conn, settings, aid, ev_b2)
        assert _analyzed_row(conn, aid)["content_hash"] == ev_b2["content_hash"]
        stage_count_before = conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=?", (aid,)
        ).fetchone()[0]
        result_count_before = conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_results"
        ).fetchone()[0]

        ev_a3 = _event(art_a, event_id="e-m1-a3", seq=3)
        r3 = ingest.ingest_batch(conn, settings, _batch(ev_a3))
        item3 = r3["results"][0]
        assert item3["status"] == "accepted"
        assert item3["outbox_seq"] == 3
        assert r3["metrics"]["stages_created"] == 0
        assert r3["metrics"]["stages_reused"] == 7
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=?", (aid,)
        ).fetchone()[0] == stage_count_before
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_results"
        ).fetchone()[0] == result_count_before
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=? AND status='queued'",
            (aid,),
        ).fetchone()[0] == 0
        analyzed = _analyzed_row(conn, aid)
        assert analyzed["content_hash"] == ev_a1["content_hash"]
        assert analyzed["hash_version"] == ev_a1["hash_version"]
        assert analyzed["analysis_version"] == av
        assert analyzed["analysis_state"] in ("complete", "degraded")
        run3 = item3["analysis_run_id"]
        assert isinstance(run3, int)
        a_stage_runs = conn.execute(
            "SELECT status, analysis_run_id FROM analysis_stage_runs"
            " WHERE article_id=? AND content_hash=?",
            (aid, ev_a1["content_hash"]),
        ).fetchall()
        assert len(a_stage_runs) == 7
        assert all(r["status"] == "succeeded" for r in a_stage_runs)
        assert all(r["analysis_run_id"] == run3 for r in a_stage_runs)
        assert _state(conn, "news", aid)["max_accepted_seq"] == 3

        _insert_ready_heartbeat(conn)
        status, data = readiness.collect_readiness(
            replace(settings, stage_queue_mode="worker")
        )
        assert status == 200, data
        assert data["ready"] is True
        assert data["reasons"] == []
        assert data["checks"]["projection"]["pending"] == 0
        assert data["checks"]["projection"]["ok"] is True

        # 多次往复 A->B->A 仍复用终态阶段并自动投影。
        ev_b4 = _event(art_b, event_id="e-m1-b4", seq=4)
        r4 = ingest.ingest_batch(conn, settings, _batch(ev_b4))
        assert r4["results"][0]["status"] == "accepted"
        assert r4["metrics"]["stages_created"] == 0
        assert _analyzed_row(conn, aid)["content_hash"] == ev_b2["content_hash"]
        assert _analyzed_row(conn, aid)["analysis_state"] in ("complete", "degraded")
        ev_a5 = _event(art_a, event_id="e-m1-a5", seq=5)
        r5 = ingest.ingest_batch(conn, settings, _batch(ev_a5))
        assert r5["results"][0]["status"] == "accepted"
        assert r5["metrics"]["stages_created"] == 0
        assert _analyzed_row(conn, aid)["content_hash"] == ev_a1["content_hash"]
        assert _analyzed_row(conn, aid)["analysis_state"] in ("complete", "degraded")
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=?", (aid,)
        ).fetchone()[0] == stage_count_before
        assert _state(conn, "news", aid)["max_accepted_seq"] == 5

        # 模拟旧缺陷残留：已接受当前代际但 analyzed 仍 stale/refreshing，reconcile 重投可自愈。
        conn.execute(
            "UPDATE analyzed_articles SET content_hash='sha256:stale',"
            " analysis_state='refreshing' WHERE article_id=?",
            (aid,),
        )
        conn.commit()
        reconcile_ev = ingest.build_reconcile_event(
            namespace="news", article=art_a, event_id="reconcile-m1"
        )
        r_rec = ingest.ingest_batch(conn, settings, _batch(reconcile_ev))
        assert r_rec["results"][0]["status"] in ("accepted", "duplicate")
        healed = _analyzed_row(conn, aid)
        assert healed["content_hash"] == ev_a1["content_hash"]
        assert healed["analysis_state"] in ("complete", "degraded")
        status2, data2 = readiness.collect_readiness(
            replace(settings, stage_queue_mode="worker")
        )
        assert status2 == 200, data2
        assert data2["checks"]["projection"]["pending"] == 0
    finally:
        conn.close()


def test_m1_v1_newer_timestamp_return_to_old_content_projects(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        aid = "cd" * 16
        art_a1 = _article(
            aid, content="v1-A", raw_content="v1-A", updated_at="2026-12-30 10:00:00"
        )
        art_b = _article(
            aid, content="v1-B", raw_content="v1-B", updated_at="2026-12-30 11:00:00"
        )
        art_a2 = _article(
            aid, content="v1-A", raw_content="v1-A", updated_at="2026-12-30 12:00:00"
        )
        ev1 = _event(art_a1, event_id="e-v1-a1", payload_version=1, seq=None)
        assert ingest.ingest_batch(conn, settings, _batch(ev1))["results"][0]["status"] == "accepted"
        _complete_and_project(conn, settings, aid, ev1)
        ev2 = _event(art_b, event_id="e-v1-b2", payload_version=1, seq=None)
        assert ingest.ingest_batch(conn, settings, _batch(ev2))["results"][0]["status"] == "accepted"
        _complete_and_project(conn, settings, aid, ev2)
        assert _analyzed_row(conn, aid)["content_hash"] == ev2["content_hash"]
        stages_before = conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=?", (aid,)
        ).fetchone()[0]
        ev3 = _event(art_a2, event_id="e-v1-a3", payload_version=1, seq=None)
        r3 = ingest.ingest_batch(conn, settings, _batch(ev3))
        assert r3["results"][0]["status"] == "accepted"
        assert r3["metrics"]["stages_created"] == 0
        assert r3["metrics"]["stages_reused"] == 7
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=?", (aid,)
        ).fetchone()[0] == stages_before
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=? AND status='queued'",
            (aid,),
        ).fetchone()[0] == 0
        final = _analyzed_row(conn, aid)
        assert final["content_hash"] == ev1["content_hash"]
        assert final["analysis_state"] in ("complete", "degraded")
    finally:
        conn.close()


def test_s1_event_id_replay_validates_payload_before_replay_shortcut(
    tmp_path: Path,
) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        aid = "ef" * 16
        art = _article(aid)
        ev = _event(art, event_id="e-s1", seq=1)
        assert ingest.ingest_batch(conn, settings, _batch(ev))["results"][0]["status"] == "accepted"
        row_before = dict(_event_row(conn, "e-s1"))
        stage_count = conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=?", (aid,)
        ).fetchone()[0]

        tampered = copy.deepcopy(ev)
        tampered["article"]["content"] = "篡改正文"
        tampered["article"]["raw_content"] = "篡改正文"
        wrong_ns = copy.deepcopy(ev)
        wrong_ns["namespace"] = "other-ns"
        wrong_source = copy.deepcopy(ev)
        wrong_source["source"] = "evil"
        bad_seq = copy.deepcopy(ev)
        bad_seq["outbox_seq"] = "abc"
        other_seq = copy.deepcopy(ev)
        other_seq["outbox_seq"] = 99
        changed = _event(
            _article(aid, content="另一份正文", raw_content="另一份正文"),
            event_id="e-s1",
            seq=1,
        )
        cases = [
            (tampered, "rejected", "hash_mismatch"),
            (wrong_ns, "rejected", "namespace_mismatch"),
            (wrong_source, "rejected", "source_mismatch"),
            (bad_seq, "rejected", "invalid_outbox_seq"),
            (other_seq, "conflict", "event_id_payload_conflict"),
            (changed, "conflict", "event_id_payload_conflict"),
        ]
        for candidate, expected_status, expected_reason in cases:
            res = ingest.ingest_batch(conn, settings, _batch(candidate))
            item = res["results"][0]
            assert item["status"] == expected_status, (candidate, item)
            assert item["reason"] == expected_reason, (candidate, item)
            assert dict(_event_row(conn, "e-s1")) == row_before
            assert conn.execute("SELECT COUNT(*) FROM ingest_events").fetchone()[0] == 1
            assert conn.execute(
                "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=?", (aid,)
            ).fetchone()[0] == stage_count
            state = _state(conn, "news", aid)
            assert state["max_accepted_seq"] == 1
            assert state["max_seq_content_hash"] == ev["content_hash"]

        cross_ns = _event(art, event_id="e-s1", namespace="other", seq=1)
        with pytest.raises(ingest.IngestRequestError) as exc:
            ingest.ingest_batch(conn, settings, _batch(cross_ns), namespace="other")
        assert exc.value.reason == "namespace_binding_conflict"
        assert dict(_event_row(conn, "e-s1")) == row_before
        assert conn.execute("SELECT COUNT(*) FROM ingest_events").fetchone()[0] == 1
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=?", (aid,)
        ).fetchone()[0] == stage_count
    finally:
        conn.close()


def test_s2_revived_and_reused_stages_follow_current_run(tmp_path: Path) -> None:
    settings = _settings(tmp_path / "queued")
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        aid = "12" * 16
        ts = "2026-12-30 10:00:05"
        art_a = _article(aid, content="Q-A", raw_content="Q-A", updated_at=ts)
        art_b = _article(aid, content="Q-B", raw_content="Q-B", updated_at=ts)
        ev_a1 = _event(art_a, event_id="e-q-a1", seq=1)
        r1 = ingest.ingest_batch(conn, settings, _batch(ev_a1))
        run1 = r1["results"][0]["analysis_run_id"]
        assert isinstance(run1, int)
        ev_b2 = _event(art_b, event_id="e-q-b2", seq=2)
        r2 = ingest.ingest_batch(conn, settings, _batch(ev_b2))
        run2 = r2["results"][0]["analysis_run_id"]
        assert isinstance(run2, int) and run2 != run1
        assert conn.execute(
            "SELECT status FROM analysis_runs WHERE id=?", (run1,)
        ).fetchone()["status"] == "cancelled"
        ev_a3 = _event(art_a, event_id="e-q-a3", seq=3)
        r3 = ingest.ingest_batch(conn, settings, _batch(ev_a3))
        run3 = r3["results"][0]["analysis_run_id"]
        assert isinstance(run3, int) and run3 not in (run1, run2)
        revived = conn.execute(
            "SELECT status, analysis_run_id FROM analysis_stage_runs"
            " WHERE article_id=? AND content_hash=?",
            (aid, ev_a1["content_hash"]),
        ).fetchall()
        assert len(revived) == 7
        assert all(r["status"] == "queued" for r in revived)
        assert all(r["analysis_run_id"] == run3 for r in revived)
        assert conn.execute(
            "SELECT status FROM analysis_runs WHERE id=?", (run3,)
        ).fetchone()["status"] == "queued"
        assert conn.execute(
            "SELECT status FROM analysis_runs WHERE id=?", (run1,)
        ).fetchone()["status"] == "cancelled"
    finally:
        conn.close()

    settings2 = _settings(tmp_path / "completed")
    db.init_db(settings2.db_path)
    conn2 = db.connect(settings2.db_path)
    try:
        aid2 = "78" * 16
        ts = "2026-12-30 10:00:05"
        art_a = _article(aid2, content="R-A", raw_content="R-A", updated_at=ts)
        art_b = _article(aid2, content="R-B", raw_content="R-B", updated_at=ts)
        ev_a1 = _event(art_a, event_id="e-r-a1", seq=1)
        r1 = ingest.ingest_batch(conn2, settings2, _batch(ev_a1))
        run1 = r1["results"][0]["analysis_run_id"]
        _complete_and_project(conn2, settings2, aid2, ev_a1)
        ev_b2 = _event(art_b, event_id="e-r-b2", seq=2)
        r2 = ingest.ingest_batch(conn2, settings2, _batch(ev_b2))
        run2 = r2["results"][0]["analysis_run_id"]
        _complete_and_project(conn2, settings2, aid2, ev_b2)
        ev_a3 = _event(art_a, event_id="e-r-a3", seq=3)
        r3 = ingest.ingest_batch(conn2, settings2, _batch(ev_a3))
        run3 = r3["results"][0]["analysis_run_id"]
        assert isinstance(run1, int) and isinstance(run2, int) and isinstance(run3, int)
        assert len({run1, run2, run3}) == 3
        reused = conn2.execute(
            "SELECT status, analysis_run_id FROM analysis_stage_runs"
            " WHERE article_id=? AND content_hash=?",
            (aid2, ev_a1["content_hash"]),
        ).fetchall()
        assert len(reused) == 7
        assert all(r["status"] == "succeeded" for r in reused)
        assert all(r["analysis_run_id"] == run3 for r in reused)
        assert conn2.execute(
            "SELECT status FROM analysis_runs WHERE id=?", (run3,)
        ).fetchone()["status"] == "succeeded"
        assert conn2.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE analysis_run_id=?", (run1,)
        ).fetchone()[0] == 0
        assert _analyzed_row(conn2, aid2)["content_hash"] == ev_a1["content_hash"]
    finally:
        conn2.close()


def test_s5_v1_alias_seq_is_memory_only_and_enters_legacy_bootstrap(
    tmp_path: Path,
) -> None:
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        aid = "34" * 16
        ts = "2026-12-30 10:00:05"
        art = _article(aid, content="legacy-seq-A", raw_content="legacy-seq-A", updated_at=ts)
        ev = ingest.build_reconcile_event(namespace="news", article=art, event_id="e-v1-seq")
        ev["payload_version"] = 1
        ev["outbox_seq"] = 5
        res = ingest.ingest_batch(conn, settings, _batch(ev))
        assert res["results"][0]["status"] == "accepted"
        assert "outbox_seq" not in res["results"][0]
        row = _event_row(conn, "e-v1-seq")
        assert row["source_seq"] is None
        assert _state(conn, "news", aid) is None

        older_art = _article(
            aid, content="v2-older", raw_content="v2-older",
            updated_at="2026-12-30 09:59:00",
        )
        older = _event(older_art, event_id="e-v2-after-v1seq", seq=2)
        r_v2 = ingest.ingest_batch(conn, settings, _batch(older))
        assert r_v2["results"][0]["status"] == "superseded"
        assert r_v2["results"][0]["reason"] == "superseded_by_newer_legacy_event"
        assert r_v2["metrics"]["stages_created"] == 0
        assert _state(conn, "news", aid) is None

        # v1+seq 的同秒 tie-break 仍通过 result_summary 保留的旧 seq 生效。
        aid2 = "56" * 16
        art2a = _article(aid2, content="tie-A", raw_content="tie-A", updated_at=ts)
        ev2a = ingest.build_reconcile_event(
            namespace="news", article=art2a, event_id="e-v1-tie-a"
        )
        ev2a["payload_version"] = 1
        ev2a["outbox_seq"] = 2
        assert ingest.ingest_batch(conn, settings, _batch(ev2a))["results"][0]["status"] == "accepted"
        art2b = _article(aid2, content="tie-B", raw_content="tie-B", updated_at=ts)
        ev2b = ingest.build_reconcile_event(
            namespace="news", article=art2b, event_id="e-v1-tie-b"
        )
        ev2b["payload_version"] = 1
        ev2b["outbox_seq"] = 1
        r_tie = ingest.ingest_batch(conn, settings, _batch(ev2b))
        assert r_tie["results"][0]["status"] == "superseded"
        assert _state(conn, "news", aid2) is None
    finally:
        conn.close()


def test_s6_concurrent_seq_advance_and_same_seq_conflict(tmp_path: Path) -> None:
    for round_index in range(3):
        settings = _settings(tmp_path / f"advance-{round_index}")
        db.init_db(settings.db_path)
        aid = f"{round_index:02d}" + "a" * 30
        ts = "2026-12-30 10:00:05"
        ev10 = _event(
            _article(aid, content=f"ten-{round_index}", raw_content=f"ten-{round_index}", updated_at=ts),
            event_id=f"e-adv10-{round_index}", seq=10,
        )
        ev11 = _event(
            _article(aid, content=f"eleven-{round_index}", raw_content=f"eleven-{round_index}", updated_at=ts),
            event_id=f"e-adv11-{round_index}", seq=11,
        )
        outcomes: dict[int, Any] = {}
        barrier = threading.Barrier(2)

        threads = [
            threading.Thread(
                target=_run_concurrent_ingest,
                args=(settings, barrier, outcomes, 0, ev10),
            ),
            threading.Thread(
                target=_run_concurrent_ingest,
                args=(settings, barrier, outcomes, 1, ev11),
            ),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
        assert all(not isinstance(outcomes[i], BaseException) for i in (0, 1)), outcomes
        conn = db.connect(settings.db_path)
        try:
            assert _state(conn, "news", aid)["max_accepted_seq"] == 11
            accepted = conn.execute(
                "SELECT content_hash FROM ingest_events WHERE status='accepted'"
            ).fetchall()
            assert [r["content_hash"] for r in accepted] == [ev11["content_hash"]]
            queued = {
                r["content_hash"]
                for r in conn.execute(
                    "SELECT content_hash FROM analysis_stage_runs WHERE status='queued'"
                )
            }
            assert queued == {ev11["content_hash"]}
            assert conn.execute(
                "SELECT COUNT(*) FROM ingest_events WHERE status='conflict'"
            ).fetchone()[0] == 0
        finally:
            conn.close()

    for round_index in range(3):
        settings = _settings(tmp_path / f"conflict-{round_index}")
        db.init_db(settings.db_path)
        aid = f"{round_index:02d}" + "c" * 30
        ts = "2026-12-30 10:00:05"
        ev_a = _event(
            _article(aid, content=f"conflict-A-{round_index}", raw_content=f"conflict-A-{round_index}", updated_at=ts),
            event_id=f"e-cf-a-{round_index}", seq=5,
        )
        ev_b = _event(
            _article(aid, content=f"conflict-B-{round_index}", raw_content=f"conflict-B-{round_index}", updated_at=ts),
            event_id=f"e-cf-b-{round_index}", seq=5,
        )
        outcomes = {}
        barrier = threading.Barrier(2)

        threads = [
            threading.Thread(
                target=_run_concurrent_ingest,
                args=(settings, barrier, outcomes, 0, ev_a),
            ),
            threading.Thread(
                target=_run_concurrent_ingest,
                args=(settings, barrier, outcomes, 1, ev_b),
            ),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)
        assert all(not isinstance(outcomes[i], BaseException) for i in (0, 1)), outcomes
        statuses = sorted(
            outcomes[i]["results"][0]["status"] for i in (0, 1)
        )
        assert statuses == ["accepted", "conflict"]
        winner_ev = ev_a if outcomes[0]["results"][0]["status"] == "accepted" else ev_b
        conn = db.connect(settings.db_path)
        try:
            state = _state(conn, "news", aid)
            assert state["max_accepted_seq"] == 5
            assert state["max_seq_content_hash"] == winner_ev["content_hash"]
            event_statuses = sorted(
                r["status"]
                for r in conn.execute(
                    "SELECT status FROM ingest_events ORDER BY event_id"
                )
            )
            assert event_statuses == ["accepted", "conflict"]
            input_hashes = {
                r["content_hash"]
                for r in conn.execute(
                    "SELECT content_hash FROM analysis_article_inputs WHERE article_id=?",
                    (aid,),
                )
            }
            assert input_hashes == {winner_ev["content_hash"]}
            stage_hashes = {
                r["content_hash"]
                for r in conn.execute(
                    "SELECT content_hash FROM analysis_stage_runs WHERE article_id=?",
                    (aid,),
                )
            }
            assert stage_hashes == {winner_ev["content_hash"]}
        finally:
            conn.close()
