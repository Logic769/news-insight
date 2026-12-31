"""WP3 ingest, idempotency, stage matrix/reuse, projection and freshness API."""

from __future__ import annotations

import copy
import json
import shutil
from dataclasses import replace
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app import analysis_contract, auth, db, extraction, ingest, relevance, tagging, valuation
from app.main import create_app
from app.settings import load_settings

API_KEY = "test-key"
HEADERS = {"X-API-Key": API_KEY}
PASSWORD = "TestPass!123"


def _settings(tmp_path: Path, **overrides):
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


def _article(article_id: str = "a" * 32, **overrides):
    data = {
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


def _event(article: dict | None = None, *, event_id: str | None = None, namespace: str = "news"):
    return ingest.build_reconcile_event(
        namespace=namespace, article=article or _article(), event_id=event_id
    )


def _default_result(stage: str):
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
    conn,
    *,
    article_id: str,
    content_hash: str,
    hash_version: str,
    analysis_version: str,
    engine: str = "llm",
    results: dict | None = None,
    only_open: bool = False,
):
    rows = conn.execute(
        "SELECT * FROM analysis_stage_runs WHERE article_id=? AND content_hash=?"
        " AND hash_version=? AND analysis_version=?",
        (article_id, content_hash, hash_version, analysis_version),
    ).fetchall()
    now = analysis_contract.format_utc()
    for row in rows:
        stage = str(row["stage"])
        if only_open and str(row["status"]) in ("succeeded", "skipped"):
            continue
        if stage == "embedding":
            conn.execute(
                "UPDATE analysis_stage_runs SET status='succeeded', engine='local',"
                " finished_at=?, updated_at=? WHERE stage_key=?",
                (now, now, row["stage_key"]),
            )
            continue
        result = None
        if results and stage in results:
            result = results[stage]
        else:
            result = _default_result(stage)
            if stage in ("classify", "relevance", "tags", "extract") and engine != "llm":
                if isinstance(result, dict):
                    result = copy.deepcopy(result)
                    if stage == "extract":
                        result["extract_engine"] = engine
                    else:
                        result[f"{stage}_engine" if stage != "classify" else "category_engine"] = engine
        conn.execute(
            "INSERT INTO analysis_stage_results (stage_key, result_json, created_at,"
            " result_hash, updated_at) VALUES (?,?,?,?,?)"
            " ON CONFLICT(stage_key) DO UPDATE SET result_json=excluded.result_json,"
            " result_hash=excluded.result_hash, updated_at=excluded.updated_at",
            (
                row["stage_key"],
                json.dumps(result, ensure_ascii=False),
                now,
                "hash",
                now,
            ),
        )
        conn.execute(
            "UPDATE analysis_stage_runs SET status='succeeded', engine=?, degraded=?,"
            " result_ref=?, started_at=COALESCE(started_at, ?), finished_at=?,"
            " updated_at=? WHERE stage_key=?",
            (
                "deterministic" if stage == "normalize" else engine,
                1 if engine in ("rules", "deterministic") and stage != "normalize" else 0,
                row["stage_key"],
                now,
                now,
                now,
                row["stage_key"],
            ),
        )
    conn.commit()


def _complete_one_stage(conn, stage_key: str, result: dict, *, engine: str = "llm") -> None:
    now = analysis_contract.format_utc()
    conn.execute(
        "INSERT INTO analysis_stage_results (stage_key, result_json, created_at,"
        " result_hash, updated_at) VALUES (?,?,?,?,?)"
        " ON CONFLICT(stage_key) DO UPDATE SET result_json=excluded.result_json,"
        " result_hash=excluded.result_hash, updated_at=excluded.updated_at",
        (stage_key, json.dumps(result, ensure_ascii=False), now, "hash", now),
    )
    conn.execute(
        "UPDATE analysis_stage_runs SET status='succeeded', engine=?, degraded=0,"
        " result_ref=?, started_at=COALESCE(started_at, ?), finished_at=?,"
        " updated_at=? WHERE stage_key=?",
        (engine, stage_key, now, now, now, stage_key),
    )
    conn.commit()


@pytest.fixture()
def client(tmp_path):
    app = create_app(_settings(tmp_path))
    with TestClient(app) as c:
        yield c


def test_ingest_auth_accepts_service_key_only_in_auth_mode(client):
    payload = {"schema_version": 1, "events": [_event(event_id="e-auth")]}
    assert client.post("/v1/ingest/articles", json=payload).status_code == 401
    assert client.post(
        "/v1/ingest/articles", json=payload, headers={"X-API-Key": "wrong"}
    ).status_code == 401
    ok = client.post("/v1/ingest/articles", json=payload, headers=HEADERS)
    assert ok.status_code == 200, ok.text
    assert ok.json()["code"] == 0
    assert ok.json()["data"]["results"][0]["status"] == "accepted"
    # 新建一个普通用户并要求其用会话 Bearer 访问：服务级入口拒绝普通会话。
    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        auth.create_user(conn, username="normal", password=PASSWORD, role="user")
    finally:
        conn.close()
    login = client.post("/v1/auth/login", json={"username": "normal", "password": PASSWORD})
    assert login.status_code == 200
    token = login.json()["data"]["token"]
    denied = client.post(
        "/v1/ingest/articles",
        json={"schema_version": 1, "events": [_event(event_id="e-user")]},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert denied.status_code == 403


def test_ingest_open_local_mode_without_auth_config(tmp_path):
    app = create_app(_settings(tmp_path, api_key="", require_auth=False))
    with TestClient(app) as c:
        resp = c.post(
            "/v1/ingest/articles",
            json={"schema_version": 1, "events": [_event(event_id="e-open")]},
        )
        assert resp.status_code == 200, resp.text


def test_ingest_hash_mismatch_input_parts_and_unsupported_version(client):
    base = _event(event_id="e-bad-hash")
    bad_hash = copy.deepcopy(base)
    bad_hash["content_hash"] = "sha256:" + "0" * 64
    resp = client.post(
        "/v1/ingest/articles",
        json={"schema_version": 1, "events": [bad_hash]},
        headers=HEADERS,
    )
    # M4：逐条 rejected，HTTP 200；不让整批失败，也不永久占用 event_id。
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["code"] == 0
    item = body["data"]["results"][0]
    assert item["status"] == "rejected"
    assert item["reason"] == "hash_mismatch"
    assert item["analysis_run_id"] is None

    bad_parts = copy.deepcopy(base)
    bad_parts["event_id"] = "e-bad-parts"
    bad_parts["input_parts"]["title"] = "sha256:" + "1" * 64
    resp2 = client.post(
        "/v1/ingest/articles",
        json={"schema_version": 1, "events": [bad_parts]},
        headers=HEADERS,
    )
    assert resp2.status_code == 200
    assert resp2.json()["data"]["results"][0]["reason"] == "input_parts_mismatch"

    bad_ver = copy.deepcopy(base)
    bad_ver["event_id"] = "e-bad-ver"
    bad_ver["hash_version"] = "news-analysis-input-v2"
    resp3 = client.post(
        "/v1/ingest/articles",
        json={"schema_version": 1, "events": [bad_ver]},
        headers=HEADERS,
    )
    assert resp3.status_code == 422
    assert resp3.json()["data"]["results"][0]["reason"] == "unsupported_hash_version"

    conn = db.connect(client.app.state.settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM analysis_stage_runs").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM analysis_article_inputs").fetchone()[0] == 0
        # 被拒绝事件不写入不可变 ingest_events（可在修正后复用同一 event_id）。
        assert conn.execute("SELECT COUNT(*) FROM ingest_events").fetchone()[0] == 0
    finally:
        conn.close()
    # 修正同一 event_id 后重发必须可接受。
    fixed = client.post(
        "/v1/ingest/articles",
        json={"schema_version": 1, "events": [base]},
        headers=HEADERS,
    )
    assert fixed.status_code == 200, fixed.text
    assert fixed.json()["data"]["results"][0]["status"] == "accepted"
    conn = db.connect(client.app.state.settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM analysis_stage_runs").fetchone()[0] == 7
        assert conn.execute(
            "SELECT status FROM ingest_events WHERE event_id='e-bad-hash'"
        ).fetchone()[0] == "accepted"
    finally:
        conn.close()


def test_ingest_mixed_batch_keeps_healthy_events_accepted(client):
    good = _event(_article("c" * 32), event_id="e-good")
    bad = copy.deepcopy(_event(_article("d" * 32), event_id="e-bad"))
    bad["content_hash"] = "sha256:" + "0" * 64
    resp = client.post(
        "/v1/ingest/articles",
        json={"schema_version": 1, "events": [good, bad]},
        headers=HEADERS,
    )
    assert resp.status_code == 200, resp.text
    data = resp.json()["data"]
    by_id = {item["event_id"]: item for item in data["results"]}
    assert by_id["e-good"]["status"] == "accepted"
    assert by_id["e-bad"]["status"] == "rejected"
    assert by_id["e-bad"]["reason"] == "hash_mismatch"
    assert data["counts"]["accepted"] == 1
    assert data["counts"]["rejected"] == 1
    conn = db.connect(client.app.state.settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM ingest_events").fetchone()[0] == 1
        assert conn.execute(
            "SELECT article_id FROM ingest_events WHERE event_id='e-good'"
        ).fetchone()[0] == "c" * 32
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=?",
            ("d" * 32,),
        ).fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE article_id=?",
            ("c" * 32,),
        ).fetchone()[0] == 7
    finally:
        conn.close()


def test_ingest_request_validation_batch_body_and_json_limits(client, monkeypatch):
    from app import main as main_mod

    assert client.post(
        "/v1/ingest/articles", content=b"not-json", headers=HEADERS
    ).status_code == 422
    assert client.post(
        "/v1/ingest/articles", json={"events": []}, headers=HEADERS
    ).status_code == 422
    bad_schema = client.post(
        "/v1/ingest/articles", json={"schema_version": 2, "events": []}, headers=HEADERS
    )
    assert bad_schema.status_code == 422
    monkeypatch.setattr(ingest, "MAX_EVENTS_PER_BATCH", 1)
    too_many = client.post(
        "/v1/ingest/articles",
        json={"schema_version": 1, "events": [_event(event_id="e1"), _event(event_id="e2")]},
        headers=HEADERS,
    )
    assert too_many.status_code == 422
    monkeypatch.setattr(ingest, "MAX_EVENTS_PER_BATCH", 100)
    monkeypatch.setattr(ingest, "MAX_BODY_BYTES", 200)
    huge = client.post(
        "/v1/ingest/articles",
        json={"schema_version": 1, "events": [_event(event_id="e-big")]},
        headers=HEADERS,
    )
    assert huge.status_code == 413
    assert huge.json()["code"] == 41301
    assert main_mod is not None


def test_ingest_idempotency_no_jobs_and_no_duplicate_stages(client):
    ev = _event(event_id="e-idem")
    payload = {"schema_version": 1, "events": [ev]}
    first = client.post("/v1/ingest/articles", json=payload, headers=HEADERS)
    assert first.status_code == 200
    first_data = first.json()["data"]
    assert first_data["counts"]["accepted"] == 1
    run_id = first_data["results"][0]["analysis_run_id"]
    assert isinstance(run_id, int)
    conn = db.connect(client.app.state.settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM analysis_stage_runs").fetchone()[0] == 7
        assert conn.execute("SELECT COUNT(*) FROM ingest_events").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM analysis_jobs").fetchone()[0] == 0
    finally:
        conn.close()

    replay = client.post("/v1/ingest/articles", json=payload, headers=HEADERS)
    assert replay.status_code == 200
    replay_data = replay.json()["data"]
    assert replay_data["results"][0]["status"] == "accepted"
    assert replay_data["results"][0]["analysis_run_id"] == run_id
    assert replay_data["counts"]["replayed"] == 1
    assert client.get("/v1/jobs", headers=HEADERS).json()["data"] == []

    same_hash_new_event = copy.deepcopy(ev)
    same_hash_new_event["event_id"] = "e-idem-2"
    second = client.post(
        "/v1/ingest/articles",
        json={"schema_version": 1, "events": [same_hash_new_event]},
        headers=HEADERS,
    )
    assert second.status_code == 200
    assert second.json()["data"]["results"][0]["status"] == "duplicate"
    conn = db.connect(client.app.state.settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM analysis_stage_runs").fetchone()[0] == 7
        assert conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM ingest_events").fetchone()[0] == 2
    finally:
        conn.close()


def test_ingest_superseded_older_snapshot_and_retire_old_queued(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        older = _article(updated_at="2026-12-30 11:00:00", title="旧版本标题")
        newer = _article(updated_at="2026-12-30 12:00:00", title="新版本标题")
        old_ev = _event(older, event_id="e-older")
        new_ev = _event(newer, event_id="e-newer")
        r_old = ingest.ingest_batch(
            conn, settings, {"schema_version": 1, "events": [old_ev]}
        )
        assert r_old["results"][0]["status"] == "accepted"
        r_new = ingest.ingest_batch(
            conn, settings, {"schema_version": 1, "events": [new_ev]}
        )
        assert r_new["results"][0]["status"] == "accepted"
        # 先前 generation 的 queued 阶段被退役，避免继续消耗 LLM。
        old_stages = conn.execute(
            "SELECT status, error_category FROM analysis_stage_runs WHERE content_hash=?",
            (old_ev["content_hash"],),
        ).fetchall()
        assert old_stages and all(r["status"] == "skipped" for r in old_stages)
        assert all(r["error_category"] == "superseded" for r in old_stages)
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE content_hash=? AND status='queued'",
            (new_ev["content_hash"],),
        ).fetchone()[0] == 7
        assert conn.execute(
            "SELECT status FROM ingest_events WHERE event_id='e-older'"
        ).fetchone()[0] == "superseded"
        # 更旧的事件随后到达：标 superseded，不创建阶段/不覆盖目标。
        replay_old = _event(older, event_id="e-older-late")
        r_late = ingest.ingest_batch(
            conn, settings, {"schema_version": 1, "events": [replay_old]}
        )
        assert r_late["results"][0]["status"] == "superseded"
        assert r_late["results"][0]["analysis_run_id"] is None
        assert conn.execute(
            "SELECT status FROM ingest_events WHERE event_id='e-older-late'"
        ).fetchone()[0] == "superseded"
        assert conn.execute(
            "SELECT COUNT(*) FROM analysis_stage_runs WHERE content_hash=?",
            (old_ev["content_hash"],),
        ).fetchone()[0] == 7
    finally:
        conn.close()


def test_stage_matrix_reuse_and_projection(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        article = _article()
        ev1 = _event(article, event_id="e-gen1")
        r1 = ingest.ingest_batch(
            conn, settings, {"schema_version": 1, "events": [ev1]}
        )
        assert r1["metrics"] == {"events_created": 1, "stages_created": 7, "stages_reused": 0}
        av = ingest.analysis_version_for(ingest.stage_versions(settings))
        # 未完成阶段不能投影
        not_ready = ingest.project_generation(
            conn, namespace="news", article_id=article["id"],
            content_hash=ev1["content_hash"], hash_version=ev1["hash_version"],
            analysis_version=av,
        )
        assert not_ready["projected"] is False and not_ready["reason"] == "stage_incomplete"
        _complete_stages(
            conn, article_id=article["id"], content_hash=ev1["content_hash"],
            hash_version=ev1["hash_version"], analysis_version=av,
        )
        projected = ingest.project_generation(
            conn, namespace="news", article_id=article["id"],
            content_hash=ev1["content_hash"], hash_version=ev1["hash_version"],
            analysis_version=av,
        )
        assert projected["projected"] is True and projected["analysis_state"] == "complete"
        row = db.get_article(conn, article["id"])
        assert row["content_hash"] == ev1["content_hash"]
        assert row["analysis_state"] == "complete"
        assert row["freshness"]["state"] == "complete"
        assert set(row["freshness"]["stage_completed_at"]) >= set(ingest.STAGES_REQUIRED)

        # 完成后的同 hash 新 event_id：duplicate，不新建阶段，不重写 analyzed_at。
        analyzed_before = row["analyzed_at"]
        dup = copy.deepcopy(ev1)
        dup["event_id"] = "e-gen1-dup"
        r_dup = ingest.ingest_batch(
            conn, settings, {"schema_version": 1, "events": [dup]}
        )
        assert r_dup["results"][0]["status"] == "duplicate"
        assert r_dup["metrics"]["stages_created"] == 0
        assert conn.execute("SELECT COUNT(*) FROM analysis_stage_runs").fetchone()[0] == 7
        row_after = db.get_article(conn, article["id"])
        assert row_after["analyzed_at"] == analyzed_before

        # 仅 published_at 变化：normalize/extract/value 重排，其余复用。
        pub_article = _article(
            published_at="2026-12-30 11:00:00",
            published_at_utc="2026-12-30 03:00:00",
            updated_at="2026-12-30 11:00:06",
        )
        ev_pub = _event(pub_article, event_id="e-pub")
        r_pub = ingest.ingest_batch(
            conn, settings, {"schema_version": 1, "events": [ev_pub]}
        )
        assert r_pub["results"][0]["status"] == "accepted"
        assert r_pub["metrics"]["stages_created"] == 3
        assert r_pub["metrics"]["stages_reused"] == 4
        gen2 = {
            r["stage"]: r
            for r in conn.execute(
                "SELECT stage, status, engine, result_ref, reuse_of FROM analysis_stage_runs"
                " WHERE content_hash=?",
                (ev_pub["content_hash"],),
            )
        }
        assert {s for s in ingest.STAGES_REQUIRED if gen2[s]["status"] == "queued"} == {
            "normalize", "extract", "value"
        }
        assert gen2["classify"]["engine"] == "cache"
        assert gen2["classify"]["reuse_of"]
        assert gen2["classify"]["result_ref"]
        assert gen2["embedding"]["engine"] == "cache"
        # 新 generation 入队后旧投影保持可读且状态 refreshing。
        state_row = conn.execute(
            "SELECT analysis_state, content_hash FROM analyzed_articles WHERE article_id=?",
            (article["id"],),
        ).fetchone()
        assert state_row["analysis_state"] == "refreshing"
        assert state_row["content_hash"] == ev1["content_hash"]

        _complete_stages(
            conn, article_id=article["id"], content_hash=ev_pub["content_hash"],
            hash_version=ev_pub["hash_version"], analysis_version=av,
        )
        projected2 = ingest.project_generation(
            conn, namespace="news", article_id=article["id"],
            content_hash=ev_pub["content_hash"], hash_version=ev_pub["hash_version"],
            analysis_version=av,
        )
        assert projected2["projected"] is True
        row2 = db.get_article(conn, article["id"])
        assert row2["content_hash"] == ev_pub["content_hash"]
        assert row2["published_at"] == "2026-12-30 11:00:00"

        # 仅 source 变化：normalize/value 重排，其余复用。
        src_article = _article(
            source="other-src",
            published_at="2026-12-30 11:00:00",
            published_at_utc="2026-12-30 03:00:00",
            updated_at="2026-12-30 11:10:00",
        )
        ev_src = _event(src_article, event_id="e-src")
        r_src = ingest.ingest_batch(
            conn, settings, {"schema_version": 1, "events": [ev_src]}
        )
        assert r_src["metrics"]["stages_created"] == 2
        assert r_src["metrics"]["stages_reused"] == 5

        # 仅 title 变化：7 个阶段全部受影响（无复用）。
        title_article = _article(
            source="other-src",
            title="改过的标题",
            published_at="2026-12-30 11:00:00",
            published_at_utc="2026-12-30 03:00:00",
            updated_at="2026-12-30 11:20:00",
        )
        ev_title = _event(title_article, event_id="e-title")
        r_title = ingest.ingest_batch(
            conn, settings, {"schema_version": 1, "events": [ev_title]}
        )
        assert r_title["metrics"]["stages_created"] == 7
        assert r_title["metrics"]["stages_reused"] == 0
    finally:
        conn.close()


def test_vocab_stage_version_change_only_requeues_affected(tmp_path):
    data_dir = tmp_path / "data"
    vocab = tmp_path / "vocab"
    shutil.copytree(Path(__file__).resolve().parent.parent / "app" / "vocab", vocab)
    settings = _settings(data_dir, vocab_dir=vocab)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        article = _article()
        ev = _event(article, event_id="e-v1")
        ingest.ingest_batch(conn, settings, {"schema_version": 1, "events": [ev]})
        av1 = ingest.analysis_version_for(ingest.stage_versions(settings))
        _complete_stages(
            conn, article_id=article["id"], content_hash=ev["content_hash"],
            hash_version=ev["hash_version"], analysis_version=av1,
        )
        ingest.project_generation(
            conn, namespace="news", article_id=article["id"],
            content_hash=ev["content_hash"], hash_version=ev["hash_version"],
            analysis_version=av1,
        )
        # tags.json 变化：tags/extract/value 重排，normalize/classify/relevance/embedding 复用。
        with open(vocab / "tags.json", "a", encoding="utf-8") as fh:
            fh.write("\n")
        ev2 = _event(article, event_id="e-tags-version")
        r2 = ingest.ingest_batch(conn, settings, {"schema_version": 1, "events": [ev2]})
        assert r2["results"][0]["status"] == "accepted"
        assert r2["metrics"]["stages_created"] == 3
        assert r2["metrics"]["stages_reused"] == 4
        av2 = ingest.analysis_version_for(ingest.stage_versions(settings))
        rows = {
            r["stage"]: r["status"]
            for r in conn.execute(
                "SELECT stage, status FROM analysis_stage_runs WHERE analysis_version=?",
                (av2,),
            )
        }
        assert {s for s, st in rows.items() if st == "queued"} == {"tags", "extract", "value"}
        # categories.json 变化：classify/relevance/tags/extract/value 重排，normalize/embedding 复用。
        with open(vocab / "categories.json", "a", encoding="utf-8") as fh:
            fh.write("\n")
        ev3 = _event(article, event_id="e-categories-version")
        r3 = ingest.ingest_batch(conn, settings, {"schema_version": 1, "events": [ev3]})
        assert r3["results"][0]["status"] == "accepted"
        assert r3["metrics"]["stages_created"] == 5
        assert r3["metrics"]["stages_reused"] == 2
        av3 = ingest.analysis_version_for(ingest.stage_versions(settings))
        rows3 = {
            r["stage"]: r["status"]
            for r in conn.execute(
                "SELECT stage, status FROM analysis_stage_runs WHERE analysis_version=?",
                (av3,),
            )
        }
        assert {s for s, st in rows3.items() if st == "queued"} == {
            "classify", "relevance", "tags", "extract", "value"
        }
    finally:
        conn.close()


def test_projection_degraded_and_missing_result_and_superseded_guard(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        article = _article("d" * 32)
        ev = _event(article, event_id="e-deg")
        ingest.ingest_batch(conn, settings, {"schema_version": 1, "events": [ev]})
        av = ingest.analysis_version_for(ingest.stage_versions(settings))
        _complete_stages(
            conn, article_id=article["id"], content_hash=ev["content_hash"],
            hash_version=ev["hash_version"], analysis_version=av, engine="rules",
        )
        # 删除一个结果：投影拒绝（不是成功），不写 analyzed_articles。
        row = conn.execute(
            "SELECT stage_key FROM analysis_stage_runs WHERE stage='classify'"
            " AND article_id=? AND analysis_version=?",
            (article["id"], av),
        ).fetchone()
        conn.execute("DELETE FROM analysis_stage_results WHERE stage_key=?", (row["stage_key"],))
        conn.commit()
        missing = ingest.project_generation(
            conn, namespace="news", article_id=article["id"],
            content_hash=ev["content_hash"], hash_version=ev["hash_version"],
            analysis_version=av,
        )
        assert missing["projected"] is False
        assert "result_missing" in str(missing.get("reason"))
        assert db.get_article(conn, article["id"]) is None
        # 补回结果并投影：规则降级必须标 degraded，而不是伪装成 LLM 成功。
        conn.execute(
            "INSERT INTO analysis_stage_results (stage_key, result_json, created_at,"
            " result_hash, updated_at) VALUES (?,?,?,?,?)",
            (
                row["stage_key"],
                json.dumps(_default_result("classify"), ensure_ascii=False),
                analysis_contract.format_utc(),
                "h",
                analysis_contract.format_utc(),
            ),
        )
        conn.commit()
        degraded = ingest.project_generation(
            conn, namespace="news", article_id=article["id"],
            content_hash=ev["content_hash"], hash_version=ev["hash_version"],
            analysis_version=av,
        )
        assert degraded["projected"] is True
        assert degraded["analysis_state"] == "degraded"
        got = db.get_article(conn, article["id"])
        assert got["analysis_state"] == "degraded"
        # 新 generation 入队后，旧 generation 不允许再覆盖投影。
        newest = _article("d" * 32, title="更新后的标题", updated_at="2026-12-30 13:00:00")
        ev_new = _event(newest, event_id="e-new")
        ingest.ingest_batch(conn, settings, {"schema_version": 1, "events": [ev_new]})
        guard = ingest.project_generation(
            conn, namespace="news", article_id=article["id"],
            content_hash=ev["content_hash"], hash_version=ev["hash_version"],
            analysis_version=av,
        )
        assert guard["projected"] is False and guard["reason"] == "superseded"
    finally:
        conn.close()


def test_ingest_tables_do_not_store_secrets_or_body_or_title(client):
    marker_body = "BODY_SECRET_MARKER_XYZ"
    marker_title = "TITLE_SECRET_MARKER_XYZ"
    article = _article(title=marker_title, content=marker_body, raw_content=marker_body)
    ev = _event(article, event_id="e-secret")
    resp = client.post(
        "/v1/ingest/articles",
        json={"schema_version": 1, "events": [ev]},
        headers=HEADERS,
    )
    assert resp.status_code == 200
    assert marker_body not in resp.text and marker_title not in resp.text
    conn = db.connect(client.app.state.settings.db_path)
    try:
        for table in ("ingest_events", "analysis_stage_runs", "analysis_stage_results", "runs"):
            cols = [r[1] for r in conn.execute(f"PRAGMA table_info({table})")]
            if not cols:
                continue
            rows = conn.execute(f"SELECT * FROM {table}").fetchall()
            serialized = json.dumps([dict(r) for r in rows], ensure_ascii=False, default=str)
            assert API_KEY not in serialized
            assert marker_body not in serialized
            assert marker_title not in serialized
        input_row = conn.execute(
            "SELECT body, title, input_parts_json FROM analysis_article_inputs"
        ).fetchone()
        assert input_row["body"] == marker_body
        assert marker_body not in (input_row["input_parts_json"] or "")
        assert API_KEY not in json.dumps(dict(input_row), ensure_ascii=False)
    finally:
        conn.close()


def test_article_api_adds_freshness_metadata_without_breaking_old_fields(client):
    settings = client.app.state.settings
    article = _article("f" * 32)
    ev = _event(article, event_id="e-api")
    resp = client.post(
        "/v1/ingest/articles",
        json={"schema_version": 1, "events": [ev]},
        headers=HEADERS,
    )
    assert resp.status_code == 200
    conn = db.connect(settings.db_path)
    try:
        av = ingest.analysis_version_for(ingest.stage_versions(settings))
        _complete_stages(
            conn, article_id=article["id"], content_hash=ev["content_hash"],
            hash_version=ev["hash_version"], analysis_version=av,
        )
        ingest.project_generation(
            conn, namespace="news", article_id=article["id"],
            content_hash=ev["content_hash"], hash_version=ev["hash_version"],
            analysis_version=av,
        )
        # 旧历史行保持 legacy
        db.save_analysis(
            conn,
            article_id="legacy-api",
            source="src",
            url="https://example.com/legacy",
            title="历史文章",
            published_at="2026-12-01 00:00:00",
            published_at_utc="2026-12-01 00:00:00",
            content_length=4,
            tag_engine="rules",
            extract_engine="rules",
            tags=[],
            extractions=[],
            body="历史正文",
        )
    finally:
        conn.close()
    listing = client.get("/v1/articles", headers=HEADERS)
    assert listing.status_code == 200
    body = listing.json()
    assert {"as_of", "latest_analyzed_at"} <= set(body["meta"])
    rows = {row["article_id"]: row for row in body["data"]}
    new_row = rows[article["id"]]
    assert new_row["title"] == article["title"]
    assert new_row["content_hash"] == ev["content_hash"]
    assert new_row["hash_version"] == ev["hash_version"]
    assert new_row["analysis_version"]
    assert new_row["analysis_state"] == "complete"
    assert new_row["freshness"]["state"] == "complete"
    assert new_row["freshness"]["ingested_at"]
    assert new_row["freshness"]["first_seen_at"] is None
    assert new_row["freshness"]["crawler_committed_at"] is None
    assert new_row["freshness"]["source_updated_at"] == article["updated_at"]
    assert "classify" in new_row["freshness"]["stage_completed_at"]
    legacy_row = rows["legacy-api"]
    assert legacy_row["analysis_state"] == "legacy"
    assert legacy_row["freshness"]["state"] == "legacy"
    detail = client.get(f"/v1/articles/{article['id']}", headers=HEADERS)
    assert detail.status_code == 200
    detail_data = detail.json()["data"]
    assert detail_data["freshness"]["state"] == "complete"
    assert detail_data["body"] == article["content"]

def test_retired_superseded_stage_never_counts_as_projection_complete(tmp_path):
    settings_old = _settings(tmp_path)
    db.init_db(settings_old.db_path)
    conn = db.connect(settings_old.db_path)
    try:
        article = _article("9" * 32)
        old_ev = _event(article, event_id="m1-old")
        ingest.ingest_batch(conn, settings_old, {"schema_version": 1, "events": [old_ev]})
        # 旧 generation 7 个阶段都还在 queued，未执行。
        settings_new = replace(
            settings_old, value_body_chars=settings_old.value_body_chars + 1
        )
        new_ev = _event(article, event_id="m1-new")
        result = ingest.ingest_batch(
            conn, settings_new, {"schema_version": 1, "events": [new_ev]}
        )
        assert result["results"][0]["status"] == "accepted"
        av_new = ingest.analysis_version_for(ingest.stage_versions(settings_new))
        target_rows = conn.execute(
            "SELECT stage, status, stage_key FROM analysis_stage_runs"
            " WHERE article_id=? AND analysis_version=? ORDER BY stage",
            (article["id"], av_new),
        ).fetchall()
        assert {r["stage"] for r in target_rows} == set(ingest.ALL_STAGES)
        assert all(r["status"] == "queued" for r in target_rows)
        # 仅完成受影响的新 value 阶段，其他必需阶段仍未完成 -> 不能投影。
        value_key = next(r["stage_key"] for r in target_rows if r["stage"] == "value")
        _complete_one_stage(conn, value_key, _default_result("value"))
        projected = ingest.project_generation(
            conn, namespace="news", article_id=article["id"],
            content_hash=new_ev["content_hash"], hash_version=new_ev["hash_version"],
            analysis_version=av_new,
        )
        assert projected["projected"] is False
        assert projected["reason"] == "stage_incomplete"
        assert db.get_article(conn, article["id"]) is None
        assert "classify" in projected["incomplete"] or "classify" in projected["missing"]
    finally:
        conn.close()


def test_value_config_change_reuses_valid_stages_and_projects_full_result(tmp_path):
    settings_old = _settings(tmp_path)
    db.init_db(settings_old.db_path)
    conn = db.connect(settings_old.db_path)
    try:
        article = _article("8" * 32)
        full_results = {
            "classify": {
                "category": "project_application", "category_confidence": 0.9,
                "category_engine": "llm", "industry": "next_gen_it",
                "industry_confidence": 0.8, "industry_engine": "llm",
            },
            "relevance": {"relevance_score": 0.77, "relevance_engine": "llm", "relevance_reason": "ok"},
            "tags": {
                "hits": [{"tag": "project_application", "confidence": 0.9,
                          "evidence": "申报", "engine": "llm"}],
                "tag_engine": "llm",
            },
            "extract": {
                "results": [{
                    "schema_id": "project_application", "engine": "llm",
                    "fields": [{"name": "deadline", "value": "2027-01-01",
                                "raw_text": "截止", "confidence": 0.9, "verified": True}],
                }],
                "extract_engine": "llm",
            },
        }
        ev1 = _event(article, event_id="m1-full-1")
        ingest.ingest_batch(conn, settings_old, {"schema_version": 1, "events": [ev1]})
        av_old = ingest.analysis_version_for(ingest.stage_versions(settings_old))
        _complete_stages(
            conn, article_id=article["id"], content_hash=ev1["content_hash"],
            hash_version=ev1["hash_version"], analysis_version=av_old,
            results=full_results,
        )
        first = ingest.project_generation(
            conn, namespace="news", article_id=article["id"],
            content_hash=ev1["content_hash"], hash_version=ev1["hash_version"],
            analysis_version=av_old,
        )
        assert first["projected"] is True
        settings_new = replace(
            settings_old, value_body_chars=settings_old.value_body_chars + 1
        )
        ev2 = _event(article, event_id="m1-full-2")
        result = ingest.ingest_batch(
            conn, settings_new, {"schema_version": 1, "events": [ev2]}
        )
        assert result["metrics"]["stages_created"] == 1
        assert result["metrics"]["stages_reused"] == 6
        av_new = ingest.analysis_version_for(ingest.stage_versions(settings_new))
        # 只完成新 value 阶段，其余阶段复用旧结果（含完整分类/标签/抽取/相关性）。
        _complete_stages(
            conn, article_id=article["id"], content_hash=ev2["content_hash"],
            hash_version=ev2["hash_version"], analysis_version=av_new,
            results=full_results, only_open=True,
        )
        second = ingest.project_generation(
            conn, namespace="news", article_id=article["id"],
            content_hash=ev2["content_hash"], hash_version=ev2["hash_version"],
            analysis_version=av_new,
        )
        assert second["projected"] is True
        row = db.get_article(conn, article["id"])
        assert row["category"] == "project_application"
        assert row["tag_engine"] == "llm"
        assert row["extract_engine"] == "llm"
        assert row["relevance_score"] == pytest.approx(0.77)
        assert row["tags"] and row["extractions"]
        assert row["content_hash"] == ev2["content_hash"]
    finally:
        conn.close()


@pytest.mark.parametrize(
    "module,attr,expected_queued",
    [
        (tagging, "CLASSIFY_PROMPT_VERSION", {"classify", "relevance", "tags", "extract", "value"}),
        (tagging, "TAGGING_PROMPT_VERSION", {"tags", "extract", "value"}),
        (relevance, "RELEVANCE_PROMPT_VERSION", {"relevance"}),
        (extraction, "EXTRACTION_PROMPT_VERSION", {"extract", "value"}),
        (valuation, "PROMPT_VERSION", {"value"}),
    ],
)
def test_prompt_version_change_cascades_downstream(
    tmp_path, monkeypatch, module, attr, expected_queued
):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        article = _article("7" * 32)
        ev1 = _event(article, event_id="p-cascade-1")
        ingest.ingest_batch(conn, settings, {"schema_version": 1, "events": [ev1]})
        av_old = ingest.analysis_version_for(ingest.stage_versions(settings))
        _complete_stages(
            conn, article_id=article["id"], content_hash=ev1["content_hash"],
            hash_version=ev1["hash_version"], analysis_version=av_old,
        )
        ingest.project_generation(
            conn, namespace="news", article_id=article["id"],
            content_hash=ev1["content_hash"], hash_version=ev1["hash_version"],
            analysis_version=av_old,
        )
        monkeypatch.setattr(module, attr, str(getattr(module, attr)) + "-changed")
        ev2 = _event(article, event_id="p-cascade-2")
        result = ingest.ingest_batch(
            conn, settings, {"schema_version": 1, "events": [ev2]}
        )
        assert result["results"][0]["status"] == "accepted"
        av_new = ingest.analysis_version_for(ingest.stage_versions(settings))
        assert av_new != av_old
        assert result["metrics"]["stages_created"] == len(expected_queued)
        assert result["metrics"]["stages_reused"] == 7 - len(expected_queued)
        rows = {
            r["stage"]: r["status"]
            for r in conn.execute(
                "SELECT stage, status FROM analysis_stage_runs WHERE article_id=?"
                " AND analysis_version=?",
                (article["id"], av_new),
            )
        }
        assert {s for s, st in rows.items() if st == "queued"} == expected_queued
    finally:
        conn.close()


@pytest.mark.parametrize(
    "overrides,expected_queued",
    [
        ({"relevance_body_chars": 4100}, {"relevance"}),
        ({"max_tags_per_article": 9}, {"tags", "extract", "value"}),
        ({"tag_body_chars": 1500}, {"tags", "extract", "value"}),
        ({"extract_body_chars": 7000}, {"extract", "value"}),
        ({"value_body_chars": 4100}, {"value"}),
        ({"local_embed_model": "other-model"}, {"embedding"}),
    ],
)
def test_config_version_change_cascades_downstream(tmp_path, overrides, expected_queued):
    settings_old = _settings(tmp_path)
    settings_new = replace(settings_old, **overrides)
    db.init_db(settings_old.db_path)
    conn = db.connect(settings_old.db_path)
    try:
        article = _article("6" * 32)
        ev1 = _event(article, event_id="c-cascade-1")
        ingest.ingest_batch(conn, settings_old, {"schema_version": 1, "events": [ev1]})
        av_old = ingest.analysis_version_for(ingest.stage_versions(settings_old))
        _complete_stages(
            conn, article_id=article["id"], content_hash=ev1["content_hash"],
            hash_version=ev1["hash_version"], analysis_version=av_old,
        )
        ingest.project_generation(
            conn, namespace="news", article_id=article["id"],
            content_hash=ev1["content_hash"], hash_version=ev1["hash_version"],
            analysis_version=av_old,
        )
        ev2 = _event(article, event_id="c-cascade-2")
        result = ingest.ingest_batch(
            conn, settings_new, {"schema_version": 1, "events": [ev2]}
        )
        av_new = ingest.analysis_version_for(ingest.stage_versions(settings_new))
        assert av_new != av_old
        assert result["metrics"]["stages_created"] == len(expected_queued)
        assert result["metrics"]["stages_reused"] == 7 - len(expected_queued)
        rows = {
            r["stage"]: r["status"]
            for r in conn.execute(
                "SELECT stage, status FROM analysis_stage_runs WHERE article_id=?"
                " AND analysis_version=?",
                (article["id"], av_new),
            )
        }
        assert {s for s, st in rows.items() if st == "queued"} == expected_queued
    finally:
        conn.close()


def _same_second_event(article_id: str, content: str, event_id: str, *,
                       seq: int | None = None) -> dict:
    art = _article(
        article_id, content=content, raw_content=content, title="同秒标题",
        updated_at="2026-12-30 10:00:05",
    )
    event = _event(art, event_id=event_id)
    if seq is not None:
        event["outbox_seq"] = seq
    return event


def test_same_second_different_hash_converges_deterministically(tmp_path):
    probe = _same_second_event("5" * 32, "body-one", "probe-1")
    probe2 = _same_second_event("5" * 32, "body-two", "probe-2")
    if probe["content_hash"] < probe2["content_hash"]:
        low_content, high_content = "body-one", "body-two"
    else:
        low_content, high_content = "body-two", "body-one"
    low_hash = _same_second_event("5" * 32, low_content, "probe-low")["content_hash"]
    high_hash = _same_second_event("5" * 32, high_content, "probe-high")["content_hash"]
    assert low_hash < high_hash

    for label, order in (("high-first", ("high", "low")), ("low-first", ("low", "high"))):
        settings = _settings(tmp_path / label)
        db.init_db(settings.db_path)
        conn = db.connect(settings.db_path)
        try:
            events = {
                "high": _same_second_event("5" * 32, high_content, "tie-high"),
                "low": _same_second_event("5" * 32, low_content, "tie-low"),
            }
            first = ingest.ingest_batch(
                conn, settings, {"schema_version": 1, "events": [events[order[0]]]}
            )
            assert first["results"][0]["status"] == "accepted"
            second = ingest.ingest_batch(
                conn, settings, {"schema_version": 1, "events": [events[order[1]]]}
            )
            assert second["results"][0]["status"] == (
                "superseded" if label == "high-first" else "accepted"
            )
            accepted = conn.execute(
                "SELECT content_hash FROM ingest_events WHERE status='accepted'"
            ).fetchall()
            assert [r["content_hash"] for r in accepted] == [high_hash]
            queued_hashes = {
                r["content_hash"]
                for r in conn.execute(
                    "SELECT content_hash FROM analysis_stage_runs WHERE status='queued'"
                )
            }
            assert queued_hashes == {high_hash}
        finally:
            conn.close()


def test_same_second_outbox_seq_overrides_hash_tie(tmp_path):
    # 让“新版本”的 hash 字典序更小，验证有 outbox_seq 时以 seq 为准。
    probe = _same_second_event("4" * 32, "seq-body-one", "probe-s1")
    probe2 = _same_second_event("4" * 32, "seq-body-two", "probe-s2")
    if probe["content_hash"] < probe2["content_hash"]:
        newer_content, older_content = "seq-body-one", "seq-body-two"
    else:
        newer_content, older_content = "seq-body-two", "seq-body-one"
    newer_hash = _same_second_event("4" * 32, newer_content, "probe-new")["content_hash"]
    older_hash = _same_second_event("4" * 32, older_content, "probe-old")["content_hash"]
    assert newer_hash < older_hash
    for label, order in (("new-first", ("new", "old")), ("old-first", ("old", "new"))):
        settings = _settings(tmp_path / label)
        db.init_db(settings.db_path)
        conn = db.connect(settings.db_path)
        try:
            events = {
                "new": _same_second_event("4" * 32, newer_content, "seq-new", seq=2),
                "old": _same_second_event("4" * 32, older_content, "seq-old", seq=1),
            }
            first = ingest.ingest_batch(
                conn, settings, {"schema_version": 1, "events": [events[order[0]]]}
            )
            assert first["results"][0]["status"] == "accepted"
            second = ingest.ingest_batch(
                conn, settings, {"schema_version": 1, "events": [events[order[1]]]}
            )
            assert second["results"][0]["status"] == (
                "superseded" if label == "new-first" else "accepted"
            )
            accepted = conn.execute(
                "SELECT content_hash FROM ingest_events WHERE status='accepted'"
            ).fetchall()
            assert [r["content_hash"] for r in accepted] == [newer_hash]
        finally:
            conn.close()
