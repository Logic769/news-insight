"""WP10 insight security/privacy/retention fixes (offline, isolated temp DB).

Covers:
- 422 validation-error redaction (loc/type/msg whitelist + sensitive field mask)
- Cache-Control: no-store on /v1 responses (login/auth/me/admin/errors)
- retention: worker heartbeats, ingest seq watermarks, silent-user search
  history, extraction_shadow files, idempotency keys (dry-run == real counts)
- minimal anonymous /health vs authenticated /v1/health/details
- trusted-proxy-only client IP resolution for rate-limit buckets and audit logs
- log canary: raw article_id/URL/token never appear in high-risk log messages
"""

from __future__ import annotations

import datetime as dt
import logging
import sqlite3
from dataclasses import replace

from fastapi.testclient import TestClient

import app.main as main_mod
from app import auth, backfill_industries, db, telemetry
from app import settings as settings_mod
from app.main import _resolve_client_ip, create_app
from app.news_client import NewsArticle, NewsClient, UpstreamError
from app.prune import prune
from app.settings import Settings, load_settings

SERVICE_KEY = "wp10-test-service-key-7f3a"
TEST_PASSWORD = "Wp10!Qz7xLm2Pq9"
CANARY_PASSWORD = "Wp10Canary-" + ("Z" * 230)


def _settings(tmp_path, monkeypatch, **env: str) -> Settings:
    for name in (
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "NO_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "no_proxy",
        "all_proxy",
        "NODE_USE_ENV_PROXY",
        "INSIGHT_API_KEY",
        "INSIGHT_REQUIRE_AUTH",
        "INSIGHT_TRUSTED_PROXY_IPS",
        "TRUSTED_PROXY_IPS",
        "INGEST_SEQ_STATE_RETENTION_DAYS",
        "USER_SEARCH_HISTORY_RETENTION_DAYS",
        "STAGE_WORKER_HEARTBEAT_RETENTION_DAYS",
        "EXTRACTION_SHADOW_RETENTION_DAYS",
        "RETENTION_DAYS",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("INSIGHT_ADMIN_PASSWORD", "")
    monkeypatch.setenv("EXTRACTION_SHADOW_DIR", str(tmp_path / "shadow"))
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    # Environment reads happen at load time, so overrides above must be applied
    # before Settings is built.
    return load_settings()


def _create_user(settings: Settings, username: str, *, role: str = "user") -> None:
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        auth.create_user(conn, username=username, password=TEST_PASSWORD, role=role)
    finally:
        conn.close()


# --- M1: validation error redaction ---------


def test_validation_error_redacts_long_password_canary_and_keeps_wp9_envelope(
    tmp_path, monkeypatch
) -> None:
    settings = _settings(tmp_path, monkeypatch)
    with TestClient(create_app(settings)) as client:
        resp = client.post(
            "/v1/auth/login",
            json={"username": "x", "password": CANARY_PASSWORD},
        )
    assert resp.status_code == 422
    body = resp.json()
    assert body["code"] == 42201
    err = body["error"]
    assert err["code"] == "validation_error"
    assert err["status"] == 422
    assert err["retryable"] is False
    assert body["details"] == err["details"]
    assert body["details"]
    for item in body["details"]:
        assert set(item) == {"loc", "type", "msg"}
    assert CANARY_PASSWORD not in resp.text
    assert "input" not in resp.text
    assert "ctx" not in resp.text
    assert ["body", "<redacted>"] in [item["loc"] for item in body["details"]]
    masked = next(item for item in body["details"] if item["loc"] == ["body", "<redacted>"])
    assert masked["msg"] == "敏感字段校验失败"
    assert "no-store" in resp.headers.get("cache-control", "")


# --- cache headers -----------


def test_v1_auth_and_sensitive_responses_have_no_store(tmp_path, monkeypatch) -> None:
    settings = _settings(tmp_path, monkeypatch, INSIGHT_API_KEY=SERVICE_KEY)
    _create_user(settings, "cacheuser")
    with TestClient(create_app(settings)) as client:
        bad = client.post(
            "/v1/auth/login",
            json={"username": "cacheuser", "password": "wrong-password"},
        )
        assert bad.status_code == 401
        assert "no-store" in bad.headers.get("cache-control", "")

        login = client.post(
            "/v1/auth/login",
            json={"username": "cacheuser", "password": TEST_PASSWORD},
        )
        assert login.status_code == 200
        assert "no-store" in login.headers.get("cache-control", "")
        headers = {"Authorization": f"Bearer {login.json()['data']['token']}"}

        me = client.get("/v1/auth/me", headers=headers)
        assert me.status_code == 200
        assert "no-store" in me.headers.get("cache-control", "")

        favorites = client.get("/v1/me/favorites", headers=headers)
        assert favorites.status_code == 200
        assert "no-store" in favorites.headers.get("cache-control", "")

        admin = client.get("/v1/admin/users", headers={"X-API-Key": SERVICE_KEY})
        assert admin.status_code == 200
        assert "no-store" in admin.headers.get("cache-control", "")

        validation = client.post(
            "/v1/auth/login", json={"username": "x", "password": [1, 2, 3]}
        )
        assert validation.status_code == 422
        assert "no-store" in validation.headers.get("cache-control", "")
        assert "no-store" in client.get("/v1/schemas").headers.get("cache-control", "")


# --- M2: retention -----------


def _seed_retention_rows(conn: sqlite3.Connection) -> None:
    now_iso = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    old_iso = "2000-01-01T00:00:00.000Z"
    future_iso = "2999-01-01T00:00:00.000Z"
    for worker, hb, stopped in (
        ("old-stopped", old_iso, old_iso),
        ("old-heartbeat", old_iso, None),
        ("fresh-active", now_iso, None),
        ("fresh-stopped", now_iso, now_iso),
    ):
        conn.execute(
            "INSERT INTO stage_worker_heartbeats (worker_id,mode,started_at,heartbeat_at,"
            "stopped_at,pid,hostname,reaper_at,last_reaped_requeued,last_reaped_failed,"
            " last_error) VALUES (?,?,?,?,?,1,'h',?,0,0,'')",
            (worker, "worker", hb, hb, stopped, hb),
        )
    # Old stale seq watermarks without any retained dependency are removable.
    conn.execute(
        "INSERT INTO ingest_article_seq_state (namespace,article_id,max_accepted_seq,"
        "max_seq_event_id,max_seq_content_hash,max_seq_hash_version,updated_at) "
        "VALUES ('news','seq-old-free',1,'e1','sha256:a','v1',?)",
        (old_iso,),
    )
    conn.execute(
        "INSERT INTO ingest_article_seq_state (namespace,article_id,max_accepted_seq,"
        "max_seq_event_id,max_seq_content_hash,max_seq_hash_version,updated_at) "
        "VALUES ('news','seq-old-old-event',1,'e2','sha256:a','v1',?)",
        (old_iso,),
    )
    conn.execute(
        "INSERT INTO ingest_events(event_id,namespace,article_id,content_hash,hash_version,"
        "payload_version,received_at,status) VALUES ('e-old-seq','news','seq-old-old-event',"
        "'sha256:a','news-analysis-input-v1',2,?,'accepted')",
        (old_iso,),
    )
    # Protected: retained ingest event (replay window), active stage, current projection.
    conn.execute(
        "INSERT INTO ingest_article_seq_state (namespace,article_id,max_accepted_seq,"
        "max_seq_event_id,max_seq_content_hash,max_seq_hash_version,updated_at) "
        "VALUES ('news','seq-old-retained-event',1,'e3','sha256:a','v1',?)",
        (old_iso,),
    )
    conn.execute(
        "INSERT INTO ingest_events(event_id,namespace,article_id,content_hash,hash_version,"
        "payload_version,received_at,status) VALUES ('e-recent-seq','news',"
        "'seq-old-retained-event','sha256:a','news-analysis-input-v1',2,?,'accepted')",
        (future_iso,),
    )
    conn.execute(
        "INSERT INTO ingest_article_seq_state (namespace,article_id,max_accepted_seq,"
        "max_seq_event_id,max_seq_content_hash,max_seq_hash_version,updated_at) "
        "VALUES ('news','seq-old-active-stage',1,'e4','sha256:a','v1',?)",
        (old_iso,),
    )
    conn.execute(
        "INSERT INTO analysis_stage_runs(stage_key,namespace,article_id,content_hash,"
        "hash_version,stage,stage_version,analysis_version,stage_input_hash,status,updated_at)"
        " VALUES ('k-seq-active','news','seq-old-active-stage','sha256:a',"
        "'news-analysis-input-v1','classify','v1','av1','h1','queued',?)",
        (future_iso,),
    )
    conn.execute(
        "INSERT INTO ingest_article_seq_state (namespace,article_id,max_accepted_seq,"
        "max_seq_event_id,max_seq_content_hash,max_seq_hash_version,updated_at) "
        "VALUES ('news','seq-old-current-article',1,'e5','sha256:a','v1',?)",
        (old_iso,),
    )
    conn.execute(
        "INSERT INTO analyzed_articles(article_id,source,url,title,analyzed_at) "
        "VALUES ('seq-old-current-article','s','https://example.invalid/a','t',"
        "'2999-01-01 00:00:00')"
    )
    conn.execute(
        "INSERT INTO ingest_article_seq_state (namespace,article_id,max_accepted_seq,"
        "max_seq_event_id,max_seq_content_hash,max_seq_hash_version,updated_at) "
        "VALUES ('news','seq-recent',1,'e6','sha256:a','v1',?)",
        (future_iso,),
    )
    # Silent users' old search history must be removed globally; recent rows stay.
    for user_id, query, created_at in (
        (1, "old-query-user-1", "2000-01-01T00:00:00Z"),
        (1, "recent-query-user-1", "2999-01-01T00:00:00Z"),
        (2, "old-query-user-2", "2000-01-01T00:00:00Z"),
        (3, "recent-query-user-3", "2999-01-01T00:00:00Z"),
    ):
        conn.execute(
            "INSERT INTO user_search_history (user_id,query,result_count,created_at)"
            " VALUES (?,?,1,?)",
            (user_id, query, created_at),
        )
    # Expired idempotency key is cleaned independently; live key remains.
    for key_hash, expires_at in (
        ("expired-key", "2000-01-01T00:00:00Z"),
        ("live-key", "2999-01-01T00:00:00Z"),
    ):
        conn.execute(
            "INSERT INTO idempotency_keys (actor_key,method,route,key_hash,request_hash,"
            "status_code,response_json,response_headers_json,created_at,expires_at)"
            " VALUES ('user:1','POST','/v1/jobs',?,?,200,'{}',NULL,?,?)",
            (key_hash, "sha256:req", "2000-01-01T00:00:00Z", expires_at),
        )
    conn.commit()


def test_prune_dry_run_and_real_cover_new_retention_targets(tmp_path, monkeypatch) -> None:
    settings = _settings(tmp_path, monkeypatch)
    db.init_db(settings.db_path)
    shadow_dir = tmp_path / "shadow"
    shadow_dir.mkdir(parents=True, exist_ok=True)
    old_shadow = shadow_dir / "shadow-2020-01-01.jsonl"
    future_shadow = shadow_dir / "shadow-2999-12-31.jsonl"
    other_file = shadow_dir / "notes.txt"
    old_shadow.write_text("{}\n", encoding="utf-8")
    future_shadow.write_text("{}\n", encoding="utf-8")
    other_file.write_text("keep\n", encoding="utf-8")

    conn = db.connect(settings.db_path)
    try:
        _seed_retention_rows(conn)
    finally:
        conn.close()

    dry = prune(settings, days=90, dry_run=True)
    assert dry["deleted"]["stage_worker_heartbeats"] == 2
    assert dry["deleted"]["ingest_article_seq_state"] == 2
    assert dry["deleted"]["user_search_history"] == 2
    assert dry["extraction_shadow_files_pruned"] == 1
    assert dry["idempotency_keys_pruned"] == 1
    assert dry["worker_heartbeats_pruned"] == 2
    assert old_shadow.exists()
    conn = db.connect(settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM user_search_history").fetchone()[0] == 4
        assert conn.execute("SELECT COUNT(*) FROM stage_worker_heartbeats").fetchone()[0] == 4
        assert conn.execute("SELECT COUNT(*) FROM ingest_article_seq_state").fetchone()[0] == 6
        assert conn.execute("SELECT COUNT(*) FROM ingest_events").fetchone()[0] == 2
        assert conn.execute("SELECT COUNT(*) FROM idempotency_keys").fetchone()[0] == 2
    finally:
        conn.close()

    real = prune(settings, days=90)
    for key in (
        "stage_worker_heartbeats",
        "ingest_article_seq_state",
        "user_search_history",
    ):
        assert real["deleted"][key] == dry["deleted"][key], key
    assert real["extraction_shadow_files_pruned"] == dry["extraction_shadow_files_pruned"]
    assert real["idempotency_keys_pruned"] == dry["idempotency_keys_pruned"]
    assert not old_shadow.exists()
    assert future_shadow.exists() and other_file.exists()
    conn = db.connect(settings.db_path)
    try:
        workers = [r[0] for r in conn.execute("SELECT worker_id FROM stage_worker_heartbeats")]
        assert set(workers) == {"fresh-active", "fresh-stopped"}
        seqs = {
            r[0] for r in conn.execute("SELECT article_id FROM ingest_article_seq_state")
        }
        assert seqs == {
            "seq-old-retained-event",
            "seq-old-active-stage",
            "seq-old-current-article",
            "seq-recent",
        }
        queries = {r[0] for r in conn.execute("SELECT query FROM user_search_history")}
        assert queries == {"recent-query-user-1", "recent-query-user-3"}
        keys = {r[0] for r in conn.execute("SELECT key_hash FROM idempotency_keys")}
        assert keys == {"live-key"}
        # The old seq row's old ingest event is also gone; retained one survives.
        events = {r[0] for r in conn.execute("SELECT event_id FROM ingest_events")}
        assert events == {"e-recent-seq"}
    finally:
        conn.close()


def test_retention_zero_still_cleans_silent_search_history_and_shadow(tmp_path, monkeypatch) -> None:
    settings = _settings(tmp_path, monkeypatch)
    db.init_db(settings.db_path)
    shadow_dir = tmp_path / "shadow"
    shadow_dir.mkdir(parents=True, exist_ok=True)
    old_shadow = shadow_dir / "shadow-2020-01-01.jsonl"
    old_shadow.write_text("{}\n", encoding="utf-8")
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "INSERT INTO analyzed_articles(article_id,source,url,title,analyzed_at) "
            "VALUES ('kept-article','s','https://example.invalid/a','t','2000-01-01 00:00:00')"
        )
        conn.execute(
            "INSERT INTO user_search_history(user_id,query,result_count,created_at) "
            "VALUES (1,'very-old-query',1,'2000-01-01T00:00:00Z')"
        )
        conn.execute(
            "INSERT INTO stage_worker_heartbeats(worker_id,mode,started_at,heartbeat_at,"
            "stopped_at,pid,hostname,reaper_at,last_reaped_requeued,last_reaped_failed,"
            " last_error) VALUES ('old-hb','worker','2000-01-01T00:00:00.000Z',"
            "'2000-01-01T00:00:00.000Z',NULL,1,'h','2000-01-01T00:00:00.000Z',0,0,'')"
        )
        conn.commit()
    finally:
        conn.close()
    dry = prune(settings, days=0, dry_run=True)
    assert dry["skipped"] is True
    assert dry["deleted"]["user_search_history"] == 1
    assert dry["extraction_shadow_files_pruned"] == 1
    assert old_shadow.exists()
    real = prune(settings, days=0)
    assert real["skipped"] is True
    assert real["deleted"]["user_search_history"] == 1
    assert real["extraction_shadow_files_pruned"] == 1
    assert not old_shadow.exists()
    conn = db.connect(settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM stage_worker_heartbeats").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM user_search_history").fetchone()[0] == 0
    finally:
        conn.close()


# --- /health exposure split --


def test_health_is_minimal_anonymous_and_details_requires_operator(
    tmp_path, monkeypatch
) -> None:
    settings = _settings(tmp_path, monkeypatch, INSIGHT_API_KEY=SERVICE_KEY)
    _create_user(settings, "healthuser")
    with TestClient(create_app(settings)) as client:
        public = client.get("/health")
        assert public.status_code == 200
        body = public.json()
        assert body == {
            "status": "ok",
            "version": body["version"],
            "llm_enabled": False,
            "news_source_mode": "demo",
            "auth_enabled": True,
        }
        for field in ("llm_metrics", "embedding", "stage_runtime", "llm_kill_switch"):
            assert field not in body

        anon = client.get("/v1/health/details")
        assert anon.status_code == 401
        anon_body = anon.json()
        assert anon_body["error"]["code"] == "unauthorized"

        login = client.post(
            "/v1/auth/login",
            json={"username": "healthuser", "password": TEST_PASSWORD},
        )
        token = login.json()["data"]["token"]
        regular = client.get(
            "/v1/health/details", headers={"Authorization": f"Bearer {token}"}
        )
        assert regular.status_code == 403

        details = client.get("/v1/health/details", headers={"X-API-Key": SERVICE_KEY})
        assert details.status_code == 200
        assert "no-store" in details.headers.get("cache-control", "")
        payload = details.json()
        assert payload["code"] == 0
        data = payload["data"]
        assert data["status"] == "ok"
        assert "llm_metrics" in data and "embedding" in data and "stage_runtime" in data
        assert SERVICE_KEY not in details.text
        assert str(settings.db_path) not in details.text
        assert settings.news_base_url not in details.text


# --- trusted proxy IP / login rate limiting -


def test_resolve_client_ip_only_trusts_configured_proxies() -> None:
    # Default: trust no forwarding headers.
    assert (
        _resolve_client_ip(
            "198.51.100.5",
            {"x-forwarded-for": "203.0.113.9", "x-real-ip": "203.0.113.9"},
            (),
        )
        == "198.51.100.5"
    )
    # Trusted proxy: rightmost untrusted address wins; a spoofed left entry is ignored.
    assert (
        _resolve_client_ip(
            "10.0.0.2",
            {"x-forwarded-for": "198.51.100.99, 203.0.113.9"},
            ("10.0.0.0/8",),
        )
        == "203.0.113.9"
    )
    # Trusted proxy chain: skip trusted peers from the right.
    assert (
        _resolve_client_ip(
            "10.0.0.2",
            {"x-forwarded-for": "203.0.113.9, 10.0.0.3"},
            ("10.0.0.0/8",),
        )
        == "203.0.113.9"
    )
    # X-Real-IP fallback only when the peer is trusted.
    assert (
        _resolve_client_ip(
            "10.0.0.2", {"x-real-ip": "203.0.113.12"}, ("10.0.0.2",)
        )
        == "203.0.113.12"
    )
    # Malformed forwarded chain falls back to X-Real-IP / peer, never a spoofed IP.
    assert (
        _resolve_client_ip(
            "10.0.0.2",
            {"x-forwarded-for": "not-an-ip", "x-real-ip": "203.0.113.13"},
            ("10.0.0.2",),
        )
        == "203.0.113.13"
    )
    assert (
        _resolve_client_ip(
            "10.0.0.2", {"x-forwarded-for": "not-an-ip"}, ("10.0.0.2",)
        )
        == "10.0.0.2"
    )


def test_login_rate_limit_buckets_and_audit_use_real_ip_behind_trusted_proxy(
    tmp_path, monkeypatch
) -> None:
    settings = _settings(tmp_path, monkeypatch, INSIGHT_API_KEY=SERVICE_KEY)
    settings = replace(settings, trusted_proxy_ips=("10.0.0.0/8",))
    _create_user(settings, "proxied")
    monkeypatch.setattr(main_mod, "LOGIN_MAX_FAILURES_PER_IP", 1)
    app = create_app(settings)
    with TestClient(app, client=("10.0.0.2", 50000)) as client:
        h1 = {"X-Forwarded-For": "203.0.113.10"}
        h2 = {"X-Forwarded-For": "203.0.113.11"}
        first = client.post(
            "/v1/auth/login", json={"username": "proxied", "password": "wrong"}, headers=h1
        )
        assert first.status_code == 401
        second = client.post(
            "/v1/auth/login", json={"username": "proxied", "password": "wrong"}, headers=h1
        )
        assert second.status_code == 429
        third = client.post(
            "/v1/auth/login", json={"username": "proxied", "password": "wrong"}, headers=h2
        )
        assert third.status_code == 401
    conn = db.connect(settings.db_path)
    try:
        ips = [
            r[0]
            for r in conn.execute(
                "SELECT ip FROM operation_logs WHERE action='auth.login_failed' ORDER BY id"
            )
        ]
    finally:
        conn.close()
    assert ips == ["203.0.113.10", "203.0.113.11"]
    assert "10.0.0.2" not in ips


def test_untrusted_peer_ignores_spoofed_forwarding_headers_for_bucket_and_audit(
    tmp_path, monkeypatch
) -> None:
    settings = _settings(tmp_path, monkeypatch, INSIGHT_API_KEY=SERVICE_KEY)
    _create_user(settings, "untrusted")
    monkeypatch.setattr(main_mod, "LOGIN_MAX_FAILURES_PER_IP", 1)
    app = create_app(settings)
    with TestClient(app, client=("198.51.100.7", 50000)) as client:
        first = client.post(
            "/v1/auth/login",
            json={"username": "untrusted", "password": "wrong"},
            headers={"X-Forwarded-For": "203.0.113.10", "X-Real-IP": "203.0.113.10"},
        )
        assert first.status_code == 401
        second = client.post(
            "/v1/auth/login",
            json={"username": "untrusted", "password": "wrong"},
            headers={"X-Forwarded-For": "203.0.113.11", "X-Real-IP": "203.0.113.11"},
        )
        assert second.status_code == 429
    conn = db.connect(settings.db_path)
    try:
        ips = [
            r[0]
            for r in conn.execute(
                "SELECT ip FROM operation_logs WHERE action='auth.login_failed' ORDER BY id"
            )
        ]
    finally:
        conn.close()
    assert ips == ["198.51.100.7"]


# --- log canary: raw article ids / URL / token never logged --


def test_sensitive_field_name_helper() -> None:
    for name in ("password", "new_password", "currentPassword", "x-api-key", "access_token", "secret"):
        assert telemetry.is_sensitive_field_name(name), name
    for name in ("username", "limit", "article_id", "category"):
        assert not telemetry.is_sensitive_field_name(name), name


def test_logs_use_article_ref_and_redact_upstream_details(tmp_path, monkeypatch, caplog) -> None:
    canary_id = "RAW-ARTICLE-ID-CANARY-9f3a"
    canary_url = "https://internal.example/api?token=CANARY_URL_TOKEN_7f2b"
    settings = _settings(tmp_path, monkeypatch)
    db.init_db(settings.db_path)

    # db.get_checklist corrupt JSON log uses a pseudonym, not raw article id.
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "INSERT INTO article_checklists(article_id,engine,items_json,generated_at)"
            " VALUES (?,?,?,?)",
            (canary_id, "rules", "{not-json", "2026-01-01T00:00:00Z"),
        )
        conn.commit()
        with caplog.at_level(logging.WARNING, logger="news_insight.db"):
            db.get_checklist(conn, canary_id)
    finally:
        conn.close()
    assert canary_id not in caplog.text
    assert telemetry.pseudonym(canary_id) in caplog.text

    # backfill failure log: no raw article id / exception message / URL token.
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "INSERT INTO analyzed_articles(article_id,source,url,title,body,analyzed_at)"
            " VALUES (?,?,?,?,?,?)",
            (
                canary_id,
                "src",
                "https://example.invalid/a",
                "t",
                "body",
                "2026-01-01 00:00:00",
            ),
        )
        conn.commit()
    finally:
        conn.close()
    monkeypatch.setattr(backfill_industries, "load_industries", lambda _vocab: ({}, [object()]))

    def _boom(*_args, **_kwargs):
        raise RuntimeError(f"upstream failed {canary_url} token CANARY_URL_TOKEN_7f2b")

    monkeypatch.setattr(backfill_industries, "_classify", _boom)
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="news_insight.backfill_industries"):
        result = backfill_industries.backfill_industries(settings, limit=1, workers=1)
    assert result["errors"] == 1
    assert canary_id not in caplog.text
    assert "CANARY_URL_TOKEN_7f2b" not in caplog.text
    assert canary_url not in caplog.text
    assert telemetry.pseudonym(canary_id) in caplog.text

    # news_client fallback/detail failure logs: no raw article id or upstream URL/token.
    client = NewsClient(settings)

    def _fail_list(**_kwargs):
        raise UpstreamError(f"无法连接新闻 API {canary_url}")

    monkeypatch.setattr(client, "_live_list", _fail_list)
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="news_insight.news_client"):
        rows = client.list_articles(1)
    assert rows
    assert "CANARY_URL_TOKEN_7f2b" not in caplog.text
    assert canary_url not in caplog.text

    article = NewsArticle(
        id=canary_id,
        source="src",
        url="https://example.invalid/a",
        title="t",
        published_at=None,
        published_at_utc=None,
        timezone="Asia/Shanghai",
        content=None,
        raw_content=None,
        content_length=0,
        updated_at=None,
    )

    def _fail_detail(_article_id: str):
        raise UpstreamError(f"文章详情 503 内部地址 {canary_url}")

    monkeypatch.setattr(client, "get_article", _fail_detail)
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="news_insight.news_client"):
        hydrated = client.hydrate_bodies([article], "live")
    assert hydrated[0].body_ok is False
    assert canary_id not in caplog.text
    assert "CANARY_URL_TOKEN_7f2b" not in caplog.text
    assert canary_url not in caplog.text
    assert telemetry.pseudonym(canary_id) in caplog.text


def test_proxy_settings_default_empty_and_parse_both_env_names(
    tmp_path, monkeypatch
) -> None:
    settings = _settings(tmp_path, monkeypatch)
    assert settings.trusted_proxy_ips == ()
    monkeypatch.setenv("INSIGHT_TRUSTED_PROXY_IPS", "10.0.0.0/8, 127.0.0.1")
    assert settings_mod.Settings().trusted_proxy_ips == ("10.0.0.0/8", "127.0.0.1")
    monkeypatch.setenv("INSIGHT_TRUSTED_PROXY_IPS", "")
    monkeypatch.setenv("TRUSTED_PROXY_IPS", "172.16.0.2")
    assert settings_mod.Settings().trusted_proxy_ips == ("172.16.0.2",)
