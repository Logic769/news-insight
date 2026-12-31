"""WP10 security/privacy/resource/retention audit tests (offline, temp DB).

These tests are independent of production data and external networks. WP10
audit findings were fixed and the original xfail tests now pass as regression
guards.
"""

from __future__ import annotations

import sqlite3

from fastapi.testclient import TestClient

from app import auth, db, telemetry
from app.html_sanitize import sanitize_body_html
from app.main import create_app
from app.prune import prune
from app.settings import load_settings

SERVICE_KEY = "wp10-service-key-not-real"
USER_PASSWORD = "Abcd1234!"


def _settings(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("INSIGHT_API_KEY", SERVICE_KEY)
    monkeypatch.setenv("INSIGHT_ADMIN_PASSWORD", "")
    return load_settings()


def _seed_old_article(conn: sqlite3.Connection) -> None:
    conn.execute(
        "INSERT INTO analyzed_articles(article_id, source, url, title, analyzed_at) "
        "VALUES ('a-old', 'src', 'https://example.invalid/a', 't', '2000-01-01 00:00:00')"
    )
    conn.execute(
        "INSERT INTO analysis_article_inputs(namespace, article_id, content_hash, hash_version, "
        "source, url, title, body, body_html, created_at, updated_at) "
        "VALUES ('news', 'a-old', 'sha256:old', 'news-analysis-input-v1', 'src', "
        "'https://example.invalid/a', 't', 'private body text', '<p>private</p>', "
        "'2000-01-01T00:00:00Z', '2000-01-01T00:00:00Z')"
    )
    conn.execute(
        "INSERT INTO ingest_events(event_id, namespace, article_id, content_hash, hash_version, "
        "payload_version, received_at, status) VALUES ('e-old', 'news', 'a-old', "
        "'sha256:old', 'news-analysis-input-v1', 1, '2000-01-01T00:00:00Z', 'accepted')"
    )
    conn.execute(
        "INSERT INTO analysis_stage_runs(stage_key, namespace, article_id, content_hash, hash_version, "
        "stage, stage_version, analysis_version, stage_input_hash, status, updated_at) "
        "VALUES ('k-old', 'news', 'a-old', 'sha256:old', 'news-analysis-input-v1', "
        "'normalize', 'v1', 'av1', 'h1', 'succeeded', '2000-01-01T00:00:00Z')"
    )
    conn.execute(
        "INSERT INTO analysis_stage_results(stage_key, result_json, created_at) "
        "VALUES ('k-old', '{}', '2000-01-01T00:00:00Z')"
    )
    conn.execute(
        "INSERT INTO operation_logs(user_id, username, action, target, detail, ip, created_at) "
        "VALUES (NULL, 'u', 'auth.login_failed', '', 'x', '127.0.0.1', '2000-01-01T00:00:00Z')"
    )
    conn.execute(
        "INSERT INTO sessions(token_hash, user_id, created_at, expires_at) "
        "VALUES ('expired-token-hash', 1, '2000-01-01T00:00:00Z', '2000-01-02T00:00:00Z')"
    )
    conn.commit()


# --- redaction -------------------------------------------------------------


def test_redact_text_redacts_simple_credentials() -> None:
    out = telemetry.redact_text(
        "x-api-key=abc123 api_key=def456 sk-abcdef1234567890"
    )
    for secret in ("abc123", "def456", "sk-abcdef1234567890"):
        assert secret not in out


def test_redact_text_redacts_authorization_bearer_token() -> None:
    token = "eyJhbGciOiJIUzI1NiJ9.ZmFrZS1wYXlsb2FkLmZha2U"
    out = telemetry.redact_text(f"Authorization: Bearer {token}")
    assert token not in out


def test_redact_text_redacts_quoted_secret_with_space() -> None:
    out = telemetry.redact_text('password="correct horse battery"')
    assert "horse" not in out


# --- HTML sanitizer --------------------------------------------------------


def test_html_sanitizer_strips_active_content() -> None:
    out = sanitize_body_html(
        '<script>alert(1)</script><img src="https://e.invalid/x.png" onerror="alert(1)">'
        '<a href="javascript:alert(1)">x</a><svg onload="alert(1)"></svg>'
    )
    assert "<script" not in out
    assert "onerror" not in out
    assert "javascript:" not in out
    assert "<svg" not in out


def test_html_sanitizer_strips_control_chars_from_url_attributes() -> None:
    out = sanitize_body_html('<a href="java\x00script:alert(1)">x</a>')
    assert "\x00" not in out


# --- retention / prune -----------------------------------------------------


def test_prune_cleans_wp2_and_wp7_tables(tmp_path, monkeypatch) -> None:
    settings = _settings(tmp_path, monkeypatch)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _seed_old_article(conn)
        conn.execute(
            "INSERT INTO llm_attempts(created_at, stage, status) VALUES ('2000-01-01 00:00:00', 'classify', 'error')"
        )
        conn.execute(
            "INSERT INTO llm_stage_events(created_at, stage, status) VALUES ('2000-01-01 00:00:00', 'classify', 'error')"
        )
        conn.execute(
            "INSERT INTO stage_cache_events(created_at, event) VALUES ('2000-01-01 00:00:00', 'hit')"
        )
        conn.execute(
            "INSERT INTO stage_cache(cache_key, content_hash, stage, stage_version, result_json, result_hash, created_at, updated_at) "
            "VALUES ('ck-old', 'sha256:old', 'classify', 'v1', '{}', 'rh', '2000-01-01T00:00:00Z', '2000-01-01T00:00:00Z')"
        )
        conn.execute(
            "INSERT INTO stage_cache_articles(cache_key, article_id, linked_at) VALUES ('ck-old', 'a-old', '2000-01-01T00:00:00Z')"
        )
        conn.execute(
            "INSERT INTO near_duplicate_hints(article_id, candidate_article_id, distance, similarity, detected_at) "
            "VALUES ('a-old', 'a-other', 1, 0.9, '2000-01-01T00:00:00Z')"
        )
        conn.commit()
    finally:
        conn.close()
    result = prune(settings, days=90)
    conn = db.connect(settings.db_path)
    try:
        for table in ("analyzed_articles", "llm_attempts", "llm_stage_events", "stage_cache_events", "stage_cache", "stage_cache_articles", "near_duplicate_hints"):
            assert conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0, table
    finally:
        conn.close()
    assert result["deleted"]["analyzed_articles"] == 1


def test_prune_deletes_article_input_snapshots(tmp_path, monkeypatch) -> None:
    settings = _settings(tmp_path, monkeypatch)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _seed_old_article(conn)
    finally:
        conn.close()
    prune(settings, days=90)
    conn = db.connect(settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM analysis_article_inputs WHERE article_id = 'a-old'").fetchone()[0] == 0
    finally:
        conn.close()


def test_prune_deletes_wp3_wp4_stage_metadata(tmp_path, monkeypatch) -> None:
    settings = _settings(tmp_path, monkeypatch)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _seed_old_article(conn)
    finally:
        conn.close()
    prune(settings, days=90)
    conn = db.connect(settings.db_path)
    try:
        for table in ("ingest_events", "analysis_stage_runs", "analysis_stage_results"):
            assert conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0, table
    finally:
        conn.close()


def test_prune_deletes_old_audit_logs_and_expired_sessions(tmp_path, monkeypatch) -> None:
    settings = _settings(tmp_path, monkeypatch)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _seed_old_article(conn)
    finally:
        conn.close()
    prune(settings, days=90)
    conn = db.connect(settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM operation_logs").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM sessions").fetchone()[0] == 0
    finally:
        conn.close()


# --- API authorization / resource limits ----------------------------------


def _make_client(settings):
    app = create_app(settings)
    return TestClient(app)


def _create_regular_user(settings) -> str:
    conn = db.connect(settings.db_path)
    try:
        auth.create_user(conn, username="regular", password=USER_PASSWORD, role="user")
    finally:
        conn.close()
    return "regular"


def test_jobs_list_requires_operator(tmp_path, monkeypatch) -> None:
    settings = _settings(tmp_path, monkeypatch)
    with _make_client(settings) as client:
        _create_regular_user(settings)
        login = client.post("/v1/auth/login", json={"username": "regular", "password": USER_PASSWORD})
        assert login.status_code == 200
        token = login.json()["data"]["token"]
        resp = client.get("/v1/jobs", headers={"Authorization": f"Bearer {token}"})
        assert resp.status_code == 403


def test_invalid_bearer_does_not_escalate_to_service_key(tmp_path, monkeypatch) -> None:
    settings = _settings(tmp_path, monkeypatch)
    with _make_client(settings) as client:
        resp = client.get(
            "/v1/admin/users",
            headers={"Authorization": "Bearer invalid-token", "X-API-Key": SERVICE_KEY},
        )
        assert resp.status_code in (401, 403)


def test_admin_requires_credentials(tmp_path, monkeypatch) -> None:
    settings = _settings(tmp_path, monkeypatch)
    with _make_client(settings) as client:
        resp = client.get("/v1/admin/users")
        assert resp.status_code == 401


def test_login_rejects_oversized_body_with_413(tmp_path, monkeypatch) -> None:
    settings = _settings(tmp_path, monkeypatch)
    with _make_client(settings) as client:
        body = b'{"username":"' + b"a" * (9 * 1024 * 1024) + b'","password":"x"}'
        resp = client.post("/v1/auth/login", content=body, headers={"content-type": "application/json"})
        assert resp.status_code == 413


def test_health_does_not_echo_internal_settings(tmp_path, monkeypatch) -> None:
    settings = _settings(tmp_path, monkeypatch)
    with _make_client(settings) as client:
        resp = client.get("/health")
        assert resp.status_code == 200
        body = resp.text
        assert SERVICE_KEY not in body
        assert str(settings.db_path) not in body
        assert settings.news_base_url not in body


# --- WP10 fix regressions --------------------------------------------------------------


def _seed_retention_matrix(conn: sqlite3.Connection) -> int:
    conn.execute(
        "INSERT INTO analyzed_articles(article_id, source, url, title, analyzed_at,"
        " content_hash, hash_version, analysis_state)"
        " VALUES ('a-cur', 'src', 'https://example.invalid/cur', 't',"
        " '2999-01-01 00:00:00', 'sha256:cur', 'news-analysis-input-v1', 'complete')"
    )
    for namespace, article_id, content_hash, updated in (
        ("news", "a-cur", "sha256:cur", "2000-01-01T00:00:00Z"),
        ("news", "a-cur", "sha256:oldgen", "2000-01-01T00:00:00Z"),
        ("news", "a-active", "sha256:active", "2000-01-01T00:00:00Z"),
        ("news", "a-old", "sha256:old", "2000-01-01T00:00:00Z"),
    ):
        conn.execute(
            "INSERT INTO analysis_article_inputs(namespace, article_id, content_hash,"
            " hash_version, title, body, created_at, updated_at)"
            " VALUES (?, ?, ?, 'news-analysis-input-v1', 't', 'body', ?, ?)",
            (namespace, article_id, content_hash, updated, updated),
        )
    active_run = conn.execute(
        "INSERT INTO analysis_runs(run_uid, trigger, status, created_at, updated_at)"
        " VALUES ('run-active', 'test', 'succeeded', '2000-01-01T00:00:00Z', '2000-01-01T00:00:00Z')"
    ).lastrowid
    conn.execute(
        "INSERT INTO analysis_runs(run_uid, trigger, status, created_at, updated_at)"
        " VALUES ('run-free', 'test', 'succeeded', '2000-01-01T00:00:00Z', '2000-01-01T00:00:00Z')"
    )
    for stage_key, article_id, content_hash, status, run_id in (
        ("k-active", "a-active", "sha256:active", "retryable", active_run),
        ("k-old", "a-old", "sha256:old", "succeeded", None),
        ("k-oldgen", "a-cur", "sha256:oldgen", "succeeded", None),
    ):
        conn.execute(
            "INSERT INTO analysis_stage_runs(stage_key, namespace, article_id, content_hash,"
            " hash_version, stage, stage_version, analysis_version, stage_input_hash,"
            " status, analysis_run_id, created_at, updated_at)"
            " VALUES (?, 'news', ?, ?, 'news-analysis-input-v1', 'normalize', 'v1', 'av1',"
            " 'h1', ?, ?, '2000-01-01T00:00:00Z', '2000-01-01T00:00:00Z')",
            (stage_key, article_id, content_hash, status, run_id),
        )
        conn.execute(
            "INSERT INTO analysis_stage_results(stage_key, result_json, created_at)"
            " VALUES (?, '{}', '2000-01-01T00:00:00Z')",
            (stage_key,),
        )
    for event_id, article_id, content_hash in (
        ("e-active", "a-active", "sha256:active"),
        ("e-cur", "a-cur", "sha256:cur"),
        ("e-old", "a-old", "sha256:old"),
        ("e-free", "a-free", "sha256:free"),
    ):
        conn.execute(
            "INSERT INTO ingest_events(event_id, namespace, article_id, content_hash,"
            " hash_version, payload_version, received_at, status)"
            " VALUES (?, 'news', ?, ?, 'news-analysis-input-v1', 1,"
            " '2000-01-01T00:00:00Z', 'accepted')",
            (event_id, article_id, content_hash),
        )
    conn.execute(
        "INSERT INTO operation_logs(user_id, username, action, target, detail, ip, created_at)"
        " VALUES (NULL, 'u', 'auth.login', '', 'x', '127.0.0.1', '2000-01-01T00:00:00Z')"
    )
    conn.execute(
        "INSERT INTO sessions(token_hash, user_id, created_at, expires_at)"
        " VALUES ('expired', 1, '2000-01-01T00:00:00Z', '2000-01-02T00:00:00Z')"
    )
    conn.execute(
        "INSERT INTO sessions(token_hash, user_id, created_at, expires_at)"
        " VALUES ('live', 1, '2999-01-01T00:00:00Z', '2999-01-02T00:00:00Z')"
    )
    conn.commit()
    return int(active_run)


def test_prune_keeps_active_stages_and_current_projection(tmp_path, monkeypatch) -> None:
    settings = _settings(tmp_path, monkeypatch)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        active_run = _seed_retention_matrix(conn)
    finally:
        conn.close()
    dry = prune(settings, days=90, dry_run=True)
    result = prune(settings, days=90)
    for key in (
        "analysis_article_inputs",
        "analysis_stage_runs",
        "analysis_stage_results",
        "ingest_events",
        "analysis_runs",
        "operation_logs",
        "sessions",
    ):
        assert result["deleted"][key] == dry["deleted"][key], key
    assert result["deleted"]["analysis_article_inputs"] == 2
    assert result["deleted"]["analysis_stage_runs"] == 2
    assert result["deleted"]["analysis_stage_results"] == 2
    assert result["deleted"]["ingest_events"] == 2
    assert result["deleted"]["analysis_runs"] == 1
    assert result["deleted"]["operation_logs"] == 1
    assert result["deleted"]["sessions"] == 1
    conn = db.connect(settings.db_path)
    try:
        inputs = {
            (r["article_id"], r["content_hash"])
            for r in conn.execute(
                "SELECT article_id, content_hash FROM analysis_article_inputs"
            )
        }
        assert inputs == {("a-cur", "sha256:cur"), ("a-active", "sha256:active")}
        assert [
            r[0]
            for r in conn.execute(
                "SELECT stage_key FROM analysis_stage_runs ORDER BY stage_key"
            )
        ] == ["k-active"]
        assert [
            r[0]
            for r in conn.execute(
                "SELECT stage_key FROM analysis_stage_results ORDER BY stage_key"
            )
        ] == ["k-active"]
        events = {r[0] for r in conn.execute("SELECT event_id FROM ingest_events")}
        assert events == {"e-active", "e-cur"}
        assert [
            r[0] for r in conn.execute("SELECT id FROM analysis_runs")
        ] == [active_run]
        assert conn.execute("SELECT COUNT(*) FROM operation_logs").fetchone()[0] == 0
        assert [
            r[0] for r in conn.execute("SELECT token_hash FROM sessions")
        ] == ["live"]
    finally:
        conn.close()


def test_wrong_api_key_and_invalid_bearer_are_rejected(tmp_path, monkeypatch) -> None:
    settings = _settings(tmp_path, monkeypatch)
    with _make_client(settings) as client:
        assert client.get("/v1/admin/users", headers={"X-API-Key": "wrong-key"}).status_code == 401
        assert (
            client.get(
                "/v1/admin/users", headers={"Authorization": "Bearer not-a-real-token"}
            ).status_code
            == 401
        )
        # Even with a valid service key, a bad Authorization header must not be
        # silently downgraded/reinterpreted as the service principal.
        assert (
            client.get(
                "/v1/admin/users",
                headers={
                    "Authorization": "Bearer not-a-real-token",
                    "X-API-Key": SERVICE_KEY,
                },
            ).status_code
            == 401
        )
        assert client.get("/v1/admin/users", headers={"X-API-Key": SERVICE_KEY}).status_code == 200
        assert (
            client.get(
                "/v1/admin/users", headers={"Authorization": f"Bearer {SERVICE_KEY}"}
            ).status_code
            == 200
        )


def test_regular_user_cannot_access_admin_service_or_jobs(tmp_path, monkeypatch) -> None:
    settings = _settings(tmp_path, monkeypatch)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        auth.create_user(conn, username="regular", password=USER_PASSWORD, role="user")
        auth.create_user(conn, username="boss", password=USER_PASSWORD, role="admin")
    finally:
        conn.close()
    with _make_client(settings) as client:
        regular = client.post(
            "/v1/auth/login", json={"username": "regular", "password": USER_PASSWORD}
        ).json()["data"]["token"]
        boss = client.post(
            "/v1/auth/login", json={"username": "boss", "password": USER_PASSWORD}
        ).json()["data"]["token"]
        regular_headers = {"Authorization": f"Bearer {regular}"}
        admin_headers = {"Authorization": f"Bearer {boss}"}
        assert client.get("/v1/admin/users", headers=regular_headers).status_code == 403
        assert client.get("/v1/jobs", headers=regular_headers).status_code == 403
        assert client.get("/v1/jobs/missing", headers=regular_headers).status_code == 403
        assert (
            client.post("/v1/ingest/articles", json={"events": []}, headers=regular_headers).status_code
            == 403
        )
        assert (
            client.post("/v1/ingest/articles", json={"events": []}, headers=admin_headers).status_code
            == 403
        )
        assert client.get("/v1/admin/users", headers=admin_headers).status_code == 200
        assert client.get("/v1/jobs", headers=admin_headers).status_code == 200
        assert client.get("/v1/jobs/missing", headers=admin_headers).status_code == 404


def test_health_caches_llm_metrics(tmp_path, monkeypatch) -> None:
    settings = _settings(tmp_path, monkeypatch)
    calls: list[int] = []
    original = telemetry.collect_llm_stats

    def counting(*args, **kwargs):
        calls.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(telemetry, "collect_llm_stats", counting)
    with _make_client(settings) as client:
        assert client.get("/health").status_code == 200
        assert calls == []
        headers = {"X-API-Key": SERVICE_KEY}
        assert client.get("/v1/health/details", headers=headers).status_code == 200
        assert client.get("/v1/health/details", headers=headers).status_code == 200
    assert len(calls) == 1


# --- WP10 review-fix regressions -----------------------------------


def test_redact_text_redacts_quoted_dict_json_and_parameterized_headers() -> None:
    canaries = [
        "CANARY_A1",
        "CANARY_B2",
        "CANARY_C3",
        "CANARY_D4",
        "CANARY_E5",
        "CANARY_F6",
        "CANARY_H8",
        "CANARY_J0",
        "CANARY_PROXY_1",
    ]
    samples = [
        '{"api_key": "CANARY_A1"}',
        '{"password": "CANARY_B2"}',
        '{"X-API-Key": "CANARY_C3"}',
        "{'api_key': 'CANARY_D4'}",
        "{'password': 'CANARY_E5'}",
        "{'password': 'CANARY_F6 with spaces'}",
        "{'Proxy-Authorization': 'CANARY_PROXY_1'}",
        'Authorization: Bearer "u", response="CANARY_J0", nonce="abc"',
    ]
    for sample in samples:
        out = telemetry.redact_text(sample)
        for canary in canaries:
            assert canary not in out, (sample, out)


def test_html_sanitizer_rejects_control_chars_in_fragment_url() -> None:
    out = sanitize_body_html('<a href="#\x00x">x</a>')
    assert "\x00" not in out
    out2 = sanitize_body_html('<a href="#\x0cx">x</a>')
    assert "\x0c" not in out2


def _chunked_chunks(total_bytes: int, chunk_size: int = 64 * 1024):
    remaining = total_bytes
    while remaining > 0:
        size = min(chunk_size, remaining)
        yield b"a" * size
        remaining -= size


def test_chunked_oversized_login_and_ingest_return_413_envelope(tmp_path, monkeypatch) -> None:
    settings = _settings(tmp_path, monkeypatch)
    with _make_client(settings) as client:
        login = client.post(
            "/v1/auth/login",
            content=_chunked_chunks(9 * 1024 * 1024),
            headers={"content-type": "application/json"},
        )
        assert login.status_code == 413
        assert login.json()["code"] == 41301
        ingest = client.post(
            "/v1/ingest/articles",
            content=_chunked_chunks(9 * 1024 * 1024),
            headers={"content-type": "application/json", "X-API-Key": SERVICE_KEY},
        )
        assert ingest.status_code == 413
        assert ingest.json()["code"] == 41301


def test_body_limit_allows_exactly_8mib_and_rejects_content_length_above(tmp_path, monkeypatch) -> None:
    settings = _settings(tmp_path, monkeypatch)
    exact = 8 * 1024 * 1024
    with _make_client(settings) as client:
        boundary = client.post(
            "/v1/auth/login",
            content=b"a" * exact,
            headers={"content-type": "application/json"},
        )
        assert boundary.status_code != 413
        chunked_boundary = client.post(
            "/v1/auth/login",
            content=_chunked_chunks(exact),
            headers={"content-type": "application/json"},
        )
        assert chunked_boundary.status_code != 413
        over = client.post(
            "/v1/auth/login",
            content=b"a" * (exact + 1),
            headers={"content-type": "application/json"},
        )
        assert over.status_code == 413


def test_non_ascii_service_key_does_not_500(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("INSIGHT_API_KEY", "clé-服务-key")
    monkeypatch.setenv("INSIGHT_ADMIN_PASSWORD", "")
    settings = load_settings()
    with _make_client(settings) as client:
        resp = client.get("/v1/admin/users", headers={"X-API-Key": "ascii-wrong"})
        assert resp.status_code == 401
