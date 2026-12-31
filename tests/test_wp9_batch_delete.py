"""WP9 批量收藏删除：单事务、逐项结果、幂等重放/冲突/TTL、权限隔离、回滚。"""

from __future__ import annotations

import sqlite3

import pytest
from fastapi.testclient import TestClient

import app.main as main_mod
from app import accounts, auth, db
from app.main import create_app
from app.prune import prune
from app.settings import load_settings

PASSWORD = "Aa1!aaaa"


@pytest.fixture()
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("INSIGHT_API_KEY", "secret")
    monkeypatch.setenv("INSIGHT_ADMIN_PASSWORD", "")
    for name in (
        "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY",
        "http_proxy", "https_proxy", "all_proxy", "no_proxy",
    ):
        monkeypatch.delenv(name, raising=False)
    app = create_app(load_settings())
    with TestClient(app) as c:
        yield c


def _user_headers(client, username):
    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        existing = accounts.get_user_by_username(conn, username, include_secret=False)
        if existing is None:
            auth.create_user(
                conn,
                username=username,
                password=PASSWORD,
                display_name=username,
                department="测试部",
                role="user",
            )
    finally:
        conn.close()
    resp = client.post("/v1/auth/login", json={"username": username, "password": PASSWORD})
    assert resp.status_code == 200, resp.text
    return {"Authorization": f"Bearer {resp.json()['data']['token']}"}


def _seed_articles(client):
    assert client.post("/v1/analyze", params={"limit": 4}, headers={"X-API-Key": "secret"}).status_code == 200
    rows = client.get(
        "/v1/articles", params={"limit": 4}, headers={"X-API-Key": "secret"}
    ).json()["data"]
    assert len(rows) == 4
    return [row["article_id"] for row in rows]


def _add_favorite(client, headers, article_id):
    resp = client.post("/v1/me/favorites", json={"article_id": article_id}, headers=headers)
    assert resp.status_code == 200, resp.text


def _assert_error(resp, *, status, code, machine, retryable, retry_after=None):
    assert resp.status_code == status, resp.text
    body = resp.json()
    assert body["code"] == code
    assert body["data"] is None
    assert body["error"]["code"] == machine
    assert body["error"]["status"] == status
    assert body["error"]["retryable"] is retryable
    if retry_after is None:
        assert "Retry-After" not in resp.headers
        assert "retry_after_seconds" not in body["error"]
    else:
        assert body["error"]["retry_after_seconds"] == retry_after
        assert body["error"]["retry_after_at"].endswith("Z")
        assert resp.headers.get("Retry-After") == str(retry_after)
    return body


def test_batch_delete_mixed_results_isolation_and_audit(client):
    ids = _seed_articles(client)
    alice = _user_headers(client, "alice")
    bob = _user_headers(client, "bob")
    _add_favorite(client, alice, ids[0])
    _add_favorite(client, alice, ids[1])
    _add_favorite(client, bob, ids[2])

    payload = {"article_ids": [ids[0], ids[1], ids[2], ids[0], "not a valid id!!"]}
    resp = client.post("/v1/me/favorites/batch-delete", json=payload, headers=alice)
    assert resp.status_code == 200, resp.text
    assert "Idempotent-Replayed" not in resp.headers
    body = resp.json()
    assert body["code"] == 0 and body["msg"] == "ok"
    data = body["data"]
    assert data["requested_count"] == 5
    assert data["unique_count"] == 4
    assert data["removed_count"] == 2
    assert data["not_removed_count"] == 2
    assert data["failed_count"] == 0
    assert data["favorite_total"] == 0
    assert data["idempotent_replay"] is False
    assert body["meta"] == {"favorite_total": 0, "count": 4}
    results = data["results"]
    assert [item["article_id"] for item in results] == [ids[0], ids[1], ids[2], "not a valid id!!"]
    assert [item["status"] for item in results] == [
        "removed", "removed", "already_absent", "invalid"
    ]
    assert [item["removed"] for item in results] == [True, True, False, False]
    assert [item["removed_count"] for item in results] == [1, 1, 0, 0]
    assert results[0]["code"] is None and results[0]["retryable"] is False
    assert results[2]["code"] == "not_favorited"
    assert results[3]["code"] == "invalid_article_id"
    assert sum(item["removed_count"] for item in results) == data["removed_count"]

    # 不能泄露/影响其他用户的收藏
    bob_fav = client.get("/v1/me/favorites", headers=bob).json()
    assert bob_fav["meta"]["total"] == 1
    assert bob_fav["data"][0]["article_id"] == ids[2]

    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        logs = conn.execute(
            "SELECT action, target, detail FROM operation_logs WHERE action = 'favorite.batch_remove'"
        ).fetchall()
        assert len(logs) == 1
        assert logs[0]["target"] == "count=2"
        assert ids[0] not in logs[0]["detail"] and ids[1] not in logs[0]["detail"]
    finally:
        conn.close()

    # 无 key 重复请求：自然幂等，全部 already_absent/invalid，不再变更
    again = client.post("/v1/me/favorites/batch-delete", json=payload, headers=alice)
    assert again.status_code == 200
    adata = again.json()["data"]
    assert adata["removed_count"] == 0
    assert adata["not_removed_count"] == 4
    assert [item["status"] for item in adata["results"]] == [
        "already_absent", "already_absent", "already_absent", "invalid"
    ]
    assert all(item["removed"] is False for item in adata["results"])


def test_batch_delete_validation_and_max_batch(client):
    headers = _user_headers(client, "validator")
    empty = client.post(
        "/v1/me/favorites/batch-delete", json={"article_ids": []}, headers=headers
    )
    body = _assert_error(
        empty, status=422, code=42201, machine="validation_error", retryable=False
    )
    assert body["details"]
    missing = client.post("/v1/me/favorites/batch-delete", json={}, headers=headers)
    _assert_error(
        missing, status=422, code=42201, machine="validation_error", retryable=False
    )
    not_list = client.post(
        "/v1/me/favorites/batch-delete", json={"article_ids": "abc"}, headers=headers
    )
    _assert_error(
        not_list, status=422, code=42201, machine="validation_error", retryable=False
    )
    too_many = client.post(
        "/v1/me/favorites/batch-delete",
        json={"article_ids": [f"id-{i:03d}" for i in range(101)]},
        headers=headers,
    )
    body = _assert_error(
        too_many, status=422, code=42203, machine="batch_too_large", retryable=False
    )
    assert body["details"] == {"max_batch": 100, "requested": 101}
    assert body["error"]["details"] == {"max_batch": 100, "requested": 101}

    max_ok = client.post(
        "/v1/me/favorites/batch-delete",
        json={"article_ids": [f"id-{i:03d}" for i in range(100)]},
        headers=headers,
    )
    assert max_ok.status_code == 200, max_ok.text
    mdata = max_ok.json()["data"]
    assert mdata["requested_count"] == 100
    assert mdata["unique_count"] == 100
    assert mdata["removed_count"] == 0
    assert mdata["not_removed_count"] == 100
    assert mdata["favorite_total"] == 0


def test_batch_delete_requires_login_and_owner_isolation(client):
    ids = _seed_articles(client)
    alice = _user_headers(client, "alice")
    bob = _user_headers(client, "bob")
    _add_favorite(client, bob, ids[0])

    anonymous = client.post(
        "/v1/me/favorites/batch-delete", json={"article_ids": [ids[0]]}
    )
    _assert_error(
        anonymous, status=401, code=40101, machine="unauthorized", retryable=False
    )
    service = client.post(
        "/v1/me/favorites/batch-delete",
        json={"article_ids": [ids[0]]},
        headers={"X-API-Key": "secret"},
    )
    _assert_error(
        service, status=401, code=40101, machine="unauthorized", retryable=False
    )

    # Alice 传 Bob 的收藏 ID：不删除且不泄露该收藏存在
    resp = client.post(
        "/v1/me/favorites/batch-delete",
        json={"article_ids": [ids[0]]},
        headers=alice,
    )
    assert resp.status_code == 200
    data = resp.json()["data"]
    assert data["removed_count"] == 0
    assert data["favorite_total"] == 0
    assert data["results"][0]["status"] == "already_absent"
    assert data["results"][0]["code"] == "not_favorited"
    bob_fav = client.get("/v1/me/favorites", headers=bob).json()
    assert bob_fav["meta"]["total"] == 1
    assert bob_fav["data"][0]["article_id"] == ids[0]


def test_batch_delete_idempotency_replay_conflict_and_ttl(client):
    ids = _seed_articles(client)
    headers = _user_headers(client, "alice")
    _add_favorite(client, headers, ids[0])
    _add_favorite(client, headers, ids[1])
    idem = {**headers, "Idempotency-Key": "batch-key-00000001"}
    body = {"article_ids": [ids[0], "not a valid id!!", ids[0]]}
    first = client.post("/v1/me/favorites/batch-delete", json=body, headers=idem)
    assert first.status_code == 200, first.text
    first_data = first.json()["data"]
    assert first_data["removed_count"] == 1
    assert first_data["idempotent_replay"] is False
    assert first_data["favorite_total"] == 1

    replay = client.post("/v1/me/favorites/batch-delete", json=body, headers=idem)
    assert replay.status_code == 200
    assert replay.headers.get("Idempotent-Replayed") == "true"
    replay_data = replay.json()["data"]
    assert replay_data["idempotent_replay"] is True
    assert replay_data["removed_count"] == first_data["removed_count"]
    assert replay_data["results"] == first_data["results"]
    assert replay_data["favorite_total"] == first_data["favorite_total"]

    conflict = client.post(
        "/v1/me/favorites/batch-delete",
        json={"article_ids": [ids[1]]},
        headers=idem,
    )
    _assert_error(
        conflict, status=409, code=40904, machine="idempotency_key_conflict", retryable=False
    )
    # 冲突不执行第二次删除：ids[1] 仍在收藏里
    current = client.get("/v1/me/favorites", headers=headers).json()
    assert [row["article_id"] for row in current["data"]] == [ids[1]]

    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        conn.execute("UPDATE idempotency_keys SET expires_at = '2000-01-01T00:00:00.000Z'")
        conn.commit()
    finally:
        conn.close()
    # 过期后同 key 可重新执行（按新 body）
    after_expiry = client.post(
        "/v1/me/favorites/batch-delete",
        json={"article_ids": [ids[1]]},
        headers=idem,
    )
    assert after_expiry.status_code == 200
    assert "Idempotent-Replayed" not in after_expiry.headers
    adata = after_expiry.json()["data"]
    assert adata["idempotent_replay"] is False
    assert adata["removed_count"] == 1
    assert adata["favorite_total"] == 0


def test_batch_delete_same_key_isolated_between_users(client):
    ids = _seed_articles(client)
    alice = _user_headers(client, "alice")
    bob = _user_headers(client, "bob")
    _add_favorite(client, alice, ids[0])
    _add_favorite(client, bob, ids[1])
    key = "shared-key-0000001"
    ra = client.post(
        "/v1/me/favorites/batch-delete",
        json={"article_ids": [ids[0]]},
        headers={**alice, "Idempotency-Key": key},
    )
    rb = client.post(
        "/v1/me/favorites/batch-delete",
        json={"article_ids": [ids[1]]},
        headers={**bob, "Idempotency-Key": key},
    )
    assert ra.status_code == 200 and rb.status_code == 200
    assert "Idempotent-Replayed" not in ra.headers
    assert "Idempotent-Replayed" not in rb.headers
    assert ra.json()["data"]["removed_count"] == 1
    assert rb.json()["data"]["removed_count"] == 1
    assert client.get("/v1/me/favorites", headers=alice).json()["meta"]["total"] == 0
    assert client.get("/v1/me/favorites", headers=bob).json()["meta"]["total"] == 0


def test_batch_delete_busy_503_rolls_back_and_retry_same_key(client, monkeypatch):
    ids = _seed_articles(client)
    headers = _user_headers(client, "alice")
    _add_favorite(client, headers, ids[0])
    _add_favorite(client, headers, ids[1])
    monkeypatch.setattr(main_mod, "_WRITE_BUSY_TIMEOUT_MS", 120)
    settings = client.app.state.settings
    lock_conn = sqlite3.connect(str(settings.db_path), isolation_level=None)
    lock_conn.execute("PRAGMA busy_timeout=1000")
    lock_conn.execute("BEGIN IMMEDIATE")
    key = "busy-key-00000001"
    idem = {**headers, "Idempotency-Key": key}
    try:
        resp = client.post(
            "/v1/me/favorites/batch-delete",
            json={"article_ids": [ids[0], ids[1]]},
            headers=idem,
        )
        _assert_error(
            resp, status=503, code=50301, machine="db_busy", retryable=True, retry_after=1
        )
        assert "results" not in resp.text
    finally:
        lock_conn.rollback()
        lock_conn.close()

    still = client.get("/v1/me/favorites", headers=headers).json()
    assert still["meta"]["total"] == 2
    conn = db.connect(settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM idempotency_keys").fetchone()[0] == 0
    finally:
        conn.close()

    retry = client.post(
        "/v1/me/favorites/batch-delete",
        json={"article_ids": [ids[0], ids[1]]},
        headers=idem,
    )
    assert retry.status_code == 200
    assert "Idempotent-Replayed" not in retry.headers
    assert retry.json()["data"]["removed_count"] == 2


def test_batch_delete_readonly_and_audit_failure_rollback(client, monkeypatch):
    ids = _seed_articles(client)
    headers = _user_headers(client, "alice")
    _add_favorite(client, headers, ids[0])
    _add_favorite(client, headers, ids[1])

    original_delete = accounts.delete_favorites

    def readonly(*args, **kwargs):
        raise sqlite3.OperationalError("attempt to write a readonly database")

    monkeypatch.setattr(accounts, "delete_favorites", readonly)
    resp = client.post(
        "/v1/me/favorites/batch-delete",
        json={"article_ids": [ids[0], ids[1]]},
        headers=headers,
    )
    _assert_error(
        resp, status=503, code=50301, machine="db_readonly", retryable=False, retry_after=60
    )
    assert client.get("/v1/me/favorites", headers=headers).json()["meta"]["total"] == 2

    monkeypatch.setattr(accounts, "delete_favorites", original_delete)

    def audit_busy(*args, **kwargs):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(accounts, "log_operation", audit_busy)
    key = "audit-key-0000001"
    idem = {**headers, "Idempotency-Key": key}
    resp = client.post(
        "/v1/me/favorites/batch-delete",
        json={"article_ids": [ids[0], ids[1]]},
        headers=idem,
    )
    _assert_error(
        resp, status=503, code=50301, machine="db_busy", retryable=True, retry_after=1
    )
    # 删除后审计失败也必须整批回滚
    assert client.get("/v1/me/favorites", headers=headers).json()["meta"]["total"] == 2
    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM idempotency_keys").fetchone()[0] == 0
    finally:
        conn.close()


def test_prune_cleans_expired_idempotency_keys(client):
    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        now_future = "2999-01-01T00:00:00.000Z"
        expired = "2000-01-01T00:00:00.000Z"
        conn.execute(
            "INSERT INTO idempotency_keys (actor_key, method, route, key_hash, request_hash,"
            " status_code, response_json, response_headers_json, created_at, expires_at)"
            " VALUES ('anon','POST','/v1/x','kh-old','rh',200,'{}',NULL,?,?)",
            (expired, expired),
        )
        conn.execute(
            "INSERT INTO idempotency_keys (actor_key, method, route, key_hash, request_hash,"
            " status_code, response_json, response_headers_json, created_at, expires_at)"
            " VALUES ('anon','POST','/v1/x','kh-live','rh',200,'{}',NULL,?,?)",
            (now_future, now_future),
        )
        conn.commit()
    finally:
        conn.close()
    result = prune(settings, days=90)
    assert result["idempotency_keys_pruned"] == 1
    conn = db.connect(settings.db_path)
    try:
        remaining = [r[0] for r in conn.execute("SELECT key_hash FROM idempotency_keys").fetchall()]
        assert remaining == ["kh-live"]
    finally:
        conn.close()


def test_prune_zero_retention_still_cleans_expired_idempotency_keys(client):
    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        for key_hash, expires in (
            ("kh-expired-0", "2000-01-01T00:00:00.000Z"),
            ("kh-live-0", "2999-01-01T00:00:00.000Z"),
        ):
            conn.execute(
                "INSERT INTO idempotency_keys (actor_key, method, route, key_hash,"
                " request_hash, status_code, response_json, response_headers_json,"
                " created_at, expires_at) VALUES ('anon','POST','/v1/x',?, 'rh', 200,"
                " '{}', NULL, ?, ?)",
                (key_hash, expires, expires),
            )
        conn.commit()
    finally:
        conn.close()

    dry = prune(settings, days=0, dry_run=True)
    assert dry.get("skipped") is True
    assert dry.get("idempotency_keys_pruned") == 1
    conn = db.connect(settings.db_path)
    try:
        assert (
            conn.execute("SELECT COUNT(*) FROM idempotency_keys").fetchone()[0] == 2
        )
    finally:
        conn.close()

    real = prune(settings, days=0)
    assert real.get("skipped") is True
    assert real.get("idempotency_keys_pruned") == 1
    conn = db.connect(settings.db_path)
    try:
        remaining = [r[0] for r in conn.execute("SELECT key_hash FROM idempotency_keys").fetchall()]
        assert remaining == ["kh-live-0"]
    finally:
        conn.close()

