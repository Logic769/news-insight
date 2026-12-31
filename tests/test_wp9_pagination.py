"""WP9 分页口径：total_scope/count/has_more/as_of，favorites/history JOIN 修复，search 截断下界。"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

import app.main as main_mod
from app import auth, db
from app.main import create_app
from app.settings import load_settings

API_KEY = {"X-API-Key": "secret"}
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


def _login(client, username):
    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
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


def test_articles_pagination_meta_exact(client):
    assert client.post("/v1/analyze", params={"limit": 4}, headers=API_KEY).status_code == 200
    first = client.get("/v1/articles", params={"limit": 2}, headers=API_KEY)
    assert first.status_code == 200
    meta = first.json()["meta"]
    assert meta["total"] == 4
    assert meta["count"] == 2 == len(first.json()["data"])
    assert meta["limit"] == 2 and meta["offset"] == 0
    assert meta["has_more"] is True
    assert meta["total_scope"] == "exact"
    assert meta["as_of"].endswith("Z")

    second = client.get(
        "/v1/articles", params={"limit": 2, "offset": 2}, headers=API_KEY
    )
    meta2 = second.json()["meta"]
    assert meta2["total"] == 4 and meta2["count"] == 2
    assert meta2["has_more"] is False
    assert meta2["total_scope"] == "exact"
    ids = [row["article_id"] for row in first.json()["data"] + second.json()["data"]]
    assert len(set(ids)) == 4


def test_search_total_scope_exact_and_lower_bound_on_truncation(client, monkeypatch):
    assert client.post("/v1/analyze", params={"limit": 4}, headers=API_KEY).status_code == 200
    exact = client.get(
        "/v1/search", params={"q": "申报", "mode": "keyword"}, headers=API_KEY
    )
    assert exact.status_code == 200
    data = exact.json()["data"]
    assert data["truncated"] is False
    assert data["total_scope"] == "exact"
    assert data["count"] == sum(len(g["items"]) for g in data["groups"])
    assert data["offset"] == 0
    assert data["has_more"] is False

    monkeypatch.setattr(main_mod.db, "_CANDIDATE_LIMIT", 1)
    trunc = client.get(
        "/v1/search", params={"q": "申报", "mode": "keyword"}, headers=API_KEY
    )
    assert trunc.status_code == 200
    tdata = trunc.json()["data"]
    assert tdata["truncated"] is True
    assert tdata["total_scope"] == "lower_bound"
    assert tdata["has_more"] is True


def test_favorites_and_history_total_join_excludes_orphans(client):
    assert client.post("/v1/analyze", params={"limit": 4}, headers=API_KEY).status_code == 200
    rows = client.get("/v1/articles", params={"limit": 4}, headers=API_KEY).json()["data"]
    ids = [row["article_id"] for row in rows]
    headers = _login(client, "alice")
    for aid in ids[:2]:
        assert client.post("/v1/me/favorites", json={"article_id": aid}, headers=headers).status_code == 200
        assert client.get(f"/v1/articles/{aid}", headers=headers).status_code == 200

    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        user_id = int(conn.execute("SELECT id FROM users WHERE username = 'alice'").fetchone()[0])
        # 孤儿行：文章不在 analyzed_articles，旧 COUNT(*) 会把它算进 total。
        conn.execute(
            "INSERT INTO favorites (user_id, article_id, created_at)"
            " VALUES (?, 'missing-orphan', '2026-01-01T00:00:00Z')",
            (user_id,),
        )
        conn.execute(
            "INSERT INTO browse_history (user_id, article_id, viewed_at)"
            " VALUES (?, 'missing-orphan', '2026-01-01T00:00:00Z')",
            (user_id,),
        )
        conn.commit()
    finally:
        conn.close()

    fav = client.get("/v1/me/favorites", params={"limit": 1}, headers=headers)
    assert fav.status_code == 200
    meta = fav.json()["meta"]
    assert meta["total"] == 2
    assert meta["count"] == 1
    assert meta["has_more"] is True
    assert meta["total_scope"] == "exact"
    assert meta["returned"] == meta["count"]
    assert meta["as_of"].endswith("Z")
    assert all(row["article_id"] != "missing-orphan" for row in fav.json()["data"])

    hist = client.get("/v1/me/history", params={"limit": 1}, headers=headers)
    assert hist.status_code == 200
    hmeta = hist.json()["meta"]
    assert hmeta["total"] == 2
    assert hmeta["count"] == 1
    assert hmeta["has_more"] is True
    assert hmeta["total_scope"] == "exact"
    assert hmeta["returned"] == hmeta["count"]
    assert hmeta["as_of"].endswith("Z")


def test_jobs_list_supports_status_offset_and_meta(client):
    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        rows = [
            ("job-q1", "queued", "2026-01-01 00:00:01"),
            ("job-q2", "queued", "2026-01-01 00:00:02"),
            ("job-s1", "succeeded", "2026-01-01 00:00:03"),
            ("job-f1", "failed", "2026-01-01 00:00:04"),
        ]
        for job_id, status, created in rows:
            conn.execute(
                "INSERT INTO analysis_jobs (id, status, payload, created_at)"
                " VALUES (?, ?, ?, ?)",
                (job_id, status, '{"limit": 1}', created),
            )
        conn.commit()
    finally:
        conn.close()

    page = client.get("/v1/jobs", params={"limit": 2}, headers=API_KEY)
    assert page.status_code == 200
    meta = page.json()["meta"]
    assert meta["total"] == 4
    assert meta["count"] == 2
    assert meta["limit"] == 2 and meta["offset"] == 0
    assert meta["has_more"] is True
    assert meta["total_scope"] == "exact"
    assert meta["as_of"].endswith("Z")
    assert [j["id"] for j in page.json()["data"]] == ["job-f1", "job-s1"]

    next_page = client.get(
        "/v1/jobs", params={"limit": 2, "offset": 2}, headers=API_KEY
    )
    assert next_page.status_code == 200
    assert next_page.json()["meta"]["has_more"] is False
    assert next_page.json()["meta"]["count"] == 2

    queued = client.get(
        "/v1/jobs", params={"status": "queued", "limit": 1}, headers=API_KEY
    )
    assert queued.status_code == 200
    qmeta = queued.json()["meta"]
    assert qmeta["total"] == 2 and qmeta["count"] == 1 and qmeta["has_more"] is True
    assert queued.json()["data"][0]["status"] == "queued"

    bad = client.get("/v1/jobs", params={"status": "paused"}, headers=API_KEY)
    assert bad.status_code == 422
    body = bad.json()
    assert body["code"] == 42201
    assert body["error"]["code"] == "validation_error"
    assert body["details"][0]["loc"] == ["query", "status"]


def test_other_paginated_lists_have_count_scope_and_has_more(client):
    assert client.post("/v1/analyze", params={"limit": 4}, headers=API_KEY).status_code == 200
    headers = _login(client, "admin")
    # 升级为管理员，验证 admin/users 与 operation-logs 的 meta。
    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        conn.execute("UPDATE users SET role = 'admin' WHERE username = 'admin'")
        conn.commit()
    finally:
        conn.close()
    admin_headers = headers

    notifications = client.get("/v1/notifications", headers=API_KEY)
    assert notifications.status_code == 200
    nmeta = notifications.json()["meta"]
    assert {"count", "total", "has_more", "total_scope", "as_of", "unread"} <= set(nmeta)
    assert nmeta["count"] == len(notifications.json()["data"])
    assert nmeta["total_scope"] == "exact"
    assert nmeta["returned"] == nmeta["count"]

    users = client.get("/v1/admin/users", headers=admin_headers)
    assert users.status_code == 200
    umeta = users.json()["meta"]
    assert umeta["total"] == 1 and umeta["count"] == 1
    assert umeta["has_more"] is False and umeta["total_scope"] == "exact"
    assert umeta["returned"] == 1

    logs = client.get("/v1/admin/operation-logs", headers=admin_headers)
    assert logs.status_code == 200
    lmeta = logs.json()["meta"]
    assert {"count", "total", "has_more", "total_scope", "as_of"} <= set(lmeta)
    assert lmeta["total_scope"] == "exact"

    search_history = client.get("/v1/me/search-history", headers=headers)
    assert search_history.status_code == 200
    shmeta = search_history.json()["meta"]
    assert shmeta["total_scope"] == "exact"
    assert shmeta["count"] == len(search_history.json()["data"])
    assert shmeta["returned"] == shmeta["count"]
