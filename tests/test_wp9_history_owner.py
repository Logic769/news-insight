"""WP9 历史单写：详情 GET 为唯一正常 owner；record_history=false 可跳过；POST 仅兼容/回补。"""

from __future__ import annotations

import sqlite3
import time

import pytest
from fastapi.testclient import TestClient

from app import accounts, auth, db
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


def _login(client, username="reader"):
    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        if accounts.get_user_by_username(conn, username, include_secret=False) is None:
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


def _history_rows(client):
    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        return [
            dict(row)
            for row in conn.execute(
                "SELECT user_id, article_id, viewed_at FROM browse_history ORDER BY article_id"
            ).fetchall()
        ]
    finally:
        conn.close()


def _article_ids(client):
    assert client.post("/v1/analyze", params={"limit": 4}, headers=API_KEY).status_code == 200
    rows = client.get("/v1/articles", params={"limit": 4}, headers=API_KEY).json()["data"]
    return [row["article_id"] for row in rows]


def test_detail_get_is_single_history_owner_and_post_is_compatible(client):
    ids = _article_ids(client)
    headers = _login(client)
    first = client.get(f"/v1/articles/{ids[0]}", headers=headers)
    assert first.status_code == 200
    rows = _history_rows(client)
    assert len(rows) == 1
    assert rows[0]["article_id"] == ids[0]
    first_viewed = rows[0]["viewed_at"]

    time.sleep(1.05)
    again = client.get(f"/v1/articles/{ids[0]}", headers=headers)
    assert again.status_code == 200
    rows = _history_rows(client)
    assert len(rows) == 1
    assert rows[0]["viewed_at"] > first_viewed

    # 匿名 GET 不写历史
    assert client.get(f"/v1/articles/{ids[1]}", headers=API_KEY).status_code == 200
    assert len(_history_rows(client)) == 1

    # 兼容/显式回补 POST 仍可写，且 upsert 不产生重复行
    posted = client.post("/v1/me/history", json={"article_id": ids[1]}, headers=headers)
    assert posted.status_code == 200
    assert posted.json()["data"]["recorded"] is True
    rows = _history_rows(client)
    assert {row["article_id"] for row in rows} == {ids[0], ids[1]}
    time.sleep(1.05)
    posted_again = client.post("/v1/me/history", json={"article_id": ids[1]}, headers=headers)
    assert posted_again.status_code == 200
    rows = _history_rows(client)
    assert len(rows) == 2
    assert sum(1 for row in rows if row["article_id"] == ids[1]) == 1


def test_record_history_false_skips_write_and_default_records(client):
    ids = _article_ids(client)
    headers = _login(client)
    skipped = client.get(
        f"/v1/articles/{ids[0]}", params={"record_history": "false"}, headers=headers
    )
    assert skipped.status_code == 200
    assert skipped.json()["data"]["article_id"] == ids[0]
    assert _history_rows(client) == []

    skipped_zero = client.get(
        f"/v1/articles/{ids[0]}", params={"record_history": "0"}, headers=headers
    )
    assert skipped_zero.status_code == 200
    assert _history_rows(client) == []

    recorded = client.get(f"/v1/articles/{ids[0]}", headers=headers)
    assert recorded.status_code == 200
    rows = _history_rows(client)
    assert len(rows) == 1 and rows[0]["article_id"] == ids[0]


def test_record_history_failure_never_breaks_detail_read(client, monkeypatch):
    ids = _article_ids(client)
    headers = _login(client)

    def readonly(*args, **kwargs):
        raise sqlite3.OperationalError("attempt to write a readonly database")

    monkeypatch.setattr(accounts, "record_history", readonly)
    resp = client.get(f"/v1/articles/{ids[0]}", headers=headers)
    assert resp.status_code == 200
    assert resp.json()["data"]["article_id"] == ids[0]
    assert _history_rows(client) == []
