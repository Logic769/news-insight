"""WP9 幂等键：jobs / checklist force / admin 创建与重置 / 改密 / 登录不可重放。"""

from __future__ import annotations

import threading
import time

import pytest
from fastapi.testclient import TestClient

import app.main as main_mod
from app import accounts, auth, db, idempotency
from app.jobs import JobManager
from app.main import create_app
from app.settings import load_settings

API_KEY = {"X-API-Key": "secret"}
PASSWORD = "Aa1!aaaa"
NEW_PASSWORD = "NewPassw0rd!"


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


def _create_user(client, username, *, role="user", password=PASSWORD):
    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        return auth.create_user(
            conn,
            username=username,
            password=password,
            display_name=username,
            department="测试部",
            role=role,
        )
    finally:
        conn.close()


def _login_headers(client, username, password=PASSWORD):
    resp = client.post("/v1/auth/login", json={"username": username, "password": password})
    assert resp.status_code == 200, resp.text
    return {"Authorization": f"Bearer {resp.json()['data']['token']}"}


def _row_count(client, table, where="", args=()):
    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        sql = f"SELECT COUNT(*) FROM {table}"
        if where:
            sql += " WHERE " + where
        return int(conn.execute(sql, args).fetchone()[0])
    finally:
        conn.close()


def test_job_submit_idempotent_replay_after_terminal_and_conflict(client):
    idem = {**API_KEY, "Idempotency-Key": "job-key-00000001"}
    body = {"limit": 1, "force": False}
    first = client.post("/v1/jobs", json=body, headers=idem)
    assert first.status_code == 202, first.text
    first_data = first.json()["data"]
    assert first_data["idempotent_replay"] is False
    assert "Idempotent-Replayed" not in first.headers
    job_id = first_data["id"]

    deadline = time.time() + 10
    current = None
    while time.time() < deadline:
        current = client.get(f"/v1/jobs/{job_id}", headers=API_KEY).json()["data"]
        if current["status"] in ("succeeded", "failed"):
            break
        time.sleep(0.05)
    assert current is not None and current["status"] == "succeeded", current

    replay = client.post("/v1/jobs", json=body, headers=idem)
    assert replay.status_code == 202, replay.text
    assert replay.headers.get("Idempotent-Replayed") == "true"
    replay_data = replay.json()["data"]
    assert replay_data["idempotent_replay"] is True
    assert replay_data["id"] == job_id
    assert _row_count(client, "analysis_jobs") == 1

    conflict = client.post("/v1/jobs", json={"limit": 2}, headers=idem)
    assert conflict.status_code == 409
    cbody = conflict.json()
    assert cbody["code"] == 40904
    assert cbody["error"]["code"] == "idempotency_key_conflict"
    assert cbody["error"]["retryable"] is False
    assert _row_count(client, "analysis_jobs") == 1


def test_job_submit_without_key_marks_first_response_not_replay(client):
    resp = client.post("/v1/jobs", json={"limit": 1}, headers=API_KEY)
    assert resp.status_code == 202
    assert resp.json()["data"]["idempotent_replay"] is False
    assert "Idempotent-Replayed" not in resp.headers


def test_checklist_force_idempotency_only_builds_once(client, monkeypatch):
    assert client.post("/v1/analyze", params={"limit": 4}, headers=API_KEY).status_code == 200
    calls = {"n": 0}
    original = main_mod.checklist_service.build_for_input

    def counted(*args, **kwargs):
        calls["n"] += 1
        return original(*args, **kwargs)

    monkeypatch.setattr(main_mod.checklist_service, "build_for_input", counted)
    idem = {**API_KEY, "Idempotency-Key": "checklist-key-0001"}
    article_id = "a1f0c3e2b7d94a51"
    first = client.post(
        f"/v1/articles/{article_id}/checklist",
        json={"force": True},
        headers=idem,
    )
    assert first.status_code == 200, first.text
    assert calls["n"] == 1
    first_data = first.json()["data"]
    assert first_data["engine"] == "rules"

    replay = client.post(
        f"/v1/articles/{article_id}/checklist",
        json={"force": True},
        headers=idem,
    )
    assert replay.status_code == 200, replay.text
    assert replay.headers.get("Idempotent-Replayed") == "true"
    assert calls["n"] == 1
    assert replay.json()["data"]["generated_at"] == first_data["generated_at"]
    assert replay.json()["data"]["items"] == first_data["items"]


def test_admin_create_user_idempotency_redacts_temporary_password(client):
    _create_user(client, "root", role="admin")
    admin = _login_headers(client, "root")
    idem = {**admin, "Idempotency-Key": "admin-create-key-0001"}
    body = {"username": "newbie", "display_name": "新同事", "role": "user"}
    first = client.post("/v1/admin/users", json=body, headers=idem)
    assert first.status_code == 200, first.text
    first_data = first.json()["data"]
    temp = first_data["temporary_password"]
    assert temp and "password_hash" not in first_data
    user_id = first_data["id"]
    assert _login_headers(client, "newbie", temp)["Authorization"].startswith("Bearer ")

    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        raw = conn.execute("SELECT response_json FROM idempotency_keys").fetchone()[0]
    finally:
        conn.close()
    assert temp not in raw
    assert "temporary_password_redacted" in raw

    replay = client.post("/v1/admin/users", json=body, headers=idem)
    assert replay.status_code == 200, replay.text
    assert replay.headers.get("Idempotent-Replayed") == "true"
    rdata = replay.json()["data"]
    assert rdata["id"] == user_id
    assert rdata["temporary_password"] is None
    assert rdata["temporary_password_redacted"] is True
    assert rdata["temporary_password_only_once"] is True
    assert rdata["replayed"] is True
    assert _row_count(client, "users", "username = ?", ("newbie",)) == 1
    # 重放没有二次重置临时密码
    assert _login_headers(client, "newbie", temp)

    conflict = client.post(
        "/v1/admin/users",
        json={"username": "another", "display_name": "另一个人"},
        headers=idem,
    )
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "idempotency_key_conflict"
    assert _row_count(client, "users", "username = ?", ("another",)) == 0


def test_admin_create_user_explicit_password_replays_full_response(client):
    _create_user(client, "root", role="admin")
    admin = _login_headers(client, "root")
    idem = {**admin, "Idempotency-Key": "admin-create-explicit-1"}
    body = {"username": "explicit", "password": PASSWORD, "role": "user"}
    first = client.post("/v1/admin/users", json=body, headers=idem)
    assert first.status_code == 200, first.text
    data = first.json()["data"]
    assert "temporary_password" not in data
    replay = client.post("/v1/admin/users", json=body, headers=idem)
    assert replay.status_code == 200
    assert replay.json()["data"]["id"] == data["id"]
    assert replay.json()["data"]["replayed"] is True
    assert _row_count(client, "users", "username = ?", ("explicit",)) == 1


def test_admin_reset_password_idempotency_does_not_reset_twice(client):
    _create_user(client, "root", role="admin")
    _create_user(client, "target")
    admin = _login_headers(client, "root")
    target_headers = _login_headers(client, "target")
    target_id = _row_count(client, "users", "username = ?", ("target",))
    # 取真实 user id
    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        target_id = int(conn.execute("SELECT id FROM users WHERE username='target'").fetchone()[0])
    finally:
        conn.close()
    idem = {**admin, "Idempotency-Key": "reset-password-key-01"}
    first = client.post(f"/v1/admin/users/{target_id}/reset-password", headers=idem)
    assert first.status_code == 200, first.text
    temp = first.json()["data"]["temporary_password"]
    assert temp
    assert client.get("/v1/auth/me", headers=target_headers).status_code == 401
    assert _login_headers(client, "target", temp)

    replay = client.post(f"/v1/admin/users/{target_id}/reset-password", headers=idem)
    assert replay.status_code == 200, replay.text
    assert replay.headers.get("Idempotent-Replayed") == "true"
    rdata = replay.json()["data"]
    assert rdata["user_id"] == target_id
    assert rdata["reset"] is True
    assert rdata["temporary_password"] is None
    assert rdata["temporary_password_redacted"] is True
    assert rdata["replayed"] is True
    conn = db.connect(settings.db_path)
    try:
        raw = conn.execute(
            "SELECT response_json FROM idempotency_keys WHERE key_hash IS NOT NULL"
        ).fetchone()[0]
    finally:
        conn.close()
    assert temp not in raw
    # 重放没有二次重置：第一次临时密码仍然有效
    assert _login_headers(client, "target", temp)


def test_change_password_idempotency_replays_after_old_password_invalid(client):
    _create_user(client, "carol")
    headers = _login_headers(client, "carol")
    idem = {**headers, "Idempotency-Key": "change-pass-key-0001"}
    body = {"current_password": PASSWORD, "new_password": NEW_PASSWORD}
    first = client.post("/v1/auth/password", json=body, headers=idem)
    assert first.status_code == 200, first.text
    assert first.json()["data"]["changed"] is True
    assert client.post(
        "/v1/auth/login", json={"username": "carol", "password": PASSWORD}
    ).status_code == 401
    assert _login_headers(client, "carol", NEW_PASSWORD)

    # 旧密码已失效；同 key 同 body 重放仍返回成功，不重新校验旧密码
    replay = client.post("/v1/auth/password", json=body, headers=idem)
    assert replay.status_code == 200, replay.text
    assert replay.headers.get("Idempotent-Replayed") == "true"
    assert replay.json()["data"]["changed"] is True
    assert _login_headers(client, "carol", NEW_PASSWORD)

    conflict_body = {"current_password": NEW_PASSWORD, "new_password": "NewPassw0rd!"}
    conflict = client.post("/v1/auth/password", json=conflict_body, headers=idem)
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "idempotency_key_conflict"
    # 密码没有被第二次修改
    assert _login_headers(client, "carol", NEW_PASSWORD)

    # 不带 key 的重复调用仍按原语义失败
    again = client.post("/v1/auth/password", json=body, headers=headers)
    assert again.status_code == 400
    assert again.json()["msg"] == "原密码不正确"

    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        raw = conn.execute("SELECT response_json FROM idempotency_keys").fetchone()[0]
    finally:
        conn.close()
    assert PASSWORD not in raw and NEW_PASSWORD not in raw


def test_idempotency_key_validation_and_login_not_replayed(client):
    _create_user(client, "dave")
    headers = _login_headers(client, "dave")
    short = client.post(
        "/v1/me/favorites/batch-delete",
        json={"article_ids": ["x"]},
        headers={**headers, "Idempotency-Key": "short"},
    )
    assert short.status_code == 400
    body = short.json()
    assert body["code"] == 40001
    assert body["error"]["code"] == "bad_request"
    assert body["error"]["retryable"] is False
    spaced = client.post(
        "/v1/me/favorites/batch-delete",
        json={"article_ids": ["x"]},
        headers={**headers, "Idempotency-Key": "has space 123"},
    )
    assert spaced.status_code == 400

    # login 明确不可重放：同 key 两次都新建会话，返回不同 token
    idem = {"Idempotency-Key": "login-key-00000001"}
    r1 = client.post(
        "/v1/auth/login", json={"username": "dave", "password": PASSWORD}, headers=idem
    )
    r2 = client.post(
        "/v1/auth/login", json={"username": "dave", "password": PASSWORD}, headers=idem
    )
    assert r1.status_code == 200 and r2.status_code == 200
    assert r1.json()["data"]["token"] != r2.json()["data"]["token"]
    assert "Idempotent-Replayed" not in r1.headers
    assert "Idempotent-Replayed" not in r2.headers
    assert _row_count(client, "sessions") == 3


def test_checklist_force_concurrent_same_key_builds_once(client, monkeypatch):
    """Must-2 回归：两个同 key 并发 force 请求只能调用生成器/LLM 一次。"""
    assert client.post("/v1/analyze", params={"limit": 4}, headers=API_KEY).status_code == 200
    calls: list[str] = []
    b_in_get = threading.Event()
    a_finished = threading.Event()
    blocked_b: list[bool] = []
    orig_build = main_mod.checklist_service.build_for_input
    orig_get = main_mod.db.get_article

    def wrapped_build(*args, **kwargs):
        calls.append(threading.current_thread().name)
        if len(calls) == 1:
            assert b_in_get.wait(8.0)
        return orig_build(*args, **kwargs)

    def wrapped_get(conn, article_id):
        # B 的初始（锁外）lookup 已 miss，并已读到文章；这里把它挡在拿锁之前，
        # 等 A 完成并释放锁后再继续，复现 review 探针的并发交错。
        if calls and not b_in_get.is_set():
            b_in_get.set()
            blocked_b.append(True)
            assert a_finished.wait(8.0)
        return orig_get(conn, article_id)

    monkeypatch.setattr(main_mod.checklist_service, "build_for_input", wrapped_build)
    monkeypatch.setattr(main_mod.db, "get_article", wrapped_get)
    headers = {**API_KEY, "Idempotency-Key": "race-checklist-key-01"}
    results: dict[str, tuple[int, str | None, dict]] = {}

    def call(name: str) -> None:
        resp = client.post(
            "/v1/articles/a1f0c3e2b7d94a51/checklist",
            json={"force": True},
            headers=headers,
        )
        results[name] = (resp.status_code, resp.headers.get("Idempotent-Replayed"), resp.json())
        if name == "A":
            a_finished.set()

    ta = threading.Thread(target=call, args=("A",), name="A")
    ta.start()
    deadline = time.time() + 8
    while not calls and time.time() < deadline:
        time.sleep(0.02)
    assert calls, "A 未进入生成器"
    tb = threading.Thread(target=call, args=("B",), name="B")
    tb.start()
    ta.join(15)
    tb.join(15)

    assert blocked_b, "B 未按预期交错"
    assert len(calls) == 1, calls
    assert results["A"][0] == 200 and results["A"][1] is None
    assert results["B"][0] == 200 and results["B"][1] == "true"
    assert results["B"][2]["data"]["generated_at"] == results["A"][2]["data"]["generated_at"]
    assert results["B"][2]["data"]["items"] == results["A"][2]["data"]["items"]
    assert _row_count(client, "idempotency_keys") == 1


def test_batch_delete_concurrent_same_key_removes_once(client, monkeypatch):
    assert client.post("/v1/analyze", params={"limit": 4}, headers=API_KEY).status_code == 200
    rows = client.get("/v1/articles", params={"limit": 4}, headers=API_KEY).json()["data"]
    ids = [row["article_id"] for row in rows[:2]]
    _create_user(client, "race-batch")
    headers = _login_headers(client, "race-batch")
    for aid in ids:
        assert client.post(
            "/v1/me/favorites", json={"article_id": aid}, headers=headers
        ).status_code == 200
    orig_delete = accounts.delete_favorites
    inside = threading.Event()
    release = threading.Event()
    first = [True]

    def slow_delete(*args, **kwargs):
        removed = orig_delete(*args, **kwargs)
        if first[0]:
            first[0] = False
            inside.set()
            assert release.wait(5.0)
        return removed

    monkeypatch.setattr(accounts, "delete_favorites", slow_delete)
    idem = {**headers, "Idempotency-Key": "race-batch-delete-01"}
    results: dict[str, tuple] = {}

    def call(name: str) -> None:
        resp = client.post(
            "/v1/me/favorites/batch-delete",
            json={"article_ids": ids},
            headers=idem,
        )
        results[name] = (
            resp.status_code,
            resp.headers.get("Idempotent-Replayed"),
            resp.json(),
        )

    t1 = threading.Thread(target=call, args=("b1",))
    t1.start()
    assert inside.wait(5.0)
    t2 = threading.Thread(target=call, args=("b2",))
    t2.start()
    time.sleep(0.2)
    release.set()
    t1.join(15)
    t2.join(15)

    assert results["b1"][0] == 200 and results["b2"][0] == 200
    assert sorted([results["b1"][1] is not None, results["b2"][1] is not None]) == [False, True]
    assert results["b1"][2]["data"]["removed_count"] == 2
    assert results["b2"][2]["data"]["removed_count"] == 2
    assert results["b1"][2]["data"]["idempotent_replay"] != results["b2"][2]["data"]["idempotent_replay"]
    assert client.get("/v1/me/favorites", headers=headers).json()["meta"]["total"] == 0
    assert _row_count(client, "idempotency_keys") == 1
    assert _row_count(
        client, "operation_logs", "action = ?", ("favorite.batch_remove",)
    ) == 1


def test_jobs_concurrent_same_key_across_managers_creates_one_job(client, monkeypatch):
    from app import jobs as jobs_mod

    monkeypatch.setattr(
        jobs_mod, "analyze_batch", lambda *args, **kwargs: {"analyzed": 0, "errors": 0}
    )
    settings = client.app.state.settings
    ctx = idempotency.IdempotencyContext(
        actor_key="key:race",
        method="POST",
        route="/v1/jobs",
        key_hash=idempotency.key_hash("job-race-key-0001"),
        request_hash=idempotency.payload_hash(
            {"limit": 1, "force": False, "concurrency": None}
        ),
        ttl_seconds=86400,
    )
    managers = [JobManager(settings), JobManager(settings)]
    barrier = threading.Barrier(2)
    results: dict[str, tuple] = {}

    def submit(name: str, manager) -> None:
        barrier.wait(5)
        try:
            job, hit = manager.submit(
                limit=1,
                force=False,
                concurrency=None,
                idempotency_ctx=ctx,
                response_builder=lambda j: {"code": 0, "msg": "ok", "data": {"id": j["id"]}},
            )
            results[name] = (
                job["id"] if job else None,
                hit["body"]["data"]["id"] if hit else None,
            )
        except Exception as exc:  # pragma: no cover - 失败时便于定位
            results[name] = ("ERR", repr(exc))

    try:
        threads = [
            threading.Thread(target=submit, args=("m1", managers[0])),
            threading.Thread(target=submit, args=("m2", managers[1])),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(15)
    finally:
        for manager in managers:
            manager.shutdown()

    created = [r[0] for r in results.values() if r[0] not in (None, "ERR")]
    replayed = [r[1] for r in results.values() if r[1] is not None]
    assert len(created) == 1 and len(replayed) == 1, results
    assert created[0] == replayed[0]
    assert _row_count(client, "analysis_jobs") == 1
    assert _row_count(client, "idempotency_keys") == 1


def test_admin_reset_password_concurrent_same_key_resets_once(client):
    _create_user(client, "root", role="admin")
    _create_user(client, "race-target")
    admin = _login_headers(client, "root")
    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        target_id = int(
            conn.execute("SELECT id FROM users WHERE username='race-target'").fetchone()[0]
        )
    finally:
        conn.close()
    headers = {**admin, "Idempotency-Key": "reset-race-key-0001"}
    barrier = threading.Barrier(2)
    results: dict[str, tuple] = {}

    def call(name: str) -> None:
        barrier.wait(5)
        resp = client.post(f"/v1/admin/users/{target_id}/reset-password", headers=headers)
        results[name] = (
            resp.status_code,
            resp.headers.get("Idempotent-Replayed"),
            resp.json(),
        )

    threads = [threading.Thread(target=call, args=(name,)) for name in ("r1", "r2")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(15)

    assert all(value[0] == 200 for value in results.values()), results
    temps = [value[2]["data"].get("temporary_password") for value in results.values()]
    assert sum(1 for temp in temps if temp) == 1, results
    assert sum(1 for value in results.values() if value[1] == "true") == 1
    temp = next(temp for temp in temps if temp)
    assert _login_headers(client, "race-target", temp)
    assert client.post(
        "/v1/auth/login", json={"username": "race-target", "password": PASSWORD}
    ).status_code == 401
    assert _row_count(client, "idempotency_keys") == 1


def test_idempotency_route_template_scopes_conflict_across_resources(client):
    assert client.post("/v1/analyze", params={"limit": 4}, headers=API_KEY).status_code == 200
    ids = [
        row["article_id"]
        for row in client.get("/v1/articles", params={"limit": 4}, headers=API_KEY).json()["data"]
    ]
    checklist_key = {**API_KEY, "Idempotency-Key": "scope-check-key-0001"}
    first = client.post(
        f"/v1/articles/{ids[0]}/checklist", json={"force": True}, headers=checklist_key
    )
    assert first.status_code == 200, first.text
    other = client.post(
        f"/v1/articles/{ids[1]}/checklist", json={"force": True}, headers=checklist_key
    )
    assert other.status_code == 409
    assert other.json()["code"] == 40904
    assert other.json()["error"]["code"] == "idempotency_key_conflict"

    _create_user(client, "scope-root", role="admin")
    _create_user(client, "scope-u1")
    _create_user(client, "scope-u2")
    admin = _login_headers(client, "scope-root")
    settings = client.app.state.settings
    conn = db.connect(settings.db_path)
    try:
        user_ids = [
            int(conn.execute("SELECT id FROM users WHERE username=?", (name,)).fetchone()[0])
            for name in ("scope-u1", "scope-u2")
        ]
    finally:
        conn.close()
    reset_key = {**admin, "Idempotency-Key": "scope-reset-key-0001"}
    first_reset = client.post(
        f"/v1/admin/users/{user_ids[0]}/reset-password", headers=reset_key
    )
    assert first_reset.status_code == 200, first_reset.text
    second_reset = client.post(
        f"/v1/admin/users/{user_ids[1]}/reset-password", headers=reset_key
    )
    assert second_reset.status_code == 409
    assert second_reset.json()["code"] == 40904
    # 第二个用户的密码未被改动
    assert client.post(
        "/v1/auth/login", json={"username": "scope-u2", "password": PASSWORD}
    ).status_code == 200

