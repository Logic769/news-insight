"""异步任务状态机与 90 天清理。"""

from __future__ import annotations

import time
from dataclasses import replace

import pytest

from app import db
from app.jobs import ANALYZE_LOCK, JobManager, JobQueueFull
from app.pipeline import analyze_batch
from app.prune import prune
from app.settings import load_settings


@pytest.fixture()
def settings(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    return load_settings()


def test_job_manager_runs_and_records_result(settings):
    db.init_db(settings.db_path)
    manager = JobManager(settings)
    manager.start()
    try:
        job = manager.submit(limit=4, force=False)
        job_id = job["id"]
        deadline = time.time() + 10
        while time.time() < deadline:
            conn = db.connect(settings.db_path)
            try:
                current = db.get_analysis_job(conn, job_id)
            finally:
                conn.close()
            if current and current["status"] in ("succeeded", "failed"):
                break
            time.sleep(0.05)
        assert current is not None
        assert current["status"] == "succeeded", current
        assert current["result"]["analyzed"] == 4
    finally:
        manager.shutdown()


def test_job_queue_limit_rejects_extra_jobs(settings):
    settings = replace(settings, max_pending_jobs=1)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        db.create_analysis_job(
            conn, job_id="queued", payload={"limit": 1, "force": False, "concurrency": None}
        )
    finally:
        conn.close()
    manager = JobManager(settings)
    try:
        with pytest.raises(JobQueueFull):
            manager.submit(limit=2, force=False)
    finally:
        manager.shutdown()


def test_job_fails_fast_when_analyze_lock_is_held(settings):
    db.init_db(settings.db_path)
    manager = JobManager(settings)
    manager.start()
    assert ANALYZE_LOCK.acquire(blocking=False)
    try:
        job = manager.submit(limit=1, force=False)
        deadline = time.time() + 5
        current = None
        while time.time() < deadline:
            conn = db.connect(settings.db_path)
            try:
                current = db.get_analysis_job(conn, job["id"])
            finally:
                conn.close()
            if current and current["status"] == "failed":
                break
            time.sleep(0.05)
        assert current is not None and current["status"] == "failed", current
        assert "已有分析任务" in (current.get("error") or "")
    finally:
        ANALYZE_LOCK.release()
        manager.shutdown()


def test_start_does_not_mark_stale_when_analyze_lock_is_held(settings):
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        db.create_analysis_job(
            conn, job_id="queued-start", payload={"limit": 1, "force": False, "concurrency": None}
        )
    finally:
        conn.close()

    assert ANALYZE_LOCK.acquire(blocking=False)
    try:
        manager = JobManager(settings)
        manager.start()
        manager.shutdown()
        conn = db.connect(settings.db_path)
        try:
            current = db.get_analysis_job(conn, "queued-start")
        finally:
            conn.close()
        assert current is not None and current["status"] == "queued"
    finally:
        ANALYZE_LOCK.release()

    manager = JobManager(settings)
    manager.start()
    manager.shutdown()
    conn = db.connect(settings.db_path)
    try:
        current = db.get_analysis_job(conn, "queued-start")
    finally:
        conn.close()
    assert current is not None and current["status"] == "failed"


def test_mark_stale_jobs_failed_and_active_job_reuse(settings):
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        payload = {"limit": 1, "force": False, "concurrency": None}
        db.create_analysis_job(conn, job_id="old", payload=payload)
        assert db.count_active_analysis_jobs(conn) == 1
        assert db.find_active_job(conn, payload) is not None
        assert db.mark_stale_jobs_failed(conn) == 1
        assert db.count_active_analysis_jobs(conn) == 0
        assert db.find_active_job(conn, payload) is None
    finally:
        conn.close()


def test_prune_dry_run_then_delete_all_derived_tables(settings):
    analyze_batch(settings, limit=1)
    conn = db.connect(settings.db_path)
    try:
        article_id = conn.execute("SELECT article_id FROM analyzed_articles LIMIT 1").fetchone()[0]
        db.save_checklist(
            conn,
            article_id=article_id,
            engine="rules",
            items=[{"text": "核对申报资格", "basis": "suggested", "source_text": ""}],
        )
        conn.execute("UPDATE analyzed_articles SET analyzed_at = '2000-01-01 00:00:00'")
        conn.commit()
        before = conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0]
        assert before == 1
        assert conn.execute("SELECT COUNT(*) FROM article_tags").fetchone()[0] > 0
        assert conn.execute("SELECT COUNT(*) FROM extractions").fetchone()[0] > 0
        assert conn.execute("SELECT COUNT(*) FROM article_checklists").fetchone()[0] > 0
    finally:
        conn.close()

    dry = prune(settings, days=90, dry_run=True)
    assert dry["deleted"]["analyzed_articles"] == 1
    conn = db.connect(settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM article_tags").fetchone()[0] > 0
    finally:
        conn.close()

    real = prune(settings, days=90)
    assert real["deleted"]["analyzed_articles"] == 1
    conn = db.connect(settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM article_tags").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM extractions").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM article_checklists").fetchone()[0] == 0
    finally:
        conn.close()


def test_prune_deletes_finished_analysis_jobs(settings):
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        db.create_analysis_job(
            conn, job_id="old-job", payload={"limit": 1, "force": False, "concurrency": None}
        )
        conn.execute(
            "UPDATE analysis_jobs SET status='succeeded', finished_at='2000-01-01 00:00:00'"
        )
        conn.commit()
    finally:
        conn.close()
    dry = prune(settings, days=90, dry_run=True)
    assert dry["deleted"]["analysis_jobs"] == 1
    real = prune(settings, days=90)
    assert real["deleted"]["analysis_jobs"] == 1
    conn = db.connect(settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM analysis_jobs").fetchone()[0] == 0
    finally:
        conn.close()


def test_submit_uses_short_busy_timeout(settings, monkeypatch):
    """提交作业的连接必须把 busy_timeout 压到 3s。

    排队只是几行 INSERT/UPDATE，等满 db.connect 的 30s 写锁没有意义：前端会挂在
    一个本该立刻返回 503 的请求上。这里直接读提交连接的 PRAGMA，不靠 HTTP 层间接证明。
    """
    from app import jobs as jobs_mod

    db.init_db(settings.db_path)
    seen: dict[str, int] = {}

    def _capture(conn, payload):
        seen["busy"] = conn.execute("PRAGMA busy_timeout").fetchone()[0]
        raise JobQueueFull("这里只需要连接参数")

    monkeypatch.setattr(db, "find_active_job", _capture)
    manager = JobManager(settings)
    try:
        with pytest.raises(JobQueueFull):
            manager.submit(limit=1, force=False)
    finally:
        manager.shutdown()
    assert seen["busy"] == jobs_mod._SUBMIT_BUSY_TIMEOUT_MS == 3000


def test_prune_skips_quietly_on_readonly_database(settings):
    """只读库上清理必须降级为 skipped，而不是每个请求都刷 ERROR + 栈。

    清理是维护动作：库只读时它本来就做不了任何事，把它当错误会淹没真正的故障。
    """
    import os
    import stat

    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    conn.execute("PRAGMA journal_mode=DELETE")
    conn.commit()
    conn.close()

    os.chmod(settings.db_path, stat.S_IREAD)
    try:
        result = prune(settings, days=90)
    finally:
        os.chmod(settings.db_path, stat.S_IWRITE | stat.S_IREAD)
    assert result["skipped"] is True
    assert result["reason"] == "数据库只读，跳过清理"
    assert result["retention_days"] == 90


def test_retention_zero_means_keep_forever(settings):
    result = prune(settings, days=0)
    assert result["skipped"] is True


def test_prune_dry_run_does_not_migrate_or_write(settings):
    """预览只读：不跑 init_db 迁移、不写库，也不改变 user_version 与已有归一列。"""
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "INSERT INTO analyzed_articles (article_id, source, url, title, analyzed_at)"
            " VALUES ('old1', 's', 'u', 't', '2000-01-01 00:00:00')"
        )
        conn.execute("PRAGMA user_version = 1")
        conn.commit()
    finally:
        conn.close()
    before = settings.db_path.read_bytes()
    dry = prune(settings, days=90, dry_run=True)
    assert dry["deleted"]["analyzed_articles"] == 1
    assert settings.db_path.read_bytes() == before
    conn = db.connect(settings.db_path)
    try:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0] == 1
    finally:
        conn.close()


def test_job_keeps_analyze_lock_until_status_is_written(settings, monkeypatch):
    """释放锁与写 succeeded 之间不能让 CLI/新进程把仍在收尾的作业标成 failed。"""
    from app import jobs as jobs_mod

    db.init_db(settings.db_path)
    manager = JobManager(settings)
    lock_state: dict[str, bool] = {}

    def fake_batch(settings_, limit, force, concurrency):
        return {"analyzed": 0}

    original_update = db.update_analysis_job

    def spying_update(conn, job_id, **kwargs):
        if kwargs.get("status") == "succeeded":
            # 写终态时锁必须仍被持有：另一个进程此时拿不到锁，不会误标 stale。
            lock_state["held"] = not ANALYZE_LOCK.acquire(blocking=False)
        return original_update(conn, job_id, **kwargs)

    monkeypatch.setattr(jobs_mod, "analyze_batch", fake_batch)
    monkeypatch.setattr(db, "update_analysis_job", spying_update)
    try:
        job = manager.submit(limit=1, force=False)
        deadline = time.time() + 10
        current = None
        while time.time() < deadline:
            conn = db.connect(settings.db_path)
            try:
                current = db.get_analysis_job(conn, job["id"])
            finally:
                conn.close()
            if current and current["status"] in ("succeeded", "failed"):
                break
            time.sleep(0.05)
        assert current is not None and current["status"] == "succeeded", current
        assert lock_state.get("held") is True
    finally:
        manager.shutdown()


def _pause_executor(manager, monkeypatch):
    """把 submit() 已入队、尚未派发的作业钉在原地，供确定性并发测试摆布时序。"""
    pending = []

    class _PausedFuture:
        def add_done_callback(self, callback):
            return None

    def _submit(fn, *args):
        pending.append((fn, args))
        return _PausedFuture()

    monkeypatch.setattr(manager._executor, "submit", _submit)
    return pending


def test_queued_job_lease_blocks_stale_recovery_then_lock_acquired_after_release(
    settings, monkeypatch
):
    """排队中的作业仍是活作业：stale 回收不能误标；锁空闲后执行器应照常成功。"""
    from app import jobs as jobs_mod

    db.init_db(settings.db_path)
    manager = JobManager(settings)
    pending = _pause_executor(manager, monkeypatch)
    monkeypatch.setattr(jobs_mod, "analyze_batch", lambda *a, **k: {"analyzed": 0})
    try:
        job = manager.submit(limit=1, force=False)
        conn = db.connect(settings.db_path)
        try:
            assert db.get_analysis_job(conn, job["id"])["status"] == "queued"
            assert db.mark_stale_jobs_failed(conn) == 0
            current = db.get_analysis_job(conn, job["id"])
            assert current["status"] == "queued"
            assert current["finished_at"] is None
            assert current["error"] is None
        finally:
            conn.close()

        fn, args = pending.pop()
        fn(*args)  # stale 恢复已结束（锁已释放）后，执行器才来取 ANALYZE_LOCK
        conn = db.connect(settings.db_path)
        try:
            current = db.get_analysis_job(conn, job["id"])
            assert current["status"] == "succeeded", current
            assert current["error"] == ""
        finally:
            conn.close()
    finally:
        manager.shutdown()


def test_queued_job_when_analyze_lock_held_before_release_fails_fast_not_poisoned(
    settings, monkeypatch
):
    """锁在 stale 恢复后仍未释放：执行器取锁失败是正常的快速失败，不是中断误标。"""
    db.init_db(settings.db_path)
    manager = JobManager(settings)
    pending = _pause_executor(manager, monkeypatch)
    assert ANALYZE_LOCK.acquire(blocking=False)
    try:
        job = manager.submit(limit=1, force=False)
        conn = db.connect(settings.db_path)
        try:
            assert db.mark_stale_jobs_failed(conn) == 0
            current = db.get_analysis_job(conn, job["id"])
            assert current["status"] == "queued"
            assert current["finished_at"] is None
            assert current["error"] is None
        finally:
            conn.close()

        fn, args = pending.pop()
        fn(*args)  # 锁还没释放，执行器此时去取锁
        conn = db.connect(settings.db_path)
        try:
            current = db.get_analysis_job(conn, job["id"])
            assert current["status"] == "failed", current
            assert "已有分析任务" in (current.get("error") or "")
            assert "进程重启" not in (current.get("error") or "")
            assert current["finished_at"] is not None
        finally:
            conn.close()
    finally:
        ANALYZE_LOCK.release()
        manager.shutdown()


def test_shutdown_cancels_queued_job_and_releases_its_lease(settings, monkeypatch):
    """shutdown(cancel_futures=True) 撤掉的排队作业不进 _run，也必须释放租约。"""
    import threading

    from app import jobs as jobs_mod

    started = threading.Event()
    release = threading.Event()

    def blocking_batch(*_a, **_k):
        started.set()
        release.wait(10)
        return {"analyzed": 0}

    monkeypatch.setattr(jobs_mod, "analyze_batch", blocking_batch)
    db.init_db(settings.db_path)
    manager = JobManager(settings)
    try:
        blocker = manager.submit(limit=1, force=False)
        assert started.wait(5)
        cancelled = manager.submit(limit=2, force=False)
        manager.shutdown()
        release.set()
        deadline = time.time() + 10
        while time.time() < deadline:
            conn = db.connect(settings.db_path)
            try:
                blocker_status = db.get_analysis_job(conn, blocker["id"])["status"]
            finally:
                conn.close()
            if blocker_status in ("succeeded", "failed"):
                break
            time.sleep(0.05)
        conn = db.connect(settings.db_path)
        try:
            assert db.get_analysis_job(conn, cancelled["id"])["status"] == "queued"
            assert db.mark_stale_jobs_failed(conn) == 1
            assert db.get_analysis_job(conn, cancelled["id"])["status"] == "failed"
        finally:
            conn.close()
    finally:
        release.set()
        manager.shutdown()


def test_prune_dry_run_on_old_database_missing_tables_is_safe(settings):
    """旧库缺表时预览不抛 no such table、不写库，明确提示先初始化。"""
    import sqlite3 as _sqlite3

    conn = _sqlite3.connect(str(settings.db_path))
    conn.execute("CREATE TABLE analyzed_articles (article_id TEXT PRIMARY KEY, analyzed_at TEXT)")
    conn.execute("INSERT INTO analyzed_articles VALUES ('old1', '2000-01-01 00:00:00')")
    conn.commit()
    conn.close()
    before = settings.db_path.read_bytes()
    dry = prune(settings, days=90, dry_run=True)
    assert dry["skipped"] is True and "尚未初始化" in dry["reason"]
    assert "notification_reads" in dry["missing_tables"]
    assert settings.db_path.read_bytes() == before


def test_two_apps_use_independent_lock_paths(tmp_path, monkeypatch):
    """同一进程多次 create_app：各 app 的锁绑定各自的 data_dir，互不覆盖。"""
    from app.main import create_app
    from app.settings import load_settings

    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    dir_a, dir_b = tmp_path / "a", tmp_path / "b"
    dir_a.mkdir()
    dir_b.mkdir()
    app_a = create_app(replace(load_settings(), data_dir=dir_a))
    app_b = create_app(replace(load_settings(), data_dir=dir_b))
    assert app_a.state.analyze_lock._path().parent == dir_a
    assert app_b.state.analyze_lock._path().parent == dir_b
    assert app_a.state.analyze_lock._path() != app_b.state.analyze_lock._path()
