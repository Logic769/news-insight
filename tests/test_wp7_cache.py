"""WP7: versioned persistent stage cache, invalidation, fallback, privacy and near-duplicate hints."""

from __future__ import annotations

import copy
import datetime as dt
import os
import stat
from dataclasses import replace
from pathlib import Path

import pytest

from app import analysis_contract, db, ingest, similarity, stage_cache
from app.llm import LLMError
from app.settings import load_settings
from app.stage_worker import StageWorkerPool


def _settings(tmp_path: Path, **overrides):
    base = dict(
        data_dir=tmp_path,
        news_source_mode="live",
        llm_api_key="sk-test-fake-key",
        api_key="",
        require_auth=False,
        admin_password="",
        stage_queue_mode="off",
        embedding_dim=4,
        stage_cache_enabled=True,
    )
    base.update(overrides)
    return replace(load_settings(), **base)


def _article(article_id: str = "a" * 32, **overrides):
    data = {
        "id": article_id,
        "source": "src",
        "url": f"https://example.com/{article_id}",
        "title": "关于测试项目申报的通知",
        "list_title": "",
        "published_at": "2026-12-30 10:00:00",
        "published_at_utc": "2026-12-30 02:00:00",
        "timezone": "Asia/Shanghai",
        "content": "某项目申报通知：测试项目，截止2026年12月31日。人工智能方向。",
        "raw_content": "某项目申报通知：测试项目，截止2026年12月31日。人工智能方向。",
        "body_html": "<p>某项目申报通知</p>",
        "content_length": 36,
        "updated_at": "2026-12-30 10:00:05",
    }
    data.update(overrides)
    return data


def _ingest(settings, article, *, event_id="e-1"):
    db.init_db(settings.db_path)
    event = ingest.build_reconcile_event(namespace="news", article=article, event_id=event_id)
    conn = db.connect(settings.db_path)
    try:
        return ingest.ingest_batch(conn, settings, {"schema_version": 1, "events": [event]})
    finally:
        conn.close()


def _rows(settings, sql: str, params=()):
    conn = db.connect(settings.db_path)
    try:
        return [dict(r) for r in conn.execute(sql, params).fetchall()]
    finally:
        conn.close()


def _reset_for_rerun(settings, article_id: str):
    """Requeue the same article/content so per-article stage cache hits can be exercised."""
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "DELETE FROM analysis_stage_results WHERE stage_key IN"
            " (SELECT stage_key FROM analysis_stage_runs WHERE namespace='news' AND article_id=?)",
            (article_id,),
        )
        conn.execute(
            "DELETE FROM analysis_stage_runs WHERE namespace='news' AND article_id=?",
            (article_id,),
        )
        conn.execute("DELETE FROM analyzed_articles WHERE article_id=?", (article_id,))
        conn.commit()
    finally:
        conn.close()


class FakeLLM:
    DEFAULT_RESPONSES = {
        "classify": {
            "category": {"id": "project_application", "confidence": 0.9, "evidence": "申报"},
            "industry": {"id": "next_gen_it", "confidence": 0.8, "evidence": "人工智能"},
        },
        "relevance": {"score": 80, "reason": "与政策相关"},
        "tags": {"tags": [{"id": "project_application", "confidence": 0.9, "evidence": "申报"}]},
        "extract": {
            "fields": {
                "deadline": {
                    "value": "2026-12-31",
                    "raw_text": "截止2026年12月31日",
                    "confidence": 0.9,
                },
                "program_name": {"value": "测试项目", "raw_text": "测试项目", "confidence": 0.8},
            }
        },
        "value": {
            "value_score": 85,
            "category_fit": 90,
            "suggested_category": "project_application",
            "reason": "值得关注",
            "evidence": "申报",
        },
    }

    def __init__(self, settings):
        self.settings = settings
        self.available = True
        self.calls: list[str] = []
        self.responses = copy.deepcopy(self.DEFAULT_RESPONSES)

    def chat_json(self, system: str, user: str, *, retries: int = 2) -> dict:
        from app import telemetry

        stage = telemetry.current_context().get("stage") or "unknown"
        self.calls.append(stage)
        return copy.deepcopy(self.responses.get(stage, {}))


class FakeRuntime:
    def __init__(self):
        self.available = True
        self.rerank_available = False
        self.calls = 0

    def embed_texts(self, texts):

        self.calls += 1
        return [[1.0, 0.0, 0.0, 0.0] for _ in texts]


def _pool(settings, llm=None, runtime=None):
    llm = llm or FakeLLM(settings)
    runtime = runtime or FakeRuntime()
    return StageWorkerPool(
        settings,
        worker_id="worker-a",
        llm=llm,
        runtime=runtime,
        namespace="news",
        sleep_fn=lambda _seconds: None,
    )


def _valid_classify_result():
    return {
        "category": "project_application",
        "category_confidence": 0.9,
        "category_engine": "llm",
        "industry": "next_gen_it",
        "industry_confidence": 0.8,
        "industry_engine": "llm",
    }


def test_cache_key_changes_for_every_semantic_component():
    base = dict(
        content_hash="sha256:" + "a" * 64,
        stage="tags",
        stage_version="tags-v1;1",
        schema_version="schema-v1",
        prompt_version="prompt-v1",
        model_version="model-v1",
        config_hash="config-v1",
        hash_version="news-analysis-input-v1",
        namespace="news",
    )
    baseline = stage_cache.build_stage_cache_key(**base)
    assert baseline == stage_cache.build_stage_cache_key(**base)
    mutations = {
        "article_id": "a" * 32,
        "stage_input_hash": "sha256:" + "e" * 64,
        "content_hash": "sha256:" + "b" * 64,
        "stage": "extract",
        "stage_version": "tags-v1;2",
        "schema_version": "schema-v2",
        "prompt_version": "prompt-v2",
        "model_version": "model-v2",
        "config_hash": "config-v2",
        "hash_version": "news-analysis-input-v2",
        "namespace": "other-ns",
    }
    seen = {baseline}
    assert baseline != stage_cache.build_stage_cache_key(**{**base, "article_id": "b" * 32})
    assert baseline != stage_cache.build_stage_cache_key(**{**base, "input_hash": "sha256:" + "f" * 64})
    for key, value in mutations.items():
        changed = dict(base)
        changed[key] = value
        new_key = stage_cache.build_stage_cache_key(**changed)
        assert new_key != baseline, key
        assert new_key not in seen, key
        seen.add(new_key)


def test_cache_components_invalidate_on_prompt_schema_and_config(tmp_path, monkeypatch):
    settings = _settings(tmp_path)
    content = "sha256:" + "9" * 64
    base = stage_cache.build_cache_key_for_stage(
        settings=settings, stage="tags", content_hash=content,
        stage_version="tags-v1;fixed",
    )
    # Config change -> config_hash differs.
    config_changed = stage_cache.build_cache_key_for_stage(
        settings=replace(settings, max_tags_per_article=9),
        stage="tags", content_hash=content, stage_version="tags-v1;fixed",
    )
    assert config_changed.config_hash != base.config_hash
    assert config_changed.cache_key != base.cache_key
    # Prompt version change -> prompt_version differs.
    import app.tagging as tagging

    monkeypatch.setattr(tagging, "TAGGING_PROMPT_VERSION", "tags-prompt-changed")
    prompt_changed = stage_cache.build_cache_key_for_stage(
        settings=settings, stage="tags", content_hash=content,
        stage_version="tags-v1;fixed",
    )
    assert prompt_changed.prompt_version != base.prompt_version
    assert prompt_changed.cache_key != base.cache_key
    # Schema/vocab file change -> schema_version differs.
    import shutil

    vocab_copy = tmp_path / "vocab-copy"
    shutil.copytree(settings.vocab_dir, vocab_copy)
    settings_copy = replace(settings, vocab_dir=vocab_copy)
    schema_a = stage_cache.build_cache_key_for_stage(
        settings=settings_copy, stage="extract", content_hash=content,
        stage_version="extract-v1;fixed",
    )
    schema_file = vocab_copy / "schemas" / "project_application.json"
    original = schema_file.read_text(encoding="utf-8")
    schema_file.write_text(original + " ", encoding="utf-8")
    schema_b = stage_cache.build_cache_key_for_stage(
        settings=settings_copy, stage="extract", content_hash=content,
        stage_version="extract-v1;fixed",
    )
    assert schema_b.schema_version != schema_a.schema_version
    assert schema_b.cache_key != schema_a.cache_key


def test_stage_cache_migration_additive_and_readonly_checks(tmp_path):
    # Old DB with article_embeddings missing WP7 signature columns.
    path = tmp_path / "old.db"
    import sqlite3

    raw = sqlite3.connect(path)
    raw.executescript(
        """
        CREATE TABLE analyzed_articles (
            article_id TEXT PRIMARY KEY, source TEXT NOT NULL, url TEXT NOT NULL,
            title TEXT NOT NULL, published_at TEXT, published_at_utc TEXT,
            content_length INTEGER NOT NULL DEFAULT 0, body TEXT,
            tag_engine TEXT, extract_engine TEXT, analyzed_at TEXT NOT NULL
        );
        CREATE TABLE runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT, started_at TEXT NOT NULL,
            finished_at TEXT, mode TEXT NOT NULL, scanned INTEGER NOT NULL DEFAULT 0,
            analyzed INTEGER NOT NULL DEFAULT 0, skipped INTEGER NOT NULL DEFAULT 0,
            errors INTEGER NOT NULL DEFAULT 0, detail TEXT
        );
        CREATE TABLE article_embeddings (
            article_id TEXT PRIMARY KEY, model TEXT NOT NULL, dim INTEGER NOT NULL,
            vector BLOB NOT NULL, text_hash TEXT NOT NULL, created_at TEXT NOT NULL
        );
        """
    )
    raw.commit()
    raw.close()
    db.init_db(path)
    conn = db.connect(path)
    try:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert {"stage_cache", "stage_cache_articles", "stage_cache_events", "near_duplicate_hints"} <= tables
        emb_cols = {r[1] for r in conn.execute("PRAGMA table_info(article_embeddings)")}
        assert {"content_hash", "hash_version", "preprocess_version"} <= emb_cols
        indexes = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='index'")}
        assert {
            "idx_stage_cache_expires", "idx_stage_cache_lru", "idx_stage_cache_stage",
            "idx_stage_cache_articles_article", "idx_stage_cache_events_created",
            "idx_stage_cache_events_event", "idx_near_duplicate_hints_article",
        } <= indexes
    finally:
        conn.close()
    db.init_db(path)
    db.init_db(path)
    # Read-only complete schema starts.
    conn = db.connect(path)
    conn.execute("PRAGMA journal_mode=DELETE")
    conn.commit()
    conn.close()
    os.chmod(path, stat.S_IREAD)
    try:
        db.init_db(path)
    finally:
        os.chmod(path, stat.S_IWRITE | stat.S_IREAD)
    # Read-only missing new table fails fast with its name.
    path2 = tmp_path / "ro-missing.db"
    db.init_db(path2)
    conn = db.connect(path2)
    conn.execute("DROP TABLE stage_cache")
    conn.execute("PRAGMA journal_mode=DELETE")
    conn.commit()
    conn.close()
    os.chmod(path2, stat.S_IREAD)
    try:
        with pytest.raises(RuntimeError) as ctx:
            db.init_db(path2)
        assert "stage_cache" in str(ctx.value) and "表" in str(ctx.value)
    finally:
        os.chmod(path2, stat.S_IWRITE | stat.S_IREAD)


def test_store_lookup_idempotent_validation_and_privacy_meta(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        components = stage_cache.build_cache_key_for_stage(
            settings=settings,
            stage="classify",
            content_hash="sha256:" + "c" * 64,
            hash_version="news-analysis-input-v1",
            stage_version="classify-v1;abc",
            namespace="news",
        )
        result = _valid_classify_result()
        assert stage_cache.store_stage_cache(
            conn, key=components, result=result, engine="llm", model="m",
            article_id="art-1", meta={"body": "SECRET_BODY", "prompt": "SECRET_PROMPT", "safe": 1},
            settings=settings, commit=True,
        ) is True
        assert stage_cache.store_stage_cache(
            conn, key=components, result=result, engine="llm", model="m",
            article_id="art-1", settings=settings, commit=True,
        ) is True
        assert conn.execute("SELECT COUNT(*) FROM stage_cache").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM stage_cache_articles").fetchone()[0] == 1
        columns = {r[1] for r in conn.execute("PRAGMA table_info(stage_cache)")}
        assert not ({"body", "prompt", "secret", "api_key"} & columns)
        row = dict(conn.execute("SELECT * FROM stage_cache").fetchone())
        assert "SECRET_BODY" not in row["result_json"] and "SECRET_PROMPT" not in row["result_json"]
        assert "SECRET_BODY" not in row["meta_json"] and "SECRET_PROMPT" not in row["meta_json"]
        hit = stage_cache.lookup_stage_cache(conn, key=components, article_id="art-1", settings=settings)
        assert hit is not None and hit.result == result and hit.engine == "llm" and hit.model == "m"
        again = stage_cache.lookup_stage_cache(conn, key=components, article_id="art-1", settings=settings)
        assert again is not None and again.hit_count == 2
        # Invalid schema never cached.
        bad_key = stage_cache.build_cache_key_for_stage(
            settings=settings, stage="classify", content_hash="sha256:" + "d" * 64,
            stage_version="classify-v1;abc",
        )
        assert stage_cache.store_stage_cache(
            conn, key=bad_key, result={"broken": True}, engine="llm", settings=settings, commit=True
        ) is False
        assert conn.execute("SELECT COUNT(*) FROM stage_cache WHERE cache_key=?", (bad_key.cache_key,)).fetchone()[0] == 0
        events = [dict(r) for r in conn.execute("SELECT event, reason FROM stage_cache_events").fetchall()]
        assert any(e["event"] == "schema_invalid" for e in events)
        assert any(e["event"] == "hit" for e in events)
    finally:
        conn.close()


def test_stage_cache_ttl_capacity_corrupt_and_article_revoke(tmp_path):
    settings = _settings(
        tmp_path, stage_cache_max_entries=2, stage_cache_ttl_seconds=60
    )
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        now = dt.datetime(2026, 12, 30, 0, 0, 0, tzinfo=dt.timezone.utc)
        keys = []
        for i in range(3):
            comp = stage_cache.build_cache_key_for_stage(
                settings=settings, stage="relevance", content_hash="sha256:" + str(i) * 64,
                stage_version="relevance-v1;x",
            )
            keys.append(comp)
            assert stage_cache.store_stage_cache(
                conn, key=comp,
                result={"relevance_score": 0.5, "relevance_engine": "llm", "relevance_reason": "ok"},
                engine="llm", model="m", article_id=f"a{i}", settings=settings,
                now=now + dt.timedelta(seconds=i), commit=True,
            )
        # max_entries=2 -> oldest evicted
        assert conn.execute("SELECT COUNT(*) FROM stage_cache").fetchone()[0] == 2
        assert stage_cache.lookup_stage_cache(conn, key=keys[0], settings=settings, now=now) is None
        assert stage_cache.lookup_stage_cache(conn, key=keys[1], settings=settings, now=now) is not None
        # TTL expiry removes row and records expired event.
        hit = stage_cache.lookup_stage_cache(
            conn, key=keys[2], settings=settings, now=now + dt.timedelta(seconds=120)
        )
        assert hit is None
        assert conn.execute("SELECT COUNT(*) FROM stage_cache WHERE cache_key=?", (keys[2].cache_key,)).fetchone()[0] == 0
        events = [dict(r) for r in conn.execute("SELECT event, reason FROM stage_cache_events").fetchall()]
        assert any(e["event"] == "evict" for e in events)
        assert any(e["event"] == "expired" for e in events)
        # Corrupt row fallback: tamper JSON/hash -> lookup returns None and deletes.
        comp = stage_cache.build_cache_key_for_stage(
            settings=settings, stage="tags", content_hash="sha256:" + "e" * 64,
            stage_version="tags-v1;x",
        )
        assert stage_cache.store_stage_cache(
            conn, key=comp,
            result={"hits": [], "tag_engine": ""}, engine="llm", model="m",
            article_id="art-corrupt", settings=settings, commit=True,
        )
        conn.execute("UPDATE stage_cache SET result_json='{broken', result_hash='bad' WHERE cache_key=?", (comp.cache_key,))
        conn.commit()
        assert stage_cache.lookup_stage_cache(conn, key=comp, settings=settings) is None
        assert conn.execute("SELECT COUNT(*) FROM stage_cache WHERE cache_key=?", (comp.cache_key,)).fetchone()[0] == 0
        # Shared cache entries: revoke one article keeps shared entry, revoke last deletes.
        comp2 = stage_cache.build_cache_key_for_stage(
            settings=settings, stage="relevance", content_hash="sha256:" + "f" * 64,
            stage_version="relevance-v1;x",
        )
        result = {"relevance_score": 0.4, "relevance_engine": "llm", "relevance_reason": "ok"}
        stage_cache.store_stage_cache(conn, key=comp2, result=result, engine="llm", model="m", article_id="x1", settings=settings, commit=True)
        stage_cache.store_stage_cache(conn, key=comp2, result=result, engine="llm", model="m", article_id="x2", settings=settings, commit=True)
        out = stage_cache.delete_article_cache(conn, namespace="news", article_id="x1", settings=settings)
        assert out["unlinked"] == 1 and out["deleted"] == 0
        assert conn.execute("SELECT COUNT(*) FROM stage_cache WHERE cache_key=?", (comp2.cache_key,)).fetchone()[0] == 1
        out2 = stage_cache.delete_article_cache(conn, namespace="news", article_id="x2", settings=settings)
        assert out2["deleted"] == 1
        assert conn.execute("SELECT COUNT(*) FROM stage_cache WHERE cache_key=?", (comp2.cache_key,)).fetchone()[0] == 0
        # Privacy purge deletes even shared entry.
        stage_cache.store_stage_cache(conn, key=comp2, result=result, engine="llm", model="m", article_id="p1", settings=settings, commit=True)
        stage_cache.store_stage_cache(conn, key=comp2, result=result, engine="llm", model="m", article_id="p2", settings=settings, commit=True)
        assert stage_cache.purge_stage_cache(conn, namespace="news", article_id="p1", settings=settings) == 1
        assert conn.execute("SELECT COUNT(*) FROM stage_cache WHERE cache_key=?", (comp2.cache_key,)).fetchone()[0] == 0
        stats = stage_cache.cache_stats(conn, settings=settings)
        assert stats["entries"]["total"] == 0
        assert "by_event" in stats["events"]
    finally:
        conn.close()


def test_worker_stage_cache_hit_zero_provider_calls_and_invalidation(tmp_path):
    settings = _settings(tmp_path, stage_cache_max_entries=100)
    art_a = _article("a" * 32)
    res = _ingest(settings, art_a, event_id="e-a")
    assert res["results"][0]["status"] == "accepted"
    llm1, rt1 = FakeLLM(settings), FakeRuntime()
    summary = _pool(settings, llm1, rt1).run_once()
    assert summary["succeeded"] == 7
    assert sorted(llm1.calls) == ["classify", "extract", "relevance", "tags", "value"]
    assert rt1.calls == 1
    rows = _rows(settings, "SELECT stage FROM stage_cache ORDER BY stage")
    assert {r["stage"] for r in rows} == {"classify", "extract", "normalize", "relevance", "tags", "value"}
    # Same article/content rerun: article-scoped stage cache hits -> zero LLM calls.
    art_b = _article("b" * 32)
    _reset_for_rerun(settings, "a" * 32)
    _ingest(settings, art_a, event_id="e-a-rerun")
    llm2, rt2 = FakeLLM(settings), FakeRuntime()
    summary2 = _pool(settings, llm2, rt2).run_once()
    assert summary2["succeeded"] == 7
    assert llm2.calls == [], llm2.calls
    assert rt2.calls == 0  # same article's existing embedding row is reused
    stage_rows_b = _rows(
        settings,
        "SELECT stage, engine FROM analysis_stage_runs WHERE article_id=? ORDER BY stage",
        ("a" * 32,),
    )
    by_stage = {r["stage"]: r["engine"] for r in stage_rows_b}
    for stage in ("normalize", "classify", "relevance", "tags", "extract", "value"):
        assert by_stage[stage] == "cache", (stage, by_stage)
    # Different article id with identical content must NOT share article-scoped cache.
    _ingest(settings, art_b, event_id="e-b")
    llm_b, rt_b = FakeLLM(settings), FakeRuntime()
    _pool(settings, llm_b, rt_b).run_once()
    assert sorted(llm_b.calls) == ["classify", "extract", "relevance", "tags", "value"]
    # Provider model change invalidates every LLM stage cache key.
    settings_model = replace(settings, llm_model="other-model")
    _reset_for_rerun(settings_model, "a" * 32)
    _ingest(settings_model, art_a, event_id="e-a-model")
    llm3, rt3 = FakeLLM(settings_model), FakeRuntime()
    _pool(settings_model, llm3, rt3).run_once()
    assert sorted(llm3.calls) == ["classify", "extract", "relevance", "tags", "value"]
    # Content change invalidates too.
    changed = _article("a" * 32, content="完全不同的正文 补贴 100 万元", raw_content="完全不同的正文 补贴 100 万元")
    _reset_for_rerun(settings, "a" * 32)
    _ingest(settings, changed, event_id="e-d")
    llm4, rt4 = FakeLLM(settings), FakeRuntime()
    _pool(settings, llm4, rt4).run_once()
    assert sorted(llm4.calls) == ["classify", "extract", "relevance", "tags", "value"]
    stats = stage_cache.cache_stats(
        db.connect(settings.db_path), settings=settings, hours=24
    )
    assert stats["events"]["by_event"].get("hit", 0) >= 6
    assert stats["entries"]["total"] >= 6


def test_worker_cache_corrupt_and_full_falls_back_to_normal_execution(tmp_path):
    settings = _settings(tmp_path, stage_cache_max_entries=100)
    _ingest(settings, _article("a" * 32), event_id="e-a")
    llm1, rt1 = FakeLLM(settings), FakeRuntime()
    _pool(settings, llm1, rt1).run_once()
    # Corrupt one cached stage result; worker must re-execute normally and replace it.
    conn = db.connect(settings.db_path)
    try:
        conn.execute("UPDATE stage_cache SET result_json='not-json', result_hash='deadbeef' WHERE stage='classify'")
        conn.commit()
    finally:
        conn.close()
    _reset_for_rerun(settings, "a" * 32)
    _ingest(settings, _article("a" * 32), event_id="e-a-rerun")
    llm2, rt2 = FakeLLM(settings), FakeRuntime()
    summary = _pool(settings, llm2, rt2).run_once()
    assert summary["succeeded"] == 7
    assert llm2.calls == ["classify"], llm2.calls
    events = _rows(settings, "SELECT event FROM stage_cache_events")
    assert any(r["event"] == "corrupt" for r in events)
    # The corrupted key was repaired with a valid schema result.
    cached = _rows(settings, "SELECT result_json FROM stage_cache WHERE stage='classify'")
    assert cached and cached[0]["result_json"].startswith("{")
    # Store failure path: even if cache write raises, the stage still completes.
    import app.stage_cache as sc_mod

    original = sc_mod.store_stage_cache

    def boom(*args, **kwargs):
        raise RuntimeError("cache full")

    sc_mod.store_stage_cache = boom
    try:
        _reset_for_rerun(settings, "a" * 32)
        _ingest(settings, _article("a" * 32, content="缓存写入失败回退正文", raw_content="缓存写入失败回退正文"), event_id="e-c")
        llm3, rt3 = FakeLLM(settings), FakeRuntime()
        summary3 = _pool(settings, llm3, rt3).run_once()
        assert summary3["succeeded"] == 7
        assert len(llm3.calls) == 5
    finally:
        sc_mod.store_stage_cache = original


def test_prune_old_data_cascades_article_cache_and_hints(tmp_path):
    settings = _settings(tmp_path, retention_days=1)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        db.save_analysis(
            conn, article_id="old-1", source="s", url="https://example.com/o",
            title="旧文章", published_at="2020-01-01 00:00:00",
            published_at_utc="2020-01-01 00:00:00", content_length=4,
            tag_engine="rules", extract_engine="rules", tags=[],
            extractions=[], category="other", body="旧正文",
        )
        conn.execute("UPDATE analyzed_articles SET analyzed_at='2020-01-01 00:00:00' WHERE article_id='old-1'")
        comp = stage_cache.build_cache_key_for_stage(
            settings=settings, stage="classify", content_hash="sha256:" + "1" * 64,
            stage_version="classify-v1;x",
        )
        stage_cache.store_stage_cache(
            conn, key=comp, result=_valid_classify_result(), engine="llm", model="m",
            article_id="old-1", settings=settings, commit=True,
        )
        stage_cache.store_stage_cache(
            conn, key=comp, result=_valid_classify_result(), engine="llm", model="m",
            article_id="new-1", settings=settings, commit=True,
        )
        conn.execute(
            "INSERT INTO near_duplicate_hints (namespace, article_id, candidate_article_id, method, distance, similarity, detected_at)"
            " VALUES ('news','old-1','new-1','simhash64-v1',2,0.96,'2026-01-01T00:00:00.000Z')"
        )
        conn.commit()
        dry = db.prune_old_data(conn, retention_days=1, dry_run=True)
        assert dry["deleted"]["stage_cache_articles"] >= 1
        assert dry["deleted"]["near_duplicate_hints"] >= 1
        real = db.prune_old_data(conn, retention_days=1, dry_run=False)
        assert real["deleted"]["analyzed_articles"] == 1
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM stage_cache_articles WHERE article_id='old-1'").fetchone()[0] == 0
        # Shared entry remains because new-1 is not pruned.
        assert conn.execute("SELECT COUNT(*) FROM stage_cache WHERE cache_key=?", (comp.cache_key,)).fetchone()[0] == 1
        # Exclusively linked artifact is removed.
        comp_old = stage_cache.build_cache_key_for_stage(
            settings=settings, stage="tags", content_hash="sha256:" + "2" * 64,
            stage_version="tags-v1;x",
        )
        stage_cache.store_stage_cache(
            conn, key=comp_old, result={"hits": [], "tag_engine": ""}, engine="llm", model="m",
            article_id="old-2", settings=settings, commit=True,
        )
        db.save_analysis(
            conn, article_id="old-2", source="s", url="https://example.com/o2",
            title="旧文章2", published_at="2020-01-01 00:00:00",
            published_at_utc="2020-01-01 00:00:00", content_length=4,
            tag_engine="rules", extract_engine="rules", tags=[],
            extractions=[], category="other", body="旧正文2",
        )
        conn.execute("UPDATE analyzed_articles SET analyzed_at='2020-01-01 00:00:00' WHERE article_id='old-2'")
        conn.commit()
        db.prune_old_data(conn, retention_days=1, dry_run=False)
        assert conn.execute("SELECT COUNT(*) FROM stage_cache WHERE cache_key=?", (comp_old.cache_key,)).fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM near_duplicate_hints").fetchone()[0] == 0
    finally:
        conn.close()


def test_near_duplicate_hints_are_metrics_only_and_never_merge(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        base_text = "关于2026年度人工智能专项项目申报的通知，截止2026年12月31日，补贴100万元，联系电话010-88886666。"
        similar = "关于2026年度人工智能专项项目申报的通知，截止2026年12月30日，补贴100万元，联系电话010-88886666。"
        different = "完全无关的体育新闻：足球比赛结果公布。"
        for aid, body in (("n1", base_text), ("n2", similar), ("n3", different), ("n4", base_text)):
            db.save_analysis(
                conn, article_id=aid, source="s", url=f"https://example.com/{aid}",
                title=body[:20], published_at="2026-01-01 00:00:00",
                published_at_utc="2026-01-01 00:00:00", content_length=len(body),
                tag_engine="rules", extract_engine="rules", tags=[],
                extractions=[], category="other", body=body,
            )
        # Strict hash matches WP3 contract and separates content.
        exact_a, hv_a = similarity.strict_content_hash(
            source="s", title="t", body=base_text,
            published_at="2026-01-01 00:00:00", published_at_utc="2026-01-01 00:00:00",
        )
        exact_b, hv_b = similarity.strict_content_hash(
            source="s", title="t", body=base_text,
            published_at="2026-01-01 00:00:00", published_at_utc="2026-01-01 00:00:00",
        )
        changed, _ = similarity.strict_content_hash(
            source="s", title="t", body=similar,
            published_at="2026-01-01 00:00:00", published_at_utc="2026-01-01 00:00:00",
        )
        assert exact_a == exact_b and hv_a == hv_b and exact_a != changed
        assert similarity.simhash64(base_text) == similarity.simhash64(base_text)
        assert similarity.hamming_distance(similarity.simhash64(base_text), similarity.simhash64(different)) > 8
        assert similarity.minhash_jaccard(
            similarity.minhash_signature(base_text), similarity.minhash_signature(base_text)
        ) == 1.0
        # Strict hash values for two identical and two different announcements.
        conn.execute(
            "UPDATE analyzed_articles SET content_hash=? WHERE article_id IN ('n1','n4')",
            (exact_a,),
        )
        conn.execute(
            "UPDATE analyzed_articles SET content_hash=? WHERE article_id IN ('n2','n3')",
            (analysis_contract.sha256_prefixed("other"),),
        )
        conn.commit()
        # analyzed_articles has no status column; snapshot full rows.
        before_rows = {
            r["article_id"]: dict(r)
            for r in conn.execute("SELECT * FROM analyzed_articles ORDER BY article_id").fetchall()
        }
        pairs = similarity.scan_near_duplicates(conn, threshold=12, max_articles=100)
        assert pairs, "near duplicates should be detected"
        assert any({p["article_id"], p["candidate_article_id"]} == {"n1", "n2"} for p in pairs)
        assert any(
            {p["article_id"], p["candidate_article_id"]} == {"n1", "n4"} and p["exact_match"]
            for p in pairs
        )
        # Hints persisted; user-visible rows are byte-for-byte unchanged and never merged.
        hints = conn.execute("SELECT COUNT(*) FROM near_duplicate_hints").fetchone()[0]
        assert hints == len(pairs)
        after_rows = {
            r["article_id"]: dict(r)
            for r in conn.execute("SELECT * FROM analyzed_articles ORDER BY article_id").fetchall()
        }
        assert before_rows == after_rows
        assert set(after_rows) == {"n1", "n2", "n3", "n4"}
        assert similarity.hint_stats(conn)["total"] == hints
        # Per-article detection records hints only for that article.
        more = similarity.detect_for_article(
            conn, article_id="n3", title=different[:20], body=different, threshold=64
        )
        assert any(p["article_id"] == "n3" or p["candidate_article_id"] == "n3" for p in more)
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0] == 4
    finally:
        conn.close()


class FailingLLM:
    """Provider outage: every LLM stage falls back to rules (degraded)."""

    def __init__(self):
        self.available = True
        self.calls = []

    def chat_json(self, system: str, user: str, *, retries: int = 2) -> dict:
        self.calls.append("fail")
        raise LLMError("provider down", status="network_error")


def test_degraded_fallback_results_are_not_cached_and_provider_recovery_retries(tmp_path):
    settings = _settings(tmp_path, stage_cache_max_entries=100)
    _ingest(settings, _article("a" * 32), event_id="e-deg-1")
    fail_llm = FailingLLM()
    pool = _pool(settings, fail_llm, FakeRuntime())
    summary = pool.run_once()
    assert summary["succeeded"] == 7
    # Degraded fallbacks must not be persisted into stage_cache (normalize ok).
    cached = _rows(settings, "SELECT stage, engine, degraded FROM stage_cache")
    assert all(r["stage"] == "normalize" for r in cached), cached
    stages_a = {r["stage"]: r for r in _rows(settings, "SELECT * FROM analysis_stage_runs WHERE article_id=?", ("a" * 32,))}
    assert stages_a["classify"]["engine"] == "rules"
    assert stages_a["classify"]["degraded"] == 1
    # Provider recovers: same article must call LLM again (degraded result was not cached).
    _reset_for_rerun(settings, "a" * 32)
    _ingest(settings, _article("a" * 32), event_id="e-deg-2")
    healthy_llm, healthy_rt = FakeLLM(settings), FakeRuntime()
    pool2 = _pool(settings, healthy_llm, healthy_rt)
    summary2 = pool2.run_once()
    assert summary2["succeeded"] == 7
    assert sorted(healthy_llm.calls) == ["classify", "extract", "relevance", "tags", "value"]
    assert healthy_rt.calls == 0  # embedding for the same article already exists
    cached2 = _rows(settings, "SELECT stage, engine, degraded FROM stage_cache")
    llm_cached = {r["stage"] for r in cached2 if r["engine"] == "llm"}
    assert {"classify", "relevance", "tags", "extract", "value"} <= llm_cached
    assert all(r["degraded"] == 0 for r in cached2)
    # Now primary LLM results may be cached: same-article rerun is zero-call.
    _reset_for_rerun(settings, "a" * 32)
    _ingest(settings, _article("a" * 32), event_id="e-deg-3")
    healthy_llm2, healthy_rt2 = FakeLLM(settings), FakeRuntime()
    pool3 = _pool(settings, healthy_llm2, healthy_rt2)
    pool3.run_once()
    assert healthy_llm2.calls == []
    stages_c = {
        r["stage"]: r
            for r in _rows(settings, "SELECT * FROM analysis_stage_runs WHERE article_id=?", ("a" * 32,))
    }
    for stage in ("classify", "relevance", "tags", "extract", "value"):
        assert stages_c[stage]["engine"] == "cache"
        assert stages_c[stage]["degraded"] == 0
    events = _rows(
        settings,
        "SELECT stage, engine, cache_hit, status FROM llm_stage_events"
        " WHERE engine='cache' AND stage IN ('classify','relevance','tags','extract','value')",
    )
    assert events and all(int(r["cache_hit"]) == 1 for r in events), events
    assert all(r["status"] == "success" for r in events)
    report = stage_cache.cache_stats(db.connect(settings.db_path), settings=settings, hours=24)
    assert report["events"]["by_event"].get("skip", 0) >= 1


def test_store_and_lookup_reject_degraded_cache_rows(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        comp = stage_cache.build_cache_key_for_stage(
            settings=settings, stage="classify", content_hash="sha256:" + "7" * 64,
            stage_version="classify-v1;x",
        )
        assert stage_cache.store_stage_cache(
            conn, key=comp, result=_valid_classify_result(), engine="rules",
            model="m", degraded=True, article_id="a1", settings=settings, commit=True,
        ) is False
        assert conn.execute("SELECT COUNT(*) FROM stage_cache").fetchone()[0] == 0
        # Even a manually inserted legacy degraded row is rejected/deleted on lookup.
        conn.execute(
            "INSERT INTO stage_cache (cache_key, namespace, content_hash, hash_version, stage,"
            " stage_version, schema_version, prompt_version, model_version, config_hash,"
            " result_json, result_hash, engine, model, degraded, fallback_reason, meta_json,"
            " created_at, updated_at, expires_at, size_bytes)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                comp.cache_key, "news", comp.content_hash, comp.hash_version, "classify",
                "classify-v1;x", comp.schema_version, comp.prompt_version, comp.model_version,
                comp.config_hash,
                analysis_contract.canonical_json(_valid_classify_result()),
                analysis_contract.sha256_prefixed(
                    analysis_contract.canonical_json(_valid_classify_result())
                ),
                "rules", "m", 1, "rules", "{}", "2026-12-30T00:00:00.000Z",
                "2026-12-30T00:00:00.000Z", "2099-01-01T00:00:00.000Z", 10,
            ),
        )
        conn.commit()
        hit = stage_cache.lookup_stage_cache(conn, key=comp, settings=settings)
        assert hit is None
        assert conn.execute("SELECT COUNT(*) FROM stage_cache").fetchone()[0] == 0
        events = [dict(r) for r in conn.execute("SELECT event, reason FROM stage_cache_events").fetchall()]
        assert any(e["event"] == "invalidate" and "degraded" in e["reason"] for e in events)
    finally:
        conn.close()


def test_ttl_zero_disables_cache_never_eternal(tmp_path):
    settings = _settings(tmp_path, stage_cache_ttl_seconds=0)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        comp = stage_cache.build_cache_key_for_stage(
            settings=settings, stage="relevance", content_hash="sha256:" + "8" * 64,
            stage_version="relevance-v1;x",
        )
        result = {"relevance_score": 0.5, "relevance_engine": "llm", "relevance_reason": "ok"}
        assert stage_cache.store_stage_cache(
            conn, key=comp, result=result, engine="llm", model="m",
            article_id="a1", settings=settings, commit=True,
        ) is False
        assert conn.execute("SELECT COUNT(*) FROM stage_cache").fetchone()[0] == 0
        assert stage_cache.lookup_stage_cache(conn, key=comp, settings=settings) is None
        # Direct store ttl_seconds=0 also disabled even with normal settings.
        normal = _settings(tmp_path)
        assert stage_cache.store_stage_cache(
            conn, key=comp, result=result, engine="llm", model="m",
            settings=normal, ttl_seconds=0, commit=True,
        ) is False
        events = [dict(r) for r in conn.execute("SELECT event, reason FROM stage_cache_events").fetchall()]
        assert any(e["event"] == "skip" and e["reason"] == "ttl_disabled" for e in events)
        # S1r: pre-existing unexpired rows must not hit when settings TTL=0.
        normal = _settings(tmp_path)
        assert stage_cache.store_stage_cache(
            conn, key=comp, result=result, engine="llm", model="m",
            article_id="a-ttl0", settings=normal, commit=True,
        ) is True
        assert conn.execute("SELECT COUNT(*) FROM stage_cache").fetchone()[0] == 1
        assert stage_cache.lookup_stage_cache(conn, key=comp, settings=settings) is None
        assert conn.execute("SELECT COUNT(*) FROM stage_cache").fetchone()[0] == 1
    finally:
        conn.close()


def test_namespace_is_part_of_cache_key_and_namespace_purge_has_no_dangling_links(tmp_path):
    settings = _settings(tmp_path)
    base_hash = "sha256:" + "6" * 64
    k_news = stage_cache.build_cache_key_for_stage(
        settings=settings, stage="classify", content_hash=base_hash,
        stage_version="classify-v1;x", namespace="news",
    )
    k_other = stage_cache.build_stage_cache_key(
        content_hash=base_hash, stage="classify", stage_version="classify-v1;x",
        schema_version=k_news.schema_version, prompt_version=k_news.prompt_version,
        model_version=k_news.model_version, config_hash=k_news.config_hash,
        hash_version=k_news.hash_version, namespace="other",
    )
    assert k_news.cache_key != k_other
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        # Same cache_key shared across namespaces (old data): purge news keeps other's association valid.
        stage_cache.store_stage_cache(
            conn, key=k_news, result=_valid_classify_result(), engine="llm", model="m",
            article_id="a1", namespace="news", settings=settings, commit=True,
        )
        conn.execute(
            "INSERT OR IGNORE INTO stage_cache_articles (cache_key, namespace, article_id, content_hash, linked_at)"
            " VALUES (?,?,?,?,?)",
            (k_news.cache_key, "other", "a2", base_hash, "2026-12-30T00:00:00.000Z"),
        )
        conn.commit()
        removed = stage_cache.purge_stage_cache(conn, namespace="news", settings=settings)
        assert removed == 0
        assert conn.execute("SELECT COUNT(*) FROM stage_cache WHERE cache_key=?", (k_news.cache_key,)).fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM stage_cache_articles WHERE namespace='news'").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM stage_cache_articles WHERE namespace='other'").fetchone()[0] == 1
        assert conn.execute(
            "SELECT COUNT(*) FROM stage_cache_articles a LEFT JOIN stage_cache c"
            " ON c.cache_key=a.cache_key WHERE c.cache_key IS NULL"
        ).fetchone()[0] == 0
    finally:
        conn.close()


def test_prune_stage_cache_evicts_expired_and_bounds_event_table(tmp_path):
    from app import prune as prune_mod

    settings = _settings(tmp_path, retention_days=1, stage_cache_event_retention_days=7)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        comp = stage_cache.build_cache_key_for_stage(
            settings=settings, stage="relevance", content_hash="sha256:" + "5" * 64,
            stage_version="relevance-v1;x",
        )
        result = {"relevance_score": 0.5, "relevance_engine": "llm", "relevance_reason": "ok"}
        now = dt.datetime(2026, 12, 30, tzinfo=dt.timezone.utc)
        stage_cache.store_stage_cache(
            conn, key=comp, result=result, engine="llm", model="m",
            article_id="a1", settings=settings, now=now, ttl_seconds=10, commit=True,
        )
        conn.execute(
            "INSERT INTO stage_cache_events (created_at, kind, event, reason) VALUES (?,?,?,?)",
            ("2020-01-01T00:00:00.000Z", "stage", "old_event", "old"),
        )
        conn.execute(
            "INSERT INTO stage_cache_events (created_at, kind, event, reason) VALUES (?,?,?,?)",
            ("2026-12-30T00:00:00.000Z", "stage", "new_event", "new"),
        )
        conn.commit()
        pruned = stage_cache.prune_stage_cache(
            conn, settings=settings, now=now + dt.timedelta(seconds=30), commit=True
        )
        assert pruned["entries_removed"] >= 1
        assert pruned["events_removed"] >= 1
        assert conn.execute("SELECT COUNT(*) FROM stage_cache_events WHERE event='old_event'").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM stage_cache_events WHERE event='new_event'").fetchone()[0] == 1
        assert conn.execute("SELECT COUNT(*) FROM stage_cache").fetchone()[0] == 0
    finally:
        conn.close()
    # prune.prune wiring also runs cache maintenance (events older than retention days).
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "INSERT INTO stage_cache_events (created_at, kind, event, reason) VALUES (?,?,?,?)",
            ("2020-01-01T00:00:00.000Z", "stage", "ancient_event", "old"),
        )
        conn.commit()
    finally:
        conn.close()
    out = prune_mod.prune(settings, days=1)
    assert out.get("cache_pruned", {}).get("events_removed", 0) >= 1
    conn = db.connect(settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM stage_cache_events WHERE event='ancient_event'").fetchone()[0] == 0
    finally:
        conn.close()


def test_similarity_exact_match_empty_text_config_and_list_title_hash(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        body = "关于2026年度人工智能专项项目申报的通知，截止2026年12月31日，补贴100万元。"
        for aid in ("y1", "y3"):
            db.save_analysis(
                conn, article_id=aid, source="s", url=f"https://example.com/{aid}",
                title="申报通知", published_at="2026-01-01 00:00:00",
                published_at_utc="2026-01-01 00:00:00", content_length=len(body),
                tag_engine="rules", extract_engine="rules", tags=[], extractions=[],
                category="other", body=body,
            )
        h, hv = db.embedding_source_signature(
            content_hash=None, hash_version=None, title="申报通知", body=body
        )
        conn.execute(
            "UPDATE analyzed_articles SET content_hash=?, hash_version=? WHERE article_id IN ('y1','y3')",
            (h, hv),
        )
        conn.commit()
        pairs = similarity.detect_for_article(
            conn, article_id="y1", title="申报通知", body=body, threshold=8
        )
        pair = next((p for p in pairs if {p["article_id"], p["candidate_article_id"]} == {"y1", "y3"}), None)
        assert pair is not None and pair["exact_match"] is True
        assert pair["article_content_hash"] == h and pair["candidate_content_hash"] == h
        row = dict(conn.execute(
            "SELECT exact_match, article_content_hash, candidate_content_hash FROM near_duplicate_hints"
            " WHERE {article_id,candidate_article_id}=? LIMIT 1"
            .replace("WHERE {article_id,candidate_article_id}=?", "WHERE (article_id=? OR candidate_article_id=?)")
            .replace("LIMIT 1", "ORDER BY id DESC LIMIT 1"),
            ("y1", "y3"),
        ).fetchone())
        assert row["exact_match"] == 1 and row["article_content_hash"] == h
        # Empty/whitespace bodies never form spurious distance=0 pairs.
        for aid in ("x1", "x2"):
            db.save_analysis(
                conn, article_id=aid, source="s", url=f"https://example.com/{aid}",
                title="   ", published_at="2026-01-01 00:00:00",
                published_at_utc="2026-01-01 00:00:00", content_length=0,
                tag_engine="rules", extract_engine="rules", tags=[], extractions=[],
                category="other", body="   ",
            )
        before_hints = conn.execute("SELECT COUNT(*) FROM near_duplicate_hints").fetchone()[0]
        empty_pairs = similarity.scan_near_duplicates(conn, threshold=64, max_articles=50)
        assert not any({p["article_id"], p["candidate_article_id"]} == {"x1", "x2"} for p in empty_pairs)
        assert conn.execute("SELECT COUNT(*) FROM near_duplicate_hints").fetchone()[0] == before_hints
        # Config switch disables detection entry (no writes).
        disabled = replace(settings, near_duplicate_hints_enabled=False)
        assert similarity.detect_with_settings(
            conn, disabled, article_id="y1", title="申报通知", body=body
        ) == []
        # Strict hash respects list_title fallback like WP3 snapshot.
        h1, _ = similarity.strict_content_hash(
            source="s", title="", list_title="列表标题", body=body,
            published_at="2026-01-01 00:00:00", published_at_utc="2026-01-01 00:00:00",
        )
        snapshot = analysis_contract.compute_analysis_snapshot(
            namespace="news", source="s", title="", list_title="列表标题",
            content=body, raw_content=body,
            publish_time="2026-01-01 00:00:00", publish_time_utc="2026-01-01 00:00:00",
        )
        assert h1 == snapshot["content_hash"]
    finally:
        conn.close()


def test_sqlite_write_failure_trigger_falls_back_but_stage_succeeds(tmp_path):
    settings = _settings(tmp_path, stage_cache_max_entries=100)
    _ingest(settings, _article("a" * 32), event_id="e-full")
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "CREATE TRIGGER wp7_block_cache BEFORE INSERT ON stage_cache"
            " BEGIN SELECT RAISE(ABORT, 'cache full'); END"
        )
        conn.commit()
    finally:
        conn.close()
    llm, rt = FakeLLM(settings), FakeRuntime()
    summary = _pool(settings, llm, rt).run_once()
    assert summary["succeeded"] == 7
    assert sorted(llm.calls) == ["classify", "extract", "relevance", "tags", "value"]
    assert _rows(settings, "SELECT COUNT(*) AS n FROM stage_cache")[0]["n"] == 0
    events = _rows(settings, "SELECT event FROM stage_cache_events")
    assert any(r["event"] == "fallback" for r in events)



def test_stage_cache_savings_by_stage_and_evidence_span_persisted(tmp_path):
    settings = _settings(tmp_path, stage_cache_max_entries=100)
    art = _article("a" * 32)
    _ingest(settings, art, event_id="e-a")
    llm1, rt1 = FakeLLM(settings), FakeRuntime()
    summary = _pool(settings, llm1, rt1).run_once()
    assert summary["succeeded"] == 7
    # Extraction fields carry an original-character evidence span into the cached result.
    extract_row = _rows(settings, "SELECT result_json FROM stage_cache WHERE stage='extract'")
    assert extract_row
    import json as _json

    payload = _json.loads(extract_row[0]["result_json"])
    fields = {
        f["name"]: f
        for item in payload["results"]
        for f in item.get("fields", [])
    }
    deadline = fields.get("deadline") or {}
    assert "evidence_span" in deadline, fields
    span = deadline["evidence_span"]
    body = art["content"]
    assert 0 <= span["start"] < span["end"] <= len(body)
    assert body[span["start"]:span["end"]] == str(deadline["raw_text"])
    # Same article/content rerun: all LLM stages hit cache (no provider call).
    _reset_for_rerun(settings, "a" * 32)
    _ingest(settings, _article("a" * 32), event_id="e-a-rerun")
    llm2, rt2 = FakeLLM(settings), FakeRuntime()
    _pool(settings, llm2, rt2).run_once()
    assert llm2.calls == []
    # Metrics expose avoided provider attempts/tokens by stage, with hit latency.
    conn = db.connect(settings.db_path)
    try:
        stats = stage_cache.cache_stats(conn, settings=settings, hours=24)
        savings = stats["savings"]
        assert savings["avoided_provider_attempts"] >= 5
        assert savings["estimated_avoided_tokens"] > 0
        for stage in ("classify", "relevance", "tags", "extract", "value"):
            bucket = savings["by_stage"].get(stage)
            assert bucket and bucket["avoided_provider_attempts"] >= 1, (stage, savings)
            assert bucket["estimated_avoided_tokens"] > 0
        assert "normalize" not in savings["by_stage"]
        assert stats["events"]["hit_latency_ms"]["count"] >= 5
        ev = conn.execute(
            "SELECT stage, avoided_attempts, avoided_tokens, worker_id"
            " FROM stage_cache_events WHERE event='hit' AND stage='classify'"
        ).fetchone()
        assert ev is not None
        assert int(ev["avoided_attempts"]) == 1 and int(ev["avoided_tokens"]) > 0
        assert ev["worker_id"]
    finally:
        conn.close()
    # A fresh DB with no cache activity must not report any savings/hits.
    fresh = _settings(tmp_path / "fresh", stage_cache_enabled=True)
    db.init_db(fresh.db_path)
    conn = db.connect(fresh.db_path)
    try:
        empty = stage_cache.cache_stats(conn, settings=fresh, hours=24)
        assert empty["savings"]["avoided_provider_attempts"] == 0
        assert empty["savings"]["estimated_avoided_tokens"] == 0
        assert empty["events"]["hit_rate"] == 0.0
        assert empty["events"]["hit_latency_ms"]["count"] == 0
    finally:
        conn.close()


def test_canary_routing_and_upstream_mode_invalidate_stage_cache(tmp_path):
    from app import stage_routing

    settings = _settings(tmp_path)
    content = "sha256:" + "7" * 64
    aid = "a" * 32
    base0 = replace(settings, tags_engine_mode="rules", tags_canary_percent=0.0)
    base100 = replace(settings, tags_engine_mode="rules", tags_canary_percent=100.0)
    k0 = stage_cache.build_cache_key_for_stage(
        settings=base0, stage="tags", content_hash=content,
        stage_version="tags-v1;x", article_id=aid, source="src",
    )
    k100 = stage_cache.build_cache_key_for_stage(
        settings=base100, stage="tags", content_hash=content,
        stage_version="tags-v1;x", article_id=aid, source="src",
    )
    assert k0.config_hash != k100.config_hash
    assert k0.cache_key != k100.cache_key
    # 50% canary: two same-content articles split rules/legacy -> distinct cache keys.
    half = replace(settings, tags_engine_mode="rules", tags_canary_percent=50.0)
    rules_id = legacy_id = ""
    for i in range(2000):
        candidate = f"{i:032x}"[-32:]
        route = stage_routing.resolve_stage_route(
            half, "tags", source="src", article_id=candidate
        )
        if route.primary == "rules" and not rules_id:
            rules_id = candidate
        if route.primary == "legacy" and not legacy_id:
            legacy_id = candidate
        if rules_id and legacy_id:
            break
    assert rules_id and legacy_id
    k_rules = stage_cache.build_cache_key_for_stage(
        settings=half, stage="tags", content_hash=content,
        stage_version="tags-v1;x", article_id=rules_id, source="src",
    )
    k_legacy = stage_cache.build_cache_key_for_stage(
        settings=half, stage="tags", content_hash=content,
        stage_version="tags-v1;x", article_id=legacy_id, source="src",
    )
    assert k_rules.cache_key != k_legacy.cache_key
    assert k_rules.cache_key == stage_cache.build_cache_key_for_stage(
        settings=half, stage="tags", content_hash=content,
        stage_version="tags-v1;x", article_id=rules_id, source="src",
    ).cache_key
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        tags_result = {
            "hits": [{
                "tag": "project_application", "confidence": 0.9,
                "evidence": "申报", "engine": "llm",
            }],
            "tag_engine": "llm",
        }
        assert stage_cache.store_stage_cache(
            conn, key=k_legacy, result=tags_result, engine="llm", model="m",
            article_id=legacy_id, settings=half, commit=True,
        )
        # Legacy LLM row must not be visible to the rules-routed article.
        assert stage_cache.lookup_stage_cache(
            conn, key=k_rules, article_id=rules_id, settings=half
        ) is None
        assert not stage_cache.cache_hit_route_compatible(
            "tags", half, article_id=rules_id, source="src", cached_engine="llm"
        )
        assert stage_cache.cache_hit_route_compatible(
            "tags", half, article_id=legacy_id, source="src", cached_engine="llm"
        )
    finally:
        conn.close()
    # Upstream classify mode change invalidates all downstream stage cache keys
    # and WP3 stage versions (no stale cached tags/extract/value from old classify).
    legacy = replace(settings, classify_engine_mode="legacy")
    rules = replace(settings, classify_engine_mode="rules")
    for stage in ("tags", "extract", "relevance", "value"):
        ka = stage_cache.build_cache_key_for_stage(
            settings=legacy, stage=stage, content_hash=content,
            stage_version=f"{stage}-v1;x", article_id=aid, source="src",
        )
        kb = stage_cache.build_cache_key_for_stage(
            settings=rules, stage=stage, content_hash=content,
            stage_version=f"{stage}-v1;x", article_id=aid, source="src",
        )
        assert kb.cache_key != ka.cache_key, stage
    versions_legacy = ingest.stage_versions(legacy)
    versions_rules = ingest.stage_versions(rules)
    for stage in ("classify", "relevance", "tags", "extract", "value"):
        assert versions_rules[stage] != versions_legacy[stage], stage


def test_worker_canary_rules_article_does_not_reuse_legacy_llm_cache(tmp_path):
    from app import stage_routing

    settings = _settings(tmp_path, stage_cache_max_entries=100)
    half = replace(settings, tags_engine_mode="rules", tags_canary_percent=50.0)
    rules_id = legacy_id = ""
    for i in range(2000):
        aid = f"{i:032x}"[-32:]
        route = stage_routing.resolve_stage_route(
            half, "tags", source="src", article_id=aid
        )
        if route.primary == "rules" and not rules_id:
            rules_id = aid
        if route.primary == "legacy" and not legacy_id:
            legacy_id = aid
        if rules_id and legacy_id:
            break
    assert rules_id and legacy_id
    _ingest(half, _article(legacy_id), event_id="e-canary-legacy")
    llm1 = FakeLLM(half)
    _pool(half, llm1, FakeRuntime()).run_once()
    assert "tags" in llm1.calls
    # Same content routed to rules must not hit the legacy article's LLM cache.
    _ingest(half, _article(rules_id), event_id="e-canary-rules")
    llm2 = FakeLLM(half)
    _pool(half, llm2, FakeRuntime()).run_once()
    assert "tags" not in llm2.calls, llm2.calls
    rows = _rows(
        settings,
        "SELECT stage, engine FROM analysis_stage_runs WHERE article_id=? ORDER BY stage",
        (rules_id,),
    )
    by_stage = {r["stage"]: r["engine"] for r in rows}
    assert by_stage["tags"] == "rules", by_stage
    # A tags cache row for the legacy route must not be served to rules route.
    legacy_cache = _rows(
        settings,
        "SELECT cache_key FROM stage_cache WHERE stage='tags'",
    )
    assert all(
        r["cache_key"] != stage_cache.build_cache_key_for_stage(
            settings=half, stage="tags",
            content_hash=ingest.build_reconcile_event(
                namespace="news", article=_article(rules_id), event_id="probe"
            )["content_hash"],
            stage_version=ingest.stage_versions(half)["tags"],
            article_id=rules_id, source="src",
        ).cache_key
        for r in legacy_cache
    )


def test_worker_prompt_change_misses_cache_end_to_end(tmp_path, monkeypatch):
    import app.tagging as tagging

    settings = _settings(tmp_path, stage_cache_max_entries=100)
    _ingest(settings, _article("a" * 32), event_id="e-a")
    llm1 = FakeLLM(settings)
    _pool(settings, llm1, FakeRuntime()).run_once()
    assert sorted(llm1.calls) == ["classify", "extract", "relevance", "tags", "value"]
    # Prompt version bump changes stage version + cache key -> worker must re-run
    # affected stages even for identical content.
    monkeypatch.setattr(tagging, "TAGGING_PROMPT_VERSION", "tags-prompt-v2-e2e")
    _reset_for_rerun(settings, "a" * 32)
    _ingest(settings, _article("a" * 32), event_id="e-a-prompt")
    llm2 = FakeLLM(settings)
    _pool(settings, llm2, FakeRuntime()).run_once()
    assert "tags" in llm2.calls
    # Other unaffected stages still hit the persistent cache for same content.
    assert "classify" not in llm2.calls
    stage_rows = _rows(
        settings,
        "SELECT stage, engine FROM analysis_stage_runs WHERE article_id=? ORDER BY stage",
        ("a" * 32,),
    )
    by_stage = {r["stage"]: r["engine"] for r in stage_rows}
    assert by_stage["tags"] == "llm"
    assert by_stage["classify"] == "cache"


def test_worker_prune_throttled_between_run_once_calls(tmp_path, monkeypatch):
    settings = _settings(tmp_path)
    _ingest(settings, _article("a" * 32), event_id="e-a")
    calls = []
    original = stage_cache.prune_stage_cache

    def counting(*args, **kwargs):
        calls.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(stage_cache, "prune_stage_cache", counting)
    pool = _pool(settings)
    pool.run_once()
    pool.run_once()
    pool.run_once()
    assert len(calls) == 1
    pool._last_cache_prune_at -= 1000
    pool.run_once()
    assert len(calls) == 2
