"""WP3 T1: legacy analyze_batch persistent stage cache integration.

Covers article-scoped/cache-key factors, zero-provider cache hits with output
parity, disabled/ttl=0 switches, degraded/rule non-caching, corrupt fallback,
store-failure fallback, and concurrent same-key single-flight.
"""

from __future__ import annotations

import copy
import shutil
import threading
import time
from dataclasses import replace
from pathlib import Path

import pytest

from app import db, stage_cache
from app.llm import LLMError
from app.news_client import NewsArticle
from app.settings import load_settings


def _settings(tmp_path: Path, **overrides):
    base = dict(
        data_dir=tmp_path,
        news_source_mode="live",
        llm_api_key="sk-test-fake-key",
        llm_model="test-model",
        api_key="",
        require_auth=False,
        admin_password="",
        stage_queue_mode="off",
        embedding_dim=4,
        stage_cache_enabled=True,
    )
    base.update(overrides)
    return replace(load_settings(), **base)


def _article(article_id: str = "a" * 32, body: str | None = None) -> NewsArticle:
    text = body or "某项目申报通知：测试项目，截止2026年12月31日。人工智能方向。"
    return NewsArticle(
        id=article_id,
        source="src",
        url=f"https://example.com/{article_id}",
        title="关于测试项目申报的通知",
        published_at="2026-12-30 10:00:00",
        published_at_utc="2026-12-30 02:00:00",
        timezone="Asia/Shanghai",
        content=text,
        raw_content=text,
        content_length=len(text),
        updated_at="2026-12-30 10:00:05",
        body_html="<p>某项目申报通知</p>",
    )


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

    def __init__(
        self,
        settings,
        *,
        fail: bool = False,
        fail_stages: set[str] | None = None,
        responses: dict[str, dict] | None = None,
    ):
        self.settings = settings
        self.available = True
        self.fail = fail
        self.fail_stages = set(fail_stages or ())
        self.responses = copy.deepcopy(self.DEFAULT_RESPONSES)
        if responses:
            self.responses.update(copy.deepcopy(responses))
        self.calls: list[str] = []

    def chat_json(self, system: str, user: str, *, retries: int = 2) -> dict:
        from app import telemetry

        stage = telemetry.current_context().get("stage") or "unknown"
        self.calls.append(stage)
        if self.fail or stage in self.fail_stages:
            raise LLMError("provider down", status="network_error")
        return copy.deepcopy(self.responses.get(stage, {}))

    def close(self) -> None:
        pass


class FakeNewsClient:
    articles: list[NewsArticle] = []

    def __init__(self, settings):
        self.settings = settings

    def list_articles(self, limit, offset=0):
        return list(self.articles[:limit]), "live"

    def hydrate_bodies(self, articles, mode):
        return list(articles)

    def close(self):
        pass


def _install(monkeypatch, articles, llm):
    import app.pipeline as pipeline

    FakeNewsClient.articles = list(articles)
    monkeypatch.setattr(pipeline, "NewsClient", FakeNewsClient)
    monkeypatch.setattr(pipeline, "LLMClient", lambda _s: llm)
    return pipeline


def _rows(settings, sql: str, params=()):
    conn = db.connect(settings.db_path)
    try:
        return [dict(r) for r in conn.execute(sql, params).fetchall()]
    finally:
        conn.close()


def _projection(settings, article_id: str):
    return {
        "articles": _rows(
            settings,
            "SELECT category, category_confidence, category_engine, industry,"
            " industry_confidence, industry_engine, relevance_score, relevance_engine,"
            " relevance_reason, tag_engine, extract_engine, engine_metadata_json,"
            " analysis_state FROM analyzed_articles WHERE article_id=?",
            (article_id,),
        ),
        "tags": _rows(
            settings,
            "SELECT tag, confidence, evidence, engine FROM article_tags"
            " WHERE article_id=? ORDER BY tag",
            (article_id,),
        ),
        "extractions": _rows(
            settings,
            "SELECT schema_id, field, value_json, raw_text, confidence, verified"
            " FROM extractions WHERE article_id=? ORDER BY schema_id, field",
            (article_id,),
        ),
        "value": _rows(
            settings,
            "SELECT score_version, value_score, value_band, category_fit, status,"
            " engine FROM article_value_scores WHERE article_id=? ORDER BY score_version",
            (article_id,),
        ),
    }


def test_legacy_cache_hit_zero_provider_calls_and_output_parity(tmp_path, monkeypatch):
    settings = _settings(tmp_path)
    art = _article()
    llm1 = FakeLLM(settings)
    pipeline = _install(monkeypatch, [art], llm1)
    first = pipeline.analyze_batch(settings, limit=1, concurrency=1)
    assert first["analyzed"] == 1 and first["errors"] == 0
    assert sorted(llm1.calls) == ["classify", "extract", "relevance", "tags", "value"]
    before = _projection(settings, art.id)
    assert before["articles"] and before["tags"] and before["extractions"]
    cached_rows = _rows(settings, "SELECT stage, engine, degraded, result_json, meta_json FROM stage_cache ORDER BY stage")
    assert {r["stage"] for r in cached_rows} == {"classify", "extract", "relevance", "tags", "value"}
    assert all(r["engine"] == "llm" and int(r["degraded"]) == 0 for r in cached_rows)
    body_fragment = "某项目申报通知：测试项目"
    assert all(body_fragment not in (r["result_json"] + r["meta_json"]) for r in cached_rows)
    assert all("messages" not in r["meta_json"].lower() for r in cached_rows)

    llm2 = FakeLLM(settings)
    pipeline = _install(monkeypatch, [art], llm2)
    second = pipeline.analyze_batch(settings, limit=1, force=True, concurrency=1)
    assert second["analyzed"] == 1 and second["errors"] == 0
    assert llm2.calls == [], llm2.calls
    assert _projection(settings, art.id) == before
    hits = _rows(
        settings,
        "SELECT stage, avoided_attempts, avoided_tokens FROM stage_cache_events"
        " WHERE event='hit' ORDER BY stage",
    )
    assert {r["stage"] for r in hits} >= {"classify", "extract", "relevance", "tags", "value"}
    assert all(int(r["avoided_attempts"]) == 1 for r in hits if r["stage"] != "normalize")


@pytest.mark.parametrize("override", [{"stage_cache_enabled": False}, {"stage_cache_ttl_seconds": 0}])
def test_legacy_cache_disabled_or_ttl_zero_never_hits_or_stores(tmp_path, monkeypatch, override):
    settings = _settings(tmp_path, **override)
    art = _article()
    llm1 = FakeLLM(settings)
    pipeline = _install(monkeypatch, [art], llm1)
    assert pipeline.analyze_batch(settings, limit=1, concurrency=1)["analyzed"] == 1
    assert sorted(llm1.calls) == ["classify", "extract", "relevance", "tags", "value"]
    llm2 = FakeLLM(settings)
    pipeline = _install(monkeypatch, [art], llm2)
    assert pipeline.analyze_batch(settings, limit=1, force=True, concurrency=1)["analyzed"] == 1
    assert sorted(llm2.calls) == ["classify", "extract", "relevance", "tags", "value"]
    assert _rows(settings, "SELECT COUNT(*) AS n FROM stage_cache")[0]["n"] == 0


def test_legacy_cache_invalidates_on_prompt_model_schema_config_content_and_article(tmp_path, monkeypatch):
    import app.tagging as tagging

    settings = _settings(tmp_path)
    art_a = _article("a" * 32)
    llm0 = FakeLLM(settings)
    pipeline = _install(monkeypatch, [art_a], llm0)
    assert pipeline.analyze_batch(settings, limit=1, concurrency=1)["analyzed"] == 1

    # Prompt/version change: tags (and downstream) miss, upstream classify/relevance still hit.
    monkeypatch.setattr(tagging, "TAGGING_PROMPT_VERSION", "tags-prompt-changed")
    llm1 = FakeLLM(settings)
    pipeline = _install(monkeypatch, [art_a], llm1)
    assert pipeline.analyze_batch(settings, limit=1, force=True, concurrency=1)["analyzed"] == 1
    assert "tags" in llm1.calls and "classify" not in llm1.calls, llm1.calls
    monkeypatch.undo()

    # Model change invalidates every LLM stage key.
    model_settings = replace(settings, llm_model="other-model")
    llm2 = FakeLLM(model_settings)
    pipeline = _install(monkeypatch, [art_a], llm2)
    assert pipeline.analyze_batch(model_settings, limit=1, force=True, concurrency=1)["analyzed"] == 1
    assert sorted(llm2.calls) == ["classify", "extract", "relevance", "tags", "value"]

    # Schema/vocab file change invalidates extract (and value) only.
    vocab_copy = tmp_path / "vocab-copy"
    shutil.copytree(settings.vocab_dir, vocab_copy)
    vocab_settings = replace(settings, vocab_dir=vocab_copy)
    schema_file = vocab_copy / "schemas" / "project_application.json"
    schema_file.write_text(schema_file.read_text(encoding="utf-8") + " ", encoding="utf-8")
    llm3 = FakeLLM(vocab_settings)
    pipeline = _install(monkeypatch, [art_a], llm3)
    assert pipeline.analyze_batch(vocab_settings, limit=1, force=True, concurrency=1)["analyzed"] == 1
    assert "extract" in llm3.calls and "classify" not in llm3.calls, llm3.calls

    # Config change invalidates tags (and downstream).
    config_settings = replace(settings, max_tags_per_article=3)
    llm4 = FakeLLM(config_settings)
    pipeline = _install(monkeypatch, [art_a], llm4)
    assert pipeline.analyze_batch(config_settings, limit=1, force=True, concurrency=1)["analyzed"] == 1
    assert "tags" in llm4.calls, llm4.calls

    # Content change invalidates every stage.
    art_changed = _article("a" * 32, body="完全不同的正文：补贴100万元，截止2027年1月1日。")
    llm5 = FakeLLM(settings)
    pipeline = _install(monkeypatch, [art_changed], llm5)
    assert pipeline.analyze_batch(settings, limit=1, force=True, concurrency=1)["analyzed"] == 1
    assert sorted(llm5.calls) == ["classify", "extract", "relevance", "tags", "value"]

    # Different article_id with identical content is scoped out of the cache.
    art_b = _article("b" * 32)
    llm6 = FakeLLM(settings)
    pipeline = _install(monkeypatch, [art_b], llm6)
    assert pipeline.analyze_batch(settings, limit=1, concurrency=1)["analyzed"] == 1
    assert sorted(llm6.calls) == ["classify", "extract", "relevance", "tags", "value"]


def test_legacy_cache_corrupt_and_store_failure_fallback(tmp_path, monkeypatch):
    settings = _settings(tmp_path)
    art = _article()
    llm1 = FakeLLM(settings)
    pipeline = _install(monkeypatch, [art], llm1)
    assert pipeline.analyze_batch(settings, limit=1, concurrency=1)["analyzed"] == 1
    conn = db.connect(settings.db_path)
    try:
        conn.execute("UPDATE stage_cache SET result_json='{broken', result_hash='bad' WHERE stage='classify'")
        conn.commit()
    finally:
        conn.close()
    llm2 = FakeLLM(settings)
    pipeline = _install(monkeypatch, [art], llm2)
    assert pipeline.analyze_batch(settings, limit=1, force=True, concurrency=1)["analyzed"] == 1
    assert llm2.calls == ["classify"], llm2.calls
    repaired = _rows(settings, "SELECT result_json FROM stage_cache WHERE stage='classify'")
    assert repaired and repaired[0]["result_json"].startswith("{")
    assert any(r["event"] == "corrupt" for r in _rows(settings, "SELECT event FROM stage_cache_events"))

    # Store failure must never break article persistence or execution.
    fresh = _settings(tmp_path / "storefail")
    art2 = _article()
    llm_fail = FakeLLM(fresh)
    pipeline = _install(monkeypatch, [art2], llm_fail)
    original = stage_cache.store_stage_cache

    def boom(*args, **kwargs):
        raise RuntimeError("cache write failed")

    monkeypatch.setattr(stage_cache, "store_stage_cache", boom)
    try:
        result = pipeline.analyze_batch(fresh, limit=1, concurrency=1)
    finally:
        monkeypatch.setattr(stage_cache, "store_stage_cache", original)
    assert result["analyzed"] == 1 and result["errors"] == 0
    assert sorted(llm_fail.calls) == ["classify", "extract", "relevance", "tags", "value"]
    assert _rows(fresh, "SELECT COUNT(*) AS n FROM stage_cache")[0]["n"] == 0


def test_legacy_degraded_and_rules_results_are_not_cached(tmp_path, monkeypatch):
    settings = _settings(tmp_path)
    art = _article()
    fail_llm = FakeLLM(settings, fail=True)
    pipeline = _install(monkeypatch, [art], fail_llm)
    result = pipeline.analyze_batch(settings, limit=1, concurrency=1)
    assert result["analyzed"] == 1 and result["errors"] == 0
    assert _rows(settings, "SELECT COUNT(*) AS n FROM stage_cache")[0]["n"] == 0
    # Provider recovers: same article runs LLM again, then a later rerun hits cache.
    healthy = FakeLLM(settings)
    pipeline = _install(monkeypatch, [art], healthy)
    assert pipeline.analyze_batch(settings, limit=1, force=True, concurrency=1)["analyzed"] == 1
    assert sorted(healthy.calls) == ["classify", "extract", "relevance", "tags", "value"]
    llm_hit = FakeLLM(settings)
    pipeline = _install(monkeypatch, [art], llm_hit)
    assert pipeline.analyze_batch(settings, limit=1, force=True, concurrency=1)["analyzed"] == 1
    assert llm_hit.calls == []
    # Explicit rules-mode routing must not enter the LLM cache either.
    rules_settings = _settings(
        tmp_path / "rules",
        classify_engine_mode="rules",
        relevance_engine_mode="rules",
        tags_engine_mode="rules",
        value_engine_mode="rules",
    )
    rules_art = _article()
    rules_llm = FakeLLM(rules_settings)
    pipeline = _install(monkeypatch, [rules_art], rules_llm)
    assert pipeline.analyze_batch(rules_settings, limit=2, concurrency=1)["analyzed"] == 1
    assert "classify" not in rules_llm.calls
    cached_stages = {r["stage"] for r in _rows(rules_settings, "SELECT stage FROM stage_cache")}
    assert not ({"classify", "relevance", "tags", "value"} & cached_stages), cached_stages


def test_legacy_cache_single_flight_coalesces_same_key(tmp_path):
    import app.pipeline as pipeline

    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    cache_ctx = pipeline._LegacyStageCache(settings, "news")
    try:
        inputs = cache_ctx.article_inputs(_article())
        key = cache_ctx.make_key("classify", inputs, article_id="a" * 32, source="src")
        calls = {"n": 0}
        lock = threading.Lock()
        results: list[object] = []

        class Hit:
            tag = "pp"

        def call():
            with lock:
                calls["n"] += 1
            time.sleep(0.15)
            return Hit()

        def pack(value):
            return {
                "result": {
                    "category": "project_application",
                    "category_confidence": 0.9,
                    "category_engine": "llm",
                    "industry": "next_gen_it",
                    "industry_confidence": 0.8,
                    "industry_engine": "llm",
                },
                "engine": "llm",
                "model": "test-model",
                "prompt_version": "p",
                "degraded": False,
                "fallback_reason": "",
                "confidence": 0.9,
                "meta": {},
            }

        def worker():
            ops: list[dict] = []
            value, _hit = cache_ctx.run(
                stage="classify", key=key, article_id="a" * 32,
                title="t", body="b", call=call,
                from_payload=lambda payload: Hit(), pack=pack, ops=ops,
            )
            with lock:
                results.append(value)

        threads = [threading.Thread(target=worker) for _ in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=5)
        assert calls["n"] == 1
        assert len(results) == 2
    finally:
        cache_ctx.close()


def test_build_cache_key_for_stage_input_hash_alias_is_metadata_consistent(tmp_path):
    settings = _settings(tmp_path)
    in_hash = "sha256:" + "d" * 64
    by_alias = stage_cache.build_cache_key_for_stage(
        settings=settings, stage="classify", content_hash="sha256:" + "c" * 64,
        stage_version="classify-v1;x", input_hash=in_hash,
    )
    by_primary = stage_cache.build_cache_key_for_stage(
        settings=settings, stage="classify", content_hash="sha256:" + "c" * 64,
        stage_version="classify-v1;x", stage_input_hash=in_hash,
    )
    assert by_alias.stage_input_hash == in_hash
    assert by_alias.cache_key == by_primary.cache_key


def test_legacy_extract_degradation_does_not_pollute_value_cache(tmp_path, monkeypatch):
    settings = _settings(tmp_path)
    art = _article(body="某项目申报通知：测试项目，截止2026年12月31日。人工智能方向。" * 4)
    llm1 = FakeLLM(
        settings,
        fail_stages={"extract"},
        responses={
            "value": {
                "value_score": 55,
                "category_fit": 80,
                "suggested_category": "project_application",
                "reason": "旧降级输入",
                "evidence": "申报",
            }
        },
    )
    pipeline = _install(monkeypatch, [art], llm1)
    first = pipeline.analyze_batch(settings, limit=1, concurrency=1)
    assert first["analyzed"] == 1 and first["errors"] == 0
    assert "extract" in llm1.calls and "value" in llm1.calls
    conn = db.connect(settings.db_path)
    try:
        cached1 = {r["stage"] for r in conn.execute("SELECT stage FROM stage_cache")}
        row1 = dict(conn.execute("SELECT extract_engine FROM analyzed_articles WHERE article_id=?", (art.id,)).fetchone())
        val1 = conn.execute("SELECT value_score FROM article_value_scores WHERE article_id=?", (art.id,)).fetchone()
    finally:
        conn.close()
    assert row1["extract_engine"] != "llm"
    assert val1 is not None and float(val1[0]) < 0.9
    assert "extract" not in cached1 and "value" not in cached1, cached1
    assert {"classify", "relevance", "tags"} <= cached1
    assert any(
        r["event"] == "skip" and r["reason"] == "upstream_degraded" and r["stage"] == "value"
        for r in _rows(settings, "SELECT event, reason, stage FROM stage_cache_events")
    )

    llm2 = FakeLLM(
        settings,
        responses={
            "value": {
                "value_score": 95,
                "category_fit": 90,
                "suggested_category": "project_application",
                "reason": "恢复后重算",
                "evidence": "申报",
            }
        },
    )
    pipeline = _install(monkeypatch, [art], llm2)
    second = pipeline.analyze_batch(settings, limit=1, force=True, concurrency=1)
    assert second["analyzed"] == 1 and second["errors"] == 0
    assert sorted(llm2.calls) == ["extract", "value"], llm2.calls
    conn = db.connect(settings.db_path)
    try:
        cached2 = {r["stage"] for r in conn.execute("SELECT stage FROM stage_cache")}
        row2 = dict(conn.execute("SELECT extract_engine FROM analyzed_articles WHERE article_id=?", (art.id,)).fetchone())
        val2 = conn.execute("SELECT value_score FROM article_value_scores WHERE article_id=?", (art.id,)).fetchone()
    finally:
        conn.close()
    assert row2["extract_engine"] == "llm"
    assert val2 is not None and float(val2[0]) == pytest.approx(0.95)
    assert {"extract", "value"} <= cached2
    # Healthy primary path continues to hit cache end-to-end with zero provider calls.
    llm3 = FakeLLM(settings)
    pipeline = _install(monkeypatch, [art], llm3)
    assert pipeline.analyze_batch(settings, limit=1, force=True, concurrency=1)["analyzed"] == 1
    assert llm3.calls == [], llm3.calls


def test_legacy_classify_degradation_does_not_pollute_downstream_tags_cache(tmp_path, monkeypatch):
    settings = _settings(tmp_path)
    art = _article()
    llm1 = FakeLLM(settings, fail_stages={"classify"})
    pipeline = _install(monkeypatch, [art], llm1)
    first = pipeline.analyze_batch(settings, limit=1, concurrency=1)
    assert first["analyzed"] == 1 and first["errors"] == 0
    conn = db.connect(settings.db_path)
    try:
        row1 = dict(conn.execute("SELECT * FROM analyzed_articles WHERE article_id=?", (art.id,)).fetchone())
        tags1 = [r["tag"] for r in conn.execute("SELECT tag FROM article_tags WHERE article_id=?", (art.id,))]
        cached1 = {r["stage"] for r in conn.execute("SELECT stage FROM stage_cache")}
    finally:
        conn.close()
    assert row1["category_engine"] == "rules"
    assert row1["category"] == "project_application"
    assert tags1 == ["project_application"]
    assert cached1 == set(), cached1

    llm2 = FakeLLM(
        settings,
        responses={
            "classify": {
                "category": {"id": "industry_policy", "confidence": 0.92, "evidence": "政策"},
                "industry": {"id": "next_gen_it", "confidence": 0.8, "evidence": "人工智能"},
            },
            "tags": {
                "tags": [
                    {"id": "project_application", "confidence": 0.95, "evidence": "旧类标签"},
                    {"id": "policy_release", "confidence": 0.9, "evidence": "政策发布"},
                ]
            },
        },
    )
    pipeline = _install(monkeypatch, [art], llm2)
    second = pipeline.analyze_batch(settings, limit=1, force=True, concurrency=1)
    assert second["analyzed"] == 1 and second["errors"] == 0
    assert sorted(llm2.calls) == ["classify", "extract", "relevance", "tags", "value"], llm2.calls
    conn = db.connect(settings.db_path)
    try:
        row2 = dict(conn.execute("SELECT * FROM analyzed_articles WHERE article_id=?", (art.id,)).fetchone())
        tags2 = [r["tag"] for r in conn.execute("SELECT tag FROM article_tags WHERE article_id=?", (art.id,))]
        cached2 = {r["stage"] for r in conn.execute("SELECT stage FROM stage_cache")}
    finally:
        conn.close()
    assert row2["category"] == "industry_policy" and row2["category_engine"] == "llm"
    assert tags2 == ["policy_release"], tags2
    assert "project_application" not in tags2
    assert {"classify", "relevance", "tags", "extract", "value"} <= cached2
    llm3 = FakeLLM(settings)
    pipeline = _install(monkeypatch, [art], llm3)
    assert pipeline.analyze_batch(settings, limit=1, force=True, concurrency=1)["analyzed"] == 1
    assert llm3.calls == [], llm3.calls
    assert _rows(settings, "SELECT tag FROM article_tags WHERE article_id=?", (art.id,)) == [{"tag": "policy_release"}]


def test_legacy_read_only_lookup_ttl_expiry_end_to_end(tmp_path, monkeypatch):
    settings = _settings(tmp_path, stage_cache_ttl_seconds=60)
    art = _article()
    llm1 = FakeLLM(settings)
    pipeline = _install(monkeypatch, [art], llm1)
    assert pipeline.analyze_batch(settings, limit=1, concurrency=1)["analyzed"] == 1
    conn = db.connect(settings.db_path)
    try:
        conn.execute("UPDATE stage_cache SET expires_at='2000-01-01T00:00:00.000Z'")
        conn.commit()
    finally:
        conn.close()
    llm2 = FakeLLM(settings)
    pipeline = _install(monkeypatch, [art], llm2)
    assert pipeline.analyze_batch(settings, limit=1, force=True, concurrency=1)["analyzed"] == 1
    assert sorted(llm2.calls) == ["classify", "extract", "relevance", "tags", "value"]
    events = _rows(settings, "SELECT event, reason FROM stage_cache_events WHERE event='expired'")
    assert len(events) >= 5
    rows = _rows(settings, "SELECT expires_at FROM stage_cache")
    assert rows and all(str(r["expires_at"] or "") > "2000-01-01" for r in rows)


def test_legacy_read_only_lookup_revoke_and_capacity(tmp_path, monkeypatch):
    settings = _settings(tmp_path, stage_cache_max_entries=2)
    art = _article()
    llm1 = FakeLLM(settings)
    pipeline = _install(monkeypatch, [art], llm1)
    assert pipeline.analyze_batch(settings, limit=1, concurrency=1)["analyzed"] == 1
    # Batch-end capacity enforcement keeps only 2 legacy stage entries.
    assert _rows(settings, "SELECT COUNT(*) AS n FROM stage_cache")[0]["n"] == 2
    llm2 = FakeLLM(settings)
    pipeline = _install(monkeypatch, [art], llm2)
    assert pipeline.analyze_batch(settings, limit=1, force=True, concurrency=1)["analyzed"] == 1
    assert len(llm2.calls) == 3, llm2.calls
    assert _rows(settings, "SELECT COUNT(*) AS n FROM stage_cache")[0]["n"] <= 2

    # Delete/revoke the article's cache associations and rows -> next run misses all stages.
    conn = db.connect(settings.db_path)
    try:
        stage_cache.delete_article_cache(
            conn, namespace="news", article_id=art.id, settings=settings, commit=True
        )
        assert conn.execute("SELECT COUNT(*) FROM stage_cache").fetchone()[0] == 0
        assert conn.execute(
            "SELECT COUNT(*) FROM stage_cache_articles WHERE article_id=?", (art.id,)
        ).fetchone()[0] == 0
    finally:
        conn.close()
    llm3 = FakeLLM(settings)
    pipeline = _install(monkeypatch, [art], llm3)
    assert pipeline.analyze_batch(settings, limit=1, force=True, concurrency=1)["analyzed"] == 1
    assert sorted(llm3.calls) == ["classify", "extract", "relevance", "tags", "value"]
