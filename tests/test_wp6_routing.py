"""WP6 stage routing, canary, shadow comparison and retention tests."""

from __future__ import annotations

import copy
import datetime as dt
import json
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

from app import db, pipeline, prune, shadow_results, stage_routing, telemetry
from app.extraction import load_schemas
from app.ingest import build_reconcile_event
from app.pipeline import analyze_batch
from app.settings import load_settings
from app.stage_executors import ArticleInput, execute_stage
from app.stage_worker import StageWorkerPool
from app.tagging import load_categories, load_industries, load_vocab

WP6_ENV_KEYS = (
    "CLASSIFY_ENGINE_MODE", "RELEVANCE_ENGINE_MODE", "TAGS_ENGINE_MODE", "VALUE_ENGINE_MODE",
    "STAGE_ENGINE_CANARY_SOURCES", "STAGE_ENGINE_CANARY_PERCENT",
    "CLASSIFY_CANARY_SOURCES", "CLASSIFY_CANARY_PERCENT",
    "RELEVANCE_CANARY_SOURCES", "RELEVANCE_CANARY_PERCENT",
    "TAGS_CANARY_SOURCES", "TAGS_CANARY_PERCENT",
    "VALUE_CANARY_SOURCES", "VALUE_CANARY_PERCENT",
    "ANALYSIS_SHADOW_RETENTION_DAYS",
)


def _settings(tmp_path: Path, **overrides):
    base = dict(
        data_dir=tmp_path,
        news_source_mode="demo",
        llm_api_key="sk-test-fake-key",
        llm_model="fake-wp6-model",
        api_key="",
        require_auth=False,
        admin_password="",
        stage_queue_mode="off",
        embedding_dim=4,
    )
    base.update(overrides)
    return replace(load_settings(), **base)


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
                    "value": "2026-12-31", "raw_text": "截止2026年12月31日", "confidence": 0.9,
                },
            }
        },
        "value": {
            "value_score": 85, "category_fit": 90,
            "suggested_category": "project_application", "reason": "值得关注", "evidence": "申报",
        },
    }

    def __init__(self, settings, *, responses=None, available=True):
        self.settings = settings
        self.available = available
        self.calls = []
        self.responses = copy.deepcopy(self.DEFAULT_RESPONSES)
        for key, value in (responses or {}).items():
            self.responses[key] = value

    def chat_json(self, system, user, **kwargs):
        stage = str(telemetry.current_context().get("stage") or "unknown")
        self.calls.append(stage)
        return copy.deepcopy(self.responses.get(stage) or {})

    def close(self):
        pass


class FakeRuntime:
    available = True
    dim = 4

    def __init__(self):
        self.calls = 0

    def embed_texts(self, texts):
        self.calls += 1
        return [[0.5] * self.dim for _ in texts]


def _article(source: str = "src-a", article_id: str = "art-wp6-1", **overrides):
    data = dict(
        id=article_id,
        source=source,
        url=f"https://example.com/{article_id}",
        title="关于申报人工智能项目的通知",
        body="申报条件明确，截止时间为2026年4月20日，资助500万元。" * 8,
        body_ok=True,
        published_at="2026-03-05 09:30:00",
        published_at_utc="2026-03-05 01:30:00",
        content_length=300,
    )
    data.update(overrides)
    return SimpleNamespace(**data)


def _load_vocab(settings):
    _, tags = load_vocab(settings.vocab_dir)
    _, categories = load_categories(settings.vocab_dir)
    _, industries = load_industries(settings.vocab_dir)
    schemas = load_schemas(settings.vocab_dir / "schemas")
    return tags, categories, industries, schemas


def test_settings_defaults_and_invalid_canary_fallback(monkeypatch, caplog):
    for key in WP6_ENV_KEYS:
        monkeypatch.delenv(key, raising=False)
    base = load_settings()
    assert (base.classify_engine_mode, base.relevance_engine_mode, base.tags_engine_mode, base.value_engine_mode) == ("legacy", "legacy", "legacy", "legacy")
    assert base.stage_engine_canary_sources == ()
    assert base.stage_engine_canary_percent is None
    assert base.analysis_shadow_retention_days == 7
    monkeypatch.setenv("CLASSIFY_ENGINE_MODE", "bogus")
    monkeypatch.setenv("RELEVANCE_CANARY_PERCENT", "150")
    monkeypatch.setenv("TAGS_CANARY_PERCENT", "abc")
    monkeypatch.setenv("STAGE_ENGINE_CANARY_SOURCES", " a, b ,a,")
    with caplog.at_level("WARNING"):
        invalid = load_settings()
    assert invalid.classify_engine_mode == "legacy"
    assert invalid.relevance_canary_percent == 0.0
    assert invalid.tags_canary_percent == 0.0
    assert invalid.stage_engine_canary_sources == ("a", "b")
    text = " ".join(record.getMessage() for record in caplog.records)
    assert "CLASSIFY_ENGINE_MODE" in text
    assert "RELEVANCE_CANARY_PERCENT" in text
    assert "TAGS_CANARY_PERCENT" in text


def test_route_canary_source_percent_independence_and_rollback(tmp_path):
    s = _settings(tmp_path, classify_engine_mode="rules")
    decision = stage_routing.resolve_stage_route(s, "classify", source="src-a", article_id="a1")
    assert decision.primary == "rules" and decision.mode == "rules" and decision.canary_applied
    assert stage_routing.resolve_stage_route(s, "relevance", source="src-a", article_id="a1").primary == "legacy"
    s = replace(s, classify_canary_sources=("src-a",))
    assert stage_routing.resolve_stage_route(s, "classify", source="src-a", article_id="a1").primary == "rules"
    skipped = stage_routing.resolve_stage_route(s, "classify", source="src-b", article_id="a1")
    assert skipped.primary == "legacy" and not skipped.shadow and skipped.reason == "source_not_in_canary"
    hit_id = next(f"art-{i}" for i in range(1000) if stage_routing._bucket("classify", f"art-{i}") < 50.0)
    miss_id = next(f"art-{i}" for i in range(1000) if stage_routing._bucket("classify", f"art-{i}") >= 50.0)
    s = replace(s, classify_canary_sources=(), classify_canary_percent=50.0)
    assert stage_routing.resolve_stage_route(s, "classify", source="x", article_id=hit_id).primary == "rules"
    assert stage_routing.resolve_stage_route(s, "classify", source="x", article_id=hit_id).primary == "rules"
    missed = stage_routing.resolve_stage_route(s, "classify", source="x", article_id=miss_id)
    assert missed.primary == "legacy" and not missed.canary_applied and missed.reason == "percent_not_selected"
    s0 = replace(s, classify_canary_percent=0.0)
    assert stage_routing.resolve_stage_route(s0, "classify", source="x", article_id=hit_id).primary == "legacy"
    s_shadow = replace(s, classify_engine_mode="shadow", classify_canary_percent=None)
    shadow_decision = stage_routing.resolve_stage_route(s_shadow, "classify", source="x", article_id=hit_id)
    assert shadow_decision.primary == "legacy" and shadow_decision.shadow
    s_rollback = replace(s_shadow, classify_engine_mode="legacy")
    rb = stage_routing.resolve_stage_route(s_rollback, "classify", source="x", article_id=hit_id)
    assert rb.primary == "legacy" and not rb.shadow and rb.mode == "legacy"


def test_pipeline_rules_canary_skips_llm_only_for_matching_source(tmp_path):
    settings = _settings(
        tmp_path,
        classify_engine_mode="rules", classify_canary_sources=("src-a",),
        relevance_engine_mode="rules", relevance_canary_sources=("src-a",),
        tags_engine_mode="rules", tags_canary_sources=("src-a",),
        value_engine_mode="rules", value_canary_sources=("src-a",),
    )
    tags, categories, industries, schemas = _load_vocab(settings)
    matched_llm = FakeLLM(settings)
    matched = pipeline._analyze_one(settings, matched_llm, tags, schemas, _article("src-a", "art-a"), categories, industries)
    assert matched.error is None
    assert [call for call in matched_llm.calls if call != "extract"] == []
    assert matched.category_engine == "rules" and matched.industry_engine == "rules"
    assert matched.relevance_engine == "rules" and matched.tag_engine == "rules"
    assert matched.value_result is not None and matched.value_result["engine"] == "rules"
    assert matched.shadow_rows == []
    assert matched.engine_metadata["classify"]["category"]["rule_version"] == "category-rules-v1"
    assert matched.engine_metadata["classify"]["category"]["fallback_reason"] == "rules_mode"
    assert matched.engine_metadata["value"]["mode"] == "rules"
    unmatched_llm = FakeLLM(settings)
    unmatched = pipeline._analyze_one(settings, unmatched_llm, tags, schemas, _article("src-b", "art-b"), categories, industries)
    assert unmatched.error is None
    assert "classify" in unmatched_llm.calls and "relevance" in unmatched_llm.calls
    assert "tags" in unmatched_llm.calls and "value" in unmatched_llm.calls
    assert unmatched.category_engine == "llm" and unmatched.relevance_engine == "llm"
    assert unmatched.tag_engine == "llm" and unmatched.value_result is not None and unmatched.value_result["engine"] == "llm"


def test_pipeline_other_value_short_circuit_stays_deterministic_in_rules_mode(tmp_path):
    settings = _settings(tmp_path, value_engine_mode="rules")
    tags, categories, industries, schemas = _load_vocab(settings)
    llm = FakeLLM(settings, responses={"classify": {
        "category": {"id": "other", "confidence": 0.9, "evidence": "其他"},
        "industry": {"id": "other", "confidence": 0.9, "evidence": "其他"},
    }})
    art = _article("src-a", "art-other", title="央行降准消息", body="央行宣布降准，市场流动性改善。" * 10)
    result = pipeline._analyze_one(settings, llm, tags, schemas, art, categories, industries)
    assert result.error is None
    assert "value" not in llm.calls
    assert result.value_result is not None
    assert result.value_result["engine"] == "deterministic"
    assert result.value_result["evidence"]["scoring_mode"] == "other_cap_short_circuit"
    assert result.shadow_rows == []
    assert result.engine_metadata["value"]["fallback_reason"] == "other_cap_short_circuit"


def _run_batch(tmp_path, monkeypatch, mode: str):
    settings = _settings(
        tmp_path,
        classify_engine_mode=mode, relevance_engine_mode=mode,
        tags_engine_mode=mode, value_engine_mode=mode,
    )
    created = []

    class Factory(FakeLLM):
        def __init__(self, _settings):
            super().__init__(settings)
            created.append(self)

    monkeypatch.setattr(pipeline, "LLMClient", Factory)
    res = analyze_batch(settings, limit=4, concurrency=1)
    assert res["analyzed"] == 4 and res["errors"] == 0
    return settings, created[0]


def test_shadow_mode_keeps_formal_output_and_writes_redacted_rows(tmp_path, monkeypatch):
    legacy_settings, legacy_llm = _run_batch(tmp_path / "legacy", monkeypatch, "legacy")
    shadow_settings, shadow_llm = _run_batch(tmp_path / "shadow", monkeypatch, "shadow")
    assert legacy_llm.calls and shadow_llm.calls
    assert sorted(legacy_llm.calls) == sorted(shadow_llm.calls)
    conn_l = db.connect(legacy_settings.db_path)
    conn_s = db.connect(shadow_settings.db_path)
    try:
        cols = ("article_id", "category", "category_confidence", "category_engine",
                "industry", "industry_confidence", "industry_engine", "tag_engine",
                "extract_engine", "relevance_score", "relevance_engine", "value_score",
                "value_band", "value_engine", "value_score_version")
        rows_l = [tuple(r[c] for c in cols) for r in conn_l.execute("SELECT * FROM analyzed_articles ORDER BY article_id")]
        rows_s = [tuple(r[c] for c in cols) for r in conn_s.execute("SELECT * FROM analyzed_articles ORDER BY article_id")]
        assert rows_s == rows_l
        assert all(row[3] == "llm" for row in rows_s)
        tags_l = conn_l.execute("SELECT article_id, tag, confidence, engine FROM article_tags ORDER BY article_id, tag").fetchall()
        tags_s = conn_s.execute("SELECT article_id, tag, confidence, engine FROM article_tags ORDER BY article_id, tag").fetchall()
        assert [tuple(r) for r in tags_s] == [tuple(r) for r in tags_l]
        values_l = conn_l.execute("SELECT article_id, value_score, value_band, engine FROM article_value_scores ORDER BY article_id").fetchall()
        values_s = conn_s.execute("SELECT article_id, value_score, value_band, engine FROM article_value_scores ORDER BY article_id").fetchall()
        assert [tuple(r) for r in values_s] == [tuple(r) for r in values_l]
        assert conn_l.execute("SELECT COUNT(*) FROM analysis_shadow_results").fetchone()[0] == 0
        shadow_rows = [dict(r) for r in conn_s.execute("SELECT * FROM analysis_shadow_results").fetchall()]
        assert len(shadow_rows) == 20
        counts = {}
        for row in shadow_rows:
            counts[row["stage"]] = counts.get(row["stage"], 0) + 1
            assert row["candidate_engine"] == "rules"
            assert row["candidate_version"]
            assert row["baseline_engine"] == "llm"
            assert row["baseline_version"] == "fake-wp6-model"
            assert row["mode"] == "shadow"
        assert counts == {"classify": 8, "relevance": 4, "tags": 4, "value": 4}
        article = dict(conn_s.execute("SELECT * FROM analyzed_articles LIMIT 1").fetchone())
        dump = json.dumps(shadow_rows, ensure_ascii=False)
        for forbidden in (article["title"], article["url"], article["body"][:30], article["article_id"]):
            assert forbidden not in dump
        refs = {row["article_ref"] for row in shadow_rows}
        assert all(ref and len(ref) == 32 for ref in refs)
        assert article["article_id"] not in refs
        all_ids = [r["article_id"] for r in conn_s.execute("SELECT article_id FROM analyzed_articles").fetchall()]
        expected_refs = {shadow_results.article_ref(aid) for aid in all_ids}
        assert refs == expected_refs
        meta = json.loads(article["engine_metadata_json"])
        assert meta["classify"]["category"]["engine"] == "llm"
        assert meta["classify"]["category"]["model_version"] == "fake-wp6-model"
        assert meta["classify"]["category"]["prompt_version"]
        assert meta["classify"]["industry"]["rule_version"] == ""
        assert meta["relevance"]["fallback_reason"] == ""
        assert meta["tags"]["confidence"] is not None
        assert meta["value"]["confidence"] is not None
        assert article["title"] not in article["engine_metadata_json"]
    finally:
        conn_l.close()
        conn_s.close()


def test_shadow_write_failure_does_not_break_primary_path(tmp_path, monkeypatch):
    settings = _settings(
        tmp_path,
        classify_engine_mode="shadow", relevance_engine_mode="shadow",
        tags_engine_mode="shadow", value_engine_mode="shadow",
    )

    class Factory(FakeLLM):
        def __init__(self, _settings):
            super().__init__(settings)

    monkeypatch.setattr(pipeline, "LLMClient", Factory)
    monkeypatch.setattr(
        pipeline.shadow_results, "insert_shadow_rows",
        lambda *a, **k: (_ for _ in ()).throw(RuntimeError("shadow boom")),
    )
    res = analyze_batch(settings, limit=4, concurrency=1)
    assert res["analyzed"] == 4 and res["errors"] == 0
    conn = db.connect(settings.db_path)
    try:
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0] == 4
    finally:
        conn.close()


def test_canary_invalid_sources_fail_closed(monkeypatch, caplog):
    for key in WP6_ENV_KEYS:
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("CLASSIFY_ENGINE_MODE", "rules")
    monkeypatch.setenv("CLASSIFY_CANARY_SOURCES", "bad\nentry")
    monkeypatch.setenv("STAGE_ENGINE_CANARY_SOURCES", "src-a")
    with caplog.at_level("WARNING"):
        settings = load_settings()
    assert any("\x00" in s for s in settings.classify_canary_sources)
    decision = stage_routing.resolve_stage_route(settings, "classify", source="src-a", article_id="x")
    assert decision.primary == "legacy" and decision.reason == "invalid_canary_sources"
    assert any("fail-closed" in r.getMessage() for r in caplog.records)
    # Stage-level invalid config must not fall back to the valid global allowlist.
    monkeypatch.setenv("STAGE_ENGINE_CANARY_SOURCES", "src-a")
    assert decision.primary == "legacy"


def test_shadow_article_ref_length_and_keyed_hmac():
    import hashlib
    import hmac

    plain = shadow_results.article_ref("a" * 32)
    assert len(plain) == 32
    assert plain == hashlib.sha256(("article:" + "a" * 32).encode()).hexdigest()[:32]
    keyed = shadow_results.article_ref("a" * 32, key="server-secret")
    assert len(keyed) == 32 and keyed != plain
    expected = hmac.new(b"server-secret", ("article:" + "a" * 32).encode(), hashlib.sha256).hexdigest()[:32]
    assert keyed == expected


def _live_article(article_id: str, body: str):
    return {
        "id": article_id, "source": "src", "url": f"https://example.com/{article_id}",
        "title": "关于申报人工智能项目的通知", "list_title": "",
        "published_at": "2026-12-30 10:00:00", "published_at_utc": "2026-12-30 02:00:00",
        "timezone": "Asia/Shanghai", "content": body, "raw_content": body,
        "body_html": "<p>某项目申报通知</p>", "content_length": len(body),
        "updated_at": "2026-12-30 10:00:05",
    }


def test_wp4_cache_hit_shadow_rows_and_metadata_restored(tmp_path):
    settings = _settings(
        tmp_path, news_source_mode="live", analysis_shadow_ref_key="server-secret",
        classify_engine_mode="shadow", relevance_engine_mode="shadow",
        tags_engine_mode="shadow", value_engine_mode="shadow",
        stage_cache_enabled=True,
    )
    db.init_db(settings.db_path)
    body = "某项目申报通知：截止2026年12月31日，人工智能方向。" * 5
    aid = "a" * 32

    def _run(event_id: str):
        from app import ingest

        event = build_reconcile_event(
            namespace="news", article=_live_article(aid, body), event_id=event_id,
        )
        conn = db.connect(settings.db_path)
        try:
            res = ingest.ingest_batch(conn, settings, {"schema_version": 1, "events": [event]})
            assert res["results"][0]["status"] in ("accepted", "duplicate")
        finally:
            conn.close()
        llm = FakeLLM(settings)
        pool = StageWorkerPool(
            settings, llm=llm, runtime=FakeRuntime(),
            clock=lambda: dt.datetime.now(dt.timezone.utc), worker_id="worker-cache",
        )
        summary = pool.run_once()
        assert summary["failed"] == 0
        return llm

    first_llm = _run("e-wp6-cache-0")
    assert set(first_llm.calls) == {"classify", "relevance", "tags", "extract", "value"}
    # Same article/content requeue: every LLM stage hits the article-scoped cache.
    conn = db.connect(settings.db_path)
    try:
        conn.execute("DELETE FROM analysis_shadow_results")
        conn.execute(
            "DELETE FROM analysis_stage_results WHERE stage_key IN"
            " (SELECT stage_key FROM analysis_stage_runs WHERE article_id=?)",
            (aid,),
        )
        conn.execute("DELETE FROM analysis_stage_runs WHERE article_id=?", (aid,))
        conn.execute("DELETE FROM analyzed_articles WHERE article_id=?", (aid,))
        conn.commit()
    finally:
        conn.close()
    second_llm = _run("e-wp6-cache-1")
    assert second_llm.calls == [], second_llm.calls
    conn = db.connect(settings.db_path)
    try:
        expected_ref = shadow_results.article_ref(aid, key="server-secret")
        shadows = [dict(r) for r in conn.execute("SELECT * FROM analysis_shadow_results").fetchall()]
        assert {r["article_ref"] for r in shadows} == {expected_ref}
        assert len(shadows) == 5
        rows = [dict(r) for r in conn.execute("SELECT * FROM analyzed_articles ORDER BY article_id").fetchall()]
        assert len(rows) == 1
        second = rows[0]
        assert second["value_engine"] == "llm"
        meta = json.loads(second["engine_metadata_json"])
        assert meta["value"]["engine"] == "llm"
        assert meta["value"]["cache_hit"] is True
        assert meta["value"]["model_version"] == "fake-wp6-model"
        assert meta["value"]["prompt_version"] == "value-v2.1"
        assert meta["value"]["confidence"] is not None
        assert meta["classify"]["category"]["engine"] == "llm"
        assert meta["classify"]["category"]["cache_hit"] is True
        assert meta["relevance"]["engine"] == "llm" and meta["tags"]["engine"] == "llm"
        stages = [dict(r) for r in conn.execute(
            "SELECT stage, engine, confidence, rule_version FROM analysis_stage_runs "
            "WHERE article_id=? AND status='succeeded'", (aid,)
        ).fetchall()]
        by_stage = {r["stage"]: r for r in stages}
        for stage in ("classify", "relevance", "tags", "value"):
            assert by_stage[stage]["engine"] == "cache"
            assert by_stage[stage]["confidence"] is not None
        assert by_stage["value"]["rule_version"] == ""
        cache_rows = [dict(r) for r in conn.execute(
            "SELECT stage, meta_json, engine FROM stage_cache "
            "WHERE stage IN ('classify','relevance','tags','value')"
        ).fetchall()]
        assert cache_rows and all(r["engine"] == "llm" for r in cache_rows)
        value_cache = next(r for r in cache_rows if r["stage"] == "value")
        cache_meta = json.loads(value_cache["meta_json"])
        assert cache_meta["wp6"]["engine"] == "llm"
        assert cache_meta["confidence"] is not None
    finally:
        conn.close()


def test_wp4_projection_rules_classify_dimension_metadata(tmp_path):
    settings = _settings(
        tmp_path, news_source_mode="live",
        classify_engine_mode="rules", stage_cache_enabled=False,
    )
    db.init_db(settings.db_path)
    event = build_reconcile_event(
        namespace="news",
        article=_live_article("c" * 32, "某项目申报通知：截止2026年12月31日，人工智能方向。" * 5),
        event_id="e-wp6-rules-classify",
    )
    conn = db.connect(settings.db_path)
    try:
        from app import ingest
        assert ingest.ingest_batch(conn, settings, {"schema_version": 1, "events": [event]})["results"][0]["status"] == "accepted"
    finally:
        conn.close()
    llm = FakeLLM(settings)
    StageWorkerPool(
        settings, llm=llm, runtime=FakeRuntime(),
        clock=lambda: dt.datetime.now(dt.timezone.utc), worker_id="worker-rules-classify",
    ).run_once()
    conn = db.connect(settings.db_path)
    try:
        art = dict(conn.execute("SELECT * FROM analyzed_articles").fetchone())
        assert art["category_engine"] == "rules" and art["industry_engine"] == "rules"
        meta = json.loads(art["engine_metadata_json"])
        assert meta["classify"]["category"]["rule_version"] == "category-rules-v1"
        assert meta["classify"]["industry"]["rule_version"] == "industry-rules-v1"
        assert meta["classify"]["category"]["engine"] == "rules"
        assert meta["classify"]["industry"]["engine"] == "rules"
        assert meta["classify"]["industry"]["fallback_reason"] == "rules_mode"
    finally:
        conn.close()


def test_projection_metadata_per_dimension_and_cache_semantics():
    rows = {
        "classify": {"engine": "cache", "model": "m", "prompt_version": "cp", "fallback_reason": "", "confidence": 0.9},
        "relevance": {"engine": "cache", "model": "m", "prompt_version": "rp", "fallback_reason": "", "confidence": 0.7},
        "value": {"engine": "cache", "model": "m", "prompt_version": "vp", "fallback_reason": "", "confidence": 0.8},
    }
    results = {
        "classify": {"category": "project_application", "category_confidence": 0.9, "category_engine": "llm"},
        "relevance": {"relevance_score": 0.7, "relevance_engine": "llm"},
        "value": {"value_score": 0.8, "value_band": "high", "engine": "llm"},
    }
    meta = stage_routing.build_projection_metadata(rows, results)
    assert set(meta["classify"].keys()) == {"category"}  # missing industry not fabricated
    assert meta["classify"]["category"]["engine"] == "llm"
    assert meta["value"]["engine"] == "llm" and meta["value"]["cache_hit"] is True
    assert meta["value"]["model_version"] == "m" and meta["value"]["prompt_version"] == "vp"
    assert meta["value"]["confidence"] == 0.8
    assert meta["relevance"]["engine"] == "llm" and meta["relevance"]["cache_hit"] is True
    rules_rows = {"classify": {"engine": "rules", "model": "", "prompt_version": "", "fallback_reason": "rules_mode", "rule_version": "category-rules-v1", "confidence": 0.5}}
    rules_results = {"classify": {
        "category": "project_application", "category_confidence": 0.4, "category_engine": "rules",
        "industry": "other", "industry_confidence": 0.35, "industry_engine": "rules",
    }}
    rmeta = stage_routing.build_projection_metadata(rules_rows, rules_results)
    assert rmeta["classify"]["category"]["rule_version"] == "category-rules-v1"
    assert rmeta["classify"]["industry"]["rule_version"] == "industry-rules-v1"
    assert rmeta["classify"]["industry"]["fallback_reason"] == "rules_mode"
    # If industry engine is absent, it must not inherit category engine.
    missing_results = {"classify": {"category": "project_application", "category_confidence": 0.4, "category_engine": "rules", "industry": "other", "industry_confidence": 0.35}}
    mmeta = stage_routing.build_projection_metadata(rules_rows, missing_results)
    assert "industry" not in mmeta["classify"]


def test_cached_stage_extra_restores_rule_version_and_confidence(tmp_path):
    from app import stage_cache
    from app.stage_executors import cached_stage_extra

    settings = _settings(tmp_path, relevance_engine_mode="shadow")
    inp = ArticleInput(
        namespace="news", article_id="d" * 32, content_hash="sha256:" + "2" * 64,
        hash_version="news-analysis-input-v1", source="src", url="https://example.com/d",
        title="通知", body="申报内容" * 20, body_html=None,
        published_at="2026-03-05 09:30:00", published_at_utc="2026-03-05 01:30:00",
        timezone="Asia/Shanghai", content_length=80, source_updated_at=None,
    )
    result = {"relevance_score": 0.7, "relevance_engine": "rules", "relevance_reason": "规则"}
    meta = {
        "rule_version": "relevance-rules-v1",
        "confidence": 0.7,
        "wp6": {"engine": "rules", "model": "", "prompt_version": "", "fallback_reason": "rules_mode"},
    }
    extra = cached_stage_extra(
        "relevance", settings=settings, input_row=inp, prior_results={}, result=result,
        cached_engine="rules", cached_model="", cached_prompt_version="",
        cached_fallback_reason="rules_mode", meta=meta,
    )
    assert extra["rule_version"] == "relevance-rules-v1"
    assert extra["confidence"] == 0.7
    md = extra["engine_metadata"]
    assert md["engine"] == "rules" and md["rule_version"] == "relevance-rules-v1"
    assert md["fallback_reason"] == "rules_mode" and md["cache_hit"] is True
    assert len(extra["shadow_rows"]) == 1
    assert extra["shadow_rows"][0]["candidate_engine"] == "rules"
    # Routing mode is part of the stage-cache config fingerprint: rules cannot reuse llm cache.
    assert stage_cache.stage_config_hash("relevance", replace(settings, relevance_engine_mode="legacy")) != stage_cache.stage_config_hash("relevance", replace(settings, relevance_engine_mode="rules"))




def test_rules_rollback_to_legacy_reanalysis_updates_latest(tmp_path, monkeypatch):
    settings = _settings(
        tmp_path,
        classify_engine_mode="rules", relevance_engine_mode="rules",
        tags_engine_mode="rules", value_engine_mode="rules",
    )

    class Factory(FakeLLM):
        def __init__(self, _settings):
            super().__init__(settings)

    monkeypatch.setattr(pipeline, "LLMClient", Factory)
    first = analyze_batch(settings, limit=4, concurrency=1)
    assert first["analyzed"] == 4
    conn = db.connect(settings.db_path)
    try:
        before = [dict(r) for r in conn.execute("SELECT article_id, category_engine, relevance_engine, tag_engine, value_engine FROM analyzed_articles").fetchall()]
        assert all(r["category_engine"] == "rules" for r in before)
        assert all(r["value_engine"] in ("rules", "deterministic") for r in before)
    finally:
        conn.close()
    rolled = replace(settings, classify_engine_mode="legacy", relevance_engine_mode="legacy", tags_engine_mode="legacy", value_engine_mode="legacy")

    class LegacyFactory(FakeLLM):
        def __init__(self, _settings):
            super().__init__(rolled)

    monkeypatch.setattr(pipeline, "LLMClient", LegacyFactory)
    second = analyze_batch(rolled, limit=4, force=True, concurrency=1)
    assert second["analyzed"] == 4 and second["errors"] == 0
    conn = db.connect(rolled.db_path)
    try:
        after = [dict(r) for r in conn.execute("SELECT article_id, category_engine, relevance_engine, tag_engine, value_engine, value_score FROM analyzed_articles ORDER BY article_id").fetchall()]
        assert all(r["category_engine"] == "llm" and r["value_engine"] == "llm" for r in after)
        assert all(r["value_score"] is not None for r in after)
        assert conn.execute("SELECT COUNT(*) FROM analysis_shadow_results").fetchone()[0] == 0
    finally:
        conn.close()


def test_value_version_retention_and_latest_materialization(tmp_path):
    db.init_db(tmp_path / "insight.db")
    conn = db.connect(tmp_path / "insight.db")
    try:
        conn.execute(
            "INSERT INTO analyzed_articles(article_id, source, url, title, content_length, analyzed_at) VALUES (?,?,?,?,?,?)",
            ("a1", "s", "https://example.com/a1", "t", 10, "2026-01-01 00:00:00"),
        )
        conn.commit()
        old = {"value_score": 0.2, "value_band": "low", "category_fit": 0.5, "dimensions": {}, "evidence": {}, "reason": "old", "engine": "deterministic", "model": "", "prompt_version": "value-v2.1", "status": "review", "score_version": "value-v2-prev"}
        latest = {"value_score": 0.8, "value_band": "high", "category_fit": 0.9, "dimensions": {}, "evidence": {}, "reason": "new", "engine": "llm", "model": "m", "prompt_version": "value-v2.1", "status": "ok"}
        newer = {"value_score": 0.95, "value_band": "high", "category_fit": 0.95, "dimensions": {}, "evidence": {}, "reason": "newer", "engine": "rules", "model": "", "prompt_version": "value-v2.1", "status": "review"}
        assert db.save_value_score(conn, article_id="a1", result=old) is True
        assert db.save_value_score(conn, article_id="a1", result=latest) is True
        assert db.get_value_score(conn, "a1", score_version="value-v2-prev") is not None
        row = conn.execute("SELECT value_score, value_score_version FROM analyzed_articles WHERE article_id=?", ("a1",)).fetchone()
        assert tuple(row) == (0.8, "value-v2")
        assert db.save_value_score(conn, article_id="a1", result=newer) is True
        assert db.get_value_score(conn, "a1")["value_score"] == 0.95
        assert db.get_value_score(conn, "a1", score_version="value-v2-prev")["reason"] == "old"
        row2 = conn.execute("SELECT value_score, value_engine, value_score_version FROM analyzed_articles WHERE article_id=?", ("a1",)).fetchone()
        assert tuple(row2) == (0.95, "rules", "value-v2")
    finally:
        conn.close()


def test_shadow_retention_prune_dry_run_and_real_delete(tmp_path):
    settings = _settings(tmp_path, analysis_shadow_retention_days=7)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        old_row = {"namespace": "news", "article_ref": "0123456789abcdef0123456789abcdef", "source": "s", "stage": "relevance", "dimension": "", "mode": "shadow", "baseline_engine": "llm", "baseline_version": "m", "baseline_prompt_version": "", "baseline_confidence": 0.5, "baseline_label": "", "baseline_value_json": "{\"score\": 0.5}", "candidate_engine": "rules", "candidate_version": "relevance-rules-v1", "candidate_confidence": 0.4, "candidate_label": "", "candidate_value_json": "{\"score\": 0.4}", "agree": False, "fallback_reason": ""}
        new_row = dict(old_row)
        old_time = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=10)).strftime("%Y-%m-%d %H:%M:%S")
        shadow_results.insert_shadow_rows(conn, [{**old_row, "created_at": old_time}])
        shadow_results.insert_shadow_rows(conn, [new_row])
        conn.commit()
        assert conn.execute("SELECT COUNT(*) FROM analysis_shadow_results").fetchone()[0] == 2
        wrapper_dry = prune.prune(settings, days=90, dry_run=True)
        assert wrapper_dry["deleted"]["analysis_shadow_results"] == 1
        assert conn.execute("SELECT COUNT(*) FROM analysis_shadow_results").fetchone()[0] == 2
        dry = db.prune_old_data(conn, retention_days=90, dry_run=True, shadow_retention_days=7)
        assert dry["deleted"]["analysis_shadow_results"] == 1
        assert conn.execute("SELECT COUNT(*) FROM analysis_shadow_results").fetchone()[0] == 2
        wrapper_real = prune.prune(settings, days=90)
        assert wrapper_real["deleted"]["analysis_shadow_results"] == 1
        assert conn.execute("SELECT COUNT(*) FROM analysis_shadow_results").fetchone()[0] == 1
        assert "analysis_shadow_results" in prune._DRY_RUN_TABLES
    finally:
        conn.close()


def test_shadow_retention_independent_when_article_retention_zero(tmp_path):
    settings = _settings(tmp_path, analysis_shadow_retention_days=7)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        old_row = {"namespace": "news", "article_ref": "0123456789abcdef0123456789abcdef", "source": "s", "stage": "relevance", "dimension": "", "mode": "shadow", "baseline_engine": "llm", "baseline_version": "m", "baseline_prompt_version": "", "baseline_confidence": 0.5, "baseline_label": "", "baseline_value_json": "{}", "candidate_engine": "rules", "candidate_version": "relevance-rules-v1", "candidate_confidence": 0.4, "candidate_label": "", "candidate_value_json": "{}", "agree": False, "fallback_reason": ""}
        old_time = (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=10)).strftime("%Y-%m-%d %H:%M:%S")
        shadow_results.insert_shadow_rows(conn, [{**old_row, "created_at": old_time}])
        conn.commit()
        dry = prune.prune(settings, days=0, dry_run=True)
        assert dry["skipped"] is True
        assert dry["deleted"]["analysis_shadow_results"] == 1
        assert conn.execute("SELECT COUNT(*) FROM analysis_shadow_results").fetchone()[0] == 1
        real = prune.prune(settings, days=0)
        assert real["skipped"] is True
        assert real["deleted"]["analysis_shadow_results"] == 1
        assert conn.execute("SELECT COUNT(*) FROM analysis_shadow_results").fetchone()[0] == 0
    finally:
        conn.close()


def test_stage_executor_rules_and_shadow_paths(tmp_path):
    base = _settings(tmp_path)
    inp = ArticleInput(
        namespace="news", article_id="a" * 32, content_hash="sha256:" + "1" * 64,
        hash_version="news-analysis-input-v1", source="src", url="https://example.com/a",
        title="关于申报人工智能项目的通知",
        body="申报条件明确，截止时间为2026年4月20日，资助500万元。" * 8,
        body_html="<p>申报</p>", published_at="2026-03-05 09:30:00",
        published_at_utc="2026-03-05 01:30:00", timezone="Asia/Shanghai",
        content_length=300, source_updated_at=None,
    )
    llm = FakeLLM(base)
    legacy = execute_stage("classify", settings=base, llm=llm, input_row=inp)
    assert legacy.engine == "llm" and llm.calls == ["classify"]
    rules_settings = replace(base, classify_engine_mode="rules")
    llm_r = FakeLLM(rules_settings)
    rules = execute_stage("classify", settings=rules_settings, llm=llm_r, input_row=inp)
    assert llm_r.calls == []
    assert rules.engine == "rules" and rules.degraded
    assert rules.result is not None and rules.result["category_engine"] == "rules"
    assert rules.fallback_reason == "rules_mode"
    assert rules.extra["rule_version"] == "category-rules-v1"
    shadow_settings = replace(base, classify_engine_mode="shadow", relevance_engine_mode="shadow", tags_engine_mode="shadow", value_engine_mode="shadow")
    llm_s = FakeLLM(shadow_settings)
    shadow = execute_stage("classify", settings=shadow_settings, llm=llm_s, input_row=inp)
    assert shadow.result == legacy.result
    assert len(shadow.extra["shadow_rows"]) == 2
    assert all(r["stage"] == "classify" for r in shadow.extra["shadow_rows"])
    assert {r["dimension"] for r in shadow.extra["shadow_rows"]} == {"category", "industry"}
    relevance_prior = {"classify": legacy.result or {}}
    rel_s = execute_stage("relevance", settings=shadow_settings, llm=llm_s, input_row=inp, prior_results=relevance_prior)
    assert len(rel_s.extra["shadow_rows"]) == 1 and rel_s.result is not None
    tags_s = execute_stage("tags", settings=shadow_settings, llm=llm_s, input_row=inp, prior_results=relevance_prior)
    assert len(tags_s.extra["shadow_rows"]) == 1
    value_prior = dict(relevance_prior)
    value_prior["tags"] = tags_s.result or {}
    value_s = execute_stage("value", settings=shadow_settings, llm=llm_s, input_row=inp, prior_results=value_prior)
    assert len(value_s.extra["shadow_rows"]) == 1
    assert all("申报条件明确" not in json.dumps(r, ensure_ascii=False) for r in value_s.extra["shadow_rows"])


def test_stage_worker_persists_shadow_rows_and_stage_metadata(tmp_path):
    settings = _settings(
        tmp_path, news_source_mode="live",
        classify_engine_mode="shadow", relevance_engine_mode="shadow",
        tags_engine_mode="shadow", value_engine_mode="shadow",
    )
    db.init_db(settings.db_path)
    article = {
        "id": "a" * 32, "source": "src", "url": "https://example.com/a",
        "title": "关于申报人工智能项目的通知",
        "list_title": "", "published_at": "2026-12-30 10:00:00",
        "published_at_utc": "2026-12-30 02:00:00", "timezone": "Asia/Shanghai",
        "content": "某项目申报通知：截止2026年12月31日，人工智能方向。" * 5,
        "raw_content": "某项目申报通知：截止2026年12月31日，人工智能方向。" * 5,
        "body_html": "<p>某项目申报通知</p>", "content_length": 100,
        "updated_at": "2026-12-30 10:00:05",
    }
    event = build_reconcile_event(namespace="news", article=article, event_id="e-wp6-shadow")
    conn = db.connect(settings.db_path)
    try:
        from app import ingest
        res = ingest.ingest_batch(conn, settings, {"schema_version": 1, "events": [event]})
        assert res["results"][0]["status"] == "accepted"
    finally:
        conn.close()
    llm = FakeLLM(settings)
    pool = StageWorkerPool(
        settings, llm=llm, runtime=FakeRuntime(),
        clock=lambda: dt.datetime.now(dt.timezone.utc), worker_id="worker-wp6",
    )
    summary = pool.run_once()
    assert summary["failed"] == 0 and summary["succeeded"] >= 5
    conn = db.connect(settings.db_path)
    try:
        shadows = [dict(r) for r in conn.execute("SELECT * FROM analysis_shadow_results").fetchall()]
        assert len(shadows) >= 5
        assert {r["stage"] for r in shadows} >= {"classify", "relevance", "tags", "value"}
        stages = [dict(r) for r in conn.execute(
            "SELECT stage, rule_version, confidence FROM analysis_stage_runs "
            "WHERE stage IN ('classify','relevance','tags','value') AND status='succeeded'"
        ).fetchall()]
        assert stages and all(r["confidence"] is not None for r in stages)
        art = dict(conn.execute("SELECT * FROM analyzed_articles").fetchone())
        meta = json.loads(art["engine_metadata_json"])
        assert meta["classify"]["category"]["engine"] == "llm"
        assert meta["value"]["confidence"] is not None
    finally:
        conn.close()


def test_compose_and_env_example_expose_wp6_variables():
    root = Path(__file__).resolve().parent.parent
    keys = (
        "CLASSIFY_ENGINE_MODE", "RELEVANCE_ENGINE_MODE", "TAGS_ENGINE_MODE", "VALUE_ENGINE_MODE",
        "STAGE_ENGINE_CANARY_SOURCES", "STAGE_ENGINE_CANARY_PERCENT",
        "CLASSIFY_CANARY_SOURCES", "CLASSIFY_CANARY_PERCENT",
        "RELEVANCE_CANARY_SOURCES", "RELEVANCE_CANARY_PERCENT",
        "TAGS_CANARY_SOURCES", "TAGS_CANARY_PERCENT",
        "VALUE_CANARY_SOURCES", "VALUE_CANARY_PERCENT",
        "ANALYSIS_SHADOW_RETENTION_DAYS",
    )
    compose = (root / "docker-compose.yml").read_text(encoding="utf-8")
    env_example = (root / ".env.example").read_text(encoding="utf-8")
    for key in keys:
        assert key in compose, key
        assert key in env_example, key


def _seed_backfill_article(settings, article_id="a" * 32):
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        conn.execute(
            "INSERT INTO analyzed_articles(article_id, source, url, title, body,"
            " published_at, published_at_utc, content_length, category, category_confidence,"
            " industry, industry_confidence, industry_engine, relevance_score, analyzed_at)"
            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                article_id, "src-bf", "https://example.com/bf", "关于申报人工智能项目的通知",
                "申报条件明确，截止时间为2026年4月20日，资助500万元。" * 8,
                "2026-03-05 09:30:00", "2026-03-05 01:30:00", 300,
                "project_application", 0.9, "", None, None, None, "2026-03-05 10:00:00",
            ),
        )
        conn.commit()
    finally:
        conn.close()


def test_backfill_scripts_honor_rules_mode_and_shadow(tmp_path, monkeypatch):
    from app import backfill_industries, backfill_relevance, backfill_value

    rules_settings = _settings(
        tmp_path / "rules",
        classify_engine_mode="rules", relevance_engine_mode="rules", value_engine_mode="rules",
    )
    _seed_backfill_article(rules_settings)
    conn_seed = db.connect(rules_settings.db_path)
    try:
        conn_seed.execute(
            "UPDATE analyzed_articles SET engine_metadata_json=?",
            (json.dumps({"relevance": {"engine": "llm"}, "industry": {"engine": "llm"},
                         "classify": {"category": {"engine": "llm"}}}),),
        )
        conn_seed.commit()
    finally:
        conn_seed.close()
    created = []

    def factory(s):
        instance = FakeLLM(s)
        created.append(instance)
        return instance

    for module in (backfill_relevance, backfill_industries, backfill_value):
        monkeypatch.setattr(module, "LLMClient", factory)
    assert backfill_relevance.backfill_relevance(rules_settings, limit=5)["engines"] == {"rules": 1}
    assert backfill_industries.backfill_industries(rules_settings, limit=5)["engines"] == {"rules": 1}
    assert backfill_value.backfill_values(rules_settings, limit=5)["engines"] == {"rules": 1}
    assert all(not inst.calls for inst in created)
    conn = db.connect(rules_settings.db_path)
    try:
        row = conn.execute("SELECT relevance_engine, industry_engine, value_engine FROM analyzed_articles").fetchone()
        assert tuple(row) == ("rules", "rules", "rules")
        meta = json.loads(conn.execute("SELECT engine_metadata_json FROM analyzed_articles").fetchone()[0])
        assert meta["relevance"]["engine"] == "rules"
        assert meta["relevance"]["rule_version"] == "relevance-rules-v1"
        assert meta["relevance"]["fallback_reason"] == "rules_mode"
        assert meta["classify"]["industry"]["engine"] == "rules"
        assert meta["classify"]["industry"]["rule_version"] == "industry-rules-v1"
        assert meta["classify"]["category"]["engine"] == "llm"  # unrelated dim preserved
        assert meta["value"]["engine"] == "rules"
        assert meta["value"]["rule_version"] == "value-rules-v1"
        assert conn.execute("SELECT COUNT(*) FROM analysis_shadow_results").fetchone()[0] == 0
    finally:
        conn.close()

    shadow_settings = _settings(
        tmp_path / "shadow",
        classify_engine_mode="shadow", relevance_engine_mode="shadow", value_engine_mode="shadow",
    )
    _seed_backfill_article(shadow_settings)
    conn_seed2 = db.connect(shadow_settings.db_path)
    try:
        conn_seed2.execute(
            "UPDATE analyzed_articles SET engine_metadata_json=?",
            (json.dumps({"relevance": {"engine": "rules"}, "industry": {"engine": "rules"},
                         "value": {"engine": "rules"}}),),
        )
        conn_seed2.commit()
    finally:
        conn_seed2.close()
    created_shadow = []

    def shadow_factory(s):
        instance = FakeLLM(s)
        created_shadow.append(instance)
        return instance

    for module in (backfill_relevance, backfill_industries, backfill_value):
        monkeypatch.setattr(module, "LLMClient", shadow_factory)
    assert backfill_relevance.backfill_relevance(shadow_settings, limit=5)["engines"] == {"llm": 1}
    assert backfill_industries.backfill_industries(shadow_settings, limit=5)["engines"] == {"llm": 1}
    assert backfill_value.backfill_values(shadow_settings, limit=5)["engines"] == {"llm": 1}
    assert all(inst.calls for inst in created_shadow)
    conn = db.connect(shadow_settings.db_path)
    try:
        shadows = [dict(r) for r in conn.execute("SELECT * FROM analysis_shadow_results").fetchall()]
        assert {r["stage"] for r in shadows} == {"classify", "relevance", "value"}
        row_s = conn.execute("SELECT engine_metadata_json FROM analyzed_articles").fetchone()
        meta_s = json.loads(row_s[0])
        assert meta_s["relevance"]["engine"] == "llm"
        assert meta_s["relevance"]["model_version"] == "fake-wp6-model"
        assert meta_s["relevance"]["cache_hit"] is False
        assert meta_s["classify"]["industry"]["engine"] == "llm"
        assert meta_s["classify"]["industry"]["rule_version"] == ""
        assert meta_s["value"]["engine"] == "llm"
        assert meta_s["value"]["prompt_version"] == "value-v2.1"
        dump = json.dumps(shadows, ensure_ascii=False)
        assert "申报条件明确" not in dump
        assert "https://example.com/bf" not in dump
    finally:
        conn.close()
