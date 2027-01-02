"""Regression tests for CodeRabbit PR#24 cache/telemetry findings + endpoint fingerprint."""

from __future__ import annotations

import datetime as dt
from dataclasses import replace
from pathlib import Path

from app import db, stage_cache, telemetry
from app.settings import load_settings

UTC = dt.timezone.utc


def _settings(tmp_path: Path, **overrides):
    base = dict(
        data_dir=tmp_path,
        news_source_mode="live",
        llm_api_key="sk-test-fake-key",
        llm_model="test-model",
        llm_base_url="https://api.example.test/v1",
        api_key="",
        require_auth=False,
        admin_password="",
        llm_circuit_breaker_enabled=False,
        stage_cache_enabled=True,
    )
    base.update(overrides)
    return replace(load_settings(), **base)


def test_mark_cache_hit_only_links_article_when_cache_row_exists(tmp_path):
    """CR 5115274491: a missing/deleted cache row must not leave a dangling
    stage_cache_articles association, while the hit event is still recorded."""
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    cache_key = "sha256:" + "1" * 64
    now = dt.datetime(2027, 1, 1, 12, 0, tzinfo=UTC)
    conn = db.connect(settings.db_path)
    try:
        stage_cache.mark_cache_hit(
            conn,
            key={
                "cache_key": cache_key,
                "stage": "classify",
                "namespace": "news",
                "content_hash": "content-1",
            },
            article_id="art-1",
            now=now,
            settings=settings,
            commit=True,
        )
        assert conn.execute("SELECT COUNT(*) FROM stage_cache").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM stage_cache_articles").fetchone()[0] == 0
        events = [dict(r) for r in conn.execute(
            "SELECT event, stage FROM stage_cache_events ORDER BY id"
        ).fetchall()]
        assert any(e["event"] == "hit" and e["stage"] == "classify" for e in events)
        # Once the cache row exists the association is written and hit counted.
        conn.execute(
            "INSERT INTO stage_cache (cache_key, namespace, content_hash, stage,"
            " stage_version, result_json, result_hash, created_at, updated_at)"
            " VALUES (?,?,?,?,?,?,?,?,?)",
            (
                cache_key, "news", "content-1", "classify", "v1", "{}",
                "sha256:" + "2" * 64, stage_cache._iso(now), stage_cache._iso(now),
            ),
        )
        stage_cache.mark_cache_hit(
            conn,
            key={"cache_key": cache_key, "stage": "classify", "namespace": "news"},
            article_id="art-1",
            now=now,
            settings=settings,
            commit=True,
        )
        links = conn.execute(
            "SELECT cache_key, article_id FROM stage_cache_articles"
        ).fetchall()
        assert [(r["cache_key"], r["article_id"]) for r in links] == [(cache_key, "art-1")]
        hit_count = conn.execute(
            "SELECT hit_count FROM stage_cache WHERE cache_key = ?", (cache_key,)
        ).fetchone()[0]
        assert hit_count == 1
    finally:
        conn.close()


def test_cost_report_attributes_provider_operation_per_execution(tmp_path):
    """CR 5115274494: stage events must align with attempts from the same
    execution (trace/job), not mix providers across re-analyses."""
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    for trace_id, job_id, provider, operation in (
        ("t1", "j1", "prov-a", "op-a"),
        ("t2", "j2", "prov-b", "op-b"),
    ):
        with telemetry.run_scope(trace_id=trace_id, job_id=job_id, article_ref="ref-same"):
            telemetry.record_attempt(
                settings, stage="classify", engine="llm", model_version="test-model",
                provider=provider, operation=operation, attempt=1, duration_ms=10,
                status="success", input_tokens=10, output_tokens=5,
                estimated=False, usage_missing=False,
            )
            with telemetry.stage_scope("classify", prompt_version="p", settings=settings) as st:
                st.finish("llm")
    conn = db.connect(settings.db_path)
    try:
        report = telemetry.build_cost_report(
            conn, settings, days=7, group_by=["provider", "operation", "stage"]
        )
    finally:
        conn.close()
    assert report["totals"]["successful_stages"] == 2
    groups = [g for g in report["groups"] if g.get("stage") == "classify"]
    by_provider = {g.get("provider"): g for g in groups}
    assert set(by_provider) == {"prov-a", "prov-b"}
    for provider, operation in (("prov-a", "op-a"), ("prov-b", "op-b")):
        group = by_provider[provider]
        assert group["operation"] == operation
        assert group["attempts"] == 1
        assert group["success_items"] == 1
        assert group["successful_stages"] == 1


def test_cost_report_cache_window_uses_rfc3339_lower_bound(tmp_path):
    """CR 5115274498: stage_cache_events use "T" timestamps; the lower bound
    must use the same format instead of a space-separated wall-clock string."""
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        stage_cache.record_cache_event(
            conn, event="hit", stage="classify",
            now=dt.datetime(2026, 12, 31, 8, 0, tzinfo=UTC),
            settings=settings, avoided_attempts=1, avoided_tokens=100, commit=False,
        )
        stage_cache.record_cache_event(
            conn, event="hit", stage="classify",
            now=dt.datetime(2026, 12, 31, 20, 0, tzinfo=UTC),
            settings=settings, avoided_attempts=1, avoided_tokens=50, commit=False,
        )
        conn.commit()
        # days=1 from 2027-01-01 15:00 UTC -> lower bound 2026-12-31 15:00 UTC.
        report = telemetry.build_cost_report(
            conn, settings, days=1, now=dt.datetime(2027, 1, 1, 15, 0, tzinfo=UTC),
        )
    finally:
        conn.close()
    cache = report["stage_cache"]
    assert cache["hits"] == 1
    assert cache["avoided_provider_attempts_estimate"] == 1
    assert cache["avoided_tokens_estimate"] == 50


def test_cost_report_emits_cache_only_group_with_zero_attempts(tmp_path):
    """CR 5115274501: cache-hit stage events have no physical attempt but must
    still produce a report group (engine=cache) carrying cache_hit_stages."""
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    with telemetry.run_scope(trace_id="t-cache", job_id="j-cache", article_ref="ref-cache"):
        with telemetry.stage_scope("classify", prompt_version="p", settings=settings) as st:
            st.finish("cache")
    conn = db.connect(settings.db_path)
    try:
        report = telemetry.build_cost_report(conn, settings, days=7)
    finally:
        conn.close()
    assert report["totals"]["cache_hit_stages"] == 1
    assert report["totals"]["successful_stages"] == 1
    cache_groups = [g for g in report["groups"] if g.get("engine") == "cache"]
    assert len(cache_groups) == 1
    group = cache_groups[0]
    assert group["stage"] == "classify"
    assert group["attempts"] == 0
    assert group["cache_hit_stages"] == 1
    assert group["successful_stages"] == 1
    assert group["success_items"] == 1
    assert group["cost"] is None
    assert group["cost_complete"] is False


def test_stage_config_hash_tracks_llm_endpoint_without_credentials(tmp_path):
    """Coordinated pipeline finding: LLM_BASE_URL changes invalidate stage
    cache config hash; userinfo/query/fragment/api key never participate."""
    base = _settings(tmp_path, llm_base_url="https://api.example.test/v1")
    h_base = stage_cache.stage_config_hash("classify", base)
    for stage in ("classify", "extract", "tags"):
        h = stage_cache.stage_config_hash(stage, base)
        assert h != stage_cache.stage_config_hash(
            stage, replace(base, llm_base_url="https://other.example.test/v1")
        )
        assert h != stage_cache.stage_config_hash(
            stage, replace(base, llm_base_url="https://api.example.test/v2")
        )
        assert h != stage_cache.stage_config_hash(
            stage, replace(base, llm_base_url="http://api.example.test/v1")
        )
        assert h != stage_cache.stage_config_hash(
            stage, replace(base, llm_base_url="https://api.example.test:8443/v1")
        )
    # Normalized endpoint equivalence and credential stripping.
    assert stage_cache.stage_config_hash(
        "classify", replace(base, llm_base_url="https://API.EXAMPLE.TEST:443/v1/")
    ) == h_base
    cred = replace(
        base,
        llm_base_url="https://user:pw@api.example.test/v1?token=secret#frag",
    )
    assert stage_cache.stage_config_hash("classify", cred) == h_base
    fp = stage_cache._llm_endpoint_fingerprint(cred)
    assert fp == stage_cache._llm_endpoint_fingerprint(base)
    assert "user" not in fp and "pw" not in fp and "secret" not in fp
    key1 = replace(base, llm_api_key="sk-key-one")
    key2 = replace(base, llm_api_key="sk-key-two")
    assert stage_cache.stage_config_hash("classify", key1) == stage_cache.stage_config_hash(
        "classify", key2
    )
    # Empty endpoint remains safe (legacy/off configs).
    empty = replace(base, llm_base_url="")
    assert stage_cache._llm_endpoint_fingerprint(empty) == ""
    assert isinstance(stage_cache.stage_config_hash("classify", empty), str)
