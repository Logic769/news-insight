"""WP3 T4c: llm_attempts provider/operation schema + extended cost report."""

from __future__ import annotations

import json
import os
import sqlite3
import stat
from dataclasses import replace
from pathlib import Path

import pytest

from app import db, stage_cache, telemetry
from app.llm import LLMClient
from app.settings import load_settings


def _pricing(tmp_path: Path) -> str:
    path = tmp_path / "pricing.json"
    path.write_text(
        json.dumps(
            {
                "version": "fr-test-v1",
                "currency": "USD",
                "models": {
                    "test-model": {
                        "input_per_mtok": 1000.0,
                        "output_per_mtok": 1000.0,
                        "cache_input_per_mtok": 500.0,
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    return str(path)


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
        llm_pricing_file=_pricing(tmp_path),
        stage_cache_enabled=True,
    )
    base.update(overrides)
    return replace(load_settings(), **base)


def test_llm_attempts_additive_provider_operation_migration_and_readonly_failfast(tmp_path):
    path = tmp_path / "migrate.db"
    db.init_db(path)
    raw = sqlite3.connect(path)
    raw.execute("ALTER TABLE llm_attempts DROP COLUMN provider")
    raw.execute("ALTER TABLE llm_attempts DROP COLUMN operation")
    raw.execute(
        "INSERT INTO llm_attempts(created_at, stage, status, model_version)"
        " VALUES ('2027-01-01 00:00:00','classify','success','old-model')"
    )
    raw.commit()
    raw.close()
    db.init_db(path)
    db.init_db(path)
    conn = db.connect(path)
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(llm_attempts)")}
        assert {"provider", "operation"} <= cols
        row = dict(conn.execute("SELECT provider, operation, model_version FROM llm_attempts").fetchone())
        assert row == {"provider": "", "operation": "", "model_version": "old-model"}
    finally:
        conn.close()

    # Remove the new columns again; a read-only DB must fail fast naming them.
    raw = sqlite3.connect(path)
    raw.execute("ALTER TABLE llm_attempts DROP COLUMN provider")
    raw.execute("ALTER TABLE llm_attempts DROP COLUMN operation")
    raw.execute("PRAGMA journal_mode=DELETE")
    raw.commit()
    raw.close()
    os.chmod(path, stat.S_IREAD)
    try:
        with pytest.raises(RuntimeError) as ctx:
            db.init_db(path)
        message = str(ctx.value)
        assert "provider" in message and "operation" in message, message
    finally:
        os.chmod(path, stat.S_IREAD | stat.S_IWRITE)
    db.init_db(path)
    conn = db.connect(path)
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(llm_attempts)")}
        assert {"provider", "operation"} <= cols
    finally:
        conn.close()


def test_llm_client_records_provider_host_and_operation(tmp_path):
    settings = _settings(tmp_path, llm_provider="")
    db.init_db(settings.db_path)

    class Resp:
        status_code = 200
        headers = {}

        def json(self):
            return {
                "choices": [{"message": {"content": '{"ok": true}'}}],
                "usage": {"prompt_tokens": 5, "completion_tokens": 2},
            }

    class Http:
        def post(self, *args, **kwargs):
            return Resp()

        def close(self):
            pass

    client = LLMClient(settings)
    client._client = Http()
    try:
        assert client.chat_json("s", "u", retries=0) == {"ok": True}
    finally:
        client.close()
    conn = db.connect(settings.db_path)
    try:
        row = dict(conn.execute("SELECT * FROM llm_attempts").fetchone())
    finally:
        conn.close()
    assert row["provider"] == "api.example.test"
    assert "://" not in row["provider"] and "/v1" not in row["provider"]
    assert "sk-test-fake-key" not in json.dumps(row)
    assert row["operation"] == "chat_json"
    assert row["status"] == "success"


def test_provider_label_rejects_secret_like_explicit_and_uses_safe_host(tmp_path):
    settings = _settings(tmp_path, llm_provider="sk-secret-token-123456")
    assert telemetry.provider_label(settings) == "api.example.test"
    assert telemetry.provider_label(replace(settings, llm_provider="my-provider_1")) == "my-provider_1"
    assert telemetry.provider_label(
        replace(settings, llm_provider="https://internal.example/secret?token=x")
    ) == "api.example.test"


def test_cost_report_per1000_latency_retry_cache_and_reconciliation(tmp_path):
    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    seed = db.connect(settings.db_path)
    try:
        for aid in ("art-a", "art-b"):
            db.save_analysis(
                seed, article_id=aid, source="src", url=f"https://example.com/{aid}",
                title=f"title-{aid}", published_at="2026-12-30 10:00:00",
                published_at_utc="2026-12-30 02:00:00", content_length=1,
                tag_engine="llm", extract_engine="llm", tags=[], extractions=[],
                category="other", body="x",
            )
        seed.commit()
    finally:
        seed.close()
    with telemetry.run_scope(article_ref="ref-a", job_id="job-1"):
        telemetry.record_attempt(
            settings, stage="classify", engine="llm", model_version="test-model",
            provider="prov-a", operation="chat_json", attempt=1, duration_ms=10,
            status="success", input_tokens=1000, output_tokens=100, cache_hit=True,
            cache_tokens=200, estimated=False, usage_missing=False,
        )
        telemetry.record_attempt(
            settings, stage="tags", engine="llm", model_version="test-model",
            provider="prov-a", operation="chat_json", attempt=1, duration_ms=20,
            status="success", input_tokens=200, output_tokens=50,
        )
    with telemetry.run_scope(article_ref="ref-b", job_id="job-1"):
        telemetry.record_attempt(
            settings, stage="relevance", engine="llm", model_version="test-model",
            provider="prov-b", operation="chat_json", attempt=1, duration_ms=30,
            status="timeout", input_tokens=100, output_tokens=0,
            estimated=True, usage_missing=True,
        )
        telemetry.record_attempt(
            settings, stage="relevance", engine="llm", model_version="test-model",
            provider="prov-b", operation="chat_json", attempt=2, duration_ms=40,
            status="success", input_tokens=100, output_tokens=20,
        )
        with telemetry.stage_scope("relevance", prompt_version="p", settings=settings) as st:
            st.finish("llm")
        with telemetry.stage_scope("relevance", prompt_version="p", settings=settings) as st:
            st.finish("cache")
    for aid, stage in (("ref-a", "classify"), ("ref-a", "tags")):
        with telemetry.run_scope(article_ref=aid, job_id="job-1"):
            with telemetry.stage_scope(stage, prompt_version="p", settings=settings) as st:
                st.finish("llm")
    conn = db.connect(settings.db_path)
    try:
        stage_cache.record_cache_event(
            conn, event="hit", stage="classify", cache_key="sha256:" + "a" * 64,
            avoided_attempts=1, avoided_tokens=120, settings=settings, commit=False,
        )
        stage_cache.record_cache_event(
            conn, event="hit", stage="tags", cache_key="sha256:" + "b" * 64,
            avoided_attempts=1, avoided_tokens=120, settings=settings, commit=False,
        )
        stage_cache.record_cache_event(
            conn, event="miss", reason="not_found", stage="extract",
            cache_key="sha256:" + "c" * 64, settings=settings, commit=False,
        )
        conn.commit()
        report = telemetry.build_cost_report(conn, settings, days=7)
        by_provider = telemetry.build_cost_report(
            conn, settings, days=7, group_by=["provider", "operation", "stage"]
        )
    finally:
        conn.close()
    totals = report["totals"]
    assert report["available"] is True
    assert totals["unique_articles"] == 2
    assert totals["success_articles"] == 2 and totals["success_items"] == 2
    assert totals["stage_success_articles"] == 2
    assert totals["analyzed_success_articles"] == 2
    assert totals["attempts"] == 4
    assert totals["attempts_per_1000_articles"] == 2000.0
    assert totals["successful_stages"] == 4
    assert totals["successful_llm_stages"] == 3
    assert totals["cache_hit_stages"] == 1
    assert totals["successful_stages_per_1000_articles"] == 2000.0
    assert totals["input_tokens"] == 1400 and totals["output_tokens"] == 170
    assert totals["input_tokens_per_article"] == 700.0
    assert totals["output_tokens_per_article"] == 85.0
    assert totals["tokens_per_article"] == 785.0
    assert totals["tokens_per_success_article"] == 785.0
    assert totals["latency_ms"]["p50_ms"] == 25.0
    assert 38.0 <= totals["latency_ms"]["p95_ms"] <= 39.0
    assert totals["cost"] == pytest.approx(1.47)
    assert totals["cost_per_success_article"] == pytest.approx(0.735)
    assert totals["cost_per_stage_success_article"] == pytest.approx(0.735)
    assert totals["cost_per_success_item"] == pytest.approx(0.735)
    assert totals["failed_attempts"] == 1
    assert totals["failed_cost"] == pytest.approx(0.1)
    assert totals["retry_attempts"] == 1
    assert totals["retry_cost"] == pytest.approx(0.12)
    assert totals["failed_cost_per_1000_articles"] == pytest.approx(50.0)
    assert totals["retry_cost_per_1000_articles"] == pytest.approx(60.0)
    cache = report["stage_cache"]
    assert cache["hits"] == 2 and cache["misses"] == 1
    assert cache["hit_rate"] == 0.6667
    assert cache["avoided_provider_attempts_estimate"] == 2
    assert cache["avoided_tokens_estimate"] == 240
    assert totals["stage_cache_hits"] == 2
    assert totals["stage_cache_avoided_provider_attempts"] == 2
    assert report["billing_reconciliation"]["status"] == "unreconciled"
    assert report["billing_reconciliation"]["provider_bill_available"] is False
    assert any("unreconciled" in note for note in report["notes"])
    assert totals["usage_quality"]["failed_attempts"] == 1
    assert totals["usage_quality"]["retry_attempts"] == 1
    # Default groups retain original keys and add per-1000/latency/failed/retry metrics.
    classify_group = next(g for g in report["groups"] if g.get("stage") == "classify")
    assert classify_group["attempts"] == 1
    assert classify_group["unique_articles"] == 1
    assert classify_group["attempts_per_1000_articles"] == 1000.0
    assert classify_group["successful_stages"] == 1
    assert classify_group["stage_success_articles"] == 1
    assert classify_group["cost_per_stage_success_article"] == pytest.approx(1.0)
    assert "cost_per_success_article" not in classify_group
    assert classify_group["successful_stages_per_1000_articles"] == 1000.0
    assert classify_group["tokens_per_article"] == 1100.0
    assert classify_group["latency_ms"]["p50_ms"] == 10.0
    relevance_group = next(g for g in report["groups"] if g.get("stage") == "relevance")
    assert relevance_group["attempts"] == 2
    assert relevance_group["failed_attempts"] == 1
    assert relevance_group["failed_cost"] == pytest.approx(0.1)
    assert relevance_group["retry_attempts"] == 1
    assert relevance_group["retry_cost"] == pytest.approx(0.12)
    assert relevance_group["success_items"] == 1
    # Provider/operation reconciliation grouping aligns stage success to attempts.
    prov_a = next(
        g for g in by_provider["groups"]
        if g.get("provider") == "prov-a" and g.get("operation") == "chat_json" and g.get("stage") == "classify"
    )
    assert prov_a["attempts"] == 1 and prov_a["success_items"] == 1
    prov_b = next(
        g for g in by_provider["groups"]
        if g.get("provider") == "prov-b" and g.get("operation") == "chat_json" and g.get("stage") == "relevance"
    )
    assert prov_b["attempts"] == 2 and prov_b["success_items"] == 1
    assert prov_b["failed_cost"] == pytest.approx(0.1)
    assert prov_b["retry_cost"] == pytest.approx(0.12)
