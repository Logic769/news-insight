"""WP3 T5: plan flag aliases (LLM_ROUTE_<stage>) and env/compose passthrough."""

from __future__ import annotations

import logging
from pathlib import Path

from app.settings import load_settings

ROOT = Path(__file__).resolve().parent.parent

_CLEAR = (
    "LLM_KILL_SWITCH", "LLM_KILL_SWITCH_CLASSIFY", "LLM_KILL_SWITCH_RELEVANCE",
    "LLM_KILL_SWITCH_TAGS", "LLM_KILL_SWITCH_EXTRACT", "LLM_KILL_SWITCH_VALUE",
    "LLM_RETRY_AFTER_MAX_SECONDS", "LLM_PROVIDER",
    "CLASSIFY_ENGINE_MODE", "RELEVANCE_ENGINE_MODE", "TAGS_ENGINE_MODE",
    "VALUE_ENGINE_MODE", "EXTRACTION_ENGINE_MODE",
    "LLM_ROUTE_CLASSIFY", "LLM_ROUTE_RELEVANCE", "LLM_ROUTE_TAGS",
    "LLM_ROUTE_EXTRACT", "LLM_ROUTE_VALUE",
    "QUERY_EMBED_CACHE", "QUERY_EMBED_CACHE_ENABLED",
    "SEARCH_MODE", "EMBEDDING_BACKEND", "RERANK_ENABLED",
)


def _clean(monkeypatch):
    for name in _CLEAR:
        monkeypatch.delenv(name, raising=False)


def test_plan_flags_default_legacy_and_new_switches_off(monkeypatch):
    _clean(monkeypatch)
    settings = load_settings()
    assert settings.classify_engine_mode == "legacy"
    assert settings.relevance_engine_mode == "legacy"
    assert settings.tags_engine_mode == "legacy"
    assert settings.value_engine_mode == "legacy"
    assert settings.extraction_engine_mode == "legacy"
    assert settings.llm_kill_switch is False
    for stage in ("classify", "relevance", "tags", "extract", "value"):
        assert getattr(settings, f"llm_kill_switch_{stage}") is False
        assert settings.llm_stage_kill_switch(stage) is False
    assert settings.llm_retry_after_max_seconds == 30.0
    assert settings.query_embed_cache_enabled is True
    assert settings.search_mode == "semantic"
    assert settings.embedding_backend == "local"
    assert settings.rerank_enabled is True


def test_llm_route_aliases_explicit_values_and_invalid_fail_safe(monkeypatch, caplog):
    _clean(monkeypatch)
    monkeypatch.setenv("LLM_ROUTE_CLASSIFY", "shadow")
    monkeypatch.setenv("LLM_ROUTE_RELEVANCE", "rules")
    monkeypatch.setenv("LLM_ROUTE_TAGS", "shadow")
    monkeypatch.setenv("LLM_ROUTE_VALUE", "rules")
    monkeypatch.setenv("LLM_ROUTE_EXTRACT", "hybrid")
    settings = load_settings()
    assert settings.classify_engine_mode == "shadow"
    assert settings.relevance_engine_mode == "rules"
    assert settings.tags_engine_mode == "shadow"
    assert settings.value_engine_mode == "rules"
    assert settings.extraction_engine_mode == "hybrid"

    # Explicit plan alias wins over the legacy default injected by compose.
    monkeypatch.setenv("CLASSIFY_ENGINE_MODE", "legacy")
    monkeypatch.setenv("LLM_ROUTE_CLASSIFY", "rules")
    assert load_settings().classify_engine_mode == "rules"

    # Invalid explicit alias warns and falls back to legacy; never escalates.
    monkeypatch.setenv("LLM_ROUTE_CLASSIFY", "turbo")
    with caplog.at_level(logging.WARNING):
        invalid = load_settings()
    assert invalid.classify_engine_mode == "legacy"
    assert any("LLM_ROUTE_CLASSIFY" in r.getMessage() for r in caplog.records)

    # Without alias the legacy primary env still works.
    _clean(monkeypatch)
    monkeypatch.setenv("TAGS_ENGINE_MODE", "rules")
    monkeypatch.setenv("LLM_ROUTE_CLASSIFY", "bogus")
    s2 = load_settings()
    assert s2.tags_engine_mode == "rules"
    assert s2.classify_engine_mode == "legacy"


def test_per_stage_kill_switches_and_retry_cap_env(monkeypatch, caplog):
    _clean(monkeypatch)
    monkeypatch.setenv("LLM_KILL_SWITCH_TAGS", "1")
    settings = load_settings()
    assert settings.llm_kill_switch is False
    assert settings.llm_kill_switch_tags is True
    assert settings.llm_stage_kill_switch("tags") is True
    assert settings.llm_stage_kill_switch("classify") is False
    monkeypatch.setenv("LLM_KILL_SWITCH", "1")
    hard = load_settings()
    assert all(hard.llm_stage_kill_switch(s) for s in ("classify", "relevance", "tags", "extract", "value"))
    # Invalid booleans/float do not enable anything and fall back safely.
    _clean(monkeypatch)
    monkeypatch.setenv("LLM_KILL_SWITCH_TAGS", "maybe")
    monkeypatch.setenv("LLM_RETRY_AFTER_MAX_SECONDS", "0")
    monkeypatch.setenv("LLM_ROUTE_RELEVANCE", "bogus")
    with caplog.at_level(logging.WARNING):
        safe = load_settings()
    assert safe.llm_kill_switch_tags is False
    assert safe.llm_retry_after_max_seconds == 30.0
    assert safe.relevance_engine_mode == "legacy"
    monkeypatch.setenv("LLM_RETRY_AFTER_MAX_SECONDS", "7")
    assert load_settings().llm_retry_after_max_seconds == 7.0


def test_compose_and_env_example_expose_flags_with_unchanged_defaults():
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    env = (ROOT / ".env.example").read_text(encoding="utf-8")
    for key in ("CLASSIFY", "RELEVANCE", "TAGS", "EXTRACT", "VALUE"):
        assert ("LLM_KILL_SWITCH_" + key + ": ${LLM_KILL_SWITCH_" + key + ":-0}") in compose
        assert ("LLM_ROUTE_" + key + ": ${LLM_ROUTE_" + key + ":-}") in compose
        assert f"LLM_KILL_SWITCH_{key}=0" in env
        assert f"LLM_ROUTE_{key}=" in env
    assert "LLM_RETRY_AFTER_MAX_SECONDS: ${LLM_RETRY_AFTER_MAX_SECONDS:-30}" in compose
    assert "LLM_RETRY_AFTER_MAX_SECONDS=30" in env
    assert "RERANK_ENABLED: ${RERANK_ENABLED:-1}" in compose
    assert "RERANK_ENABLED=1" in env
    assert "SEARCH_MODE: ${SEARCH_MODE:-semantic}" in compose
    assert "SEARCH_MODE=semantic" in env
    assert "EMBEDDING_BACKEND: ${EMBEDDING_BACKEND:-local}" in compose
    assert "EMBEDDING_BACKEND=local" in env
    assert "QUERY_EMBED_CACHE_ENABLED: ${QUERY_EMBED_CACHE_ENABLED:-${QUERY_EMBED_CACHE:-1}}" in compose
    assert "QUERY_EMBED_CACHE_ENABLED=1" in env
