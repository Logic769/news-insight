"""WP7 cache report tool: aggregate metrics only, read-only default, no content leaks."""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path

from app import db, query_cache, stage_cache
from app.settings import load_settings


def _settings(tmp_path: Path):
    return replace(
        load_settings(),
        data_dir=tmp_path,
        news_source_mode="demo",
        llm_api_key="",
        api_key="",
        require_auth=False,
        admin_password="",
        embedding_dim=2,
        stage_cache_enabled=True,
    )


def test_collect_cache_report_and_rendering(tmp_path):
    import wp7_cache_report

    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        comp = stage_cache.build_cache_key_for_stage(
            settings=settings, stage="classify", content_hash="sha256:" + "c" * 64,
            stage_version="classify-v1;x",
        )
        result = {
            "category": "project_application", "category_confidence": 0.9,
            "category_engine": "llm", "industry": "next_gen_it",
            "industry_confidence": 0.8, "industry_engine": "llm",
        }
        assert stage_cache.store_stage_cache(
            conn, key=comp, result=result, engine="llm", model="m",
            article_id="a1", settings=settings, commit=True,
        )
        hit = stage_cache.lookup_stage_cache(conn, key=comp, article_id="a1", settings=settings)
        assert hit is not None
        db.save_analysis(
            conn, article_id="a1", source="s", url="https://example.com/a1",
            title="标题", published_at="2026-01-01 00:00:00",
            published_at_utc="2026-01-01 00:00:00", content_length=4,
            tag_engine="rules", extract_engine="rules", tags=[], extractions=[],
            category="other", body="正文",
        )
        sig_ch, sig_hv = db.embedding_source_signature(
            content_hash=None, hash_version=None, title="标题", body="正文"
        )
        embed_text = db.article_embed_text("标题", "正文", max_chars=settings.embed_max_chars)
        db.save_embedding(
            conn, article_id="a1", model=settings.local_embed_model, dim=2,
            vector=b"\x00\x00\x80\x3f\x00\x00\x00\x00",
            text_hash=db.embedding_text_hash(embed_text),
            content_hash=sig_ch, hash_version=sig_hv, preprocess_version="article-embed-v1",
        )
        report = wp7_cache_report.collect_cache_report(conn, settings=settings, hours=24)
        assert report["report_version"] == wp7_cache_report.REPORT_VERSION
        assert report["stage_cache"]["entries"]["total"] == 1
        assert report["summary"]["stage_cache_entries"] == 1
        assert report["summary"]["stage_cache_hit_rate"] > 0
        assert report["summary"]["stage_cache_hit_latency_p50_ms"] is not None
        assert report["summary"]["stage_cache_bytes"] > 0
        savings = report["stage_cache"]["savings"]
        assert savings["avoided_provider_attempts_estimated"] >= 1
        assert savings["avoided_provider_attempts"] == savings["avoided_provider_attempts_estimated"]
        assert "classify" in savings["by_stage"]
        assert savings["estimate_basis"] and savings["source_scope"]
        assert report["summary"]["stage_cache_savings_estimate_basis"]
        assert report["summary"]["stage_cache_savings_source_scope"]
        assert report["summary"]["stage_queue_mode"]
        assert report["embeddings"]["embeddings"] == 1
        assert report["embeddings"]["signature"]["with_preprocess_version"] == 1
        assert report["embeddings"]["reuse_ready"] == 1
        assert report["embeddings"]["stale"] == 0
        assert "invalidation_reasons" in report["stage_cache"]["events"]
        # Preprocess version mismatch makes the row stale/not reuse-ready.
        from dataclasses import replace as dc_replace

        stale_settings = dc_replace(settings, embedding_preprocess_version="article-embed-v2")
        stale_report = wp7_cache_report.collect_cache_report(
            conn, settings=stale_settings, hours=24
        )
        assert stale_report["embeddings"]["reuse_ready"] == 0
        assert stale_report["embeddings"]["stale"] == 1
        table = wp7_cache_report.render_table(report)
        markdown = wp7_cache_report.render_markdown(report)
        assert "WP7 cache report" in table and "hit rate" in table
        assert "savings (estimated)" in table and "estimate_basis" in table
        assert "# WP7 cache report" in markdown
        assert "estimated" in markdown and "by_stage" in markdown
        # No article text / query text leaks into the report.
        assert "正文" not in json.dumps(report, ensure_ascii=False)
        assert "补贴" not in json.dumps(report, ensure_ascii=False)
    finally:
        conn.close()
    # CLI JSON output via read-only connection.
    import io
    from contextlib import redirect_stdout

    buf = io.StringIO()
    with redirect_stdout(buf):
        code = wp7_cache_report.main(["--db", str(settings.db_path), "--format", "json"])
    assert code == 0
    payload = json.loads(buf.getvalue())
    assert payload["summary"]["stage_cache_entries"] == 1
    # Missing db returns exit code 2 without creating it.
    missing = tmp_path / "missing.db"
    assert wp7_cache_report.main(["--db", str(missing)]) == 2
    assert not missing.exists()
    # Read-only URI escaping handles paths with spaces.
    space_db = tmp_path / "with space.db"
    from app import db as db_mod

    db_mod.init_db(space_db)
    space_conn = wp7_cache_report._readonly_connect(space_db)
    try:
        assert space_conn.execute("SELECT 1").fetchone()[0] == 1
    finally:
        space_conn.close()
    # Tool never leaves query cache untracked.
    query_cache.clear_all_query_caches(reset_stats=True)


def test_offline_report_reads_embedding_budget_env(tmp_path, monkeypatch):
    import wp7_cache_report

    settings = _settings(tmp_path)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        body = "甲" * 480
        db.save_analysis(
            conn, article_id="env-1", source="s", url="https://example.com/env-1",
            title="标题", published_at="2026-01-01 00:00:00",
            published_at_utc="2026-01-01 00:00:00", content_length=len(body),
            tag_engine="rules", extract_engine="rules", tags=[], extractions=[],
            category="other", body=body,
        )
        text = db.article_embed_text("标题", body, max_chars=500)
        sig_ch, sig_hv = db.embedding_source_signature(
            content_hash=None, hash_version=None, title="标题", body=body
        )
        db.save_embedding(
            conn, article_id="env-1", model=settings.local_embed_model, dim=2,
            vector=b"\x00\x00\x80\x3f\x00\x00\x00\x00",
            text_hash=db.embedding_text_hash(text),
            content_hash=sig_ch, hash_version=sig_hv,
            preprocess_version="article-embed-v1",
        )
        # No settings + default env: 500-char embedding is reuse-ready.
        for key in (
            "STAGE_BUDGET_EMBEDDING_CHARS", "STAGE_BUDGET_EMBEDDING_TOKENS",
            "EMBEDDING_INPUT_BUDGET_CHARS", "EMBEDDING_INPUT_BUDGET_TOKENS",
            "EMBED_MAX_CHARS", "LOCAL_EMBED_MODEL", "EMBEDDING_PREPROCESS_VERSION",
        ):
            monkeypatch.delenv(key, raising=False)
        monkeypatch.setenv("LOCAL_EMBED_MODEL", settings.local_embed_model)
        default_report = wp7_cache_report.collect_cache_report(conn, settings=None, hours=24)
        assert default_report["embeddings"]["expected_max_chars"] == 500
        assert default_report["embeddings"]["reuse_ready"] == 1
        # Offline CLI env budget token cap changes expected chars -> stale row.
        monkeypatch.setenv("STAGE_BUDGET_EMBEDDING_TOKENS", "50")
        env_report = wp7_cache_report.collect_cache_report(conn, settings=None, hours=24)
        assert env_report["embeddings"]["expected_max_chars"] == 100
        assert env_report["embeddings"]["reuse_ready"] == 0
        assert env_report["embeddings"]["stale"] == 1
        # Explicit char override also honored by offline report.
        monkeypatch.delenv("STAGE_BUDGET_EMBEDDING_TOKENS", raising=False)
        monkeypatch.setenv("STAGE_BUDGET_EMBEDDING_CHARS", "100")
        char_report = wp7_cache_report.collect_cache_report(conn, settings=None, hours=24)
        assert char_report["embeddings"]["expected_max_chars"] == 100
        assert char_report["embeddings"]["reuse_ready"] == 0
    finally:
        conn.close()
