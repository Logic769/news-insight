"""backfill-value：干跑、写入、规则重试、分层抽样与校验。"""

from dataclasses import replace

import pytest

from app import backfill_value, db
from app.settings import Settings


def _settings(tmp_path, monkeypatch) -> Settings:
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("INSIGHT_API_KEY", "secret")
    monkeypatch.setenv("EMBEDDING_BACKEND", "none")
    monkeypatch.setenv("VALUE_SCORE_ACTIVE", "legacy")
    monkeypatch.setenv("VALUE_BACKFILL_WORKERS", "1")
    return Settings()


def _insert(conn, aid: str, category: str = "project_application", old: float = 0.5):
    conn.execute(
        "INSERT INTO analyzed_articles(article_id, source, url, title, content_length, body, category, category_confidence, relevance_score, analyzed_at)"
        " VALUES (?,?,?,?,?,?,?,?,?,?)",
        (aid, "s", f"https://e/{aid}", f"公告 {aid}", 400, "申报通知正文" * 40, category, 0.9, old, "2026-12-30 00:00:00"),
    )
    conn.commit()


def _fake_result(value_score: float = 0.88, engine: str = "llm", band: str = "high"):
    return {
        "category": "project_application",
        "value_score": value_score,
        "value_band": band,
        "category_fit": 0.91,
        "dimensions": {"specificity": 90},
        "evidence": {},
        "reason": "测试理由",
        "engine": engine,
        "model": "fake",
        "prompt_version": "value-v2.0",
        "status": "ok" if engine == "llm" else "review",
        "score_version": "value-v2",
    }


def test_backfill_dry_run_write_and_skip(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _insert(conn, "a1")
        _insert(conn, "a2", category="industry_policy", old=0.9)
    finally:
        conn.close()

    dry = backfill_value.backfill_values(settings, limit=10, dry_run=True)
    assert dry["dry_run"] is True and dry["selected"] == 2 and dry["existing"] == 0
    conn = db.connect(settings.db_path)
    assert conn.execute("SELECT COUNT(*) FROM article_value_scores").fetchone()[0] == 0
    conn.close()

    monkeypatch.setattr(backfill_value.valuation, "score_article_value", lambda *a, **k: _fake_result())
    ran = backfill_value.backfill_values(settings, limit=10)
    assert ran["written"] == 2 and ran["remaining"] == 0 and ran["engines"] == {"llm": 2}
    assert ran["bands"] == {"high": 2}
    dry2 = backfill_value.backfill_values(settings, limit=10, dry_run=True)
    assert dry2["selected"] == 0 and dry2["existing"] == 2
    conn = db.connect(settings.db_path)
    try:
        rows = conn.execute(
            "SELECT article_id, value_score, value_band, value_score_version FROM analyzed_articles ORDER BY article_id"
        ).fetchall()
        assert [tuple(r) for r in rows] == [("a1", 0.88, "high", "value-v2"), ("a2", 0.88, "high", "value-v2")]
    finally:
        conn.close()


def test_backfill_rules_are_retried(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _insert(conn, "a1")
    finally:
        conn.close()
    monkeypatch.setattr(
        backfill_value.valuation,
        "score_article_value",
        lambda *a, **k: _fake_result(0.45, "rules", "low"),
    )
    first = backfill_value.backfill_values(settings, limit=10)
    assert first["written"] == 1 and first["rules"] == 1 and first["remaining"] == 1
    monkeypatch.setattr(
        backfill_value.valuation,
        "score_article_value",
        lambda *a, **k: _fake_result(),
    )
    second = backfill_value.backfill_values(settings, limit=10)
    assert second["written"] == 1 and second["rules"] == 0 and second["remaining"] == 0


def test_backfill_deterministic_other_is_not_eligible_or_retried(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _insert(conn, "a1", category="other")
    finally:
        conn.close()

    def _must_not_call_llm(*args, **kwargs):
        raise AssertionError("other 的 deterministic 评分不应调用 LLM")

    monkeypatch.setattr(backfill_value.LLMClient, "chat_json", _must_not_call_llm)
    first = backfill_value.backfill_values(settings, limit=10)
    assert first["written"] == 1 and first["rules"] == 0 and first["remaining"] == 0
    assert first["engines"] == {"deterministic": 1}
    assert first["bands"] == {"low": 1}

    conn = db.connect(settings.db_path)
    try:
        eligible = backfill_value._eligible_rows(conn, "value-v2", force=False)
        assert eligible == []
        assert backfill_value._pick(eligible, limit=10, sample=2) == []
        row = conn.execute(
            "SELECT value_engine, value_band, value_score FROM analyzed_articles WHERE article_id='a1'"
        ).fetchone()
        assert tuple(row[:2]) == ("deterministic", "low")
        assert 0.0 < float(row[2]) <= 0.30
    finally:
        conn.close()

    second = backfill_value.backfill_values(settings, limit=10)
    assert second["selected"] == 0 and second["written"] == 0 and second["remaining"] == 0
    assert second["engines"] == {"deterministic": 1}
    sample = backfill_value.backfill_values(settings, limit=10, sample=2, dry_run=True)
    assert sample["eligible"] == 0 and sample["selected"] == 0
    forced = backfill_value.backfill_values(settings, limit=10, force=True)
    assert forced["selected"] == 1 and forced["written"] == 1 and forced["rules"] == 0
    assert forced["engines"] == {"deterministic": 1}


def test_backfill_missing_rows_prioritized_over_rules(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _insert(conn, "a1")
        _insert(conn, "a2")
        _insert(conn, "a3")
    finally:
        conn.close()
    monkeypatch.setattr(
        backfill_value.valuation,
        "score_article_value",
        lambda *a, **k: _fake_result(0.45, "rules", "low"),
    )
    first = backfill_value.backfill_values(settings, limit=2)
    assert first["selected"] == 2 and first["rules"] == 2 and first["remaining"] == 3
    monkeypatch.setattr(
        backfill_value.valuation,
        "score_article_value",
        lambda *a, **k: _fake_result(),
    )
    second = backfill_value.backfill_values(settings, limit=2)
    assert second["selected"] == 2 and second["written"] == 2 and second["rules"] == 0
    assert second["engines"] == {"llm": 2, "rules": 1} and second["remaining"] == 1
    conn = db.connect(settings.db_path)
    try:
        assert conn.execute(
            "SELECT value_engine FROM analyzed_articles WHERE article_id='a3'"
        ).fetchone()[0] == "llm"
    finally:
        conn.close()


def test_backfill_counts_and_rubric_fallback(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _insert(conn, "a1")
        _insert(conn, "a2")
        _insert(conn, "a3")
    finally:
        conn.close()
    dry = backfill_value.backfill_values(settings, limit=1, dry_run=True)
    assert dry["eligible"] == 3 and dry["selected"] == 1 and dry["remaining"] == 2
    zero = backfill_value.backfill_values(settings, limit=0)
    assert zero["eligible"] == 3 and zero["selected"] == 0 and zero["remaining"] == 3
    monkeypatch.setattr(backfill_value.valuation, "score_article_value", lambda *a, **k: _fake_result())
    settings = replace(settings, vocab_dir=tmp_path / "missing-vocab")
    out = backfill_value.backfill_values(settings, limit=3)
    assert out["written"] == 3 and out["errors"] == 0 and out["remaining"] == 0


def test_backfill_sample_and_validation(tmp_path, monkeypatch):
    settings = _settings(tmp_path, monkeypatch)
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        _insert(conn, "a1", old=0.2)
        _insert(conn, "a2", old=0.95)
        _insert(conn, "a3", category="other", old=0.65)
    finally:
        conn.close()
    sample = backfill_value.backfill_values(settings, limit=10, sample=2, dry_run=True)
    assert sample["selected"] == 2
    capped = backfill_value.backfill_values(settings, limit=1, sample=2, dry_run=True)
    assert capped["selected"] == 1
    with pytest.raises(ValueError):
        backfill_value.backfill_values(settings, limit=-1)
    with pytest.raises(ValueError):
        backfill_value.backfill_values(settings, limit=1, version="value-v3")
    with pytest.raises(ValueError):
        backfill_value.backfill_values(settings, limit=1, sample=0)
