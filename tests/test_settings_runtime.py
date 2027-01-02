"""ISSUE-03/05 回归：APP_ENV=production fail-closed 与 data_dir / INSIGHT_DB 解析。"""

from __future__ import annotations

import logging
import os
import subprocess
import sys
from dataclasses import replace
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app import db
from app import settings as settings_mod
from app.main import create_app
from app.settings import Settings, load_settings

_ENV_KEYS = (
    "APP_ENV",
    "DATA_DIR",
    "INSIGHT_DB",
    "INSIGHT_REQUIRE_AUTH",
    "NEWS_SOURCE_MODE",
    "NEWS_API_KEY",
)
_PROD_KEY = "dummy-prod-key"


def _clear(monkeypatch) -> None:
    for key in _ENV_KEYS:
        monkeypatch.delenv(key, raising=False)


def _set_production(
    monkeypatch,
    *,
    require_auth: str = "1",
    source_mode: str = "live",
    api_key: str = _PROD_KEY,
) -> None:
    monkeypatch.setenv("APP_ENV", "production")
    monkeypatch.setenv("INSIGHT_REQUIRE_AUTH", require_auth)
    monkeypatch.setenv("NEWS_SOURCE_MODE", source_mode)
    monkeypatch.setenv("NEWS_API_KEY", api_key)


def test_default_app_env_is_development_and_backward_compatible(monkeypatch):
    _clear(monkeypatch)
    settings = load_settings()
    assert settings.app_env == "development"
    assert settings.require_auth is False
    assert settings.news_source_mode == "auto"
    assert settings.news_api_key == ""


@pytest.mark.parametrize(
    ("require_auth", "source_mode", "api_key", "missing"),
    [
        ("0", "live", _PROD_KEY, "INSIGHT_REQUIRE_AUTH=1"),
        ("1", "auto", _PROD_KEY, "NEWS_SOURCE_MODE=live"),
        ("1", "live", "", "NEWS_API_KEY"),
        ("1", "live", "   ", "NEWS_API_KEY"),
        ("0", "demo", "", "INSIGHT_REQUIRE_AUTH=1"),
    ],
)
def test_production_missing_prerequisite_fails_closed(
    monkeypatch, require_auth, source_mode, api_key, missing
):
    _clear(monkeypatch)
    _set_production(
        monkeypatch,
        require_auth=require_auth,
        source_mode=source_mode,
        api_key=api_key,
    )
    with pytest.raises(RuntimeError) as excinfo:
        load_settings()
    message = str(excinfo.value)
    assert "APP_ENV=production" in message
    assert missing in message
    if api_key.strip():
        assert api_key not in message
        assert "dummy" not in message


def test_production_missing_all_lists_every_item(monkeypatch):
    _clear(monkeypatch)
    monkeypatch.setenv("APP_ENV", " Production ")
    monkeypatch.setenv("INSIGHT_REQUIRE_AUTH", "0")
    monkeypatch.setenv("NEWS_SOURCE_MODE", "auto")
    monkeypatch.setenv("NEWS_API_KEY", "")
    with pytest.raises(RuntimeError) as excinfo:
        load_settings()
    message = str(excinfo.value)
    assert "INSIGHT_REQUIRE_AUTH=1" in message
    assert "NEWS_SOURCE_MODE=live" in message
    assert "NEWS_API_KEY" in message


def test_production_complete_settings_can_create_and_start(tmp_path, monkeypatch):
    _clear(monkeypatch)
    _set_production(monkeypatch)
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("INSIGHT_API_KEY", "prod-insight-key")
    monkeypatch.setenv("INSIGHT_ADMIN_PASSWORD", "")
    monkeypatch.setenv("LLM_API_KEY", "")
    settings = load_settings()
    assert settings.app_env == "production"
    assert settings.require_auth is True
    assert settings.news_source_mode == "live"
    assert settings.news_api_key == _PROD_KEY
    app = create_app(settings)
    with TestClient(app) as client:
        resp = client.get("/health")
        assert resp.status_code == 200
    assert (tmp_path / "data").exists()


def test_create_app_lifespan_validates_custom_production_settings_before_mkdir(
    tmp_path, monkeypatch
):
    _clear(monkeypatch)
    data_dir = tmp_path / "should-not-exist"
    settings = Settings(
        app_env="production",
        require_auth=False,
        news_source_mode="live",
        news_api_key=_PROD_KEY,
        data_dir=data_dir,
    )
    app = create_app(settings)
    with pytest.raises(RuntimeError, match="INSIGHT_REQUIRE_AUTH=1"):
        with TestClient(app):
            pass
    assert not data_dir.exists()


def test_create_app_lifespan_normalizes_mixed_case_custom_settings(
    tmp_path, monkeypatch
):
    """直接构造 Settings 的混合大小写/空白不能绕过 production 校验。"""
    _clear(monkeypatch)
    data_dir = tmp_path / "should-not-exist-mixed"
    settings = Settings(
        app_env=" Production ",
        require_auth=False,
        news_source_mode=" Live ",
        news_api_key=_PROD_KEY,
        data_dir=data_dir,
    )
    app = create_app(settings)
    with pytest.raises(RuntimeError, match="INSIGHT_REQUIRE_AUTH=1"):
        with TestClient(app):
            pass
    assert not data_dir.exists()


def test_validate_production_settings_normalizes_source_mode(tmp_path):
    from app.settings import validate_production_settings

    complete = Settings(
        app_env=" Production ",
        require_auth=True,
        news_source_mode=" LIVE ",
        news_api_key=_PROD_KEY,
        data_dir=tmp_path / "data",
    )
    validate_production_settings(complete)
    wrong_mode = replace(complete, news_source_mode=" Auto ")
    with pytest.raises(RuntimeError, match="NEWS_SOURCE_MODE=live"):
        validate_production_settings(wrong_mode)


def test_importing_app_main_fails_fast_in_production(tmp_path):
    data_dir = tmp_path / "never-created"
    env = os.environ.copy()
    for key in (*_ENV_KEYS, "INSIGHT_ADMIN_PASSWORD", "LLM_API_KEY"):
        env.pop(key, None)
    env.update(
        {
            "APP_ENV": "production",
            "INSIGHT_REQUIRE_AUTH": "0",
            "NEWS_SOURCE_MODE": "live",
            "NEWS_API_KEY": _PROD_KEY,
            "DATA_DIR": str(data_dir),
        }
    )
    root = Path(__file__).resolve().parent.parent
    proc = subprocess.run(
        [sys.executable, "-c", "import app.main"],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode != 0
    combined = proc.stdout + proc.stderr
    assert "INSIGHT_REQUIRE_AUTH=1" in combined
    assert _PROD_KEY not in combined
    assert not data_dir.exists()


def test_default_data_dir_without_env_is_relative_data(tmp_path, monkeypatch):
    _clear(monkeypatch)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(settings_mod, "_use_container_app_data", lambda: False)
    settings = Settings()
    assert settings.data_dir == Path("data")
    assert not settings.data_dir.is_absolute()
    assert settings.db_path == Path("data") / "insight.db"


@pytest.mark.skipif(os.name != "posix", reason="POSIX container fallback only")
def test_posix_container_default_uses_app_data(tmp_path, monkeypatch):
    _clear(monkeypatch)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(settings_mod, "_use_container_app_data", lambda: True)
    settings = Settings()
    assert settings.data_dir == Path("/app/data")
    assert settings.db_path == Path("/app/data") / "insight.db"


def test_insight_db_absolute_sets_data_dir_parent_and_initializes(tmp_path, monkeypatch):
    _clear(monkeypatch)
    db_file = tmp_path / "nested" / "custom.db"
    monkeypatch.setenv("INSIGHT_DB", str(db_file))
    settings = Settings()
    assert settings.data_dir == db_file.parent
    assert settings.db_path == db_file
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    db.init_db(settings.db_path)
    assert db_file.exists()


def test_insight_db_relative_keeps_relative_path(tmp_path, monkeypatch):
    _clear(monkeypatch)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("INSIGHT_DB", "var/db/custom.db")
    settings = Settings()
    assert settings.data_dir == Path("var/db")
    assert settings.db_path == Path("var/db/custom.db")


def test_data_dir_explicit_wins_over_insight_db(tmp_path, monkeypatch):
    _clear(monkeypatch)
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "explicit"))
    monkeypatch.setenv("INSIGHT_DB", str(tmp_path / "other" / "custom.db"))
    settings = Settings()
    assert settings.data_dir == tmp_path / "explicit"
    assert settings.db_path == tmp_path / "explicit" / "insight.db"


def test_direct_settings_data_dir_keeps_legacy_db_path_and_replace(tmp_path, monkeypatch):
    _clear(monkeypatch)
    monkeypatch.setenv("INSIGHT_DB", str(tmp_path / "env" / "env.db"))
    settings = Settings(data_dir=tmp_path / "direct")
    assert settings.data_dir == tmp_path / "direct"
    assert settings.db_path == tmp_path / "direct" / "insight.db"
    updated = replace(settings, news_timeout=1.0)
    assert updated.data_dir == tmp_path / "direct"
    assert updated.db_path == tmp_path / "direct" / "insight.db"


def test_replace_preserves_insight_db_resolution(tmp_path, monkeypatch):
    _clear(monkeypatch)
    db_file = tmp_path / "custom" / "insight-custom.db"
    monkeypatch.setenv("INSIGHT_DB", str(db_file))
    settings = load_settings()
    assert settings.db_path == db_file
    updated = replace(settings, news_timeout=1.0)
    assert updated.data_dir == db_file.parent
    assert updated.db_path == db_file


def test_settings_equality_and_hash_include_insight_db_override(tmp_path, monkeypatch):
    _clear(monkeypatch)
    db_file = tmp_path / "data" / "custom.db"
    monkeypatch.setenv("INSIGHT_DB", str(db_file))
    from_env = Settings()
    from_dir = Settings(data_dir=db_file.parent)
    assert from_env.data_dir == from_dir.data_dir == db_file.parent
    assert from_env.db_path == db_file
    assert from_dir.db_path == db_file.parent / "insight.db"
    assert from_env != from_dir
    assert hash(from_env) != hash(from_dir)
    assert len({from_env, from_dir}) == 2


def test_replace_data_dir_drops_override_only_when_directory_changes(
    tmp_path, monkeypatch
):
    _clear(monkeypatch)
    db_file = tmp_path / "envdir" / "custom.db"
    monkeypatch.setenv("INSIGHT_DB", str(db_file))
    settings = Settings()
    other = tmp_path / "other"
    moved = replace(settings, data_dir=other)
    assert moved.data_dir == other
    assert moved.db_path == other / "insight.db"
    same_dir = replace(settings, data_dir=db_file.parent)
    assert same_dir.data_dir == db_file.parent
    assert same_dir.db_path == db_file


def test_unknown_app_env_warns_and_treats_as_non_production(monkeypatch, caplog):
    _clear(monkeypatch)
    monkeypatch.setenv("APP_ENV", "prod")
    with caplog.at_level(logging.WARNING, logger="news_insight.settings"):
        settings = load_settings()
    assert settings.app_env == "prod"
    assert any(
        "APP_ENV" in record.getMessage() and "prod" in record.getMessage()
        for record in caplog.records
    )
