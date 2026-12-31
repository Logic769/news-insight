"""WP5 字段路由器：legacy 默认不变、shadow 脱敏不改正式结果、hybrid 路由与回退、适配器不可用隔离。"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from pathlib import Path
from typing import Any

import pytest

from app.extraction import ExtractionResult, ExtractSchema, FieldValue, extract_article
from app.extractors.adapters import (
    AdapterUnavailable,
    LocalModelAdapter,
    get_local_adapter,
    register_local_loader,
    reset_adapter_cache,
)
from app.extractors.base import ExtractorContext
from app.llm import LLMError
from app.settings import Settings


def _admission(model_file: Path) -> dict[str, Any]:
    """构造通过准入门、绑定离线权重 hash 的本地模型 admission（测试用）。"""
    payload = model_file.read_bytes()
    return {
        "manifest_version": "local-model-admission-1",
        "eligible": True,
        "license": {
            "spdx": "MIT",
            "license_file": "LICENSE",
            "review_status": "approved",
            "reviewed_by": "test",
            "reviewed_at": "2026-12-31",
        },
        "weights": {
            "offline_required": True,
            "download_at_runtime": False,
            "files": [
                {
                    "path": model_file.name,
                    "sha256": hashlib.sha256(payload).hexdigest(),
                    "size_bytes": len(payload),
                }
            ],
        },
        "runtime": {"requires_network": False},
        "benchmark": {
            "dataset": {
                "n_records": 500,
                "n_sources": 50,
                "split": "test",
                "frozen": True,
                "acceptance_eligible": True,
            },
            "evidence_path": "docs/implementation-reports/test.md",
        },
    }


def _schema(*fields: dict) -> ExtractSchema:
    return ExtractSchema(
        schema_id="project_application",
        name="项目申报",
        trigger_tags=("project_application",),
        fields=tuple(fields),
        category="project_application",
    )


def _full_schema() -> ExtractSchema:
    return _schema(
        {"name": "deadline", "type": "date"},
        {"name": "deadline_raw", "type": "string"},
        {"name": "funding_amount", "type": "string"},
        {"name": "contact", "type": "string"},
        {"name": "program_name", "type": "string"},
    )


class _StubLLM:
    def __init__(self, fields: dict[str, Any] | None = None, error: Exception | None = None) -> None:
        self.available = True
        self.fields = fields or {}
        self.error = error
        self.calls: list[tuple[str, str]] = []

    def chat_json(self, system: str, user: str, **kwargs: Any) -> dict[str, Any]:
        self.calls.append((system, user))
        if self.error is not None:
            raise self.error
        return {"fields": self.fields}


def _settings(tmp_path: Path, **overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "data_dir": tmp_path,
        "extraction_shadow_dir": str(tmp_path / "shadow"),
        "extraction_engine_mode": "legacy",
        "extraction_rule_min_confidence": 0.75,
        "extraction_local_min_confidence": 0.8,
        "extraction_local_model_backend": "",
        "extraction_local_model_path": "",
        "extraction_shadow_retention_days": 7,
    }
    values.update(overrides)
    return Settings(**values)


def _run(settings: Settings, llm: Any, body: str, schema: ExtractSchema | None = None):
    return extract_article(
        settings,
        llm,
        [schema or _full_schema()],
        [],
        "申报通知",
        body,
        published_at_utc="2026-03-05 01:30:00",
        published_at="2026-03-05 09:30:00",
        category="project_application",
    )


def test_default_mode_is_legacy_and_preserves_llm_result(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("EXTRACTION_ENGINE_MODE", raising=False)
    settings = Settings(data_dir=tmp_path, extraction_shadow_dir=str(tmp_path / "shadow"))
    assert settings.extraction_engine_mode == "legacy"
    llm = _StubLLM(
        {
            "deadline": {
                "value": "2026-05-01",
                "raw_text": "2026年5月1日",
                "confidence": 0.9,
            }
        }
    )
    body = "申报截止时间为2026年4月20日，资助经费不超过500万元。"
    result = _run(settings, llm, body)
    assert len(llm.calls) == 1
    assert result[0].engine == "llm"
    fields = {field.name: field for field in result[0].fields}
    assert fields["deadline"].value == "2026-05-01"
    assert "funding_amount" not in fields
    assert not (tmp_path / "shadow").exists()


def test_legacy_without_llm_uses_rules(tmp_path: Path) -> None:
    class NoLLM:
        available = False

    settings = _settings(tmp_path)
    body = "申报截止时间为2026年4月20日，资助经费不超过500万元。"
    result = _run(settings, NoLLM(), body)
    assert result[0].engine == "rules"
    values = {field.name: field.value for field in result[0].fields}
    assert values["deadline"] == "2026-04-20"
    assert values["funding_amount"] == "500万元"


def test_shadow_keeps_formal_result_and_writes_redacted_summary(tmp_path: Path) -> None:
    settings = _settings(tmp_path, extraction_engine_mode="shadow")
    llm = _StubLLM(
        {
            "deadline": {
                "value": "2026-05-01",
                "raw_text": "2026年5月1日",
                "confidence": 0.9,
            }
        }
    )
    body = "正文敏感标记SENSITIVE，截止时间为2026年5月1日，资助经费不超过500万元，联系人：王工 电话：0571-88886666。"
    result = _run(settings, llm, body)
    assert result[0].engine == "llm"
    assert {field.name: field.value for field in result[0].fields} == {"deadline": "2026-05-01"}
    shadow_files = list((tmp_path / "shadow").glob("shadow-*.jsonl"))
    assert len(shadow_files) == 1
    raw = shadow_files[0].read_text(encoding="utf-8")
    assert "SENSITIVE" not in raw
    assert "500万元" not in raw
    assert "2026年5月1日" not in raw
    assert "0571-88886666" not in raw
    rows = [json.loads(line) for line in raw.splitlines() if line.strip()]
    assert rows
    fields = {row["field"] for row in rows}
    assert "funding_amount" in fields
    assert "contact" in fields
    for row in rows:
        assert "value" not in row
        assert "raw_text" not in row
        assert "body" not in row
        assert "candidate_value_sha256" in row
        assert "baseline_engine" in row
        assert row["candidate_engine"] == "rules"
        assert row["schema_id"] == "project_application"
        if row["candidate_present"]:
            assert row["evidence_span"] is not None
            assert row["evidence_len"] > 0


def test_shadow_local_unavailable_does_not_break(tmp_path: Path) -> None:
    settings = _settings(
        tmp_path,
        extraction_engine_mode="shadow",
        extraction_local_model_backend="uie",
        extraction_local_model_path=str(tmp_path / "missing-model"),
    )
    llm = _StubLLM({"deadline": {"value": "2026-04-20", "raw_text": "2026年4月20日", "confidence": 0.9}})
    result = _run(settings, llm, "截止时间为2026年4月20日，资助经费不超过500万元。")
    assert result[0].engine == "llm"
    files = list((tmp_path / "shadow").glob("shadow-*.jsonl"))
    assert len(files) == 1
    rows = [json.loads(line) for line in files[0].read_text(encoding="utf-8").splitlines() if line]
    assert rows and all(row["candidate_engine"] == "rules" for row in rows)


def test_shadow_retention_prunes_old_files(tmp_path: Path) -> None:
    settings = _settings(tmp_path, extraction_engine_mode="shadow", extraction_shadow_retention_days=7)
    shadow_dir = tmp_path / "shadow"
    shadow_dir.mkdir(parents=True)
    old = shadow_dir / "shadow-2020-01-01.jsonl"
    old.write_text("{}\n", encoding="utf-8")
    llm = _StubLLM({"deadline": {"value": "2026-04-20", "raw_text": "2026年4月20日", "confidence": 0.9}})
    _run(settings, llm, "截止时间为2026年4月20日，资助经费不超过500万元。")
    assert not old.exists()
    assert len(list(shadow_dir.glob("shadow-*.jsonl"))) == 1


def test_hybrid_routes_high_confidence_fields_and_asks_llm_only_remaining(tmp_path: Path) -> None:
    settings = _settings(tmp_path, extraction_engine_mode="hybrid")
    llm = _StubLLM(
        {
            "program_name": {
                "value": "重点研发计划",
                "raw_text": "重点研发计划",
                "confidence": 0.9,
            }
        }
    )
    body = "重点研发计划申报：截止时间为2026年4月20日，资助经费不超过500万元，联系人：王工 电话：0571-88886666。"
    result = _run(settings, llm, body)
    assert len(llm.calls) == 1
    prompt = llm.calls[0][1]
    assert "- program_name" in prompt
    assert "- deadline" not in prompt
    assert "- funding_amount" not in prompt
    assert result[0].engine == "hybrid"
    fields = {field.name: field for field in result[0].fields}
    assert fields["deadline"].value == "2026-04-20"
    assert fields["funding_amount"].value == "500万元"
    assert "0571-88886666" in fields["contact"].value
    assert fields["program_name"].value == "重点研发计划"
    assert fields["deadline"].engine == "rules"
    assert fields["program_name"].engine == "llm"
    assert fields["deadline"].verified is False


def test_hybrid_without_high_confidence_field_falls_back_to_legacy_llm(tmp_path: Path) -> None:
    settings = _settings(tmp_path, extraction_engine_mode="hybrid")
    llm = _StubLLM({"program_name": {"value": "重点研发计划", "raw_text": "重点研发计划", "confidence": 0.9}})
    result = _run(settings, llm, "重点研发计划申报通知。")
    assert len(llm.calls) == 1
    assert "- deadline" in llm.calls[0][1]
    assert result[0].engine == "llm"
    assert {field.name: field.value for field in result[0].fields} == {"program_name": "重点研发计划"}


def test_hybrid_low_confidence_rule_candidate_falls_back_to_legacy_llm(tmp_path: Path) -> None:
    settings = _settings(tmp_path, extraction_engine_mode="hybrid")
    llm = _StubLLM(
        {"deadline": {"value": "2026-05-20", "raw_text": "2026年5月20日", "confidence": 0.9}}
    )
    body = "重点研发计划申报：截止时间为2026年4月20日，补充截止时间为2026年5月20日。"
    result = _run(settings, llm, body)
    # 两个候选日期使规则 deadline 置信度 0.45 < 阈值 0.75，不能直接采用，回退 legacy LLM。
    assert len(llm.calls) == 1
    assert "- deadline" in llm.calls[0][1]
    assert result[0].engine == "llm"
    fields = {field.name: field for field in result[0].fields}
    assert fields["deadline"].value == "2026-05-20"
    assert fields["deadline"].engine == "llm"


def test_hybrid_llm_error_falls_back_to_rule_result(tmp_path: Path) -> None:
    settings = _settings(tmp_path, extraction_engine_mode="hybrid")
    llm = _StubLLM(error=LLMError("gateway down"))
    body = "重点研发计划申报：截止时间为2026年4月20日，资助经费不超过500万元。"
    result = _run(settings, llm, body)
    assert len(llm.calls) == 1
    assert result[0].engine == "rules"
    fields = {field.name: field.value for field in result[0].fields}
    assert fields["deadline"] == "2026-04-20"
    assert fields["funding_amount"] == "500万元"


def test_hybrid_without_llm_returns_rules(tmp_path: Path) -> None:
    class NoLLM:
        available = False

    settings = _settings(tmp_path, extraction_engine_mode="hybrid")
    result = _run(settings, NoLLM(), "截止时间为2026年4月20日，资助经费不超过500万元。")
    assert result[0].engine == "rules"
    values = {field.name: field.value for field in result[0].fields}
    assert values["deadline"] == "2026-04-20"


def test_invalid_mode_falls_back_to_legacy(tmp_path: Path) -> None:
    settings = _settings(tmp_path, extraction_engine_mode="bogus")
    llm = _StubLLM({"deadline": {"value": "2026-05-01", "raw_text": "2026年5月1日", "confidence": 0.9}})
    result = _run(settings, llm, "截止时间为2026年4月20日。")
    assert result[0].engine == "llm"
    assert result[0].fields[0].value == "2026-05-01"


def test_local_adapter_unavailable_is_explicit_and_never_loads(tmp_path: Path) -> None:
    assert LocalModelAdapter("", "").status().reason == "backend_not_configured"
    no_path = LocalModelAdapter("uie", "")
    assert no_path.status().available is False
    assert no_path.status().reason == "model_path_missing"
    missing = LocalModelAdapter("uie", str(tmp_path / "missing"))
    assert missing.status().available is False
    assert missing.status().reason == "model_path_missing"
    model_file = tmp_path / "model.bin"
    model_file.write_bytes(b"stub")
    unregistered = LocalModelAdapter("uie-unregistered", str(model_file))
    assert unregistered.status().available is False
    assert unregistered.status().reason == "backend_not_installed"
    with pytest.raises(AdapterUnavailable):
        unregistered.extract_fields("文本", _full_schema(), ExtractorContext(base=dt.date(2026, 3, 5)))


class _FakeLocalModel:
    version = "fake-local-1"

    def __init__(self, fail_call: bool = False) -> None:
        self.calls = 0
        self.fail_call = fail_call

    def extract_fields(self, text: str, schema: Any, context: ExtractorContext) -> ExtractionResult:
        self.calls += 1
        if self.fail_call:
            raise RuntimeError("inference boom")
        return ExtractionResult(
            schema_id=schema.schema_id,
            fields=[FieldValue("program_name", "本地项目", "本地项目", 0.95, False, engine="local", version=self.version)],
            engine="local",
        )


def test_local_adapter_lazy_load_process_reuse_and_load_failure_isolation(tmp_path: Path) -> None:
    model_file = tmp_path / "model.bin"
    model_file.write_bytes(b"stub")
    load_calls: list[int] = []
    fake_model = _FakeLocalModel()

    def loader(path: str) -> _FakeLocalModel:
        load_calls.append(1)
        assert path == str(model_file)
        return fake_model

    register_local_loader("fake-wp5", loader, admission=_admission(model_file))
    reset_adapter_cache()
    try:
        settings = _settings(
            tmp_path,
            extraction_local_model_backend="fake-wp5",
            extraction_local_model_path=str(model_file),
        )
        first = get_local_adapter(settings)
        second = get_local_adapter(settings)
        assert first is second
        assert load_calls == []
        assert first.status().available is True
        result = first.extract_fields("文本", _full_schema(), ExtractorContext(base=dt.date(2026, 3, 5)))
        assert result.fields[0].value == "本地项目"
        first.extract_fields("文本", _full_schema(), ExtractorContext(base=dt.date(2026, 3, 5)))
        assert len(load_calls) == 1
        assert first.version == "fake-local-1"
    finally:
        reset_adapter_cache()


def test_local_loader_registration_requires_admission_and_verifies_weights(tmp_path: Path) -> None:
    model_file = tmp_path / "model.bin"
    model_file.write_bytes(b"stub")
    with pytest.raises(ValueError, match="admission"):
        register_local_loader("fake-no-adm-wp5", lambda path: _FakeLocalModel())
    rejected = _admission(model_file)
    rejected["eligible"] = False
    with pytest.raises(ValueError, match="not_eligible"):
        register_local_loader("fake-reject-wp5", lambda path: _FakeLocalModel(), admission=rejected)
    small = _admission(model_file)
    small["benchmark"]["dataset"]["n_records"] = 499
    with pytest.raises(ValueError, match="benchmark_sample_size"):
        register_local_loader("fake-small-wp5", lambda path: _FakeLocalModel(), admission=small)
    online = _admission(model_file)
    online["weights"]["download_at_runtime"] = True
    with pytest.raises(ValueError, match="runtime_download"):
        register_local_loader("fake-online-wp5", lambda path: _FakeLocalModel(), admission=online)

    load_calls: list[int] = []
    register_local_loader(
        "fake-hash-wp5",
        lambda path: load_calls.append(1) or _FakeLocalModel(),
        admission=_admission(model_file),
    )
    reset_adapter_cache()
    try:
        adapter = LocalModelAdapter("fake-hash-wp5", str(model_file))
        # 注册后权重被篡改：加载前必须校验 hash/size 并 fail-closed，不调用 loader。
        model_file.write_bytes(b"tampered")
        with pytest.raises(AdapterUnavailable) as excinfo:
            adapter.extract_fields("文本", _full_schema(), ExtractorContext())
        assert str(excinfo.value).startswith("admission_weight_")
        assert load_calls == []
        assert adapter.status().available is False
    finally:
        reset_adapter_cache()

    fail_calls: list[int] = []

    def failing_loader(path: str) -> _FakeLocalModel:
        fail_calls.append(1)
        raise RuntimeError("cannot load")

    register_local_loader("fake-fail-wp5", failing_loader, admission=_admission(model_file))
    reset_adapter_cache()
    try:
        adapter = LocalModelAdapter("fake-fail-wp5", str(model_file))
        assert adapter.status().available is True
        with pytest.raises(AdapterUnavailable) as excinfo:
            adapter.extract_fields("文本", _full_schema(), ExtractorContext(base=dt.date(2026, 3, 5)))
        assert "load_failed:RuntimeError" in str(excinfo.value)
        assert adapter.status().available is False
        with pytest.raises(AdapterUnavailable):
            adapter.extract_fields("文本", _full_schema(), ExtractorContext(base=dt.date(2026, 3, 5)))
        assert len(fail_calls) == 1
    finally:
        reset_adapter_cache()


def test_hybrid_uses_high_confidence_local_field_without_llm_when_covered(tmp_path: Path) -> None:
    model_file = tmp_path / "model.bin"
    model_file.write_bytes(b"stub")
    register_local_loader("fake-route-wp5", lambda path: _FakeLocalModel(), admission=_admission(model_file))
    reset_adapter_cache()
    try:
        settings = _settings(
            tmp_path,
            extraction_engine_mode="hybrid",
            extraction_local_model_backend="fake-route-wp5",
            extraction_local_model_path=str(model_file),
        )
        llm = _StubLLM({"deadline": {"value": "2026-04-20", "raw_text": "2026年4月20日", "confidence": 0.9}})
        schema = _schema(
            {"name": "deadline", "type": "date"},
            {"name": "program_name", "type": "string"},
        )
        result = _run(settings, llm, "截止时间为2026年4月20日，重点项目。", schema=schema)
        assert llm.calls == []
        assert result[0].engine == "hybrid"
        fields = {field.name: field for field in result[0].fields}
        assert fields["deadline"].value == "2026-04-20"
        assert fields["deadline"].engine == "rules"
        assert fields["program_name"].value == "本地项目"
        assert fields["program_name"].engine == "local"
    finally:
        reset_adapter_cache()


def test_hybrid_local_inference_failure_is_isolated_and_falls_back(tmp_path: Path) -> None:
    model_file = tmp_path / "model.bin"
    model_file.write_bytes(b"stub")
    register_local_loader(
        "fake-boom-wp5", lambda path: _FakeLocalModel(fail_call=True), admission=_admission(model_file)
    )
    reset_adapter_cache()
    try:
        settings = _settings(
            tmp_path,
            extraction_engine_mode="hybrid",
            extraction_local_model_backend="fake-boom-wp5",
            extraction_local_model_path=str(model_file),
        )
        llm = _StubLLM(
            {"program_name": {"value": "重点研发计划", "raw_text": "重点研发计划", "confidence": 0.9}}
        )
        schema = _schema(
            {"name": "deadline", "type": "date"},
            {"name": "program_name", "type": "string"},
        )
        result = _run(
            settings,
            llm,
            "重点研发计划申报：截止时间为2026年4月20日。",
            schema=schema,
        )
        assert len(llm.calls) == 1
        assert result[0].engine == "hybrid"
        fields = {field.name: field for field in result[0].fields}
        assert fields["deadline"].value == "2026-04-20"
        assert fields["program_name"].value == "重点研发计划"
    finally:
        reset_adapter_cache()


def test_settings_mode_env_choices(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("EXTRACTION_ENGINE_MODE", "hybrid")
    assert Settings().extraction_engine_mode == "hybrid"
    monkeypatch.setenv("EXTRACTION_ENGINE_MODE", "not-a-mode")
    assert Settings().extraction_engine_mode == "legacy"
    monkeypatch.setenv("EXTRACTION_SHADOW_RETENTION_DAYS", "3")
    assert Settings().extraction_shadow_retention_days == 3

def test_shadow_digest_is_full_sha256_and_legacy_prunes_old_files(tmp_path: Path) -> None:
    settings = _settings(tmp_path, extraction_engine_mode="shadow")
    llm = _StubLLM({"deadline": {"value": "2026-04-20", "raw_text": "2026年4月20日", "confidence": 0.9}})
    _run(settings, llm, "截止时间为2026年4月20日，资助经费不超过500万元。")
    shadow_dir = tmp_path / "shadow"
    files = list(shadow_dir.glob("shadow-*.jsonl"))
    assert files
    rows = [json.loads(line) for line in files[0].read_text(encoding="utf-8").splitlines() if line]
    digest = rows[0]["candidate_value_sha256"]
    assert digest is not None
    assert digest.startswith("sha256:")
    assert len(digest) == len("sha256:") + 64

    old = shadow_dir / "shadow-2020-01-01.jsonl"
    old.write_text("{}\n", encoding="utf-8")
    legacy_settings = _settings(tmp_path, extraction_engine_mode="legacy")
    _run(legacy_settings, llm, "截止时间为2026年4月20日。")
    assert not old.exists()


def test_settings_invalid_numeric_values_fall_back_to_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("EXTRACTION_RULE_MIN_CONFIDENCE", "-5")
    monkeypatch.setenv("EXTRACTION_LOCAL_MIN_CONFIDENCE", "-1")
    monkeypatch.setenv("EXTRACTION_SHADOW_RETENTION_DAYS", "-1")
    settings = Settings()
    assert settings.extraction_rule_min_confidence == 0.75
    assert settings.extraction_local_min_confidence == 0.80
    assert settings.extraction_shadow_retention_days == 7
    monkeypatch.setenv("EXTRACTION_RULE_MIN_CONFIDENCE", "2.5")
    monkeypatch.setenv("EXTRACTION_LOCAL_MIN_CONFIDENCE", "1.5")
    monkeypatch.setenv("EXTRACTION_SHADOW_RETENTION_DAYS", "99999")
    settings = Settings()
    assert settings.extraction_rule_min_confidence == 0.75
    assert settings.extraction_local_min_confidence == 0.80
    assert settings.extraction_shadow_retention_days == 7


class _NoVersionLocalModel:
    def extract_fields(self, text: str, schema: Any, context: ExtractorContext) -> ExtractionResult:
        return ExtractionResult(schema_id=schema.schema_id, fields=[], engine="local")


def test_local_adapter_without_version_reports_unversioned(tmp_path: Path) -> None:
    model_file = tmp_path / "model.bin"
    model_file.write_bytes(b"stub")
    register_local_loader(
        "fake-noversion-wp5", lambda path: _NoVersionLocalModel(), admission=_admission(model_file)
    )
    reset_adapter_cache()
    try:
        adapter = LocalModelAdapter("fake-noversion-wp5", str(model_file))
        assert adapter.extract_fields("文本", _full_schema(), ExtractorContext()).fields == []
        assert adapter.version == "local-unversioned"
        assert adapter.status().available is True
    finally:
        reset_adapter_cache()


class _PartialBadLocalModel:
    version = "bad-1"

    def extract_fields(self, text: str, schema: Any, context: ExtractorContext) -> ExtractionResult:
        return ExtractionResult(
            schema_id=schema.schema_id,
            fields=[
                FieldValue("program_name", "本地项目", "本地项目", 0.95, False, engine="local"),
                FieldValue("other", "坏字段", "坏字段", "bad-confidence", False, engine="local"),  # type: ignore[arg-type]
            ],
            engine="local",
        )


def test_hybrid_local_partial_failure_does_not_leak_local_fields(tmp_path: Path) -> None:
    model_file = tmp_path / "model.bin"
    model_file.write_bytes(b"stub")
    register_local_loader(
        "fake-partial-wp5", lambda path: _PartialBadLocalModel(), admission=_admission(model_file)
    )
    reset_adapter_cache()
    try:
        settings = _settings(
            tmp_path,
            extraction_engine_mode="hybrid",
            extraction_local_model_backend="fake-partial-wp5",
            extraction_local_model_path=str(model_file),
        )
        llm = _StubLLM(
            {
                "program_name": {"value": "LLM项目", "raw_text": "重点研发计划", "confidence": 0.9},
                "other": {"value": "LLM其他", "raw_text": "其他", "confidence": 0.8},
            }
        )
        schema = _schema(
            {"name": "deadline", "type": "date"},
            {"name": "program_name", "type": "string"},
            {"name": "other", "type": "string"},
        )
        result = _run(
            settings,
            llm,
            "重点研发计划申报：截止时间为2026年4月20日。",
            schema=schema,
        )
        assert len(llm.calls) == 1
        fields = {field.name: field for field in result[0].fields}
        assert fields["deadline"].value == "2026-04-20"
        assert fields["deadline"].engine == "rules"
        # 本地字段中途异常时整体丢弃，不能把已处理的本地字段留在 direct 里。
        assert fields["program_name"].engine == "llm"
        assert fields["program_name"].value == "LLM项目"
    finally:
        reset_adapter_cache()
