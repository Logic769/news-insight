"""字段路由器：legacy / shadow / hybrid 三种模式。

- legacy（默认）：保持既有 LLM 优先、无 LLM/失败降级规则引擎的行为不变。
- shadow：主路径仍走 legacy，另用规则/本地模型候选跑一遍并记录脱敏摘要。
- hybrid：高置信确定性字段（规则，或达到阈值的本地模型）直接写入，其余字段仍走 LLM；
  模型缺失/加载失败/LLM 失败回退旧路径。
"""

from __future__ import annotations

import dataclasses
import logging
from typing import Any

from app.extractors.adapters import AdapterUnavailable, RuleExtractionAdapter, get_local_adapter
from app.extractors.base import RULE_VERSION, ExtractorContext

LOG = logging.getLogger("news_insight.extraction.router")


def _is_empty(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, str):
        return value.strip() == ""
    if isinstance(value, (list, tuple, dict)):
        return len(value) == 0
    return False


def _mode(settings: Any) -> str:
    raw = str(getattr(settings, "extraction_engine_mode", "legacy") or "legacy").strip().lower()
    if raw not in ("legacy", "shadow", "hybrid"):
        LOG.warning("EXTRACTION_ENGINE_MODE=%r 非法，回退 legacy", raw)
        return "legacy"
    return raw


class FieldRouter:
    def __init__(self, settings: Any, llm: Any) -> None:
        self.settings = settings
        self.llm = llm
        self._rule_adapter = RuleExtractionAdapter()

    def extract(
        self,
        schemas: list[Any],
        title: str,
        body: str,
        base: Any,
    ) -> list[Any]:
        mode = _mode(self.settings)
        # 保留期清理不依赖 shadow 写入流量：下次任意模式抽取时顺手清理过期文件。
        try:
            from app.extraction_shadow import prune_shadow_files

            prune_shadow_files(self.settings)
        except Exception as exc:
            LOG.warning("shadow 过期文件清理失败（忽略）: %s", type(exc).__name__)
        if mode == "legacy":
            return self._legacy_many(schemas, title, body, base)
        if mode == "shadow":
            legacy_results = self._legacy_many(schemas, title, body, base)
            self._record_shadow(schemas, body, base, legacy_results)
            return legacy_results
        return [self._hybrid_one(schema, title, body, base) for schema in schemas]

    def _legacy_many(self, schemas: list[Any], title: str, body: str, base: Any) -> list[Any]:
        from app import extraction as ext

        if not self.llm.available:
            LOG.info("未配置 LLM，结构化抽取降级为规则引擎")
            return [ext.extract_with_rules(schema, body, base) for schema in schemas]
        results: list[Any] = []
        for schema in schemas:
            results.append(self._legacy_one(schema, title, body, base))
        return results

    def _legacy_one(self, schema: Any, title: str, body: str, base: Any) -> Any:
        from app import extraction as ext
        from app.llm import LLMError, LLMPauseError

        if not self.llm.available:
            return ext.extract_with_rules(schema, body, base)
        try:
            return ext.extract_with_llm(
                self.llm,
                schema,
                title,
                body,
                base=base,
                body_chars=self.settings.extract_body_chars,
            )
        except LLMPauseError:
            raise
        except LLMError as exc:
            LOG.warning("抽取失败 schema=%s: %s", schema.schema_id, exc)
            return ext.extract_with_rules(schema, body, base)

    def _record_shadow(
        self,
        schemas: list[Any],
        body: str,
        base: Any,
        legacy_results: list[Any],
    ) -> None:
        from app import extraction as ext
        from app.extraction_shadow import build_shadow_rows, record_shadow_rows

        try:
            adapter = get_local_adapter(self.settings)
            local_status = adapter.status()
            local_available = bool(local_status.available)
            if not local_available:
                LOG.debug("shadow 本地模型不可用: %s", local_status.reason)
            for index, schema in enumerate(schemas):
                baseline = legacy_results[index] if index < len(legacy_results) else None
                candidates: list[Any] = []
                try:
                    candidates.append(ext.extract_with_rules_v2(schema, body, base))
                except Exception as exc:  # 候选失败绝不影响主路径
                    LOG.warning("shadow 规则候选失败 schema=%s: %s", schema.schema_id, type(exc).__name__)
                if local_available:
                    try:
                        context = ExtractorContext(base=base, schema_id=schema.schema_id)
                        candidates.append(adapter.extract_fields(body, schema, context))
                    except AdapterUnavailable as exc:
                        LOG.warning("shadow 本地模型不可用 schema=%s: %s", schema.schema_id, exc)
                    except Exception as exc:
                        LOG.warning(
                            "shadow 本地模型失败 schema=%s: %s", schema.schema_id, type(exc).__name__
                        )
                rows = build_shadow_rows(schema.schema_id, baseline, candidates)
                record_shadow_rows(self.settings, rows)
        except Exception as exc:
            LOG.warning("shadow 记录失败（不影响主路径）: %s", type(exc).__name__)

    def _copy_field(
        self,
        field_value: Any,
        *,
        engine: str,
        version: str,
    ) -> Any:
        from app import extraction as ext

        return ext.FieldValue(
            name=field_value.name,
            value=field_value.value,
            raw_text=field_value.raw_text,
            confidence=field_value.confidence,
            verified=field_value.verified,
            normalized_value=getattr(field_value, "normalized_value", None),
            evidence_span=getattr(field_value, "evidence_span", None),
            engine=engine,
            version=version,
            warnings=tuple(getattr(field_value, "warnings", ()) or ()),
        )

    def _hybrid_one(self, schema: Any, title: str, body: str, base: Any) -> Any:
        from app import extraction as ext
        from app.llm import LLMError, LLMPauseError

        rule_result = ext.extract_with_rules_v2(schema, body, base)
        rule_threshold = float(getattr(self.settings, "extraction_rule_min_confidence", 0.75))
        direct: dict[str, Any] = {}
        for field_value in rule_result.fields:
            if _is_empty(field_value.value):
                continue
            if float(field_value.confidence) >= rule_threshold:
                direct[field_value.name] = field_value

        local_threshold = float(getattr(self.settings, "extraction_local_min_confidence", 0.80))
        adapter = get_local_adapter(self.settings)
        local_status = adapter.status()
        if local_status.available:
            try:
                context = ExtractorContext(base=base, schema_id=schema.schema_id)
                local_result = adapter.extract_fields(body, schema, context)
                allowed = {str(field["name"]) for field in schema.fields}
                local_direct: dict[str, Any] = {}
                for field_value in getattr(local_result, "fields", ()) or ():
                    name = str(getattr(field_value, "name", ""))
                    value = getattr(field_value, "value", None)
                    if (
                        name not in allowed
                        or name in direct
                        or _is_empty(value)
                        or float(getattr(field_value, "confidence", 0.0)) < local_threshold
                    ):
                        continue
                    local_direct[name] = self._copy_field(
                        field_value, engine="local", version=adapter.version
                    )
                direct.update(local_direct)
            except AdapterUnavailable as exc:
                LOG.warning("本地抽取适配器不可用，继续规则/LLM: schema=%s reason=%s", schema.schema_id, exc)
            except Exception as exc:
                LOG.warning(
                    "本地抽取适配器失败，继续规则/LLM: schema=%s reason=%s",
                    schema.schema_id,
                    type(exc).__name__,
                )

        if not direct:
            return self._legacy_one(schema, title, body, base)

        if not self.llm.available:
            # 模型缺失回退旧路径（legacy 规则结果，保持旧置信/字段语义）。
            return ext.extract_with_rules(schema, body, base)

        remaining = tuple(field for field in schema.fields if str(field["name"]) not in direct)
        llm_fields: list[Any] = []
        if remaining:
            reduced = dataclasses.replace(schema, fields=remaining)
            try:
                llm_result = ext.extract_with_llm(
                    self.llm,
                    reduced,
                    title,
                    body,
                    base=base,
                    body_chars=self.settings.extract_body_chars,
                )
            except LLMPauseError:
                raise
            except LLMError as exc:
                LOG.warning("hybrid 抽取 LLM 失败 schema=%s，回退规则结果: %s", schema.schema_id, exc)
                return ext.extract_with_rules(schema, body, base)
            llm_fields = list(llm_result.fields)

        merged: dict[str, Any] = {field.name: field for field in llm_fields}
        merged.update(direct)
        ordered: list[Any] = []
        for spec in schema.fields:
            merged_field = merged.get(str(spec["name"]))
            if merged_field is not None:
                ordered.append(merged_field)
        version = f"rules:{RULE_VERSION}|llm:{ext.EXTRACTION_PROMPT_VERSION}"
        return ext.ExtractionResult(
            schema_id=schema.schema_id,
            fields=ordered,
            engine="hybrid",
            engine_version=version,
        )

