"""金标准评测 schema 的加载与轻量校验（不依赖 jsonschema 第三方库）。

仓库内 fixtures/eval/schema.json 是唯一 schema 来源；本模块实现该 schema 用到的
JSON Schema 子集（$ref/enum/const/type/required/properties/additionalProperties/
patternProperties/propertyNames/items/uniqueItems/min*/max*/pattern/allOf/oneOf/if-then-else），
并补充 schema 表达不了的语义一致性检查（标注状态推进、gold 与仲裁结果一致、
抽取字段名闭集、span 合法性）。

也可作为命令行使用：

    python tools/eval_schema.py --validate fixtures/eval/manifest.example.jsonl
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_PATH = ROOT / "fixtures" / "eval" / "schema.json"
SCHEMA_VERSION = "gold-1"

# 当前 app/vocab/schemas/*.json 的字段闭集（与生产词表同步；词表新增字段时这里要更新）。
EXTRACTION_FIELDS: dict[str, tuple[str, ...]] = {
    "project_application": (
        "program_name", "issuing_authority", "eligible_applicants", "materials", "deadline",
        "deadline_raw", "funding_amount", "focus_areas", "application_channel", "contact",
    ),
    "industry_policy": (
        "policy_name", "issuing_authority", "document_number", "policy_type", "effective_date",
        "validity_period", "applicable_scope", "key_measures", "target_industries",
    ),
    "talent_application": (
        "talent_program_name", "issuing_authority", "talent_targets", "talent_eligibility",
        "benefits", "funding_amount", "deadline", "deadline_raw", "materials",
        "application_channel", "contact",
    ),
    "enterprise_certification": (
        "certification_name", "issuing_authority", "certification_level", "eligible_entities",
        "certification_conditions", "materials", "deadline", "deadline_raw", "validity_period",
        "review_requirement", "benefits", "application_channel",
    ),
    "funding_subsidy": (
        "subsidy_name", "issuing_authority", "funding_type", "funding_amount", "funding_standard",
        "eligible_entities", "subsidy_conditions", "deadline", "deadline_raw", "materials",
        "application_channel", "contact",
    ),
}

NULL_REASONS: tuple[str, ...] = ("absent", "parse_failed", "not_applicable")
CONTENT_FIELDS: tuple[str, ...] = (
    "body", "content", "raw_content", "body_html", "raw_html", "html",
    "title", "list_title", "url", "source_url", "author",
)


class SchemaValidationError(ValueError):
    """评测记录不满足 schema 或语义约束。"""

    def __init__(self, errors: list[str]) -> None:
        self.errors = errors
        super().__init__("; ".join(errors[:8]) + (f" (+{len(errors) - 8} more)" if len(errors) > 8 else ""))


def load_schema(path: Path = SCHEMA_PATH) -> dict[str, Any]:
    with Path(path).open(encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, dict):
        raise SchemaValidationError([f"schema 根节点不是 object: {path}"])
    return data


def _resolve_ref(root: dict[str, Any], ref: str) -> dict[str, Any]:
    if not ref.startswith("#/"):
        raise SchemaValidationError([f"仅支持本地 $ref: {ref}"])
    node: Any = root
    for part in ref[2:].split("/"):
        part = part.replace("~1", "/").replace("~0", "~")
        if not isinstance(node, dict) or part not in node:
            raise SchemaValidationError([f"无法解析 $ref: {ref}"])
        node = node[part]
    if not isinstance(node, dict):
        raise SchemaValidationError([f"$ref 目标不是 schema object: {ref}"])
    return node


def _type_ok(value: Any, expected: str) -> bool:
    if expected == "null":
        return value is None
    if expected == "boolean":
        return isinstance(value, bool)
    if expected == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if expected == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if expected == "string":
        return isinstance(value, str)
    if expected == "array":
        return isinstance(value, list)
    if expected == "object":
        return isinstance(value, dict)
    return True


def _validate(
    instance: Any,
    schema: Any,
    root: dict[str, Any],
    path: str,
    errors: list[str],
) -> None:
    if not isinstance(schema, dict):
        return
    if "$ref" in schema:
        _validate(instance, _resolve_ref(root, str(schema["$ref"])), root, path, errors)
        # draft 2020 允许 $ref 旁有其他关键字；本仓库 schema 未使用，但保持通用。
    if "const" in schema and instance != schema["const"]:
        errors.append(f"{path}: 必须等于 {schema['const']!r}")
    if "enum" in schema and not any(instance == v and type(instance) is type(v) for v in schema["enum"]):
        if not (instance is None and None in schema["enum"]):
            errors.append(f"{path}: 不在枚举 {schema['enum']!r}")
    if "type" in schema:
        types = schema["type"] if isinstance(schema["type"], list) else [schema["type"]]
        if not any(_type_ok(instance, str(t)) for t in types):
            errors.append(f"{path}: 类型应为 {types!r}，实际 {type(instance).__name__}")
            return
    if isinstance(instance, str):
        if "minLength" in schema and len(instance) < int(schema["minLength"]):
            errors.append(f"{path}: 长度小于 {schema['minLength']}")
        if "maxLength" in schema and len(instance) > int(schema["maxLength"]):
            errors.append(f"{path}: 长度大于 {schema['maxLength']}")
        if "pattern" in schema and re.search(str(schema["pattern"]), instance) is None:
            errors.append(f"{path}: 不匹配模式 {schema['pattern']}")
    if isinstance(instance, bool):
        pass
    elif isinstance(instance, (int, float)):
        if "minimum" in schema and instance < schema["minimum"]:
            errors.append(f"{path}: 小于 minimum {schema['minimum']}")
        if "maximum" in schema and instance > schema["maximum"]:
            errors.append(f"{path}: 大于 maximum {schema['maximum']}")
    if isinstance(instance, list):
        if "minItems" in schema and len(instance) < int(schema["minItems"]):
            errors.append(f"{path}: 元素数小于 {schema['minItems']}")
        if "maxItems" in schema and len(instance) > int(schema["maxItems"]):
            errors.append(f"{path}: 元素数大于 {schema['maxItems']}")
        if schema.get("uniqueItems"):
            seen: list[Any] = []
            for item in instance:
                if item in seen:
                    errors.append(f"{path}: 存在重复元素 {item!r}")
                    break
                seen.append(item)
        item_schema = schema.get("items")
        if isinstance(item_schema, dict):
            for i, item in enumerate(instance):
                _validate(item, item_schema, root, f"{path}[{i}]", errors)
    if isinstance(instance, dict):
        for key in schema.get("required", []):
            if key not in instance:
                errors.append(f"{path}: 缺少必填字段 {key!r}")
        props = schema.get("properties") or {}
        if not isinstance(props, dict):
            props = {}
        prop_names = schema.get("propertyNames")
        if isinstance(prop_names, dict):
            for key in instance:
                _validate(key, prop_names, root, f"{path}<key:{key}>", errors)
        pattern_props = schema.get("patternProperties") or {}
        matched: set[str] = set()
        for key, value in instance.items():
            if key in props:
                matched.add(key)
                _validate(value, props[key], root, f"{path}.{key}", errors)
            for pattern, sub in pattern_props.items():
                if re.search(str(pattern), str(key)):
                    matched.add(key)
                    _validate(value, sub, root, f"{path}.{key}", errors)
        additional = schema.get("additionalProperties", True)
        if additional is False:
            for key in instance:
                if key not in matched:
                    errors.append(f"{path}: 不允许的字段 {key!r}")
        elif isinstance(additional, dict):
            for key, value in instance.items():
                if key not in matched:
                    _validate(value, additional, root, f"{path}.{key}", errors)
    if "allOf" in schema:
        for sub in schema["allOf"]:
            _validate(instance, sub, root, path, errors)
    if "anyOf" in schema:
        branch_errors = []
        for sub in schema["anyOf"]:
            sub_errs: list[str] = []
            _validate(instance, sub, root, path, sub_errs)
            if not sub_errs:
                break
            branch_errors.append(sub_errs)
        else:
            errors.append(f"{path}: 不满足 anyOf 任一分支")
    if "oneOf" in schema:
        matches = 0
        for sub in schema["oneOf"]:
            one_errs: list[str] = []
            _validate(instance, sub, root, path, one_errs)
            if not one_errs:
                matches += 1
        if matches != 1:
            errors.append(f"{path}: 应恰好满足 oneOf 的一个分支（实际 {matches}）")
    if "if" in schema:
        cond_errs: list[str] = []
        _validate(instance, schema["if"], root, path, cond_errs)
        branch = schema.get("then") if not cond_errs else schema.get("else")
        if isinstance(branch, dict):
            _validate(instance, branch, root, path, errors)


def _check_labels_semantics(labels: Any, path: str, errors: list[str]) -> None:
    if not isinstance(labels, dict):
        return
    tags = labels.get("tags")
    if isinstance(tags, list) and len(set(tags)) != len(tags):
        errors.append(f"{path}.tags: 存在重复标签")
    extractions = labels.get("extractions")
    if not isinstance(extractions, dict):
        return
    for key, label in extractions.items():
        if not isinstance(key, str) or "." not in key:
            errors.append(f"{path}.extractions.{key}: 键必须为 <schema_id>.<field>")
            continue
        schema_id, field = key.split(".", 1)
        allowed = EXTRACTION_FIELDS.get(schema_id)
        if allowed is None:
            errors.append(f"{path}.extractions.{key}: 未知 schema_id {schema_id!r}")
        elif field not in allowed:
            errors.append(f"{path}.extractions.{key}: 字段 {field!r} 不在 {schema_id} schema 内")
        if not isinstance(label, dict):
            continue
        value = label.get("value")
        null_reason = label.get("null_reason")
        if value is None:
            if null_reason not in NULL_REASONS:
                errors.append(f"{path}.extractions.{key}: value 为 null 时 null_reason 必须是 {NULL_REASONS}")
            if label.get("raw_text") not in (None, ""):
                # 原文片段可以为空；若有内容也允许（例如解析失败时保留错误片段），不强制。
                pass
        else:
            if null_reason is not None:
                errors.append(f"{path}.extractions.{key}: value 非 null 时 null_reason 必须为 null")
        spans = label.get("spans")
        if isinstance(spans, list):
            for i, span in enumerate(spans):
                if isinstance(span, dict) and isinstance(span.get("start"), int) and isinstance(span.get("end"), int):
                    if span["end"] < span["start"]:
                        errors.append(f"{path}.extractions.{key}.spans[{i}]: end < start")


def validate_record(record: Any, *, kind: str = "eval_record", schema: dict[str, Any] | None = None) -> None:
    """校验单条评测记录；不通过时抛 SchemaValidationError。kind 仅用于报错上下文。"""
    root = schema if schema is not None else load_schema()
    errors: list[str] = []
    _validate(record, root, root, kind, errors)
    if isinstance(record, dict):
        if record.get("stratum", {}).get("source") != record.get("source_id"):
            errors.append(f"{kind}.stratum.source: 必须与 source_id 一致")
        annotation = record.get("annotation")
        gold = record.get("gold")
        gold_frozen = record.get("gold_frozen")
        if isinstance(annotation, dict):
            status = annotation.get("status")
            a = annotation.get("annotator_a")
            b = annotation.get("annotator_b")
            arb = annotation.get("arbitration")
            if status == "pending" and any(x is not None for x in (a, b, arb)):
                errors.append(f"{kind}.annotation: pending 时标注者与仲裁必须为 null")
            if status == "annotator_a_done" and (a is None or b is not None or arb is not None):
                errors.append(f"{kind}.annotation: annotator_a_done 需要仅 annotator_a 非空")
            if status == "annotator_b_done" and (a is None or b is None or arb is not None):
                errors.append(f"{kind}.annotation: annotator_b_done 需要 a/b 非空且无仲裁")
            if status == "arbitrated":
                if a is None or b is None or arb is None:
                    errors.append(f"{kind}.annotation: arbitrated 需要两位标注者与仲裁结果齐全")
                if gold is None:
                    errors.append(f"{kind}.gold: arbitrated 时 gold 不能为 null")
                if isinstance(arb, dict) and gold is not None and arb.get("labels") != gold:
                    errors.append(f"{kind}.gold: 应与 arbitration.labels 一致")
            for who, rec in (("annotator_a", a), ("annotator_b", b)):
                if isinstance(rec, dict):
                    _check_labels_semantics(rec.get("labels"), f"{kind}.{who}.labels", errors)
            if isinstance(arb, dict):
                _check_labels_semantics(arb.get("labels"), f"{kind}.arbitration.labels", errors)
        if gold is not None:
            _check_labels_semantics(gold, f"{kind}.gold", errors)
        if gold_frozen:
            if gold is None:
                errors.append(f"{kind}.gold_frozen: 冻结时 gold 不能为 null")
            if not isinstance(annotation, dict) or annotation.get("status") != "arbitrated":
                errors.append(f"{kind}.gold_frozen: 冻结前 annotation.status 必须为 arbitrated")
        elif gold is not None and isinstance(annotation, dict) and annotation.get("status") == "arbitrated":
            # 仲裁完成但未冻结是合法的（等待冻结窗口），不报错。
            pass
    if errors:
        raise SchemaValidationError(errors)


def iter_jsonl(path: Path) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    with Path(path).open(encoding="utf-8") as fh:
        for lineno, line in enumerate(fh, 1):
            text = line.strip()
            if not text:
                continue
            try:
                obj = json.loads(text)
            except json.JSONDecodeError as exc:
                raise SchemaValidationError([f"{path}:{lineno}: JSON 解析失败: {exc}"]) from exc
            if not isinstance(obj, dict):
                raise SchemaValidationError([f"{path}:{lineno}: 每行必须是 JSON object"])
            records.append(obj)
    return records


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="校验评测记录/ manifest JSONL 是否符合 fixtures/eval/schema.json")
    parser.add_argument("--validate", required=True, help="待校验的 JSONL 文件")
    args = parser.parse_args(argv)
    path = Path(args.validate)
    try:
        records = iter_jsonl(path)
        if not records:
            raise SchemaValidationError([f"{path}: 没有任何记录"])
        errors: list[str] = []
        for i, rec in enumerate(records, 1):
            try:
                validate_record(rec)
            except SchemaValidationError as exc:
                errors.extend(f"line {i}: {e}" for e in exc.errors)
        if errors:
            print(f"INVALID: {len(errors)} 个问题", file=sys.stderr)
            for err in errors[:20]:
                print(f"  - {err}", file=sys.stderr)
            return 1
    except (OSError, SchemaValidationError) as exc:
        print(f"INVALID: {exc}", file=sys.stderr)
        return 1
    print(f"OK: {len(records)} 条记录符合 {SCHEMA_VERSION} schema")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
