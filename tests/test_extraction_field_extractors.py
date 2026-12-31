"""WP5 字段级确定性抽取：正负样例、统一结构、归一与多来源回归。"""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import pytest

from app.extraction import (
    ExtractSchema,
    extract_with_rules,
    extract_with_rules_v2,
    load_schemas,
    normalize_deadline,
)
from app.extractors.base import FieldExtraction
from app.extractors.registry import RULE_VERSION, extract_field_extractions

SCHEMA_DIR = Path(__file__).resolve().parents[1] / "app" / "vocab" / "schemas"


def _schema(*fields: dict) -> ExtractSchema:
    return ExtractSchema(
        schema_id="project_application",
        name="项目申报",
        trigger_tags=("project_application",),
        fields=tuple(fields),
        category="project_application",
    )


def _all_fields_schema() -> ExtractSchema:
    return _schema(
        {"name": "deadline", "type": "date"},
        {"name": "deadline_raw", "type": "string"},
        {"name": "effective_date", "type": "date"},
        {"name": "funding_amount", "type": "string"},
        {"name": "funding_standard", "type": "string"},
        {"name": "contact", "type": "string"},
        {"name": "document_number", "type": "string"},
        {"name": "validity_period", "type": "string"},
        {"name": "issuing_authority", "type": "string"},
    )


def _by_name(result) -> dict[str, object]:
    return {field.name: field for field in result.fields}


def test_unified_internal_structure_and_metadata() -> None:
    text = "申报截止时间为2026年4月20日，资助经费不超过500万元，联系人：王工 电话：0571-88886666。"
    schema = _all_fields_schema()
    extractions = extract_field_extractions(schema, text, dt.date(2026, 3, 5))
    assert set(extractions) == {"deadline", "deadline_raw", "funding_amount", "contact"}
    for extraction in extractions.values():
        assert isinstance(extraction, FieldExtraction)
        payload = extraction.to_dict()
        assert set(payload) == {
            "value",
            "normalized_value",
            "evidence_span",
            "confidence",
            "engine",
            "version",
            "warnings",
        }
        assert extraction.engine == "rules"
        assert extraction.version == RULE_VERSION
        assert 0.0 <= extraction.confidence <= 1.0
        assert isinstance(extraction.warnings, tuple)
        assert extraction.evidence_span is not None
        start, end = extraction.evidence_span
        assert 0 <= start < end <= len(text)


def test_external_field_value_keeps_compatibility_and_rule_verified_false() -> None:
    text = "申报截止时间为2026年4月20日，资助经费不超过500万元，联系人：王工 电话：0571-88886666。"
    result = extract_with_rules_v2(_all_fields_schema(), text, dt.date(2026, 3, 5))
    assert result.engine == "rules"
    assert result.engine_version == RULE_VERSION
    values = _by_name(result)
    assert values["deadline"].value == "2026-04-20"  # type: ignore[attr-defined]
    assert values["funding_amount"].value == "500万元"  # type: ignore[attr-defined]
    assert all(field.verified is False for field in result.fields)
    for field in result.fields:
        assert field.engine == "rules"
        assert field.version == RULE_VERSION
        assert field.evidence_span is not None
        start, end = field.evidence_span
        assert text[start:end].startswith(field.raw_text[:1]) or field.raw_text in text[start:end]


def test_amount_upper_limit_and_chinese_units() -> None:
    schema = _all_fields_schema()
    upper = extract_with_rules_v2(schema, "资助经费不超过500万元。", dt.date(2026, 3, 5))
    amount = _by_name(upper)["funding_amount"]
    assert amount.value == "500万元"  # type: ignore[attr-defined]
    assert amount.normalized_value["amount"] == 5_000_000.0  # type: ignore[attr-defined]
    assert amount.normalized_value["limit"] == "upper"  # type: ignore[attr-defined]
    assert "upper_limit" in amount.warnings  # type: ignore[attr-defined]
    assert amount.confidence >= 0.75  # type: ignore[attr-defined]

    yi = extract_with_rules_v2(schema, "对符合条件的项目给予1.5亿元奖励。", dt.date(2026, 3, 5))
    yi_amount = _by_name(yi)["funding_amount"]
    assert yi_amount.value == "1.5亿元"  # type: ignore[attr-defined]
    assert yi_amount.normalized_value["amount"] == 150_000_000.0  # type: ignore[attr-defined]

    cn = extract_with_rules_v2(schema, "资助经费为五百万元。", dt.date(2026, 3, 5))
    cn_amount = _by_name(cn)["funding_amount"]
    assert cn_amount.value == "五百万元"  # type: ignore[attr-defined]
    assert cn_amount.normalized_value["amount"] == 5_000_000.0  # type: ignore[attr-defined]


def test_amount_range_parsing_and_ambiguity_warning() -> None:
    schema = _all_fields_schema()
    ranged = extract_with_rules_v2(schema, "对首次认定企业给予10万元至50万元奖励。", dt.date(2026, 3, 5))
    amount = _by_name(ranged)["funding_amount"]
    assert amount.value == "10万元至50万元"  # type: ignore[attr-defined]
    assert amount.normalized_value["kind"] == "range"  # type: ignore[attr-defined]
    assert amount.normalized_value["min"] == 100_000.0  # type: ignore[attr-defined]
    assert amount.normalized_value["max"] == 500_000.0  # type: ignore[attr-defined]
    assert "range_amount" in amount.warnings  # type: ignore[attr-defined]

    shorthand = extract_with_rules_v2(schema, "给予10-50万元奖励。", dt.date(2026, 3, 5))
    short_amount = _by_name(shorthand)["funding_amount"]
    assert short_amount.normalized_value["min"] == 100_000.0  # type: ignore[attr-defined]
    assert short_amount.normalized_value["max"] == 500_000.0  # type: ignore[attr-defined]

    multiple = extract_with_rules_v2(
        schema,
        "对首次认定企业给予不超过10万元奖励，对复审企业给予不超过20万元奖励。",
        dt.date(2026, 3, 5),
    )
    multi_amount = _by_name(multiple)["funding_amount"]
    assert multi_amount.value == "10万元"  # type: ignore[attr-defined]
    assert "multiple_amount_candidates" in multi_amount.warnings  # type: ignore[attr-defined]
    assert multi_amount.confidence <= 0.45  # type: ignore[attr-defined]


def test_amount_negative_context_and_foreign_currency() -> None:
    schema = _all_fields_schema()
    for text in (
        "项目总投资5000万元，营业收入3000万元，注册资本1000万元。",
        "资助500万美元，补贴300万欧元。",
        "资金使用率增长30%。",
    ):
        result = extract_with_rules_v2(schema, text, dt.date(2026, 3, 5))
        assert "funding_amount" not in _by_name(result), text


def test_funding_standard_ratio_positive_and_negative() -> None:
    schema = _all_fields_schema()
    positive = extract_with_rules_v2(schema, "按实际投入的30%给予补助。", dt.date(2026, 3, 5))
    standard = _by_name(positive)["funding_standard"]
    assert standard.value == "按实际投入的30%给予补助"  # type: ignore[attr-defined]
    assert standard.normalized_value == {"kind": "ratio", "percent": 30.0}  # type: ignore[attr-defined]
    assert standard.confidence >= 0.75  # type: ignore[attr-defined]

    negative = extract_with_rules_v2(schema, "本季度营业收入同比增长30%。", dt.date(2026, 3, 5))
    assert "funding_standard" not in _by_name(negative)


def test_workday_vs_natural_day_and_long_term() -> None:
    base = dt.date(2026, 3, 5)  # Thursday
    assert normalize_deadline("自发布之日起5日内", base) == "2026-03-10"
    # 默认（legacy/LLM 路径）保持 HEAD 旧语义：工作日按日历日推进。
    assert normalize_deadline("自发布之日起5个工作日内", base) == "2026-03-10"
    # 仅 WP5 强化规则显式开启时按工作日（跳过周末）推进。
    assert normalize_deadline("自发布之日起5个工作日内", base, count_workdays=True) == "2026-03-12"
    assert normalize_deadline("自发布之日起10个工作日内", base, count_workdays=True) == "2026-03-19"
    assert normalize_deadline("自2026年3月5日起5个工作日内", base, count_workdays=True) == "2026-03-12"

    schema = _all_fields_schema()
    workday = extract_with_rules_v2(schema, "自发布之日起10个工作日内提交。", base)
    deadline = _by_name(workday)["deadline"]
    assert deadline.value == "2026-03-19"  # type: ignore[attr-defined]
    assert "workday_holidays_not_modeled" in deadline.warnings  # type: ignore[attr-defined]
    assert deadline.confidence <= 0.65  # type: ignore[attr-defined]

    long_term = extract_with_rules_v2(schema, "本通知长期有效，常年受理。", base)
    long_fields = _by_name(long_term)
    assert "deadline" not in long_fields
    assert long_fields["validity_period"].value == "长期有效"  # type: ignore[attr-defined]
    assert long_fields["validity_period"].normalized_value == {"kind": "long_term"}  # type: ignore[attr-defined]


def test_deadline_range_right_end_and_extension_semantics_preserved() -> None:
    schema = _all_fields_schema()
    range_result = extract_with_rules_v2(
        schema, "申报截止时间：2026年3月1日至2026年4月20日，逾期不予受理。", dt.date(2026, 3, 1)
    )
    assert _by_name(range_result)["deadline"].value == "2026-04-20"  # type: ignore[attr-defined]
    timed = extract_with_rules_v2(
        schema, "截止时间：2025年11月25日17:00至2025年12月1日9:00。", dt.date(2025, 11, 1)
    )
    assert _by_name(timed)["deadline"].value == "2025-12-01"  # type: ignore[attr-defined]
    extended = extract_with_rules_v2(
        schema,
        "课题申报截止时间将由2026年12月20日（24:00）延长至2027年1月8日（17:00）。",
        dt.date(2026, 12, 18),
    )
    assert _by_name(extended)["deadline"].value == "2027-01-08"  # type: ignore[attr-defined]


def test_ambiguous_deadline_candidates_lower_confidence_with_warning() -> None:
    result = extract_with_rules_v2(
        _all_fields_schema(),
        "截止时间为2026年4月20日，补充截止时间为2026年5月20日。",
        dt.date(2026, 3, 5),
    )
    deadline = _by_name(result)["deadline"]
    assert deadline.value == "2026-04-20"  # type: ignore[attr-defined]
    assert "multiple_deadline_candidates" in deadline.warnings  # type: ignore[attr-defined]
    assert deadline.confidence <= 0.45  # type: ignore[attr-defined]


def test_effective_date_and_validity_period_rules() -> None:
    schema = _all_fields_schema()
    effective = extract_with_rules_v2(schema, "本政策自2026年1月1日起施行。", dt.date(2025, 12, 20))
    effective_field = _by_name(effective)["effective_date"]
    assert effective_field.value == "2026-01-01"  # type: ignore[attr-defined]
    assert effective_field.confidence >= 0.8  # type: ignore[attr-defined]

    inferred = extract_with_rules_v2(schema, "本办法自1月1日起施行。", dt.date(2026, 9, 1))
    inferred_field = _by_name(inferred)["effective_date"]
    assert inferred_field.value == "2026-01-01"  # type: ignore[attr-defined]
    assert "year_inferred" in inferred_field.warnings  # type: ignore[attr-defined]
    assert inferred_field.confidence <= 0.75  # type: ignore[attr-defined]

    fixed = extract_with_rules_v2(schema, "自2026年1月1日起施行，有效期5年。", dt.date(2025, 12, 1))
    validity = _by_name(fixed)["validity_period"]
    assert validity.value == "自2026年1月1日起施行，有效期5年"  # type: ignore[attr-defined]
    assert validity.normalized_value == {"kind": "fixed", "months": 60}  # type: ignore[attr-defined]

    cn_fixed = extract_with_rules_v2(schema, "有效期三年。", dt.date(2026, 1, 1))
    assert _by_name(cn_fixed)["validity_period"].normalized_value == {"kind": "fixed", "months": 36}  # type: ignore[attr-defined]


def test_contact_context_distinguishes_person_phone_email_and_excludes_supervision() -> None:
    schema = _all_fields_schema()
    person_phone = extract_with_rules_v2(
        schema, "联系人：王工 电话：0571-88886666。", dt.date(2026, 3, 5)
    )
    contact = _by_name(person_phone)["contact"]
    assert "0571-88886666" in contact.value  # type: ignore[attr-defined]
    assert contact.normalized_value["person"] == "王工"  # type: ignore[attr-defined]
    assert "0571-88886666" in contact.normalized_value["phones"]  # type: ignore[attr-defined]
    assert contact.normalized_value["emails"] == []  # type: ignore[attr-defined]
    assert contact.confidence >= 0.8  # type: ignore[attr-defined]

    email = extract_with_rules_v2(schema, "电子邮箱：contact@example.com。", dt.date(2026, 3, 5))
    email_contact = _by_name(email)["contact"]
    assert email_contact.value == "contact@example.com"  # type: ignore[attr-defined]
    assert email_contact.normalized_value["emails"] == ["contact@example.com"]  # type: ignore[attr-defined]
    assert email_contact.normalized_value["phones"] == []  # type: ignore[attr-defined]

    excluded = extract_with_rules_v2(
        schema, "监督电话：0571-12345，举报邮箱：jubao@example.com。", dt.date(2026, 3, 5)
    )
    assert "contact" not in _by_name(excluded)

    person_only = extract_with_rules_v2(schema, "联系人：王工。", dt.date(2026, 3, 5))
    person_field = _by_name(person_only)["contact"]
    assert person_field.value == "王工"  # type: ignore[attr-defined]
    assert "no_phone_or_email" in person_field.warnings  # type: ignore[attr-defined]
    assert person_field.confidence <= 0.55  # type: ignore[attr-defined]

    multi = extract_with_rules_v2(
        schema,
        "联系人：王工\n联系电话：0571-88886666\n邮箱：a@example.com",
        dt.date(2026, 3, 5),
    )
    multi_field = _by_name(multi)["contact"]
    assert "王工" in multi_field.value  # type: ignore[attr-defined]
    assert "0571-88886666" in multi_field.normalized_value["phones"]  # type: ignore[attr-defined]
    assert "a@example.com" in multi_field.normalized_value["emails"]  # type: ignore[attr-defined]
    # 同一联系人标准多行格式不误报多候选。
    assert "multiple_contact_candidates" not in multi_field.warnings  # type: ignore[attr-defined]
    assert multi_field.confidence >= 0.8  # type: ignore[attr-defined]


def test_document_number_patterns_positive_and_negative() -> None:
    schema = _all_fields_schema()
    positive = extract_with_rules_v2(schema, "文号：国办发〔2026〕1号。", dt.date(2026, 3, 5))
    doc = _by_name(positive)["document_number"]
    assert doc.value == "国办发〔2026〕1号"  # type: ignore[attr-defined]
    assert doc.normalized_value == "国办发〔2026〕1号"  # type: ignore[attr-defined]
    assert doc.confidence >= 0.85  # type: ignore[attr-defined]

    bracket = extract_with_rules_v2(schema, "根据浙科发[2026]12号精神制定。", dt.date(2026, 3, 5))
    bracket_doc = _by_name(bracket)["document_number"]
    assert bracket_doc.value == "浙科发[2026]12号"  # type: ignore[attr-defined]
    assert bracket_doc.normalized_value == "浙科发〔2026〕12号"  # type: ignore[attr-defined]

    order = extract_with_rules_v2(schema, "现予公布，国务院令第123号。", dt.date(2026, 3, 5))
    order_doc = _by_name(order)["document_number"]
    assert order_doc.value == "国务院令第123号"  # type: ignore[attr-defined]

    for text in (
        "联系电话0571-88886666，项目编号2026年第1号文件。",
        "（2026）年度计划。",
        "第1号公告。",
    ):
        result = extract_with_rules_v2(schema, text, dt.date(2026, 3, 5))
        assert "document_number" not in _by_name(result), text

    multiple = extract_with_rules_v2(
        schema, "文号：国办发〔2026〕1号，依据浙科发[2026]12号执行。", dt.date(2026, 3, 5)
    )
    multi_doc = _by_name(multiple)["document_number"]
    assert "multiple_document_numbers" in multi_doc.warnings  # type: ignore[attr-defined]
    assert multi_doc.confidence <= 0.5  # type: ignore[attr-defined]


@pytest.mark.parametrize(
    ("schema_id", "text", "expected"),
    [
        (
            "project_application",
            "各地科技局：申报截止时间为2026年4月20日，资助经费不超过500万元，联系人：王工 电话：0571-88886666。",
            {"deadline": "2026-04-20", "funding_amount": "500万元", "contact": "王工 电话：0571-88886666"},
        ),
        (
            "talent_application",
            "自发布之日起10个工作日内报送，入选者给予100万元奖励，咨询电话：0571-88886666。",
            {"deadline": "2026-03-19", "funding_amount": "100万元"},
        ),
        (
            "enterprise_certification",
            "申报截止2026年6月30日，认定后资质有效期3年。",
            {"deadline": "2026-06-30", "validity_period": "有效期3年"},
        ),
        (
            "funding_subsidy",
            "对符合条件企业按实际投入的30%给予补助，单个企业不超过200万元。",
            {"funding_amount": "200万元", "funding_standard": "按实际投入的30%给予补助"},
        ),
        (
            "industry_policy",
            "发文机关：国务院。文号：国办发〔2026〕1号，自2026年1月1日起施行，有效期5年。",
            {
                "document_number": "国办发〔2026〕1号",
                "effective_date": "2026-01-01",
                "issuing_authority": "国务院",
            },
        ),
    ],
)
def test_multi_source_schema_regression(schema_id: str, text: str, expected: dict) -> None:
    schemas = {schema.schema_id: schema for schema in load_schemas(SCHEMA_DIR)}
    result = extract_with_rules_v2(schemas[schema_id], text, dt.date(2026, 3, 5))
    values = {field.name: field.value for field in result.fields}
    for name, value in expected.items():
        assert values.get(name) == value, (schema_id, name)
    allowed = {spec["name"] for spec in schemas[schema_id].fields}
    assert set(values) <= allowed

def test_legacy_extract_with_rules_matches_head_contract() -> None:
    body = (
        "申报截止时间为2026年4月20日，资助经费不超过500万元，"
        "联系人：王工 电话：0571-88886666。"
    )
    result = extract_with_rules(_all_fields_schema(), body, dt.date(2026, 3, 5))
    assert result.engine == "rules"
    assert result.engine_version == ""
    assert [field.name for field in result.fields] == [
        "deadline",
        "deadline_raw",
        "funding_amount",
        "contact",
    ]
    fields = _by_name(result)
    assert fields["deadline"].value == "2026-04-20"  # type: ignore[attr-defined]
    assert fields["deadline"].raw_text == "申报截止时间为2026年4月20日"  # type: ignore[attr-defined]
    assert fields["deadline"].confidence == 0.5  # type: ignore[attr-defined]
    assert fields["deadline_raw"].confidence == 0.5  # type: ignore[attr-defined]
    assert fields["funding_amount"].value == "500万元"  # type: ignore[attr-defined]
    assert fields["funding_amount"].confidence == 0.4  # type: ignore[attr-defined]
    assert fields["funding_amount"].raw_text == (
        "申报截止时间为2026年4月20日，资助经费不超过500万元，联系人：王工 电话"
    )  # type: ignore[attr-defined]
    assert fields["contact"].value == "王工 电话：0571-88886666"  # type: ignore[attr-defined]
    assert fields["contact"].confidence == 0.4  # type: ignore[attr-defined]
    for field in result.fields:
        assert field.version == ""
        assert field.warnings == ()
        assert field.evidence_span is None
        assert field.verified is False
    # legacy 无 LLM 回退不产生 WP5 新字段。
    legacy_extra = extract_with_rules(
        _all_fields_schema(),
        "文号：国办发〔2026〕1号，自2026年1月1日起施行，有效期5年，按30%给予补助。",
        dt.date(2026, 3, 5),
    )
    assert legacy_extra.fields == []


def test_legacy_workday_deadline_keeps_head_calendar_day_semantics() -> None:
    legacy = extract_with_rules(
        _all_fields_schema(), "自发布之日起5个工作日内提交。", dt.date(2026, 3, 5)
    )
    assert _by_name(legacy)["deadline"].value == "2026-03-10"  # type: ignore[attr-defined]
    enhanced = extract_with_rules_v2(
        _all_fields_schema(), "自发布之日起5个工作日内提交。", dt.date(2026, 3, 5)
    )
    assert _by_name(enhanced)["deadline"].value == "2026-03-12"  # type: ignore[attr-defined]


def test_amount_chinese_hundreds_thousands_and_hkd_exclusion() -> None:
    schema = _all_fields_schema()
    base = dt.date(2026, 3, 5)
    hundred = _by_name(extract_with_rules_v2(schema, "给予百万元奖励。", base))[
        "funding_amount"
    ]
    assert hundred.normalized_value["amount"] == 1_000_000.0  # type: ignore[attr-defined]
    assert hundred.confidence >= 0.75  # type: ignore[attr-defined]
    thousand = _by_name(extract_with_rules_v2(schema, "给予千万元奖励。", base))[
        "funding_amount"
    ]
    assert thousand.normalized_value["amount"] == 10_000_000.0  # type: ignore[attr-defined]
    for text in (
        "资助500万元港币。",
        "资助500万港币。",
        "资助500万美元。",
        "资助500万欧元。",
    ):
        assert "funding_amount" not in _by_name(extract_with_rules_v2(schema, text, base))


def test_percent_hundred_and_under_scored_chinese_numbers() -> None:
    schema = _all_fields_schema()
    base = dt.date(2026, 3, 5)
    hundred = _by_name(extract_with_rules_v2(schema, "按百分之百给予补助。", base))[
        "funding_standard"
    ]
    assert hundred.normalized_value == {"kind": "ratio", "percent": 100.0}  # type: ignore[attr-defined]
    assert hundred.confidence >= 0.75  # type: ignore[attr-defined]
    hundred_cn = _by_name(extract_with_rules_v2(schema, "按百分之一百给予补助。", base))[
        "funding_standard"
    ]
    assert hundred_cn.normalized_value == {"kind": "ratio", "percent": 100.0}  # type: ignore[attr-defined]


@pytest.mark.parametrize(
    "text",
    [
        "投诉电子邮箱：jubao@example.com。",
        "监督举报、咨询电话：0571-88886666。",
        "举报或联系电话：0571-88886666。",
        "监督举报、联系方式：0571-88886666。",
        "纪检联系电话：0571-88886666。",
        "传真联系方式：0571-88886666。",
        "联系方式：统一社会信用代码913301001234567890。",
        "联系方式：138001380001234。",
    ],
)
def test_contact_negative_context_short_labels_and_number_boundaries(text: str) -> None:
    schema = _all_fields_schema()
    result = extract_with_rules_v2(schema, text, dt.date(2026, 3, 5))
    assert "contact" not in _by_name(result), text


def test_contact_valid_after_negative_clause_and_multiple_people_warning() -> None:
    schema = _all_fields_schema()
    base = dt.date(2026, 3, 5)
    mixed = extract_with_rules_v2(
        schema,
        "监督电话：0571-12345，咨询电话：0571-88886666。",
        base,
    )
    contact = _by_name(mixed)["contact"]
    assert contact.value == "0571-88886666"  # type: ignore[attr-defined]
    assert contact.normalized_value["phones"] == ["0571-88886666"]  # type: ignore[attr-defined]

    multiple_people = extract_with_rules_v2(
        schema, "联系人：王工、李工 电话：0571-88886666。", base
    )
    multi_field = _by_name(multiple_people)["contact"]
    assert "multiple_contact_candidates" in multi_field.warnings  # type: ignore[attr-defined]
    assert multi_field.confidence <= 0.5  # type: ignore[attr-defined]


def test_document_number_prefix_trimming_and_false_positive_exclusion() -> None:
    schema = _all_fields_schema()
    base = dt.date(2026, 3, 5)
    cases = {
        "认真贯彻国办发〔2026〕1号精神。": ("国办发〔2026〕1号", "国办发〔2026〕1号"),
        "详见国办发〔2026〕1号文件。": ("国办发〔2026〕1号", "国办发〔2026〕1号"),
        "国办发〔2026〕第1号。": ("国办发〔2026〕第1号", "国办发〔2026〕1号"),
        "《国办发〔2026〕1号》。": ("国办发〔2026〕1号", "国办发〔2026〕1号"),
        "中华人民共和国国务院令第123号。": (
            "中华人民共和国国务院令第123号",
            "中华人民共和国国务院令第123号",
        ),
    }
    for text, (expected_value, expected_normalized) in cases.items():
        result = extract_with_rules_v2(schema, text, base)
        doc = _by_name(result)["document_number"]
        assert doc.value == expected_value, text  # type: ignore[attr-defined]
        assert doc.normalized_value == expected_normalized, text  # type: ignore[attr-defined]
        assert doc.confidence >= 0.85, text  # type: ignore[attr-defined]
    for text in ("文件（2026）1号。", "通知（2026）1号。", "2026年第1号。", "第1号公告。"):
        result = extract_with_rules_v2(schema, text, base)
        assert "document_number" not in _by_name(result), text


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("截止时间为2026年4月20日，补充截止时间为5月20日。", "2026-04-20"),
        ("自发布之日起5日内提交，补充截止时间为2026年5月20日。", "2026-03-10"),
        ("申报截止时间为2026年3月1日至2026年4月20日，补充截止时间为2026年5月20日。", "2026-04-20"),
    ],
)
def test_deadline_cross_branch_conflicts_lower_confidence(text: str, expected: str) -> None:
    result = extract_with_rules_v2(_all_fields_schema(), text, dt.date(2026, 3, 5))
    deadline = _by_name(result)["deadline"]
    assert deadline.value == expected  # type: ignore[attr-defined]
    assert "multiple_deadline_candidates" in deadline.warnings  # type: ignore[attr-defined]
    assert deadline.confidence <= 0.45  # type: ignore[attr-defined]


def test_extension_superseded_old_date_is_not_reported_as_conflict() -> None:
    body = "原定截止时间为2026年12月20日。现延长至2027年1月8日。"
    result = extract_with_rules_v2(_all_fields_schema(), body, dt.date(2026, 12, 18))
    deadline = _by_name(result)["deadline"]
    assert deadline.value == "2027-01-08"  # type: ignore[attr-defined]
    assert "multiple_deadline_candidates" not in deadline.warnings  # type: ignore[attr-defined]
    assert deadline.confidence >= 0.8  # type: ignore[attr-defined]


def test_organization_labeled_header_signature_and_negative() -> None:
    schema = _all_fields_schema()
    base = dt.date(2026, 3, 5)
    labeled = extract_with_rules_v2(schema, "发文机关：浙江省科学技术厅。", base)
    org = _by_name(labeled)["issuing_authority"]
    assert org.value == "浙江省科学技术厅"  # type: ignore[attr-defined]
    assert org.confidence >= 0.85  # type: ignore[attr-defined]
    start, end = org.evidence_span  # type: ignore[misc]
    assert "浙江省科学技术厅" in org.raw_text  # type: ignore[attr-defined]
    assert 0 <= start < end <= 13

    for text, expected in (
        ("浙江省科学技术厅关于组织申报2026年度项目的通知\n正文内容。", "浙江省科学技术厅"),
        ("浙江省科学技术厅\n关于组织申报2026年度项目的通知\n正文内容。", "浙江省科学技术厅"),
        ("正文内容。\n\n浙江省科学技术厅\n2026年3月5日", "浙江省科学技术厅"),
        ("正文内容。\n浙江省科学技术厅（盖章）\n2026年3月5日", "浙江省科学技术厅"),
    ):
        result = extract_with_rules_v2(schema, text, base)
        assert _by_name(result)["issuing_authority"].value == expected  # type: ignore[attr-defined]

    for text in (
        "各市科技局：请组织申报。",
        "有关部门要抓好落实。",
        "有关单位请于2026年4月20日前报送。",
        "联系人：王工 电话：0571-88886666。",
        "本项目由企业申报，个人不得申报。",
    ):
        result = extract_with_rules_v2(schema, text, base)
        assert "issuing_authority" not in _by_name(result), text


def test_organization_joint_multiple_and_long_text_regression() -> None:
    schema = _all_fields_schema()
    base = dt.date(2026, 3, 5)
    joint = extract_with_rules_v2(schema, "发文机关：浙江省科学技术厅、浙江省财政厅。", base)
    joint_org = _by_name(joint)["issuing_authority"]
    assert joint_org.value == "浙江省科学技术厅、浙江省财政厅"  # type: ignore[attr-defined]
    assert "joint_issuers" in joint_org.warnings  # type: ignore[attr-defined]
    assert joint_org.confidence <= 0.80  # type: ignore[attr-defined]

    multiple = extract_with_rules_v2(
        schema,
        "发文机关：浙江省科学技术厅。\n杭州市科学技术局关于组织申报的通知\n正文。",
        base,
    )
    multi_org = _by_name(multiple)["issuing_authority"]
    assert multi_org.value == "浙江省科学技术厅"  # type: ignore[attr-defined]
    assert "multiple_organization_candidates" in multi_org.warnings  # type: ignore[attr-defined]
    assert multi_org.confidence <= 0.45  # type: ignore[attr-defined]

    long_text = ("政策背景说明。" * 700) + "\n浙江省科学技术厅关于申报的通知\n" + ("正文。" * 400)
    long_result = extract_with_rules_v2(schema, long_text, base)
    long_org = _by_name(long_result)["issuing_authority"]
    assert long_org.value == "浙江省科学技术厅"  # type: ignore[attr-defined]
    span = long_org.evidence_span  # type: ignore[attr-defined]
    assert span is not None and long_text[span[0]:span[1]] == "浙江省科学技术厅"


def test_organization_malformed_and_overlong_candidates_rejected() -> None:
    schema = _all_fields_schema()
    base = dt.date(2026, 3, 5)
    overlong = "浙江省" + "科学技术" * 8 + "厅"
    assert len(overlong) > 34
    for text in (
        f"发文机关：{overlong}。",
        f"{overlong}关于组织申报的通知\n正文。",
        f"正文。\n{overlong}\n2026年3月5日",
        "发文机关：浙江省科学技术厅关于组织申报的通知。",
        "发文机关：浙江省科学技术厅和办公室。",
        "发文机关：浙江省科学技术厅、。",
        "发文机关浙江省科学技术厅。",
        "发文机关：，。",
        "发文机关：浙江省科学技术厅（盖章）（代章）。",
    ):
        result = extract_with_rules_v2(schema, text, base)
        if "（盖章）" in text:
            # 合法盖章后缀仍应识别，不能把正常落款一并拒绝。
            assert _by_name(result)["issuing_authority"].value == "浙江省科学技术厅", text
        else:
            assert "issuing_authority" not in _by_name(result), text


def test_amount_uppercase_chinese_and_uppercase_percent() -> None:
    schema = _all_fields_schema()
    base = dt.date(2026, 3, 5)
    amount = _by_name(extract_with_rules_v2(schema, "资助经费为伍佰万元。", base))["funding_amount"]
    assert amount.value == "伍佰万元"  # type: ignore[attr-defined]
    assert amount.normalized_value["amount"] == 5_000_000.0  # type: ignore[attr-defined]
    thousand = _by_name(extract_with_rules_v2(schema, "给予壹仟万元奖励。", base))["funding_amount"]
    assert thousand.normalized_value["amount"] == 10_000_000.0  # type: ignore[attr-defined]
    percent = _by_name(
        extract_with_rules_v2(schema, "按实际投入的百分之叁拾给予补助。", base)
    )["funding_standard"]
    assert percent.normalized_value == {"kind": "ratio", "percent": 30.0}  # type: ignore[attr-defined]


def test_malformed_formats_and_long_text_do_not_produce_false_positives() -> None:
    schema = _all_fields_schema()
    base = dt.date(2026, 3, 5)
    for text in (
        "截止时间为2026年4月31日。",
        "截止时间为2026年13月1日。",
    ):
        assert "deadline" not in _by_name(extract_with_rules_v2(schema, text, base)), text
    for text in ("资助1,2万元。", "资助12.34.5万元。", "资助500万元港币。"):
        assert "funding_amount" not in _by_name(extract_with_rules_v2(schema, text, base)), text
    for text in ("国办发〔26〕1号。", "国办发〔2026〕号。", "第1号公告。"):
        assert "document_number" not in _by_name(extract_with_rules_v2(schema, text, base)), text
    for text in ("联系人：电话。", "联系电话：12345。", "联系邮箱：not-an-email。"):
        assert "contact" not in _by_name(extract_with_rules_v2(schema, text, base)), text

    long_text = ("无关背景段落。" * 800) + "申报截止时间为2026年4月20日，资助500万元，联系人：王工 电话：0571-88886666。"
    long_result = extract_with_rules_v2(schema, long_text, base)
    long_values = _by_name(long_result)
    assert long_values["deadline"].value == "2026-04-20"  # type: ignore[attr-defined]
    assert long_values["funding_amount"].value == "500万元"  # type: ignore[attr-defined]
    assert "0571-88886666" in long_values["contact"].value  # type: ignore[attr-defined]
    for field in long_result.fields:
        start, end = field.evidence_span  # type: ignore[misc]
        assert 0 <= start < end <= len(long_text)
