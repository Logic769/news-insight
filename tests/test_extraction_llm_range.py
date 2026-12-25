"""LLM 抽取的日期区间守卫。

政府公告的填报时间几乎总是「开始至结束」，而模型习惯把区间起点当成截止日
（实测科技部公告「网络填报时间：2025年11月25日17:00至2025年12月1日9:00」
模型返回 2025-11-25）。这里用桩模型固定复现该错误，确保代码层强制取右端。
"""

import datetime as dt

from app.extraction import ExtractSchema, extract_with_llm


class _StubLLM:
    """最小 chat_json 桩：直接返回预设的 fields。"""

    def __init__(self, fields: dict):
        self._fields = fields

    def chat_json(self, system: str, user: str) -> dict:
        return {"fields": self._fields}


def _schema() -> ExtractSchema:
    return ExtractSchema(
        schema_id="project_application",
        name="项目申报",
        trigger_tags=("project_application",),
        fields=(
            {"name": "deadline", "type": "date", "description": "截止日期"},
            {"name": "deadline_raw", "type": "string", "description": "原文表述"},
        ),
    )


def test_llm_range_start_is_replaced_by_right_end():
    raw = "网络填报时间：2025年11月25日17:00至2025年12月1日9:00"
    body = "请按通知填报。" + raw + "，逾期不予受理。"
    llm = _StubLLM(
        {"deadline": {"value": "2025-11-25", "raw_text": raw, "confidence": 0.9}}
    )
    result = extract_with_llm(
        llm,
        _schema(),
        title="关于填报储备项目正式申报书的通知",
        body=body,
        base=dt.date(2025, 11, 25),
        body_chars=6000,
    )
    values = {f.name: f for f in result.fields}
    assert values["deadline"].value == "2025-12-01"
    # 值被代码从模型给的起点改写成右端：必须降级为待人工确认，不能 verified=True。
    assert values["deadline"].confidence == 0.5
    assert values["deadline"].verified is False


def test_llm_single_date_is_kept():
    raw = "申报截止时间为2026年4月20日"
    llm = _StubLLM(
        {"deadline": {"value": "2026-04-20", "raw_text": raw, "confidence": 0.9}}
    )
    result = extract_with_llm(
        llm,
        _schema(),
        title="申报通知",
        body=raw + "，逾期不予受理。",
        base=dt.date(2026, 3, 5),
        body_chars=6000,
    )
    values = {f.name: f for f in result.fields}
    assert values["deadline"].value == "2026-04-20"


def test_llm_range_right_end_without_year_prefix():
    raw = "网上填报时间：2023年9月12日08:00至10月12日16:00。"
    llm = _StubLLM(
        {"deadline": {"value": "2023-09-12", "raw_text": raw, "confidence": 0.9}}
    )
    result = extract_with_llm(
        llm,
        _schema(),
        title="申报通知",
        body=raw + "逾期不再受理。",
        base=dt.date(2023, 9, 12),
        body_chars=6000,
    )
    values = {f.name: f for f in result.fields}
    assert values["deadline"].value == "2023-10-12"


def test_llm_range_right_end_day_only():
    """「11月25日至30日」：右端只写「日」，必须借用左端的年月。"""
    raw = "申报时间：2025年11月25日至30日。"
    llm = _StubLLM(
        {"deadline": {"value": "2025-11-25", "raw_text": raw, "confidence": 0.9}}
    )
    result = extract_with_llm(
        llm,
        _schema(),
        title="申报通知",
        body=raw + "逾期不再受理。",
        base=dt.date(2025, 11, 20),
        body_chars=6000,
    )
    values = {f.name: f for f in result.fields}
    assert values["deadline"].value == "2025-11-30"


def test_llm_range_without_base_skips_day_only():
    """没有发布时间基准时，「11月25日至30日」无法确定年份：宁可不要字段。"""
    raw = "申报时间：11月25日至30日。"
    llm = _StubLLM(
        {"deadline": {"value": "2025-11-25", "raw_text": raw, "confidence": 0.9}}
    )
    result = extract_with_llm(
        llm,
        _schema(),
        title="申报通知",
        body=raw + "逾期不再受理。",
        base=None,
        body_chars=6000,
    )
    assert all(f.name != "deadline" for f in result.fields)


def test_llm_range_without_base_keeps_full_year_right_end():
    """右端带完整年份时不依赖 base，base=None 也要用右端。"""
    raw = "填报时间：2025年11月25日至2025年12月1日。"
    llm = _StubLLM(
        {"deadline": {"value": "2025-11-25", "raw_text": raw, "confidence": 0.9}}
    )
    result = extract_with_llm(
        llm,
        _schema(),
        title="申报通知",
        body=raw + "逾期不再受理。",
        base=None,
        body_chars=6000,
    )
    values = {f.name: f for f in result.fields}
    assert values["deadline"].value == "2025-12-01"


def test_llm_multiple_ranges_takes_last():
    """raw_text 同时含培训与申报两个区间：取最后一个（公告把申报写在最后）。"""
    raw = "培训时间 9月1日至9月5日，申报时间 11月25日至12月1日。"
    llm = _StubLLM(
        {"deadline": {"value": "2025-09-01", "raw_text": raw, "confidence": 0.9}}
    )
    result = extract_with_llm(
        llm,
        _schema(),
        title="申报通知",
        body=raw,
        base=dt.date(2025, 8, 20),
        body_chars=6000,
    )
    values = {f.name: f for f in result.fields}
    assert values["deadline"].value == "2025-12-01"


def test_llm_deadline_range_wins_over_earlier_range():
    """前缀带「截止」的区间优先于文本里更早的普通区间。"""
    raw = "培训时间 9月1日至9月5日，截止时间 11月25日至12月1日。"
    llm = _StubLLM(
        {"deadline": {"value": "2025-09-01", "raw_text": raw, "confidence": 0.9}}
    )
    result = extract_with_llm(
        llm,
        _schema(),
        title="申报通知",
        body=raw,
        base=dt.date(2025, 8, 20),
        body_chars=6000,
    )
    values = {f.name: f for f in result.fields}
    assert values["deadline"].value == "2025-12-01"


def test_llm_unrelated_earlier_range_does_not_override_single_deadline():
    """B1 回归：早期报名区间 + 截止只写单个日期，不能取报名区间的右端。"""
    raw = "报名时间2026年3月1日至3月5日，申报截止2026年4月20日"
    llm = _StubLLM(
        {"deadline": {"value": "2026-04-20", "raw_text": raw, "confidence": 0.9}}
    )
    result = extract_with_llm(
        llm,
        _schema(),
        title="申报通知",
        body=raw + "，逾期不予受理。",
        base=dt.date(2026, 3, 10),
        body_chars=6000,
    )
    values = {f.name: f for f in result.fields}
    assert values["deadline"].value == "2026-04-20"
    # 模型值本来就对，代码不需要改写，可保持高置信
    assert values["deadline"].confidence == 0.9
    assert values["deadline"].verified is True


def test_llm_training_range_plus_single_deadline_prefers_deadline():
    """培训区间 + 截止单日期：即使模型取错，也不能被无关区间覆盖。"""
    raw = "培训时间 2026年3月2日至3月4日；截止日期为2026年4月20日。"
    llm = _StubLLM(
        {"deadline": {"value": "2026-03-02", "raw_text": raw, "confidence": 0.9}}
    )
    result = extract_with_llm(
        llm,
        _schema(),
        title="申报通知",
        body=raw,
        base=dt.date(2026, 3, 1),
        body_chars=6000,
    )
    values = {f.name: f for f in result.fields}
    assert values["deadline"].value == "2026-04-20"
    assert values["deadline"].confidence == 0.5
    assert values["deadline"].verified is False


def test_range_regex_ignores_phone_and_clock():
    """电话与「8:00-17:00」不能被当成日期区间。"""
    from app.extraction import _pick_range

    assert _pick_range("联系人 0571-88886666") is None
    assert _pick_range("每天 8:00-17:00 开放") is None


def test_deadline_prefix_does_not_cross_comma_into_evaluation_range():
    """「截止」后没有日期、下一句是评审区间时，不能把评审区间当截止区间。"""
    from app.extraction import _pick_range

    assert _pick_range("截止后不再受理，评审时间2026年3月1日至2026年3月5日") is None


def test_deadline_hint_blocks_unrelated_application_range():
    """截止日期另行通知时，不能拿申报区间顶替截止日期。"""
    from app.extraction import _pick_range

    assert _pick_range("截止时间另行通知，申报时间2026年3月1日至3月5日") is None


# ---- 延期/延长类公告：由 A 延长至 B，截止日取延长后的 B ----------------------

_EXT_RAW = "课题申报截止时间将由2026年12月20日（24:00）延长至2027年1月8日（17:00）"


def test_llm_extension_takes_extended_date_when_model_picks_original():
    """实测缺陷复现：模型把延期公告的起始日期 A 当成截止日，代码必须改取 B。"""
    llm = _StubLLM(
        {"deadline": {"value": "2026-12-20", "raw_text": _EXT_RAW, "confidence": 0.9}}
    )
    result = extract_with_llm(
        llm,
        _schema(),
        title="关于申报截止日期延期的通知",
        body="现将有关事项通知如下：" + _EXT_RAW + "。逾期不予受理。",
        base=dt.date(2026, 12, 18),
        body_chars=6000,
    )
    values = {f.name: f for f in result.fields}
    assert values["deadline"].value == "2027-01-08"
    # 代码改写了模型给的值：降级为待人工确认
    assert values["deadline"].confidence == 0.5
    assert values["deadline"].verified is False


def test_llm_extension_keeps_model_value_when_model_picks_extended():
    llm = _StubLLM(
        {"deadline": {"value": "2027-01-08", "raw_text": _EXT_RAW, "confidence": 0.9}}
    )
    result = extract_with_llm(
        llm,
        _schema(),
        title="延期通知",
        body=_EXT_RAW + "。",
        base=dt.date(2026, 12, 18),
        body_chars=6000,
    )
    values = {f.name: f for f in result.fields}
    assert values["deadline"].value == "2027-01-08"
    assert values["deadline"].confidence == 0.9
    assert values["deadline"].verified is True


def test_llm_extension_raw_text_only_phrase():
    """模型只摘出「延长至 B」片段（实测 deadline_raw 的写法）也要取 B。"""
    raw = "延长至2027年1月8日（17:00）"
    llm = _StubLLM(
        {"deadline": {"value": "2026-12-20", "raw_text": raw, "confidence": 0.9}}
    )
    result = extract_with_llm(
        llm,
        _schema(),
        title="延期通知",
        body=_EXT_RAW + "。",
        base=dt.date(2026, 12, 18),
        body_chars=6000,
    )
    values = {f.name: f for f in result.fields}
    assert values["deadline"].value == "2027-01-08"


def test_llm_extension_after_comma_uses_new_deadline():
    raw = "原定截止时间为2026年12月20日，现延长至2027年1月8日"
    llm = _StubLLM(
        {"deadline": {"value": "2026-12-20", "raw_text": raw, "confidence": 0.9}}
    )
    result = extract_with_llm(
        llm, _schema(), "延期通知", raw + "。", base=dt.date(2026, 12, 18), body_chars=6000
    )
    values = {f.name: f for f in result.fields}
    assert values["deadline"].value == "2027-01-08"


def test_llm_extension_yearless_right_end_uses_left_year():
    """模型正确给出跨年后的日期时，代码不能按 base 年份把它改错。"""
    raw = "截止时间由2026年12月20日延长至1月8日"
    llm = _StubLLM(
        {"deadline": {"value": "2027-01-08", "raw_text": raw, "confidence": 0.9}}
    )
    result = extract_with_llm(
        llm, _schema(), "延期通知", raw + "。", base=dt.date(2026, 3, 1), body_chars=6000
    )
    values = {f.name: f for f in result.fields}
    assert values["deadline"].value == "2027-01-08"


def test_llm_extension_across_sentence_takes_extended_date():
    raw = "原定截止时间为2026年12月20日。现延长至2027年1月8日"
    llm = _StubLLM(
        {"deadline": {"value": "2026-12-20", "raw_text": raw, "confidence": 0.9}}
    )
    result = extract_with_llm(
        llm, _schema(), "延期通知", raw + "。", base=dt.date(2026, 12, 18), body_chars=6000
    )
    values = {f.name: f for f in result.fields}
    assert values["deadline"].value == "2027-01-08"
    assert values["deadline"].confidence == 0.5


def test_llm_extension_does_not_steal_deadline_for_review_activity():
    """评审时间延长不是截止延长：截止日仍取原文的截止日期，不能被延长分支带走。"""
    raw = "原定截止时间为2026年12月20日，评审时间延长至2027年1月8日"
    llm = _StubLLM(
        {"deadline": {"value": "2027-01-08", "raw_text": raw, "confidence": 0.9}}
    )
    result = extract_with_llm(
        llm, _schema(), "通知", raw + "。", base=dt.date(2026, 12, 1), body_chars=6000
    )
    values = {f.name: f for f in result.fields}
    assert values["deadline"].value == "2026-12-20"
    assert values["deadline"].verified is False
