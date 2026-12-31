"""价值分 v2.1（校准后整体分类 rubric）离线单元测试。"""

from pathlib import Path

import pytest

from app.llm import LLMError
from app.valuation import (
    DIMENSIONS,
    PROMPT_VERSION,
    band_for_score,
    load_value_rubric,
    score_article_value,
)

VOCAB = Path(__file__).resolve().parent.parent / "app" / "vocab"


class FakeSettings:
    def __init__(self, body_chars: int = 4000):
        self.vocab_dir = VOCAB
        self.value_body_chars = body_chars
        self.llm_model = "fake-model"
        self.llm_api_key = "secret-key"
        self.api_key = "inbound-key"


class FakeLLM:
    def __init__(self, payload=None, *, fail=None, available=True):
        self.payload = payload
        self.fail = fail
        self.available = available
        self.calls = []
        self.settings = FakeSettings()

    def chat_json(self, system, user, retries=2):
        self.calls.append((system, user))
        if self.fail is not None:
            raise self.fail
        return dict(self.payload or {})


def _payload(value=90, fit=90, suggested="project_application", reason="具体申报指南", evidence="含申报条件"):
    return {
        "value_score": value,
        "category_fit": fit,
        "suggested_category": suggested,
        "reason": reason,
        "evidence": evidence,
    }


def _score(payload=None, *, category="project_application", title="2026年度项目申报通知", body=None, fit_body_chars=4000, llm=None, **kw):
    body = body if body is not None else ("申报条件、截止时间、材料与渠道明确。" * 30)
    llm = llm or FakeLLM(payload)
    return score_article_value(
        FakeSettings(fit_body_chars), llm, title=title, body=body, category=category,
        category_confidence=0.9, source="省科技厅", published_at="2026-12-01", **kw
    )


def test_rubric_loaded_with_calibrated_bands_and_prompt():
    rubric = load_value_rubric(VOCAB)
    assert rubric["bands"] == {"high": 0.82, "medium": 0.60}
    assert rubric["other_cap"] == 0.30 and rubric["rules_cap"] == 0.65
    assert rubric["prompt_version"] == PROMPT_VERSION == "value-v2.1"
    assert "按当前分类" in rubric["system_prompt"] and "other" in rubric["system_prompt"]
    assert set(rubric["categories"]) >= {"project_application", "other"}
    assert DIMENSIONS == ("specificity", "actionability", "eligibility", "authority", "completeness", "timeliness")


def test_band_thresholds_calibrated():
    rubric = load_value_rubric(VOCAB)
    assert band_for_score(0.82, rubric) == "high"
    assert band_for_score(0.8199, rubric) == "medium"
    assert band_for_score(0.60, rubric) == "medium"
    assert band_for_score(0.5999, rubric) == "low"


def test_llm_holistic_score_and_metadata():
    out = _score(_payload(value=90, fit=87))
    assert out["engine"] == "llm" and out["status"] == "ok"
    assert out["value_score"] == pytest.approx(0.90)
    assert out["value_band"] == "high"
    assert out["category_fit"] == pytest.approx(0.87)
    assert out["dimensions"] == {}
    assert out["evidence"]["scoring_mode"] == "holistic_category_rubric_v2.1"
    assert out["evidence"]["llm_value_score"] == 90
    assert out["model"] == "fake-model" and out["prompt_version"] == "value-v2.1"
    assert out["reason"] == "具体申报指南"


def test_llm_prompt_uses_category_current_rule_and_body_limit():
    llm = FakeLLM(_payload())
    out = _score(_payload(), body="甲" * 200, fit_body_chars=120, llm=llm)
    system, user = llm.calls[0]
    assert "按“当前分类”评估" in system or "按当前分类" in system
    assert "当前分类：project_application" in user
    assert "甲" * 120 in user and "甲" * 121 not in user
    assert out["value_score"] > 0


@pytest.mark.parametrize("payload", [
    {"value_score": None, "category_fit": 90},
    {"value_score": True, "category_fit": 90},
    {"value_score": "abc", "category_fit": 90},
])
def test_invalid_or_missing_value_score_falls_back_to_rules(payload):
    llm = FakeLLM(payload)
    out = _score(llm=llm)
    assert out["engine"] == "rules" and out["status"] == "review"
    assert out["value_score"] <= 0.65
    assert out["value_band"] != "high"
    assert out["evidence"]["rules"]["scoring_mode"] == "rules_fallback"


def test_missing_category_fit_uses_suggested_default_and_reviews_low_fit():
    out = _score({"value_score": 80})
    assert out["engine"] == "llm"
    assert out["category_fit"] == pytest.approx(0.3)
    assert out["status"] == "review"


def test_llm_error_and_unavailable_fall_back_to_rules():
    out = _score(llm=FakeLLM(fail=LLMError("boom")))
    assert out["engine"] == "rules" and out["status"] == "review"
    assert out["value_score"] <= 0.65
    off = FakeLLM(_payload(), available=False)
    out2 = _score(llm=off)
    assert out2["engine"] == "rules" and off.calls == []
    assert "secret-key" not in str(out2["evidence"])


@pytest.mark.parametrize("category", ["other", "", "unknown"])
def test_other_empty_unknown_skip_llm_and_use_deterministic_cap(category):
    llm = FakeLLM(_payload(value=95, fit=98, suggested="other"))
    out = _score(_payload(value=95, fit=98, suggested="other"), category=category, llm=llm)
    assert llm.calls == []
    assert out["engine"] == "deterministic" and out["status"] == "review"
    assert out["value_score"] == pytest.approx(0.30)
    assert out["value_score"] <= 0.30
    assert out["value_band"] == "low"
    ev = out["evidence"]
    assert ev["scoring_mode"] == "other_cap_short_circuit"
    assert ev["rules"]["scoring_mode"] == "rules_fallback"
    assert ev["rules"]["prior"] == pytest.approx(0.12)
    assert ev["category_fit_parts"] == {"llm_fit": 0.5, "category_confidence": 0.9}
    assert out["category_fit"] == pytest.approx(0.75 * 0.9 + 0.25 * 0.5)
    assert ev["gates"]["other_cap_applied"] == 0.30
    assert "suggested_category" not in ev
    assert "suggested_category_review" not in ev["gates"]
    assert "low_category_fit_review" not in ev["gates"]


def test_other_error_page_and_short_body_gates_keep_priority():
    llm = FakeLLM(_payload(value=95))
    err = _score(category="other", title="404 Not Found", body="404 Not Found", llm=llm)
    assert llm.calls == []
    assert err["engine"] == "deterministic" and err["value_score"] == 0.0
    assert err["status"] == "review"
    gates = err["evidence"]["gates"]
    assert gates["error_page_applied"] is True
    assert gates["other_cap_applied"] == 0.30
    short = _score(category="other", body="短正文", llm=llm)
    assert llm.calls == []
    assert short["value_score"] <= 0.35 and short["value_score"] <= 0.30
    assert short["evidence"]["gates"]["too_short_cap"] == 0.35
    assert short["evidence"]["gates"]["other_cap_applied"] == 0.30


def test_rubric_other_cap_controls_deterministic_cap():
    rubric = load_value_rubric(VOCAB)
    rubric["other_cap"] = 0.55
    llm = FakeLLM(_payload(value=95))
    # 命中全部规则信号且有 5 个结构化字段，规则分先被 rules_cap=0.65 截断；
    # 随后应按 rubric 的 other_cap=0.55 而非默认 0.30 封顶。
    body = ("截止 补贴 申报条件 申报材料 通知 " * 60)
    extractions = {f"field{i}": "值" for i in range(5)}
    out = _score(category="other", body=body, extractions=extractions, llm=llm, rubric=rubric)
    assert llm.calls == []
    assert out["engine"] == "deterministic"
    assert out["value_score"] == pytest.approx(0.55)
    assert out["value_band"] == "low"
    assert out["evidence"]["gates"]["other_cap_applied"] == 0.55


def test_error_page_zero_and_short_body_cap():
    err = _score(_payload(), title="404 Not Found", body="404 Not Found")
    assert err["value_score"] == 0.0 and err["status"] == "review"
    short = _score(_payload(), body="短正文")
    assert short["value_score"] <= 0.35 and short["status"] == "review"
    assert short["evidence"]["gates"]["too_short_cap"] == 0.35


def test_low_category_fit_or_suggested_mismatch_marks_review_but_keeps_value():
    low = _score(_payload(value=90, fit=55, suggested="project_application"))
    assert low["status"] == "review" and low["value_score"] == pytest.approx(0.90)
    assert low["category_fit"] == pytest.approx(0.55)
    assert low["evidence"]["gates"]["low_category_fit_review"] is True
    moved = _score(_payload(value=88, fit=92, suggested="talent_application"), category="funding_subsidy")
    assert moved["status"] == "review" and moved["value_score"] == pytest.approx(0.88)
    assert moved["evidence"]["gates"]["suggested_category_review"] == "talent_application"


def test_values_clamped_and_unknown_suggested_ignored():
    high = _score(_payload(value=150, fit=200, suggested="project_application"))
    assert high["value_score"] == 1.0 and high["value_band"] == "high"
    assert high["category_fit"] == 1.0
    low = _score(_payload(value=-5, fit=-10, suggested="project_application"))
    assert low["value_score"] == 0.0 and low["category_fit"] == 0.0
    bad_sug = _score(_payload(value=75, fit=80, suggested="not_a_category"))
    assert bad_sug["evidence"]["suggested_category"] == ""
    assert bad_sug["status"] == "ok"


def test_empty_category_and_unknown_category_become_low_other():
    for category in ("", "unknown"):
        llm = FakeLLM(_payload(value=90, fit=80, suggested="other"))
        out = _score(category=category, llm=llm)
        assert llm.calls == []
        assert out["engine"] == "deterministic"
        assert out["value_score"] == pytest.approx(0.30) and out["value_band"] == "low"
        assert out["status"] == "review"
        assert out["evidence"]["scoring_mode"] == "other_cap_short_circuit"
