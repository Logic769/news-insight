"""WP7: deterministic HTML/text normalization, per-stage input budgets and traceable segments."""

from __future__ import annotations

from dataclasses import replace
from types import SimpleNamespace

from app import input_budget
from app.relevance import score_relevance
from app.settings import load_settings
from app.valuation import score_article_value


class FakeLLM:
    def __init__(self, payload=None):
        self.available = True
        self.payload = payload or {}
        self.calls = []

    def chat_json(self, system, user, *, retries: int = 2):
        self.calls.append((system, user, retries))
        return self.payload


def _settings(tmp_path=None, **overrides):
    base = dict(
        input_budget_mode="segmented",
        news_source_mode="demo",
        llm_api_key="",
        api_key="",
        require_auth=False,
        admin_password="",
        embedding_dim=4,
    )
    if tmp_path is not None:
        base["data_dir"] = tmp_path
    base.update(overrides)
    return replace(load_settings(), **base)


def test_normalize_html_drops_navigation_footer_and_duplicates_without_mutating_source():
    html = """
    <html><head><script>alert('x')</script><style>.x{color:red}</style></head>
    <body>
      <header><nav><a href="/">首页</a><a href="/news">新闻</a></nav></header>
      <div class="breadcrumb">当前位置：首页 &gt; 通知</div>
      <main>
        <article>
          <h1>关于2026年度人工智能专项申报的通知</h1>
          <p>申报条件：企业须具备独立法人资格。</p>
          <p>截止时间为2026年12月31日。</p>
        </article>
      </main>
      <footer><p>版权所有：示例站</p><p>重复页脚行 重复页脚行</p><p>重复页脚行 重复页脚行</p></footer>
      <div class="share">分享到：微信 微博</div>
    </body></html>
    """
    out = input_budget.normalize_html(html)
    assert "关于2026年度人工智能专项申报的通知" in out
    assert "申报条件：企业须具备独立法人资格。" in out
    assert "截止时间为2026年12月31日。" in out
    assert "首页" not in out and "新闻" not in out
    assert "分享到" not in out and "版权所有" not in out
    assert out.count("重复页脚行 重复页脚行") <= 1
    assert "alert(" not in out and "color:red" not in out
    # Deterministic and malformed input tolerated.
    assert out == input_budget.normalize_html(html)
    malformed = "<div><p>未闭合段落 <b>加粗<span>内容"
    assert "未闭合段落" in input_budget.normalize_html(malformed)
    assert input_budget.normalize_html("") == ""
    assert input_budget.normalize_html(None) == ""
    assert input_budget.normalize_html(b"<p>bytes \xe4\xb8\xad\xe6\x96\x87</p>") == "bytes 中文"
    titled = input_budget.normalize_html("<p>只有正文段落</p>", title="只有标题")
    assert titled.startswith("只有标题") and "只有正文段落" in titled


def test_normalize_plain_text_drops_boilerplate_and_preserves_paragraph_order():
    raw = "第一段政策正文。\n\n第二段申报条件。\n版权所有：示例站\n责任编辑：张三\n重复的页脚说明行\n重复的页脚说明行\n"
    out = input_budget.normalize_plain_text(raw)
    assert "第一段政策正文。" in out and "第二段申报条件。" in out
    assert out.index("第一段") < out.index("第二段")
    assert "版权所有" not in out and "责任编辑" not in out
    assert out.count("重复的页脚说明行") == 1
    assert input_budget.normalize_plain_text(None) == ""
    assert input_budget.normalize_plain_text(b"plain bytes") == "plain bytes"
    assert input_budget.normalize_plain_text("") == ""


def test_normalize_text_modes_and_auto_prefers_meaningful_html():
    body = "正文第一段。\n正文第二段。"
    html = "<article><h1>标题</h1><nav>导航</nav><p>HTML正文段落，足够长以作为有效正文内容用于测试自动模式。</p></article>"
    assert input_budget.normalize_text(body, mode="off") == body
    text_mode = input_budget.normalize_text(body + "\n版权所有：站", mode="text")
    assert "版权所有" not in text_mode and "正文第一段" in text_mode
    html_mode = input_budget.normalize_text(body, mode="html", body_html=html)
    assert "HTML正文段落" in html_mode and "导航" not in html_mode and "标题" in html_mode
    auto_html = input_budget.normalize_text("", mode="auto", body_html=html)
    assert "HTML正文段落" in auto_html
    auto_plain = input_budget.normalize_text(body, mode="auto", body_html="")
    assert "正文第一段" in auto_plain
    # Unknown mode safely falls back to off.
    assert input_budget.normalize_text(body, mode="bogus") == body


def test_stage_budget_defaults_never_shrink_existing_limits_and_overrides_work(tmp_path):
    # Default configuration stays legacy-compatible; segmented is opt-in.
    assert load_settings().input_budget_mode == "legacy"
    settings = _settings(tmp_path)
    assert input_budget.stage_char_limit("classify", settings) == settings.tag_body_chars
    assert input_budget.stage_char_limit("tags", settings) == settings.tag_body_chars
    assert input_budget.stage_char_limit("relevance", settings) == settings.relevance_body_chars
    assert input_budget.stage_char_limit("extract", settings) == settings.extract_body_chars
    assert input_budget.stage_char_limit("value", settings) == settings.value_body_chars
    assert input_budget.stage_char_limit("embedding", settings) == settings.embed_max_chars
    budget = input_budget.stage_budget("extract", settings)
    assert budget["chars"] == settings.extract_body_chars
    assert budget["tokens"] == input_budget.estimate_tokens(settings.extract_body_chars)
    assert budget["effective_chars"] == settings.extract_body_chars
    overridden = replace(
        settings,
        stage_budget_extract_chars=9000,
        stage_budget_extract_tokens=100,
    )
    b2 = input_budget.stage_budget("extract", overridden)
    assert b2["chars"] == 9000 and b2["tokens"] == 100 and b2["effective_chars"] == 200
    # Invalid/negative override falls back to the existing limit (never shrinks by accident).
    bad = replace(settings, stage_budget_tag_chars=-1, tag_body_chars=1500)
    assert input_budget.stage_char_limit("tag", bad) == 1500
    assert input_budget.effective_embed_chars(replace(settings, stage_budget_embedding_chars=800)) == 800


def test_prepare_stage_input_verbatim_boundaries_and_legacy_slicing(tmp_path):
    settings = _settings(tmp_path)
    limit = input_budget.stage_char_limit("tags", settings)
    short = "甲" * 20
    out = input_budget.prepare_stage_input(settings, "tags", title="标题", body=short)
    assert out.text == short and out.method == "verbatim" and not out.truncated
    exact = "乙" * limit
    out_exact = input_budget.prepare_stage_input(settings, "tags", title="标题", body=exact)
    assert out_exact.text == exact and out_exact.method == "verbatim" and len(out_exact.text) == limit
    long_text = "丙" * (limit + 100)
    legacy = replace(settings, input_budget_mode="legacy")
    out_legacy = input_budget.prepare_stage_input(legacy, "tags", title="标题", body=long_text)
    assert out_legacy.method == "legacy_slice" and out_legacy.truncated
    assert out_legacy.text == long_text[:limit]
    segmented = input_budget.prepare_stage_input(settings, "tags", title="标题", body=long_text)
    assert segmented.method == "segmented" and segmented.truncated
    assert len(segmented.text) <= limit
    # Empty / whitespace / malformed inputs and tiny budgets never raise.
    for body in ("", "   ", None, "\x00\uffff", "a" * 5):
        got = input_budget.prepare_stage_input(settings, "relevance", title="", body=body)
        assert isinstance(got.text, str)
    tiny = replace(settings, stage_budget_tag_chars=10)
    tiny_out = input_budget.prepare_stage_input(tiny, "tags", title="标题", body="丁" * 500)
    assert len(tiny_out.text) <= 10
    empty_html = input_budget.prepare_stage_input(
        settings, "tags", title="标题", body="", body_html="<div><nav>导航</nav></div>"
    )
    assert isinstance(empty_html.text, str)


def test_long_document_segments_are_traceable_and_keep_tail_and_key_facts(tmp_path):
    settings = _settings(tmp_path)
    limit = input_budget.stage_char_limit("relevance", settings)
    middle_gap = "无关填充内容。" * ((limit // 7) + 50)
    tail_fact = "最终截止时间为2026年12月31日，联系电话010-88886666，资助金额500万元。"
    head_fact = "本通知面向人工智能企业，申报条件明确。"
    body = head_fact + "\n" + middle_gap + "\n" + tail_fact
    assert len(body) > limit
    out = input_budget.prepare_stage_input(settings, "relevance", title="申报通知", body=body)
    assert out.method == "segmented" and out.truncated
    assert len(out.text) <= out.budget_chars == limit
    assert "[段" in out.text and "原文" in out.text
    assert "截止时间" in out.text and "联系电话" in out.text
    assert out.selected_segments
    # Every marker's span points to real source characters (traceable).
    import re

    for match in re.finditer(r"\[段(\d+)/(\d+) 原文(\d+)-(\d+)\] ", out.text):
        start, end = int(match.group(3)), int(match.group(4))
        assert 0 <= start < end <= len(body)
        assert body[start:end].strip() != ""
    meta = out.as_meta()
    assert "text" not in meta and body not in str(meta)
    assert meta["budget_chars"] == limit and meta["truncated"] is True
    assert len(meta["segments"]) >= 2
    # Deterministic.
    again = input_budget.prepare_stage_input(settings, "relevance", title="申报通知", body=body)
    assert again.text == out.text and again.selected_segments == out.selected_segments


def test_llm_prompts_use_segmented_budget_and_legacy_mode_stays_compatible(tmp_path):
    settings = _settings(tmp_path, input_budget_mode="segmented")
    limit = settings.relevance_body_chars
    head = "本文介绍人工智能项目申报背景。" * 5
    tail = "最终截止时间为2026年12月31日，联系人张三，电话010-88886666。"
    body = head + "无关内容。" * (limit // 5 + 20) + tail
    llm = FakeLLM({"score": 88, "reason": "具体"})
    hit = score_relevance(settings, llm, title="申报通知", body=body, category="project_application")
    assert hit.engine == "llm"
    _, user, _ = llm.calls[0]
    assert "[段" in user and "截止时间" in user and "电话010-88886666" in user
    assert len(user.split("文章正文（", 1)[1]) < len(body)
    # Legacy mode reproduces the old head slice exactly (no markers / no tail fact).
    legacy_settings = replace(settings, input_budget_mode="legacy")
    llm2 = FakeLLM({"score": 77, "reason": "旧口径"})
    score_relevance(legacy_settings, llm2, title="申报通知", body=body, category="project_application")
    _, user2, _ = llm2.calls[0]
    assert "[段" not in user2 and "截止时间" not in user2
    assert body[:limit] in user2
    # Valuation prompt gets the same traceable budget in segmented mode.
    llm3 = FakeLLM({
        "value_score": 80, "category_fit": 85, "suggested_category": "project_application",
        "reason": "ok", "evidence": "ok",
    })
    score_article_value(
        settings, llm3, title="申报通知", body=body, category="project_application",
        category_confidence=0.9, source="s", published_at="2026-12-01",
    )
    _, value_user, _ = llm3.calls[0]
    assert "[段" in value_user and "截止时间" in value_user
    # Existing fake-settings behavior (no new attrs) remains legacy-compatible.
    fake = SimpleNamespace(value_body_chars=120)
    llm4 = FakeLLM({
        "value_score": 80, "category_fit": 85, "suggested_category": "project_application",
        "reason": "ok", "evidence": "ok",
    })
    score_article_value(
        fake, llm4, title="t", body="甲" * 200, category="project_application",
        category_confidence=0.9, source="s", published_at="2026-12-01",
    )
    _, fake_user, _ = llm4.calls[0]
    assert "甲" * 120 in fake_user and "甲" * 121 not in fake_user


class _NoLLM:
    available = False

    def chat_json(self, system, user, *, retries: int = 2):
        raise AssertionError("LLM must not be called")


def test_extraction_default_legacy_keeps_full_body_for_rules(tmp_path):
    from app.stage_executors import ArticleInput, execute_stage

    settings = replace(_settings(tmp_path), input_budget_mode="legacy", input_normalize_mode="off")
    filler = "这是用于填充的申报背景材料说明，不包含关键字段。" * 260
    tail = "申报截止时间为2026年12月31日，资助经费500万元，联系人：王工 电话：010-88886666。"
    body = filler + tail
    assert len(body) > 6000
    # Helper returns full body in legacy default (no pre-truncation).
    assert input_budget.body_for_extract(settings, title="申报通知", body=body) == body
    assert len(input_budget.body_for_extract(settings, title="申报通知", body=body)) > 6000
    inp = ArticleInput(
        namespace="news", article_id="long-1", content_hash="sha256:" + "a" * 64,
        hash_version="news-analysis-input-v1", source="src", url="https://example.com/long",
        title="2026年度人工智能专项项目申报通知", body=body, body_html="<p>正文</p>",
        published_at="2026-12-01 09:00:00", published_at_utc="2026-12-01 01:00:00",
        timezone="Asia/Shanghai", content_length=len(body), source_updated_at=None,
    )
    prior = {
        "classify": {"category": "project_application"},
        "tags": {"hits": [{"tag": "project_application", "confidence": 0.9,
                            "evidence": "申报", "engine": "rules"}]},
    }
    result = execute_stage(
        "extract", settings=settings, llm=_NoLLM(), input_row=inp, prior_results=prior,
    )
    fields = {
        f["name"]: f["value"]
        for item in (result.result or {}).get("results", [])
        for f in item.get("fields", [])
        if f.get("value") not in (None, "", [], {})
    }
    assert "deadline" in fields and "contact" in fields and "funding_amount" in fields, fields
    assert fields.get("deadline") in ("2026-12-31", "2026-12-30")
    # Explicit segmented budget also keeps necessary tail segment visible to rules.
    seg = replace(settings, input_budget_mode="segmented")
    seg_body = input_budget.body_for_extract(seg, title="申报通知", body=body)
    assert "[段" in seg_body and "截止时间" in seg_body and len(seg_body) <= settings.extract_body_chars
    result_seg = execute_stage(
        "extract", settings=seg, llm=_NoLLM(), input_row=inp, prior_results=prior,
    )
    seg_fields = {
        f["name"]: f["value"]
        for item in (result_seg.result or {}).get("results", [])
        for f in item.get("fields", [])
        if f.get("value") not in (None, "", [], {})
    }
    assert "deadline" in seg_fields, seg_fields
    # M1r: explicit extract budget under default legacy must also preserve tail
    # facts via traceable segmentation (not blind head truncation).
    for label, override, expected_limit in (
        ("chars", {"stage_budget_extract_chars": 2000}, 2000),
        ("tokens", {"stage_budget_extract_tokens": 500}, 1000),
    ):
        budgeted = replace(settings, **override)
        assert budgeted.input_budget_mode == "legacy"
        explicit_body = input_budget.body_for_extract(budgeted, title="申报通知", body=body)
        assert "[段" in explicit_body and "截止时间" in explicit_body, label
        assert "电话：010-88886666" in explicit_body, label
        assert len(explicit_body) <= expected_limit, label
        result_explicit = execute_stage(
            "extract", settings=budgeted, llm=_NoLLM(), input_row=inp, prior_results=prior,
        )
        explicit_fields = {
            f["name"]: f["value"]
            for item in (result_explicit.result or {}).get("results", [])
            for f in item.get("fields", [])
            if f.get("value") not in (None, "", [], {})
        }
        assert {"deadline", "contact", "funding_amount"} <= set(explicit_fields), (
            label, explicit_fields
        )


def test_normalize_mode_is_independent_of_legacy_budget(tmp_path):
    body = ("第一段正文内容。" * 100) + "\n版权所有：示例门户网站\n" + ("最后一段正文内容。" * 100)
    off_settings = replace(_settings(tmp_path), input_budget_mode="legacy", input_normalize_mode="off")
    out_off = input_budget.prepare_stage_input(off_settings, "tags", title="标题", body=body)
    assert out_off.normalized is False and out_off.normalization_mode == "off"
    assert out_off.text == body[:out_off.budget_chars]
    assert out_off.method in ("legacy_slice", "verbatim")
    text_settings = replace(_settings(tmp_path), input_budget_mode="legacy", input_normalize_mode="text")
    out_text = input_budget.prepare_stage_input(text_settings, "tags", title="标题", body=body)
    assert out_text.normalized is True and out_text.normalization_mode == "text"
    assert "版权所有" not in out_text.text and "第一段正文内容" in out_text.text
    assert len(out_text.text) <= out_text.budget_chars
    html = "<html><nav>导航菜单</nav><main><p>" + ("真实正文段落。" * 100) + "</p></main><footer>页脚</footer></html>"
    html_settings = replace(_settings(tmp_path), input_budget_mode="legacy", input_normalize_mode="html")
    out_html = input_budget.prepare_stage_input(html_settings, "tags", title="标题", body="", body_html=html)
    assert out_html.normalized is True and "导航菜单" not in out_html.text and "页脚" not in out_html.text
    assert "真实正文段落" in out_html.text
    auto_settings = replace(_settings(tmp_path), input_budget_mode="legacy", input_normalize_mode="auto")
    out_auto = input_budget.prepare_stage_input(auto_settings, "tags", title="标题", body=body, body_html=html)
    assert out_auto.normalized is True and "真实正文段落" in out_auto.text
    # Normalization also works when segmented mode is enabled.
    seg_settings = replace(_settings(tmp_path), input_budget_mode="segmented", input_normalize_mode="text")
    out_seg = input_budget.prepare_stage_input(seg_settings, "tags", title="标题", body=body)
    assert out_seg.normalized is True and "版权所有" not in out_seg.text


def test_embedding_token_budget_is_applied_to_actual_runtime_input(tmp_path):
    from app.stage_executors import ArticleInput, execute_stage

    settings = replace(_settings(tmp_path), stage_budget_embedding_tokens=50)
    assert input_budget.stage_budget("embedding", settings)["effective_chars"] == 100
    assert input_budget.effective_embed_chars(settings) == 100

    class CaptureRuntime:
        available = True

        def __init__(self):
            self.texts = []
            self.calls = 0

        def embed_texts(self, texts):
            self.calls += 1
            self.texts.extend(texts)
            return [[1.0, 0.0, 0.0, 0.0] for _ in texts]

    body = "正" * 480
    inp = ArticleInput(
        namespace="news", article_id="emb-1", content_hash="sha256:" + "b" * 64,
        hash_version="news-analysis-input-v1", source="src", url="https://example.com/e",
        title="标题", body=body, body_html="<p>正文</p>",
        published_at="2026-12-01 09:00:00", published_at_utc="2026-12-01 01:00:00",
        timezone="Asia/Shanghai", content_length=len(body), source_updated_at=None,
    )
    rt = CaptureRuntime()
    out = execute_stage("embedding", settings=settings, llm=_NoLLM(), input_row=inp, runtime=rt)
    assert rt.calls == 1 and rt.texts
    from app import db as db_mod

    assert rt.texts[0] == db_mod.article_embed_text("标题", body, max_chars=100)
    assert len(rt.texts[0]) == len("标题") + 1 + 100  # title + newline + at most 100 body chars
    assert rt.texts[0].endswith("正" * 100) and "正" * 101 not in rt.texts[0]
    assert out.result is not None and out.result["text_hash"] == db_mod.embedding_text_hash(rt.texts[0])



def test_segmented_and_normalized_extraction_spans_map_to_original_body(tmp_path):
    import re

    from app import db
    from app.stage_executors import ArticleInput, execute_stage

    settings_base = _settings(tmp_path, stage_queue_mode="off")
    db.init_db(settings_base.db_path)

    def _run_extract(settings, body, raw_text, body_html=None):
        payload = {
            "fields": {
                "deadline": {
                    "value": "2026-12-31",
                    "raw_text": raw_text,
                    "confidence": 0.9,
                }
            }
        }
        inp = ArticleInput(
            namespace="news", article_id="span-1",
            content_hash="sha256:" + "a" * 64,
            hash_version="news-analysis-input-v1", source="src",
            url="https://example.com/span", title="2026年度人工智能专项申报通知",
            body=body, body_html=body_html,
            published_at="2026-12-01 09:00:00",
            published_at_utc="2026-12-01 01:00:00",
            timezone="Asia/Shanghai", content_length=len(body),
            source_updated_at=None,
        )
        prior = {
            "classify": {"category": "project_application"},
            "tags": {"hits": [{
                "tag": "project_application", "confidence": 0.9,
                "evidence": "申报", "engine": "llm",
            }]},
        }
        result = execute_stage(
            "extract", settings=settings, llm=FakeLLM(payload),
            input_row=inp, prior_results=prior,
        )
        fields = {
            f["name"]: f
            for item in (result.result or {}).get("results", [])
            for f in item.get("fields", [])
        }
        return fields["deadline"]

    fact = "申报截止时间为2026年12月31日"
    filler = "这是用于填充的申报背景材料说明，不包含关键字段。" * 260
    long_body = filler + "\n" + fact
    assert len(long_body) > 6000
    # 1) segmented/off: markers change offsets, but span maps back to original body.
    seg = replace(
        settings_base, input_budget_mode="segmented", input_normalize_mode="off",
    )
    seg_field = _run_extract(seg, long_body, fact, body_html="<p>正文</p>")
    span = seg_field["evidence_span"]
    assert seg_field["evidence_span_space"] == "original"
    assert long_body[span["start"]:span["end"]] == fact
    assert seg_field["verified"] is True
    prepared = input_budget.prepare_stage_input(seg, "relevance", title="t", body=long_body)
    tail_idx = prepared.text.find(fact)
    assert tail_idx >= 0
    mapped = prepared.map_span(tail_idx, tail_idx + len(fact))
    assert mapped is not None and long_body[mapped[0]:mapped[1]] == fact
    # 2) normalize=text: removed boilerplate shifts offsets; span maps to original.
    shifted_body = ("正文第一段。" * 20) + "\n版权所有：示例门户网站\n" + fact
    norm_text = replace(
        settings_base, input_budget_mode="legacy", input_normalize_mode="text",
    )
    norm_field = _run_extract(norm_text, shifted_body, fact)
    span_t = norm_field["evidence_span"]
    assert norm_field["evidence_span_space"] == "original"
    assert shifted_body[span_t["start"]:span_t["end"]] == fact
    assert span_t["start"] >= len("正文第一段。" * 20)
    # 3) normalize=auto/html with body present: fallback finds original span.
    auto = replace(
        settings_base, input_budget_mode="legacy", input_normalize_mode="auto",
    )
    html = "<article><h1>标题</h1><p>" + ("正文内容。" * 30) + fact + "</p></article>"
    auto_field = _run_extract(auto, shifted_body, fact, body_html=html)
    span_a = auto_field["evidence_span"]
    assert auto_field["evidence_span_space"] == "original"
    assert shifted_body[span_a["start"]:span_a["end"]] == fact
    # 4) html-only evidence absent from original plain body must not claim an
    # original span: explicit unavailable marker instead of fake coordinates.
    html_only_body = "原始正文里没有那句话。"
    html_only_html = "<article><p>" + fact + "。</p></article>"
    html_only = replace(
        settings_base, input_budget_mode="legacy", input_normalize_mode="html",
    )
    only_field = _run_extract(html_only, html_only_body, fact, body_html=html_only_html)
    assert "evidence_span" not in only_field
    assert only_field["evidence_span_space"] == "unavailable"
    assert only_field["verified"] is False
    # 5) tiny budget crop: every marker's declared original range matches the
    # characters actually included (never inflated range).
    tiny_settings = SimpleNamespace(
        input_budget_mode="segmented", input_normalize_mode="off",
        relevance_body_chars=100, extract_body_chars=6000, value_body_chars=4000,
        tag_body_chars=1200, embed_max_chars=500,
        stage_budget_relevance_chars=0, stage_budget_relevance_tokens=0,
        stage_budget_extract_chars=0, stage_budget_extract_tokens=0,
        stage_budget_value_chars=0, stage_budget_value_tokens=0,
        stage_budget_tag_chars=0, stage_budget_tag_tokens=0,
        stage_budget_embedding_chars=0, stage_budget_embedding_tokens=0,
    )
    tiny_head = "本通知面向人工智能企业申报条件明确" * 5
    tiny_body = tiny_head + "\n" + ("无关填充内容。" * 800) + "\n" + fact
    tiny_out = input_budget.prepare_stage_input(
        tiny_settings, "relevance", title="t", body=tiny_body
    )
    assert len(tiny_out.text) <= 100
    lines = [ln for ln in tiny_out.text.split("\n") if ln]
    assert lines
    for line in lines:
        m = re.match(r"\[段(\d+)/(\d+) 原文(\d+)-(\d+)\] (.*)$", line, re.S)
        assert m, line[:40]
        start, end, content = int(m.group(3)), int(m.group(4)), m.group(5)
        assert end - start == len(content)
        assert tiny_body[start:end] == content
    assert any(
        int(m.group(4)) - int(m.group(3)) < len(tiny_head)
        for line in lines
        if (m := re.match(r"\[段(\d+)/(\d+) 原文(\d+)-(\d+)\] (.*)$", line, re.S))
        and int(m.group(3)) == 0
    )
