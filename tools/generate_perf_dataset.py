"""确定性性能数据生成器（≥5,000 条，固定 seed，离线，不读取生产数据）。

生成隔离的 insight.db（schema 由 app.db.init_db 建立）与 dataset-meta.json。数据覆盖：
长/中/短正文、中文标点、HTML 噪声、重复内容、缺失字段、多来源、多时区、
article_tags / extractions / article_value_scores / article_checklists 关联表。

安全：拒绝写入仓库 data/、data_live/、backups/、.env 及仓库内非 .local 路径；
默认目标 .local/perf-eval；已存在的库文件必须显式 --force 才覆盖。
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import html
import json
import random
import sqlite3
import sys
from collections import Counter
from pathlib import Path
from typing import Any

_TOOLS_DIR = Path(__file__).resolve().parent
_ROOT = _TOOLS_DIR.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

from app import db as app_db  # noqa: E402
from app import search as app_search  # noqa: E402

DEFAULT_SEED = 20261230
DEFAULT_COUNT = 5000
DEFAULT_OUT_DIR = Path(".local/perf-eval")
GENERATOR_VERSION = "perf-1"
META_FILENAME = "dataset-meta.json"
DB_FILENAME = "insight.db"
SCORE_VERSION = "value-v2"
PROMPT_VERSION = "value-v2.1"

SOURCE_COUNT = 60
TZ_OFFSETS: dict[str, int] = {
    "Asia/Shanghai": 8,
    "Asia/Tokyo": 9,
    "Asia/Singapore": 8,
    "UTC": 0,
    "Europe/London": 0,
    "America/New_York": -5,
}
SOURCE_TZ = list(TZ_OFFSETS)

CATEGORIES: tuple[tuple[str, float], ...] = (
    ("project_application", 0.24),
    ("industry_policy", 0.20),
    ("funding_subsidy", 0.18),
    ("talent_application", 0.15),
    ("enterprise_certification", 0.15),
    ("other", 0.08),
)
INDUSTRIES = (
    "next_gen_it", "high_end_equipment", "new_materials", "biomedicine", "new_energy",
    "energy_saving", "digital_creative", "modern_agriculture", "modern_services", "other",
)
CATEGORY_TAGS: dict[str, tuple[str, ...]] = {
    "project_application": ("project_application", "planning", "policy_release"),
    "industry_policy": ("policy_release", "planning", "standard", "public_service"),
    "talent_application": ("talent_application", "hr_talent", "project_application", "subsidy"),
    "enterprise_certification": ("certification", "project_application", "policy_release"),
    "funding_subsidy": ("subsidy", "funding", "policy_release"),
    "other": (),
}
DOMAIN_TAGS = (
    "politics", "economy", "finance", "tech", "ai", "semiconductor", "biomedicine", "new_energy",
    "carbon", "digital", "education", "health", "livelihood", "society", "law", "international",
    "military", "sports", "culture", "tourism", "agriculture", "transport", "realestate", "auto",
    "energy", "environment",
)
EXTRACTION_SPECS: dict[str, tuple[tuple[str, str], ...]] = {
    "project_application": (
        ("program_name", "string"), ("issuing_authority", "string"), ("eligible_applicants", "string"),
        ("materials", "array"), ("deadline", "date"), ("deadline_raw", "string"),
        ("funding_amount", "string"), ("focus_areas", "array"), ("application_channel", "string"),
        ("contact", "string"),
    ),
    "industry_policy": (
        ("policy_name", "string"), ("issuing_authority", "string"), ("document_number", "string"),
        ("policy_type", "string"), ("effective_date", "date"), ("validity_period", "string"),
        ("applicable_scope", "string"), ("key_measures", "array"), ("target_industries", "array"),
    ),
    "talent_application": (
        ("talent_program_name", "string"), ("issuing_authority", "string"), ("talent_targets", "string"),
        ("talent_eligibility", "string"), ("benefits", "string"), ("funding_amount", "string"),
        ("deadline", "date"), ("deadline_raw", "string"), ("materials", "array"),
        ("application_channel", "string"), ("contact", "string"),
    ),
    "enterprise_certification": (
        ("certification_name", "string"), ("issuing_authority", "string"), ("certification_level", "string"),
        ("eligible_entities", "string"), ("certification_conditions", "string"), ("materials", "array"),
        ("deadline", "date"), ("deadline_raw", "string"), ("validity_period", "string"),
        ("review_requirement", "string"), ("benefits", "string"), ("application_channel", "string"),
    ),
    "funding_subsidy": (
        ("subsidy_name", "string"), ("issuing_authority", "string"), ("funding_type", "string"),
        ("funding_amount", "string"), ("funding_standard", "string"), ("eligible_entities", "string"),
        ("subsidy_conditions", "string"), ("deadline", "date"), ("deadline_raw", "string"),
        ("materials", "array"), ("application_channel", "string"), ("contact", "string"),
    ),
}
CHINESE_PUNCTUATION = "，。；：、“”‘’《》（）【】——……！？"
TITLE_TEMPLATES = (
    "关于组织申报{year}年度第{num}批示例产业创新项目的通知",
    "关于开展{year}年度示例专精特新企业培育入库工作的公告",
    "关于印发《示例市支持中小企业发展若干措施》的通知",
    "关于{year}年度示例高层次人才计划申报工作的补充通知",
    "关于下达{year}年度示例专项资金（第{num}批）的公示",
    "{year}年度示例重点研发计划项目申报指南",
    "关于做好{year}年示例企业技术中心认定工作的通知",
    "关于印发《示例省制造业数字化转型行动方案（{year}—{year2}年）》的通知",
    "关于征集{year}年度示例绿色低碳技术应用案例的通知",
    "关于开展{year}年示例科技型中小企业评价工作的通知",
    "关于公布{year}年度示例创新型中小企业名单的公告",
    "关于调整{year}年度示例人才公寓申请条件的通知",
)
SENTENCE_FRAGMENTS = (
    "各有关单位：为深入实施创新驱动发展战略，推动产业高质量发展，现将有关事项通知如下。",
    "申报单位须在示例省行政区域内注册，具有独立法人资格，且近三年无重大违法失信记录。",
    "申报材料包括：①项目申报书；②可行性研究报告；③上年度财务审计报告；④相关证明材料。",
    "请申报单位于{deadline}前通过示例政务服务平台在线提交材料，逾期不再受理。",
    "支持强度：单个项目最高不超过{amount}万元，按照评审结果分年度拨付。",
    "评审程序包括形式审查、专家评审、现场核查和公示等环节，公示期为5个工作日。",
    "联系人：示例老师；联系电话：0000-00000000；电子邮箱：example@example.invalid。",
    "本通知自发布之日起施行，有效期至{year}年12月31日，由示例主管部门负责解释。",
    "鼓励产学研联合申报，优先支持“链主”企业联合高校、科研院所组建创新联合体。",
    "申报条件：上年度营业收入不低于1000万元，研发投入强度不低于3%，拥有有效发明专利。",
    "对符合条件的项目，按照不超过实际投入30%的比例给予补助，单个企业年度最高500万元。",
    "各设区市主管部门要严格审核把关，对弄虚作假的申报单位取消资格并纳入失信名单。",
    "申报时间：{deadline}至{deadline2}，每天9:00—17:00开放系统，节假日除外。",
    "请各单位对照《示例行业标准规范（试行）》要求，认真组织开展自查评估工作。",
    "本政策适用于示例市范围内注册的规模以上工业企业、高新技术企业和科技型中小企业。",
    "评审专家从专家库中随机抽取，实行回避制度；评审结果向社会公示，接受社会监督。",
    "支持方向：人工智能、集成电路、生物医药、新材料、高端装备、新能源与节能环保等领域。",
    "项目验收时须提交总结报告、财务决算报告及第三方检测报告，未通过验收的按规定处理。",
    "对首次通过认定的企业给予20万元一次性奖励；对复审通过的给予10万元奖励。",
    "请于规定时间内将纸质材料（一式两份）报送至示例服务中心窗口，同时发送电子版。",
    "本公告未尽事宜，按照《示例项目管理办法》及其实施细则有关规定执行。",
    "鼓励金融机构加大对科技型企业的信贷支持，符合条件的可申请贴息补助，最高贴息50%。",
    "申报系统技术支持电话：0000-00000001；咨询时间：工作日9:00—12:00、14:00—17:30。",
    "各申报单位应如实填报信息，不得虚构人员、设备、场地及研发投入等数据。",
)
PUNCT_SENTENCE = (
    "各有关单位：根据《示例省重点研发计划管理办法（试行）》第十二条，"
    "“申报单位应如实填报——不得弄虚作假”；材料包括：①申请表；②营业执照复印件（加盖公章）；"
    "③上年度审计报告……！"
)


class PerfDatasetError(ValueError):
    """性能数据生成目录/参数不安全或不合法。"""


def _guard_out_dir(out_dir: Path, *, force: bool) -> Path:
    resolved = out_dir.resolve()
    root = _ROOT.resolve()
    forbidden_dirs = [root / "data", root / "data_live", root / "backups"]
    for forbidden in forbidden_dirs:
        forbidden = forbidden.resolve()
        if resolved == forbidden or forbidden in resolved.parents:
            raise PerfDatasetError(f"拒绝写入受保护目录: {out_dir}")
    try:
        rel = resolved.relative_to(root)
    except ValueError:
        rel = None
    if rel is not None and (not rel.parts or rel.parts[0] != ".local"):
        raise PerfDatasetError(
            f"性能数据只能写到仓库外或 {root / '.local'} 下，拒绝: {out_dir}"
        )
    if (resolved / DB_FILENAME).exists() and not force:
        raise PerfDatasetError(f"{resolved / DB_FILENAME} 已存在；确认覆盖请加 --force")
    return resolved


def _format_ts(value: dt.datetime) -> str:
    return value.strftime("%Y-%m-%d %H:%M:%S")


def _make_title(rng: random.Random, year: int) -> str:
    template = rng.choice(TITLE_TEMPLATES)
    return template.format(
        year=year,
        year2=year + 1,
        num=rng.randint(1, 9),
    )


def _make_body(rng: random.Random, target_len: int, *, with_punct_sentence: bool) -> str:
    parts: list[str] = []
    if with_punct_sentence:
        parts.append(PUNCT_SENTENCE)
    year = 2026
    while sum(len(p) for p in parts) < target_len:
        fragment = rng.choice(SENTENCE_FRAGMENTS).format(
            deadline=f"{year}年{rng.randint(1, 12)}月{rng.randint(1, 28)}日",
            deadline2=f"{year}年{rng.randint(6, 12)}月{rng.randint(1, 28)}日",
            amount=rng.choice((10, 20, 50, 100, 300, 500, 1000)),
            year=year,
        )
        parts.append(fragment)
    text = "".join(parts)
    return text[: max(target_len, 20)] if target_len < len(text) else text


def _make_body_html(paragraphs: list[str], noise: str) -> str:
    escaped = [html.escape(p) for p in paragraphs if p]
    if noise == "low":
        return "".join(f"<p>{p}</p>" for p in escaped)
    if noise == "medium":
        inner = "".join(f'<p class="para">{p}</p>' for p in escaped)
        return (
            '<article><div class="meta">来源：示例发布平台</div>'
            f'{inner}<div class="related-links"><a href="https://example.invalid/related/1">相关链接</a></div></article>'
        )
    inner = "".join(f'<p data-track="1">{p}</p>' for p in escaped[: max(1, len(escaped) // 2)])
    return (
        '<!-- perf-noise: comment block -->'
        '<div class="advertisement" data-track="1">广告位&nbsp;推广内容</div>'
        f"{inner}"
        '<script>window.__perf_track = 1;</script>'
        '<style>.advertisement { display: none; }</style>'
        '<div class="share-bar"><a href="https://example.invalid/share">分享</a>'
        '<img src="https://example.invalid/img/cover.png" alt="示意图"/></div>'
        '<p>附件：<a href="https://example.invalid/files/form.docx">申报表.docx</a></p>'
    )


def _pick_category(rng: random.Random) -> str:
    total = sum(w for _, w in CATEGORIES)
    point = rng.random() * total
    acc = 0.0
    for name, weight in CATEGORIES:
        acc += weight
        if point <= acc:
            return name
    return CATEGORIES[-1][0]


def _extraction_value(field: str, kind: str, rng: random.Random) -> Any:
    if kind == "date":
        return f"2026-{rng.randint(1, 12):02d}-{rng.randint(1, 28):02d}"
    if kind == "array":
        if field in ("materials",):
            return ["项目申报书", "可行性研究报告", "上年度财务审计报告"]
        if field in ("focus_areas", "target_industries"):
            return ["人工智能", "高端装备", "新材料"]
        return ["示例要点一", "示例要点二"]
    if "amount" in field:
        return f"{rng.choice((10, 20, 50, 100, 300, 500))}万元"
    if field == "deadline_raw":
        return "2026年4月20日前"
    if field == "contact":
        return "联系人：示例老师 电话：0000-00000000"
    if field == "application_channel":
        return "示例政务服务平台在线填报"
    if field.endswith("_name"):
        return "示例产业创新专项"
    if "authority" in field:
        return "示例主管部门"
    if "eligible" in field:
        return "示例省注册的独立法人企业、高校、科研院所"
    return "示例标准化值"


def _build_rows(seed: int, count: int) -> list[dict[str, Any]]:
    rng = random.Random(seed)
    base_utc = dt.datetime(2026, 12, 30, 12, 0, tzinfo=dt.timezone.utc)
    rows: list[dict[str, Any]] = []
    for i in range(count):
        article_id = hashlib.sha256(f"{seed}:{i}".encode()).hexdigest()[:16]
        source_idx = i % SOURCE_COUNT
        source = f"perf-src-{source_idx + 1:03d}"
        timezone_name = SOURCE_TZ[source_idx % len(SOURCE_TZ)]
        offset = TZ_OFFSETS[timezone_name]
        length_bucket = ("short", "medium", "long")[i % 3] if i % 10 else ("short", "medium", "long")[rng.randrange(3)]
        target_len = {"short": rng.randint(60, 180), "medium": rng.randint(250, 800), "long": rng.randint(1100, 3800)}[
            length_bucket
        ]
        if length_bucket == "long" and i % 97 == 0:
            target_len = 6000
        category: str | None = _pick_category(rng)
        industry: str | None = rng.choice(INDUSTRIES)
        html_noise = ("low", "medium", "high")[i % 3]
        content_quality = ("clean", "noisy", "partial")[(i // 3) % 3]
        if content_quality == "partial":
            target_len = max(40, target_len // 2)
        year = 2026
        title = _make_title(rng, year)
        body_text: str | None = _make_body(rng, target_len, with_punct_sentence=(i % 4 == 3 or html_noise == "high"))
        body_for_html = body_text or ""
        paragraphs = [seg + "。" for seg in body_for_html.replace("！", "！\n").replace("？", "？\n").split("\n") if seg]
        body_html: str | None = _make_body_html(paragraphs, html_noise)
        pub_utc = base_utc - dt.timedelta(minutes=rng.randrange(0, 180 * 24 * 60))
        local_dt = pub_utc + dt.timedelta(hours=offset)
        published_at: str | None = _format_ts(local_dt)
        published_at_utc: str | None = _format_ts(pub_utc)
        relevance_score: float | None = round(rng.uniform(0.0, 1.0), 4)
        value_score: float | None = round(rng.uniform(0.0, 1.0), 4)
        # 确定性的缺失字段分布（与随机分布叠加，保证各缺失类型都有样本）。
        if i % 25 == 3:
            body_text = None
            body_html = None
        elif i % 50 == 4:
            body_text = ""
        if i % 33 == 5:
            published_at = None
        if i % 50 == 6:
            published_at_utc = None
        if i % 29 == 7:
            category = None
        if i % 37 == 8:
            industry = None
        if i % 23 == 9:
            relevance_score = None
        if i % 17 == 10:
            value_score = None
        if category is None:
            value_score = None
            relevance_score = None
        content_length = len(body_text) if body_text else 0
        value_band: str | None
        category_fit: float | None
        if value_score is None:
            value_band = None
            category_fit = None
            value_engine = None
            value_reason = None
        else:
            value_band = "high" if value_score >= 0.82 else ("medium" if value_score >= 0.60 else "low")
            category_fit = round(max(0.0, min(1.0, value_score + rng.uniform(-0.2, 0.2))), 4)
            value_engine = "llm" if i % 5 else "rules"
            value_reason = "示例价值评分理由摘要"
        # analyzed_at 固定在基准日往前 60 天内，避免默认 90 天保留期在隔离服务启动时清掉一半数据；
        # published_at 仍跨越 180 天用于时间过滤/排序覆盖。
        analyzed_utc = base_utc - dt.timedelta(minutes=rng.randrange(0, 60 * 24 * 60))
        rows.append(
            {
                "article_id": article_id,
                "source": source,
                "url": f"https://perf.invalid/{source}/articles/{article_id}.html",
                "title": title,
                "published_at": published_at,
                "published_at_utc": published_at_utc,
                "content_length": content_length,
                "body": body_text,
                "body_html": body_html,
                "title_norm": app_search._norm(title),
                "body_norm": app_search._norm(body_text) if body_text else None,
                "category": category,
                "category_confidence": round(rng.uniform(0.55, 1.0), 4) if category else None,
                "category_engine": ("llm" if i % 4 else "rules") if category else None,
                "industry": industry,
                "industry_confidence": round(rng.uniform(0.5, 1.0), 4) if industry else None,
                "industry_engine": ("llm" if i % 5 else "rules") if industry else None,
                "relevance_score": relevance_score,
                "relevance_engine": ("llm" if i % 3 else "rules") if relevance_score is not None else None,
                "relevance_reason": "示例相关性理由摘要" if relevance_score is not None else None,
                "value_score": value_score,
                "value_band": value_band,
                "category_fit": category_fit,
                "value_engine": value_engine,
                "value_reason": value_reason,
                "value_score_version": SCORE_VERSION if value_score is not None else None,
                "tag_engine": "llm" if i % 3 else "rules",
                "extract_engine": "llm" if i % 4 else "rules",
                "analyzed_at": _format_ts(analyzed_utc),
                "_timezone": timezone_name,
                "_html_noise": html_noise,
                "_content_quality": content_quality,
                "_length_bucket": length_bucket,
                "_tags": [],
                "_extractions": [],
                "_value_row": None,
                "_has_checklist": (i % 47 == 0),
            }
        )

    # 重复内容：约 4% 的行复制更早行的标题/正文/HTML/分类/行业/标签。
    rng_dup = random.Random(seed + 7)
    for i, row in enumerate(rows):
        if i > 100 and i % 25 == 13:
            donor_candidates = [j for j in range(i) if rows[j]["body"]]
            if donor_candidates:
                donor = rows[rng_dup.choice(donor_candidates)]
                for key in ("title", "body", "body_html", "category", "industry"):
                    row[key] = donor[key]
                row["title_norm"] = donor["title_norm"]
                row["body_norm"] = donor["body_norm"]
                row["content_length"] = len(row["body"]) if row["body"] else 0

    # 生成 tags / extractions / 价值分版本表行（只针对最终行内容）。
    rng_assoc = random.Random(seed + 11)
    for i, row in enumerate(rows):
        category = row["category"]
        tags: list[str] = []
        if category is not None and i % 19 != 11:
            pool = list(CATEGORY_TAGS.get(category, ())) + list(DOMAIN_TAGS)
            tag_count = rng_assoc.randint(1, 4)
            picks: list[str] = []
            if CATEGORY_TAGS.get(category):
                picks.append(rng_assoc.choice(CATEGORY_TAGS[category]))
            while len(picks) < tag_count:
                candidate = rng_assoc.choice(pool)
                if candidate not in picks:
                    picks.append(candidate)
            tags = picks
        row["_tags"] = [
            (row["article_id"], tag, round(rng_assoc.uniform(0.5, 1.0), 3), "示例标签证据片段", row["tag_engine"])
            for tag in tags
        ]

        extractions: list[tuple[str, str, str, str, str, float, int]] = []
        if category in EXTRACTION_SPECS and i % 3 != 1:
            for field, kind in EXTRACTION_SPECS[category]:
                if rng_assoc.random() < 0.35:
                    value: Any = None
                    raw_text = ""
                else:
                    value = _extraction_value(field, kind, rng_assoc)
                    raw_text = f"示例原文片段：{field}"
                extractions.append(
                    (
                        row["article_id"],
                        category,
                        field,
                        json.dumps(value, ensure_ascii=False),
                        raw_text,
                        round(rng_assoc.uniform(0.55, 1.0), 3),
                        1 if rng_assoc.random() < 0.5 else 0,
                    )
                )
        row["_extractions"] = extractions

        if row["value_score"] is not None:
            dimensions = {
                "relevance": round(rng_assoc.uniform(0.3, 1.0), 3),
                "actionability": round(rng_assoc.uniform(0.2, 1.0), 3),
                "completeness": round(rng_assoc.uniform(0.2, 1.0), 3),
                "timeliness": round(rng_assoc.uniform(0.2, 1.0), 3),
            }
            row["_value_row"] = (
                row["article_id"],
                SCORE_VERSION,
                row["category"] or "",
                row["value_score"],
                row["value_band"] or "",
                row["category_fit"] or 0.0,
                json.dumps(dimensions, ensure_ascii=False),
                "{}",
                row["value_reason"] or "",
                row["value_engine"] or "rules",
                "",
                PROMPT_VERSION,
                "ok",
                row["analyzed_at"],
            )
    return rows


def _insert_rows(conn: sqlite3.Connection, rows: list[dict[str, Any]]) -> None:
    article_cols = (
        "article_id", "source", "url", "title", "published_at", "published_at_utc",
        "content_length", "body", "body_html", "title_norm", "body_norm", "category",
        "category_confidence", "category_engine", "industry", "industry_confidence",
        "industry_engine", "relevance_score", "relevance_engine", "relevance_reason",
        "value_score", "value_band", "category_fit", "value_engine", "value_reason",
        "value_score_version", "tag_engine", "extract_engine", "analyzed_at",
    )
    conn.executemany(
        f"INSERT INTO analyzed_articles ({', '.join(article_cols)}) VALUES ({', '.join('?' for _ in article_cols)})",
        [tuple(row[col] for col in article_cols) for row in rows],
    )
    tag_rows = [tag for row in rows for tag in row["_tags"]]
    conn.executemany(
        "INSERT INTO article_tags (article_id, tag, confidence, evidence, engine) VALUES (?,?,?,?,?)",
        tag_rows,
    )
    extraction_rows = [ext for row in rows for ext in row["_extractions"]]
    conn.executemany(
        "INSERT INTO extractions (article_id, schema_id, field, value_json, raw_text, confidence, verified)"
        " VALUES (?,?,?,?,?,?,?)",
        extraction_rows,
    )
    value_rows = [row["_value_row"] for row in rows if row["_value_row"] is not None]
    conn.executemany(
        "INSERT INTO article_value_scores (article_id, score_version, category, value_score, value_band,"
        " category_fit, dimensions_json, evidence_json, reason, engine, model, prompt_version, status, computed_at)"
        " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        value_rows,
    )
    checklist_rows = [
        (
            row["article_id"],
            "rules",
            json.dumps(
                [{"id": "item-1", "text": "示例清单项：核对申报材料与截止时间", "basis": "suggested", "verified": False}],
                ensure_ascii=False,
            ),
            row["analyzed_at"],
        )
        for row in rows
        if row["_has_checklist"]
    ]
    conn.executemany(
        "INSERT INTO article_checklists (article_id, engine, items_json, generated_at) VALUES (?,?,?,?)",
        checklist_rows,
    )


def _database_digest(conn: sqlite3.Connection) -> str:
    h = hashlib.sha256()
    specs = (
        ("analyzed_articles", "article_id"),
        ("article_tags", "article_id, tag"),
        ("extractions", "article_id, schema_id, field"),
        ("article_value_scores", "article_id, score_version"),
        ("article_checklists", "article_id"),
    )
    for table, order in specs:
        rows = conn.execute(f"SELECT * FROM {table} ORDER BY {order}").fetchall()
        for row in rows:
            h.update(json.dumps(list(row), ensure_ascii=False, default=str).encode("utf-8"))
            h.update(b"\n")
    return "sha256:" + h.hexdigest()


def _database_schema_info(conn: sqlite3.Connection) -> dict[str, Any]:
    """记录隔离库的 SQLite schema/user_version/表列/索引清单（供基准报告追溯）。"""
    user_version = int(conn.execute("PRAGMA user_version").fetchone()[0])
    journal_mode = str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
    tables = [
        str(row[0])
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        )
    ]
    columns = {
        table: [str(row[1]) for row in conn.execute(f"PRAGMA table_info({table})")]
        for table in tables
    }
    indexes = [
        str(row[0])
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'index' AND sql IS NOT NULL ORDER BY name"
        )
    ]
    return {
        "user_version": user_version,
        "journal_mode": journal_mode,
        "sqlite_version": sqlite3.sqlite_version,
        "tables": tables,
        "table_count": len(tables),
        "columns": columns,
        "indexes": indexes,
        "index_count": len(indexes),
    }


def _build_stats(rows: list[dict[str, Any]], *, seed: int) -> dict[str, Any]:
    length_counts: Counter[str] = Counter()
    html_counts: Counter[str] = Counter()
    quality_counts: Counter[str] = Counter()
    category_counts: Counter[str] = Counter()
    industry_counts: Counter[str] = Counter()
    source_counts: Counter[str] = Counter()
    tz_counts: Counter[str] = Counter()
    body_lengths: list[int] = []
    missing: Counter[str] = Counter()
    punct_rows = 0
    punct_chars: set[str] = set()
    body_hashes: Counter[str] = Counter()
    for row in rows:
        body = row["body"]
        if body is None:
            missing["body_null"] += 1
        elif body == "":
            missing["body_empty"] += 1
        if row["published_at"] is None:
            missing["published_at_null"] += 1
        if row["published_at_utc"] is None:
            missing["published_at_utc_null"] += 1
        if row["category"] is None:
            missing["category_null"] += 1
        if row["industry"] is None:
            missing["industry_null"] += 1
        if row["relevance_score"] is None:
            missing["relevance_null"] += 1
        if row["value_score"] is None:
            missing["value_null"] += 1
        if not row["_tags"]:
            missing["tags_empty"] += 1
        length_counts[row["_length_bucket"]] += 1
        html_counts[row["_html_noise"]] += 1
        quality_counts[row["_content_quality"]] += 1
        category_counts[row["category"] or "<null>"] += 1
        industry_counts[row["industry"] or "<null>"] += 1
        source_counts[row["source"]] += 1
        tz_counts[row["_timezone"]] += 1
        if body:
            body_lengths.append(len(body))
            body_hashes[hashlib.sha256(body.encode("utf-8")).hexdigest()] += 1
            found = {ch for ch in CHINESE_PUNCTUATION if ch in body}
            if found:
                punct_rows += 1
                punct_chars.update(found)
    duplicate_groups = sum(1 for n in body_hashes.values() if n > 1)
    duplicate_rows = sum(n for n in body_hashes.values() if n > 1)
    return {
        "generator_version": GENERATOR_VERSION,
        "seed": seed,
        "rows": len(rows),
        "below_required_scale": len(rows) < DEFAULT_COUNT,
        "sources": {"count": len(source_counts), "timezones": dict(sorted(tz_counts.items()))},
        "timezones": dict(sorted(tz_counts.items())),
        "categories": dict(sorted(category_counts.items())),
        "industries": dict(sorted(industry_counts.items())),
        "length_buckets": {k: length_counts.get(k, 0) for k in ("short", "medium", "long")},
        "html_noise": {k: html_counts.get(k, 0) for k in ("low", "medium", "high")},
        "content_quality": {k: quality_counts.get(k, 0) for k in ("clean", "noisy", "partial")},
        "body_length": {
            "min": min(body_lengths) if body_lengths else 0,
            "max": max(body_lengths) if body_lengths else 0,
            "mean": round(sum(body_lengths) / len(body_lengths), 2) if body_lengths else 0.0,
        },
        "duplicates": {
            "duplicate_body_groups": duplicate_groups,
            "duplicate_rows_in_groups": duplicate_rows,
        },
        "missing": {key: missing.get(key, 0) for key in (
            "body_null", "body_empty", "published_at_null", "published_at_utc_null",
            "category_null", "industry_null", "relevance_null", "value_null", "tags_empty",
        )},
        "chinese_punctuation": {
            "rows_with_punctuation": punct_rows,
            "distinct_punctuation": sorted(punct_chars),
        },
        "related_rows": {
            "article_tags": sum(len(row["_tags"]) for row in rows),
            "extractions": sum(len(row["_extractions"]) for row in rows),
            "article_value_scores": sum(1 for row in rows if row["_value_row"] is not None),
            "article_checklists": sum(1 for row in rows if row["_has_checklist"]),
        },
    }


def generate_dataset(
    out_dir: Path,
    *,
    seed: int = DEFAULT_SEED,
    count: int = DEFAULT_COUNT,
    force: bool = False,
) -> dict[str, Any]:
    if count < 1:
        raise PerfDatasetError("count 必须为正整数")
    target_dir = _guard_out_dir(out_dir, force=force)
    target_dir.mkdir(parents=True, exist_ok=True)
    db_path = target_dir / DB_FILENAME
    for suffix in ("", "-wal", "-shm"):
        candidate = Path(str(db_path) + suffix)
        if candidate.exists():
            candidate.unlink()
    app_db.init_db(db_path)
    rows = _build_rows(seed, count)
    conn = sqlite3.connect(db_path)
    try:
        conn.execute("BEGIN")
        _insert_rows(conn, rows)
        conn.commit()
        digest = _database_digest(conn)
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        schema_info = _database_schema_info(conn)
    finally:
        conn.close()
    stats = _build_stats(rows, seed=seed)
    stats["database_digest"] = digest
    stats["database_file"] = DB_FILENAME
    stats["sqlite_schema"] = schema_info
    meta_path = target_dir / META_FILENAME
    meta_path.write_text(json.dumps(stats, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return stats


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="确定性生成隔离性能评测数据集（默认 5000 条）")
    parser.add_argument("--out-dir", default=str(DEFAULT_OUT_DIR), help="输出目录（仅允许仓库外或 .local 下）")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--count", type=int, default=DEFAULT_COUNT)
    parser.add_argument("--force", action="store_true", help="覆盖已存在的 insight.db")
    args = parser.parse_args(argv)
    try:
        stats = generate_dataset(Path(args.out_dir), seed=args.seed, count=args.count, force=args.force)
    except (PerfDatasetError, OSError, sqlite3.Error) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    print(
        json.dumps(
            {
                "out_dir": str(Path(args.out_dir)),
                "rows": stats["rows"],
                "sources": stats["sources"]["count"],
                "timezones": len(stats["timezones"]),
                "database_digest": stats["database_digest"],
                "below_required_scale": stats["below_required_scale"],
            },
            ensure_ascii=False,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
