"""WP1 金标准样本采集：只读 SQLite → 分层候选 → 受控本地数据集 + 脱敏 manifest/统计。

约束：
- 输入 SQLite 一律 mode=ro / query_only，不写库；
- 真实标题/正文/URL/真实来源名只写受控本地目录（默认仓库 .local/eval/gold/）；
- 仓库内只写脱敏 manifest / summary（无正文/标题/URL/真实来源映射/盐）；
- 不生成任何人工标签：annotation.status=pending、gold=null、gold_frozen=false。
"""

from __future__ import annotations

import argparse
import collections
import datetime as dt
import hashlib
import json
import math
import random
import re
import secrets
import sqlite3
import sys
import unicodedata
from pathlib import Path
from typing import Any

_TOOLS_DIR = Path(__file__).resolve().parent
_ROOT = _TOOLS_DIR.parent
if str(_TOOLS_DIR) not in sys.path:
    sys.path.insert(0, str(_TOOLS_DIR))

import build_eval_manifest  # noqa: E402
import eval_schema  # noqa: E402

TOOL_VERSION = "wp1-gold-collect-1"
RULES_VERSION = "wp1-gold-rules-1"
DEFAULT_SEED = 20261230
DEFAULT_SAMPLES = 600
DEFAULT_MIN_PER_STRATUM = 10
DEFAULT_MIN_PER_SOURCE = 1
DEFAULT_MAX_PER_SOURCE = 80
DEFAULT_OUT_DIR = _ROOT / ".local" / "eval" / "gold"
DEFAULT_REPO_MANIFEST = _ROOT / "fixtures" / "eval" / "wp1-gold-manifest.jsonl"
DEFAULT_REPO_SUMMARY = _ROOT / "fixtures" / "eval" / "wp1-gold-summary.json"
CATEGORIES = build_eval_manifest.DIMENSION_VALUES["category"]
LENGTH_BUCKETS = build_eval_manifest.DIMENSION_VALUES["length_bucket"]
HTML_LEVELS = build_eval_manifest.DIMENSION_VALUES["html_noise"]
QUALITY_LEVELS = build_eval_manifest.DIMENSION_VALUES["content_quality"]
TIME_BANDS = ("near_2026q4", "mid_2026jan_sep", "far_pre2026")
SHORT_MAX = 300
MEDIUM_MAX = 999
HTML_LOW_TAGS = 4
HTML_MEDIUM_TAGS = 40
PARTIAL_LEN = 200

CATEGORY_WEIGHTS = {
    "project_application": 100,
    "industry_policy": 100,
    "talent_application": 80,
    "enterprise_certification": 70,
    "funding_subsidy": 90,
    "other": 160,
}
TIME_WEIGHTS = {"near_2026q4": 510, "mid_2026jan_sep": 40, "far_pre2026": 50}
LENGTH_WEIGHTS = {"short": 150, "medium": 250, "long": 200}
HTML_WEIGHTS = {"low": 120, "medium": 240, "high": 240}
QUALITY_WEIGHTS = {"clean": 400, "noisy": 90, "partial": 110}
WEIGHTED_DIMENSIONS = (
    ("category", 1.2),
    ("time_band", 1.0),
    ("length_bucket", 0.4),
    ("html_noise", 0.4),
    ("content_quality", 0.4),
)
PENDING_NOTE = "人工标注待办：双人独立盲标 + 第三方仲裁 + 冻结 test 后评分"


class GoldCollectionError(ValueError):
    """采集/校验失败。"""


def _norm_text(text: Any) -> str:
    if not isinstance(text, str):
        text = "" if text is None else str(text)
    text = unicodedata.normalize("NFKC", text)
    return re.sub(r"\s+", " ", text).strip()


def compute_article_hash(title: Any, body: Any) -> str:
    """内容指纹：标题/正文标准化（NFKC + 空白折叠）后 chr(31) 连接取 SHA-256。"""
    raw = _norm_text(title) + "\x1f" + _norm_text(body)
    return "sha256:" + hashlib.sha256(raw.encode("utf-8")).hexdigest()


def length_bucket(body: Any) -> str:
    n = len(_norm_text(body))
    if n < SHORT_MAX:
        return "short"
    if n <= MEDIUM_MAX:
        return "medium"
    return "long"


def html_noise_level(body_html: Any) -> str:
    html = body_html if isinstance(body_html, str) else ""
    if not html.strip():
        return "high"
    tag_count = len(re.findall(r"<[^>]+>", html))
    if tag_count <= HTML_LOW_TAGS:
        return "low"
    if tag_count <= HTML_MEDIUM_TAGS:
        return "medium"
    return "high"


def content_quality_level(body: Any) -> str:
    text = _norm_text(body)
    if len(text) < PARTIAL_LEN:
        return "partial"
    if any(text.endswith(m) for m in ("...", "…")):
        return "partial"
    if "\ufffd" in text or any(ord(ch) < 32 and ch not in "\t\n\r" for ch in text):
        return "noisy"
    if not re.search(r"[\u4e00-\u9fff]", text):
        return "noisy"
    if re.search(r"[A-Za-z]{20,}", text):
        return "noisy"
    return "clean"


def time_band(published_at: Any) -> str:
    text = published_at if isinstance(published_at, str) else ""
    if text >= "2026-10-01":
        return "near_2026q4"
    if text >= "2026-01-01":
        return "mid_2026jan_sep"
    if len(text) >= 10 and text[:4].isdigit():
        return "far_pre2026"
    return "unknown_time"


def _connect_ro(path: Path) -> sqlite3.Connection:
    if not path.exists():
        raise GoldCollectionError(f"数据库不存在: {path}")
    uri = path.resolve().as_uri() + "?mode=ro"
    try:
        con = sqlite3.connect(uri, uri=True)
        con.row_factory = sqlite3.Row
        con.execute("PRAGMA query_only = ON")
    except sqlite3.Error as exc:
        raise GoldCollectionError(f"只读打开数据库失败: {path}: {exc}") from exc
    return con


def _columns(con: sqlite3.Connection, table: str) -> set[str]:
    return {str(row[1]) for row in con.execute(f'PRAGMA table_info("{table}")')}


def load_articles_from_dbs(db_paths: list[Path]) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
    """读取多个 analyzed_articles 表（只读）；article_id 相同者以后传入库覆盖。"""
    if not db_paths:
        raise GoldCollectionError("至少需要一个 --db")
    required = {"article_id", "source", "url", "title", "published_at", "body", "body_html", "category", "industry"}
    merged: dict[str, dict[str, Any]] = {}
    db_stats: list[dict[str, Any]] = []
    overlap = 0
    for index, path in enumerate(db_paths, 1):
        con = _connect_ro(path)
        try:
            cols = _columns(con, "analyzed_articles")
            missing = sorted(required - cols)
            if missing:
                raise GoldCollectionError(f"数据库缺少列 {missing}: {path}")
            rows = con.execute(
                "SELECT article_id, source, url, title, published_at, body, body_html, category, industry "
                "FROM analyzed_articles ORDER BY article_id"
            ).fetchall()
        except sqlite3.Error as exc:
            raise GoldCollectionError(f"读取 analyzed_articles 失败: {path}: {exc}") from exc
        finally:
            con.close()
        sources = set()
        for row in rows:
            item = {k: row[k] for k in row.keys()}
            item["db_origin"] = f"db-{index}"
            item["db_path"] = str(path)
            aid = str(item["article_id"] or "").strip()
            if not aid:
                continue
            if aid in merged:
                overlap += 1
            merged[aid] = item
            if item.get("source"):
                sources.add(str(item["source"]).strip())
        db_stats.append({
            "label": f"db-{index}",
            "path": str(path),
            "rows": len(rows),
            "source_count": len(sources),
            "overlaps_previous_article_ids": 0,
        })
    seen: set[str] = set()
    for index, path in enumerate(db_paths):
        con = _connect_ro(path)
        try:
            ids = [str(r[0]) for r in con.execute("SELECT article_id FROM analyzed_articles")]
        finally:
            con.close()
        db_stats[index]["overlaps_previous_article_ids"] = sum(1 for x in ids if x in seen)
        seen.update(ids)
    return list(merged.values()), db_stats, {"overlap_article_ids": overlap}


def prepare_candidates(articles: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """补齐 article_hash 与抽样分层字段；不改变原始正文。"""
    candidates: list[dict[str, Any]] = []
    skipped: collections.Counter[str] = collections.Counter()
    for art in articles:
        source = str(art.get("source") or "").strip()
        title = art.get("title") or ""
        body = art.get("body") or ""
        category = str(art.get("category") or "").strip()
        if not source:
            skipped["missing_source"] += 1
            continue
        if not _norm_text(body):
            skipped["empty_body"] += 1
            continue
        if category not in CATEGORIES:
            skipped["unknown_category"] += 1
            continue
        item = dict(art)
        item["source"] = source
        item["article_hash"] = compute_article_hash(title, body)
        item["length_bucket"] = length_bucket(body)
        item["html_noise"] = html_noise_level(art.get("body_html"))
        item["content_quality"] = content_quality_level(body)
        item["time_band"] = time_band(art.get("published_at"))
        item["category"] = category
        item["industry"] = str(art.get("industry") or "other")
        candidates.append(item)
    return candidates, {"input_articles": len(articles), "prepared": len(candidates), "skipped": dict(skipped)}


def _group_by_hash(candidates: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    groups: dict[str, list[dict[str, Any]]] = collections.defaultdict(list)
    for cand in candidates:
        groups[cand["article_hash"]].append(cand)
    for group in groups.values():
        group.sort(key=lambda c: (c["source"], c.get("article_id", ""), c.get("db_origin", "")))
    return dict(groups)


def dedupe_preserving_source_coverage(candidates: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """每个 article_hash 只保留一条；对只出现在共享 hash 组中的来源预留一组，保证来源覆盖不丢失。"""
    groups = _group_by_hash(candidates)
    source_groups: dict[str, set[str]] = collections.defaultdict(set)
    owners: dict[str, set[str]] = {}
    for h, group in groups.items():
        own = {c["source"] for c in group}
        owners[h] = own
        for src in own:
            source_groups[src].add(h)
    exclusive: collections.Counter[str] = collections.Counter()
    for own in owners.values():
        if len(own) == 1:
            exclusive[next(iter(own))] += 1
    reserved: dict[str, str] = {}
    must_cover = sorted(
        [src for src in source_groups if exclusive[src] == 0],
        key=lambda s: (len(source_groups[s]), s),
    )
    for src in must_cover:
        options = [h for h in source_groups[src] if h not in reserved]
        if not options:
            raise GoldCollectionError(f"无法为来源保留去重后的代表样本: {src}")
        chosen_hash = min(options, key=lambda h: (len(owners[h]), h))
        reserved[chosen_hash] = src
    kept: list[dict[str, Any]] = []
    dropped = 0
    multi_source_groups = sum(1 for own in owners.values() if len(own) > 1)
    for h in sorted(groups):
        group = groups[h]
        if h in reserved:
            chosen = next(c for c in group if c["source"] == reserved[h])
        else:
            chosen = group[0]
        kept.append(chosen)
        dropped += len(group) - 1
    covered = {c["source"] for c in kept}
    missing = sorted(set(source_groups) - covered)
    if missing:
        raise GoldCollectionError(f"去重后丢失来源 {len(missing)} 个")
    return kept, {
        "input_candidates": len(candidates),
        "unique_hashes": len(groups),
        "duplicate_hash_groups": sum(1 for g in groups.values() if len(g) > 1),
        "rows_in_duplicate_groups": sum(len(g) for g in groups.values() if len(g) > 1),
        "duplicate_rows_dropped": dropped,
        "multi_source_duplicate_groups": multi_source_groups,
        "coverage_reserved_groups": len(reserved),
        "sources_covered": len(covered),
    }


def _apportion(total: int, weights: dict[str, int]) -> dict[str, int]:
    s = sum(weights.values())
    if s <= 0:
        raise GoldCollectionError("配额权重必须为正")
    raw = {k: total * v / s for k, v in weights.items()}
    out = {k: int(math.floor(v)) for k, v in raw.items()}
    rem = total - sum(out.values())
    order = sorted(weights, key=lambda k: (-(raw[k] - out[k]), list(weights).index(k)))
    for k in order[:rem]:
        out[k] += 1
    return out


def build_selection_targets(samples: int) -> dict[str, dict[str, int]]:
    return {
        "category": _apportion(samples, CATEGORY_WEIGHTS),
        "time_band": _apportion(samples, TIME_WEIGHTS),
        "length_bucket": _apportion(samples, LENGTH_WEIGHTS),
        "html_noise": _apportion(samples, HTML_WEIGHTS),
        "content_quality": _apportion(samples, QUALITY_WEIGHTS),
    }


def _allocate_source_targets(
    high_sources: dict[str, list[dict[str, Any]]],
    remaining: int,
    *,
    min_per_source: int,
    max_per_source: int,
) -> dict[str, int]:
    if remaining < min_per_source * len(high_sources):
        raise GoldCollectionError(
            f"剩余 {remaining} 条不足以覆盖 {len(high_sources)} 个高量来源 × {min_per_source}"
        )
    targets = {sid: min(min_per_source, len(items)) for sid, items in high_sources.items()}
    left = remaining - sum(targets.values())
    if left < 0:
        raise GoldCollectionError("来源目标下限超过剩余样本")
    caps = {sid: min(len(items), max_per_source) for sid, items in high_sources.items()}
    if sum(caps.values()) < remaining:
        raise GoldCollectionError(f"高量来源容量 {sum(caps.values())} 不足 {remaining}")
    while left > 0:
        best_sid = None
        best_key = None
        for sid in sorted(high_sources):
            if targets[sid] >= caps[sid]:
                continue
            weight = max(1, caps[sid])
            key = ((targets[sid] + 1) / weight, targets[sid], sid)
            if best_key is None or key < best_key:
                best_key = key
                best_sid = sid
        if best_sid is None:
            raise GoldCollectionError("无法分配来源目标（容量不足）")
        targets[best_sid] += 1
        left -= 1
    return targets


def _score_candidate(
    cand: dict[str, Any],
    counts: dict[str, collections.Counter[str]],
    targets: dict[str, dict[str, int]],
) -> float:
    score = 0.0
    for dim, weight in WEIGHTED_DIMENSIONS:
        value = cand[dim]
        target = targets[dim].get(value, 0)
        count = counts[dim].get(value, 0)
        if target <= 0:
            score -= 0.05 * weight
            continue
        if count < target:
            score += weight * (target - count) / target
        else:
            score -= weight * 0.10 * (count - target + 1) / target
    return score


def select_samples(
    deduped: list[dict[str, Any]],
    *,
    samples: int,
    seed: int,
    min_per_source: int,
    min_per_stratum: int,
    max_per_source: int,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    by_source: dict[str, list[dict[str, Any]]] = collections.defaultdict(list)
    for cand in deduped:
        by_source[cand["source"]].append(cand)
    if samples > len(deduped):
        raise GoldCollectionError(f"样本数 {samples} > 去重后候选 {len(deduped)}")
    if samples < min_per_source * len(by_source):
        raise GoldCollectionError(
            f"样本数 {samples} 不足以覆盖 {len(by_source)} 个来源 × {min_per_source}"
        )
    low_sources = {sid: items for sid, items in by_source.items() if len(items) < 10}
    high_sources = {sid: items for sid, items in by_source.items() if len(items) >= 10}
    low_selected = [cand for sid in sorted(low_sources) for cand in sorted(low_sources[sid], key=lambda c: c["article_hash"])]
    if len(low_selected) > samples:
        raise GoldCollectionError("低量来源全覆盖已超过样本数")
    remaining = samples - len(low_selected)
    targets_by_source = _allocate_source_targets(
        high_sources,
        remaining,
        min_per_source=min_per_source,
        max_per_source=max_per_source,
    )
    if not targets_by_source and remaining > 0:
        raise GoldCollectionError("没有高量来源可分配剩余样本")
    if sum(targets_by_source.values()) != remaining:
        raise GoldCollectionError("来源目标未填满剩余样本")

    selection_targets = build_selection_targets(samples)
    counts: dict[str, collections.Counter[str]] = {
        "category": collections.Counter(),
        "time_band": collections.Counter(),
        "length_bucket": collections.Counter(),
        "html_noise": collections.Counter(),
        "content_quality": collections.Counter(),
    }
    selected: list[dict[str, Any]] = []
    for cand in low_selected:
        selected.append(cand)
        for dim in counts:
            counts[dim][cand[dim]] += 1

    rng = random.Random(seed)
    source_order = sorted(high_sources)
    rng.shuffle(source_order)
    pools: dict[str, list[dict[str, Any]]] = {}
    for sid in source_order:
        ordered = sorted(
            high_sources[sid],
            key=lambda c: hashlib.sha256(f"{seed}|{sid}|{c['article_hash']}".encode()).hexdigest(),
        )
        pools[sid] = ordered
    picked: dict[str, int] = {sid: 0 for sid in source_order}
    while any(picked[sid] < targets_by_source[sid] for sid in source_order):
        for sid in source_order:
            if picked[sid] >= targets_by_source[sid]:
                continue
            pool = pools[sid]
            best_idx = None
            best_key = None
            for idx, cand in enumerate(pool):
                score = _score_candidate(cand, counts, selection_targets)
                tie = hashlib.sha256(f"{seed}|{sid}|{cand['article_hash']}".encode()).hexdigest()
                key = (-score, tie)
                if best_key is None or key < best_key:
                    best_key = key
                    best_idx = idx
            if best_idx is None:
                raise GoldCollectionError(f"来源 {sid} 候选耗尽")
            cand = pool.pop(best_idx)
            selected.append(cand)
            picked[sid] += 1
            for dim in counts:
                counts[dim][cand[dim]] += 1

    if len(selected) != samples:
        raise GoldCollectionError(f"选样数量异常: {len(selected)} != {samples}")
    shortfalls: list[str] = []
    for dim in ("category", "length_bucket", "html_noise", "content_quality", "time_band"):
        values = TIME_BANDS if dim == "time_band" else build_eval_manifest.DIMENSION_VALUES[dim]
        for value in values:
            count = counts[dim].get(value, 0)
            if count < min_per_stratum:
                shortfalls.append(f"{dim}={value} 仅 {count} 条（< {min_per_stratum}）")
    source_counts = collections.Counter(c["source"] for c in selected)
    for _sid, count in sorted(source_counts.items()):
        if count < min_per_source:
            shortfalls.append(f"来源仅 {count} 条（< {min_per_source}）")
    if shortfalls:
        raise GoldCollectionError("分层样本不足：" + "；".join(shortfalls[:12]))
    meta = {
        "selection_targets": selection_targets,
        "source_targets": dict(sorted(targets_by_source.items())),
        "low_volume_source_count": len(low_sources),
        "low_volume_rows_selected": len(low_selected),
        "high_volume_source_count": len(high_sources),
        "high_volume_rows_selected": len(selected) - len(low_selected),
        "max_per_source": max_per_source,
    }
    return selected, meta


def _assign_splits_balanced(
    selected: list[dict[str, Any]],
    *,
    seed: int,
    min_category: int = 10,
    trials: int = 4000,
) -> dict[str, str]:
    """按来源整组 60/20/20 切分；确定性搜索兼顾 dev/test 类别覆盖与 test 时间层覆盖。"""
    source_sizes = collections.Counter(c["source"] for c in selected)
    by_source_cats: dict[str, collections.Counter[str]] = collections.defaultdict(collections.Counter)
    by_source_bands: dict[str, collections.Counter[str]] = collections.defaultdict(collections.Counter)
    for cand in selected:
        by_source_cats[cand["source"]][cand["category"]] += 1
        by_source_bands[cand["source"]][cand["time_band"]] += 1
    sources = sorted(source_sizes)
    total = len(selected)
    target_rows = {
        "train": int(total * build_eval_manifest.SPLIT_RATIO["train"]),
        "dev": int(total * build_eval_manifest.SPLIT_RATIO["dev"]),
    }
    target_rows["test"] = total - target_rows["train"] - target_rows["dev"]
    best: tuple[float, int, dict[str, str]] | None = None
    for trial in range(trials):
        rng = random.Random(seed * 1009 + trial)
        order = list(sources)
        rng.shuffle(order)
        assigned: dict[str, str] = {}
        current = {split: 0 for split in build_eval_manifest.SPLIT_ORDER}
        for sid in order:
            size = source_sizes[sid]
            best_split = max(
                build_eval_manifest.SPLIT_ORDER,
                key=lambda split: (target_rows[split] - current[split], -build_eval_manifest.SPLIT_ORDER.index(split)),
            )
            assigned[sid] = best_split
            current[best_split] += size
        cat_counts: dict[str, collections.Counter[str]] = {split: collections.Counter() for split in build_eval_manifest.SPLIT_ORDER}
        band_counts: dict[str, collections.Counter[str]] = {split: collections.Counter() for split in build_eval_manifest.SPLIT_ORDER}
        for sid, split in assigned.items():
            cat_counts[split].update(by_source_cats[sid])
            band_counts[split].update(by_source_bands[sid])
        score = float(sum(abs(current[split] - target_rows[split]) for split in build_eval_manifest.SPLIT_ORDER) * 10)
        for split in ("dev", "test"):
            for cat in CATEGORIES:
                score += max(0, min_category - cat_counts[split].get(cat, 0)) * 500
        score += max(0, 10 - band_counts["test"].get("far_pre2026", 0)) * 200
        score += max(0, 5 - band_counts["test"].get("mid_2026jan_sep", 0)) * 80
        score += max(0, 5 - band_counts["dev"].get("mid_2026jan_sep", 0)) * 40
        if best is None or score < best[0]:
            best = (score, trial, assigned)
    assert best is not None
    return best[2]


def _record_id(article_hash: str) -> str:
    return "eval-" + hashlib.sha256(article_hash.encode("utf-8")).hexdigest()[:12]


def _make_record(
    cand: dict[str, Any],
    *,
    source_id: str,
    split: str,
    include_local_locator: bool,
) -> dict[str, Any]:
    record_id = _record_id(cand["article_hash"])
    record = {
        "schema_version": "gold-1",
        "record_id": record_id,
        "article_hash": cand["article_hash"],
        "source_id": source_id,
        "split": split,
        "stratum": {
            "source": source_id,
            "category": cand["category"],
            "length_bucket": cand["length_bucket"],
            "html_noise": cand["html_noise"],
            "content_quality": cand["content_quality"],
        },
        "local_locator": f"articles.private.jsonl#{record_id}" if include_local_locator else None,
        "annotation": {"status": "pending", "annotator_a": None, "annotator_b": None, "arbitration": None},
        "gold": None,
        "gold_frozen": False,
        "notes": f"待人工标注；rules={RULES_VERSION}；time_band={cand['time_band']}；stratum 为抽样元数据（非人工 gold）",
    }
    eval_schema.validate_record(record)
    return record


def _write_jsonl(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")


def _input_sha256(title: Any, body: Any, body_html: Any, published_at: Any) -> str:
    payload = json.dumps(
        {"title": title or "", "body": body or "", "body_html": body_html or "", "published_at": published_at or ""},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return "sha256:" + hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _sorted_counts(counter: collections.Counter[str]) -> dict[str, int]:
    return {k: int(v) for k, v in sorted(counter.items())}


def _population(candidates: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "total": len(candidates),
        "category": _sorted_counts(collections.Counter(c["category"] for c in candidates)),
        "time_band": _sorted_counts(collections.Counter(c["time_band"] for c in candidates)),
        "length_bucket": _sorted_counts(collections.Counter(c["length_bucket"] for c in candidates)),
        "html_noise": _sorted_counts(collections.Counter(c["html_noise"] for c in candidates)),
        "content_quality": _sorted_counts(collections.Counter(c["content_quality"] for c in candidates)),
    }


def collect(
    db_paths: list[Path],
    *,
    out_dir: Path,
    repo_manifest: Path,
    repo_summary: Path,
    seed: int = DEFAULT_SEED,
    samples: int = DEFAULT_SAMPLES,
    min_per_stratum: int = DEFAULT_MIN_PER_STRATUM,
    min_per_source: int = DEFAULT_MIN_PER_SOURCE,
    max_per_source: int = DEFAULT_MAX_PER_SOURCE,
    source_salt: str | None = None,
) -> dict[str, Any]:
    out_dir = out_dir.resolve()
    build_eval_manifest._ensure_private_output_path(out_dir, purpose="受控本地样本目录")
    out_dir.mkdir(parents=True, exist_ok=True)
    if samples < 1 or min_per_stratum < 1 or min_per_source < 1 or max_per_source < 1:
        raise GoldCollectionError("samples/min-per-* 必须为正整数")
    salt = source_salt or secrets.token_hex(16)
    articles_raw, db_stats, _ = load_articles_from_dbs(db_paths)
    candidates, prep = prepare_candidates(articles_raw)
    deduped, dedupe_stats = dedupe_preserving_source_coverage(candidates)
    if samples < 500 or samples > len(deduped):
        raise GoldCollectionError(f"samples 需在 [500, {len(deduped)}] 内")
    selected, selection_meta = select_samples(
        deduped,
        samples=samples,
        seed=seed,
        min_per_source=min_per_source,
        min_per_stratum=min_per_stratum,
        max_per_source=max_per_source,
    )
    split_by_source = _assign_splits_balanced(selected, seed=seed)
    source_ids = {
        src: build_eval_manifest._pseudonymize_source(src, salt)
        for src in sorted({c["source"] for c in candidates})
    }
    if len(set(source_ids.values())) != len(source_ids):
        raise GoldCollectionError("source_id 哈希碰撞，请更换盐")

    articles_out: list[dict[str, Any]] = []
    hash_out: list[dict[str, Any]] = []
    records_public: list[dict[str, Any]] = []
    records_private: list[dict[str, Any]] = []
    source_sample_counts: collections.Counter[str] = collections.Counter()
    seen_record_ids: set[str] = set()
    order = sorted(
        selected,
        key=lambda c: (
            build_eval_manifest.SPLIT_ORDER.index(split_by_source[c["source"]]),
            source_ids[c["source"]],
            c["article_hash"],
        ),
    )
    for cand in order:
        sid = source_ids[cand["source"]]
        split = split_by_source[cand["source"]]
        private_rec = _make_record(cand, source_id=sid, split=split, include_local_locator=True)
        public_rec = _make_record(cand, source_id=sid, split=split, include_local_locator=False)
        rid = private_rec["record_id"]
        if rid in seen_record_ids:
            raise GoldCollectionError("record_id 哈希碰撞")
        seen_record_ids.add(rid)
        source_sample_counts[sid] += 1
        records_private.append(private_rec)
        records_public.append(public_rec)
        articles_out.append({
            "record_id": rid,
            "article_hash": cand["article_hash"],
            "source_id": sid,
            "source": cand["source"],
            "article_id": cand.get("article_id"),
            "url": cand.get("url"),
            "title": cand.get("title") or "",
            "published_at": cand.get("published_at") or "",
            "body": cand.get("body") or "",
            "body_html": cand.get("body_html") or "",
            "content_length": len(cand.get("body") or ""),
            "time_band": cand["time_band"],
            "db_origin": cand.get("db_origin"),
            "stratum": private_rec["stratum"],
            "rules_version": RULES_VERSION,
            "sampling_seed": seed,
        })
        hash_out.append({
            "record_id": rid,
            "article_hash": cand["article_hash"],
            "source_id": sid,
            "split": split,
            "time_band": cand["time_band"],
            "input_sha256": _input_sha256(cand.get("title"), cand.get("body"), cand.get("body_html"), cand.get("published_at")),
        })

    raw_counts = collections.Counter(c["source"] for c in candidates)
    unique_avail: dict[str, set[str]] = collections.defaultdict(set)
    for cand in candidates:
        unique_avail[cand["source"]].add(cand["article_hash"])
    pool_counts = collections.Counter(c["source"] for c in deduped)
    source_availability: dict[str, dict[str, Any]] = {}
    for src in sorted(source_ids):
        sid = source_ids[src]
        source_availability[sid] = {
            "raw_rows": raw_counts[src],
            "unique_hashes_available": len(unique_avail[src]),
            "deduped_pool_size": pool_counts[src],
            "sampled": source_sample_counts.get(sid, 0),
            "split": split_by_source.get(src),
            "selection_class": "low_volume_full_coverage" if pool_counts[src] < 10 else "quota_allocated",
        }

    dim_counts: dict[str, dict[str, int]] = {}
    for dim in ("category", "length_bucket", "html_noise", "content_quality", "time_band"):
        dim_counts[dim] = _sorted_counts(collections.Counter(c[dim] for c in selected))
    cat_by_time: dict[str, dict[str, int]] = {}
    for band in sorted(set(c["time_band"] for c in selected)):
        sub = [c for c in selected if c["time_band"] == band]
        cat_by_time[band] = _sorted_counts(collections.Counter(c["category"] for c in sub))
    cat_by_split: dict[str, dict[str, int]] = {}
    time_by_split: dict[str, dict[str, int]] = {}
    for split in build_eval_manifest.SPLIT_ORDER:
        sub = [r for r in records_public if r["split"] == split]
        cat_by_split[split] = _sorted_counts(collections.Counter(r["stratum"]["category"] for r in sub))
        sub_sel = [c for c in selected if split_by_source[c["source"]] == split]
        time_by_split[split] = _sorted_counts(collections.Counter(c["time_band"] for c in sub_sel))
    split_counts = {split: sum(1 for r in records_public if r["split"] == split) for split in build_eval_manifest.SPLIT_ORDER}
    source_size_hist = _sorted_counts(collections.Counter(str(v) for v in raw_counts.values()))
    checks = {
        "min_samples": len(records_public) >= samples,
        "min_sources": len({r["source_id"] for r in records_public}) >= 50,
        "all_six_categories_min_10": all(dim_counts["category"].get(c, 0) >= min_per_stratum for c in CATEGORIES),
        "all_time_bands_min_10": all(dim_counts["time_band"].get(b, 0) >= min_per_stratum for b in TIME_BANDS),
        "all_dimension_values_min_10": all(
            dim_counts[dim].get(value, 0) >= min_per_stratum
            for dim, values in (
                ("length_bucket", LENGTH_BUCKETS),
                ("html_noise", HTML_LEVELS),
                ("content_quality", QUALITY_LEVELS),
            )
            for value in values
        ),
        "source_grouped_split": all(
            len({r["split"] for r in records_public if r["source_id"] == sid}) == 1
            for sid in {r["source_id"] for r in records_public}
        ),
        "unique_hashes": len({r["article_hash"] for r in records_public}) == len(records_public),
        "human_gold_present": False,
    }
    if not all(v for k, v in checks.items() if k != "human_gold_present"):
        raise GoldCollectionError(f"样本约束检查失败: {checks}")

    summary = {
        "schema_version": "gold-1",
        "dataset": "wp1-gold-private-holdout",
        "rules_version": RULES_VERSION,
        "tool_version": TOOL_VERSION,
        "seed": seed,
        "sample_count": len(records_public),
        "source_count": len({r["source_id"] for r in records_public}),
        "split_counts": split_counts,
        "stratum_counts": dim_counts,
        "category_by_time_band": cat_by_time,
        "category_by_split": cat_by_split,
        "time_band_by_split": time_by_split,
        "source_sample_counts": {k: source_sample_counts.get(k, 0) for k in sorted(source_availability)},
        "source_availability": source_availability,
        "availability": {
            "database_stats": [
                {
                    "label": s["label"],
                    "rows": s["rows"],
                    "source_count": s["source_count"],
                    "overlaps_previous_article_ids": s["overlaps_previous_article_ids"],
                }
                for s in db_stats
            ],
            "union_rows": len(articles_raw),
            "prepared_candidates": prep["prepared"],
            "skipped": prep["skipped"],
            "unique_content_hashes": dedupe_stats["unique_hashes"],
            "duplicate_hash_groups": dedupe_stats["duplicate_hash_groups"],
            "rows_in_duplicate_groups": dedupe_stats["rows_in_duplicate_groups"],
            "duplicate_rows_dropped": dedupe_stats["duplicate_rows_dropped"],
            "multi_source_duplicate_groups": dedupe_stats["multi_source_duplicate_groups"],
            "coverage_reserved_groups": dedupe_stats["coverage_reserved_groups"],
            "source_size_histogram_raw": source_size_hist,
            "population_strata": _population(candidates),
            "deduped_population_strata": _population(deduped),
        },
        "sampling": {
            **{k: v for k, v in selection_meta.items() if k != "source_targets"},
            "source_targets_by_id": {source_ids[src]: target for src, target in sorted(selection_meta["source_targets"].items())},
            "split_assignment": "按来源整组 60/20/20；确定性搜索（4000 trials）兼顾 dev/test 类别≥10 与 test 时间层覆盖，同源不跨 split",
        },
        "rules": {
            "article_hash": "sha256(NFKC-normalized title + chr(31) + NFKC-normalized body)，空白折叠",
            "length_bucket": {"short": f"< {SHORT_MAX} chars", "medium": f"{SHORT_MAX}-{MEDIUM_MAX} chars", "long": f"> {MEDIUM_MAX} chars"},
            "html_noise": {"low": f"body_html 非空且标签数 <= {HTML_LOW_TAGS}", "medium": f"标签数 {HTML_LOW_TAGS + 1}-{HTML_MEDIUM_TAGS}", "high": f"body_html 为空或标签数 > {HTML_MEDIUM_TAGS}"},
            "content_quality": {"partial": f"正文 < {PARTIAL_LEN} 字或结尾截断标记", "noisy": "含替换符/控制符、无中文字符或长 ASCII 串", "clean": "其余"},
            "time_band": {"near_2026q4": ">= 2026-10-01", "mid_2026jan_sep": "2026-01-01..2026-09-30", "far_pre2026": "< 2026-01-01"},
            "category_source": "抽样分层取只读分析库既有 category 字段（机器分析元数据，不是人工 gold，也不进入盲标包输入）",
            "source_pseudonym": "source_id = src- + sha256(private_salt|source)[:10]；盐仅保存在受控本地目录",
        },
        "checks": checks,
        "status": "pending_manual_annotation",
        "human_gold_present": False,
        "annotation_status_counts": {"pending": len(records_public)},
        "manual_annotation_todos": [
            "两名标注者按 fixtures/eval/wp1-annotation-guide.md 与本地 label-schema 独立盲标（annotator-a / annotator-b）",
            "第三方仲裁冲突并填写 arbitration/ disagreements",
            "仅在冻结 test（gold_frozen=true）后运行最终质量评分；未冻结前只能试标",
        ],
    }

    _write_jsonl(out_dir / "articles.private.jsonl", articles_out)
    _write_jsonl(out_dir / "manifest.private.jsonl", records_private)
    _write_jsonl(out_dir / "hash-manifest.jsonl", hash_out)
    candidate_pool_rows = [
        {
            "article_id": c.get("article_id"),
            "article_hash": c["article_hash"],
            "source": c["source"],
            "published_at": c.get("published_at") or "",
            "category": c["category"],
            "length_bucket": c["length_bucket"],
            "html_noise": c["html_noise"],
            "content_quality": c["content_quality"],
            "time_band": c["time_band"],
            "db_origin": c.get("db_origin"),
        }
        for c in sorted(deduped, key=lambda x: (x["source"], x["article_hash"]))
    ]
    _write_jsonl(out_dir / "candidate-pool.private.jsonl", candidate_pool_rows)
    (out_dir / "source-map.private.json").write_text(
        json.dumps({sid: src for src, sid in sorted(source_ids.items(), key=lambda kv: kv[1])}, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    (out_dir / "source-salt.private.txt").write_text(salt + "\n", encoding="utf-8")
    (out_dir / "stratification-report.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    repo_manifest.parent.mkdir(parents=True, exist_ok=True)
    repo_summary.parent.mkdir(parents=True, exist_ok=True)
    _write_jsonl(repo_manifest, records_public)
    repo_summary.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    meta = {
        "schema_version": "gold-1",
        "dataset": "wp1-gold-private-holdout",
        "tool_version": TOOL_VERSION,
        "rules_version": RULES_VERSION,
        "created_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "seed": seed,
        "source_salt_file": "source-salt.private.txt",
        "input_databases": [{"label": s["label"], "path": s["path"], "rows": s["rows"], "source_count": s["source_count"]} for s in db_stats],
        "union_rows": len(articles_raw),
        "sample_count": len(records_public),
        "source_count": len({r["source_id"] for r in records_public}),
        "public_manifest": str(repo_manifest),
        "public_summary": str(repo_summary),
        "local_files": [
            "articles.private.jsonl", "manifest.private.jsonl", "hash-manifest.jsonl",
            "candidate-pool.private.jsonl", "source-map.private.json", "source-salt.private.txt",
            "stratification-report.json",
        ],
        "content_policy": "真实标题/正文/URL/真实来源映射仅在本受控本地目录；仓库 manifest/summary 不含上述内容",
        "human_gold_present": False,
        "annotation_status": "pending_manual_annotation",
    }
    (out_dir / "dataset-meta.json").write_text(json.dumps(meta, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return {
        "summary": summary,
        "out_dir": str(out_dir),
        "repo_manifest": str(repo_manifest),
        "repo_summary": str(repo_summary),
        "records_public": records_public,
    }


def validate_outputs(
    manifest_path: Path,
    summary_path: Path | None = None,
    *,
    local_dir: Path | None = None,
    min_samples: int = 500,
    min_sources: int = 50,
    min_per_stratum: int = 10,
    min_per_source: int = 1,
    require_public: bool = True,
) -> dict[str, Any]:
    records = eval_schema.iter_jsonl(manifest_path)
    validated = build_eval_manifest.validate_manifest(
        records,
        min_samples=min_samples,
        min_sources=min_sources,
        min_per_stratum=min_per_stratum,
        min_per_source=min_per_source,
    )
    if require_public:
        if any(r.get("local_locator") is not None for r in records):
            raise GoldCollectionError("公开 manifest 的 local_locator 必须为 null")
        if any(r.get("annotation", {}).get("status") != "pending" for r in records):
            raise GoldCollectionError("新采集 manifest 必须全部 pending")
        if any(r.get("gold") is not None or r.get("gold_frozen") for r in records):
            raise GoldCollectionError("未人工标注的 manifest 不得带 gold/gold_frozen")
    blob = manifest_path.read_text(encoding="utf-8")
    result = {
        "manifest": str(manifest_path),
        "total": validated["total"],
        "source_count": validated["source_count"],
        "split_counts": validated["split_counts"],
        "min_per_stratum": validated["min_per_stratum"],
        "min_per_source": validated["min_per_source"],
        "unique_hashes": validated["unique_hashes"],
        "public_local_locator_null": all(r.get("local_locator") is None for r in records),
        "all_pending": all(r["annotation"]["status"] == "pending" for r in records),
    }
    if summary_path is not None:
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        if summary.get("sample_count") != len(records):
            raise GoldCollectionError("summary.sample_count 与 manifest 不一致")
        if summary.get("source_count") != validated["source_count"]:
            raise GoldCollectionError("summary.source_count 与 manifest 不一致")
        if summary.get("split_counts") != validated["split_counts"]:
            raise GoldCollectionError("summary.split_counts 与 manifest 不一致")
        if summary.get("human_gold_present") is not False:
            raise GoldCollectionError("summary 不得声称存在人类 gold")
        result["summary_consistent"] = True
        blob += "\n" + summary_path.read_text(encoding="utf-8")
    if local_dir is not None:
        local_dir = local_dir.resolve()
        articles = eval_schema.iter_jsonl(local_dir / "articles.private.jsonl")
        private_manifest = eval_schema.iter_jsonl(local_dir / "manifest.private.jsonl")
        hash_rows = eval_schema.iter_jsonl(local_dir / "hash-manifest.jsonl")
        source_map = json.loads((local_dir / "source-map.private.json").read_text(encoding="utf-8"))
        by_id = {row["record_id"]: row for row in articles}
        if len(by_id) != len(articles):
            raise GoldCollectionError("本地 articles 存在重复 record_id")
        if {r["record_id"] for r in records} != set(by_id):
            raise GoldCollectionError("公开 manifest 与本地 articles 的 record_id 集合不一致")
        if {r["record_id"] for r in records} != {r["record_id"] for r in private_manifest}:
            raise GoldCollectionError("公开与私有 manifest record_id 不一致")
        hash_by_id = {r["record_id"]: r for r in hash_rows}
        if set(hash_by_id) != set(by_id):
            raise GoldCollectionError("hash-manifest 与 articles record_id 不一致")
        for rec in records:
            art = by_id[rec["record_id"]]
            if compute_article_hash(art["title"], art["body"]) != rec["article_hash"]:
                raise GoldCollectionError(f"article_hash 复核失败: {rec['record_id']}")
            if art["article_hash"] != rec["article_hash"]:
                raise GoldCollectionError("本地 article_hash 与 manifest 不一致")
            if _input_sha256(art["title"], art["body"], art["body_html"], art["published_at"]) != hash_by_id[rec["record_id"]]["input_sha256"]:
                raise GoldCollectionError(f"input_sha256 复核失败: {rec['record_id']}")
            if rec["source_id"] not in source_map:
                raise GoldCollectionError("source_map 缺少 source_id")
        leak_terms: list[str] = []
        leak_terms.extend(str(v) for v in source_map.values() if isinstance(v, str) and len(v) >= 3)
        for art in articles:
            title = str(art.get("title") or "").strip()
            body = str(art.get("body") or "").strip()
            if len(title) >= 8:
                leak_terms.append(title)
            if len(body) >= 24:
                leak_terms.append(body[:24])
            url = str(art.get("url") or "").strip()
            if url:
                leak_terms.append(url)
        leaks = [term for term in leak_terms if term and term in blob]
        if leaks:
            raise GoldCollectionError(f"公开 manifest/summary 疑似泄漏真实标题/正文/来源/URL {len(leaks)} 项")
        result.update({
            "local_articles": len(articles),
            "local_hashes_verified": True,
            "public_leak_scan": "clean",
            "source_map_size": len(source_map),
        })
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="WP1 金标准样本采集（只读 SQLite → 受控本地数据集 + 脱敏 manifest）")
    sub = parser.add_subparsers(dest="command", required=True)

    col = sub.add_parser("collect", help="采集并生成本地数据集与脱敏 manifest/summary")
    col.add_argument("--db", action="append", required=True, help="只读 analyzed SQLite 路径，可重复")
    col.add_argument("--out-dir", default=str(DEFAULT_OUT_DIR))
    col.add_argument("--repo-manifest", default=str(DEFAULT_REPO_MANIFEST))
    col.add_argument("--repo-summary", default=str(DEFAULT_REPO_SUMMARY))
    col.add_argument("--seed", type=int, default=DEFAULT_SEED)
    col.add_argument("--samples", type=int, default=DEFAULT_SAMPLES)
    col.add_argument("--min-per-stratum", type=int, default=DEFAULT_MIN_PER_STRATUM)
    col.add_argument("--min-per-source", type=int, default=DEFAULT_MIN_PER_SOURCE)
    col.add_argument("--max-per-source", type=int, default=DEFAULT_MAX_PER_SOURCE)
    col.add_argument("--source-salt", default="", help="受控本地盐；缺省随机生成并只写本地")

    val = sub.add_parser("validate", help="校验 manifest/summary 与（可选）本地数据集完整性")
    val.add_argument("--manifest", default=str(DEFAULT_REPO_MANIFEST))
    val.add_argument("--summary", default=str(DEFAULT_REPO_SUMMARY))
    val.add_argument("--local-dir", default="")
    val.add_argument("--min-samples", type=int, default=500)
    val.add_argument("--min-sources", type=int, default=50)
    val.add_argument("--min-per-stratum", type=int, default=10)
    val.add_argument("--min-per-source", type=int, default=1)
    val.add_argument("--allow-private", action="store_true", help="校验私有 manifest（允许 local_locator 非空）")

    args = parser.parse_args(argv)
    try:
        if args.command == "collect":
            res = collect(
                [Path(p) for p in args.db],
                out_dir=Path(args.out_dir),
                repo_manifest=Path(args.repo_manifest),
                repo_summary=Path(args.repo_summary),
                seed=args.seed,
                samples=args.samples,
                min_per_stratum=args.min_per_stratum,
                min_per_source=args.min_per_source,
                max_per_source=args.max_per_source,
                source_salt=args.source_salt or None,
            )
            s = res["summary"]
            print(json.dumps({
                "ok": True,
                "samples": s["sample_count"],
                "sources": s["source_count"],
                "splits": s["split_counts"],
                "stratum_counts": s["stratum_counts"],
                "out_dir": res["out_dir"],
                "repo_manifest": res["repo_manifest"],
                "repo_summary": res["repo_summary"],
            }, ensure_ascii=False, indent=2))
            return 0
        local_dir = Path(args.local_dir) if args.local_dir else None
        result = validate_outputs(
            Path(args.manifest),
            Path(args.summary) if args.summary else None,
            local_dir=local_dir,
            min_samples=args.min_samples,
            min_sources=args.min_sources,
            min_per_stratum=args.min_per_stratum,
            min_per_source=args.min_per_source,
            require_public=not args.allow_private,
        )
        print(json.dumps({"ok": True, **result}, ensure_ascii=False, indent=2))
        return 0
    except (GoldCollectionError, build_eval_manifest.ManifestError, eval_schema.SchemaValidationError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
