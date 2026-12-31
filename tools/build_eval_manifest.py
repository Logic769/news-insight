"""从本地候选池元数据分层抽样 500 篇评测 manifest（去标识、可复现、不写正文）。

输入候选池只允许元数据字段（article_hash/source/分层维度/可选本地映射位置）；
默认拒绝含 title/body/content/url 等正文字段的输入，避免把真实正文带进仓库。

用法：
    python tools/build_eval_manifest.py build \
      --candidates .local/eval/candidates.private.jsonl \
      --out .local/eval/manifest.private.jsonl \
      --source-map-out .local/eval/source-map.private.json
    python tools/build_eval_manifest.py validate manifest.jsonl
"""

from __future__ import annotations

import argparse
import hashlib
import json
import random
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

_TOOLS_DIR = Path(__file__).resolve().parent
_ROOT = _TOOLS_DIR.parent
_CODE_ROOT = Path(__file__).resolve().parents[1]
if str(_TOOLS_DIR) not in sys.path:
    sys.path.insert(0, str(_TOOLS_DIR))

import eval_schema  # noqa: E402  (工具脚本同目录导入)

DEFAULT_SEED = 20261230
DEFAULT_SAMPLES = 500
DEFAULT_MIN_SOURCES = 50
DEFAULT_MIN_PER_STRATUM = 10
DEFAULT_SOURCE_SALT = "wp1-eval-v1"
SPLIT_ORDER = ("train", "dev", "test")
SPLIT_RATIO = {"train": 0.6, "dev": 0.2, "test": 0.2}
STRATUM_DIMENSIONS = ("category", "length_bucket", "html_noise", "content_quality")
DIMENSION_VALUES: dict[str, tuple[str, ...]] = {
    "category": (
        "project_application",
        "industry_policy",
        "talent_application",
        "enterprise_certification",
        "funding_subsidy",
        "other",
    ),
    "length_bucket": ("short", "medium", "long"),
    "html_noise": ("low", "medium", "high"),
    "content_quality": ("clean", "noisy", "partial"),
}
FORBIDDEN_CONTENT_KEYS = frozenset(eval_schema.CONTENT_FIELDS)
PENDING_NOTE = "人工标注待办：双人独立盲标 + 第三方仲裁 + 冻结 test 后评分"


class ManifestError(ValueError):
    """候选池不满足抽样条件或 manifest 校验失败。"""


def _normalize_hash(raw: Any) -> str:
    if not isinstance(raw, str):
        raise ManifestError("article_hash 必须是字符串")
    text = raw.strip().lower()
    if text.startswith("sha256:"):
        text = text[len("sha256:") :]
    if re.fullmatch(r"[0-9a-f]{64}", text) is None:
        raise ManifestError("article_hash 必须是 64 位十六进制 SHA-256（可带 sha256: 前缀）")
    return "sha256:" + text


def _pseudonymize_source(source: str, salt: str) -> str:
    digest = hashlib.sha256(f"{salt}|{source}".encode()).hexdigest()
    return "src-" + digest[:10]


def _read_candidates(path: Path, *, strip_content: bool) -> list[dict[str, Any]]:
    raw_records: list[Any] = []
    if not path.exists():
        raise ManifestError(f"候选池文件不存在: {path}")
    text = path.read_text(encoding="utf-8").strip()
    if not text:
        raise ManifestError(f"候选池为空: {path}")
    if text.startswith("["):
        try:
            parsed = json.loads(text)
        except json.JSONDecodeError as exc:
            raise ManifestError(f"候选池 JSON 解析失败: {exc}") from exc
        if not isinstance(parsed, list):
            raise ManifestError("候选池 JSON 根节点必须是数组")
        raw_records = parsed
    else:
        for lineno, line in enumerate(text.splitlines(), 1):
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ManifestError(f"候选池第 {lineno} 行 JSON 解析失败: {exc}") from exc
            if not isinstance(obj, dict):
                raise ManifestError(f"候选池第 {lineno} 行必须是 JSON object")
            raw_records.append(obj)

    return [
        _normalize_candidate(raw, idx, strip_content=strip_content)
        for idx, raw in enumerate(raw_records, 1)
    ]


def _normalize_candidate(raw: Any, idx: int, *, strip_content: bool) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise ManifestError(f"候选第 {idx} 条不是 JSON object")
    forbidden = sorted(set(raw) & FORBIDDEN_CONTENT_KEYS)
    if forbidden and not strip_content:
        raise ManifestError(
            f"候选第 {idx} 条包含正文字段 {forbidden}；请先脱敏，或显式加 --strip-content 丢弃这些字段"
        )
    raw_hash = raw.get("article_hash", raw.get("content_hash"))
    raw_source = raw.get("source", raw.get("source_id"))
    if not isinstance(raw_source, str) or not raw_source.strip():
        raise ManifestError(f"候选第 {idx} 条缺少 source")
    stratum_obj = raw.get("stratum")
    stratum_raw: dict[str, Any] = stratum_obj if isinstance(stratum_obj, dict) else {}
    candidate: dict[str, Any] = {
        "article_hash": _normalize_hash(raw_hash),
        "source": raw_source.strip(),
        "local_locator": raw.get("local_locator", raw.get("local_path")),
    }
    for dim in STRATUM_DIMENSIONS:
        value = raw.get(dim, stratum_raw.get(dim))
        allowed = DIMENSION_VALUES[dim]
        if value not in allowed:
            raise ManifestError(f"候选第 {idx} 条的 {dim} 必须是 {list(allowed)} 之一")
        candidate[dim] = value
    if candidate["local_locator"] is not None and not isinstance(candidate["local_locator"], str):
        raise ManifestError(f"候选第 {idx} 条的 local_locator 必须是字符串或 null")
    return candidate


def _dedupe_by_hash(candidates: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
    by_hash: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for cand in candidates:
        by_hash[cand["article_hash"]].append(cand)
    kept: list[dict[str, Any]] = []
    duplicate_groups = 0
    for h in sorted(by_hash):
        group = sorted(
            by_hash[h],
            key=lambda c: (c["source"], c["category"], c["length_bucket"], c["html_noise"], c["content_quality"]),
        )
        if len(group) > 1:
            duplicate_groups += 1
        kept.append(group[0])
    return kept, duplicate_groups


def _choose_sources(
    candidates: list[dict[str, Any]],
    *,
    samples: int,
    min_sources: int,
    min_per_stratum: int,
    seed: int,
    salt: str,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, str], dict[str, int]]:
    rng = random.Random(seed)
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    source_map: dict[str, str] = {}
    for cand in candidates:
        sid = _pseudonymize_source(cand["source"], salt)
        source_map[sid] = cand["source"]
        groups[sid].append(cand)
    if samples < min_sources * min_per_stratum:
        raise ManifestError(
            f"samples={samples} 不足以覆盖 {min_sources} 个来源 × 每来源 {min_per_stratum} 条"
        )
    eligible = sorted(sid for sid, items in groups.items() if len(items) >= min_per_stratum)
    if len(eligible) < min_sources:
        raise ManifestError(
            f"满足每来源至少 {min_per_stratum} 条的来源只有 {len(eligible)} 个，少于 min_sources={min_sources}"
        )
    max_sources = samples // min_per_stratum
    choose_count = min(len(eligible), max_sources)
    shuffled = list(eligible)
    rng.shuffle(shuffled)
    chosen = sorted(shuffled[:choose_count])
    # 每个来源的目标样本数：均分，余数给排序靠前的来源（仍 >= min_per_stratum）。
    base, remainder = divmod(samples, len(chosen))
    targets = {sid: base + (1 if i < remainder else 0) for i, sid in enumerate(chosen)}
    selected_groups = {sid: sorted(groups[sid], key=lambda c: c["article_hash"]) for sid in chosen}
    for sid in chosen:
        rng.shuffle(selected_groups[sid])
    return selected_groups, {sid: source_map[sid] for sid in chosen}, targets


def _select_samples(
    groups: dict[str, list[dict[str, Any]]],
    targets: dict[str, int],
    *,
    samples: int,
    min_per_stratum: int,
    seed: int,
) -> list[dict[str, Any]]:
    rng = random.Random(seed + 1)
    # 每来源候选顺序在 _choose_sources 中已用 seed 打乱；这里再对来源顺序做一次种子化洗牌，
    # 仅影响并列时的选择顺序。
    order = sorted(groups)
    rng.shuffle(order)
    remaining = {sid: list(groups[sid]) for sid in order}
    chosen_sources = set(groups)
    source_counts: Counter[str] = Counter()
    dimension_counts: dict[str, Counter[str]] = {dim: Counter() for dim in STRATUM_DIMENSIONS}
    selected: list[dict[str, Any]] = []

    while len(selected) < samples:
        available = [
            sid
            for sid in chosen_sources
            if source_counts[sid] < targets.get(sid, 0) and remaining[sid]
        ]
        if not available:
            break
        sid = min(available, key=lambda s: (source_counts[s], s))
        cands = remaining[sid]
        best_idx = min(
            range(len(cands)),
            key=lambda i: (
                sum(dimension_counts[dim][cands[i][dim]] for dim in STRATUM_DIMENSIONS),
                dims_tie(dimension_counts, cands[i]),
                i,
            ),
        )
        cand = cands.pop(best_idx)
        selected.append(cand)
        source_counts[sid] += 1
        for dim in STRATUM_DIMENSIONS:
            dimension_counts[dim][cand[dim]] += 1

    if len(selected) < samples:
        raise ManifestError(f"可选候选不足：需要 {samples}，实际选到 {len(selected)}")
    shortfalls: list[str] = []
    for sid in sorted(groups):
        if source_counts[sid] < min_per_stratum:
            shortfalls.append(f"source {sid} 仅 {source_counts[sid]} 条（< {min_per_stratum}）")
    for dim in STRATUM_DIMENSIONS:
        for value in DIMENSION_VALUES[dim]:
            count = dimension_counts[dim][value]
            if count < min_per_stratum:
                shortfalls.append(f"{dim}={value} 仅 {count} 条（< {min_per_stratum}）")
    if shortfalls:
        raise ManifestError("分层样本不足：" + "；".join(shortfalls[:10]))
    return selected


def dims_tie(dimension_counts: dict[str, Counter[str]], cand: dict[str, Any]) -> int:
    """次级并列键：优先补足当前计数最少（最稀缺）的维度取值。"""
    return sum(dimension_counts[dim][cand[dim]] for dim in STRATUM_DIMENSIONS)


def _assign_splits(samples: list[dict[str, Any]], *, seed: int) -> dict[str, str]:
    source_sizes: Counter[str] = Counter(c["source"] for c in samples)
    total = len(samples)
    target_rows = {
        "train": int(total * SPLIT_RATIO["train"]),
        "dev": int(total * SPLIT_RATIO["dev"]),
    }
    target_rows["test"] = total - target_rows["train"] - target_rows["dev"]
    sources = sorted(source_sizes)
    rng = random.Random(seed + 2)
    rng.shuffle(sources)
    assigned: dict[str, str] = {}
    current = {split: 0 for split in SPLIT_ORDER}
    for sid in sources:
        size = source_sizes[sid]
        best_split = max(
            SPLIT_ORDER,
            key=lambda split: (target_rows[split] - current[split], -SPLIT_ORDER.index(split)),
        )
        assigned[sid] = best_split
        current[best_split] += size
    return assigned


def build_manifest(
    candidates: list[dict[str, Any]],
    *,
    samples: int = DEFAULT_SAMPLES,
    seed: int = DEFAULT_SEED,
    min_sources: int = DEFAULT_MIN_SOURCES,
    min_per_stratum: int = DEFAULT_MIN_PER_STRATUM,
    source_salt: str = DEFAULT_SOURCE_SALT,
    include_local_locators: bool = False,
    strip_content: bool = False,
) -> tuple[list[dict[str, Any]], dict[str, Any], dict[str, str]]:
    normalized = [
        _normalize_candidate(raw, idx, strip_content=strip_content)
        for idx, raw in enumerate(candidates, 1)
    ]
    unique, duplicate_groups = _dedupe_by_hash(normalized)
    groups, source_map, targets = _choose_sources(
        unique,
        samples=samples,
        min_sources=min_sources,
        min_per_stratum=min_per_stratum,
        seed=seed,
        salt=source_salt,
    )
    selected = _select_samples(groups, targets, samples=samples, min_per_stratum=min_per_stratum, seed=seed)
    split_by_source = _assign_splits(selected, seed=seed)
    records: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for cand in selected:
        sid = _pseudonymize_source(cand["source"], source_salt)
        record_id = "eval-" + hashlib.sha256(cand["article_hash"].encode("utf-8")).hexdigest()[:12]
        if record_id in seen_ids:
            raise ManifestError("record_id 哈希碰撞，请检查输入 article_hash")
        seen_ids.add(record_id)
        record = {
            "schema_version": "gold-1",
            "record_id": record_id,
            "article_hash": cand["article_hash"],
            "source_id": sid,
            "split": split_by_source[cand["source"]],
            "stratum": {
                "source": sid,
                "category": cand["category"],
                "length_bucket": cand["length_bucket"],
                "html_noise": cand["html_noise"],
                "content_quality": cand["content_quality"],
            },
            "local_locator": cand["local_locator"] if include_local_locators else None,
            "annotation": {"status": "pending", "annotator_a": None, "annotator_b": None, "arbitration": None},
            "gold": None,
            "gold_frozen": False,
            "notes": PENDING_NOTE,
        }
        eval_schema.validate_record(record)
        records.append(record)
    records.sort(
        key=lambda r: (SPLIT_ORDER.index(r["split"]), r["source_id"], r["article_hash"])
    )
    summary = summarize_manifest(records)
    summary.update(
        {
            "seed": seed,
            "source_salt": source_salt,
            "duplicate_hash_groups_dropped": duplicate_groups,
            "candidate_count": len(normalized),
            "unique_candidate_count": len(unique),
            "local_locators_included": bool(include_local_locators),
            "status": "pending_manual_annotation",
            "manual_annotation_todos": [
                "获取 500 篇隔离样本与 50+ 来源授权（仓库内不得含真实正文）",
                "双人独立盲标（annotator_a/annotator_b）",
                "第三方仲裁并填写 arbitration/disagreements",
                "冻结 test（gold_frozen=true）后运行最终质量评分",
            ],
        }
    )
    return records, summary, source_map


def summarize_manifest(records: list[dict[str, Any]]) -> dict[str, Any]:
    dimension_counts: dict[str, dict[str, int]] = {}
    for dim in ("source", *STRATUM_DIMENSIONS):
        counts: Counter[str] = Counter()
        for rec in records:
            key = rec["source_id"] if dim == "source" else rec["stratum"][dim]
            counts[key] += 1
        dimension_counts[dim] = dict(sorted(counts.items()))
    split_counts = Counter(rec["split"] for rec in records)
    status_counts = Counter(rec["annotation"]["status"] for rec in records)
    return {
        "total": len(records),
        "source_count": len({rec["source_id"] for rec in records}),
        "split_counts": {split: split_counts.get(split, 0) for split in SPLIT_ORDER},
        "annotation_status_counts": dict(sorted(status_counts.items())),
        "dimension_counts": dimension_counts,
        "min_per_stratum": min(
            [count for counts in dimension_counts.values() for count in counts.values()] or [0]
        ),
    }


def validate_manifest(
    records: list[dict[str, Any]],
    *,
    min_samples: int = DEFAULT_SAMPLES,
    min_sources: int = DEFAULT_MIN_SOURCES,
    min_per_stratum: int = DEFAULT_MIN_PER_STRATUM,
    min_per_source: int | None = None,
    schema: dict[str, Any] | None = None,
) -> dict[str, Any]:
    source_min = min_per_stratum if min_per_source is None else min_per_source
    errors: list[str] = []
    for i, rec in enumerate(records):
        try:
            eval_schema.validate_record(rec, kind=f"record[{i}]", schema=schema)
        except eval_schema.SchemaValidationError as exc:
            errors.extend(exc.errors[:20])
    if errors:
        raise ManifestError("manifest 记录不符合 schema：" + "；".join(errors[:8]))

    hashes: dict[str, int] = {}
    record_ids: dict[str, int] = {}
    source_splits: dict[str, set[str]] = defaultdict(set)
    source_ids: set[str] = set()
    dimension_counts: dict[str, Counter[str]] = {
        dim: Counter() for dim in STRATUM_DIMENSIONS
    }
    split_counts: Counter[str] = Counter()
    for i, rec in enumerate(records):
        h = rec["article_hash"]
        if h in hashes:
            errors.append(f"record[{i}]: article_hash 与 record[{hashes[h]}] 重复（test 泄漏风险）")
        hashes[h] = i
        rid = rec["record_id"]
        if rid in record_ids:
            errors.append(f"record[{i}]: record_id 与 record[{record_ids[rid]}] 重复")
        record_ids[rid] = i
        sid = rec["source_id"]
        source_ids.add(sid)
        source_splits[sid].add(rec["split"])
        split_counts[rec["split"]] += 1
        for dim in STRATUM_DIMENSIONS:
            dimension_counts[dim][rec["stratum"][dim]] += 1

    if len(records) < min_samples:
        errors.append(f"样本数 {len(records)} < {min_samples}")
    if len(source_ids) < min_sources:
        errors.append(f"来源数 {len(source_ids)} < {min_sources}")
    source_counts = Counter(rec["source_id"] for rec in records)
    for sid, count in sorted(source_counts.items()):
        if count < source_min:
            errors.append(f"来源 {sid} 样本数 {count} < {source_min}")
    for sid, splits in sorted(source_splits.items()):
        if len(splits) > 1:
            errors.append(f"来源 {sid} 跨多个 split: {sorted(splits)}（同源模板泄漏）")
    for dim in STRATUM_DIMENSIONS:
        for value in DIMENSION_VALUES[dim]:
            count = dimension_counts[dim][value]
            if count < min_per_stratum:
                errors.append(f"分层 {dim}={value} 样本数 {count} < {min_per_stratum}")
    if errors:
        raise ManifestError("manifest 校验失败：" + "；".join(errors[:12]))
    summary = summarize_manifest(records)
    summary.update(
        {
            "validated": True,
            "min_samples": min_samples,
            "min_sources": min_sources,
            "min_per_stratum": min_per_stratum,
            "min_per_source": source_min,
            "unique_hashes": len(hashes),
            "source_split_groups": {sid: sorted(splits)[0] for sid, splits in sorted(source_splits.items())},
        }
    )
    return summary


def _load_records(path: Path) -> list[dict[str, Any]]:
    try:
        return eval_schema.iter_jsonl(path)
    except eval_schema.SchemaValidationError as exc:
        raise ManifestError(str(exc)) from exc


def _protected_repo_roots() -> tuple[Path, ...]:
    """返回受保护的仓库根：不可变的代码根 + 当前 _ROOT（只增不减，伪造 _ROOT 无法放松真实根）。"""
    roots: list[Path] = []
    for candidate in (_CODE_ROOT, _ROOT):
        resolved = Path(candidate).resolve()
        if resolved not in roots:
            roots.append(resolved)
    return tuple(roots)


def _ensure_private_output_path(
    path: Path,
    *,
    purpose: str = "含受控本地引用的产物",
    repo_root: Path | None = None,
) -> None:
    """私有产物（source map 或含 local_locator 的 manifest）只允许写仓库外或指定根的 .local/ 下。"""
    resolved = path.resolve()
    roots = (repo_root.resolve(),) if repo_root is not None else _protected_repo_roots()
    for root in roots:
        try:
            rel = resolved.relative_to(root)
        except ValueError:
            continue
        if rel.parts and rel.parts[0] == ".local":
            return
        raise ManifestError(
            f"{purpose}只能写到仓库外或 {root / '.local'} 下，拒绝: {path}"
        )


def _ensure_private_map_path(path: Path) -> None:
    """受控本地映射含真实来源名，拒绝写入仓库内非 .local 的受控路径。"""
    _ensure_private_output_path(path, purpose="source map ")


def _write_jsonl(path: Path, records: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as fh:
        for rec in records:
            fh.write(json.dumps(rec, ensure_ascii=False, sort_keys=False) + "\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="构建/校验 500 篇分层抽样评测 manifest（去标识，无正文）")
    sub = parser.add_subparsers(dest="command", required=True)

    build_p = sub.add_parser("build", help="从本地候选池元数据构建 manifest")
    build_p.add_argument("--candidates", required=True, help="候选池 JSONL/JSON 路径")
    build_p.add_argument("--out", required=True, help="输出 manifest JSONL 路径")
    build_p.add_argument("--summary", default="", help="可选：输出抽样摘要 JSON")
    build_p.add_argument("--source-map-out", default="", help="可选：输出去标识映射（含真实来源名，须放 .local 或仓库外）")
    build_p.add_argument("--seed", type=int, default=DEFAULT_SEED)
    build_p.add_argument("--samples", type=int, default=DEFAULT_SAMPLES)
    build_p.add_argument("--min-sources", type=int, default=DEFAULT_MIN_SOURCES)
    build_p.add_argument("--min-per-stratum", type=int, default=DEFAULT_MIN_PER_STRATUM)
    build_p.add_argument("--source-salt", default=DEFAULT_SOURCE_SALT)
    build_p.add_argument(
        "--include-local-locators",
        action="store_true",
        help="仅限本地私有 manifest：保留 local_locator；--out 必须在仓库外或 .local/ 下",
    )
    build_p.add_argument("--strip-content", action="store_true", help="忽略输入中的正文字段而不是报错")

    val_p = sub.add_parser("validate", help="校验已有 manifest 的 schema、规模、分层与防泄漏约束")
    val_p.add_argument("manifest", help="manifest JSONL 路径")
    val_p.add_argument("--min-samples", type=int, default=DEFAULT_SAMPLES)
    val_p.add_argument("--min-sources", type=int, default=DEFAULT_MIN_SOURCES)
    val_p.add_argument("--min-per-stratum", type=int, default=DEFAULT_MIN_PER_STRATUM)
    val_p.add_argument(
        "--min-per-source",
        type=int,
        default=None,
        help="每个来源的样本下限（默认与 --min-per-stratum 相同；用于低产来源全覆盖场景显式设 1）",
    )

    args = parser.parse_args(argv)
    try:
        if args.command == "build":
            if args.samples < 1 or args.min_sources < 1 or args.min_per_stratum < 1:
                raise ManifestError("samples/min-sources/min-per-stratum 必须为正整数")
            candidates = _read_candidates(Path(args.candidates), strip_content=args.strip_content)
            records, summary, source_map = build_manifest(
                candidates,
                samples=args.samples,
                seed=args.seed,
                min_sources=args.min_sources,
                min_per_stratum=args.min_per_stratum,
                source_salt=args.source_salt,
                include_local_locators=args.include_local_locators,
            )
            validate_manifest(
                records,
                min_samples=args.samples,
                min_sources=args.min_sources,
                min_per_stratum=args.min_per_stratum,
            )
            out_path = Path(args.out)
            if args.include_local_locators:
                _ensure_private_output_path(
                    out_path, purpose="含 local_locator 的私有 manifest "
                )
            _write_jsonl(out_path, records)
            if args.summary:
                summary_path = Path(args.summary)
                summary_path.parent.mkdir(parents=True, exist_ok=True)
                summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
            if args.source_map_out:
                map_path = Path(args.source_map_out)
                _ensure_private_map_path(map_path)
                map_path.parent.mkdir(parents=True, exist_ok=True)
                map_path.write_text(
                    json.dumps(dict(sorted(source_map.items())), ensure_ascii=False, indent=2) + "\n",
                    encoding="utf-8",
                )
            print(
                f"OK: {summary['total']} 条，{summary['source_count']} 个来源，"
                f"split={summary['split_counts']}，输出 {out_path}"
            )
            return 0
        records = _load_records(Path(args.manifest))
        summary = validate_manifest(
            records,
            min_samples=args.min_samples,
            min_sources=args.min_sources,
            min_per_stratum=args.min_per_stratum,
            min_per_source=args.min_per_source,
        )
        print(
            f"OK: {summary['total']} 条，{summary['source_count']} 个来源，"
            f"每层最小 {summary['min_per_stratum']} 条，每来源最小 {summary['min_per_source']} 条，"
            f"split={summary['split_counts']}"
        )
        return 0
    except (ManifestError, eval_schema.SchemaValidationError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
