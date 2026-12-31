"""WP8 insight 隔离基准：固定 5000 条 + 确定性向量，输出 EXPLAIN/耗时/库大小/正确性。

安全与隔离：
- 只使用临时目录（tempfile）或 --out-dir 指向的仓库外/.local 目录；不读生产 DB、不联网、
  不调用 LLM/embedding 模型（向量是固定算法生成的确定性假向量，只用于 DB 热路径基准）。
- 生成的 JSON/Markdown 只包含聚合指标、EXPLAIN QUERY PLAN、版本/大小/计数，不含文章
  标题/正文/URL，也不含筛选参数的具体取值。

用法：
    python tools/wp8_insight_bench.py --rows 5000 --seed 20261230 --iterations 20 \
      --out-dir .local/wp8-insight-bench
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import platform
import sqlite3
import statistics
import sys
import tempfile
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import numpy as np

_TOOLS_DIR = Path(__file__).resolve().parent
_ROOT = _TOOLS_DIR.parent
for _path in (_TOOLS_DIR, _ROOT):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

import generate_perf_dataset  # noqa: E402

from app import accounts, db, tagging  # noqa: E402

DEFAULT_ROWS = 5000
DEFAULT_SEED = 20261230
DEFAULT_ITERATIONS = 20
DEFAULT_WARMUP = 2
DEFAULT_WRITE_ROUNDS = 20
DEFAULT_OUT_DIR = Path(".local/wp8-insight-bench")
EMBED_MODEL = "wp8-bench-deterministic-embed"
EMBED_DIM = 8
DATE_FROM = "2026-11-01"
DATE_TO = "2026-12-30"
NEW_INDEXES = (
    "idx_analyzed_category_time",
    "idx_analyzed_source_time_id",
    "idx_analyzed_band_time",
    "idx_analyzed_industry_time",
)
KEYWORD_SCENARIOS = (
    ("keyword_2char", "补贴", True),
    ("keyword_4char", "专精特新", True),
    ("keyword_no_result", "绝无此项基准词", False),
)
_METADATA_FIELDS = (
    "article_id", "source", "url", "title", "published_at", "published_at_utc",
    "content_length", "category", "category_confidence", "category_engine",
    "industry", "industry_confidence", "industry_engine", "relevance_score",
    "relevance_engine", "relevance_reason", "value_score", "value_band", "category_fit",
    "value_engine", "value_reason", "value_score_version", "tag_engine", "analyzed_at",
)


class BenchError(ValueError):
    """基准参数/隔离目录不安全。"""


def _guard_out_dir(out_dir: Path) -> Path:
    resolved = out_dir.resolve()
    root = _ROOT.resolve()
    for name in ("data", "data_live", "backups", ".env"):
        protected = (root / name).resolve()
        if resolved == protected or protected in resolved.parents:
            raise BenchError(f"拒绝写入受保护路径: {out_dir}")
    try:
        rel = resolved.relative_to(root)
    except ValueError:
        return resolved
    if not rel.parts or rel.parts[0] != ".local":
        raise BenchError(f"报告只能写到仓库外或 .local 下，拒绝: {out_dir}")
    return resolved


def _clone_db(src: Path, dst: Path) -> None:
    src_conn = sqlite3.connect(str(src))
    dst_conn = sqlite3.connect(str(dst))
    try:
        src_conn.backup(dst_conn)
    finally:
        dst_conn.close()
        src_conn.close()


def _add_deterministic_embeddings(conn: sqlite3.Connection, *, seed: int) -> int:
    rows = conn.execute("SELECT article_id FROM analyzed_articles ORDER BY article_id").fetchall()
    payload: list[tuple[str, str, int, bytes, str, str]] = []
    for row in rows:
        aid = str(row[0])
        digest = hashlib.sha256(f"{seed}:{aid}".encode()).digest()
        raw = [((digest[i % len(digest)] / 255.0) * 2.0 - 1.0) for i in range(EMBED_DIM)]
        norm = math.sqrt(sum(value * value for value in raw)) or 1.0
        vec = np.asarray([value / norm for value in raw], dtype="<f4")
        text_hash = hashlib.sha256(f"{EMBED_MODEL}:{aid}".encode()).hexdigest()[:16]
        payload.append((aid, EMBED_MODEL, EMBED_DIM, vec.tobytes(), text_hash, "2026-12-30T00:00:00Z"))
    conn.executemany(
        "INSERT INTO article_embeddings (article_id, model, dim, vector, text_hash, created_at)"
        " VALUES (?,?,?,?,?,?)"
        " ON CONFLICT(article_id) DO UPDATE SET model = excluded.model, dim = excluded.dim,"
        " vector = excluded.vector, text_hash = excluded.text_hash, created_at = excluded.created_at",
        payload,
    )
    conn.commit()
    return len(payload)


def _db_size(conn: sqlite3.Connection, path: Path) -> dict[str, int]:
    try:
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    except sqlite3.Error:
        pass
    page_count = int(conn.execute("PRAGMA page_count").fetchone()[0])
    page_size = int(conn.execute("PRAGMA page_size").fetchone()[0])
    freelist = int(conn.execute("PRAGMA freelist_count").fetchone()[0])

    def _size(candidate: Path) -> int:
        return candidate.stat().st_size if candidate.exists() else 0

    return {
        "db_bytes": _size(path),
        "wal_bytes": _size(Path(str(path) + "-wal")),
        "shm_bytes": _size(Path(str(path) + "-shm")),
        "page_count": page_count,
        "page_size": page_size,
        "freelist_count": freelist,
        "allocated_bytes": page_count * page_size,
        "effective_bytes": (page_count - freelist) * page_size,
    }


def _stats_from_samples(samples_ms: list[float]) -> dict[str, Any]:
    ordered = sorted(samples_ms)
    index = min(len(ordered) - 1, max(0, math.ceil(0.95 * len(ordered)) - 1))
    return {
        "samples": len(ordered),
        "min_ms": round(ordered[0], 4),
        "median_ms": round(statistics.median(ordered), 4),
        "mean_ms": round(statistics.mean(ordered), 4),
        "p95_ms": round(ordered[index], 4),
        "max_ms": round(ordered[-1], 4),
    }


def _time_call(fn: Callable[[], Any], *, iterations: int, warmup: int) -> dict[str, Any]:
    for _ in range(max(0, warmup)):
        fn()
    samples: list[float] = []
    for _ in range(iterations):
        start = time.perf_counter()
        fn()
        samples.append((time.perf_counter() - start) * 1000.0)
    return _stats_from_samples(samples)


def _pick_filter_values(conn: sqlite3.Connection) -> dict[str, Any]:
    def _first(sql: str) -> str:
        row = conn.execute(sql).fetchone()
        return str(row[0]) if row and row[0] is not None else ""

    total = int(conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0])
    return {
        "total": total,
        "category": _first(
            "SELECT category FROM analyzed_articles WHERE category IS NOT NULL"
            " GROUP BY category ORDER BY COUNT(*) DESC, category LIMIT 1"
        ),
        "source": _first(
            "SELECT source FROM analyzed_articles WHERE source IS NOT NULL AND source <> ''"
            " GROUP BY source ORDER BY COUNT(*) DESC, source LIMIT 1"
        ),
        "industry": _first(
            "SELECT industry FROM analyzed_articles WHERE industry IS NOT NULL"
            " GROUP BY industry ORDER BY COUNT(*) DESC, industry LIMIT 1"
        ),
        "detail_id": _first(
            f"SELECT a.article_id FROM analyzed_articles a"
            f" ORDER BY {db._LIST_ORDERS['published_desc']} LIMIT 1"
        ),
    }


def _semantic_candidate_sql(*, with_body: bool) -> str:
    columns = [
        "a.article_id", "a.source", "a.url", "a.title", "a.published_at", "a.published_at_utc",
        "a.content_length", "a.category", "a.category_confidence", "a.category_engine",
        "a.industry", "a.industry_confidence", "a.industry_engine",
        "a.relevance_score", "a.relevance_engine", "a.relevance_reason",
        "a.value_score", "a.value_band", "a.category_fit", "a.value_engine", "a.value_reason",
        "a.value_score_version", "a.tag_engine", "a.analyzed_at",
    ]
    if with_body:
        columns.extend(["a.title_norm", "a.body_norm", "a.body"])
    columns.extend(["e.vector", "e.dim"])
    return (
        "SELECT " + ", ".join(columns)
        + " FROM analyzed_articles a JOIN article_embeddings e ON e.article_id = a.article_id"
        + " WHERE e.model = ?"
    )


def _build_scenarios(
    conn: sqlite3.Connection, ctx: dict[str, Any]
) -> dict[str, Callable[[], Any]]:
    total = int(ctx["total"])
    category = str(ctx["category"])
    source = str(ctx["source"])
    industry = str(ctx["industry"])
    detail_id = str(ctx["detail_id"])
    since = db.normalize_day(DATE_FROM)
    until = db.normalize_day_end(DATE_TO)
    tags = ctx["tags"]
    category_order = ctx["category_order"]
    scenarios: dict[str, Callable[[], Any]] = {
        "list_default": lambda: db.list_analyzed(
            conn, tag=None, limit=20, offset=0, sort="published_desc"
        ),
        "detail": lambda: db.get_article(conn, detail_id),
        "list_page10": lambda: db.list_analyzed(
            conn, tag=None, limit=20, offset=180, sort="published_desc"
        ),
        "filter_category_date": lambda: db.list_analyzed(
            conn, tag=None, limit=20, offset=0, category=[category],
            published_from=since, published_to=until, sort="published_desc",
        ),
        "filter_source_date": lambda: db.list_analyzed(
            conn, tag=None, limit=20, offset=0, sources=[source],
            published_from=since, published_to=until, sort="published_desc",
        ),
        "filter_band": lambda: db.list_analyzed(
            conn, tag=None, limit=20, offset=0, value_band="high",
            value_active=True, sort="published_desc",
        ),
        "filter_industry": lambda: db.list_analyzed(
            conn, tag=None, limit=20, offset=0, industry=[industry], sort="published_desc",
        ),
        "offset_past_end_new": lambda: db.list_analyzed(
            conn, tag=None, limit=20, offset=total, sort="published_desc"
        ),
        "semantic_candidates_light": lambda: conn.execute(
            _semantic_candidate_sql(with_body=False), [EMBED_MODEL]
        ).fetchall(),
        "semantic_candidates_with_body": lambda: conn.execute(
            _semantic_candidate_sql(with_body=True), [EMBED_MODEL]
        ).fetchall(),
    }
    legacy_order = db._LIST_ORDERS["published_desc"]
    legacy_offset_sql = (
        f"SELECT {db._LIST_COLUMNS} FROM analyzed_articles a"
        f" ORDER BY {legacy_order} LIMIT ? OFFSET ?"
    )
    scenarios["offset_past_end_legacy_select"] = lambda: conn.execute(
        legacy_offset_sql, [20, total]
    ).fetchall()

    def _keyword_scenario(query_text: str) -> Callable[[], Any]:
        def _run() -> Any:
            return db.search_grouped(
                conn, raw_query=query_text, tags=tags, category_order=category_order
            )

        return _run

    for label, query_text, _expect in KEYWORD_SCENARIOS:
        scenarios[label] = _keyword_scenario(query_text)
    return scenarios


def _explain_sql(conn: sqlite3.Connection, sql: str, args: list[Any] | tuple[Any, ...] = ()) -> list[str]:
    rows = conn.execute("EXPLAIN QUERY PLAN " + sql, list(args)).fetchall()
    return [str(row[3]) for row in rows]


def _collect_explain(conn: sqlite3.Connection, ctx: dict[str, Any]) -> dict[str, list[str]]:
    total = int(ctx["total"])
    since = db.normalize_day(DATE_FROM)
    until = db.normalize_day_end(DATE_TO)
    time_clauses, time_args = db._time_clauses(since, until)
    order = db._LIST_ORDERS["published_desc"]

    def _list_sql(where: str, limit: int = 20, offset: int = 0) -> str:
        clause = f" WHERE {where}" if where else ""
        return (
            f"SELECT {db._LIST_COLUMNS} FROM analyzed_articles a{clause}"
            f" ORDER BY {order} LIMIT ? OFFSET ?"
        )

    plans: dict[str, list[str]] = {
        "list_default": _explain_sql(conn, _list_sql(""), [20, 0]),
        "list_page10": _explain_sql(conn, _list_sql(""), [20, 180]),
    }
    for label, clauses, args in (
        ("filter_category_date", ["a.category IN (?)"], [ctx["category"]]),
        ("filter_source_date", ["a.source IN (?)"], [ctx["source"]]),
        ("filter_band", ["a.value_band = ?"], ["high"]),
        ("filter_industry", ["COALESCE(a.industry, '') IN (?)"], [ctx["industry"]]),
    ):
        where = " AND ".join([*clauses, *time_clauses]) if label.endswith("_date") else clauses[0]
        plan_args = [*args, *time_args] if label.endswith("_date") else list(args)
        plans[label] = _explain_sql(conn, _list_sql(where), [*plan_args, 20, 0])
    plans["offset_past_end_legacy_select"] = _explain_sql(
        conn,
        f"SELECT {db._LIST_COLUMNS} FROM analyzed_articles a ORDER BY {order} LIMIT ? OFFSET ?",
        [20, total],
    )
    plans["semantic_candidates_light"] = _explain_sql(
        conn, _semantic_candidate_sql(with_body=False), [EMBED_MODEL]
    )
    plans["semantic_candidates_with_body"] = _explain_sql(
        conn, _semantic_candidate_sql(with_body=True), [EMBED_MODEL]
    )
    return plans


def _write_bench_row(conn: sqlite3.Connection, article_id: str, round_no: int, item_no: int) -> None:
    body = f"wp8 benchmark write payload {round_no}-{item_no} " + ("x" * 200)
    db.save_analysis(
        conn,
        article_id=article_id,
        source="wp8-bench-write",
        url=f"https://bench.invalid/{article_id}",
        title=f"WP8 bench write {round_no}-{item_no}",
        published_at="2026-12-30 00:00:00",
        published_at_utc="2026-12-30 00:00:00",
        content_length=len(body),
        tag_engine="rules",
        extract_engine="rules",
        tags=[
            ("subsidy", 0.9, "bench-evidence", "rules"),
            ("policy_release", 0.6, "bench-evidence", "rules"),
        ],
        extractions=[("funding_subsidy", "funding_amount", "100万元", "bench", 0.9, True)],
        category="funding_subsidy",
        category_confidence=0.9,
        category_engine="rules",
        industry="new_energy",
        industry_confidence=0.8,
        industry_engine="rules",
        relevance_score=0.8,
        relevance_engine="rules",
        relevance_reason="bench",
        body=body,
        commit=False,
    )


def _measure_batch_write(
    conn: sqlite3.Connection, *, prefix: str, rounds: int
) -> dict[str, Any]:
    samples: list[float] = []
    for round_no in range(rounds):
        start = time.perf_counter()
        for item_no in range(10):
            _write_bench_row(conn, f"{prefix}-{round_no}-{item_no}", round_no, item_no)
        conn.commit()
        samples.append((time.perf_counter() - start) * 1000.0)
    return _stats_from_samples(samples)


def _verify_write_batch(conn: sqlite3.Connection, *, prefix: str, rounds: int) -> dict[str, Any]:
    expected = rounds * 10
    count = int(
        conn.execute(
            "SELECT COUNT(*) FROM analyzed_articles WHERE article_id LIKE ?", [f"{prefix}-%"]
        ).fetchone()[0]
    )
    assert count == expected, (prefix, count, expected)
    sample_id = f"{prefix}-0-0"
    detail = db.get_article(conn, sample_id)
    assert detail is not None and detail.get("body")
    assert len(detail.get("tags") or []) == 2
    assert len(detail.get("extractions") or {}) == 1
    # 同批重放幂等：同 ID 覆盖而非新增，tags 不累积。
    for item_no in range(10):
        _write_bench_row(conn, f"{prefix}-0-{item_no}", 0, item_no)
    conn.commit()
    count_after = int(
        conn.execute(
            "SELECT COUNT(*) FROM analyzed_articles WHERE article_id LIKE ?", [f"{prefix}-%"]
        ).fetchone()[0]
    )
    assert count_after == expected
    detail_after = db.get_article(conn, sample_id)
    assert detail_after is not None and len(detail_after.get("tags") or []) == 2
    return {
        "inserted_rows": count,
        "replay_idempotent": True,
        "tags_replaced_not_accumulated": True,
        "extractions_present": True,
    }


def _paginate_ids(conn: sqlite3.Connection, **kwargs: Any) -> tuple[list[str], int, int]:
    ids: list[str] = []
    first_total: int | None = None
    first_undated: int | None = None
    offset = 0
    while True:
        rows, total, undated = db.list_analyzed(conn, tag=None, limit=200, offset=offset, **kwargs)
        if first_total is None:
            first_total, first_undated = total, undated
        assert total == first_total and undated == first_undated
        if not rows:
            break
        ids.extend(str(row["article_id"]) for row in rows)
        offset += len(rows)
        if offset >= total:
            break
    assert first_total is not None and len(ids) == first_total
    return ids, first_total, int(first_undated or 0)


def _expected_ids(conn: sqlite3.Connection, where: str, args: list[Any]) -> list[str]:
    sql = (
        f"SELECT a.article_id FROM analyzed_articles a WHERE {where}"
        f" ORDER BY {db._LIST_ORDERS['published_desc']}"
    )
    return [str(row[0]) for row in conn.execute(sql, args).fetchall()]


def _semantic_equivalence_check(conn: sqlite3.Connection) -> dict[str, Any]:
    light = conn.execute(_semantic_candidate_sql(with_body=False), [EMBED_MODEL]).fetchall()
    heavy = conn.execute(_semantic_candidate_sql(with_body=True), [EMBED_MODEL]).fetchall()

    def _metadata(rows: list[sqlite3.Row]) -> dict[str, tuple[Any, ...]]:
        # sqlite3.Row 的键来自 SELECT 列名；统一按 _METADATA_FIELDS 取。
        return {str(row["article_id"]): tuple(row[name] for name in _METADATA_FIELDS) for row in rows}

    light_map = _metadata(light)
    heavy_map = _metadata(heavy)
    assert light_map == heavy_map
    assert len(light_map) == len(heavy_map)
    return {
        "metadata_equal_with_and_without_body": True,
        "candidate_rows": len(light_map),
        "body_scan_avoided_in_light_query": True,
        "metadata_field_count": len(_METADATA_FIELDS),
    }


def _permission_isolation_check(conn: sqlite3.Connection, ctx: dict[str, Any]) -> dict[str, Any]:
    user1 = accounts.create_user(
        conn,
        username="wp8_bench_user_a",
        display_name="U1",
        department="bench",
        role="user",
        password_hash="not-a-real-hash",
        password_salt="not-a-real-salt",
        password_iterations=1,
    )
    user2 = accounts.create_user(
        conn,
        username="wp8_bench_user_b",
        display_name="U2",
        department="bench",
        role="user",
        password_hash="not-a-real-hash",
        password_salt="not-a-real-salt",
        password_iterations=1,
    )
    ids = conn.execute(
        f"SELECT a.article_id FROM analyzed_articles a ORDER BY {db._LIST_ORDERS['published_desc']} LIMIT 2"
    ).fetchall()
    aid1, aid2 = str(ids[0][0]), str(ids[1][0])
    uid1, uid2 = int(user1["id"]), int(user2["id"])
    assert accounts.add_favorite(conn, user_id=uid1, article_id=aid1)
    assert accounts.add_favorite(conn, user_id=uid2, article_id=aid2)
    accounts.record_history(conn, user_id=uid1, article_id=aid1)
    accounts.record_history(conn, user_id=uid2, article_id=aid2)
    accounts.record_search(conn, user_id=uid1, query="bench alpha", result_count=1)
    accounts.record_search(conn, user_id=uid2, query="bench beta", result_count=2)
    fav1 = {row["article_id"] for row in accounts.list_favorites(conn, user_id=uid1)[0]}
    fav2 = {row["article_id"] for row in accounts.list_favorites(conn, user_id=uid2)[0]}
    hist1 = {row["article_id"] for row in accounts.list_history(conn, user_id=uid1)[0]}
    hist2 = {row["article_id"] for row in accounts.list_history(conn, user_id=uid2)[0]}
    sh1 = {row["query"] for row in accounts.list_search_history(conn, user_id=uid1)[0]}
    sh2 = {row["query"] for row in accounts.list_search_history(conn, user_id=uid2)[0]}
    assert fav1 == {aid1} and fav2 == {aid2}
    assert hist1 == {aid1} and hist2 == {aid2}
    assert sh1 == {"bench alpha"} and sh2 == {"bench beta"}
    assert accounts.list_favorites(conn, user_id=999999)[1] == 0
    return {
        "favorites_isolated": True,
        "history_isolated": True,
        "search_history_isolated": True,
        "unknown_user_empty": True,
        "isolated_users": 2,
    }


def run_correctness_checks(
    conn: sqlite3.Connection, *, expected_rows: int, tags: list[Any], category_order: tuple[str, ...]
) -> dict[str, Any]:
    ctx = _pick_filter_values(conn)
    assert int(ctx["total"]) == expected_rows
    checks: dict[str, Any] = {}

    snapshot_ids = [
        str(row[0])
        for row in conn.execute(
            f"SELECT a.article_id FROM analyzed_articles a ORDER BY {db._LIST_ORDERS['published_desc']}"
        ).fetchall()
    ]
    assert len(snapshot_ids) == expected_rows
    assert len(set(snapshot_ids)) == expected_rows
    paged, total, undated = _paginate_ids(conn, sort="published_desc")
    assert total == expected_rows and undated == 0
    assert paged == snapshot_ids
    checks["default_pagination_equals_snapshot"] = True

    page10, total10, _ = db.list_analyzed(conn, tag=None, limit=20, offset=180, sort="published_desc")
    assert total10 == expected_rows
    assert [str(row["article_id"]) for row in page10] == snapshot_ids[180:200]
    for limit in (1, 20, 100, 200):
        rows, _, _ = db.list_analyzed(conn, tag=None, limit=limit, offset=0, sort="published_desc")
        assert [str(row["article_id"]) for row in rows] == snapshot_ids[:limit]
    rows_end, total_end, _ = db.list_analyzed(
        conn, tag=None, limit=20, offset=expected_rows, sort="published_desc"
    )
    assert rows_end == [] and total_end == expected_rows
    rows_over, total_over, _ = db.list_analyzed(
        conn, tag=None, limit=20, offset=expected_rows + 1, sort="published_desc"
    )
    assert rows_over == [] and total_over == expected_rows
    checks["page10_and_boundaries_match"] = True

    # tie-breaker：同时间行按 article_id DESC 稳定排序。
    time_rows = conn.execute(
        f"SELECT a.article_id, {db._TIME_EXPR} AS t FROM analyzed_articles a"
        f" ORDER BY {db._LIST_ORDERS['published_desc']}"
    ).fetchall()
    groups: dict[str, list[str]] = {}
    for row in time_rows:
        groups.setdefault(str(row["t"]), []).append(str(row["article_id"]))
    tie_groups = [ids for ids in groups.values() if len(ids) > 1]
    for ids in tie_groups:
        assert ids == sorted(ids, reverse=True)
    checks["tie_breaker_article_id_desc"] = True
    checks["tie_groups"] = len(tie_groups)
    checks["max_tie_group"] = max((len(ids) for ids in tie_groups), default=1)

    since = db.normalize_day(DATE_FROM)
    until = db.normalize_day_end(DATE_TO)
    assert since is not None and until is not None
    category = str(ctx["category"])
    source = str(ctx["source"])
    industry = str(ctx["industry"])
    date_sql = f"{db._DAY_EXPR} >= ? AND {db._DAY_EXPR} < ? AND NOT {db._DAY_MISSING_SQL}"
    date_args = [since[:10], until[:10]]
    filter_cases: list[tuple[str, dict[str, Any], str, list[Any], str | None, list[Any]]] = [
        (
            "category_date",
            {"category": [category], "published_from": since, "published_to": until},
            f"a.category IN (?) AND {date_sql}",
            [category, *date_args],
            "a.category IN (?)",
            [category],
        ),
        (
            "source_date",
            {"sources": [source], "published_from": since, "published_to": until},
            f"a.source IN (?) AND {date_sql}",
            [source, *date_args],
            "a.source IN (?)",
            [source],
        ),
        (
            "band",
            {"value_band": "high", "value_active": True},
            "a.value_band = ?",
            ["high"],
            None,
            [],
        ),
        (
            "industry",
            {"industry": [industry]},
            "COALESCE(a.industry, '') IN (?)",
            [industry],
            None,
            [],
        ),
    ]
    filter_summary: dict[str, Any] = {}
    for label, kwargs, where, args, base_where, base_args in filter_cases:
        expected = _expected_ids(conn, where, args)
        got, got_total, got_undated = _paginate_ids(conn, sort="published_desc", **kwargs)
        assert got == expected, label
        assert got_total == len(expected), label
        if base_where is not None:
            expected_undated = int(
                conn.execute(
                    f"SELECT COUNT(*) FROM analyzed_articles a WHERE {base_where} AND {db._DAY_MISSING_SQL}",
                    base_args,
                ).fetchone()[0]
            )
            assert got_undated == expected_undated, (label, got_undated, expected_undated)
        else:
            assert got_undated == 0, label
        filter_summary[label] = {"rows": got_total, "undated_excluded": got_undated}
    empty_rows, empty_total, _ = db.list_analyzed(
        conn, tag=None, limit=20, offset=0, category=[], sort="published_desc"
    )
    assert empty_rows == [] and empty_total == 0
    filter_summary["empty_category"] = {"rows": 0}
    checks["filtered_pagination_and_totals"] = filter_summary

    list_row = db.list_analyzed(conn, tag=None, limit=1, offset=0, sort="published_desc")[0][0]
    detail = db.get_article(conn, str(list_row["article_id"]))
    assert detail is not None
    for field in (
        "title", "source", "url", "published_at", "published_at_utc",
        "category", "value_score", "value_band",
    ):
        assert list_row.get(field) == detail.get(field), field
    assert "body" not in list_row and "body_html" not in list_row
    assert "body" in detail
    checks["list_detail_consistent_and_list_hides_body"] = True

    keyword_summary: dict[str, int] = {}
    for label, query_text, expect_rows in KEYWORD_SCENARIOS:
        result = db.search_grouped(
            conn, raw_query=query_text, tags=tags, category_order=category_order
        )
        total_kw = int(result["total"])
        if expect_rows:
            assert total_kw > 0, label
        else:
            assert total_kw == 0 and int(result["returned"]) == 0, label
        for group in result["groups"]:
            for item in group["items"]:
                assert "body" not in item
        keyword_summary[label] = total_kw
    checks["keyword_shapes_and_totals"] = keyword_summary

    checks["semantic_candidate_metadata_equivalence"] = _semantic_equivalence_check(conn)
    checks["permission_isolation"] = _permission_isolation_check(conn, ctx)
    return checks


def _build_ctx(conn: sqlite3.Connection) -> dict[str, Any]:
    ctx = _pick_filter_values(conn)
    vocab_dir = _ROOT / "app" / "vocab"
    _payload, tags = tagging.load_vocab(vocab_dir)
    _cat_payload, categories = tagging.load_categories(vocab_dir)
    ctx["tags"] = tags
    ctx["category_order"] = tuple(category.id for category in categories)
    return ctx


def run_benchmark(
    *,
    rows: int = DEFAULT_ROWS,
    seed: int = DEFAULT_SEED,
    iterations: int = DEFAULT_ITERATIONS,
    warmup: int = DEFAULT_WARMUP,
    write_rounds: int = DEFAULT_WRITE_ROUNDS,
) -> dict[str, Any]:
    if rows < 1:
        raise BenchError("rows 必须为正整数")
    if iterations < 1:
        raise BenchError("iterations 必须 >= 1")
    if warmup < 0:
        raise BenchError("warmup 不能为负")
    if write_rounds < 1:
        raise BenchError("write-rounds 必须 >= 1")
    with tempfile.TemporaryDirectory(prefix="wp8-insight-bench-") as tmpdir:
        temp = Path(tmpdir)
        stats = generate_perf_dataset.generate_dataset(
            temp / "data", seed=seed, count=rows, force=True
        )
        base_db = temp / "data" / generate_perf_dataset.DB_FILENAME
        setup_conn = db.connect(base_db)
        try:
            embedding_count = _add_deterministic_embeddings(setup_conn, seed=seed)
            setup_conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        finally:
            setup_conn.close()

        old_db = temp / "old.db"
        _clone_db(base_db, old_db)
        conn = db.connect(old_db)
        try:
            for name in NEW_INDEXES:
                conn.execute(f"DROP INDEX IF EXISTS {name}")
            conn.commit()
        finally:
            conn.close()
        conn = db.connect(old_db)
        try:
            conn.execute("VACUUM")
            conn.commit()
        finally:
            conn.close()

        migrate_db = temp / "migrate.db"
        _clone_db(old_db, migrate_db)
        migration_start = time.perf_counter()
        db.init_db(migrate_db)
        migration_ms = (time.perf_counter() - migration_start) * 1000.0
        migrate_conn = db.connect(migrate_db)
        try:
            migrate_indexes = {
                str(row[0])
                for row in migrate_conn.execute("SELECT name FROM sqlite_master WHERE type='index'")
            }
            assert set(NEW_INDEXES) <= migrate_indexes
        finally:
            migrate_conn.close()

        old_conn = db.connect(old_db)
        try:
            ctx = _build_ctx(old_conn)
            old_size = _db_size(old_conn, old_db)
            explain_before = _collect_explain(old_conn, ctx)
            scenarios = _build_scenarios(old_conn, ctx)
            timings_before = {
                name: _time_call(fn, iterations=iterations, warmup=warmup)
                for name, fn in scenarios.items()
            }
            write_before = _measure_batch_write(old_conn, prefix="wp8-bench-write-before", rounds=write_rounds)
        finally:
            old_conn.close()

        base_conn = db.connect(base_db)
        try:
            ctx = _build_ctx(base_conn)
            final_size = _db_size(base_conn, base_db)
            explain_after = _collect_explain(base_conn, ctx)
            scenarios = _build_scenarios(base_conn, ctx)
            timings_after = {
                name: _time_call(fn, iterations=iterations, warmup=warmup)
                for name, fn in scenarios.items()
            }
            correctness = run_correctness_checks(
                base_conn,
                expected_rows=rows,
                tags=ctx["tags"],
                category_order=ctx["category_order"],
            )
            timings_after["batch_write_10"] = _measure_batch_write(
                base_conn, prefix="wp8-bench-write-after", rounds=write_rounds
            )
            write_check = _verify_write_batch(
                base_conn, prefix="wp8-bench-write-after", rounds=write_rounds
            )
        finally:
            base_conn.close()

        timings_before["batch_write_10"] = write_before
        report: dict[str, Any] = {
            "meta": {
                "tool": "wp8_insight_bench",
                "version": 1,
                "rows": rows,
                "seed": seed,
                "iterations": iterations,
                "warmup": warmup,
                "write_rounds": write_rounds,
                "embedding": {"model": EMBED_MODEL, "dim": EMBED_DIM, "deterministic_fake": True},
                "dataset": {
                    "rows": int(stats.get("rows", rows)),
                    "database_digest": stats.get("database_digest"),
                    "sources": stats.get("sources"),
                    "embedding_rows": embedding_count,
                },
                "platform": {
                    "system": platform.system(),
                    "release": platform.release(),
                    "machine": platform.machine(),
                    "cpu_count": os.cpu_count(),
                    "python": platform.python_version(),
                    "sqlite": sqlite3.sqlite_version,
                },
                "journal_mode": "wal",
                "busy_timeout_ms": 30000,
                "date_window": {"from": DATE_FROM, "to": DATE_TO},
            },
            "database_size": {
                "without_new_indexes": old_size,
                "with_new_indexes": final_size,
                "delta_bytes": final_size["db_bytes"] - old_size["db_bytes"],
            },
            "migration": {
                "recreated_indexes": list(NEW_INDEXES),
                "init_db_ms": round(migration_ms, 4),
                "verified_indexes_present": True,
            },
            "explain": {"before": explain_before, "after": explain_after},
            "timings_ms": {"before": timings_before, "after": timings_after},
            "correctness": {"passed": True, "checks": correctness, "write_batch": write_check},
        }
        return report


def _render_markdown(report: dict[str, Any]) -> str:
    meta = report["meta"]
    size = report["database_size"]
    lines = [
        "# WP8 insight DB 热路径基准（隔离临时库）",
        "",
        f"- rows: {meta['rows']} / seed: {meta['seed']} / iterations: {meta['iterations']} / "
        f"warmup: {meta['warmup']} / write_rounds: {meta['write_rounds']}",
        f"- dataset_digest: {meta['dataset'].get('database_digest')}",
        f"- embedding: {meta['embedding']['model']} dim={meta['embedding']['dim']} "
        "(deterministic fake vectors; not a semantic quality evaluation)",
        f"- python: {meta['platform']['python']} / sqlite: {meta['platform']['sqlite']} / "
        f"cpu_count: {meta['platform']['cpu_count']} / {meta['platform']['system']} {meta['platform']['machine']}",
        f"- db bytes (without new indexes / with): {size['without_new_indexes']['db_bytes']} / "
        f"{size['with_new_indexes']['db_bytes']} (delta {size['delta_bytes']})",
        f"- index migration init_db_ms: {report['migration']['init_db_ms']}",
        "",
        "> 数据为隔离临时库磁盘上的单线程 DB-only 测量；不含 HTTP/并发/真实 LLM/语义质量。"
        "报告只含聚合指标与执行计划，不含文章内容、链接或筛选值。",
        "",
        "## DB-only timings (ms)",
        "",
        "| scenario | before median | before p95 | after median | after p95 |",
        "| --- | ---: | ---: | ---: | ---: |",
    ]
    before = report["timings_ms"]["before"]
    after = report["timings_ms"]["after"]
    for name in after:
        b = before.get(name, {})
        a = after.get(name, {})
        lines.append(
            f"| {name} | {b.get('median_ms', '-')} | {b.get('p95_ms', '-')} | "
            f"{a.get('median_ms', '-')} | {a.get('p95_ms', '-')} |"
        )
    lines += ["", "## EXPLAIN QUERY PLAN (before → after)", ""]
    for name in report["explain"]["after"]:
        lines.append(f"### {name}")
        lines.append("")
        lines.append("- before: " + " | ".join(report["explain"]["before"].get(name, [])))
        lines.append("- after: " + " | ".join(report["explain"]["after"].get(name, [])))
        lines.append("")
    lines += [
        "## Correctness",
        "",
        f"- passed: {report['correctness']['passed']}",
        "- pagination/order/total/tie-breaker/filters/keyword/semantic metadata/permission isolation: checked by assertions",
        f"- write batch: {report['correctness']['write_batch']}",
        "",
    ]
    return "\n".join(lines)


def write_reports(report: dict[str, Any], out_dir: Path) -> dict[str, str]:
    target = _guard_out_dir(out_dir)
    target.mkdir(parents=True, exist_ok=True)
    json_path = target / "wp8-insight-bench.json"
    md_path = target / "wp8-insight-bench.md"
    json_path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    md_path.write_text(_render_markdown(report), encoding="utf-8")
    return {"json": str(json_path), "markdown": str(md_path)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="WP8 insight 隔离 DB 热路径基准")
    parser.add_argument("--rows", type=int, default=DEFAULT_ROWS)
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--iterations", type=int, default=DEFAULT_ITERATIONS)
    parser.add_argument("--warmup", type=int, default=DEFAULT_WARMUP)
    parser.add_argument("--write-rounds", type=int, default=DEFAULT_WRITE_ROUNDS)
    parser.add_argument("--out-dir", default=str(DEFAULT_OUT_DIR))
    parser.add_argument("--no-files", action="store_true", help="只打印摘要，不写 JSON/Markdown")
    args = parser.parse_args(argv)
    try:
        report = run_benchmark(
            rows=args.rows,
            seed=args.seed,
            iterations=args.iterations,
            warmup=args.warmup,
            write_rounds=args.write_rounds,
        )
        files: dict[str, str] = {}
        if not args.no_files:
            files = write_reports(report, Path(args.out_dir))
    except (BenchError, OSError, sqlite3.Error) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    summary = {
        "rows": report["meta"]["rows"],
        "seed": report["meta"]["seed"],
        "database_size": report["database_size"],
        "timings_ms": report["timings_ms"],
        "correctness": {
            "passed": report["correctness"]["passed"],
            "write_batch": report["correctness"]["write_batch"],
        },
        "files": files,
    }
    print(json.dumps(summary, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
