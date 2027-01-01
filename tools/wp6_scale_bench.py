#!/usr/bin/env python3
r"""WP6 insight 隔离规模基准（5k / 50k / 可选 100k）。

安全与隔离：
- 只写 E:\news\.local\wp6 下（或显式 --out-dir/--dataset-dir），拒绝 data/data_live/backups/E:\newsdocker。
- 数据集由 tools/generate_perf_dataset.py 固定 seed 生成；向量是确定性 512 维假向量
  （不是真实 embedding 模型，不评价语义质量），只用于测量 DB/计算热路径随规模的变化。
- 不读生产 DB、不联网、不调用真实 LLM / embedding 模型。

覆盖：
- DB-only 列表/详情/筛选/深分页/关键词检索；
- 语义检索（无 rerank / 假 rerank / 过滤 / hybrid / include_body）、query embedding cache 冷/热；
- EXPLAIN QUERY PLAN、DB 文件大小、进程峰值工作集；结果摘要 digest 用于优化前后等价对比。

用法：
  python tools/wp6_scale_bench.py --rows 5000 --iterations 10 \
    --dataset-dir E:\news\.local\wp6\datasets\insight-5000 \
    --out-dir E:\news\.local\wp6\insight --tag baseline
"""
from __future__ import annotations

import argparse
import ctypes
import datetime as dt
import hashlib
import json
import os
import platform
import sqlite3
import statistics
import sys
import time
from collections.abc import Callable
from ctypes import wintypes
from pathlib import Path
from typing import Any

import numpy as np

TOOLS_DIR = Path(__file__).resolve().parent
ROOT = TOOLS_DIR.parent
for _p in (TOOLS_DIR, ROOT):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import generate_perf_dataset  # noqa: E402

from app import db, query_cache, search_semantic  # noqa: E402

WP6_ROOT = Path(r"E:\news\.local\wp6")
MODEL = "wp6-fake-embed-512"
DIM = 512
PROTECTED = [
    Path(r"E:\news\data").resolve(),
    Path(r"E:\news\data_live").resolve(),
    Path(r"E:\news\backups").resolve(),
    (ROOT / "data").resolve(),
    (ROOT / "data_live").resolve(),
    (ROOT / "backups").resolve(),
    Path(r"E:\newsdocker").resolve(),
]


class BenchError(ValueError):
    pass


def guard_path(path: Path) -> Path:
    resolved = path.resolve()
    for root in PROTECTED:
        if resolved == root or root in resolved.parents:
            raise BenchError(f"refusing protected path: {resolved}")
    return resolved


# ---- process memory (Windows) -------------------------------------------------

class _PROCESS_MEMORY_COUNTERS(ctypes.Structure):
    _fields_ = [
        ("cb", wintypes.DWORD),
        ("PageFaultCount", wintypes.DWORD),
        ("PeakWorkingSetSize", ctypes.c_size_t),
        ("WorkingSetSize", ctypes.c_size_t),
        ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPagedPoolUsage", ctypes.c_size_t),
        ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
        ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
        ("PagefileUsage", ctypes.c_size_t),
        ("PeakPagefileUsage", ctypes.c_size_t),
    ]


def process_memory() -> dict[str, int | None]:
    if os.name != "nt":
        try:
            status = Path("/proc/self/status").read_text(encoding="utf-8")
            rss = peak = None
            for line in status.splitlines():
                if line.startswith("VmRSS:"):
                    rss = int(line.split()[1]) * 1024
                elif line.startswith("VmHWM:"):
                    peak = int(line.split()[1]) * 1024
            return {"working_set_bytes": rss, "peak_working_set_bytes": peak}
        except OSError:
            return {"working_set_bytes": None, "peak_working_set_bytes": None}
    try:
        windll = getattr(ctypes, "windll", None)
        if windll is None:
            return {"working_set_bytes": None, "peak_working_set_bytes": None}
        counters = _PROCESS_MEMORY_COUNTERS()
        counters.cb = ctypes.sizeof(_PROCESS_MEMORY_COUNTERS)
        kernel32 = windll.kernel32
        kernel32.GetCurrentProcess.restype = wintypes.HANDLE
        handle = kernel32.GetCurrentProcess()
        get_info = windll.psapi.GetProcessMemoryInfo
        get_info.argtypes = [wintypes.HANDLE, ctypes.POINTER(_PROCESS_MEMORY_COUNTERS), wintypes.DWORD]
        get_info.restype = wintypes.BOOL
        ok = get_info(handle, ctypes.byref(counters), counters.cb)
        if not ok:
            return {"working_set_bytes": None, "peak_working_set_bytes": None}
        return {
            "working_set_bytes": int(counters.WorkingSetSize),
            "peak_working_set_bytes": int(counters.PeakWorkingSetSize),
        }
    except Exception:
        return {"working_set_bytes": None, "peak_working_set_bytes": None}


# ---- deterministic fake vectors ----------------------------------------------

def _global_base() -> np.ndarray:
    seed = int.from_bytes(hashlib.sha256(b"wp6-global-base-v1").digest()[:8], "little")
    rng = np.random.default_rng(seed)
    vec = rng.standard_normal(DIM).astype(np.float32)
    return vec / (np.linalg.norm(vec) or 1.0)


def article_vector(article_id: str) -> np.ndarray:
    base = _global_base()
    seed = int.from_bytes(hashlib.sha256(f"wp6-article:{article_id}".encode()).digest()[:8], "little")
    rng = np.random.default_rng(seed)
    noise = rng.standard_normal(DIM).astype(np.float32)
    noise /= np.linalg.norm(noise) or 1.0
    vec = base * 0.7 + noise * 0.3
    return (vec / (np.linalg.norm(vec) or 1.0)).astype("<f4")


def query_vector(text: str) -> np.ndarray:
    base = _global_base()
    seed = int.from_bytes(hashlib.sha256(f"wp6-query:{text}".encode()).digest()[:8], "little")
    rng = np.random.default_rng(seed)
    noise = rng.standard_normal(DIM).astype(np.float32)
    noise /= np.linalg.norm(noise) or 1.0
    vec = base * 0.9 + noise * 0.1
    return (vec / (np.linalg.norm(vec) or 1.0)).astype("<f4")


def ensure_embeddings(conn: sqlite3.Connection) -> int:
    existing = int(
        conn.execute("SELECT COUNT(*) FROM article_embeddings WHERE model = ? AND dim = ?", (MODEL, DIM)).fetchone()[0]
    )
    total = int(conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0])
    if existing == total and total > 0:
        return existing
    if existing:
        conn.execute("DELETE FROM article_embeddings WHERE model = ?", (MODEL,))
        conn.commit()
    ids = [str(r[0]) for r in conn.execute("SELECT article_id FROM analyzed_articles ORDER BY article_id")]
    base = _global_base()
    rng = np.random.default_rng(20261231)
    batch = 2000
    written = 0
    for start in range(0, len(ids), batch):
        chunk = ids[start : start + batch]
        noise = rng.standard_normal((len(chunk), DIM), dtype=np.float32)
        noise /= np.linalg.norm(noise, axis=1, keepdims=True) + 1e-12
        mat = base[None, :] * 0.7 + noise * 0.3
        mat /= np.linalg.norm(mat, axis=1, keepdims=True) + 1e-12
        mat = mat.astype("<f4")
        payload = []
        for idx, aid in enumerate(chunk):
            payload.append(
                (
                    aid,
                    MODEL,
                    DIM,
                    mat[idx].tobytes(),
                    hashlib.sha256(f"{MODEL}:{aid}".encode()).hexdigest()[:16],
                    "2026-12-31T00:00:00Z",
                )
            )
        conn.executemany(
            "INSERT INTO article_embeddings (article_id, model, dim, vector, text_hash, created_at)"
            " VALUES (?,?,?,?,?,?)"
            " ON CONFLICT(article_id) DO UPDATE SET model = excluded.model, dim = excluded.dim,"
            " vector = excluded.vector, text_hash = excluded.text_hash, created_at = excluded.created_at",
            payload,
        )
        conn.commit()
        written += len(chunk)
    return written


def ensure_dataset(dataset_dir: Path, *, rows: int, seed: int, rebuild: bool) -> tuple[Path, dict[str, Any]]:
    dataset_dir = guard_path(dataset_dir)
    db_path = dataset_dir / generate_perf_dataset.DB_FILENAME
    meta_path = dataset_dir / generate_perf_dataset.META_FILENAME
    meta: dict[str, Any] = {}
    need_build = rebuild or not db_path.exists() or not meta_path.exists()
    if not need_build:
        try:
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
        except Exception:
            meta = {}
        if int(meta.get("rows", 0)) != rows or int(meta.get("seed", -1)) != seed:
            need_build = True
    if need_build:
        dataset_dir.mkdir(parents=True, exist_ok=True)
        meta = generate_perf_dataset.generate_dataset(dataset_dir, seed=seed, count=rows, force=True)
    # 保持隔离数据集与当前迁移脚本同 schema（例如 WP6 覆盖索引）。
    db.init_db(db_path)
    conn = db.connect(db_path)
    try:
        ensure_embeddings(conn)
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        conn.close()
    return db_path, meta


# ---- fake runtime --------------------------------------------------------------

class FakeRuntime:
    def __init__(self, *, embed_delay_ms: float = 0.0, rerank_delay_ms: float = 0.0) -> None:
        self.dim = DIM
        self.available = True
        self.rerank_available = True
        self.embed_calls = 0
        self.rerank_calls = 0
        self.embed_delay_ms = embed_delay_ms
        self.rerank_delay_ms = rerank_delay_ms

    def embed_texts(self, texts: list[str]) -> list[list[float]]:
        self.embed_calls += 1
        if self.embed_delay_ms:
            time.sleep(self.embed_delay_ms / 1000.0)
        return [query_vector(str(t)).tolist() for t in texts]

    def rerank(self, query: str, docs: list[str]) -> list[float]:
        self.rerank_calls += 1
        if self.rerank_delay_ms:
            time.sleep(self.rerank_delay_ms / 1000.0)
        return [0.9] * len(docs)


# ---- stats / helpers -----------------------------------------------------------

def percentile(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    rank = (len(ordered) - 1) * (pct / 100.0)
    lo = int(rank // 1)
    hi = min(lo + 1, len(ordered) - 1)
    frac = rank - lo
    return float(ordered[lo] * (1.0 - frac) + ordered[hi] * frac)


def stats(samples: list[float], *, errors: int = 0, warmup: int = 0) -> dict[str, Any]:
    ordered = sorted(samples)
    p50 = percentile(samples, 50)
    p95 = percentile(samples, 95)
    p99 = percentile(samples, 99)
    return {
        "samples": len(samples),
        "errors": errors,
        "mean_ms": round(statistics.mean(samples), 4) if samples else None,
        "p50_ms": round(p50, 4) if p50 is not None else None,
        "p95_ms": round(p95, 4) if p95 is not None else None,
        "p99_ms": round(p99, 4) if p99 is not None else None,
        "min_ms": round(ordered[0], 4) if ordered else None,
        "max_ms": round(ordered[-1], 4) if ordered else None,
        "warmup": warmup,
    }


def time_call(fn: Callable[[], Any], *, warmup: int, iterations: int) -> dict[str, Any]:
    errors = 0
    for _ in range(max(0, warmup)):
        fn()
    samples: list[float] = []
    for _ in range(iterations):
        start = time.perf_counter()
        try:
            fn()
        except Exception:
            errors += 1
            continue
        samples.append((time.perf_counter() - start) * 1000.0)
    return stats(samples, errors=errors, warmup=warmup)


def digest_obj(value: Any) -> str:
    raw = json.dumps(value, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def result_summary(result: dict[str, Any]) -> dict[str, Any]:
    groups = result.get("groups") or []
    items = [it for g in groups for it in (g.get("items") or [])]
    return {
        "mode": result.get("mode"),
        "total": result.get("total"),
        "count": result.get("count"),
        "groups": len(groups),
        "truncated": result.get("truncated"),
        "semantic_candidates_truncated": result.get("semantic_candidates_truncated"),
        "semantic": result.get("semantic"),
        "embedding_coverage": result.get("embedding_coverage"),
        "top_ids": [it.get("article_id") for it in items[:10]],
        "digest": digest_obj(result),
    }


def db_size(db_path: Path) -> dict[str, Any]:
    def size(p: Path) -> int:
        return p.stat().st_size if p.exists() else 0

    conn = sqlite3.connect(db_path)
    try:
        page_count = int(conn.execute("PRAGMA page_count").fetchone()[0])
        page_size = int(conn.execute("PRAGMA page_size").fetchone()[0])
        freelist = int(conn.execute("PRAGMA freelist_count").fetchone()[0])
        journal = str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
    finally:
        conn.close()
    return {
        "db_bytes": size(db_path),
        "wal_bytes": size(Path(str(db_path) + "-wal")),
        "shm_bytes": size(Path(str(db_path) + "-shm")),
        "page_count": page_count,
        "page_size": page_size,
        "freelist_count": freelist,
        "journal_mode": journal,
    }


def explain(conn: sqlite3.Connection, rows: int, ctx: dict[str, Any]) -> dict[str, list[str]]:
    order = db._LIST_ORDERS["published_desc"]
    list_sql = (
        f"SELECT {db._LIST_COLUMNS} FROM analyzed_articles a"
        f" ORDER BY {order} LIMIT ? OFFSET ?"
    )
    total = int(ctx["total"])
    deep = min(max(total // 2, 180), max(180, total - 20))
    since = db.normalize_day("2026-11-01")
    until = db.normalize_day_end("2026-12-30")
    time_clauses, time_args = db._time_clauses(since, until)
    # 与 semantic_filtered 场景及 app/search_semantic.py 的 filtered 查询一致：
    # CROSS JOIN 固定「先用过滤索引缩小 a，再经 (model, article_id) 覆盖索引取 e」。
    common = search_semantic._common_filter_clauses(
        categories=[ctx["category"]],
        industries=None,
        sources=[ctx["source"]],
        min_relevance=None,
        value_band=None,
        value_active=False,
    )
    if common is None:
        filter_clauses: list[str] = ["0"]
        filter_args: list[Any] = []
    else:
        filter_clauses, filter_args = common
        filter_clauses = list(filter_clauses) + list(time_clauses)
        filter_args = list(filter_args) + list(time_args)
    semantic_sql_rank = (
        "SELECT a.article_id, a.category, e.vector"
        " FROM analyzed_articles a CROSS JOIN article_embeddings e ON e.article_id = a.article_id"
        " WHERE e.model = ? AND e.dim = ? AND e.vector IS NOT NULL AND length(e.vector) = ?"
        + " AND " + " AND ".join(filter_clauses)
    )
    semantic_unfiltered_sql = (
        "SELECT article_id, vector FROM article_embeddings"
        " WHERE model = ? AND dim = ? AND vector IS NOT NULL AND length(vector) = ?"
    )

    def _plan(sql: str, params: list[Any] | tuple[Any, ...] = ()) -> list[str]:
        return [str(r[3]) for r in conn.execute("EXPLAIN QUERY PLAN " + sql, list(params)).fetchall()]

    return {
        "list_default_count": _plan("SELECT COUNT(*) FROM analyzed_articles a"),
        "list_default_page": _plan(list_sql, [20, 0]),
        "list_page10": _plan(list_sql, [20, 180]),
        "list_deep_page": _plan(list_sql, [20, deep]),
        "filter_category_date": _plan(
            f"SELECT {db._LIST_COLUMNS} FROM analyzed_articles a WHERE a.category IN (?) AND "
            + " AND ".join(time_clauses)
            + f" ORDER BY {order} LIMIT ? OFFSET ?",
            [ctx["category"], *time_args, 20, 0],
        ),
        "filter_source_date": _plan(
            f"SELECT {db._LIST_COLUMNS} FROM analyzed_articles a WHERE a.source IN (?) AND "
            + " AND ".join(time_clauses)
            + f" ORDER BY {order} LIMIT ? OFFSET ?",
            [ctx["source"], *time_args, 20, 0],
        ),
        "semantic_unfiltered_categories": _plan(
            "SELECT article_id, category FROM analyzed_articles"
        ),
        "semantic_unfiltered_vectors": _plan(
            semantic_unfiltered_sql, [MODEL, DIM, DIM * 4]
        ),
        "semantic_filtered_cross_join": _plan(
            semantic_sql_rank, [MODEL, DIM, DIM * 4, *filter_args]
        ),
        "coverage_join_count": _plan(
            "SELECT COUNT(*) FROM analyzed_articles a JOIN article_embeddings e"
            " ON e.article_id = a.article_id AND e.model = ?",
            [MODEL],
        ),
    }


def run_benchmark(
    *,
    rows: int,
    seed: int,
    iterations: int,
    warmup: int,
    dataset_dir: Path,
    rebuild: bool,
    embed_delay_ms: float,
) -> dict[str, Any]:
    import wp8_insight_bench as wb

    db_path, meta = ensure_dataset(dataset_dir, rows=rows, seed=seed, rebuild=rebuild)
    initial_size = db_size(db_path)
    conn = db.connect(db_path)
    try:
        ctx = wb._build_ctx(conn)
        if int(ctx["total"]) != rows:
            raise BenchError(f"dataset rows {ctx['total']} != requested {rows}")
        category = str(ctx["category"])
        source = str(ctx["source"])
        industry = str(ctx["industry"])
        detail_id = str(ctx["detail_id"])
        since = db.normalize_day("2026-11-01")
        until = db.normalize_day_end("2026-12-30")
        tags = ctx["tags"]
        category_order = ctx["category_order"]
        total = int(ctx["total"])
        deep_offset = min(max(total // 2, 180), max(180, total - 20))

        timings: dict[str, Any] = {}

        # DB-only list / detail / filters / deep pagination
        db_scenarios: dict[str, Callable[[], Any]] = {
            "list_default": lambda: db.list_analyzed(conn, tag=None, limit=20, offset=0, sort="published_desc"),
            "list_page10": lambda: db.list_analyzed(conn, tag=None, limit=20, offset=180, sort="published_desc"),
            "list_deep_page": lambda: db.list_analyzed(conn, tag=None, limit=20, offset=deep_offset, sort="published_desc"),
            "detail": lambda: db.get_article(conn, detail_id),
            "filter_category_date": lambda: db.list_analyzed(
                conn, tag=None, limit=20, offset=0, category=[category],
                published_from=since, published_to=until, sort="published_desc",
            ),
            "filter_source_date": lambda: db.list_analyzed(
                conn, tag=None, limit=20, offset=0, sources=[source],
                published_from=since, published_to=until, sort="published_desc",
            ),
            "filter_band": lambda: db.list_analyzed(
                conn, tag=None, limit=20, offset=0, value_band="high", value_active=True, sort="published_desc",
            ),
            "filter_industry": lambda: db.list_analyzed(
                conn, tag=None, limit=20, offset=0, industry=[industry], sort="published_desc",
            ),
            "offset_past_end": lambda: db.list_analyzed(conn, tag=None, limit=20, offset=total, sort="published_desc"),
            "keyword_2char": lambda: db.search_grouped(
                conn, raw_query="补贴", tags=tags, category_order=category_order,
            ),
            "keyword_4char": lambda: db.search_grouped(
                conn, raw_query="专精特新", tags=tags, category_order=category_order,
            ),
            "keyword_no_result": lambda: db.search_grouped(
                conn, raw_query="绝无此项基准词", tags=tags, category_order=category_order,
            ),
        }
        for name, fn in db_scenarios.items():
            timings[name] = time_call(fn, warmup=warmup, iterations=iterations)

        # semantic helpers
        runtime = FakeRuntime(embed_delay_ms=embed_delay_ms)
        common_kwargs: dict[str, Any] = dict(
            raw_query="补贴",
            tags=tags,
            runtime=runtime,
            embedding_model=MODEL,
            rerank_model="wp6-fake-reranker",
            category_order=category_order,
            categories=None,
            sources=None,
            industries=None,
            published_from=None,
            published_to=None,
            min_relevance=None,
            value_band=None,
            value_active=False,
            per_category=20,
            include_body=False,
            sort="relevance",
            rerank_max_per_category=3,
            rerank_doc_chars=300,
            rerank_min_score=0.2,
            rerank_enabled=False,
            hybrid=False,
            keyword_top=10,
            query_cache_enabled=False,
        )

        def _semantic(**overrides: Any) -> Callable[[], Any]:
            kw = dict(common_kwargs)
            kw.update(overrides)

            def _run() -> Any:
                return search_semantic.search_semantic(conn, **kw)

            return _run

        sem_configs: dict[str, dict[str, Any]] = {
            "semantic_no_rerank": {"rerank_enabled": False},
            "semantic_with_rerank": {"rerank_enabled": True},
            "semantic_filtered": {
                "rerank_enabled": True,
                "categories": [category],
                "sources": [source],
                "published_from": since,
                "published_to": until,
            },
            "semantic_include_body": {"rerank_enabled": True, "include_body": True},
            "semantic_hybrid": {
                "raw_query": "补贴",
                "rerank_enabled": True,
                "hybrid": True,
                "keyword_top": 10,
            },
            "semantic_sort_time": {"rerank_enabled": True, "sort": "published_desc"},
        }
        semantic_summaries: dict[str, Any] = {}
        for name, overrides in sem_configs.items():
            fn = _semantic(**overrides)
            timings[name] = time_call(fn, warmup=warmup, iterations=iterations)
            timings[name]["note"] = "mock 512-dim deterministic vectors + fake runtime; no real model"
            result = fn()
            semantic_summaries[name] = result_summary(result)

        # cold / warm query embedding cache
        cache_rt = FakeRuntime(embed_delay_ms=embed_delay_ms)
        cold_fn = _semantic(raw_query="补贴", rerank_enabled=True, query_cache_enabled=True, runtime=cache_rt)
        cold_samples: list[float] = []
        cold_errors = 0
        for i in range(max(1, warmup) + iterations):
            query_cache.clear_all_query_caches(reset_stats=True)
            start = time.perf_counter()
            try:
        # fixed query "补贴" + clear_all_query_caches before every call -> cold key each
        # time; same shape as benchmark query (settings=None: in-memory cache only)
                res = cold_fn()
                _ = res
            except Exception:
                cold_errors += 1
                continue
            elapsed = (time.perf_counter() - start) * 1000.0
            if i >= max(1, warmup):
                cold_samples.append(elapsed)
        timings["semantic_query_cache_cold"] = stats(cold_samples, errors=cold_errors, warmup=max(1, warmup))
        timings["semantic_query_cache_cold"]["note"] = "query cache cleared before each call (runtime embed called each time)"

        warm_rt = FakeRuntime(embed_delay_ms=embed_delay_ms)
        warm_fn = _semantic(raw_query="补贴", rerank_enabled=True, query_cache_enabled=True, runtime=warm_rt)
        query_cache.clear_all_query_caches(reset_stats=True)
        warm_fn()
        warm_samples: list[float] = []
        warm_errors = 0
        for i in range(max(1, warmup) + iterations):
            start = time.perf_counter()
            try:
                warm_fn()
            except Exception:
                warm_errors += 1
                continue
            elapsed = (time.perf_counter() - start) * 1000.0
            if i >= max(1, warmup):
                warm_samples.append(elapsed)
        timings["semantic_query_cache_warm"] = stats(warm_samples, errors=warm_errors, warmup=max(1, warmup))
        timings["semantic_query_cache_warm"]["note"] = (
            f"query embedding cache warm; runtime embed calls delta={warm_rt.embed_calls} (expected 1 total)"
        )

        memory_after = process_memory()
        explain_plans = explain(conn, rows, ctx)
        db_after = db_size(db_path)
        checks = {
            "rows": int(ctx["total"]),
            "embeddings": int(
                conn.execute("SELECT COUNT(*) FROM article_embeddings WHERE model = ?", (MODEL,)).fetchone()[0]
            ),
            "list_returns_20": len(db.list_analyzed(conn, tag=None, limit=20, offset=0, sort="published_desc")[0]) == 20,
            "deep_page_offset": deep_offset,
            "deep_page_count": len(
                db.list_analyzed(conn, tag=None, limit=20, offset=deep_offset, sort="published_desc")[0]
            ),
            "semantic_groups": semantic_summaries["semantic_no_rerank"]["groups"],
            "semantic_total": semantic_summaries["semantic_no_rerank"]["total"],
            "semantic_truncated": semantic_summaries["semantic_no_rerank"]["truncated"],
            "hybrid_mode": semantic_summaries["semantic_hybrid"]["mode"],
        }
        report = {
            "schema_version": "wp6-insight-scale-1",
            "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
            "machine": {
                "platform": platform.platform(),
                "python_version": platform.python_version(),
                "cpu_count": os.cpu_count(),
                "sqlite_version": sqlite3.sqlite_version,
                "numpy_version": np.__version__,
            },
            "isolation": {
                "mode": "dataset_under_E_news_.local_wp6",
                "production_data_touched": False,
                "network_used": False,
                "real_model_calls": 0,
                "embedding_kind": "deterministic_fake_512d",
            },
            "dataset": {
                "seed": seed,
                "rows": rows,
                "digest": meta.get("database_digest"),
                "sources": meta.get("sources", {}).get("count"),
                "categories": meta.get("categories"),
                "path": str(db_path),
            },
            "config": {
                "iterations": iterations,
                "warmup": warmup,
                "embed_delay_ms_simulated": embed_delay_ms,
                "semantic_model": MODEL,
                "semantic_dim": DIM,
            },
            "timings_ms": timings,
            "semantic_results": semantic_summaries,
            "explain_query_plan": explain_plans,
            "db_size": {"initial": initial_size, "after": db_after},
            "memory": {"after_semantic": memory_after},
            "checks": checks,
        }
        return report
    finally:
        conn.close()


def render_md(report: dict[str, Any]) -> str:
    lines = [
        f"# WP6 insight 规模基准 ({report['dataset']['rows']} rows)",
        "",
        f"- seed: {report['dataset']['seed']} / digest: {report['dataset']['digest']}",
        f"- config: {json.dumps(report['config'], ensure_ascii=False)}",
        f"- isolation: {json.dumps(report['isolation'], ensure_ascii=False)}",
        "",
        "| scenario | p50_ms | p95_ms | p99_ms | mean_ms | errors |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for name, s in report["timings_ms"].items():
        lines.append(
            f"| {name} | {s.get('p50_ms')} | {s.get('p95_ms')} | {s.get('p99_ms')} | "
            f"{s.get('mean_ms')} | {s.get('errors')} |"
        )
    lines += ["", "## Semantic digest", ""]
    for name, s in report["semantic_results"].items():
        lines.append(
            f"- {name}: mode={s.get('mode')} total={s.get('total')} count={s.get('count')} "
            f"truncated={s.get('truncated')} digest={s.get('digest')}"
        )
    lines += ["", "## EXPLAIN QUERY PLAN", ""]
    for name, plan in report["explain_query_plan"].items():
        lines.append(f"- {name}: " + " | ".join(plan))
    lines.append("")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="WP6 insight 隔离规模基准")
    parser.add_argument("--rows", type=int, default=5000)
    parser.add_argument("--seed", type=int, default=20261231)
    parser.add_argument("--iterations", type=int, default=10)
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--dataset-dir", default="")
    parser.add_argument("--out-dir", default=str(WP6_ROOT / "insight"))
    parser.add_argument("--tag", default="run")
    parser.add_argument("--rebuild", action="store_true")
    parser.add_argument("--embed-delay-ms", type=float, default=0.0)
    args = parser.parse_args(argv)
    try:
        dataset_dir = Path(args.dataset_dir) if args.dataset_dir else WP6_ROOT / "datasets" / f"insight-{args.rows}"
        report = run_benchmark(
            rows=args.rows,
            seed=args.seed,
            iterations=args.iterations,
            warmup=args.warmup,
            dataset_dir=dataset_dir,
            rebuild=args.rebuild,
            embed_delay_ms=args.embed_delay_ms,
        )
        out_dir = guard_path(Path(args.out_dir))
        out_dir.mkdir(parents=True, exist_ok=True)
        safe_tag = "".join(ch for ch in args.tag if ch.isalnum() or ch in "-_")
        json_path = out_dir / f"insight_scale_{args.rows}_{safe_tag}.json"
        md_path = out_dir / f"insight_scale_{args.rows}_{safe_tag}.md"
        json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        md_path.write_text(render_md(report), encoding="utf-8")
        summary = {
            "json": str(json_path),
            "rows": report["dataset"]["rows"],
            "key_ms": {
                k: {"p50_ms": v.get("p50_ms"), "p95_ms": v.get("p95_ms"), "errors": v.get("errors")}
                for k, v in report["timings_ms"].items()
                if k in (
                    "list_default", "list_deep_page", "detail", "keyword_2char",
                    "semantic_no_rerank", "semantic_with_rerank", "semantic_hybrid",
                    "semantic_query_cache_cold", "semantic_query_cache_warm",
                )
            },
            "checks": report["checks"],
        }
        print(json.dumps(summary, ensure_ascii=False))
        return 0
    except Exception as exc:
        print(f"ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
