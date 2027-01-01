#!/usr/bin/env python3
"""WP4 isolated search benchmark: deterministic synthetic dataset + stage breakdown.

- Generates one deterministic synthetic insight.db per run (5k/50k rows, no network).
- Default model mode is synthetic fake runtime (clearly labelled mock). Real local
  models are only loaded with explicit --real-model (never the default).
- Stage probe streams vector chunks (no full vector materialization).
- E2E search_semantic timing/RSS runs in a dedicated child process; dataset
  generation also runs in its own child, so RSS scopes are reported separately.
- Writes raw per-round JSON + aggregate JSON/Markdown + EXPLAIN QUERY PLAN.
"""

from __future__ import annotations

import argparse
import ctypes
import datetime as dt
import hashlib
import json
import os
import platform
import shutil
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

TOOLS_DIR = Path(__file__).resolve().parent
ROOT = TOOLS_DIR.parent
for _path in (TOOLS_DIR, ROOT):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from app import db, query_cache, search_config, search_semantic  # noqa: E402
from app import search as search_mod  # noqa: E402
from app.tagging import load_categories, load_vocab  # noqa: E402

MODEL = "fr-synth-embed-512"
RERANK_MODEL = "fr-synth-reranker"
DEFAULT_OUT = Path(r"E:\news\.local\fast-release-2027-01-01\wp4\bench")
ALLOWED_EVIDENCE_ROOT = Path(r"E:\news\.local\fast-release-2027-01-01")
PROTECTED_ROOTS = (
    Path(r"E:\newsdocker"),
    Path(r"E:\news-insight"),
    Path(r"E:\news\.agents"),
    Path(r"E:\news\data"),
    Path(r"E:\news\data_live"),
)
CATEGORIES = (
    "project_application", "industry_policy", "talent_application",
    "enterprise_certification", "funding_subsidy", "other",
)
INDUSTRIES = (
    "next_gen_it", "high_end_equipment", "new_materials", "biomedicine",
    "new_energy", "energy_saving", "digital_creative", "modern_agriculture",
)
CLUSTERS = 32
DIM = 512


def _guard_allowed_path(path: Path) -> Path:
    resolved = path.resolve()
    for protected in PROTECTED_ROOTS:
        p = protected.resolve()
        if resolved == p or p in resolved.parents:
            raise ValueError(f"refusing protected path: {resolved}")
    allowed = ALLOWED_EVIDENCE_ROOT.resolve()
    if resolved != allowed and allowed not in resolved.parents:
        raise ValueError(f"path must stay under {ALLOWED_EVIDENCE_ROOT}: {resolved}")
    return resolved


def _guard_out_dir(path: Path) -> Path:
    return _guard_allowed_path(path)


def _pct(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return round(float(ordered[0]), 3)
    rank = (len(ordered) - 1) * (pct / 100.0)
    lo = int(rank)
    hi = min(lo + 1, len(ordered) - 1)
    value = ordered[lo] * (1.0 - (rank - lo)) + ordered[hi] * (rank - lo)
    return round(float(value), 3)


def _stats(samples: list[float]) -> dict[str, Any]:
    if not samples:
        return {"count": 0, "mean": None, "p50": None, "p95": None, "p99": None, "min": None, "max": None}
    return {
        "count": len(samples),
        "mean": round(statistics.fmean(samples), 3),
        "p50": _pct(samples, 50),
        "p95": _pct(samples, 95),
        "p99": _pct(samples, 99),
        "min": round(min(samples), 3),
        "max": round(max(samples), 3),
    }


def _peak_rss_mb() -> float:
    if os.name == "nt":
        windll = getattr(ctypes, "windll", None)
        if windll is not None:
            class Counters(ctypes.Structure):
                _fields_ = [
                    ("cb", ctypes.c_uint32),
                    ("PageFaultCount", ctypes.c_uint32),
                    ("PeakWorkingSetSize", ctypes.c_size_t),
                    ("WorkingSetSize", ctypes.c_size_t),
                    ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                    ("PagefileUsage", ctypes.c_size_t),
                    ("PeakPagefileUsage", ctypes.c_size_t),
                ]
            counters = Counters()
            counters.cb = ctypes.sizeof(counters)
            windll.kernel32.GetCurrentProcess.restype = ctypes.c_void_p
            handle = windll.kernel32.GetCurrentProcess()
            windll.psapi.GetProcessMemoryInfo.argtypes = [
                ctypes.c_void_p, ctypes.POINTER(Counters), ctypes.c_uint32,
            ]
            windll.psapi.GetProcessMemoryInfo.restype = ctypes.c_int
            ok = windll.psapi.GetProcessMemoryInfo(handle, ctypes.byref(counters), counters.cb)
            if ok:
                return round(float(counters.PeakWorkingSetSize) / (1024 * 1024), 2)
    try:
        import resource

        usage = resource.getrusage(resource.RUSAGE_SELF)  # type: ignore[attr-defined]
        if sys.platform == "darwin":
            return round(float(usage.ru_maxrss) / (1024 * 1024), 2)
        return round(float(usage.ru_maxrss) / 1024.0, 2)
    except Exception:
        return 0.0


class SyntheticRuntime:
    """Deterministic fake embedding/rerank runtime (no real model, no network)."""

    def __init__(self, query_vector: list[float]) -> None:
        self.available = True
        self.rerank_available = True
        self.embed_model = MODEL
        self.query_vector = list(query_vector)
        self.embed_calls = 0
        self.rerank_calls = 0

    def embed_texts(self, texts: list[str]) -> list[list[float]]:
        self.embed_calls += 1
        return [list(self.query_vector) for _ in texts]

    def rerank(self, query: str, documents: list[str]) -> list[float]:
        self.rerank_calls += 1
        return [0.55 + 0.4 * ((i % 7) / 7.0) for i, _ in enumerate(documents)]


def _build_real_runtime() -> Any:
    from app import model_runtime

    runtime = model_runtime.LocalModelRuntime(
        embed_model=os.environ.get("LOCAL_EMBED_MODEL", "BAAI/bge-small-zh-v1.5"),
        rerank_model=os.environ.get("LOCAL_RERANK_MODEL", "BAAI/bge-reranker-base"),
        cache_dir=os.environ.get("LOCAL_MODEL_CACHE", "/app/models"),
        threads=int(os.environ.get("LOCAL_MODEL_THREADS", "4")),
        dim=DIM,
    )
    if not runtime.load():
        raise RuntimeError(f"real model runtime unavailable: {runtime.load_error}")
    return runtime


def _make_query_vector(seed: int) -> list[float]:
    import numpy as np

    rng = np.random.default_rng(seed)
    center: Any = rng.standard_normal(DIM).astype(np.float32)
    center /= float(np.linalg.norm(center))
    qvec = center + (0.15 * rng.standard_normal(DIM)).astype(np.float32)
    qvec /= float(np.linalg.norm(qvec))
    return [float(x) for x in qvec]


def _load_context() -> tuple[list[Any], tuple[str, ...]]:
    vocab_dir = ROOT / "app" / "vocab"
    _vocab_payload, defs = load_vocab(vocab_dir)
    _, category_defs = load_categories(vocab_dir)
    category_order = tuple(c.id for c in category_defs)
    if not category_order:
        category_order = CATEGORIES
    return list(defs), category_order


def _generate_dataset(db_path: Path, *, rows: int, seed: int) -> dict[str, Any]:
    import numpy as np

    from app import search as app_search

    started = time.perf_counter()
    db.init_db(db_path)
    rng = np.random.default_rng(seed)
    centers: Any = rng.standard_normal((CLUSTERS, DIM)).astype(np.float32)
    centers /= np.linalg.norm(centers, axis=1, keepdims=True)
    query_vec = _make_query_vector(seed)
    conn = db.connect(db_path)
    tag_rows: list[tuple[Any, ...]] = []
    digest = hashlib.sha256()
    chunk_size = 1000
    try:
        for start in range(0, rows, chunk_size):
            end = min(rows, start + chunk_size)
            count = end - start
            noise: Any = rng.standard_normal((count, DIM)).astype(np.float32)
            vecs = centers[np.arange(start, end) % CLUSTERS] + np.float32(0.35) * noise
            vecs /= np.linalg.norm(vecs, axis=1, keepdims=True)
            batch_articles: list[tuple[Any, ...]] = []
            batch_embeddings: list[tuple[Any, ...]] = []
            for offset in range(count):
                i = start + offset
                aid = hashlib.sha256(f"{seed}:{i}".encode()).hexdigest()[:16]
                category = CATEGORIES[i % len(CATEGORIES)]
                industry = INDUSTRIES[i % len(INDUSTRIES)]
                source = f"bench-src-{i % 24:02d}"
                keyword_title = "补贴" if i % 5 == 0 else ("专精特新" if i % 7 == 0 else "申报")
                title = f"关于2026年度第{i}批示例{keyword_title}政策通知"
                body = (
                    f"各有关单位：为做好{category}申报工作，现就补贴政策与项目申报事项通知如下。"
                    f"申报单位须符合条件并提交材料，本通知编号{i % 997}，政策类别{industry}。"
                )
                month = 1 + (i % 6)
                day = 1 + (i % 27)
                published_at = f"2026-{month:02d}-{day:02d} 09:00:00"
                batch_articles.append((
                    aid, source, f"https://perf.invalid/{source}/{aid}.html", title,
                    published_at, published_at, len(body), body, None,
                    app_search._norm(title), app_search._norm(body),
                    category, 0.9, "rules", industry, 0.8, "rules",
                    round(0.2 + (i % 80) / 100.0, 4), "rules", "synthetic relevance",
                    round(0.2 + (i % 70) / 100.0, 4), "high" if i % 3 == 0 else "medium",
                    0.75, "rules", "synthetic value", "value-v2", "rules", "rules",
                    "2026-12-30 12:00:00",
                ))
                blob = vecs[offset].astype("<f4").tobytes()
                text_hash = hashlib.sha256(f"{seed}:{i}".encode()).hexdigest()[:16]
                batch_embeddings.append((aid, MODEL, DIM, blob, text_hash, "2027-01-01T00:00:00Z"))
                if i % 10 == 0:
                    tag_rows.append((aid, "subsidy", 0.8, "synthetic", "rules"))
                digest.update(aid.encode())
            conn.executemany(
                "INSERT INTO analyzed_articles (article_id, source, url, title,"
                " published_at, published_at_utc, content_length, body, body_html,"
                " title_norm, body_norm, category, category_confidence, category_engine,"
                " industry, industry_confidence, industry_engine, relevance_score,"
                " relevance_engine, relevance_reason, value_score, value_band, category_fit,"
                " value_engine, value_reason, value_score_version, tag_engine, extract_engine,"
                " analyzed_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                batch_articles,
            )
            conn.executemany(
                "INSERT INTO article_embeddings (article_id, model, dim, vector, text_hash,"
                " created_at) VALUES (?,?,?,?,?,?)",
                batch_embeddings,
            )
            del noise, vecs
        conn.executemany(
            "INSERT INTO article_tags (article_id, tag, confidence, evidence, engine)"
            " VALUES (?,?,?,?,?)",
            tag_rows,
        )
        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        conn.close()
    return {
        "rows": rows,
        "seed": seed,
        "dim": DIM,
        "model": MODEL,
        "digest": digest.hexdigest(),
        "db_bytes": db_path.stat().st_size,
        "query_vector": query_vec,
        "generation_ms": round((time.perf_counter() - started) * 1000.0, 1),
        "tagging_note": "synthetic vectors clustered around 32 deterministic centers",
    }


def _stage_probe(
    conn: sqlite3.Connection,
    *,
    runtime: Any,
    query_text: str,
    keyword_query: str,
    tags: list[Any],
    category_order: tuple[str, ...],
    candidate_k: int,
    rerank_k: int,
    per_category: int = 20,
    rerank_max_per_category: int = 3,
    rerank_enabled: bool = True,
    rerank_timeout_seconds: float = search_config.DEFAULT_RERANK_TIMEOUT_SECONDS,
) -> tuple[dict[str, float], list[str], dict[str, Any]]:
    import heapq

    import numpy as np

    t0 = time.perf_counter()
    query_vector = query_cache.embed_query_vector(
        runtime, embedding_model=MODEL, raw_query=query_text, cache_enabled=True,
        namespace="news",
    )
    query_embed_ms = (time.perf_counter() - t0) * 1000.0
    t = time.perf_counter()
    resolved = search_mod.resolve_query(keyword_query, tags)
    db.search_candidates(conn, terms=resolved.term_texts, tag_ids=resolved.tag_ids, limit=2000)
    keyword_sql_ms = (time.perf_counter() - t) * 1000.0
    qdim, qvec = search_semantic._normalize_query_vector(query_vector)
    k_candidate, k_rerank = search_config.resolve_top_k(
        per_category=per_category, rerank_max_per_category=rerank_max_per_category,
        candidate_k=candidate_k, rerank_k=rerank_k,
    )
    heaps: dict[str, list[tuple[float, Any]]] = {}
    counts: dict[str, int] = {}
    category_seq: list[str] = []
    fetch_ms = 0.0
    decode_ms = 0.0
    cosine_ms = 0.0
    heap_ms = 0.0
    iterator = search_semantic._iter_semantic_rank_chunks(
        conn, embedding_model=MODEL, qdim=qdim, clauses=[], args=[],
    )
    while True:
        t_fetch = time.perf_counter()
        try:
            chunk = next(iterator)
        except StopIteration:
            break
        fetch_ms += (time.perf_counter() - t_fetch) * 1000.0
        blobs = [blob for _, _, blob in chunk]
        t_decode = time.perf_counter()
        matrix = np.frombuffer(b"".join(blobs), dtype="<f4").reshape(len(blobs), qdim)
        decode_ms += (time.perf_counter() - t_decode) * 1000.0
        t_cos = time.perf_counter()
        cosines = matrix @ qvec
        cosine_ms += (time.perf_counter() - t_cos) * 1000.0
        t_heap = time.perf_counter()
        for (aid, cat, _), cosine in zip(chunk, cosines, strict=True):
            if cat not in counts:
                category_seq.append(cat)
                counts[cat] = 0
                heaps[cat] = []
            counts[cat] += 1
            if k_candidate > 0:
                key = (float(cosine), aid)
                heap = heaps[cat]
                if len(heap) < k_candidate:
                    heapq.heappush(heap, key)
                elif key > heap[0]:
                    heapq.heapreplace(heap, key)
        heap_ms += (time.perf_counter() - t_heap) * 1000.0
    t_merge = time.perf_counter()
    entries: list[dict[str, Any]] = []
    for cat in category_seq:
        chosen = sorted(heaps[cat], key=lambda pair: (pair[0], pair[1]), reverse=True)
        for rank, (cosine, aid) in enumerate(chosen):
            entries.append({"aid": aid, "cosine": float(cosine), "rank": rank, "category": cat})
    meta_by_id = search_semantic._load_item_metadata(conn, [str(e["aid"]) for e in entries])
    selected: list[dict[str, Any]] = []
    for entry in entries:
        item = meta_by_id.get(str(entry["aid"]))
        if item is None:
            continue
        item["_cosine"] = entry["cosine"]
        item["_sem_rank"] = entry["rank"]
        item["_retrieval"] = "semantic"
        selected.append(item)
    bodies = search_semantic._load_selected_bodies(conn, [x["article_id"] for x in selected])
    for item in selected:
        payload = bodies.get(str(item["article_id"])) or {}
        item["body"] = payload.get("body")
        item["title_norm"] = payload.get("title_norm")
        item["body_norm"] = payload.get("body_norm")
    merge_ms = heap_ms + (time.perf_counter() - t_merge) * 1000.0
    t = time.perf_counter()
    scoring_pool = selected
    reranked = False
    rerank_fallback_reason = ""
    rerank_expected = False
    rerank_fn = getattr(runtime, "rerank", None)
    if not rerank_enabled:
        rerank_fallback_reason = "rerank_disabled"
    elif not callable(rerank_fn) or not getattr(runtime, "rerank_available", True):
        rerank_fallback_reason = "rerank_unavailable"
    elif k_rerank <= 0 or not selected:
        rerank_fallback_reason = "no_candidates"
    else:
        rerank_expected = True
        pool = [
            x for x in selected
            if str(x.get("_retrieval") or "semantic") != "semantic"
            or int(x.get("_sem_rank", 0)) < k_rerank
        ]
        docs = [
            search_semantic._rerank_doc(x.get("title") or "", x.get("body"), doc_chars=300)
            for x in pool
        ]
        scores, reason = search_semantic._run_rerank_bounded(
            runtime, query_text, docs, rerank_timeout_seconds,
        )
        if scores is not None:
            for item, score in zip(pool, scores, strict=True):
                item["_rerank_score"] = score
            scoring_pool = pool
            reranked = True
        else:
            rerank_fallback_reason = reason or "rerank_error"
    rerank_ms = (time.perf_counter() - t) * 1000.0
    t = time.perf_counter()
    passing: list[dict[str, Any]] = []
    for item in scoring_pool:
        cosine = item.get("_cosine")
        semantic_score = search_semantic._clip01(cosine) if cosine is not None else None
        if reranked:
            score = search_semantic._clip01(item["_rerank_score"])
        else:
            score = semantic_score if semantic_score is not None else 0.0
        if score < 0.2:
            continue
        item["_final_score"] = score
        passing.append(item)
    if not passing and not reranked and rerank_enabled and selected:
        passing = [
            {**item, "_final_score": search_semantic._clip01(item.get("_cosine") or 0.0)}
            for item in selected
        ] if any(item.get("_cosine") is not None for item in selected) else []
    tags_map = search_semantic._load_tag_confidences(conn, [x["article_id"] for x in passing])
    query = search_mod.resolve_query(query_text, tags)
    buckets: dict[str, list[dict[str, Any]]] = {}
    for item in passing:
        rel = search_mod.score_article(
            query, title=item.get("title") or "", body=item.get("body"),
            tag_confidences=tags_map.get(item["article_id"], {}),
            title_norm=item.get("title_norm"), body_norm=item.get("body_norm"),
        ).as_dict()
        rel["score"] = round(item["_final_score"], 4)
        row = {**item, "relevance": rel}
        buckets.setdefault(str(item.get("category") or ""), []).append(row)
    ordered_cats = [c for c in category_order if c in buckets]
    ordered_cats.extend(sorted(c for c in buckets if c not in ordered_cats))
    result_ids: list[str] = []
    for cat in ordered_cats:
        rows = buckets[cat]
        rows.sort(
            key=lambda it: (
                it["_final_score"],
                str(it.get("published_at_utc") or it.get("published_at") or ""),
                it["article_id"],
            ),
            reverse=True,
        )
        result_ids.extend(str(it["article_id"]) for it in rows[:per_category])
    merge_ms += (time.perf_counter() - t) * 1000.0
    timings = {
        "query_embed": query_embed_ms,
        "keyword_sql": keyword_sql_ms,
        "vector_fetch_decode": fetch_ms + decode_ms,
        "vector_fetch": fetch_ms,
        "vector_decode": decode_ms,
        "cosine": cosine_ms,
        "merge": merge_ms,
        "rerank": rerank_ms,
    }
    status = {
        "rerank_enabled": bool(rerank_enabled),
        "rerank_expected": rerank_expected,
        "rerank_applied": reranked,
        "rerank_fallback_reason": rerank_fallback_reason,
        "degraded": bool(rerank_expected and not reranked),
    }
    return timings, result_ids, status


def _require_stage_probe_ok(status: dict[str, Any], *, label: str) -> None:
    """Reject degraded (rerank timeout/error) stage-probe samples."""
    if status.get("degraded"):
        raise RuntimeError(
            f"stage probe rerank degraded ({label}): "
            f"{status.get('rerank_fallback_reason') or 'unknown'}"
        )


def _capture_explain(conn: sqlite3.Connection, runtime: Any, tags: list[Any], category_order: tuple[str, ...]) -> list[dict[str, Any]]:
    traced: list[str] = []
    conn.set_trace_callback(traced.append)
    try:
        search_semantic.search_semantic(
            conn, raw_query="补贴政策", tags=tags, runtime=runtime, embedding_model=MODEL,
            category_order=category_order, per_category=20, rerank_enabled=False,
            query_cache_enabled=False,
        )
        search_semantic.search_semantic(
            conn, raw_query="补贴政策", tags=tags, runtime=runtime, embedding_model=MODEL,
            category_order=category_order, categories=["funding_subsidy"], sources=["bench-src-00"],
            published_from="2026-01-01", published_to="2026-06-30", per_category=20,
            rerank_enabled=False, query_cache_enabled=False,
        )
        resolved = search_mod.resolve_query("补贴", tags)
        db.search_candidates(conn, terms=resolved.term_texts, tag_ids=resolved.tag_ids, limit=2000)
    finally:
        conn.set_trace_callback(None)
    plans: list[dict[str, Any]] = []
    seen: set[str] = set()
    keywords = ("article_embeddings", "FROM analyzed_articles", "ORDER BY", "CROSS JOIN")
    for sql in traced:
        text = str(sql)
        if not text.lstrip().upper().startswith("SELECT"):
            continue
        if text in seen or not any(k in text for k in keywords):
            continue
        seen.add(text)
        try:
            plan = [str(row[3]) for row in conn.execute("EXPLAIN QUERY PLAN " + text)]
        except sqlite3.Error as exc:
            plan = [f"EXPLAIN failed: {type(exc).__name__}"]
        plans.append({"sql": text[:1200], "plan": plan[:40]})
        if len(plans) >= 12:
            break
    return plans


def _measure_e2e(
    *,
    db_path: Path,
    runtime: Any,
    tags: list[Any],
    category_order: tuple[str, ...],
    iterations: int,
) -> dict[str, Any]:
    e2e_samples: dict[str, list[float]] = {"cold": [], "warm": []}
    expected_ids: list[str] = []
    for mode in ("cold", "warm"):
        conn = db.connect(db_path)
        try:
            query_cache.clear_all_query_caches(reset_stats=True)
            if mode == "warm":
                # Untimed full warmup so the first timed warm sample uses the
                # cached query embedding, like the stage probe warm path.
                search_semantic.search_semantic(
                    conn, raw_query="补贴政策", tags=tags, runtime=runtime,
                    embedding_model=MODEL, rerank_model=RERANK_MODEL,
                    category_order=category_order, per_category=20,
                    rerank_enabled=True, query_cache_enabled=True,
                    rerank_timeout_seconds=search_config.DEFAULT_RERANK_TIMEOUT_SECONDS,
                )
            for idx in range(iterations):
                if mode == "cold":
                    query_cache.clear_all_query_caches(reset_stats=True)
                    conn.close()
                    conn = db.connect(db_path)
                start = time.perf_counter()
                out = search_semantic.search_semantic(
                    conn, raw_query="补贴政策", tags=tags, runtime=runtime,
                    embedding_model=MODEL, rerank_model=RERANK_MODEL,
                    category_order=category_order, per_category=20,
                    rerank_enabled=True, query_cache_enabled=True,
                    rerank_timeout_seconds=search_config.DEFAULT_RERANK_TIMEOUT_SECONDS,
                )
                elapsed = (time.perf_counter() - start) * 1000.0
                if out["semantic"]["rerank_applied"] is not True:
                    reason = out["semantic"].get("rerank_fallback_reason") or "unknown"
                    raise RuntimeError(
                        f"rerank not applied in e2e ({mode} sample {idx + 1}): {reason}"
                    )
                e2e_samples[mode].append(elapsed)
                ids = [i["article_id"] for g in out["groups"] for i in g["items"]]
                if mode == "warm" and not expected_ids:
                    expected_ids = ids
        finally:
            conn.close()
    return {
        "semantic_rerank_on": {
            "cold": _stats(e2e_samples["cold"]),
            "warm": _stats(e2e_samples["warm"]),
        },
        "checks": {"non_empty": bool(expected_ids), "render_count": len(expected_ids)},
    }


def _clean_child_env() -> dict[str, str]:
    env = dict(os.environ)
    for key in list(env):
        if key.upper() in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"):
            env.pop(key, None)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    return env


def _run_child(extra_args: list[str]) -> None:
    cmd = [sys.executable, str(Path(__file__).resolve()), *extra_args]
    proc = subprocess.run(cmd, capture_output=True, text=True, env=_clean_child_env())
    if proc.returncode != 0:
        raise RuntimeError(
            f"benchmark child failed ({proc.returncode}): {proc.stderr[-1000:]}"
        )


def _generate_child_main(args: argparse.Namespace) -> int:
    db_path = _guard_allowed_path(Path(args.db_path))
    meta_out = _guard_allowed_path(Path(args.meta_out))
    if args.rows <= 0 or args.seed < 0:
        raise SystemExit("rows must be positive and seed non-negative")
    db_path.parent.mkdir(parents=True, exist_ok=True)
    meta = _generate_dataset(db_path, rows=args.rows, seed=args.seed)
    meta["generation_peak_rss_mb"] = _peak_rss_mb()
    meta_out.write_text(json.dumps(meta, ensure_ascii=False), encoding="utf-8")
    return 0


def _e2e_child_main(args: argparse.Namespace) -> int:
    db_path = _guard_allowed_path(Path(args.db_path))
    out_path = _guard_allowed_path(Path(args.meta_out))
    if args.iterations <= 0:
        raise SystemExit("iterations must be positive")
    tags, category_order = _load_context()
    runtime = _build_real_runtime() if args.real_model else SyntheticRuntime(_make_query_vector(args.seed))
    rss_before = _peak_rss_mb()
    e2e = _measure_e2e(
        db_path=db_path, runtime=runtime, tags=tags, category_order=category_order,
        iterations=args.iterations,
    )
    payload = {
        "e2e": e2e,
        "e2e_peak_rss_mb": _peak_rss_mb(),
        "e2e_rss_before_loops_mb": rss_before,
    }
    out_path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    return 0


def _run_size(
    *,
    rows: int,
    seed: int,
    rounds: int,
    iterations: int,
    out_dir: Path,
    real_model: bool,
    keep_db: bool,
) -> dict[str, Any]:
    size_dir = out_dir / f"size-{rows}"
    size_dir.mkdir(parents=True, exist_ok=True)
    tmp_root = out_dir / "_tmp"
    tmp_root.mkdir(parents=True, exist_ok=True)
    base_dir = Path(tempfile.mkdtemp(prefix=f"fr-search-base-{rows}-", dir=str(tmp_root)))
    base_db = base_dir / "insight.db"
    meta_file = base_dir / "dataset-meta.json"
    try:
        _run_child([
            "--internal-generate", "--db-path", str(base_db),
            "--meta-out", str(meta_file), "--rows", str(rows), "--seed", str(seed),
        ])
        meta = json.loads(meta_file.read_text(encoding="utf-8"))
        query_vector = [float(x) for x in meta.pop("query_vector")]
        generation_rss = float(meta.pop("generation_peak_rss_mb", 0.0))
        dataset_meta = meta
        round_docs: list[dict[str, Any]] = []
        all_plans: list[dict[str, Any]] = []
        tags, category_order = _load_context()
        for round_no in range(1, rounds + 1):
            tmp_dir = Path(tempfile.mkdtemp(prefix=f"fr-search-{rows}-r{round_no}-", dir=str(tmp_root)))
            db_path = tmp_dir / "insight.db"
            try:
                shutil.copy2(base_db, db_path)
                runtime = _build_real_runtime() if real_model else SyntheticRuntime(query_vector)
                stage_configs: list[dict[str, Any]] = [
                    {"name": "legacy_k3", "candidate_k": 0, "rerank_k": 0, "rerank_enabled": True},
                    {"name": "wide_k500_rerank3", "candidate_k": 500, "rerank_k": 3, "rerank_enabled": True},
                ]
                round_data: dict[str, Any] = {
                    "schema_version": "fr-search-bench-2",
                    "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
                    "round": round_no,
                    "rows": rows,
                    "seed": seed,
                    "model_mode": "real_local_model" if real_model else "synthetic_fake_mock",
                    "real_model_calls": bool(real_model),
                    "dataset": dataset_meta,
                    "machine": {
                        "platform": platform.platform(),
                        "python": platform.python_version(),
                        "sqlite": sqlite3.sqlite_version,
                        "cpu_count": os.cpu_count(),
                    },
                    "config": {"iterations": iterations, "per_category": 20, "rerank_max_per_category": 3},
                    "stages": {},
                    "e2e": {},
                    "correctness": {},
                }
                for cfg in stage_configs:
                    name = str(cfg["name"])
                    stage_ms: dict[str, dict[str, list[float]]] = {"cold": {}, "warm": {}}
                    for mode in ("cold", "warm"):
                        conn = db.connect(db_path)
                        try:
                            if mode == "warm":
                                query_cache.clear_all_query_caches(reset_stats=True)
                                _stage_probe(
                                    conn, runtime=runtime, query_text="补贴政策", keyword_query="补贴",
                                    tags=tags, category_order=category_order,
                                    candidate_k=int(cfg["candidate_k"]), rerank_k=int(cfg["rerank_k"]),
                                    rerank_enabled=bool(cfg["rerank_enabled"]),
                                )
                            else:
                                conn.close()
                                conn = db.connect(db_path)
                            for _ in range(iterations):
                                if mode == "cold":
                                    query_cache.clear_all_query_caches(reset_stats=True)
                                    conn.close()
                                    conn = db.connect(db_path)
                                timings, ids, probe_status = _stage_probe(
                                    conn, runtime=runtime, query_text="补贴政策", keyword_query="补贴",
                                    tags=tags, category_order=category_order,
                                    candidate_k=int(cfg["candidate_k"]), rerank_k=int(cfg["rerank_k"]),
                                    rerank_enabled=bool(cfg["rerank_enabled"]),
                                )
                                _require_stage_probe_ok(
                                    probe_status,
                                    label=f"{name}/{mode} sample "
                                    f"{len(stage_ms[mode].get('rerank', [])) + 1}",
                                )
                                for key, value in timings.items():
                                    stage_ms[mode].setdefault(key, []).append(value)
                                if not ids:
                                    raise RuntimeError("stage probe produced empty results")
                        finally:
                            if conn:
                                conn.close()
                    round_data["stages"][name] = {
                        mode: {stage: _stats(values) for stage, values in stage_map.items()}
                        for mode, stage_map in stage_ms.items()
                    }
                parent_probe_peak_rss = _peak_rss_mb()
                e2e_file = tmp_dir / "e2e.json"
                e2e_args = [
                    "--internal-e2e", "--db-path", str(db_path),
                    "--meta-out", str(e2e_file), "--iterations", str(iterations),
                    "--seed", str(seed),
                ]
                if real_model:
                    e2e_args.append("--real-model")
                _run_child(e2e_args)
                e2e_payload = json.loads(e2e_file.read_text(encoding="utf-8"))
                round_data["e2e"] = e2e_payload["e2e"]
                round_data["rss_mb"] = {
                    "e2e_isolated_child_peak": float(e2e_payload["e2e_peak_rss_mb"]),
                    "e2e_isolated_child_before_loops": float(e2e_payload["e2e_rss_before_loops_mb"]),
                    "stage_probe_parent_peak": float(parent_probe_peak_rss),
                    "dataset_generation_child_peak": generation_rss,
                }
                conn = db.connect(db_path)
                try:
                    _stage_timings, staged_ids, _stage_status = _stage_probe(
                        conn, runtime=runtime, query_text="补贴政策", keyword_query="补贴",
                        tags=tags, category_order=category_order, candidate_k=0, rerank_k=0,
                        rerank_enabled=False,
                    )
                    out = search_semantic.search_semantic(
                        conn, raw_query="补贴政策", tags=tags, runtime=runtime,
                        embedding_model=MODEL, category_order=category_order,
                        per_category=20, rerank_enabled=False, query_cache_enabled=False,
                    )
                    prod_ids = [i["article_id"] for g in out["groups"] for i in g["items"]]
                    round_data["correctness"] = {
                        "stage_ids_match_production_rerank_off": staged_ids == prod_ids,
                        "stage_top5": staged_ids[:5],
                        "production_top5": prod_ids[:5],
                    }
                    if staged_ids != prod_ids:
                        raise RuntimeError("stage probe ids differ from production search_semantic")
                    if round_no == 1:
                        all_plans = _capture_explain(conn, runtime, tags, category_order)
                finally:
                    conn.close()
                round_file = size_dir / f"round-{round_no}.json"
                round_file.write_text(json.dumps(round_data, ensure_ascii=False, indent=2), encoding="utf-8")
                round_data["raw_file"] = str(round_file)
                round_docs.append(round_data)
            finally:
                if not keep_db:
                    resolved_tmp = tmp_dir.resolve()
                    if tmp_root.resolve() in resolved_tmp.parents:
                        shutil.rmtree(resolved_tmp, ignore_errors=True)
        summary = _summarize(rows=rows, seed=seed, rounds=round_docs, plans=all_plans)
        (size_dir / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
        (size_dir / "summary.md").write_text(_render_markdown(summary), encoding="utf-8")
        return summary
    finally:
        if not keep_db:
            resolved_base = base_dir.resolve()
            if tmp_root.resolve() in resolved_base.parents:
                shutil.rmtree(resolved_base, ignore_errors=True)


def _median(values: Sequence[float | None]) -> float | None:
    cleaned = [float(v) for v in values if v is not None]
    if not cleaned:
        return None
    return round(statistics.median(cleaned), 3)


def _summarize(*, rows: int, seed: int, rounds: list[dict[str, Any]], plans: list[dict[str, Any]]) -> dict[str, Any]:
    stage_names = sorted({name for r in rounds for name in r["stages"]})
    aggregated: dict[str, Any] = {}
    for name in stage_names:
        aggregated[name] = {}
        for mode in ("cold", "warm"):
            aggregated[name][mode] = {}
            stage_keys = sorted({k for r in rounds for k in r["stages"].get(name, {}).get(mode, {})})
            for stage in stage_keys:
                aggregated[name][mode][stage] = {
                    metric: _median([r["stages"].get(name, {}).get(mode, {}).get(stage, {}).get(metric) for r in rounds])
                    for metric in ("p50", "p95", "p99", "mean")
                }
    e2e: dict[str, Any] = {"semantic_rerank_on": {}}
    for mode in ("cold", "warm"):
        e2e["semantic_rerank_on"][mode] = {
            metric: _median([r["e2e"]["semantic_rerank_on"][mode].get(metric) for r in rounds])
            for metric in ("p50", "p95", "p99", "mean")
        }
    e2e_rss = [float(r["rss_mb"]["e2e_isolated_child_peak"]) for r in rounds]
    probe_rss = [float(r["rss_mb"]["stage_probe_parent_peak"]) for r in rounds]
    gen_rss = [float(r["rss_mb"]["dataset_generation_child_peak"]) for r in rounds]
    return {
        "schema_version": "fr-search-bench-summary-2",
        "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "rows": rows,
        "seed": seed,
        "rounds": len(rounds),
        "model_mode": rounds[0]["model_mode"] if rounds else "unknown",
        "dataset": rounds[0]["dataset"] if rounds else {},
        "machine": rounds[0]["machine"] if rounds else {},
        "rss_mb": {
            "e2e_isolated_child_peak_max": max(e2e_rss, default=0.0),
            "e2e_isolated_child_peak_median": _median(e2e_rss),
            "e2e_isolated_child_before_loops_median": _median([
                float(r["rss_mb"]["e2e_isolated_child_before_loops"]) for r in rounds
            ]),
            "stage_probe_parent_peak_max": max(probe_rss, default=0.0),
            "stage_probe_parent_peak_median": _median(probe_rss),
            "dataset_generation_child_peak_max": max(gen_rss, default=0.0),
            "dataset_generation_child_peak_median": _median(gen_rss),
            "scope_note": (
                "e2e_isolated_child_peak = dedicated child running only search_semantic loops; "
                "stage_probe_parent_peak = parent process running streaming stage probe (not production e2e RSS)"
            ),
        },
        "aggregated_median_of_rounds_ms": {"stages": aggregated, "e2e": e2e},
        "raw_rounds": [
            {"round": r["round"], "raw_file": r.get("raw_file"), "rss_mb": r["rss_mb"]}
            for r in rounds
        ],
        "explain_query_plan": plans,
        "notes": [
            "Default model mode is synthetic fake runtime; no real LLM/embedding/rerank model was called.",
            "Cold = fresh SQLite connection + cleared process query cache; OS page cache is NOT dropped.",
            "Warm = reused connection + cached query embedding.",
            "Stage probe streams vector chunks (no full vector materialization).",
            "E2E timing and RSS are measured in a dedicated child process; stage probe peak is reported separately and must not be used as production e2e RSS.",
            "rerank stage under synthetic runtime measures bounded runner overhead, not real cross-encoder latency.",
        ],
    }


def _render_markdown(summary: dict[str, Any]) -> str:
    rows = summary["rows"]
    seed = summary["seed"]
    rounds = summary["rounds"]
    mode_label = summary["model_mode"]
    dataset = summary["dataset"]
    digest = dataset.get("digest", "")
    db_bytes = dataset.get("db_bytes")
    rss = summary["rss_mb"]
    machine = summary["machine"]
    lines: list[str] = [
        f"# Search benchmark summary — {rows} rows",
        "",
        f"- seed: `{seed}`; rounds: {rounds}; mode: `{mode_label}`",
        f"- dataset digest: `{digest}`; db_bytes: {db_bytes}",
        "- RSS (MB): e2e isolated child peak max `{}` (median `{}`); stage probe parent peak max `{}` (streaming probe; NOT production e2e RSS); dataset generation child peak max `{}`".format(
            rss["e2e_isolated_child_peak_max"],
            rss["e2e_isolated_child_peak_median"],
            rss["stage_probe_parent_peak_max"],
            rss["dataset_generation_child_peak_max"],
        ),
        f"- machine: {machine}",
        "",
        "> Cold = fresh SQLite connection + cleared in-process query cache (OS page cache not dropped).",
        "> Synthetic fake runtime by default; no real model call. Rerank stage is runner overhead only.",
        "> E2E timing/RSS runs in a dedicated child process; stage probe now streams chunks and its parent RSS is reported separately.",
        "",
    ]
    stage_summary = summary["aggregated_median_of_rounds_ms"]["stages"]
    for name, data in stage_summary.items():
        lines.extend([
            f"## Stages `{name}` (median of rounds, ms)",
            "",
            "| mode | stage | P50 | P95 | P99 | mean |",
            "|---|---|---:|---:|---:|---:|",
        ])
        for mode in ("cold", "warm"):
            for stage, metrics in data[mode].items():
                p50 = metrics["p50"]
                p95 = metrics["p95"]
                p99 = metrics["p99"]
                mean = metrics["mean"]
                lines.append(f"| {mode} | {stage} | {p50} | {p95} | {p99} | {mean} |")
        lines.append("")
    e2e = summary["aggregated_median_of_rounds_ms"]["e2e"]["semantic_rerank_on"]
    cold = e2e["cold"]
    warm = e2e["warm"]
    cold_p50, cold_p95, cold_p99, cold_mean = cold["p50"], cold["p95"], cold["p99"], cold["mean"]
    warm_p50, warm_p95, warm_p99, warm_mean = warm["p50"], warm["p95"], warm["p99"], warm["mean"]
    lines.extend([
        "## End-to-end `search_semantic` (rerank on, median of rounds, ms)",
        "",
        "| mode | P50 | P95 | P99 | mean |",
        "|---|---:|---:|---:|---:|",
        f"| cold | {cold_p50} | {cold_p95} | {cold_p99} | {cold_mean} |",
        f"| warm | {warm_p50} | {warm_p95} | {warm_p99} | {warm_mean} |",
        "",
        "## EXPLAIN QUERY PLAN",
        "",
    ])
    for idx, plan in enumerate(summary.get("explain_query_plan") or [], 1):
        lines.extend([
            f"### Query {idx}",
            "```sql",
            str(plan["sql"])[:600],
            "```",
            "```text",
            *[str(item) for item in plan["plan"]],
            "```",
            "",
        ])
    lines.append("## Raw rounds")
    for item in summary["raw_rounds"]:
        round_no = item["round"]
        raw_file = item["raw_file"]
        round_rss = item["rss_mb"]
        e2e_peak = round_rss["e2e_isolated_child_peak"]
        probe_peak = round_rss["stage_probe_parent_peak"]
        lines.append(
            f"- round {round_no}: `{raw_file}` (e2e child peak {e2e_peak} MB; probe parent peak {probe_peak} MB)"
        )
    lines.append("")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="WP4 isolated search benchmark (synthetic by default)")
    parser.add_argument("--rows", type=int, default=5000)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--iterations", type=int, default=12)
    parser.add_argument("--seed", type=int, default=20270101)
    parser.add_argument("--out-dir", default=str(DEFAULT_OUT))
    parser.add_argument("--real-model", action="store_true", help="explicit authorization to load real local models")
    parser.add_argument("--keep-db", action="store_true")
    parser.add_argument("--internal-generate", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--internal-e2e", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--db-path", default="", help=argparse.SUPPRESS)
    parser.add_argument("--meta-out", default="", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    for key in list(os.environ):
        if key.upper() in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"):
            del os.environ[key]
    if args.internal_generate:
        return _generate_child_main(args)
    if args.internal_e2e:
        return _e2e_child_main(args)
    out_dir = _guard_out_dir(Path(args.out_dir))
    out_dir.mkdir(parents=True, exist_ok=True)
    if args.rows <= 0 or args.rounds <= 0 or args.iterations <= 0:
        raise SystemExit("rows/rounds/iterations must be positive")
    started = time.perf_counter()
    summary = _run_size(
        rows=args.rows, seed=args.seed, rounds=args.rounds, iterations=args.iterations,
        out_dir=out_dir, real_model=bool(args.real_model), keep_db=bool(args.keep_db),
    )
    summary["elapsed_seconds"] = round(time.perf_counter() - started, 2)
    print(json.dumps({
        "rows": summary["rows"],
        "rounds": summary["rounds"],
        "model_mode": summary["model_mode"],
        "rss_mb": summary["rss_mb"],
        "out_dir": str(out_dir / f"size-{args.rows}"),
        "elapsed_seconds": summary["elapsed_seconds"],
    }, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
