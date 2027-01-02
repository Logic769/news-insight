#!/usr/bin/env python3
r"""WP11 insight 侧隔离 5000 条磁盘/WAL 基准。

- 复用 tools/generate_perf_dataset.py（seed 20261230，5000 条）与 wp8_insight_bench 的场景构造；
- 追加确定性 512 维假向量（仅测 DB/计算热路径，mock，不代表语义质量）；
- 创建临时用户并用真实 PBKDF2(600k) 度量登录校验单线程成本；
- 仅用 E:\news\.local\wp11\perf 下临时目录，不读生产 DB/不联网/不调用真实 LLM。
- 输出 P50/P95/P99、错误率、EXPLAIN、DB/WAL 大小、10 条批写。
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import platform
import secrets
import shutil
import sqlite3
import string
import sys
import tempfile
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

TOOLS_DIR = Path(__file__).resolve().parent
ROOT = TOOLS_DIR.parent
for _p in (TOOLS_DIR, ROOT):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

PERF_ROOT = Path(r"E:\news\.local\wp11\perf")
PROTECTED = [
    Path(r"E:\news\data").resolve(),
    Path(r"E:\news\data_live").resolve(),
    Path(r"E:\news\backups").resolve(),
    (ROOT / "data").resolve(),
    (ROOT / "data_live").resolve(),
    (ROOT / "backups").resolve(),
    Path(r"E:\newsdocker").resolve(),
]


def guard_path(path: Path) -> Path:
    resolved = path.resolve()
    for root in PROTECTED:
        if resolved == root or root in resolved.parents:
            raise ValueError(f"refusing protected path: {resolved}")
    return resolved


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


def pctf(values: list[float], pct: float) -> float:
    value = percentile(values, pct)
    return float(value) if value is not None else 0.0


def stats(samples: list[float], *, errors: int = 0, warmup: int = 0, last_error: str = "") -> dict[str, Any]:
    total = len(samples) + errors
    ordered = sorted(samples)
    out: dict[str, Any] = {
        "samples": len(samples),
        "errors": errors,
        "error_rate": round(errors / total, 6) if total else 0.0,
        "mean_ms": round(sum(samples) / len(samples), 4) if samples else None,
        "p50_ms": round(pctf(samples, 50), 4) if samples else None,
        "p95_ms": round(pctf(samples, 95), 4) if samples else None,
        "p99_ms": round(pctf(samples, 99), 4) if samples else None,
        "min_ms": round(ordered[0], 4) if ordered else None,
        "max_ms": round(ordered[-1], 4) if ordered else None,
        "warmup": warmup,
    }
    if last_error:
        out["last_error"] = last_error
    return out


def time_call(fn: Callable[[], Any], *, warmup: int, iterations: int) -> dict[str, Any]:
    errors = 0
    last_error = ""
    for _ in range(max(0, warmup)):
        try:
            fn()
        except Exception as exc:
            errors += 1
            last_error = f"{type(exc).__name__}: {exc}"
    samples: list[float] = []
    for _ in range(iterations):
        start = time.perf_counter()
        try:
            fn()
        except Exception as exc:
            errors += 1
            last_error = f"{type(exc).__name__}: {exc}"
            continue
        samples.append((time.perf_counter() - start) * 1000.0)
    return stats(samples, errors=errors, warmup=warmup, last_error=last_error)


def raw_size(db_path: Path) -> dict[str, Any]:
    def size(p: Path) -> int:
        return p.stat().st_size if p.exists() else 0
    conn = sqlite3.connect(db_path)
    try:
        page_count = int(conn.execute("PRAGMA page_count").fetchone()[0])
        page_size = int(conn.execute("PRAGMA page_size").fetchone()[0])
        freelist = int(conn.execute("PRAGMA freelist_count").fetchone()[0])
        journal = str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
        busy_timeout = int(conn.execute("PRAGMA busy_timeout").fetchone()[0])
    finally:
        conn.close()
    return {
        "db_bytes": size(db_path),
        "wal_bytes": size(Path(str(db_path) + "-wal")),
        "shm_bytes": size(Path(str(db_path) + "-shm")),
        "page_count": page_count,
        "page_size": page_size,
        "freelist_count": freelist,
        "allocated_bytes": page_count * page_size,
        "journal_mode": journal,
        "busy_timeout_ms": busy_timeout,
        "total_bytes": size(db_path) + size(Path(str(db_path) + "-wal")),
    }


class FakeRuntime:
    """确定性 512 维假 embedding + 假 rerank；仅用于 DB/计算热路径，不联网。"""

    def __init__(self, dim: int = 512):
        self.dim = dim
        self.available = True
        self.rerank_available = True
        self.embed_calls = 0
        self.rerank_calls = 0

    def _vec(self, text: str) -> list[float]:
        import numpy as np
        seed = int.from_bytes(hashlib.sha256(text.encode("utf-8")).digest()[:8], "little")
        rng = np.random.default_rng(seed)
        vec = rng.standard_normal(self.dim).astype("float32")
        norm = float(np.linalg.norm(vec)) or 1.0
        return (vec / norm).tolist()

    def embed_texts(self, texts: list[str]) -> list[list[float]]:
        self.embed_calls += 1
        return [self._vec(str(t)) for t in texts]

    def rerank(self, query: str, documents: list[str]) -> list[float]:
        self.rerank_calls += 1
        return [0.5 + (i % 5) * 0.05 for i, _ in enumerate(documents)]


def run_benchmark(*, rows: int, seed: int, iterations: int, warmup: int, write_rounds: int) -> dict[str, Any]:
    import generate_perf_dataset
    import wp8_insight_bench as wb

    from app import accounts, auth, db, search_semantic

    wb.EMBED_MODEL = "wp11-fake-embed-512"
    wb.EMBED_DIM = 512
    PERF_ROOT.mkdir(parents=True, exist_ok=True)
    tmp_root = PERF_ROOT / "tmp"
    tmp_root.mkdir(parents=True, exist_ok=True)
    tmp = Path(tempfile.mkdtemp(prefix="wp11-insight-db-", dir=str(tmp_root)))
    try:
        data_dir = tmp / "data"
        meta = generate_perf_dataset.generate_dataset(data_dir, seed=seed, count=rows, force=True)
        db_path = data_dir / generate_perf_dataset.DB_FILENAME
        setup_conn = db.connect(db_path)
        try:
            embed_count = wb._add_deterministic_embeddings(setup_conn, seed=seed)
            setup_conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        finally:
            setup_conn.close()
        initial_size = raw_size(db_path)

        # temp users with real PBKDF2 defaults (synthetic password never logged/persisted)
        alphabet = string.ascii_letters + string.digits
        password = "Wp11!" + "".join(secrets.choice(alphabet) for _ in range(16))
        conn = db.connect(db_path)
        user_rows: list[dict[str, Any]] = []
        try:
            for i in range(3):
                username = f"wp11_bench_u{i}"
                auth.create_user(
                    conn, username=username, password=password, display_name=f"WP11 Bench {i}",
                    department="perf", role="user", must_change_password=False,
                )
                row = accounts.get_user_by_username(conn, username, include_secret=True)
                assert row is not None
                user_rows.append(row)
        finally:
            conn.close()

        login_samples: list[float] = []
        login_errors = 0
        for _ in range(warmup):
            row = user_rows[0]
            auth.verify_password(password, salt=str(row["password_salt"]), expected_hash=str(row["password_hash"]), iterations=int(row["password_iterations"]))
        for i in range(iterations):
            row = user_rows[i % len(user_rows)]
            start = time.perf_counter()
            try:
                ok = auth.verify_password(password, salt=str(row["password_salt"]), expected_hash=str(row["password_hash"]), iterations=int(row["password_iterations"]))
                assert ok
            except Exception:
                login_errors += 1
                continue
            login_samples.append((time.perf_counter() - start) * 1000.0)
        login_verify = stats(login_samples, errors=login_errors, warmup=warmup)
        login_verify["iterations"] = int(user_rows[0]["password_iterations"])
        login_verify["note"] = "PBKDF2-HMAC-SHA256 verify only (single thread); HTTP login measured separately by wp11_perf_harness"

        conn = db.connect(db_path)
        try:
            ctx = wb._build_ctx(conn)
            assert int(ctx["total"]) == rows
            explain = wb._collect_explain(conn, ctx)
            scenario_fns = wb._build_scenarios(conn, ctx)
            timings: dict[str, Any] = {}
            for name, fn in scenario_fns.items():
                timings[name] = time_call(fn, warmup=warmup, iterations=iterations)

            fake_runtime = FakeRuntime(dim=512)

            def _semantic(*, rerank: bool) -> Callable[[], Any]:
                def _run() -> Any:
                    return search_semantic.search_semantic(
                        conn, raw_query="人工智能", tags=ctx["tags"], runtime=fake_runtime,
                        embedding_model=wb.EMBED_MODEL, rerank_model="wp11-fake-reranker",
                        category_order=ctx["category_order"], categories=None, industries=None,
                        sources=None, published_from=None, published_to=None, min_relevance=None,
                        value_band=None, value_active=False, per_category=20, include_body=False,
                        sort="relevance", rerank_max_per_category=3, rerank_doc_chars=300,
                        rerank_min_score=0.2, rerank_enabled=rerank, hybrid=False, keyword_top=10,
                        query_cache_enabled=False,
                    )
                return _run

            for label, rerank in (("semantic_full_fake_no_rerank", False), ("semantic_full_fake_with_rerank", True)):
                timings[label] = time_call(_semantic(rerank=rerank), warmup=warmup, iterations=iterations)
                timings[label]["note"] = "mock: deterministic 512-dim fake embeddings + fake runtime, no network/real model"

            # 10-row batch write via db.save_analysis in one commit per round
            write_samples: list[float] = []
            write_errors = 0
            prefix = "wp11-bench-write"
            for round_no in range(warmup + write_rounds):
                start = time.perf_counter()
                try:
                    for item_no in range(10):
                        wb._write_bench_row(conn, f"{prefix}-{round_no}-{item_no}", round_no, item_no)
                    conn.commit()
                    elapsed = (time.perf_counter() - start) * 1000.0
                    if round_no >= warmup:
                        write_samples.append(elapsed)
                except Exception:
                    write_errors += 1
                    conn.rollback()
            timings["batch_write_10"] = stats(write_samples, errors=write_errors, warmup=warmup)
            timings["batch_write_10"].update({"rows_per_batch": 10, "rounds": write_rounds})
            after_writes_size = raw_size(db_path)
            # verify batch write idempotency / rows
            count = int(conn.execute("SELECT COUNT(*) FROM analyzed_articles WHERE article_id LIKE ?", [f"{prefix}-%"]).fetchone()[0])
            assert count == (warmup + write_rounds) * 10
            detail = db.get_article(conn, f"{prefix}-{warmup}-0")
            assert detail is not None and detail.get("body")
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            final_size = raw_size(db_path)

            # lightweight correctness assertions on scenarios
            rows_list, total, _undated = db.list_analyzed(conn, tag=None, limit=20, offset=0, sort="published_desc")
            assert len(rows_list) == 20 and total >= rows
            page10, total10, _ = db.list_analyzed(conn, tag=None, limit=20, offset=180, sort="published_desc")
            assert len(page10) == 20 and total10 == total
            detail0 = db.get_article(conn, str(rows_list[0]["article_id"]))
            assert detail0 is not None and detail0.get("body")
            kw = db.search_grouped(conn, raw_query="补贴", tags=ctx["tags"], category_order=ctx["category_order"])
            assert int(kw["total"]) > 0
            sem = search_semantic.search_semantic(
                conn, raw_query="人工智能", tags=ctx["tags"], runtime=fake_runtime,
                embedding_model=wb.EMBED_MODEL, category_order=ctx["category_order"],
                rerank_enabled=False, per_category=20, include_body=False, query_cache_enabled=False,
            )
            assert sem["mode"] == "semantic" and "groups" in sem
            checks = {
                "total_rows_initial": int(ctx["total"]),
                "embeddings_count": int(embed_count),
                "list_returns_20": True,
                "page10_returns_20": True,
                "detail_has_body": True,
                "keyword_2char_total": int(kw["total"]),
                "semantic_groups": len(sem.get("groups") or []),
                "batch_rows": count,
                "fake_runtime_embed_calls": fake_runtime.embed_calls,
                "fake_runtime_rerank_calls": fake_runtime.rerank_calls,
            }
        finally:
            conn.close()

        return {
            "schema_version": "wp11-insight-db-1",
            "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
            "machine": {
                "platform": platform.platform(),
                "python_version": platform.python_version(),
                "cpu_count": os.cpu_count(),
                "sqlite_version": sqlite3.sqlite_version,
            },
            "isolation": {
                "mode": "temp_dir_disk_wal",
                "temp_dir_under_perf_root": True,
                "production_data_touched": False,
                "llm_calls": 0,
                "embedding_model_calls_real": 0,
            },
            "dataset": {
                "seed": seed, "rows": rows, "digest": meta.get("database_digest"),
                "sources": meta.get("sources", {}).get("count"),
                "categories": meta.get("categories"),
                "embeddings": {"model": wb.EMBED_MODEL, "dim": wb.EMBED_DIM, "count": int(embed_count), "kind": "deterministic_fake"},
            },
            "config": {"iterations": iterations, "warmup": warmup, "write_rounds": write_rounds, "rows_per_batch": 10},
            "timings_ms": timings,
            "login_verify_ms": login_verify,
            "explain_query_plan": explain,
            "db_size": {
                "initial": initial_size,
                "after_writes_before_checkpoint": after_writes_size,
                "after_checkpoint": final_size,
            },
            "correctness": checks,
        }
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="WP11 insight 隔离 5000 条 DB 基准")
    parser.add_argument("--out-dir", default=str(PERF_ROOT / "db-bench"))
    parser.add_argument("--seed", type=int, default=20261230)
    parser.add_argument("--rows", type=int, default=5000)
    parser.add_argument("--iterations", type=int, default=100)
    parser.add_argument("--warmup", type=int, default=10)
    parser.add_argument("--write-rounds", type=int, default=20)
    args = parser.parse_args(argv)
    try:
        if args.rows < 5000:
            raise ValueError("rows must be >= 5000 for WP11 benchmark")
        report = run_benchmark(rows=args.rows, seed=args.seed, iterations=args.iterations, warmup=args.warmup, write_rounds=args.write_rounds)
        out_dir = guard_path(Path(args.out_dir))
        out_dir.mkdir(parents=True, exist_ok=True)
        json_path = out_dir / "insight_db_bench.json"
        json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        summary = {k: {"p50_ms": v["p50_ms"], "p95_ms": v["p95_ms"], "p99_ms": v["p99_ms"], "errors": v["errors"]} for k, v in report["timings_ms"].items()}
        summary["login_verify_ms"] = {k: report["login_verify_ms"][k] for k in ("mean_ms", "p50_ms", "p95_ms", "p99_ms")}
        print(json.dumps({"json": str(json_path), "scenarios": summary}, ensure_ascii=False))
        return 0
    except Exception as exc:
        print(f"ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
