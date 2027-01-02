#!/usr/bin/env python3
r"""WP6 索引证据基准：50k 数据集上的 DB 大小 / VACUUM / 迁移 / 幂等 / EXPLAIN / 写放大。

只读源数据集 E:\news\.local\wp6\datasets\insight-<rows>\insight.db，复制到
E:\news\.local\wp6\index_test 下的隔离副本操作；不触碰生产/data/backups。
输出完整 JSON 到 E:\news\.local\wp6\index_test\index_report.json。
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import platform
import sqlite3
import statistics
import sys
import time
from pathlib import Path
from typing import Any

import numpy as np

TOOLS_DIR = Path(__file__).resolve().parent
ROOT = TOOLS_DIR.parent
for _p in (TOOLS_DIR, ROOT):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import wp6_scale_bench as bench  # noqa: E402

from app import db  # noqa: E402

INDEX = "idx_embeddings_model_article"
MODEL = bench.MODEL
DIM = bench.DIM


def _guard(path: Path) -> Path:
    return bench.guard_path(path)


def _clone(src: Path, dst: Path) -> None:
    for suffix in ("", "-wal", "-shm"):
        candidate = Path(str(dst) + suffix)
        if candidate.exists():
            candidate.unlink()
    source = sqlite3.connect(src)
    target = sqlite3.connect(dst)
    try:
        source.backup(target)
    finally:
        target.close()
        source.close()


def _vacuum(path: Path) -> tuple[float, int]:
    conn = sqlite3.connect(path)
    try:
        start = time.perf_counter()
        conn.execute("VACUUM")
        conn.commit()
        ms = (time.perf_counter() - start) * 1000.0
    finally:
        conn.close()
    return ms, path.stat().st_size


def _write_test(path: Path, *, n: int = 300) -> dict[str, Any]:
    conn = sqlite3.connect(path, timeout=30)
    conn.execute("PRAGMA busy_timeout=30000")
    rng = np.random.default_rng(7)
    blob = rng.standard_normal(DIM).astype("<f4").tobytes()
    conn.execute(
        "INSERT INTO article_embeddings(article_id,model,dim,vector,text_hash,created_at)"
        " VALUES (?,?,?,?,?,?) ON CONFLICT(article_id) DO UPDATE SET vector=excluded.vector",
        ("wp6-warm", MODEL, DIM, blob, "h", "2026-12-31T00:00:00Z"),
    )
    conn.commit()
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    times: list[float] = []
    try:
        for i in range(n):
            start = time.perf_counter()
            conn.execute(
                "INSERT INTO article_embeddings(article_id,model,dim,vector,text_hash,created_at)"
                " VALUES (?,?,?,?,?,?) ON CONFLICT(article_id) DO UPDATE SET"
                " vector=excluded.vector, text_hash=excluded.text_hash",
                (f"wp6-wa-{i}", MODEL, DIM, blob, "h", "2026-12-31T00:00:00Z"),
            )
            conn.commit()
            times.append((time.perf_counter() - start) * 1000.0)
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    finally:
        conn.close()
    ordered = sorted(times)
    return {
        "rows": n,
        "mean_ms": round(statistics.mean(times), 4),
        "p50_ms": round(statistics.median(times), 4),
        "p95_ms": round(ordered[int(0.95 * n) - 1], 4),
        "db_bytes": path.stat().st_size,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="WP6 索引大小/迁移/写放大证据基准")
    parser.add_argument("--rows", type=int, default=50000)
    parser.add_argument("--dataset-dir", default="")
    parser.add_argument("--out-dir", default=r"E:\news\.local\wp6\index_test")
    args = parser.parse_args(argv)
    src_dir = (
        Path(args.dataset_dir)
        if args.dataset_dir
        else Path(r"E:\news\.local\wp6\datasets") / f"insight-{args.rows}"
    )
    src = src_dir / "insight.db"
    out_dir = _guard(Path(args.out_dir))
    out_dir.mkdir(parents=True, exist_ok=True)
    noidx = out_dir / "noidx_full.db"
    withidx = out_dir / "withidx_full.db"
    _clone(src, noidx)
    _clone(src, withidx)
    conn = sqlite3.connect(noidx)
    try:
        conn.execute(f"DROP INDEX IF EXISTS {INDEX}")
        conn.commit()
    finally:
        conn.close()
    vacuum_noidx_ms, size_noidx = _vacuum(noidx)
    vacuum_withidx_ms, size_withidx = _vacuum(withidx)

    # migration from no-index copy + idempotent second init_db
    start = time.perf_counter()
    db.init_db(noidx)
    migration_ms = (time.perf_counter() - start) * 1000.0
    start = time.perf_counter()
    db.init_db(noidx)
    second_init_ms = (time.perf_counter() - start) * 1000.0
    conn = sqlite3.connect(noidx)
    try:
        index_present = (
            conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='index' AND name=?", (INDEX,)
            ).fetchone()
            is not None
        )
        explain = [
            str(row[3])
            for row in conn.execute(
                "EXPLAIN QUERY PLAN SELECT COUNT(*) FROM analyzed_articles a"
                " JOIN article_embeddings e ON e.article_id = a.article_id AND e.model = ?",
                (MODEL,),
            )
        ]
        row_count = int(conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0])
    finally:
        conn.close()

    # write amplification on fresh copies (indexed copy already has the index)
    noidx_write = out_dir / "noidx_write.db"
    withidx_write = out_dir / "withidx_write.db"
    _clone(src, noidx_write)
    _clone(src, withidx_write)
    conn = sqlite3.connect(noidx_write)
    try:
        conn.execute(f"DROP INDEX IF EXISTS {INDEX}")
        conn.commit()
    finally:
        conn.close()
    write_noidx = _write_test(noidx_write)
    write_withidx = _write_test(withidx_write)

    report: dict[str, Any] = {
        "schema_version": "wp6-index-evidence-1",
        "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "machine": {
            "platform": platform.platform(),
            "python_version": platform.python_version(),
            "sqlite_version": sqlite3.sqlite_version,
            "numpy_version": np.__version__,
        },
        "source": {
            "dataset": str(src),
            "rows": row_count,
            "index_before": INDEX,
        },
        "index": {
            "name": INDEX,
            "ddl": f"CREATE INDEX IF NOT EXISTS {INDEX} ON article_embeddings(model, article_id)",
        },
        "vacuumed_sizes": {
            "without_index_bytes": size_noidx,
            "with_index_bytes": size_withidx,
            "delta_bytes": size_withidx - size_noidx,
            "delta_ratio": round((size_withidx - size_noidx) / size_noidx, 6) if size_noidx else None,
            "vacuum_ms_without_index": round(vacuum_noidx_ms, 2),
            "vacuum_ms_with_index": round(vacuum_withidx_ms, 2),
        },
        "migration": {
            "init_db_ms": round(migration_ms, 2),
            "second_init_db_idempotent_ms": round(second_init_ms, 2),
            "index_present_after_init": index_present,
            "explain_coverage_count": explain,
        },
        "embedding_upsert_300": {
            "without_index": write_noidx,
            "with_index": write_withidx,
        },
    }
    report_path = out_dir / "index_report.json"
    report_path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    print(json.dumps({"json": str(report_path), **report["vacuumed_sizes"], **report["migration"]}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
