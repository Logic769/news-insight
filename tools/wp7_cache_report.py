"""WP7 cache/embedding/near-duplicate report (read-only by default).

Usage:
    python tools/wp7_cache_report.py --db data/insight.db --hours 24 --format json
    python tools/wp7_cache_report.py --db data/insight.db --format table

The report contains only aggregate counts/latencies/sizes and invalidation
reasons; it never prints article titles/bodies, prompts, queries or secrets.
`--near-duplicate-scan` is opt-in and only writes hint rows (never merges).
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from pathlib import Path
from typing import Any

_TOOLS_DIR = Path(__file__).resolve().parent
_ROOT = _TOOLS_DIR.parent
for _path in (_TOOLS_DIR, _ROOT):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from app import analysis_contract, db, input_budget, query_cache, similarity, stage_cache  # noqa: E402

REPORT_VERSION = "wp7-cache-report-v1"


def _embedding_stats(conn: sqlite3.Connection, settings: Any = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "analyzed_articles": 0,
        "embeddings": 0,
        "coverage": 0.0,
        "by_model": {},
        "signature": {
            "with_content_hash": 0,
            "with_hash_version": 0,
            "with_preprocess_version": 0,
            "legacy_missing_signature": 0,
        },
        "reuse_ready": 0,
        "stale": 0,
    }
    if settings is not None:
        expected_model = str(getattr(settings, "local_embed_model", "") or "")
        expected_pv = str(
            getattr(settings, "embedding_preprocess_version", db.EMBEDDING_PREPROCESS_VERSION)
            or db.EMBEDDING_PREPROCESS_VERSION
        )
        try:
            max_chars = input_budget.effective_embed_chars(settings)
        except Exception:
            max_chars = 500
    else:
        # Offline CLI without Settings: compare against env hints when present
        # (including STAGE_BUDGET_EMBEDDING_CHARS/TOKENS aliases); when no model
        # hint is configured, keep the row's own model (still validates
        # text_hash/content_hash/preprocess_version).
        expected_model = os.environ.get("LOCAL_EMBED_MODEL", "").strip()
        expected_pv = (
            os.environ.get("EMBEDDING_PREPROCESS_VERSION", "").strip()
            or db.EMBEDDING_PREPROCESS_VERSION
        )

        def _env_int(name: str, default: int) -> int:
            raw = os.environ.get(name, "").strip()
            if not raw:
                return default
            try:
                value = int(raw)
            except (TypeError, ValueError):
                return default
            return value if value >= 0 else default

        embed_max = _env_int("EMBED_MAX_CHARS", 500) or 500
        budget_chars = _env_int(
            "STAGE_BUDGET_EMBEDDING_CHARS",
            _env_int("EMBEDDING_INPUT_BUDGET_CHARS", 0),
        )
        budget_tokens = _env_int(
            "STAGE_BUDGET_EMBEDDING_TOKENS",
            _env_int("EMBEDDING_INPUT_BUDGET_TOKENS", 0),
        )
        try:
            from types import SimpleNamespace

            max_chars = input_budget.effective_embed_chars(
                SimpleNamespace(
                    embed_max_chars=embed_max,
                    stage_budget_embedding_chars=budget_chars,
                    stage_budget_embedding_tokens=budget_tokens,
                )
            )
        except Exception:
            max_chars = embed_max
    rows: list[Any] = []
    try:
        total = int(conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0])
        rows = conn.execute(
            "SELECT a.article_id, a.title, a.body, a.content_hash AS a_content_hash,"
            " a.hash_version AS a_hash_version, e.model, e.text_hash,"
            " e.content_hash AS e_content_hash, e.hash_version AS e_hash_version,"
            " e.preprocess_version AS e_preprocess_version"
            " FROM analyzed_articles a JOIN article_embeddings e"
            " ON e.article_id = a.article_id"
        ).fetchall()
    except sqlite3.Error:
        return out
    total_emb = len(rows)
    by_model: dict[str, int] = {}
    with_ch = with_hv = with_pv = legacy = reusable = 0
    for row in rows:
        model = str(row["model"] or "")
        by_model[model] = by_model.get(model, 0) + 1
        if str(row["e_content_hash"] or ""):
            with_ch += 1
        if str(row["e_hash_version"] or ""):
            with_hv += 1
        if str(row["e_preprocess_version"] or ""):
            with_pv += 1
        else:
            legacy += 1
        expected_text = db.article_embed_text(
            row["title"], row["body"], max_chars=max_chars
        )
        expected_text_hash = db.embedding_text_hash(expected_text)
        expected_ch, expected_hv = db.embedding_source_signature(
            content_hash=row["a_content_hash"],
            hash_version=row["a_hash_version"],
            title=row["title"],
            body=row["body"],
        )
        existing = {
            "model": row["model"],
            "text_hash": row["text_hash"],
            "content_hash": row["e_content_hash"],
            "hash_version": row["e_hash_version"],
            "preprocess_version": row["e_preprocess_version"],
        }
        target_model = expected_model or model
        if db.embedding_reusable(
            existing,
            model=target_model,
            text_hash=expected_text_hash,
            content_hash=expected_ch,
            hash_version=expected_hv,
            preprocess_version=expected_pv,
        ):
            reusable += 1
    out.update({
        "analyzed_articles": total,
        "embeddings": total_emb,
        "coverage": round(total_emb / total, 4) if total else 0.0,
        "by_model": by_model,
        "signature": {
            "with_content_hash": with_ch,
            "with_hash_version": with_hv,
            "with_preprocess_version": with_pv,
            "legacy_missing_signature": legacy,
        },
        "reuse_ready": reusable,
        "stale": max(0, total_emb - reusable),
        "expected_model": expected_model,
        "expected_preprocess_version": expected_pv,
        "expected_max_chars": max_chars,
    })
    return out


def collect_cache_report(
    conn: sqlite3.Connection,
    *,
    settings: Any = None,
    hours: int = 24,
    now: Any = None,
    query_stats: dict[str, Any] | None = None,
    near_duplicate_scan: bool = False,
    near_duplicate_threshold: int = similarity.DEFAULT_SIMHASH_THRESHOLD,
    max_articles: int = 500,
) -> dict[str, Any]:
    """Build a JSON-serializable WP7 cache report from a SQLite connection."""
    current = analysis_contract.format_utc()
    qstats = (
        query_stats
        if query_stats is not None
        else query_cache.query_cache_stats(conn=conn, hours=hours, now=now)
    )
    cache = stage_cache.cache_stats(
        conn, settings=settings, now=now, hours=hours, query_cache_stats=qstats
    )
    near_scan: dict[str, Any] = {"scanned": False, "pairs_found": 0}
    if near_duplicate_scan:
        pairs = similarity.scan_near_duplicates(
            conn, threshold=near_duplicate_threshold, max_articles=max_articles
        )
        near_scan = {"scanned": True, "pairs_found": len(pairs)}
    embedding_stats = _embedding_stats(conn, settings)
    report: dict[str, Any] = {
        "report_version": REPORT_VERSION,
        "generated_at": current,
        "window": cache.get("window"),
        "stage_cache": {
            "entries": cache.get("entries"),
            "events": cache.get("events"),
            "storage": cache.get("storage"),
            "query_embedding": cache.get("query_embedding"),
            "savings": cache.get("savings"),
        },
        "embeddings": embedding_stats,
        "near_duplicates": {**cache.get("near_duplicates", {}), "scan": near_scan},
        "summary": {
            "stage_cache_entries": (cache.get("entries") or {}).get("total", 0),
            "stage_cache_active": (cache.get("entries") or {}).get("active", 0),
            "stage_cache_bytes": (cache.get("entries") or {}).get("size_bytes", 0),
            "stage_cache_hit_rate": (cache.get("events") or {}).get("hit_rate", 0.0),
            "stage_cache_hit_latency_p50_ms": (
                (cache.get("events") or {}).get("hit_latency_ms") or {}
            ).get("p50"),
            "stage_cache_hit_latency_p95_ms": (
                (cache.get("events") or {}).get("hit_latency_ms") or {}
            ).get("p95"),
            "stage_cache_invalidation_reasons": (
                (cache.get("events") or {}).get("invalidation_reasons") or {}
            ),
            "db_size_bytes": (cache.get("storage") or {}).get("db_size_bytes", 0),
            "query_embedding_hit_rate": (qstats or {}).get("hit_rate", 0.0),
            "query_embedding_shared_hit_rate": (
                ((qstats or {}).get("shared") or {}).get("shared_hit_rate", 0.0)
            ),
            "query_embedding_logical_hit_rate": (
                ((qstats or {}).get("shared") or {}).get("logical_hit_rate", 0.0)
            ),
            "query_embedding_local_hits": (
                ((qstats or {}).get("shared") or {}).get("local_hits", 0)
            ),
            "query_embedding_coalesced": (
                ((qstats or {}).get("shared") or {}).get("coalesced", 0)
            ),
            "query_embedding_cross_worker_hit_rate": (
                ((qstats or {}).get("cross_worker") or {}).get("shared_hit_rate", 0.0)
            ),
            "query_embedding_workers": (
                ((qstats or {}).get("cross_worker") or {}).get("worker_count", 0)
            ),
            "stage_cache_avoided_provider_attempts": (
                (cache.get("savings") or {}).get("avoided_provider_attempts", 0)
            ),
            "stage_cache_avoided_provider_attempts_estimated": (
                (cache.get("savings") or {}).get(
                    "avoided_provider_attempts_estimated",
                    (cache.get("savings") or {}).get("avoided_provider_attempts", 0),
                )
            ),
            "stage_cache_estimated_avoided_tokens": (
                (cache.get("savings") or {}).get("estimated_avoided_tokens", 0)
            ),
            "stage_cache_savings_estimate_basis": (
                (cache.get("savings") or {}).get("estimate_basis", "")
            ),
            "stage_cache_savings_source_scope": (
                (cache.get("savings") or {}).get("source_scope", "")
            ),
            "stage_queue_mode": (
                str(getattr(settings, "stage_queue_mode", "unknown"))
                if settings is not None
                else "unknown"
            ),
            "query_embedding_definitions": (
                ((qstats or {}).get("shared") or {}).get("definitions") or {}
            ),
            "embedding_reuse_ready": embedding_stats.get("reuse_ready", 0),
        },
    }
    return report


def render_table(report: dict[str, Any]) -> str:
    lines = [
        f"WP7 cache report ({report.get('report_version')}) @ {report.get('generated_at')}",
        f"window: {report.get('window')}",
        "--- stage cache ---",
        f"entries total/active: {report['stage_cache']['entries'].get('total')}/"
        f"{report['stage_cache']['entries'].get('active')}",
        f"size bytes: {report['stage_cache']['entries'].get('size_bytes')} "
        f"(db bytes: {report['stage_cache']['storage'].get('db_size_bytes')})",
        f"hit rate: {report['stage_cache']['events'].get('hit_rate')} "
        f"latency p50/p95: {report['stage_cache']['events'].get('hit_latency_ms', {}).get('p50')}/"
        f"{report['stage_cache']['events'].get('hit_latency_ms', {}).get('p95')}",
        f"by_event: {json.dumps(report['stage_cache']['events'].get('by_event', {}), ensure_ascii=False)}",
        f"invalidation_reasons: {json.dumps(report['stage_cache']['events'].get('invalidation_reasons', {}), ensure_ascii=False)}",
        f"savings (estimated): {json.dumps(report['stage_cache'].get('savings'), ensure_ascii=False)}",
        "--- query embedding cache (process + shared SQLite) ---",
        json.dumps(report["stage_cache"].get("query_embedding"), ensure_ascii=False),
        "--- article embeddings ---",
        json.dumps(report["embeddings"], ensure_ascii=False),
        "--- near duplicate hints ---",
        json.dumps(report["near_duplicates"], ensure_ascii=False),
    ]
    return "\n".join(lines)


def render_markdown(report: dict[str, Any]) -> str:
    summary = report.get("summary") or {}
    entries = (report.get("stage_cache") or {}).get("entries") or {}
    events = (report.get("stage_cache") or {}).get("events") or {}
    lat = events.get("hit_latency_ms") or {}
    return "\n".join([
        "# WP7 cache report",
        "",
        f"- generated_at: {report.get('generated_at')}",
        f"- window: {report.get('window')}",
        f"- stage cache entries: total={entries.get('total')} active={entries.get('active')} expired={entries.get('expired')}",
        f"- stage cache size: {entries.get('size_bytes')} bytes (db: {(report.get('stage_cache') or {}).get('storage', {}).get('db_size_bytes')} bytes)",
        f"- hit rate: {events.get('hit_rate')}   hit latency ms p50={lat.get('p50')} p95={lat.get('p95')}",
        f"- events: {json.dumps(events.get('by_event', {}), ensure_ascii=False)}",
        f"- invalidation reasons: {json.dumps(events.get('invalidation_reasons', {}), ensure_ascii=False)}",
        f"- query embedding hit rate: {summary.get('query_embedding_hit_rate')}",
        f"- query embedding cross-worker hit rate: {summary.get('query_embedding_cross_worker_hit_rate')} across {summary.get('query_embedding_workers')} worker(s)",
        f"- query embedding shared hit rate: {summary.get('query_embedding_shared_hit_rate')} (local hits={summary.get('query_embedding_local_hits')}, coalesced={summary.get('query_embedding_coalesced')})",
        f"- stage cache avoided (estimated): {summary.get('stage_cache_avoided_provider_attempts_estimated')} provider attempts / ~{summary.get('stage_cache_estimated_avoided_tokens')} tokens; basis={summary.get('stage_cache_savings_estimate_basis')}; scope={summary.get('stage_cache_savings_source_scope')}; stage_queue_mode={summary.get('stage_queue_mode')}",
        f"- stage cache savings by_stage: {json.dumps((report['stage_cache'].get('savings') or {}).get('by_stage', {}), ensure_ascii=False)}",
        f"- article embeddings: {json.dumps(report.get('embeddings', {}), ensure_ascii=False)}",
        f"- near duplicate hints: {json.dumps(report.get('near_duplicates', {}), ensure_ascii=False)}",
        "",
    ])


def _readonly_connect(path: Path) -> sqlite3.Connection:
    resolved = path.resolve()
    uri = resolved.as_uri() + "?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    conn.row_factory = sqlite3.Row
    return conn


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="WP7 cache/embedding report")
    parser.add_argument("--db", default="", help="insight.db path (default DATA_DIR/insight.db)")
    parser.add_argument("--hours", type=int, default=24, help="event window hours")
    parser.add_argument("--format", choices=("json", "table", "markdown"), default="json")
    parser.add_argument("--near-duplicate-scan", action="store_true", help="write near-duplicate hint rows (never merges)")
    parser.add_argument("--max-articles", type=int, default=500)
    parser.add_argument("--threshold", type=int, default=similarity.DEFAULT_SIMHASH_THRESHOLD)
    args = parser.parse_args(argv)
    db_path = Path(args.db) if args.db else Path("data") / "insight.db"
    if not db_path.exists():
        print(f"db not found: {db_path}", file=sys.stderr)
        return 2
    if args.near_duplicate_scan:
        conn = sqlite3.connect(str(db_path))
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=30000")
    else:
        conn = _readonly_connect(db_path)
    try:
        report = collect_cache_report(
            conn,
            hours=max(0, int(args.hours)),
            near_duplicate_scan=bool(args.near_duplicate_scan),
            near_duplicate_threshold=max(0, min(64, int(args.threshold))),
            max_articles=max(2, int(args.max_articles)),
        )
    except sqlite3.Error as exc:
        print(f"report failed: {type(exc).__name__}", file=sys.stderr)
        return 2
    finally:
        conn.close()
    if args.format == "json":
        print(json.dumps(report, ensure_ascii=False, indent=2))
    elif args.format == "markdown":
        print(render_markdown(report))
    else:
        print(render_table(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
