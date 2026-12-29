"""Backfill article embeddings for already analyzed articles (semantic search).

``python -m app backfill-embeddings --limit 500 --batch 32 [--force]``

只写 article_embeddings 表，不碰任何其它派生字段；可重复运行。`--force` 重算所有
已分析文章（换模型/改 EMBED_MAX_CHARS 后用）。`download-models` 把两个模型下载到
LOCAL_MODEL_CACHE（Docker build 用，不碰 DB）。
"""

from __future__ import annotations

import logging
import time
from pathlib import Path
from typing import Any

import numpy as np

from app import db, model_runtime
from app.settings import Settings

LOG = logging.getLogger("news_insight.backfill_embeddings")


def _fetch_rows(conn: Any, ids: list[str]) -> list[dict[str, Any]]:
    """按 ids 取 title/body，顺序与 ids 一致。"""
    by_id: dict[str, dict[str, Any]] = {}
    for i in range(0, len(ids), 500):
        chunk = ids[i : i + 500]
        placeholders = ",".join("?" for _ in chunk)
        for row in conn.execute(
            "SELECT article_id, title, body FROM analyzed_articles"
            " WHERE article_id IN (" + placeholders + ")",
            chunk,
        ):
            by_id[row["article_id"]] = dict(row)
    return [by_id[i] for i in ids if i in by_id]


def _embed_and_save(
    conn: Any, settings: Settings, runtime: Any, rows: list[dict[str, Any]]
) -> tuple[int, int]:
    """一批 embed 并落库。返回 (embedded, failed)。"""
    texts = [
        db.article_embed_text(r.get("title"), r.get("body"), max_chars=settings.embed_max_chars)
        for r in rows
    ]
    try:
        vectors = runtime.embed_texts(texts)
    except Exception:
        LOG.exception("嵌入一批失败（%d 篇）", len(rows))
        return 0, len(rows)
    if len(vectors) != len(rows):
        LOG.error("嵌入返回 %d 条，期望 %d 条", len(vectors), len(rows))
        return 0, len(rows)
    for row, vec in zip(rows, vectors, strict=True):
        text = db.article_embed_text(
            row.get("title"), row.get("body"), max_chars=settings.embed_max_chars
        )
        db.save_embedding(
            conn,
            article_id=row["article_id"],
            model=settings.local_embed_model,
            dim=len(vec),
            vector=np.asarray(vec, dtype="<f4").tobytes(),
            text_hash=db.embedding_text_hash(text),
            commit=False,
        )
    conn.commit()
    return len(rows), 0


def backfill_embeddings(
    settings: Settings, *, limit: int = 500, batch: int = 32, force: bool = False
) -> dict[str, Any]:
    """补嵌入 CLI 主体：返回 {"embedded","skipped","failed","remaining"}。"""
    if limit < 0:
        raise ValueError(f"limit 不能为负数（收到 {limit}）")
    db.init_db(settings.db_path)
    runtime = model_runtime.build_model_runtime(settings)
    if runtime is None:
        raise RuntimeError("EMBEDDING_BACKEND=none：未启用本地嵌入模型")
    if not runtime.load():
        raise RuntimeError(f"本地嵌入模型不可用: {runtime.load_error or settings.local_model_cache}")

    conn = db.connect(settings.db_path)
    try:
        total = int(conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0])
        missing = db.missing_embedding_ids(
            conn, model=settings.local_embed_model, max_chars=settings.embed_max_chars
        )
        skipped = max(0, total - len(missing))
        if force:
            targets = [
                row["article_id"]
                for row in conn.execute(
                    "SELECT article_id FROM analyzed_articles"
                    " ORDER BY COALESCE(published_at, analyzed_at) DESC, article_id DESC"
                )
            ]
            skipped = 0
        else:
            targets = missing
        targets = targets[:limit] if limit else []

        embedded = 0
        failed = 0
        step = max(1, int(batch))
        for i in range(0, len(targets), step):
            rows = _fetch_rows(conn, targets[i : i + step])
            got_embedded, got_failed = _embed_and_save(conn, settings, runtime, rows)
            embedded += got_embedded
            failed += got_failed

        remaining = len(
            db.missing_embedding_ids(
                conn, model=settings.local_embed_model, max_chars=settings.embed_max_chars
            )
        )
        return {
            "embedded": embedded,
            "skipped": skipped,
            "failed": failed,
            "remaining": remaining,
        }
    finally:
        conn.close()


def embed_missing(
    settings: Settings, *, runtime: Any | None = None, limit: int | None = None
) -> dict[str, Any]:
    """analyze_batch 收尾调用：给缺向量/过期的已分析文章补嵌入。

    best-effort：任何异常只记日志，不影响分析结果；返回同 backfill 的统计形状。
    """
    try:
        rt = runtime
        if rt is None:
            rt = model_runtime.build_model_runtime(settings)
            if rt is not None and not getattr(rt, "available", False):
                rt.load()
        if rt is None or not getattr(rt, "available", False):
            return {"embedded": 0, "skipped": 0, "failed": 0, "remaining": -1}
        conn = db.connect(settings.db_path)
        try:
            ids = db.missing_embedding_ids(
                conn, model=settings.local_embed_model, max_chars=settings.embed_max_chars
            )
            if limit is not None:
                ids = ids[: max(0, limit)]
            embedded = 0
            failed = 0
            for i in range(0, len(ids), 32):
                rows = _fetch_rows(conn, ids[i : i + 32])
                got_embedded, got_failed = _embed_and_save(conn, settings, rt, rows)
                embedded += got_embedded
                failed += got_failed
            return {
                "embedded": embedded,
                "skipped": 0,
                "failed": failed,
                "remaining": max(0, len(ids) - embedded),
            }
        finally:
            conn.close()
    except Exception:
        LOG.exception("补嵌入失败（不影响分析结果）")
        return {"embedded": 0, "skipped": 0, "failed": 0, "remaining": -1}


def download_models(settings: Settings) -> dict[str, Any]:
    """把嵌入 + 重排模型下载到 LOCAL_MODEL_CACHE（Docker build 阶段用，不碰 DB）。"""
    from fastembed import TextEmbedding
    from fastembed.rerank.cross_encoder import TextCrossEncoder

    cache = Path(settings.local_model_cache)
    cache.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    TextEmbedding(
        model_name=settings.local_embed_model,
        cache_dir=str(cache),
        threads=settings.local_model_threads,
    )
    TextCrossEncoder(
        model_name=settings.local_rerank_model,
        cache_dir=str(cache),
        threads=settings.local_model_threads,
    )
    return {
        "embed_model": settings.local_embed_model,
        "rerank_model": settings.local_rerank_model,
        "cache_dir": str(cache),
        "seconds": round(time.time() - t0, 1),
    }
