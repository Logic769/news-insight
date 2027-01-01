"""Semantic search: embedding recall + per-category top-K + cross-encoder rerank.

`mode=semantic` 的检索路径（db.search_grouped 是关键词路径的对照）。响应结构
与 keyword 相同，只做加法：顶层 `mode` / `semantic`，`relevance.semantic_score`
与 `relevance.rerank_score`。

流程（见 语义检索-8G纯CPU单体部署方案.md §6）：

1. 过滤条件与关键词检索一致（category / industry / source / published_from|to /
   min_relevance），SQL 是 analyzed_articles JOIN article_embeddings（按 model 过滤）。
2. cosine = V @ qv（向量写入时已 L2 单位化，点积即余弦）。
3. 每类 top-K：K = min(per_category, rerank_max_per_category)。
4. 重排文档 = title + "\n" + body[:RERANK_DOC_CHARS]。
5. 过滤最终分 < RERANK_MIN_SCORE；类内排序、按 categories.json 声明序分组。

`truncated` 在语义模式下的含义与 keyword 不同：它表示「有类别的候选数超过 K，被
每类 top-K 截掉过」——这里没有 keyword 路径的 _CANDIDATE_LIMIT=2000 候选集截断。
"""

from __future__ import annotations

import heapq
import logging
import math
import re
import sqlite3
import sys
import threading
import time
import weakref
from array import array
from collections.abc import Iterator, Sequence
from typing import Any

try:  # numpy 是必需依赖；保留无 NumPy 的安全回退（纯 Python 余弦）。
    import numpy as np
except ImportError:  # pragma: no cover - exercised via monkeypatch in tests
    np = None  # type: ignore[assignment]

from app import analysis_contract, db, query_cache, search_config
from app import search as search_mod
from app.tagging import TagDef

LOG = logging.getLogger("news_insight.search_semantic")

# 语义候选向量分块扫描大小：限制单次矩阵乘法的峰值内存，同时避免逐行 Python 循环。
_SEMANTIC_SCAN_CHUNK = 1024


class _RerankFlight:
    """Per-call result slot so a concurrent later job cannot clear an earlier result."""

    def __init__(self) -> None:
        self.done = False
        self.result: Any = None
        self.error: BaseException | None = None


class _BoundedRerankRunner:
    """One in-flight rerank call per runtime with a caller-side budget.

    Python/ONNX inference cannot be cancelled safely, so a timed-out call keeps
    running in its single daemon worker until the model returns. No second worker
    is started while it is busy (callers wait at most their own budget, then get
    a bounded fallback); this prevents unbounded thread/queue growth on repeated
    slow calls. Each call owns a private flight, so a result is never dropped or
    delivered to another caller when the next job starts.
    """

    def __init__(self) -> None:
        self._cond = threading.Condition(threading.Lock())
        self._busy = False

    def _work(
        self,
        flight: _RerankFlight,
        fn: Any,
        query: str,
        docs: list[str],
    ) -> None:
        result: Any = None
        error: BaseException | None = None
        try:
            result = fn(query, docs)
        except BaseException as exc:  # never leave waiters blocked on a bad runtime
            error = exc
        with self._cond:
            flight.result = result if error is None else None
            flight.error = error
            flight.done = True
            self._busy = False
            self._cond.notify_all()

    def run(
        self, fn: Any, query: str, docs: list[str], timeout_seconds: float
    ) -> tuple[str, Any]:
        deadline = time.monotonic() + timeout_seconds
        with self._cond:
            while self._busy:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return "rerank_busy", None
                self._cond.wait(remaining)
            if time.monotonic() >= deadline:
                return "rerank_busy", None
            flight = _RerankFlight()
            self._busy = True
            worker = threading.Thread(
                target=self._work,
                args=(flight, fn, query, list(docs)),
                name="news-insight-rerank",
                daemon=True,
            )
            try:
                worker.start()
            except BaseException as exc:
                self._busy = False
                self._cond.notify_all()
                return "error", exc
            remaining = deadline - time.monotonic()
            while not flight.done and remaining > 0:
                self._cond.wait(remaining)
                remaining = deadline - time.monotonic()
            if not flight.done:
                return "rerank_timeout", None
            if flight.error is not None:
                return "error", flight.error
            return "ok", flight.result


_RERANK_RUNNERS: weakref.WeakKeyDictionary[Any, _BoundedRerankRunner] = (
    weakref.WeakKeyDictionary()
)
_RERANK_RUNNERS_FALLBACK: dict[int, _BoundedRerankRunner] = {}
_RERANK_RUNNERS_FALLBACK_MAX = 64
_RERANK_RUNNERS_LOCK = threading.Lock()


def _get_rerank_runner(runtime: Any) -> _BoundedRerankRunner:
    with _RERANK_RUNNERS_LOCK:
        try:
            runner = _RERANK_RUNNERS.get(runtime)
            if runner is None:
                runner = _BoundedRerankRunner()
                _RERANK_RUNNERS[runtime] = runner
            return runner
        except TypeError:
            key = id(runtime)
            runner = _RERANK_RUNNERS_FALLBACK.get(key)
            if runner is None:
                if len(_RERANK_RUNNERS_FALLBACK) >= _RERANK_RUNNERS_FALLBACK_MAX:
                    _RERANK_RUNNERS_FALLBACK.pop(next(iter(_RERANK_RUNNERS_FALLBACK)))
                runner = _BoundedRerankRunner()
                _RERANK_RUNNERS_FALLBACK[key] = runner
            return runner


def _run_rerank_bounded(
    runtime: Any, query: str, docs: list[str], timeout_seconds: float
) -> tuple[list[float] | None, str]:
    """Run runtime.rerank within a bounded budget; never raise out of this helper."""
    try:
        runner = _get_rerank_runner(runtime)
        status, payload = runner.run(lambda q, d: runtime.rerank(q, d), query, docs, timeout_seconds)
    except Exception:
        LOG.warning("语义检索重排执行器失败，降级为纯向量分", exc_info=True)
        return None, "rerank_error"
    if status == "ok":
        try:
            scores = [float(score) for score in payload]
        except Exception:
            LOG.warning("语义检索重排返回非数值，降级为纯向量分")
            return None, "rerank_error"
        if len(scores) != len(docs):
            LOG.warning(
                "语义检索重排返回 %d 个分数，期望 %d 个，降级为纯向量分",
                len(scores),
                len(docs),
            )
            return None, "rerank_score_mismatch"
        return scores, ""
    if status == "rerank_busy":
        LOG.warning("语义检索重排等待预算耗尽（上一重排仍未结束），降级为纯向量分")
        return None, "rerank_busy"
    if status == "rerank_timeout":
        LOG.warning("语义检索重排超时（锁等待或推理超过预算），降级为纯向量分")
        return None, "rerank_timeout"
    LOG.warning(
        "语义检索重排失败，降级为纯向量分: %s",
        type(payload).__name__ if payload is not None else "unknown",
    )
    return None, "rerank_error"

_SEMANTIC_ITEM_SQL = (
    "SELECT a.article_id, a.source, a.url, a.title, a.published_at, a.published_at_utc,"
    " a.content_length, a.category, a.category_confidence, a.category_engine,"
    " a.industry, a.industry_confidence, a.industry_engine,"
    " a.relevance_score, a.relevance_engine, a.relevance_reason,"
    " a.value_score, a.value_band, a.category_fit, a.value_engine, a.value_reason, a.value_score_version,"
    " a.tag_engine, a.analyzed_at"
)


def _normalize_query_vector(query_vector: Any) -> tuple[int, Any]:
    """Normalize the query vector; NumPy path keeps float32 like the legacy code."""
    if np is not None:
        qvec = np.asarray(query_vector, dtype="float32")
        qdim = int(qvec.shape[-1])
        qnorm = float(np.linalg.norm(qvec))
        if qnorm <= 0:
            raise SemanticSearchUnavailable("查询向量是零向量")
        return qdim, qvec / qnorm
    values = [float(v) for v in query_vector]
    qdim = len(values)
    qnorm = math.sqrt(math.fsum(v * v for v in values))
    if qnorm <= 0:
        raise SemanticSearchUnavailable("查询向量是零向量")
    return qdim, [v / qnorm for v in values]


def _batch_cosines(blobs: list[bytes], *, qdim: int, qvec: Any) -> list[float]:
    """Cosine = dot product (stored vectors are L2-normalized) for one chunk."""
    if not blobs:
        return []
    if np is not None:
        matrix = np.frombuffer(b"".join(blobs), dtype="<f4").reshape(len(blobs), qdim)
        return [float(x) for x in (matrix @ qvec)]
    out: list[float] = []
    for blob in blobs:
        arr = array("f")
        arr.frombytes(blob)
        if sys.byteorder != "little":
            arr.byteswap()
        out.append(math.fsum(float(a) * float(b) for a, b in zip(arr, qvec, strict=False)))
    return out


def _load_item_metadata(
    conn: sqlite3.Connection, article_ids: Sequence[str]
) -> dict[str, dict[str, Any]]:
    """Load full list metadata only for the selected top-K candidates."""
    out: dict[str, dict[str, Any]] = {}
    unique_ids = list(dict.fromkeys(str(aid) for aid in article_ids if aid))
    for chunk_start in range(0, len(unique_ids), 500):
        chunk = unique_ids[chunk_start : chunk_start + 500]
        placeholders = ",".join("?" for _ in chunk)
        for row in conn.execute(
            _SEMANTIC_ITEM_SQL + " FROM analyzed_articles a WHERE a.article_id IN (" + placeholders + ")",
            chunk,
        ):
            out[str(row["article_id"])] = dict(row)
    return out


def _iter_semantic_rank_chunks(
    conn: sqlite3.Connection,
    *,
    embedding_model: str,
    qdim: int,
    clauses: list[str],
    args: list[Any],
) -> Iterator[list[tuple[Any, str, bytes]]]:
    """Yield chunked (article_id, category, vector_blob) candidates for ranking.

    Unfiltered searches split the scan into two covering reads: the category map
    comes from an index-only scan of analyzed_articles (category, time, article_id
    is already indexed) and the vectors come from article_embeddings only. This
    avoids the per-row random table lookup (which reads the large body page) that
    dominated the 50k-row benchmark (~2.1s -> ~0.7s). Filtered searches use a
    CROSS JOIN so every filter clause is evaluated by SQLite with identical
    semantics while the filter indexes drive the join order.
    """
    if not clauses:
        # Explicit read transaction so the category map and vector scan see the
        # same snapshot when concurrent writers commit between statements.
        started_tx = False
        if not conn.in_transaction:
            conn.execute("BEGIN")
            started_tx = True
        try:
            category_map: dict[str, str] = {}
            for row in conn.execute("SELECT article_id, category FROM analyzed_articles"):
                category_map[str(row[0])] = str(row[1] or "")
            cursor = conn.execute(
                "SELECT article_id, vector FROM article_embeddings"
                " WHERE model = ? AND dim = ? AND vector IS NOT NULL AND length(vector) = ?",
                [embedding_model, qdim, qdim * 4],
            )
            while True:
                rows = cursor.fetchmany(_SEMANTIC_SCAN_CHUNK)
                if not rows:
                    break
                valid: list[tuple[Any, str, bytes]] = []
                for row in rows:
                    key = str(row[0])
                    if key not in category_map:
                        continue
                    blob = row[1]
                    if blob is None or len(blob) != qdim * 4:
                        continue
                    valid.append((row[0], category_map[key], blob))
                if valid:
                    yield valid
        finally:
            if started_tx:
                conn.execute("ROLLBACK")
        return

    rank_sql = (
        "SELECT a.article_id, a.category, e.vector"
        # CROSS JOIN fixes the join order: filtered searches first narrow a via the
        # filter indexes (source/category/day/value_band/...), then look up only
        # those article_ids in the embeddings (model, article_id) covering index.
        # Plain JOIN made SQLite scan all embeddings and re-check every article
        # (50k category+source+date: ~864ms -> ~9ms; 100k: >4s -> <0.1s).
        " FROM analyzed_articles a CROSS JOIN article_embeddings e ON e.article_id = a.article_id"
        " WHERE e.model = ? AND e.dim = ? AND e.vector IS NOT NULL AND length(e.vector) = ?"
        + (" AND " + " AND ".join(clauses) if clauses else "")
    )
    cursor = conn.execute(rank_sql, [embedding_model, qdim, qdim * 4, *args])
    while True:
        rows = cursor.fetchmany(_SEMANTIC_SCAN_CHUNK)
        if not rows:
            break
        valid = []
        for row in rows:
            blob = row[2]
            if blob is None or len(blob) != qdim * 4:
                continue
            valid.append((row[0], str(row[1] or ""), blob))
        if valid:
            yield valid

# 与 db.search_candidates 输出字段对齐（不含内部列 title_norm/body_norm）。
_ITEM_FIELDS = (
    "article_id",
    "source",
    "url",
    "title",
    "published_at",
    "published_at_utc",
    "content_length",
    "category",
    "category_confidence",
    "category_engine",
    "industry",
    "industry_confidence",
    "industry_engine",
    "relevance_score",
    "relevance_engine",
    "relevance_reason",
    "value_score",
    "value_band",
    "category_fit",
    "value_engine",
    "value_reason",
    "value_score_version",
    "tag_engine",
    "analyzed_at",
)


class SemanticSearchUnavailable(RuntimeError):
    """语义检索无法服务本次请求（无向量 / 模型不可用）→ 调用方应回退 keyword。"""


# 文号 / 数字类查询自动走 hybrid（关键词 ∪ 语义 → 重排）：只命中「像文号/编号」的查询，
# 自然语言长查询继续纯 semantic。规则刻意保守，首选数字与文号标记；无数字的半截文号
# （国科发 / 财教 / 工信部 …）靠常见中文文号前缀词兜底。
_DIGIT_RE = re.compile(r"[0-9０-９]")
_DOC_MARKERS = ("〔", "〕", "号", "函")
# 文号前缀关键词（可从数据里扩展）：命中文号前缀的查询也走 hybrid。
DOC_NUMBER_KEYWORDS: tuple[str, ...] = (
    "国科发",
    "财教",
    "工信部",
    "国办发",
    "发改财金",
    "发改能源",
    "发改价格",
    "发改环资",
    "人社部发",
    "沪科",
    "沪府发",
    "沪商规",
    "鲁科",
    "琼科",
    "渝科",
    "赣科",
    "赣环固转",
    "赣医保字",
    "粤科函",
    "国科办资",
)


def is_doc_number_query(text: str) -> bool:
    """文号 / 数字类查询判定：True 时 /v1/search 的 semantic 模式自动改用 hybrid。

    命中任一即 True：含阿拉伯数字（含全角）；含文号标点/标记（〔〕号函）；或包含常见
    文号前缀关键词。自然语言查询（含无数字的短语）保持纯 semantic。
    """
    q = (text or "").strip()
    if not q:
        return False
    if _DIGIT_RE.search(q):
        return True
    if any(marker in q for marker in _DOC_MARKERS):
        return True
    return any(keyword in q for keyword in DOC_NUMBER_KEYWORDS)


def _clip01(value: float) -> float:
    return max(0.0, min(1.0, float(value)))


def _time_key(item: dict[str, Any]) -> str:
    return str(item.get("published_at_utc") or item.get("published_at") or "")


def _rerank_doc(title: str, body: Any, *, doc_chars: int) -> str:
    return f"{(title or '').strip()}\n{str(body or '')[:doc_chars]}".strip()


def _common_filter_clauses(
    *,
    categories: Sequence[str] | None,
    industries: Sequence[str] | None,
    sources: Sequence[str] | None,
    min_relevance: float | None,
    value_band: str | None = None,
    value_active: bool = False,
) -> tuple[list[str], list[Any]] | None:
    """与 search_candidates 同口径的过滤子句；None = 该筛选组合必为空集。"""
    clauses: list[str] = []
    args: list[Any] = []
    if categories is not None:
        if not categories:
            return None
        placeholders = ",".join("?" for _ in categories)
        clauses.append("COALESCE(a.category, '') IN (" + placeholders + ")")
        args.extend(categories)
    if industries is not None:
        if not industries:
            return None
        placeholders = ",".join("?" for _ in industries)
        clauses.append("COALESCE(a.industry, '') IN (" + placeholders + ")")
        args.extend(industries)
    src_clauses, src_args = db._source_clause(sources)
    clauses.extend(src_clauses)
    args.extend(src_args)
    if min_relevance is not None:
        score_col = "a.value_score" if value_active else "a.relevance_score"
        clauses.append(f"{score_col} IS NOT NULL AND {score_col} >= ?")
        args.append(float(min_relevance))
    if value_band:
        clause, band_args = db._band_filter_clause(value_band, value_active)
        clauses.append(clause)
        args.extend(band_args)
    return clauses, args


def _semantic_undated_excluded(
    conn: sqlite3.Connection,
    *,
    embedding_model: str,
    categories: Sequence[str] | None,
    industries: Sequence[str] | None,
    sources: Sequence[str] | None,
    published_from: str | None,
    published_to: str | None,
    min_relevance: float | None,
    value_band: str | None = None,
    value_active: bool = False,
) -> int:
    """带日期过滤时被排除的「无日期」向量命中数；口径同 db._undated_excluded。"""
    if not (published_from or published_to):
        return 0
    common = _common_filter_clauses(
        categories=categories,
        industries=industries,
        sources=sources,
        min_relevance=min_relevance,
        value_band=value_band,
        value_active=value_active,
    )
    if common is None:
        return 0
    clauses, args = common
    where = " AND ".join(["e.model = ?", *clauses, db._DAY_MISSING_SQL])
    row = conn.execute(
        "SELECT COUNT(*) FROM analyzed_articles a"
        # 与候选扫描同口径：先按筛选条件缩小 analyzed_articles，再经
        # (model, article_id) 覆盖索引计数；避免 e 外层扫描全部向量行。
        " CROSS JOIN article_embeddings e ON e.article_id = a.article_id"
        " WHERE " + where,
        [embedding_model, *args],
    ).fetchone()
    return int(row[0]) if row else 0


def _load_tag_confidences(
    conn: sqlite3.Connection, article_ids: Sequence[str]
) -> dict[str, dict[str, float]]:
    out: dict[str, dict[str, float]] = {aid: {} for aid in article_ids}
    for chunk_start in range(0, len(article_ids), 500):
        chunk = list(article_ids[chunk_start : chunk_start + 500])
        placeholders = ",".join("?" for _ in chunk)
        for row in conn.execute(
            "SELECT article_id, tag, confidence FROM article_tags"
            " WHERE article_id IN (" + placeholders + ")",
            chunk,
        ):
            out[row["article_id"]][row["tag"]] = row["confidence"]
    return out


def _load_selected_bodies(
    conn: sqlite3.Connection, article_ids: Sequence[str]
) -> dict[str, dict[str, Any]]:
    """按入选 ID 批量取 rerank/打分所需正文与归一列。

    首轮候选查询只带元数据和向量；cosine top-k 定出 selected 后才取正文，
    避免把全量候选的 body/body_norm 读进内存。SQL 显式限定 article_id IN
    并分批，和原查询取到的 title_norm/body_norm/body 列值一致，保证打分与
    include_body 响应等价。
    """
    unique_ids = list(dict.fromkeys(str(aid) for aid in article_ids if aid))
    out: dict[str, dict[str, Any]] = {}
    for chunk_start in range(0, len(unique_ids), 500):
        chunk = unique_ids[chunk_start : chunk_start + 500]
        placeholders = ",".join("?" for _ in chunk)
        for row in conn.execute(
            "SELECT article_id, body, title_norm, body_norm FROM analyzed_articles"
            " WHERE article_id IN (" + placeholders + ")",
            chunk,
        ):
            out[str(row["article_id"])] = {
                "body": row["body"],
                "title_norm": row["title_norm"],
                "body_norm": row["body_norm"],
            }
    return out


def search_semantic(
    conn: sqlite3.Connection,
    *,
    raw_query: str,
    tags: list[TagDef],
    runtime: Any,
    embedding_model: str,
    rerank_model: str = "",
    category_order: Sequence[str] = (),
    categories: Sequence[str] | None = None,
    sources: Sequence[str] | None = None,
    industries: Sequence[str] | None = None,
    published_from: str | None = None,
    published_to: str | None = None,
    min_relevance: float | None = None,
    value_band: str | None = None,
    value_active: bool = False,
    per_category: int = 20,
    include_body: bool = False,
    sort: str = "relevance",
    embed_max_chars: int = 500,
    rerank_max_per_category: int = 3,
    rerank_doc_chars: int = 300,
    rerank_min_score: float = 0.2,
    rerank_enabled: bool = True,
    candidate_k: int = 0,
    rerank_k: int = 0,
    rerank_timeout_seconds: float = search_config.DEFAULT_RERANK_TIMEOUT_SECONDS,
    hybrid: bool = False,
    keyword_top: int = 10,
    query_cache_enabled: bool = True,
    query_cache_ttl_seconds: float = query_cache.DEFAULT_QUERY_CACHE_TTL_SECONDS,
    query_cache_max_entries: int = query_cache.DEFAULT_QUERY_CACHE_MAX_ENTRIES,
    query_preprocess_version: str = query_cache.QUERY_EMBED_PREPROCESS_VERSION,
    settings: Any = None,
) -> dict[str, Any]:
    """Run semantic search and return the same grouped shape as db.search_grouped.

    Raises SemanticSearchUnavailable when there are no embeddings for the model
    (caller should fall back to the keyword path).
    """
    if sort not in db.SEARCH_SORTS:
        raise ValueError(f"未知排序: {sort}")
    query = search_mod.resolve_query(raw_query, tags)
    k_candidate, k_rerank = search_config.resolve_top_k(
        per_category=per_category,
        rerank_max_per_category=rerank_max_per_category,
        candidate_k=candidate_k,
        rerank_k=rerank_k,
    )
    rerank_timeout = search_config.normalize_rerank_timeout(rerank_timeout_seconds)

    mode_name = "hybrid" if hybrid else "semantic"
    coverage = db.embedding_coverage_summary(conn, model=embedding_model)
    coverage_block = {
        **coverage,
        "runtime_available": bool(getattr(runtime, "available", False)),
    }

    def _sem_block(
        reranked: bool,
        candidates: int,
        keyword_candidates: int = 0,
        *,
        candidates_truncated: bool = False,
        keyword_truncated: bool = False,
        keyword_complement: int = 0,
        keyword_complement_truncated: bool = False,
        rerank_fallback_reason: str = "",
        rerank_candidates: int = 0,
    ) -> dict[str, Any]:
        block: dict[str, Any] = {
            "embedding_model": embedding_model,
            "reranked": reranked,
            "rerank_applied": bool(reranked),
            "rerank_fallback_reason": rerank_fallback_reason,
            "rerank_candidates": rerank_candidates,
            "rerank_timeout_seconds": rerank_timeout,
            "candidate_k": k_candidate,
            "rerank_k": k_rerank,
            "rerank_model": rerank_model or None,
            "candidates": candidates,
            "candidates_truncated": candidates_truncated,
            "keyword_truncated": keyword_truncated,
        }
        if hybrid:
            block["keyword_candidates"] = keyword_candidates
        else:
            block["keyword_complement_candidates"] = keyword_complement
            block["keyword_complement_truncated"] = keyword_complement_truncated
        return block

    if query.is_empty:
        return {
            "query": raw_query,
            "mode": mode_name,
            "matched_tags": [],
            "terms": [],
            "sort": sort,
            "groups": [],
            "total": 0,
            "count": 0,
            "truncated": False,
            "undated_excluded": 0,
            "embedding_coverage": coverage_block,
            "semantic_candidates_truncated": False,
            "semantic_status": "ok",
            "fallback_reason": "",
            "fallback_message": "",
            "semantic": _sem_block(False, 0, rerank_fallback_reason="empty_query"),
        }

    # 正常路径直接复用上面的 coverage 统计；只有「有向量行但没有对应 analyzed 行」
    # 的孤儿场景才需要再查一次，保持与原错误判定完全一致。
    if int(coverage_block.get("covered") or 0) <= 0:
        coverage = conn.execute(
            "SELECT COUNT(*) FROM article_embeddings WHERE model = ?", (embedding_model,)
        ).fetchone()
        if not coverage or int(coverage[0]) == 0:
            raise SemanticSearchUnavailable(f"还没有 {embedding_model} 的嵌入向量（先跑 backfill-embeddings）")

    common = _common_filter_clauses(
        categories=categories,
        industries=industries,
        sources=sources,
        min_relevance=min_relevance,
        value_band=value_band,
        value_active=value_active,
    )
    if common is None:
        clauses: list[str] = ["0"]
        args: list[Any] = []
    else:
        clauses, args = common
        time_clauses, time_args = db._time_clauses(published_from, published_to)
        clauses = list(clauses) + list(time_clauses)
        args = list(args) + list(time_args)

    query_vector = query_cache.embed_query_vector(
        runtime,
        embedding_model=embedding_model,
        raw_query=raw_query,
        cache_enabled=query_cache_enabled,
        ttl_seconds=query_cache_ttl_seconds,
        max_entries=query_cache_max_entries,
        preprocess_version=query_preprocess_version,
        settings=settings,
        shared_conn=conn,
        namespace=analysis_contract.configured_namespace(),
    )
    qdim, qvec = _normalize_query_vector(query_vector)

    # 只扫描排序必需的数据（article_id/category/vector），按固定大小分块做矩阵乘；
    # 每类只保留 top-K 堆，避免把全量候选元数据与向量同时读进 Python 内存。
    # 排序键与旧实现一致：(_cosine, article_id) 降序；category 首次出现顺序也保留。
    heaps: dict[str, list[tuple[float, Any]]] = {}
    counts: dict[str, int] = {}
    category_seq: list[str] = []
    for rank_chunk in _iter_semantic_rank_chunks(
        conn,
        embedding_model=embedding_model,
        qdim=qdim,
        clauses=clauses,
        args=args,
    ):
        valid_blobs = [blob for _, _, blob in rank_chunk]
        cosines = _batch_cosines(valid_blobs, qdim=qdim, qvec=qvec)
        for (aid, cat, _), cosine in zip(rank_chunk, cosines, strict=True):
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

    truncated = False
    chosen_entries: list[tuple[Any, float, int]] = []
    for cat in category_seq:
        heap = heaps[cat]
        chosen = sorted(heap, key=lambda pair: (pair[0], pair[1]), reverse=True)
        for rank_in_category, (cosine_value, aid) in enumerate(chosen):
            chosen_entries.append((aid, float(cosine_value), rank_in_category))
    meta_by_id = (
        _load_item_metadata(conn, [str(aid) for aid, _, _ in chosen_entries])
        if chosen_entries
        else {}
    )
    selected: list[dict[str, Any]] = []
    for aid, cosine, rank_in_category in chosen_entries:
        item = meta_by_id.get(str(aid))
        if item is None:
            continue
        item["_cosine"] = cosine
        item["_retrieval"] = "semantic"
        item["_sem_rank"] = rank_in_category
        selected.append(item)
    # 此时 selected 只含语义候选（元数据 + cosine）；先记下它们，等 hybrid 并集
    # 完成后只对入选文章批量补正文/归一列。关键词侧候选自带 body，不需要补。
    semantic_selected = list(selected)
    selected_by_id: dict[str, dict[str, Any]] = {
        str(x["article_id"]): x for x in selected
    }
    keyword_added = 0
    keyword_truncated = False
    keyword_complement = 0
    keyword_complement_truncated = False
    if hybrid:
        # 关键词侧的候选：db.search_grouped 的结果里按分数取前 keyword_top 个（全局）,
        # 与语义每类 top-K 并集去重；重排统一决定最终排序。
        keyword_result = db.search_grouped(
            conn,
            raw_query=raw_query,
            tags=tags,
            category_order=category_order,
            categories=categories,
            sources=sources,
            industries=industries,
            published_from=published_from,
            published_to=published_to,
            min_relevance=min_relevance,
            value_band=value_band,
            value_active=value_active,
            per_category=max(int(per_category), int(keyword_top)),
            include_body=True,
            sort="relevance",
        )
        kw_items = [it for g in keyword_result["groups"] for it in g["items"]]
        kw_items.sort(
            key=lambda it: (
                -float((it.get("relevance") or {}).get("score", 0.0)),
                it["article_id"],
            )
        )
        # Keep keyword provenance for rerank-budget allocation only: exact
        # keyword matches must remain eligible for a rerank slot even when their
        # cosine rank falls outside the rerank budget. This marker never changes
        # a vector candidate's non-rerank score or threshold.
        for it in kw_items:
            existing = selected_by_id.get(str(it["article_id"]))
            if existing is not None and not existing.get("_keyword_hit"):
                existing["_keyword_hit"] = True
                existing["_keyword_score"] = float(
                    (it.get("relevance") or {}).get("score", 0.0)
                )
        seen_ids = {x["article_id"] for x in selected}
        keyword_cut = False
        for it in kw_items:
            aid = it["article_id"]
            if aid in seen_ids:
                continue
            if keyword_added >= int(keyword_top):
                keyword_cut = True
                break
            x = {name: it.get(name) for name in _ITEM_FIELDS}
            x["body"] = it.get("body")
            x["title_norm"] = None
            x["body_norm"] = None
            x["_cosine"] = None
            x["_retrieval"] = "keyword"
            x["_keyword_hit"] = True
            x["_keyword_score"] = float((it.get("relevance") or {}).get("score", 0.0))
            selected.append(x)
            selected_by_id[str(aid)] = x
            seen_ids.add(aid)
            keyword_added += 1
        if keyword_cut:
            truncated = True
            keyword_truncated = True
        keyword_groups_truncated = any(
            len(group.get("items") or []) < int(group.get("count") or 0)
            for group in (keyword_result.get("groups") or [])
        )
        if keyword_result.get("truncated") or keyword_groups_truncated:
            # 关键词候选集打满 _CANDIDATE_LIMIT 时，hybrid 的 total 同样是下界；
            # search_grouped 按类 per_category 切片也可能截掉候选（count 保留全量、
            # items 被切），两种截断都必须报 truncated，不能漏报下界。
            truncated = True
            keyword_truncated = True
    elif coverage_block["missing"] > 0 and int(keyword_top) > 0:
        # WP1: 对无 embedding 但 keyword 命中的文章提供有界关键词补集，避免语义索引
        # 更新期间这些文章从搜索结果中完全消失；绝不在请求内同步回填向量。
        keyword_result = db.search_grouped(
            conn,
            raw_query=raw_query,
            tags=tags,
            category_order=category_order,
            categories=categories,
            sources=sources,
            industries=industries,
            published_from=published_from,
            published_to=published_to,
            min_relevance=min_relevance,
            value_band=value_band,
            value_active=value_active,
            per_category=max(int(per_category), int(keyword_top)),
            include_body=True,
            sort="relevance",
        )
        kw_items = [it for g in keyword_result["groups"] for it in g["items"]]
        kw_items.sort(
            key=lambda it: (
                -float((it.get("relevance") or {}).get("score", 0.0)),
                it["article_id"],
            )
        )
        # Provenance marker for the rerank budget only; non-rerank scoring below
        # still uses pure cosine for existing vector candidates regardless.
        for it in kw_items:
            existing = selected_by_id.get(str(it["article_id"]))
            if existing is not None and not existing.get("_keyword_hit"):
                existing["_keyword_hit"] = True
                existing["_keyword_score"] = float(
                    (it.get("relevance") or {}).get("score", 0.0)
                )
        seen_ids = {x["article_id"] for x in selected}
        kw_candidates = [it for it in kw_items if it["article_id"] not in seen_ids]
        embedded_ids: set[str] = set()
        candidate_ids = [str(it["article_id"]) for it in kw_candidates]
        for start in range(0, len(candidate_ids), 500):
            chunk = candidate_ids[start : start + 500]
            placeholders = ",".join("?" for _ in chunk)
            for row in conn.execute(
                "SELECT article_id FROM article_embeddings"
                f" WHERE model = ? AND article_id IN ({placeholders})",
                [embedding_model, *chunk],
            ):
                embedded_ids.add(str(row["article_id"]))
        for it in kw_candidates:
            aid = str(it["article_id"])
            if aid in embedded_ids:
                continue
            if keyword_complement >= int(keyword_top):
                keyword_complement_truncated = True
                truncated = True
                break
            x = {name: it.get(name) for name in _ITEM_FIELDS}
            x["body"] = it.get("body")
            x["title_norm"] = None
            x["body_norm"] = None
            x["_cosine"] = None
            x["_retrieval"] = "keyword_complement"
            x["_keyword_hit"] = True
            x["_keyword_score"] = float((it.get("relevance") or {}).get("score", 0.0))
            selected.append(x)
            selected_by_id[str(aid)] = x
            seen_ids.add(aid)
            keyword_complement += 1
        keyword_groups_truncated = any(
            len(group.get("items") or []) < int(group.get("count") or 0)
            for group in (keyword_result.get("groups") or [])
        )
        if keyword_result.get("truncated") or keyword_groups_truncated:
            # 关键词候选集或按类切片被截断时无法确认是否还有缺向量的命中未补入。
            keyword_complement_truncated = True
            truncated = True
    if semantic_selected:
        body_by_id = _load_selected_bodies(
            conn, [x["article_id"] for x in semantic_selected]
        )
        for x in semantic_selected:
            payload = body_by_id.get(str(x["article_id"])) or {}
            x["body"] = payload.get("body")
            x["title_norm"] = payload.get("title_norm")
            x["body_norm"] = payload.get("body_norm")

    reranked = False
    rerank_fallback_reason = ""
    rerank_candidates = 0
    rerank_pool: list[dict[str, Any]] = []
    rerank_pool_ids: set[int] = set()
    enforce_merged_budget = (
        search_config.normalize_k(candidate_k, maximum=search_config.MAX_CANDIDATE_K) > 0
        or search_config.normalize_k(rerank_k, maximum=search_config.MAX_RERANK_K) > 0
        or k_candidate > k_rerank
    )
    scoring_pool = selected
    rerank_fn = getattr(runtime, "rerank", None)
    if not rerank_enabled:
        rerank_fallback_reason = "rerank_disabled"
    elif not callable(rerank_fn) or not getattr(runtime, "rerank_available", True):
        rerank_fallback_reason = "rerank_unavailable"
    elif k_rerank <= 0 or not selected:
        rerank_fallback_reason = "no_candidates"
    else:
        if enforce_merged_budget:
            # Explicit rerank quota covers the merged semantic+keyword pool. Exact
            # keyword hits get priority for the per-category slots (widening the
            # cosine candidate pool must not push them out of rerank); remaining
            # slots go to the top semantic candidates by stable cosine rank.
            by_category: dict[str, list[dict[str, Any]]] = {}
            for item in selected:
                by_category.setdefault(str(item.get("category") or ""), []).append(item)
            chosen_ids: set[int] = set()
            for items in by_category.values():
                kw_hits = [x for x in items if x.get("_keyword_hit")]
                kw_hits.sort(
                    key=lambda x: (
                        -float(x.get("_keyword_score") or 0.0),
                        int(x.get("_sem_rank", 1 << 30)),
                        str(x.get("article_id") or ""),
                    )
                )
                sem_ranked = [
                    x
                    for x in items
                    if not x.get("_keyword_hit")
                    and str(x.get("_retrieval") or "semantic") == "semantic"
                    and int(x.get("_sem_rank", 0)) < k_rerank
                ]
                sem_ranked.sort(
                    key=lambda x: (
                        int(x.get("_sem_rank", 0)),
                        str(x.get("article_id") or ""),
                    )
                )
                for item in (kw_hits + sem_ranked)[:k_rerank]:
                    chosen_ids.add(id(item))
            rerank_pool = [x for x in selected if id(x) in chosen_ids]
        else:
            # Legacy auto-k path: keep the historical pool composition, but a
            # semantic candidate that is also a keyword hit stays rerank-eligible
            # even when its cosine rank is outside the rerank budget.
            rerank_pool = [
                x for x in selected
                if str(x.get("_retrieval") or "semantic") != "semantic"
                or int(x.get("_sem_rank", 0)) < k_rerank
                or bool(x.get("_keyword_hit"))
            ]
        rerank_pool_ids = {id(x) for x in rerank_pool}
        rerank_candidates = len(rerank_pool)
        docs = [
            _rerank_doc(x.get("title") or "", x.get("body"), doc_chars=rerank_doc_chars)
            for x in rerank_pool
        ]
        scores, failure_reason = _run_rerank_bounded(
            runtime, raw_query, docs, rerank_timeout
        )
        if scores is not None:
            for x, score in zip(rerank_pool, scores, strict=True):
                x["_rerank_score"] = score
            reranked = True
            if enforce_merged_budget:
                # Budget-eligible items that did not receive a rerank slot stay in
                # recall and are scored through their non-rerank path instead of
                # being dropped.
                scoring_pool = [
                    x for x in selected
                    if id(x) in rerank_pool_ids
                    or bool(x.get("_keyword_hit"))
                    or (
                        str(x.get("_retrieval") or "semantic") == "semantic"
                        and int(x.get("_sem_rank", 0)) < k_rerank
                    )
                ]
            else:
                scoring_pool = rerank_pool
        else:
            rerank_fallback_reason = failure_reason or "rerank_error"
            for x in selected:
                x.pop("_rerank_score", None)

    if hybrid and selected and not reranked:
        raise SemanticSearchUnavailable("hybrid 模式需要可用的重排模型")

    # Truncation is based on candidates actually removed, not on the rerank
    # slot count: k_rerank only bounds the rerank call pool, while keyword hits
    # (and semantic candidates within budget) can still enter scoring_pool.
    semantic_selected_counts: dict[str, int] = {}
    for x in semantic_selected:
        cat = str(x.get("category") or "")
        semantic_selected_counts[cat] = semantic_selected_counts.get(cat, 0) + 1
    recall_removed_semantic = any(
        int(count) > semantic_selected_counts.get(str(cat), 0)
        for cat, count in counts.items()
    )
    semantic_selected_ids = {id(x) for x in semantic_selected}
    scoring_pool_ids = {id(x) for x in scoring_pool}
    dropped_from_scoring = [x for x in selected if id(x) not in scoring_pool_ids]
    semantic_scoring_removed = any(
        id(x) in semantic_selected_ids for x in dropped_from_scoring
    )
    semantic_truncated = bool(recall_removed_semantic or semantic_scoring_removed)
    if semantic_truncated or dropped_from_scoring:
        truncated = True

    passed: list[dict[str, Any]] = []
    for x in scoring_pool:
        cosine_score = x.get("_cosine")
        semantic_score = _clip01(cosine_score) if cosine_score is not None else None
        retrieval = str(x.get("_retrieval") or "semantic")
        has_rerank = reranked and "_rerank_score" in x
        if has_rerank:
            rerank_score = _clip01(x["_rerank_score"])
            final_score = rerank_score
        else:
            rerank_score = None
            if semantic_score is not None:
                # Existing vector candidates always keep the pure cosine score
                # and threshold, even when also matched by keyword/complement.
                final_score = semantic_score
            elif retrieval in ("keyword", "keyword_complement"):
                final_score = _clip01(float(x.get("_keyword_score") or 0.0))
            else:
                final_score = 0.0
        keyword_only = (
            retrieval in ("keyword", "keyword_complement")
            and x.get("_cosine") is None
        )
        if keyword_only and not has_rerank:
            # 无向量关键词候选（补集/未获重排名额）走非重排关键词评分路径，
            # 不因向量阈值被删除；>0 已由关键词路径命中。
            if final_score <= 0:
                continue
        elif final_score < rerank_min_score:
            continue
        x["_final_score"] = final_score
        x["_semantic_score"] = semantic_score
        x["_rerank_score_out"] = rerank_score
        passed.append(x)
    if (
        not passed
        and not reranked
        and not hybrid
        and rerank_fallback_reason in ("rerank_timeout", "rerank_busy", "rerank_error", "rerank_score_mismatch")
        and any(x.get("_cosine") is not None for x in scoring_pool)
    ):
        # Timeout/failure fallback must not return an empty set when the index has
        # candidates: return the pre-rerank cosine order even below rerank_min_score.
        for x in scoring_pool:
            cosine_score = x.get("_cosine")
            if cosine_score is None:
                continue
            semantic_score = _clip01(cosine_score)
            x["_final_score"] = semantic_score
            x["_semantic_score"] = semantic_score
            x["_rerank_score_out"] = None
            passed.append(x)

    tagconfs = _load_tag_confidences(conn, [x["article_id"] for x in passed])
    public: list[dict[str, Any]] = []
    for x in passed:
        rel = search_mod.score_article(
            query,
            title=x.get("title") or "",
            body=x.get("body"),
            tag_confidences=tagconfs.get(x["article_id"], {}),
            title_norm=x.get("title_norm"),
            body_norm=x.get("body_norm"),
        )
        rel_dict = rel.as_dict()
        rel_dict["score"] = round(x["_final_score"], 4)
        rel_dict["semantic_score"] = (
            round(x["_semantic_score"], 4) if x["_semantic_score"] is not None else None
        )
        rel_dict["rerank_score"] = (
            round(x["_rerank_score_out"], 4) if x["_rerank_score_out"] is not None else None
        )
        item = {name: x.get(name) for name in _ITEM_FIELDS}
        if include_body:
            item["body"] = x.get("body")
        item["relevance"] = rel_dict
        item["retrieval"] = str(x.get("_retrieval") or "semantic")
        item["_final_score"] = x["_final_score"]
        public.append(item)

    def _sort_bucket(arr: list[dict[str, Any]]) -> None:
        if sort == "relevance":
            arr.sort(
                key=lambda it: (it["_final_score"], _time_key(it), it["article_id"]), reverse=True
            )
        elif sort == "published_desc":
            arr.sort(
                key=lambda it: (_time_key(it), it["_final_score"], it["article_id"]), reverse=True
            )
        else:  # published_asc
            arr.sort(
                key=lambda it: (
                    _time_key(it) == "",
                    _time_key(it),
                    -it["_final_score"],
                    it["article_id"],
                )
            )

    buckets: dict[str, list[dict[str, Any]]] = {}
    for item in public:
        buckets.setdefault(str(item.get("category") or ""), []).append(item)
    for arr in buckets.values():
        _sort_bucket(arr)

    ordered = [c for c in category_order if c in buckets]
    known = set(ordered)
    ordered.extend(sorted(k for k in buckets if k not in known))
    groups: list[dict[str, Any]] = [
        {
            "category": key,
            "count": len(buckets[key]),
            "items": [
                {name: value for name, value in it.items() if name != "_final_score"}
                for it in buckets[key][:per_category]
            ],
        }
        for key in ordered
    ]
    return {
        "query": raw_query,
        "mode": mode_name,
        "matched_tags": list(query.tag_ids),
        "terms": list(query.term_texts),
        "sort": sort,
        "groups": groups,
        "total": len(public),
        "count": sum(len(g["items"]) for g in groups),
        "truncated": truncated,
        "semantic_candidates_truncated": semantic_truncated,
        "semantic_status": "ok",
        "fallback_reason": "",
        "fallback_message": "",
        "embedding_coverage": coverage_block,
        "undated_excluded": _semantic_undated_excluded(
            conn,
            embedding_model=embedding_model,
            categories=categories,
            industries=industries,
            sources=sources,
            published_from=published_from,
            published_to=published_to,
            min_relevance=min_relevance,
            value_band=value_band,
            value_active=value_active,
        ),
        "semantic": _sem_block(
            reranked,
            len(selected),
            keyword_added,
            candidates_truncated=semantic_truncated,
            keyword_truncated=keyword_truncated,
            keyword_complement=keyword_complement,
            keyword_complement_truncated=keyword_complement_truncated,
            rerank_fallback_reason=rerank_fallback_reason,
            rerank_candidates=rerank_candidates,
        ),
    }
