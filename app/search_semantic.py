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

import logging
import re
import sqlite3
from collections.abc import Sequence
from typing import Any

import numpy as np

from app import db
from app import search as search_mod
from app.tagging import TagDef

LOG = logging.getLogger("news_insight.search_semantic")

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
        clauses.append("a.relevance_score IS NOT NULL AND a.relevance_score >= ?")
        args.append(float(min_relevance))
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
) -> int:
    """带日期过滤时被排除的「无日期」向量命中数；口径同 db._undated_excluded。"""
    if not (published_from or published_to):
        return 0
    common = _common_filter_clauses(
        categories=categories, industries=industries, sources=sources, min_relevance=min_relevance
    )
    if common is None:
        return 0
    clauses, args = common
    where = " AND ".join(["e.model = ?", *clauses, db._DAY_MISSING_SQL])
    row = conn.execute(
        "SELECT COUNT(*) FROM analyzed_articles a"
        " JOIN article_embeddings e ON e.article_id = a.article_id"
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
    per_category: int = 20,
    include_body: bool = False,
    sort: str = "relevance",
    embed_max_chars: int = 500,
    rerank_max_per_category: int = 3,
    rerank_doc_chars: int = 300,
    rerank_min_score: float = 0.2,
    rerank_enabled: bool = True,
    hybrid: bool = False,
    keyword_top: int = 10,
) -> dict[str, Any]:
    """Run semantic search and return the same grouped shape as db.search_grouped.

    Raises SemanticSearchUnavailable when there are no embeddings for the model
    (caller should fall back to the keyword path).
    """
    if sort not in db.SEARCH_SORTS:
        raise ValueError(f"未知排序: {sort}")
    query = search_mod.resolve_query(raw_query, tags)

    mode_name = "hybrid" if hybrid else "semantic"

    def _sem_block(reranked: bool, candidates: int, keyword_candidates: int = 0) -> dict[str, Any]:
        block: dict[str, Any] = {
            "embedding_model": embedding_model,
            "reranked": reranked,
            "rerank_model": rerank_model or None,
            "candidates": candidates,
        }
        if hybrid:
            block["keyword_candidates"] = keyword_candidates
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
            "semantic": _sem_block(False, 0),
        }

    coverage = conn.execute(
        "SELECT COUNT(*) FROM article_embeddings WHERE model = ?", (embedding_model,)
    ).fetchone()
    if not coverage or int(coverage[0]) == 0:
        raise SemanticSearchUnavailable(f"还没有 {embedding_model} 的嵌入向量（先跑 backfill-embeddings）")

    common = _common_filter_clauses(
        categories=categories, industries=industries, sources=sources, min_relevance=min_relevance
    )
    if common is None:
        clauses: list[str] = ["0"]
        args: list[Any] = []
    else:
        clauses, args = common
        time_clauses, time_args = db._time_clauses(published_from, published_to)
        clauses = list(clauses) + list(time_clauses)
        args = list(args) + list(time_args)

    sql = (
        "SELECT a.article_id, a.source, a.url, a.title, a.published_at, a.published_at_utc,"
        " a.content_length, a.category, a.category_confidence, a.category_engine,"
        " a.industry, a.industry_confidence, a.industry_engine,"
        " a.relevance_score, a.relevance_engine, a.relevance_reason,"
        " a.tag_engine, a.analyzed_at, a.title_norm, a.body_norm, a.body,"
        " e.vector, e.dim"
        " FROM analyzed_articles a JOIN article_embeddings e ON e.article_id = a.article_id"
        " WHERE e.model = ?" + (" AND " + " AND ".join(clauses) if clauses else "")
    )
    rows = conn.execute(sql, [embedding_model, *args]).fetchall()

    qvec = np.asarray(runtime.embed_texts([raw_query])[0], dtype="float32")
    qdim = int(qvec.shape[-1])
    qnorm = float(np.linalg.norm(qvec))
    if qnorm <= 0:
        raise SemanticSearchUnavailable("查询向量是零向量")
    qvec = qvec / qnorm

    by_category: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        item = dict(row)
        dim = int(item.get("dim") or 0)
        blob = item.get("vector")
        if dim != qdim or blob is None:
            continue
        vector = np.frombuffer(blob, dtype="<f4")
        if int(vector.shape[0]) != qdim:
            continue
        item["_cosine"] = float(vector @ qvec)
        item.pop("vector", None)
        item.pop("dim", None)
        by_category.setdefault(str(item.get("category") or ""), []).append(item)

    k = max(0, min(int(per_category), int(rerank_max_per_category)))
    selected: list[dict[str, Any]] = []
    truncated = False
    for items in by_category.values():
        items.sort(key=lambda x: (x["_cosine"], x["article_id"]), reverse=True)
        if len(items) > k:
            truncated = True
        selected.extend(items[:k])
    keyword_added = 0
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
            selected.append(x)
            seen_ids.add(aid)
            keyword_added += 1
        if keyword_cut:
            truncated = True

    reranked = False
    if (
        k > 0
        and selected
        and rerank_enabled
        and callable(getattr(runtime, "rerank", None))
        and getattr(runtime, "rerank_available", True)
    ):
        docs = [
            _rerank_doc(x.get("title") or "", x.get("body"), doc_chars=rerank_doc_chars)
            for x in selected
        ]
        try:
            scores = [float(s) for s in runtime.rerank(raw_query, docs)]
            if len(scores) != len(selected):
                raise ValueError(f"rerank 返回 {len(scores)} 个分数，期望 {len(selected)}")
            for x, score in zip(selected, scores, strict=True):
                x["_rerank_score"] = score
            reranked = True
        except Exception:
            LOG.warning("语义检索重排失败，降级为纯向量分", exc_info=True)
            reranked = False
            for x in selected:
                x.pop("_rerank_score", None)

    if hybrid and selected and not reranked:
        raise SemanticSearchUnavailable("hybrid 模式需要可用的重排模型")

    passed: list[dict[str, Any]] = []
    for x in selected:
        cosine = x.get("_cosine")
        semantic_score = _clip01(cosine) if cosine is not None else None
        if reranked:
            rerank_score = _clip01(x["_rerank_score"])
            final_score = rerank_score
        else:
            rerank_score = None
            final_score = semantic_score if semantic_score is not None else 0.0
        if final_score < rerank_min_score:
            continue
        x["_final_score"] = final_score
        x["_semantic_score"] = semantic_score
        x["_rerank_score_out"] = rerank_score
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
        "undated_excluded": _semantic_undated_excluded(
            conn,
            embedding_model=embedding_model,
            categories=categories,
            industries=industries,
            sources=sources,
            published_from=published_from,
            published_to=published_to,
            min_relevance=min_relevance,
        ),
        "semantic": _sem_block(reranked, len(selected), keyword_added),
    }
