"""WP8 insight：表达式索引 / 只读索引校验 / offset 短路 / 语义去 body 等价性。"""

from __future__ import annotations

import copy
import json
import math
import os
import re
import sqlite3
import stat

import numpy as np
import pytest

from app import db
from app import search as search_mod
from app import search_semantic as sl
from app.search_semantic import SemanticSearchUnavailable
from app.settings import load_settings
from app.tagging import TagDef

MODEL = "wp8-fake-embed"
NEW_INDEXES = (
    "idx_analyzed_category_time",
    "idx_analyzed_source_time_id",
    "idx_analyzed_band_time",
    "idx_analyzed_industry_time",
)


@pytest.fixture()
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("NEWS_SOURCE_MODE", "demo")
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("EMBEDDING_BACKEND", "none")
    settings = load_settings()
    db.init_db(settings.db_path)
    conn = db.connect(settings.db_path)
    try:
        yield settings, conn
    finally:
        conn.close()


def _seed_articles(conn: sqlite3.Connection, count: int = 360) -> None:
    rows = []
    categories = ("funding_subsidy", "industry_policy", "project_application", "other")
    sources = tuple(f"wp8-src-{i}" for i in range(1, 9))
    industries = ("new_energy", "biomedicine", "next_gen_it", "other")
    bands = ("high", "medium", "low")
    for i in range(count):
        aid = f"wp8-{i:04d}"
        day = i % 90
        month = 9 + day // 30
        dom = 1 + day % 28
        published = f"2026-{month:02d}-{dom:02d} 09:{i % 60:02d}:00"
        utc = f"2026-{month:02d}-{dom:02d} 01:{i % 60:02d}:00" if i % 7 else None
        if i % 53 == 0:
            published = None
            utc = None
        category = categories[i % len(categories)] if i % 29 else None
        industry = industries[i % len(industries)] if i % 31 else None
        rows.append(
            (
                aid,
                sources[i % len(sources)],
                f"https://bench.invalid/{aid}",
                f"WP8 标题 {i}",
                published,
                utc,
                len(f"正文 {i}"),
                f"正文 {i} 补贴 申报",
                f"WP8 标题 {i}",
                f"正文 {i} 补贴 申报",
                category,
                0.8,
                "rules",
                industry,
                0.7,
                "rules",
                0.4 + (i % 50) / 100.0,
                "rules",
                "bench",
                0.3 + (i % 60) / 100.0,
                bands[i % 3],
                0.5,
                "rules",
                "bench",
                "value-v2",
                "rules",
                "rules",
                "2026-12-01 00:00:00",
            )
        )
    conn.executemany(
        """INSERT INTO analyzed_articles
           (article_id, source, url, title, published_at, published_at_utc, content_length,
            body, title_norm, body_norm, category, category_confidence, category_engine,
            industry, industry_confidence, industry_engine, relevance_score, relevance_engine,
            relevance_reason, value_score, value_band, category_fit, value_engine, value_reason,
            value_score_version, tag_engine, extract_engine, analyzed_at)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        rows,
    )
    conn.commit()


def _plan(conn: sqlite3.Connection, sql: str, args: list | tuple = ()) -> list[str]:
    rows = conn.execute("EXPLAIN QUERY PLAN " + sql, list(args)).fetchall()
    return [str(row[3]) for row in rows]


# ---- 索引 DDL / 迁移 / 只读校验 ----


def test_new_indexes_exist_with_exact_time_expression(env):
    _settings, conn = env
    sql_by_name = {
        row["name"]: " ".join(str(row["sql"]).split())
        for row in conn.execute("SELECT name, sql FROM sqlite_master WHERE type='index'")
    }
    expected = {
        "idx_analyzed_category_time": f"ON analyzed_articles(category, {db._TIME_EXPR} DESC, article_id DESC)",
        "idx_analyzed_source_time_id": f"ON analyzed_articles(source, {db._TIME_EXPR} DESC, article_id DESC)",
        "idx_analyzed_band_time": f"ON analyzed_articles(value_band, {db._TIME_EXPR} DESC, article_id DESC)",
        "idx_analyzed_industry_time": f"ON analyzed_articles(COALESCE(industry, ''), {db._TIME_EXPR} DESC, article_id DESC)",
    }
    assert set(db._REQUIRED_INDEXES) >= set(NEW_INDEXES)
    for name, fragment in expected.items():
        assert name in sql_by_name, name
        assert fragment in sql_by_name[name], sql_by_name[name]


def test_old_db_missing_new_indexes_is_rebuilt_and_idempotent(tmp_path):
    path = tmp_path / "old-index.db"
    db.init_db(path)
    conn = db.connect(path)
    try:
        _seed_articles(conn, 120)
        before = db.list_analyzed(conn, tag=None, limit=20, offset=0)
        for name in NEW_INDEXES:
            conn.execute(f"DROP INDEX {name}")
        conn.commit()
        assert not (set(NEW_INDEXES) & {
            row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='index'")
        })
    finally:
        conn.close()

    db.init_db(path)
    conn = db.connect(path)
    try:
        present = {
            row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='index'")
        }
        assert set(NEW_INDEXES) <= present
        after = db.list_analyzed(conn, tag=None, limit=20, offset=0)

        def _stable(result):
            rows, total, undated = result
            cleaned = []
            for row in rows:
                item = dict(row)
                item.pop("freshness", None)
                cleaned.append(item)
            return cleaned, total, undated

        assert json.dumps(_stable(after), ensure_ascii=False, default=str) == json.dumps(
            _stable(before), ensure_ascii=False, default=str
        )
        assert conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0] == 120
    finally:
        conn.close()
    db.init_db(path)
    db.init_db(path)


def test_readonly_missing_new_index_fails_fast_with_index_name(tmp_path):
    path = tmp_path / "ro-missing-index.db"
    db.init_db(path)
    conn = db.connect(path)
    conn.execute("DROP INDEX idx_analyzed_category_time")
    conn.execute("PRAGMA journal_mode=DELETE")
    conn.commit()
    conn.close()
    os.chmod(path, stat.S_IREAD)
    try:
        with pytest.raises(RuntimeError) as ctx:
            db.init_db(path)
        assert "索引" in str(ctx.value)
        assert "idx_analyzed_category_time" in str(ctx.value)
    finally:
        os.chmod(path, stat.S_IWRITE | stat.S_IREAD)


def test_readonly_complete_schema_with_all_indexes_starts(tmp_path):
    path = tmp_path / "ro-complete.db"
    db.init_db(path)
    conn = db.connect(path)
    conn.execute("PRAGMA journal_mode=DELETE")
    conn.commit()
    conn.close()
    os.chmod(path, stat.S_IREAD)
    try:
        db.init_db(path)
    finally:
        os.chmod(path, stat.S_IWRITE | stat.S_IREAD)


# ---- EXPLAIN：过滤 + 时间排序命中新索引，不再 TEMP B-TREE ----


def test_explain_filtered_lists_use_new_indexes_without_temp_btree(env):
    _settings, conn = env
    _seed_articles(conn, 720)
    since = db.normalize_day("2026-10-01")
    until = db.normalize_day_end("2026-11-30")
    time_clauses, time_args = db._time_clauses(since, until)
    order = db._LIST_ORDERS["published_desc"]

    cases = [
        ("idx_analyzed_category_time", ["a.category IN (?)"], ["funding_subsidy"]),
        ("idx_analyzed_source_time_id", ["a.source IN (?)"], ["wp8-src-3"]),
        ("idx_analyzed_band_time", ["a.value_band = ?"], ["high"]),
        ("idx_analyzed_industry_time", ["COALESCE(a.industry, '') IN (?)"], ["new_energy"]),
    ]
    for expected_index, clauses, args in cases:
        where = " AND ".join([*clauses, *time_clauses])
        sql = (
            f"SELECT {db._LIST_COLUMNS} FROM analyzed_articles a WHERE {where}"
            f" ORDER BY {order} LIMIT ? OFFSET ?"
        )
        plan = _plan(conn, sql, [*args, *time_args, 20, 0])
        joined = " | ".join(plan)
        assert expected_index in joined, (expected_index, plan)
        assert "TEMP B-TREE" not in joined, (expected_index, plan)
        assert "SCAN a" not in joined, (expected_index, plan)

    # source 筛选 + 时间过滤也覆盖无日期/空 source 的旧回退？这里只验证单值主路径。
    sql_default = (
        f"SELECT {db._LIST_COLUMNS} FROM analyzed_articles a ORDER BY {order} LIMIT 20 OFFSET 0"
    )
    default_plan = " | ".join(_plan(conn, sql_default))
    assert "TEMP B-TREE" not in default_plan


# ---- offset 短路 ----


def test_list_analyzed_offset_at_or_past_total_short_circuits(env):
    _settings, conn = env
    _seed_articles(conn, 25)
    full_rows, total, undated = db.list_analyzed(
        conn, tag=None, limit=20, offset=0, sort="published_desc"
    )
    assert total == 25 and len(full_rows) == 20 and undated == 0
    snapshot, _, _ = db.list_analyzed(conn, tag=None, limit=25, offset=0)
    snapshot_ids = [row["article_id"] for row in snapshot]
    assert len(snapshot_ids) == 25 and len(set(snapshot_ids)) == 25
    last_page, total2, _ = db.list_analyzed(conn, tag=None, limit=5, offset=20)
    assert total2 == 25 and len(last_page) == 5
    assert [row["article_id"] for row in last_page] == snapshot_ids[20:]
    assert [row["article_id"] for row in full_rows] == snapshot_ids[:20]

    traced: list[str] = []
    conn.set_trace_callback(traced.append)
    try:
        rows, total_at, undated_at = db.list_analyzed(conn, tag=None, limit=20, offset=25)
    finally:
        conn.set_trace_callback(None)
    assert rows == [] and total_at == 25 and undated_at == 0
    assert len(traced) == 1 and "COUNT(*)" in traced[0]
    assert all("LIMIT" not in sql for sql in traced)

    rows_over, total_over, _ = db.list_analyzed(conn, tag=None, limit=500, offset=10_000)
    assert rows_over == [] and total_over == 25

    # 带日期过滤时 total=0 也必须短路；undated 仍按原语义统计。
    empty_rows, empty_total, empty_undated = db.list_analyzed(
        conn, tag=None, limit=20, offset=20, published_from="2030-01-01", published_to="2030-01-02"
    )
    expected_undated = conn.execute(
        f"SELECT COUNT(*) FROM analyzed_articles a WHERE {db._DAY_MISSING_SQL}"
    ).fetchone()[0]
    assert expected_undated == 1
    assert empty_rows == [] and empty_total == 0 and empty_undated == expected_undated

    # 边界：offset == total - 1 仍返回最后一页的最后一行，不能被短路吞掉。
    tail, _, _ = db.list_analyzed(conn, tag=None, limit=20, offset=24)
    assert len(tail) == 1 and tail[0]["article_id"] == snapshot_ids[-1]


def test_list_analyzed_short_circuit_keeps_api_shape(env, monkeypatch):
    from fastapi.testclient import TestClient

    from app.main import create_app

    settings, conn = env
    _seed_articles(conn, 21)
    monkeypatch.setenv("INSIGHT_API_KEY", "secret")
    app = create_app(settings)
    with TestClient(app) as client:
        resp = client.get(
            "/v1/articles",
            params={"limit": 20, "offset": 21},
            headers={"X-API-Key": "secret"},
        )
    assert resp.status_code == 200, resp.text
    payload = resp.json()
    assert payload["data"] == []
    assert payload["meta"]["total"] == 21
    assert payload["meta"]["limit"] == 20
    assert payload["meta"]["offset"] == 21
    assert payload["meta"]["undated_excluded"] == 0
    assert {"as_of", "latest_analyzed_at", "sort"} <= set(payload["meta"])


# ---- 语义检索：新实现（top-k 后补 body）与旧实现完全等价 ----


def _unit(cos: float, dim: int = 2) -> list[float]:
    if dim == 2:
        return [cos, math.sqrt(max(0.0, 1.0 - cos * cos))]
    return [cos, *([0.0] * (dim - 1))]


class FakeRuntime:
    def __init__(self, *, query_vector=(1.0, 0.0), rerank_scores=None, available=True):
        self.available = available
        self.rerank_available = rerank_scores is not None
        self.query_vector = list(query_vector)
        self._rerank_scores = list(rerank_scores) if rerank_scores is not None else None
        self.rerank_docs: list[str] = []

    def embed_texts(self, texts):
        return [list(self.query_vector) for _ in texts]

    def rerank(self, query, docs):
        self.rerank_docs = list(docs)
        if self._rerank_scores is None:
            raise RuntimeError("no rerank")
        return list(self._rerank_scores[: len(docs)])


def _add_semantic(
    conn,
    aid: str,
    *,
    category: str = "funding_subsidy",
    vector=(1.0, 0.0),
    dim: int | None = None,
    title: str = "",
    body: str | None = "补贴政策正文",
    published_at: str | None = "2026-03-01 09:00:00",
    relevance_score: float | None = None,
    source: str = "svc",
    industry: str = "",
    band: str | None = None,
    tag_conf: float | None = None,
    store_norms: bool = True,
) -> None:
    title = title or f"标题{aid}"
    db.save_analysis(
        conn,
        article_id=aid,
        source=source,
        url=f"https://example.invalid/{aid}",
        title=title,
        published_at=published_at,
        published_at_utc=published_at,
        content_length=len(body or ""),
        tag_engine="rules",
        extract_engine="rules",
        tags=[("subsidy", tag_conf, "bench", "rules")] if tag_conf is not None else [],
        extractions=[],
        category=category,
        category_confidence=0.9,
        category_engine="rules",
        industry=industry,
        relevance_score=relevance_score,
        body=body,
    )
    if not store_norms:
        conn.execute(
            "UPDATE analyzed_articles SET title_norm = NULL, body_norm = NULL WHERE article_id = ?",
            (aid,),
        )
    if band is not None:
        conn.execute(
            "UPDATE analyzed_articles SET value_band = ? WHERE article_id = ?", (band, aid)
        )
    conn.commit()
    vdim = dim if dim is not None else len(vector)
    arr = np.asarray(vector if len(vector) == vdim else ([1.0] + [0.0] * (vdim - 1)), dtype="<f4")
    db.save_embedding(
        conn,
        article_id=aid,
        model=MODEL,
        dim=vdim,
        vector=arr.tobytes(),
        text_hash="bench",
    )


def _seed_semantic(conn) -> None:
    # 同分类多篇 + 跨分类 + 不同来源/行业/日期/分数/档位/正文/归一列缺失。
    _add_semantic(conn, "a1", vector=_unit(0.99), title="补贴申报指南", body="企业补贴政策正文 补贴",
                  published_at="2026-03-01 09:00:00", relevance_score=0.9, source="svc",
                  industry="new_energy", band="high", tag_conf=0.9)
    _add_semantic(conn, "a2", vector=_unit(0.90), title="补贴通知", body=None,
                  published_at="2026-03-03 09:00:00", relevance_score=0.7, source="svc",
                  industry="biomedicine", band="medium", tag_conf=0.4)
    _add_semantic(conn, "a3", vector=_unit(0.80), title="关于补贴的材料", body="其他正文 补贴 补贴",
                  published_at="2026-03-02 09:00:00", relevance_score=None, source="other",
                  industry="new_energy", band="low", tag_conf=0.7, store_norms=False)
    _add_semantic(conn, "b1", category="industry_policy", vector=_unit(0.70), title="行业政策",
                  body="行业政策 申报", published_at="2026-02-01 09:00:00", relevance_score=0.6,
                  source="svc", industry="new_energy", band="high", tag_conf=0.2)
    _add_semantic(conn, "b2", category="industry_policy", vector=_unit(0.60), title="行业补贴",
                  body="补贴 申报 行业", published_at="2026-02-02 09:00:00", relevance_score=0.4,
                  source="other", industry="next_gen_it", band="medium", tag_conf=0.8)
    _add_semantic(conn, "c1", category="talent_application", vector=_unit(0.50), title="人才补贴",
                  body="人才补贴申报", published_at=None, relevance_score=0.8, source="svc",
                  industry="", band="high", tag_conf=0.5)
    _add_semantic(conn, "d1", category="other", vector=_unit(0.999), title="其他分类",
                  body="补贴 其他", published_at="2026-03-04 09:00:00", relevance_score=0.9,
                  source="svc", industry="new_energy", band="high", tag_conf=0.9)
    # 维度不匹配与零向量行：旧/新实现都必须跳过。
    _add_semantic(conn, "bad_dim", vector=[1.0, 0.0], dim=3, title="维度不匹配",
                  body="补贴", tag_conf=0.9)
    _add_semantic(conn, "zero_vec", vector=[0.0, 0.0], title="零向量", body="补贴")


def _legacy_search_semantic(
    conn,
    *,
    raw_query: str,
    tags: list[TagDef],
    runtime,
    embedding_model: str,
    rerank_model: str = "",
    category_order=(),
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
    embed_max_chars=500,
    rerank_max_per_category=3,
    rerank_doc_chars=300,
    rerank_min_score=0.2,
    rerank_enabled=True,
    hybrid=False,
    keyword_top=10,
):
    """改动前的实现（首轮取 a.body/a.title_norm/a.body_norm），仅测试对照用。"""
    if sort not in db.SEARCH_SORTS:
        raise ValueError(f"未知排序: {sort}")
    query = search_mod.resolve_query(raw_query, tags)
    mode_name = "hybrid" if hybrid else "semantic"

    def _sem_block(reranked: bool, candidates: int, keyword_candidates: int = 0):
        block = {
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
    common = sl._common_filter_clauses(
        categories=categories,
        industries=industries,
        sources=sources,
        min_relevance=min_relevance,
        value_band=value_band,
        value_active=value_active,
    )
    if common is None:
        clauses = ["0"]
        args = []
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
        " a.value_score, a.value_band, a.category_fit, a.value_engine, a.value_reason, a.value_score_version,"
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
    by_category = {}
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
    selected = []
    truncated = False
    for items in by_category.values():
        items.sort(key=lambda x: (x["_cosine"], x["article_id"]), reverse=True)
        if len(items) > k:
            truncated = True
        selected.extend(items[:k])
    keyword_added = 0
    if hybrid:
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
            key=lambda it: (-float((it.get("relevance") or {}).get("score", 0.0)), it["article_id"])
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
            x = {name: it.get(name) for name in sl._ITEM_FIELDS}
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
            sl._rerank_doc(x.get("title") or "", x.get("body"), doc_chars=rerank_doc_chars)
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
            reranked = False
            for x in selected:
                x.pop("_rerank_score", None)
    if hybrid and selected and not reranked:
        raise SemanticSearchUnavailable("hybrid 模式需要可用的重排模型")
    passed = []
    for x in selected:
        cosine = x.get("_cosine")
        semantic_score = sl._clip01(cosine) if cosine is not None else None
        if reranked:
            rerank_score = sl._clip01(x["_rerank_score"])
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
    tagconfs = sl._load_tag_confidences(conn, [x["article_id"] for x in passed])
    public = []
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
        item = {name: x.get(name) for name in sl._ITEM_FIELDS}
        if include_body:
            item["body"] = x.get("body")
        item["relevance"] = rel_dict
        item["_final_score"] = x["_final_score"]
        public.append(item)

    def _sort_bucket(arr):
        if sort == "relevance":
            arr.sort(key=lambda it: (it["_final_score"], sl._time_key(it), it["article_id"]), reverse=True)
        elif sort == "published_desc":
            arr.sort(key=lambda it: (sl._time_key(it), it["_final_score"], it["article_id"]), reverse=True)
        else:
            arr.sort(
                key=lambda it: (
                    sl._time_key(it) == "",
                    sl._time_key(it),
                    -it["_final_score"],
                    it["article_id"],
                )
            )

    buckets = {}
    for item in public:
        buckets.setdefault(str(item.get("category") or ""), []).append(item)
    for arr in buckets.values():
        _sort_bucket(arr)
    ordered = [c for c in category_order if c in buckets]
    known = set(ordered)
    ordered.extend(sorted(k for k in buckets if k not in known))
    groups = [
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
        "undated_excluded": sl._semantic_undated_excluded(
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
        "semantic": _sem_block(reranked, len(selected), keyword_added),
    }


TAGS = [TagDef("subsidy", "补贴奖励", "funding", ("补贴", "资助"))]


@pytest.mark.parametrize(
    "name,kwargs",
    [
        ("default", {}),
        ("include_body", {"include_body": True}),
        ("rerank", {"rerank_enabled": True, "rerank_scores": [0.05, 0.95, 0.8, 0.7, 0.6, 0.5, 0.4]}),
        ("rerank_fail", {"rerank_enabled": True, "rerank_scores": [0.5]}),
        ("topk_truncated", {"rerank_max_per_category": 1, "per_category": 20}),
        ("per_category_cap", {"rerank_max_per_category": 3, "per_category": 1}),
        ("category_filter", {"categories": ["funding_subsidy"]}),
        ("source_filter", {"sources": ["svc"]}),
        ("industry_filter", {"industries": ["new_energy"]}),
        ("date_filter", {"published_from": "2026-02-01", "published_to": "2026-03-04"}),
        ("min_relevance", {"min_relevance": 0.65}),
        ("band_filter", {"value_band": "high", "value_active": True}),
        ("combined_filters", {
            "categories": ["funding_subsidy", "industry_policy"],
            "sources": ["svc"],
            "industries": ["new_energy", "biomedicine"],
            "published_from": "2026-02-01",
            "min_relevance": 0.3,
        }),
        ("empty_categories", {"categories": []}),
        ("sort_desc", {"sort": "published_desc", "include_body": True}),
        ("sort_asc", {"sort": "published_asc"}),
        ("hybrid", {
            "raw_query": "第848号 补贴",
            "hybrid": True,
            "rerank_enabled": True,
            "rerank_scores": [0.9, 0.8, 0.7, 0.6, 0.5, 0.4, 0.3, 0.2, 0.1],
            "keyword_top": 2,
            "include_body": True,
        }),
        ("empty_query", {"raw_query": "   "}),
    ],
)
def test_new_semantic_matches_legacy_implementation(env, name, kwargs):
    _settings, conn = env
    _seed_semantic(conn)
    kw = dict(kwargs)
    raw_query = kw.pop("raw_query", "补贴")
    rerank_scores = kw.pop("rerank_scores", None)
    rt_new = FakeRuntime(rerank_scores=rerank_scores)
    rt_old = FakeRuntime(rerank_scores=rerank_scores)
    common = dict(
        raw_query=raw_query,
        tags=TAGS,
        embedding_model=MODEL,
        category_order=("funding_subsidy", "industry_policy", "talent_application", "other"),
        rerank_enabled=kw.pop("rerank_enabled", False),
        rerank_min_score=0.2,
    )
    params = {**common, **kw}
    new = sl.search_semantic(
        conn, runtime=rt_new, **params
    )
    old = _legacy_search_semantic(conn, runtime=rt_old, **params)
    # WP1 additive fields are documented on top of the legacy shape; compare the
    # legacy contract subset so this equivalence test keeps guarding ranking,
    # filters, pagination metadata and scores.
    normalized = copy.deepcopy(new)
    for key in (
        "embedding_coverage", "semantic_status", "fallback_reason",
        "fallback_message", "semantic_candidates_truncated",
    ):
        normalized.pop(key, None)
    sem_block = normalized.get("semantic")
    if isinstance(sem_block, dict):
        for key in (
            "candidates_truncated", "keyword_truncated",
            "keyword_complement_candidates", "keyword_complement_truncated",
            "rerank_applied", "rerank_fallback_reason", "rerank_candidates",
            "rerank_timeout_seconds", "candidate_k", "rerank_k",
        ):
            sem_block.pop(key, None)
    for group in normalized.get("groups") or []:
        for item in group.get("items") or []:
            item.pop("retrieval", None)
    assert normalized == old, name
    # 重排文档必须逐字一致（证明选中项正文取回与旧实现相同）。
    assert rt_new.rerank_docs == rt_old.rerank_docs, name


def test_semantic_candidate_query_omits_body_and_fetches_only_selected(env):
    _settings, conn = env
    _seed_semantic(conn)
    traced: list[str] = []
    conn.set_trace_callback(traced.append)
    try:
        out = sl.search_semantic(
            conn,
            raw_query="补贴",
            tags=TAGS,
            runtime=FakeRuntime(),
            embedding_model=MODEL,
            rerank_enabled=False,
            per_category=20,
            rerank_max_per_category=1,
            include_body=True,
        )
    finally:
        conn.set_trace_callback(None)
    assert out["total"] >= 1
    candidate_sql = [
        sql for sql in traced
        if (
            "FROM article_embeddings" in sql and "vector" in sql and "article_id" in sql
        )
        or ("JOIN article_embeddings" in sql and "SELECT a.article_id" in sql)
    ]
    assert len(candidate_sql) == 1
    assert "a.body" not in candidate_sql[0]
    assert "a.title_norm" not in candidate_sql[0]
    assert "a.body_norm" not in candidate_sql[0]
    assert " body" not in candidate_sql[0]
    # WP6: 无筛选路径拆成「覆盖索引取分类 + 向量表取向量」两条轻查询，二者都不读正文。
    category_sql = [
        sql for sql in traced
        if "SELECT article_id, category FROM analyzed_articles" in sql
    ]
    assert len(category_sql) == 1
    assert "body" not in category_sql[0]
    body_fetches = [
        sql for sql in traced
        if "SELECT article_id, body, title_norm, body_norm FROM analyzed_articles" in sql
    ]
    assert len(body_fetches) == 1
    # 每类 top-k=1，候选分类应覆盖命中分类数；只取入选数量而不是全表行数。
    selected_count = sum(len(g["items"]) for g in out["groups"])
    assert selected_count >= 1
    fetched_ids = re.findall(r"'([^']+)'", body_fetches[0])
    assert len(fetched_ids) == selected_count
    assert set(fetched_ids) == {
        item["article_id"] for group in out["groups"] for item in group["items"]
    }
    assert selected_count < 7
    # include_body 仍只对 selected 返回完整正文。
    for group in out["groups"]:
        for item in group["items"]:
            assert "body" in item


def test_semantic_unavailable_behavior_unchanged(env):
    _settings, conn = env
    _seed_semantic(conn)
    rt = FakeRuntime()
    with pytest.raises(SemanticSearchUnavailable):
        sl.search_semantic(conn, raw_query="补贴", tags=TAGS, runtime=rt,
                           embedding_model="missing-model", rerank_enabled=False)
    with pytest.raises(SemanticSearchUnavailable):
        sl.search_semantic(conn, raw_query="补贴", tags=TAGS,
                           runtime=FakeRuntime(query_vector=(0.0, 0.0)),
                           embedding_model=MODEL, rerank_enabled=False)
