"""语义检索评测脚本（不进镜像，仅运维/验收用）。

读 JSONL 评测查询（{"id","query","kind"}），对每条查询分别调
`GET /v1/search?mode=keyword` 与 `mode=semantic`（include_body=true），
取候选池 = 两种模式 top-20 的并集，调 LLM 按 0/1/2 判定相关性，
算 nDCG@10 / MRR / Recall@20 / 零结果率 / p50·p95 延迟。

用法（V3 起来、backfill 完成后）：

    python tools/eval_search.py --queries semantic-eval.jsonl --out semantic-eval-result.json
"""

from __future__ import annotations

import argparse
import json
import math
import os
import time
import urllib.parse
import urllib.request
from typing import Any


def _get_json(url: str, headers: dict[str, str], timeout: float = 120.0) -> dict[str, Any]:
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310 - 本地评测地址
        return json.loads(resp.read().decode("utf-8"))


def _post_json(url: str, payload: dict[str, Any], headers: dict[str, str], timeout: float = 180.0) -> dict[str, Any]:
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers={**headers, "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
        return json.loads(resp.read().decode("utf-8"))


def _search(base: str, key: str, query: str, mode: str, per: int) -> tuple[dict[str, Any], float]:
    params = urllib.parse.urlencode(
        {"q": query, "mode": mode, "per_category": per, "include_body": "true"}
    )
    url = f"{base.rstrip('/')}/v1/search?{params}"
    t0 = time.perf_counter()
    body = _get_json(url, {"X-API-Key": key})
    ms = (time.perf_counter() - t0) * 1000.0
    data = body.get("data") or {}
    return data, ms


def _ranked_items(data: dict[str, Any]) -> list[dict[str, Any]]:
    """把分组结果摊平，按最终分降序（前端的真实展示顺序是各组内排序）。"""
    items = [it for g in (data.get("groups") or []) for it in (g.get("items") or [])]
    items.sort(key=lambda it: (-(it.get("relevance") or {}).get("score", 0.0), it.get("article_id", "")))
    return items


def _judge_prompt(query: str, docs: list[dict[str, Any]]) -> tuple[str, str]:
    lines = []
    for i, d in enumerate(docs):
        title = (d.get("title") or "").replace("\n", " ")[:120]
        body = (d.get("body") or "").replace("\n", " ")[:200]
        lines.append(f"[{i}] 标题: {title} | 摘要: {body}")
    system = (
        "你是搜索相关性评审。给定用户查询和候选文章，逐条打分："
        "2=高度相关（直接满足查询意图），1=部分相关（同主题但不直接），0=不相关。"
        '只返回 JSON 数组，每项形如 {"i": 序号, "s": 0|1|2}，不要解释。'
    )
    user = "查询：" + query + "\n\n候选：\n" + "\n".join(lines)
    return system, user


def _parse_judge(content: str, n: int) -> dict[int, int]:
    text = content or ""
    start, end = text.find("["), text.rfind("]")
    if start == -1 or end <= start:
        raise ValueError("judge response has no JSON array")
    arr = json.loads(text[start : end + 1])
    scores: dict[int, int] = {}
    for item in arr:
        if isinstance(item, dict) and "i" in item:
            i = int(item["i"])
            if 0 <= i < n:
                scores[i] = max(0, min(2, int(item.get("s", 0))))
    return scores


def _judge(
    query: str,
    docs: list[dict[str, Any]],
    llm_base: str,
    llm_key: str,
    llm_model: str,
) -> dict[int, int]:
    system, user = _judge_prompt(query, docs)
    payload = {
        "model": llm_model,
        "temperature": 0.0,
        "messages": [
            {"role": "system", "content": system},
            {"role": "user", "content": user},
        ],
    }
    body = _post_json(f"{llm_base.rstrip('/')}/chat/completions", payload, {"Authorization": f"Bearer {llm_key}"})
    content = ((body.get("choices") or [{}])[0].get("message") or {}).get("content") or ""
    return _parse_judge(content, len(docs))


def _dcg(gains: list[int]) -> float:
    return sum(g / math.log2(i + 2) for i, g in enumerate(gains))


def _ndcg_at_10(scores: list[int]) -> float:
    top = scores[:10]
    ideal = sorted(scores, reverse=True)[:10]
    ideal_dcg = _dcg(ideal)
    if ideal_dcg == 0:
        return 0.0
    return _dcg(top) / ideal_dcg


def _percentile(xs: list[float], p: float) -> float:
    if not xs:
        return 0.0
    ordered = sorted(xs)
    idx = min(len(ordered) - 1, max(0, math.ceil(p / 100.0 * len(ordered)) - 1))
    return ordered[idx]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--queries", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--base-url", default=os.environ.get("INSIGHT_BASE_URL", "http://127.0.0.1:28020"))
    ap.add_argument("--api-key", default=os.environ.get("INSIGHT_API_KEY", ""))
    ap.add_argument("--per-category", type=int, default=20)
    ap.add_argument("--llm-base-url", default=os.environ.get("LLM_BASE_URL", ""))
    ap.add_argument("--llm-api-key", default=os.environ.get("LLM_API_KEY", ""))
    ap.add_argument("--llm-model", default=os.environ.get("LLM_MODEL", "deepseek-chat"))
    ap.add_argument("--judge-cache", default="")
    ap.add_argument("--no-judge", action="store_true")
    args = ap.parse_args()

    with open(args.queries, encoding="utf-8") as fh:
        queries = [json.loads(line) for line in fh if line.strip()]

    cache: dict[str, dict[str, int]] = {}
    if args.judge_cache and os.path.exists(args.judge_cache):
        with open(args.judge_cache, encoding="utf-8") as fh:
            cache = json.load(fh)

    stats: dict[str, dict[str, list[float]]] = {
        "keyword": {"ndcg": [], "mrr": [], "recall": [], "lat": [], "zero": []},
        "semantic": {"ndcg": [], "mrr": [], "recall": [], "lat": [], "zero": []},
    }
    per_kind: dict[str, dict[str, dict[str, list[float]]]] = {}
    detail: list[dict[str, Any]] = []

    for q in queries:
        qid, query, kind = str(q.get("id", "")), str(q["query"]), str(q.get("kind", ""))
        per_kind.setdefault(kind, {"keyword": {"ndcg": [], "lat": []}, "semantic": {"ndcg": [], "lat": []}})
        mode_data: dict[str, dict[str, Any]] = {}
        for mode in ("keyword", "semantic"):
            data, ms = _search(args.base_url, args.api_key, query, mode, args.per_category)
            items = _ranked_items(data)
            mode_data[mode] = {"data": data, "items": items, "ms": ms}
            stats[mode]["lat"].append(ms)
            stats[mode]["zero"].append(1.0 if int(data.get("total") or 0) == 0 else 0.0)

        pool: dict[str, dict[str, Any]] = {}
        for mode in ("keyword", "semantic"):
            for it in mode_data[mode]["items"][:20]:
                pool.setdefault(it["article_id"], it)
        docs = list(pool.values())
        judged: dict[str, int] = {}
        if not args.no_judge and docs:
            cache_key = f"{qid}:{query}"
            if cache_key in cache:
                judged = {str(k): int(v) for k, v in cache[cache_key].items()}
            else:
                ids = list(pool)
                try:
                    sc = _judge(query, docs, args.llm_base_url, args.llm_api_key, args.llm_model)
                    judged = {ids[i]: v for i, v in sc.items() if 0 <= i < len(ids)}
                    cache[cache_key] = judged
                except Exception as exc:  # 判分失败：跳过该条（不写 metric）
                    print(f"JUDGE FAIL {qid} {exc}")
                    continue

        for mode in ("keyword", "semantic"):
            ids = [it["article_id"] for it in mode_data[mode]["items"][:20]]
            if judged:
                labels = [judged.get(aid, 0) for aid in ids]
                gains = [1 if x >= 1 else 0 for x in labels]
                nd = _ndcg_at_10(labels)
                mrr = next((1.0 / (i + 1) for i, g in enumerate(gains) if g), 0.0)
                rel_total = sum(1 for x in judged.values() if x >= 1)
                recall = (sum(gains) / rel_total) if rel_total else 0.0
                stats[mode]["ndcg"].append(nd)
                stats[mode]["mrr"].append(mrr)
                stats[mode]["recall"].append(recall)
                per_kind[kind][mode]["ndcg"].append(nd)
            per_kind[kind][mode]["lat"].append(mode_data[mode]["ms"])

        detail.append(
            {
                "id": qid,
                "query": query,
                "kind": kind,
                "keyword": {
                    "total": mode_data["keyword"]["data"].get("total"),
                    "ms": round(mode_data["keyword"]["ms"], 1),
                    "top10": [it["article_id"] for it in mode_data["keyword"]["items"][:10]],
                },
                "semantic": {
                    "total": mode_data["semantic"]["data"].get("total"),
                    "ms": round(mode_data["semantic"]["ms"], 1),
                    "top10": [it["article_id"] for it in mode_data["semantic"]["items"][:10]],
                    "reranked": (mode_data["semantic"]["data"].get("semantic") or {}).get("reranked"),
                },
                "judged": len(judged),
            }
        )

    def _agg(d: dict[str, list[float]]) -> dict[str, Any]:
        def avg(x: list[float]) -> float:
            return round(sum(x) / len(x), 4) if x else 0.0

        return {
            "ndcg@10": avg(d.get("ndcg", [])),
            "mrr": avg(d.get("mrr", [])),
            "recall@20": avg(d.get("recall", [])),
            "zero_result_rate": round(
                (sum(d.get("zero", [])) / len(d["zero"])) if d.get("zero") else 0.0, 4
            ),
            "p50_ms": round(_percentile(d.get("lat", []), 50), 1),
            "p95_ms": round(_percentile(d.get("lat", []), 95), 1),
        }

    out = {
        "n_queries": len(queries),
        "by_mode": {m: _agg(stats[m]) for m in ("keyword", "semantic")},
        "by_kind_ndcg10": {
            k: {m: round(sum(v[m]["ndcg"]) / len(v[m]["ndcg"]), 4) if v[m]["ndcg"] else None
                for m in ("keyword", "semantic")}
            for k, v in per_kind.items()
        },
        "detail": detail,
    }
    with open(args.out, "w", encoding="utf-8") as fh:
        json.dump(out, fh, ensure_ascii=False, indent=1)
    if args.judge_cache:
        with open(args.judge_cache, "w", encoding="utf-8") as fh:
            json.dump(cache, fh, ensure_ascii=False)
    print(json.dumps(out["by_mode"], ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
