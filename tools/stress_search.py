"""Search stress probe for the V3 bundle (not shipped into the image).

Sends a deterministic mix of natural-language semantic queries, doc-number
queries (auto hybrid), keyword queries and article listing requests with a
configurable concurrency, and prints latency / error / mode summaries.

Usage:
  python tools/stress_search.py --base-url http://127.0.0.1:28020 --api-key KEY \
      --queries E:/newsdocker/v2/reports/eval/semantic-eval.jsonl \
      --out stress-result.json --concurrency 8 --requests 120
"""

from __future__ import annotations

import argparse
import json
import math
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from typing import Any


def _pct(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    xs = sorted(values)
    idx = min(len(xs) - 1, max(0, math.ceil(p / 100.0 * len(xs)) - 1))
    return round(xs[idx], 1)


def _get(url: str, key: str, timeout: float) -> dict[str, Any]:
    req = urllib.request.Request(url, headers={"X-API-Key": key})
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
            raw = resp.read()
            status = int(resp.status)
    except Exception as exc:  # noqa: BLE001 - one failed request must not abort the probe
        return {
            "ok": False,
            "status": getattr(exc, "code", None),
            "ms": round((time.perf_counter() - t0) * 1000.0, 1),
            "error": f"{type(exc).__name__}: {exc}",
        }
    ms = round((time.perf_counter() - t0) * 1000.0, 1)
    if status != 200:
        return {"ok": False, "status": status, "ms": ms, "error": f"HTTP {status}"}
    try:
        body = json.loads(raw.decode("utf-8"))
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "status": status, "ms": ms, "error": f"bad json: {exc}"}
    data = body.get("data")
    meta = body.get("meta") if isinstance(body.get("meta"), dict) else {}
    if isinstance(data, dict):
        return {
            "ok": True,
            "status": status,
            "ms": ms,
            "mode": data.get("mode"),
            "total": data.get("total"),
        }
    # /v1/articles 的 data 是行数组（list），没有 mode/total
    return {"ok": True, "status": status, "ms": ms, "mode": None, "total": meta.get("total")}


def _build_jobs(
    base: str, key: str, queries: list[dict[str, Any]], count: int
) -> list[tuple[str, str]]:
    """Return (kind, url) pairs in a deterministic 6/2/1/1 mix."""
    natural = [q["query"] for q in queries if q.get("kind") in ("semantic", "history", "phrase")]
    docnum = [q["query"] for q in queries if q.get("kind") == "docnum"]
    keyword = [q["query"] for q in queries if q.get("kind") == "history"] or natural[:5]
    if not natural or not docnum:
        raise ValueError("queries file must contain semantic/history and docnum kinds")
    jobs: list[tuple[str, str]] = []
    for i in range(count):
        slot = i % 10
        if slot < 6:
            q = natural[i % len(natural)]
            jobs.append(("semantic", f"{base}/v1/search?" + urllib.parse.urlencode({"q": q, "mode": "semantic"})))
        elif slot < 8:
            q = docnum[i % len(docnum)]
            jobs.append(("docnum", f"{base}/v1/search?" + urllib.parse.urlencode({"q": q, "mode": "semantic"})))
        elif slot == 8:
            q = keyword[i % len(keyword)]
            jobs.append(("keyword", f"{base}/v1/search?" + urllib.parse.urlencode({"q": q, "mode": "keyword"})))
        else:
            jobs.append(("articles", f"{base}/v1/articles?" + urllib.parse.urlencode({"limit": 20, "offset": (i % 5) * 20})))
    return jobs


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://127.0.0.1:28020")
    ap.add_argument("--api-key", required=True)
    ap.add_argument("--queries", required=True)
    ap.add_argument("--out", default="")
    ap.add_argument("--concurrency", type=int, default=8)
    ap.add_argument("--requests", type=int, default=120)
    ap.add_argument("--timeout", type=float, default=300.0)
    args = ap.parse_args()

    with open(args.queries, encoding="utf-8") as fh:
        queries = [json.loads(line) for line in fh if line.strip()]
    base = args.base_url.rstrip("/")
    jobs = _build_jobs(base, args.api_key, queries, args.requests)
    results: list[dict[str, Any]] = []
    wall0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=max(1, args.concurrency)) as pool:
        futs = [pool.submit(_get, url, args.api_key, args.timeout) for _kind, url in jobs]
        for fut, (kind, _url) in zip(futs, jobs, strict=True):
            r = fut.result()
            r["kind"] = kind
            results.append(r)
    wall = time.perf_counter() - wall0

    ok = [r for r in results if r["ok"]]
    by_kind: dict[str, dict[str, Any]] = {}
    for kind in sorted({r["kind"] for r in results}):
        part = [r for r in results if r["kind"] == kind]
        ok_part = [r for r in part if r["ok"]]
        by_kind[kind] = {
            "n": len(part),
            "ok": len(ok_part),
            "p50_ms": _pct([float(r["ms"]) for r in ok_part], 50),
            "p95_ms": _pct([float(r["ms"]) for r in ok_part], 95),
        }
    modes: dict[str, int] = {}
    for r in ok:
        if r.get("mode"):
            modes[str(r["mode"])] = modes.get(str(r["mode"]), 0) + 1
    summary: dict[str, Any] = {
        "requests": args.requests,
        "concurrency": args.concurrency,
        "ok": len(ok),
        "errors": len(results) - len(ok),
        "wall_s": round(wall, 2),
        "throughput_qps": round(len(ok) / wall, 3) if wall else 0.0,
        "latency_ms": {
            "p50": _pct([float(r["ms"]) for r in ok], 50),
            "p95": _pct([float(r["ms"]) for r in ok], 95),
            "p99": _pct([float(r["ms"]) for r in ok], 99),
            "max": round(max((float(r["ms"]) for r in ok), default=0.0), 1),
        },
        "by_kind": by_kind,
        "modes": modes,
        "error_samples": [r.get("error") for r in results if not r["ok"]][:5],
    }
    if args.out:
        with open(args.out, "w", encoding="utf-8") as fh:
            json.dump({"summary": summary, "results": results}, fh, ensure_ascii=False, indent=1)
    print(json.dumps(summary, ensure_ascii=False))
    return 0 if len(ok) == len(results) else 2


if __name__ == "__main__":
    raise SystemExit(main())
