"""隔离 API 基准骨架：固定 warmup/并发/数据量/请求分布/机器信息，输出 JSON + Markdown。

安全约束：
- 只允许 http 回环地址（127.0.0.1 / localhost / ::1）且端口在 18000-29999；
  生产端口 8020 与非回环地址一律拒绝。
- 自托管模式在临时目录生成数据集并启动本地 uvicorn，环境变量去掉 LLM/NEWS/INSIGHT key 与代理；
  只调用只读 GET 接口，不触达真实 LLM 或生产流量。
- 外部模式先核对 /v1/articles?limit=1 的 meta.total 必须等于 --rows，避免误连非预期数据集。

用法：
    python tools/benchmark_api.py --out-dir .local/bench --rows 5000 --concurrency 20 \
      --warmup 30 --requests-total 400
    python tools/benchmark_api.py --base-url http://127.0.0.1:28021 --rows 5000 --out-dir .local/bench
"""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import json
import os
import platform
import random
import re
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

_TOOLS_DIR = Path(__file__).resolve().parent
_ROOT = _TOOLS_DIR.parent
if str(_TOOLS_DIR) not in sys.path:
    sys.path.insert(0, str(_TOOLS_DIR))

import generate_perf_dataset  # noqa: E402

DEFAULT_ROWS = 5000
DEFAULT_CONCURRENCY = 20
DEFAULT_WARMUP = 30
DEFAULT_REQUESTS_TOTAL = 400
DEFAULT_TIMEOUT = 10.0
DEFAULT_SEED = 20261230
DEFAULT_PORT = 28021
DEFAULT_OUT_DIR = Path(".local/bench")
DEFAULT_NAME = "benchmark"
ALLOWED_HOSTS = {"127.0.0.1", "localhost", "::1"}
PORT_MIN = 18000
PORT_MAX = 29999
PRODUCTION_PORTS = {80, 443, 8000, 8020}
SCENARIO_SPECS: tuple[tuple[str, int], ...] = (
    ("list_default", 90),
    ("list_page10", 50),
    ("filter_category", 50),
    ("filter_source_time", 40),
    ("sort_value", 40),
    ("detail", 70),
    ("search_keyword", 60),
)
SCENARIO_WEIGHTS_TOTAL = sum(weight for _, weight in SCENARIO_SPECS)
SEARCH_QUERIES = ("申报", "补贴", "人工智能", "专精特新")
LIST_OFFSETS = (0, 100, 500, 1000, 1500, 2000, 3000)
_SENSITIVE_ENV_MARKERS = (
    "PROXY", "API_KEY", "APIKEY", "PASSWORD", "PASSWD", "SECRET", "TOKEN",
    "CREDENTIAL", "PRIVATE_KEY", "ACCESS_KEY", "AUTHORIZATION", "AUTH", "PASS", "COOKIE",
)
_REPORT_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_WINDOWS_RESERVED_NAMES = {
    "CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)), *(f"LPT{i}" for i in range(1, 10)),
}
_NO_PROXY_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


class BenchError(ValueError):
    """基准参数或隔离校验失败。"""


def _is_sensitive_env_key(key: str) -> bool:
    """按关键词/后缀识别凭据与代理变量，避免把宿主密钥带进隔离子进程。"""
    upper = key.upper()
    if upper.endswith("_KEY"):
        return True
    return any(marker in upper for marker in _SENSITIVE_ENV_MARKERS)


def _validate_report_name(name: str) -> str:
    """报告文件名白名单：单段安全字符、不以点开头、不含 ..、非 Windows 保留名。"""
    if not isinstance(name, str) or not name:
        raise BenchError("--name 不能为空")
    if not _REPORT_NAME_PATTERN.fullmatch(name):
        raise BenchError(
            "--name 只允许 [A-Za-z0-9._-]，必须以字母/数字开头，长度 1-64；拒绝路径分隔符与空格"
        )
    if ".." in name or name.endswith("."):
        raise BenchError("--name 不允许包含 .. 或以 . 结尾")
    stem = name.split(".", 1)[0].upper()
    if stem in _WINDOWS_RESERVED_NAMES:
        raise BenchError(f"--name 不允许使用 Windows 保留名 {stem}")
    return name


def validate_base_url(base_url: str) -> str:
    """只接受回环 http 地址与隔离端口段；拒绝生产地址/端口/凭据/路径。"""
    if not isinstance(base_url, str) or not base_url.strip():
        raise BenchError("base_url 不能为空")
    parsed = urllib.parse.urlsplit(base_url.strip())
    if parsed.scheme != "http":
        raise BenchError("只允许 http 回环地址（拒绝 https/其他 scheme）")
    if parsed.username or parsed.password:
        raise BenchError("base_url 不允许包含用户信息/凭据")
    host = (parsed.hostname or "").lower()
    if host not in ALLOWED_HOSTS:
        raise BenchError(f"只允许回环主机 {sorted(ALLOWED_HOSTS)}，拒绝 {host or base_url!r}")
    try:
        port = parsed.port
    except ValueError as exc:
        raise BenchError("base_url 端口不合法") from exc
    if port is None:
        raise BenchError("base_url 必须显式指定隔离端口（18000-29999）")
    if port in PRODUCTION_PORTS:
        raise BenchError(f"拒绝生产/保留端口 {port}")
    if not (PORT_MIN <= port <= PORT_MAX):
        raise BenchError(f"端口 {port} 不在隔离端口段 {PORT_MIN}-{PORT_MAX}")
    if parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        raise BenchError("base_url 不能带路径、查询串或片段")
    if ":" in host:
        return f"http://[{host}]:{port}"
    return f"http://{host}:{port}"


def _guard_output_dir(out_dir: Path) -> Path:
    resolved = out_dir.resolve()
    root = _ROOT.resolve()
    for forbidden_name in ("data", "data_live", "backups"):
        forbidden = (root / forbidden_name).resolve()
        if resolved == forbidden or forbidden in resolved.parents:
            raise BenchError(f"拒绝写入受保护目录: {out_dir}")
    try:
        rel = resolved.relative_to(root)
    except ValueError:
        rel = None
    if rel is not None and (not rel.parts or rel.parts[0] != ".local"):
        raise BenchError(f"基准报告只能写到仓库外或 {root / '.local'} 下，拒绝: {out_dir}")
    return resolved


def _sanitized_env(data_dir: Path) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not _is_sensitive_env_key(k)}
    env.update(
        {
            "DATA_DIR": str(data_dir),
            "NEWS_SOURCE_MODE": "demo",
            "INSIGHT_REQUIRE_AUTH": "0",
            "LLM_BASE_URL": "",
            "SEARCH_MODE": "keyword",
            "RETENTION_DAYS": "0",
            "PYTHONUTF8": "1",
            "PYTHONDONTWRITEBYTECODE": "1",
        }
    )
    return env


def _http_get(url: str, *, timeout: float, headers: dict[str, str] | None = None) -> tuple[int, bytes]:
    req = urllib.request.Request(url, headers=headers or {}, method="GET")
    with _NO_PROXY_OPENER.open(req, timeout=timeout) as resp:
        return int(resp.status), resp.read()


def _http_json(url: str, *, timeout: float, headers: dict[str, str] | None = None) -> dict[str, Any]:
    status, body = _http_get(url, timeout=timeout, headers=headers)
    if status != 200:
        raise BenchError(f"预检请求失败: HTTP {status} {url}")
    try:
        payload = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise BenchError(f"预检响应不是合法 JSON: {url}") from exc
    if not isinstance(payload, dict):
        raise BenchError(f"预检响应不是 JSON object: {url}")
    return payload


def _preflight(base_url: str, *, expected_rows: int, timeout: float, headers: dict[str, str]) -> tuple[dict[str, Any], list[str], dict[str, Any]]:
    health = _http_json(f"{base_url}/health", timeout=timeout, headers=headers)
    listing = _http_json(f"{base_url}/v1/articles?limit=1&offset=0", timeout=timeout, headers=headers)
    meta_obj = listing.get("meta")
    meta: dict[str, Any] = meta_obj if isinstance(meta_obj, dict) else {}
    total = meta.get("total")
    if not isinstance(total, int):
        raise BenchError("预检无法读取 /v1/articles 的 meta.total，拒绝基准")
    if total != expected_rows:
        raise BenchError(
            f"目标实例文章总数 {total} != 期望 {expected_rows}；拒绝在非预期/生产数据集上运行基准"
        )
    discover_url = f"{base_url}/v1/articles?limit=50&offset=0&sort=published_desc"
    discovered = _http_json(discover_url, timeout=timeout, headers=headers)
    data = discovered.get("data")
    ids: list[str] = []
    if isinstance(data, list):
        for item in data:
            if isinstance(item, dict) and isinstance(item.get("article_id"), str) and item["article_id"]:
                ids.append(item["article_id"])
    if not ids:
        raise BenchError("预检无法发现可用的 article_id，拒绝基准")
    return health, ids, {"total": total, "discovered_ids": len(ids), "meta": meta}


def _wait_health(base_url: str, *, timeout_s: float, proc: subprocess.Popen[bytes] | None = None) -> None:
    deadline = time.monotonic() + timeout_s
    last_error = ""
    while time.monotonic() < deadline:
        if proc is not None and proc.poll() is not None:
            raise BenchError(f"隔离服务启动失败，退出码 {proc.returncode}")
        try:
            status, _ = _http_get(f"{base_url}/health", timeout=1.0)
            if status == 200:
                return
            last_error = f"HTTP {status}"
        except Exception as exc:  # 启动期连接拒绝/超时都继续等待
            last_error = type(exc).__name__
        time.sleep(0.2)
    raise BenchError(f"等待隔离服务 /health 超时（最后错误: {last_error}）")


def _port_available(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


def _allocate_counts(total: int) -> dict[str, int]:
    if total < 0:
        raise BenchError("requests-total 不能为负")
    raw = [(name, total * weight / SCENARIO_WEIGHTS_TOTAL) for name, weight in SCENARIO_SPECS]
    counts = {name: int(value) for name, value in raw}
    remainder = total - sum(counts.values())
    ranked = sorted(
        range(len(raw)),
        key=lambda i: (-(raw[i][1] - int(raw[i][1])), i),
    )
    for i in ranked[:remainder]:
        counts[raw[i][0]] += 1
    return counts


def _url_for_scenario(
    base_url: str,
    name: str,
    *,
    rng: random.Random,
    rows: int,
    article_ids: list[str],
) -> str:
    if name == "list_default":
        offsets = [o for o in LIST_OFFSETS if o < max(rows, 1)] or [0]
        offset = rng.choice(offsets)
        return f"{base_url}/v1/articles?limit=20&offset={offset}"
    if name == "list_page10":
        return f"{base_url}/v1/articles?limit=20&offset=180&sort=published_desc"
    if name == "filter_category":
        return f"{base_url}/v1/articles?category=project_application&published_from=2026-07-01&limit=20&offset=0"
    if name == "filter_source_time":
        return (
            f"{base_url}/v1/articles?source=perf-src-001&published_from=2026-07-01"
            "&published_to=2026-12-01&limit=20&offset=0"
        )
    if name == "sort_value":
        return f"{base_url}/v1/articles?sort=value_score_desc&limit=20&offset=0"
    if name == "detail":
        article_id = rng.choice(article_ids)
        return f"{base_url}/v1/articles/{urllib.parse.quote(article_id, safe='')}"
    if name == "search_keyword":
        query = rng.choice(SEARCH_QUERIES)
        return f"{base_url}/v1/search?{urllib.parse.urlencode({'q': query, 'mode': 'keyword', 'per_category': 20})}"
    raise BenchError(f"未知场景 {name}")


def build_schedule(
    base_url: str,
    *,
    rows: int,
    article_ids: list[str],
    requests_total: int,
    warmup: int,
    seed: int,
) -> tuple[list[tuple[str, str]], list[tuple[str, str]]]:
    counts = _allocate_counts(requests_total)
    rng_urls = random.Random(seed + 101)
    pools: dict[str, list[str]] = {
        name: [
            _url_for_scenario(base_url, name, rng=rng_urls, rows=rows, article_ids=article_ids)
            for _ in range(count)
        ]
        for name, count in counts.items()
    }
    schedule_names: list[str] = []
    for name, count in counts.items():
        schedule_names.extend([name] * count)
    rng_order = random.Random(seed + 202)
    rng_order.shuffle(schedule_names)
    cursors = {name: 0 for name in counts}
    schedule: list[tuple[str, str]] = []
    for name in schedule_names:
        schedule.append((name, pools[name][cursors[name]]))
        cursors[name] += 1
    warmup_rng = random.Random(seed + 303)
    warmup_names = [SCENARIO_SPECS[i % len(SCENARIO_SPECS)][0] for i in range(warmup)]
    warmup_plan = [
        (name, _url_for_scenario(base_url, name, rng=warmup_rng, rows=rows, article_ids=article_ids))
        for name in warmup_names
    ]
    return warmup_plan, schedule


def _run_plan(
    plan: list[tuple[str, str]],
    *,
    concurrency: int,
    timeout: float,
    headers: dict[str, str],
) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = [{} for _ in plan]
    if not plan:
        return entries

    def _one(idx: int, scenario: str, url: str) -> tuple[int, dict[str, Any]]:
        t0 = time.perf_counter()
        ok = False
        status: Any
        error = ""
        try:
            code, _ = _http_get(url, timeout=timeout, headers=headers)
            status = code
            ok = 200 <= code < 300
            if not ok:
                error = f"http_{code}"
        except urllib.error.HTTPError as exc:
            status = exc.code
            error = f"http_{exc.code}"
        except Exception as exc:  # 连接拒绝/超时等
            status = type(exc).__name__
            error = type(exc).__name__
        ms = (time.perf_counter() - t0) * 1000.0
        return idx, {"scenario": scenario, "ms": ms, "ok": ok, "status": status, "error": error}

    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, concurrency)) as pool:
        futures = [pool.submit(_one, i, name, url) for i, (name, url) in enumerate(plan)]
        for fut in concurrent.futures.as_completed(futures):
            idx, entry = fut.result()
            entries[idx] = entry
    return entries


def percentile(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return float(ordered[0])
    rank = (len(ordered) - 1) * (pct / 100.0)
    lower = int(rank // 1)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = rank - lower
    return float(ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction)


def summarize_entries(entries: list[dict[str, Any]]) -> dict[str, Any]:
    count = len(entries)
    if count == 0:
        return {
            "requests": 0,
            "success": 0,
            "errors": 0,
            "error_rate": 0.0,
            "mean_ms": None,
            "p50_ms": None,
            "p95_ms": None,
            "p99_ms": None,
            "max_ms": None,
            "status_counts": {},
        }
    latencies = [float(e["ms"]) for e in entries if e.get("ok")]
    success = sum(1 for e in entries if e.get("ok"))
    status_counts: dict[str, int] = {}
    for e in entries:
        key = str(e.get("status"))
        status_counts[key] = status_counts.get(key, 0) + 1
    return {
        "requests": count,
        "success": success,
        "errors": count - success,
        "error_rate": round((count - success) / count, 6),
        "mean_ms": round(sum(latencies) / len(latencies), 3) if latencies else None,
        "p50_ms": _round_or_none(percentile(latencies, 50)),
        "p95_ms": _round_or_none(percentile(latencies, 95)),
        "p99_ms": _round_or_none(percentile(latencies, 99)),
        "max_ms": round(max(latencies), 3) if latencies else None,
        "status_counts": dict(sorted(status_counts.items())),
    }


def _round_or_none(value: float | None) -> float | None:
    return round(value, 3) if value is not None else None


def _memory_bytes() -> int | None:
    if sys.platform == "win32":
        try:
            import ctypes

            class _MemoryStatusEx(ctypes.Structure):
                _fields_ = [
                    ("dwLength", ctypes.c_ulong),
                    ("dwMemoryLoad", ctypes.c_ulong),
                    ("ullTotalPhys", ctypes.c_ulonglong),
                    ("ullAvailPhys", ctypes.c_ulonglong),
                    ("ullTotalPageFile", ctypes.c_ulonglong),
                    ("ullAvailPageFile", ctypes.c_ulonglong),
                    ("ullTotalVirtual", ctypes.c_ulonglong),
                    ("ullAvailVirtual", ctypes.c_ulonglong),
                    ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
                ]

            status = _MemoryStatusEx()
            status.dwLength = ctypes.sizeof(status)
            if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):  # type: ignore[attr-defined]
                return int(status.ullTotalPhys)
        except Exception:
            return None
        return None
    try:
        page_size = os.sysconf("SC_PAGE_SIZE")
        pages = os.sysconf("SC_PHYS_PAGES")
        if page_size > 0 and pages > 0:
            return int(page_size * pages)
    except (AttributeError, ValueError, OSError):
        pass
    return None


def machine_info() -> dict[str, Any]:
    return {
        "platform": platform.platform(),
        "system": platform.system(),
        "release": platform.release(),
        "machine": platform.machine(),
        "processor": platform.processor(),
        "python_version": platform.python_version(),
        "cpu_count": os.cpu_count(),
        "memory_bytes": _memory_bytes(),
        "sqlite_version": sqlite3.sqlite_version,
    }


def _render_report_md(report: dict[str, Any]) -> str:
    iso = report.get("isolation", {})
    cfg = report.get("config", {})
    machine = report.get("machine", {})
    sqlite_schema = report.get("sqlite_schema")
    lines = [
        "# API 隔离基准报告",
        "",
        f"- 生成时间: {report.get('generated_at')}",
        f"- 模式: {iso.get('mode')}；base_url: {iso.get('base_url')}；回环: {iso.get('loopback')}",
        f"- 数据量: {iso.get('verified_rows')} 行（期望 {iso.get('expected_rows')}）；seed: {iso.get('dataset_seed')}；digest: {iso.get('dataset_digest')}",
        f"- 隔离校验: preflight_verified={iso.get('preflight_verified')}；llm_calls_allowed={iso.get('llm_calls_allowed')}",
        "",
        "## 固定配置",
        "",
        "| 项 | 值 |",
        "| --- | --- |",
        f"| warmup | {cfg.get('warmup')} |",
        f"| concurrency | {cfg.get('concurrency')} |",
        f"| requests_total | {cfg.get('requests_total')} |",
        f"| timeout_s | {cfg.get('timeout_s')} |",
        f"| seed | {cfg.get('seed')} |",
        f"| request_distribution | {json.dumps(cfg.get('request_counts'), ensure_ascii=False)} |",
        "",
        "## 机器信息",
        "",
        "| 项 | 值 |",
        "| --- | --- |",
    ]
    if isinstance(sqlite_schema, dict):
        lines.insert(
            5,
            f"- SQLite schema: user_version={sqlite_schema.get('user_version')}；"
            f"tables={len(sqlite_schema.get('tables', []))}；"
            f"indexes={len(sqlite_schema.get('indexes', []))}；"
            f"sqlite_version={sqlite_schema.get('sqlite_version')}",
        )
    else:
        lines.insert(5, "- SQLite schema: 未直接读取（external 模式）")
    for key in ("platform", "python_version", "cpu_count", "memory_bytes", "sqlite_version", "processor"):
        lines.append(f"| {key} | {machine.get(key)} |")
    lines += [
        "",
        "## 总体结果",
        "",
        "| 范围 | requests | success | errors | error_rate | mean_ms | p50_ms | p95_ms | p99_ms | max_ms |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]

    def _row(name: str, stats: dict[str, Any]) -> str:
        return "| " + " | ".join(
            [
                name,
                str(stats.get("requests")),
                str(stats.get("success")),
                str(stats.get("errors")),
                str(stats.get("error_rate")),
                str(stats.get("mean_ms")),
                str(stats.get("p50_ms")),
                str(stats.get("p95_ms")),
                str(stats.get("p99_ms")),
                str(stats.get("max_ms")),
            ]
        ) + " |"

    lines.append(_row("overall", report.get("overall", {})))
    lines.append("")
    warm = report.get("warmup", {})
    lines.append(
        f"warmup: {warm.get('stats', {}).get('requests')} 请求，"
        f"错误 {warm.get('stats', {}).get('errors')}，p50={warm.get('stats', {}).get('p50_ms')}ms，"
        f"p95={warm.get('stats', {}).get('p95_ms')}ms"
    )
    lines += [
        "",
        "## 分场景结果",
        "",
        "| 场景 | requests | success | error_rate | mean_ms | p50_ms | p95_ms | p99_ms | status_counts |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for name, stats in report.get("scenarios", {}).items():
        lines.append(
            "| "
            + " | ".join(
                [
                    name,
                    str(stats.get("requests")),
                    str(stats.get("success")),
                    str(stats.get("error_rate")),
                    str(stats.get("mean_ms")),
                    str(stats.get("p50_ms")),
                    str(stats.get("p95_ms")),
                    str(stats.get("p99_ms")),
                    json.dumps(stats.get("status_counts"), ensure_ascii=False),
                ]
            )
            + " |"
        )
    lines += [
        "",
        "> 指标仅反映本地隔离环境；失败请求不计入延迟分位数（见 error_rate）。",
        "> 规范门限值待 WP0 原页校对/业务批准，本报告不内置通过判定。",
        "",
    ]
    return "\n".join(lines)


def _execute_plan(
    base_url: str,
    *,
    rows: int,
    concurrency: int,
    warmup: int,
    requests_total: int,
    timeout: float,
    seed: int,
    headers: dict[str, str],
) -> tuple[dict[str, Any], dict[str, Any]]:
    _, article_ids, preflight = _preflight(base_url, expected_rows=rows, timeout=timeout, headers=headers)
    warmup_plan, schedule = build_schedule(
        base_url,
        rows=rows,
        article_ids=article_ids,
        requests_total=requests_total,
        warmup=warmup,
        seed=seed,
    )
    warmup_entries = _run_plan(
        warmup_plan,
        concurrency=min(max(1, concurrency), 10),
        timeout=timeout,
        headers=headers,
    )
    started = time.perf_counter()
    entries = _run_plan(schedule, concurrency=concurrency, timeout=timeout, headers=headers)
    duration_s = time.perf_counter() - started
    overall = summarize_entries(entries)
    scenarios: dict[str, Any] = {}
    for name, _ in SCENARIO_SPECS:
        subset = [e for e in entries if e.get("scenario") == name]
        scenarios[name] = summarize_entries(subset)
    counts = _allocate_counts(requests_total)
    result = {
        "ok": True,
        "requests": overall["requests"],
        "success": overall["success"],
        "errors": overall["errors"],
        "duration_s": round(duration_s, 3),
        "requests_per_second": round(overall["requests"] / duration_s, 3) if duration_s > 0 else None,
        "preflight": {"total": preflight["total"], "discovered_ids": preflight["discovered_ids"]},
        "warmup": {"requests": len(warmup_entries), "stats": summarize_entries(warmup_entries)},
        "overall": overall,
        "scenarios": scenarios,
        "request_counts": counts,
    }
    return result, {"headers_present": bool(headers), "health": True}


def run_external(
    base_url: str,
    *,
    rows: int = DEFAULT_ROWS,
    concurrency: int = DEFAULT_CONCURRENCY,
    warmup: int = DEFAULT_WARMUP,
    requests_total: int = DEFAULT_REQUESTS_TOTAL,
    timeout: float = DEFAULT_TIMEOUT,
    seed: int = DEFAULT_SEED,
    api_key_env: str = "",
) -> dict[str, Any]:
    if rows < 1 or concurrency < 1 or warmup < 0 or requests_total < 0:
        raise BenchError("rows/concurrency 必须为正，warmup/requests-total 不能为负")
    base_url = validate_base_url(base_url)
    headers: dict[str, str] = {}
    auth_mode = "none"
    if api_key_env:
        key = os.environ.get(api_key_env, "")
        if not key:
            raise BenchError(f"环境变量 {api_key_env} 为空，拒绝发送空鉴权头")
        headers["X-API-Key"] = key
        auth_mode = "env_header"
    _wait_health(base_url, timeout_s=10.0)
    execution, extra = _execute_plan(
        base_url,
        rows=rows,
        concurrency=concurrency,
        warmup=warmup,
        requests_total=requests_total,
        timeout=timeout,
        seed=seed,
        headers=headers,
    )
    parsed = urllib.parse.urlsplit(base_url)
    report: dict[str, Any] = {
        "schema_version": "bench-1",
        "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "machine": machine_info(),
        "isolation": {
            "mode": "external",
            "base_url": base_url,
            "loopback": True,
            "port": parsed.port,
            "expected_rows": rows,
            "verified_rows": execution["preflight"]["total"],
            "preflight_verified": True,
            "dataset_seed": None,
            "dataset_digest": None,
            "llm_calls_allowed": False,
            "auth_mode": auth_mode,
            "api_key_env": api_key_env or None,
            "headers_present": extra["headers_present"],
        },
        "sqlite_schema": None,
        "sqlite_schema_note": "external 模式不直接读取目标数据库 schema；仅 self_hosted 记录",
        "config": {
            "warmup": warmup,
            "warmup_concurrency": min(max(1, concurrency), 10),
            "concurrency": concurrency,
            "requests_total": requests_total,
            "timeout_s": timeout,
            "seed": seed,
            "request_counts": execution["request_counts"],
            "scenario_weights_total": SCENARIO_WEIGHTS_TOTAL,
        },
        "warmup": execution["warmup"],
        "overall": execution["overall"],
        "scenarios": execution["scenarios"],
        "duration_s": execution["duration_s"],
        "requests_per_second": execution["requests_per_second"],
        "preflight": execution["preflight"],
    }
    return report


def run_self_hosted(
    *,
    port: int = DEFAULT_PORT,
    rows: int = DEFAULT_ROWS,
    concurrency: int = DEFAULT_CONCURRENCY,
    warmup: int = DEFAULT_WARMUP,
    requests_total: int = DEFAULT_REQUESTS_TOTAL,
    timeout: float = DEFAULT_TIMEOUT,
    seed: int = DEFAULT_SEED,
    api_key_env: str = "",
) -> dict[str, Any]:
    if rows < 1 or concurrency < 1 or warmup < 0 or requests_total < 0:
        raise BenchError("rows/concurrency 必须为正，warmup/requests-total 不能为负")
    if api_key_env:
        raise BenchError("自托管模式不读取 API key 环境变量（本地服务自动禁用鉴权）")
    if not (PORT_MIN <= port <= PORT_MAX) or port in PRODUCTION_PORTS:
        raise BenchError(f"自托管端口必须在 {PORT_MIN}-{PORT_MAX} 且不能是生产端口")
    if not _port_available(port):
        raise BenchError(f"端口 {port} 已被占用，请指定其他隔离端口（18000-29999）")
    base_url = validate_base_url(f"http://127.0.0.1:{port}")
    with tempfile.TemporaryDirectory(prefix="insight-bench-") as tmp:
        tmp_path = Path(tmp)
        data_dir = tmp_path / "data"
        data_dir.mkdir(parents=True, exist_ok=True)
        meta = generate_perf_dataset.generate_dataset(data_dir, seed=seed, count=rows, force=True)
        server_log = tmp_path / "server.log"
        env = _sanitized_env(data_dir)
        cmd = [
            sys.executable, "-m", "uvicorn", "app.main:app",
            "--host", "127.0.0.1", "--port", str(port), "--log-level", "warning",
        ]
        with server_log.open("wb") as log_fh:
            proc = subprocess.Popen(
                cmd,
                cwd=str(_ROOT),
                env=env,
                stdout=log_fh,
                stderr=subprocess.STDOUT,
            )
            try:
                try:
                    _wait_health(base_url, timeout_s=45.0, proc=proc)
                except BenchError as exc:
                    raise BenchError(f"{exc}；服务日志尾部: {_tail_log(server_log)}") from exc
                execution, extra = _execute_plan(
                    base_url,
                    rows=rows,
                    concurrency=concurrency,
                    warmup=warmup,
                    requests_total=requests_total,
                    timeout=timeout,
                    seed=seed,
                    headers={},
                )
            finally:
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        try:
                            proc.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            pass
    report: dict[str, Any] = {
        "schema_version": "bench-1",
        "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "machine": machine_info(),
        "isolation": {
            "mode": "self_hosted",
            "base_url": base_url,
            "loopback": True,
            "port": port,
            "expected_rows": rows,
            "verified_rows": execution["preflight"]["total"],
            "preflight_verified": True,
            "dataset_seed": seed,
            "dataset_digest": meta.get("database_digest"),
            "llm_calls_allowed": False,
            "auth_mode": "none",
            "api_key_env": None,
            "headers_present": extra["headers_present"],
            "data_dir_isolated_temp": True,
            "tmp_data_dir": True,
        },
        "sqlite_schema": meta.get("sqlite_schema"),
        "sqlite_schema_note": "来自隔离临时目录生成的数据集（PRAGMA user_version / sqlite_master）",
        "config": {
            "warmup": warmup,
            "warmup_concurrency": min(max(1, concurrency), 10),
            "concurrency": concurrency,
            "requests_total": requests_total,
            "timeout_s": timeout,
            "seed": seed,
            "request_counts": execution["request_counts"],
            "scenario_weights_total": SCENARIO_WEIGHTS_TOTAL,
        },
        "warmup": execution["warmup"],
        "overall": execution["overall"],
        "scenarios": execution["scenarios"],
        "duration_s": execution["duration_s"],
        "requests_per_second": execution["requests_per_second"],
        "preflight": execution["preflight"],
    }
    return report


def _tail_log(path: Path, limit: int = 500) -> str:
    try:
        data = path.read_bytes()[-limit:]
        return data.decode("utf-8", errors="replace").replace("\n", " ")[:limit]
    except OSError:
        return "(无法读取日志)"


def write_reports(report: dict[str, Any], out_dir: Path, name: str) -> tuple[Path, Path]:
    name = _validate_report_name(name)
    target = _guard_output_dir(out_dir)
    target.mkdir(parents=True, exist_ok=True)
    json_path = (target / f"{name}.json").resolve()
    md_path = (target / f"{name}.md").resolve()
    for path in (json_path, md_path):
        try:
            common = os.path.commonpath([str(target), str(path)])
        except ValueError as exc:
            raise BenchError(f"报告路径不在 out-dir 内: {path}") from exc
        if common != str(target) or path.parent != target:
            raise BenchError(f"报告路径越出 out-dir：{path}（out-dir={target}）")
    json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    md_path.write_text(_render_report_md(report), encoding="utf-8")
    return json_path, md_path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="本地隔离 API 基准（JSON+Markdown）")
    parser.add_argument("--base-url", default="", help="已有隔离实例地址（回环 + 18000-29999）；省略则自托管")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="自托管回环端口（默认 28021）")
    parser.add_argument("--rows", type=int, default=DEFAULT_ROWS, help="期望/生成的数据量（默认 5000）")
    parser.add_argument("--concurrency", type=int, default=DEFAULT_CONCURRENCY)
    parser.add_argument("--warmup", type=int, default=DEFAULT_WARMUP)
    parser.add_argument("--requests-total", type=int, default=DEFAULT_REQUESTS_TOTAL)
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT)
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--api-key-env", default="", help="外部模式：从该环境变量读取 X-API-Key；值不会写入报告")
    parser.add_argument("--out-dir", default=str(DEFAULT_OUT_DIR))
    parser.add_argument("--name", default=DEFAULT_NAME)
    args = parser.parse_args(argv)
    try:
        _validate_report_name(args.name)
        if args.base_url:
            report = run_external(
                args.base_url,
                rows=args.rows,
                concurrency=args.concurrency,
                warmup=args.warmup,
                requests_total=args.requests_total,
                timeout=args.timeout,
                seed=args.seed,
                api_key_env=args.api_key_env,
            )
        else:
            report = run_self_hosted(
                port=args.port,
                rows=args.rows,
                concurrency=args.concurrency,
                warmup=args.warmup,
                requests_total=args.requests_total,
                timeout=args.timeout,
                seed=args.seed,
                api_key_env=args.api_key_env,
            )
        json_path, md_path = write_reports(report, Path(args.out_dir), args.name)
    except (BenchError, generate_perf_dataset.PerfDatasetError, OSError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    print(
        json.dumps(
            {
                "json": str(json_path),
                "md": str(md_path),
                "requests": report["overall"]["requests"],
                "errors": report["overall"]["errors"],
                "p50_ms": report["overall"]["p50_ms"],
                "p95_ms": report["overall"]["p95_ms"],
                "p99_ms": report["overall"]["p99_ms"],
            },
            ensure_ascii=False,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
