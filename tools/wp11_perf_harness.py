#!/usr/bin/env python3
r"""WP11 隔离 HTTP 性能/稳定性/抽取队列 harness（仅回环、临时数据、无真实 LLM/外网）。

模式:
  smoke  : 最短隔离校验（鉴权/登录/列表/详情/检索/新闻接口）
  http   : 5000 条磁盘/WAL 上 20 并发短基准（登录/详情/全文检索/列表/新闻 + 混合）
  soak   : 20 并发公告列表持续 N 秒（默认 1800）
  mixed  : 20 并发混合场景持续 N 秒（默认 7200），30s 资源/延迟分位趋势
  queue  : fake LLM + stage worker 抽取队列 100 条（默认并发 4/1 两组）

安全:
  - 仅使用 127.0.0.1 与 18000-29999 端口（排除生产端口），绝不连接生产服务；
  - DATA_DIR/DB/配置均为 E:\news\.local\wp11\perf 下临时副本，不读写生产数据；
  - 子进程环境清除代理/LLM/NEWS/INSIGHT 密钥等，仅注入随机临时 key 与假用户；
  - 报告不包含口令、token、API key、正文；只输出聚合指标与结构校验结果；
  - 不调用真实付费 LLM/embedding；queue 模式使用本机 loopback fake OpenAI 兼容服务。
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import http.client
import http.server
import json
import os
import platform
import random
import re
import secrets
import shutil
import socket
import socketserver
import sqlite3
import string
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import urllib.parse
from collections.abc import Callable
from pathlib import Path
from typing import Any

TOOLS_DIR = Path(__file__).resolve().parent
INSIGHT_ROOT = TOOLS_DIR.parent
NEWS_ROOT = Path(r"E:\news")
INSIGHT_PY = INSIGHT_ROOT / ".venv" / "Scripts" / "python.exe"
NEWS_PY = NEWS_ROOT / ".venv" / "Scripts" / "python.exe"
PERF_ROOT = Path(r"E:\news\.local\wp11\perf")

if str(INSIGHT_ROOT) not in sys.path:
    sys.path.insert(0, str(INSIGHT_ROOT))

for _stream in (sys.stdout, sys.stderr):
    _reconfigure = getattr(_stream, "reconfigure", None)
    if callable(_reconfigure):
        try:
            _reconfigure(encoding="utf-8")
        except Exception:
            pass

PROTECTED_ROOTS = [
    (NEWS_ROOT / "data").resolve(),
    (NEWS_ROOT / "data_live").resolve(),
    (NEWS_ROOT / "backups").resolve(),
    (INSIGHT_ROOT / "data").resolve(),
    (INSIGHT_ROOT / "data_live").resolve(),
    (INSIGHT_ROOT / "backups").resolve(),
    Path(r"E:\newsdocker").resolve(),
]
PORT_MIN = 18000
PORT_MAX = 29999
PRODUCTION_PORTS = {80, 443, 8000, 8020, 9080, 9443, 28000, 28020, 3306, 5432}
CREATE_NO_WINDOW = 0x08000000 if sys.platform == "win32" else 0
LIST_OFFSETS = (0, 0, 0, 20, 100, 200, 500, 1000, 2000, 3000)
SEARCH_QUERIES = ("申报", "补贴", "人工智能", "专精特新", "示例")
MIX_WEIGHTS = {
    "insight_list": 26,
    "insight_detail": 14,
    "insight_search": 14,
    "insight_filter": 5,
    "insight_login": 1,
    "news_list": 14,
    "news_detail": 10,
    "news_search": 10,
    "news_filter": 6,
}


def now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")


def guard_out_dir(path: Path) -> Path:
    resolved = path.resolve()
    for root in PROTECTED_ROOTS:
        if resolved == root or root in resolved.parents:
            raise ValueError(f"refusing protected path: {resolved}")
    perf = PERF_ROOT.resolve()
    allowed = resolved == perf or perf in resolved.parents
    if not allowed:
        tmp = Path(tempfile.gettempdir()).resolve()
        allowed = resolved == tmp or tmp in resolved.parents
    if not allowed:
        raise ValueError(f"output dir must be under {PERF_ROOT} or TEMP: {resolved}")
    return resolved


def guard_port(port: int) -> int:
    port = int(port)
    if port < PORT_MIN or port > PORT_MAX:
        raise ValueError(f"port {port} not in loopback range {PORT_MIN}-{PORT_MAX}")
    if port in PRODUCTION_PORTS:
        raise ValueError(f"refusing production port {port}")
    return port


def port_available(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


def require_port_free(port: int) -> None:
    guard_port(port)
    if not port_available(port):
        raise RuntimeError(f"port {port} is already in use")


_SENSITIVE_MARKERS = (
    "PROXY", "API_KEY", "APIKEY", "PASSWORD", "PASSWD", "SECRET", "TOKEN",
    "CREDENTIAL", "PRIVATE_KEY", "ACCESS_KEY", "AUTHORIZATION", "AUTH", "COOKIE",
)
_EXPLICIT_DROP_PREFIXES = ("NEWS_", "INSIGHT_", "LLM_", "STAGE_", "SEARCH_", "EMBEDDING_", "LOCAL_", "EXTRACTION_", "FIXTURES_", "VALUE_", "CLASSIFY_", "RELEVANCE_", "TAGS_", "ANALYZE_")
_EXPLICIT_DROP_KEYS = {"DATA_DIR"}


def sanitized_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env: dict[str, str] = {}
    for key, value in os.environ.items():
        upper = key.upper()
        if upper in _EXPLICIT_DROP_KEYS:
            continue
        if upper.startswith(_EXPLICIT_DROP_PREFIXES):
            continue
        if any(marker in upper for marker in _SENSITIVE_MARKERS):
            continue
        env[key] = value
    env.update({
        "PYTHONUTF8": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONUNBUFFERED": "1",
    })
    if extra:
        env.update(extra)
    return env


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


def stats_from_values(values: list[float], *, errors: int = 0, status_counts: dict[str, int] | None = None) -> dict[str, Any]:
    total = len(values) + errors
    ordered = sorted(values)
    mean = sum(values) / len(values) if values else None
    return {
        "requests": total,
        "success": len(values),
        "errors": errors,
        "error_rate": round(errors / total, 6) if total else 0.0,
        "mean_ms": round(mean, 4) if mean is not None else None,
        "p50_ms": round(pctf(values, 50), 4) if values else None,
        "p95_ms": round(pctf(values, 95), 4) if values else None,
        "p99_ms": round(pctf(values, 99), 4) if values else None,
        "min_ms": round(ordered[0], 4) if ordered else None,
        "max_ms": round(ordered[-1], 4) if ordered else None,
        "status_counts": dict(sorted((status_counts or {}).items())),
    }


def machine_info() -> dict[str, Any]:
    try:
        cpu = subprocess.run(
            ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command",
             "(Get-CimInstance Win32_Processor | Select-Object -First 1 -ExpandProperty Name)"],
            capture_output=True, text=True, timeout=10, creationflags=CREATE_NO_WINDOW,
        ).stdout.strip()
    except Exception:
        cpu = platform.processor()
    return {
        "platform": platform.platform(),
        "system": platform.system(),
        "release": platform.release(),
        "processor": cpu,
        "python_version": platform.python_version(),
        "cpu_count": os.cpu_count(),
        "sqlite_version": sqlite3.sqlite_version,
    }


def copy_sqlite(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    for suffix in ("", "-wal", "-shm"):
        p = Path(str(dst) + suffix)
        if p.exists():
            p.unlink()
    source = sqlite3.connect(f"file:{src.as_posix()}?mode=ro", uri=True)
    target = sqlite3.connect(str(dst))
    try:
        source.backup(target)
    finally:
        target.close()
        source.close()


def ensure_datasets() -> dict[str, Any]:
    perf = PERF_ROOT
    news_dir = perf / "datasets" / "news"
    insight_dir = perf / "datasets" / "insight"
    news_db = news_dir / "news.db"
    insight_db = insight_dir / "insight.db"
    news_meta_path = news_dir / "meta.json"
    insight_meta_path = insight_dir / "dataset-meta.json"
    ok_news = False
    if news_db.exists() and news_meta_path.exists():
        try:
            meta = json.loads(news_meta_path.read_text(encoding="utf-8"))
            ok_news = int(meta.get("rows", 0)) >= 5000 and int(meta.get("seed", -1)) == 20261230
        except Exception:
            ok_news = False
    if not ok_news:
        guard_out_dir(news_dir)
        proc = subprocess.run(
            [str(NEWS_PY), str(NEWS_ROOT / "scripts" / "wp11_db_bench.py"), "--build-only",
             "--dataset-out", str(news_dir), "--rows", "5000", "--seed", "20261230", "--force"],
            cwd=str(NEWS_ROOT), env=sanitized_env(), capture_output=True, text=True, timeout=180,
            creationflags=CREATE_NO_WINDOW,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"news dataset build failed: {proc.stderr[-800:]}")
    ok_insight = False
    if insight_db.exists() and insight_meta_path.exists():
        try:
            meta = json.loads(insight_meta_path.read_text(encoding="utf-8"))
            ok_insight = int(meta.get("rows", 0)) >= 5000 and int(meta.get("seed", -1)) == 20261230
        except Exception:
            ok_insight = False
    if not ok_insight:
        guard_out_dir(insight_dir)
        proc = subprocess.run(
            [str(INSIGHT_PY), str(TOOLS_DIR / "generate_perf_dataset.py"),
             "--out-dir", str(insight_dir), "--count", "5000", "--seed", "20261230", "--force"],
            cwd=str(INSIGHT_ROOT), env=sanitized_env(), capture_output=True, text=True, timeout=300,
            creationflags=CREATE_NO_WINDOW,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"insight dataset build failed: {proc.stderr[-800:]}")
    news_meta = json.loads(news_meta_path.read_text(encoding="utf-8"))
    insight_meta = json.loads(insight_meta_path.read_text(encoding="utf-8"))
    return {"news": news_meta, "insight": insight_meta, "news_db": news_db, "insight_db": insight_db}


def create_temp_users(db_path: Path, count: int) -> tuple[list[dict[str, Any]], str]:
    from app import auth
    alphabet = string.ascii_letters + string.digits
    password = "Wp11!" + "".join(secrets.choice(alphabet) for _ in range(14)) + "aA1"
    conn = sqlite3.connect(str(db_path), timeout=30)
    # app.accounts functions expect sqlite3.Row rows
    conn.row_factory = sqlite3.Row
    users: list[dict[str, Any]] = []
    try:
        for i in range(count):
            username = f"wp11_u{i}"
            user = auth.create_user(
                conn, username=username, password=password, display_name=f"WP11 User {i}",
                department="perf", role="user", must_change_password=False,
            )
            users.append({"id": int(user["id"]), "username": username})
    finally:
        conn.close()
    return users, password


def _tail(path: Path, limit: int = 1500) -> str:
    try:
        data = path.read_bytes()[-limit:]
        return data.decode("utf-8", errors="replace").replace("\n", " ")[:limit]
    except OSError:
        return "(no log)"


def listening_pid(port: int) -> int | None:
    try:
        proc = subprocess.run(
            ["netstat", "-ano", "-p", "tcp"], capture_output=True, text=True, timeout=10,
            creationflags=CREATE_NO_WINDOW,
        )
    except Exception:
        return None
    suffix = f":{port}"
    for line in proc.stdout.splitlines():
        parts = line.split()
        if len(parts) < 5 or parts[0].upper() != "TCP":
            continue
        local, foreign = parts[1], parts[2]
        if local.endswith(suffix) and (foreign.endswith(":0") or foreign == "0.0.0.0:0"):
            try:
                return int(parts[-1])
            except ValueError:
                return None
    return None


class IsolatedServer:
    def __init__(self, name: str, cmd: list[str], cwd: Path, env: dict[str, str], port: int, log_path: Path, health_path: str):
        self.name = name
        self.cmd = cmd
        self.cwd = cwd
        self.env = env
        self.port = guard_port(port)
        self.log_path = log_path
        self.health_path = health_path
        self.proc: subprocess.Popen[bytes] | None = None
        self.pid: int | None = None
        self._log_fh: Any = None

    def start(self, timeout: float = 60.0) -> int:
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self._log_fh = self.log_path.open("wb")
        self.proc = subprocess.Popen(
            self.cmd, cwd=str(self.cwd), env=self.env, stdout=self._log_fh,
            stderr=subprocess.STDOUT, creationflags=CREATE_NO_WINDOW,
        )
        deadline = time.monotonic() + timeout
        last_error = ""
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"{self.name} exited rc={self.proc.returncode}: {_tail(self.log_path)}")
            try:
                conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=1.0)
                conn.request("GET", self.health_path)
                resp = conn.getresponse()
                resp.read()
                conn.close()
                if resp.status == 200:
                    self.pid = listening_pid(self.port) or self.proc.pid
                    return self.pid
                last_error = f"HTTP {resp.status}"
            except Exception as exc:
                last_error = type(exc).__name__
            time.sleep(0.2)
        raise RuntimeError(f"{self.name} health timeout ({last_error}): {_tail(self.log_path)}")

    def stop(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            try:
                self.proc.terminate()
                self.proc.wait(timeout=6)
            except Exception:
                try:
                    self.proc.kill()
                    self.proc.wait(timeout=3)
                except Exception:
                    pass
        pid = self.pid or listening_pid(self.port)
        if pid and sys.platform == "win32":
            try:
                subprocess.run(["taskkill", "/PID", str(pid), "/T", "/F"], capture_output=True, timeout=10,
                               creationflags=CREATE_NO_WINDOW)
            except Exception:
                pass
        if self._log_fh is not None:
            try:
                self._log_fh.close()
            except Exception:
                pass
            self._log_fh = None


def insight_env(data_dir: Path, *, api_key: str, llm_base_url: str = "", llm_api_key: str = "", llm_kill: bool = True, news_source_mode: str = "demo", extra: dict[str, str] | None = None) -> dict[str, str]:
    env = sanitized_env({
        "DATA_DIR": str(data_dir),
        "NEWS_SOURCE_MODE": news_source_mode,
        "NEWS_BASE_URL": "http://127.0.0.1:9",
        "NEWS_API_KEY": "",
        "LLM_BASE_URL": llm_base_url,
        "LLM_API_KEY": llm_api_key,
        "LLM_KILL_SWITCH": "1" if llm_kill else "0",
        "SEARCH_MODE": "keyword",
        "LOCAL_MODEL_CACHE": str(data_dir / "no_models"),
        "INSIGHT_REQUIRE_AUTH": "1",
        "INSIGHT_API_KEY": api_key,
        "RETENTION_DAYS": "0",
        "STAGE_QUEUE_MODE": "off",
        "LLM_TIMEOUT": "15",
    })
    if extra:
        env.update(extra)
    return env


def news_env(data_dir: Path, *, api_key: str) -> dict[str, str]:
    config_path = data_dir / "sources.json"
    config_path.parent.mkdir(parents=True, exist_ok=True)
    if not config_path.exists():
        config_path.write_text(json.dumps({"sources": []}) + "\n", encoding="utf-8")
    return sanitized_env({
        "NEWS_DB": str(data_dir / "news.db"),
        "NEWS_CONFIG": str(config_path),
        "NEWS_API_KEY": api_key,
        "NEWS_REQUIRE_AUTH": "1",
        "NEWS_TIMEZONE": "Asia/Shanghai",
        "NEWS_JOB_WORKERS": "1",
        "NEWS_ALLOW_PRIVATE_URLS": "0",
        "CRAWL_LOCK_FILE": str(data_dir / ".crawl.lock"),
    })


class FakeLLMServer:
    """本机 loopback OpenAI 兼容假 LLM（固定延迟、无外网、无真实模型）。"""

    UNION_RESPONSE = {
        "category": {"id": "project_application", "confidence": 0.9, "evidence": "申报"},
        "industry": {"id": "next_gen_it", "confidence": 0.8, "evidence": "人工智能"},
        "score": 80,
        "reason": "与政策相关",
        "tags": [{"id": "project_application", "confidence": 0.9, "evidence": "申报"}],
        "fields": {
            "deadline": {"value": "2026-12-31", "raw_text": "截止2026年12月31日", "confidence": 0.9},
            "program_name": {"value": "合成测试项目", "raw_text": "合成测试项目", "confidence": 0.8},
        },
        "value_score": 85,
        "category_fit": 90,
        "suggested_category": "project_application",
        "evidence": "申报",
    }

    def __init__(self, host: str = "127.0.0.1", port: int = 0, latency_ms: float = 20.0):
        guard_port(port if port else 28143)
        self.host = host
        self.latency_s = max(0.0, latency_ms / 1000.0)
        self.lock = threading.Lock()
        self.calls = 0
        self.errors = 0
        self.latencies_ms: list[float] = []
        owner = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt: str, *args: Any) -> None:
                return

            def _send_json(self, code: int, payload: dict[str, Any]) -> None:
                data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                try:
                    self.wfile.write(data)
                except Exception:
                    pass

            def do_GET(self) -> None:
                if self.path.split("?")[0] in ("/health", "/v1/models"):
                    with owner.lock:
                        calls = owner.calls
                    self._send_json(200, {"ok": True, "calls": calls})
                else:
                    self._send_json(404, {"error": "not found"})

            def do_POST(self) -> None:
                if self.path.split("?")[0] not in ("/chat/completions", "/v1/chat/completions"):
                    self._send_json(404, {"error": "not found"})
                    return
                start = time.perf_counter()
                try:
                    length = int(self.headers.get("Content-Length") or "0")
                    raw = self.rfile.read(length) if length > 0 else b"{}"
                    json.loads(raw.decode("utf-8"))  # validate JSON, never log content
                    if owner.latency_s:
                        time.sleep(owner.latency_s)
                    content = json.dumps(owner.UNION_RESPONSE, ensure_ascii=False)
                    payload = {
                        "id": "chatcmpl-wp11-fake",
                        "object": "chat.completion",
                        "model": "wp11-fake-llm",
                        "choices": [{"index": 0, "message": {"role": "assistant", "content": content}, "finish_reason": "stop"}],
                        "usage": {"prompt_tokens": 100, "completion_tokens": 80, "total_tokens": 180},
                    }
                    with owner.lock:
                        owner.calls += 1
                        owner.latencies_ms.append((time.perf_counter() - start) * 1000.0)
                    self._send_json(200, payload)
                except Exception:
                    with owner.lock:
                        owner.errors += 1
                    try:
                        self._send_json(500, {"error": "fake llm failure"})
                    except Exception:
                        pass

        class _QuietHTTPServer(http.server.ThreadingHTTPServer):
            daemon_threads = True
            def handle_error(self, request: Any, client_address: Any) -> None:
                return

        self.httpd = _QuietHTTPServer((host, port), Handler)
        self.port = int(self.httpd.server_address[1])
        self.thread = threading.Thread(target=self.httpd.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)

    def start(self) -> int:
        self.thread.start()
        return self.port

    def reset_stats(self) -> None:
        with self.lock:
            self.calls = 0
            self.errors = 0
            self.latencies_ms = []

    def stats(self) -> dict[str, Any]:
        with self.lock:
            vals = list(self.latencies_ms)
            calls = self.calls
            errors = self.errors
        return {
            "calls": calls,
            "errors": errors,
            "latency_ms_mean": round(sum(vals) / len(vals), 3) if vals else None,
            "latency_ms_p95": round(pctf(vals, 95), 3) if vals else None,
            "latency_ms_max": round(max(vals), 3) if vals else None,
        }

    def stop(self) -> None:
        try:
            self.httpd.shutdown()
            self.httpd.server_close()
            self.thread.join(timeout=3)
        except Exception:
            pass


class KeepAliveClient:
    def __init__(self, host: str, port: int, timeout: float = 15.0):
        self.host = host
        self.port = port
        self.timeout = timeout
        self._conn: http.client.HTTPConnection | None = None
        self.reconnects = 0

    def _close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None

    def request(self, method: str, path: str, *, body: Any = None, headers: dict[str, str] | None = None, timeout: float | None = None) -> tuple[int, bytes]:
        hdrs = dict(headers or {})
        raw: bytes | None = None
        if body is not None:
            if isinstance(body, (dict, list)):
                raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
                hdrs.setdefault("Content-Type", "application/json")
            elif isinstance(body, str):
                raw = body.encode("utf-8")
            else:
                raw = bytes(body)
        last_exc: Exception | None = None
        for attempt in (0, 1):
            try:
                if self._conn is None:
                    self._conn = http.client.HTTPConnection(self.host, self.port, timeout=timeout or self.timeout)
                self._conn.request(method, path, body=raw, headers=hdrs)
                resp = self._conn.getresponse()
                data = resp.read()
                status = int(resp.status)
                return status, data
            except (http.client.RemoteDisconnected, ConnectionResetError, BrokenPipeError, ConnectionAbortedError, http.client.BadStatusLine) as exc:
                last_exc = exc
                self._close()
                if attempt == 0:
                    self.reconnects += 1
                    continue
                raise
            except Exception as exc:
                last_exc = exc
                self._close()
                raise
        raise last_exc or RuntimeError("request failed")

    def close(self) -> None:
        self._close()


class StatsCollector:
    def __init__(self, ops: list[str], *, bucket_seconds: int = 30, reservoir_cap: int = 50000):
        self.lock = threading.Lock()
        self.started = time.perf_counter()
        self.bucket_seconds = int(bucket_seconds)
        self.reservoir_cap = int(reservoir_cap)
        self.rng = random.Random(20261231)
        self.ops: dict[str, dict[str, Any]] = {
            op: {"requests": 0, "success": 0, "errors": 0, "sum_ms": 0.0, "lat_n": 0, "reservoir": [], "status_counts": {}}
            for op in ops
        }
        self.total: dict[str, Any] = {"requests": 0, "success": 0, "errors": 0, "sum_ms": 0.0, "lat_n": 0, "reservoir": [], "status_counts": {}}
        self.seconds: dict[int, dict[str, Any]] = {}
        self.buckets: dict[int, dict[str, Any]] = {}
        self.in_flight = 0

    def begin(self) -> None:
        with self.lock:
            self.in_flight += 1

    def end(self) -> None:
        with self.lock:
            self.in_flight = max(0, self.in_flight - 1)

    def _update_bucket(self, bucket: dict[str, Any], ms: float, ok: bool, status: str) -> None:
        bucket["requests"] += 1
        sc = bucket.setdefault("status_counts", {})
        sc[status] = sc.get(status, 0) + 1
        if ok:
            bucket["success"] += 1
            bucket["sum_ms"] += ms
            bucket["lat_n"] += 1
            bucket["latencies"].append(ms)
        else:
            bucket["errors"] += 1

    @staticmethod
    def _reservoir_add(scope: dict[str, Any], ms: float, rng: random.Random, cap: int) -> None:
        scope["lat_n"] += 1
        res = scope["reservoir"]
        if len(res) < cap:
            res.append(ms)
        else:
            j = rng.randrange(scope["lat_n"])
            if j < cap:
                res[j] = ms

    def record(self, op: str, ms: float, ok: bool, status: Any, error: str = "") -> None:
        now = time.perf_counter() - self.started
        sec = int(now)
        b = sec // self.bucket_seconds
        st = str(status if status is not None else error or "error")
        with self.lock:
            scopes: tuple[dict[str, Any], ...] = (self.ops[op], self.total)
            for scope in scopes:
                scope["requests"] += 1
                sc: dict[str, int] = scope["status_counts"]
                sc[st] = sc.get(st, 0) + 1
                if ok:
                    scope["success"] += 1
                    scope["sum_ms"] += ms
                    self._reservoir_add(scope, ms, self.rng, self.reservoir_cap)
                else:
                    scope["errors"] += 1
            sec_b = self.seconds.get(sec)
            if sec_b is None:
                sec_b = {"requests": 0, "success": 0, "errors": 0, "sum_ms": 0.0, "lat_n": 0, "max_ms": 0.0, "latencies": [], "status_counts": {}}
                self.seconds[sec] = sec_b
            self._update_bucket(sec_b, ms, ok, st)
            if sec_b["lat_n"] and ms > sec_b["max_ms"]:
                sec_b["max_ms"] = ms
            bkt = self.buckets.get(b)
            if bkt is None:
                bkt = {"requests": 0, "success": 0, "errors": 0, "sum_ms": 0.0, "lat_n": 0, "max_ms": 0.0, "latencies": [], "status_counts": {}}
                self.buckets[b] = bkt
            self._update_bucket(bkt, ms, ok, st)
            if bkt["lat_n"] and ms > bkt["max_ms"]:
                bkt["max_ms"] = ms

    def counts(self) -> dict[str, Any]:
        with self.lock:
            t = self.total
            return {
                "requests": t["requests"], "success": t["success"], "errors": t["errors"],
                "error_rate": round(t["errors"] / t["requests"], 6) if t["requests"] else 0.0,
                "in_flight": self.in_flight,
            }

    def pop_seconds_before(self, upto_sec: int) -> list[tuple[int, dict[str, Any]]]:
        with self.lock:
            keys = [k for k in self.seconds if k <= upto_sec]
            out = []
            for k in sorted(keys):
                out.append((k, self.seconds.pop(k)))
            return out

    def pop_buckets_before(self, upto_bucket: int) -> list[tuple[int, dict[str, Any]]]:
        with self.lock:
            keys = [k for k in self.buckets if k < upto_bucket]
            out = []
            for k in sorted(keys):
                out.append((k, self.buckets.pop(k)))
            return out

    def flush_all_buckets(self) -> list[tuple[int, dict[str, Any]]]:
        with self.lock:
            keys = sorted(self.buckets)
            out = [(k, self.buckets.pop(k)) for k in keys]
            return out

    @staticmethod
    def _scope_summary(scope: dict[str, Any]) -> dict[str, Any]:
        res = scope["reservoir"]
        lat_n = scope["lat_n"]
        errors = scope["errors"]
        reqs = scope["requests"]
        return {
            "requests": reqs,
            "success": scope["success"],
            "errors": errors,
            "error_rate": round(errors / reqs, 6) if reqs else 0.0,
            "mean_ms": round(scope["sum_ms"] / lat_n, 4) if lat_n else None,
            "p50_ms": round(pctf(res, 50), 4) if res else None,
            "p95_ms": round(pctf(res, 95), 4) if res else None,
            "p99_ms": round(pctf(res, 99), 4) if res else None,
            "min_ms": round(min(res), 4) if res else None,
            "max_ms": round(max(res), 4) if res else None,
            "quantile_method": "exact" if lat_n <= len(res) else f"reservoir_sample_{len(res)}_of_{lat_n}",
            "status_counts": dict(sorted(scope.get("status_counts", {}).items())),
        }

    def summary(self) -> dict[str, Any]:
        with self.lock:
            total = self._scope_summary(self.total)
            per_op = {op: self._scope_summary(scope) for op, scope in self.ops.items()}
            unknown = [op for op in self.ops if self.ops[op]["requests"] == 0]
        total["per_op"] = per_op
        total["ops_without_traffic"] = unknown
        return total


class ResourceSampler:
    def __init__(self, services: dict[str, dict[str, Any]], db_paths: dict[str, Path], log_paths: dict[str, Any]):
        self.services = services
        self.db_paths = db_paths
        self.log_paths = log_paths
        self.prev_cpu: dict[Any, tuple[float, float]] = {}
        self.log_offsets: dict[str, int] = {}
        self.busy_log_lines: dict[str, int] = {name: 0 for name in log_paths}
        self.error_log_lines: dict[str, int] = {name: 0 for name in log_paths}
        self.started_wall = time.time()

    def _query_processes(self) -> dict[int, dict[str, Any]]:
        pids: list[int] = []
        for s in self.services.values():
            pids.extend(int(p) for p in (s.get("pids") or ([s["pid"]] if s.get("pid") else [])))
        pids = sorted(set(pids))
        if not pids:
            return {}
        ps = (
            "$out=@(); foreach($id in @(" + ",".join(str(p) for p in pids) + ")){"
            " $p=Get-Process -Id $id -ErrorAction SilentlyContinue;"
            " if($p){ $out += [pscustomobject]@{id=$id; rss=[int64]$p.WorkingSet64; private=[int64]$p.PrivateMemorySize64; cpu=[double]$p.CPU; handles=[int]$p.HandleCount; threads=[int]$p.Threads.Count} }"
            "}; $out | ConvertTo-Json -Compress -Depth 4"
        )
        try:
            proc = subprocess.run(
                ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", ps],
                capture_output=True, text=True, timeout=20, creationflags=CREATE_NO_WINDOW,
            )
            raw = proc.stdout.strip()
            if not raw:
                return {}
            payload = json.loads(raw)
        except Exception:
            return {}
        if isinstance(payload, dict):
            payload = [payload]
        out: dict[int, dict[str, Any]] = {}
        for item in payload or []:
            try:
                out[int(item["id"])] = item
            except Exception:
                continue
        return out

    def _query_netstat(self) -> dict[int, dict[str, int]]:
        try:
            proc = subprocess.run(
                ["netstat", "-ano", "-p", "tcp"], capture_output=True, text=True, timeout=10,
                creationflags=CREATE_NO_WINDOW,
            )
        except Exception:
            return {}
        rows: dict[int, dict[str, int]] = {}
        for line in proc.stdout.splitlines():
            parts = line.split()
            if len(parts) < 5 or parts[0].upper() != "TCP":
                continue
            try:
                pid = int(parts[-1])
            except ValueError:
                continue
            foreign = parts[2]
            item = rows.setdefault(pid, {"sockets": 0, "listening": 0, "established": 0})
            item["sockets"] += 1
            if foreign.endswith(":0"):
                item["listening"] += 1
            else:
                item["established"] += 1
        return rows

    def _db_sizes(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for name, path in self.db_paths.items():
            def size(p: Path) -> int:
                return p.stat().st_size if p.exists() else 0
            out[name] = {
                "db_bytes": size(path),
                "wal_bytes": size(Path(str(path) + "-wal")),
                "shm_bytes": size(Path(str(path) + "-shm")),
            }
        return out

    def _busy_probe(self, name: str, path: Path) -> dict[str, Any]:
        if not path.exists():
            return {"ok": None, "busy": None}
        start = time.perf_counter()
        conn = None
        try:
            conn = sqlite3.connect(str(path), timeout=0.05, isolation_level=None)
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("ROLLBACK")
            return {"ok": True, "busy": False, "wait_ms": round((time.perf_counter() - start) * 1000, 3)}
        except sqlite3.OperationalError as exc:
            msg = str(exc).lower()
            return {"ok": False, "busy": ("lock" in msg or "busy" in msg), "wait_ms": round((time.perf_counter() - start) * 1000, 3), "error_type": type(exc).__name__}
        except Exception as exc:
            return {"ok": False, "busy": False, "error_type": type(exc).__name__}
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    def _queue_depth(self, name: str, path: Path) -> dict[str, Any]:
        if not path.exists():
            return {}
        conn = None
        try:
            conn = sqlite3.connect(f"file:{path.as_posix()}?mode=ro", uri=True, timeout=0.5)
            tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            out: dict[str, Any] = {}
            if "analysis_stage_runs" in tables:
                out["stage_queued"] = int(conn.execute("SELECT COUNT(*) FROM analysis_stage_runs WHERE status='queued'").fetchone()[0])
                out["stage_running"] = int(conn.execute("SELECT COUNT(*) FROM analysis_stage_runs WHERE status='running'").fetchone()[0])
            if "analysis_jobs" in tables:
                out["analysis_jobs_active"] = int(conn.execute("SELECT COUNT(*) FROM analysis_jobs WHERE status IN ('queued','running')").fetchone()[0])
            if "crawl_jobs" in tables:
                out["crawl_jobs_active"] = int(conn.execute("SELECT COUNT(*) FROM crawl_jobs WHERE status IN ('queued','running')").fetchone()[0])
            return out
        except Exception:
            return {}
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    def _scan_logs(self) -> None:
        busy_re = re.compile(r"(database is locked|database table is locked|SQLITE_BUSY|attempt to write a readonly database)", re.I)
        err_re = re.compile(r"(\bERROR\b|Traceback \(most recent call last\))")
        for name, raw_paths in self.log_paths.items():
            paths = raw_paths if isinstance(raw_paths, (list, tuple)) else [raw_paths]
            for idx, path in enumerate(paths):
                if not Path(path).exists():
                    continue
                key = f"{name}#{idx}"
                try:
                    size = Path(path).stat().st_size
                    offset = self.log_offsets.get(key, 0)
                    if size < offset:
                        offset = 0
                    if size == offset:
                        self.log_offsets[key] = offset
                        continue
                    with Path(path).open("rb") as fh:
                        fh.seek(offset)
                        data = fh.read(min(size - offset, 4_000_000))
                    text = data.decode("utf-8", errors="replace")
                    self.busy_log_lines[name] = self.busy_log_lines.get(name, 0) + len(busy_re.findall(text))
                    self.error_log_lines[name] = self.error_log_lines.get(name, 0) + len(err_re.findall(text))
                    self.log_offsets[key] = offset + len(data)
                except OSError:
                    continue

    def sample(self, elapsed_s: float, *, in_flight: int, queue_db: dict[str, Path] | None = None) -> dict[str, Any]:
        wall = time.time()
        procs = self._query_processes()
        net = self._query_netstat()
        self._scan_logs()
        services_out: dict[str, Any] = {}
        for name, spec in self.services.items():
            pids = [int(p) for p in (spec.get("pids") or ([spec["pid"]] if spec.get("pid") else []))]
            port = int(spec.get("port") or 0)
            pinfos = [p for p in (procs.get(pid) for pid in pids) if p]
            ninfos = [n for n in (net.get(pid) for pid in pids) if n]
            cpu_now = sum(float(p.get("cpu", 0.0)) for p in pinfos) if pinfos else None
            cpu_pct = None
            if cpu_now is not None:
                prev = self.prev_cpu.get(name)  # type: ignore[arg-type]
                if prev is not None:
                    dt_s = wall - prev[0]
                    if dt_s > 0:
                        cpu_pct = round((cpu_now - prev[1]) / dt_s * 100.0, 3)
                self.prev_cpu[name] = (wall, cpu_now)  # type: ignore[index]
            services_out[name] = {
                "pid": pids[0] if pids else 0,
                "pids": pids,
                "workers": len(pids),
                "port": port,
                "rss_mb": round(sum(float(p.get("rss", 0)) for p in pinfos) / 1048576.0, 3) if pinfos else None,
                "private_mb": round(sum(float(p.get("private", 0)) for p in pinfos) / 1048576.0, 3) if pinfos else None,
                "cpu_total_s": cpu_now,
                "cpu_pct_one_core": cpu_pct,
                "cpu_pct_host": round(cpu_pct / max(1, os.cpu_count() or 1), 3) if cpu_pct is not None else None,
                "handles": int(sum(int(p.get("handles", 0)) for p in pinfos)) if pinfos else None,
                "threads": int(sum(int(p.get("threads", 0)) for p in pinfos)) if pinfos else None,
                "tcp_sockets_owned": int(sum(int(n.get("sockets", 0)) for n in ninfos)),
                "tcp_listening": int(sum(int(n.get("listening", 0)) for n in ninfos)),
                "tcp_established": int(sum(int(n.get("established", 0)) for n in ninfos)),
            }
        sample: dict[str, Any] = {
            "t_offset_s": round(elapsed_s, 3),
            "timestamp": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
            "bucket_index": int(elapsed_s // 30),
            "services": services_out,
            "db_sizes": self._db_sizes(),
            "sqlite_busy_probe": {name: self._busy_probe(name, path) for name, path in self.db_paths.items()},
            "sqlite_busy_log_lines": dict(self.busy_log_lines),
            "log_error_lines": dict(self.error_log_lines),
            "client_in_flight": in_flight,
            "queue_depth": {},
        }
        if queue_db:
            for name, path in queue_db.items():
                sample["queue_depth"][name] = self._queue_depth(name, path)
        else:
            for name, path in self.db_paths.items():
                sample["queue_depth"][name] = self._queue_depth(name, path)
        return sample


def _write_json_atomic(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def _build_headers_and_request(op: str, rng: random.Random, ctx: dict[str, Any]) -> tuple[str, str, str, Any, dict[str, str], Callable[[int, bytes], bool] | None]:
    insight_headers = {"Authorization": f"Bearer {ctx['tokens'][rng.randrange(len(ctx['tokens']))]}"}
    news_headers = {"X-API-Key": ctx["news_key"]}
    if op == "insight_list":
        off = rng.choice(LIST_OFFSETS)
        return "insight", "GET", f"/v1/articles?limit=20&offset={off}", None, insight_headers, None
    if op == "insight_detail":
        aid = rng.choice(ctx["insight_ids"])
        return "insight", "GET", f"/v1/articles/{urllib.parse.quote(aid, safe='')}", None, insight_headers, None
    if op == "insight_search":
        q = rng.choice(SEARCH_QUERIES)
        return "insight", "GET", f"/v1/search?q={urllib.parse.quote(q)}&mode=keyword&per_category=20", None, insight_headers, None
    if op == "insight_filter":
        return "insight", "GET", "/v1/articles?category=project_application&sort=published_desc&limit=20&offset=0", None, insight_headers, None
    if op == "insight_login":
        user = ctx["users"][rng.randrange(len(ctx["users"]))]
        body = {"username": user["username"], "password": ctx["password"]}
        def validate_login(status: int, data: bytes) -> bool:
            if status != 200:
                return False
            try:
                payload = json.loads(data.decode("utf-8"))
                return bool((payload.get("data") or {}).get("token"))
            except Exception:
                return False
        return "insight", "POST", "/v1/auth/login", body, {"Content-Type": "application/json"}, validate_login
    if op == "news_list":
        return "news", "GET", "/v1/articles?page=1&page_size=20&order=published_desc", None, news_headers, None
    if op == "news_detail":
        aid = rng.choice(ctx["news_ids"])
        return "news", "GET", f"/v1/articles/{urllib.parse.quote(aid, safe='')}", None, news_headers, None
    if op == "news_search":
        q = rng.choice(SEARCH_QUERIES)
        return "news", "GET", f"/v1/articles?q={urllib.parse.quote(q)}&page=1&page_size=20", None, news_headers, None
    if op == "news_filter":
        return "news", "GET", "/v1/articles?source=src-07&published_from=2026-03-01&published_to=2026-05-01&page=1&page_size=20", None, news_headers, None
    raise ValueError(f"unknown op {op}")


def weighted_ops(weights: dict[str, int], count: int, rng: random.Random) -> list[str]:
    names = list(weights.keys())
    w = [int(weights[n]) for n in names]
    return rng.choices(names, weights=w, k=count)


def _perform_op(clients: dict[str, KeepAliveClient], op: str, rng: random.Random, ctx: dict[str, Any], timeout: float = 15.0) -> tuple[bool, float, str, str]:
    service, method, path, body, headers, validate = _build_headers_and_request(op, rng, ctx)
    client = clients[service]
    start = time.perf_counter()
    ok = False
    status_label = "error"
    error = ""
    try:
        status, data = client.request(method, path, body=body, headers=headers, timeout=timeout)
        ms = (time.perf_counter() - start) * 1000.0
        if validate is not None:
            ok = validate(status, data)
            if not ok:
                error = "invalid_response"
        else:
            ok = 200 <= status < 300
            if not ok:
                error = f"http_{status}"
        status_label = str(status)
        if not ok and validate is not None:
            error = error or "validation_failed"
            status_label = f"{status}:invalid"
        return ok, ms, status_label, error
    except Exception as exc:
        ms = (time.perf_counter() - start) * 1000.0
        return False, ms, type(exc).__name__, type(exc).__name__


class RoundRobinProxy:
    """将 20 个 keep-alive 客户端连接轮询分发到多个本机 uvicorn worker（模拟生产 8 worker）。"""

    def __init__(self, listen_port: int, targets: list[int]):
        self.listen_port = guard_port(listen_port)
        self.targets = [(("127.0.0.1"), guard_port(p)) for p in targets]
        self._idx = 0
        self._lock = threading.Lock()
        proxy = self

        class Handler(socketserver.BaseRequestHandler):
            def handle(self) -> None:
                target = proxy.pick()
                try:
                    upstream = socket.create_connection(target, timeout=10)
                except Exception:
                    return
                def pipe(src: socket.socket, dst: socket.socket) -> None:
                    try:
                        while True:
                            chunk = src.recv(65536)
                            if not chunk:
                                break
                            dst.sendall(chunk)
                    except Exception:
                        pass
                    finally:
                        try:
                            dst.shutdown(socket.SHUT_WR)
                        except Exception:
                            pass
                t = threading.Thread(target=pipe, args=(upstream, self.request), daemon=True)
                t.start()
                pipe(self.request, upstream)
                t.join(timeout=30)
                try:
                    upstream.close()
                except Exception:
                    pass
        class Server(socketserver.ThreadingTCPServer):
            allow_reuse_address = True
            daemon_threads = True
            def handle_error(self, request: Any, client_address: Any) -> None:
                return
        self.httpd = Server(("127.0.0.1", self.listen_port), Handler)
        self.thread = threading.Thread(target=self.httpd.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)

    def pick(self) -> tuple[str, int]:
        with self._lock:
            target = self.targets[self._idx % len(self.targets)]
            self._idx += 1
            return target

    def start(self) -> int:
        self.thread.start()
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            try:
                sock = socket.create_connection(("127.0.0.1", self.listen_port), timeout=0.5)
                sock.close()
                return self.listen_port
            except OSError:
                time.sleep(0.1)
        raise RuntimeError("proxy listen timeout")

    def stop(self) -> None:
        try:
            self.httpd.shutdown()
            self.httpd.server_close()
            self.thread.join(timeout=3)
        except Exception:
            pass


class ProxyHandle:
    def __init__(self, proxy: RoundRobinProxy, log_path: Path):
        self.name = "insight-proxy"
        self.pid = os.getpid()
        self.port = proxy.listen_port
        self.log_path = log_path
        self.proxy = proxy

    def stop(self) -> None:
        self.proxy.stop()


def prepare_services(
    run_dir: Path, *, mode: str, ports: dict[str, int], datasets: dict[str, Any], user_count: int, with_news: bool = True, with_insight: bool = True, insight_workers: int = 1) -> tuple[dict[str, Any], list[IsolatedServer], dict[str, Any]]:
    data_root = run_dir / "data"
    run_dir.mkdir(parents=True, exist_ok=True)
    insight_key = os.urandom(24).hex()
    news_key = os.urandom(24).hex()
    ctx: dict[str, Any] = {"insight_api_key": insight_key, "news_key": news_key, "insight_ids": [], "news_ids": []}
    servers: list[IsolatedServer] = []
    logs_dir = run_dir / "logs"
    logs_dir.mkdir(exist_ok=True)
    if with_insight:
        data_dir = data_root / "insight"
        data_dir.mkdir(parents=True, exist_ok=True)
        copy_sqlite(datasets["insight_db"], data_dir / "insight.db")
        if user_count > 0:
            users, password = create_temp_users(data_dir / "insight.db", user_count)
            ctx["users"] = users
            ctx["password"] = password
        require_port_free(ports["insight"])
        worker_count = max(1, int(insight_workers))
        ctx["insight_workers"] = worker_count
        if worker_count > 1:
            targets: list[int] = []
            worker_pids: list[int] = []
            base_internal = 29201
            for i in range(worker_count):
                internal_port = base_internal + i
                guard_port(internal_port)
                require_port_free(internal_port)
                worker = IsolatedServer(
                    f"insight-w{i}",
                    [str(INSIGHT_PY), "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", str(internal_port), "--log-level", "warning"],
                    INSIGHT_ROOT, insight_env(data_dir, api_key=insight_key), internal_port, logs_dir / f"insight-worker-{i}.log", "/health",
                )
                worker_pids.append(worker.start(timeout=90.0))
                targets.append(internal_port)
                servers.append(worker)
            proxy = RoundRobinProxy(ports["insight"], targets)
            proxy.start()
            servers.append(ProxyHandle(proxy, logs_dir / "insight-server.log"))  # type: ignore[arg-type]
            ctx["insight_worker_pids"] = worker_pids
        else:
            server = IsolatedServer(
                "insight",
                [str(INSIGHT_PY), "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", str(ports["insight"]), "--log-level", "warning"],
                INSIGHT_ROOT, insight_env(data_dir, api_key=insight_key), ports["insight"], logs_dir / "insight-server.log", "/health",
            )
            server.start()
            servers.append(server)
        ctx["insight_port"] = ports["insight"]
        ctx["insight_data_dir"] = str(data_dir)
    if with_news:
        data_dir = data_root / "news"
        data_dir.mkdir(parents=True, exist_ok=True)
        copy_sqlite(datasets["news_db"], data_dir / "news.db")
        require_port_free(ports["news"])
        server = IsolatedServer(
            "news",
            [str(NEWS_PY), "-m", "uvicorn", "api:app", "--host", "127.0.0.1", "--port", str(ports["news"]), "--log-level", "warning"],
            NEWS_ROOT, news_env(data_dir, api_key=news_key), ports["news"], logs_dir / "news-server.log", "/v1/health",
        )
        server.start()
        servers.append(server)
        ctx["news_port"] = ports["news"]
        ctx["news_data_dir"] = str(data_dir)
    ctx["logs_dir"] = str(logs_dir)
    return ctx, servers, {"insight_api_key": insight_key, "news_key": news_key}


def preflight_discovery(ctx: dict[str, Any], datasets: dict[str, Any], *, need_news: bool, need_insight: bool) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if need_insight:
        client = KeepAliveClient("127.0.0.1", ctx["insight_port"], timeout=10)
        try:
            h = {"X-API-Key": ctx["insight_api_key"]}
            status, body = client.request("GET", "/v1/articles?limit=50&offset=0", headers=h)
            if status != 200:
                raise RuntimeError(f"insight preflight list HTTP {status}")
            payload = json.loads(body.decode("utf-8"))
            total = int((payload.get("meta") or {}).get("total") or -1)
            expected = int(datasets["insight"]["rows"])
            if total != expected:
                raise RuntimeError(f"insight preflight total {total} != expected {expected}")
            ids = [str(item.get("id") or item.get("article_id")) for item in (payload.get("data") or []) if isinstance(item, dict) and (item.get("id") or item.get("article_id"))]
            if not ids:
                raise RuntimeError("insight preflight no article ids")
            ctx["insight_ids"] = ids
            # query keyword sanity
            st, bd = client.request("GET", "/v1/search?q=" + urllib.parse.quote("补贴") + "&mode=keyword&per_category=20", headers=h)
            if st != 200:
                raise RuntimeError(f"insight preflight search HTTP {st}")
            sj = json.loads(bd.decode("utf-8"))
            if not isinstance((sj.get("data") or {}).get("groups"), list):
                raise RuntimeError("insight preflight search missing groups")
            out["insight"] = {"total": total, "discovered_ids": len(ids), "search_groups": len((sj.get("data") or {}).get("groups") or [])}
        finally:
            client.close()
    if need_news:
        client = KeepAliveClient("127.0.0.1", ctx["news_port"], timeout=10)
        try:
            h = {"X-API-Key": ctx["news_key"]}
            status, body = client.request("GET", "/v1/articles?page=1&page_size=50&order=published_desc", headers=h)
            if status != 200:
                raise RuntimeError(f"news preflight list HTTP {status}")
            payload = json.loads(body.decode("utf-8"))
            meta = payload.get("meta") or {}
            total = int(meta.get("total") or -1)
            expected_status_counts = datasets["news"].get("status_counts") or {}
            expected = int(expected_status_counts.get("ok", -1))
            if expected > 0 and total != expected:
                raise RuntimeError(f"news preflight total {total} != expected ok rows {expected}")
            ids = [str(item.get("id") or item.get("article_id")) for item in (payload.get("data") or []) if isinstance(item, dict) and (item.get("id") or item.get("article_id"))]
            if not ids:
                raise RuntimeError("news preflight no article ids")
            ctx["news_ids"] = ids
            out["news"] = {"total": total, "discovered_ids": len(ids)}
        finally:
            client.close()
    return out


def obtain_tokens(ctx: dict[str, Any]) -> list[str]:
    tokens: list[str] = []
    client = KeepAliveClient("127.0.0.1", ctx["insight_port"], timeout=20)
    try:
        for user in ctx["users"]:
            status, body = client.request("POST", "/v1/auth/login", body={"username": user["username"], "password": ctx["password"]}, headers={"Content-Type": "application/json"})
            if status != 200:
                raise RuntimeError(f"login preflight failed HTTP {status}")
            payload = json.loads(body.decode("utf-8"))
            token = str((payload.get("data") or {}).get("token") or "")
            if not token:
                raise RuntimeError("login preflight missing token")
            tokens.append(token)
    finally:
        client.close()
    return tokens


def run_correctness_checks(ctx: dict[str, Any], expected: dict[str, Any], *, need_news: bool, need_insight: bool) -> dict[str, Any]:
    results: list[dict[str, Any]] = []
    clients: dict[str, KeepAliveClient] = {}
    try:
        if need_insight:
            client = KeepAliveClient("127.0.0.1", ctx["insight_port"], timeout=5)
            clients["insight"] = client
            h = {"X-API-Key": ctx["insight_api_key"]}
            try:
                st, bd = client.request("GET", "/v1/articles?limit=20&offset=0", headers=h)
                p = json.loads(bd.decode("utf-8")) if st == 200 else {}
                ok = st == 200 and isinstance(p.get("data"), list) and len(p["data"]) == 20 and int((p.get("meta") or {}).get("total") or -1) == int(expected.get("insight", {}).get("total", -1)) and (p.get("meta") or {}).get("total") is not None
                results.append({"check": "insight_list_shape_total", "ok": bool(ok), "status": st})
            except Exception as exc:
                results.append({"check": "insight_list_shape_total", "ok": False, "error": type(exc).__name__})
            try:
                aid = ctx["insight_ids"][0]
                st, bd = client.request("GET", f"/v1/articles/{aid}", headers=h)
                p = json.loads(bd.decode("utf-8")) if st == 200 else {}
                raw_d = p.get("data")
                d: dict[str, Any] = raw_d if isinstance(raw_d, dict) else {}
                ok = st == 200 and str(d.get("article_id") or "") == aid
                results.append({"check": "insight_detail_consistency", "ok": bool(ok), "status": st})
            except Exception as exc:
                results.append({"check": "insight_detail_consistency", "ok": False, "error": type(exc).__name__})
            try:
                st, bd = client.request("GET", "/v1/search?q=" + urllib.parse.quote("补贴") + "&mode=keyword&per_category=20", headers=h)
                p = json.loads(bd.decode("utf-8")) if st == 200 else {}
                raw_data = p.get("data")
                data: dict[str, Any] = raw_data if isinstance(raw_data, dict) else {}
                ok = st == 200 and isinstance(data.get("groups"), list) and int(data.get("total") or 0) > 0
                results.append({"check": "insight_search_shape", "ok": bool(ok), "status": st})
            except Exception as exc:
                results.append({"check": "insight_search_shape", "ok": False, "error": type(exc).__name__})
        if need_news:
            client = KeepAliveClient("127.0.0.1", ctx["news_port"], timeout=5)
            clients["news"] = client
            h = {"X-API-Key": ctx["news_key"]}
            try:
                st, bd = client.request("GET", "/v1/articles?page=1&page_size=20&order=published_desc", headers=h)
                p = json.loads(bd.decode("utf-8")) if st == 200 else {}
                meta = p.get("meta") or {}
                ok = st == 200 and isinstance(p.get("data"), list) and len(p["data"]) == 20 and int(meta.get("total") or -1) == int(expected.get("news", {}).get("total", -1))
                results.append({"check": "news_list_shape_total", "ok": bool(ok), "status": st})
            except Exception as exc:
                results.append({"check": "news_list_shape_total", "ok": False, "error": type(exc).__name__})
            try:
                aid = ctx["news_ids"][0]
                st, bd = client.request("GET", f"/v1/articles/{aid}", headers=h)
                p = json.loads(bd.decode("utf-8")) if st == 200 else {}
                ok = st == 200 and str(p.get("id") or p.get("article_id") or "") == aid
                results.append({"check": "news_detail_consistency", "ok": bool(ok), "status": st})
            except Exception as exc:
                results.append({"check": "news_detail_consistency", "ok": False, "error": type(exc).__name__})
    finally:
        for c in clients.values():
            c.close()
    return {"timestamp": now_iso(), "checks": results, "all_ok": all(item["ok"] for item in results)}


def run_fixed_phase(name: str, ops: list[str], ctx: dict[str, Any], *, concurrency: int, timeout: float = 15.0, seed: int = 20261231) -> dict[str, Any]:
    if not ops:
        return stats_from_values([])
    index_lock = threading.Lock()
    next_index = [0]
    results: list[dict[str, Any]] = [None] * len(ops)  # type: ignore[list-item]
    def worker(worker_id: int) -> None:
        clients = {}
        if "insight_port" in ctx:
            clients["insight"] = KeepAliveClient("127.0.0.1", ctx["insight_port"], timeout=timeout)
        if "news_port" in ctx:
            clients["news"] = KeepAliveClient("127.0.0.1", ctx["news_port"], timeout=timeout)
        rng = random.Random(seed + worker_id * 7919)
        try:
            while True:
                with index_lock:
                    idx = next_index[0]
                    if idx >= len(ops):
                        return
                    next_index[0] += 1
                op = ops[idx]
                ok, ms, status, error = _perform_op(clients, op, rng, ctx, timeout=timeout)
                results[idx] = {"op": op, "ok": ok, "ms": ms, "status": status, "error": error}
        finally:
            for c in clients.values():
                c.close()
    threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(max(1, concurrency))]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    entries = [e for e in results if e is not None]
    by_op: dict[str, list[dict[str, Any]]] = {}
    for e in entries:
        by_op.setdefault(e["op"], []).append(e)
    def summarize(subset: list[dict[str, Any]]) -> dict[str, Any]:
        values = [float(e["ms"]) for e in subset if e["ok"]]
        status_counts: dict[str, int] = {}
        for e in subset:
            status_counts[str(e["status"])] = status_counts.get(str(e["status"]), 0) + 1
        return stats_from_values(values, errors=len(subset) - len(values), status_counts=status_counts)
    out = summarize(entries)
    out["by_op"] = {op: summarize(subset) for op, subset in sorted(by_op.items())}
    out["phase"] = name
    return out


def run_http_mode(run_dir: Path, datasets: dict[str, Any], args: argparse.Namespace) -> int:
    started_at = now_iso()
    ports = {"insight": args.insight_port, "news": args.news_port}
    ctx, servers, keys = prepare_services(run_dir, mode="http", ports=ports, datasets=datasets, user_count=max(1, args.users), insight_workers=args.insight_workers)
    try:
        preflight = preflight_discovery(ctx, datasets, need_news=True, need_insight=True)
        tokens = obtain_tokens(ctx)
        ctx["tokens"] = tokens
        # warmup (not counted)
        warm_ops = weighted_ops(MIX_WEIGHTS, 30, random.Random(42))
        warm = run_fixed_phase("warmup", warm_ops, ctx, concurrency=min(10, args.concurrency), timeout=15.0)
        phases: dict[str, Any] = {}
        phase_specs = [
            ("login_20c", ["insight_login"], args.login_requests),
            ("insight_detail_20c", ["insight_detail"], args.detail_requests),
            ("insight_search_keyword_20c", ["insight_search"], args.search_requests),
            ("insight_list_20c", ["insight_list"], args.list_requests),
            ("news_list_20c", ["news_list"], args.list_requests),
            ("news_detail_20c", ["news_detail"], args.detail_requests),
            ("news_search_keyword_20c", ["news_search"], args.search_requests),
        ]
        for name, ops, count in phase_specs:
            if count <= 0:
                continue
            # tiny per-phase warmup with 2 workers, excluded
            run_fixed_phase(name + "_warm", [ops[0]] * min(4, count), ctx, concurrency=2, timeout=15.0, seed=7)
            rng = random.Random(1001 + len(phases))
            phase_ops = [ops[0]] * count
            phase_res = run_fixed_phase(name, phase_ops, ctx, concurrency=args.concurrency, timeout=15.0, seed=rng.randrange(1_000_000))
            # per-op counts only; phase result already has by_op
            phases[name] = phase_res
        mixed_ops = weighted_ops(MIX_WEIGHTS, args.mixed_requests, random.Random(999))
        phases["mixed_20c"] = run_fixed_phase("mixed_20c", mixed_ops, ctx, concurrency=args.concurrency, timeout=15.0, seed=888)
        checks = run_correctness_checks(ctx, preflight, need_news=True, need_insight=True)
        # final server resource snapshot
        sampler = ResourceSampler(
            {s.name: {"pid": s.pid, "port": s.port} for s in servers},
            {"insight": Path(ctx["insight_data_dir"]) / "insight.db", "news": Path(ctx["news_data_dir"]) / "news.db"},
            {s.name: s.log_path for s in servers},
        )
        final_resource = sampler.sample(0.0, in_flight=0)
        report = {
            "schema_version": "wp11-http-1",
            "mode": "http",
            "started_at": started_at,
            "finished_at": now_iso(),
            "machine": machine_info(),
            "isolation": {
                "loopback_only": True,
                "ports": ports,
                "data_dirs": {"insight": ctx["insight_data_dir"], "news": ctx["news_data_dir"]},
                "data_copied_from_datasets": True,
                "production_data_touched": False,
                "llm_calls_allowed": False,
                "semantic_mode": "keyword (local model unavailable; no real embedding)",
                "auth": "insight temp user sessions + temp API key; news temp API key",
                "synthetic_users": len(ctx.get("users") or []),
                "credentials_in_report": False,
            },
            "dataset": {
                "insight": {"rows": datasets["insight"].get("rows"), "seed": datasets["insight"].get("seed"), "digest": datasets["insight"].get("database_digest")},
                "news": {"rows": datasets["news"].get("rows"), "seed": datasets["news"].get("seed"), "digest": datasets["news"].get("dataset_digest")},
            },
            "config": {
                "concurrency": args.concurrency,
                "insight_workers": args.insight_workers,
                "phase_counts": {"login": args.login_requests, "detail": args.detail_requests, "search": args.search_requests, "list": args.list_requests, "mixed": args.mixed_requests},
                "mix_weights": MIX_WEIGHTS,
                "warmup_requests": len(warm_ops),
            },
            "preflight": preflight,
            "warmup": warm,
            "phases": phases,
            "checks": checks,
            "final_resource_sample": final_resource,
        }
        _write_json_atomic(run_dir / "report.json", report)
        _write_summary_md_http(run_dir / "summary.md", report)
        print(json.dumps({"mode": "http", "run_dir": str(run_dir), "requests": sum(p["requests"] for p in phases.values()), "checks_ok": checks["all_ok"]}, ensure_ascii=False))
        return 0
    finally:
        for server in servers:
            server.stop()


def _write_summary_md_http(path: Path, report: dict[str, Any]) -> None:
    lines = ["# WP11 HTTP 短基准（20 并发）", "", f"- 生成: {report['finished_at']}", ""]
    lines += ["| 阶段 | requests | errors | error_rate | mean_ms | p50_ms | p95_ms | p99_ms |", "| --- | --- | --- | --- | --- | --- | --- | --- |"]
    for name, st in report["phases"].items():
        lines.append(f"| {name} | {st['requests']} | {st['errors']} | {st['error_rate']} | {st['mean_ms']} | {st['p50_ms']} | {st['p95_ms']} | {st['p99_ms']} |")
    lines += ["", "## policy checks", ""]
    for name, st in report["phases"].items():
        for op, opst in st.get("by_op", {}).items():
            lines.append(f"- {name}/{op}: n={opst['requests']} mean={opst['mean_ms']}ms p95={opst['p95_ms']}ms errors={opst['errors']}")
    lines.append("")
    lines.append(f"correctness: {report['checks']['all_ok']}")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def run_smoke_mode(run_dir: Path, datasets: dict[str, Any], args: argparse.Namespace) -> int:
    ports = {"insight": args.insight_port, "news": args.news_port}
    ctx, servers, keys = prepare_services(run_dir, mode="smoke", ports=ports, datasets=datasets, user_count=1)
    results: dict[str, Any] = {}
    started_at = now_iso()
    try:
        preflight = preflight_discovery(ctx, datasets, need_news=True, need_insight=True)
        tokens = obtain_tokens(ctx)
        ctx["tokens"] = tokens
        ic = KeepAliveClient("127.0.0.1", ctx["insight_port"], timeout=10)
        nc = KeepAliveClient("127.0.0.1", ctx["news_port"], timeout=10)
        try:
            st, _ = ic.request("GET", "/v1/articles?limit=1")
            results["insight_unauth_401"] = st == 401
            st, _ = nc.request("GET", "/v1/articles?page=1&page_size=1")
            results["news_unauth_401"] = st == 401
            h_i = {"X-API-Key": ctx["insight_api_key"]}
            h_n = {"X-API-Key": ctx["news_key"]}
            st, bd = ic.request("GET", "/v1/articles?limit=20&offset=0", headers={"Authorization": f"Bearer {tokens[0]}"})
            results["insight_list_200"] = st == 200 and len(json.loads(bd).get("data") or []) == 20
            st, bd = ic.request("GET", f"/v1/articles/{ctx['insight_ids'][0]}", headers={"Authorization": f"Bearer {tokens[0]}"})
            results["insight_detail_200"] = st == 200 and str((json.loads(bd).get("data") or {}).get("article_id")) == ctx["insight_ids"][0]
            st, bd = ic.request("GET", "/v1/search?q=" + urllib.parse.quote("补贴") + "&mode=keyword", headers=h_i)
            p = json.loads(bd) if st == 200 else {}
            results["insight_search_200"] = st == 200 and isinstance((p.get("data") or {}).get("groups"), list)
            st, bd = nc.request("GET", "/v1/articles?page=1&page_size=20", headers=h_n)
            results["news_list_200"] = st == 200 and len(json.loads(bd).get("data") or []) == 20
            st, bd = nc.request("GET", f"/v1/articles/{ctx['news_ids'][0]}", headers=h_n)
            results["news_detail_200"] = st == 200 and str(json.loads(bd).get("id") or json.loads(bd).get("article_id")) == ctx["news_ids"][0]
            st, bd = nc.request("GET", "/v1/articles?q=" + urllib.parse.quote("人工智能") + "&page=1&page_size=20", headers=h_n)
            results["news_search_200"] = st == 200 and isinstance(json.loads(bd).get("meta"), dict)
            st, bd = ic.request("POST", "/v1/auth/login", body={"username": ctx["users"][0]["username"], "password": ctx["password"]}, headers={"Content-Type": "application/json"})
            results["login_200_token"] = st == 200 and bool((json.loads(bd).get("data") or {}).get("token"))
        finally:
            ic.close()
            nc.close()
        checks = run_correctness_checks(ctx, preflight, need_news=True, need_insight=True)
        report = {
            "schema_version": "wp11-smoke-1", "mode": "smoke", "started_at": started_at, "finished_at": now_iso(),
            "machine": machine_info(), "isolation": {"loopback_only": True, "ports": ports, "production_data_touched": False, "llm_calls_allowed": False},
            "preflight": preflight, "checks": results, "shape_checks": checks, "all_ok": all(results.values()) and checks["all_ok"],
        }
        _write_json_atomic(run_dir / "report.json", report)
        print(json.dumps({"mode": "smoke", "all_ok": report["all_ok"], "checks": results, "run_dir": str(run_dir)}, ensure_ascii=False))
        return 0 if report["all_ok"] else 3
    finally:
        for server in servers:
            server.stop()


def _trend_stats(series: list[tuple[float, float]]) -> dict[str, Any]:
    vals = [(t, v) for t, v in series if v is not None]
    if not vals:
        return {"samples": 0}
    ys = [v for _, v in vals]
    ts = [t for t, _ in vals]
    n = len(vals)
    mean_t = sum(ts) / n
    mean_y = sum(ys) / n
    denom = sum((t - mean_t) ** 2 for t in ts)
    slope_per_s = sum((t - mean_t) * (y - mean_y) for t, y in vals) / denom if denom else 0.0
    return {
        "samples": n, "first": round(ys[0], 4), "last": round(ys[-1], 4),
        "min": round(min(ys), 4), "max": round(max(ys), 4),
        "mean": round(mean_y, 4), "slope_per_hour": round(slope_per_s * 3600.0, 4),
    }


def _window_mean(series: list[tuple[float, float]], start_s: float, end_s: float) -> float | None:
    ys = [v for t, v in series if v is not None and start_s <= t <= end_s]
    return round(sum(ys) / len(ys), 4) if ys else None


def analyze_trends(duration_s: float, buckets: list[dict[str, Any]], resources: list[dict[str, Any]], services: list[str]) -> dict[str, Any]:
    analysis: dict[str, Any] = {"duration_s": round(duration_s, 3)}
    window = 600.0
    first_window = min(window, duration_s / 3 if duration_s > 0 else window)
    # memory / handles / connections
    svc_series: dict[str, dict[str, list[tuple[float, float]]]] = {s: {"rss_mb": [], "private_mb": [], "handles": [], "threads": [], "tcp_established": [], "cpu_pct_host": []} for s in services}
    for sample in resources:
        t = float(sample.get("t_offset_s", 0.0))
        for s in services:
            info = (sample.get("services") or {}).get(s) or {}
            for key in svc_series[s]:
                val = info.get(key)
                if isinstance(val, (int, float)):
                    svc_series[s][key].append((t, float(val)))
    svc_out: dict[str, Any] = {}
    for s in services:
        svc_out[s] = {}
        for key, series in svc_series[s].items():
            st = _trend_stats(series)
            st["first_window_mean"] = _window_mean(series, 0, first_window)
            st["last_window_mean"] = _window_mean(series, max(0.0, duration_s - first_window), duration_s)
            st["delta_last_minus_first_window"] = (
                round(st["last_window_mean"] - st["first_window_mean"], 4)
                if st.get("last_window_mean") is not None and st.get("first_window_mean") is not None else None
            )
            svc_out[s][key] = st
    analysis["services"] = svc_out
    # error rate / latency by 30s bucket
    bucket_rates: list[tuple[float, float]] = []
    bucket_means: list[tuple[float, float]] = []
    bucket_p95s: list[tuple[float, float]] = []
    for b in buckets:
        t = float(b.get("start_offset_s", 0.0))
        rate = float(b.get("error_rate") or 0.0)
        bucket_rates.append((t, rate))
        if b.get("mean_ms") is not None:
            bucket_means.append((t, float(b["mean_ms"])))
        if b.get("p95_ms") is not None:
            bucket_p95s.append((t, float(b["p95_ms"])))
    analysis["error_rate"] = _trend_stats(bucket_rates)
    analysis["bucket_mean_ms"] = _trend_stats(bucket_means)
    analysis["bucket_p95_ms"] = _trend_stats(bucket_p95s)
    half = duration_s / 2.0
    first_half = [b for b in buckets if float(b.get("start_offset_s", 0)) < half]
    second_half = [b for b in buckets if float(b.get("start_offset_s", 0)) >= half]
    def agg_rate(items: list[dict[str, Any]]) -> dict[str, Any]:
        reqs = sum(int(b.get("requests", 0)) for b in items)
        errs = sum(int(b.get("errors", 0)) for b in items)
        return {"requests": reqs, "errors": errs, "error_rate": round(errs / reqs, 6) if reqs else 0.0}
    analysis["error_rate_first_half"] = agg_rate(first_half)
    analysis["error_rate_second_half"] = agg_rate(second_half)
    # busy probe / logs
    busy_probe: dict[str, Any] = {}
    for name in (resources[0].get("sqlite_busy_probe") if resources else {}) or {}:
        total = 0
        busy = 0
        waits: list[float] = []
        for sample in resources:
            probe = (sample.get("sqlite_busy_probe") or {}).get(name) or {}
            if probe.get("ok") is None:
                continue
            total += 1
            if probe.get("busy"):
                busy += 1
            if isinstance(probe.get("wait_ms"), (int, float)):
                waits.append(float(probe["wait_ms"]))
        busy_probe[name] = {"probes": total, "busy_failures": busy, "max_wait_ms": round(max(waits), 3) if waits else None, "mean_wait_ms": round(sum(waits) / len(waits), 3) if waits else None}
    analysis["sqlite_busy_probe"] = busy_probe
    last_res = resources[-1] if resources else {}
    analysis["sqlite_busy_log_lines_final"] = last_res.get("sqlite_busy_log_lines")
    analysis["log_error_lines_final"] = last_res.get("log_error_lines")
    # DB/WAL sizes trend
    db_out: dict[str, Any] = {}
    for name in (last_res.get("db_sizes") or {}):
        db_out[name] = {}
        for key in ("db_bytes", "wal_bytes"):
            series = [(float(s.get("t_offset_s", 0)), float(((s.get("db_sizes") or {}).get(name) or {}).get(key, 0))) for s in resources]
            db_out[name][key] = _trend_stats(series)
    analysis["db_sizes_trend"] = db_out
    # verdicts (explicit, conservative heuristics; raw values above)
    verdict: dict[str, Any] = {}
    insights = svc_out.get("insight") or {}
    rss_slope = (insights.get("rss_mb") or {}).get("slope_per_hour")
    rss_delta = (insights.get("rss_mb") or {}).get("delta_last_minus_first_window")
    rss_max = (insights.get("rss_mb") or {}).get("max")
    verdict["rss_slope_mb_per_hour"] = rss_slope
    verdict["rss_delta_last_minus_first_window_mb"] = rss_delta
    if rss_slope is not None and rss_delta is not None and rss_max is not None:
        verdict["memory_no_sustained_growth"] = bool(rss_slope <= 20.0 and rss_delta <= 64.0 and rss_max <= 1024.0)
    else:
        verdict["memory_no_sustained_growth"] = None
    handles_slope = (insights.get("handles") or {}).get("slope_per_hour")
    handles_delta = (insights.get("handles") or {}).get("delta_last_minus_first_window")
    verdict["handles_slope_per_hour"] = handles_slope
    verdict["handles_delta_last_minus_first_window"] = handles_delta
    if handles_slope is not None and handles_delta is not None:
        verdict["handles_no_leak"] = bool(handles_slope <= 50.0 and handles_delta <= 100.0)
    else:
        verdict["handles_no_leak"] = None
    tcp_first = _window_mean(svc_series.get("insight", {}).get("tcp_established", []), 0, first_window)
    tcp_last = _window_mean(svc_series.get("insight", {}).get("tcp_established", []), max(0.0, duration_s - first_window), duration_s)
    tcp_max = (insights.get("tcp_established") or {}).get("max")
    verdict["insight_tcp_established_first_window_mean"] = tcp_first
    verdict["insight_tcp_established_last_window_mean"] = tcp_last
    verdict["insight_tcp_established_max"] = tcp_max
    verdict["no_connection_leak"] = bool(tcp_last is not None and tcp_first is not None and tcp_max is not None and tcp_last <= tcp_first + 2.0 and tcp_max <= 60)
    first_rate = analysis["error_rate_first_half"]["error_rate"]
    second_rate = analysis["error_rate_second_half"]["error_rate"]
    overall_rate = sum(int(b.get("errors", 0)) for b in buckets) / max(1, sum(int(b.get("requests", 0)) for b in buckets))
    verdict["error_rate_overall"] = round(overall_rate, 6)
    verdict["error_rate_first_half"] = first_rate
    verdict["error_rate_second_half"] = second_rate
    verdict["error_rate_not_rising"] = bool(second_rate <= first_rate + 0.001 and overall_rate < 0.001)
    bucket_means_first = _window_mean(bucket_means, 0, half)
    bucket_means_last = _window_mean(bucket_means, half, duration_s)
    verdict["latency_mean_ms_first_half"] = bucket_means_first
    verdict["latency_mean_ms_second_half"] = bucket_means_last
    analysis["verdict"] = verdict
    return analysis


def run_long_mode(run_dir: Path, datasets: dict[str, Any], args: argparse.Namespace, mode: str) -> int:
    started_at = now_iso()
    ports = {"insight": args.insight_port, "news": args.news_port}
    duration = float(args.duration_seconds)
    if duration <= 0:
        raise ValueError("duration must be positive")
    ctx, servers, keys = prepare_services(run_dir, mode=mode, ports=ports, datasets=datasets, user_count=max(1, args.users), insight_workers=args.insight_workers)
    stop_event = threading.Event()
    collector: StatsCollector | None = None
    progress_path = run_dir / "progress.json"
    status_path = PERF_ROOT / "status" / f"{mode}.json"
    pid_path = run_dir / "harness.pid"
    pid_path.write_text(str(os.getpid()), encoding="utf-8")
    monitor_thread: threading.Thread | None = None
    monitor_stop = threading.Event()
    bucket_rows: list[dict[str, Any]] = []
    resource_rows: list[dict[str, Any]] = []
    check_results: list[dict[str, Any]] = []
    monitor_errors: list[str] = []
    csv_lock = threading.Lock()
    try:
        preflight = preflight_discovery(ctx, datasets, need_news=(mode == "mixed"), need_insight=True)
        tokens = obtain_tokens(ctx)
        ctx["tokens"] = tokens
        log_dir = run_dir / "logs"
        if ctx.get("insight_worker_pids"):
            logs: dict[str, Any] = {"insight": [log_dir / f"insight-worker-{i}.log" for i in range(len(ctx["insight_worker_pids"]))]}
        else:
            logs = {"insight": log_dir / "insight-server.log"}
        if mode == "mixed":
            logs["news"] = log_dir / "news-server.log"
        db_paths = {"insight": Path(ctx["insight_data_dir"]) / "insight.db"}
        if mode == "mixed":
            db_paths["news"] = Path(ctx["news_data_dir"]) / "news.db"
        if ctx.get("insight_worker_pids"):
            sampler_services: dict[str, Any] = {"insight": {"pid": ctx["insight_worker_pids"][0], "pids": ctx["insight_worker_pids"], "port": ctx.get("insight_port", 0)}}
        else:
            sampler_services = {"insight": {"pid": next(s.pid for s in servers if s.name == "insight"), "port": ctx.get("insight_port", 0)}}
        if mode == "mixed":
            sampler_services["news"] = {"pid": next(s.pid for s in servers if s.name == "news"), "port": ctx.get("news_port", 0)}
        sampler = ResourceSampler(
            sampler_services,
            db_paths, logs,
        )
        weights = {"insight_list": 100} if mode == "soak" else dict(MIX_WEIGHTS)
        ops = list(weights.keys())
        collector = StatsCollector(ops, bucket_seconds=30)
        # warmup before steady window
        warm_rng = random.Random(77)
        warm_ops = weighted_ops(weights, 40, warm_rng)
        run_fixed_phase("warmup", warm_ops, ctx, concurrency=min(args.concurrency, 10), timeout=15.0)
        # reset collector start to steady window
        collector.started = time.perf_counter()
        per_sec_path = run_dir / "timeseries_1s.csv"
        bucket_path = run_dir / "timeseries_30s.csv"
        resource_path = run_dir / "resources_30s.csv"
        per_sec_fields = ["elapsed_s", "requests", "success", "errors", "error_rate", "mean_ms", "p50_ms", "p95_ms", "p99_ms", "max_ms", "in_flight"]
        bucket_fields = ["bucket_index", "start_offset_s", "requests", "success", "errors", "error_rate", "mean_ms", "p50_ms", "p95_ms", "p99_ms", "max_ms"]
        resource_fields = ["t_offset_s", "bucket_index", "timestamp", "insight_rss_mb", "insight_private_mb", "insight_cpu_pct_host", "insight_handles", "insight_threads", "insight_tcp_established", "news_rss_mb", "news_handles", "news_tcp_established", "insight_db_bytes", "insight_wal_bytes", "news_db_bytes", "news_wal_bytes", "busy_probe_insight_ok", "busy_probe_news_ok", "busy_log_lines_insight", "busy_log_lines_news", "log_errors_insight", "log_errors_news", "stage_queued", "stage_running", "analysis_jobs_active", "client_in_flight"]
        per_sec_fh = per_sec_path.open("w", newline="", encoding="utf-8")
        bucket_fh = bucket_path.open("w", newline="", encoding="utf-8")
        resource_fh = resource_path.open("w", newline="", encoding="utf-8")
        per_sec_writer = csv.writer(per_sec_fh)
        bucket_writer = csv.writer(bucket_fh)
        resource_writer = csv.writer(resource_fh)
        per_sec_writer.writerow(per_sec_fields)
        bucket_writer.writerow(bucket_fields)
        resource_writer.writerow(resource_fields)
        last_progress = [0.0]
        expected = preflight

        def progress_payload(state: str, elapsed: float, stop_reason: str = "") -> dict[str, Any]:
            counts = collector.counts() if collector else {"requests": 0, "errors": 0, "error_rate": 0.0, "in_flight": 0}
            rps = round(counts["requests"] / elapsed, 3) if elapsed > 0 else 0.0
            payload = {
                "mode": mode, "state": state, "run_dir": str(run_dir), "started_at": started_at,
                "elapsed_s": round(elapsed, 2), "duration_s": duration,
                "remaining_s": round(max(0.0, duration - elapsed), 2),
                "requests": counts["requests"], "errors": counts["errors"], "error_rate": counts["error_rate"],
                "rps": rps, "in_flight": counts["in_flight"],
                "pids": {s.name: s.pid for s in servers},
                "buckets_completed": len(bucket_rows), "resources_completed": len(resource_rows),
                "checks_total": len(check_results), "checks_failed": sum(1 for c in check_results if not c.get("all_ok", True)),
                "stop_reason": stop_reason, "updated_at": now_iso(),
                "paths": {"report": str(run_dir / "report.json"), "progress": str(progress_path), "per_second_csv": str(per_sec_path), "per_30s_csv": str(bucket_path), "resources_csv": str(resource_path), "logs": str(run_dir / "logs")},
            }
            return payload

        def write_progress(state: str, elapsed: float, stop_reason: str = "", force: bool = False) -> None:
            now_mono = time.monotonic()
            if not force and now_mono - last_progress[0] < 2.0:
                return
            last_progress[0] = now_mono
            payload = progress_payload(state, elapsed, stop_reason)
            _write_json_atomic(progress_path, payload)
            try:
                PERF_ROOT.joinpath("status").mkdir(parents=True, exist_ok=True)
                _write_json_atomic(status_path, payload)
            except Exception:
                pass

        def monitor_loop() -> None:
            last_sec_flush = -1
            last_bucket_flush = -1
            last_resource_t = -1e9
            last_check_t = -1e9
            try:
                while not monitor_stop.is_set():
                    elapsed = time.perf_counter() - collector.started
                    current_sec = int(elapsed)
                    # flush completed seconds
                    flush_upto = current_sec - 1
                    if flush_upto > last_sec_flush:
                        for sec, data in collector.pop_seconds_before(flush_upto):
                            lat = data["latencies"]
                            vals = lat
                            row = [
                                sec, data["requests"], data["success"], data["errors"],
                                round(data["errors"] / data["requests"], 6) if data["requests"] else 0.0,
                                round(data["sum_ms"] / data["lat_n"], 4) if data["lat_n"] else "",
                                round(pctf(vals, 50), 4) if vals else "",
                                round(pctf(vals, 95), 4) if vals else "",
                                round(pctf(vals, 99), 4) if vals else "",
                                round(data["max_ms"], 4) if vals else "",
                                collector.in_flight,
                            ]
                            with csv_lock:
                                per_sec_writer.writerow(row)
                                per_sec_fh.flush()
                        last_sec_flush = max(last_sec_flush, flush_upto)
                    # flush completed 30s buckets
                    for b_idx, data in collector.pop_buckets_before(current_sec // 30):
                        lat = data["latencies"]
                        row = [
                            b_idx, b_idx * 30, data["requests"], data["success"], data["errors"],
                            round(data["errors"] / data["requests"], 6) if data["requests"] else 0.0,
                            round(data["sum_ms"] / data["lat_n"], 4) if data["lat_n"] else "",
                            round(pctf(lat, 50), 4) if lat else "",
                            round(pctf(lat, 95), 4) if lat else "",
                            round(pctf(lat, 99), 4) if lat else "",
                            round(data["max_ms"], 4) if lat else "",
                        ]
                        with csv_lock:
                            bucket_writer.writerow(row)
                            bucket_fh.flush()
                        bucket_rows.append({
                            "bucket_index": b_idx, "start_offset_s": b_idx * 30.0,
                            "requests": data["requests"], "success": data["success"], "errors": data["errors"],
                            "error_rate": round(data["errors"] / data["requests"], 6) if data["requests"] else 0.0,
                            "mean_ms": round(data["sum_ms"] / data["lat_n"], 4) if data["lat_n"] else None,
                            "p50_ms": round(pctf(lat, 50), 4) if lat else None,
                            "p95_ms": round(pctf(lat, 95), 4) if lat else None,
                            "p99_ms": round(pctf(lat, 99), 4) if lat else None,
                            "max_ms": round(data["max_ms"], 4) if lat else None,
                        })
                        last_bucket_flush = max(last_bucket_flush, b_idx)
                    # resource sample every 30s (first immediately)
                    if elapsed - last_resource_t >= args.sample_interval or last_resource_t < 0:
                        sample = sampler.sample(elapsed, in_flight=collector.in_flight)
                        resource_rows.append(sample)
                        with csv_lock:
                            si = sample["services"].get("insight") or {}
                            sn = sample["services"].get("news") or {}
                            dbi = (sample.get("db_sizes") or {}).get("insight") or {}
                            dbn = (sample.get("db_sizes") or {}).get("news") or {}
                            qi = (sample.get("queue_depth") or {}).get("insight") or {}
                            bi = (sample.get("sqlite_busy_probe") or {}).get("insight") or {}
                            bn = (sample.get("sqlite_busy_probe") or {}).get("news") or {}
                            resource_writer.writerow([
                                sample["t_offset_s"], sample["bucket_index"], sample["timestamp"],
                                si.get("rss_mb"), si.get("private_mb"), si.get("cpu_pct_host"), si.get("handles"), si.get("threads"), si.get("tcp_established"),
                                sn.get("rss_mb"), sn.get("handles"), sn.get("tcp_established"),
                                dbi.get("db_bytes"), dbi.get("wal_bytes"), dbn.get("db_bytes"), dbn.get("wal_bytes"),
                                bi.get("ok"), bn.get("ok"),
                                (sample.get("sqlite_busy_log_lines") or {}).get("insight", 0),
                                (sample.get("sqlite_busy_log_lines") or {}).get("news", 0),
                                (sample.get("log_error_lines") or {}).get("insight", 0),
                                (sample.get("log_error_lines") or {}).get("news", 0),
                                qi.get("stage_queued", 0), qi.get("stage_running", 0), qi.get("analysis_jobs_active", 0),
                                sample["client_in_flight"],
                            ])
                            resource_fh.flush()
                        last_resource_t = elapsed
                        if elapsed - last_check_t >= 30 or last_check_t < 0:
                            try:
                                check_results.append(run_correctness_checks(ctx, expected, need_news=(mode == "mixed"), need_insight=True))
                            except Exception as exc:
                                check_results.append({"timestamp": now_iso(), "checks": [], "all_ok": False, "error": type(exc).__name__})
                            last_check_t = elapsed
                    if args.stop_file and Path(args.stop_file).exists():
                        stop_event.set()
                    write_progress("running", elapsed)
                    monitor_stop.wait(0.5)
            except Exception as exc:
                monitor_errors.append(f"{type(exc).__name__}: {exc}")

        write_progress("running", 0.0, force=True)
        monitor_thread = threading.Thread(target=monitor_loop, daemon=True)
        monitor_thread.start()
        # workers
        def worker(worker_id: int) -> None:
            rng = random.Random(args.seed + worker_id * 104729)
            clients = {"insight": KeepAliveClient("127.0.0.1", ctx["insight_port"], timeout=15.0)}
            if mode == "mixed":
                clients["news"] = KeepAliveClient("127.0.0.1", ctx["news_port"], timeout=15.0)
            try:
                while not stop_event.is_set():
                    elapsed = time.perf_counter() - collector.started
                    if elapsed >= duration:
                        stop_event.set()
                        break
                    op = rng.choices(list(weights.keys()), weights=list(weights.values()), k=1)[0]
                    collector.begin()
                    try:
                        ok, ms, status, error = _perform_op(clients, op, rng, ctx, timeout=15.0)
                    finally:
                        collector.end()
                    collector.record(op, ms, ok, status, error)
            finally:
                for c in clients.values():
                    c.close()
        threads = [threading.Thread(target=worker, args=(i,), name=f"wp11-w{i}", daemon=True) for i in range(args.concurrency)]
        for t in threads:
            t.start()
        while not stop_event.is_set():
            elapsed = time.perf_counter() - collector.started
            if elapsed >= duration:
                stop_event.set()
                break
            time.sleep(0.2)
        for t in threads:
            t.join(timeout=20)
        actual_duration = time.perf_counter() - collector.started
        # allow monitor one last sample/flush
        monitor_stop.set()
        if monitor_thread is not None:
            monitor_thread.join(timeout=20)
        # final flushes
        for sec, data in collector.pop_seconds_before(10**12):
            lat = data["latencies"]
            with csv_lock:
                per_sec_writer.writerow([sec, data["requests"], data["success"], data["errors"], round(data["errors"] / data["requests"], 6) if data["requests"] else 0.0, round(data["sum_ms"] / data["lat_n"], 4) if data["lat_n"] else "", round(pctf(lat, 50), 4) if lat else "", round(pctf(lat, 95), 4) if lat else "", round(pctf(lat, 99), 4) if lat else "", round(data["max_ms"], 4) if lat else "", collector.in_flight])
                per_sec_fh.flush()
        for b_idx, data in collector.flush_all_buckets():
            lat = data["latencies"]
            row = [b_idx, b_idx * 30, data["requests"], data["success"], data["errors"], round(data["errors"] / data["requests"], 6) if data["requests"] else 0.0, round(data["sum_ms"] / data["lat_n"], 4) if data["lat_n"] else "", round(pctf(lat, 50), 4) if lat else "", round(pctf(lat, 95), 4) if lat else "", round(pctf(lat, 99), 4) if lat else "", round(data["max_ms"], 4) if lat else ""]
            with csv_lock:
                bucket_writer.writerow(row)
                bucket_fh.flush()
            bucket_rows.append({"bucket_index": b_idx, "start_offset_s": b_idx * 30.0, "requests": data["requests"], "success": data["success"], "errors": data["errors"], "error_rate": round(data["errors"] / data["requests"], 6) if data["requests"] else 0.0, "mean_ms": round(data["sum_ms"] / data["lat_n"], 4) if data["lat_n"] else None, "p50_ms": round(pctf(lat, 50), 4) if lat else None, "p95_ms": round(pctf(lat, 95), 4) if lat else None, "p99_ms": round(pctf(lat, 99), 4) if lat else None, "max_ms": round(data["max_ms"], 4) if lat else None})
        final_sample = sampler.sample(actual_duration, in_flight=0)
        resource_rows.append(final_sample)
        with csv_lock:
            si = final_sample["services"].get("insight") or {}
            sn = final_sample["services"].get("news") or {}
            dbi = (final_sample.get("db_sizes") or {}).get("insight") or {}
            dbn = (final_sample.get("db_sizes") or {}).get("news") or {}
            qi = (final_sample.get("queue_depth") or {}).get("insight") or {}
            bi = (final_sample.get("sqlite_busy_probe") or {}).get("insight") or {}
            bn = (final_sample.get("sqlite_busy_probe") or {}).get("news") or {}
            resource_writer.writerow([final_sample["t_offset_s"], final_sample["bucket_index"], final_sample["timestamp"], si.get("rss_mb"), si.get("private_mb"), si.get("cpu_pct_host"), si.get("handles"), si.get("threads"), si.get("tcp_established"), sn.get("rss_mb"), sn.get("handles"), sn.get("tcp_established"), dbi.get("db_bytes"), dbi.get("wal_bytes"), dbn.get("db_bytes"), dbn.get("wal_bytes"), bi.get("ok"), bn.get("ok"), (final_sample.get("sqlite_busy_log_lines") or {}).get("insight", 0), (final_sample.get("sqlite_busy_log_lines") or {}).get("news", 0), (final_sample.get("log_error_lines") or {}).get("insight", 0), (final_sample.get("log_error_lines") or {}).get("news", 0), qi.get("stage_queued", 0), qi.get("stage_running", 0), qi.get("analysis_jobs_active", 0), 0])
            resource_fh.flush()
        for fh in (per_sec_fh, bucket_fh, resource_fh):
            try:
                fh.close()
            except Exception:
                pass
        overall = collector.summary()
        bucket_rows.sort(key=lambda b: b["bucket_index"])
        resource_service_names = sorted({k for sample in resource_rows for k in (sample.get("services") or {})}) or [s.name for s in servers]
        trends = analyze_trends(actual_duration, bucket_rows, resource_rows, resource_service_names)
        completed_full = actual_duration >= duration - 2.0
        stop_reason = "duration_reached" if completed_full else ("stop_file" if args.stop_file and Path(args.stop_file).exists() else "early_stop")
        all_checks_ok = bool(check_results) and all(c.get("all_ok") for c in check_results) and not monitor_errors
        report = {
            "schema_version": "wp11-long-1",
            "mode": mode,
            "started_at": started_at,
            "finished_at": now_iso(),
            "machine": machine_info(),
            "isolation": {
                "loopback_only": True, "ports": ports,
                "data_dirs": {"insight": ctx["insight_data_dir"], **({"news": ctx["news_data_dir"]} if mode == "mixed" else {})},
                "data_copied_from_datasets": True, "production_data_touched": False,
                "llm_calls_allowed": False, "semantic_mode": "keyword (local model unavailable; no real embedding)",
                "auth": "insight temp user sessions (Bearer) + temp API key; news temp API key",
                "synthetic_users": len(ctx.get("users") or []),
                "credentials_in_report": False,
            },
            "dataset": {
                "insight": {"rows": datasets["insight"].get("rows"), "seed": datasets["insight"].get("seed"), "digest": datasets["insight"].get("database_digest")},
                **({"news": {"rows": datasets["news"].get("rows"), "seed": datasets["news"].get("seed"), "digest": datasets["news"].get("dataset_digest")}} if mode == "mixed" else {}),
            },
            "config": {
                "target_duration_s": duration, "actual_duration_s": round(actual_duration, 3),
                "concurrency": args.concurrency, "insight_workers": args.insight_workers, "weights": weights, "sample_interval_s": args.sample_interval,
                "bucket_seconds": 30, "seed": args.seed,
            },
            "preflight": preflight,
            "completed_full_duration": completed_full,
            "stop_reason": stop_reason,
            "overall": overall,
            "buckets_30s": bucket_rows,
            "resources": resource_rows,
            "trend_analysis": trends,
            "correctness": {
                "checks_total": len(check_results),
                "checks_failed": sum(1 for c in check_results if not c.get("all_ok")),
                "all_ok": all_checks_ok,
                "samples": check_results,
            },
            "monitor_errors": monitor_errors,
            "paths": {
                "report": str(run_dir / "report.json"), "per_second_csv": str(per_sec_path),
                "per_30s_csv": str(bucket_path), "resources_csv": str(resource_path),
                "logs": str(run_dir / "logs"), "progress": str(progress_path),
            },
        }
        _write_json_atomic(run_dir / "report.json", report)
        _write_summary_md_long(run_dir / "summary.md", report)
        write_progress("completed" if completed_full else "stopped", actual_duration, stop_reason, force=True)
        print(json.dumps({"mode": mode, "run_dir": str(run_dir), "completed": completed_full, "requests": overall["requests"], "errors": overall["errors"], "verdict": trends.get("verdict")}, ensure_ascii=False))
        return 0 if completed_full else 4
    except Exception as exc:
        try:
            progress = {"mode": mode, "state": "failed", "run_dir": str(run_dir), "error": f"{type(exc).__name__}: {exc}", "updated_at": now_iso()}
            _write_json_atomic(progress_path, progress)
            try:
                _write_json_atomic(status_path, progress)
            except Exception:
                pass
        except Exception:
            pass
        raise
    finally:
        monitor_stop.set()
        try:
            if monitor_thread is not None:
                monitor_thread.join(timeout=10)
        except Exception:
            pass
        for server in servers:
            try:
                server.stop()
            except Exception:
                pass


def _write_summary_md_long(path: Path, report: dict[str, Any]) -> None:
    trends = report.get("trend_analysis") or {}
    v = trends.get("verdict") or {}
    lines = [f"# WP11 {report['mode']} 长测摘要", ""]
    lines.append(f"- 开始/结束: {report['started_at']} / {report['finished_at']}")
    lines.append(f"- 目标/实际时长: {report['config']['target_duration_s']}s / {report['config']['actual_duration_s']}s")
    lines.append(f"- 完整时长完成: {report['completed_full_duration']}；stop_reason: {report['stop_reason']}")
    ov = report["overall"]
    lines.append(f"- 总请求: {ov['requests']}；成功 {ov['success']}；错误 {ov['errors']}（{ov['error_rate']}）；mean {ov['mean_ms']}ms；p50 {ov['p50_ms']}ms；p95 {ov['p95_ms']}ms；p99 {ov['p99_ms']}ms")
    lines.append("")
    lines.append("## 分操作")
    lines.append("| 操作 | requests | errors | error_rate | mean_ms | p50_ms | p95_ms | p99_ms |")
    lines.append("| --- | --- | --- | --- | --- | --- | --- | --- |")
    for op, st in ov.get("per_op", {}).items():
        if st["requests"] == 0:
            continue
        lines.append(f"| {op} | {st['requests']} | {st['errors']} | {st['error_rate']} | {st['mean_ms']} | {st['p50_ms']} | {st['p95_ms']} | {st['p99_ms']} |")
    lines.append("")
    lines.append("## 判定（启发式，原始值见 report.json）")
    for key in ("memory_no_sustained_growth", "handles_no_leak", "no_connection_leak", "error_rate_not_rising"):
        lines.append(f"- {key}: {v.get(key)}")
    lines.append(f"- rss_slope_mb_per_hour: {v.get('rss_slope_mb_per_hour')}")
    lines.append(f"- rss_delta_last_minus_first_window_mb: {v.get('rss_delta_last_minus_first_window_mb')}")
    lines.append(f"- error_rate_overall: {v.get('error_rate_overall')}；first_half: {v.get('error_rate_first_half')}；second_half: {v.get('error_rate_second_half')}")
    lines.append(f"- correctness all_ok: {report['correctness']['all_ok']} ({report['correctness']['checks_total']} rounds, {report['correctness']['checks_failed']} failed)")
    lines.append("")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def run_queue_mode(run_dir: Path, args: argparse.Namespace) -> int:
    from app import ingest as insight_ingest
    started_at = now_iso()
    items = int(args.items)
    configs = [int(x) for x in str(args.queue_configs).split(",") if x.strip()]
    require_port_free(args.fake_llm_port)
    require_port_free(args.insight_port)
    fake = FakeLLMServer("127.0.0.1", args.fake_llm_port, latency_ms=args.fake_llm_latency_ms)
    fake.start()
    variant_reports: list[dict[str, Any]] = []
    try:
        for worker_conc in configs:
            fake.reset_stats()
            variant_dir = run_dir / f"queue_c{worker_conc}"
            data_dir = variant_dir / "data"
            if data_dir.exists():
                shutil.rmtree(data_dir)
            logs_dir = variant_dir / "logs"
            if logs_dir.exists():
                shutil.rmtree(logs_dir)
            data_dir.mkdir(parents=True, exist_ok=True)
            db_path = data_dir / "insight.db"
            req_port_ok = port_available(args.insight_port)
            if not req_port_ok:
                raise RuntimeError(f"port {args.insight_port} in use before queue config {worker_conc}")
            api_key = os.urandom(24).hex()
            env = insight_env(
                data_dir, api_key=api_key,
                llm_base_url=f"http://127.0.0.1:{fake.port}", llm_api_key=os.urandom(16).hex(),
                llm_kill=False,
                news_source_mode="live",
                extra={
                    "STAGE_QUEUE_MODE": "worker",
                    "STAGE_WORKER_CONCURRENCY": str(worker_conc),
                    "STAGE_WORKER_POLL_SECONDS": "0.2",
                    "LLM_MAX_CONCURRENCY": "64",
                    "LLM_CIRCUIT_BREAKER_ENABLED": "0",
                    "NEAR_DUPLICATE_HINTS_ENABLED": "0",
                },
            )
            server = IsolatedServer(
                f"insight-queue-c{worker_conc}",
                [str(INSIGHT_PY), "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1", "--port", str(args.insight_port), "--log-level", "warning"],
                INSIGHT_ROOT, env, args.insight_port, variant_dir / "logs" / "insight-server.log", "/health",
            )
            try:
                server.start()
                client = KeepAliveClient("127.0.0.1", args.insight_port, timeout=30)
                h = {"X-API-Key": api_key}
                # build synthetic ingest events
                events = []
                article_ids: list[str] = []
                for i in range(items):
                    aid = hashlib.sha256(f"wp11-queue-{worker_conc}-{i}".encode()).hexdigest()[:32]
                    article_ids.append(aid)
                    body = f"关于合成项目申报的通知 {i}：某项目申报通知，截止2026年12月31日。人工智能方向。申报材料包括项目申报书。"
                    article = {
                        "id": aid, "source": "wp11-perf", "url": f"https://bench.invalid/wp11/queue/{worker_conc}/{i}",
                        "title": f"关于合成项目申报的通知 {i}", "list_title": "",
                        "published_at": "2026-12-30 10:00:00", "published_at_utc": "2026-12-30 02:00:00",
                        "timezone": "Asia/Shanghai", "content": body, "raw_content": body,
                        "body_html": f"<p>{body}</p>", "content_length": len(body),
                        "updated_at": "2026-12-30 10:00:05",
                    }
                    events.append(insight_ingest.build_reconcile_event(namespace="news", article=article, event_id=f"wp11-q-c{worker_conc}-{i}"))
                # ingest in batches of <=100
                accepted = 0
                t_start = time.perf_counter()
                wall_start = time.time()
                for start_i in range(0, len(events), 100):
                    batch = events[start_i:start_i + 100]
                    status, data = client.request("POST", "/v1/ingest/articles", body={"schema_version": 1, "events": batch}, headers=h, timeout=60)
                    if status != 200:
                        raise RuntimeError(f"ingest HTTP {status}")
                    payload = json.loads(data.decode("utf-8"))
                    accepted += int((((payload.get("data") or {}).get("counts") or {}).get("accepted")) or 0)
                if accepted != items:
                    raise RuntimeError(f"ingest accepted {accepted} != {items}")
                # poll queue / completion
                deadline = time.perf_counter() + max(60.0, items * 5.0 + 60.0)
                depth_samples: list[dict[str, Any]] = []
                complete = False
                last_depth_t = 0.0
                while time.perf_counter() < deadline:
                    conn = sqlite3.connect(f"file:{db_path.as_posix()}?mode=ro", uri=True, timeout=2)
                    try:
                        counts = dict(conn.execute("SELECT status, COUNT(*) FROM analysis_stage_runs GROUP BY status").fetchall())
                        extract_done = int(conn.execute("SELECT COUNT(*) FROM analysis_stage_runs WHERE stage='extract' AND status='succeeded'").fetchone()[0])
                        extract_failed = int(conn.execute("SELECT COUNT(*) FROM analysis_stage_runs WHERE stage='extract' AND status='failed'").fetchone()[0])
                        completed_articles = int(conn.execute("SELECT COUNT(*) FROM analyzed_articles WHERE source='wp11-perf' AND analysis_state IN ('complete','degraded')").fetchone()[0])
                        total_stage_rows = int(conn.execute("SELECT COUNT(*) FROM analysis_stage_runs").fetchone()[0])
                    finally:
                        conn.close()
                    elapsed = time.perf_counter() - t_start
                    if elapsed - last_depth_t >= 0.2:
                        depth_samples.append({"t_s": round(elapsed, 3), "queued": int(counts.get("queued", 0)), "running": int(counts.get("running", 0)), "succeeded": int(counts.get("succeeded", 0)), "failed": int(counts.get("failed", 0)), "extract_done": extract_done, "extract_failed": extract_failed})
                        last_depth_t = elapsed
                    if extract_done == items and extract_failed == 0 and int(counts.get("queued", 0)) == 0 and int(counts.get("running", 0)) == 0 and completed_articles == items:
                        complete = True
                        break
                    if extract_failed > 0:
                        break
                    time.sleep(0.2)
                wall_elapsed = time.perf_counter() - t_start
                t_end_wall = time.time()
                client.close()
                if not complete:
                    raise RuntimeError(f"queue did not complete for config {worker_conc}: extract_done={locals().get('extract_done')} failed={locals().get('extract_failed')}")
                # analyze stage timing breakdown
                conn = sqlite3.connect(f"file:{db_path.as_posix()}?mode=ro", uri=True, timeout=5)
                conn.row_factory = sqlite3.Row
                per_article: list[dict[str, Any]] = []
                try:
                    def parse_ts(value: Any) -> dt.datetime | None:
                        if not value:
                            return None
                        try:
                            return dt.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
                        except ValueError:
                            return None
                    for aid in article_ids:
                        rows = [dict(r) for r in conn.execute("SELECT * FROM analysis_stage_runs WHERE article_id=? ORDER BY created_at", (aid,))]
                        extract_rows = [r for r in rows if r["stage"] == "extract"]
                        ex = extract_rows[0] if extract_rows else {}
                        starts = [parse_ts(r.get("queued_at") or r.get("created_at")) for r in rows]
                        finishes = [parse_ts(r.get("finished_at")) for r in rows]
                        starts_ok = [s for s in starts if s is not None]
                        finishes_ok = [f for f in finishes if f is not None]
                        ex_start = parse_ts(ex.get("queued_at") or ex.get("created_at"))
                        ex_run = parse_ts(ex.get("started_at"))
                        ex_fin = parse_ts(ex.get("finished_at"))
                        wait_ms = (ex_run - ex_start).total_seconds() * 1000 if ex_start and ex_run else None
                        exec_ms = (ex_fin - ex_run).total_seconds() * 1000 if ex_run and ex_fin else None
                        e2e_ms = (max(finishes_ok) - min(starts_ok)).total_seconds() * 1000 if starts_ok and finishes_ok else None
                        per_article.append({"wait_ms": wait_ms, "exec_ms": exec_ms, "e2e_ms": e2e_ms, "duration_ms": ex.get("duration_ms"), "attempt": ex.get("attempt")})
                    all_stage_rows = [dict(r) for r in conn.execute("SELECT stage, status, duration_ms, attempt, error_category FROM analysis_stage_runs").fetchall()]
                    placeholders = ",".join("?" * len(article_ids))
                    extractions_count = int(conn.execute(f"SELECT COUNT(DISTINCT article_id) FROM extractions WHERE article_id IN ({placeholders})", article_ids).fetchone()[0])
                    article_count = int(conn.execute("SELECT COUNT(*) FROM analyzed_articles WHERE source='wp11-perf' AND analysis_state IN ('complete','degraded')").fetchone()[0])
                    analysis_state_counts: dict[str, int] = {}
                    for r in conn.execute("SELECT analysis_state, COUNT(*) FROM analyzed_articles WHERE source='wp11-perf' GROUP BY analysis_state").fetchall():
                        analysis_state_counts[str(r[0])] = int(r[1])
                    extract_engine_counts: dict[str, int] = {}
                    for r in conn.execute("SELECT extract_engine, COUNT(*) FROM analyzed_articles WHERE source='wp11-perf' GROUP BY extract_engine").fetchall():
                        extract_engine_counts[str(r[0])] = int(r[1])
                finally:
                    conn.close()
                def stat_list(key: str, rows_in: list[dict[str, Any]] = per_article) -> dict[str, Any]:
                    vals = [float(p[key]) for p in rows_in if isinstance(p.get(key), (int, float))]
                    if not vals:
                        return {"samples": 0}
                    return {"samples": len(vals), "mean_ms": round(sum(vals) / len(vals), 3), "p50_ms": round(pctf(vals, 50), 3), "p95_ms": round(pctf(vals, 95), 3), "p99_ms": round(pctf(vals, 99), 3), "max_ms": round(max(vals), 3)}
                stage_breakdown: dict[str, dict[str, Any]] = {}
                for st in all_stage_rows:
                    stage_breakdown.setdefault(st["stage"], {"count": 0, "succeeded": 0, "failed": 0})
                    stage_breakdown[st["stage"]]["count"] += 1
                    if st["status"] == "succeeded":
                        stage_breakdown[st["stage"]]["succeeded"] += 1
                    elif st["status"] in ("failed", "retryable"):
                        stage_breakdown[st["stage"]]["failed"] += 1
                fake_stats = fake.stats()
                variant: dict[str, Any] = {
                    "worker_concurrency": worker_conc,
                    "items": items,
                    "accepted": accepted,
                    "completed": complete,
                    "wall_ms": round(wall_elapsed * 1000.0, 3),
                    "avg_ms_per_item_throughput_normalized": round(wall_elapsed * 1000.0 / items, 3),
                    "extract_queue_wait": stat_list("wait_ms"),
                    "extract_execution": stat_list("exec_ms"),
                    "e2e_enqueue_to_complete": stat_list("e2e_ms"),
                    "stage_duration_ms": stat_list("duration_ms"),
                    "stage_breakdown": stage_breakdown,
                    "extractions_articles": extractions_count,
                    "analyzed_articles_complete": article_count,
                    "analysis_state_counts": analysis_state_counts,
                    "extract_engine_counts": extract_engine_counts,
                    "fake_llm": {**fake_stats, "configured_latency_ms": args.fake_llm_latency_ms, "note": "loopback fake OpenAI-compatible server, deterministic fixed latency, no network/real model"},
                    "queue_depth_samples": depth_samples,
                    "db_size_bytes": db_path.stat().st_size if db_path.exists() else None,
                    "data_dir": str(data_dir),
                    "logs": str(variant_dir / "logs"),
                    "cold_or_warm": "cold: fresh DB, no prior stage results/cache; synthetic unique content",
                    "timeout_samples": 0,
                }
                variant_reports.append(variant)
                _write_json_atomic(variant_dir / "queue_report.json", variant)
                print(json.dumps({"queue_config": worker_conc, "items": items, "wall_ms": variant["wall_ms"], "avg_ms_per_item": variant["avg_ms_per_item_throughput_normalized"], "e2e_mean_ms": variant["e2e_enqueue_to_complete"].get("mean_ms"), "exec_mean_ms": variant["extract_execution"].get("mean_ms"), "fake_calls": fake_stats["calls"]}, ensure_ascii=False))
            finally:
                server.stop()
                time.sleep(0.5)
        report = {
            "schema_version": "wp11-queue-1", "mode": "queue", "started_at": started_at, "finished_at": now_iso(),
            "machine": machine_info(),
            "isolation": {"loopback_only": True, "ports": {"insight": args.insight_port, "fake_llm": args.fake_llm_port}, "production_data_touched": False, "llm_calls_allowed": "fake loopback only", "real_llm_calls": 0, "credentials_in_report": False},
            "config": {"items": items, "worker_concurrency_configs": configs, "fake_llm_latency_ms": args.fake_llm_latency_ms, "stage_worker_poll_seconds": 0.2},
            "variants": variant_reports,
            "mock_note": "要素抽取队列端到端耗时使用本机回环假 LLM（固定延迟，无外网/无真实模型）；不代表真实 LLM 延迟或抽取质量。",
        }
        _write_json_atomic(run_dir / "queue_report.json", report)
        print(json.dumps({"mode": "queue", "run_dir": str(run_dir), "variants": len(variant_reports)}, ensure_ascii=False))
        return 0
    finally:
        fake.stop()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="WP11 隔离 HTTP 性能/稳定性/队列 harness")
    parser.add_argument("--mode", choices=["smoke", "http", "soak", "mixed", "queue"], required=True)
    parser.add_argument("--out-dir", default="")
    parser.add_argument("--duration-seconds", type=float, default=0.0)
    parser.add_argument("--concurrency", type=int, default=20)
    parser.add_argument("--users", type=int, default=0)
    parser.add_argument("--seed", type=int, default=20261231)
    parser.add_argument("--insight-port", type=int, default=0)
    parser.add_argument("--insight-workers", type=int, default=1, help="HTTP 短基准：insight 独立 uvicorn worker 数（>1 时经本机 round-robin TCP proxy 分发，模拟生产 8 worker）")
    parser.add_argument("--news-port", type=int, default=0)
    parser.add_argument("--fake-llm-port", type=int, default=28143)
    parser.add_argument("--login-requests", type=int, default=200)
    parser.add_argument("--detail-requests", type=int, default=400)
    parser.add_argument("--search-requests", type=int, default=400)
    parser.add_argument("--list-requests", type=int, default=400)
    parser.add_argument("--mixed-requests", type=int, default=800)
    parser.add_argument("--sample-interval", type=float, default=30.0)
    parser.add_argument("--stop-file", default="")
    parser.add_argument("--items", type=int, default=100)
    parser.add_argument("--queue-configs", default="4")
    parser.add_argument("--fake-llm-latency-ms", type=float, default=20.0)
    args = parser.parse_args(argv)
    if args.mode == "soak":
        args.duration_seconds = args.duration_seconds or 1800.0
        args.insight_port = args.insight_port or 28121
        args.news_port = args.news_port or 28122
        args.users = args.users or 1
    elif args.mode == "mixed":
        args.duration_seconds = args.duration_seconds or 7200.0
        args.insight_port = args.insight_port or 28131
        args.news_port = args.news_port or 28132
        args.users = args.users or 4
    elif args.mode == "http":
        args.insight_port = args.insight_port or 28111
        args.news_port = args.news_port or 28112
        args.users = args.users or 2
        args.duration_seconds = 0.0
    elif args.mode == "smoke":
        args.insight_port = args.insight_port or 28101
        args.news_port = args.news_port or 28102
        args.users = args.users or 1
    elif args.mode == "queue":
        args.insight_port = args.insight_port or 28141
        args.fake_llm_port = args.fake_llm_port or 28143
    guard_port(args.insight_port)
    if args.mode != "queue":
        guard_port(args.news_port)
    if args.mode == "queue":
        guard_port(args.fake_llm_port)
    stamp = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    default_out = PERF_ROOT / "runs" / f"{stamp}-{args.mode}"
    run_dir = guard_out_dir(Path(args.out_dir)) if args.out_dir else guard_out_dir(default_out)
    run_dir.mkdir(parents=True, exist_ok=True)
    # dataset/copy setup
    try:
        if args.mode == "queue":
            return run_queue_mode(run_dir, args)
        datasets = ensure_datasets()
        _write_json_atomic(run_dir / "metadata.json", {
            "mode": args.mode, "created_at": now_iso(), "machine": machine_info(),
            "dataset": {k: (v if k in ("rows", "seed", "database_digest", "dataset_digest", "status_counts") else None) for k, v in datasets["insight"].items() if k in ("rows", "seed", "database_digest", "status_counts")},
            "news_dataset": {k: datasets["news"].get(k) for k in ("rows", "seed", "dataset_digest", "status_counts")},
            "arguments": {k: v for k, v in vars(args).items() if "password" not in k.lower() and "key" not in k.lower() and "token" not in k.lower()},
        })
        if args.mode == "smoke":
            return run_smoke_mode(run_dir, datasets, args)
        if args.mode == "http":
            return run_http_mode(run_dir, datasets, args)
        return run_long_mode(run_dir, datasets, args, args.mode)
    except Exception as exc:
        tb = traceback.format_exc(limit=8)
        try:
            _write_json_atomic(run_dir / "error.json", {"mode": args.mode, "timestamp": now_iso(), "error_type": type(exc).__name__, "error": str(exc), "traceback_tail": tb[-2000:]})
        except Exception:
            pass
        print(f"ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
