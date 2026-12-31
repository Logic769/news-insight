"""API 基准脚本：回环/端口守卫、固定请求分布、统计与本地 stub 端到端。"""
from __future__ import annotations

import json
import socket
import subprocess
import sys
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest


def test_validate_base_url_only_allows_isolated_loopback(bench_mod) -> None:
    assert bench_mod.validate_base_url("http://127.0.0.1:28021") == "http://127.0.0.1:28021"
    assert bench_mod.validate_base_url("http://localhost:18020") == "http://localhost:18020"
    assert bench_mod.validate_base_url("http://[::1]:28021/") == "http://[::1]:28021"
    bad = [
        "https://127.0.0.1:28021",
        "http://127.0.0.1:8020",
        "http://127.0.0.1:8000",
        "http://127.0.0.1:80",
        "http://127.0.0.1:443",
        "http://127.0.0.1",
        "http://127.0.0.1:17999",
        "http://127.0.0.1:30000",
        "http://10.0.0.1:28021",
        "http://127.0.0.2:28021",
        "http://example.com:28021",
        "http://0.0.0.0:28021",
        "http://user:pass@127.0.0.1:28021",
        "http://127.0.0.1:28021/api",
        "http://127.0.0.1:28021?x=1",
        "",
    ]
    for url in bad:
        with pytest.raises(bench_mod.BenchError):
            bench_mod.validate_base_url(url)


def test_request_distribution_matches_fixed_weights(bench_mod) -> None:
    expected = {name: weight for name, weight in bench_mod.SCENARIO_SPECS}
    counts = bench_mod._allocate_counts(400)
    assert counts == expected
    assert sum(counts.values()) == 400
    for total in (0, 1, 7, 16, 30, 399, 401, 1000):
        allocated = bench_mod._allocate_counts(total)
        assert sum(allocated.values()) == total
        assert set(allocated) == set(expected)
    warmup, schedule = bench_mod.build_schedule(
        "http://127.0.0.1:28021", rows=5000, article_ids=["id-a", "id-b"],
        requests_total=400, warmup=30, seed=bench_mod.DEFAULT_SEED,
    )
    assert len(warmup) == 30 and len(schedule) == 400
    assert {name for name, _ in schedule} == set(expected)
    for name, url in schedule:
        assert url.startswith("http://127.0.0.1:28021/")
        if name == "detail":
            assert url.rsplit("/", 1)[-1] in {"id-a", "id-b"}
        if name == "search_keyword":
            assert "mode=keyword" in url and "q=" in url
        if name == "list_page10":
            assert "offset=180" in url and "sort=published_desc" in url
    warmup_b, schedule_b = bench_mod.build_schedule(
        "http://127.0.0.1:28021", rows=5000, article_ids=["id-a", "id-b"],
        requests_total=400, warmup=30, seed=bench_mod.DEFAULT_SEED,
    )
    assert warmup == warmup_b and schedule == schedule_b
    _, schedule_c = bench_mod.build_schedule(
        "http://127.0.0.1:28021", rows=5000, article_ids=["id-a", "id-b"],
        requests_total=400, warmup=30, seed=123,
    )
    assert schedule_c != schedule


def test_percentile_and_summarize_entries(bench_mod) -> None:
    assert bench_mod.percentile([], 50) is None
    assert bench_mod.percentile([5.0], 95) == 5.0
    assert bench_mod.percentile([1.0, 2.0, 3.0, 4.0, 100.0], 50) == 3.0
    assert bench_mod.percentile([1.0, 2.0, 3.0, 4.0, 100.0], 95) == pytest.approx(80.8)
    entries = [
        {"scenario": "a", "ms": 10.0, "ok": True, "status": 200, "error": ""},
        {"scenario": "a", "ms": 20.0, "ok": True, "status": 200, "error": ""},
        {"scenario": "a", "ms": 30.0, "ok": False, "status": 500, "error": "http_500"},
    ]
    summary = bench_mod.summarize_entries(entries)
    assert summary["requests"] == 3
    assert summary["success"] == 2
    assert summary["errors"] == 1
    assert summary["error_rate"] == pytest.approx(1 / 3, abs=1e-6)
    assert summary["mean_ms"] == 15.0
    assert summary["p50_ms"] == pytest.approx(15.0)
    assert summary["max_ms"] == 20.0
    assert summary["status_counts"] == {"200": 2, "500": 1}
    assert bench_mod.summarize_entries([])["requests"] == 0


def test_sanitized_env_drops_keys_and_proxies(bench_mod, monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setenv("HTTP_PROXY", "http://proxy.invalid:8080")
    monkeypatch.setenv("https_proxy", "http://proxy.invalid:8080")
    monkeypatch.setenv("ALL_PROXY", "socks5://proxy.invalid:1080")
    monkeypatch.setenv("NO_PROXY", "localhost,[::1]")
    monkeypatch.setenv("LLM_API_KEY", "sk-fake-secret-value")
    monkeypatch.setenv("INSIGHT_API_KEY", "fake-insight-key")
    monkeypatch.setenv("NEWS_API_KEY", "fake-news-key")
    monkeypatch.setenv("INSIGHT_ADMIN_PASSWORD", "fake-admin-password")
    monkeypatch.setenv("DEEPSEEK_API_KEY", "sk-fake-deepseek")
    monkeypatch.setenv("OPENAI_API_KEY", "sk-fake-openai")
    monkeypatch.setenv("GITHUB_TOKEN", "fake-github-token")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "fake-aws-secret")
    monkeypatch.setenv("MY_CUSTOM_PASSWORD", "fake-custom-password")
    monkeypatch.setenv("SERVICE_CREDENTIALS", "fake-credentials")
    monkeypatch.setenv("SESSION_COOKIE", "fake-cookie")
    monkeypatch.setenv("SSH_AUTH_SOCK", "fake-auth-sock")
    monkeypatch.setenv("DB_PASS", "fake-db-pass")
    monkeypatch.setenv("KEEP_ME_VAR", "keep-this-value")
    env = bench_mod._sanitized_env(tmp_path / "data")
    lowered = {key.lower(): value for key, value in env.items()}
    for key in (
        "http_proxy", "https_proxy", "all_proxy", "no_proxy", "llm_api_key", "insight_api_key",
        "news_api_key", "insight_admin_password", "deepseek_api_key", "openai_api_key",
        "github_token", "aws_secret_access_key", "my_custom_password", "service_credentials",
        "session_cookie", "ssh_auth_sock", "db_pass",
    ):
        assert key not in lowered or lowered[key] == ""
    serialized = json.dumps(env)
    for secret in (
        "sk-fake-secret-value", "fake-insight-key", "fake-news-key", "fake-admin-password",
        "sk-fake-deepseek", "sk-fake-openai", "fake-github-token", "fake-aws-secret",
        "fake-custom-password", "fake-credentials", "fake-cookie", "fake-auth-sock",
        "fake-db-pass", "proxy.invalid",
    ):
        assert secret not in serialized
    assert env.get("KEEP_ME_VAR") == "keep-this-value"
    assert env["DATA_DIR"] == str(tmp_path / "data")
    assert env["NEWS_SOURCE_MODE"] == "demo"
    assert env["RETENTION_DAYS"] == "0"
    assert not env.get("LLM_API_KEY")
    assert not env.get("INSIGHT_API_KEY")
    # 真实子进程继承的 env 同样不能带任何敏感值
    proc = subprocess.run(
        [sys.executable, "-c", "import json, os; print(json.dumps(dict(os.environ)))"],
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    assert proc.returncode == 0
    child_env = json.loads(proc.stdout)
    child_serialized = json.dumps(child_env)
    for secret in ("sk-fake-secret-value", "fake-admin-password", "sk-fake-deepseek", "sk-fake-openai", "fake-github-token"):
        assert secret not in child_serialized
    assert child_env.get("KEEP_ME_VAR") == "keep-this-value"
    assert child_env.get("DATA_DIR") == str(tmp_path / "data")


def test_report_name_guard_and_final_path_inside_out_dir(bench_mod, tmp_path: Path) -> None:
    report = {
        "isolation": {}, "config": {}, "machine": {}, "overall": {},
        "warmup": {"stats": {}}, "scenarios": {}, "sqlite_schema": None,
    }
    out_dir = tmp_path / "bench"
    for bad_name in ("../escaped", "..", ".hidden", "a/b", "a\\b", "name.", "a..b", "", "x" * 65, "CON", "com1.txt"):
        with pytest.raises(bench_mod.BenchError):
            bench_mod._validate_report_name(bad_name)
        with pytest.raises(bench_mod.BenchError):
            bench_mod.write_reports(report, out_dir, bad_name)
    with pytest.raises(bench_mod.BenchError):
        bench_mod.write_reports(report, out_dir, str(tmp_path / "absolute"))
    assert not (tmp_path / "escaped.json").exists()
    assert not (tmp_path / "escaped.md").exists()
    assert not (out_dir / "escaped.json").exists()

    for good in ("benchmark", "run-1.v2_x", "A"):
        assert bench_mod._validate_report_name(good) == good
    json_path, md_path = bench_mod.write_reports(report, out_dir, "run-1.v2_x")
    target = out_dir.resolve()
    assert json_path == (target / "run-1.v2_x.json").resolve()
    assert md_path == (target / "run-1.v2_x.md").resolve()
    assert json_path.parent == target and md_path.parent == target
    assert json_path.exists() and md_path.exists()


def test_cli_rejects_traversal_name_before_running(bench_mod, tmp_path: Path, capsys) -> None:
    out_dir = tmp_path / "cli-out"
    rc = bench_mod.main([
        "--out-dir", str(out_dir),
        "--name", "../../data/leak",
        "--base-url", "http://127.0.0.1:28021",
    ])
    assert rc == 2
    assert "name" in capsys.readouterr().err
    assert not (tmp_path / "data").exists()
    assert not out_dir.exists()


def test_output_dir_guard(bench_mod, repo_root: Path, tmp_path: Path) -> None:
    for protected in (repo_root / "data", repo_root / "data_live", repo_root / "backups", repo_root / "fixtures"):
        with pytest.raises(bench_mod.BenchError):
            bench_mod._guard_output_dir(protected)
    assert bench_mod._guard_output_dir(tmp_path / "bench") == (tmp_path / "bench").resolve()


class _StubHandler(BaseHTTPRequestHandler):
    total_rows = 12
    request_count = 0

    def log_message(self, format: str, *args) -> None:  # noqa: A002
        return

    def _send(self, payload: dict, status: int = 200) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802
        type(self).request_count += 1
        parsed = urlsplit(self.path)
        if parsed.path == "/health":
            self._send({"status": "ok"})
            return
        if parsed.path == "/v1/articles":
            qs = parse_qs(parsed.query)
            limit = int(qs.get("limit", ["20"])[0])
            ids = [f"aid-{i}" for i in range(type(self).total_rows)]
            data = [{"article_id": aid} for aid in ids[:limit]]
            self._send({"code": 0, "msg": "ok", "data": data, "meta": {"total": type(self).total_rows, "limit": limit, "offset": 0}})
            return
        if parsed.path.startswith("/v1/articles/"):
            self._send({"code": 0, "msg": "ok", "data": {"article_id": parsed.path.rsplit("/", 1)[-1]}})
            return
        if parsed.path == "/v1/search":
            self._send({"code": 0, "msg": "ok", "data": {"groups": [], "total": 0}})
            return
        self._send({"code": 40400, "msg": "not found", "data": None}, status=404)


def _free_port(bench_mod) -> int:
    for port in range(28100, 28200):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                sock.bind(("127.0.0.1", port))
            except OSError:
                continue
            return port
    raise RuntimeError("no free port")


@contextmanager
def _stub_server(total_rows: int = 12):
    port = _free_port(__import__("benchmark_api"))
    handler = type("StubHandler", (_StubHandler,), {"total_rows": total_rows, "request_count": 0})
    server = ThreadingHTTPServer(("127.0.0.1", port), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{port}", handler
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)


def test_run_external_against_local_stub(bench_mod, tmp_path: Path) -> None:
    with _stub_server(12) as (base_url, handler):
        report = bench_mod.run_external(
            base_url, rows=12, concurrency=3, warmup=2, requests_total=18, timeout=2.0, seed=123,
        )
        assert handler.request_count >= 18
    assert report["isolation"]["mode"] == "external"
    assert report["isolation"]["loopback"] is True
    assert report["isolation"]["verified_rows"] == 12
    assert report["isolation"]["expected_rows"] == 12
    assert report["isolation"]["preflight_verified"] is True
    assert report["isolation"]["llm_calls_allowed"] is False
    assert report["isolation"]["auth_mode"] == "none"
    assert report["sqlite_schema"] is None
    assert "sqlite_schema_note" in report
    assert report["config"]["request_counts"] == bench_mod._allocate_counts(18)
    assert report["config"]["concurrency"] == 3
    assert report["overall"]["requests"] == 18
    assert report["overall"]["success"] == 18
    assert report["overall"]["errors"] == 0
    assert report["warmup"]["requests"] == 2
    assert set(report["scenarios"]) == {name for name, _ in bench_mod.SCENARIO_SPECS}
    assert report["machine"]["python_version"]
    json_path, md_path = bench_mod.write_reports(report, tmp_path / "out", "bench")
    md_text = md_path.read_text(encoding="utf-8")
    assert "API 隔离基准报告" in md_text
    assert "总体结果" in md_text
    assert "分场景结果" in md_text
    saved = json.loads(json_path.read_text(encoding="utf-8"))
    assert saved["overall"]["requests"] == 18


def test_run_external_rejects_unexpected_dataset_size(bench_mod) -> None:
    with _stub_server(13) as (base_url, _handler):
        with pytest.raises(bench_mod.BenchError, match="拒绝"):
            bench_mod.run_external(base_url, rows=12, concurrency=2, warmup=1, requests_total=6, timeout=2.0)


def test_cli_with_stub_and_production_url_rejection(bench_mod, tmp_path: Path, capsys) -> None:
    with _stub_server(12) as (base_url, _handler):
        rc = bench_mod.main([
            "--base-url", base_url, "--rows", "12", "--warmup", "1",
            "--requests-total", "7", "--concurrency", "2", "--timeout", "2",
            "--out-dir", str(tmp_path / "cli"), "--name", "stub",
        ])
        assert rc == 0
        out = json.loads(capsys.readouterr().out)
        assert out["requests"] == 7
        assert (tmp_path / "cli" / "stub.json").exists()
        assert (tmp_path / "cli" / "stub.md").exists()
        assert "stub" in Path(out["json"]).name
    rc_bad = bench_mod.main([
        "--base-url", "http://127.0.0.1:8020", "--rows", "12",
        "--out-dir", str(tmp_path / "cli"),
    ])
    assert rc_bad == 2
    assert "生产" in capsys.readouterr().err


def test_self_hosted_isolated_smoke(bench_mod) -> None:
    port = _free_port(bench_mod)
    report = bench_mod.run_self_hosted(
        port=port, rows=120, concurrency=2, warmup=1, requests_total=8, timeout=5.0, seed=7,
    )
    assert report["isolation"]["mode"] == "self_hosted"
    assert report["isolation"]["loopback"] is True
    assert report["isolation"]["verified_rows"] == 120
    assert report["isolation"]["preflight_verified"] is True
    assert report["isolation"]["dataset_digest"].startswith("sha256:")
    assert report["isolation"]["llm_calls_allowed"] is False
    schema = report["sqlite_schema"]
    assert isinstance(schema, dict)
    assert schema["user_version"] >= 1
    assert "analyzed_articles" in schema["tables"]
    assert "idx_analyzed_category" in schema["indexes"]
    assert "body_html" in schema["columns"]["analyzed_articles"]
    assert "sqlite_version" in schema
    assert report["overall"]["requests"] == 8
    assert report["overall"]["errors"] == 0
