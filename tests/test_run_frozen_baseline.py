"""冻结 LLM baseline 运行器的离线单元测试（fake LLM，不触真实网络）。"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parent.parent
TOOLS_DIR = ROOT / "tools"
if str(TOOLS_DIR) not in sys.path:
    sys.path.insert(0, str(TOOLS_DIR))

import run_frozen_baseline as rfb  # noqa: E402

from app.llm import LLMError  # noqa: E402
from app.settings import Settings  # noqa: E402

VOCAB = ROOT / "app" / "vocab"


class FakeResponse:
    def __init__(self, status_code: int, payload: dict | None = None, headers: dict | None = None):
        self.status_code = status_code
        self._payload = payload if payload is not None else {}
        self.headers = headers or {}

    def json(self):
        return self._payload


def openai_ok(content: dict, usage: dict | None = None) -> FakeResponse:
    body = {
        "choices": [{"message": {"content": json.dumps(content, ensure_ascii=False)}}],
        "usage": usage if usage is not None else {"prompt_tokens": 12, "completion_tokens": 4},
    }
    return FakeResponse(200, body)


class ScriptedLLM(rfb.RecordingLLM):
    """RecordingLLM with injected fake HTTP responder (no network)."""

    def __init__(self, settings: Settings, responder, *, sleep_fn=None):
        self.calls: list[dict] = []
        self._responder = responder
        super().__init__(
            settings,
            http_client=object(),
            sleep_fn=sleep_fn or (lambda _s: None),
            rand_fn=lambda: 0.5,
        )

    def _post(self, url, payload, headers):
        self.calls.append(payload)
        return self._responder(payload)


def make_settings(tmp_path: Path) -> Settings:
    return Settings(
        llm_api_key="unit-test-secret",
        llm_base_url="https://offline.invalid/v1",
        llm_model="group/freemodel",
        llm_temperature=0.1,
        llm_timeout=5.0,
        llm_max_concurrency=3,
        llm_model_max_concurrency=3,
        llm_kill_switch=False,
        news_source_mode="live",
        data_dir=tmp_path,
        vocab_dir=VOCAB,
    )


def write_env(tmp_path: Path) -> Path:
    env = tmp_path / ".env"
    env.write_text(
        "\n".join([
            "LLM_API_KEY=unit-test-secret",
            "LLM_BASE_URL=https://offline.invalid/v1",
            "LLM_MODEL=group/freemodel",
            "LLM_TEMPERATURE=0.1",
            "LLM_TIMEOUT=5",
            "UNRELATED_KEY=should-not-be-exposed",
        ]) + "\n",
        encoding="utf-8",
    )
    return env


def write_dataset(tmp_path: Path, n: int = 2) -> tuple[Path, Path, list[dict]]:
    gold = tmp_path / "gold"
    gold.mkdir(parents=True, exist_ok=True)
    body = "合成测试正文，包含申报条件与截止时间，用于离线单元测试。" * 4
    arts: list[dict] = []
    manifests: list[dict] = []
    for i in range(n):
        ah = "sha256:" + format(i + 1, "064x")
        arts.append({
            "article_hash": ah,
            "record_id": f"rec-{i}",
            "article_id": f"art-{i}",
            "source": "synthetic-source",
            "source_id": "src-test",
            "title": f"合成测试标题{i}",
            "body": body,
            "body_html": "<p>" + body + "</p>",
            "published_at": "2026-12-01T10:00:00+08:00",
            "stratum": {"category": "project_application" if i == 0 else "other"},
        })
        manifests.append({
            "article_hash": ah,
            "record_id": f"rec-{i}",
            "split": "test",
            "stratum": {"category": "project_application" if i == 0 else "other"},
        })
    articles_path = gold / "articles.private.jsonl"
    manifest_path = gold / "manifest.private.jsonl"
    articles_path.write_text(
        "\n".join(json.dumps(r, ensure_ascii=False) for r in arts) + "\n", encoding="utf-8"
    )
    manifest_path.write_text(
        "\n".join(json.dumps(r, ensure_ascii=False) for r in manifests) + "\n", encoding="utf-8"
    )
    return articles_path, manifest_path, arts


def default_responder(payload: dict) -> FakeResponse:
    system = payload["messages"][0]["content"]
    if "同时完成两个维度" in system:
        return openai_ok({
            "category": {"id": "project_application", "confidence": 0.9, "evidence": "e"},
            "industry": {"id": "next_gen_it", "confidence": 0.8, "evidence": "e"},
        })
    if "语义相关性" in system:
        return openai_ok({"score": 80, "reason": "r"})
    if "预设标签" in system:
        return openai_ok({"tags": [{"id": "project_application", "confidence": 0.9, "evidence": "e"}]})
    if "新闻信息抽取员" in system:
        return openai_ok({"fields": {
            "program_name": {"value": "合成项目", "raw_text": "合成", "confidence": 0.9},
        }})
    if "实际决策价值" in system or "value_score" in system:
        return openai_ok({
            "value_score": 85,
            "category_fit": 90,
            "suggested_category": "project_application",
            "reason": "r",
            "evidence": "e",
        })
    raise AssertionError("unknown prompt")


def make_args(tmp_path: Path, articles_path: Path, manifest_path: Path, env: Path,
              out_dir: Path, extra: list[str] | None = None):
    parser = rfb.build_arg_parser()
    argv = [
        "--gold-dir", str(tmp_path / "gold"),
        "--articles", str(articles_path),
        "--manifest", str(manifest_path),
        "--out-dir", str(out_dir),
        "--env-file", str(env),
        "--split", "all",
        "--concurrency", "2",
    ] + (extra or [])
    return parser.parse_args(argv)


def test_parse_env_and_load_llm_config(tmp_path):
    env = tmp_path / ".env"
    env.write_text(
        "export LLM_API_KEY=\"k\"\nLLM_BASE_URL='https://x.invalid/v1'\n"
        "LLM_MODEL=group/freemodel\nLLM_TEMPERATURE=0.1\nOTHER=1\n",
        encoding="utf-8",
    )
    parsed = rfb.parse_env_file(env)
    assert parsed["LLM_API_KEY"] == "k"
    assert parsed["LLM_BASE_URL"] == "https://x.invalid/v1"
    cfg, path, names = rfb.load_llm_config([env])
    assert path == env
    assert cfg["model"] == "group/freemodel"
    assert cfg["temperature"] == 0.1
    assert "LLM_API_KEY" in names and "OTHER" not in names
    missing = tmp_path / "missing.env"
    missing.write_text("LLM_MODEL=group/freemodel\n", encoding="utf-8")
    with pytest.raises(rfb.BaselineConfigError) as exc:
        rfb.load_llm_config([missing])
    assert "LLM_API_KEY" in str(exc.value)


def test_recording_llm_retry_usage_and_client_error(tmp_path):
    settings = make_settings(tmp_path)
    responses = [
        FakeResponse(429, {}, {"retry-after": "0"}),
        openai_ok({"score": 50}, {"prompt_tokens": 10, "completion_tokens": 3}),
    ]
    sleeps: list[float] = []

    def responder(payload):
        return responses.pop(0)

    client = ScriptedLLM(settings, responder, sleep_fn=sleeps.append)
    client.begin_stage()
    result = client.chat_json("sys", "user", retries=1)
    attempts, raw = client.end_stage()
    assert result == {"score": 50}
    assert raw == {"score": 50}
    assert [a["status"] for a in attempts] == ["429", "success"]
    assert attempts[0]["error_category"] == "429"
    assert attempts[0]["usage"]["estimated"] is True
    assert attempts[1]["usage"]["estimated"] is False
    assert attempts[1]["usage"]["input_tokens"] == 10
    assert sleeps and abs(sleeps[0] - 0.1) < 1e-9

    client2 = ScriptedLLM(settings, lambda payload: FakeResponse(401, {}))
    client2.begin_stage()
    with pytest.raises(LLMError) as exc:
        client2.chat_json("sys", "user", retries=2)
    attempts2, _ = client2.end_stage()
    assert exc.value.status == "client_error"
    assert len(attempts2) == 1

    calls = {"n": 0}

    def timeout_then_ok(payload):
        calls["n"] += 1
        if calls["n"] == 1:
            raise httpx.ReadTimeout("timeout")
        return openai_ok({"ok": True})

    client3 = ScriptedLLM(settings, timeout_then_ok)
    client3.begin_stage()
    assert client3.chat_json("sys", "user", retries=1) == {"ok": True}
    attempts3, _ = client3.end_stage()
    assert [a["status"] for a in attempts3] == ["timeout", "success"]


def test_run_baseline_fake_end_to_end_and_resume(tmp_path):
    articles_path, manifest_path, _arts = write_dataset(tmp_path, n=2)
    env = write_env(tmp_path)
    out_dir = tmp_path / "baseline"
    calls: list[dict] = []

    def responder(payload):
        calls.append(payload)
        system = payload["messages"][0]["content"]
        if "同时完成两个维度" in system:
            # Distinguish synthetic article 0/1 by user content markers.
            user = payload["messages"][1]["content"]
            cat = "other" if "合成测试标题1" in user else "project_application"
            ind = "other" if cat == "other" else "next_gen_it"
            return openai_ok({
                "category": {"id": cat, "confidence": 0.9, "evidence": "e"},
                "industry": {"id": ind, "confidence": 0.8, "evidence": "e"},
            })
        return default_responder(payload)

    factory_calls = {"n": 0}

    def factory(settings):
        factory_calls["n"] += 1
        return ScriptedLLM(settings, responder)

    args = make_args(tmp_path, articles_path, manifest_path, env, out_dir)
    assert rfb.run_baseline(args, client_factory=factory) == 0

    results = [
        json.loads(line) for line in (out_dir / "results.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    assert len(results) == 10
    by_key = {(r["article_hash"], r["stage"]): r for r in results}
    ah0 = "sha256:" + format(1, "064x")
    ah1 = "sha256:" + format(2, "064x")
    for stage in ("classify", "relevance", "tags", "extract", "value"):
        assert by_key[(ah0, stage)]["status"] == "success"
        assert by_key[(ah0, stage)]["engine"] == "llm"
        assert by_key[(ah0, stage)]["parse_ok"] is True
    assert by_key[(ah0, "extract")]["output"]["results"][0]["schema_id"] == "project_application"
    assert by_key[(ah1, "classify")]["status"] == "success"
    assert by_key[(ah1, "relevance")]["status"] == "success"
    assert by_key[(ah1, "tags")]["status"] == "deterministic"
    assert by_key[(ah1, "tags")]["engine"] == "deterministic"
    assert by_key[(ah1, "tags")]["llm_called"] is False
    assert by_key[(ah1, "extract")]["status"] == "not_applicable"
    assert by_key[(ah1, "value")]["status"] == "deterministic"
    assert by_key[(ah1, "value")]["llm_called"] is False
    # project article: classify/relevance/tags/extract/value = 5; other: classify+relevance only = 2
    assert len(calls) == 7

    # Real sample content / prompts must not be persisted into stage records.
    dumped = json.dumps(results, ensure_ascii=False)
    assert "合成测试正文" not in dumped
    assert "合成测试标题" not in dumped
    assert "你是新闻" not in dumped
    assert "unit-test-secret" not in dumped

    progress = json.loads((out_dir / "progress.json").read_text(encoding="utf-8"))
    assert progress["status"] == "completed"
    assert progress["overall"]["articles_complete"] == 2
    assert progress["by_split"]["test"]["articles"] == 2
    assert progress["usage_all_records"]["input_tokens"] > 0

    cfg_raw = (out_dir / "config.json").read_text(encoding="utf-8")
    assert "unit-test-secret" not in cfg_raw
    assert "offline.invalid" not in cfg_raw
    cfg = json.loads(cfg_raw)
    assert cfg["model"] == "group/freemodel"
    assert cfg["temperature"] == 0.1
    assert "LLM_API_KEY" in cfg["env_key_names_present"]

    # Resume: nothing missing -> no new LLM calls and no new lines.
    calls_before = len(calls)
    args2 = make_args(tmp_path, articles_path, manifest_path, env, out_dir)
    assert rfb.run_baseline(args2, client_factory=factory) == 0
    assert len(calls) == calls_before
    lines_after = (out_dir / "results.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(lines_after) == 10


def test_failure_not_masqueraded_and_retry_failed(tmp_path):
    articles_path, manifest_path, _arts = write_dataset(tmp_path, n=1)
    env = write_env(tmp_path)
    out_dir = tmp_path / "baseline"
    state = {"fail_relevance": True, "calls": 0}

    def responder(payload):
        state["calls"] += 1
        system = payload["messages"][0]["content"]
        if "语义相关性" in system and state["fail_relevance"]:
            return FakeResponse(503, {})
        return default_responder(payload)

    def factory(settings):
        return ScriptedLLM(settings, responder, sleep_fn=lambda _s: None)

    args = make_args(tmp_path, articles_path, manifest_path, env, out_dir)
    rc = rfb.run_baseline(args, client_factory=factory)
    assert rc == 1
    records = [
        json.loads(line) for line in (out_dir / "results.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    rel = [r for r in records if r["stage"] == "relevance"][0]
    assert rel["status"] == "failure"
    assert rel["engine"] == "failure"
    assert rel["parse_ok"] is False
    assert rel["output"] is None
    assert rel["error_category"] == "5xx"
    assert rel["attempt_count"] == 2  # relevance uses retries=1 => 2 attempts

    # Default resume skips existing failure records.
    state["calls"] = 0
    args_skip = make_args(tmp_path, articles_path, manifest_path, env, out_dir)
    assert rfb.run_baseline(args_skip, client_factory=factory) == 1
    assert state["calls"] == 0

    # --retry-failed retries only the failed stage.
    state["fail_relevance"] = False
    state["calls"] = 0
    args_retry = make_args(
        tmp_path, articles_path, manifest_path, env, out_dir, ["--retry-failed"]
    )
    assert rfb.run_baseline(args_retry, client_factory=factory) == 0
    assert state["calls"] == 1
    lines = (out_dir / "results.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(lines) == 6
    latest = {}
    for line in lines:
        rec = json.loads(line)
        latest[(rec["article_hash"], rec["stage"])] = rec
    rel_latest = latest[(records[0]["article_hash"], "relevance")]
    assert rel_latest["status"] == "success"
    progress = json.loads((out_dir / "progress.json").read_text(encoding="utf-8"))
    assert progress["counts"]["failure"] == 0
    assert progress["overall"]["articles_complete"] == 1
    assert progress["usage_all_records"]["records"] == 6


def test_schema_invalid_marks_classify_failure_and_blocks_downstream(tmp_path):
    articles_path, manifest_path, _arts = write_dataset(tmp_path, n=1)
    env = write_env(tmp_path)
    out_dir = tmp_path / "baseline"
    calls = {"n": 0}

    def responder(payload):
        calls["n"] += 1
        system = payload["messages"][0]["content"]
        if "同时完成两个维度" in system:
            return openai_ok({
                "category": {"id": "not_a_real_category", "confidence": 0.9, "evidence": "e"},
                "industry": {"id": "other", "confidence": 0.5, "evidence": "e"},
            })
        return default_responder(payload)

    def factory(settings):
        return ScriptedLLM(settings, responder)

    args = make_args(tmp_path, articles_path, manifest_path, env, out_dir)
    assert rfb.run_baseline(args, client_factory=factory) == 1
    assert calls["n"] == 1
    records = [
        json.loads(line) for line in (out_dir / "results.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    by_stage = {r["stage"]: r for r in records}
    assert by_stage["classify"]["status"] == "failure"
    assert by_stage["classify"]["error_category"] == "schema_invalid"
    assert by_stage["classify"]["output"] is None
    for stage in ("relevance", "tags", "extract", "value"):
        assert by_stage[stage]["status"] == "blocked"
        assert by_stage[stage]["error_category"] == "upstream_classify_failed"
        assert by_stage[stage]["llm_called"] is False
    progress = json.loads((out_dir / "progress.json").read_text(encoding="utf-8"))
    assert progress["counts"]["blocked"] == 4
    assert progress["overall"]["articles_complete"] == 0


def test_dry_run_writes_nothing(tmp_path):
    articles_path, manifest_path, _arts = write_dataset(tmp_path, n=2)
    env = write_env(tmp_path)
    out_dir = tmp_path / "baseline-dry"
    args = make_args(tmp_path, articles_path, manifest_path, env, out_dir, ["--dry-run"])
    assert rfb.run_baseline(args) == 0
    assert not out_dir.exists()


def test_missing_api_key_fails_without_fake_results(tmp_path):
    articles_path, manifest_path, _arts = write_dataset(tmp_path, n=1)
    env = tmp_path / ".env"
    env.write_text("LLM_MODEL=group/freemodel\nLLM_BASE_URL=https://offline.invalid/v1\n",
                   encoding="utf-8")
    out_dir = tmp_path / "baseline-missing"
    args = make_args(tmp_path, articles_path, manifest_path, env, out_dir)
    assert rfb.run_baseline(args) == 2
    assert not (out_dir / "results.jsonl").exists()


def test_article_specific_http_400_does_not_abort_batch(tmp_path):
    articles_path, manifest_path, _arts = write_dataset(tmp_path, n=2)
    env = write_env(tmp_path)
    out_dir = tmp_path / "baseline-400"
    calls = {"n": 0}

    def responder(payload):
        calls["n"] += 1
        system = payload["messages"][0]["content"]
        user = payload["messages"][1]["content"]
        if "同时完成两个维度" in system and "合成测试标题0" in user:
            return FakeResponse(400, {})
        return default_responder(payload)

    def factory(settings):
        return ScriptedLLM(settings, responder)

    args = make_args(tmp_path, articles_path, manifest_path, env, out_dir)
    assert rfb.run_baseline(args, client_factory=factory) == 1
    assert calls["n"] == 6  # bad article: 1 classify attempt; good article: 5 stages
    records = [
        json.loads(line) for line in (out_dir / "results.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    by_article: dict[str, dict[str, dict]] = {}
    for rec in records:
        by_article.setdefault(rec["article_hash"], {})[rec["stage"]] = rec
    bad_hash = "sha256:" + format(1, "064x")
    good_hash = "sha256:" + format(2, "064x")
    assert by_article[bad_hash]["classify"]["status"] == "failure"
    assert by_article[bad_hash]["classify"]["error_category"] == "client_error"
    assert by_article[bad_hash]["relevance"]["status"] == "blocked"
    for stage in ("classify", "relevance", "tags", "extract", "value"):
        assert by_article[good_hash][stage]["status"] == "success"
    progress = json.loads((out_dir / "progress.json").read_text(encoding="utf-8"))
    assert progress["abort_reason"] is None
