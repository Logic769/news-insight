"""WP1 冻结 LLM baseline 运行器（仅受控本地输出，不写生产库）。

约定：
- 只从 --env-file 读取 LLM_* 配置到内存，不打印/落盘 API key 或 base URL；
- 清空代理相关环境变量（HTTPX trust_env=False），低并发 2-4；
- 直接调用现有冻结 prompt/schema/version 常量的解析函数，不修改生产 prompt/规则；
- 失败与规则回退不伪装成 LLM 成功：LLMError/结构校验失败记 failure，可 --retry-failed 单阶段重试；
- 输出只写 out_dir：config.json / progress.json / results.jsonl / run.log（不含正文/标题/URL/密钥）。
"""

from __future__ import annotations

import argparse
import collections
import concurrent.futures
import contextlib
import dataclasses
import datetime as dt
import hashlib
import json
import logging
import math
import os
import random
import subprocess
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

_TOOLS_DIR = Path(__file__).resolve().parent
_ROOT = _TOOLS_DIR.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

import httpx  # noqa: E402

from app import extraction, input_budget, tagging, telemetry, valuation  # noqa: E402
from app import relevance as relevance_mod  # noqa: E402
from app.extractors.base import RULE_VERSION  # noqa: E402
from app.llm import (  # noqa: E402
    LLMError,
    LLMPauseError,
    _extract_json,
    _extract_usage,
    _retry_after_seconds,
)
from app.settings import Settings  # noqa: E402

BASELINE_VERSION = "wp1-frozen-llm-baseline-1"
TOOL_VERSION = "wp1-frozen-baseline-runner-1"
STAGES = ("classify", "relevance", "tags", "extract", "value")
COMPLETE_STATUSES = frozenset({"success", "deterministic", "not_applicable"})
FAILURE_STATUSES = frozenset({"failure", "blocked"})
TRANSPORT_ERROR_CATEGORIES = frozenset({
    "timeout", "429", "5xx", "network_error", "client_error",
    "kill_switch", "unavailable", "circuit_open", "budget_rejected",
})
TRANSPORT_ABORT_CATEGORIES = frozenset({"client_error", "kill_switch", "unavailable"})
DEFAULT_CONCURRENCY = 3
MAX_CONCURRENCY = 4
ENV_CORE_KEYS = ("LLM_API_KEY", "LLM_BASE_URL", "LLM_MODEL", "LLM_TEMPERATURE", "LLM_TIMEOUT")
DEFAULT_ENV_FILES = (
    Path(r"E:\newsdocker\v3\.env"),
    _ROOT / ".env",
)
DEFAULT_GOLD_DIR = _ROOT / ".local" / "eval" / "gold"
DEFAULT_OUT_DIR = DEFAULT_GOLD_DIR / "baseline"
RUBRIC_CATEGORIES = (
    "project_application", "funding_subsidy", "talent_application",
    "industry_policy", "enterprise_certification", "other",
)

LOG = logging.getLogger("wp1_frozen_baseline")


class BaselineConfigError(RuntimeError):
    """配置缺失/非法；错误信息不得包含密钥或 base URL。"""


def _now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return "sha256:" + h.hexdigest()


def _sha256_text(text: str) -> str:
    return "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest()


def parse_env_file(path: Path) -> dict[str, str]:
    """Parse KEY=VALUE lines; values stay in memory only."""
    out: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export "):].strip()
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        out[key] = value
    return out


def load_llm_config(env_files: list[Path] | tuple[Path, ...]) -> tuple[dict[str, Any], Path, list[str]]:
    """Load only core LLM_* keys from the first readable env file with an API key."""
    last_problem = "no env file found"
    for path in env_files:
        if not path.exists():
            last_problem = f"env file missing: {path}"
            continue
        raw = parse_env_file(path)
        names_present = sorted(k for k in raw if k.startswith("LLM_"))
        missing = [k for k in ("LLM_API_KEY", "LLM_BASE_URL", "LLM_MODEL") if not raw.get(k)]
        if missing:
            last_problem = f"missing keys in {path}: {', '.join(missing)}"
            continue
        try:
            temperature = float(raw.get("LLM_TEMPERATURE", "0.1"))
            timeout = float(raw.get("LLM_TIMEOUT", "60") or "60")
        except ValueError as exc:
            raise BaselineConfigError(f"invalid numeric LLM config in {path}") from exc
        if not math.isfinite(temperature) or not math.isfinite(timeout) or timeout <= 0:
            raise BaselineConfigError(f"invalid numeric LLM config in {path}")
        cfg = {
            "api_key": raw["LLM_API_KEY"],
            "base_url": raw["LLM_BASE_URL"].rstrip("/"),
            "model": raw["LLM_MODEL"],
            "temperature": temperature,
            "timeout": timeout,
        }
        return cfg, path, names_present
    raise BaselineConfigError(last_problem)


def clear_proxy_env() -> None:
    """Remove every proxy-related env var (hosts inject HTTP(S)_PROXY/NO_PROXY)."""
    for key in list(os.environ):
        if "proxy" in key.lower():
            os.environ.pop(key, None)


def _ambient_env_key(key: str) -> bool:
    upper = key.upper()
    return (
        "PROXY" in upper
        or upper.startswith((
            "LLM_", "NEWS_", "EXTRACTION_", "TAG_", "RELEVANCE_", "VALUE_",
            "ANALYZE_", "INSIGHT_", "STAGE_", "INPUT_", "EMBEDDING_",
            "QUERY_EMBED_", "MAX_TAGS", "EXTRACT_", "LOCAL_",
        ))
    )


@contextlib.contextmanager
def _sanitized_env_scope():
    saved = dict(os.environ)
    try:
        for key in list(os.environ):
            if _ambient_env_key(key):
                os.environ.pop(key, None)
        yield
    finally:
        os.environ.clear()
        os.environ.update(saved)


def build_settings(cfg: dict[str, Any], out_dir: Path, concurrency: int,
                   vocab_dir: Path | None = None) -> Settings:
    return Settings(
        llm_base_url=str(cfg["base_url"]).rstrip("/"),
        llm_api_key=str(cfg["api_key"]),
        llm_model=str(cfg["model"]),
        llm_temperature=float(cfg["temperature"]),
        llm_timeout=float(cfg["timeout"]),
        llm_max_concurrency=max(1, int(concurrency)),
        llm_model_max_concurrency=max(1, int(concurrency)),
        llm_kill_switch=False,
        news_source_mode="live",
        data_dir=out_dir,
        vocab_dir=vocab_dir or (_ROOT / "app" / "vocab"),
    )


def _status_to_category(status: str, http_status: int | None = None) -> str:
    if status == "success":
        return ""
    if status == "timeout":
        return "timeout"
    if status == "429" or http_status == 429:
        return "429"
    if status == "5xx" or (http_status is not None and http_status >= 500):
        return "5xx"
    if status in ("parse_failed", "schema_invalid"):
        return "schema_invalid"
    if status == "network_error":
        return "network_error"
    if status == "client_error":
        return "client_error"
    if status in ("kill_switch", "unavailable", "circuit_open", "budget_rejected"):
        return status
    return "unknown_error"


def _zero_usage() -> dict[str, Any]:
    return {
        "input_tokens": 0,
        "output_tokens": 0,
        "cache_tokens": 0,
        "estimated": False,
        "provider_attempts": 0,
        "estimated_attempts": 0,
        "missing_usage_attempts": 0,
    }


def _usage_summary(attempts: list[dict[str, Any]]) -> dict[str, Any]:
    total = _zero_usage()
    for att in attempts:
        usage = att.get("usage") or {}
        total["input_tokens"] += int(usage.get("input_tokens") or 0)
        total["output_tokens"] += int(usage.get("output_tokens") or 0)
        total["cache_tokens"] += int(usage.get("cache_tokens") or 0)
        if usage.get("estimated"):
            total["estimated_attempts"] += 1
            total["estimated"] = True
        else:
            total["provider_attempts"] += 1
        if not usage.get("provider_usage", True):
            total["missing_usage_attempts"] += 1
    return total


class RecordingLLM:
    """Frozen transport matching app.llm.LLMClient.chat_json semantics, recording attempts."""

    def __init__(
        self,
        settings: Settings,
        *,
        http_client: Any | None = None,
        sleep_fn: Callable[[float], None] | None = None,
        rand_fn: Callable[[], float] | None = None,
    ) -> None:
        self.settings = settings
        self._client = http_client if http_client is not None else httpx.Client(
            timeout=settings.llm_timeout,
            trust_env=False,
            limits=httpx.Limits(
                max_connections=max(4, int(settings.llm_max_concurrency) * 2),
                max_keepalive_connections=max(2, int(settings.llm_max_concurrency)),
            ),
        )
        self._owns_client = http_client is None
        self._sleep = sleep_fn or time.sleep
        self._rand = rand_fn or random.random
        self._local = threading.local()

    @property
    def available(self) -> bool:
        return bool(self.settings.llm_api_key) and not self.settings.llm_kill_switch and (
            self.settings.news_source_mode != "demo"
        )

    def close(self) -> None:
        if self._owns_client:
            try:
                self._client.close()
            except Exception:
                pass

    def _ensure_local(self) -> None:
        if not hasattr(self._local, "attempts"):
            self._local.attempts = []
            self._local.last_raw = None

    def begin_stage(self) -> None:
        self._ensure_local()
        self._local.attempts = []
        self._local.last_raw = None

    def end_stage(self) -> tuple[list[dict[str, Any]], Any]:
        self._ensure_local()
        return list(self._local.attempts), self._local.last_raw

    def _post(self, url: str, payload: dict[str, Any], headers: dict[str, str]) -> Any:
        return self._client.post(url, json=payload, headers=headers)

    def chat_json(self, system: str, user: str, *, retries: int = 2) -> dict[str, Any]:
        self._ensure_local()
        if self.settings.llm_kill_switch:
            raise LLMError("LLM 已被 kill switch 禁用", status="kill_switch")
        if not self.available:
            raise LLMError("未配置 LLM_API_KEY", status="unavailable")
        url = f"{self.settings.llm_base_url}/chat/completions"
        payload = {
            "model": self.settings.llm_model,
            "temperature": self.settings.llm_temperature,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
            "response_format": {"type": "json_object"},
        }
        input_chars = len(system or "") + len(user or "")
        last_err: LLMError | None = None
        last_status = "error"
        last_http_status: int | None = None
        last_retry_after: float | None = None
        for attempt in range(retries + 1):
            started = time.monotonic()
            status = "error"
            http_status: int | None = None
            content = ""
            parsed: dict[str, Any] | None = None
            usage: dict[str, Any] | None = None
            retry_after: float | None = None
            try:
                resp = self._post(
                    url,
                    payload,
                    {
                        "Authorization": f"Bearer {self.settings.llm_api_key}",
                        "Content-Type": "application/json",
                    },
                )
            except httpx.TimeoutException:
                status = "timeout"
                last_err = LLMError("LLM 请求超时", status="timeout")
            except httpx.HTTPError:
                status = "network_error"
                last_err = LLMError("LLM 网络请求失败", status="network_error")
            else:
                http_status = int(resp.status_code)
                if resp.status_code < 400:
                    try:
                        data = resp.json()
                        if not isinstance(data, dict):
                            raise ValueError("response not object")
                        usage = _extract_usage(data)
                        content = data.get("choices", [{}])[0].get("message", {}).get("content", "")
                        if not isinstance(content, str):
                            content = ""
                        parsed = _extract_json(content)
                    except (ValueError, KeyError, IndexError, TypeError, AttributeError):
                        status = "parse_failed"
                        last_err = LLMError("LLM 响应解析失败", status="parse_failed")
                    else:
                        if parsed is not None:
                            status = "success"
                        else:
                            status = "parse_failed"
                            last_err = LLMError("LLM 响应中没有可解析的 JSON", status="parse_failed")
                else:
                    if resp.status_code == 429:
                        status = "429"
                    elif resp.status_code >= 500:
                        status = "5xx"
                    else:
                        status = "client_error"
                    last_err = LLMError(
                        f"LLM 返回 {resp.status_code}", status=status, http_status=http_status
                    )
                    try:
                        retry_after = _retry_after_seconds(resp)
                    except Exception:
                        retry_after = None
            latency_ms = max(0, int(round((time.monotonic() - started) * 1000)))
            if usage is not None:
                usage_record = {
                    "input_tokens": int(usage["input_tokens"]),
                    "output_tokens": int(usage["output_tokens"]),
                    "cache_tokens": int(usage["cache_tokens"]),
                    "estimated": False,
                    "provider_usage": True,
                }
            else:
                usage_record = {
                    "input_tokens": telemetry.estimate_tokens(input_chars),
                    "output_tokens": telemetry.estimate_tokens(len(content)) if content else 0,
                    "cache_tokens": 0,
                    "estimated": True,
                    "provider_usage": False,
                }
            self._local.attempts.append({
                "attempt": attempt + 1,
                "status": status,
                "http_status": http_status,
                "latency_ms": latency_ms,
                "input_chars": input_chars,
                "usage": usage_record,
                "error_category": _status_to_category(status, http_status) or None,
            })
            if status == "success" and parsed is not None:
                self._local.last_raw = parsed
                return parsed
            last_status = status
            last_http_status = http_status
            if retry_after is not None:
                last_retry_after = retry_after
            if status in ("client_error", "kill_switch", "unavailable"):
                raise last_err or LLMError(
                    "LLM 调用失败", status=status, http_status=http_status,
                    retry_after=last_retry_after,
                )
            if attempt < retries:
                base = retry_after if retry_after is not None else 0.5 * (2 ** attempt)
                delay = min(30.0, max(0.1, base)) * (0.8 + self._rand() * 0.4)
                self._sleep(delay)
        raise LLMError(
            str(last_err) if last_err is not None else "LLM 调用失败",
            status=last_status,
            http_status=last_http_status,
            retry_after=last_retry_after,
        )


def _json_safe(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_safe(v) for v in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(_json_safe(payload), ensure_ascii=False, indent=2, sort_keys=True),
                   encoding="utf-8")
    os.replace(tmp, path)


def _last_success(attempts: list[dict[str, Any]]) -> bool:
    return bool(attempts) and attempts[-1].get("status") == "success"


def _failure_from_attempts(attempts: list[dict[str, Any]]) -> tuple[str, str]:
    if not attempts:
        return "unavailable", "no LLM attempt"
    last = attempts[-1]
    if last.get("status") == "success":
        return "schema_invalid", "output failed schema validation"
    category = last.get("error_category") or _status_to_category(str(last.get("status")), last.get("http_status"))
    detail = str(last.get("status") or "error")
    if last.get("http_status") is not None:
        detail += f" HTTP {last['http_status']}"
    return category, detail[:200]


def _base_record(
    *,
    article_hash: str,
    split: str,
    stage: str,
    status: str,
    engine: str,
    llm_called: bool,
    model: str,
    prompt_version: str,
    parse_ok: bool | None,
    output: Any,
    error_category: str | None,
    error_detail: str | None,
    attempts: list[dict[str, Any]],
) -> dict[str, Any]:
    return {
        "baseline_version": BASELINE_VERSION,
        "article_hash": article_hash,
        "split": split,
        "stage": stage,
        "status": status,
        "engine": engine,
        "llm_called": llm_called,
        "model": model if llm_called else "",
        "prompt_version": prompt_version,
        "parse_ok": parse_ok,
        "output": _json_safe(output) if output is not None else None,
        "error_category": error_category,
        "error_detail": error_detail,
        "attempts": attempts,
        "attempt_count": len(attempts),
        "latency_ms": sum(int(a.get("latency_ms") or 0) for a in attempts),
        "usage": _usage_summary(attempts),
        "finished_at": _now_iso(),
    }


def _exc_record_base(**kw: Any) -> dict[str, Any]:
    return _base_record(**kw)


def _prompt_versions() -> dict[str, str]:
    return {
        "classify": tagging.CLASSIFY_PROMPT_VERSION,
        "category": tagging.CATEGORY_PROMPT_VERSION,
        "industry": tagging.INDUSTRY_PROMPT_VERSION,
        "relevance": relevance_mod.RELEVANCE_PROMPT_VERSION,
        "tags": tagging.TAGGING_PROMPT_VERSION,
        "extract": extraction.EXTRACTION_PROMPT_VERSION,
        "value": valuation.PROMPT_VERSION,
    }


def _rule_versions() -> dict[str, str]:
    try:
        from app import stage_routing
        routing_versions = {
            "category": stage_routing.CATEGORY_RULE_VERSION,
            "industry": stage_routing.INDUSTRY_RULE_VERSION,
            "relevance": stage_routing.RELEVANCE_RULE_VERSION,
            "tags": stage_routing.TAGS_RULE_VERSION,
            "value": stage_routing.VALUE_RULE_VERSION,
        }
    except Exception:
        routing_versions = {}
    return {"extract": RULE_VERSION, **routing_versions}


def _code_state(gold_dir: Path, articles_path: Path, manifest_path: Path) -> dict[str, Any]:
    files = [
        _ROOT / "app" / "tagging.py",
        _ROOT / "app" / "relevance.py",
        _ROOT / "app" / "extraction.py",
        _ROOT / "app" / "valuation.py",
        _ROOT / "app" / "llm.py",
        _ROOT / "app" / "settings.py",
        _ROOT / "app" / "pipeline.py",
        _ROOT / "app" / "input_budget.py",
        _ROOT / "app" / "telemetry.py",
        _ROOT / "app" / "extractors" / "base.py",
        _ROOT / "app" / "extractors" / "router.py",
        _ROOT / "app" / "vocab" / "categories.json",
        _ROOT / "app" / "vocab" / "industries.json",
        _ROOT / "app" / "vocab" / "tags.json",
        _ROOT / "app" / "vocab" / "value_rubrics.json",
        articles_path,
        manifest_path,
    ]
    hashes: dict[str, str] = {}
    for path in files:
        if path.exists():
            try:
                rel = str(path.relative_to(_ROOT))
            except ValueError:
                rel = str(path)
            hashes[rel] = _sha256_file(path)
    head = ""
    dirty_count: int | None = None
    try:
        head = subprocess.run(
            ["git", "-C", str(_ROOT), "rev-parse", "HEAD"],
            capture_output=True, text=True, timeout=10, check=False,
        ).stdout.strip()
        dirty = subprocess.run(
            ["git", "-C", str(_ROOT), "status", "--porcelain"],
            capture_output=True, text=True, timeout=10, check=False,
        ).stdout.splitlines()
        dirty_count = len([line for line in dirty if line.strip()])
    except Exception:
        pass
    return {
        "insight_git_head": head,
        "insight_worktree_dirty_count": dirty_count,
        "file_sha256": hashes,
    }


def _config_metadata(
    cfg: dict[str, Any], env_path: Path, env_names: list[str], settings: Settings,
    concurrency: int, articles_path: Path, manifest_path: Path, gold_dir: Path,
) -> dict[str, Any]:
    rubric = valuation.load_value_rubric(settings.vocab_dir)
    schema_dir = settings.vocab_dir / "schemas"
    schemas = extraction.load_schemas(schema_dir)
    schema_info: dict[str, Any] = {}
    for schema in schemas:
        path = schema_dir / f"{schema.schema_id}.json"
        schema_info[schema.schema_id] = {
            "category": schema.category,
            "fields": len(schema.fields),
            "sha256": _sha256_file(path) if path.exists() else "",
        }
    return {
        "baseline_version": BASELINE_VERSION,
        "tool_version": TOOL_VERSION,
        "model": settings.llm_model,
        "temperature": settings.llm_temperature,
        "timeout_seconds": settings.llm_timeout,
        "env_source": str(env_path),
        "env_key_names_present": env_names,
        "env_keys_used": list(ENV_CORE_KEYS),
        "concurrency": concurrency,
        "max_concurrency_cap": MAX_CONCURRENCY,
        "frozen_settings": {
            "max_tags_per_article": settings.max_tags_per_article,
            "tag_body_chars": settings.tag_body_chars,
            "relevance_body_chars": settings.relevance_body_chars,
            "value_body_chars": settings.value_body_chars,
            "extract_body_chars": settings.extract_body_chars,
            "extraction_engine_mode": settings.extraction_engine_mode,
            "classify_engine_mode": settings.classify_engine_mode,
            "relevance_engine_mode": settings.relevance_engine_mode,
            "tags_engine_mode": settings.tags_engine_mode,
            "value_engine_mode": settings.value_engine_mode,
            "input_budget_mode": settings.input_budget_mode,
            "input_normalize_mode": settings.input_normalize_mode,
            "value_score_active": settings.value_score_active,
            "news_source_mode": settings.news_source_mode,
            "llm_kill_switch": settings.llm_kill_switch,
        },
        "prompt_versions": _prompt_versions(),
        "rule_versions": _rule_versions(),
        "rubric": {
            "version": rubric.get("version"),
            "prompt_version": rubric.get("prompt_version"),
            "score_version": valuation.SCORE_VERSION,
            "sha256": _sha256_file(settings.vocab_dir / "value_rubrics.json"),
        },
        "schemas": schema_info,
        "vocab_sha256": {
            "categories.json": _sha256_file(settings.vocab_dir / "categories.json"),
            "industries.json": _sha256_file(settings.vocab_dir / "industries.json"),
            "tags.json": _sha256_file(settings.vocab_dir / "tags.json"),
        },
        "code_state": _code_state(gold_dir, articles_path, manifest_path),
        "retry_policy": {
            "classify_tags_extract_retries": 2,
            "relevance_value_retries": 1,
            "backoff": "retry_after_or_0.5*2^attempt capped 30s with +-20% jitter",
        },
    }


def _load_jsonl(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    if not path.exists():
        return rows
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if isinstance(row, dict):
            rows.append(row)
    return rows


def load_articles(
    articles_path: Path, manifest_path: Path, split: str, limit: int | None,
    article_hash: str | None = None,
) -> tuple[list[dict[str, Any]], dict[str, str]]:
    manifest_rows = _load_jsonl(manifest_path)
    split_by_hash: dict[str, str] = {}
    for row in manifest_rows:
        ah = str(row.get("article_hash") or "")
        sp = str(row.get("split") or "")
        if ah and sp:
            split_by_hash[ah] = sp
    articles: list[dict[str, Any]] = []
    for row in _load_jsonl(articles_path):
        ah = str(row.get("article_hash") or "")
        sp = split_by_hash.get(ah, "")
        if not ah or not sp:
            continue
        if split != "all" and sp != split:
            continue
        if article_hash and ah != article_hash:
            continue
        art = dict(row)
        art["_split"] = sp
        articles.append(art)
    if limit is not None:
        articles = articles[:max(0, int(limit))]
    return articles, split_by_hash


def _classify_record(
    client: Any, settings: Settings, categories: list[Any], industries: list[Any],
    art: dict[str, Any], prompt_version: str, model: str,
) -> dict[str, Any]:
    common = dict(
        article_hash=art["article_hash"], split=art["_split"], stage="classify",
        model=model, prompt_version=prompt_version,
    )
    client.begin_stage()
    try:
        result = tagging.classify_article_and_industry(
            settings, client, categories, industries, art.get("title") or "", art.get("body") or ""
        )
    except Exception as exc:
        attempts, _raw = client.end_stage()
        category, detail = _failure_from_attempts(attempts)
        if isinstance(exc, LLMPauseError):
            category, detail = getattr(exc, "status", "pause"), "LLMPauseError"
        elif not attempts:
            category, detail = "exception", type(exc).__name__
        return _base_record(
            **common, status="failure", engine="failure", llm_called=bool(attempts),
            parse_ok=False, output=None, error_category=category, error_detail=detail,
            attempts=attempts,
        )
    attempts, raw = client.end_stage()
    cat_hit = result.category
    ind_hit = result.industry
    if cat_hit.engine == "llm" and ind_hit.engine == "llm" and _last_success(attempts):
        allowed_categories = {c.id for c in categories}
        allowed_industries = {i.id for i in industries}
        raw_ok = isinstance(raw, dict)
        raw_cat = raw.get("category") if raw_ok else None
        raw_ind = raw.get("industry") if raw_ok else None
        raw_ok = (
            isinstance(raw_cat, dict) and isinstance(raw_ind, dict)
            and str(raw_cat.get("id") or "").strip() in allowed_categories
            and str(raw_ind.get("id") or "").strip() in allowed_industries
        )
        if raw_ok:
            output = {
                "category": {
                    "id": cat_hit.category_id,
                    "confidence": round(float(cat_hit.confidence), 4),
                    "evidence": cat_hit.evidence,
                },
                "industry": {
                    "id": ind_hit.industry_id,
                    "confidence": round(float(ind_hit.confidence), 4),
                    "evidence": ind_hit.evidence,
                },
            }
            return _base_record(
                **common, status="success", engine="llm", llm_called=True,
                parse_ok=True, output=output, error_category=None, error_detail=None,
                attempts=attempts,
            )
        return _base_record(
            **common, status="failure", engine="failure", llm_called=True,
            parse_ok=False, output=None, error_category="schema_invalid",
            error_detail="category/industry schema validation failed", attempts=attempts,
        )
    category, detail = _failure_from_attempts(attempts)
    if cat_hit.engine == "llm" or ind_hit.engine == "llm":
        category, detail = "schema_invalid", "category/industry output invalid"
    return _base_record(
        **common, status="failure", engine="failure", llm_called=bool(attempts),
        parse_ok=False, output=None, error_category=category, error_detail=detail,
        attempts=attempts,
    )


def _number_ok(value: Any) -> bool:
    if isinstance(value, bool) or value is None:
        return False
    try:
        num = float(str(value).strip())
    except (TypeError, ValueError):
        return False
    return math.isfinite(num)


def _relevance_record(
    client: Any, settings: Settings, art: dict[str, Any], category: str,
    category_confidence: float | None, prompt_version: str, model: str,
) -> dict[str, Any]:
    common = dict(
        article_hash=art["article_hash"], split=art["_split"], stage="relevance",
        model=model, prompt_version=prompt_version,
    )
    client.begin_stage()
    try:
        hit = relevance_mod.score_relevance(
            settings, client,
            title=art.get("title") or "", body=art.get("body") or "",
            category=category, category_confidence=category_confidence,
        )
    except Exception as exc:
        attempts, _raw = client.end_stage()
        category_err, detail = _failure_from_attempts(attempts)
        if isinstance(exc, LLMPauseError):
            category_err, detail = getattr(exc, "status", "pause"), "LLMPauseError"
        elif not attempts:
            category_err, detail = "exception", type(exc).__name__
        return _base_record(
            **common, status="failure", engine="failure", llm_called=bool(attempts),
            parse_ok=False, output=None, error_category=category_err, error_detail=detail,
            attempts=attempts,
        )
    attempts, raw = client.end_stage()
    if hit.engine == "llm" and _last_success(attempts):
        raw_ok = isinstance(raw, dict) and _number_ok(raw.get("score"))
        if not raw_ok or not (0.0 <= float(str(raw.get("score"))) <= 100.0):
            return _base_record(
                **common, status="failure", engine="failure", llm_called=True,
                parse_ok=False, output=None, error_category="schema_invalid",
                error_detail="relevance score schema validation failed", attempts=attempts,
            )
        output = {
            "score": round(float(hit.score), 4),
            "score_100": round(float(hit.score) * 100.0, 2),
            "reason": hit.reason,
        }
        return _base_record(
            **common, status="success", engine="llm", llm_called=True,
            parse_ok=True, output=output, error_category=None, error_detail=None,
            attempts=attempts,
        )
    category_err, detail = _failure_from_attempts(attempts)
    if hit.engine == "rules" and _last_success(attempts):
        category_err, detail = "schema_invalid", "relevance output invalid"
    return _base_record(
        **common, status="failure", engine="failure", llm_called=bool(attempts),
        parse_ok=False, output=None, error_category=category_err, error_detail=detail,
        attempts=attempts,
    )


def _tags_record(
    client: Any, settings: Settings, categories: list[Any], tags: list[Any],
    art: dict[str, Any], category_id: str, prompt_version: str, model: str,
) -> dict[str, Any]:
    common = dict(
        article_hash=art["article_hash"], split=art["_split"], stage="tags",
        model=model, prompt_version=prompt_version,
    )
    if category_id == tagging.FALLBACK_CATEGORY:
        body_chars = input_budget.effective_stage_chars("tags", settings) or settings.tag_body_chars
        body_text = input_budget.body_for_stage(
            settings, "tags", art.get("title") or "", art.get("body") or "", max_chars=body_chars
        )
        try:
            hits = tagging.tag_with_rules(
                tagging.tags_for_unclassified(tags), art.get("title") or "", body_text,
                max_tags=settings.max_tags_per_article, body_chars=body_chars,
            )
        except Exception as exc:
            return _base_record(
                **common, status="failure", engine="failure", llm_called=False,
                parse_ok=None, output=None, error_category="exception",
                error_detail=type(exc).__name__, attempts=[],
            )
        output = {"tags": [
            {"id": h.tag_id, "confidence": round(float(h.confidence), 4), "evidence": h.evidence}
            for h in hits
        ]}
        return _base_record(
            **common, status="deterministic", engine="deterministic", llm_called=False,
            parse_ok=None, output=output, error_category=None, error_detail="other_rule_fallback",
            attempts=[],
        )
    scope = tagging.tags_for_category(categories, tags, category_id)
    if not scope:
        return _base_record(
            **common, status="not_applicable", engine="none", llm_called=False,
            parse_ok=None, output={"tags": []}, error_category=None, error_detail="empty_tag_scope",
            attempts=[],
        )
    allowed = {t.id for t in scope}
    client.begin_stage()
    try:
        hits, engine = tagging.tag_article(
            settings, client, scope, art.get("title") or "", art.get("body") or ""
        )
    except Exception as exc:
        attempts, _raw = client.end_stage()
        category_err, detail = _failure_from_attempts(attempts)
        if isinstance(exc, LLMPauseError):
            category_err, detail = getattr(exc, "status", "pause"), "LLMPauseError"
        elif not attempts:
            category_err, detail = "exception", type(exc).__name__
        return _base_record(
            **common, status="failure", engine="failure", llm_called=bool(attempts),
            parse_ok=False, output=None, error_category=category_err, error_detail=detail,
            attempts=attempts,
        )
    attempts, raw = client.end_stage()
    if engine == "llm" and _last_success(attempts):
        raw_ok = isinstance(raw, dict) and isinstance(raw.get("tags"), list)
        if raw_ok:
            for item in raw.get("tags") or []:
                if isinstance(item, str):
                    tid = item.strip()
                elif isinstance(item, dict):
                    tid = str(item.get("id") or "").strip()
                else:
                    raw_ok = False
                    break
                if tid and tid not in allowed:
                    raw_ok = False
                    break
        if not raw_ok:
            return _base_record(
                **common, status="failure", engine="failure", llm_called=True,
                parse_ok=False, output=None, error_category="schema_invalid",
                error_detail="tags schema validation failed", attempts=attempts,
            )
        output = {"tags": [
            {"id": h.tag_id, "confidence": round(float(h.confidence), 4), "evidence": h.evidence}
            for h in hits
        ]}
        return _base_record(
            **common, status="success", engine="llm", llm_called=True,
            parse_ok=True, output=output, error_category=None, error_detail=None,
            attempts=attempts,
        )
    category_err, detail = _failure_from_attempts(attempts)
    if engine == "rules" and _last_success(attempts):
        category_err, detail = "schema_invalid", "tags output invalid"
    return _base_record(
        **common, status="failure", engine="failure", llm_called=bool(attempts),
        parse_ok=False, output=None, error_category=category_err, error_detail=detail,
        attempts=attempts,
    )


def _field_dict(field_value: Any) -> dict[str, Any]:
    span = getattr(field_value, "evidence_span", None)
    return {
        "name": field_value.name,
        "value": _json_safe(field_value.value),
        "raw_text": field_value.raw_text,
        "confidence": round(float(field_value.confidence), 4),
        "verified": bool(field_value.verified),
        "normalized_value": _json_safe(getattr(field_value, "normalized_value", None)),
        "evidence_span": list(span) if span is not None else None,
        "engine": getattr(field_value, "engine", ""),
        "version": getattr(field_value, "version", ""),
        "warnings": list(getattr(field_value, "warnings", ()) or ()),
    }


def _extract_record(
    client: Any, settings: Settings, schemas: list[Any], art: dict[str, Any],
    category_id: str, prompt_version: str, model: str,
) -> dict[str, Any]:
    common = dict(
        article_hash=art["article_hash"], split=art["_split"], stage="extract",
        model=model, prompt_version=prompt_version,
    )
    matched = extraction.trigger_schemas(schemas, [], category_id)
    if not matched:
        return _base_record(
            **common, status="not_applicable", engine="none", llm_called=False,
            parse_ok=None, output={"results": [], "schema_id": None},
            error_category=None, error_detail="no_schema", attempts=[],
        )
    extract_limit = input_budget.effective_stage_chars("extract", settings) or int(
        getattr(settings, "extract_body_chars", 6000)
    )
    extract_body = input_budget.body_for_extract(
        settings, title=art.get("title") or "", body=art.get("body") or "",
        body_html=art.get("body_html"),
    )
    extract_settings = settings
    if extract_limit != int(getattr(settings, "extract_body_chars", extract_limit)) and dataclasses.is_dataclass(settings):
        try:
            extract_settings = dataclasses.replace(settings, extract_body_chars=extract_limit)
        except Exception:
            extract_settings = settings
    client.begin_stage()
    try:
        results = extraction.extract_article(
            extract_settings, client, schemas, [], art.get("title") or "", extract_body,
            published_at_utc=None, published_at=art.get("published_at"),
            category=category_id,
        )
    except Exception as exc:
        attempts, _raw = client.end_stage()
        category_err, detail = _failure_from_attempts(attempts)
        if isinstance(exc, LLMPauseError):
            category_err, detail = getattr(exc, "status", "pause"), "LLMPauseError"
        elif not attempts:
            category_err, detail = "exception", type(exc).__name__
        return _base_record(
            **common, status="failure", engine="failure", llm_called=bool(attempts),
            parse_ok=False, output=None, error_category=category_err, error_detail=detail,
            attempts=attempts,
        )
    attempts, raw = client.end_stage()
    if results and results[0].engine == "llm" and _last_success(attempts):
        raw_ok = isinstance(raw, dict) and isinstance(raw.get("fields"), dict)
        allowed_fields = {str(f["name"]) for schema in matched for f in schema.fields}
        if raw_ok:
            raw_names = {str(name) for name in (raw.get("fields") or {}).keys()}
            if not raw_names.issubset(allowed_fields):
                raw_ok = False
        if not raw_ok:
            return _base_record(
                **common, status="failure", engine="failure", llm_called=True,
                parse_ok=False, output=None, error_category="schema_invalid",
                error_detail="extract fields schema validation failed", attempts=attempts,
            )
        output = {"results": [
            {
                "schema_id": r.schema_id,
                "engine": r.engine,
                "engine_version": r.engine_version,
                "fields": [_field_dict(f) for f in r.fields],
                "warnings": list(r.warnings),
            }
            for r in results
        ]}
        return _base_record(
            **common, status="success", engine="llm", llm_called=True,
            parse_ok=True, output=output, error_category=None, error_detail=None,
            attempts=attempts,
        )
    category_err, detail = _failure_from_attempts(attempts)
    if results and results[0].engine == "rules" and _last_success(attempts):
        category_err, detail = "schema_invalid", "extract output invalid"
    elif results and results[0].engine != "llm":
        detail = f"engine={results[0].engine}"
    return _base_record(
        **common, status="failure", engine="failure", llm_called=bool(attempts),
        parse_ok=False, output=None, error_category=category_err, error_detail=detail,
        attempts=attempts,
    )


def _value_output(payload: dict[str, Any]) -> dict[str, Any]:
    evidence_raw = payload.get("evidence")
    evidence: dict[str, Any] = evidence_raw if isinstance(evidence_raw, dict) else {}
    return {
        "category": payload.get("category"),
        "value_score": payload.get("value_score"),
        "value_band": payload.get("value_band"),
        "category_fit": payload.get("category_fit"),
        "reason": payload.get("reason"),
        "suggested_category": evidence.get("suggested_category", ""),
        "evidence_text": evidence.get("evidence_text", ""),
        "scoring_mode": evidence.get("scoring_mode", ""),
        "gates": evidence.get("gates", {}),
        "score_version": payload.get("score_version"),
        "prompt_version": payload.get("prompt_version"),
        "engine": payload.get("engine"),
    }


def _value_record(
    client: Any, settings: Settings, rubric: dict[str, Any], art: dict[str, Any],
    category_id: str, category_confidence: float | None, flat_fields: dict[str, Any],
    prompt_version: str, model: str,
) -> dict[str, Any]:
    common = dict(
        article_hash=art["article_hash"], split=art["_split"], stage="value",
        model=model, prompt_version=prompt_version,
    )
    if category_id == tagging.FALLBACK_CATEGORY:
        try:
            payload = valuation.score_article_value(
                settings, client,
                title=art.get("title") or "", body=art.get("body") or "",
                category="other", category_confidence=category_confidence,
                extractions={}, source=art.get("source") or "",
                published_at=art.get("published_at"), rubric=rubric,
            )
        except Exception as exc:
            return _base_record(
                **common, status="failure", engine="failure", llm_called=False,
                parse_ok=None, output=None, error_category="exception",
                error_detail=type(exc).__name__, attempts=[],
            )
        return _base_record(
            **common, status="deterministic", engine="deterministic", llm_called=False,
            parse_ok=None, output=_value_output(payload), error_category=None,
            error_detail="other_cap_short_circuit", attempts=[],
        )
    client.begin_stage()
    try:
        payload = valuation.score_article_value(
            settings, client,
            title=art.get("title") or "", body=art.get("body") or "",
            category=category_id, category_confidence=category_confidence,
            extractions=flat_fields, source=art.get("source") or "",
            published_at=art.get("published_at"), rubric=rubric,
        )
    except Exception as exc:
        attempts, _raw = client.end_stage()
        category_err, detail = _failure_from_attempts(attempts)
        if isinstance(exc, LLMPauseError):
            category_err, detail = getattr(exc, "status", "pause"), "LLMPauseError"
        elif not attempts:
            category_err, detail = "exception", type(exc).__name__
        return _base_record(
            **common, status="failure", engine="failure", llm_called=bool(attempts),
            parse_ok=False, output=None, error_category=category_err, error_detail=detail,
            attempts=attempts,
        )
    attempts, raw = client.end_stage()
    engine = payload.get("engine")
    if engine == "llm" and _last_success(attempts):
        raw_ok = isinstance(raw, dict) and _number_ok(raw.get("value_score"))
        if not raw_ok:
            return _base_record(
                **common, status="failure", engine="failure", llm_called=True,
                parse_ok=False, output=None, error_category="schema_invalid",
                error_detail="value_score schema validation failed", attempts=attempts,
            )
        return _base_record(
            **common, status="success", engine="llm", llm_called=True,
            parse_ok=True, output=_value_output(payload), error_category=None,
            error_detail=None, attempts=attempts,
        )
    if engine == "deterministic":
        return _base_record(
            **common, status="deterministic", engine="deterministic", llm_called=False,
            parse_ok=None, output=_value_output(payload), error_category=None,
            error_detail="other_cap_short_circuit", attempts=[],
        )
    category_err, detail = _failure_from_attempts(attempts)
    if engine == "rules" and _last_success(attempts):
        category_err, detail = "schema_invalid", "value output invalid"
    return _base_record(
        **common, status="failure", engine="failure", llm_called=bool(attempts),
        parse_ok=False, output=None, error_category=category_err, error_detail=detail,
        attempts=attempts,
    )


def _blocked_record(art: dict[str, Any], stage: str, prompt_version: str) -> dict[str, Any]:
    return _base_record(
        article_hash=art["article_hash"], split=art["_split"], stage=stage,
        status="blocked", engine="blocked", llm_called=False, model="",
        prompt_version=prompt_version, parse_ok=False, output=None,
        error_category="upstream_classify_failed", error_detail="classify stage failed",
        attempts=[],
    )


def process_article(
    art: dict[str, Any], existing: dict[str, dict[str, Any]], *,
    settings: Settings, client: Any, categories: list[Any], industries: list[Any],
    tags: list[Any], schemas: list[Any], rubric: dict[str, Any],
    prompt_versions: dict[str, str], selected_stages: set[str], retry_failed: bool,
    model: str,
) -> list[dict[str, Any]]:
    """Run missing/retryable stages for one article; returns newly produced records."""
    created: list[dict[str, Any]] = []

    def should_run(stage: str) -> bool:
        if stage not in selected_stages:
            return False
        rec = existing.get(stage)
        if rec is None:
            return True
        if rec.get("status") in COMPLETE_STATUSES:
            return False
        return bool(retry_failed)

    classify_rec = existing.get("classify")
    if should_run("classify"):
        classify_rec = _classify_record(
            client, settings, categories, industries, art,
            prompt_versions["classify"], model,
        )
        created.append(classify_rec)
        existing["classify"] = classify_rec

    if not classify_rec or classify_rec.get("status") != "success":
        # 分类未成功时不猜测类别，也不以规则分类驱动下游阶段；只补 blocked 占位。
        for stage in ("relevance", "tags", "extract", "value"):
            if stage in selected_stages and stage not in existing:
                rec = _blocked_record(art, stage, prompt_versions[stage])
                created.append(rec)
                existing[stage] = rec
        return created

    output = classify_rec.get("output") or {}
    category_id = str(((output.get("category") or {}).get("id")) or "")
    cat_conf_raw = (output.get("category") or {}).get("confidence")
    category_confidence = float(cat_conf_raw) if isinstance(cat_conf_raw, (int, float)) else None

    if should_run("relevance"):
        rec = _relevance_record(
            client, settings, art, category_id, category_confidence,
            prompt_versions["relevance"], model,
        )
        created.append(rec)
        existing["relevance"] = rec

    if should_run("tags"):
        rec = _tags_record(
            client, settings, categories, tags, art, category_id,
            prompt_versions["tags"], model,
        )
        created.append(rec)
        existing["tags"] = rec

    if should_run("extract"):
        rec = _extract_record(
            client, settings, schemas, art, category_id, prompt_versions["extract"], model,
        )
        created.append(rec)
        existing["extract"] = rec

    flat_fields: dict[str, Any] = {}
    extract_rec = existing.get("extract")
    if extract_rec and extract_rec.get("status") == "success":
        for res in (extract_rec.get("output") or {}).get("results") or []:
            for field in res.get("fields") or []:
                val = field.get("value")
                if val not in (None, "", [], {}):
                    flat_fields[str(field.get("name"))] = val

    if should_run("value"):
        rec = _value_record(
            client, settings, rubric, art, category_id, category_confidence,
            flat_fields, prompt_versions["value"], model,
        )
        created.append(rec)
        existing["value"] = rec
    return created


def _stage_counts(state: dict[tuple[str, str], dict[str, Any]], art_hashes: list[str]) -> dict[str, Any]:
    statuses = ["success", "failure", "deterministic", "not_applicable", "blocked", "pending"]
    by_stage: dict[str, dict[str, int]] = {
        stage: {status: 0 for status in statuses} for stage in STAGES
    }
    complete_articles = 0
    for ah in art_hashes:
        complete = True
        for stage in STAGES:
            rec = state.get((ah, stage))
            st = str(rec.get("status")) if rec else "pending"
            if st not in by_stage[stage]:
                by_stage[stage][st] = 0
            by_stage[stage][st] += 1
            if st not in COMPLETE_STATUSES:
                complete = False
        if complete:
            complete_articles += 1
    return {
        "articles": len(art_hashes),
        "articles_complete": complete_articles,
        "by_stage": by_stage,
    }


def _all_usage(records: list[dict[str, Any]]) -> dict[str, Any]:
    total = _zero_usage()
    total["records"] = len(records)
    for rec in records:
        usage = rec.get("usage") or {}
        total["input_tokens"] += int(usage.get("input_tokens") or 0)
        total["output_tokens"] += int(usage.get("output_tokens") or 0)
        total["cache_tokens"] += int(usage.get("cache_tokens") or 0)
        total["provider_attempts"] += int(usage.get("provider_attempts") or 0)
        total["estimated_attempts"] += int(usage.get("estimated_attempts") or 0)
        total["missing_usage_attempts"] += int(usage.get("missing_usage_attempts") or 0)
        if usage.get("estimated"):
            total["estimated"] = True
    return total


def build_progress(
    *,
    articles: list[dict[str, Any]], split_by_hash: dict[str, str],
    state: dict[tuple[str, str], dict[str, Any]],
    all_records: list[dict[str, Any]], cfg_meta: dict[str, Any],
    status: str, started_at: str, scope: dict[str, Any], last_error: dict[str, Any] | None,
) -> dict[str, Any]:
    all_hashes = sorted(split_by_hash.keys())
    splits = sorted(set(split_by_hash.values()))
    by_split: dict[str, Any] = {}
    for sp in splits:
        hashes = [h for h in all_hashes if split_by_hash.get(h) == sp]
        by_split[sp] = _stage_counts(state, hashes)
    latest_records = list(state.values())
    latest_failures = [r for r in latest_records if r.get("status") in FAILURE_STATUSES]
    error_by_category: collections.Counter[str] = collections.Counter()
    error_by_stage: collections.Counter[str] = collections.Counter()
    for rec in latest_failures:
        error_by_category[str(rec.get("error_category") or "unknown")] += 1
        error_by_stage[str(rec.get("stage") or "unknown")] += 1
    llm_records = [r for r in latest_records if r.get("llm_called")]
    latencies = sorted(int(r.get("latency_ms") or 0) for r in llm_records if r.get("attempt_count"))
    p95 = latencies[int(0.95 * (len(latencies) - 1))] if latencies else 0
    stage_status = collections.Counter(str(r.get("status")) for r in latest_records)
    status_counts = {
        "success": stage_status.get("success", 0),
        "failure": stage_status.get("failure", 0),
        "deterministic": stage_status.get("deterministic", 0),
        "not_applicable": stage_status.get("not_applicable", 0),
        "blocked": stage_status.get("blocked", 0),
        "pending": len(all_hashes) * len(STAGES) - len(latest_records),
        "total_records": len(latest_records),
    }
    overall_complete = all(
        by_split[sp]["articles_complete"] == by_split[sp]["articles"] for sp in splits
    ) if splits else False
    return {
        "baseline_version": BASELINE_VERSION,
        "tool_version": TOOL_VERSION,
        "updated_at": _now_iso(),
        "status": status,
        "overall_complete": overall_complete,
        "scope": scope,
        "model": cfg_meta.get("model"),
        "temperature": cfg_meta.get("temperature"),
        "started_at": started_at,
        "counts": status_counts,
        "by_split": by_split,
        "overall": {
            "articles": len(all_hashes),
            "articles_complete": sum(by_split[sp]["articles_complete"] for sp in splits),
            "by_stage": {
                stage: {
                    st: sum(by_split[sp]["by_stage"][stage].get(st, 0) for sp in splits)
                    for st in ("success", "failure", "deterministic", "not_applicable", "blocked", "pending")
                }
                for stage in STAGES
            },
        },
        "errors": {
            "latest_total": len(latest_failures),
            "by_category": dict(error_by_category),
            "by_stage": dict(error_by_stage),
        },
        "latency_ms": {
            "total_all_records": sum(int(r.get("latency_ms") or 0) for r in all_records),
            "latest_llm_total": sum(latencies),
            "latest_llm_avg": round(sum(latencies) / len(latencies), 1) if latencies else 0,
            "latest_llm_p95": p95,
            "latest_llm_max": max(latencies) if latencies else 0,
        },
        "usage_all_records": _all_usage(all_records),
        "usage_latest_records": _all_usage(latest_records),
        "history_record_lines": len(all_records),
        "last_error": last_error,
    }


def _scope_summary(args: argparse.Namespace, articles: list[dict[str, Any]],
                   state: dict[tuple[str, str], dict[str, Any]]) -> dict[str, Any]:
    scope_articles = len(articles)
    complete = 0
    pending_stages = 0
    for art in articles:
        ah = art["article_hash"]
        art_complete = True
        for stage in STAGES:
            rec = state.get((ah, stage))
            if rec is None or rec.get("status") not in COMPLETE_STATUSES:
                art_complete = False
                pending_stages += 1
        if art_complete:
            complete += 1
    return {
        "split": args.split,
        "limit": args.limit,
        "article_hash_filter": bool(getattr(args, "article_hash", None)),
        "stages": sorted(getattr(args, "selected_stages", set(STAGES))),
        "retry_failed": bool(args.retry_failed),
        "articles": scope_articles,
        "articles_complete": complete,
        "incomplete_stages": pending_stages,
    }


_LOGGING_SAVED: tuple[dict[str, int], int, bool, list[logging.Handler]] | None = None


def _restore_logging(handler: logging.Handler | None) -> None:
    """恢复 _setup_logging 改动的全局 logger 状态，避免同进程测试/调用被污染。"""
    global _LOGGING_SAVED
    if handler is not None:
        try:
            handler.flush()
            handler.close()
            LOG.removeHandler(handler)
        except Exception:
            pass
    saved = _LOGGING_SAVED
    _LOGGING_SAVED = None
    if saved is None:
        return
    levels, log_level, log_propagate, log_handlers = saved
    for name, level in levels.items():
        logging.getLogger(name).setLevel(level)
    LOG.setLevel(log_level)
    LOG.propagate = log_propagate
    for h in list(LOG.handlers):
        LOG.removeHandler(h)
    for h in log_handlers:
        LOG.addHandler(h)


def _setup_logging(out_dir: Path) -> logging.Handler | None:
    global _LOGGING_SAVED
    if _LOGGING_SAVED is not None:
        _restore_logging(None)
    names = ("news_insight", "app", "httpx", "httpcore")
    _LOGGING_SAVED = (
        {name: logging.getLogger(name).level for name in names},
        LOG.level,
        LOG.propagate,
        list(LOG.handlers),
    )
    for name in names:
        logging.getLogger(name).setLevel(logging.CRITICAL)
    LOG.setLevel(logging.INFO)
    LOG.propagate = False
    if LOG.handlers:
        for h in list(LOG.handlers):
            LOG.removeHandler(h)
    formatter = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    handler: logging.Handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(formatter)
    LOG.addHandler(handler)
    try:
        out_dir.mkdir(parents=True, exist_ok=True)
        fh = logging.FileHandler(out_dir / "run.log", encoding="utf-8")
        fh.setFormatter(formatter)
        LOG.addHandler(fh)
        return fh
    except OSError:
        return None


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="WP1 frozen LLM baseline runner (controlled local output)")
    p.add_argument("--gold-dir", default=str(DEFAULT_GOLD_DIR))
    p.add_argument("--articles", default="")
    p.add_argument("--manifest", default="")
    p.add_argument("--out-dir", default=str(DEFAULT_OUT_DIR))
    p.add_argument("--env-file", action="append", default=None,
                   help="LLM_* env file; default tries production v3 .env then repo .env")
    p.add_argument("--split", choices=["all", "train", "dev", "test"], default="all")
    p.add_argument("--limit", type=int, default=None)
    p.add_argument("--article-hash", default=None)
    p.add_argument("--stages", default=",".join(STAGES))
    p.add_argument("--concurrency", type=int, default=DEFAULT_CONCURRENCY)
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--retry-failed", action="store_true")
    p.add_argument("--max-consecutive-transport-failures", type=int, default=5)
    return p


def _parse_selected_stages(raw: str) -> set[str]:
    selected = {part.strip() for part in (raw or "").split(",") if part.strip()}
    unknown = selected - set(STAGES)
    if unknown or not selected:
        raise BaselineConfigError(f"invalid --stages: {', '.join(sorted(unknown)) or 'empty'}")
    return selected


def run_baseline(args: argparse.Namespace, *, client_factory: Callable[[Settings], Any] | None = None) -> int:
    gold_dir = Path(args.gold_dir)
    articles_path = Path(args.articles) if args.articles else gold_dir / "articles.private.jsonl"
    manifest_path = Path(args.manifest) if args.manifest else gold_dir / "manifest.private.jsonl"
    out_dir = Path(args.out_dir)
    try:
        selected_stages = _parse_selected_stages(args.stages)
    except BaselineConfigError as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 2
    if args.concurrency < 1 or args.concurrency > MAX_CONCURRENCY:
        print(json.dumps({"error": f"concurrency must be 1..{MAX_CONCURRENCY}"}), file=sys.stderr)
        return 2
    args.selected_stages = selected_stages
    env_files = [Path(p) for p in args.env_file] if args.env_file else list(DEFAULT_ENV_FILES)
    try:
        llm_cfg, env_path, env_names = load_llm_config(env_files)
    except BaselineConfigError as exc:
        print(json.dumps({"error": str(exc), "error_category": "config_missing"}), file=sys.stderr)
        return 2
    try:
        articles, split_by_hash = load_articles(
            articles_path, manifest_path, args.split, args.limit, args.article_hash
        )
    except Exception as exc:
        print(json.dumps({"error": f"dataset load failed: {type(exc).__name__}"}), file=sys.stderr)
        return 2
    if not articles:
        print(json.dumps({"error": "no articles selected", "split": args.split}), file=sys.stderr)
        return 2

    clear_proxy_env()
    with _sanitized_env_scope():
        settings = build_settings(llm_cfg, out_dir, args.concurrency)
    categories_payload, categories = tagging.load_categories(settings.vocab_dir)
    _industries_payload, industries = tagging.load_industries(settings.vocab_dir)
    _tags_payload, tags = tagging.load_vocab(settings.vocab_dir)
    schemas = extraction.load_schemas(settings.vocab_dir / "schemas")
    rubric = valuation.load_value_rubric(settings.vocab_dir)
    p_versions = _prompt_versions()
    model = settings.llm_model

    if args.dry_run:
        expected = collections.Counter(art["_split"] for art in articles)
        category_prior = collections.Counter(
            str((art.get("stratum") or {}).get("category") or "other") for art in articles
        )
        non_other = sum(v for k, v in category_prior.items() if k != "other")
        estimated_calls = len(articles) * 2 + non_other * 3
        print(json.dumps({
            "dry_run": True,
            "split": args.split,
            "articles_selected": len(articles),
            "by_split": dict(expected),
            "category_prior_source": "sampling_stratum_not_model",
            "category_prior": dict(category_prior),
            "estimated_llm_calls": estimated_calls,
            "concurrency": args.concurrency,
            "model": model,
            "temperature": settings.llm_temperature,
            "prompt_versions": p_versions,
            "out_dir": str(out_dir),
        }, ensure_ascii=False, sort_keys=True))
        return 0

    out_dir.mkdir(parents=True, exist_ok=True)
    handler = _setup_logging(out_dir)
    results_path = out_dir / "results.jsonl"
    config_path = out_dir / "config.json"
    progress_path = out_dir / "progress.json"

    # Load existing checkpoint; latest record per (article_hash, stage) wins, all lines kept for usage.
    all_records = _load_jsonl(results_path)
    state: dict[tuple[str, str], dict[str, Any]] = {}
    for rec in all_records:
        ah = str(rec.get("article_hash") or "")
        stage = str(rec.get("stage") or "")
        if ah and stage in STAGES:
            state[(ah, stage)] = rec

    started_at = _now_iso()
    cfg_meta = _config_metadata(
        llm_cfg, env_path, env_names, settings, args.concurrency,
        articles_path, manifest_path, gold_dir,
    )
    previous_config: dict[str, Any] = {}
    if config_path.exists():
        try:
            loaded = json.loads(config_path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                previous_config = loaded
        except (OSError, ValueError):
            previous_config = {}
    first_started_at = str(previous_config.get("first_started_at") or started_at)
    runs = list(previous_config.get("runs") or []) if isinstance(previous_config.get("runs"), list) else []
    run_entry = {
        "started_at": started_at,
        "finished_at": None,
        "status": "running",
        "scope": {
            "split": args.split, "limit": args.limit,
            "article_hash_filter": bool(args.article_hash),
            "stages": sorted(selected_stages), "retry_failed": bool(args.retry_failed),
        },
        "concurrency": args.concurrency,
        "model": model,
        "temperature": settings.llm_temperature,
        "env_source": str(env_path),
        "code_state": cfg_meta["code_state"],
    }
    runs.append(run_entry)
    cfg_out = dict(cfg_meta)
    cfg_out["first_started_at"] = first_started_at
    cfg_out["last_resumed_at"] = started_at
    cfg_out["updated_at"] = started_at
    cfg_out["runs"] = runs
    _atomic_write_json(config_path, cfg_out)

    scope = _scope_summary(args, articles, state)
    progress = build_progress(
        articles=articles, split_by_hash=split_by_hash, state=state,
        all_records=all_records, cfg_meta=cfg_meta, status="running",
        started_at=first_started_at, scope=scope, last_error=None,
    )
    _atomic_write_json(progress_path, progress)
    LOG.info(
        "baseline start split=%s selected=%s concurrency=%s model=%s resume_records=%s",
        args.split, len(articles), args.concurrency, model, len(all_records),
    )

    client = client_factory(settings) if client_factory else RecordingLLM(settings)
    last_error: dict[str, Any] | None = None
    abort_reason = ""
    status = "running"
    consecutive_transport_failures = 0
    written_records = 0
    results_fh = results_path.open("a", encoding="utf-8")
    try:
        def needs_work(art: dict[str, Any]) -> bool:
            ah = art["article_hash"]
            for stage in selected_stages:
                rec = state.get((ah, stage))
                if rec is None:
                    return True
                if args.retry_failed and rec.get("status") not in COMPLETE_STATUSES:
                    return True
            return False

        pending = collections.deque(art for art in articles if needs_work(art))
        total_to_process = len(pending)
        processed_articles = 0
        in_flight: dict[concurrent.futures.Future[Any], dict[str, Any]] = {}
        max_workers = max(1, int(args.concurrency))
        with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
            while (pending or in_flight) and not abort_reason:
                while pending and len(in_flight) < max_workers and not abort_reason:
                    art = pending.popleft()
                    existing = {
                        stage: state[(art["article_hash"], stage)]
                        for stage in STAGES if (art["article_hash"], stage) in state
                    }
                    fut = pool.submit(
                        process_article, art, existing, settings=settings, client=client,
                        categories=categories, industries=industries, tags=tags,
                        schemas=schemas, rubric=rubric, prompt_versions=p_versions,
                        selected_stages=selected_stages, retry_failed=bool(args.retry_failed),
                        model=model,
                    )
                    in_flight[fut] = art
                if not in_flight:
                    break
                done, _ = concurrent.futures.wait(
                    in_flight, return_when=concurrent.futures.FIRST_COMPLETED
                )
                for fut in done:
                    art = in_flight.pop(fut)
                    ah = art["article_hash"]
                    try:
                        recs = fut.result()
                    except Exception as exc:
                        LOG.error("article worker failed article_hash=%s type=%s", ah, type(exc).__name__)
                        recs = []
                        for stage in selected_stages:
                            if (ah, stage) not in state:
                                rec = _base_record(
                                    article_hash=ah, split=art["_split"], stage=stage,
                                    status="failure", engine="failure", llm_called=False,
                                    model="", prompt_version=p_versions[stage], parse_ok=False,
                                    output=None, error_category="exception",
                                    error_detail=type(exc).__name__, attempts=[],
                                )
                                recs.append(rec)
                    processed_articles += 1
                    classify_new = None
                    for rec in recs:
                        results_fh.write(json.dumps(_json_safe(rec), ensure_ascii=False) + "\n")
                        written_records += 1
                        all_records.append(rec)
                        state[(rec["article_hash"], rec["stage"])] = rec
                        if rec["stage"] == "classify":
                            classify_new = rec
                    results_fh.flush()
                    if classify_new is not None and classify_new.get("status") == "failure":
                        cat_err = str(classify_new.get("error_category") or "")
                        if cat_err in TRANSPORT_ERROR_CATEGORIES:
                            consecutive_transport_failures += 1
                        else:
                            consecutive_transport_failures = 0
                        fatal_client = False
                        if cat_err == "client_error":
                            attempts = classify_new.get("attempts") or []
                            http_status = attempts[-1].get("http_status") if attempts else None
                            fatal_client = http_status in (401, 403, 404)
                        if cat_err in {"kill_switch", "unavailable"} or fatal_client:
                            abort_reason = f"fatal_transport_error:{cat_err}"
                            last_error = {
                                "stage": "classify",
                                "error_category": cat_err,
                                "error_detail": classify_new.get("error_detail"),
                                "at": _now_iso(),
                            }
                        elif consecutive_transport_failures >= max(
                            1, int(args.max_consecutive_transport_failures)
                        ):
                            abort_reason = "consecutive_transport_failures"
                            last_error = {
                                "stage": "classify",
                                "error_category": cat_err,
                                "error_detail": classify_new.get("error_detail"),
                                "consecutive": consecutive_transport_failures,
                                "at": _now_iso(),
                            }
                    elif classify_new is not None:
                        consecutive_transport_failures = 0
                    scope = _scope_summary(args, articles, state)
                    progress = build_progress(
                        articles=articles, split_by_hash=split_by_hash, state=state,
                        all_records=all_records, cfg_meta=cfg_meta,
                        status="running" if not abort_reason else "failed",
                        started_at=first_started_at, scope=scope, last_error=last_error,
                    )
                    progress["run_progress"] = {
                        "articles_to_process_start": total_to_process,
                        "articles_processed_this_run": processed_articles,
                        "records_written_this_run": written_records,
                    }
                    _atomic_write_json(progress_path, progress)
                    if processed_articles % 10 == 0 or processed_articles == total_to_process:
                        LOG.info(
                            "progress processed=%s/%s complete_all=%s/%s failures=%s",
                            processed_articles, total_to_process,
                            progress["overall"]["articles_complete"], progress["overall"]["articles"],
                            progress["counts"]["failure"],
                        )
                    if abort_reason:
                        LOG.error("aborting run: %s scene=%s", abort_reason,
                                  last_error.get("error_category") if last_error else "")
                        pending.clear()
                        break
            if abort_reason:
                for fut in list(in_flight):
                    fut.cancel()
                for fut, _art in list(in_flight.items()):
                    if fut.cancelled():
                        in_flight.pop(fut, None)
                        continue
                    try:
                        recs = fut.result()
                    except Exception:
                        continue
                    for rec in recs:
                        results_fh.write(json.dumps(_json_safe(rec), ensure_ascii=False) + "\n")
                        written_records += 1
                        all_records.append(rec)
                        state[(rec["article_hash"], rec["stage"])] = rec
                    in_flight.pop(fut, None)
                results_fh.flush()
    except KeyboardInterrupt:
        abort_reason = "interrupted"
        status = "interrupted"
        LOG.warning("interrupted by user")
    finally:
        try:
            results_fh.flush()
            results_fh.close()
        except Exception:
            pass
        try:
            client.close()
        except Exception:
            pass
        if not abort_reason:
            scope = _scope_summary(args, articles, state)
            scope_complete = scope["articles_complete"] == scope["articles"]
            overall_complete = all(
                _stage_counts(state, [h for h in split_by_hash if split_by_hash[h] == sp])["articles_complete"]
                == len([h for h in split_by_hash if split_by_hash[h] == sp])
                for sp in set(split_by_hash.values())
            )
            status = "completed" if overall_complete else ("scope_completed" if scope_complete else "partial")
        elif abort_reason == "interrupted":
            status = "interrupted"
        else:
            status = "failed"
        scope = _scope_summary(args, articles, state)
        progress = build_progress(
            articles=articles, split_by_hash=split_by_hash, state=state,
            all_records=all_records, cfg_meta=cfg_meta, status=status,
            started_at=first_started_at, scope=scope, last_error=last_error,
        )
        progress["abort_reason"] = abort_reason or None
        progress["run_progress"] = {
            "articles_to_process_start": locals().get("total_to_process", 0),
            "articles_processed_this_run": locals().get("processed_articles", 0),
            "records_written_this_run": written_records,
        }
        _atomic_write_json(progress_path, progress)
        run_entry["finished_at"] = _now_iso()
        run_entry["status"] = status
        run_entry["abort_reason"] = abort_reason or None
        run_entry["records_written"] = written_records
        cfg_out["updated_at"] = _now_iso()
        _atomic_write_json(config_path, cfg_out)
        LOG.info(
            "baseline finish status=%s scope_complete=%s/%s overall_complete=%s/%s failures=%s written=%s",
            status, scope["articles_complete"], scope["articles"],
            progress["overall"]["articles_complete"], progress["overall"]["articles"],
            progress["counts"]["failure"], written_records,
        )
        _restore_logging(handler)
    return 0 if status in ("completed", "scope_completed") else 1


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    return run_baseline(args)


if __name__ == "__main__":
    raise SystemExit(main())
