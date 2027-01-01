"""Minimal OpenAI-compatible chat client that always answers with JSON.

Design notes (borrowed from refuel-ai/autolabel's closed-set flow):

* The caller supplies the allowed output space; this layer never invents labels.
* Responses are parsed defensively: models wrap JSON in prose or fences often.
* When no API key is configured we report `available == False` so callers can
  fall back to deterministic rules instead of failing the whole run.
"""

from __future__ import annotations

import json
import logging
import random
import re
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any

import httpx

from app import concurrency, telemetry
from app.settings import Settings

LOG = logging.getLogger("news_insight.llm")

_FENCE_RE = re.compile(r"```(?:json)?\s*(.*?)\s*```", re.DOTALL)

# 429/5xx 是网关限流或瞬时故障，退避后重试；401/400 等配置错误重试没有意义。
_RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class LLMError(RuntimeError):
    def __init__(
        self,
        message: str = "",
        *,
        status: str = "error",
        http_status: int | None = None,
        reason: str = "",
        retry_after: float | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.http_status = http_status
        self.reason = reason
        self.retry_after = retry_after


class LLMPauseError(LLMError):
    """批次级暂停控制流（预算/熔断）：阶段不得吞掉降级，必须向上传播保留恢复状态。"""


class LLMBudgetExceeded(LLMPauseError):
    """预算 hard limit 在物理请求发出前拒绝；调用方按降级/排队语义处理。"""


class LLMCircuitOpen(LLMPauseError):
    """供应商错误率熔断开启，阻止新的物理请求。"""


def _safe_int(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = int(value)
    except (TypeError, ValueError):
        return None
    return number if number >= 0 else None


def _extract_usage(data: dict[str, Any]) -> dict[str, Any] | None:
    """读取 provider usage；字段缺失/非法返回 None，由调用方估算并标 estimated。"""
    usage = data.get("usage")
    if not isinstance(usage, dict):
        return None
    input_tokens = _safe_int(usage.get("prompt_tokens"))
    if input_tokens is None:
        input_tokens = _safe_int(usage.get("input_tokens"))
    output_tokens = _safe_int(usage.get("completion_tokens"))
    if output_tokens is None:
        output_tokens = _safe_int(usage.get("output_tokens"))
    if input_tokens is None or output_tokens is None:
        return None
    cache_tokens = _safe_int(usage.get("prompt_cache_hit_tokens"))
    if cache_tokens is None:
        cache_tokens = _safe_int(usage.get("cache_read_input_tokens"))
    if cache_tokens is None:
        details = usage.get("prompt_tokens_details")
        if isinstance(details, dict):
            cache_tokens = _safe_int(details.get("cached_tokens"))
    cache_tokens = min(cache_tokens or 0, input_tokens)
    return {
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cache_tokens": cache_tokens,
        "cache_hit": cache_tokens > 0,
    }


def _retry_after_seconds(resp: httpx.Response) -> float | None:
    """Parse Retry-After (seconds or HTTP date); None when absent/unparseable."""
    raw = (resp.headers.get("retry-after") or "").strip()
    if not raw:
        return None
    try:
        seconds = float(raw)
    except ValueError:
        try:
            when = parsedate_to_datetime(raw)
        except (TypeError, ValueError):
            return None
        if when.tzinfo is None:
            when = when.replace(tzinfo=timezone.utc)
        return max(0.0, (when - datetime.now(timezone.utc)).total_seconds())
    return max(0.0, seconds)


def _extract_json(text: str) -> dict[str, Any] | None:
    text = (text or "").strip()
    if not text:
        return None
    candidates = [text]
    fenced = _FENCE_RE.search(text)
    if fenced:
        candidates.insert(0, fenced.group(1))
    start, end = text.find("{"), text.rfind("}")
    if start != -1 and end > start:
        candidates.append(text[start : end + 1])
    for cand in candidates:
        try:
            parsed = json.loads(cand)
        except (ValueError, TypeError):
            continue
        if isinstance(parsed, dict):
            return parsed
    return None


class LLMClient:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        # 全进程共享一个连接池：每次调用新建 httpx.Client 会在 100 并发下
        # 反复做 TCP/TLS 握手，并把 TIME_WAIT 堆满。httpx.Client 本身线程安全。
        self._client = httpx.Client(
            timeout=settings.llm_timeout,
            limits=httpx.Limits(
                max_connections=max(20, settings.analyze_concurrency * 2),
                max_keepalive_connections=min(100, max(10, settings.analyze_concurrency)),
            ),
        )
        self._provider_limit = max(1, int(settings.llm_max_concurrency))
        self._provider_key = settings.llm_base_url or "default"
        self._model_limit = int(settings.llm_model_max_concurrency)
        self._model_key = f"{settings.llm_base_url or 'default'}|{settings.llm_model}"
        self._lease_seconds = max(
            float(getattr(settings, "concurrency_lease_seconds", 300) or 300),
            float(settings.llm_timeout) * 2.0 + 30.0,
        )

    @property
    def available(self) -> bool:
        # NEWS_SOURCE_MODE=demo promises "never touch the network" (README/
        # settings docs).  Without this guard a configured LLM_API_KEY would
        # still call the LLM API during a demo batch.
        return self.settings.llm_enabled and self.settings.news_source_mode != "demo"

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> LLMClient:
        return self

    def __exit__(self, *exc_info) -> None:
        self.close()

    def _acquire_slots(self, timeout: float) -> tuple[list[Any] | None, str]:
        """Acquire shared provider/model slots; returns (handles, timeout_reason)."""
        handles: list[Any] = []
        provider = concurrency.acquire(
            self.settings,
            "llm_provider",
            self._provider_key,
            self._provider_limit,
            timeout=timeout,
            lease_seconds=self._lease_seconds,
        )
        if provider is None:
            return None, "LLM 并发等待超时"
        handles.append(provider)
        if self._model_limit > 0:
            model = concurrency.acquire(
                self.settings,
                "llm_model",
                self._model_key,
                self._model_limit,
                timeout=timeout,
                lease_seconds=self._lease_seconds,
            )
            if model is None:
                provider.release()
                return None, "LLM 模型并发等待超时"
            handles.append(model)
        return handles, ""

    def _estimate_reservation_cost(self, input_chars: int) -> float:
        pricing = telemetry.load_pricing(self.settings)
        if not pricing.get("valid"):
            return 0.0
        rates = (pricing.get("models") or {}).get(self.settings.llm_model)
        if not isinstance(rates, dict):
            return 0.0
        try:
            inp = float(rates.get("input_per_mtok", 0.0))
            out = float(rates.get("output_per_mtok", 0.0))
        except (TypeError, ValueError):
            return 0.0
        input_tokens = telemetry.estimate_tokens(max(0, int(input_chars or 0)))
        output_tokens = min(1024, max(64, input_tokens // 4))
        return max(0.0, (input_tokens * inp + output_tokens * out) / 1_000_000.0)

    def chat_json(self, system: str, user: str, *, retries: int = 2) -> dict[str, Any]:
        ctx = telemetry.current_context()
        stage = ctx.get("stage") or "unknown"
        kill_fn = getattr(self.settings, "llm_stage_kill_switch", None)
        if callable(kill_fn):
            stage_killed = bool(kill_fn(stage))
        else:
            stage_killed = bool(getattr(self.settings, "llm_kill_switch", False)) or bool(
                getattr(self.settings, f"llm_kill_switch_{stage}", False)
            )
        if stage_killed:
            global_kill = bool(getattr(self.settings, "llm_kill_switch", False))
            reason = "kill_switch" if global_kill or stage == "unknown" else f"kill_switch:{stage}"
            telemetry.mark_blocked("kill_switch", reason, settings=self.settings)
            raise LLMError(
                "LLM 已被 kill switch 禁用" if global_kill else f"LLM 阶段 {stage} 已被 kill switch 禁用",
                status="kill_switch",
                reason=reason,
            )
        if not self.available:
            raise LLMError("未配置 LLM_API_KEY")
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
        prompt_version = ctx.get("prompt_version") or ""
        job_id = str(ctx.get("job_id") or "")
        last_err: Exception | None = None
        last_status = "error"
        last_http_status: int | None = None
        last_retry_after: float | None = None
        last_reason = ""
        for attempt in range(retries + 1):
            budget = telemetry.evaluate_budget(self.settings)
            if budget.get("hard_exceeded"):
                reason = str(budget.get("reason") or "budget_hard_limit")
                telemetry.mark_blocked("budget_rejected", reason, settings=self.settings)
                raise LLMBudgetExceeded(
                    telemetry.budget_block_message(reason),
                    status="budget_rejected",
                    reason=reason,
                )
            resp: httpx.Response | None = None
            retry_after: float | None = None
            started = time.monotonic()
            status = "error"
            http_status: int | None = None
            input_tokens = 0
            output_tokens = 0
            cache_tokens = 0
            cache_hit = False
            estimated = False
            usage_missing = False
            content = ""
            parsed: dict[str, Any] | None = None
            usage: dict[str, Any] | None = None
            handles: list[Any] | None = None
            reservation_id: str | None = None
            probe_granted = False
            circuit_recorded = False
            try:
                timeout = max(0.1, float(self.settings.llm_timeout))
                handles, wait_reason = self._acquire_slots(timeout)
                if handles is None:
                    status = "timeout"
                    telemetry.note_stage_status("timeout")
                    last_err = LLMError(
                        wait_reason, status="timeout", reason="concurrency_timeout"
                    )
                    last_status = status
                    last_http_status = None
                    continue
                reservation = telemetry.reserve_budget(
                    self.settings,
                    estimated_cost=self._estimate_reservation_cost(input_chars),
                    stage=stage,
                    job_id=job_id,
                )
                if not reservation.get("allowed", False):
                    reason = str(reservation.get("reason") or "budget_hard_limit")
                    telemetry.mark_blocked("budget_rejected", reason, settings=self.settings)
                    raise LLMBudgetExceeded(
                        telemetry.budget_block_message(reason),
                        status="budget_rejected",
                        reason=reason,
                    )
                reservation_id = (
                    str(reservation.get("reservation_id") or "")
                    if reservation.get("reserved")
                    else None
                )
                # Final breaker decision after concurrency slots + budget reservation
                # so an early exit can never leak a half-open probe lease.
                allowed, breaker = telemetry.circuit_allow(self.settings)
                if not allowed:
                    telemetry.mark_blocked("circuit_open", "circuit_open", settings=self.settings)
                    raise LLMCircuitOpen(
                        "LLM 供应商错误率熔断开启，已阻止新请求", status="circuit_open"
                    )
                probe_granted = bool(
                    allowed and isinstance(breaker, dict) and breaker.get("state") == "half_open"
                )
                try:
                    resp = self._client.post(
                        url,
                        json=payload,
                        headers={
                            "Authorization": f"Bearer {self.settings.llm_api_key}",
                            "Content-Type": "application/json",
                        },
                    )
                except httpx.TimeoutException as exc:
                    status = "timeout"
                    last_err = LLMError("LLM 请求超时", status="timeout")
                    LOG.warning("LLM 请求超时(第 %s 次): %s", attempt + 1, type(exc).__name__)
                except httpx.HTTPError as exc:
                    status = "network_error"
                    last_err = LLMError("LLM 网络请求失败", status="network_error")
                    LOG.warning(
                        "LLM 请求失败(第 %s 次): %s",
                        attempt + 1,
                        telemetry.redact_text(f"{type(exc).__name__}: {exc}", self.settings),
                    )
                else:
                    http_status = int(resp.status_code)
                    if resp.status_code < 400:
                        try:
                            data = resp.json()
                            if not isinstance(data, dict):
                                raise ValueError(f"LLM 响应 JSON 不是对象: {type(data).__name__}")
                            usage = _extract_usage(data)
                            content = (
                                data.get("choices", [{}])[0].get("message", {}).get("content", "")
                            )
                            if not isinstance(content, str):
                                content = ""
                            parsed = _extract_json(content)
                        except (ValueError, KeyError, IndexError, TypeError, AttributeError) as exc:
                            status = "parse_failed"
                            last_err = LLMError("LLM 响应解析失败", status="parse_failed")
                            LOG.warning(
                                "LLM 响应解析失败(第 %s 次): %s", attempt + 1, type(exc).__name__
                            )
                        else:
                            if parsed is not None:
                                status = "success"
                            else:
                                status = "parse_failed"
                                last_err = LLMError(
                                    "LLM 响应中没有可解析的 JSON", status="parse_failed"
                                )
                                LOG.warning("LLM 响应解析失败(第 %s 次): 没有 JSON", attempt + 1)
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
                        retry_after = _retry_after_seconds(resp)
                        LOG.warning("LLM 调用失败(第 %s 次): HTTP %s", attempt + 1, http_status)
                if status == "success" and parsed is not None:
                    if usage is not None:
                        input_tokens = int(usage["input_tokens"])
                        output_tokens = int(usage["output_tokens"])
                        cache_tokens = int(usage["cache_tokens"])
                        cache_hit = bool(usage["cache_hit"])
                    else:
                        estimated = True
                        usage_missing = True
                        input_tokens = telemetry.estimate_tokens(input_chars)
                        output_tokens = telemetry.estimate_tokens(len(content))
                    attempt_row = telemetry.record_attempt(
                        self.settings,
                        stage=stage,
                        prompt_version=prompt_version,
                        engine="llm",
                        model_version=self.settings.llm_model,
                        provider=telemetry.provider_label(self.settings),
                        operation="chat_json",
                        attempt=attempt + 1,
                        duration_ms=int(round((time.monotonic() - started) * 1000)),
                        status="success",
                        http_status=http_status,
                        input_chars=input_chars,
                        input_tokens=input_tokens,
                        output_tokens=output_tokens,
                        cache_hit=cache_hit,
                        cache_tokens=cache_tokens,
                        estimated=estimated,
                        usage_missing=usage_missing,
                        retry_after=None,
                        reservation_id=reservation_id or "",
                    )
                    telemetry.settle_budget(
                        self.settings, reservation_id, cost=attempt_row.get("cost")
                    )
                    reservation_id = None
                    telemetry.circuit_record(self.settings, status="success")
                    circuit_recorded = True
                    return parsed
                # 非成功路径：解析失败/网络错误/HTTP 错误也记录 usage（有则用，无则估算）。
                if usage is not None:
                    input_tokens = int(usage["input_tokens"])
                    output_tokens = int(usage["output_tokens"])
                    cache_tokens = int(usage["cache_tokens"])
                    cache_hit = bool(usage["cache_hit"])
                else:
                    estimated = True
                    usage_missing = True
                    input_tokens = telemetry.estimate_tokens(input_chars)
                    output_tokens = telemetry.estimate_tokens(len(content))
                attempt_row = telemetry.record_attempt(
                    self.settings,
                    stage=stage,
                    prompt_version=prompt_version,
                    engine="llm",
                    model_version=self.settings.llm_model,
                    provider=telemetry.provider_label(self.settings),
                    operation="chat_json",
                    attempt=attempt + 1,
                    duration_ms=int(round((time.monotonic() - started) * 1000)),
                    status=status,
                    http_status=http_status,
                    input_chars=input_chars,
                    input_tokens=input_tokens,
                    output_tokens=output_tokens,
                    cache_hit=cache_hit,
                    cache_tokens=cache_tokens,
                    estimated=estimated,
                    usage_missing=usage_missing,
                    retry_after=retry_after,
                    reservation_id=reservation_id or "",
                )
                telemetry.settle_budget(
                    self.settings, reservation_id, cost=attempt_row.get("cost")
                )
                reservation_id = None
                telemetry.circuit_record(self.settings, status=status)
                circuit_recorded = True
                last_status = status
                last_http_status = http_status
                if retry_after is not None:
                    last_retry_after = retry_after
                if status == "client_error":
                    raise last_err or LLMError(
                        "LLM 调用失败",
                        status=status,
                        http_status=http_status,
                        retry_after=last_retry_after,
                    )
                if attempt < retries:
                    # Retry-After 是严格下界（不乘抖动打折）；超过允许上限时
                    # 不提前重试，直接按当前失败结束并保留 retry_after。
                    if retry_after is not None:
                        max_after = float(
                            getattr(self.settings, "llm_retry_after_max_seconds", 30.0) or 30.0
                        )
                        if retry_after > max_after:
                            last_reason = "retry_after_exceeds_max"
                            LOG.warning(
                                "LLM %s Retry-After %.1fs 超过上限 %.1fs，停止重试",
                                status, retry_after, max_after,
                            )
                            break
                        delay = max(0.0, float(retry_after))
                    else:
                        # 无 Retry-After：指数退避 + ±20% 抖动避免惊群。
                        base = 0.5 * (2**attempt)
                        delay = min(30.0, max(0.1, base)) * (0.8 + random.random() * 0.4)
                    time.sleep(delay)
            finally:
                if probe_granted and not circuit_recorded:
                    try:
                        telemetry.circuit_probe_release(self.settings)
                    except Exception:
                        pass
                if reservation_id:
                    telemetry.release_budget(self.settings, reservation_id)
                for handle in reversed(handles or []):
                    try:
                        handle.release()
                    except Exception:
                        pass
        message = str(last_err) if last_err is not None else "LLM 调用失败"
        raise LLMError(
            message,
            status=last_status,
            http_status=last_http_status,
            retry_after=last_retry_after,
            reason=last_reason,
        )
