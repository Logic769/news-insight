"""对外响应统一包装。

前端规范要求所有接口返回 ``{code, msg, data}``。本模块在 HTTP 层统一改写
``/v1/*`` 的 JSON 响应，路由函数本身继续返回内部的 ``{"data": ..., "meta": ...}``
结构，避免 90 多个返回点逐个改动。

约定：

- 成功：``{"code": 0, "msg": "ok", "data": <原 data>, "meta": <原 meta，若有>}``
- 失败：``{"code": <非 0 整数>, "msg": <可读消息>, "data": null}``，HTTP 状态码保留；
  原错误体里的 ``details``（参数校验明细）原样保留。
- ``/health``、``/docs``、``/redoc``、``/openapi.json`` 不包装。
"""

from __future__ import annotations

import copy
import datetime as dt
import json
import logging
from collections.abc import Mapping
from typing import Any

from fastapi import HTTPException
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

LOG = logging.getLogger(__name__)

# 按错误名映射，保留「同一 HTTP 状态、不同业务含义」的区分。
# 机器码（error.code）与五位业务码（顶层 code）一起冻结在 WP9 契约 v2。
_CODE_BY_NAME = {
    "bad_request": 40001,
    "unauthorized": 40101,
    "permission": 40301,
    "not_found": 40400,
    "article_not_found": 40401,
    "checklist_not_found": 40402,
    "job_not_found": 40403,
    "method_not_allowed": 40501,
    "checklist_locked": 40901,
    "checklist_not_applicable": 40902,
    "job_not_resumable": 40903,
    "idempotency_key_conflict": 40904,
    "namespace_binding_conflict": 40905,
    "payload_too_large": 41301,
    "validation_error": 42201,
    "unsupported_hash_version": 42202,
    "batch_too_large": 42203,
    "rate_limited": 42901,
    "too_many_jobs": 42901,
    "internal_error": 50001,
    "upstream_error": 50201,
    "llm_paused": 50301,
    "db_busy": 50301,
    "db_readonly": 50301,
    "service_unavailable": 50301,
    "namespace_binding_missing": 50302,
    "gateway_timeout": 50401,
}

_MACHINE_BY_STATUS = {
    400: "bad_request",
    401: "unauthorized",
    403: "permission",
    404: "not_found",
    405: "method_not_allowed",
    408: "request_timeout",
    409: "conflict",
    413: "payload_too_large",
    422: "validation_error",
    423: "locked",
    429: "rate_limited",
    500: "internal_error",
    502: "upstream_error",
    503: "service_unavailable",
    504: "gateway_timeout",
}

_MACHINE_BY_BUSINESS = {
    code: name for name, code in _CODE_BY_NAME.items() if name not in ("rate_limited",)
}

_SAFE_STATUS_MESSAGE = {
    400: "请求参数不合法",
    401: "未登录或登录已过期",
    403: "当前账号无权执行该操作",
    404: "资源不存在",
    405: "不允许的请求方法",
    408: "请求超时",
    409: "请求冲突",
    413: "请求体过大",
    422: "请求参数校验失败",
    423: "请求被锁定",
    429: "请求过于频繁，请稍后再试",
    500: "服务器内部错误",
    502: "上游服务暂时不可用",
    503: "服务暂时不可用，请稍后再试",
    504: "上游服务超时",
}


def _safe_status_message(status: int) -> str:
    return _SAFE_STATUS_MESSAGE.get(
        status, "服务暂时不可用，请稍后再试" if status >= 500 else "请求失败"
    )

# 明确的非重试语义；其余 5xx 默认 retryable=true（写请求仍由客户端自行决定）。
_NON_RETRYABLE_MACHINES = {
    "bad_request",
    "validation_error",
    "unsupported_hash_version",
    "batch_too_large",
    "unauthorized",
    "permission",
    "not_found",
    "article_not_found",
    "checklist_not_found",
    "job_not_found",
    "method_not_allowed",
    "checklist_locked",
    "checklist_not_applicable",
    "job_not_resumable",
    "idempotency_key_conflict",
    "namespace_binding_conflict",
    "namespace_binding_missing",
    "payload_too_large",
    "db_readonly",
}

# 按 HTTP 状态兜底。5 位业务码：前 3 位是 HTTP 状态，后 2 位是同类序号。
_CODE_BY_STATUS = {
    400: 40001,
    401: 40101,
    403: 40301,
    404: 40400,
    405: 40501,
    408: 40801,
    409: 40901,
    413: 41301,
    422: 42201,
    423: 42301,
    429: 42901,
    500: 50001,
    502: 50201,
    503: 50301,
    504: 50401,
}


def error_code(status: int, name: Any = None) -> int:
    """把 HTTP 状态与业务错误名归一成稳定的整数业务码。"""
    if isinstance(name, str) and name in _CODE_BY_NAME:
        return _CODE_BY_NAME[name]
    return _CODE_BY_STATUS.get(status, 50001 if status >= 500 else 40001)


def machine_code(status: int, name: Any = None) -> str:
    """把路由错误名/HTTP 状态归一成稳定的 snake_case 机器码。"""
    if isinstance(name, str) and name:
        if name in _CODE_BY_NAME or name in _MACHINE_BY_STATUS.values():
            return name
        if name.isdigit():
            return _MACHINE_BY_STATUS.get(status, "internal_error" if status >= 500 else "bad_request")
    return _MACHINE_BY_STATUS.get(status, "internal_error" if status >= 500 else "bad_request")


def _format_utc(value: dt.datetime) -> str:
    current = value.astimezone(dt.timezone.utc)
    return current.strftime("%Y-%m-%dT%H:%M:%S.") + f"{current.microsecond // 1000:03d}Z"


def _parse_retry_after(headers: Mapping[str, str] | None) -> int | None:
    if not headers:
        return None
    raw = headers.get("retry-after") or headers.get("Retry-After")
    if raw is None:
        return None
    try:
        value = int(str(raw).strip())
    except (TypeError, ValueError):
        return None
    return value if value >= 0 else None


def _default_retryable(machine: str, status: int, retry_after_seconds: int | None) -> bool:
    if machine in _NON_RETRYABLE_MACHINES:
        return False
    if machine == "rate_limited":
        return retry_after_seconds is not None
    if machine in ("too_many_jobs", "llm_paused", "db_busy", "internal_error", "upstream_error"):
        return True
    return status >= 500


def success_body(payload: Any) -> dict[str, Any]:
    if isinstance(payload, dict) and "data" in payload:
        body: dict[str, Any] = {"code": 0, "msg": "ok", "data": payload["data"]}
        if "meta" in payload:
            body["meta"] = payload["meta"]
        return body
    return {"code": 0, "msg": "ok", "data": payload}


def error_body(
    status: int,
    payload: Any,
    *,
    headers: Mapping[str, str] | None = None,
    now: dt.datetime | None = None,
) -> dict[str, Any]:
    """构建兼容旧顶层 + additive error 对象的统一错误信封。

    旧客户端继续读顶层 code/msg/data/details；新客户端读 error 对象的机器码、
    retryable 与 retry_after_*。Retry-After 头与 body 的 retry_after_seconds 同源。
    """
    message = "请求失败"
    top_message = ""
    error_message = ""
    top_details: Any = None
    error_details: Any = None
    details: Any = None
    name: Any = None
    retryable: bool | None = None
    retry_after_seconds: int | None = None
    retry_after_at: str | None = None
    top_code: int | None = None
    top_data: Any = None
    if isinstance(payload, dict):
        error = payload.get("error")
        is_envelope = "code" in payload and "msg" in payload
        if is_envelope and isinstance(payload.get("code"), int) and payload.get("code") != 0:
            top_code = int(payload["code"])
        if "data" in payload:
            top_data = payload.get("data")
        if "details" in payload:
            top_details = payload.get("details")
        top_message = str(payload.get("msg") or "")
        if isinstance(error, dict):
            name = error.get("code")
            error_message = str(error.get("message") or "")
            if "details" in error:
                error_details = error.get("details")
            if isinstance(error.get("retryable"), bool):
                retryable = error["retryable"]
            raw_seconds = error.get("retry_after_seconds")
            if isinstance(raw_seconds, (int, float)) and not isinstance(raw_seconds, bool):
                retry_after_seconds = max(0, int(raw_seconds))
            raw_at = error.get("retry_after_at")
            if isinstance(raw_at, str) and raw_at:
                retry_after_at = raw_at
        if isinstance(payload.get("detail"), (dict, list)):
            detail_message = "请求参数校验失败"
        else:
            detail_message = str(payload.get("detail") or "")
        # 消息优先级与冻结契约一致：顶层 msg > error.message > detail > 默认文案。
        if top_message:
            message = top_message
        elif error_message:
            message = error_message
        elif detail_message:
            message = detail_message
        # details 优先级：顶层 details（非 null）> error.details；嵌套只作缺省回填。
        details = top_details if top_details is not None else error_details
    if not message:
        message = "请求失败"
    if retry_after_seconds is None:
        retry_after_seconds = _parse_retry_after(headers)
    machine = machine_code(status, name)
    if top_code is not None:
        business_code = top_code
        if name is None or (isinstance(name, str) and name.isdigit()):
            machine = _MACHINE_BY_BUSINESS.get(business_code, machine_code(status, None))
    else:
        business_code = error_code(status, machine)
    if retryable is None:
        retryable = _default_retryable(machine, status, retry_after_seconds)
    error_out: dict[str, Any] = {
        "code": machine,
        "status": int(status),
        "message": message,
        "details": details,
        "retryable": bool(retryable),
    }
    if retry_after_seconds is not None:
        error_out["retry_after_seconds"] = retry_after_seconds
        if retry_after_at is None:
            base = now or dt.datetime.now(dt.timezone.utc)
            retry_after_at = _format_utc(base + dt.timedelta(seconds=retry_after_seconds))
        error_out["retry_after_at"] = retry_after_at
    elif retry_after_at is not None:
        error_out["retry_after_at"] = retry_after_at
    body: dict[str, Any] = {
        "code": int(business_code),
        "msg": message,
        "data": top_data if isinstance(payload, dict) and "code" in payload and "msg" in payload else None,
        "details": details,
        "error": error_out,
    }
    return body


def _rebuild(
    response: Response,
    content: dict[str, Any],
    *,
    extra_headers: Mapping[str, str] | None = None,
    drop_headers: set[str] | None = None,
) -> JSONResponse:
    dropped = {key.lower() for key in (drop_headers or set())}
    headers = {
        key: value
        for key, value in response.headers.items()
        if key.lower() not in {"content-length", "content-type"} | dropped
    }
    if extra_headers:
        extra_lower = {key.lower() for key in extra_headers}
        headers = {
            key: value for key, value in headers.items() if key.lower() not in extra_lower
        }
        headers.update(extra_headers)
    return JSONResponse(status_code=response.status_code, content=content, headers=headers)


def _error_rebuild(response: Response, payload: Any) -> JSONResponse:
    content = error_body(response.status_code, payload, headers=response.headers)
    seconds = content.get("error", {}).get("retry_after_seconds")
    extra = {"Retry-After": str(seconds)} if seconds is not None else None
    return _rebuild(
        response,
        content,
        extra_headers=extra,
        drop_headers={"retry-after"},
    )


def http_error(
    status: int,
    message: str,
    *,
    code: str | None = None,
    details: Any = None,
    retryable: bool | None = None,
    retry_after_seconds: int | None = None,
    headers: Mapping[str, str] | None = None,
) -> HTTPException:
    """构造带机器码/重试语义的 HTTPException，由统一异常处理器落成错误信封。"""
    hdrs = dict(headers or {})
    if retry_after_seconds is not None:
        hdrs["Retry-After"] = str(max(0, int(retry_after_seconds)))
    if status == 401 and not any(k.lower() == "www-authenticate" for k in hdrs):
        # 401 统一带 Bearer challenge（与鉴权中间件及 wp9-contract-v2/error-401.json 一致）。
        hdrs["WWW-Authenticate"] = "Bearer"
    exc = HTTPException(status_code=status, detail=message, headers=hdrs or None)
    exc.error_code = code  # type: ignore[attr-defined]
    exc.error_details = details  # type: ignore[attr-defined]
    exc.error_retryable = retryable  # type: ignore[attr-defined]
    exc.error_retry_after_seconds = retry_after_seconds  # type: ignore[attr-defined]
    return exc


class UnifiedResponseMiddleware(BaseHTTPMiddleware):
    """把 ``/v1/*`` 的 JSON 响应改写为统一信封。"""

    async def dispatch(self, request: Request, call_next):
        path = request.url.path
        try:
            response = await call_next(request)
        except Exception as exc:  # noqa: BLE001 - 未处理异常也必须落在 /v1 统一信封里
            LOG.error(
                "未处理异常: %s %s (%s)",
                request.method,
                request.url.path,
                type(exc).__name__,
            )
            return JSONResponse(
                status_code=500,
                content=error_body(500, {"msg": "服务器内部错误"}),
                headers={"Cache-Control": "no-store"} if path.startswith("/v1/") else None,
            )
        # Tokens, session info, personal data and validation details must never be
        # stored by browsers or intermediate caches. All /v1 responses are dynamic
        # (auth, me, admin, ingest, errors); mark them no-store at the outer edge.
        if path.startswith("/v1/"):
            response.headers["Cache-Control"] = "no-store"
        if not path.startswith("/v1/") or response.status_code in {204, 304}:
            return response

        chunks = [chunk async for chunk in response.body_iterator]
        raw = b"".join(chunks)
        content_type = response.headers.get("content-type", "").lower()

        if "application/json" not in content_type:
            if response.status_code >= 400:
                LOG.warning(
                    "非 JSON 错误响应按安全文案归一: %s %s status=%s bytes=%d",
                    request.method,
                    path,
                    response.status_code,
                    len(raw),
                )
                return _error_rebuild(
                    response, {"msg": _safe_status_message(response.status_code)}
                )
            return _rebuild_stream(response, raw, content_type)

        try:
            payload = json.loads(raw) if raw else None
        except (UnicodeDecodeError, json.JSONDecodeError):
            if response.status_code >= 400:
                LOG.warning("无法解析 %s %s 的错误响应体", request.method, path)
                return _error_rebuild(
                    response, {"msg": _safe_status_message(response.status_code)}
                )
            LOG.warning("无法解析 %s %s 的响应体，按成功空数据包装", request.method, path)
            return _rebuild(response, success_body(None))

        if response.status_code >= 400:
            # 未匹配路由/方法由 Starlette 直接返回 {"detail": ...}，旧路由也可能
            # 直接返回旧顶层信封；两种情况都统一补齐 additive error 对象。
            return _error_rebuild(response, payload)
        if isinstance(payload, dict) and "code" in payload and "msg" in payload:
            # 已经是统一信封（例如未来的新路由直接返回信封），保留原业务码，
            # 不能因为 HTTP 4xx 被状态码兜底覆盖成通用码。
            return _rebuild(response, payload)
        if isinstance(payload, dict) and "error" in payload:
            return _error_rebuild(response, payload)
        return _rebuild(response, success_body(payload))


def _rebuild_stream(response: Response, raw: bytes, content_type: str) -> Response:
    """非 JSON 的成功响应原样透传（目前 /v1 下没有，保留以防未来加下载接口）。"""
    headers = {
        key: value
        for key, value in response.headers.items()
        if key.lower() != "content-length"
    }
    if content_type:
        headers["content-type"] = content_type
    return Response(
        content=raw,
        status_code=response.status_code,
        headers=headers,
        media_type=content_type or None,
    )


def install(app) -> None:
    """注册统一响应中间件，并让 OpenAPI 文档显示包装后的结构。"""
    app.add_middleware(UnifiedResponseMiddleware)
    # 先清掉可能存在的原始缓存，下面只缓存「包装后」的 schema；否则直接读
    # app.openapi_schema 的工具会拿到未包装的旧契约。
    app.openapi_schema = None
    original_openapi = app.openapi

    def openapi() -> dict[str, Any]:
        cached = getattr(app, "_wire_openapi_schema", None)
        if cached is not None:
            return cached
        schema = copy.deepcopy(original_openapi())
        components = schema.setdefault("components", {}).setdefault("schemas", {})
        components["ApiError"] = {
            "type": "object",
            "required": ["code", "msg", "data"],
            "properties": {
                "code": {"type": "integer", "example": 40101},
                "msg": {"type": "string", "example": "未登录或登录已过期"},
                "data": {"description": "错误响应恒为 null"},
                "details": {
                    "description": "参数校验明细等可选上下文",
                },
                "error": {
                    "type": "object",
                    "required": ["code", "status", "message", "retryable"],
                    "properties": {
                        "code": {"type": "string", "example": "unauthorized"},
                        "status": {"type": "integer", "example": 401},
                        "message": {"type": "string"},
                        "details": {},
                        "retryable": {"type": "boolean"},
                        "retry_after_seconds": {"type": "integer"},
                        "retry_after_at": {"type": "string"},
                    },
                },
            },
        }
        for path, methods in schema.get("paths", {}).items():
            if not path.startswith("/v1/"):
                continue
            for method, operation in methods.items():
                if method.lower() not in {"get", "post", "put", "patch", "delete"}:
                    continue
                responses = operation.setdefault("responses", {})
                for status, response in responses.items():
                    if not status.startswith("2"):
                        continue
                    inner = (
                        response.get("content", {})
                        .get("application/json", {})
                        .get("schema")
                    )
                    # 路由返回裸 dict 时 FastAPI 生成
                    # {"type":"object","additionalProperties":true,...}，它描述的是
                    # 包装前的整个响应体，不是 data 的值。无法据此推断 data 结构时
                    # 不约束 data，避免把数组结果文档化成 object。
                    if (
                        isinstance(inner, dict)
                        and inner.get("type") == "object"
                        and inner.get("additionalProperties") is True
                        and "properties" not in inner
                    ):
                        inner = None
                    response["content"] = {
                        "application/json": {
                            "schema": {
                                "type": "object",
                                "required": ["code", "msg", "data"],
                                "properties": {
                                    "code": {"type": "integer", "example": 0},
                                    "msg": {"type": "string", "example": "ok"},
                                    "data": inner or {},
                                    "meta": {"type": "object"},
                                },
                            }
                        }
                    }
                for status in ("400", "401", "403", "404", "409", "422", "429", "500", "502", "503"):
                    # FastAPI 会为带参数的路由预置 422 + HTTPValidationError，
                    # 必须覆盖而不是 setdefault，否则文档仍描述旧的 detail 结构。
                    # 但已有自定义 schema 的路由保留其描述与 headers。
                    existing = responses.get(status)
                    existing_schema = (
                        existing.get("content", {})
                        .get("application/json", {})
                        .get("schema")
                        if isinstance(existing, dict)
                        else None
                    )
                    existing_description = (
                        existing.get("description") if isinstance(existing, dict) else None
                    )
                    custom_description = existing_description not in (
                        None,
                        "",
                        "Successful Response",
                    )
                    custom_schema = (
                        isinstance(existing_schema, dict)
                        and existing_schema.get("$ref")
                        not in (None, "#/components/schemas/HTTPValidationError")
                    )
                    if status != "422" and (custom_description or custom_schema):
                        continue
                    responses[status] = {
                        "description": "统一错误响应",
                        "content": {
                            "application/json": {
                                "schema": {"$ref": "#/components/schemas/ApiError"}
                            }
                        },
                    }
        app._wire_openapi_schema = schema
        app.openapi_schema = schema
        return schema

    app.openapi = openapi  # type: ignore[method-assign]
