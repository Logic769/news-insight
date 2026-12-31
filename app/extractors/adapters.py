"""候选抽取适配器接口：纯规则适配器与可选本地模型占位适配器。

本地模型适配器只在显式配置且已注册 loader 时可用；没有模型文件/路径或 loader 时
明确返回 unavailable，绝不自动下载权重或联网，也不导入未经批准的第三方包。
"""

from __future__ import annotations

import hashlib
import logging
import re
import threading
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from app.extractors.base import RULE_ENGINE, RULE_VERSION, ExtractorContext

LOG = logging.getLogger("news_insight.extraction.adapters")
_ADMISSION_VERSION = "local-model-admission-1"
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_MIN_BENCHMARK_RECORDS = 500
_MIN_BENCHMARK_SOURCES = 50


class AdapterUnavailable(RuntimeError):
    """适配器缺失、未配置、未注册或加载失败。"""


@dataclass(frozen=True)
class AdapterStatus:
    available: bool
    reason: str
    engine: str
    version: str = ""


class ExtractionAdapter(Protocol):
    engine: str
    version: str

    def status(self) -> AdapterStatus: ...

    def extract_fields(self, text: str, schema: Any, context: ExtractorContext) -> Any: ...


class RuleExtractionAdapter:
    """纯规则适配器。"""

    engine = RULE_ENGINE
    version = RULE_VERSION

    def status(self) -> AdapterStatus:
        return AdapterStatus(True, "ready", self.engine, self.version)

    def extract_fields(self, text: str, schema: Any, context: ExtractorContext) -> Any:
        from app import extraction as ext

        return ext.extract_with_rules_v2(schema, text, context.base)


# 未来经授权接入的本地模型 loader：callable(model_path) -> object with
# extract_fields(text, schema, context) -> ExtractionResult。默认空，第三方模型
# （GFiNER/UIE 等）未获 license/资源批准前不注册，也不安装依赖。
_LOCAL_LOADERS: dict[str, tuple[Callable[[str], Any], list[tuple[str, str, int]]]] = {}
_ADAPTER_CACHE: dict[tuple[str, str], LocalModelAdapter] = {}
_CACHE_LOCK = threading.Lock()


def _validate_admission(admission: Any) -> list[tuple[str, str, int]]:
    """运行时强绑定：未通过离线准入的候选不得注册 loader（fail-closed）。

    返回需要加载时校验的 (相对路径, sha256, size_bytes) 列表。任何缺失/不满足
    都抛 ValueError；准入工具与运行时使用相同的 manifest 结构与阈值。
    """
    if not isinstance(admission, dict):
        raise ValueError("local model admission manifest is required")
    blockers: list[str] = []
    if admission.get("manifest_version") != _ADMISSION_VERSION:
        blockers.append("manifest_version")
    if admission.get("eligible") is not True:
        blockers.append("not_eligible")
    lic = admission.get("license")
    if not isinstance(lic, dict) or str(lic.get("review_status") or "").lower() != "approved":
        blockers.append("license_not_approved")
    weights = admission.get("weights")
    files = weights.get("files") if isinstance(weights, dict) else None
    specs: list[tuple[str, str, int]] = []
    if not isinstance(weights, dict):
        blockers.append("weights_missing")
    else:
        if weights.get("offline_required") is not True:
            blockers.append("weights_offline_not_required")
        if weights.get("download_at_runtime") is not False:
            blockers.append("runtime_download_forbidden")
        if not isinstance(files, list) or not files:
            blockers.append("weights_files_missing")
        else:
            for item in files:
                if not isinstance(item, dict):
                    blockers.append("weights_file_invalid")
                    continue
                rel = str(item.get("path") or "").strip()
                sha = str(item.get("sha256") or "").strip().lower()
                size = item.get("size_bytes")
                if (
                    not rel
                    or rel.startswith("/")
                    or ".." in Path(rel).parts
                    or not _SHA256_RE.match(sha)
                    or isinstance(size, bool)
                    or not isinstance(size, int)
                    or size <= 0
                ):
                    blockers.append("weights_file_invalid")
                    continue
                specs.append((rel, sha, size))
    runtime = admission.get("runtime")
    if not isinstance(runtime, dict) or runtime.get("requires_network") is not False:
        blockers.append("runtime_requires_network")
    bench = admission.get("benchmark")
    dataset = bench.get("dataset") if isinstance(bench, dict) else None
    if not isinstance(bench, dict) or not isinstance(dataset, dict):
        blockers.append("benchmark_missing")
    else:
        n_records = dataset.get("n_records")
        n_sources = dataset.get("n_sources")
        if isinstance(n_records, bool) or not isinstance(n_records, int) or n_records < _MIN_BENCHMARK_RECORDS:
            blockers.append("benchmark_sample_size")
        if isinstance(n_sources, bool) or not isinstance(n_sources, int) or n_sources < _MIN_BENCHMARK_SOURCES:
            blockers.append("benchmark_sources")
        if dataset.get("split") != "test" or dataset.get("frozen") is not True:
            blockers.append("benchmark_not_frozen_test")
        if dataset.get("acceptance_eligible") is not True:
            blockers.append("benchmark_not_acceptance_eligible")
        if not str(bench.get("evidence_path") or "").strip():
            blockers.append("benchmark_evidence_missing")
    if blockers:
        raise ValueError("local model admission rejected: " + ", ".join(sorted(set(blockers))))
    return specs


def _verify_admitted_weights(model_path: str, specs: list[tuple[str, str, int]]) -> str:
    path = Path(model_path)
    root = (path if path.is_dir() else path.parent).resolve()
    for rel, expected_sha, expected_size in specs:
        target = (root / rel).resolve()
        if target != root and root not in target.parents:
            return "admission_weight_path_escape"
        if not target.is_file():
            return "admission_weight_missing"
        if target.stat().st_size != expected_size:
            return "admission_weight_size_mismatch"
        digest = hashlib.sha256()
        with target.open("rb") as fh:
            for chunk in iter(lambda: fh.read(1024 * 1024), b""):
                digest.update(chunk)
        if digest.hexdigest() != expected_sha:
            return "admission_weight_hash_mismatch"
    return ""


def register_local_loader(
    backend: str,
    loader: Callable[[str], Any],
    *,
    admission: dict[str, Any] | None = None,
) -> None:
    key = backend.strip().lower()
    if not key:
        raise ValueError("backend 不能为空")
    specs = _validate_admission(admission)
    with _CACHE_LOCK:
        _LOCAL_LOADERS[key] = (loader, specs)
        # 注册新 loader 后使旧缓存失效，下一次获取时懒加载。
        _ADAPTER_CACHE.clear()


def reset_adapter_cache() -> None:
    with _CACHE_LOCK:
        _ADAPTER_CACHE.clear()


class LocalModelAdapter:
    """可选本地模型占位适配器：懒加载、进程复用、失败隔离。"""

    engine = "local"

    def __init__(self, backend: str, model_path: str) -> None:
        self.backend = (backend or "").strip().lower()
        self.model_path = (model_path or "").strip()
        self.version = "local-unloaded"
        self._model: Any | None = None
        self._load_attempted = False
        self._load_error = ""
        self._lock = threading.Lock()

    def _config_error(self) -> str:
        if not self.backend:
            return "backend_not_configured"
        if not self.model_path:
            return "model_path_missing"
        if not Path(self.model_path).exists():
            return "model_path_missing"
        if self.backend not in _LOCAL_LOADERS:
            return "backend_not_installed"
        return ""

    def status(self) -> AdapterStatus:
        if self._model is not None:
            return AdapterStatus(True, "loaded", self.engine, self.version)
        if self._load_attempted and self._load_error:
            return AdapterStatus(False, self._load_error, self.engine, self.version)
        error = self._config_error()
        if error:
            return AdapterStatus(False, error, self.engine, self.version)
        return AdapterStatus(True, "lazy_ready", self.engine, self.version)

    def _ensure_loaded(self) -> Any:
        if self._model is not None:
            return self._model
        with self._lock:
            if self._model is not None:
                return self._model
            if self._load_attempted:
                raise AdapterUnavailable(self._load_error or "load_failed")
            self._load_attempted = True
            error = self._config_error()
            if error:
                self._load_error = error
                raise AdapterUnavailable(error)
            entry = _LOCAL_LOADERS.get(self.backend)
            if entry is None:
                self._load_error = "backend_not_installed"
                raise AdapterUnavailable(self._load_error)
            loader, weight_specs = entry
            weight_error = _verify_admitted_weights(self.model_path, weight_specs)
            if weight_error:
                self._load_error = weight_error
                LOG.warning("本地抽取模型准入权重校验失败 backend=%s: %s", self.backend, weight_error)
                raise AdapterUnavailable(weight_error)
            try:
                model = loader(self.model_path)
            except Exception as exc:  # 加载失败隔离，不把异常类型之外的信息外泄
                self._load_error = f"load_failed:{type(exc).__name__}"
                LOG.warning("本地抽取模型加载失败 backend=%s: %s", self.backend, type(exc).__name__)
                raise AdapterUnavailable(self._load_error) from exc
            if model is None:
                self._load_error = "load_failed:empty_model"
                raise AdapterUnavailable(self._load_error)
            self._model = model
            model_version = getattr(model, "version", "")
            self.version = str(model_version) if model_version else "local-unversioned"
            return model

    def extract_fields(self, text: str, schema: Any, context: ExtractorContext) -> Any:
        model = self._ensure_loaded()
        call = getattr(model, "extract_fields", None)
        if not callable(call):
            raise AdapterUnavailable("loader_not_adapter")
        try:
            result = call(text, schema, context)
        except AdapterUnavailable:
            raise
        except Exception as exc:
            LOG.warning("本地抽取推理失败 backend=%s: %s", self.backend, type(exc).__name__)
            raise AdapterUnavailable(f"inference_failed:{type(exc).__name__}") from exc
        if result is None or not hasattr(result, "fields"):
            raise AdapterUnavailable("invalid_result")
        return result


def get_local_adapter(settings: Any) -> LocalModelAdapter:
    backend = str(getattr(settings, "extraction_local_model_backend", "") or "").strip().lower()
    model_path = str(getattr(settings, "extraction_local_model_path", "") or "").strip()
    key = (backend, model_path)
    with _CACHE_LOCK:
        cached = _ADAPTER_CACHE.get(key)
        if cached is not None:
            return cached
        adapter = LocalModelAdapter(backend, model_path)
        _ADAPTER_CACHE[key] = adapter
        return adapter
