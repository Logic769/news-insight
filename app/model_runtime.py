"""In-process local embedding / rerank models for semantic search.

fastembed (ONNX Runtime, CPU) runs inside the news-insight process: same image,
same container, same process — no extra service or port. It is an optional
dependency ('.[models]') and imported lazily, so CI (which installs only
'.[dev]') still imports the app and falls back to keyword search.

The models are baked into the image at /app/models (see Dockerfile). Runtime
loads them with local_files_only=True and never touches the network.

Supply-chain integrity (WP10): if <cache_dir>/MODEL_MANIFEST.json (or
MODEL_MANIFEST_PATH) exists, or LOCAL_*_SHA256 / LOCAL_*_REVISION are
configured, every expected file is verified (size + sha256, relative path
contained in the cache dir) before fastembed is constructed. Any mismatch,
missing file, malformed manifest or model-name/revision mismatch makes the
runtime unavailable (fail-closed): no tampered weights are loaded and the API
falls back to keyword search. When no manifest and no hash/revision config is
present (unit tests with fake runtimes, legacy local dev caches), the previous
behaviour is preserved.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import threading
from collections.abc import Sequence
from pathlib import Path
from typing import Any

LOG = logging.getLogger("news_insight.model_runtime")

MANIFEST_FILENAME = "MODEL_MANIFEST.json"
MANIFEST_SCHEMA_VERSION = "insight-model-manifest-1"
_HEX = set("0123456789abcdef")


class ModelIntegrityError(RuntimeError):
    """本地模型文件与清单/哈希配置不一致或清单不可信（fail-closed）。"""


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _resolve_member(root: Path, rel: str) -> Path:
    """Resolve a manifest-relative path and refuse anything outside cache_dir."""
    if not rel or rel.startswith(("/", "\\")) or "\\" in rel or (
        len(rel) > 1 and rel[1] == ":"
    ):
        raise ModelIntegrityError(f"invalid manifest path: {rel!r}")
    cache_root = root.resolve()
    target = (cache_root / rel).resolve()
    if target != cache_root and cache_root not in target.parents:
        raise ModelIntegrityError(f"manifest path escapes cache dir: {rel!r}")
    return target


def _valid_sha256(value: Any) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(ch in _HEX for ch in value)
    )


def _valid_revision(value: Any) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 40
        and all(ch in _HEX for ch in value)
    )


def _verify_manifest_entry(
    cache_root: Path,
    kind: str,
    entry: Any,
    *,
    expected_model: str,
    expected_revision: str,
    expected_sha256: str,
) -> dict[str, Any]:
    if not isinstance(entry, dict):
        raise ModelIntegrityError(f"manifest has no {kind} entry")
    model_name = entry.get("model_name")
    if not isinstance(model_name, str) or model_name != expected_model:
        raise ModelIntegrityError(
            f"{kind} model_name mismatch: manifest={model_name!r} configured={expected_model!r}"
        )
    revision = entry.get("revision")
    if not _valid_revision(revision):
        raise ModelIntegrityError(f"{kind} revision invalid in manifest")
    if expected_revision and revision != expected_revision:
        raise ModelIntegrityError(
            f"{kind} revision mismatch: manifest={revision} configured={expected_revision}"
        )
    primary = entry.get("primary_weight")
    if not isinstance(primary, str) or not primary:
        raise ModelIntegrityError(f"{kind} primary_weight missing in manifest")
    files = entry.get("files")
    if not isinstance(files, list) or not files:
        raise ModelIntegrityError(f"{kind} files missing in manifest")
    seen: set[str] = set()
    total_bytes = 0
    primary_digest = ""
    for index, item in enumerate(files):
        if not isinstance(item, dict):
            raise ModelIntegrityError(f"{kind} files[{index}] invalid in manifest")
        rel = item.get("path")
        size = item.get("size")
        digest = item.get("sha256")
        if not isinstance(rel, str) or not rel:
            raise ModelIntegrityError(f"{kind} files[{index}] path missing in manifest")
        if rel in seen:
            raise ModelIntegrityError(f"{kind} duplicate file in manifest: {rel}")
        seen.add(rel)
        if not isinstance(size, int) or isinstance(size, bool) or size <= 0:
            raise ModelIntegrityError(f"{kind} size invalid in manifest: {rel}")
        if not _valid_sha256(digest):
            raise ModelIntegrityError(f"{kind} sha256 invalid in manifest: {rel}")
        target = _resolve_member(cache_root, rel)
        if not target.is_file():
            raise ModelIntegrityError(f"{kind} model file missing: {rel}")
        actual_size = target.stat().st_size
        if actual_size != size:
            raise ModelIntegrityError(
                f"{kind} size mismatch: {rel} expected={size} actual={actual_size}"
            )
        actual_sha = _sha256_file(target)
        if actual_sha != digest:
            raise ModelIntegrityError(f"{kind} sha256 mismatch: {rel}")
        if rel == primary:
            primary_digest = digest
        total_bytes += size
    if not primary_digest:
        raise ModelIntegrityError(f"{kind} primary_weight is not listed in files")
    expected = expected_sha256.strip().lower()
    if expected and primary_digest != expected:
        raise ModelIntegrityError(
            f"{kind} primary_weight sha256 does not match configured LOCAL_*_SHA256"
        )
    return {
        "kind": kind,
        "model_name": model_name,
        "revision": revision,
        "files": len(files),
        "bytes": total_bytes,
        "primary_sha256": primary_digest,
    }


def _verify_weight_hash(
    cache_root: Path,
    kind: str,
    *,
    expected_sha256: str,
    expected_revision: str,
) -> dict[str, Any]:
    """Verify the primary ONNX weight by sha256 when no manifest is present."""
    candidates: list[Path] = []
    for folder in sorted(cache_root.glob("models--*")):
        snapshots = folder / "snapshots"
        if expected_revision:
            snapshots = snapshots / expected_revision
        if not snapshots.is_dir():
            continue
        candidates.extend(p for p in sorted(snapshots.glob("**/*.onnx")) if p.is_file())
    if not candidates:
        raise ModelIntegrityError(f"{kind} weight files not found in model cache")
    expected = expected_sha256.strip().lower()
    if not expected:
        # Revision-only configuration: snapshot directory presence is all we can check.
        return {
            "kind": kind,
            "mode": "revision",
            "revision": expected_revision,
            "files": len(candidates),
        }
    if not _valid_sha256(expected):
        raise ModelIntegrityError(f"{kind} LOCAL_*_SHA256 is not a valid sha256")
    for path in candidates:
        if _sha256_file(path) == expected:
            return {
                "kind": kind,
                "mode": "weights_sha256",
                "file": path.relative_to(cache_root).as_posix(),
                "sha256": expected,
            }
    raise ModelIntegrityError(
        f"{kind} weight sha256 mismatch: no cached weight matches LOCAL_*_SHA256"
    )


def verify_model_cache(
    cache_dir: str,
    *,
    manifest_path: str = "",
    embed_model: str = "",
    rerank_model: str = "",
    rerank_enabled: bool = True,
    embed_sha256: str = "",
    rerank_sha256: str = "",
    embed_revision: str = "",
    rerank_revision: str = "",
    require_manifest: bool = False,
) -> dict[str, Any]:
    """Verify baked-in model files. Raises ModelIntegrityError on any mismatch.

    - Manifest present -> every listed file is checked (size + sha256) and the
      manifest model_name/revision must match the configured values.
    - Manifest absent and hash/revision config present -> primary ONNX weight is
      checked by sha256 (and/or revision snapshot directory).
    - Manifest absent and no hash/revision config -> returns verified=False
      (legacy behaviour) unless require_manifest is True.
    """
    root = Path(cache_dir)
    if not root.exists():
        raise ModelIntegrityError(f"model cache not found: {cache_dir}")
    manifest_file = Path(manifest_path) if manifest_path else root / MANIFEST_FILENAME
    if manifest_file.is_file():
        try:
            data = json.loads(manifest_file.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise ModelIntegrityError(
                f"invalid model manifest: {type(exc).__name__}"
            ) from exc
        if not isinstance(data, dict) or data.get("schema_version") != MANIFEST_SCHEMA_VERSION:
            raise ModelIntegrityError("unsupported model manifest schema")
        models = data.get("models")
        if not isinstance(models, dict):
            raise ModelIntegrityError("model manifest missing models")
        if not embed_model:
            raise ModelIntegrityError("embed_model not configured for manifest verification")
        embed_result = _verify_manifest_entry(
            root,
            "embed",
            models.get("embed"),
            expected_model=embed_model,
            expected_revision=embed_revision,
            expected_sha256=embed_sha256,
        )
        verified_models: dict[str, Any] = {"embed": embed_result}
        if rerank_enabled:
            if not rerank_model:
                raise ModelIntegrityError("rerank_model not configured for manifest verification")
            verified_models["rerank"] = _verify_manifest_entry(
                root,
                "rerank",
                models.get("rerank"),
                expected_model=rerank_model,
                expected_revision=rerank_revision,
                expected_sha256=rerank_sha256,
            )
        return {
            "verified": True,
            "mode": "manifest",
            "manifest": manifest_file.name,
            "models": verified_models,
            "files": sum(m["files"] for m in verified_models.values()),
            "bytes": sum(m["bytes"] for m in verified_models.values()),
        }
    if manifest_path or require_manifest:
        raise ModelIntegrityError(f"model manifest not found: {manifest_file.name}")
    results: dict[str, Any] = {"verified": False, "mode": "none", "models": {}}
    if embed_sha256 or embed_revision:
        results["models"]["embed"] = _verify_weight_hash(
            root,
            "embed",
            expected_sha256=embed_sha256,
            expected_revision=embed_revision,
        )
        results["verified"] = True
        results["mode"] = "hash_config"
    if rerank_enabled and (rerank_sha256 or rerank_revision):
        results["models"]["rerank"] = _verify_weight_hash(
            root,
            "rerank",
            expected_sha256=rerank_sha256,
            expected_revision=rerank_revision,
        )
        results["verified"] = True
        results["mode"] = "hash_config"
    return results


class LocalModelRuntime:
    """Thin wrapper around fastembed's TextEmbedding + TextCrossEncoder.

    One instance is created in the FastAPI lifespan and shared by all requests.
    The embedder and reranker are separate ONNX/fastembed objects, so each gets
    its own bounded lock: calls to the *same* model stay serialized (fastembed /
    ONNX session thread-safety is not assumed), while an embed and a rerank from
    different requests may overlap (measured ~2x mixed-workload throughput on a
    simulated 30ms model; real-model concurrency remains unverified offline).
    A load or integrity failure leaves available False; the API then falls back
    to the keyword path instead of failing to start.
    """

    def __init__(
        self,
        *,
        embed_model: str,
        rerank_model: str,
        cache_dir: str,
        threads: int = 4,
        dim: int = 512,
        rerank_enabled: bool = True,
        manifest_path: str = "",
        embed_sha256: str = "",
        rerank_sha256: str = "",
        embed_revision: str = "",
        rerank_revision: str = "",
    ) -> None:
        self.embed_model = embed_model
        self.rerank_model = rerank_model
        self.cache_dir = cache_dir
        self.threads = threads
        self.dim = dim
        self.rerank_enabled = rerank_enabled
        self.manifest_path = manifest_path
        self.embed_sha256 = embed_sha256
        self.rerank_sha256 = rerank_sha256
        self.embed_revision = embed_revision
        self.rerank_revision = rerank_revision
        self.load_error = ""
        self.integrity_error = ""
        self.integrity: dict[str, Any] = {}
        self._embedder: Any = None
        self._reranker: Any = None
        self._load_lock = threading.Lock()
        self._embed_lock = threading.Lock()
        self._rerank_lock = threading.Lock()
        self._loaded = False

    @property
    def available(self) -> bool:
        return self._embedder is not None

    @property
    def rerank_available(self) -> bool:
        return self._reranker is not None

    def verify(self) -> dict[str, Any]:
        """Verify model files against the manifest / hash config (no network)."""
        return verify_model_cache(
            self.cache_dir,
            manifest_path=self.manifest_path,
            embed_model=self.embed_model,
            rerank_model=self.rerank_model,
            rerank_enabled=self.rerank_enabled,
            embed_sha256=self.embed_sha256,
            rerank_sha256=self.rerank_sha256,
            embed_revision=self.embed_revision,
            rerank_revision=self.rerank_revision,
        )

    def load(self) -> bool:
        """Load both models from cache_dir. Never raises; returns available."""
        with self._load_lock:
            if self._loaded:
                return self.available
            self._loaded = True
            if not Path(self.cache_dir).exists():
                self.load_error = f"model cache not found: {self.cache_dir}"
                LOG.warning("ModelRuntime unavailable: %s", self.load_error)
                return False
            try:
                self.integrity = self.verify()
            except ModelIntegrityError as exc:
                # Fail closed: never hand unverified weights to fastembed.
                self.integrity_error = str(exc)
                self.load_error = f"model integrity check failed: {exc}"
                LOG.error("ModelRuntime integrity check failed (fail-closed): %s", exc)
                self._embedder = None
                self._reranker = None
                return False
            try:
                from fastembed import TextEmbedding

                self._embedder = TextEmbedding(
                    model_name=self.embed_model,
                    cache_dir=self.cache_dir,
                    threads=self.threads,
                    local_files_only=True,
                )
            except Exception as exc:  # import error / missing files / load failure
                self.load_error = f"{type(exc).__name__}: {exc}"
                LOG.warning("ModelRuntime embedding 加载失败: %s", self.load_error)
                self._embedder = None
                return False
            if self.rerank_enabled:
                try:
                    from fastembed.rerank.cross_encoder import TextCrossEncoder

                    self._reranker = TextCrossEncoder(
                        model_name=self.rerank_model,
                        cache_dir=self.cache_dir,
                        threads=self.threads,
                        local_files_only=True,
                    )
                except Exception as exc:
                    # Rerank 挂了不影响语义召回：只用向量分继续。
                    LOG.warning("ModelRuntime rerank 加载失败（降级为纯向量）: %s", exc)
                    self._reranker = None
            return self.available

    def embed_texts(self, texts: Sequence[str]) -> list[list[float]]:
        """Embed texts and return L2-normalized float32 vectors (dim==self.dim)."""
        if self._embedder is None:
            raise RuntimeError("embedding model not available")
        cleaned = [str(t) for t in texts]
        if not cleaned:
            return []
        with self._embed_lock:
            raw = list(self._embedder.embed(cleaned))
        import numpy as np

        out: list[list[float]] = []
        for vec in raw:
            arr = np.asarray(vec, dtype="float32")
            norm = float(np.linalg.norm(arr))
            if norm > 0:
                arr = arr / norm
            if int(arr.shape[-1]) != self.dim:
                raise ValueError(f"embedding dim {arr.shape[-1]} != {self.dim}")
            out.append(arr.tolist())
        return out

    def rerank(self, query: str, documents: Sequence[str]) -> list[float]:
        """Cross-encoder relevance in [0, 1] (fastembed returns raw logits)."""
        if self._reranker is None:
            raise RuntimeError("rerank model not available")
        docs = [str(d) for d in documents]
        if not docs:
            return []
        with self._rerank_lock:
            raw = list(self._reranker.rerank(query, docs))
        # fastembed 的 cross-encoder 返回原始 logit（bge-reranker-base 实测 ±7），
        # 不是概率：用 sigmoid 压到 [0,1] 才能与 RERANK_MIN_SCORE 比较。
        return [1.0 / (1.0 + math.exp(-float(x))) for x in raw]


_ACTIVE_RUNTIME: LocalModelRuntime | None = None


def set_active_runtime(runtime: LocalModelRuntime | None) -> None:
    """进程内当前 app 的 runtime（lifespan 设置；analyze_batch 收尾复用同一份）。"""
    global _ACTIVE_RUNTIME
    _ACTIVE_RUNTIME = runtime


def get_active_runtime() -> LocalModelRuntime | None:
    return _ACTIVE_RUNTIME


def build_model_runtime(settings: Any) -> LocalModelRuntime | None:
    """按配置构造 runtime；EMBEDDING_BACKEND=none 时返回 None（强制 keyword）。"""
    if settings.embedding_backend == "none":
        return None
    return LocalModelRuntime(
        embed_model=settings.local_embed_model,
        rerank_model=settings.local_rerank_model,
        cache_dir=settings.local_model_cache,
        threads=settings.local_model_threads,
        dim=settings.embedding_dim,
        rerank_enabled=settings.rerank_enabled,
        manifest_path=str(getattr(settings, "model_manifest_path", "") or ""),
        embed_sha256=str(getattr(settings, "local_embed_sha256", "") or ""),
        rerank_sha256=str(getattr(settings, "local_rerank_sha256", "") or ""),
        embed_revision=str(getattr(settings, "local_embed_revision", "") or ""),
        rerank_revision=str(getattr(settings, "local_rerank_revision", "") or ""),
    )
