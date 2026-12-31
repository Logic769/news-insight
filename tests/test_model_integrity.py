"""模型清单 / 权重哈希校验测试（不加载真模型、不联网）。

覆盖：manifest 正常加载、篡改权重 fail-closed、缺文件、路径逃逸、模型名/revision
不匹配、损坏清单、仅哈希/revision 配置、显式清单缺失、legacy 无清单兼容（mock/测试
不被破坏）、build_model_runtime 透传校验配置、download_models 保留并校验清单、
仓库 MODEL_MANIFEST.json 与 WP6 审计哈希一致。
"""

from __future__ import annotations

import hashlib
import json
import sys
import types
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from app import backfill_embeddings
from app.model_runtime import (
    MANIFEST_FILENAME,
    MANIFEST_SCHEMA_VERSION,
    LocalModelRuntime,
    ModelIntegrityError,
    build_model_runtime,
    verify_model_cache,
)

EMBED_MODEL = "BAAI/bge-small-zh-v1.5"
RERANK_MODEL = "BAAI/bge-reranker-base"
EMBED_REV = "a" * 40
RERANK_REV = "b" * 40
EMBED_REL = f"models--Qdrant--bge-small-zh-v1.5/snapshots/{EMBED_REV}/model_optimized.onnx"
RERANK_REL = f"models--BAAI--bge-reranker-base/snapshots/{RERANK_REV}/onnx/model.onnx"


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _entry(cache: Path, rel: str, data: bytes) -> dict[str, Any]:
    target = cache / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(data)
    return {"path": rel, "size": len(data), "sha256": _sha256(data)}


def _build_cache(
    tmp_path: Path,
    *,
    with_manifest: bool = True,
    embed_bytes: bytes = b"embed-weights",
    rerank_bytes: bytes = b"rerank-weights",
) -> tuple[Path, dict[str, Any]]:
    cache = tmp_path / "models"
    embed_file = _entry(cache, EMBED_REL, embed_bytes)
    rerank_file = _entry(cache, RERANK_REL, rerank_bytes)
    manifest: dict[str, Any] = {
        "schema_version": MANIFEST_SCHEMA_VERSION,
        "policy": {"offline_runtime": True, "fail_closed": True},
        "models": {
            "embed": {
                "model_name": EMBED_MODEL,
                "revision": EMBED_REV,
                "primary_weight": EMBED_REL,
                "files": [embed_file],
            },
            "rerank": {
                "model_name": RERANK_MODEL,
                "revision": RERANK_REV,
                "primary_weight": RERANK_REL,
                "files": [rerank_file],
            },
        },
    }
    if with_manifest:
        (cache / MANIFEST_FILENAME).write_text(
            json.dumps(manifest, ensure_ascii=False), encoding="utf-8"
        )
    return cache, manifest


class _FakeEmbedding:
    created: list[dict[str, Any]] = []

    def __init__(self, **kwargs: Any) -> None:
        self.kwargs = kwargs
        type(self).created.append(kwargs)

    def embed(self, texts: list[str]) -> Any:
        return iter([[1.0, 0.0] for _ in texts])


class _FakeCrossEncoder:
    created: list[dict[str, Any]] = []

    def __init__(self, **kwargs: Any) -> None:
        self.kwargs = kwargs
        type(self).created.append(kwargs)

    def rerank(self, query: str, docs: list[str]) -> Any:
        return iter([0.0 for _ in docs])


@pytest.fixture
def fake_fastembed(monkeypatch: pytest.MonkeyPatch) -> tuple[type[_FakeEmbedding], type[_FakeCrossEncoder]]:
    _FakeEmbedding.created = []
    _FakeCrossEncoder.created = []
    embed_mod = types.ModuleType("fastembed")
    embed_mod.__path__ = []  # type: ignore[attr-defined]
    embed_mod.TextEmbedding = _FakeEmbedding  # type: ignore[attr-defined]
    rerank_mod = types.ModuleType("fastembed.rerank")
    rerank_mod.__path__ = []  # type: ignore[attr-defined]
    cross_mod = types.ModuleType("fastembed.rerank.cross_encoder")
    cross_mod.TextCrossEncoder = _FakeCrossEncoder  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "fastembed", embed_mod)
    monkeypatch.setitem(sys.modules, "fastembed.rerank", rerank_mod)
    monkeypatch.setitem(sys.modules, "fastembed.rerank.cross_encoder", cross_mod)
    return _FakeEmbedding, _FakeCrossEncoder


def _runtime(cache: Path, **overrides: Any) -> LocalModelRuntime:
    params: dict[str, Any] = {
        "embed_model": EMBED_MODEL,
        "rerank_model": RERANK_MODEL,
        "cache_dir": str(cache),
    }
    params.update(overrides)
    return LocalModelRuntime(**params)


def _settings(cache: Path, **overrides: Any) -> SimpleNamespace:
    values: dict[str, Any] = {
        "embedding_backend": "local",
        "local_embed_model": EMBED_MODEL,
        "local_rerank_model": RERANK_MODEL,
        "local_model_cache": str(cache),
        "local_model_threads": 1,
        "embedding_dim": 2,
        "rerank_enabled": True,
        "local_embed_revision": "",
        "local_rerank_revision": "",
        "local_embed_sha256": "",
        "local_rerank_sha256": "",
        "model_manifest_path": "",
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def test_manifest_verification_loads_models(fake_fastembed, tmp_path):
    embed_cls, rerank_cls = fake_fastembed
    cache, _ = _build_cache(tmp_path)
    rt = _runtime(cache)
    assert rt.load() is True
    assert rt.available is True
    assert rt.rerank_available is True
    assert rt.integrity["verified"] is True
    assert rt.integrity["mode"] == "manifest"
    assert rt.integrity["files"] == 2
    assert rt.integrity["models"]["embed"]["revision"] == EMBED_REV
    assert rt.integrity["models"]["rerank"]["revision"] == RERANK_REV
    assert len(embed_cls.created) == 1
    assert embed_cls.created[0]["local_files_only"] is True
    assert len(rerank_cls.created) == 1
    assert rerank_cls.created[0]["local_files_only"] is True


def test_tampered_weight_fails_closed_without_loading(fake_fastembed, tmp_path):
    embed_cls, rerank_cls = fake_fastembed
    cache, _ = _build_cache(tmp_path)
    (cache / EMBED_REL).write_bytes(b"tampered")
    rt = _runtime(cache)
    assert rt.load() is False
    assert rt.available is False
    assert "integrity check failed" in rt.load_error
    assert "mismatch" in rt.integrity_error
    assert embed_cls.created == []
    assert rerank_cls.created == []


def test_tampered_rerank_fails_closed(fake_fastembed, tmp_path):
    embed_cls, _ = fake_fastembed
    cache, _ = _build_cache(tmp_path)
    (cache / RERANK_REL).write_bytes(b"x" * 10)
    rt = _runtime(cache)
    assert rt.load() is False
    assert rt.available is False
    assert embed_cls.created == []
    assert "rerank" in rt.integrity_error


def test_missing_manifest_file_fails_closed(fake_fastembed, tmp_path):
    embed_cls, _ = fake_fastembed
    cache, _ = _build_cache(tmp_path)
    (cache / EMBED_REL).unlink()
    rt = _runtime(cache)
    assert rt.load() is False
    assert "missing" in rt.integrity_error
    assert embed_cls.created == []


def test_manifest_path_escape_rejected(fake_fastembed, tmp_path):
    embed_cls, _ = fake_fastembed
    cache, manifest = _build_cache(tmp_path)
    manifest["models"]["embed"]["files"][0]["path"] = "../../outside.onnx"
    (cache / MANIFEST_FILENAME).write_text(json.dumps(manifest), encoding="utf-8")
    rt = _runtime(cache)
    assert rt.load() is False
    assert "escapes" in rt.integrity_error or "invalid" in rt.integrity_error
    assert embed_cls.created == []


def test_model_name_mismatch_fails_closed(fake_fastembed, tmp_path):
    embed_cls, _ = fake_fastembed
    cache, manifest = _build_cache(tmp_path)
    manifest["models"]["embed"]["model_name"] = "other/model"
    (cache / MANIFEST_FILENAME).write_text(json.dumps(manifest), encoding="utf-8")
    rt = _runtime(cache)
    assert rt.load() is False
    assert "model_name mismatch" in rt.integrity_error
    assert embed_cls.created == []


def test_revision_mismatch_fails_closed(fake_fastembed, tmp_path):
    embed_cls, _ = fake_fastembed
    cache, _ = _build_cache(tmp_path)
    rt = _runtime(cache, embed_revision="c" * 40)
    assert rt.load() is False
    assert "revision mismatch" in rt.integrity_error
    assert embed_cls.created == []


def test_sha256_config_mismatch_fails_closed(fake_fastembed, tmp_path):
    embed_cls, _ = fake_fastembed
    cache, _ = _build_cache(tmp_path)
    rt = _runtime(cache, embed_sha256="0" * 64)
    assert rt.load() is False
    assert "LOCAL_*_SHA256" in rt.integrity_error
    assert embed_cls.created == []


def test_corrupt_manifest_json_fails_closed(fake_fastembed, tmp_path):
    embed_cls, _ = fake_fastembed
    cache, _ = _build_cache(tmp_path)
    (cache / MANIFEST_FILENAME).write_text("{not json", encoding="utf-8")
    rt = _runtime(cache)
    assert rt.load() is False
    assert "invalid model manifest" in rt.integrity_error
    assert embed_cls.created == []


def test_unsupported_manifest_schema_fails_closed(fake_fastembed, tmp_path):
    embed_cls, _ = fake_fastembed
    cache, manifest = _build_cache(tmp_path)
    manifest["schema_version"] = "something-else"
    (cache / MANIFEST_FILENAME).write_text(json.dumps(manifest), encoding="utf-8")
    rt = _runtime(cache)
    assert rt.load() is False
    assert "schema" in rt.integrity_error
    assert embed_cls.created == []


def test_explicit_missing_manifest_path_fails_closed(fake_fastembed, tmp_path):
    embed_cls, _ = fake_fastembed
    cache, _ = _build_cache(tmp_path, with_manifest=False)
    rt = _runtime(cache, manifest_path=str(tmp_path / "missing.json"))
    assert rt.load() is False
    assert "manifest not found" in rt.integrity_error
    assert embed_cls.created == []


def test_legacy_cache_without_manifest_or_hash_still_loads(fake_fastembed, tmp_path):
    embed_cls, _ = fake_fastembed
    cache, _ = _build_cache(tmp_path, with_manifest=False)
    rt = _runtime(cache)
    assert rt.load() is True
    assert rt.integrity["verified"] is False
    assert rt.integrity["mode"] == "none"
    assert len(embed_cls.created) == 1


def test_hash_only_config_verifies_weight(fake_fastembed, tmp_path):
    embed_cls, _ = fake_fastembed
    cache, _ = _build_cache(tmp_path, with_manifest=False, embed_bytes=b"embed-weights")
    good = _runtime(
        cache,
        rerank_enabled=False,
        embed_sha256=_sha256(b"embed-weights"),
        embed_revision=EMBED_REV,
    )
    assert good.load() is True
    assert good.integrity["mode"] == "hash_config"
    assert good.integrity["models"]["embed"]["mode"] == "weights_sha256"
    assert len(embed_cls.created) == 1

    bad = _runtime(
        cache,
        rerank_enabled=False,
        embed_sha256=_sha256(b"different-weights"),
    )
    assert bad.load() is False
    assert bad.available is False
    assert "weights" in bad.integrity_error or "sha256" in bad.integrity_error
    assert len(embed_cls.created) == 1


def test_hash_only_revision_presence_check(fake_fastembed, tmp_path):
    cache, _ = _build_cache(tmp_path, with_manifest=False)
    rt = _runtime(cache, rerank_enabled=False, embed_revision="d" * 40)
    assert rt.load() is False
    assert "not found" in rt.integrity_error


def test_verify_model_cache_require_manifest(tmp_path):
    cache, _ = _build_cache(tmp_path, with_manifest=False)
    with pytest.raises(ModelIntegrityError):
        verify_model_cache(str(cache), embed_model=EMBED_MODEL, require_manifest=True)
    result = verify_model_cache(
        str(cache), embed_model=EMBED_MODEL, rerank_model=RERANK_MODEL
    )
    assert result["verified"] is False
    assert result["mode"] == "none"


def test_verify_model_cache_manifest_summary(tmp_path):
    cache, _ = _build_cache(tmp_path)
    result = verify_model_cache(
        str(cache),
        embed_model=EMBED_MODEL,
        rerank_model=RERANK_MODEL,
        require_manifest=True,
    )
    assert result["verified"] is True
    assert result["mode"] == "manifest"
    assert result["files"] == 2
    assert result["bytes"] == len(b"embed-weights") + len(b"rerank-weights")
    assert result["models"]["embed"]["primary_sha256"] == _sha256(b"embed-weights")


def test_build_model_runtime_passes_integrity_config(tmp_path):
    cache, _ = _build_cache(tmp_path)
    settings = _settings(
        cache,
        local_embed_sha256=_sha256(b"embed-weights"),
        local_rerank_sha256=_sha256(b"rerank-weights"),
        local_embed_revision=EMBED_REV,
        local_rerank_revision=RERANK_REV,
        model_manifest_path="",
    )
    rt = build_model_runtime(settings)
    assert isinstance(rt, LocalModelRuntime)
    assert rt.embed_sha256 == _sha256(b"embed-weights")
    assert rt.rerank_sha256 == _sha256(b"rerank-weights")
    assert rt.embed_revision == EMBED_REV
    assert rt.rerank_revision == RERANK_REV
    assert rt.manifest_path == ""


def test_download_models_preserves_manifest_and_verifies(fake_fastembed, tmp_path):
    cache, manifest = _build_cache(tmp_path)
    meta = backfill_embeddings.download_models(_settings(cache))  # type: ignore[arg-type]
    assert meta["manifest"] == MANIFEST_FILENAME
    assert meta["verification"]["verified"] is True
    assert meta["verification"]["mode"] == "manifest"
    on_disk = json.loads((cache / MANIFEST_FILENAME).read_text(encoding="utf-8"))
    assert on_disk["schema_version"] == MANIFEST_SCHEMA_VERSION
    assert on_disk["models"]["embed"]["files"] == manifest["models"]["embed"]["files"]


def test_download_models_fails_closed_on_tampered_cache(fake_fastembed, tmp_path):
    cache, _ = _build_cache(tmp_path)
    (cache / EMBED_REL).write_bytes(b"tampered-after-manifest")
    with pytest.raises(RuntimeError, match="verification failed"):
        backfill_embeddings.download_models(_settings(cache))  # type: ignore[arg-type]


def test_download_models_without_manifest_writes_meta_only(fake_fastembed, tmp_path):
    cache, _ = _build_cache(tmp_path, with_manifest=False)
    meta = backfill_embeddings.download_models(_settings(cache))  # type: ignore[arg-type]
    assert "manifest" not in meta
    assert meta["verification"]["verified"] is False
    assert not (cache / MANIFEST_FILENAME).exists()
    assert (cache / "MODEL_DOWNLOAD_META.json").is_file()


def test_repo_manifest_matches_wp6_audited_hashes():
    root = Path(__file__).resolve().parents[1]
    manifest = json.loads((root / MANIFEST_FILENAME).read_text(encoding="utf-8"))
    assert manifest["schema_version"] == MANIFEST_SCHEMA_VERSION
    assert manifest["policy"]["offline_runtime"] is True
    assert manifest["policy"]["fail_closed"] is True
    expected = {
        "embed": (
            EMBED_MODEL,
            "46fbe35fd4374a00fee7de77dfddaeb6dd6a2c59",
            "1294ea4b6331115a353d81f96b85e8c8d7fdcc284453d5b2fab5b016230aad38",
        ),
        "rerank": (
            RERANK_MODEL,
            "2cfc18c9415c912f9d8155881c133215df768a70",
            "15b9a8c3da82eddf263df571281166e00e9308fe19d077084b642ebfcaf06d2b",
        ),
    }
    for kind, (model_name, revision, weight_sha) in expected.items():
        entry = manifest["models"][kind]
        assert entry["model_name"] == model_name
        assert entry["revision"] == revision
        assert entry["license"]["spdx"] == "MIT"
        assert entry["license"]["evidence"]
        assert entry["primary_weight"].endswith(("model_optimized.onnx", "onnx/model.onnx"))
        assert f"/snapshots/{revision}/" in entry["primary_weight"]
        paths = {item["path"]: item for item in entry["files"]}
        assert entry["primary_weight"] in paths
        primary = paths[entry["primary_weight"]]
        assert primary["sha256"] == weight_sha
        assert primary["size"] > 0
        for rel, item in paths.items():
            assert not rel.startswith("/") and ".." not in rel.split("/")
            assert len(item["sha256"]) == 64
            assert item["size"] == item["size"] > 0
