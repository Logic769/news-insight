"""tools/check_supply_chain.py 门禁测试（离线、无 fix）。"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import check_supply_chain as csc


def _copy_repo(repo_root: Path, dest: Path) -> Path:
    dest.mkdir(parents=True, exist_ok=True)
    for rel in (
        "Dockerfile",
        "requirements.lock",
        "MODEL_MANIFEST.json",
        "pyproject.toml",
        "docs/supply-chain/insight-sbom.cdx.json",
        "docs/supply-chain/insight-licenses.md",
    ):
        target = dest / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(repo_root / rel, target)
    return dest


def _rewrite_json(path: Path, mutate) -> None:
    data = json.loads(path.read_text(encoding="utf-8"))
    mutate(data)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")


def test_repo_passes_supply_chain_check(repo_root):
    assert csc.check_repo(repo_root) == []


def test_marker_evaluation_for_linux_target():
    assert csc.evaluate_marker("sys_platform == 'win32'") is False
    assert csc.evaluate_marker("sys_platform != 'win32'") is True
    assert csc.evaluate_marker("sys_platform == 'emscripten'") is False
    assert csc.evaluate_marker(
        "platform_python_implementation != 'PyPy' and sys_platform != 'cygwin' and sys_platform != 'win32'"
    ) is True
    assert csc.evaluate_marker("platform_machine == 'AMD64' or platform_machine == 'x86_64'") is True
    # 无法识别的 marker 保守包含（不能因为解析失败漏装/漏检）
    assert csc.evaluate_marker("python_version not in '2.7'") is True


def test_lock_parser_strips_hashes_and_reads_via(repo_root):
    packages = {p.name: p for p in csc.parse_lock(repo_root / "requirements.lock")}
    assert packages["fastapi"].version
    assert packages["fastapi"].hashes
    for digest in packages["fastapi"].hashes:
        assert len(digest) == 64 and " " not in digest and "\\" not in digest
    assert "news-insight (pyproject.toml)" in packages["fastapi"].via
    assert "fastapi" in packages["starlette"].via
    linux = csc.linux_packages(list(packages.values()))
    names = {p.name for p in linux}
    assert "colorama" not in names
    assert "win32-setctime" not in names
    assert "httpx2-jsfetch" not in names
    assert "uvloop" in names and "fastembed" in names


def test_dockerfile_floating_tag_fails(repo_root, tmp_path):
    root = _copy_repo(repo_root, tmp_path / "r")
    path = root / "Dockerfile"
    path.write_text(
        path.read_text(encoding="utf-8").replace(
            "FROM python:3.12-slim@sha256:aa943ce411423c7582288f18707ff66eddcbaeb510502d747a72aeb34f30d159",
            "FROM python:3.12-slim",
        ),
        encoding="utf-8",
    )
    failures = csc.check_repo(root)
    assert any("not pinned by digest" in item for item in failures)


def test_dockerfile_requires_hashes_and_verify_models(repo_root, tmp_path):
    root = _copy_repo(repo_root, tmp_path / "r")
    path = root / "Dockerfile"
    text = path.read_text(encoding="utf-8")
    text = text.replace("--require-hashes ", "")
    text = text.replace(" && python -m app verify-models", "")
    path.write_text(text, encoding="utf-8")
    failures = csc.check_repo(root)
    assert any("--require-hashes" in item for item in failures)
    assert any("verify-models" in item for item in failures)


def test_lock_missing_hash_fails(repo_root, tmp_path):
    root = _copy_repo(repo_root, tmp_path / "r")
    lock = root / "requirements.lock"
    lines = lock.read_text(encoding="utf-8").splitlines()
    first_hash = next(i for i, line in enumerate(lines) if "--hash=sha256:" in line)
    index = first_hash
    while index < len(lines) and lines[index].strip().startswith("--hash=sha256:"):
        lines[index] = ""
        index += 1
    lock.write_text("\n".join(lines) + "\n", encoding="utf-8")
    failures = csc.check_repo(root)
    assert any("missing --hash" in item for item in failures)
    assert any("requirements_lock_sha256" in item for item in failures)


def test_pyproject_direct_dependency_drift_fails(repo_root, tmp_path):
    root = _copy_repo(repo_root, tmp_path / "r")
    path = root / "pyproject.toml"
    path.write_text(
        path.read_text(encoding="utf-8").replace('"fastapi>=0.110"', '"fastapi>=99.0"'),
        encoding="utf-8",
    )
    failures = csc.check_repo(root)
    assert any("does not satisfy pyproject spec" in item for item in failures)

    path2 = root / "pyproject.toml"
    path2.write_text(
        path2.read_text(encoding="utf-8").replace('"numpy>=1.26"', '"numpy>=1.26", "left-pad>=1.0"'),
        encoding="utf-8",
    )
    failures2 = csc.check_repo(root)
    assert any("not pinned in requirements.lock: left-pad" in item for item in failures2)


def test_manifest_tamper_and_weights_root_fail(repo_root, tmp_path):
    root = _copy_repo(repo_root, tmp_path / "r")

    def tamper(data):
        data["models"]["embed"]["files"][1]["sha256"] = "0" * 64
        data["models"]["rerank"]["revision"] = "f" * 40

    _rewrite_json(root / "MODEL_MANIFEST.json", tamper)
    failures = csc.check_repo(root)
    assert any("primary weight sha256 mismatch" in item for item in failures)
    assert any("rerank revision mismatch" in item for item in failures)

    # weights-root 缺文件必须失败
    root2 = _copy_repo(repo_root, tmp_path / "r2")
    empty = tmp_path / "weights"
    empty.mkdir()
    failures2 = csc.check_repo(root2, weights_root=empty)
    assert any("weights file missing" in item for item in failures2)


def test_sbom_mismatch_fails(repo_root, tmp_path):
    root = _copy_repo(repo_root, tmp_path / "r")
    sbom_path = root / "docs/supply-chain/insight-sbom.cdx.json"

    def tamper(data):
        for prop in data["metadata"]["properties"]:
            if prop["name"] == "wp10:requirements_lock_sha256":
                prop["value"] = "1" * 64
        first = data["components"][0]
        first["version"] = "9.9.9"
        data["components"].pop()

    _rewrite_json(sbom_path, tamper)
    failures = csc.check_repo(root)
    assert any("requirements_lock_sha256" in item for item in failures)
    assert any("SBOM version mismatch" in item for item in failures)
    assert any("SBOM missing lock component" in item for item in failures)


def test_sbom_hash_must_exist_in_lock(repo_root, tmp_path):
    root = _copy_repo(repo_root, tmp_path / "r")
    sbom_path = root / "docs/supply-chain/insight-sbom.cdx.json"

    def tamper(data):
        data["components"][0]["hashes"] = [{"alg": "SHA-256", "content": "a" * 64}]

    _rewrite_json(sbom_path, tamper)
    failures = csc.check_repo(root)
    assert any("SBOM hash not present in lock" in item for item in failures)
