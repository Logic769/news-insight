"""供应链门禁检查（离线、只读、stdlib）。

校验四类构建输入，任何漂移都返回非零退出码（CI 无 fix 模式）：
1. Dockerfile：基础镜像必须 @sha256 固定；运行依赖用 --require-hashes 安装；
   模型清单在构建期被复制并执行 verify-models。
2. requirements.lock：每个包精确 == 版本且带 --hash=sha256；pyproject 直接依赖
   （含 models extra）都在锁内且版本满足声明范围。
3. MODEL_MANIFEST.json：两个模型的 revision / 文件级 sha256 / 许可证字段齐全，
   且主权重哈希与 WP6 审计值一致；可选 --weights-root 逐文件复核本地离线权重。
4. docs/supply-chain/insight-sbom.cdx.json：记录 requirements.lock 与
   MODEL_MANIFEST.json 的 sha256；组件集合与 linux/amd64 安装集合逐一对应，
   版本/purl 一致，组件哈希来自锁文件；许可证清单文件存在。

用法：
    python tools/check_supply_chain.py [--root REPO] [--weights-root DIR] [--json]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.10
    import tomli as tomllib  # type: ignore[no-redef]

MANIFEST_FILENAME = "MODEL_MANIFEST.json"
MANIFEST_SCHEMA_VERSION = "insight-model-manifest-1"
SBOM_REL = Path("docs/supply-chain/insight-sbom.cdx.json")
LICENSE_DOC_REL = Path("docs/supply-chain/insight-licenses.md")

EXPECTED_BASE_IMAGE = "python:3.12-slim"
EXPECTED_MODELS: dict[str, dict[str, str]] = {
    "embed": {
        "model_name": "BAAI/bge-small-zh-v1.5",
        "revision": "46fbe35fd4374a00fee7de77dfddaeb6dd6a2c59",
        "primary_sha256": "1294ea4b6331115a353d81f96b85e8c8d7fdcc284453d5b2fab5b016230aad38",
        "primary_suffix": "model_optimized.onnx",
    },
    "rerank": {
        "model_name": "BAAI/bge-reranker-base",
        "revision": "2cfc18c9415c912f9d8155881c133215df768a70",
        "primary_sha256": "15b9a8c3da82eddf263df571281166e00e9308fe19d077084b642ebfcaf06d2b",
        "primary_suffix": "onnx/model.onnx",
    },
}

# 目标镜像平台：Dockerfile 的 python:3.12-slim linux/amd64。
TARGET_ENV: dict[str, str] = {
    "sys_platform": "linux",
    "platform_machine": "x86_64",
    "platform_python_implementation": "CPython",
    "os_name": "posix",
    "python_version": "3.12",
}

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_REQ_RE = re.compile(
    r"^([A-Za-z0-9][A-Za-z0-9._-]*)(?:\[([^\]]+)\])?==([^\s;]+)(?:\s*;\s*(.*?))?\s*\\?\s*$"
)
_SPEC_RE = re.compile(r"^(>=|<=|==|!=|~=|>|<)\s*(.+)$")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def normalize_name(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


@dataclass
class LockedPackage:
    name: str
    version: str
    marker: str = ""
    hashes: list[str] = field(default_factory=list)
    via: list[str] = field(default_factory=list)


def parse_lock(path: Path) -> list[LockedPackage]:
    packages: list[LockedPackage] = []
    current: LockedPackage | None = None
    in_via = False
    for lineno, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        line = raw.rstrip()
        if not line.strip():
            continue
        stripped = line.strip()
        if stripped.startswith("#"):
            comment = stripped[1:].strip()
            if comment == "via":
                in_via = True
                continue
            if comment.startswith("via "):
                if current is not None:
                    current.via.append(comment[4:].strip())
                in_via = False
                continue
            if in_via and current is not None:
                current.via.append(comment)
                continue
            continue
        if stripped.startswith("--hash=sha256:"):
            if current is None:
                raise ValueError(f"{path}:{lineno}: hash without requirement")
            digest = stripped.split(":", 1)[1].strip()
            if digest.endswith("\\"):
                digest = digest[:-1].strip()
            current.hashes.append(digest)
            continue
        match = _REQ_RE.match(line)
        if not match:
            raise ValueError(f"{path}:{lineno}: unsupported requirement line")
        name, _extras, version, marker = match.groups()
        current = LockedPackage(
            name=name,
            version=version,
            marker=(marker or "").strip(),
            hashes=[],
            via=[],
        )
        packages.append(current)
        in_via = False
    return packages


def evaluate_marker(marker: str, env: dict[str, str] | None = None) -> bool:
    """Evaluate the simple PEP 508 marker subset used by requirements.lock."""
    env = TARGET_ENV if env is None else env
    text = marker.strip()
    if not text:
        return True
    for or_part in re.split(r"\s+or\s+", text):
        if all(_eval_marker_and(part, env) for part in re.split(r"\s+and\s+", or_part)):
            return True
    return False


def _eval_marker_and(expr: str, env: dict[str, str]) -> bool:
    cond = expr.strip()
    while cond.startswith("(") and cond.endswith(")"):
        cond = cond[1:-1].strip()
    match = re.match(
        r"^([A-Za-z_][A-Za-z0-9_]*)\s*(==|!=|<=|>=|<|>)\s*['\"]([^'\"]*)['\"]$", cond
    )
    if not match:
        # 未识别的 marker 保守包含，避免漏装/漏检。
        return True
    var, op, value = match.groups()
    actual = env.get(var)
    if actual is None:
        return True
    if op == "==":
        return actual == value
    if op == "!=":
        return actual != value
    if op in ("<", "<=", ">", ">="):
        try:
            left = [int(x) for x in re.findall(r"\d+", actual)]
            right = [int(x) for x in re.findall(r"\d+", value)]
        except ValueError:
            return True
        size = max(len(left), len(right))
        left += [0] * (size - len(left))
        right += [0] * (size - len(right))
        if op == "<":
            return left < right
        if op == "<=":
            return left <= right
        if op == ">":
            return left > right
        return left >= right
    return True


def linux_packages(packages: list[LockedPackage]) -> list[LockedPackage]:
    return [p for p in packages if evaluate_marker(p.marker)]


def _parse_version(value: str) -> tuple[int, ...]:
    nums = re.findall(r"\d+", value)
    return tuple(int(n) for n in nums) if nums else (0,)


def _version_satisfies(version: str, specifier: str) -> bool:
    actual = _parse_version(version)
    for part in specifier.split(","):
        part = part.strip()
        if not part:
            continue
        match = _SPEC_RE.match(part)
        if not match:
            return False
        op, wanted_raw = match.groups()
        wanted = _parse_version(wanted_raw)
        size = max(len(actual), len(wanted))
        left = actual + (0,) * (size - len(actual))
        right = wanted + (0,) * (size - len(wanted))
        if op == "==" and left != right:
            return False
        if op == "!=" and left == right:
            return False
        if op == ">=" and left < right:
            return False
        if op == ">" and left <= right:
            return False
        if op == "<=" and left > right:
            return False
        if op == "<" and left >= right:
            return False
        if op == "~=" and left < right:
            return False
    return True


def _direct_requirements(pyproject: dict[str, Any]) -> list[str]:
    project = pyproject.get("project") or {}
    deps = list(project.get("dependencies") or [])
    extras = project.get("optional-dependencies") or {}
    deps.extend(extras.get("models") or [])
    return [str(d) for d in deps]


def _dep_name_and_spec(dep: str) -> tuple[str, str]:
    match = re.match(r"^\s*([A-Za-z0-9][A-Za-z0-9._-]*)(?:\[[^\]]*\])?\s*(.*)$", dep)
    if not match:
        raise ValueError(f"unsupported dependency declaration: {dep!r}")
    return match.group(1), match.group(2).strip()


def _check_dockerfile(root: Path, failures: list[str]) -> None:
    path = root / "Dockerfile"
    if not path.is_file():
        failures.append("Dockerfile missing")
        return
    text = path.read_text(encoding="utf-8")
    from_lines = [
        line.strip()
        for line in text.splitlines()
        if line.strip().upper().startswith("FROM ")
    ]
    if not from_lines:
        failures.append("Dockerfile has no FROM line")
    for line in from_lines:
        image = line.split()[1] if len(line.split()) >= 2 else ""
        if not re.search(r"@sha256:[0-9a-f]{64}$", image):
            failures.append(f"Dockerfile FROM not pinned by digest: {line}")
        if image.split("@")[0] != EXPECTED_BASE_IMAGE:
            failures.append(
                f"Dockerfile base image is not {EXPECTED_BASE_IMAGE}: {line}"
            )
    if not re.search(
        r"pip install[^\n]*--require-hashes[^\n]*requirements\.lock", text
    ):
        failures.append(
            "Dockerfile must install requirements.lock with pip --require-hashes"
        )
    if "COPY MODEL_MANIFEST.json" not in text:
        failures.append("Dockerfile must COPY MODEL_MANIFEST.json into the image")
    if "download-models" not in text:
        failures.append("Dockerfile must run python -m app download-models")
    if "python -m app verify-models" not in text:
        failures.append("Dockerfile must run python -m app verify-models after download")


def _check_manifest(
    root: Path, failures: list[str], weights_root: Path | None
) -> dict[str, Any] | None:
    path = root / MANIFEST_FILENAME
    if not path.is_file():
        failures.append("MODEL_MANIFEST.json missing")
        return None
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        failures.append(f"MODEL_MANIFEST.json invalid JSON: {type(exc).__name__}")
        return None
    if not isinstance(manifest, dict):
        failures.append("MODEL_MANIFEST.json must be a JSON object")
        return None
    if manifest.get("schema_version") != MANIFEST_SCHEMA_VERSION:
        failures.append("MODEL_MANIFEST.json schema_version mismatch")
    policy = manifest.get("policy")
    if not isinstance(policy, dict) or policy.get("offline_runtime") is not True:
        failures.append("MODEL_MANIFEST.json policy.offline_runtime must be true")
    if not isinstance(policy, dict) or policy.get("fail_closed") is not True:
        failures.append("MODEL_MANIFEST.json policy.fail_closed must be true")
    models = manifest.get("models")
    if not isinstance(models, dict):
        failures.append("MODEL_MANIFEST.json missing models")
        return manifest
    for kind, expected in EXPECTED_MODELS.items():
        entry = models.get(kind)
        if not isinstance(entry, dict):
            failures.append(f"MODEL_MANIFEST.json missing models.{kind}")
            continue
        if entry.get("model_name") != expected["model_name"]:
            failures.append(f"MODEL_MANIFEST.json {kind} model_name mismatch")
        if entry.get("revision") != expected["revision"]:
            failures.append(f"MODEL_MANIFEST.json {kind} revision mismatch")
        license_info = entry.get("license")
        if not isinstance(license_info, dict) or license_info.get("spdx") != "MIT":
            failures.append(f"MODEL_MANIFEST.json {kind} license.spdx must be MIT")
        if not isinstance(license_info, dict) or not license_info.get("evidence"):
            failures.append(f"MODEL_MANIFEST.json {kind} license.evidence missing")
        files = entry.get("files")
        if not isinstance(files, list) or not files:
            failures.append(f"MODEL_MANIFEST.json {kind} files missing")
            continue
        cache_folder = str(entry.get("cache_folder") or "")
        primary_weight = str(entry.get("primary_weight") or "")
        seen: set[str] = set()
        by_path: dict[str, dict[str, Any]] = {}
        for idx, item in enumerate(files):
            if not isinstance(item, dict):
                failures.append(f"MODEL_MANIFEST.json {kind} files[{idx}] invalid")
                continue
            rel = item.get("path")
            size = item.get("size")
            digest = item.get("sha256")
            if not isinstance(rel, str) or not rel or rel.startswith("/") or ".." in rel.split("/"):
                failures.append(f"MODEL_MANIFEST.json {kind} files[{idx}] bad path")
                continue
            if rel in seen:
                failures.append(f"MODEL_MANIFEST.json {kind} duplicate path {rel}")
                continue
            seen.add(rel)
            by_path[rel] = item
            if not isinstance(size, int) or isinstance(size, bool) or size <= 0:
                failures.append(f"MODEL_MANIFEST.json {kind} bad size for {rel}")
            if not isinstance(digest, str) or not _SHA256_RE.match(digest):
                failures.append(f"MODEL_MANIFEST.json {kind} bad sha256 for {rel}")
            expected_prefix = f"{cache_folder}/snapshots/{expected['revision']}/"
            if not rel.startswith(expected_prefix):
                failures.append(
                    f"MODEL_MANIFEST.json {kind} path not under pinned revision: {rel}"
                )
            if weights_root is not None:
                target = (weights_root / rel).resolve()
                root_resolved = weights_root.resolve()
                if root_resolved not in target.parents:
                    failures.append(f"weights path escapes root: {rel}")
                elif not target.is_file():
                    failures.append(f"weights file missing: {rel}")
                else:
                    if target.stat().st_size != size:
                        failures.append(f"weights size mismatch: {rel}")
                    if sha256_file(target) != digest:
                        failures.append(f"weights sha256 mismatch: {rel}")
        if primary_weight not in by_path:
            failures.append(f"MODEL_MANIFEST.json {kind} primary_weight not listed")
        else:
            primary = by_path[primary_weight]
            if not primary_weight.endswith(expected["primary_suffix"]):
                failures.append(f"MODEL_MANIFEST.json {kind} primary_weight suffix mismatch")
            if primary.get("sha256") != expected["primary_sha256"]:
                failures.append(f"MODEL_MANIFEST.json {kind} primary weight sha256 mismatch")
    return manifest


def _check_lock_and_pyproject(
    root: Path, failures: list[str]
) -> tuple[list[LockedPackage], list[str]]:
    pyproject_path = root / "pyproject.toml"
    lock_path = root / "requirements.lock"
    packages: list[LockedPackage] = []
    if not pyproject_path.is_file():
        failures.append("pyproject.toml missing")
        return packages, []
    if not lock_path.is_file():
        failures.append("requirements.lock missing")
        return packages, []

    # requirements.lock 必须无未锁定行、无重复包、每个包至少一个 sha256。
    try:
        packages = parse_lock(lock_path)
    except (OSError, ValueError) as exc:
        failures.append(f"requirements.lock invalid: {exc}")
        return [], []
    if not packages:
        failures.append("requirements.lock has no packages")
        return packages, []
    seen: set[str] = set()
    for pkg in packages:
        key = normalize_name(pkg.name)
        if key in seen:
            failures.append(f"requirements.lock duplicate package: {pkg.name}")
        seen.add(key)
        if not pkg.version:
            failures.append(f"requirements.lock unpinned version: {pkg.name}")
        if not pkg.hashes:
            failures.append(f"requirements.lock missing --hash for {pkg.name}")
        for digest in pkg.hashes:
            if not _SHA256_RE.match(digest):
                failures.append(f"requirements.lock invalid hash for {pkg.name}")
                break

    try:
        pyproject = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError) as exc:
        failures.append(f"pyproject.toml invalid: {type(exc).__name__}")
        return packages, []

    by_name = {normalize_name(p.name): p for p in packages}
    direct: list[str] = []
    try:
        direct = _direct_requirements(pyproject)
    except (TypeError, ValueError) as exc:
        failures.append(f"pyproject dependencies invalid: {exc}")
    for dep in direct:
        try:
            name, spec = _dep_name_and_spec(dep)
        except ValueError as exc:
            failures.append(str(exc))
            continue
        locked = by_name.get(normalize_name(name))
        if locked is None:
            failures.append(f"direct dependency not pinned in requirements.lock: {name}")
            continue
        if spec and not _version_satisfies(locked.version, spec):
            failures.append(
                f"locked {name}=={locked.version} does not satisfy pyproject spec {spec!r}"
            )
    fastembed = by_name.get("fastembed")
    if fastembed is None or fastembed.version != "0.10.0":
        failures.append("fastembed must be pinned to 0.10.0 in requirements.lock")
    return packages, direct


def _check_sbom(
    root: Path,
    failures: list[str],
    packages: list[LockedPackage],
) -> None:
    sbom_path = root / SBOM_REL
    manifest_path = root / MANIFEST_FILENAME
    lock_path = root / "requirements.lock"
    if not sbom_path.is_file():
        failures.append(f"SBOM missing: {SBOM_REL.as_posix()}")
        return
    if not (root / LICENSE_DOC_REL).is_file():
        failures.append(f"license list missing: {LICENSE_DOC_REL.as_posix()}")
    try:
        sbom = json.loads(sbom_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        failures.append(f"SBOM invalid JSON: {type(exc).__name__}")
        return
    if not isinstance(sbom, dict):
        failures.append("SBOM must be a JSON object")
        return
    if sbom.get("bomFormat") != "CycloneDX":
        failures.append("SBOM bomFormat must be CycloneDX")
    if not str(sbom.get("specVersion") or "").startswith(("1.5", "1.6")):
        failures.append("SBOM specVersion must be 1.5/1.6")
    metadata = sbom.get("metadata")
    if not isinstance(metadata, dict):
        failures.append("SBOM metadata missing")
        return
    props: dict[str, str] = {}
    for item in metadata.get("properties") or []:
        if isinstance(item, dict) and isinstance(item.get("name"), str):
            props[item["name"]] = str(item.get("value") or "")
    if props.get("wp10:requirements_lock_sha256") != sha256_file(lock_path):
        failures.append("SBOM wp10:requirements_lock_sha256 does not match requirements.lock")
    if manifest_path.is_file() and props.get("wp10:model_manifest_sha256") != sha256_file(
        manifest_path
    ):
        failures.append("SBOM wp10:model_manifest_sha256 does not match MODEL_MANIFEST.json")
    component = metadata.get("component")
    if not isinstance(component, dict) or component.get("name") != "news-insight":
        failures.append("SBOM metadata.component.name must be news-insight")

    expected = {normalize_name(p.name): p for p in linux_packages(packages)}
    components = sbom.get("components")
    if not isinstance(components, list) or not components:
        failures.append("SBOM components missing")
        return
    seen: set[str] = set()
    for item in components:
        if not isinstance(item, dict):
            failures.append("SBOM component invalid")
            continue
        name = normalize_name(str(item.get("name") or ""))
        if name in seen:
            failures.append(f"SBOM duplicate component: {name}")
            continue
        seen.add(name)
        pkg = expected.get(name)
        if pkg is None:
            failures.append(f"SBOM component not in linux lock set: {name}")
            continue
        if item.get("version") != pkg.version:
            failures.append(f"SBOM version mismatch for {name}")
        if item.get("purl") != f"pkg:pypi/{pkg.name}@{pkg.version}":
            failures.append(f"SBOM purl mismatch for {name}")
        hashes = item.get("hashes")
        if not isinstance(hashes, list) or not hashes:
            failures.append(f"SBOM component has no artifact hash: {name}")
        else:
            lock_hashes = {h.lower() for h in pkg.hashes}
            for entry in hashes:
                if (
                    not isinstance(entry, dict)
                    or entry.get("alg") != "SHA-256"
                    or str(entry.get("content") or "").lower() not in lock_hashes
                ):
                    failures.append(f"SBOM hash not present in lock for {name}")
                    break
        licenses = item.get("licenses")
        if not isinstance(licenses, list) or not licenses:
            failures.append(f"SBOM component missing license field: {name}")
    for name in sorted(set(expected) - seen):
        failures.append(f"SBOM missing lock component: {name}")
    dependencies = sbom.get("dependencies")
    if not isinstance(dependencies, list) or not dependencies:
        failures.append("SBOM dependencies missing")


def check_repo(root: Path, *, weights_root: Path | None = None) -> list[str]:
    root = root.resolve()
    failures: list[str] = []
    _check_dockerfile(root, failures)
    packages, _direct = _check_lock_and_pyproject(root, failures)
    _check_manifest(root, failures, weights_root)
    if packages:
        _check_sbom(root, failures, packages)
    return failures


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="供应链门禁检查（只读、离线、无 fix）")
    parser.add_argument(
        "--root",
        default=str(Path(__file__).resolve().parents[1]),
        help="仓库根目录（默认：本脚本上一级）",
    )
    parser.add_argument(
        "--weights-root",
        default="",
        help="可选：本地离线模型缓存目录，逐文件复核清单 sha256/size",
    )
    parser.add_argument("--json", action="store_true", help="输出 JSON 摘要")
    args = parser.parse_args(argv)
    root = Path(args.root).resolve()
    weights_root = Path(args.weights_root).resolve() if args.weights_root else None
    failures = check_repo(root, weights_root=weights_root)
    if args.json:
        print(
            json.dumps(
                {"ok": not failures, "root": str(root), "failures": failures},
                ensure_ascii=False,
                indent=2,
            )
        )
    elif failures:
        print("SUPPLY CHAIN CHECK FAILED:")
        for item in failures:
            print(f" - {item}")
    else:
        lock_sha = sha256_file(root / "requirements.lock")
        manifest_sha = sha256_file(root / MANIFEST_FILENAME)
        print(
            "SUPPLY CHAIN CHECK OK: "
            f"requirements.lock sha256={lock_sha} "
            f"MODEL_MANIFEST.json sha256={manifest_sha}"
        )
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
