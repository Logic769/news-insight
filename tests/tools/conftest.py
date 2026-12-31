"""tests/tools 公共 fixture：把 tools/ 加入 sys.path 并暴露各工具模块。"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
TOOLS_DIR = REPO_ROOT / "tools"

# 容器 smoke 只挂载 tests/ 时跳过本目录，不因缺少 tools/ 在 collection 阶段失败。
collect_ignore_glob: list[str] = [] if TOOLS_DIR.exists() else ["test_*.py"]

if str(TOOLS_DIR) not in sys.path:
    sys.path.insert(0, str(TOOLS_DIR))


@pytest.fixture(scope="session")
def repo_root() -> Path:
    return REPO_ROOT


@pytest.fixture(scope="session")
def tools_dir() -> Path:
    return TOOLS_DIR


@pytest.fixture(scope="session")
def eval_schema_mod():
    import eval_schema

    return eval_schema


@pytest.fixture(scope="session")
def manifest_mod():
    import build_eval_manifest

    return build_eval_manifest


@pytest.fixture(scope="session")
def perf_mod():
    import generate_perf_dataset

    return generate_perf_dataset


@pytest.fixture(scope="session")
def score_mod():
    import score_quality_eval

    return score_quality_eval


@pytest.fixture(scope="session")
def bench_mod():
    import benchmark_api

    return benchmark_api

