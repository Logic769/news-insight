# WP4 本地抽取模型候选准入门（离线，2026-12-31）

## 1. 结论（先说不）

- 当前**没有任何**本地抽取模型通过准入：无已评审 license、无离线权重包与 sha256、无冻结 test 的 ≥500 篇 benchmark、无 CPU/GPU 资源实测。
- 本次**未安装**第三方包、**未下载**任何权重、**未修改** Dockerfile/compose/镜像，也未注册任何 `local loader`。
- `EXTRACTION_LOCAL_MODEL_BACKEND/PATH` 保持默认空 → `LocalModelAdapter.status()` 明确返回 unavailable，不联网、不重试、不阻塞规则/LLM 路径。
- 本文与校验工具只是"准入门"，不代表候选模型已获批准；任何模型进入镜像/生产仍需负责人单独批准。

## 2. 准入门（全部满足才算 eligible，fail-closed）

校验入口：`tools/local_model_admission.py`；模板：`fixtures/eval/local-model-admission.example.json`（示例候选必须 `eligible=false`）。

| 维度 | 必须满足 | 缺失/违规时的 blocker 示例 |
| --- | --- | --- |
| 身份与来源 | `candidate_id` / `model_family` / `repository` / `revision` 非空，revision 固定 commit/标签 | `revision_missing` |
| License | `spdx` 非空、`license_file` 非空、`review_status=approved`、`reviewed_by/reviewed_at` 有记录；商用/再分发条款人工核验 | `license_not_approved`、`license_review_record_missing` |
| 离线权重 | `offline_required=true`、`download_at_runtime=false`、文件清单非空；每项 path + 64 位 sha256 + size_bytes；`--weights-root` 时逐文件校验存在/大小/哈希并阻止路径穿越；无 root 时必须 `offline_verified=true` | `runtime_download_forbidden`、`weights_files[i]_sha256_mismatch`、`weights_not_offline_verified` |
| 运行时隔离 | `requires_network=false`、依赖包列表显式声明（空列表也须写明） | `runtime_requires_network` |
| 资源预算 | CPU cores、RSS MB、startup_ms、p50_ms、p95_ms 均为有效非负数（cores/RSS>0） | `runtime_rss_mb_invalid` |
| Benchmark | 冻结 test、`n_records>=500`、`n_sources>=50`、`acceptance_eligible=true`、dataset sha256、可追溯 evidence_path；报告 macro_f1 / micro_f1 / error_rate / p50_ms / p95_ms | `benchmark_not_frozen_test`、`benchmark_sample_size_below_500`、`benchmark_sources_below_50` |
| 策略 | `manifest_version=local-model-admission-1`；`policy.network_download_allowed=false`；`policy.image_include_requires_admitted=true` | `policy_allows_network_download`、`manifest_version_mismatch` |

补充规则：

- 准入只表示“可进入 **shadow 候选**评估”；进入 hybrid 直写或生产主路仍需冻结 test 每字段 P/R/F1、日期/金额归一正确率、≥90%（若规范适用）与业务批准；未达标维持 legacy。
- 资源 benchmark 必须记录机器环境（CPU 型号/核数、内存、是否 GPU）、冷启动、长文分块（正文长度分布）与 p95；仅短文本/热身后的数据不足以准入。
- 不把模型文件写入镜像；镜像构建只允许包含已评审且已记录 hash 的离线包，并应在构建期再次校验 sha256。

## 3. 现状核查与候选（均未准入）

| 候选族 | 现状 | 结论 |
| --- | --- | --- |
| GLiNER / GLiNER2 | 未安装、未下载、license 未核验、无中文长文 benchmark | 不入候选 |
| PaddleNLP UIE | 未安装、未下载、license/依赖体积未核验、无资源实测 | 不入候选 |
| 小型中文 encoder 分类/蒸馏 | 无离线权重与 license 记录、无冻结 test 评估 | 不入候选 |
| 现有 embedding/rerank 模型 | 仅用于向量检索，非抽取候选；供应链字段见 `MODEL_MANIFEST.json` 机制 | 不纳入抽取路由 |

## 4. 复现命令（离线）

```bash
# 模板自检：应输出 eligible=false 与 blockers（exit 0；加 --require-admitted 则 exit 1）
python tools/local_model_admission.py --manifest fixtures/eval/local-model-admission.example.json
python tools/local_model_admission.py --manifest fixtures/eval/local-model-admission.example.json --require-admitted

# 获得离线权重后（示例）：
python tools/local_model_admission.py --manifest path/to/manifest.json --weights-root path/to/weights --out-json path/to/admission.json
```

测试：`tests/tools/test_local_model_admission.py` 覆盖模板 fail-closed、完整候选、权重哈希/缺失/路径穿越、运行时联网拒绝、license 记录、资源预算、benchmark 规模/冻结/acceptance、manifest 版本与 CLI 退出码。

## 5. 后续人工需求

1. 负责人指定候选族与具体模型版本/仓库 revision；
2. 法务/负责人核验 license 原件与商用/再分发条款并填写评审记录；
3. 提供离线权重包（不经过本工具下载）与 sha256/size 清单；
4. 在隔离环境完成 CPU/GPU 启动、RSS、长文 p50/p95 基准；
5. 在合规冻结 test 上产出 ≥500 篇/≥50 来源 benchmark 与证据路径，再提交准入复核。

## 6. 运行时绑定（复审 S5/S7 修复，2026-12-31）

- `app/extractors/adapters.py::register_local_loader(backend, loader, *, admission=...)` 现在**强制**要求准入 manifest（`manifest_version=local-model-admission-1`、`eligible=true`、license approved、离线权重 path+sha256+size、禁止运行时下载/联网、冻结 test ≥500 篇/≥50 来源/acceptance_eligible、evidence_path）；未传或任一不满足直接 `ValueError`，fail-closed。
- 注册时记录权重清单；`LocalModelAdapter._ensure_loaded` 在调用 loader 前按 `model_path` 所在目录重新校验每个权重文件的路径穿越/存在/大小/sha256；不一致返回 `admission_weight_*` 并保持 unavailable，不调用 loader（测试覆盖篡改后 zero load）。
- `tools/local_model_admission.py` 的 `verified_files` 仅在文件存在且 size 与 sha256 均匹配时递增；不匹配不再虚报（测试断言未匹配为 0）。
- 仍无任何真实 loader 注册/模型下载/镜像变更；`EXTRACTION_LOCAL_MODEL_BACKEND/PATH` 默认空。未来接入仍需负责人批准并先通过本准入 manifest。
