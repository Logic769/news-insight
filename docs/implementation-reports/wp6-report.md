# WP6 实现报告：分阶段引擎路由、shadow 对比与离线评估基础设施

> 执行时间：2026-12-31（Asia/Shanghai）  
> 独立审查修复（task-60，M1–M6/Should）见 [`wp6-fix-report.md`](wp6-fix-report.md)，本报告部分计数/口径以修复报告为准。  
> 仓库：`E:\news-insight`；共享任务：`task-56`；Timeline tree：`tree-beec32e3d5753222`（WP6）  
> 约束遵守：未执行 git commit/push/stash/reset/clean；未修改 `E:\news`、生产目录 `E:\newsdocker\v3`、生产 DB、`.env`；未调用真实 LLM/网络、未下载模型、未新增外部依赖；未回显正文/标题/URL/密钥/prompt。

## 1. 开始状态与改动文件

- 开始 HEAD：`2a4c55c`（工作区已有大量未提交改动，均原样保留）。
- 修改（最小增量）：
  - `app/settings.py`：新增 WP6 阶段模式、canary 来源/百分比、shadow 保留期配置与安全校验。
  - `app/tagging.py`、`app/relevance.py`、`app/valuation.py`：支持显式 `engine_mode="rules"` 路径（直接走现有规则，跳过 LLM）；新增 relevance 规则候选公开封装；`other` 价值分仍确定性短路。
  - `app/pipeline.py`：legacy 批处理接入逐阶段路由、canary、rollback、shadow 候选与 `engine_metadata` 落库；shadow 写入异常被吞掉。
  - `app/stage_executors.py`：WP4 各阶段执行器接入同样的路由/规则主引擎/shadow 候选与阶段 metadata。
  - `app/stage_queue.py`、`app/stage_worker.py`：`complete_stage` 持久化 `rule_version`/`confidence`/shadow 行（嵌套 SAVEPOINT，失败不影响阶段结果）。
  - `app/ingest.py`：`project_generation` 重建并传入 `engine_metadata`。
  - `app/db.py`：additive schema/迁移（`analyzed_articles.engine_metadata_json`、`analysis_stage_runs.rule_version/confidence`、`analysis_shadow_results` 表与索引）；`prune_old_data` 增加 `shadow_retention_days` 清理与 dry-run 计数。
  - `app/prune.py`（WP10 文件，仅最小补丁）：传递 `settings.analysis_shadow_retention_days`；`_DRY_RUN_TABLES` 追加 `analysis_shadow_results`，保留全部既有 WP10 清理逻辑。
  - `app/backfill_relevance.py`、`app/backfill_industries.py`、`app/backfill_value.py`：回填入口同样遵守 rules/shadow 路由并写脱敏 shadow 行。
  - `docker-compose.yml`、`.env.example`：透传全部 WP6 变量（默认全 legacy/无不必要采集）。
  - `README.md`、`AGENTS.md`：补充 WP6 数据表/开关/评估命令/边界说明。
- 新增：
  - `app/stage_routing.py`：阶段模式解析、确定性 canary 分桶、规则版本常量、metadata 构造。
  - `app/shadow_results.py`：`analysis_shadow_results` 脱敏摘要构建与最佳努力写入。
  - `tools/eval_stage_strategies.py`：分阶段离线评估 CLI/库（JSON+Markdown）。
  - `tests/test_wp6_routing.py`（13 项）、`tests/tools/test_eval_stage_strategies.py`（5 项）。
  - 本地自测产物（不提交）：`.local/wp6/eval-synthetic.json`、`.local/wp6/eval-synthetic.md`。
- 未触碰：`app/telemetry.py`、`app/main.py`、nginx 配置、生产目录/DB/.env；未修改 WP2/WP4/WP5/WP7/WP8 的既有语义（仅按集成需要接入 WP6）。

## 2. 行为与契约变化

### 2.1 分阶段路由与 canary

- `CLASSIFY_ENGINE_MODE` / `RELEVANCE_ENGINE_MODE` / `TAGS_ENGINE_MODE` / `VALUE_ENGINE_MODE`：`legacy`（默认）|`shadow`|`rules`；非法值 `_env_choice` 告警并回退 legacy。`rules` 仅在显式配置时作为主引擎。
- 分类开关共享覆盖 category 与 industry 两维，管道/阶段执行器分维记录各自 engine/confidence/version/fallback。
- canary：统一 `STAGE_ENGINE_CANARY_SOURCES`/`STAGE_ENGINE_CANARY_PERCENT` 与阶段级 `{CLASSIFY,RELEVANCE,TAGS,VALUE}_CANARY_SOURCES/PERCENT`。来源为逗号分隔精确匹配；百分比 0–100，按 `sha256("wp6:" + stage + ":" + article_id)` 前 8 位十六进制 % 10000 / 100 确定性分桶（重跑/重试稳定）；阶段级非空覆盖统一值；百分比非数字/非有限/越界告警并回退 0（不选中）；未配置百分比的来源列表默认 100%。
- 回滚：任一阶段改回 `legacy`（或移除 canary 匹配）即即时走旧路径；实测 rules 全开后回滚 legacy 重分析，正式 engine 从 rules 回到 llm。
- `other`/空/未知分类：价值分保持 deterministic 短路（`other_cap_short_circuit`、`engine=deterministic`），rules/shadow 都不额外调价值分 LLM，也不重复规则；分类/相关性/标签/价值仍保留原有字段语义。
- API 响应与既有 `category_engine/industry_engine/relevance_engine/tag_engine/value_engine` 字段不变；没有新增响应字段或修改 wire 信封。

### 2.2 shadow 对比与脱敏表

- `shadow` 模式下主路径（legacy/LLM 或既有规则回退）输出、DB 正式字段、标签/抽取/价值分/API 与 legacy 逐字段一致（测试在相同 FakeLLM 下对照两份独立 DB 的 analyzed_articles/article_tags/article_value_scores）。
- 候选来自现有规则：`category_with_rules`/`industry_with_rules`、relevance `_rule_score`（`rule_relevance_hit`）、`tag_with_rules`、valuation `_rule_score`（经 `engine_mode="rules"` 路径，other 不重复）。
- `analysis_shadow_results` 列：`created_at/namespace/article_ref/source/stage/dimension/mode/baseline_engine/baseline_version/baseline_prompt_version/baseline_confidence/baseline_label/baseline_value_json/candidate_engine/candidate_version/candidate_confidence/candidate_label/candidate_value_json/agree/fallback_reason`。`article_ref` 是不可逆伪名；仅闭合集标签/分数/版本/置信度，不含正文、标题、URL、prompt、evidence。
- 写入使用嵌套 SAVEPOINT 并捕获全部异常：管道 `_persist_result`、WP4 `complete_stage`、三个 backfill 均最佳努力；测试注入写入异常后主流程仍 `analyzed=4, errors=0`。
- 保留期：`ANALYSIS_SHADOW_RETENTION_DAYS`（默认 7，1–3650），`prune_old_data(shadow_retention_days=...)` 按独立更短保留期删除并计入 dry-run 计数；`prune.py::_DRY_RUN_TABLES` 已同步；0 不是永久保留（最小 1）。

### 2.3 版本/置信度/回退可追溯

- `analyzed_articles.engine_metadata_json`（additive）：`classify.category/industry`、`relevance`、`tags`、`value` 各自记录 `engine/model_version/rule_version/prompt_version/confidence/fallback_reason/mode/canary_applied`（分类附加 `dimension`）；规则版本常量：`category-rules-v1`、`industry-rules-v1`、`relevance-rules-v1`、`tags-rules-v1`、`value-rules-v1`。
- WP4 `analysis_stage_runs` additive `rule_version`/`confidence`，由 `StageExecutionResult.extra` 经 `complete_stage` 写入；`ingest.project_generation` 重建 metadata 并随 `save_analysis(engine_metadata=...)` 投影到 `analyzed_articles`。
- fallback_reason 覆盖：rules 模式 `rules_mode`、legacy 规则回退 `llm_error`/`llm_unavailable`/`kill_switch`、other 价值分 `other_cap_short_circuit`、other 标签 `other_rule_fallback`、空白名单 `empty_tag_scope`。

### 2.4 重分析/版本语义

- 正式 `analyzed_articles` 投影每次重分析更新为 latest；`article_value_scores` 既有 `(article_id, score_version)` 版本表按原语义同版本覆盖、不同版本保留；`get_value_score(score_version=...)` 可查旧版本，物化列（客户端读取）始终为当前最新 `value-v2`。
- shadow 行按次追加保留，不随正式结果覆盖；仅在保留期 prune 时清理。
- 回滚开关后新分析走 legacy（测试：rules 全开 → legacy 重分析，引擎回到 llm，shadow 不产生）。

### 2.5 离线评估工具

`tools/eval_stage_strategies.py`：
- 输入：WP1 gold-1 JSONL（默认 `--split test`，只统计 gold 非空且 gold_frozen；`--split all/train/dev`、`--include-unfrozen` 仅诊断且产生 blocker）；`--baseline-pred PATH`（`--baseline-name` 默认 llm）与可重复 `--candidate-pred NAME=PATH` / `--pred PATH`；可选 `--slice-map`（record_id→published_at/date，月份切片）、`--value-targets`（record_id→数值价值目标）。
- 预测格式：`{"record_id":..., "predictions": {category, industry, tags, relevance(0-100) 或 relevance_score(0-1), value_band, value_score(0-1)}}`。缺失字段/缺失行显式计入 `present/missing/coverage`，整阶段无预测时 `available=false, reason=no_predictions`，不静默当 0 或跳过。
- 指标：category/industry accuracy、macro/micro P/R/F1、per-class P/R/F1、混淆矩阵；relevance MAE（缺失预测按 100 满量程惩罚并单列 `mae_non_null`/`mae_present_count`/`missing_count`/`coverage`）、exact、tolerance、Spearman、Kendall tau-b、NDCG@k、MRR@k（排名指标仅在可用数值预测上计算并报告 count）；tags micro P/R/F1、macro P/R/F1、exact、per-tag；value band accuracy/混淆矩阵、band ordinal MAE/Spearman（high=2/medium=1/low=0）、提供 value targets 时另有 value_score MAE/Spearman；`mae_unit/spearman_unit` 明示口径。
- 切片：category（gold）、source（去标识 source_id）、length（length_bucket）、date（可选 slice-map 的 YYYY-MM；未提供时 `available=false, reason=date_slice_source_missing`）、html_quality（html_noise）、content_quality、industry；切片指标同样带 bootstrap 95% CI（默认 `min(bootstrap, 200)`，可用 `--slice-bootstrap` 覆盖）。
- 对比：baseline vs 每个 candidate 逐阶段输出 metric deltas，任一侧不可用时明确 `available=false` 与 coverage。
- 门槛：`acceptance_eligible/final_report_eligible` 仅当数据集来自真实 gold、split=test、全部冻结、记录数≥500、来源数≥50、每来源≥10、每个 stratum 维度每个枚举层≥10；否则列 blockers。无 `--gold` 时运行 12 条内置合成自测，强制 `acceptance_eligible=false`。
- 输出 JSON+Markdown 仅聚合/脱敏（无正文/标题/URL/逐条预测）；Markdown 含指标表、混淆矩阵、对比与切片摘要。

## 3. 测试与门禁（真实执行结果）

> 环境：`E:\news-insight\.venv\Scripts\python.exe`；pytest 进程内先删除所有名字含 `proxy` 的大小写环境变量（PowerShell 宿主会重新注入）。未触网/未调真实 LLM。

| 门禁 | 命令（摘要） | 结果 |
| --- | --- | --- |
| 定向 WP6 测试 | `pytest -q tests/test_wp6_routing.py` | **13 passed** |
| 定向评估测试 | `pytest -q tests/tools/test_eval_stage_strategies.py` | **5 passed** |
| 定向回归 | pipeline/tagging/categories/industries/relevance/valuation/value_api、WP3 migration、WP4 stage queue、jobs_prune、WP10 security、WP7 cache、backfill 等 | 全部通过（分别 86、102、68 passed 等） |
| 全量 pytest | 清 `*proxy*` 后 `pytest.main(['-q'])` | **861 passed in 153.98s**（改动前基线 843，WP6 新增 18 项；≥838 要求满足） |
| ruff | `ruff check app tests tools` | **All checks passed!**（exit 0） |
| mypy | `mypy app tools` | **Success: no issues found in 69 source files**（exit 0） |
| YAML lint | `python tools/yaml_lint.py` | **all 2 YAML files parsed**（exit 0） |
| 合成自测评估 | `python tools/eval_stage_strategies.py --bootstrap 1000 --out-json .local/wp6/eval-synthetic.json --out-md .local/wp6/eval-synthetic.md` | exit 0；**acceptance_eligible=false**，blockers=19；详见 §4 |

测试覆盖：legacy 默认输出/引擎字段（既有 86 项分析测试 + WP4 102 项回归全绿）；shadow 不改变正式输出/响应/DB 字段但写脱敏行；shadow 写失败不阻断；rules 来源 canary/百分比确定性/阶段独立/即时回滚；other 短路保持不调 LLM；WP4 阶段执行器与 worker 持久化 metadata/shadow；回填入口 rules/shadow；value 版本保留与 latest 更新；shadow 保留期 prune dry-run/真删；评估脚本手算 accuracy/宏微 F1/混淆矩阵/tags P/R/F1/exact/relevance MAE/Spearman/Kendall/NDCG/MRR/value band/数值目标/缺失预测/切片/CI/门槛/CLI 错误。

## 4. 合成自测结果（非验收，不宣称达标）

- 数据：`builtin_synthetic`，12 条合成样例、2 个去标识来源；`acceptance_eligible=false`、`final_report_eligible=false`，19 个 blockers（含 `synthetic_selftest_not_acceptance_data`、`sample_size_below_500`、`sources_below_50`、`min_per_source_below_10` 及各 stratum 层不足）。
- 配置：bootstrap=1000，seed=20261230，ndcg_k=10，slice_bootstrap=200。
- 合成 baseline：category acc=0.833333、industry acc=0.916667、relevance MAE=6.0（coverage=1.0）、tags micro F1=0.971429/exact=0.916667、value band acc=0.833333/ordinal MAE=0.166667。
- 合成 rules candidate：category acc=1.0、industry acc=0.916667、relevance MAE=10.166667（故意缺失 1 条预测，coverage=0.916667，缺失按 100 惩罚）、tags micro F1=0.969697/exact=0.916667、value band acc=1.0/ordinal MAE=0.0。
- 对比：candidate 相对 baseline 输出逐阶段 deltas；缺失预测阶段（如测试中无 industry 预测的候选）显式 `available=false, coverage=0.0`。
- 说明：合成自测只证明评估器/路由/表结构自洽，**不能**代表真实 500 篇人工盲标质量，也不能宣称规范阈值或降本比例达成。

## 5. 安全、数据迁移与回滚

- 迁移全部 additive/幂等：新表 `analysis_shadow_results` 与索引、`analyzed_articles.engine_metadata_json`、`analysis_stage_runs.rule_version/confidence`；`init_db` 幂等创建/补列；只读库缺新表/列由既有 `_missing_schema` 快速报清晰 `RuntimeError`；不改旧列类型/约束/API。
- 无新外部依赖、无模型下载、无网络、无真实 LLM 调用；无生产/DB/.env 密钥改动。
- shadow 表不含正文/标题/URL/prompt/evidence；`article_ref` 为不可逆伪名；写入失败不影响业务；保留期由 prune 清理。
- 回滚步骤：将对应阶段 `*_ENGINE_MODE` 改回 `legacy`（或清空 canary）；无需改代码/回滚 schema（新表/列 additive 向后兼容）；如需清空影子数据按保留期清理或运维删除 `analysis_shadow_results` 行（本任务未执行生产操作）。

## 6. 未完成项 / 阻塞 / 需负责人决策（诚实说明）

1. **真实 500 篇人工 gold 未提供**：`fixtures/eval/` 仅有 schema 与占位 manifest，无授权、分层抽样、双人盲标/仲裁、冻结 test；本任务未使用生产数据训练，也未把旧 LLM 标签当人工 gold。真实 gold 未提供前 `acceptance_eligible` 恒为 false，不得宣称质量达标。
2. **真实 LLM baseline / rules vs LLM 对比未执行**：未调用真实 LLM，无冻结的 LLM 预测文件；`tools/eval_stage_strategies.py` 已支持 `--baseline-pred`/`--candidate-pred` 与缺失预测覆盖率，需负责人提供冻结预测后才可产生真实对比报告。
3. **质量非劣阈值、canary 观察周期/放量比例、自动回滚触发阈值未获业务批准**：默认全部 legacy；本任务未开启任何线上 rules/shadow 流量，未做生产 canary/在线验证/费用与延迟收益实测。
4. **value 数值 MAE/Spearman**：gold-1 schema 仅含 value_band，无 value_score 数值目标；评估器对无 `--value-targets` 情况明确标 `gold_value_target_missing`，别名 `mae/spearman` 采用 ordinal band 口径并标单位；需要业务补充数值目标或未来 gold schema 扩展后再评估真实数值价值分。
5. **回填入口的 shadow 语义**：已为 backfill-relevance/industries/value 接入 rules/shadow 并测试；若未来新增其他离线/批处理入口，应复用 `stage_routing.resolve_stage_route` 与 `shadow_results` 以保持一致。
6. **生产部署与真实数据验证**：未触碰 `E:\newsdocker\v3`、未构建/发布镜像、未重启容器、未修改生产 `.env`；上线需负责人另行批准并进行隔离 DB 备份副本迁移校验和线上 canary 观察。

## 7. 是否触碰生产

否。仅 `E:\news-insight` 工作区离线代码、测试、文档与本地 `.local/wp6` 自测产物；未触碰生产目录/DB/.env，未提交。
