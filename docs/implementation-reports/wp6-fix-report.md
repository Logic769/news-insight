# WP6 审查修复报告（task-60）

- 日期：2026-12-31（Asia/Shanghai）
- 仓库：`E:\news-insight`；Timeline `tree-beec32e3d5753222`；共享任务 `task-60`
- 审查依据：`E:\news\docs\implementation-reports\wp6-review.md`（CHANGES REQUIRED：6 Must + 8 Should/观察）
- 约束：未修改 `E:\news`、生产目录/DB/`.env`；未提交/推送；未触真实 LLM/网络、未下载模型/新增依赖；未回显正文/标题/URL/密钥/prompt。

## 1. Must-fix 修复结果

### M1 WP7 缓存命中时 shadow 模式漏写 shadow 行（同内容第二篇）

- 修复：
  - `app/stage_worker.py`：cache hit 分支调用 `stage_executors.cached_stage_extra(...)`，从缓存正式结果 + 当前文章上下文（source/article_id/prior_results）用规则候选重建 shadow 行；不调用 provider（规则候选函数以 `llm=None, engine_mode="rules"` 执行），并把 `extra` 透传给 `complete_stage` 写表。
  - `app/stage_executors.py` 新增 `cached_stage_extra`，覆盖 classify（category/industry 两维）、relevance、tags、value 的 shadow 行构建，使用每篇自己的 `article_ref`/source 与当前 canary route。
  - `app/stage_cache.py`：`stage_config_hash` 纳入 WP6 阶段路由模式（`stage_engine_mode`），rules 模式不会命中/复用 llm 缓存；legacy/shadow 各用独立缓存键，shadow 命中时仍能写影子行。
  - 缓存条目 `meta_json` 保存 `rule_version/confidence/wp6{engine,model,prompt_version,fallback_reason}`。
- 测试：`test_wp4_cache_hit_shadow_rows_and_metadata_restored`：同内容两篇不同 article_id，第二篇 5 个 LLM 阶段全部走 cache 且无 LLM 调用；shadow 表 10 行、2 个不同伪名、每篇 5 行（classify 2、relevance/tags/value 各 1）；`test_cached_stage_extra_restores_rule_version_and_confidence` 校验缓存命中恢复 rule_version/confidence/shadow 行与缓存键受路由模式影响。

### M2 WP4 投影 classify 维度元数据归属错误

- 修复 `app/stage_routing.py::build_projection_metadata`：
  - classify 的 engine 只取该维度结果字段（`category_engine` / `industry_engine`），缺失维度不再借用另一维/阶段行 engine；缺失维度不产出元数据。
  - 规则版本按维使用 `rule_version_for("classify", dim)`：category=`category-rules-v1`、industry=`industry-rules-v1`；llm engine 才带 model/prompt。
- 测试：`test_wp4_projection_rules_classify_dimension_metadata`（WP4 worker rules 分类 + cache 关闭）断言 category/industry 规则版本分别正确；`test_projection_metadata_per_dimension_and_cache_semantics` 覆盖缺 industry engine 时不伪造/不借用 category engine。

### M3 缓存命中元数据 engine=cache / 丢失底层版本与置信度

- 修复：
  - `build_projection_metadata` 对 value 取结果 payload 的 `engine` 键（不再错误使用 `value_engine` 键导致回落到 row.engine=cache）；relevance/tags 同样取结果自身 engine；仅当结果缺 engine 时才回退 row.engine（且忽略 `cache`）。
  - `build_stage_metadata` 新增 `cache_hit` 标志；缓存命中保留底层 engine/model_version/prompt_version/rule_version/confidence/fallback_reason，并标记 `cache_hit=true`（阶段行 engine 仍按 WP7 契约记 cache，事件 cache_hit 独立保留）。
  - `cached_stage_extra` 从缓存 meta/row/result 恢复底层 engine、model、prompt_version、rule_version、confidence、fallback_reason；`complete_stage` 把恢复的 rule_version/confidence 写回 cache 阶段行。
- 测试：cache 命中测试断言正式 `value_engine=llm`，metadata value/classify/relevance/tags engine 均为 `llm`、`cache_hit=True`、model/prompt/confidence 保留；cache 阶段行 confidence 非空；`cached_stage_extra` 单元测试覆盖非空 rule_version 恢复。

### M4 prune 包装器 dry-run 未传 shadow_retention_days

- 修复：
  - `app/prune.py::_dry_run` 调用 `db.prune_old_data(..., shadow_retention_days=settings.analysis_shadow_retention_days)`，与真实清理同口径。
  - `app/db.py` 抽出 `prune_analysis_shadow(...)` 供 `prune_old_data` 与独立清理共用，dry-run 与 DELETE 使用同一 cutoff 逻辑。
- 测试：`test_shadow_retention_prune_dry_run_and_real_delete` 使用 **10 天前**（7–90 天窗口）shadow 行：`prune.prune(days=90, dry_run=True)` 计数=1、未删除；真实 `prune.prune(days=90)` 删除=1；直接 `db.prune_old_data` dry-run=1。

### M5 评估器缺失 tags 预测被当空集拿满分

- 修复 `tools/eval_stage_strategies.py::tags_metrics`：
  - 缺失 tags 预测不再当空集合；计入特殊错误哨兵 `<missing>`，在原 gold 标签之外作为错误预测参与 micro/macro 混淆计数，并使该行 `exact_match=0`；`per_tag["<missing>"]` 可见。
  - 同时显式输出 `present/missing/coverage/available` 与 `missing_policy="missing_prediction_counted_as_wrong_sentinel"`；覆盖不足时无法凭空标签行拿满分。
- 测试：`test_missing_tags_prediction_is_penalised_not_perfect`：3/4 覆盖、第 4 条 gold 为空标签且缺失 tags 预测 → micro P=0.8、R=1.0、F1=8/9、exact=0.75（非 1.0），哨兵 pred_count=1、f1=0。

### M6 backfill 正式列与 engine_metadata_json 不一致

- 修复：
  - `app/db.py` 新增 `merge_engine_metadata(conn, article_id, stage, metadata, commit=False)`：按阶段合并 metadata；classify 按维度合并并保留其他维度/阶段，同时清理旧版扁平 `category/industry` 键避免残留矛盾 engine。
  - `app/backfill_relevance.py` / `backfill_industries.py` / `backfill_value.py` 在成功写入正式列/价值分后同步合并 stage metadata（含 engine/rule_version/confidence/fallback_reason/mode/canary_applied/model_version/prompt_version），rules 与 shadow 回填都更新。
- 测试：`test_backfill_scripts_honor_rules_mode_and_shadow` 预置旧 llm metadata 后运行 rules 回填：正式列 rules/rules/rules，metadata relevance/industry/value 均 rules 且对应 rule_version/fallback 正确、无关 category 维度保留；shadow 回填后 metadata 同步为 llm 并带 model/prompt。

## 2. Should / 观察修复状态

- **S1 article_hash 预测键**：已修复。`_normalize_prediction_keys` 把 `article_hash` 映射到 `record_id`（冲突报错、未知键计数），结果记录 `prediction_key_map`；测试 `test_article_hash_prediction_keys_are_matched`。
- **S2 验收门槛预测覆盖率**：已修复。`_prediction_coverage_blockers` 要求 baseline/候选中 `prediction_rows` 与五个阶段 coverage 全满、missing=0，否则 `prediction_rows_incomplete:<name>` / `prediction_coverage_incomplete:<name>:<stage>` blockers；`acceptance_eligible/final_report_eligible` 重新计算；测试 `test_acceptance_requires_complete_prediction_coverage`（500 条守门结构仅 1 条预测 → false + coverage blockers）。
- **S3 canary 非法来源 fail-open**：已修复。`_env_canary_sources` 对“非空配置但无有效 token”返回 fail-closed 哨兵并告警；`canary_matches` 识别为 `invalid_canary_sources`（legacy，不选中任何来源）；阶段级非法列表不回落全局白名单；测试 `test_canary_invalid_sources_fail_closed`。
- **S4 RETENTION_DAYS<=0 与 shadow 清理**：已修复。prune 在 article retention<=0 返回 skipped 的同时调用 `_shadow_only_cleanup`，按独立 shadow 保留期 dry-run 计数/真实清理；测试 `test_shadow_retention_independent_when_article_retention_zero`（10 天前行、days=0、shadow=7 → dry=1、real=1）。
- **S5 baseline 版本/提示词/温度/快照 hash**：已修复。CLI 新增 `--baseline-version`、`--prompt-version`（别名 `--baseline-prompt-version`）、`--temperature`（别名 `--baseline-temperature`）；输出 `provenance` 含 baseline 元数据、输入文件 SHA-256（gold/baseline/candidates/slice_map/value_targets，仅 hash 不含路径）及 gold `snapshot_hash`/`schema_version`；测试 `test_provenance_records_hashes_baseline_version_prompt_temperature`。
- **S6 article_ref 强度与措辞**：已修复。`shadow_results.article_ref` 默认 32 hex（128-bit SHA-256 截断），配置 `ANALYSIS_SHADOW_REF_KEY` 后改用 HMAC-SHA256；compose/.env.example/settings 已接线；文档改为“去标识化/哈希伪名（无密钥时已知 article_id 可确认）”；测试 `test_shadow_article_ref_length_and_keyed_hmac` 与 cache 命中测试使用 keyed ref。
- **S7 CI 与文档计数**：已修复/更新。补充 tags macro precision/recall CI、classification per-class precision/recall CI、relevance exact_match CI；文档注明切片默认 `min(bootstrap,200)` CI、Kendall CI 上限 200；README/AGENTS 测试计数更新为 20 + 9。
- **S8 缺失预测口径统一说明**：已修复/明确。各阶段结果输出 `missing_policy`，notes 写明分类/value band 缺失→`<null>` 类、tags 缺失→`<missing>` 错误哨兵、relevance 缺失 MAE 按 100 且不参与排名、value_score 缺失从数值对排除并给 coverage；不再有静默跳过或空集满分。

## 3. 修改文件清单（本轮）

- 代码：`app/settings.py`、`app/shadow_results.py`、`app/stage_routing.py`、`app/stage_executors.py`、`app/stage_worker.py`、`app/stage_cache.py`（WP7 配置指纹加路由模式）、`app/db.py`、`app/prune.py`、`app/backfill_relevance.py`、`app/backfill_industries.py`、`app/backfill_value.py`、`tools/eval_stage_strategies.py`。
- 测试：`tests/test_wp6_routing.py`（20 项，新增 7 项）、`tests/tools/test_eval_stage_strategies.py`（9 项，新增 4 项）。
- 文档/配置：`README.md`、`AGENTS.md`、`docker-compose.yml`、`.env.example`（新增可选 `ANALYSIS_SHADOW_REF_KEY`），本报告 `docs/implementation-reports/wp6-fix-report.md`。

## 4. 门禁与复现结果（真实执行）

> 使用 `E:\news-insight\.venv\Scripts\python.exe`；pytest 进程内 pop 所有名字含 `proxy`（不区分大小写）的环境变量；未触网/真实 LLM。

| 门禁 | 结果 |
| --- | --- |
| 全量 pytest（清 `*proxy*`） | **872 passed in 129.80s**（原 861 + 新增/扩展 11 项；满足 ≥861+新增） |
| WP6 定向 | `tests/test_wp6_routing.py` **20 passed** |
| 评估定向 | `tests/tools/test_eval_stage_strategies.py` **9 passed** |
| 关联回归 | WP6+评估+WP7 cache/embeddings+backfill relevance/value+industries+jobs_prune：**101 passed** |
| ruff | `ruff check app tests tools` → **All checks passed!** |
| mypy | `mypy app tools` → **Success: no issues found in 69 source files** |
| YAML lint | `python tools/yaml_lint.py` → **all 2 YAML files parsed** |
| 合成自测 | `eval_stage_strategies.py --bootstrap 1000 ...` exit 0；`acceptance_eligible=false`，blockers=20（新增 1 条 `prediction_coverage_incomplete:synthetic_rules_candidate:relevance` 反映缺失预测惩罚；产物 `.local/wp6/eval-synthetic.*`） |

审查探针重跑（`%TEMP%\wp6_probe1..6.py`，只读运行）复核：
- M1：shadow cache 命中场景 total_rows=10、distinct_refs=2（探针自身的 `expected_refs`/`article_ref_shape` 仍按旧 16-hex 伪名计算，故显示 False；实际新契约 32-hex/keyed ref 由 WP6 测试断言 2 个 ref 各 5 行）。
- M2：WP4 rules 投影 metadata 为 category=`category-rules-v1`、industry=`industry-rules-v1`。
- M3：正式列 llm/llm/llm/llm，metadata classify/relevance/tags/value 均 llm，value confidence 非空，cache 行 confidence 非空。
- M4：直接 dry=1、包装器 dry=1、真实删=1，remaining=0。
- M5：缺失 tags 且 gold 空标签行：coverage=0.75、micro_f1=0.8、exact=0.75（非满分）。
- M6：rules 回填后 metadata relevance/industry/value 均 rules 及对应版本/fallback。

## 5. 仍未解决/阻塞（与 wp6-report.md 一致）

- 真实 500+ 篇人工盲标冻结 test、冻结真实 LLM baseline 预测未提供；真实数值 value targets 未提供。真实 gold 上 `acceptance_eligible` 仍不得宣称达标。
- 业务质量非劣阈值、canary 观察周期/放量比例、自动回滚阈值待负责人批准；未开启线上 rules/shadow 流量、未做真实 LLM/成本/延迟验证。
- 未触碰生产目录/容器/DB/`.env`，未提交/推送。

## 6. 是否触碰生产

否。仅 `E:\news-insight` 工作区离线代码、测试、文档与本地 `.local/wp6` 产物；未改 `E:\news`、生产目录/DB/`.env`。
