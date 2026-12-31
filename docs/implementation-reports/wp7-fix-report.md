# WP7 审查修复报告（task-50）

> 执行时间：2026-12-31（Asia/Shanghai）  
> 仓库：`E:\news-insight`；共享任务：`task-50`（基于 `E:\news\docs\implementation-reports\wp7-review.md` 的 M1–M4 与 Should 项）  
> 约束遵守：未执行 git commit/push/stash/reset/clean；未改 `E:\news`、生产 `E:\newsdocker\v3`、生产 DB、`.env`；未触真实 LLM/embedding/生产流量；未新增外部依赖；未修改 WP5 的 `app/extraction.py` / `app/extractors/router.py`。

## 1. Must-fix 修复

### M1 默认 legacy 不再预截断抽取规则输入
- 新增 `input_budget.body_for_extract()`：
  - `legacy` + `normalize_mode=off` + 无显式 extract 预算覆盖：返回**完整原始正文**，`pipeline._analyze_one` 与 `stage_executors._stage_extract` 直接把完整 body 交给 WP5 `extract_article`；规则/本地字段抽取看到全部文本，LLM prompt 仍由 WP5 router 按 `EXTRACT_BODY_CHARS` 内部截断（旧行为）。
  - 显式 `STAGE_INPUT_NORMALIZE_MODE=text|html|auto`：先规范化全文（规则也看到规范化后的全文）；LLM 内部仍按旧上限截断。
  - 显式 `STAGE_INPUT_BUDGET_MODE=segmented` 或显式 extract chars/tokens 覆盖：才应用 `body_for_stage`/`effective_stage_chars` 预算；分段选摘保留尾段（截止/联系方式/金额），规则仍可抽到必要字段。
- 测试：`test_wp7_input_budget.py::test_extraction_default_legacy_keeps_full_body_for_rules` 用 >6000 字（7052 字符）合成公告验证 legacy 默认与 `segmented` 均能抽出 `deadline/contact/funding_amount`；`body_for_extract(legacy)` 返回全文。

### M2 embedding token 预算真正接入
- `effective_embed_chars(settings)` 改为 `stage_budget('embedding')['effective_chars']`（`min(chars, tokens*2)`，无显式 token 时继承原 `EMBED_MAX_CHARS`）；`ingest.stage_versions`、`backfill_embeddings`、`missing_embedding_ids` 调用、`_stage_embedding` 全部共用同一函数。
- `STAGE_BUDGET_EMBEDDING_TOKENS=50` 时声明 effective=100，实际送入 runtime 的正文截断为 100 字（标题+换行按既有 `article_embed_text` 语义附加），`text_hash`/签名随预算变化触发重算。
- 测试：`test_wp7_input_budget.py::test_embedding_token_budget_is_applied_to_actual_runtime_input`、`test_wp7_embeddings.py::test_backfill_embedding_token_budget_truncates_and_invalidates`。

### M3 `STAGE_INPUT_NORMALIZE_MODE` 独立于预算模式生效
- 重构 `prepare_stage_input`：先按 `STAGE_INPUT_NORMALIZE_MODE`（`off` 默认）计算规范化文本，再走 legacy/极小预算截断或 segmented 分段；`legacy + text/html/auto` 下 `normalized=True`、boilerplate 被去除；`legacy + off` 仍逐字节 `body[:limit]` 且 `normalized=False`。
- `body_for_extract` 同样在 legacy 下支持规范化全文。
- 测试：`test_wp7_input_budget.py::test_normalize_mode_is_independent_of_legacy_budget` 覆盖 legacy×off/text/html/auto 与 segmented×text 组合及默认逐字节兼容。

### M4 降级/规则兜底结果不再缓存，provider 恢复必须重试
- 新增 `stage_cache.is_cacheable_execution(stage, engine, degraded)`：仅 `normalize`（确定性）或 LLM 阶段 `engine='llm' && degraded=False` 可缓存；`rules/deterministic/local/cache/none`、任何 `degraded=True` 均拒绝。
- `store_stage_cache` 在入口做 cacheable 检查并记 `skip` 事件；`lookup_stage_cache` 遇到旧库遗留降级/非主引擎行会删除并记 `invalidate` 后按 miss 回退执行；worker 缓存命中时 `engine='cache'`、stage 遥测 `cache_hit=1/status=success`、`degraded=0`、不写 fallback_reason（不再把缓存命中伪装成降级）。
- 测试：`test_wp7_cache.py::test_degraded_fallback_results_are_not_cached_and_provider_recovery_retries`（首次 provider 故障降级不缓存 → 恢复后同内容新文章调用 5 个 LLM 阶段 → 第三次同内容零调用且 stage engine=cache/degraded=0、llm_stage_events cache_hit=1）；`test_store_and_lookup_reject_degraded_cache_rows`。

## 2. Should 项处理

- **S1 TTL=0 语义**：统一为“禁用缓存/立即不持久化”（绝不永不过期）。`store_stage_cache` 在 TTL<=0 时记 `skip/ttl_disabled` 返回 False；query cache 在 TTL=0 时不落条目；settings 注释/.env/README 已明确。测试：`test_ttl_zero_disables_cache_never_eternal`、`test_query_cache_zero_ttl_disables_caching_never_forever`。
- **S2 query 缓存开/关预处理一致**：缓存键仍含模型/预处理版本/规范化 query hash；实际送入 runtime 的 query 保持原始文本（与旧实现、关闭缓存路径一致），全角空白等 query 在开/关缓存下顺序一致。测试：`test_query_cache_on_off_keep_fullwidth_query_order_consistent`。
- **S3 近重复 exact_match/空文本/配置/list_title**：`detect_for_article` 读取/接收当前与候选 `content_hash`、填充 `article_content_hash/candidate_content_hash`（upsert 同步更新）；`exact_match` 正确；空/纯空白无 shingle 文本不产生假配对；`strict_content_hash` 增加 `list_title` 与 WP3 snapshot 对齐；`detect_with_settings` 尊重 enabled/threshold。测试：`test_similarity_exact_match_empty_text_config_and_list_title_hash`。
- **S4 配置/维护接线**：`NEAR_DUPLICATE_HINTS_ENABLED`/`NEAR_DUPLICATE_SIMHASH_THRESHOLD` 接入 `pipeline.analyze_batch` 与 WP4 `StageWorkerPool._project_generation`（仅提示，不合并）；`stage_cache.prune_stage_cache` 接入 `app/prune.py` 与 worker `run_once` 末尾，按 `STAGE_CACHE_EVENT_RETENTION_DAYS` 清理事件、过期缓存。测试：`test_prune_stage_cache_evicts_expired_and_bounds_event_table` 及 prune 接线断言。
- **S5 pipeline other 兜底预算 + 严格 hash**：pipeline `other` 规则打标分支改用 `input_budget.body_for_stage`/`effective_stage_chars`，与 WP4 路径一致；`strict_content_hash` 支持 `list_title`（见 S3）。
- **S6 报表口径/只读连接/dry-run 计数**：`_embedding_stats` 按当前模型/有效 embed 字符/预处理版本与 `db.embedding_reusable` 计算真实 `reuse_ready/stale`（无 settings 时用 env 提示或行模型，不把仅 preprocess_version 非空当 ready）；`_readonly_connect` 改用 `Path.as_uri()` 正确转义空格/特殊字符；`prune_old_data` dry-run 的 `stage_cache` 计数改为仅统计独占（将被删除）条目，不再高估共享条目。测试：`test_collect_cache_report_and_rendering`（匹配=reuse_ready 1 -> 预处理版本变更后 0/stale 1；带空格路径只读连接）、`test_prune_old_data_cascades_article_cache_and_hints`。
- **S7 namespace 入键/清理**：`build_stage_cache_key` 与 `build_cache_key_for_stage` 的 canonical payload 加入 `namespace`；namespace purge 先解除本 namespace 关联，保留仍有其他 namespace 关联的缓存行，不遗留悬挂 `stage_cache_articles`。测试：键变异增加 namespace、`test_namespace_is_part_of_cache_key_and_namespace_purge_has_no_dangling_links`。
- **S8 测试质量**：新增真实 SQLite 写失败回退测试（BEFORE INSERT 触发器 `RAISE(ABORT,'cache full')`，worker 7 阶段仍成功并记 fallback 事件）；补充 TTL0/token/legacy×normalize/degraded 恢复/cache on-off/`detect_for_article` exact/空文本/prune 事件/报表 reuse 等；WP7 测试由 22 增至 35。

## 3. 改动文件（本轮）

- `app/input_budget.py`：`body_for_extract`、`effective_stage_chars`、`has_explicit_stage_budget`、`effective_embed_chars` token 生效、normalize 与 legacy 顺序、Tiny budget 回退保留规范化。
- `app/stage_cache.py`：namespace 入键、`is_cacheable_execution`、store/lookup 降级拒绝与 TTL0 禁用、namespace purge 修复。
- `app/query_cache.py`：TTL0 禁用、真实 query 输入与缓存键规范化分离。
- `app/similarity.py`：`list_title`、empty shingle 过滤、detect exact/hash 填充、`detect_with_settings`。
- `app/stage_worker.py`：cache hit/store 语义（M4）、skip 指标、投影近重复提示、run_once 维护。
- `app/pipeline.py`：M1 extract 完整正文、S5 other 标签预算、近重复提示 hook、import analysis_contract。
- `app/prune.py`：调用 `stage_cache.prune_stage_cache`。
- `app/db.py`：prune dry-run 共享缓存计数修正。
- `tools/wp7_cache_report.py`：`reuse_ready/stale` 口径、无 settings 兼容、`as_uri` 只读连接。
- `app/settings.py`：TTL0/normalize/embedding token/近重复配置注释语义。
- 测试：`tests/test_wp7_cache.py`（16）、`tests/test_wp7_input_budget.py`（10）、`tests/test_wp7_embeddings.py`（8）、`tests/tools/test_wp7_cache_report.py`（1），合计 35。
- 文档：`.env.example`、`README.md`、`AGENTS.md`、本报告。

## 4. 门禁结果（实际执行）

环境：宿主机 `.venv/Scripts/python.exe`，Python 进程内清除所有名称含 `proxy` 的环境变量。

| 门禁 | 命令（摘要） | 结果 |
| --- | --- | --- |
| 全量 pytest（修复中） | 清 `*proxy*` 后 `pytest.main(['-q'])` | **817 passed in 141.14s**（804 + 新增 13；全绿） |
| 全量 pytest（最终复跑） | 最终代码 + 并行 wp10-audit 新增测试后再次清代理变量运行 `pytest.main(['-q'])` | **822 passed, 9 xfailed in 146.99s**（9 xfail 来自并行审计测试；WP7 35 例全部 passed） |
| ruff | `ruff check app tests tools` | **All checks passed!**（exit 0） |
| mypy | `mypy app tools` | **Success: no issues found in 66 source files**（exit 0） |
| YAML lint | `python tools/yaml_lint.py` | all 2 YAML files parsed（exit 0） |
| WP7 定向 | 4 个 WP7 测试文件 | **35 passed** |
| 回归子集 | industries/pipeline/extraction/wp3/wp4/wp8/jobs_prune | **219 passed** |

## 5. 未完成/残余说明

- 未触真实 LLM/embedding/生产，故仍未测真实 provider usage/cost/质量非劣、线上命中率；需批准后在隔离/灰度环境验证。
- query embedding 报表的 `query_embedding` 字段是进程内快照，离线 CLI 进程默认为空（工具输出保留该字段并在报表语义中说明为进程内统计）；stage cache/embedding 复用统计为 DB 持久口径。
- 抽取 LLM prompt 在显式预算覆盖时通过 dataclass replace 同步 `extract_body_chars`（不改 WP5 文件）；默认 legacy 下 LLM 内部旧截断保持不变。
- `STAGE_CACHE_EVENT_RETENTION_DAYS=0` 仍表示不自动清理事件（文档已说明）；默认 30 天有界。

## 6. 补充审查修复（task-52 / wp7-review-addendum.md）

- **M1r 显式 extract 预算在 legacy 下保留尾段**：`body_for_extract` 将 `has_explicit_stage_budget('extract')`（显式 `STAGE_BUDGET_EXTRACT_CHARS`/`TOKENS`）与 `segmented` 同路径处理：调用 `prepare_stage_input(..., mode='segmented')` 做可回溯分段选摘，不再 `normalized[:limit]` 头截断；默认 legacy 未配置 extract 预算仍返回完整正文（规则看全文、LLM prompt 内部旧截断不变）；显式预算 2000 chars / 500 tokens 时 7052 字公告均带分段标记、保留尾段并抽出 `deadline/deadline_raw/contact/funding_amount`。测试：`test_extraction_default_legacy_keeps_full_body_for_rules` 新增 legacy+chars/tokens 回归。
- **S1r TTL=0 读取存量也不命中**：`lookup_stage_cache` 在 `settings.stage_cache_ttl_seconds<=0` 时直接返回 `None`（记 `skip/ttl_disabled`，不返回存量未过期行）；query cache `get_or_compute` 在 `ttl_seconds<=0` 时清空条目并每次重新计算（不读存量）。测试：`test_ttl_zero_disables_cache_never_eternal` 增加存量行读取 miss；`test_query_cache_ttl0_bypasses_existing_unexpired_entries`。
- **S2r 规范化 key 与嵌入文本一致**：`query_embedding_cache_key` 加入 `embed_text_hash`（实际送入 embedder 的文本 hash）；`get_or_compute` 支持 `key_embed_text`，`embed_query_vector` 传原始 `raw_query`，同一 key 必对应同一嵌入文本，空白/全角变体不共享 key、各自按原始文本嵌入，开/关缓存与旧实现顺序稳定。测试：`test_whitespace_variant_queries_have_distinct_keys_and_stable_results`。
- **S6r 离线报表读取 embedding 预算环境变量**：无 settings 的离线 `wp7_cache_report` 现在解析 `STAGE_BUDGET_EMBEDDING_CHARS/TOKENS`（及别名 `EMBEDDING_INPUT_BUDGET_*`、`EMBED_MAX_CHARS`）并用同一 `effective_embed_chars` 计算 `expected_max_chars/reuse_ready/stale`。测试：`test_offline_report_reads_embedding_budget_env`。
- **门禁（task-52 最终）**：全量 pytest 清 `*proxy*` 后 **825 passed, 9 xfailed in 141.03s**（9 xfail 来自 WP10 安全测试，WP7 38 例全部 passed）；WP7 定向 **38 passed**；ruff All checks passed；mypy 66 files 通过；yaml lint 2 文件通过。
