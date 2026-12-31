# WP7 实现报告：阶段缓存、输入规范化/预算、近重复提示与 embedding 复用

> 执行时间：2026-12-31（Asia/Shanghai）  
> 仓库：`E:\news-insight`；共享任务：`task-45`（tree-beec32e3d5753222）  
> 约束遵守：未执行 git commit/push/stash/reset/clean；未改 `E:\news`、生产 `E:\newsdocker\v3`、生产 DB、`.env`；未调用真实 LLM/embedding/生产流量；未新增外部依赖。
> 说明：实现初期有一次误把新文件写到了 `E:\news\app\input_budget.py`，已立即删除该误写文件（未触碰其他 `E:\news` 文件，净改动为零）。WP5 的 `app/extraction.py` / `app/extractors/router.py` 中曾临时加入预算接线，按 lead 要求已撤回；extract 预算改由 `pipeline`/`stage_executors` 在调用 WP5 抽取器前准备。

## 1. 开始状态与改动文件

- 开始 HEAD：`2a4c55c`（工作区已有其他 WP 的未提交改动，均保留）。
- 新增：
  - `app/stage_cache.py`：持久化版本化阶段缓存（键/校验/TTL/容量/LRU/按文章撤销/隐私清理/指标事件）。
  - `app/input_budget.py`：确定性 HTML/纯文本规范化、阶段字符/token 预算、可回溯分段选摘。
  - `app/query_cache.py`：per-runtime query embedding 短 TTL/LRU 缓存与 single-flight。
  - `app/similarity.py`：严格 WP3 hash 复用 + simhash64/minhash 近重复提示（只写提示，不合并）。
  - `tools/wp7_cache_report.py`：只读默认的缓存命中率/延迟/空间/失效原因/embedding 签名报表 CLI。
  - `tests/test_wp7_cache.py`（9）、`tests/test_wp7_input_budget.py`（7）、`tests/test_wp7_embeddings.py`（5）、`tests/tools/test_wp7_cache_report.py`（1），共 22 个新增用例。
  - `docs/implementation-reports/wp7-report.md`（本文件）。
- 修改（均为最小增量，保留并行 WP 改动）：
  - `app/settings.py`：新增 WP7 配置字段与安全默认/校验（不提高并发、不缩小已有正文上限）。
  - `app/db.py`：additive schema（阶段缓存三表、近重复提示表、`article_embeddings` 三签名列）、embedding 签名复用函数、`prune_old_data` 文章级联清理缓存/提示。
  - `app/stage_queue.py`：`complete_stage` 同事务写缓存（新增可选 `cache_entry`），embedding 保存签名。
  - `app/stage_worker.py`：WP4 worker 命中缓存零执行/零 provider、miss 后写入缓存；embedding 阶段读已有向量复用。
  - `app/stage_executors.py`：embedding 复用签名/零调用；tags/extract 阶段输入预算准备。
  - `app/tagging.py` / `app/relevance.py` / `app/valuation.py`：按阶段预算准备输入（默认 legacy 保持原行为）。
  - `app/pipeline.py`：extract 阶段输入预算准备（默认 legacy 无行为变化）。
  - `app/backfill_embeddings.py`：embedding 有效字符预算、签名写入与复用。
  - `app/search_semantic.py` + `app/main.py`：query embedding 缓存接线，不改响应字段/顺序；保持 WP8“候选 SQL 不取 body、入选再取”。
  - `app/ingest.py`：`stage_versions` 纳入模型/预算/规范化/embedding 预处理版本，与 WP3/WP4 stage 复用对齐。
  - `app/telemetry.py`：`collect_llm_stats` 追加 `stage_cache`（旧字段不变）。
  - `.env.example`、`docker-compose.yml`、`README.md`、`AGENTS.md`：WP7 配置与行为同步。

## 2. 行为与契约

### 2.1 持久阶段缓存

- 键：`sha256` over canonical JSON `(content_hash, hash_version, stage, stage_version, schema_version, prompt_version, model_version, config_hash)`，`v=wp7-stage-cache-v1`；schema/prompt/model/config 由阶段对应词表指纹、prompt 常量、配置指纹及模型名派生，与 WP3/WP4 `stage_key`/`stage_input_hash`/`stage_versions` 对齐。
- 只缓存 schema 校验通过的派生结果 + engine metadata（`result_json/result_hash/engine/model/degraded/fallback_reason/meta_json`）；不存 prompt/正文/密钥；meta 递归剥离 `body/body_html/raw_content/content/prompt/secret/api_key/token/...`；单条结果上限沿用 `STAGE_RESULT_MAX_BYTES`。
- 默认 `STAGE_CACHE_ENABLED=1`、TTL 7 天、`STAGE_CACHE_MAX_ENTRIES=10000`、`STAGE_CACHE_MAX_BYTES=64MiB`，过期 + LRU 淘汰；缓存损坏（坏 JSON/哈希不匹配/schema 不合法）自动删除并回退执行；写入失败/锁冲突仅记 fallback 指标，绝不阻断阶段结果。
- WP4 worker 命中：不调用 provider/embedding，阶段 engine=`cache`（stage 遥测 `cache_hit`），实测第二篇同内容文章 LLM 调用 0；miss 后由 `complete_stage` 与 `analysis_stage_results` 同事务幂等写入；`analysis_stage_runs` 现有 WP3/WP4 复用逻辑不变。
- 文章关联 `stage_cache_articles`：`delete_article_cache`（共享条目只解除关联、独占条目删除）、`purge_stage_cache`（隐私删除，含共享条目）、`prune_old_data` 保留期级联清理关联/缓存/近重复提示。
- 指标事件 `stage_cache_events` 仅存事件/原因/阶段/短 key/耗时/大小，不含 query/正文/密钥；支持命中率、命中延迟 P50/P95、淘汰/过期/损坏/失效原因统计。

### 2.2 HTML 规范化与阶段输入预算

- `STAGE_INPUT_NORMALIZE_MODE=off`（默认，不改写输入）；可选 `text|html|auto`：HTMLParser 确定性去除 script/style/nav/header/footer/aside/form 等及 class/id 噪声、重复 footer 与版权/分享行，保留标题/正文段落；纯文本规范化只清行尾/重复非短行/明显 boilerplate，**不改写已落库 `content`/`raw_content`/`body_html`**。
- 阶段预算默认继承现有上限：tag/classify=`TAG_BODY_CHARS`(1200)、relevance=`RELEVANCE_BODY_CHARS`(4000)、extract=`EXTRACT_BODY_CHARS`(6000)、value=`VALUE_BODY_CHARS`(4000)、embedding=`EMBED_MAX_CHARS`(500)；`STAGE_BUDGET_*_{CHARS,TOKENS}=0` 表示继承，仅显式配置才覆盖（不缩小默认上限）；token 预算独立于字符预算（2 chars/token 估算），两者同时生效。
- `STAGE_INPUT_BUDGET_MODE=legacy`（默认保守）完全复现旧 `body[:limit]`；`segmented` 为显式开关：短文本逐字节等价旧行为，超预算长文按 `[段i/N 原文start-end]` 可回溯标记选摘（首段+尾段+关键词/日期/金额密集段，reading order 输出，span 对应原文；极小预算回退 legacy head slice 以免标记吃掉正文），`as_meta()` 只输出 span/hash 不含正文。
- 接入点：`tagging`（classify/tags）、`relevance`、`valuation`、`stage_executors`（tags/extract/embedding）、`pipeline`（extract）；extraction/router 内部契约与默认行为未改。

### 2.3 近重复提示

- 严格内容 hash 复用 `analysis_contract.compute_analysis_snapshot`（与 WP3/WP4 同一算法/哈希版本），不另造 hash。
- `similarity.simhash64` + `minhash_signature` 提供确定性近重复候选；`scan_near_duplicates`/`detect_for_article` 只 upsert `near_duplicate_hints` 提示/指标（含 `exact_match` 标记），**从不修改、合并、删除或隐藏 `analyzed_articles` 的不同公告**。

### 2.4 embedding 复用

- `article_embeddings` 增 `content_hash/hash_version/preprocess_version`（additive；旧行空签名兼容）；`save_embedding`/`missing_embedding_ids` 支持新参数。
- 复用判据：`model + text_hash + content_hash + hash_version + preprocess_version` 全匹配才跳过；内容/哈希版本/模型/预处理/有效 embed 字符预算变化均触发重算；`backfill_embeddings`、`embed_missing`、WP4 `_stage_embedding` 均已接入（匹配时 runtime 调用 0）。
- query embedding 缓存（`app/query_cache.py`）：键含 embedding_model、runtime embed_model、预处理版本、规范化 query hash（NFKC+空白折叠），按 runtime weakref 隔离；默认 TTL 300s/容量 256 LRU；同一 key 并发 single-flight 只计算一次，等待者按一致顺序拿到同一向量；失败不缓存可重试；损坏缓存重算；`search_semantic` 已接入且不向响应增加字段，WP8 语义候选 SQL/结果等价测试保持通过。

### 2.5 配置

新增环境变量（全部在 `.env.example`/`docker-compose.yml` 透传，默认安全）：
`STAGE_CACHE_ENABLED=1`、`STAGE_CACHE_TTL_SECONDS=604800`、`STAGE_CACHE_MAX_ENTRIES=10000`、`STAGE_CACHE_MAX_BYTES=67108864`、`STAGE_CACHE_STATS_ENABLED=1`、`STAGE_CACHE_EVENT_RETENTION_DAYS=30`；`QUERY_EMBED_CACHE_ENABLED=1`、`QUERY_EMBED_CACHE_TTL_SECONDS=300`、`QUERY_EMBED_CACHE_MAX_ENTRIES=256`、`QUERY_EMBED_PREPROCESS_VERSION=wp7-query-v1`；`EMBEDDING_PREPROCESS_VERSION=article-embed-v1`；`STAGE_INPUT_BUDGET_MODE=legacy`、`STAGE_INPUT_NORMALIZE_MODE=off`、`STAGE_BUDGET_{TAG,RELEVANCE,EXTRACT,VALUE,EMBEDDING}_{CHARS,TOKENS}=0`；`NEAR_DUPLICATE_HINTS_ENABLED=1`、`NEAR_DUPLICATE_SIMHASH_THRESHOLD=8`。非法/越界值按现有 `_env_choice/_env_int_valid` 风格回退默认并 warning；别名 `INPUT_BUDGET_MODE` 等也接受。

## 3. 迁移与兼容

- 迁移 additive、幂等：`SCHEMA_SQL` 建新表，`_POST_MIGRATION_SQL` 建新索引，`_TABLE_ADDED_COLUMNS` 为 `article_embeddings` 补三列；不改 `user_version`（仍为检索归一版本 2）。
- 只读库：完整 schema 启动正常；缺新表/列/索引启动即抛清晰 `RuntimeError`（含名称）。可写旧库自动补列/建表/建索引。
- 保留 WP8 候选去 body/入选再取、WP5 路由/适配器、WP4 lease/重试/投影、WP3 ingest/复用全部既有测试；未改 WP5 extraction/extractors 文件。

## 4. 测试与门禁（真实执行结果）

环境：宿主机 `.venv/Scripts/python.exe`；Python 进程内清除所有名称含 `proxy` 的环境变量（避免本机 `NO_PROXY` 触发 httpx InvalidURL）。

| 门禁 | 命令（摘要） | 结果 |
| --- | --- | --- |
| 全量 pytest | 清 `*proxy*` 后 `pytest.main(['-q'])` | **804 passed in 131.13s**（既有 782 + 新增 22；全绿） |
| 新增定向 | 4 个 WP7 测试文件 + `test_industries` 兼容用例 | **23 passed**（22 新增 + 兼容用例） |
| ruff | `ruff check app tests tools` | **All checks passed!**（exit 0） |
| mypy | `mypy app tools` | **Success: no issues found in 66 source files**（exit 0） |
| YAML lint | `python tools/yaml_lint.py` | all 2 YAML files parsed（exit 0） |

新增用例覆盖：键七要素+hash_version 任一变化失效；prompt/schema/config/model/content 变化（单测+worker 集成）；TTL 过期、容量 LRU 淘汰、损坏 JSON/哈希回退、缓存写入异常回退；schema 不合法不缓存；幂等写入与命中计数；按文章撤销/共享保留/独占总删除/隐私 purge/prune 级联；缓存表不含 prompt/正文/密钥；HTML 噪声/重复 footer/畸形/空/bytes；长度边界/极小预算/legacy 逐字节兼容/分段 span 可回溯与首尾关键事实保留；LLM prompt 分段/legacy 兼容；近重复 exact/near/阈值/不合并（行级快照比对）；文章 embedding 签名复用/内容/模型/预处理变更重算；WP4 embedding 零调用复用；query 缓存 TTL/容量/模型/预处理/损坏/失败重试/并发 single-flight/结果顺序等价；报表明细与只读 CLI。

## 5. 观测与数据说明

- `tools/wp7_cache_report.py` 输出：window、stage_cache entries（total/active/expired/size/avg/max/hits/by_stage）、events（hit_rate/by_event/by_reason/hit_latency_ms mean/p50/p95/max/invalidation_reasons/corrupt/schema_invalid/fallback/evicted/expired）、storage（stage_cache_bytes/db page/bytes）、query_embedding（进程内统计）、embeddings（覆盖/模型/签名覆盖/reuse_ready）、near_duplicates（hint 统计；可选 `--near-duplicate-scan` 才写提示）。`collect_llm_stats` 旧字段不变，追加 `stage_cache`。
- 本任务不触真实 LLM/生产流量，因此**未声称生产命中率/成本降幅/输出质量对比**；仅有隔离单测/集成测试的零调用与延迟证据。真实 provider token usage 对比、线上缓存命中率与质量非劣验证需后续在隔离/批准的灰度环境测量。

## 6. 回滚开关与已知边界/未完成项

- 回滚：`STAGE_CACHE_ENABLED=0`（关闭阶段缓存回旧执行路径）；`QUERY_EMBED_CACHE_ENABLED=0`（query 缓存直通）；`STAGE_INPUT_BUDGET_MODE=legacy`（默认，旧截断）；`STAGE_INPUT_NORMALIZE_MODE=off`（默认不改写）；近重复提示仅指标，不参与业务裁决。新增表/列 additive，关闭开关即可不写/不读（旧代码可继续打开库；schema 无破坏性修改）。
- 未完成/需决策：
  1. 真实 LLM provider usage / 线上质量与成本对比、500 篇 blind 质量回归需业务批准后在隔离环境跑；本包未触真实模型/生产。
  2. query embedding 缓存为进程内 per-runtime（单 uvicorn worker 各自一份；默认 8 worker 不跨进程共享，命中率按进程；共享缓存若需要可后续评估外部/DB 方案）。
  3. 输入规范化默认 `off`、分段预算默认 `legacy`（为兼容既有 757+ 测试与生产语义保守选择）；开启 `STAGE_INPUT_BUDGET_MODE=segmented` / `STAGE_INPUT_NORMALIZE_MODE=auto` 需质量回归确认。
  4. colocated 其他 WP 并行改动（WP5 extraction/extractors、WP8 search/db 等）原样保留；最终集成 diff 归属需 lead 统一复核。
