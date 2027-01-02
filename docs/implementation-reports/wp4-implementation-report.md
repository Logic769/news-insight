# WP4 实现报告：可恢复阶段队列、lease 与有限重试

- 任务：Timeline `tree-beec32e3d5753222` / shared task `task-29`（WP4 实现）
- 仓库：`E:\news-insight`；开始 HEAD `2a4c55c` + 既有未提交 WP1/WP2/WP3 工作区（保留全部既有改动，未 commit/push/stash/reset/clean）
- 依据：`E:\news\docs\superpowers\plans\2026-12-30-llm-cost-system-optimization.md` WP4/§6、`E:\news\docs\implementation-reports\wp4-queue-design.md`、`E:\news-insight\docs\implementation-reports\wp3-insight-{report,fix-report}.md`、`wp2-fix-report.md`；实现前按当前代码核对 WP3 已落地的 schema/ingest/投影钩子
- **后续审查修复**：独立审查（`E:\news\docs\implementation-reports\wp4-review.md`）的 M1/M2 与 Should 修复见 `wp4-fix-report.md`；本报告所述阶段遥测/批量租约/run 收敛已经该修复更新，最终测试数与门禁以修复报告为准。
- 约束：未修改 `E:\news`、生产 `E:\newsdocker\v3`、生产 DB 或 `.env`；未触真实付费 LLM/真实站点/生产流量；未新增外部依赖；所有测试使用临时目录/临时 SQLite + fake LLM/runtime，无真实网络调用

## 1. 对设计草案的必要调整（基于当前代码）

1. **不重复建表/列**：WP3 已在 `analysis_stage_runs` 上建好 `created_at/queued_at/retry_count/provider_attempts/budget_deferrals/lease_epoch/retry_after_at/reuse_of/degraded/fallback_reason/duration_ms` 与 claim/run_status/generation 索引，`analysis_stage_results` 已有 `result_hash/updated_at`，`analysis_article_inputs` 已存在；WP4 直接复用，没有重复表或重复列。
2. **新增 `analysis_runs` + 扩 `analysis_jobs`**：按设计新增运行/作业账本 `analysis_runs`；`analysis_jobs` additive 补 `analysis_run_id/heartbeat_at/retry_after_at/error_category/partial/degraded/progress_json` 及索引。`PRAGMA user_version=2`（检索归一版本）语义未动。
3. **`analysis_run_id` 语义对齐**：WP3 原先把该列指向旧 `runs.id`；WP4 让 `ingest._ensure_run` 同时写旧 `runs` 与 `analysis_runs`（`legacy_run_id` 反向关联），并把 `analysis_stage_runs/ingest_events.analysis_run_id` 统一到 `analysis_runs.id`，从而 worker 能按 run 聚合。旧 `runs` 行、`/v1/runs` 形状与 WP3 测试保持兼容（全部通过）。
4. **normalize/embedding 结果最小化**：`analysis_stage_results` 只保存派生输出；normalize 只存 title/body hash、长度、来源与时间，不保存正文/title 明文；embedding 结果只存 `{model,dim,text_hash}`，向量写既有 `article_embeddings`。
5. **旧 `/v1/jobs` 不强行改为阶段执行**：任务要求 jobs API 兼容；旧 `analyze_batch` 继续走 legacy 批处理（未改变现有分析与并发默认），`STAGE_QUEUE_MODE != off` 时 JobManager 为 job 建关联 `analysis_runs` 账本并更新状态/心跳/错误类别/retry_after，零阶段 run 的 `progress` 为 null；`progress/attempts` 聚合在有阶段 run 时生效。旧 job 的完整阶段化执行适配未做，列入未完成项。
6. **瞬时 LLM 失败不被业务规则降级吞掉**：现有 tagging/relevance/extraction/valuation 在 `LLMError` 后规则降级；stage executor 在业务函数返回后检查 `StageState.last_status`（由 LLMClient `record_attempt` 写入）：429/超时/网络/5xx/schema/4xx 提升为阶段级重试/不可重试失败；预算/熔断通过 `LLMPauseError` 传播为延迟；kill switch/无 key/demo 则保留显式规则降级（`degraded=1`、真实 engine、fallback_reason），不伪装 LLM 成功。

## 2. 修改/新增文件

新增：
- `app/stage_queue.py`：claim（依赖就绪检查、`BEGIN IMMEDIATE`、lease_epoch/attempt）、heartbeat、fenced complete（先条件 UPDATE 再写结果/embedding，同事务）、fail（重试/延迟/不可重试分类、指数退避+jitter+Retry-After、失败级联）、release_on_shutdown、reap_expired、run/queue 聚合、prior result 解析；全部短事务、可注入 now/rng。
- `app/stage_executors.py`：`normalize/classify/relevance/tags/extract/value/embedding` 真实阶段执行，复用现有业务函数与 WP2 LLMClient/telemetry；`StageExecutionError`/`StageExecutionResult`/`ArticleInput`。
- `app/stage_worker.py`：`StageWorkerPool`（worker 线程、心跳线程、reaper 线程、claim/执行/持久化、优雅停机、启动/周期 reaper 与已完成 generation 投影补偿）、`worker_status()`、`python -m app stage-worker --once|--loop|--status` CLI。
- `app/concurrency.py`：进程内按 bucket/key/limit 共享信号量；LLM per-provider/per-model、NewsClient per-source 共用。
- `tests/test_wp4_stage_queue.py`：32 项 WP4 测试。
- `docs/implementation-reports/wp4-implementation-report.md`（本报告）。

修改（additive/最小改动）：
- `app/db.py`：`SCHEMA_SQL` 增 `analysis_runs`、扩 `analysis_jobs`；`_TABLE_ADDED_COLUMNS["analysis_jobs"]`；`_POST_MIGRATION_SQL` 增 4 条索引；`_enrich_job`/`get_analysis_job`/`list_analysis_jobs`/`find_active_job` 输出兼容字段与聚合；`update_analysis_job` 增可选新字段；新增 `create_analysis_run/get_analysis_run/update_analysis_run/list_analysis_runs`、`_now_utc`。
- `app/ingest.py`：`_ensure_run` 写 `runs` + `analysis_runs`（`legacy_run_id`）；批次末尾对涉及 run 刷新聚合状态。
- `app/settings.py`：新增 WP4 全部配置项与 `_env_choice/_env_int_valid/_env_float_valid`（非法/越界回退默认并告警，不再静默 clamp）、`normalize_stage_settings()` 跨字段校验；`LLM_MAX_CONCURRENCY` 改为回退默认；新增 `LLM_MODEL_MAX_CONCURRENCY`、`NEWS_SOURCE_MAX_CONCURRENCY`。
- `app/concurrency.py` 接入 `app/llm.py`（provider/model 信号量、`LLMError.retry_after` 传播、`record_attempt` 传 retry_after）与 `app/news_client.py`（per-source 抓取信号量）。
- `app/telemetry.py`：`StageState` 增 `last_http_status/retry_after`；`record_attempt` 记录 retry_after；新增 `note_stage_status`；`_attach_queue_stats` 保留旧 `queue` 并按 `STAGE_QUEUE_STATS_ENABLED` 追加 `stage_queue`。
- `app/jobs.py`：`STAGE_QUEUE_MODE != off` 时给 job 建关联 run 并维护 run/job 的 heartbeat/error_category/retry_after/partial；成功/失败/预算熔断暂停同步账本；旧 `analyze_batch` 与单进程执行路径不变。
- `app/main.py`：lifespan 在 `STAGE_QUEUE_MODE=worker` 时启动/停止 `StageWorkerPool`；`/v1/jobs` 传递 `stage_max_attempts` 给聚合。
- `app/__main__.py`：`python -m app stage-worker`（别名 `worker`）委派入口。
- `docker-compose.yml`：透传 WP4 新变量（默认安全值），增加 `stop_grace_period: 30s` 配合默认 20s 停机等待。
- `.env.example`：补充 WP4 全部变量与默认值/说明。
- `README.md`、`AGENTS.md`：WP4 表结构/开关/CLI/重试语义/jobs 与 stats 兼容/边界最小同步。

## 3. 行为与契约变化

### 3.1 迁移/兼容
- 新表/新列/索引全部 additive；重复 `init_db()` 幂等；`PRAGMA user_version` 仍为 `2`。旧库（WP3 及更早）启动时补 `analysis_runs`/`analysis_jobs` 列与索引，旧行 `analysis_run_id=NULL` 等默认值可用。
- 只读库缺 `analysis_runs` 或 `analysis_jobs` 新列时启动报含表/列名的 `RuntimeError`（`_missing_schema` 自动覆盖）。
- 新增表/列不改变旧 `analysis_stage_runs` 唯一约束、旧 `runs`/`analysis_jobs` 写入路径。

### 3.2 claim → execute → result → reaper → projection
- claim：事务内筛选 `status IN (queued,retryable)`、next_attempt_at/lease_until 到期，按同 generation/analysis_version 依赖判断（normalize/classify/embedding 无依赖；relevance/tags←classify；extract←classify+tags；value←classify+tags+extract；`skipped+superseded` 不算满足），条件 UPDATE 写 `lease_owner/lease_until/heartbeat_at/lease_epoch+1/attempt+1`，rowcount 必须为 1；同步把 `analysis_runs` 置 running、heartbeat、attempts+1。
- 执行：每个阶段（含 `normalize/embedding` 与 `tags` 的 other 规则短路）在 `telemetry.run_scope` + `stage_scope` 内执行并写 `llm_stage_events`；分类/抽取/标签/相关性/价值分复用现有词表/schema/rubric/LLM 客户端；embedding 使用注入/runtime 并写向量到 `article_embeddings`；结果以 canonical JSON + `sha256:` result_hash 写入。
- fencing：`complete_stage` 先按 `stage_key + status=running + lease_owner + lease_epoch` 条件 UPDATE，rowcount!=1 立即回滚并返回 `lost_lease`，不写结果/不覆盖他人结果；成功才 upsert `analysis_stage_results`（及可选向量）并在同一事务聚合 run。
- 投影：阶段终态后调用 `ingest.on_generation_ready()`；worker 启动/每轮执行 `_project_completed` 补偿“阶段已完成但投影前崩溃”的 generation；重复投影幂等。
- 结果上限：超过 `STAGE_RESULT_MAX_BYTES` 的阶段按 `failed/input_invalid`（`result_too_large`）非重试失败，不落结果行。

### 3.3 错误分类/重试/降级
- 可重试：`rate_limit`(429)、`network`、`timeout`、`server_error`(5xx)、`internal`。退避 `min(MAX, BASE*2^(retry_count-1))`，±`STAGE_RETRY_JITTER`，有 Retry-After 取 `max(退避, min(retry_after, RETRY_AFTER_MAX))`；`retry_count+1`；达到 `STAGE_MAX_ATTEMPTS` 直接 failed。
- 不可重试：`schema_invalid`（含 LLM parse/schema 错误）、`input_invalid`、`auth_config`(401/403)、`invalid_request`、`result_too_large`，直接 failed 且不消耗重试额度。
- 延迟：`budget`/`circuit_open`/`kill_switch` 只增 `budget_deferrals`，`retry_count` 与 `provider_attempts` 不增，保持 retryable；达到 `STAGE_BUDGET_MAX_DEFERRALS` 后固定最大间隔不转 failed。`input_missing` 短退避不耗额度；`shutdown_released` 不耗额度。
- 降级：kill switch/无 key/demo/规则短路返回 `succeeded` 但 `degraded=1`、`engine` 记 `rules/deterministic/local/none`、`fallback_reason` 记真实原因（`kill_switch`/`llm_unavailable`/`demo_mode`/`other_rule_fallback`/`other_cap_short_circuit` 等），投影 `analysis_state=degraded`，不标 `llm`。
- 失败级联：某阶段 failed 时同 generation 的依赖阶段（传递闭包）条件更新为 `failed/dependency_failed`、`error_summary=dependency:<stage>`；`skipped` 不算失败。
- `provider_attempts` 累计阶段内 WP2 `record_attempt` 物理尝试数；预算/熔断拒绝不产生物理 attempt，因此为 0。

### 3.4 心跳/reaper/停机
- `heartbeat_stages` 续 `lease_until/heartbeat_at` 并刷新 `analysis_runs.heartbeat_at`；失租返回 lost。worker 心跳线程按 `STAGE_HEARTBEAT_SECONDS` 续租；busy 且临近过期时标记 lost，最终结果仍由 fencing 丢弃。
- `reap_expired` 回收 `status=running AND (lease_until IS NULL OR lease_until < now)`：`retry_count+1`，未达上限置 retryable/`lease_expired` 并设退避，达上限置 failed；级联依赖失败并聚合 run；不删除结果、不触碰 succeeded/skipped。启动时与 reaper 线程周期执行。
- 批量租约：worker 每次 claim 的整批行（含等待执行的同批行）立即登记 active 并纳入心跳续租；执行等待行前再次 touch+校验 owner/epoch，失租跳过不重复调用 provider；`run_once` 非常驻模式也启动临时心跳线程。停机：置 stop_event 停止 claim，在 `STAGE_SHUTDOWN_GRACE_SECONDS` 内等待在途阶段完成（正常 fenced 落库）；超时对**所有已领取未完成 handle（含等待行）**执行 `release_stage_on_shutdown`（retryable/`shutdown_released`、retry_count 不变、lease 清空、next_attempt_at=now），随后停止心跳/reaper 线程。异常 kill（不走清理）后重启由 reaper 恢复，只续未完成阶段。
- 运行账本收敛：旧 generation 阶段被 `_retire_old_stages` 置 `skipped/superseded` 时刷新受影响旧 run 为 `cancelled/error_category=superseded`（不计入完成）；reaper 收敛无 active 阶段的孤儿 run（无阶段无 job → aborted/abandoned；关联终态 legacy job → 同步 succeeded/failed）；`mark_stale_jobs_failed` 同步关联 run 为 failed/legacy_job_failed。`db_busy` 为不耗 retry/provider 额度的短退避重试。

### 3.5 并发与配置
- 有效并发分层：worker 线程 `STAGE_WORKER_CONCURRENCY`（默认 1）；provider `LLM_MAX_CONCURRENCY`（默认 100，跨 LLMClient 实例共享信号量）；per-model `LLM_MODEL_MAX_CONCURRENCY`（默认 0=继承，key=`base_url|model`）；per-source `NEWS_SOURCE_MAX_CONCURRENCY`（默认 2，与 `NEWS_DETAIL_CONCURRENCY` 取小）。所有信号量等待不持 DB 事务。
- 新增配置默认值保持安全且不提高现有默认并发；非法值/越界回退默认并 warning，不再静默 clamp。`normalize_stage_settings` 校验 heartbeat<lease/2、retry_max>=base、defer_max>=base、shutdown grace<=lease。
- 默认 `STAGE_QUEUE_MODE=off`：不启动 worker；显式 CLI 仍可运行。`worker` 模式在 API lifespan 启动/停机。

### 3.6 jobs API / stats
- `/v1/jobs` 旧字段与 4 状态保持；新增兼容字段（`analysis_run_id/run_uid/progress/attempts/retry_after_at/retry_after_seconds/partial/degraded/error_category/heartbeat_at`）；旧 job 无 run 返回 null/0/false 且不查阶段表；有 run 时聚合 progress/attempts（`by_stage`、`provider_attempts`、`budget_deferrals`、`by_category` 等）。不返回内部 `progress_json` 原串。
- `/health` 的 `llm_metrics` 与 `/v1/stats/llm` 保留旧 `queue`，追加 `stage_queue`（mode/counts/pending/by_stage/oldest_queued_wait_seconds/next_retry_at/active_leases/runs），无 article/job/trace/article_ref 高基数字段；`STAGE_QUEUE_STATS_ENABLED=0` 关闭附加。
- 错误输出继续走现有统一 envelope 与脱敏；worker 的 `error_summary` 经 `telemetry.redact_text`，测试断言异常消息中的标记/密钥形态不进入阶段/运行/结果/事件表。

## 4. 测试覆盖（`tests/test_wp4_stage_queue.py`，32 项）

- 迁移：旧库 additive 补 `analysis_runs`/`analysis_jobs` 列与索引、重复 init 幂等、`user_version` 不变、只读缺 schema 清晰报错。
- 闭环：现有 `POST /v1/ingest/articles` 入队的 7 阶段被 worker 执行并投影（API lifespan `worker` 模式与手动 pool 两种）；阶段结果/业务表/分析状态/向量/run 状态断言。
- 复用：仅 published_at 变化时只重跑 normalize/extract/value，classify/relevance/tags/embedding 复用（`engine=cache`、`reuse_of`），LLM 调用仅 2 次、embedding 0 次。
- claim 竞争：两线程同时 claim 无重复，依赖阶段不在前置成功前领取；lease/heartbeat/fencing：续租、失租后旧 worker 完成被拒、结果不被覆盖、reaper 上限后 failed 并级联依赖。
- 重试：429/5xx/network/timeout 分类映射；429 Retry-After 截断与优先；jitter 区间；达到 max attempts failed；schema invalid/client 401 不重试；结果超限非重试；budget/circuit 延迟不耗 retry/provider 额度、达上限保持 retryable；kill switch 零调用显式规则降级且 `analysis_state=degraded`；LLMClient `retry_after` 进入 StageState。
- 恢复：执行中 SystemExit 模拟强杀后旧 succeeded 阶段不重跑、只续未完成阶段，最终投影；优雅停机在途完成不释放；超时停机释放 `shutdown_released` 且晚到结果被 fencing 丢弃；心跳线程实际续租。
- API/配置：jobs 旧 job 字段与新增默认字段、关联 run 的 progress/attempts/retry_after 聚合；stats 旧 queue + stage_queue、禁用开关、无高基数字段；配置默认/非法回退/跨字段校验；per-model/per-source 并发上限；异常消息脱敏；CLI `--status/--once` 与 `python -m app stage-worker` 委派；compose/.env.example 变量同步。

## 5. 实际执行命令与结果（清大小写代理变量，`E:\news-insight\.venv\Scripts\python.exe`）

| 命令 | 实际结果 |
| --- | --- |
| `pytest tests/test_wp4_stage_queue.py -q` | **32 passed in 16.25s**（审查修复后扩展到 **42** 项，见 `wp4-fix-report.md`） |
| `pytest -q` | **679 passed in 122.16s**（审查修复后最终 **689 passed**，既有 647 + 42，见 `wp4-fix-report.md`） |
| `ruff check app tests tools` | **All checks passed!**（exit 0） |
| `mypy` | **Success: no issues found in 49 source files**（exit 0） |
| `python tools/yaml_lint.py` | **all 2 YAML files parsed**（exit 0） |

## 6. 安全、数据迁移与回滚

- 未触碰 `E:\news`、生产 `E:\newsdocker\v3`、生产 DB、真实 `.env`、容器或真实付费 LLM；无 git commit/push/stash/reset/clean；无新增依赖。
- 所有测试使用临时目录/临时 SQLite、fake LLM/runtime、本地 TestClient；无真实网络请求。
- 阶段结果/运行/事件表不含 prompt、原始正文、标题、密钥或 HTTP 头；测试覆盖脱敏与标题/正文标记不进入这些表。正文快照仍按 WP3 设计仅保存在 `analysis_article_inputs` 供阶段恢复（其保留期未纳入本次 prune，见未完成项）。
- 数据迁移窗口：先在 DB 备份副本上以可写方式启动一次完成 additive 迁移并校验；旧镜像可忽略新表/新列继续读旧字段（向前兼容）。回滚以代码回滚 + 保持 `STAGE_QUEUE_MODE=off` 为主；不删除新表/不覆盖活动 DB；若需彻底回退 schema，按备份副本恢复/forward-fix，不在本次自动执行。

## 7. 未完成项 / 剩余风险（如实）

1. **旧 job 阶段化执行适配未实现**：`/v1/jobs` 提交的 `analyze_batch` 仍走 legacy 批处理路径；`STAGE_QUEUE_MODE != off` 只建立并同步关联 `analysis_runs` 账本（零阶段 run，`progress=null`、attempts 为默认值）。`progress/attempts` 聚合对“有阶段 run”有效并已测试；若要将旧批量作业真正拆成阶段 worker 执行，需要后续适配文章拉取/快照入队与新 job-run 状态映射。
2. **新表清理/prune 未扩展**：`analysis_runs`、`analysis_stage_runs`、`analysis_stage_results`、`analysis_article_inputs`、`ingest_events` 未纳入 `prune_old_data`；`analysis_article_inputs` 含正文快照，保留期/删除策略仍需业务批准（WP3 已记录同一未决项）。
3. **embedding 阶段依赖本地模型**：测试用 FakeRuntime 验证；未在真实 fastembed/模型文件环境跑模型加载与向量质量验证。模型不可用时 embedding 阶段 `failed/input_invalid`，必需 6 阶段投影仍可完成，run 记 partial；embedding 的独立重试/预算策略未再接模型加载优化。
4. **分布式/时钟假设**：lease 使用 Python 生成 UTC 时间字符串，假设单机/时钟同步；多实例跨主机仅依赖 SQLite 文件锁无法成立（SQLite 单写者与共享卷假设）。`analysis_runs.lease_owner/lease_until` 列已建但阶段 lease 才是权威租约，run 聚合按阶段状态推导。
5. **真实故障注入范围**：429/5xx/超时/网络/schema/budget/circuit/kill switch/强杀/停机/心跳/SQLite busy 逻辑通过 fake 与受控测试验证；未做真实 provider 429/断网、生产规模 SQLite busy 压测或 5000+ 数据量性能测试。旧 job 长批次仅开始/结束写 heartbeat，没有独立 job 心跳线程（阶段 worker 有心跳线程）。
6. **新表/列保留策略**：`analysis_stage_runs` 结果与复用行需长期保留以支持阶段复用；若按 `RETENTION_DAYS` 删除必须同步处理 `analysis_stage_results`/`analysis_article_inputs` 与复用引用，本次未做以免破坏 WP3 复用语义。
7. **旧 job `partial/degraded` 语义**：legacy `analyze_batch` 成功但 `errors>0` 时 job 标 `partial=true`；`degraded` 仅由关联阶段聚合/显式规则降级反映，legacy 批处理的规则降级未折算到 job `degraded`（避免影响既有行为）；阶段队列 run 的 `degraded` 已由阶段行聚合。

## 8. 是否触碰生产

否。仅修改 `E:\news-insight` 工作区文件；未触碰 `E:\news`、`E:\newsdocker\v3`、生产 DB、生产 `.env`、容器或外部服务。
