# WP3 insight 侧实现报告

- 任务：Timeline `tree-beec32e3d5753222` / shared task `task-15`（WP3 insight 侧）
- **后续修订**：独立审查（`task-20`）发现的 M1–M4 / S1–S5 已在 `task-21` 修复，权威说明见 `wp3-insight-fix-report.md`；本报告中的 409/40903、旧复用计数与测试数已被该修复报告更新。
- 仓库：`E:\news-insight`；未 commit/push/stash/reset/clean；保留既有 WP1/WP2 未提交改动
- 依据：`E:\news\docs\superpowers\plans\2026-12-30-llm-cost-system-optimization.md` WP3/§2.2/§3/WP4；`wp3-contract-design.md` §3.2/§4.1/§4.3/§5/§6/§7/§8/§10.2/§10.3/§11；`wp4-queue-design.md` §3 DDL/§6/§10.2；crawler 侧只读参考 `E:\news\outbox.py`、`analysis_contract.py`
- 约束遵守：未修改 `E:\news`、生产 `E:\newsdocker\v3`、生产 DB、`.env`；未调用真实付费 LLM/真实站点/生产流量；测试使用临时 SQLite 与 `127.0.0.1` 本地 mock HTTP；未新增外部依赖。

## 1. 修改/新增文件

新增：
- `app/analysis_contract.py`：`news-analysis-input-v1` canonical hash、input_parts、namespace/UTC 解析与格式化、stage_key 构造（纯标准库）。
- `app/ingest.py`：ingest 校验、幂等/去重/supersede、输入快照、阶段版本/输入 hash、入队与复用、投影钩子 `on_generation_ready()`/`project_generation()`。
- `app/reconcile.py`：只读 crawler DB / crawler `/v1/articles/changes` API 对账与 insight 侧幂等入队 CLI。
- `app/freshness.py`、`app/freshness_report.py`：freshness 分段/分位数/raw+adjusted 报表 CLI。
- `tests/test_wp3_migration.py`、`tests/test_wp3_ingest.py`、`tests/test_wp3_reconcile.py`、`tests/test_wp3_freshness.py`（初版 23 项；`task-21` 扩展至 43 项）。
- `docs/implementation-reports/wp3-insight-report.md`（本报告）。

修改：
- `app/db.py`：additive schema/索引/迁移（`_TABLE_ADDED_COLUMNS`、`_missing_schema`、`_migrate_columns`）、`attach_freshness` 与列表/详情兼容字段。
- `app/main.py`：`POST /v1/ingest/articles`（服务级鉴权、流式体积/批量限制、统一 envelope/逐条 200 与 422/413）、列表 meta 与 freshness 元数据。
- `app/wire.py`：新增业务码 `41301`（请求体过大）、`42202`（不支持的 hash/payload 版本）；`40903` 已在 task-21 按逐条拒绝契约移除。
- `app/__main__.py`：`python -m app reconcile`、`python -m app freshness-report` / `freshness` 委派入口。
- `README.md`、`AGENTS.md`：WP3 端点/表/CLI/迁移/兼容/限制最小同步。

## 2. 行为与契约

### 2.1 Schema / 迁移
- 不改变 `PRAGMA user_version=2` 的检索归一语义；保持幂等 DDL/补列方式。
- `analyzed_articles` 新增 `content_hash/hash_version/analysis_version/input_parts_json/source_updated_at/source_run_id/ingested_at/analysis_state`（默认 `legacy`）；索引 `idx_analyzed_content_hash`、`idx_analyzed_state`。
- `runs` 新增 `run_key/trigger/namespace/analysis_version/cursor_from/cursor_to/heartbeat_at/error_category` 与 `idx_runs_started`。
- 新表 `ingest_events`、`analysis_article_inputs`、`analysis_stage_runs`、`analysis_stage_results`；`analysis_stage_runs` 按 WP4 设计预留 `created_at/queued_at/retry_count/provider_attempts/budget_deferrals/lease_epoch/retry_after_at/reuse_of/degraded/fallback_reason/duration_ms` 及 claim/run_status/generation 索引；`analysis_stage_results` 预留 `result_hash/updated_at`。**未实现 WP4 worker/claim/heartbeat/reaper**。
- 只读部署：schema 齐全时 `init_db` 仍为空操作；缺新表或缺新列时启动即报包含表名/列名的 `RuntimeError`。

### 2.2 `POST /v1/ingest/articles`
- 鉴权：沿用现有 auth middleware；仅 `api_key`（`X-API-Key` 或 `Authorization: Bearer <key>`）可用；普通用户会话 403；未配置 key 且未 require_auth 的本地模式开放。
- 限制：单批 1–100 事件（`MAX_EVENTS_PER_BATCH=100`）、请求体 ≤8MiB（`MAX_BODY_BYTES`，按 Content-Length + 流式读取双重限制），超限 422/413；这些为模块常量，未新增 env（因此未改 compose/.env）。
- 校验：重算 `news-analysis-input-v1`，比对事件 `content_hash` 与 `input_parts`；不一致逐条 `rejected`（reason `hash_mismatch`/`input_parts_mismatch`）且 **HTTP 200**（不写 `ingest_events`，修正后同 `event_id` 可重发；task-21 修订）；不支持的 `hash_version`/`payload_version` 逐条 rejected 且 422（`code=42202`）；namespace 不匹配逐条 rejected；其余无效事件逐条 rejected、不落永久表。
- 幂等/排序：`event_id` 已存在直接返回既有状态（不建阶段/不建 run/不扣费）；同 article 较旧 `updated_at` 的事件标 `superseded` 且不改目标；同 `(article,content_hash,hash_version,analysis_version)` 且投影已完成返回 `duplicate`，只刷新 freshness 元数据、不建阶段；新 generation 接受时把旧 generation 的 active `ingest_events` 标 `superseded`、并把旧 `queued/retryable` 阶段置 `skipped/error_category=superseded`。
- 只入队：不调用 LLM；不创建 `analysis_jobs`（旧 `/v1/jobs` 列表不被污染）；批次 `runs` 行 `trigger=ingest`，响应逐条 `{event_id,article_id,status,reason,analysis_run_id}` + 汇总计数。
- 脱敏：`ingest_events/analysis_stage_runs/analysis_stage_results/runs` 不含标题/正文/密钥；正文仅存 `analysis_article_inputs` 供 WP4 阶段恢复（表内无 API key/HTTP 头）；错误摘要受控。

### 2.3 阶段幂等 / 复用 / 投影
- `stage_versions`：normalize 固定；classify/relevance/tags/extract/value/embedding 分别混入对应 prompt 常量、categories/industries/tags/schemas/value_rubrics 文件 sha256 及阶段相关配置；`analysis_version` 为各 stage version 的摘要集合。
- `stage_key = sha256("v1\x1f" + namespace + article_id + content_hash + hash_version + stage + stage_version)`，与唯一约束一致。
- 受影响矩阵：title/body → 全部阶段；published_at → normalize/extract/value；source → normalize/value；词表/提示/配置/embedding 版本按阶段及依赖传递（classify 级联下游；tags→tags/extract/value；schemas→extract/value；relevance/value/embedding 各自独立）。
- 复用：按 `(namespace,article_id,stage,stage_version,stage_input_hash)` 查已完成行，写新行 `status=succeeded/skipped`、`engine=cache`（skipped 保留原 engine）、`result_ref` 指向可解析的结果 key、`reuse_of` 指向原 stage_key、`fallback_reason=stage_reuse`、`degraded` 继承；不复制 result_json；同 stage_key 已存在终态行直接复用不覆盖。
- 投影 `project_generation()` / `on_generation_ready()`：必需 6 阶段（normalize/classify/relevance/tags/extract/value）全部 succeeded/skipped 才投影；读取 `analysis_stage_results` 映射到既有 `save_analysis`/价值分表/通知/清单语义，并写 freshness 字段；任一阶段 `degraded=1` 或 rule/deterministic/local engine 时 `analysis_state=degraded`（不伪装 LLM 成功）；结果/输入缺失或阶段不全返回非投影原因；旧 generation 被新 accepted 事件取代后拒绝覆盖（`reason=superseded`）。embedding 非阻塞，不影响 projection 完成判定。
- 新文章在阶段完成前不插入 `analyzed_articles` 占位行（保留既有“只展示已分析文章”语义）；已有投影行收到新 generation 时置 `analysis_state=refreshing`，旧投影字段保持可读直到新投影提交。

### 2.4 Reconcile
- `python -m app reconcile` 默认 dry-run；支持 `--insight-db`、`--crawler-db`（`mode=ro`）或 `--crawler-url`（只读 crawler `/v1/articles/changes`）、`--namespace`、`--from/--to` 或 `--window-minutes`、`--source`、`--include-legacy`、`--stale-minutes`、`--max-enqueue`、`--apply`、`--format json|table`、`--json`、`--fail-on-findings`。
- 分类：`missing_in_insight/hash_mismatch/stage_incomplete/queued_stale/outbox_backlog/orphan/legacy`；各含 count 与最多 20 条样本（仅 ID/source/hash 前缀/状态/年龄等，不含标题/正文/URL/密钥）。
- `--apply` 仅向 insight 幂等入队（deterministic `reconcile-*` event_id，复用 ingest 逻辑）；不写 crawler 库、不删数据；二次运行不新增事件/阶段（replay 计数）。API 模式因无完整快照跳过 orphan/outbox 并写入 notes。
- 退出码：0 正常；1 使用 `--fail-on-findings` 且有发现；2 参数/数据库/读取错误（stderr JSON，无堆栈/敏感值）。

### 2.5 Freshness 报表 / API 元数据
- CLI：`python -m app freshness-report`（别名 `python -m app freshness`、`python -m app.freshness_report`），参数 `--insight-db`、`--crawler-db`、`--since/--until/--days`、`--group-by source,state,start_kind,analysis_version`、`--quiet-window HH:MM-HH:MM`（可重复/逗号）、`--timezone`、`--format json|table`。
- 分段指标：`published_to_commit/commit_to_ingest/ingest_to_analyzed/end_to_end_published/end_to_end_discovered`，阶段 `stage_queue_wait/stage_exec/ingest_to_stage_done`（按 stage+engine 分组）；每组 count/mean/P50/P95/P99。
- 口径：T0 优先 `published_at_utc`（缺失/未来/异常早于抓取/早于 2000 → discovered 或 suspect 单列）；commit 来自 crawler `article_outbox.created_at`（匹配 hash/version，缺 outbox 回退 `articles.first_seen_at`+timezone，无法换算记 missing_commit）；T_ingest `ingested_at`；T_analyzed `analyzed_at`；仅 `analysis_state IN ('complete','degraded')` 计入可用/端到端。单列 missing_published/missing_commit/missing_ingest/invalid_timestamp/clock_anomaly/suspect_published/legacy/degraded/quiet_excluded。负时长不计入分位数且计入 clock_anomaly；quiet window 输出 raw 与 adjusted 两口径。Windows 无 tzdata 时 UTC 与常见 Asia 时区有固定偏移回退。
- API：`/v1/articles` 列表/详情追加 `content_hash/hash_version/analysis_version/source_updated_at/ingested_at/analysis_state` 与 `freshness` 对象（design §10.3 字段，缺失为 null；stage_completed_at 当前 generation）；列表 `meta` 追加 `as_of/latest_analyzed_at`。旧字段/格式/信封不变；`/v1/sources` 形状未改（现有精确键测试保持通过；状态/元数据通过文章响应与报表提供）。

## 3. 验证证据（最终门禁）

均先清除大小写代理变量（`HTTP_PROXY/HTTPS_PROXY/ALL_PROXY/NO_PROXY` 等），使用 `E:\news-insight\.venv\Scripts\python.exe`：

| 命令 | 实际结果 |
| --- | --- |
| `.venv\Scripts\python.exe -m pytest -q` | 初版 627 passed；**task-21 最终 647 passed in 76.31s**（既有 604 + WP3 43，全过） |
| `.venv\Scripts\python.exe -m ruff check app tests tools` | **All checks passed!** |
| `.venv\Scripts\python.exe -m mypy` | **Success: no issues found in 45 source files** |
| 新增定向 `pytest tests/test_wp3_*.py -q` | **23 passed** |

新增测试覆盖：
- 迁移：旧库补列/建表/索引/幂等、`user_version` 保持检索归一语义、只读缺新表/缺新列清晰失败、只读完整 schema 启动成功；
- ingest：服务 key/普通用户 403/无认证本地模式、逐条 hash/input_parts rejected（200，修正同 event_id 可接受）与混合健康批次、422 不支持版本、batch/body/JSON 校验、event_id 重放、同 hash duplicate、不创建 jobs/runs 不重复、superseded 与旧 queued 退役、迁移/词表版本矩阵只重排受影响阶段、复用 result_ref/engine=cache、投影完整/缺失结果/degraded/旧 generation 守卫、脱敏（表/响应不含标题/正文/API key）、文章列表/详情 freshness 元数据与旧字段兼容；
- reconcile：dry-run 零写入、apply 幂等且 max-enqueue 限流、不修改 crawler 文件字节、七类发现分类与样本、outbox/stale/orphan/legacy 统计、crawler API 模式（本地 127.0.0.1 mock HTTP）、CLI 退出码/JSON/错误；
- freshness：分段时长与 P50/P95/P99、source 分组、discovered/suspect/missing/clock anomaly/invalid 计数、quiet window raw/adjusted、无 crawler 的 missing_commit、CLI JSON/table/错误与无敏感输出。

## 4. 安全、数据迁移与回滚

- 所有测试使用临时目录与临时 SQLite，API 模式仅访问 `127.0.0.1` mock；未触碰生产 DB/容器、`.env`、`E:\news`、`E:\newsdocker\v3`；未调用真实 LLM。
- 新表/新列均为 additive；旧版 insight 读写新库可忽略新列/新表；不删除/不改写既有列类型或旧 API 字段。回滚优先代码回滚（关闭 outbox drain/新 ingest 使用；stages/ingest 新表可保留），如生产 DB 需变更须按约定用 `Connection.backup()` 在副本演练，不直接覆盖活动库。
- 结果/事件表不含 prompt、正文、密钥；正文快照仅在 `analysis_article_inputs`（WP4 恢复需要），保留期/清理策略仍待业务批准（未在 prune 中自动删除新表数据）。

## 5. 未完成项 / 未决事项（不虚报）

1. **WP4 未实现（按任务约束）**：未实现 stage worker、lease 认领/心跳、reaper、重试退避/最大 attempts、shutdown 排空、jobs API 进度字段；本包已建好表/列/索引并提供 `on_generation_ready()` 投影钩子。当前 queued 阶段需要 WP4 worker 或测试/显式投影才会完成，未接 worker 时新文章不会自动出现在 `/v1/articles`。
2. **Ingest 不自动投影**：设计上阶段完成后由 WP4 调用投影钩子；当前仅在测试/手工调用 `project_generation()` 时写业务表与 freshness 字段。未验证“真实 crawler outbox drain → insight ingest → WP4 worker → projection”端到端流程（WP4 尚不存在）；已用 mock crawler payload 验证 ingest/幂等/复用/投影。
3. **Freshness commit 来源**：报表 CLI 的 commit 段需 `--crawler-db` 只读本地库；未实现 freshness 直连 crawler API 取 commit/outbox（reconcile 已支持 crawler API）。未提供生产口径的 30 分钟 SLA 判定（阈值/维护窗口/来源范围仍待业务批准）。
4. **Reconcile API 模式限制**：只读 `/v1/articles/changes` 窗口，无法做全库 orphan 检查与 outbox backlog 检查（输出 notes 明示跳过）；完整对账建议 `--crawler-db` 只读。
5. **配置项**：ingest 批量/体积上限为本包常量（未新增 env、未改 docker-compose/.env.example，遵守写域）；如运维需要在线调整，需另行审批并同步 compose/env 白名单。
6. **`/v1/sources` 未追加 freshness 字段**：现有测试对该接口做精确键集合断言；为保持“既有 604 tests 全绿”未改形状，freshness 元数据通过文章列表/详情与报表暴露。
7. **历史数据**：旧 `analyzed_articles` 行保持 `analysis_state=legacy`、`content_hash` 等为 NULL；未自动回填/重算 hash 或重发事件（避免默认触发 LLM 成本），由 `reconcile --include-legacy` 显式处理。
8. **保留期/清理**：未在 `prune_old_data` 增加新表清理（`ingest_events/analysis_article_inputs/analysis_stage_runs/analysis_stage_results` 保留策略在设计 §12 属待批业务决策，WP4 设计亦将其列入 WP4 prune 扩展）。
9. **真实并发/SQLite busy/生产大库**：未做真实生产流量或大规模并发压测；单批 ingest 使用短事务 `BEGIN IMMEDIATE` 与 endpoint 3s busy_timeout，冲突由全局 sqlite handler 映射 503，但未做多进程高并发竞态实测。