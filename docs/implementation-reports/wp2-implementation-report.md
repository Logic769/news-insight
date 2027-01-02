# WP2 实施报告：LLM 成本/延迟计量、预算保护与脱敏可观测性

> 独立审查后的 Must-fix/Should-fix 修复见 `wp2-fix-report.md`（task-10）；本报告 §4 中部分限制已在修复中更新。

- 日期：2026-12-30
- 仓库：`E:\news-insight`
- 任务：共享任务板 `task-2`（tree `tree-beec32e3d5753222`）
- 约束：未执行 git commit/push/stash/reset/clean；未修改生产目录 `E:\newsdocker\v3`、生产 DB、`.env`、密钥；未调用真实付费 LLM；未新增外部依赖；未修改计划文件。

## 1. 修改/新增文件

新增：
- `app/telemetry.py`：LLM attempt/stage 结构化遥测、脱敏、价格表加载、预算判断、provider 熔断、统计聚合、成本报表构建。
- `app/vocab/llm_pricing.json`：版本化空价格表（仅版本号/币种/空 models，不硬编码商业单价）；实际单价由运维通过该文件或环境变量提供。
- `tests/test_wp2_telemetry.py`：usage/缺失 usage、429/5xx/timeout/parse_failed、预算 soft/hard、kill switch、熔断、写入失败不阻断、设置非法值回退等 14 项。
- `tests/test_wp2_observability.py`：pipeline stage 事件、`/health`+`/v1/stats/llm`、日志/API/job 错误脱敏、成本报表 CLI、迁移幂等 4 项（合计新增 18 项测试）。

修改（保留既有未提交改动：价值分 v2.1、三降本模块、语义检索、统一响应 wire、API 兼容）：
- `app/settings.py`：新增 kill switch、价格/预算/熔断配置及安全默认值、非法值回退；`llm_enabled` 纳入 kill switch。
- `app/db.py`：`SCHEMA_SQL` 新增 `llm_attempts`、`llm_stage_events` 表与索引（`CREATE TABLE IF NOT EXISTS`，现有 init_db 迁移幂等创建）；`mark_stale_jobs_failed` 跳过预算暂停的 queued 作业。
- `app/llm.py`：每次物理 HTTP attempt 记录遥测；解析 provider usage/缓存 token，缺失时字符估算并标 `estimated/usage_missing`；区分 timeout/429/5xx/parse_failed/client_error/network_error；预算 hard、provider 熔断、kill switch 在请求前拒绝且不产生物理 attempt；错误消息不再包含 provider 响应体，日志脱敏。
- `app/pipeline.py`：逻辑阶段 `classify/relevance/tags/extract/value` 统一 stage 事件；trace/job/article 伪名上下文（线程池 worker 内显式绑定）；批次开始检查 hard 预算；错误摘要只保留受控信息。
- `app/jobs.py`：job_id 进入遥测上下文；`LLMBudgetExceeded` 不标 failed，回写 `queued` 并保留错误说明（可恢复队列状态）；job 错误/日志脱敏（已知受控异常保留消息，其他仅保留异常类别）。
- `app/main.py`：`/health` 增加 `llm_kill_switch` 与 `llm_metrics`；新增 `GET /v1/stats/llm?hours=1..720`；同步分析被 hard budget 阻止返回 503 + Retry-After；分析错误日志/响应脱敏。
- `app/checklist_service.py`、`app/checklist.py`：清单生成记录 `checklist` 逻辑阶段；日志不再输出模型返回的清单文本。
- `app/extraction.py`、`app/relevance.py`、`app/tagging.py`：导出由提示词原文派生的 prompt_version；抽取日志不再输出 `raw_text`/模型值原文。
- `app/backfill_relevance.py`、`app/backfill_industries.py`、`app/backfill_value.py`：回填调用纳入对应 stage/伪名 trace。
- `app/__main__.py`：新增 `cost-report` 子命令；`health` 输出 kill switch；CLI analyze 捕获预算硬限制返回码 2。
- `app/llm.py`/`app/checklist.py`/`app/extraction.py`/`app/tagging.py`/`app/relevance.py`/`app/pipeline.py` 等：保持既有函数签名、返回结构、降级引擎语义与 wire 响应兼容。

## 2. 关键接口与行为

### 2.1 持久化遥测
- `llm_attempts`：每次物理 HTTP attempt 一行；字段含 `created_at/trace_id/job_id/article_ref/stage/engine/model_version/prompt_version/attempt/duration_ms/status/http_status/input_chars/input_tokens/output_tokens/cache_hit/cache_tokens/estimated/usage_missing/cost/currency/cost_estimated/pricing_version/fallback_reason`。不存 prompt/正文/API key/请求头；`article_ref` 是 `sha256("article:"+article_id)[:16]` 不可逆伪名。
- `llm_stage_events`：每个逻辑阶段一行；字段含 stage/engine/model_version/prompt_version/duration_ms/status/attempts/input_chars/input_tokens/output_tokens/cache_hit/fallback_reason/error_type 及 trace/job/article 伪名。物理 attempt 与逻辑 stage 独立计数。
- 状态语义：物理 attempt `success/timeout/429/5xx/parse_failed/client_error/network_error`；逻辑 stage `success/local_inference/budget_rejected/kill_switch/circuit_open/skipped/error`。预算/熔断/kill switch 拒绝不产生物理 attempt。
- 遥测写入同步执行于独立短连接，全部异常被捕获并计入 `telemetry.write_failures()`，且该计数在 stats 的 `write_failures` 暴露；任何写入/读取失败都不向业务抛错（预算读取失败 fail-open 并在预算状态标 `available=false`）。

### 2.2 价格与估算
- 价格顺序：环境变量 `LLM_PRICE_INPUT_PER_MTOK/LLM_PRICE_OUTPUT_PER_MTOK/LLM_PRICE_CACHE_INPUT_PER_MTOK`（版本 `env`）优先，其次 `LLM_PRICING_FILE` 或默认 `app/vocab/llm_pricing.json`；格式 `{version, currency, models: {model: {input_per_mtok, output_per_mtok, cache_input_per_mtok}}}`。
- 缺失/非法价格配置时 `cost=NULL`、`pricing_version` 为空，报表标注 `missing_cost_attempts/missing_cost_ratio` 且 `cost_complete=false`；不伪造 0 元成本。
- provider usage 优先（支持 prompt_tokens/completion_tokens、input_tokens/output_tokens、prompt_cache_hit_tokens/cache_read_input_tokens/prompt_tokens_details.cached_tokens）；缺失时按字符估算并标 `estimated=1/usage_missing=1`，相应成本标 `cost_estimated=1`。

### 2.3 kill switch / 预算 / 熔断
- `LLM_KILL_SWITCH=1/true/yes/on`：`Settings.llm_enabled=false`、`LLMClient.available=false`、`chat_json` 在发请求前抛 `LLMError(status=kill_switch)`；pipeline/打标/抽取/相关性/价值分/清单按既有规则或确定性路径降级，stage 状态为 `kill_switch`，不标 LLM 成功。
- 预算阈值（0=关闭）：`LLM_BUDGET_GLOBAL_SOFT/HARD`、`LLM_BUDGET_DAILY_SOFT/HARD`（UTC 日）、`LLM_BUDGET_JOB_SOFT/HARD`。soft 仅告警并标记；hard 在每次物理请求前和批次开始前阻止，抛 `LLMBudgetExceeded`。
- 单 job hard：`JobManager._run_job` 捕获后把 job 回写为 `queued` + 预算错误信息（不写 `finished_at`/不标 failed），释放分析锁；`mark_stale_jobs_failed` 不会把该预算暂停 queued 作业改成 failed。
- provider 熔断：进程内滑动窗口观察 timeout/429/5xx/parse_failed/network_error；`LLM_CIRCUIT_MIN_REQUESTS`（默认 5）、`LLM_CIRCUIT_ERROR_RATE`（默认 0.6）、`LLM_CIRCUIT_WINDOW_SECONDS`（默认 60）、`LLM_CIRCUIT_COOLDOWN_SECONDS`（默认 30）；打开后阻止新请求并抛 `LLMCircuitOpen(status=circuit_open)`，冷却结束后允许探针。
- 重试保持原有语义：HTTPError/429/5xx/解析失败重试（优先 Retry-After、指数退避 ±20% jitter），401 等非重试 4xx 立即失败；每次重试产生独立 attempt 行。

### 2.4 观测接口与成本报表
- `GET /health`（无需鉴权）新增 `llm_kill_switch` 与 `llm_metrics`（24h 窗口）；`GET /v1/stats/llm?hours=1..720`（走既有鉴权与 wire 信封）返回同构完整统计。
- 统计字段：`attempts`（total/by_status/success_rate/延迟 p50/p95/p99）、`stages`（total/by_status/by_engine/by_stage 各阶段耗时分位数/fallback）、`tokens`（input/output/estimated_attempts/usage_missing_attempts/estimated_ratio）、`cost`（total/currency/priced/missing/estimated/cost_complete）、`cache_hit`（attempts/rate/stage_events）、`queue`（queued/running/pending/oldest_queued_wait_seconds）、`provider`（model/state/error_rate/window_requests/window_failures/cooldown/kill_switch/available）、`budget`（state/soft_exceeded/hard_exceeded/scopes）、`write_failures`。不输出 article_id/article_ref/trace_id/job_id，指标 label 仅受控维度。
- CLI：`python -m app cost-report [--days 7] [--since YYYY-MM-DD] [--group-by date,job,stage,engine,model] [--job JOB_ID]`，输出 JSON 含 window/group_by/currency/totals/groups/pricing_versions/notes。每个分组含 attempts、tokens、cache_hit、estimated_ratio、missing_cost_ratio、cost、cost_complete、success_items、cost_per_success_item；`success_items` 口径为匹配分组条件的成功/本地降级逻辑 stage 事件中非空 article_ref 去重数，并在 notes 说明。非法参数退出码 2。

### 2.5 脱敏
- `telemetry.redact_text` 屏蔽 Authorization/Cookie/x-api-key 等头、Bearer、`sk-*`、URL 凭据、已知 settings 密钥与 LLM base URL；`safe_error_summary` 对非受控异常只保留异常类别。
- LLM 错误不再拼接 provider 响应体；pipeline/job/main 错误存储与日志使用受控摘要；抽取/清单日志移除 raw_text/模型清单文本。

## 3. 执行的命令与真实结果

以下命令均在 `E:\news-insight`、Python `.\.venv\Scripts\python.exe` 下执行，pytest 前显式删除大小写代理变量（`NO_PROXY/no_proxy/HTTP_PROXY/HTTPS_PROXY/http_proxy/https_proxy/ALL_PROXY/all_proxy`）。

- 定向新测试：`pytest tests/test_wp2_telemetry.py tests/test_wp2_observability.py -q` → **18 passed**。
- 定向既有回归：`pytest tests/test_llm.py tests/test_pipeline.py tests/test_jobs_prune.py tests/test_api.py tests/test_wire.py tests/test_checklist.py -q` → **86 passed**。
- 全量测试：`pytest -q` → **580 passed in 78.02s**（既有 530 项全部保留；另含 WP1 另一子代理新增测试；过程中其 `tests/tools` 曾出现 3 项过渡性失败，最终全量复跑已全绿）。
- 静态检查：`ruff check app tests tools` → **All checks passed!**；`mypy` → **Success: no issues found in 39 source files**。
- `git status` 未产生提交；未改生产目录/生产 DB/.env/密钥；未新增依赖。

## 4. 剩余风险与需负责人决策项

1. **配置透传**：`app/settings.py` 新增环境变量需同步 `docker-compose.yml` 的 environment 白名单、`.env.example`、README/AGENTS 配置表（这些文件不在 WP2 写域，未改）。默认安全：kill switch 关、预算阈值 0（不启用）、熔断开启（默认阈值）、价格表为空。若生产不显式透传，配置只能走镜像内默认，预算/kill switch 无法通过 compose 生效。
2. **价格表缺失即无法做预算计量**：默认 `app/vocab/llm_pricing.json` 为空，`cost=NULL` 的 attempt 无法计入预算金额，hard/soft 预算按已知成本计算；在补齐经批准的版本化价格文件/环境变量前，预算阈值不能可靠兜底，健康/stats 会以 `unpriced_attempts`/`cost_complete=false` 明示。需业务/运维提供价格配置与币种。
3. **多 worker 熔断为进程内状态**：`uvicorn` 多 worker 各自维护错误率窗口与熔断状态，不跨进程共享；/health 返回的是处理该请求进程的状态。若需全局限流需后续共享存储或网关层实现。
4. **hard budget 队列恢复**：被预算暂停的 job 保留 `queued` 且不被 stale 回收，但当前没有自动延时重试/恢复调度，需 WP4 的持久化 stage queue/reaper 或运维在预算恢复后触发；同 payload 的 `POST /v1/jobs` 会复用既有排队 job 而不重新执行。
5. **遥测表保留期**：`llm_attempts`/`llm_stage_events` 目前未纳入 `prune` 清理，长期运行会增长；建议 WP4/运维确定保留天数并加入 prune。
6. **cache_hit 语义**：当前分析链路没有 LLM 响应缓存；`cache_hit` 记录 provider prompt-cache token 命中情况，stage 级 cache_hit 目前为 0。若后续引入响应缓存需在对应 owner 打点。
7. **预算 soft 行为**：soft limit 只告警/标记不阻断（符合 soft 语义）；若需 soft 触发降级或限速，需业务定义。
8. **未覆盖**：未做真实 provider 契约测试（测试均用 fake HTTP/本地数据库，无真实网络/付费流量）；未部署或验证生产容器。
