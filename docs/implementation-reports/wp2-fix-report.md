# WP2 审查修复报告（task-10）

- 日期：2026-12-30
- 仓库：`E:\news-insight`
- 依据：`E:\news\docs\implementation-reports\wp2-review.md`（只读）
- 范围：修复 4 个 Must-fix 与可行 Should-fix；未修改生产 `E:\newsdocker\v3`、生产 DB、`.env`、密钥；未 git commit/push/stash/reset/clean；未新增外部依赖；未调用真实付费 LLM。

## 1. Must-fix 修复

### M1 批次中途预算/熔断拒绝被 stage 降级吞掉
- `app/llm.py`：新增 `LLMPauseError(LLMError)` 基类，`LLMBudgetExceeded`/`LLMCircuitOpen` 继承它；预算/熔断拒绝带 `reason`（`budget_hard_limit`/`budget_pricing_missing`/`budget_unpriced_attempts`/`budget_currency_mismatch`/`budget_attempts_limit`）。
- `app/tagging.py`、`app/relevance.py`、`app/extraction.py`、`app/checklist.py`、`app/valuation.py`：所有 LLM 降级分支先 `except LLMPauseError: raise`，再 `except LLMError` 规则降级；backfill 三个模块的循环也先传播 pause。
- `app/pipeline.py`：`_analyze_one` 与 `_score_value` 不吞 `LLMPauseError`；批次串行/并行处理捕获 pause 后取消未开始 future、等待执行中的 future、**提交此前已完成的文章**（保持 `analyzed` 与已落库一致），当前文章与剩余文章不写入 `analyzed_articles`，run 记录 `errors>=1` 且 `detail` 为受控摘要，随后把 pause 异常抛回上层。
- `app/jobs.py`：`_run_job` 捕获任意 `LLMPauseError`（预算与熔断），不标 failed/不写 `finished_at`，回写 `queued` 与明确错误原因；`mark_stale_jobs_failed` 跳过错误前缀为 `LLMBudgetExceeded`/`LLMCircuitOpen` 的 queued 作业。
- `app/main.py`：同步 `/v1/analyze` 与清单生成捕获 `LLMPauseError` 返回 503 + Retry-After（错误含受控 reason）；`app/__main__.py` CLI 捕获后退出码 2。
- 新增恢复接口：`POST /v1/jobs/{job_id}/resume`（`_require_operator`）与 `JobManager.resume(job_id)`；仅接受预算/熔断暂停的 queued 作业，404/409 区分不存在/非暂停态。
- 新增测试 `test_mid_batch_hard_budget_pauses_job_and_keeps_completed_article`：两篇文章、第一篇 5 次调用成功后第二篇触发 hard，断言 job 保持 queued、只落库第一篇、`fake.calls==7`（暂停后零新请求）、run `analyzed=1/errors>=1`、第二篇 stage 为 `budget_rejected/budget_hard_limit`、stale 回收不误标；另测同步 503 与 resume 接口。

### M2 `/v1/runs` 与 job error 泄露原始异常/响应文本
- `app/telemetry.py`：新增 `sanitize_upstream_text`（按受控短语映射，丢弃 provider 响应体与任意标记）、`sanitize_stored_error`、`sanitize_stored_detail`（丢堆栈/任意异常文本）、`sanitize_llm_message`；`redact_text` 支持 JSON/键值形态的 `api_key`/`token`/`password`/`secret` 等。
- `app/pipeline.py`：上游失败、auto 回退原因、落库失败、批次异常收尾的 `runs.detail` 均只写受控摘要/异常类别，不再写原始异常/provider 文本；fallback `连接超时` 等受控短语仍保留兼容。
- `app/main.py`：`GET /v1/runs` 输出前对 `detail` 再做 `sanitize_stored_detail`；`/v1/jobs` 创建/列表/详情的 `error` 输出前经 `_safe_job` 防御性脱敏；`app/jobs.py` 初始状态失败回写也用受控摘要；`app/wire.py` 未处理异常日志只记录异常类别。
- 新增测试 `test_runs_and_jobs_api_output_is_defensively_sanitized`：覆盖真实 pipeline 上游异常写入、历史含堆栈/合成响应标记/key 形态的 runs 行、历史 job error，断言 `/v1/runs`、`/v1/jobs/{id}`、`/v1/jobs` 与 DB `runs.detail` 均不含标记与 key 形态文本。

### M3 非法价格文件仍计费
- `app/telemetry.py:price_attempt`：先校验 `pricing["valid"]` 与非空 `version`，否则返回 `cost=None, currency="", pricing_version="", cost_estimated=0`；缺模型/非法 rate 同样不计费。
- 统计与报表 `cost_complete` 在存在缺失成本时为 false；`collect_llm_stats` 空窗口改为 `cost_complete=false`，与 cost report 口径一致。
- 新增测试 `test_invalid_pricing_file_is_not_billed`（缺 version 的价格文件）：断言 attempt cost 为 NULL、pricing_version/currency 为空、stats/report 缺失成本计数=1 且 `cost_complete=false`、notes 提示缺价。

### M4 未定价 attempt 绕过 hard budget
- `app/telemetry.py:budget_usage/evaluate_budget`：返回 global/daily/job 的 attempts 与 unpriced 计数、已出现币种列表；新增判定：
  - 配置了 hard 成本预算但当前模型无有效版本化价格 → `hard_exceeded=true, reason=budget_pricing_missing`（默认空价格表同样阻止，fail-closed）；
  - hard 成本预算范围内存在 `cost IS NULL` attempt → `budget_unpriced_attempts`；
  - 已计价 attempt 币种与当前价格表币种不一致/多币种 → `budget_currency_mismatch`；
  - 新增不依赖价格的硬上限 `LLM_BUDGET_{GLOBAL,DAILY,JOB}_MAX_ATTEMPTS`（0=关闭），达到次数即 `budget_attempts_limit`；只配次数上限时默认空价格表仍可先放行到上限。
- `app/llm.py`/`app/pipeline.py`：预算拒绝信息由 `budget_block_message(reason)` 生成，含中文说明与明确 reason 代码；stage 事件在异常传播时保留 `blocked_status`（`budget_rejected`）及具体 `fallback_reason`，不再被覆盖成 `error`。
- 新增测试：`test_hard_cost_budget_fails_closed_when_pricing_missing`（默认空价格表+缺失文件两例，零 HTTP、stage 记 `budget_pricing_missing`）、`test_unpriced_attempt_blocks_hard_cost_budget`、`test_attempt_cap_blocks_without_pricing`、`test_budget_currency_mismatch_fails_closed`。

## 2. Should-fix 处理
- **部署配置同步**：`docker-compose.yml` environment 与 `.env.example` 已补齐全部 WP2 环境变量（安全默认：kill switch 0、预算/次数上限 0、熔断开启、价格表默认空）；README 与 AGENTS.md 增加配置说明、API（`/v1/stats/llm`、`/v1/jobs/{id}/resume`）、预算/熔断/脱敏/运维说明；新增 `test_compose_and_env_example_expose_wp2_variables`。
- **usage 边角**：`_extract_usage` 对 `prompt_tokens`/`completion_tokens` 为 null 时逐字段回退 `input_tokens`/`output_tokens`；新增 `test_usage_null_prompt_tokens_falls_back_to_input_tokens`。
- **空窗口口径**：`collect_llm_stats` 0 attempts 时 `cost_complete=false`；新增 `test_stats_empty_window_cost_complete_is_false`。
- **并发/币种边界**：预算检查明确为请求前非原子快照（并发在途可能有限超限，幅度≤在途并发×单次成本，下一次检查止损），币种不一致已 fail-closed；熔断状态加进程内锁并改为冷却后单探针 half-open（`probe` 标志），新增 `test_circuit_half_open_allows_only_one_probe`；多 worker 不共享状态已在文档注明。
- **暂停 job 恢复**：新增 `POST /v1/jobs/{job_id}/resume` / `JobManager.resume()`（也允许运维显式恢复，替代仅靠 WP4 的临时说明）；测试 `test_paused_job_resume_endpoint_and_sync_pause_503` 覆盖 202 恢复至 succeeded、404/409。
- **遥测表 prune**：`prune_old_data` 按 `RETENTION_DAYS` 删除过期 `llm_attempts`/`llm_stage_events`（dry-run/真删、同一事务），`prune._DRY_RUN_TABLES` 纳入两表；新增 `test_prune_deletes_expired_telemetry_rows`（旧行删、新行留、dry-run 不改库）。
- **只读旧库升级前置**：文档（AGENTS.md/README 相关说明）明确旧 schema 只读库需先可写启动一次完成 WP2 表迁移。
- **kill switch 测试去 demo 依赖**：`test_kill_switch_makes_zero_provider_calls_and_pipeline_is_honest` 的端到端段改为 live 模式 + fake provider/NewsClient，仍断言 0 HTTP、0 attempt、显式 `kill_switch` 降级。

## 3. 验证命令与真实结果

均在 `E:\news-insight`，Python `.\.venv\Scripts\python.exe`，pytest/ruff/mypy 前清除大小写代理变量（`NO_PROXY/no_proxy/HTTP_PROXY/HTTPS_PROXY/http_proxy/https_proxy/ALL_PROXY/all_proxy`）：

- 定向 WP2 测试：`pytest tests/test_wp2_telemetry.py tests/test_wp2_observability.py -q` → **31 passed**（原 18 项 + 新增/扩展 13 项）。
- 全量：`pytest -q` → **604 passed in 95.79s**。
- `ruff check app tests tools` → **All checks passed!**（exit 0）。
- `mypy` → **Success: no issues found in 40 source files**（exit 0）。

## 4. 剩余风险/边界

1. 预算检查为请求前 DB 快照，未做预扣/原子预留；高并发在途请求可能造成有限超限（已文档化）；如需严格不超限需在 WP4/网关层做原子配额或串行化。
2. 熔断仍为进程内状态，多 uvicorn worker 不共享；已加单探针 half-open，但跨进程需共享存储/网关。
3. hard budget 暂停 job 保留 queued，可经显式 `/v1/jobs/{id}/resume` 恢复，但无自动定时重试/reaper（WP4 范围）。
4. 默认价格表为空：配置 hard 成本预算后会在请求前 fail-closed（`budget_pricing_missing`），运维需提供经批准的价格表或使用 `LLM_BUDGET_*_MAX_ATTEMPTS` 作为无价格硬上限。
5. 未做真实 provider 契约/付费调用与生产部署验证；所有测试使用 fake HTTP/本地 SQLite。
6. 未修改生产目录/生产 DB/真实 `.env`；E:\news-insight 的 `.env.example` 仅新增空/默认值示例，不含真实密钥。
