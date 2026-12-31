# WP4 审查修复报告（task-35）

- 任务：Timeline `tree-beec32e3d5753222` / shared task `task-35`（WP4 审查修复）
- 依据：`E:\news\docs\implementation-reports\wp4-review.md`（独立只读审查；结论 CHANGES REQUIRED）
- 仓库：`E:\news-insight`；未 commit/push/stash/reset/clean；未修改 `E:\news`、生产 `E:\newsdocker\v3`、生产 DB、`.env`；未新增外部依赖；未调用真实付费 LLM/真实站点/生产流量
- 相关文档：实现报告 `wp4-implementation-report.md`（已加修复指针并更新最终门禁数字）；`README.md`、`AGENTS.md` 已同步

## 1. M1（Must）批量 claim 租约/心跳/停机释放

### 问题
worker 一次 claim 多行（默认 `STAGE_CLAIM_BATCH=4`），但只把当前执行行放入 `_active`；同批等待行不续租、停机不释放，导致 lease 过期被 reaper 重排后重复执行（额外 provider/embedding 调用），停机后等待行保持 running 并可能以 `lease_expired` 消耗 retry 额度。

### 修复
- `app/stage_worker.py`：
  - 新增 `_register_claimed(rows)`：每次 claim 返回的**整批**行在开始顺序执行前立即登记到 `_active`（含 `LeaseHandle`、lease_until、lost/finished 状态）；
  - `heartbeat_once()` 现有逻辑现在覆盖整批已领取行（含等待行）；`run_once()` 在非常驻模式（`not self._started`）启动临时心跳线程，结束后停止并 join，保证 CLI `--once`/单次调用也续租等待行；
  - 每行执行前新增 `_lease_still_owned(handle)`：条件 touch+校验 `status=running/lease_owner/lease_epoch`；若等待行已被其他 worker 重排/领取则标记 lost 并直接跳过，不再调用 executor（不产生重复 LLM/embedding 调用）；
  - `stop()` 仍只释放 `_active` 中未完成项，但 `_active` 现在包含所有已 claim 未完成行（当前执行行 + 等待行）；被释放行 `retryable/shutdown_released`，`retry_count` 不变；释放后旧 worker 晚到结果仍被 `complete_stage` fencing 丢弃；
  - `run_once(max_stages=...)` 限制单次 claim 数量不超过剩余额度，避免截断批次留下未处理等待行。
- `_claim_batch` 使用配置 `STAGE_CLAIM_MAX_BUSY_RETRIES`（见 Should-1）。

### 回归测试（`tests/test_wp4_stage_queue.py`）
- `test_batch_claimed_waiting_rows_are_heartbeated_and_not_reclaimed`：claim 3 行并阻塞首行，active=3；时钟 +11s 后 `heartbeat_once` 续租 3 行；`reap_expired` requeued=0；其他 worker claim 不到；释放后 7 阶段各执行 1 次（classify/embedding 各 1 次、embedding runtime=1），无重复 provider 调用。
- `test_lost_waiting_batch_rows_are_not_executed_by_old_worker`：阻塞首行期间不续租，时钟过期 => reaper 重排 3 行；worker-b 执行全部阶段；旧 worker 释放后只执行过首行（被阻塞的在途阶段），同批等待行全部被 `_lease_still_owned` 判失租跳过，等待阶段在 A 侧执行次数 0、总计 1；最终 7 阶段 succeeded 且文章投影 complete。
- `test_stop_releases_all_claimed_waiting_rows_without_retry_penalty`：阻塞首行，stop(grace=0.05) 返回 released=3；3 行全部 `retryable/shutdown_released`、`retry_count=0`、`budget_deferrals=0`、`provider_attempts=0`、lease 清空、next_attempt_at 写入；无结果行；旧 worker 释放后仅执行首行一次，等待行不再执行。

## 2. M2（Must）superseded 旧 run / 孤儿 run / stale legacy job 的账本收敛

### 修复
- `app/ingest.py`：
  - `_retire_old_stages()` 返回 `(changed, affected_run_ids)`；先把将被退役的旧 `queued/retryable` 阶段对应的 `analysis_run_id` 收集出来；
  - `ingest_batch()` 累积 `retired_runs` 并并入 `touched_runs`，末尾统一 `stage_queue.refresh_run_status()`，旧 generation run 在收到新事件时即收敛终态（保留阶段/结果审计）。
- `app/stage_queue.py`：
  - `_refresh_run_status()` 区分 `skipped` 与 `skipped + error_category=superseded`：有效完成数不计 superseded；无 active 阶段时：有 failed => failed/partial；仅有 superseded 取代的旧阶段 => `status=cancelled, error_category=superseded, error_summary=superseded_by_newer_generation`；否则 succeeded；
  - `_sync_linked_job()` 将 `cancelled/aborted` 映射为旧 job 的 `failed` 终态（`partial` 语义保持）；
  - `reap_expired()` 新增孤儿 run 收敛扫描：`status IN (queued,running)` 且无 `queued/running/retryable` 阶段；有阶段 → 重新聚合（superseded 旧 run 收敛 cancelled，其余 succeeded/partial/failed）；无阶段 → `_converge_zero_stage_run()`：无 job 或 job 缺失 → `aborted/abandoned`，关联终态 job → 同步 succeeded/failed，关联 queued/running legacy job → 保留给活 job（不误杀）；
  - `project_generation()` 继续拒绝把 superseded skipped 当完成（新增回归测试）。
- `app/db.py`：`mark_stale_jobs_failed()` 查询 job 的 `analysis_run_id`，stale legacy job 标 failed 时同事务将关联 `analysis_runs` 置 `failed/legacy_job_failed`、写 finished_at/清理 lease/retry_after（S9）。

### 回归测试
- `test_superseded_old_generation_run_converges_to_cancelled`：ingest e1 旧 generation（run1）→ ingest e2 新 generation（run2）后 run1 立即 `cancelled/superseded`、finished_at 非空、7 阶段 skipped/superseded；手动把 run1 改回 queued 模拟旧库孤儿，reaper 收敛回 cancelled；worker 完成 run2 succeeded、文章 complete、`worker_status.active_runs == 0`。
- `test_project_generation_does_not_treat_superseded_skipped_as_complete`：将必需阶段置 `skipped/superseded` 后 `project_generation` 返回 `projected=False, reason=stage_incomplete`，不生成 `analyzed_articles` 行。
- `test_stale_legacy_job_failure_syncs_linked_analysis_run`：创建 legacy job + 关联零阶段 run，调用真实 `JobManager.start()` 触发 stale 回收；job failed 且 run `failed/legacy_job_failed`、finished_at 非空。
- `test_reaper_converges_orphan_zero_stage_run`：无阶段无 job 的 queued run 被 reaper 收敛为 `aborted/abandoned` 且写 finished_at。

## 3. Should-fix 处理

1. **`db_busy` 不消耗 retry/provider 额度 + `STAGE_CLAIM_MAX_BUSY_RETRIES`**：
   - `stage_queue._apply_failure()` 新增 `db_busy` 分支：`status=retryable`、短退避（`min(30, retry_base_seconds)`）、`retry_count` 不变、`provider_attempts` 不增、不进入 failed（即使 max_attempts=1）；
   - `app/settings.py` 新增 `stage_claim_max_busy_retries`（`STAGE_CLAIM_MAX_BUSY_RETRIES`，默认 10，合法 0–100，非法回退 10）；`stage_worker._claim_batch()` 传入 `claim_stages(..., busy_retries=配置, sleep_fn=self._sleep)`；
   - compose/.env.example/README/AGENTS 已同步；测试 `test_db_busy_does_not_consume_retry_or_provider_quota` 与配置校验（默认 10、999 回退 10）覆盖。
2. **阶段遥测覆盖全 7 阶段（S10）**：
   - `stage_executors._stage_normalize()`、`_stage_embedding()` 以及 `_stage_tags()` 的 other 规则短路分支均进入 `telemetry.stage_scope`，写 `llm_stage_events`；normalize 记 `deterministic/status=success`，embedding 记 `local/status=success`，other tags 记 `engine=rules|none, fallback_reason=other_rule_fallback`；
   - 测试 `test_stage_scope_events_cover_normalize_embedding_and_other_rule_tags` 断言 `llm_stage_events` 同时含 normalize/classify/relevance/tags/extract/value/embedding 及上述引擎/状态字段。
3. **`/v1/jobs` 列表批量聚合消除 N+1**：
   - `stage_queue` 新增 `_summarize_stage_rows()`/`load_run_progress_many()`（一次 `analysis_run_id IN (...)` 查询）；`db._enrich_jobs()` 对 jobs 批量取 `analysis_runs IN (...)` 与阶段聚合，单 job 复用同一实现；`list_analysis_jobs` 改调批量版本；
   - 测试 `test_list_analysis_jobs_batches_run_aggregation_without_n_plus_one`：5 个关联 run 的 job 列表仅 1 次 analysis_runs 查询 + 1 次 analysis_stage_runs 查询、SELECT 总数 ≤4，progress total=7 且 run_uid 齐全。
4. **旧 `/v1/jobs` 批次未阶段化**：保持既有范围边界并在实现报告/本报告未完成项明确披露；本次未改 `analyze_batch` 执行路径。
5. **新表/输入快照未纳入 prune**：保持未实现并继续披露（涉及 `analysis_article_inputs` 正文快照保留策略与阶段结果复用引用，需业务批准后同步设计）。

## 4. 修改文件（本轮）

- `app/stage_worker.py`：整批 `_active` 登记、临时心跳线程、`_lease_still_owned`、全量停机释放、claim busy 配置。
- `app/ingest.py`：`_retire_old_stages` 返回受影响 run、ingest 刷新旧 run。
- `app/stage_queue.py`：run 终态收敛（superseded→cancelled、孤儿零阶段 run/终态 job 同步）、reaper 孤儿扫描、`db_busy` 不耗额度、批量 stage 聚合、`cancelled/aborted` job 映射。
- `app/db.py`：`mark_stale_jobs_failed` 同步关联 run；`_enrich_jobs` 批量 IN 聚合（移除列表 N+1）。
- `app/stage_executors.py`：normalize/embedding/other tags 进入 `stage_scope`。
- `app/settings.py`：`STAGE_CLAIM_MAX_BUSY_RETRIES` 配置与校验。
- `docker-compose.yml`、`.env.example`、`README.md`、`AGENTS.md`、`docs/implementation-reports/wp4-implementation-report.md`、`tests/test_wp4_stage_queue.py`（新增 10 项，合计 42 项）。
- 新增本报告 `docs/implementation-reports/wp4-fix-report.md`。

## 5. 最终门禁命令与实际结果（清所有大小写代理变量，`E:\news-insight\.venv\Scripts\python.exe`）

| 命令 | 实际结果 |
| --- | --- |
| `pytest tests/test_wp4_stage_queue.py -q` | **42 passed in 18.87s** |
| `pytest -q` | **689 passed in 118.55s**（exit 0；既有 647 + WP4 42） |
| `ruff check app tests tools` | **All checks passed!**（exit 0） |
| `mypy` | **Success: no issues found in 49 source files**（exit 0） |
| `python tools/yaml_lint.py` | **all 2 YAML files parsed**（exit 0） |

## 6. 未完成项 / 剩余风险（如实）

1. **旧 `/v1/jobs` 未阶段化**：`analyze_batch` 仍为 legacy 批处理；`STAGE_QUEUE_MODE!=off` 时只建并同步零阶段关联 run（progress=null，attempts 默认值），不具备阶段级续跑/进度。
2. **新表未纳入 prune**：`analysis_runs`、`analysis_stage_runs`、`analysis_stage_results`、`analysis_article_inputs`、`ingest_events` 仍不在 `prune_old_data`；`analysis_article_inputs` 含正文快照，保留期/删除策略待业务批准，且需处理阶段复用引用。
3. **真实故障与规模**：429/5xx/超时/网络/schema/budget/circuit/kill switch/强杀/停机/心跳/SQLite busy 仍由 FakeLLM/FakeRuntime/受控测试验证；未做真实 provider 断网/429、真实 fastembed 模型生成向量成功路径、生产规模 SQLite busy/大列表性能压测。
4. **分布式与时钟**：lease 仍为单机 SQLite + Python UTC 时钟假设；多主机/共享卷 SQLite 不适用；`analysis_runs.lease_owner/lease_until` 非权威租约（阶段 lease 为准）。
5. **嵌入阶段失败语义**：embedding 模型不可用时仍按 `failed/input_invalid` 非阻塞（必需 6 阶段可投影、run 记 partial）；未实现 embedding 独立排队/模型预热。
6. **旧 job `degraded` 语义**：legacy 批处理规则降级仍未折算进 job `degraded`；阶段队列 run 的 degraded 由阶段行聚合。

## 7. 是否触碰生产

否。仅修改 `E:\news-insight` 工作区；未触碰 `E:\news`、`E:\newsdocker\v3`、生产 DB、`.env`、容器或外部服务；无提交。
