# WP3 insight 审查修复报告（task-21）

- 任务：Timeline \`tree-beec32e3d5753222\` / shared task \`task-21\`（依据 \`E:\news\docs\implementation-reports\wp3-insight-review.md\`）
- 仓库：\`E:\news-insight\`；未 commit/push/stash/reset/clean；未修改 \`E:\news\`、生产 \`E:\newsdocker\v3\`、生产 DB、\`.env\`
- 约束：仅临时 SQLite 与 \`127.0.0.1\` mock；未调用真实 LLM/生产流量；未新增外部依赖。
- 上一轮报告：\`wp3-insight-report.md\`（已加修订指针；以本报告为 task-21 后权威状态）

## 1. 审查问题修复结果

### M1 退役为 skipped/superseded 的阶段被当作完成
- 修复：
  - \`app/ingest.py::_retire_old_stages\` 不再按 \`analysis_version\` 一刀切退役：仅退役 \`content_hash/hash_version\` 已不同的旧 queued/retryable，以及同内容但 \`stage_version\` 已变化（受影响阶段）的旧 queued/retryable；同 \`stage_key\`（同 stage_version/输入）的未受影响阶段保留。
  - \`app/ingest.py::ensure_stages\`：同 \`stage_key\` 的 \`succeeded\` 或有效 \`skipped\` 行归到当前 \`analysis_version\` 视为复用；\`skipped + error_category='superseded'\` 命中当前目标时重置为 \`queued\` 并清空结果/租约字段；queued/running/retryable/failed 保留未完成状态并归到当前版本，绝不静默当完成。
  - \`project_generation()\` 只按目标 \`analysis_version\` 的阶段集判断完成；\`_resolve_required_results\` 与 incomplete 判定把 \`skipped + superseded\` 视为未完成；必需阶段不全都拒绝投影。
  - \`app/db.py::attach_freshness\` 的 \`stage_completed_at\` 只取匹配当前 \`analysis_version\` 且非 \`skipped/superseded\` 的行。
- 回归测试：
  - \`test_retired_superseded_stage_never_counts_as_projection_complete\`：旧 generation 全 queued → 仅改 \`value_body_chars\` → 目标 7 阶段仍全 queued → 只完成 value 时 \`project_generation\` 必须 \`stage_incomplete\`（不产生空投影）。
  - \`test_value_config_change_reuses_valid_stages_and_projects_full_result\`：旧 generation 完整投影后仅 value 配置变化，只新建/完成 value，其余 6 阶段复用有效结果，新投影 category/tag_engine/extract_engine/relevance/tags/extractions 完整。

### M2 prompt/配置版本变化不级联下游
- 修复：\`app/ingest.py::stage_versions\` 改为顺序依赖计算并把上游 stage_version 摘要纳入下游版本：
  - \`classify\` → \`relevance/tags/extract/value\`
  - \`tags\` → \`extract/value\`
  - \`extract\` → \`value\`
  - \`relevance\`、\`embedding\` 独立；\`value\` 自身含 rubric/prompt/配置与上游摘要。
  - 因此上游 prompt 常量或配置变化会改变下游 \`stage_version\` → 新 \`stage_key\` 入队，不再被旧 \`stage_key\` 直接命中复用；\`stage_input_hash\` 仍保留上游摘要作为双保险。
- 回归测试：\`test_prompt_version_change_cascades_downstream\` 参数化覆盖
  \`CLASSIFY_PROMPT_VERSION\`（classify/relevance/tags/extract/value）、\`TAGGING_PROMPT_VERSION\`（tags/extract/value）、\`RELEVANCE_PROMPT_VERSION\`（relevance）、\`EXTRACTION_PROMPT_VERSION\`（extract/value）、\`valuation.PROMPT_VERSION\`（value）；
  \`test_config_version_change_cascades_downstream\` 覆盖 \`relevance_body_chars\`、\`max_tags_per_article\`、\`tag_body_chars\`、\`extract_body_chars\`、\`value_body_chars\`、\`local_embed_model\`。

### M3 Reconcile 时区错位
- 修复：
  - \`app/analysis_contract.py\` 新增 \`resolve_timezone()\` / \`parse_local_utc()\`（UTC 与常见 Asia 时区在无 tzdata 的 Windows 上有固定偏移回退）。
  - \`app/reconcile.py\`：DB/API 两种模式都把 UTC 窗口边界转换到 crawler 本地时区后再与 \`articles.updated_at\` 比较；API \`updated_since\` 传本地墙钟并过滤 \`< from\` / 在 \`>= to\` 停止；\`crawl_jobs.created_at\` 按 crawler 时区解析为 UTC 后判断 \`stale\`，修复未来时间误判。
  - 新增 \`--crawler-tz\`（默认 \`CRAWLER_TZ\` 或 \`Asia/Shanghai\`），报告 \`window.crawler_tz\` 输出；\`run_reconcile(..., crawler_tz=...)\` 可注入。
- 回归测试：
  - \`test_reconcile_uses_crawler_local_wall_clock_for_window_and_stale\`：固定 \`NOW=2026-12-30T12:00Z\`，本地 19:00 新鲜文章纳入、前一日本地 19:00（25h 前）排除；本地 19:20 的 queued crawl_job 不误报 stale、2020 旧 job 报 stale。
  - \`test_reconcile_api_mode_uses_crawler_local_window\`：本地 mock HTTP 验证 \`updated_since=2026-12-29 20:00:00\`、本地上界等值行被排除、\`crawler_rows=1\`。

### M4 409 整批重试 / rejected 永久占用契约冲突
- 修复（insight 侧，crawler 侧由另行任务处理）：
  - \`hash_mismatch\` / \`input_parts_mismatch\` 改为逐条 \`status='rejected'\` + 明确 \`reason\` + **HTTP 200**；同批健康事件正常 \`accepted/duplicate/superseded\`，不再整批 409。
  - 所有 rejected 事件不再写入 \`ingest_events\`，不永久占用 \`event_id\`；同一 \`event_id\` 修正后可重新提交并接受。历史遗留 rejected 行在同 \`event_id\` 重试时忽略并清理后重新校验。
  - 仅请求级畸形/不支持的 \`hash_version\`/\`payload_version\` 保留 422（\`42202\`），请求体超限保留 413（\`41301\`）。
  - \`app/main.py\` 移除 409 批次分支；\`app/wire.py\` 移除 40903 映射；README/AGENTS 同步。
- 回归测试：
  - \`test_ingest_hash_mismatch_input_parts_and_unsupported_version\`：hash/input_parts 逐条 rejected 且 200、无阶段/输入/事件落库、修正同 event_id 重发 accepted；不支持版本仍 422。
  - \`test_ingest_mixed_batch_keeps_healthy_events_accepted\`：1 条坏 hash + 1 条健康事件 → HTTP 200，健康 accepted 并建 7 阶段，坏条 rejected 且不落事件/不建阶段。

### S1 Reconcile 跨版本复用误报 stage_incomplete
- 修复：\`app/reconcile.py::build_plan\` 不再用 \`analysis_version\` 精确匹配阶段，而是按 \`(article, content_hash, hash_version, stage, stage_version=当前 stage_versions[stage])\` 取最新非 \`skipped/superseded\` 行判断完成；跨版本复用行被正确识别。
- 回归测试：\`test_reconcile_cross_version_reused_stages_not_false_incomplete\`（部分行保留 \`old-av\` 仍 complete；value stage_version 变旧则准确报 \`stage_incomplete\` 且 missing_stages=['value']）。

### S2 \`/v1/articles\` freshness 字段语义
- 修复：\`app/db.py::attach_freshness\` 将 \`freshness.first_seen_at\` 与 \`freshness.crawler_committed_at\` 诚实返回 \`null\`（insight 事件不携带 crawler \`first_seen_at\`/outbox 提交时间），并额外提供 \`source_updated_at\`；不再把上游 \`updated_at\` 冒充 \`first_seen_at\`。README/AGENTS 已说明；freshness 报表 CLI 仍可通过 \`--crawler-db\` 计算真实 commit。
- 回归测试：\`test_article_api_adds_freshness_metadata_without_breaking_old_fields\` 增加 \`first_seen_at is None\`、\`crawler_committed_at is None\`、\`source_updated_at == article.updated_at\` 断言。

### S3 Freshness 分组计数与指标
- 修复：\`app/freshness.py\` 分组条目新增 \`counts\`（rows/missing_commit/missing_ingest/missing_published/degraded/suspect_published/legacy）与 \`error_rate\`；stage group 的 \`count\`/\`stage_rows\` 改为阶段行数，另给 \`metric_sample_count\`、\`missing\`、\`degraded\`、\`error_count\`、\`error_rate\`、\`status_counts\`；raw/adjusted 都有。
- 回归测试：\`test_freshness_group_and_stage_missing_degraded_error_rates\`（同一 source 完整+degraded/失败阶段：source counts 与 error_rate=0.5，按 engine 分组的 stage count/degraded/missing/error_rate/metric_sample_count 准确）及原有 freshness 测试增加计数断言。

### S4 同秒 \`updated_at\` 乱序
- 修复：\`app/ingest.py::_is_superseded\` 在时间戳相等且 hash/version 不同时：若事件携带可选 \`outbox_seq\`/\`seq\` 则按 seq 大小定向（高 seq 为新）；否则按规范化 \`(content_hash, hash_version)\` 做确定性 tie-break，两种到达顺序收敛到同一目标，旧 hash 不会因后到覆盖新目标。\`source_seq\` 存入事件 \`result_summary\` 供重放比较；\`_latest_generation_event\` 已读取该摘要。当前 crawler 事件未带 seq 时由确定性 tie-break 兜底；未来携带 \`outbox_seq\` 可表达真实保存顺序。
- 回归测试：\`test_same_second_different_hash_converges_deterministically\`（两种到达顺序最终唯一 accepted 为字典序较大目标、无旧目标 queued 阶段）与 \`test_same_second_outbox_seq_overrides_hash_tie\`（seq 优先于 hash tie-break）。

### S5 测试收紧与门禁
- 原 \`test_ingest_hash_mismatch...\` 的宽断言已改为精确断言（逐条 rejected + HTTP 200 + 修正自愈）。
- WP3 测试从 23 项扩展到 **43 项**，覆盖 M1/M2/M3/M4/S1/S2/S3/S4。

## 2. 修改文件

- \`app/analysis_contract.py\`：\`resolve_timezone\` / \`parse_local_utc\`。
- \`app/ingest.py\`：M1 target generation/requeue/投影拒绝；M2 级联 stage_versions；M4 逐条拒绝不落表/历史 rejected 自愈；S4 seq + 同秒 tie-break。
- \`app/db.py\`：S2 freshness 元数据；stage_completed_at 过滤目标版本/非 superseded。
- \`app/reconcile.py\`：M3 crawler 时区（DB/API/crawl_jobs）；S1 跨版本阶段判断；\`--crawler-tz\`。
- \`app/freshness.py\`：S3 分组计数/缺失/降级/error_rate。
- \`app/main.py\`、\`app/wire.py\`：M4 移除 409 批次分支与 40903 映射。
- \`README.md\`、\`AGENTS.md\`：契约/CLI/freshness 说明同步。
- \`tests/test_wp3_{ingest,reconcile,freshness,migration}.py\`：43 项 WP3 测试。
- \`docs/implementation-reports/wp3-insight-report.md\`：修订指针与旧契约更正；本文件为修复报告。

## 3. 最终门禁（清代理变量，\`E:\news-insight\.venv\Scripts\python.exe\`）

| 命令 | 实际结果 |
| --- | --- |
| \`.venv\\Scripts\\python.exe -m pytest -q\` | **647 passed in 76.31s**（既有 604 + WP3 43） |
| \`.venv\\Scripts\\python.exe -m ruff check app tests tools\` | **All checks passed!** |
| \`.venv\\Scripts\\python.exe -m mypy\` | **Success: no issues found in 45 source files** |
| \`pytest tests/test_wp3_*.py -q\`（定向） | **43 passed** |

## 4. 剩余说明/未决

1. **M4 跨服务**：insight 侧已按逐条 rejected + HTTP 200 修正；crawler 侧 \`outbox.py\` 的逐条处理与 409/拒绝策略由 crawler 任务负责（本仓库未修改 \`E:\news\`）。
2. **S2 API 字段**：\`first_seen_at\` / \`crawler_committed_at\` 因事件 payload 不含这些信息，API 返回 null（不伪造）；若需真实值需 crawler 事件扩字段或 insight 读取 crawler DB。Freshness CLI 的 commit 仍通过 \`--crawler-db\` 计算。
3. **M3 时区配置**：\`--crawler-tz\` 默认 \`CRAWLER_TZ\` 或 \`Asia/Shanghai\`，部署 crawler 的 \`TZ\` 若不同需显式传/设 \`CRAWLER_TZ\`。
4. **WP4 仍不在本任务范围**：lease worker/reaper/heartbeat 未实现；reconcile \`--apply\` 仍只幂等入队不投影，queued 阶段需 WP4 或显式投影钩子执行。
5. 未做真实 LLM/生产流量/大规模并发压测；所有证据来自临时 SQLite + TestClient + 本地 \`127.0.0.1\` mock。
