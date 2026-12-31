# WP4 stage_queue 饿死修复：仓库回归测试补充说明（task-67）

- 任务：Timeline `tree-beec32e3d5753222` / shared task `task-67`（为 WP11 `stage_queue` 饿死修复补仓库回归测试）
- 范围：仅修改 `E:\news-insight\tests\test_wp4_stage_queue.py`；未改 `app/stage_queue.py` 或其他业务代码，未触 `E:\news`/生产/DB/`.env`，未提交。
- 依据：`E:\news\docs\implementation-reports\wp4-queue-fix-review.md` §6 建议（补 100 条同事务入队 starvation、keyset 跨页、空/全 blocked 返回 0 测试）。

## 新增测试（3 项，确定性、临时 DB、无网络）

1. `test_claim_100_same_transaction_blocked_rows_do_not_starve_ready`
   - 单次 `ingest_batch` 同事务入队 100 篇文章（100 events accepted，700 个 queued 阶段）；
   - 把 400 个依赖未满足的 `relevance/tags/extract/value` 阶段 `queued_at` 设为更早（`2000-...`），300 个 ready 的 `normalize/classify/embedding` 设为更晚（`2999-...`），使旧的固定 `LIMIT batch*4` 窗口会被 blocked 行占满；
   - `claim_stages(limit=4)` 必须返回 4 个 bucket0 ready 阶段（不领取任何 blocked 阶段），attempt=1/lease_epoch=1/owner 正确，running=4、blocked queued=400；再次 claim 继续返回 4 个不同 ready 阶段，验证不饿死。
2. `test_claim_keyset_pages_past_many_blocked_to_ready_row`
   - 100 篇文章中，198 条 blocked `relevance/tags`（排序靠前）+ 1 篇 chosen 文章的 2 条 ready `relevance/tags`（排序靠后，`queued_at=2999-...`）；bucket0 无可领取行（normalize/embedding succeeded，其余 classify running 带未来 lease，仅 chosen classify succeeded）；
   - 在 `limit=1`（`page_size=64`）下，首次 claim 必须跨过 3 个满页及第 4 页的 blocked 行，准确领取 chosen 的 1 条 ready 阶段；第二次 claim 再跨页领取 chosen 的另一条 ready 阶段，验证 keyset `(order_expr, stage_key)` 无漏/无错领/无重复。
3. `test_claim_empty_and_all_blocked_queues_return_zero_without_writes`
   - 空库（0 阶段）`claim_stages` 返回 `[]` 且不写任何行；
   - 100 条同事务入队后，将 300 条 bucket0 全部置为 `running`（未来 lease），剩余 400 条依赖阶段保持 queued/blocked；`claim_stages(limit=4)` 返回 `[]`，且调用前后所有阶段行 `stage_key/status/lease_owner/lease_until/lease_epoch/attempt` 完全一致，queued 仍为 400（验证终止性与无副作用）。

既有 `tests/test_wp4_stage_queue.py` 中 lease/heartbeat/fencing/reaper/重试/预算熔断/shutdown 等 42 项覆盖保持不变；本次合计 **45 项**。

## 实际执行结果（Python 进程内 `os.environ.pop` 所有含 `proxy` 的键并断言清空）

| 命令 | 真实结果 |
| --- | --- |
| `pytest tests/test_wp4_stage_queue.py -q -k 'same_transaction_blocked or keyset_pages or empty_and_all_blocked'` | **3 passed in 5.28s** |
| `pytest tests/test_wp4_stage_queue.py -q` | **45 passed in 76.38s**，exit 0 |
| `ruff check tests/test_wp4_stage_queue.py app/stage_queue.py` | **All checks passed!**，exit 0 |
| `ruff check app` | **All checks passed!**，exit 0 |
| `mypy app`（项目默认 `files=["app","tools"]` 的 app 子集） | **Success: no issues found in 56 source files**，exit 0 |
| 全仓 `ruff check app tests tools` | exit 1：24 个错误全部在并行新增的 `tools/wp11_perf_harness.py`、`tools/wp1_gold_collect.py` 等无关 tools 文件，本次测试文件无报错 |
| 全仓 `mypy`（app+tools） | exit 1：56 个错误全部在 `tools/wp1_gold_collect.py`、`tools/build_annotation_packets.py`、`tools/run_frozen_baseline.py`、`tools/wp11_perf_harness.py`、`tools/wp11_db_bench.py` 等无关 tools 文件；`mypy app` 通过 |
| 显式 `mypy tests/test_wp4_stage_queue.py`（非项目默认 files 范围） | 报 8 个既有类型提示，均在旧 helper 第 40/185 行（`replace(**dict)`/`deepcopy` 推断），非本次新增测试；本次新增测试无新增 mypy 报错 |

说明：本次未修改业务代码，因此未重新跑全量 pytest（避免与并行 WP 工作区改动混淆）；`test_wp4_stage_queue.py` 自身已全绿。
