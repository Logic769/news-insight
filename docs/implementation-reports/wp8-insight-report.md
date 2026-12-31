# WP8 insight 侧实现报告（task-38）

- 任务：Timeline `tree-beec32e3d5753222` / shared task `task-38`（WP8 insight：表达式索引、offset 短路、只读索引校验、语义去 body）
- 仓库：`E:\news-insight`；开始 HEAD `2a4c55c`（工作区含 WP1–WP4 未提交改动，本任务在其上增量修改）
- 依据：`E:\news\docs\implementation-reports\wp8-db-search-audit.md` §5 P1-A/P1-B、§6/§7；WP4/WP3 复核报告；`E:\news-insight\AGENTS.md`
- 约束执行：未 commit/push/stash/reset/clean；未修改 `E:\news`、生产 `E:\newsdocker\v3`、生产 DB、`.env`；未触达真实网络/LLM；未新增外部依赖；未回显密钥/正文/个人数据。
- 结论：实现完成，新增 29 项测试，全量 `718 passed`（既有 689 + 29），`ruff` / `mypy` 通过；5000 条隔离磁盘基准与 EXPLAIN 前后对照已产出。

## 1. 修改文件

| 文件 | 变更 |
| --- | --- |
| `app/db.py` | `_POST_MIGRATION_SQL` 新增 4 条表达式复合索引；从 DDL 自动解析 `_REQUIRED_INDEXES`；`_missing_schema` 检查缺失索引；`list_analyzed` COUNT 后 `offset>=total` 短路返回空 rows |
| `app/search_semantic.py` | 首轮候选 SQL 去掉 `body/body_norm/title_norm`；新增 `_load_selected_bodies()`，cosine 每类 top-k（含 hybrid 合并）后按入选 ID 分批取回正文/归一系列，再 rerank/score/响应 |
| `tests/test_wp8_insight.py` | 新增 27 项：索引 DDL 精确表达式、旧库缺索引升级幂等、只读缺索引快速失败、只读完整库正常启动、四个过滤场景 EXPLAIN 无 TEMP B-TREE、offset==/>=total 与边界/响应形状、语义新旧实现 18 组等价对照、只取入选正文 trace、不可用行为 |
| `tests/tools/test_wp8_insight_bench.py` | 新增 2 项：基准输出目录守卫、360 条基准端到端结构与无正文报告断言 |
| `tools/wp8_insight_bench.py` | 新增可重复隔离基准（临时库、WP1 5000 条 seed 20261230、确定性 8 维假向量、无网络/模型） |
| `docs/implementation-reports/wp8-insight-report.md` | 本报告 |
| `README.md`、`AGENTS.md` | 最小同步：索引清单/只读校验/offset 短路/语义去 body/基准命令与未完成项 |

## 2. 行为与契约

### 2.1 新增表达式复合索引（additive、幂等）

在 `_POST_MIGRATION_SQL` 新增（表达式复用 `_TIME_EXPR = COALESCE(NULLIF(published_at_utc, ''), published_at)`，与 `_LIST_ORDERS` 逐字一致）：

```sql
CREATE INDEX IF NOT EXISTS idx_analyzed_category_time
  ON analyzed_articles(category, COALESCE(NULLIF(published_at_utc, ''), published_at) DESC, article_id DESC);
CREATE INDEX IF NOT EXISTS idx_analyzed_source_time_id
  ON analyzed_articles(source, COALESCE(NULLIF(published_at_utc, ''), published_at) DESC, article_id DESC);
CREATE INDEX IF NOT EXISTS idx_analyzed_band_time
  ON analyzed_articles(value_band, COALESCE(NULLIF(published_at_utc, ''), published_at) DESC, article_id DESC);
CREATE INDEX IF NOT EXISTS idx_analyzed_industry_time
  ON analyzed_articles(COALESCE(industry, ''), COALESCE(NULLIF(published_at_utc, ''), published_at) DESC, article_id DESC);
```

- 旧索引 `idx_analyzed_source_time` 保留不删（P3 候选清理，不在本任务范围）。
- WP4 的 `analysis_runs`/`analysis_jobs`/`analysis_stage_runs` 迁移、表/列/索引全部保留未动；既有 WP3/WP4 迁移与只读测试全绿。

### 2.2 只读部署必需索引校验

- `_REQUIRED_INDEXES` 由 `_POST_MIGRATION_SQL` 正则解析，不另立第二份清单；后续新增索引自动进入校验。
- `_missing_schema()` 在原有表/列检查外检查 `sqlite_master`（type='index'）；只读库缺任一必需索引时 `init_db()` 启动即抛 `RuntimeError`，消息包含 `索引 <name>` 与“先以可写方式启动一次完成迁移”。
- 可写旧库（缺新索引）启动自动补建，重复 `init_db()` 幂等；只读完整 schema（全部索引齐全）仍正常启动。
- 未改变 `PRAGMA user_version`（仍为检索归一版本 2）与既有迁移顺序。

### 2.3 `list_analyzed` offset 短路

- 在 COUNT（及有日期过滤时的 undated COUNT）与排序键校验之后、分页 SELECT 之前：`offset >= total` 直接返回 `([], total, undated)`。
- `offset == total`、`offset > total`、`total == 0`、`offset >= total` 且带日期过滤时均短路；`offset == total - 1` 边界保持返回最后一行。
- tags 仅依附 rows，空 rows 自然无 tags；HTTP `/v1/articles` 响应形状与 `meta`（total/limit/offset/undated_excluded/as_of/latest_analyzed_at/sort）不变。
- **未做 total+undated 合并**：基准中带日期过滤列表（含两次 COUNT）median 在 1.2–4.2ms，远低于 500ms 目标，无证据表明需要改两次 COUNT；保留原语义，避免不必要改动。

### 2.4 语义检索去 body

- 首轮 SQL 仅 `SELECT` 元数据列 + `e.vector, e.dim`，不再读取 `a.body / a.title_norm / a.body_norm`。
- cosine 计算与每类 top-k（`k=min(per_category, rerank_max_per_category)`）和旧实现完全一致；hybrid 分支仍复用 `db.search_grouped(include_body=True)` 的关键词候选，合并去重逻辑不变。
- 仅对入选（semantic selected）的 article_id 批量 `SELECT article_id, body, title_norm, body_norm WHERE article_id IN (...)`（500 一批），补齐后执行 rerank、`score_article` 与 `include_body` 响应。
- 等价性：`tests/test_wp8_insight.py` 内置改动前实现的测试对照函数，对 18 组场景（默认/include_body/rerank/rerank 失败/每类截断/per_category 上限/分类/来源/行业/日期/最低分/档位/组合/空分类/排序 asc/desc/hybrid/空查询）逐字典比较新旧结果与 rerank docs 完全一致；trace 断言首轮不含 `a.body`，正文查询只带入选 ID。
- 查询嵌入缓存、模型版本键属于 WP7，本任务不引入。

## 3. 隔离基准（真实执行结果）

命令（在 `E:\news-insight`，临时目录由脚本创建并清理）：

```powershell
.venv\Scripts\python.exe tools\wp8_insight_bench.py --rows 5000 --seed 20261230 \
  --iterations 20 --warmup 2 --write-rounds 20 --out-dir .local\wp8-insight-bench
```

- 环境：Windows AMD64，16 CPU，Python 3.14.7，SQLite 3.50.4；WAL，`busy_timeout=30000`；WP1 数据集 5000 条，seed 20261230，digest `sha256:8b039cec612bc99b65b56e3fbd411b6f640c052d75895771c9c1647dc4c4bbab`；确定性 8 维假向量（仅测 DB 热路径，**不是语义质量评估**）。
- 日期窗口：`2026-11-01`–`2026-12-30`（数据集基准日 2026-12-30 往前 60 天）。
- 读取侧对比方式：同一数据集生成两份隔离库，旧库 DROP 4 条新索引并 VACUUM 后测 before；新库保留新索引测 after；两库同源同数据量。
- 报告全文：`.local/wp8-insight-bench/wp8-insight-bench.json` 与 `.md`（仅聚合指标/EXPLAIN/计数，不含标题、正文、URL、筛选值）。

### 3.1 EXPLAIN QUERY PLAN 前后（5000 条磁盘库）

| 场景 | before | after |
| --- | --- | --- |
| filter_category_date | `SEARCH a USING INDEX idx_analyzed_category (category=?) \| USE TEMP B-TREE FOR ORDER BY` | `SEARCH a USING INDEX idx_analyzed_category_time (category=?)` |
| filter_source_date | `SEARCH a USING INDEX idx_analyzed_source_time (source=?) \| USE TEMP B-TREE FOR LAST TERM OF ORDER BY` | `SEARCH a USING INDEX idx_analyzed_source_time_id (source=?)` |
| filter_band | `SEARCH a USING INDEX idx_analyzed_value_band (value_band=?) \| USE TEMP B-TREE FOR ORDER BY` | `SEARCH a USING INDEX idx_analyzed_band_time (value_band=?)` |
| filter_industry | `SCAN a USING INDEX idx_analyzed_recency_utc` | `SEARCH a USING INDEX idx_analyzed_industry_time (<expr>=?)` |
| list_default / list_page10 | `SCAN a USING INDEX idx_analyzed_recency_utc` | 不变（无 TEMP B-TREE） |
| offset_past_end_legacy_select | `SCAN a USING INDEX idx_analyzed_recency_utc` | 不变 |
| semantic_candidates_light / with_body | `SEARCH e USING INDEX idx_embeddings_model (model=?) \| SEARCH a USING INDEX sqlite_autoindex_analyzed_articles_1 (article_id=?)` | 不变 |

结论：四个过滤+时间排序场景均命中对应新索引且不再出现任何 `TEMP B-TREE`；表达式文本与 `_LIST_ORDERS.published_desc` 一致。

### 3.2 DB-only 耗时（ms，20 次采样；median / p95）

| 场景 | before median | before p95 | after median | after p95 |
| --- | ---: | ---: | ---: | ---: |
| list_default | 0.8317 | 1.1159 | 0.7574 | 0.7836 |
| detail | 0.1649 | 0.2186 | 0.2038 | 0.2276 |
| list_page10 (offset 180) | 0.8953 | 1.1126 | 0.7827 | 0.8110 |
| filter_category_date | 4.0304 | 4.9144 | 4.2102 | 5.4421 |
| filter_source_date | 1.4108 | 1.6148 | 1.1999 | 1.3511 |
| filter_band | 1.6959 | 2.3489 | 0.8305 | 0.9234 |
| filter_industry | 3.8470 | 4.1494 | 0.8077 | 0.8639 |
| offset_past_end_new (`offset>=total` 短路) | 0.0067 | 0.0081 | 0.0114 | 0.0121 |
| offset_past_end_legacy_select（旧路径等价 SELECT） | 0.2393 | 0.2546 | 0.1498 | 0.1661 |
| semantic_candidates_light（新 SQL，不含 body） | 40.7532 | 48.3082 | 38.7303 | 42.1747 |
| semantic_candidates_with_body（旧 SQL，含 body） | 89.6379 | 103.8420 | 68.0722 | 87.0729 |
| keyword_2char（补贴） | 43.3214 | 48.1606 | 36.1504 | 45.6883 |
| keyword_4char（专精特新） | 41.6145 | 48.9937 | 38.8817 | 47.4769 |
| keyword_no_result | 20.3985 | 23.0627 | 17.4964 | 22.4867 |
| batch_write_10（10 篇 save_analysis + commit） | 6.7838 | 8.9256 | 7.3852 | 9.9957 |

解读（如实）：

- **新索引明确收益**：`filter_band` median -51%，`filter_industry` -79%，`filter_source_date` -15%；p95 均下降；查询计划从 TEMP B-TREE/全表索引扫描变为单索引扫描。
- **offset 短路**：同轮 after 中 `offset_past_end_new` median 0.0114ms vs 旧路径等价 SELECT 0.1498ms（约 13×）；旧路径 COUNT 之外还要执行深 OFFSET 分页 SELECT。两轮基准中 short-circuit 本身均在 0.007–0.014ms 量级（before/after 同代码差异为噪声），旧 SELECT 0.15–0.26ms。
- **语义候选 SQL**：同轮 after 中不含 body 38.73ms vs 含 body 68.07ms（约 -43%）；before/after 绝对值受磁盘文件布局/缓存影响，但同库同轮对比 consistently 轻量查询更快；完整语义检索还包含 Python cosine、每类 top-k 后按入选 ID 取正文、rerank（未用真实模型测）；audit 内存投影 34.67→16.21ms 未在本机磁盘基准复现（本实现元数据+vector 行仍占主要成本，且无 ORDER BY，优化来自不读 body 减少读取/内存，而非恒定的 2×）。
- **category+date 残余风险**：EXPLAIN 已消除 TEMP B-TREE，但磁盘中位数 4.03→4.21ms（p95 4.91→5.44ms）略慢；另一日期窗口（2026-10-01–11-30）也观察到同类持平/略慢。原因：过滤按展示墙钟日 `_DAY_EXPR`，新索引按真实时刻排序，需要回表逐行判断日期；旧索引 `(category, published_at DESC)` 可先按墙钟缩小/排序候选。两轮 benchmark 均远低于 500ms 目标；若后续有生产日期窗口证据，可评估覆盖 `_DAY_EXPR` 的复合索引或按筛选选择性切换旧索引，不在本次最小改造中加更多索引。
- **写放大**：`batch_write_10` median 6.78→7.39ms（+8.9%），p95 8.93→10.00ms（+12%）；库文件 46,137,344 → 48,271,360 bytes（+2,134,016 bytes，+4.62%），索引迁移 `init_db` 75.15ms（5000 条隔离库）。生产锁时间/长期写放大需在备份副本另测（未执行）。
- **未变场景波动**：list_default/list_page10/keyword/detail 的少量前后差异来自两份临时库文件布局/缓存，并非查询代码变化；detail 与语义候选 SQL 计划未变。

### 3.3 正确性断言（基准内实际执行）

- 默认列表全量分页（limit=200）拼接 ID 序列 == SQL 排序快照；无重复/无漏行；page10（offset=180）== 快照切片；limit 1/20/100/200 首页一致；offset==total 与 total+1 返回空 rows 且 total 保持。
- tie-breaker：45 组同时间行（最大 3 行）全部按 `article_id DESC`；排序稳定。
- 过滤：category+date（375 行，undated_excluded=2）、source+date（28 行）、band high（797 行）、industry（524 行）分页/排序/total/undated_excluded 与独立 SQL 严格相等；空 category 过滤返回 0。
- 列表/详情一致性：title/source/url/published_at(published_at_utc)/category/value_score/value_band 一致；列表不含 body/body_html，详情含 body。
- 关键词：2 字（补贴）499 条、4 字（专精特新）619 条、无结果词 0 条；默认响应不含 body；无结果形状完整。
- 语义候选：不含 body 与含 body 两种 SQL 的 5000 条元数据逐条相等（24 列）；轻量查询不读取 body 列。
- 权限隔离：两个临时用户的收藏/浏览历史/搜索历史互相隔离，未知用户为空。
- 批写：20 轮 × 10 篇 = 200 行写入成功；重放同批 ID 行数不变、tags 替换不累积、extractions 存在。

## 4. 测试与全量门禁（真实结果）

### 4.1 新增测试

- `tests/test_wp8_insight.py`：27 passed（索引 DDL/表达式、旧库升级与幂等、只读缺索引/完整库、四场景 EXPLAIN 无 TEMP B-TREE、offset 边界/API 形状、语义 18 组新旧等价、只取入选 body trace、不可用行为）。
- `tests/tools/test_wp8_insight_bench.py`：2 passed（目录守卫、360 条小数据集端到端基准结构与无正文报告）。
- 基准脚本功能测试与 5000 条实跑均通过全部正确性断言。

### 4.2 全量门禁（已执行）

宿主环境代理变量包含畸形 `NO_PROXY` 片段，直接运行会令 httpx 构造客户端抛 `InvalidURL: Invalid port: ':1]'`（与本次改动无关；不联网单测亦受影响）。按任务要求清除全部大小写代理变量后在 Python 进程内运行：

```powershell
$env:PYTHONUTF8='1'
.venv\Scripts\python.exe -c "import os,sys,pytest; [os.environ.pop(k,None) for k in list(os.environ) if 'proxy' in k.lower()]; sys.exit(pytest.main(['-q']))"
```

结果（全部通过）：

- `pytest -q`：**718 passed**（既有 689 + 新增 29），耗时 128.03s
- `ruff check app tests tools`：All checks passed!
- `mypy`：Success: no issues found in 50 source files
- 未执行真实 LLM/真实网络/生产 DB/HTTP 20 并发验收（不在本任务授权范围；见未完成项）

## 5. 未完成项 / 残余风险 / 需业务决策

1. **FTS5 不默认引入**：5000 条磁盘基准关键词 median 36–46ms、p95 46–53ms，未触发审计的 P2 条件（隔离磁盘+HTTP 关键词 P95 > 300ms）；未评估中文 query gold set、FTS 建表/回填/双写成本；HTTP/20 并发与数据增长后需重新判断。
2. **query embedding 缓存留 WP7**：本任务不改 `search_semantic` 的 query embed 调用；模型版本键/TTL/失效由 WP7 定义。
3. **profile 缓存待证据**：未实现登录态画像缓存；需要登录态 HTTP 基准（500 收藏/500 历史）证明 P95 超标后再做（并保持 `relevance`/`profile_reason` 契约）。
4. **category+date 磁盘略慢**：见 §3.2，TEMP B-TREE 已消除但部分日期窗口不降反略升；如生产证据显示该场景为主力且超目标，可评估覆盖 `_DAY_EXPR` 的索引或按查询选择性切换旧索引（本次未加无证据索引）。
5. **真实 HTTP/并发/长时间稳态未测**：本基准是单线程 DB-only；PDF 20 并发/2 小时/WP9 契约验收由 WP11/隔离环境负责；语义质量必须用真实模型向量另测，本基准假向量不能代表召回质量。
6. **生产迁移/写放大未测**：仅在隔离 5000 条库测得 init_db 75ms、+2.13MB、10 条批写约 +9%；生产备份副本迁移锁时间、WAL checkpoint、长期写放大需另行批准。
7. **total+undated 合并未做**：当前两次 COUNT 成本低（带日期过滤列表 median 1.2–4.2ms），无必要证据；保留语义与实现。
8. **旧索引未删**：`idx_analyzed_source_time` 等保留；单列/重叠索引清理留 P3 后续评估。

## 6. 回滚

- 纯代码/索引 additive：回滚代码即可恢复旧查询；新索引对旧代码无依赖（可保留），如需彻底回退在备份副本确认后 `DROP INDEX` 四条新索引（不影响表/列/数据/WP3/WP4 对象），或恢复备份副本/旧镜像。
- 语义去 body 等价性由 18 组新旧对照固定；回滚 `app/search_semantic.py` 与 `app/db.py` 的本次改动即可，库无需迁移回退。
- 未修改 `user_version`；旧镜像读新库时新索引被忽略，无向前兼容破坏。

## 7. 报告与证据位置

- 基准 JSON/Markdown：`.local/wp8-insight-bench/wp8-insight-bench.json`、`.local/wp8-insight-bench/wp8-insight-bench.md`（本地忽略目录，不在提交内；只含聚合指标/EXPLAIN/计数）。
- 测试：`tests/test_wp8_insight.py`、`tests/tools/test_wp8_insight_bench.py`。
- 代码：`app/db.py`、`app/search_semantic.py`、`tools/wp8_insight_bench.py`。
