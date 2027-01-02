# news-insight

把 [news-crawler](../news) 抓到的新闻，变成**结构化、可查询的情报**：

1. **分大类** —— 每篇新闻先归入唯一的一个一级大类（项目申报 / 行业政策 / 人才申报 / 企业资质申报 / 资金补贴 / 其他）；
2. **打标签** —— 再**只在该大类允许的标签**里做闭集多标签打标，模型不许自己造标签；
3. **抽关键线索** —— 按文章大类命中对应 schema 后，进入 schema 驱动的事实抽取：项目申报看申报主体/材料/截止时间/资助额度/申报渠道，行业政策看文号/政策类型/施行日期/有效期/主要举措，人才申报、企业资质、资金补贴也各有自己的字段；
4. **出准备清单** —— 把抽到的事实按申报执行顺序排成可直接照做的清单（确认项目 → 核对资格 → 备材料 → 系统填报 → 截止提交），每条标注原文依据或「流程建议」；
5. **落库 + 出接口** —— 结果存独立 SQLite，通过 HTTP API 查询，供后续业务系统消费；
6. **推提醒** —— 新分析出项目申报类公告时写入站内通知，前端铃铛展示未读角标，点开直达详情。

它不抓网页、不解析正文、不碰爬虫的数据库。与 news-crawler 之间只有一条 HTTP 契约。

```
news-crawler (GPL-3.0)                    news-insight (MIT)
┌──────────────────────┐   GET /v1/articles   ┌────────────────────────────┐
│ GNE 抽取 + SQLite     │ ───────────────────► │ 一级分类（单选 6 类）        │
│ FastAPI /v1          │   GET /v1/articles/{id}│   └─► tag（类内闭集多标签） │
│ /app/data/news.db    │                      │        └─► 标签命中 schema？ │
│                      │                      │             └─► extract     │
└──────────────────────┘                      │ → insight.db（独立文件）     │
                                              │ → HTTP API :8020            │
                                              └────────────────────────────┘
```

## 为什么不写成爬虫项目里的一个模块

| 关注点 | news-crawler | news-insight |
| --- | --- | --- |
| 职责 | 抓取、正文抽取、去重 | 语义标注、结构化抽取 |
| 依赖 | lxml / Playwright | LLM API |
| 写库 | `news.db`（单 worker 写入） | `insight.db`（另一个进程，另一个文件） |
| 失败影响 | 抓不到新闻 | 分析结果缺失，可重跑 |
| 许可证 | GPL-3.0 | MIT |

两个进程写同一个 SQLite 文件会制造 `database is locked`，这也是本项目把结果放在独立库文件的原因。关联靠 `article_id`（上游 `id`）。

## 快速开始

```bash
cp .env.example .env        # 填 LLM_API_KEY；不填也能跑（降级为规则引擎）
docker compose up -d --build
curl http://localhost:8020/health

# 配了 INSIGHT_API_KEY 后，除 /health 与 /docs 外都要带 key
KEY=your-insight-key
curl -X POST "http://localhost:8020/v1/analyze?limit=10" -H "X-API-Key: $KEY"
# 长批次用异步作业：202 立即返回 job_id，轮询 /v1/jobs/{id}
curl -X POST "http://localhost:8020/v1/jobs" -H "X-API-Key: $KEY" -H "Content-Type: application/json" -d '{"limit":1000}'
curl "http://localhost:8020/v1/extractions?schema=project_application&due_before=2026-06-30" -H "X-API-Key: $KEY"
```

几个默认值值得先知道：

- **端口只绑 `127.0.0.1`**。`POST /v1/analyze` 会花 LLM 额度，不该默认暴露给局域网。要让别的机器访问，设 `INSIGHT_BIND=0.0.0.0`，**并先配好 `INSIGHT_API_KEY`**。
- **数据落在命名卷 `insight_data`**。bind mount 的 `./data` 由 docker daemon 以 `root:root` 创建，而容器以 uid 10001 运行，Linux 上首次启动会因 SQLite 无法读写而崩溃循环。想直接看 `insight.db`：`mkdir -p data && sudo chown 10001 data`，再设 `INSIGHT_DATA_DIR=./data`。
- **API 默认 8 个 uvicorn worker**（`INSIGHT_API_WORKERS`，仅 `docker compose` 默认值；直接 `docker run` 仍为 1）。多 worker 用于把 20 并发混合查询的 p95 压到 3 秒内；分析批次通过 `DATA_DIR/.insight.analyze.lock` 跨进程串行，不会因为多 worker 重复消耗 LLM。
- **非容器启动的数据路径**：不再默认写 `/app/data`。`DATA_DIR` 显式设置时用它（库为 `$DATA_DIR/insight.db`）；否则 `INSIGHT_DB` 指定的文件即数据库（`data_dir` 取其父目录）；否则仅 POSIX 且 `/app` 可写时用 `/app/data`，其他情况落到当前目录 `./data`。两者同时设置时 `DATA_DIR` 优先。
- **生产 fail-closed**：`APP_ENV=production` 时必须同时满足 `INSIGHT_REQUIRE_AUTH=1`、`NEWS_SOURCE_MODE=live`、`NEWS_API_KEY` 非空，任一不满足启动即报错并列出缺少项；默认 `development` 保持旧行为。

不启动爬虫也能验证：`NEWS_SOURCE_MODE=demo` 时使用 `fixtures/articles.json` 的内置新闻（含两篇申报公告、一篇降准、一篇融资）。

### 三种数据源模式

| 模式 | 行为 |
| --- | --- |
| `auto`（默认） | 先请求爬虫 `/v1`；连不上则回退内置演示数据，并在 `/v1/runs` 里记录实际模式 |
| `live` | 只走真实上游，失败直接报错（生产用） |
| `demo` | 完全不联网（CI / 演示用） |

### 接真实上游（示例：项目申报公告站点）

上游 [`news-crawler`](https://github.com/Logic769/news-crawler) 先按站点配置抓一批进 SQLite，再让本服务读它的 `/v1`。真实站点配置只放本地 `sources.local.json`（已被 `.gitignore` 忽略），不要提交：

```jsonc
// sources.local.json —— 站点配置（本地私有，不进 Git）
{
  "name": "example_notice",
  "list_url": "https://example.com/notice/",
  "item_xpath": "//table[contains(@class,'notice-list')]/tr",
  "title_xpath": ".//a/@title",
  "url_xpath": ".//a/@href",
  "date_xpath": ".//td[contains(@class,'date')]",
  "date_format": "%Y-%m-%d",
  "article_title_xpath": "//h1[contains(@class,'article-title')]/text()"
}
```

两个坑（一个已在代码里处理，一个靠配置约定）：

- 有些站点的 `<title>` 是站点名，真标题在正文 `h1` 里：配置 `article_title_xpath`，推荐以 `/text()` 结尾（写元素节点也能兜底，但不要用 `string()`，它只返回第一个字符）；
- 上游 `/v1/articles` 的 `order` 只接受 `published_desc` / `published_asc` / `updated_desc`，传别的会 422（本服务已固定用 `published_desc`）。

跑通后：

```bash
curl -s -X POST -H "X-API-Key: $INSIGHT_API_KEY" \
  "http://127.0.0.1:8020/v1/analyze?limit=10&force=true"
# {"mode":"live","scanned":10,"analyzed":10,"errors":0,"tag_engines":{"llm":10,"rules":0}}

curl -s -H "X-API-Key: $INSIGHT_API_KEY" "http://127.0.0.1:8020/v1/extractions?field=deadline"
# 申报截止日按区间右端取值：2025年11月25日17:00至2025年12月1日9:00 → 2025-12-01
```

### LLM 配置

任何 OpenAI 兼容接口都行：

```bash
# DeepSeek
LLM_BASE_URL=https://api.deepseek.com
LLM_MODEL=deepseek-chat

# 本地 Ollama（注意容器内不能写 127.0.0.1）
LLM_BASE_URL=http://host.docker.internal:11434/v1
LLM_MODEL=qwen2.5:7b
LLM_API_KEY=ollama
```

**没有 LLM_API_KEY 时**：打标降级为关键词规则（`engine=rules`），申报抽取降级为正则 + 日期归一（`engine=rules`，置信度 0.4~0.5）。这不是替代方案，只是让流水线在没凭证时也能端到端跑通、便于验证部署；生产请配置模型。

**成本/延迟预算与可观测性（WP2）**：

- `LLM_KILL_SWITCH=1` 关闭所有 LLM 请求并走既有规则/确定性降级（不伪造成 LLM 成功）；
- 单价来自版本化 `LLM_PRICING_FILE`（默认 `app/vocab/llm_pricing.json`，默认 models 为空）或 `LLM_PRICE_*_PER_MTOK` 环境变量；provider usage 优先，缺失时按字符估算并标 `estimated=true`；无有效版本价格时 `cost=NULL`，不计费；
- 预算：`LLM_BUDGET_*_SOFT/HARD` 支持 global / daily（UTC 日）/ job，`LLM_BUDGET_*_MAX_ATTEMPTS` 为不依赖价格的物理 attempt 硬上限（0=关闭）。配置了 hard 成本预算但无有效价格、存在未定价 attempt 或币种不一致时 fail-closed 阻止新请求并返回明确原因（如 `budget_pricing_missing`）；hard budget 在批次中途触发时只提交已完成文章，当前/剩余文章不落库，job 回写 `queued` 并可用 `POST /v1/jobs/{id}/resume` 恢复；
- 熔断：`LLM_CIRCUIT_*` 按进程内错误率窗口打开，冷却后只放行一个 half-open 探针（多 worker 不共享状态）；
- 观测：匿名 `GET /health` 只返回 `status/version/auth_enabled/llm_enabled/news_source_mode` 最小存活字段；详细 `llm_metrics`（30 秒进程内缓存，避免匿名健康检查每次全量聚合 24h 遥测）与 `embedding`/`stage_runtime` 聚合改由需管理员或服务 API key 的 `GET /v1/health/details` 返回；`GET /v1/stats/llm?hours=24` 继续暴露阶段耗时分位数、attempts、tokens、fallback、队列/最老等待、cache hit、provider 与预算状态（并追加 WP4 `stage_queue` 子对象，保留旧 `queue`）；遥测表不存 prompt/正文/key，`runs.detail` 与 job error 落库/输出均脱敏；遥测表随 `RETENTION_DAYS` 一并清理；
- 报表：`python -m app cost-report --days 7 --group-by date,job,stage,engine,model [--since YYYY-MM-DD] [--job ID]` 输出分组总额、每成功条成本、估算比例与缺失标注。

### 吞吐与保留

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `ANALYZE_CONCURRENCY` | 100 | 同时在途的文章数（1–200）；每篇最多 5 次自动 LLM 调用（组合分类 1 + 语义相关性 1 + 打标 1 + 抽取 1 + 价值分 1；`other` 为 2 次）；清单按需 POST 生成时额外 1 次 |
| `ANALYZE_WRITE_BATCH` | 50 | 主线程每 N 篇提交一次 SQLite 事务 |
| `ANALYZE_MAX_PENDING_JOBS` | 50 | 异步作业排队上限（queued + running），超过 `POST /v1/jobs` 返回 429 |
| `IDEMPOTENCY_TTL_SECONDS` | 86400 | WP9 `Idempotency-Key` 成功响应缓存 TTL（秒，1–604800，默认 24h）；过期自动按未命中处理并由 prune 清理 |
| `INSIGHT_API_WORKERS` | 8（compose）/ 1（docker run） | API 的 uvicorn 进程数；只影响 HTTP 并发，不影响分析吞吐 |
| `NEWS_DETAIL_CONCURRENCY` | 16 | 从上游补正文的并发请求数（1–64） |
| `APP_ENV` | development | 可选 `development`/`production`/`test`（未知值告警并按非 production 处理）；`production` 时启动前 fail-closed：必须同时满足 `INSIGHT_REQUIRE_AUTH=1`、`NEWS_SOURCE_MODE=live`、`NEWS_API_KEY` 非空，否则拒绝启动（错误只列出缺少项，不回显密钥值） |
| `DATA_DIR` / `INSIGHT_DB` | 见说明 | 数据目录/库文件解析：`DATA_DIR` 显式优先（库为 `$DATA_DIR/insight.db`）；否则 `INSIGHT_DB` 指定库文件（`data_dir` 取其父目录）；否则 POSIX 且 `/app` 可写时 `/app/data`，其余回退当前目录 `./data`；两者同时设置时 `DATA_DIR` 优先 |
| `LLM_MAX_CONCURRENCY` | 100 | 供应商侧同时请求上限（1–200）；超过时本地排队，用于避免瞬时打爆网关 |
| `LLM_KILL_SWITCH` | 0 | `1` 时关闭全部 LLM 请求，各阶段显式降级为规则/确定性路径 |
| `LLM_KILL_SWITCH_{CLASSIFY,RELEVANCE,TAGS,EXTRACT,VALUE}` | 0 | 单阶段 LLM kill switch（与全局 `LLM_KILL_SWITCH` 取或）：`1` 只阻止该阶段新的 LLM 调用并走规则/确定性降级，仍写入真实 engine/fallback_reason，不伪装成 LLM 成功；未知阶段只受全局开关控制 |
| `LLM_ROUTE_{CLASSIFY,RELEVANCE,TAGS,EXTRACT,VALUE}` | 空 | 阶段路由计划别名：仅当显式设置时优先于对应主变量（`CLASSIFY_ENGINE_MODE`/`RELEVANCE_ENGINE_MODE`/`TAGS_ENGINE_MODE`/`EXTRACTION_ENGINE_MODE`/`VALUE_ENGINE_MODE`，主变量默认 `legacy`）；classify/relevance/tags/value 可选 `legacy`/`shadow`/`rules`，extract 可选 `legacy`/`shadow`/`hybrid`；别名留空回退主变量，非法值告警并回退 `legacy`（不会隐式升级到 rules/shadow/hybrid） |
| `LLM_RETRY_AFTER_MAX_SECONDS` | 30 | 429 `Retry-After` 允许的最大等待秒数（1–86400）；超过上限不再提前重试，按当前失败结束并保留 `retry_after`；非数值/越界回退 30 |
| `LLM_PROVIDER` | 空 | 成本账本 provider 标签；留空时由 `LLM_BASE_URL` 的 host 派生（不存完整 URL/路径/密钥）。显式值需为 1–64 位小写 `[a-z0-9][a-z0-9._-]*` 且非 `sk-`/`token`/`secret` 等敏感形态，非法值告警并回退 host |
| `LLM_PRICING_FILE` / `LLM_PRICE_*_PER_MTOK` | 空 / 0 | 版本化价格表路径与环境变量单价（每百万 token）；无有效版本/模型价格时不计算 cost |
| `LLM_BUDGET_{GLOBAL,DAILY,JOB}_{SOFT,HARD}` | 0 | 全局/UTC 日/单 job 预算阈值（0=关闭）；soft 仅告警，hard 阻止新请求 |
| `LLM_BUDGET_{GLOBAL,DAILY,JOB}_MAX_ATTEMPTS` | 0 | 不依赖价格的物理 attempt 硬上限（0=关闭） |
| `LLM_CIRCUIT_BREAKER_ENABLED` / `LLM_CIRCUIT_{MIN_REQUESTS,ERROR_RATE,WINDOW_SECONDS,COOLDOWN_SECONDS}` | 1 / 5 / 0.6 / 60 / 30 | 进程内供应商错误率熔断（cooldown 后单探针 half-open） |
| `RETENTION_DAYS` | 90 | 分析结果、WP2 遥测、WP7 派生缓存、WP3/WP4 输入快照（`analysis_article_inputs`，含正文/标题/URL）、阶段/运行账本（`analysis_stage_runs`/`analysis_stage_results`/`analysis_runs`/`ingest_events`）与 `operation_logs` 的保留天数（0–3650，0 = 不自动清理）；启动时和每次成功分析后执行硬删除。活跃阶段（`queued`/`running`/`retryable`）与仍在保留期内的当前投影所引用的输入/结果/事件不删；`sessions` 中已过期或已撤销的行无条件清理 |
| `INGEST_SEQ_STATE_RETENTION_DAYS` | 180 | `ingest_article_seq_state` 水位保留天数；实际窗口取 `max(RETENTION_DAYS, 本值)`，且仍有保留的 `ingest_events`、活跃阶段或当前投影引用的文章水位不删；dry-run 与真实 prune 使用同一判定 |
| `USER_SEARCH_HISTORY_RETENTION_DAYS` | 180 | `user_search_history` 全局保留天数（不依赖用户再次搜索；沉默用户旧查询由 prune 清理；`RETENTION_DAYS=0` 时仍清理，dry-run 只读计数） |
| `STAGE_WORKER_HEARTBEAT_RETENTION_DAYS` | 7 | `stage_worker_heartbeats` 已停止/过期行保留天数；活跃且心跳新鲜的 worker 不删；`RETENTION_DAYS=0` 时保留全部 |
| `EXTRACTION_SHADOW_RETENTION_DAYS` | 7 | `extraction_shadow/shadow-YYYY-MM-DD.jsonl` 文件保留天数；prune 与 dry-run 均纳入（dry-run 不删文件），独立于文章保留期 |

清理也可手动触发：

```bash
docker compose run --rm insight python -m app prune --dry-run   # 先看会删多少
docker compose run --rm insight python -m app prune --vacuum    # 删除并回收磁盘
```

## HTTP API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 匿名存活/健康检查（无需鉴权，不回显内网地址或运行详情）；仅返回 `status/version/llm_enabled/news_source_mode/auth_enabled`，保持 Docker `HEALTHCHECK` 与既有 readiness/客户端探测兼容 |
| GET | `/v1/health/details` | 详细健康聚合（需管理员或服务 API key；无鉴权本地模式保持开放）：返回旧 `/health` 的兼容结构 `data.{llm_kill_switch,llm_metrics,embedding,stage_runtime}`，30 秒进程内缓存，不回显 key/DB 路径/`news_base_url` |
| GET | `/v1/stats/llm?hours=24` | 与 `/health` 同构的完整 LLM 成本/延迟/队列/熔断/预算统计（无 article_id/job_id/trace_id 等高基数 label）；追加 `stage_queue`（阶段队列 counts/by_stage/pending/oldest_queued_wait_seconds/next_retry_at/active_leases/runs） |
| POST | `/v1/auth/login`、`GET /v1/auth/me`、`POST /v1/auth/logout`、`POST /v1/auth/password` | 本地账号：登录发数据库会话 Token（`Authorization: Bearer`）、查当前用户、登出、改密（需原密码，新密码≥8位且含大小写/数字/特殊字符） |
| GET/PATCH | `/v1/me/profile`、`/v1/me/favorites`、`/v1/me/history`、`/v1/me/preferences` | 个人中心：资料、收藏（增删查）、浏览历史（倒序/清空）、关注领域与推送偏好 |
| POST | `/v1/me/favorites/batch-delete` | WP9 批量取消收藏（登录用户）：body `{"article_ids": ["..."]}`，1–100 个 ID（超限 422 `batch_too_large`/业务码 42203），按首次出现去重；单事务 `BEGIN IMMEDIATE` 整批提交/回滚；每项返回 `status/removed/removed_count/code/retryable`（`removed/already_absent/invalid`），顶层返回 `requested_count/unique_count/removed_count/not_removed_count/failed_count/favorite_total/idempotent_replay` 与 `meta.favorite_total/meta.count`。支持 `Idempotency-Key` 重放（`Idempotent-Replayed: true`）与 409 `idempotency_key_conflict`；数据库忙/只读整批回滚返回 503（`db_busy` Retry-After 1 / `db_readonly` Retry-After 60） |
| GET/POST/DELETE | `/v1/me/search-history`、`/v1/me/search-history/{id}`、`/v1/me/search-history/{id}/click` | 搜索历史：倒序列表（`limit`≤200、`offset`）、手工补录一次、删除单条、清空；`{id}/click` 把点击的文章回填到该条记录，供个性化画像加权。**`GET /v1/search` 会自动留痕**（登录用户，10 分钟内同词只更新时间与结果数），响应 `meta.search_history_id` 就是这次记录，前端点结果时带上它即可闭环归因 |
| GET/POST/PATCH/DELETE | `/v1/admin/users`、`/v1/admin/users/{id}`、`/v1/admin/users/{id}/reset-password`、`/v1/admin/sites`、`/v1/admin/stats`、`/v1/admin/operation-logs` | 管理员：用户/站点 CRUD、重置密码、统计看板、操作日志；登录管理员不能禁用/降级自己，服务级 API key 等同超级权限；`admin/sites` 代理 news-crawler 的 `/v1/admin/sites`（写前由爬虫备份配置，接口型源只能改非接口字段）；`admin/stats` 的每日趋势、任务数与成功率均按近 N 天（本地日）统计 |
| POST | `/v1/analyze?limit=10&force=false` | 跑一批：拉取 → 打标 → 抽取 → 入库（同步兼容接口，`limit` 上限 50） |
| POST | `/v1/ingest/articles` | WP3 服务级幂等入站：请求体 `{"schema_version":1,"events":[...]}`（单批 ≤100，体积 ≤8MiB），重算校验 `news-analysis-input-v1` 的 `content_hash`/`input_parts`；只入队阶段、不调用 LLM、不创建旧 `analysis_jobs`；逐条返回 `accepted/duplicate/superseded/rejected`。**hash/input_parts 不一致按条 rejected 且 HTTP 200（不落不可变 `ingest_events`，修正同 `event_id` 可重发）**，同批健康事件正常 `accepted/duplicate/superseded`；仅请求级畸形/不支持的 hash/payload 版本保留 422（`42202`）、请求体超限 413（`41301`）；仅服务 API key 可调用（未配置 key 的本地模式例外） |
| GET | `/v1/ingest/capabilities` | WP2 版本协商能力声明（服务级 API key，与 ingest 相同鉴权）：`service=news-insight`、`schema_versions=[1]`、`payload_versions=[1,2]`、`ordering=outbox_seq`、`max_body_bytes`（默认 8388608，`INSIGHT_MAX_BODY_BYTES` 可覆盖）、`max_events_per_batch=100` |
| GET | `/v1/ingest/readiness` | WP2 只读 readiness 门禁（服务级 API key）：校验 DB 可读、ingest 能力、`STAGE_QUEUE_MODE=worker` 与 `stage_worker_heartbeats` 新鲜心跳、队列积压/消费、投影进展、窗口内 failed stage 阈值及活跃 legacy `analysis_jobs`；就绪 200，未就绪 503 `{"code":50301,"msg":"ingest 未就绪","data":{ready:false,reasons:[...],checks:{...},thresholds:{...}}}` |
| GET | `/v1/search?q=&category=&industry=&source=&published_from=&published_to=&sort=&per_category=&include_body=&min_relevance=&value_band=` | 检索：结果按 6 大类分组、类内按所选 `sort` 排序（**排序全部在后端算完**，前端只渲染）；`q` 必填 1–100 字；登录用户的这次检索会被自动记入搜索历史，响应 `meta.search_history_id` 供点击归因；可选 `mode=semantic|keyword`（默认 `SEARCH_MODE`），语义检索见「语义检索（V3 新增）」 |
| POST | `/v1/jobs` | 提交异步分析作业，202 返回 `{"code": 0, "msg": "ok", "data": {"id": ..., "idempotent_replay": false}}`（`idempotent_replay` 为 additive 字段，旧客户端可忽略）；body `{"limit":1000,"force":false,"concurrency":100}`，`limit` 上限 10000；排队超过 `ANALYZE_MAX_PENDING_JOBS` 返回 429 `too_many_jobs`（`Retry-After: 2`）。支持 `Idempotency-Key`：同 key 同 body 在 TTL 内（包括首个 job 已终态）重放同一 job_id 的 202 响应，`idempotent_replay=true` + `Idempotent-Replayed: true`，不新建 job、不重复 LLM；同 key 不同 body 返回 409 `idempotency_key_conflict` |
| GET | `/v1/jobs`、`/v1/jobs/{job_id}` | 作业列表与状态（`queued`/`running`/`succeeded`/`failed`，含结果统计；error 输出前脱敏）；列表支持 `limit`、`offset`、`status`（白名单 `queued/running/succeeded/failed/cancelled`，非法值 422 validation_error）并返回 `meta:{total,count,limit,offset,has_more,total_scope:"exact",as_of}`；仅管理员或有效服务级 API key 可读（普通登录用户 403，无鉴权本地模式保持开放）；WP4 只追加兼容字段 `analysis_run_id/run_uid/progress/attempts/retry_after_at/retry_after_seconds/partial/degraded/error_category/heartbeat_at`（旧 job 为 null/0/false）；`POST /v1/jobs/{job_id}/resume` 恢复被预算/熔断暂停的 queued 作业，不可恢复返回 409 `job_not_resumable`/40903，不存在返回 404 `job_not_found`/40403 |
| GET | `/v1/articles?...&include_highlights=true` | `include_highlights` 默认 `false`：v2 激活时仅 `value_band=high` 的文章附 `highlights`（要素摘要；legacy 下仍按 `relevance_score ≥ 0.8`），列表默认不带该字段以节省带宽 |
| GET | `/v1/articles?tag=project_application&limit=20&sort=value_score_desc` | 已分析文章列表，可按标签、大类（`category=funding_subsidy`）、受控行业（`industry=new_energy`）、服务端价值档位（`value_band=high|medium|low`）或旧阈值（`min_relevance=0.5`，0–1）过滤（AND 组合）；`category`、`industry` 均可重复或逗号分隔；`sort` 支持 `published_desc/asc`、`updated_desc`、`confidence_desc/asc`、`value_score_desc/asc`（v2 文章价值分）、`relevance_score_desc/asc`（文章级旧语义评分，v2 下映射价值分）与 `relevance_desc/asc`（用户画像相关度，只在前 2000 条候选内计算，`offset+limit` 超过时 422）；每项含 `relevance`（0–1，画像分）、`profile_reason`（画像排序理由）、`value_score`/`value_band`/`category_fit`/`score_version`，以及兼容字段 `relevance_score`、`relevance_reason`（v2 激活时兼容映射为价值分/价值理由） |
| GET | `/v1/search?q=申报&category=project_application&industry=new_energy&per_category=20&include_body=false&source=&published_from=&published_to=&sort=relevance&value_band=high` | **检索**：结果按 6 大类分组、类内按所选 `sort` 排序（默认按查询相关度 `relevance` 降序；排序全部在后端算完，前端直接渲染；详见下节）。`sort` 取 `relevance`/`published_desc`/`published_asc`；`category`、`industry` 与 `source` 均可重复或逗号分隔；`value_band=high|medium|low` 按服务端价值档位过滤；`min_relevance` 兼容旧客户端（v2 下按 `value_score` 过滤，legacy 下按旧 `relevance_score`），每项同时带 `relevance`（查询匹配分）与 `value_score`/`value_band`/`category_fit`/`score_version`（文章价值分），`relevance_score` 在 v2 下兼容映射价值分 |
| GET | `/v1/industries` | 受控行业词表（10 个 id/中文名/描述/关键词）+ 每个行业的文章数，供前端行业筛选与徽标 |
| GET | `/v1/recommendations?limit=10` | 首页 Top10 推荐：登录用户按关注领域/收藏/浏览历史、内容质量与文章语义相关性混合打分，匿名用户按内容质量、新鲜度与语义相关性打分；`meta.personalized` 标识是否个性化 |
| GET | `/v1/todos?limit=5` | 首页近期申报截止：取项目申报抽取结果中未过期的 `deadline`，按剩余天数升序；`meta.total` 为全部未过期项数量 |
| — | 五类抽取 schema | `project_application` 10 字段（含数组 `focus_areas`、原文 `deadline_raw`、字符串 `funding_amount`）；`industry_policy` 9 字段（政策名称/文号/类型/施行日期/有效期/适用范围/主要举措/涉及行业）；`talent_application` 11 字段；`enterprise_certification` 12 字段；`funding_subsidy` 12 字段。每个 schema 的 `category` 与大类 id 一一对应，跨类不会串用模板 |
| GET | `/v1/articles/{article_id}` | 单篇详情：标签 + 抽取结果；v2 下额外含 `value_dimensions`（v2.1 固定为空对象，旧六维字段保留兼容）与 `value_evidence`（整体评分模式、LLM 原始分与证据文本、建议分类、分类贴合分项及门槛标记），legacy 下为 null。详情 additively 返回 `content`（映射 `body`）/`raw_content`/`images` 对齐 WP9 契约，同时保留既有 `body`/`body_html`；**历史写入单一 owner**：已登录用户默认由详情 GET 自动 upsert 浏览历史（`record_history=true`）；预取/后台请求可传 `record_history=false`（或 0）跳过；`POST /v1/me/history` 仅保留为兼容/显式回补入口 |
| GET | `/v1/articles/{article_id}/checklist` | 申报准备清单（按执行顺序排列，每项带 `basis=excerpt\|suggested` 与 `verified`）；`article_not_found` / `checklist_not_found` 两种 404 分别用业务码 `40401` / `40402` 区分 |
| POST | `/v1/articles/{article_id}/checklist` | 生成/复用申报清单：body `{"force": false}`；默认幂等复用已有清单，`force=true` 重新生成。文章不存在 404 `40401`；非项目申报或缺少可用要素/正文 409 `40902`；已有分析/清单生成任务持有同一把全局锁时返回 409 `checklist_locked`/业务码 40901。`force=true` 支持 `Idempotency-Key`：同 key 同 body 在 24h TTL 内重放原清单（`Idempotent-Replayed: true`），不重复调用 LLM；同 key 不同 body 返回 409 `idempotency_key_conflict`/40904 |
| GET | `/v1/notifications?limit=20&unread_only=false` | 站内消息提醒（新分析出的项目申报公告）：`data` 为通知列表，`meta.total` 与列表同筛选（`unread_only=true` 时为未读总数），`meta.unread` 为当前登录用户的未读数（未登录只读模式为全库；不受 `unread_only` 影响）；写已读必须登录或使用服务级 API key；同一篇文章只提醒一次 |
| POST | `/v1/notifications/{notification_id}/read` | 标记单条已读；不存在 404 |
| POST | `/v1/notifications/read-all` | 全部标记已读，`data` 返回 `{"updated": N, "unread": 0}` |
| GET | `/v1/categories` | 一级分类词表（id/中文名/描述/关键词/允许的标签）+ 每类文章数 |
| GET | `/v1/categories/stats` | 分类分布与平均置信度（不含分类功能上线前的历史行） |
| GET | `/v1/sources` | 按抓取站点聚合：`source`（空串表示未标注来源，前端显示「未标注来源」）、`source_filter`（筛选时回传的值：普通来源等于 `source`，未标注来源为 `__unlabeled__`）、`count`、`avg_confidence`（平均分类置信度）、`latest_published_at`（按真实时刻取最新发布时间）；前端「发布单位」筛选应使用 `source_filter`，统计看板用 `source` 展示 |
| GET | `/v1/tags` | 标签词表 + 每个标签的命中数；带 `category=` 时只统计该大类下的命中 |
| GET | `/v1/tags/stats` | 标签分布与平均置信度 |
| GET | `/v1/schemas` | 已注册的抽取 schema |
| GET | `/v1/extractions?schema=&field=&due_before=` | 抽取结果平铺查询，`due_before` 按截止日期过滤，可与 `field` 同时使用（按文章过滤，不是按字段） |
| GET | `/v1/runs` | 运行记录（模式、扫描/分析/跳过/错误数） |

### 响应格式与错误码

除 `/health`、`/docs`、`/redoc`、`/openapi.json` 外，所有 `/v1/*` 接口返回统一信封：

```json
{"code": 0, "msg": "ok", "data": {...}, "meta": {...}}
```

- 成功时 `code` 恒为 `0`、`msg` 为 `ok`；`meta` 只在分页/统计类接口出现（`total`、`count`、`limit`、`offset`、`has_more`、`total_scope`、`as_of` 等）。
- 分页口径：`total_scope` 为 `exact` 或 `lower_bound`；`count` 为当前页实际条数；`has_more` 在 exact 时等于 `offset + count < total`，search 截断时保守为 `true`。`/v1/articles`、`/v1/me/favorites`、`/v1/me/history`（COUNT 与列表同 JOIN `analyzed_articles`，孤儿收藏不再虚增 total）、`/v1/me/search-history`、`/v1/notifications`、`/v1/admin/users`、`/v1/admin/operation-logs`、`/v1/jobs` 为 exact；`/v1/search` 在 `truncated=true` 时为 lower_bound。
- **失败信封（additive，兼容旧客户端）**：HTTP>=400 时保留旧顶层 `{code, msg, data, details}`，并追加 `error` 对象：`{code: <machine snake_case>, status, message, details, retryable, retry_after_seconds?, retry_after_at?}`。有等待时间时 HTTP `Retry-After` 头与 `error.retry_after_seconds` 一致；`details` 仅含白名单参数校验信息（loc/msg/type）或结构化安全上下文，不回显提交的密码值、不暴露堆栈/SQL/provider 原文。旧 `{detail:[...]}` / 旧 `{error:{...}}` 兼容形状仍由客户端解析；顶层 `msg`/非 null `details` 优先于嵌套 `error.message`/`error.details`，嵌套仅作缺省回填。非 JSON 错误响应只使用固定安全文案（不回显原文本/HTML/堆栈）；`/v1/analyze` 失败统一返回 502 `upstream_error`/50201 且不回显异常类名/堆栈。
- 失败时 `data` 通常为 `null`（ingest 版本拒绝等兼容路由可在顶层 data 返回逐条结果），HTTP 状态码保留。客户端应优先读 `error.code` 分类、`msg`（优先于 `error.message`）展示；`error.retryable=false` 时即使 503 也不自动重试。
- **`Idempotency-Key`**（8–128 位可见 ASCII，默认 24h TTL，`IDEMPOTENCY_TTL_SECONDS` 可调）：按 `(actor, method, route template, key)` 隔离；含资源 ID 的路由（checklist / reset-password）把资源 ID 一并纳入请求 hash（同 key 跨不同资源返回 409），checklist force 在拿到全局锁后、调用生成器/LLM 前再次查幂等键以防并发重复生成；同 key 同 body 重放成功响应并带 `Idempotent-Replayed: true`，同 key 不同 body 返回 409 `idempotency_key_conflict`/业务码 40904。覆盖 `POST /v1/jobs`（job 终态后仍重放同一 job_id，不新建/不重复 LLM，`data.idempotent_replay` 首次 false、重放 true）、`POST /v1/articles/{id}/checklist`（`force=true`）、`POST /v1/me/favorites/batch-delete`、`POST /v1/admin/users`、`POST /v1/admin/users/{id}/reset-password`、改密；创建用户/重置密码的临时密码只返回首次，重放返回 `temporary_password=null` + `temporary_password_redacted=true`/`replayed=true`（表内不存明文临时密码/请求体/原始 key）。`POST /v1/auth/login` 明确不可重放。过期 key 由 `prune` 清理（含 `RETENTION_DAYS<=0` 与 dry-run 统计，TTL 清理独立于业务保留期）。

| 业务码 | 含义 |
| --- | --- |
| 40001 | 请求参数不合法（通用 400） |
| 40101 | 未登录或登录已过期 |
| 40301 | 当前账号无权限 |
| 40400 | 资源不存在（通用 404；未匹配路由也归此码） |
| 40501 | 请求方法不允许 |
| 40401 | 文章不存在 |
| 40402 | 申报清单不存在 |
| 40403 | 作业不存在 |
| 40901 | 资源冲突（含分析/清单任务锁占用） |
| 40902 | 申报清单不适用（非项目申报或缺要素） |
| 40903 | 作业当前状态不可恢复 |
| 40904 | 幂等键已用于不同的请求 |
| 41301 | ingest 请求体超过 8MiB 上限 |
| 42201 | 参数校验失败（带 `details`） |
| 42202 | ingest 不支持的 hash/payload 版本 |
| 42203 | 批量操作超过上限（max 100） |
| 42301 | 账号临时锁定 |
| 42901 | 请求/作业过多 |
| 50001 | 服务内部错误 |
| 50201 | 上游新闻 API 不可用 |
| 50301 | 服务暂不可用（只读库/库忙） |

CLI 也可：`docker compose run --rm insight python -m app analyze --limit 10 --concurrency 100`；清理历史数据：`python -m app prune --dry-run`、`python -m app prune --vacuum`。

`min_relevance` 只对已评分行生效：传 `0` 也会排除历史未评分（`relevance_score IS NULL`）的文章。


### 关键词检索（后端算排序，前端只渲染）

搜索界面由前端实现，本服务只提供检索层与 API。**排序必须在后端算完**：前端虽然能从
`items[]` 里读到标签置信度，但拿不到查询覆盖度（那要复算词表匹配），默认也拿不到正文，
无法复算出同一个分数，所以 `groups[].items[]` 的顺序就是最终顺序。

```bash
curl -H "X-API-Key: $KEY" "http://localhost:8020/v1/search?q=%E4%BA%BA%E6%89%8D%E7%94%B3%E6%8A%A5&per_category=10"
```

```json
{
  "data": {
    "query": "人才申报",
    "matched_tags": ["talent_application", "project_application"],
    "terms": ["人才", "申报"],
    "total": 276,
    "returned": 120,
    "truncated": false,
    "undated_excluded": 0,
    "sort": "relevance",
    "groups": [
      {"category": "talent_application", "count": 20, "items": [
        {"article_id": "...", "title": "...", "published_at": "...", "tags": [...],
         "relevance": {"score": 0.765, "tag_confidence": 0.9, "title_hits": 1,
                       "body_hits": 3, "matched_tags": ["talent_application"],
                       "matched_terms": ["人才", "申报"]}}
      ]}
    ]
  }
}
```

**排序口径**：`score = 0.70×标签项 + 0.20×标题命中 + 0.10×正文命中`，三项都在 `[0,1]`，
所以总分天然落在 `[0,1]`，可直接当作前端的进度条或权重。

- 标签项 = 命中的闭集标签置信度 × 查询覆盖度（取最大值，不累加）。用户输入先映射到标签词表：
  输入「光伏」命中 `new_energy` 这个闭集标签，比字面匹配更贴近语义；
- 覆盖度 = 命中片段占用户输入的比例，实行**长度惩罚**：整词命中 1.0，4 字查询里命中 2 字记 0.5。
  一个标签可能同时命中多个候选形态（词表里大量短词是长词的前缀，如「人才」→「人才计划」），
  实现会遍历该标签全部候选再取最大值 —— 命中第一个就停会让用户输入完整标签名时只拿到 0.5，
  而且结果会随 `keywords` 的书写顺序变化。
  它**不做语义消歧** —— 「人才申报」里「人才」和「申报」各覆盖一半、权重相同，真正把两类文章分开的是标签置信度与标题命中。
  这一条有真实教训：最初以为覆盖度能区分这两类，实测才发现两类同为 0.5，`project_application` 曾凭置信度以 0.893 压过 `talent_application` 的 0.879。
- 标题命中按条数计（1 条即饱和），正文命中 10 条饱和 —— 长文堆词不再自动占优；
  计数按**出现次数**而不是「候选形态命中次数」：词表里短词常是长词前缀（「人才」⊂「人才申报」），
  若每个形态各自 `count`，标题里一次「人才申报」会被记成 3 次；实现按权重降序（长形态优先）逐个计数，
  命中过的位置记在一个 `bytearray` 里，后续形态只认同「未被占用的位置」的出现，保证一处文本只计一次，
  同时短形态仍能命中长形态覆盖不到的文本（不用哨兵字符占位，正文真含 NUL 也不会伪造命中）。
  同一形态的重叠出现（「aa」在「aaa」里）覆盖的是同一段字符，也只计一次。
  记账用标记数组而不是区间列表：列表方案每命中一次都要跟全部已记区间比一遍，
  6000 字正文里单字高频命中（「的」「年」）会退化到 O(n²)，实测 0.87s；标记数组同一场景 0.004s。
  `matched_terms` 只列实际贡献了命中的形态 —— 被长形态吃掉的短形态不列，否则排障时会误判它是加分来源；
- 分数相同按发布时间降序、再按 `article_id` 兜底，顺序不依赖 SQLite 的返回顺序（只按时间兜底时，同分同时间的几篇会退回行序，查询计划一变就抖）；
- 类顺序固定为 `categories.json` 的声明顺序，但分组数不是固定的：除 6 大类外，历史未分类行会单独成组并排在最后，前端应按响应里的 `groups` 动态渲染，不要硬编码分段数；
- 字面匹配用 `instr()` 而不是 `LIKE`：关键词是用户自由输入，`%` 和 `_` 在 `LIKE` 里是通配符，搜「50%」会命中全库。
  SQL 预筛与内存打分跑**同一份归一代码**：`search._norm` 被注册成 SQL 函数 `py_norm`，
  `instr(py_norm(title), ?)` 与打分侧的 `_norm()` 是同一个函数，物理上不会分叉。这不是洁癖 ——
  SQLite 的 `lower()` 只折 ASCII（`Ärger` 折完还是 `Ärger`），而 Python 的 `casefold()` 折成 `ärger`，
  两层用不同实现时「用户输入与标题字面完全一致」也会返回空结果（真实触发词：ÖBB、Ärzte、Müller、École）。
  空白同理：只对齐大小写不够，搜「gpt 模型」而标题写「GPT模型」时，SQL 拿带空格的原文去 `instr` 会直接空集。
  代价是每行每列每个形态一次 Python 回调。实测规模统一为「候选集打满 2000 行、正文 6000 字」
  （本机 min-of-3，不同机器可能差 2–3×）：

  | 场景（`instr(py_norm(title), ?) OR instr(py_norm(body), ?)`） | 预筛 | 全链路 |
  | --- | --- | --- |
  | **标题**命中（第一个条件即为真，短路掉 body） | 约 0.05s | 约 0.5s |
  | **仅正文**命中（标题不含，必须算完 body 才为真） | 约 0.55s | 约 2.0s |
  | 全不命中（候选为空、不打分） | 约 0.52s | 约 0.5s |
  | 全不命中、3 个形态（每行算 3×2 列） | 约 1.5s | 同上 |
  | 历史行 `body IS NULL`、全不命中 | 约 0.003s | 同上 |

  **只有「标题命中」才便宜**：`OR` 在首个条件为真时短路，省掉 `body` 的 6000 字归一。
  标题不含查询词时（真实新闻里用户查的行业词、细分词大多只在正文出现），`body` 的
  `py_norm` 每行都要付，成本与「全不命中」同档——**这是最常见路径，别按 0.05s 估**。
  纯 SQL `instr` 对照（不命中全扫）约 0.04s，即 `py_norm` 带来一个数量级预筛开销，
  这是「两侧归一必须同源」的代价。逐行归一 + `score_article` 是另一块大头
  （仅正文命中且候选打满时约 1.5s）。
  泛词会打满候选集，**超时请按秒级设**（最坏约 2–3s，建议 10s），不要按「几百毫秒」估。

**为什么正文要落库**：只靠标题和标签，用户搜一个正文里才出现的词（如某个细分行业）会全军覆没。
正文在 `analyzed_articles.body`，只有上游详情页真取到文本时才覆盖（`COALESCE(NULLIF(excluded.body,''), body)`），
避免某次详情抖动把历史正文写成 `NULL` 让检索静默丢文章。检索默认不返回正文，`include_body=true` 才带。

历史行（本功能上线前分析的）`body` 为 `NULL`，需要回填一次（只搬文本、不重跑模型、不消耗 token）：

```bash
python -m app backfill-bodies --limit 500 --batch 50
```

`NEWS_SOURCE_MODE=demo` 时会直接拒绝（demo 模式不访问网络，而回填必须逐个请求上游详情接口）；候选按「最新优先 + `article_id` 兜底」取；每批先把正文全部取回，再开写事务统一写库，网络请求期间不持有未提交事务。参数约束：`--batch` 必须 ≥ 1，`--limit` 不能为负（SQLite 把 `LIMIT -1` 当不限，不拦会回填整库），`--limit 0` 等于空跑（不发请求、不写库）。

回填只处理 `body IS NULL OR body = ''` **或** `body_html IS NULL OR body_html = ''` 的行（已有一侧时只补另一侧，不覆盖已有内容），可重复执行；单篇失败不中断整批，返回
`{"filled", "html_filled", "failed", "skipped", "remaining"}`。`limit` 限制的是**写入篇数**，扫描预算为
`5×limit`（`_SCAN_FACTOR`），所以少量死链不会钉死小 `--limit` 的窗口。

但它**不是无限**的：连续 `5×limit` 篇都不可回填时会退回「每轮重试同一批」的行为
（实测 `--limit 1` 时，4 篇连续死链仍能摸到更早的文章，5 篇就摸不到）。遇到这种情况调大
`--limit`（预算随之放大），或先手工处理掉这批死链。

另注意 `remaining` 不一定能归零：上游确实没有正文的行（`skipped`）不会被写占位符、下一轮还会再试。

**但 `remaining` 稳定不能单独作为停止依据**：它稳定有两种成因，含义完全不同——

- 真的只剩不可回填的行（`skipped`，上游确实没正文）：可以停；
- 卡在扫描预算上：`--limit 1` 时若前 5 篇都不可回填，每轮都在重试这 5 篇，`remaining`
  同样稳定，但**后面仍有可回填的文章**，此时停下来等于漏回填。

区分办法要看**是否扫描覆盖了全部剩余候选**，而不是只看 `filled` 有没有变。日志「已回填 X/Y（候选 Z）」
里的 `Z = 5×limit` 就是本轮实际扫过的候选数。判据：

- `Z < remaining`：**这一轮根本没扫完**，`filled=0` 什么都证明不了，必须调大 `--limit`（`Z` 随之放大）
  直到 `Z ≥ remaining` 再判断；
- `Z ≥ remaining` 且 `filled=0`：只说明**扫描覆盖完成**、这一轮扫过的行都没写进正文，**不等于回填完成**。
  还要看 `failed`：`failed > 0`（上游错误/超时）说明是临时故障，稍后重跑即可，不能当完成；
  `failed == 0` 且 `filled == 0` 才是「这些行上游确实没有正文」（`skipped`），此时可以停。

只看「调大 `--limit` 后 `filled` 是否为 0」会误判。实测（死链在前、唯一可回填的行在最旧处）：

| 场景 | `--limit 1`（Z=5） | `--limit 50`（Z=250） |
| --- | --- | --- |
| 5 篇死链 + 1 篇可回填 | `filled=0` `remaining=6` | `filled=1` `remaining=5` |
| 250 篇死链 + 1 篇可回填 | `filled=0` `remaining=251` | **`filled=0` `remaining=251`（Z=250 < 251，仍没扫到）** |
| 3 篇死链、没有别的行 | `filled=1` `remaining=3` | `filled=1` `remaining=3` |

第二行就是反例：把 `--limit` 从 1 调到 50 后 `filled` 依然为 0，但回填并没有完成——预算 250 恰好被
250 篇死链吃满，最旧那篇可回填的行仍没进入候选集。所以 `filled=0` 只有在 `Z ≥ remaining` 时才可信。
这个上限是结构性的（预算有限），不想被卡住就继续调大 `--limit`，或先手工清掉这批死链。

注意 `skipped` 与 `failed` 的区别很重要，它决定「要不要重跑」：

- `skipped`：上游明确表示这篇没正文可给——请求成功但正文为空，或返回 404/410（文章已删除/不存在）。
  重跑也不会有，属于常态；
- `failed`：请求本身出错（超时、5xx、连接失败、鉴权失败等），是**临时故障**，稍后重跑可能就补上了。

上游临时不可用会让整批都进 `failed`，这时 `remaining` 一篇没少也不奇怪——该重跑，而不是把结果当成
「这些文章永远没有正文」。反过来，死链持续返回 404 时会计入 `skipped` 而不是 `failed`，所以「`failed == 0`
就可以停」不会被几个死链永久卡住。

行业分类是闭集单选，历史行可用 `python -m app backfill-industries --limit 500` 单独补齐（只写 `industry` 三列，不重跑标签/抽取/清单），可重复执行。`/v1/industries` 的 `article_count` 来自该列统计。

语义相关性评分由分析流水线在分类后**独立调用一次 LLM** 得出（`relevance_score`/`relevance_engine`/`relevance_reason` 三列，0–1；无 LLM 时降级规则引擎，规则分支会使用分类先验）。历史行可用 `python -m app backfill-relevance --limit 500` 补齐，只写这三列，不重跑标签/抽取/清单，可重复执行；只补 `relevance_score IS NULL` 的行，已有分不会被覆盖。该分数同时参与 `/v1/recommendations` 的内容质量分与画像分（各占 20%），并支持 `/v1/articles` 与 `/v1/search` 的 `min_relevance` 过滤。

**已知取舍**：

- 检索是字面 + 闭集标签的混合，没有分词也没有同义词扩展，「补贴」与「资助」靠词表里的 `keywords` 打通；
- 候选集上限 2000 行（`search_candidates(limit=2000)`），命中极多的泛词（如「的」）会被截断，所以 `total` 是**候选集内**命中的行数，不是全库真实命中数；
  截断前按与 `sort` 一致的时间顺序取候选：`sort=published_asc` 保留**最早**的 2000 行（按真实时刻 `ASC, article_id ASC`，两列皆空的记录排在最后，不占早段名额），
  其余排序（`relevance`/`published_desc`）保留**最新**的 2000 行（按真实时刻 `DESC, article_id DESC`）——
  所以升序查不会丢掉最老的文章，但最新的命中可能搜不到；降序查则相反，极老的命中可能搜不到；
  候选集打满上限时服务端会记一条 WARNING（带 terms / tag_ids 数量），便于判断是不是关键词太泛导致结果不完整；
  判断方式是「多取一行看是否还有更多」，所以库里恰好 2000 行（全取完）不会误报；
- `category=` 不做闭集校验，未知类返回空结果而不是 422（同 `/v1/articles?category=`）；
- 分类功能上线前分析的历史行 `category` 为 `NULL`（≠ `other`），它们会单独成组，`category_order` 之外排在最后。

### 语义检索（V3 新增：嵌入 + 重排）

自 V3 起 `GET /v1/search` 默认走语义检索：`fastembed` 在 `news-insight` 进程内加载 `BAAI/bge-small-zh-v1.5`（512 维）做向量召回，再用 `BAAI/bge-reranker-base` 对每类 top-K 候选重排。模型权重烘焙在镜像 `/app/models`，运行时完全离线，不新增容器/端口。

```bash
curl -H "X-API-Key: $KEY" "http://localhost:8020/v1/search?q=企业研发有什么补贴&mode=semantic"
curl -H "X-API-Key: $KEY" "http://localhost:8020/v1/search?q=专精特新&mode=keyword"    # 旧关键词打分
```

- `mode`：`semantic`（默认，取 `SEARCH_MODE`）/ `keyword` / `hybrid`；非法值 422。
- **文号/数字类查询自动 hybrid**：`mode=semantic` 下含数字（如 `2026年度`、`第848号`、`GB/T 19001`）、文号标记（`〔〕号函`）或常见文号前缀词（国科发/财教/工信部…）的查询，自动走「关键词候选 ∪ 语义候选 → 重排」，响应 `mode:"hybrid"`；自然语言查询仍为 `mode:"semantic"`。`mode=hybrid` 可显式强制。
- 顶层新增 `mode` 与 `semantic: {embedding_model, reranked, rerank_model, candidates}`（hybrid 另有 `keyword_candidates`）；回退 keyword 时带 `semantic.fallback_reason`。
- `item.relevance` 保留旧 6 键，另加 `semantic_score`（cosine 夹到 0–1）与 `rerank_score`（无重排为 null）；`score` = rerank 分（有重排）或 `semantic_score`。
- 默认每类 top-K 候选数 K = `min(per_category, RERANK_MAX_PER_CATEGORY)`（可用 `SEARCH_CANDIDATE_K` / `SEARCH_RERANK_K` 分别显式设置每类 cosine 候选池与重排上限）；`total` 为通过 `RERANK_MIN_SCORE` 阈值的篇数；`truncated`/`semantic_candidates_truncated` 按召回池与评分池实际移除的候选计算（不是直接等于重排名额；关键词命中即使未获重排名额也会保留并走非重排评分）。
- runtime 不可用 / 没有向量（未回填）/ 抛错 → 自动回退关键词路径，`mode:"keyword"`；`RERANK_ENABLED=0` 或重排失败 → 用 cosine 分，`reranked:false`。
- **重排超时降级**：`RERANK_TIMEOUT_SECONDS` 默认 `2.0` 秒（范围 `0.01`–`60`，非法/越界回退 `2.0`），是重排锁等待 + 推理的总预算；超时/忙碌/出错/分数个数不匹配时响应 `reranked:false`、`semantic.rerank_fallback_reason` 为 `rerank_timeout`/`rerank_busy`/`rerank_error`/`rerank_score_mismatch`，按 pre-rerank 稳定 cosine 序降级且不会因 `RERANK_MIN_SCORE` 返回空集；hybrid 模式需要可用重排，不可用时按语义不可用回退关键词路径。上线真实模型前请验证 p95 明显低于该预算，监控 `rerank_fallback_reason`。

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `SEARCH_MODE` | `semantic` | 默认检索模式 |
| `EMBEDDING_BACKEND` | `local` | `none` 强制关键词 |
| `LOCAL_EMBED_MODEL` | `BAAI/bge-small-zh-v1.5` | 嵌入模型（512 维） |
| `LOCAL_RERANK_MODEL` | `BAAI/bge-reranker-base` | 重排模型 |
| `LOCAL_EMBED_REVISION` / `LOCAL_RERANK_REVISION` | 空 | 构建期期望的模型 revision/commit；配置后在加载模型时强制与 `MODEL_MANIFEST.json` 一致（不触发额外下载） |
| `LOCAL_EMBED_SHA256` / `LOCAL_RERANK_SHA256` | 空 | 期望的主权重 sha256；配置后在加载模型时强制校验（无清单时按缓存内 ONNX 权重哈希匹配，失败即不可用） |
| `MODEL_MANIFEST_PATH` | 空 | 模型清单路径；空 = `<LOCAL_MODEL_CACHE>/MODEL_MANIFEST.json`。清单存在即逐文件校验 size+sha256，任何不匹配/缺文件/名称或 revision 不一致都 fail-closed（不加载被篡改权重，搜索回退关键词）；显式配置的清单缺失同样 fail-closed |
| `LOCAL_MODEL_CACHE` | `/app/models` | 模型缓存（镜像内置） |
| `LOCAL_MODEL_THREADS` | `4` | ONNX 线程数 |
| `EMBED_MAX_CHARS` | `500` | 嵌入正文截断 |
| `SEARCH_CANDIDATE_K` | `0` | 每类 cosine 候选池上限（0–500）；`0`/未设置/非法回退 legacy `min(per_category, RERANK_MAX_PER_CATEGORY)`。只调大它不会放大重排预算；无别名 |
| `SEARCH_RERANK_K` | `0` | 每类送入重排的候选上限（0–500）；`0`/未设置/非法沿用 legacy 上限并 clamp 到候选池；显式设置后作为每类重排硬上限并覆盖 hybrid/关键词合并池，未获重排名额的关键词命中仍保留走非重排评分；无别名 |
| `RERANK_MAX_PER_CATEGORY` | `3` | 每类送重排候选上限 K |
| `RERANK_DOC_CHARS` | `300` | 重排文档正文截断 |
| `RERANK_MIN_SCORE` | `0.2` | 最终分阈值 |
| `RERANK_ENABLED` | `1` | `0` 关闭重排 |
| `RERANK_TIMEOUT_SECONDS` | `2.0` | 重排锁等待+推理总超时秒数（0.01–60，非法/越界回退 2.0）；超时/失败按 pre-rerank cosine 序降级并记录 `semantic.rerank_fallback_reason`（见上） |
| `HYBRID_KEYWORD_TOP` | `10` | hybrid 关键词侧并入的全局 top-N 候选上限 |

> **旧工作树的模型清单行尾**：`.gitattributes` 对 `MODEL_MANIFEST.json`（以及 `requirements.lock`、`docs/supply-chain/**`）设为 `-text`，防止后续检出做行尾转换；但若工作树在该规则生效前检出（如 `core.autocrlf=true`），文件可能仍是 CRLF，供应链校验会按精确字节 fail-closed。请先备份本地改动，再从当前提交仅刷新清单（或直接改用干净工作树验证），不要在校验器里剥离 CRLF：
>
> ```bash
> cp MODEL_MANIFEST.json ../MODEL_MANIFEST.json.local   # 备份本地改动
> git restore --source=HEAD --worktree -- MODEL_MANIFEST.json
> python tools/check_supply_chain.py
> # 或：git worktree add ../news-insight-clean HEAD && python tools/check_supply_chain.py --root ../news-insight-clean
> ```

```bash
# 回填向量（V3 数据快照已带全量向量，一般无需再跑）
docker compose exec news-insight python -m app backfill-embeddings --limit 2000 --batch 32
# 重复到 remaining=0
```

### 文章价值分 v2（无用户行为）

自 2026-12-30 起，本服务在旧 `relevance_score` 之外新增版本化 **article value score v2**：按文章自身内容与所属分类评分，不使用点击、浏览、收藏或任何用户画像特征。与按查询计算的 `relevance.score`（检索排序用）严格分离。

- **评分口径（v2.1，2026-12-30 盲评校准）**：按文章**当前分类**使用整体 G-Eval rubric 直接输出 0–100 价值总分（`value_score`）；不再用旧六维加权或 BGE 原型计算总分（`value_dimensions` 固定为 `{}`，旧维度/权重/原型字段仅保留兼容）。LLM 同时返回 `value_score`、`category_fit`、`suggested_category`、`reason`、`evidence`。
- **封顶与复核**：`other` 封顶 **0.30**；错误页记 0、过短正文 ≤0.35；LLM 失败用规则兜底，上限 0.65、不进入高价值档。`category_fit` 直接采用 LLM 的分类贴合判断；`category_fit<0.60` 或 `suggested_category` 与当前分类不同只标记 `status=review`，不自动改分类、不压低价值分。
- **档位**：当前校准阈值 `high ≥ 0.82`、`medium ≥ 0.60`、其余 `low`（60 篇盲评：Spearman 0.812、MAE 13.4、高价值召回率 0.857）；`value_band` 始终由最终 `value_score` 推导，全量回评后按实际分布复核。
- **版本与开关**：`article_value_scores` 存 `value-v2` 的维度/证据/理由/引擎/状态/时间；`analyzed_articles.value_*` 是当前版本物化缓存。`VALUE_SCORE_ACTIVE=legacy|v2`：legacy 下新字段返回 null、旧 `relevance_score` 不变；v2 下响应映射 `relevance_score=value_score` 供旧客户端兼容，`min_relevance` 与旧排序键按价值分执行。
- **检索兼容**：新客户端“仅高价值”发送 `value_band=high`；在 legacy 模式下服务端把它映射到旧 `relevance_score` 档位（≥0.795/≥0.60），并让 `value_score_*` 排序回退旧分，便于灰度过渡。
- **管道与回填**：分析管道在抽取后计算 v2 并在同一 SAVEPOINT 落库（评分异常会清掉旧物化分并保留旧 `relevance_*`）；历史行用 `python -m app backfill-value --limit 50 [--sample N] [--dry-run] [--force] --workers N` 分批回填，LLM 失败写 `engine=rules` 供下次重试。默认 `VALUE_BODY_CHARS=4000`、`VALUE_BACKFILL_WORKERS=4`。
- **保留的旧分**：`app/recommend.py` 当前仍使用旧 `relevance_score` 作为特征（现有推荐逻辑暂不变）；旧分与 v2 并存。成本优化后每篇自动 LLM 调用最多 5 次（`other` 2 次），清单按需生成时额外 1 次。
### 鉴权
入站支持两种凭据：用户登录后的数据库会话 `Authorization: Bearer <token>`（`/v1/auth/login` 获取，按 users/sessions 校验、可撤销、过期失效），或服务级 `X-API-Key: <INSIGHT_API_KEY>`（服务 key 也可沿用 `Authorization: Bearer <key>` 旧写法）。设置 `INSIGHT_API_KEY` 后，除 `/health`、`/docs`、`/openapi.json` 外都要求其中一种；`INSIGHT_REQUIRE_AUTH=1` 表示强制（未配置 key 时业务请求一律 401）。带 `Authorization: Bearer` 但 token 无效/过期时直接 401，绝不回落到 `X-API-Key`、匿名身份或服务 principal；错误/缺失 `X-API-Key` 同样 401。`GET /v1/jobs`、`/v1/jobs/{job_id}` 与 `POST /v1/jobs*` 仅管理员或有效服务 key 可访问，普通登录用户 403（无鉴权本地模式保持开放）。所有路由请求体上限 8MiB（`/v1/auth/login` 等未认证 JSON 端点同样适用），超限返回 413。无鉴权部署下匿名只能读 `/v1/notifications`，写已读必须登录或服务 key。注意 `NEWS_API_KEY` 是**出站**凭证（访问爬虫），与本服务入站鉴权无关。

`/v1/*` 响应统一带 `Cache-Control: no-store`（覆盖登录/登出/改密/`/v1/auth/me`、个人中心、管理员、错误与校验响应），避免 token 或敏感错误体被浏览器/中间缓存留存。

**可信反向代理与客户端 IP（部署要求）**：默认 `INSIGHT_TRUSTED_PROXY_IPS` 为空，不信任任何 `X-Forwarded-For`/`X-Real-IP`，登录限速与 `operation_logs.ip` 只使用直连对端地址。部署在 Web Nginx 之后时，把 **Nginx 容器/主机的固定 IP 或网段**加入 `INSIGHT_TRUSTED_PROXY_IPS`（逗号分隔 IP/CIDR；支持 `TRUSTED_PROXY_IPS` 作为旧别名），并确保 Nginx 覆盖/设置 `X-Real-IP $remote_addr` 与 `X-Forwarded-For $proxy_add_x_forwarded_for`（现有 `deploy/nginx.conf.template` 即如此），且 8020 端口不直接暴露给不可信网络。应用只会在对端属于白名单时从右向左跳过可信代理取第一个不可信地址，客户端自行伪造的左侧 XFF 条目会被忽略。可选用 Uvicorn 的 `--forwarded-allow-ips <Nginx IP/CIDR>`（或 `FORWARDED_ALLOW_IPS`，**禁止 `*`**）让 `request.client.host` 本身由 Uvicorn 代理头中间件改写；无论采用哪种方式，白名单外来源的转发头一律不采信。本仓库只提供配置说明与测试，不修改生产 compose/Nginx 配置。

`/v1/analyze` 是同步兼容接口，`limit` 上限 50；分析作业**全局串行**，同步接口遇到已有批次会立刻返回 409，异步作业遇到分析锁被占用会直接标 `failed`（不会并行烧 token），排队作业总数超过 `ANALYZE_MAX_PENDING_JOBS` 时 `POST /v1/jobs` 返回 429。长批次请用 `POST /v1/jobs` + 轮询；单篇内部依次「组合分类（行业+大类）→ 语义相关性 → 打标 → 抽取 → 价值分」，最多 5 次串行 LLM 调用（`other` 仅组合分类+语义相关性 2 次），清单仅在 `POST /checklist` 按需生成时再调用 1 次 LLM；整体吞吐由 `ANALYZE_CONCURRENCY`（默认 100）决定。

## 扩展

### 加一级分类

编辑 `app/vocab/categories.json`，往 `categories` 里加一条：

```json
{
  "id": "funding_subsidy",
  "name": "资金补贴",
  "description": "财政资金、补贴、奖补、贴息、资助等资金支持政策与兑现通知。",
  "keywords": ["补贴", "补助", "奖补", "专项资金", "贴息"],
  "tags": ["subsidy", "funding", "policy_release"]
}
```

- 一级分类是**单选**：每篇只落一个 `category`，跨类内容取最贴近的一类；
- `tags` 是该类允许的二级标签白名单，**二级打标只能在这个集合里选**，这是防跨类污染的护栏（一篇人才通知不会被挂上资金补贴标签）；
- `other` 是兜底类：`keywords` 与 `tags` 留空。归到 `other` 的文章**不做语义打标**（省一次模型调用），只用规则引擎按 `group=domain` 保住行业标签（金融/科技/农业等），所以「央行降准」这类非 5 大类新闻仍能按 `finance` 查到；
- 并列时的归属由 `categories.json` 的**声明顺序**决定（先声明者胜），调整顺序等于调整并列归属，属于行为变更；比较用的是原始关键词分，不是封顶到 0.95 的 `confidence`，所以高分先命中的类不会被后面的低分翻盘；
- 大类与标签是**两级**关系：`/v1/articles?category=` 查大类，`?tag=` 查二级标签，两者可组合；
- `category` 参数不做闭集校验：传一个不存在的类名返回 200 空集（而不是 422），沿用标签参数的一贯行为；
  空串的语义在三个接口上**有意不同**，调用方不要混用：
  - `/v1/articles?category=`：空串按「未知类」处理（`a.category = ''`）→ 200 空集；
  - `/v1/search?category=`：空串归一为「不传」（`cleaned or None`）。若透传，SQL 会变成
    `COALESCE(category,'') IN ('')` 只命中「分类功能上线前」的历史行；若只在 Python 侧过滤掉空串，
    剩下的空列表又会被当成「筛完没结果」直接返回空集。两条路都会让用户只是清空了筛选框却看不到结果；
  - `/v1/tags?category=`：词表照旧返回，计数按该类统计（空串下计数全 0）；
- `industry` 的空串语义：`/v1/articles?industry=` 按空集处理返回 0 行（不再命中未分类行业，也无法用空串筛「未分类」）；`/v1/search?industry=` 归一为「不传」。
- `categories.json` 里少了兜底类 `other` 时不会启动失败，但会记一条 WARNING：模型答出表外大类就没有去处，那篇文章的二级打标与抽取都会被跳过。

### 加标签

编辑 `app/vocab/tags.json`，往 `tags` 里加一条：`{ "id": "tender", "name": "招标采购", "group": "event", "keywords": ["招标","中标"] }`。

- `id` 是唯一契约，落库与查询都用它，**改名不要改 id**；
- `keywords` 只在无 LLM 的规则降级时使用，模型看的是 `id + name + group + keywords` 的完整描述；
- 几十个标签全部塞进单次 prompt 完全放得下，不需要两阶段召回。词表涨到几百条再考虑先粗筛候选；
- 新加的标签要在 `categories.json` 里被至少一个类引用，否则任何文章都打不到它（只有 `group=domain` 且文章落到 `other` 时才可能命中）；
- `group` 决定二级范围：`domain` 是行业维度，`event`/`policy` 是业务维度。归到 `other` 的文章只保留 `domain` 组，业务标签必须由大类白名单授权。

### 加抽取 schema

在 `app/vocab/schemas/` 下加 JSON。当前五类各有一个 schema，`category` 与大类 id 一一对应：

```json
{
  "schema_id": "industry_policy",
  "name": "行业政策关键线索",
  "category": "industry_policy",
  "trigger_tags": [],
  "fields": [
    { "name": "policy_name", "type": "string", "description": "政策名称" },
    { "name": "document_number", "type": "string", "description": "文号" }
  ]
}
```

`category` 是主路由：文章先归入唯一大类，再只跑该类的 schema，不会把项目申报模板套到其他类。`trigger_tags` 仅保留给不传 category 的旧调用；新 schema 建议留空数组。

## 设计决策

1. **先分大类，再在类内闭集打标。** 一级分类把标签空间切成互不重叠的几块：模型先选唯一一类，第二级只能看到该类允许的标签。好处是跨类污染从提示词层面就消失了（人才通知看不到资金补贴标签），代价是类别边界要人工维护；归到兜底类 `other` 的文章跳过第二次模型调用，只用规则引擎保住 `group=domain` 的行业标签，避免「不属于 5 大类」等于「一无所知」。
2. **闭集打标，标签外一律丢弃。** 放任模型自造标签，会把 `Artificial Intelligence` 和 `AI` 变成两个标签——这是 [karakeep](https://github.com/karakeep-app/karakeep) issue #111 记录的原始问题，#529 的解法就是「只允许使用用户已建的标签」，并已合入。本项目在 `tagging.py` 里做了同样的守卫（词表外丢弃 + 告警）。标签集合与「标签→schema 路由」借鉴 [autolabel](https://github.com/refuel-ai/autolabel) 的闭集思路。
3. **打标与抽取分离。** 打标的输出空间是闭合的（必须是词表内 id），抽取的输出空间是固定的（必须是 schema 内字段）；打标漏标只是少一条线索，抽取编造会污染下游。因此两者用的是不同 prompt、不同校验：标签必须 `in` 词表，抽取值必须能在原文定位。
4. **相对时间以发布时间为基准。** 「自发布之日起30日内」「本月底」如果用抓取时间换算，会随重跑静默漂移。抽取提示词里显式传入 `published_at_utc`（缺失时回退 `published_at`），`normalize_deadline()` 按下这个基准推算。
5. **缺失字段返回 null，值要能在原文定位。** `_locate()` 做空白无关的子串校验，定位不到的值保留但标 `verified=false`，供人工复核，而不是静默采信。模型给出的日期还会用原文重算一遍，与原文对不上就降级可信度；例外是生效日期（`effective_date`）：原文只写「1月1日」时按发布年补齐会把它错推到次年，这种情况采信模型给出的完整日期，但要求日期真实存在、模型月日与原文一致且年份与发布日相差不超过一年（原文是「自发布之日起30日内」这类相对日期时一律按发布时间重算）；规则引擎（无 LLM 降级）产出的一切恒为 `verified=false`——正则只证明文本出现过，不证明语义正确（「3月1日至4月20日」取左端就是活生生的反例）。
6. **结果独立成库。** 见上文对照表。
7. **清单是派生视图，不是新事实。** 清单项要么引用已抽取的事实（`basis="excerpt"`：原文片段必须能在正文定位，且 `text` 里的日期/金额/电话等事实 token 必须被该片段支持，否则丢弃），要么显式标成 `suggested`（盖章、留存回执这类流程建议，禁止出现任何数字）。规则引擎生成的项沿用抽取行的 `verified` 标记（通常为 `false`），不会冒充已核验事实。它单独存在 `article_checklists`，重新生成不重写标签/抽取表；**分析流程不自动生成、不自动补生成清单**，仅管理员通过 `POST /v1/articles/{id}/checklist` 按需生成。
8. **单篇失败不拖垮批次，但「没拿到正文」不算成功。** 单篇异常计入 `errors` 并继续，运行统计落到 `runs` 表。详情接口没取到正文的文章只拿标题打标会把「确无截止日」永久定档，所以这类文章**不入库**、计入 `errors`，下次运行自然重试；`save_analysis` 整体在一个事务里，中途失败立即回滚，不会留下「有主行、无标签」的脏状态。

## 数据表

| 表 | 内容 |
| --- | --- |
| `analyzed_articles` | 已分析文章元数据（`article_id` 主键，与上游对齐），含一级分类 `category` 与 `category_confidence`/`category_engine`（`NULL` = 分类功能上线前分析的历史行，与 `other` 不是一回事）、受控行业 `industry`/`industry_confidence`/`industry_engine`、旧文章级语义评分 `relevance_score`/`relevance_engine`/`relevance_reason`、v2 物化列 `value_score`/`value_band`/`category_fit`/`value_engine`/`value_reason`/`value_score_version`（`NULL` = 尚未评分，与 0 分不同）、WP6 additive `engine_metadata_json`（各阶段 engine/model_version/rule_version/prompt_version/confidence/fallback_reason 脱敏元数据，不含正文/prompt/密钥）；`title_norm`/`body_norm` 是检索用归一化副本；`body` 存正文副本供检索，`body_html` 存清洗后的正文 HTML 供详情页富文本渲染（两者都可能为 `NULL`，需 `backfill-bodies` 回填，已有一侧不会互相覆盖） |
| `article_value_scores` | `(article_id, score_version)` 主键，价值分 v2 版本表：`category/value_score/value_band/category_fit/dimensions_json/evidence_json/reason/engine/model/prompt_version/status/computed_at` |
| `article_tags` | `(article_id, tag)` 主键，含置信度、原文依据、引擎 |
| `extractions` | `(article_id, schema_id, field)` 主键，含值、原文片段、置信度、是否定位成功 |
| `article_checklists` | `article_id` 主键，清单项 JSON（`text`/`basis`/`source_text`）、生成引擎与时间 |
| `notifications` | 站内消息提醒：`article_id` 唯一（同一篇只提醒一次），`kind`、标题快照、消息、`created_at`（带 Z 的 UTC）；个人已读状态在 `notification_reads`（`notification_id + user_id` 主键） |
| `runs` | 每次批处理的统计（新增 `run_key/trigger/namespace/analysis_version/cursor_from/cursor_to/heartbeat_at/error_category`；ingest 批次写 `trigger='ingest'/'reconcile'`） |
| `analysis_jobs` | 异步分析作业状态与结果（`queued`/`running`/`succeeded`/`failed`）；WP4 additive 增 `analysis_run_id/heartbeat_at/retry_after_at/error_category/partial/degraded/progress_json` |
| `analysis_runs` | WP4 运行/作业账本：`run_uid` 唯一、`job_id`/`legacy_run_id`、trigger/params、status（queued/running/succeeded/partial/failed/cancelled/aborted）、lease/heartbeat/attempts/error_category/error_summary/retry_after_at/起止时间；不存正文/prompt/密钥 |
| `ingest_events` | WP3 入站事件幂等表（`event_id` 主键）：namespace/article_id/content_hash/hash_version/input_parts_json/run_id/origin/payload_version/received_at/status(`accepted|duplicate|superseded`)/analysis_run_id/trace_id/result_summary；不含正文/标题/密钥。rejected 事件不落表（历史 rejected 行会在同 event_id 重试时忽略/清理） |
| `analysis_article_inputs` | WP3/WP4 当前 generation 输入快照（namespace+article_id+content_hash+hash_version 主键）：标题/正文/body_html/发布时间/来源等在阶段恢复时读取；不存密钥/HTTP 头 |
| `analysis_stage_runs` | WP3/WP4 阶段幂等/队列表（`stage_key` 主键，唯一约束含 namespace/article/content_hash/hash_version/stage/stage_version），含 status（queued/running/succeeded/retryable/failed/skipped）/engine/model/prompt_version/result_ref/reuse_of/degraded/lease_owner/lease_until/lease_epoch/heartbeat_at/attempt/retry_count/provider_attempts/budget_deferrals/retry_after_at/next_attempt_at/error_category/error_summary/duration_ms；WP6 additive `rule_version`/`confidence` |
| `analysis_stage_results` | WP3 阶段结果（`stage_key` 主键）：只存派生 JSON 与 result_hash/updated_at，不存 prompt/原文/密钥 |
| `analysis_store_identity` | 单库单 namespace 绑定（`singleton=1` 唯一行）：namespace/created_at；写入口与 readiness 以库内持久绑定为准，`PRAGMA user_version` 仍只用于搜索归一化 |
| `analysis_shadow_results` | WP6 shadow 对照结果（脱敏）：article_ref 伪名/source/stage/dimension/baseline+candidate 的 engine/version/prompt_version/confidence/label/value_json/agree/fallback_reason；不存正文、标题、URL、prompt、evidence；按 `ANALYSIS_SHADOW_RETENTION_DAYS`（默认 7 天）由 prune 清理 |

### WP3 增量事件、对账与 freshness

`analyzed_articles` additive 新增 `content_hash/hash_version/analysis_version/input_parts_json/source_updated_at/source_run_id/ingested_at/analysis_state`（旧行默认 `legacy`）；`/v1/articles` 列表与详情只追加这些字段和 `freshness` 对象（含 `published_at/first_seen_at/crawler_committed_at/source_updated_at/ingested_at/analyzed_at/stage_completed_at/age_seconds/state/as_of`）。insight 事件不携带 crawler `first_seen_at`/outbox 提交时间，因此 API 中 `first_seen_at` 与 `crawler_committed_at` 诚实返回 null，不再用上游 `updated_at` 冒充；列表 `meta` 追加 `as_of/latest_analyzed_at`，旧字段语义/格式不变；`/v1/sources` 响应形状保持原样。

- **幂等与阶段复用**：相同 `event_id` 重放返回既有状态；同 article+hash+version 且投影已完成返回 `duplicate` 且不建阶段；较旧 `updated_at` 的 generation 标 `superseded`（同秒不同 hash 时优先可选 `outbox_seq`/seq，缺失则按规范化 hash 做确定性 tie-break，保证到达顺序无关）；按 title/body/published_at/source 和阶段/词表版本矩阵只入队受影响阶段，**上游 prompt/配置版本级联下游**（classify→relevance/tags/extract/value；tags→tags/extract/value；extract→extract/value；relevance/value/embedding 各自独立）。未受影响阶段复用已完成结果（`engine=cache`、`result_ref/reuse_of` 指向原 stage_key）；同 `stage_key` 的未受影响旧行归到当前 `analysis_version`，旧 generation 退役的 `skipped/superseded` 阶段不会被当作完成（目标 generation 缺阶段/未完成时投影必须拒绝）。`analysis_stage_runs` 的 WP4 列已建好，但本包不实现 lease worker/reaper/heartbeat，只提供投影钩子 `ingest.on_generation_ready()` / `ingest.project_generation()`（规则降级标 `degraded`，不伪装 llm 成功）。
- **对账（默认只读 dry-run）**：
  `python -m app reconcile --crawler-db /path/news.db --insight-db /path/insight.db --window-minutes 1440 [--crawler-tz Asia/Shanghai] [--json|--format table] [--fail-on-findings]`
  或 `--crawler-url http://127.0.0.1:8000`（只读 crawler `/v1/articles/changes`）。crawler 的 `articles.updated_at`/`crawl_jobs.created_at` 是本地墙钟，统一按 `--crawler-tz`（默认 `CRAWLER_TZ` 或 `Asia/Shanghai`）转换后再与 UTC 窗口/陈旧阈值比较；DB/API 两种模式一致。阶段完成度按当前 `stage_version` 跨 `analysis_version` 复用行判断，不误报跨版本复用。分类：`missing_in_insight/hash_mismatch/stage_incomplete/queued_stale/outbox_backlog/orphan/legacy`；`--apply` 仅在 insight 侧幂等入队（`--max-enqueue` 限流、`--include-legacy` 才处理旧行、`--stale-minutes`），不改 crawler 库、不删数据；退出码 0 正常、1 `--fail-on-findings` 有发现、2 参数/数据库错误。
- **Freshness 报表**：`python -m app freshness-report --insight-db /path/insight.db [--crawler-db /path/news.db] --days 7 [--since/--until] [--group-by source,state] [--quiet-window 23:00-07:00 --timezone Asia/Shanghai] [--format json|table]`（也支持 `python -m app freshness` / `python -m app.freshness_report`）。分段：published/discovered → commit → ingest → stage(queue_wait/exec/ingest_to_stage_done) → analyzed/available；输出 count/mean/P50/P95/P99、按 source 分组、raw 与排除 quiet window 后的 adjusted 两个口径，并单列 missing/invalid_timestamp/clock_anomaly/suspect_published/legacy/degraded 计数；分组条目带 `counts`（missing_commit/missing_ingest/degraded/suspect_published/legacy）与 `error_rate`，stage group 的 `count`/`stage_rows` 为阶段行数（另给 `metric_sample_count`、`missing`、`degraded`、`error_count`、`error_rate`、`status_counts`）；不输出标题/正文/URL/密钥。commit 需要 `--crawler-db`（outbox.created_at，缺 outbox 时回退 articles.first_seen_at + timezone），未提供时 `missing_commit` 单列。
- **迁移**：`init_db()` 幂等补列/建表/建索引，继续使用 `PRAGMA user_version=2` 表示检索归一版本（不是 WP3 schema 版本）；只读库缺 WP3 表/列会启动即报清晰 `RuntimeError`。

### WP4 可恢复阶段队列、lease 与有限重试（默认关闭）

- **开关与入口**：`STAGE_QUEUE_MODE=off`（默认）不启动 worker，现有 `/v1/analyze`、`/v1/jobs` 分析路径与 API 保持不变；`enqueue_only` 只保留 WP3 ingest/入队；`worker` 在 API lifespan 启动 `StageWorkerPool`（启动即 reap 一次，随后 worker/heartbeat/reaper 线程），停机时优雅收尾。独立 CLI：`python -m app stage-worker --once [--max-stages N]`、`--loop`、`--status`（也可 `python -m app.stage_worker ...`）；显式 CLI 运行不受开关限制。
- **执行闭环**：`app/stage_queue.py`（短事务 claim/心跳/fencing 完成/失败分类退避/reaper/运行聚合）+ `app/stage_executors.py`（复用 tagging/relevance/extraction/valuation 与 WP2 LLMClient/telemetry 执行 normalize/classify/relevance/tags/extract/value/embedding）+ `app/stage_worker.py`。claim 只领取依赖就绪的 `queued/retryable`（normalize/classify/embedding 无依赖；relevance/tags ← classify；extract ← classify+tags；value ← classify+tags+extract），事务内 `attempt+1/lease_epoch+1`；完成先带 owner/epoch fencing 条件 UPDATE 再写 `analysis_stage_results`（同事务），失租 worker 的结果被丢弃；成功终态后调用 `ingest.on_generation_ready()` 投影（启动/每轮 sweep 补偿已完成未投影 generation）。结果不含 prompt/正文/密钥；normalize 仅存 hash/长度。
- **错误分类与重试**：429/网络/超时/5xx/internal 指数退避 + jitter + `Retry-After`（截断上限）+ `STAGE_MAX_ATTEMPTS`，`retry_count` 记消耗额度；schema invalid/输入非法/结果超限/401/403 等不可重试直接 failed；预算/熔断（`budget`/`circuit_open`）只 `budget_deferrals+1`，`retry_count` 与 `provider_attempts` 不增且保持 retryable；`db_busy` 为短退避重试，不消耗 `retry_count`/`provider_attempts`，`STAGE_CLAIM_MAX_BUSY_RETRIES` 控制 claim busy 重试次数；kill switch/无 key 走业务规则降级并标 `degraded=1`/真实 engine/fallback_reason，不伪装 llm；失败阶段级联同 generation 依赖阶段 `failed/dependency_failed`。物理 provider 尝试次数（WP2 attempt 账）汇总到 `provider_attempts`。全部 7 个阶段（含 normalize/embedding/other-rule tags）均写入 `llm_stage_events` 阶段遥测。
- **lease/心跳/reaper/停机**：每次 claim 的整批行（含尚未执行的等待行）都立即纳入 worker 的 active 租约跟踪：心跳线程续租全部已领取行与 `analysis_runs`，执行前再次校验 owner/epoch（失租等待行直接跳过，不重复调用 LLM/embedding）；心跳失败/失租标记丢弃结果。reaper 每 `STAGE_REAPER_INTERVAL_SECONDS` 把过期 `running` 置回 `retryable`（`retry_count+1`，达上限则 `failed`）并聚合 run 状态；不删除结果、不改 succeeded/skipped。被新 generation 取代的旧 run（阶段全部 `skipped/superseded`）收敛为 `cancelled/error_category=superseded`（保留阶段/结果审计）；reaper 收敛无 active 阶段且无终态的孤儿 run（无阶段无 job → `aborted/abandoned`；关联终态 job → 同步 succeeded/failed），`mark_stale_jobs_failed` 也会同步关联 `analysis_runs` 为 failed。停机先停止 claim，grace 内等在途阶段完成，超时释放**所有**已领取未完成行（含等待行）为 `retryable/shutdown_released`（不消耗重试额度）；异常 kill 后重启只续未完成阶段，已成功阶段/结果不重跑、不重复调 provider。
- **分层并发与安全默认**：worker 线程 `STAGE_WORKER_CONCURRENCY`（默认 1）；provider `LLM_MAX_CONCURRENCY`（默认 100）；per-model `LLM_MODEL_MAX_CONCURRENCY`（默认 0=继承，按 `base_url|model` 进程内共享）；per-source fetch `NEWS_SOURCE_MAX_CONCURRENCY`（默认 2，与 `NEWS_DETAIL_CONCURRENCY` 取小）。新增/越界配置经 `_env_int_valid`/`_env_float_valid`/`_env_choice` 回退默认并告警（不再静默 clamp）；`normalize_stage_settings()` 校验心跳 < lease/2、退避上限 ≥ base、停机 grace ≤ lease。

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `STAGE_QUEUE_MODE` | off | off / enqueue_only / worker；非法值回退 off |
| `STAGE_LEASE_SECONDS` / `STAGE_HEARTBEAT_SECONDS` / `STAGE_REAPER_INTERVAL_SECONDS` | 60 / 20 / 30 | 租约、心跳（须 < lease/2）、reaper 周期 |
| `STAGE_CLAIM_BATCH` / `STAGE_CLAIM_MAX_BUSY_RETRIES` / `STAGE_WORKER_CONCURRENCY` / `STAGE_WORKER_POLL_SECONDS` | 4 / 10 / 1 / 2.0 | 单次 claim 上限、claim 遇 SQLite busy 的最大重试次数、worker 线程数、空队列轮询 |
| `STAGE_MAX_ATTEMPTS` / `STAGE_RETRY_{BASE,MAX}_SECONDS` / `STAGE_RETRY_JITTER` / `STAGE_RETRY_AFTER_MAX_SECONDS` | 3 / 2 / 300 / 0.2 / 600 | 可重试失败额度、指数退避+抖动、Retry-After 上限 |
| `STAGE_BUDGET_DEFER_{BASE,MAX}_SECONDS` / `STAGE_BUDGET_MAX_DEFERRALS` | 30 / 900 / 0 | 预算/熔断延迟重试间隔（不消耗重试额度；达上限后固定最大间隔） |
| `STAGE_SHUTDOWN_GRACE_SECONDS` / `STAGE_RESULT_MAX_BYTES` | 20 / 65536 | 优雅停机等待、单阶段结果上限（超限按 input_invalid 失败） |
| `STAGE_CLAIM/HEARTBEAT/PERSIST_BUSY_TIMEOUT_MS`、`STAGE_PERSIST_MAX_RETRIES` | 3000/1000/5000、5 | SQLite busy 等待与持久化重试 |
| `STAGE_QUEUE_STATS_ENABLED` | 1 | `/v1/stats/llm` 是否附带 `stage_queue` |
| `LLM_MODEL_MAX_CONCURRENCY` / `NEWS_SOURCE_MAX_CONCURRENCY` | 0 / 2 | 每模型并发 / 每来源抓取并发（与旧默认兼容） |

- **数据与兼容**：新增 `analysis_runs`（run_uid/job_id/legacy_run_id/trigger/params/status/lease/heartbeat/attempts/error_category/error_summary/retry_after_at 等）；`analysis_jobs` additive 增 `analysis_run_id/heartbeat_at/retry_after_at/error_category/partial/degraded/progress_json`；WP3 已建的 `analysis_stage_runs`（lease/retry/reuse/degraded 列）与 `analysis_stage_results` 直接复用，不建重复表。ingest 每批次同时写旧 `runs` 与 `analysis_runs`（`legacy_run_id` 指向旧 runs，`analysis_run_id` 统一指 `analysis_runs.id`）；旧库只读缺新表/新列启动报清晰 `RuntimeError`。阶段/运行/输入表已纳入 `RETENTION_DAYS` 清理（活跃阶段与当前投影引用保留，见 `app/db.py` helper 与 WP10 报告）。
- **API 兼容**：`/v1/jobs` 保留旧 8 字段与 4 状态，只追加 `analysis_run_id/run_uid/progress/attempts/retry_after_at/retry_after_seconds/partial/degraded/error_category/heartbeat_at`（旧 job 无 run 时为 null/0/false，不查阶段表；有阶段 run 时聚合 progress/attempts）。列表接口按 `analysis_run_id IN (...)` 批量取 run 与阶段聚合（避免每 job 的 N+1 查询）；错误仍走统一脱敏 envelope，不透出堆栈/密钥/正文。`/v1/stats/llm` 保留旧 `queue` 并追加 `stage_queue`（counts/by_stage/pending/oldest_queued_wait_seconds/next_retry_at/active_leases/runs，无高基数字段）。
- **已知边界**：旧 `analyze_batch`/`/v1/jobs` 仍走 legacy 批处理（`STAGE_QUEUE_MODE != off` 时仅关联 `analysis_runs` 账本，不把旧 job 拆成阶段）；阶段/运行/输入表清理策略未纳入 prune；默认假设单主机/时钟同步；embedding 不可用时该阶段 `failed/input_invalid`（不阻塞必需 6 阶段投影，run 记 partial）。

### WP8 数据库与搜索热路径（索引/语义去 body）

- **索引**：`init_db()` 幂等补建四条过滤+时间排序表达式复合索引（`category`/`source`/`value_band`/`COALESCE(industry,'')` + `COALESCE(NULLIF(published_at_utc,''),published_at) DESC, article_id DESC`），列表筛选分页不再走 TEMP B-TREE；只读部署缺任一必需索引会启动即报清晰错误（请先以可写方式启动一次），可写旧库自动补齐。
- **查询**：`/v1/articles` 的 `offset>=total` 在 COUNT 后直接返回空页（`data: []`，`meta.total`/`undated_excluded` 保持）；语义检索首轮候选只取元数据+向量，入选后按 ID 批量取正文再重排/打分，`include_body` 与排序/分数不变。
- **隔离基准**：`python tools/wp8_insight_bench.py --rows 5000 --seed 20261230 --iterations 20 --write-rounds 20 --out-dir .local/wp8-insight-bench`（临时库 + 确定性假向量，不联网、不读真实数据；报告只含聚合指标/EXPLAIN）。数字与残余风险见 `docs/implementation-reports/wp8-insight-report.md`；FTS5 未默认引入，query embedding 缓存见 WP7，profile 缓存待 HTTP 证据。

### WP7 阶段缓存、输入预算、近重复提示与 embedding 复用

- **持久阶段缓存**：`app/stage_cache.py` 新增 additive 表 `stage_cache` / `stage_cache_articles` / `stage_cache_events`（`init_db()` 幂等建表/索引，旧库自动补建；只读库完整 schema 可启动、缺表/缺列快速失败）。键基于 `(namespace, content_hash, hash_version, stage, stage_version, schema_version, prompt_version, model_version, config_hash)`，与 WP3/WP4 `stage_key`/`stage_input_hash`/`stage_versions` 对齐；prompt/模型/schema/配置/内容/namespace 变化自然 miss。只缓存 schema 校验通过且**主引擎非降级**（LLM 阶段必须 `engine=llm, degraded=0`）的结果与 engine metadata（不存 prompt/正文/密钥）；规则/降级兜底结果一律不缓存，provider 恢复后同内容会重新调用 LLM（命中时 engine=cache、stage 遥测 cache_hit=1、degraded=0）。TTL（默认 7 天，**TTL=0 表示禁用缓存而非永不过期：新写入 skip/ttl_disabled，读取存量未过期行也直接不命中**）+ 容量上限（条数/字节）+ LRU 淘汰；损坏行/过期/旧降级行自动删除并回退正常执行；写入与 WP4 阶段结果同一事务且幂等，缓存写入失败不影响阶段结果。按文章撤销/删除（共享条目仅解除关联，独占条目删除）、隐私 purge（namespace 清理不遗留悬挂关联）、保留期 prune 级联清理；`prune_stage_cache` 在 `prune`/worker 维护中执行，事件表按 `STAGE_CACHE_EVENT_RETENTION_DAYS` 有界清理；`STAGE_CACHE_ENABLED=0` 可整体关闭。
- **输入规范化与预算**：`app/input_budget.py` 提供确定性 HTML 规范化（去 nav/header/footer/script/style、重复 footer 与版权/分享行，保留标题和正文段落；`STAGE_INPUT_NORMALIZE_MODE=off` 默认不改写，`text|html|auto` 可选且独立于预算模式——即使默认 legacy 也会先规范化；`off` 时逐字节兼容旧行为）、按阶段字符/token 预算（tag/relevance/extract/value/embedding 默认继承现有 `TAG_BODY_CHARS`/`RELEVANCE_BODY_CHARS`/`EXTRACT_BODY_CHARS`/`VALUE_BODY_CHARS`/`EMBED_MAX_CHARS`，`STAGE_BUDGET_*_{CHARS,TOKENS}` 仅在显式配置时覆盖，不缩小默认上限；token 预算对 embedding 实际输入同样生效：effective=min(chars,tokens*2)）。**抽取特殊语义（M1）**：默认 legacy 下规则/本地抽取仍看到完整正文（超过 6000 字的字段不再被预截断丢失），仅 LLM prompt 内部按 `EXTRACT_BODY_CHARS` 截断；显式 `STAGE_BUDGET_EXTRACT_CHARS/TOKENS`（即使仍在默认 legacy 模式）或显式 `segmented` 都采用可回溯分段选摘而不是头截断，保留含截止/联系方式/金额的尾段，规则/LLM 均可抽取关键字段（task-52 修复）。`STAGE_INPUT_BUDGET_MODE=legacy`（默认保守）对 tag/relevance/extract/value/embedding 短文本逐字节等价旧行为；显式设 `segmented` 后超预算长文按 `[段i/N 原文start-end]` 可回溯标记选摘。不改写已落库的 `content`/`raw_content`/`body_html`。
- **近重复提示**：`app/similarity.py` 严格 hash 直接使用 WP3 `analysis_contract`（含 `list_title` 回退，与 WP3 snapshot 一致；阶段复用沿用 WP3/WP4），近重复使用确定性 simhash64/minhash 仅写入 `near_duplicate_hints` 指标（含 exact_match 标记与内容 hash 列；空/纯空白正文不产生假配对），`NEAR_DUPLICATE_HINTS_ENABLED`/`NEAR_DUPLICATE_SIMHASH_THRESHOLD` 已接入 `analyze_batch` 与 WP4 投影路径（仅指标；**绝不自动合并/删除/改写**用户可见的不同公告）；`tools/wp7_cache_report.py` 可查看汇总。
- **embedding 复用**：`article_embeddings` additive 增 `content_hash/hash_version/preprocess_version` 与 `EMBEDDING_PREPROCESS_VERSION`（默认 `article-embed-v1`）；`missing_embedding_ids`/`save_embedding`/`backfill-embeddings`/`embed_missing` 与 WP4 embedding 阶段按内容签名+模型+预处理版本复用，未变时不调用模型；旧行缺签名但 `text_hash` 匹配时兼容保留。token 预算（`STAGE_BUDGET_EMBEDDING_TOKENS`）通过同一 `effective_embed_chars` 作用于实际运行时输入/回填/版本指纹。query embedding 用 `app/query_cache.py` 进程内短 TTL（默认 300s/256 条，**TTL=0 禁用缓存：读取已有条目也不命中**）+ LRU 缓存：键同时含模型/预处理版本/规范化 query hash 与**实际嵌入文本 hash**（同 key 必对应同一嵌入文本；空白变体不共享 key），按 runtime 隔离，同 query 并发 single-flight 只计算一次；实际送入模型的 query 保持原始文本，因此缓存开/关与全角/空白变体 query 的结果顺序稳定且与旧实现一致；失败不缓存下次重试；`QUERY_EMBED_CACHE_*` 可配置。`search_semantic` 已接入且保持 WP8「候选 SQL 不取 body、入选再取」与结果顺序/字段等价。
- **观测与报表**：`tools/wp7_cache_report.py --db data/insight.db --format json|table|markdown`（默认只读连接；`--near-duplicate-scan` 需显式开启才写提示行）输出命中率、命中延迟 P50/P95、缓存条数/字节/DB 空间、失效原因（过期/损坏/淘汰/按文章撤销/非主引擎降级拒绝）、embedding 复用签名覆盖与按当前模型/预处理/文本签名校验的真实 `reuse_ready/stale` 口径（只读连接对路径做 URI 转义）；`/v1/stats/llm` 保留原字段并追加 `stage_cache`（旧库安全降级）。
- **默认与验证**：默认安全配置不提高并发、不缩小正文上限；`tests/test_wp7_cache.py`、`test_wp7_input_budget.py`、`test_wp7_embeddings.py`、`tests/tools/test_wp7_cache_report.py` 覆盖同输入命中零 provider 调用、版本失效、TTL/容量/损坏/写失败回退、按文章撤销/隐私/prune 级联、规范化/长文分段、近重复不合并、embedding 复用、query single-flight 与报表。

### WP6 分阶段引擎路由、shadow 对比与离线评估

- **阶段开关（默认全 legacy）**：`CLASSIFY_ENGINE_MODE` / `RELEVANCE_ENGINE_MODE` / `TAGS_ENGINE_MODE` / `VALUE_ENGINE_MODE` = `legacy`（默认，行为与改动前一致）|`shadow`（主路径输出/响应/DB 正式字段不变，另记录确定性规则候选）|`rules`（**仅显式配置**时把现有规则作为主引擎，跳过对应 LLM 调用）。非法值回退 `legacy` 并告警。分类开关同时覆盖 category 与 industry 两维，二者各自记录 engine/置信度/版本。
- **canary**：统一 `STAGE_ENGINE_CANARY_SOURCES`/`STAGE_ENGINE_CANARY_PERCENT` 与阶段级 `{CLASSIFY,RELEVANCE,TAGS,VALUE}_CANARY_*`；来源逗号分隔，百分比 0-100（`(stage, article_id)` SHA-256 确定性分桶，重跑/重试稳定）；阶段级非空覆盖统一值；非法/越界百分比回退 0（不选中）并告警；已配置但无有效来源项的名单 fail-closed 不做空名单（不会放大到全部来源），阶段级非法名单不回落全局名单。把阶段模式改回 `legacy` 即可即时回滚。
- **other 短路**：`other`/空/未知分类的价值分仍为确定性短路（`other_cap_short_circuit`、`engine=deterministic`），rules/shadow 都不额外调用 LLM 也不重复规则。
- **shadow 脱敏表**：`analysis_shadow_results` 每行仅含 article_ref 去标识化伪名、source、stage/dimension、baseline/candidate 的 engine/version/prompt_version/confidence/closed-set label/score JSON、agree、fallback_reason；写入用嵌套 SAVEPOINT 且全程吞掉异常，失败不影响主路径；保留期 `ANALYSIS_SHADOW_RETENTION_DAYS`（默认 7）纳入 `prune_old_data` 与 dry-run 计数（dry-run 与真删同口径，含 7–90 天窗口）；`RETENTION_DAYS<=0` 保留文章时仍按独立 shadow 保留期清理影子表。`article_ref` 默认 128-bit（32 hex）SHA-256 截断哈希伪名（已知 article_id 可确认），配置 `ANALYSIS_SHADOW_REF_KEY` 后为 HMAC-SHA256；WP7 缓存命中（含同内容第二篇）也会重建候选并写 shadow 行，缓存键包含阶段路由模式，rules 模式不复用 llm 缓存。
- **可追溯版本**：`analyzed_articles.engine_metadata_json` 及 WP4 `analysis_stage_runs.rule_version/confidence` 记录 engine/model_version/rule_version/prompt_version/confidence/fallback_reason（分类 category/industry 分维度各自规则版本与 engine，不串用）；缓存命中时保留底层 engine/model/prompt/版本/置信度并另记 `cache_hit=true`（阶段行 engine 仍按 WP7 契约为 cache）；backfill 写入正式列时同步合并对应阶段/维度的 metadata。旧 `category_engine/industry_engine/relevance_engine/tag_engine/value_engine` 字段与 API 语义不变。重分析更新 latest 物化结果；`article_value_scores` 保留不同 `score_version` 旧版本（同版本按原语义覆盖），`get_value_score(score_version=...)` 可查旧版本，客户端读最新物化列。
- **离线评估**：`python tools/eval_stage_strategies.py --gold <gold-1.jsonl> --baseline-pred <llm.jsonl> --candidate-pred rules=<rules.jsonl> [--value-targets <json>] [--slice-map <json>] [--baseline-version ... --prompt-version ... --temperature ...] --out-json ... --out-md ...`；预测每行 `{"record_id":... 或 "article_hash":..., "predictions": {category, industry, tags, relevance(0-100) 或 relevance_score(0-1), value_band, value_score(0-1)}}`（article_hash 键自动映射）。输出 category/industry accuracy+宏/微 F1+混淆矩阵、relevance MAE（缺失按 100 惩罚并单列 non-null/coverage）/Spearman/Kendall/NDCG@k/MRR@k、tags micro P/R/F1/exact、value band accuracy/band ordinal MAE/Spearman（提供 `--value-targets` 时另出数值 MAE/Spearman）；按 category/source/length/date（可选 `--slice-map` 的月份）/html_quality/content_quality/industry 切片并带 bootstrap 95% CI；缺失策略显式写入 `missing_policy`：分类/value band 缺失计 `<null>` 类，tags 缺失计 `<missing>` 错误哨兵（降低 micro/macro/exact，不得满分），relevance 缺失 MAE 按 100 惩罚且不参与排名，value_score 缺失从数值对排除并给 coverage；`available/coverage/missing` 不静默。`provenance` 记录 baseline 版本/提示词/温度与输入文件 SHA-256 及 gold 快照 hash；`acceptance_eligible` 除 500 篇/50 来源/分层门槛外还要求 baseline 与候选所有阶段预测覆盖完整（否则 `prediction_*_incomplete` blockers）。无 `--gold` 时运行内置合成自测并强制 `acceptance_eligible=false`（真实 500 篇冻结 test 未提供前不得宣称达标）。输出仅聚合/脱敏，不含正文/标题/URL/逐条预测。
- **验证**：`tests/test_wp6_routing.py`（20 项）与 `tests/tools/test_eval_stage_strategies.py`（9 项）覆盖 legacy 默认、shadow 不改正式输出、脱敏/写失败不阻断、rules canary 来源/比例/非法来源 fail-closed/回滚、other 短路、WP4 阶段执行器与 worker 持久化、缓存命中 shadow/metadata、分维 projection metadata、backfill metadata、value 版本保留、shadow prune 7–90 天与 RETENTION_DAYS<=0 独立清理、手算指标/切片/CI/缺失口径/article_hash 键/覆盖率门槛/provenance；报告见 `docs/implementation-reports/wp6-report.md` 与 `wp6-fix-report.md`。

## 测试与 CI

```bash
# 宿主机（dev 依赖已固定 ruff/mypy/pyyaml 版本，与 CI 一致）
pip install -e ".[dev]"
ruff check .
mypy
python tools/yaml_lint.py   # 与 CI 的 yaml lint job 跑同一份脚本
pytest -q

# 或在镜像里跑（tests/ 与 tools/ 不进镜像，必须挂载；镜像也不带 pytest）
docker compose run --rm -v "$(pwd)/tests:/app/tests" -v "$(pwd)/tools:/app/tools" \
  --entrypoint sh insight -c "pip install --user -q pytest pyyaml && python -m pytest tests -q"
```

`.github/workflows/ci.yml` 在 PR 与 master 推送时跑三个 job，全部为合并前必须通过的检查：

| job | 内容 |
| --- | --- |
| `python 3.10`–`3.14` | compileall + ruff + mypy（仅 3.12）+ pytest，五个版本矩阵 |
| `yaml lint` | 用 `tools/yaml_lint.py` 解析仓库内所有 YAML：拒绝重复映射键、支持多文档、不误杀 `<<` 合并键 |
| `docker build + container smoke` | 构建镜像、容器内跑 pytest、启动容器请求 `/health` |

配合仓库规则集 `pr-protection`（`master`）：禁止删除分支与强推、要求上述 7 个 GitHub Actions 检查全绿、要求所有 review thread 已解决、CodeRabbit 机器人为必过检查。`required_approving_review_count` 为 0——GitHub 不允许仓库所有者批准自己的 PR，若设为 1 会让单人维护的 PR 永久卡住。

规则集保留了 `bypass_actors`（RepositoryRole / always），单人维护时只有这一条路可走。允许 bypass 的情形仅限：**CodeRabbit 侧故障或配额耗尽导致 required check 永久 pending**，且此时必须人工确认本地 `ruff check .`、`mypy`、`pytest -q` 与 `docker build` 全部通过后再合入。GitHub Actions 的 7 个检查不允许 bypass——它们是本地可复现的。

覆盖：日期归一（绝对/相对/跨年/月底/无基准）、闭集守卫（词表外丢弃、去重、max_tags）、一级分类（词表外大类回落兜底、置信度夹取、并列按声明顺序、未带 `categories.json` 的旧部署退回单级打标、类别引用标签必须存在）、类内打标范围（跨类标签打不进、兜底类只保留 `domain` 组）、demo 模式端到端（分类 + 打标 + 申报抽取 + `due_before` 查询）、申报准备清单（规则顺序、`excerpt` 原文定位校验、「LLM 不可用 → 规则」降级、清单端点 404/200）、分类与标签端点、重跑幂等。

## 已知限制

- `q` 至少要有 1 个非空白字符：空串与纯空白都返回 422，避免同一件事两种响应码；

- 抽取质量取决于模型与 prompt，本项目只保证「不越界」（不造标签、不造字段、值可定位），不保证召回；
- 相对截止时间只覆盖常见表述（`N日内`/`N个工作日`/`本月底`），「公示结束后5个工作日」这类链式表述仍会漏；
- 分析作业跨进程全局串行（同步接口与异步 job 共用 `DATA_DIR/.insight.analyze.lock` 文件锁），长批次请用 `POST /v1/jobs`；API 多 worker 只提升查询并发，分析仍单批次执行，多副本部署仍需外部队列；
- LLM 调用成本：行业与大类合并为一次组合 LLM（双维独立校验）；`other`（含未知/空分类）跳过价值分 LLM，确定性规则分受 `other_cap` 封顶、`engine=deterministic`（不参与 backfill 重试）；非 `other` 才调用价值分；清单改为 `POST /checklist` 按需生成，不再在分析/补分析时自动生成。每篇自动 LLM 调用：`other` 2 次（组合分类+语义相关性），非 `other` 5 次（组合分类+语义相关性+打标+抽取+价值分）；管理员按需生成清单额外 1 次。实际吞吐取决于供应商并发与限流，`ANALYZE_CONCURRENCY` 只是本地上限，`LLM_MAX_CONCURRENCY` 另外限制真正同时在途的供应商请求；遇到 429/5xx 会优先按 `Retry-After`、否则指数退避并加抖动重试；
- `RETENTION_DAYS` 默认 90：启动时和每次成功分析后自动硬删除更早的 `analyzed_articles`/`article_tags`/`extractions`/`article_checklists`/`notifications`、`runs`、已完成的 `analysis_jobs`、`llm_attempts`/`llm_stage_events`、WP7 缓存、`analysis_article_inputs`（完整正文快照）、`analysis_stage_runs`/`analysis_stage_results`/`analysis_runs`/`ingest_events`、`operation_logs` 以及过期/撤销的 `sessions`，不保留归档；仍被活跃阶段或当前投影引用的数据会保留；
- 一级分类的边界靠 `categories.json` 的 `description` 与 `keywords` 人工维护：规则引擎按关键词计分，遇到「专项资金申报通知」这种同时命中资金补贴与项目申报的文章，会归到分数更高的那一类，另一类的二级标签随之拿不到（目前 `funding_subsidy` 的白名单不含 `project_application`，这类文章不会触发申报抽取）；需要时给该类补 `project_application` 标签即可；
- 分类按「保留式」写入：重跑时没做分类（例如临时移走 `categories.json`、回退到旧版本）只会更新标签，不会清空已有分类；但此时标签是按全词表打的，可能出现分类与标签不同源的行（`category=project_application` 却带 `ipo` 标签）。恢复词表后再跑一次即回到类内一致；
- 分类功能上线前已分析的历史行 `category` 为 `NULL`：`/v1/categories` 里统计不到、`?category=` 也筛不出来，需要 `analyze --force` 重跑才会补上分类；这与归到 `other` 是不同的状态；
- 检索是字面匹配 + 闭集标签的混合，不做分词、不做同义词扩展（「补贴/资助」靠词表 `keywords` 打通），也不做拼音或错别字容忍；候选集上限 2000 行，命中面极广的泛词会被截断；
- 检索排序是**人工设定的权重**（标签 0.70 / 标题 0.20 / 正文 0.10），不是学习出来的排序模型；它保证「标签命中优先、长文不占优、结果稳定可复现」，不保证符合每个人的直觉。要调权重改 `app/search.py` 顶部常量并补用例；
- 正文副本（`body`）使库体积约增加一倍多，且会随保留期一起被删除；`RETENTION_DAYS` 之后连同正文一起消失，检索结果也随之减少；
- 演示数据与规则引擎只用于跑通链路，不作为效果基线。

## 致谢

架构取舍来自这几个项目的公开实践：[karakeep](https://github.com/karakeep-app/karakeep)（闭集标签）、[autolabel](https://github.com/refuel-ai/autolabel)（LLM 标注 + 校验）、[TrendRadar](https://github.com/sansan0/TrendRadar)（新闻流水线与推送形态）、[GeneralNewsExtractor](https://github.com/kingname/GeneralNewsExtractor)（上游正文抽取）。

## License

MIT，见 [LICENSE](LICENSE)。注意上游 news-crawler 为 GPL-3.0，本项目通过 HTTP 调用其 API，不链接其代码。
