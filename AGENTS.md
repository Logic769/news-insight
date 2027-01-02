# 多 Agent 协作开发说明（Project Guide）

> 本文档面向参与本项目的所有开发者与自动化 Agent。开始修改代码前，请先完整阅读本文档；如果本文档与代码实现冲突，以代码为准，并同步更新本文档。
>
> 姊妹文档：上游爬虫项目 [news-crawler](https://github.com/Logic769/news-crawler) 的 `AGENTS.md`。两份文档结构相同，但职责边界严格分开：本项目**不抓取、不解析 HTML、不碰爬虫数据库**。

---

## 1. 项目概况

**news-insight** 是 news-crawler 的下游分析服务，把新闻爬虫抓到的新闻变成**结构化、可查询的情报**：

1. **分大类** —— 先单选一个一级分类（项目申报 / 行业政策 / 人才申报 / 企业资质申报 / 资金补贴 / 兜底 `other`），类别定义在 `categories.json`；
2. **打标签** —— 只能从该类允许的受控标签（闭集多标签）中选择，模型不许自造标签，也拿不到别的类的标签；
3. **抽关键线索** —— 文章归入唯一大类后，按 schema 的 `category` 命中该类专属字段，进入 schema 驱动的事实抽取（项目申报看申报主体/材料/截止时间/资助额度/申报渠道；行业政策看文号/政策类型/施行日期/有效期/主要举措；人才、资质、资金补贴各有独立字段）；
4. **出准备清单** —— 把抽到的事实按申报执行顺序排成可直接照做的清单（确认项目 → 核对资格 → 备材料 → 系统填报 → 核对经费 → 记下咨询方式 → 截止前提交），每项标注原文依据或「流程建议」；
5. **落库 + 出接口** —— 结果存独立 SQLite，通过 FastAPI 的 `/v1` 暴露，供后续业务系统消费。

它与上游之间只有一条 HTTP 契约：读 `news-crawler` 的 `/v1/articles`（列表）与 `/v1/articles/{id}`（详情），用上游的 `id` 作为 `article_id` 对齐。

### 为什么独立成项目

| 关注点 | news-crawler | news-insight |
| --- | --- | --- |
| 职责 | 抓取、正文抽取、去重 | 语义标注、结构化抽取 |
| 依赖 | lxml / Playwright | LLM API |
| 写库 | `news.db`（单 worker 写入） | `insight.db`（另一个进程、另一个文件） |
| 失败影响 | 抓不到新闻 | 分析结果缺失，可重跑 |
| 许可证 | GPL-3.0 | MIT |

两个进程写同一个 SQLite 文件会制造 `database is locked`，这是结果放在独立库文件的直接原因；许可证隔离（GPL-3.0 与 MIT）也要求只通过 HTTP 调用、不链接上游代码。

### 关键信息

| 项目 | 内容 |
| --- | --- |
| 当前正式版本 | `0.1.0`（`pyproject.toml` 与 `app/__init__.py` 必须同步） |
| 开源协议 | MIT（全文见 `LICENSE`） |
| 主仓库 | https://github.com/Logic769/news-insight |
| 上游仓库 | https://github.com/Logic769/news-crawler（GPL-3.0，仅 HTTP 调用） |
| 默认分支 | `master` |
| Python 版本要求 | `>=3.10`（CI 矩阵覆盖 3.10–3.14） |
| 默认端口 | `8020`（容器内 uvicorn；宿主机默认只绑 `127.0.0.1`） |

---

## 2. 技术栈

| 类别 | 技术 | 说明 |
| --- | --- | --- |
| 语言 | Python 3.10+ | 使用 `from __future__ import annotations` 与联合类型语法 |
| HTTP API | FastAPI + Uvicorn | `create_app()` 工厂，`/v1` 路由，Pydantic v2 校验 |
| 出站 HTTP | httpx | 上游客户端与 LLM 客户端共用；LLM 客户端全进程共享连接池 |
| 数据存储 | SQLite（标准库 sqlite3） | 单文件 `insight.db`；WAL + `busy_timeout=30000` |
| 并发模型 | `concurrent.futures.ThreadPoolExecutor` | 文章级并发；**主线程唯一写者**，按批 commit |
| LLM | 任意 OpenAI 兼容 `/chat/completions` | `response_format={"type":"json_object"}`，返回 JSON |
| 打包 | hatchling + pyproject.toml | `pip install .`，可选 `[dev]` / `[yaml]` |
| 代码质量 | ruff + mypy | 规则与版本固定在 `pyproject.toml`，与 CI 一致 |
| 测试 | pytest | `tests/` 下 23 个测试文件 |
| CI | GitHub Actions | `ci.yml`：python 3.10–3.14、yaml lint、docker build + container smoke |
| 部署 | Docker / Docker Compose | 镜像 `news-insight:0.1.0`，容器内 uid 10001 |

运行依赖（`pyproject.toml`）：

```toml
"fastapi>=0.110"
"uvicorn[standard]>=0.27"
"httpx>=0.27"
"pydantic>=2.6"
```

开发依赖 `[dev]`：pytest、ruff（固定版本）、mypy（版本与 CI 一致）、pyyaml、types-PyYAML。`[yaml]` 只装 pyyaml —— 专供 yaml lint job，避免为校验两个 YAML 拉全部运行依赖。

---

## 3. 目录结构与职责

```text
news-insight/
├── app/
│   ├── __init__.py            # __version__ = "0.1.0"
│   ├── __main__.py            # CLI：analyze / prune / init / backfill-bodies / health
│   ├── settings.py            # frozen dataclass Settings，全部来自环境变量
│   ├── news_client.py         # 上游 /v1 只读客户端（分页 + 详情补正文）
│   ├── llm.py                 # OpenAI 兼容 chat_json（连接池 + 信号量 + 退避重试）
│   ├── tagging.py             # 行业+大类组合分类（一次 LLM）+ 类内闭集多标签打标（LLM + 规则降级）
│   ├── extraction.py          # schema 驱动事实抽取（日期归一 + 原文定位校验）
│   ├── checklist.py           # 申报准备清单（派生视图，LLM + 规则降级）
│   ├── checklist_service.py   # 清单输入适配与按需生成服务（仅 HTTP POST 调用）
│   ├── pipeline.py            # 单批次编排：拉取 → 并发分析 → 主线程批量落库
│   ├── relevance.py           # 旧文章级语义相关性评分（独立 LLM + 规则降级；保留兼容/推荐）
│   ├── valuation.py           # v2.1 文章价值分：按分类整体 LLM rubric + 分类贴合/复核 + other 封顶 + 规则兜底
│   ├── lockfile.py            # 跨进程文件锁（ANALYZE_LOCK 的实现）
│   ├── jobs.py                # 进程内异步作业 JobManager + 跨进程 ANALYZE_LOCK
│   ├── prune.py               # 保留期清理（默认 90 天）
│   ├── search.py             # 关键词检索与相关度打分（前端拿不到查询覆盖度，排序必须后端算）
│   ├── search_semantic.py    # 语义检索：向量召回 + 每类 top-K + 重排（mode=semantic）
│   ├── model_runtime.py      # 本地嵌入/重排模型 runtime（fastembed，同进程；不可用→回退 keyword）
│   ├── backfill_embeddings.py # 语义检索回填（article_embeddings）与 download-models
│   ├── backfill_value.py      # 价值分 v2 分批回填（缺行/规则重试/分层抽样/干跑）
│   ├── backfill.py           # 给历史行回填正文副本（只搬文本，不重跑模型）
│   ├── db.py                  # SQLite schema 与全部读写函数
│   ├── main.py                # FastAPI 应用工厂与 /v1 路由
│   └── vocab/
│       ├── categories.json    # 一级分类词表（6 类：5 大类 + other 兜底）
│       ├── value_rubrics.json # 价值分 v2.1 整体分类 rubric、提示词、阈值与兼容旧字段
│       ├── tags.json          # 受控标签词表（45 个标签，3 个分组）
│       └── schemas/
│           ├── project_application.json       # 项目申报 schema（10 字段）
│           ├── industry_policy.json           # 行业政策 schema（9 字段）
│           ├── talent_application.json        # 人才申报 schema（11 字段）
│           ├── enterprise_certification.json  # 企业资质 schema（12 字段）
│           └── funding_subsidy.json           # 资金补贴 schema（12 字段）
├── fixtures/articles.json     # demo 模式内置 4 篇新闻
├── tests/                     # pytest：test_*.py 共 23 个
├── tools/yaml_lint.py         # CI 的 YAML 门禁脚本（拒绝重复映射键；支持多文档；不误杀 << 合并键）
├── Dockerfile
├── docker-compose.yml
├── pyproject.toml
├── renovate.json
├── README.md                  # 面向用户的中文使用文档
├── AGENTS.md                  # 本文档，面向开发者与 Agent
├── LICENSE                    # MIT
└── .github/workflows/ci.yml
```

### 模块职责速查

| 函数 / 类 | 位置 | 职责 |
| --- | --- | --- |
| `Settings` / `load_settings()` | `app/settings.py` | 冻结配置对象，全部字段由环境变量注入；缺 `INSIGHT_API_KEY` 且未强制时打 warning |
| `NewsClient.list_articles()` | `app/news_client.py` | 读上游列表，分页直到取够 `limit`；返回 `(articles, mode)` |
| `NewsClient.hydrate_bodies()` | `app/news_client.py` | live 模式逐篇拉详情补正文，按 `NEWS_DETAIL_CONCURRENCY` 并发，去重，失败标 `body_ok=False` |
| `LLMClient.chat_json()` | `app/llm.py` | 调 `/chat/completions` 并解析 JSON；429/5xx 退避重试（优先 Retry-After） |
| `load_vocab()` | `app/tagging.py` | 读 `vocab/tags.json`，返回 (原始 payload, [TagDef])；`lru_cache` |
| `load_categories()` / `classify_article()` | `app/tagging.py` | 读 `vocab/categories.json`；单选一级分类，LLM 不可用时降级规则引擎，缺文件退回单级打标 |
| `tags_for_category()` / `tags_for_unclassified()` | `app/tagging.py` | 把二级标签收窄到大类白名单；兜底类只保留 `domain` 组 |
| `tag_article()` | `app/tagging.py` | 返回 `(hits, engine)`；有 LLM 走模型，失败或无凭证降级规则引擎 |
| `load_schemas()` / `extract_article()` | `app/extraction.py` | 按 `category` 路由 schema（旧调用可用 `trigger_tags`）；日期归一与原文定位校验 |
| `build_checklist()` | `app/checklist.py` | 由已抽取事实生成准备清单；LLM 失败降级规则引擎 |
| `checklist_input_from_detail()` / `build_for_input()` | `app/checklist_service.py` | 从文章详情构造清单输入（要求项目申报标签、抽取块与正文）；API 与 pipeline 共用的生成入口 |
| `analyze_batch()` | `app/pipeline.py` | 单批次全流程编排，返回本次统计 |
| `JobManager` | `app/jobs.py` | 异步作业提交/执行/状态落库；单 worker 串行 |
| `prune()` | `app/prune.py` | 删除超过保留期的分析结果，可选 VACUUM |
| `create_app()` | `app/main.py` | 构建 FastAPI 应用、鉴权中间件与 `/v1` 路由 |
| `resolve_query()` / `score_article()` | `app/search.py` | 把用户输入映射到闭集标签 + 字面词，并按「标签置信度 × 覆盖度 + 标题/正文命中」打分 |
| `search_grouped()` | `app/db.py` | 检索入口：候选集 → 打分 → 按 6 大类（含 `other` 兜底）分桶，类内按所选 `sort` 排序（默认相关度降序），返回前端直接渲染的结构 |
| `search_semantic()` | `app/search_semantic.py` | 语义检索：向量 cosine 召回 → 每类 top-K → 重排 → 阈值过滤；返回同形结构，另加 `mode`/`semantic` 与 `relevance.semantic_score`/`rerank_score` |
| `LocalModelRuntime` | `app/model_runtime.py` | 进程内 fastembed 嵌入/重排（`local_files_only=True`、threading.Lock 串行）；`available=False` 时回退 keyword |
| `backfill_embeddings()` / `embed_missing()` / `download_models()` | `app/backfill_embeddings.py` | 回填 `article_embeddings`；analyze 收尾补嵌入；Docker 构建期下载模型 |
| `search_candidates()` | `app/db.py` | 候选集：`py_norm` 归一后的 `instr` 预筛，截断前按与 `sort` 一致的时间序（`published_asc` 最早优先，其余最新优先，`article_id` 兜底）定序后 `LIMIT`，保证截断集合确定 |
| `backfill_bodies()` | `app/backfill.py` | 给历史行补 `body`（逐篇取上游详情），可重复执行、单篇失败不中断 |
| `save_analysis()` | `app/db.py` | 幂等替换单篇分析结果（SAVEPOINT + 可选批量提交） |
| `prune_old_data()` | `app/db.py` | 子表 → 主表 → runs → 已完成 analysis_jobs 的硬删除 |

### 本地私有文件（绝对不要提交）

- `.env`：本地凭证（LLM key、`INSIGHT_API_KEY`、`NEWS_API_KEY`）；
- `data/`、`data_live/`、`*.db`、`*.db-wal`、`*.db-shm`：本地数据库与侧车文件；
- `backups/`：本地备份（可能含 `.env` 与站点配置）。

以上均已在 `.gitignore` 中；`.dockerignore` 另外排除 `.env`、`data`、`tests`、缓存目录。

---

## 4. 核心数据流

```text
docker compose up -d
        │
        ▼
POST /v1/jobs（异步）或 POST /v1/analyze（同步）或 CLI python -m app analyze
        │
        ▼
analyze_batch()
        ├── NewsClient.list_articles(limit)      # 上游 /v1/articles 分页，order=published_desc
        ├── NewsClient.hydrate_bodies()          # live 模式逐篇 GET /v1/articles/{id} 补 raw_content
        ├── db.analyzed_ids() 预过滤             # 已分析 → skipped（不补生成清单）
        ├── ThreadPoolExecutor(_analyze_one)     # 每篇：组合分类（行业+大类）→ 相关性 → 类内打标（other 走规则）→ 命中 schema 才抽取 → 价值分（other 短路）
        ├── 主线程 _persist_result()             # SAVEPOINT 写单篇，每 ANALYZE_WRITE_BATCH 篇 commit
        └── db.record_run_finish()               # runs 统计（scanned/analyzed/skipped/errors/detail）
        │
        ▼
insight.db（analyzed_articles / article_tags / extractions / article_checklists / notifications / runs / analysis_jobs）
        │  analyzed_articles.body 随分析结果落库（检索用），历史行靠 backfill-bodies 回填
        │
        ▼
GET /v1/articles、/v1/articles/{id}、/v1/articles/{id}/checklist、/v1/extractions、/v1/categories、/v1/tags/stats、/v1/search
```

### 并发与写入模型（关键）

1. **文章级并发，篇内串行**：`ANALYZE_CONCURRENCY`（默认 100，上限 200）控制同时在途的文章数；每篇文章内部依次「组合分类（行业+大类一次 LLM）→ 语义相关性 → 类内打标 → 按该大类 schema 抽取 → 价值分（`other` 不调 LLM）」；当前五类各 1 个 schema，每篇固定只跑所属大类的那一个；非 `other` 最多 5 次 LLM，`other` 仅组合分类+语义相关性 2 次。清单不在分析中生成，仅管理员 `POST /checklist` 按需生成。
2. **worker 不碰 SQLite**：`_analyze_one()` 只做网络与计算，返回 `_AnalysisResult`；所有写库由主线程 `_persist_result()` 完成。SQLite 只有一个写者，这是避免 `database is locked` 的核心约定，改并发相关代码时不得破坏。
3. **批量提交**：`ANALYZE_WRITE_BATCH`（默认 50）篇提交一次；`save_analysis(commit=False)` 在没有外层事务时会显式 `BEGIN`，否则 SAVEPOINT 的 RELEASE 会立即提交、批量提交退化为逐篇提交。
4. **单篇失败隔离**：入库用 SAVEPOINT，一篇失败只回滚该篇并计入 `errors`，批次继续；批次级异常会 rollback 并写 `runs.finished_at`，不留永久「运行中」的孤儿行。
5. **空正文不入库**：详情接口没拿到正文（`body_ok=False` 或正文为空）的文章只拿标题打标会把「确无截止日」永久定档，因此这类文章不计入 `analyzed`，计入 `errors`，下次运行自然重试。
6. **幂等重跑**：`save_analysis()` 是「替换式」——先删本文章的 `article_tags`/`extractions` 再插入；已分析文章默认跳过，`force=true` 时重跑覆盖。

---

## 5. 对外 API

启动：`docker compose up -d`，默认 `http://127.0.0.1:8020`，交互文档 `/docs`。

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 匿名最小健康检查（无需鉴权，不回显内网地址或运行/成本详情；仅 `status/version/llm_enabled/news_source_mode/auth_enabled`） |
| GET | `/v1/health/details` | 详细健康聚合（管理员或服务 API key；无鉴权本地模式开放）：旧 `/health` 兼容结构 `data.{llm_kill_switch,llm_metrics,embedding,stage_runtime}` |
| POST/GET | `/v1/auth/login`、`/v1/auth/me`、`/v1/auth/logout`、`/v1/auth/password` | 本地账号登录（数据库会话 Token，`Authorization: Bearer`）、查当前用户、登出、改密；密码策略≥8位且含大小写/数字/特殊字符 |
| GET/PATCH/POST/DELETE | `/v1/me/profile`、`/v1/me/favorites`、`/v1/me/history`、`/v1/me/preferences` | 个人中心：资料、收藏、浏览历史、关注领域与推送偏好（按会话 user_id 隔离） |
| POST | `/v1/me/favorites/batch-delete` | WP9 批量取消收藏：body `{"article_ids":[...]}`（1–100，按首次出现去重；超限 422 `batch_too_large`/42203）；单事务 `BEGIN IMMEDIATE` 整批提交/回滚；每项 `status/removed/removed_count/code/retryable`，顶层 `requested_count/unique_count/removed_count/not_removed_count/failed_count/favorite_total/idempotent_replay` + `meta.favorite_total/meta.count`；支持 `Idempotency-Key` 重放 200（`Idempotent-Replayed: true`）与 409 `idempotency_key_conflict`/40904；数据库忙/只读整批回滚 503 `db_busy`(Retry-After 1)/`db_readonly`(Retry-After 60)；只操作当前登录用户收藏，不泄露/删除他人收藏 |
| GET/POST/DELETE | `/v1/me/search-history`、`/v1/me/search-history/{id}`、`/v1/me/search-history/{id}/click` | 搜索历史：倒序列表（`limit`≤200）、补录、删除单条、清空、点击归因回填。`GET /v1/search` 对登录用户自动留痕，并把这条记录的 id 放在 `meta.search_history_id`；留痕走**独立连接**且失败不影响检索（见「关键语义」） |
| GET/POST/PATCH/DELETE | `/v1/admin/users`、`/v1/admin/users/{id}`、`/v1/admin/users/{id}/reset-password`、`/v1/admin/sites`、`/v1/admin/stats`、`/v1/admin/operation-logs` | 管理员四模块；登录管理员不能禁用/降级自己；服务级 API key 等同超级权限；`admin/sites` 代理 news-crawler 的 `/v1/admin/sites`，写入前由爬虫备份配置，接口型源只能改非接口字段；`admin/stats` 的每日趋势、任务数与成功率均按近 N 天（本地日）统计 |
| GET | `/v1/categories` | 一级分类词表（id/中文名/描述/关键词/允许的标签）+ 每类文章数 |
| GET | `/v1/categories/stats` | 分类分布与平均置信度（不含 `category IS NULL` 的历史行） |
| GET | `/v1/sources` | 按抓取站点聚合：`source`（空串=未标注来源）、`source_filter`（筛选回传值，未标注来源为 `__unlabeled__`）、`count`、`avg_confidence`、`latest_published_at`（真实时刻） |
| GET | `/v1/tags` | 标签词表 + 每个标签命中数；带 `category=` 时只统计该类下的命中 |
| GET | `/v1/tags/stats` | 标签分布与平均置信度 |
| POST | `/v1/analyze?limit=10&force=false` | 同步跑一批（`limit` 上限 50）；已有分析或清单生成任务持锁时 409，失败 502 |
| POST | `/v1/jobs` | 提交异步分析作业，202 返回 job（data 追加 `idempotent_replay: false`）；body `{"limit":1000,"force":false,"concurrency":100}`；支持 `Idempotency-Key`：同 key 同 body 24h 内（包括 job 已终态）重放同一 job_id 的 202 响应，`idempotent_replay=true` + `Idempotent-Replayed: true`，不新建 job/不重复 LLM；同 key 不同 body 409 `idempotency_key_conflict`；队列满 429 `too_many_jobs` + Retry-After 2 |
| GET | `/v1/jobs`、`/v1/jobs/{job_id}` | 作业列表与状态（`queued`/`running`/`succeeded`/`failed`）；列表支持 `limit/offset/status`（白名单 `queued/running/succeeded/failed/cancelled`，非法 422）并返回 `meta:{total,count,limit,offset,has_more,total_scope:"exact",as_of}`；不存在 404 `job_not_found`/40403；不可恢复 409 `job_not_resumable`/40903 |
| GET | `/v1/articles?...&include_highlights=false` | `include_highlights=true` 时给高相关文章附带 `highlights`（要素摘要，只对 ≥80 分的文章返回，默认不返回以免列表传输无谓摘要）。其余见下 |
| GET | `/v1/articles?tag=&category=&industry=&min_relevance=&limit=&offset=&sort=` | 已分析文章列表，可按标签、大类、受控行业和/或文章级语义评分阈值过滤（AND 组合，`limit` ≤ 200）；`category`/`industry` 可重复或逗号分隔；`min_relevance` 取 0–1（只对已评分行生效，0 也排除 NULL）；`sort` 支持 `published_desc/asc`、`confidence_desc/asc`、`relevance_score_desc/asc`（不支持 `updated_desc`，传入会 422）（语义评分，NULL 最后）与 `relevance_desc/asc`（用户画像分，只在前 2000 条候选内计算，`offset+limit` 超过时 422）；每项带 `relevance`（0–1，画像分）、`profile_reason`（画像排序理由）与 `relevance_score`（0–1，语义分）、`relevance_reason`（语义评分依据） |
| GET | `/v1/search?q=&category=&industry=&source=&published_from=&published_to=&sort=&per_category=&include_body=&min_relevance=` | 关键词检索：按 6 大类分组、类内按所选 `sort` 排序（默认相关度降序；排序全部在后端算完，前端只渲染）；`q` 必填 1–100 字，`category`/`industry`/`source` 可重复也可逗号分隔，`min_relevance`（0–1，只对已评分行生效，0 也排除 NULL）按文章级语义评分过滤（以 `relevance_score` 字段返回），`sort` 取 `relevance\|published_desc\|published_asc`（见 `SEARCH_SORTS`；未知值 422 而非静默降序。`confidence_desc/asc` 只有 `/v1/articles` 列表支持），`per_category` 1–100 |
| GET | `/v1/industries` | 受控行业词表 + 每个行业文章数（`meta.total`/词表版本），供前端筛选与徽标 |
| GET | `/v1/recommendations?limit=10` | 首页推荐：登录用户按关注领域/收藏/浏览历史与内容质量混合打分，匿名用户按内容质量与新鲜度；`meta.personalized` 标识是否个性化 |
| GET | `/v1/todos?limit=5` | 首页近期截止：从项目申报抽取结果的 `deadline` 取未过期项，按剩余天数升序；`meta.total` 是全部未过期项数量 |
| GET | `/v1/articles/{article_id}` | 单篇详情：标签 + 抽取结果；additively 返回 `content`（映射 `body`）/`raw_content`/`images` 对齐 WP9 契约并保留 `body`/`body_html`；**历史写入单一 owner**：已登录用户默认由详情 GET 自动 upsert 浏览历史（`record_history=true`），预取/后台请求可传 `record_history=false` 跳过；`POST /v1/me/history` 保留为兼容/显式回补入口，不再作为正常详情流程第二写者 |
| GET | `/v1/articles/{article_id}/checklist` | 申报准备清单；`article_not_found`/`checklist_not_found` 两种 404 分别用业务码 `40401`/`40402` 区分 |
| POST | `/v1/articles/{article_id}/checklist` | 生成/复用申报清单，body `{"force": false}`：默认幂等（已有清单直接复用，不写库也不调 LLM，普通登录用户即可；需要生成或 `force=true` 时要求管理员/服务 key），`force=true` 重新生成；持锁后复查时按最新文章行重新判断资格；404 `40401` / 409 `40902`；已有分析/清单生成任务持锁时 409 `checklist_locked`/40901；`force=true` 支持 `Idempotency-Key` 重放原清单（不重复调 LLM） |
| GET | `/v1/notifications?limit=20&unread_only=false` | 站内消息提醒（新分析出的项目申报公告）；`meta.total` 与列表同筛选，`meta.unread` 为当前登录用户的未读数（未登录只读模式为全库），写已读必须登录或服务级 API key，同一篇只提醒一次 |
| POST | `/v1/notifications/{notification_id}/read` | 标记单条已读；不存在 404 |
| POST | `/v1/notifications/read-all` | 全部标记已读，返回更新条数与 `unread: 0` |
| GET | `/v1/schemas` | 已注册的抽取 schema 列表 |
| GET | `/v1/extractions?schema=&field=&due_before=` | 抽取结果平铺查询 |
| GET | `/v1/runs` | 运行记录（模式、扫描/分析/跳过/错误数） |

### 关键语义

- **鉴权**：设置 `INSIGHT_API_KEY` 后，除 `/health`、`/docs`、`/redoc`、`/openapi.json` 外都要求 `X-API-Key: <key>` 或 `Authorization: Bearer <key>`；`INSIGHT_REQUIRE_AUTH=1` 表示强制（未配置 key 时业务请求一律 401）。`NEWS_API_KEY` 是**出站**凭证（访问爬虫），与入站认证无关。
- **错误体（WP9 additive）**：`/v1/*` 成功返回 `{"code": 0, "msg": "ok", "data": ..., "meta": ...}`；HTTP>=400 时保留旧顶层 `{code, msg, data, details}` 并追加 `error:{code:<machine snake_case>, status, message, details, retryable, retry_after_seconds?, retry_after_at?}`，有等待时间时 `Retry-After` 头与 body 的 `retry_after_seconds` 一致；`details` 仅白名单 loc/msg/type 或安全上下文，不回显密码/堆栈/SQL/provider 原文。业务码见 README：40101 未登录、40400 资源不存在、40501 方法不允许、40401 文章不存在、40402 清单不存在、40403 作业不存在、40901 冲突/清单锁（`checklist_locked`）、40902 清单不适用、40903 作业不可恢复、40904 幂等键冲突、41301 请求体过大、42201 参数校验、42202 ingest 版本不支持、42203 批量超限、42301 临时锁定、42901 过多、50001 内部错误、50201 上游错误、50301 暂不可用（`db_busy`/`db_readonly`/`llm_paused`）。`/health`、`/docs`、`/redoc`、`/openapi.json` 不包装。实现位于 `app/wire.py`（`wire.install(app)` 位于最外层）。顶层 `msg`/非 null `details` 优先，嵌套 `error.message`/`error.details` 仅缺省回填；非 JSON 错误只用固定安全文案；`/v1/analyze` 失败统一 502 `upstream_error`/50201 且不返回异常类名/堆栈。
- **分页元数据**：列表统一 `total/count/limit/offset/has_more/total_scope(exact|lower_bound)/as_of`（旧 `returned` 计数键保留兼容）；`/v1/articles`、`/v1/me/favorites`、`/v1/me/history`（COUNT 与列表同 JOIN `analyzed_articles`，孤儿收藏/历史不再虚增 total）、`/v1/me/search-history`、`/v1/notifications`、`/v1/admin/users`、`/v1/admin/operation-logs`、`/v1/jobs` 为 exact；`/v1/search` 在 `truncated=true` 时 `total_scope=lower_bound`、`has_more=true`，`data.count` 为分组 items 实际渲染总数。
- **幂等键**：`app/idempotency.py` + `idempotency_keys` 表（主键 actor+method+route+key_hash；只存请求体 hash 与脱敏响应，TTL 默认 24h，`IDEMPOTENCY_TTL_SECONDS` 可调，prune 清理过期行）。查找/写入与业务同事务 `BEGIN IMMEDIATE`；`actor` 按登录 user_id 或服务 API key hash 隔离，跨用户同 key 不串。作用域按 `(actor, method, route template, key)`；含资源 ID 的路由把资源 ID 纳入请求 hash（同 key 跨资源 409）；checklist `force=true` 在拿到全局锁后、调用生成器/LLM 前再次查幂等键，保证并发同 key 只生成一次。覆盖 `POST /v1/jobs`、checklist `force=true`、batch-delete、admin create user/reset-password、change-password；同 key 同 body 重放原响应并带 `Idempotent-Replayed: true`，不同 body 409 `idempotency_key_conflict`；admin 创建/重置的临时密码只首次返回，重放 `temporary_password=null`+`temporary_password_redacted=true`+`replayed=true`，不持久化明文；`POST /v1/auth/login` 不可重放。
- **同步 vs 异步**：`/v1/analyze` 是兼容接口，`limit` 上限 50；长批次用 `POST /v1/jobs`（`limit` 上限 10000）。两者共享 `ANALYZE_LOCK`（跨进程文件锁 `DATA_DIR/.insight.analyze.lock`）：同一时刻只允许一个批次在跑，避免多 worker 并行重复烧 token；job 拿不到锁直接标 `failed`（不排队等待）。
- **作业队列**：每个 API 进程各有进程内 `ThreadPoolExecutor(max_workers=1)`，作业由提交它的进程执行（没有跨进程轮询）；`ANALYZE_LOCK` 文件锁保证多 worker 下同一时刻只有一个批次真正执行；相同 payload 的未完成 job 复用同一 id；排队（queued + running）超过 `ANALYZE_MAX_PENDING_JOBS`（默认 50）返回 429 `too_many_jobs`；`submit()` 为每个作业持有 `.insight.job-<id>.lock` 所属权租约直到终态写入，启动时的 stale 回收只有在租约可获取（确认所属进程已退出）时才会把 `queued`/`running` job 标为 `failed`，排队窗口的活作业不会被误标。
- **`due_before` 语义**：按文章级过滤——先找出 `deadline` 不晚于该日期的文章，再返回这些文章的抽取记录。**未指定 `field` 时只返回 `deadline` 行**（避免同一篇文章的 materials/contact 等行重复返回）；指定 `field` 时返回该字段行，但同样只限截止日期不晚于该日期的文章。
- **`/health`**：匿名只返回最小存活字段，不回显 `news_base_url`/模型/成本/embedding/队列详情；详细指标走需鉴权的 `/v1/health/details` 或 `/v1/stats/*`。`/v1/*` 统一 `Cache-Control: no-store`（认证/个人/管理员/错误响应）。
- **可信代理 IP**：`INSIGHT_TRUSTED_PROXY_IPS`（别名 `TRUSTED_PROXY_IPS`）是显式 IP/CIDR 白名单，默认空=不信任 `X-Forwarded-For`/`X-Real-IP`。仅当 `request.client.host` 命中白名单时解析转发链（右向左跳过可信代理）用于登录限速与 `operation_logs.ip`；Nginx 应设置 `X-Real-IP $remote_addr`/`X-Forwarded-For $proxy_add_x_forwarded_for`，uvicorn 如需自行改写 client 则显式 `--forwarded-allow-ips <proxy-ip/cidr>`（禁 `*`），并确保 8020 不直接暴露。
- **`category` 与 `tag`**：`category` 是**单选**一级分类，`tag` 是该类白名单内的多标签；两个过滤条件 AND 组合。`category IS NULL` 表示分类功能上线前分析的历史行，`?category=other` 筛不到它们，需要 `analyze --force` 重跑。
- **搜索留痕（`user_search_history`）的写入约束**：`GET /v1/search` 对登录用户自动记录一次搜索，这条写操作**必须走独立连接**（`main._record_search_quietly`），不能接在检索连接上。原因有二：一是同连接写会把一次读请求升级成读写事务，8 worker 抢同一把 SQLite 写锁时最坏排到 `busy_timeout`（30s）；二是只读部署（库文件只读挂载 / `PRAGMA query_only`）下写必然失败，原来被 `LOG.exception` 吞成 ERROR 噪声。现在只读部署降级为 DEBUG，其余异常（磁盘满、缺列、锁超时）保留 warning 并带异常类型；**任何情况下留痕失败都不影响检索结果**。
- **`user_search_history` 的 10 分钟去重靠写锁，不靠唯一索引**：`accounts.record_search` 用 `BEGIN IMMEDIATE` 把「窗口内已有就 UPDATE、没有就 INSERT」和后面的保留期/条数清理包成一个写事务。原来是裸 SELECT-then-INSERT，两个并发同词搜索会各插一条，去重失效且两条挂不同 id 让点击归因记到用户没看到的那条。**不能改成 UNIQUE 索引兜底**：去重窗口是滑动的，唯一键只能是 `(user_id, query, 精确到秒的 created_at)`，本就不会撞；要的是「判断与写入不可分割」。调用方已开事务时（`conn.in_transaction`）不再 BEGIN，避免嵌套事务报错。
- **`/v1/search` 的排序契约**：搜索界面由前端实现，本服务只提供检索层与 API。**排序必须在后端算完** —— 前端虽能从 `items[]` 读到标签置信度，但拿不到查询覆盖度（要复算词表匹配）、默认也拿不到正文，无法复算出同一个分数，所以 `groups[].items[]` 的顺序就是最终顺序，改动排序逻辑等于改动前端可见行为。
  - 口径：`score = 0.70×标签项 + 0.20×标题命中 + 0.10×正文命中`，三项均落在 `[0,1]`，总分天然有界（权重和 = 1.0，改权重时必须保持这个性质，否则 `score` 不再能直接当百分比用）；
  - 标签项 = 命中标签的 `confidence` × 查询覆盖度（取最大、不累加；`confidence` 先夹到 `[0,1]`，历史脏数据不能让总分突破上界）。覆盖度 = 命中片段占用户输入的长度比，整词 1.0、4 字查询里命中 2 字记 0.5；一个标签可能同时命中多个候选形态（「人才」和「人才计划」都命中「人才计划」），**必须遍历完该标签全部候选再取最大值** —— 命中第一个就停会让完整标签词只拿到前缀分（实测 0.5），结果还会随 `keywords` 排列顺序变化。它是**长度惩罚，不做语义消歧** —— 「人才申报」里 `talent_application`(人才) 与 `project_application`(申报) 同为 0.5，区分两类的实际是标签置信度与标题命中。**这条曾写错过**：最初 docstring 与用例断言前者 1.0，实测 `0.5 == 1.0` 断言失败，结论是代码对、说明错；
  - 标题命中 1 条饱和、正文命中 10 条饱和（`BODY_HIT_SATURATION`），避免长文堆词占优。命中数按**出现次数**统计，不是「候选形态命中次数」：`resolve_query("人才申报")` 的 `terms` 是 `(("人才申报",1.0),("人才",0.5),("申报",0.5))`，逐形态各自 `count` 会把标题里一处「人才申报」记成 3 次、系统性高估正文项（短文最明显）。`_masked_hits()` 按权重降序（长形态优先）逐个计数，命中过的位置记在 `bytearray` 里，后续形态只认同「未被占用的位置」的出现 —— 同一处文本只会被计一次（同一形态的重叠出现如「aa」在「aaa」里也只计一次），且不需要假设文本里不含某个哨兵字符（早期实现用 `\x00` 占位，正文真含 NUL 时会伪造命中）；记账用标记数组而非区间列表：列表方案每命中一次都要与全部已记区间比对，6000 字正文单字高频命中退化为 O(n²)（实测 0.87s vs 0.004s，`test_masked_hits_stays_fast_on_high_frequency_short_term` 卡 0.2s 上限防回归）；`weight` 是覆盖度乘子，每个形态只累加一次、不随出现次数放大（评分侧是 `min(1,hits) × min(1,weight)`，覆盖度本就不该乘频次）；短形态仍能命中长形态覆盖不到的文本（正文只写「请于本周内申报」时 `body_hits=1`、`matched_terms=['申报']`）。`_masked_hits` 同时返回「实际贡献了命中的形态」，`matched_terms` 只由它拼成 —— 被长形态吃掉的短形态不再列进去，否则排障时会以为该词贡献过分；
  - 分数相同按 `published_at` 降序、再按 `article_id` 兜底，顺序不依赖 SQLite 返回顺序（只按时间兜底时，同分同时间的几篇会退回 rowid 顺序，查询计划一变就抖）；
  - 类顺序固定为 `categories.json` 的声明顺序，声明外的分类（如历史行 `category IS NULL`）排在最后；
  - 字面匹配用 `instr()` 而非 `LIKE`：关键词是用户自由输入，`%`/`_` 在 `LIKE` 里是通配符，搜「50%」会命中全库；`category=` 同 `/v1/articles` 一样不做闭集校验，未知类返回 200 空集；空串（`?category=`）在 `/v1/search` 里显式归一成「不传」（`cleaned or None`）—— 透传会让 SQL 变成 `COALESCE(category,'') IN ('')` 只命中历史 NULL 行，而过滤后剩下的空列表又会被 `search_candidates` 当成「筛完没结果」返回空集；`/v1/articles` 用的是 `if category is not None` 判空串语义，两者有意不同；
  - 候选集上限 `_CANDIDATE_LIMIT = 2000`（`search_candidates` 的默认值），泛词会被截断，`total` 是**候选集内**命中的行数，不是全库真实命中数；截断前按与 `sort` 一致的真实时刻顺序取（`published_asc` 用 `_TIME_EXPR ASC, article_id ASC` 保留**最早**的 2000 行，其余排序用 `_TIME_EXPR DESC, article_id DESC` 保留**最新**的 2000 行），**这个顺序不是展示顺序**（`search_grouped` 之后会重排），它只决定「哪些行活过截断」—— 没有 `ORDER BY` 时同一查询两次可能截到不同集合，用户会看到结果忽有忽无；`search_grouped` 用 `limit=_CANDIDATE_LIMIT + 1` 多取一行判断「是否还有更多」，`len(rows) > _CANDIDATE_LIMIT` 才记 WARNING（带 terms / tag_ids 数量）并截断 —— 直接比对 `== limit` 会在库里恰好 2000 行（其实全取完了）时误报；
  - SQL 预筛与内存打分跑**同一份归一代码**：`_ensure_norm_func()` 把 `search._norm` 注册成 SQL 函数 `py_norm`（`deterministic=True`，每次查询前注册，幂等），预筛写成 `instr(py_norm(a.title), ?) > 0`，与打分侧是同一个函数。**不能各写一套**：SQLite 的 `lower()` 只折 ASCII（`Ärger` 折完还是 `Ärger`），Python 的 `casefold()` 折成 `ärger`，两层不一致时「用户输入与标题字面完全一致」也会返回空集（200 + 空结果，不报错；真实触发词 ÖBB / Ärzte / Müller / École）。空白同理，搜「gpt 模型」而标题写「GPT模型」；
  - 代价是每行每列每个形态一次 Python 回调，且**成本取决于是否「标题」命中**（本机 min-of-3，规模「候选集打满 2000 行 × 正文 6000 字」，不同机器差 2–3×）：标题命中预筛约 0.05s / 全链路约 0.5s（`OR` 首个条件为真，短路掉 body 的 6000 字归一）；**仅正文**命中约 0.55s / 约 2.0s（标题不含，必须算完 body 才为真，成本与不命中同档，且候选打满时每行都要打分）；全不命中约 0.52s / 约 0.5s（候选为空、不打分）；`body IS NULL` 的历史行约 0.003s（回填前仍能按标题/标签命中）。**只有标题命中才便宜，而用户查的行业词/细分词大多只在正文出现——这是最常见路径，别按 0.05s 估**。纯 SQL `instr`（不命中全扫）约 0.04s，即 `py_norm` 带来一个数量级预筛开销，这是「两侧归一必须同源」的代价。逐行归一 + `score_article` 是另一块大头（仅正文命中且候选打满时约 1.5s）。泛词会打满候选集，**超时按秒级设**（最坏约 2–3s，建议 10s）；若将来候选集需放大到十万级，再考虑 FTS5 或物化归一列；
  - `search.WS_CHARS` 覆盖 ASCII 控制空白、`\x85`、`\xa0`、`\u2000`–`\u200a`、`\u2028`、`\u2029`、`\u3000`、`\u1680`、`\u202f`、`\u205f`（共 25 个）。从 Word / 网页复制的关键词常带 `\u2002`/`\u2003`/`\u2009`，漏一个就表现为「看起来一样的两个词搜不到」且不报错；
  - `q` 必须含至少 1 个非空白字符（`pattern=r"\S"`）：只靠 `min_length` 时 `q=""` 是 422 而 `q=" "` 会走到 200 空 groups，同一件事两种响应码；
- **正文副本 `analyzed_articles.body`**：检索需要正文里有而标题里没有的词，因此正文随分析结果一起落库。写入用 `COALESCE(NULLIF(excluded.body, ''), body)` —— 只有本次真拿到文本时才覆盖，避免某次详情抖动把历史正文写成 `NULL` 让检索静默丢文章。历史行 `body IS NULL` 用 `python -m app backfill-bodies` 回填（只搬文本、不重跑模型、可重复执行、单篇失败不中断整批）；`body_html` 存清洗后的正文 HTML（`html_sanitize.sanitize_body_html` 白名单），同一条回填命令一并处理，已有一侧不会被空值覆盖；这使库体积约增加一倍多，且随 `RETENTION_DAYS` 一起被删除。

### 6.1 受控行业 `app/vocab/industries.json`

十个行业（**闭集单选**）：`next_gen_it` 新一代信息技术、`high_end_equipment` 高端装备制造、`new_materials` 新材料、`biomedicine` 生物医药、`new_energy` 新能源、`energy_saving` 节能环保、`digital_creative` 数字创意、`modern_agriculture` 现代农业、`modern_services` 现代服务业、`other` 其他。

结构：`version` + `industries`（每条 `{id, name, description, keywords}`）；`id` 是持久化契约（落 `analyzed_articles.industry`），改名不改 id。分类走 `tagging.classify_industry`：LLM 可用先按 `INDUSTRY_SYSTEM_PROMPT` 选一个，`LLMError` 降级为关键词规则（标题命中 +1.0、正文 +0.5，最高分胜出）；表外 id 丢弃并回落到 `other`。历史行用 `python -m app backfill-industries` 回填，只写 `industry`/`industry_confidence`/`industry_engine` 三列，不重跑标签/抽取/清单。

---

## 6. 标签词表与抽取 schema

### 6.0 一级分类 `app/vocab/categories.json`

五类抽取 schema 的 `category` 与大类 id 一一对应：`project_application`（10 字段）、`industry_policy`（9 字段）、`talent_application`（11 字段）、`enterprise_certification`（12 字段）、`funding_subsidy`（12 字段）。`project_application` 里三个字段类型容易被误读：`deadline_raw` 是原文表述（不规范日期）、`focus_areas` 是**数组**（专项扶持的行业领域/技术方向，逐项列出）、`funding_amount` 是字符串（含「不超过 500 万元」这类限定语，不转数字）。数组字段在 `/v1/extractions` 里按 JSON 文本返回，消费方需要自行解析。

六个大类（**单选**）：`project_application` 项目申报、`industry_policy` 行业政策、`talent_application` 人才申报、`enterprise_certification` 企业资质申报、`funding_subsidy` 资金补贴、`other` 兜底。

结构：`version`、`description`、`categories`（每条 `{id, name, description, keywords, tags}`）。

- `tags` 是该类**允许的二级标签白名单**（引用 `tags.json` 的 id），二级打标只在这个交集里选；这是防跨类污染的护栏；
- `other` 的 `keywords` 与 `tags` 都为空：归到兜底类的文章**不调第二次 LLM**，只用规则引擎按 `OTHER_RULE_GROUPS = {"domain"}` 打行业标签（`tagging.py` 的 `tags_for_unclassified()`），所以「央行降准」这类非 5 大类新闻仍能按 `finance` 查到；
- 规则引擎单选：各类按关键词计分（标题 0.6 / 正文 0.25），**并列时按 `categories.json` 的声明顺序取第一个**——调整顺序等于调整并列归属，属行为变更；
- 文件缺失不是错误（`load_categories()` 返回 `({}, [])`）：pipeline 退回单级打标，未带 `categories.json` 的旧部署仍可启动；
- 新增大类后必须保证 `tags` 里的每个 id 都存在于 `tags.json`；反向也成立——新增的业务标签（`group` 非 `domain`）必须被某个大类引用，否则永远打不上。`tests/test_categories.py::test_shipped_categories_are_closed_and_consistent` 双向校验，其中 9 个分类体系上线前遗留的通用事件标签（招标/IPO/财报/反腐等）列在白名单里豁免；
- API 侧 `?category=` 不做闭集校验，未知类名返回 200 空集（与 `?tag=` 一致）。

### 6.1 标签词表 `app/vocab/tags.json`

结构：`version`、`description`、`groups`（domain / event / policy 三组）、`tags`（45 条，每条 `{id, name, group, keywords}`）。

`group` 的两层含义：`domain` 是行业维度（金融/科技/农业…），`event`/`policy` 是业务维度（申报/补贴/资质…）。归到 `other` 的文章只保留 `domain` 组，业务标签必须由大类白名单授权。

- `id` 是唯一契约：落库、`/v1/articles?tag=` 过滤都用它，**改名不要改 id**；schema 的 `category` 用大类 id，不再依赖标签触发；
- `keywords` 只在无 LLM 的规则降级时使用；模型看到的是 `id + name + group + keywords` 的完整描述；
- 几十个标签全部塞进单次 prompt 完全放得下，不需要两阶段召回；词表涨到几百条再考虑粗筛候选；
- 闭集守卫在 `tagging.py`：模型返回的 `id` 不在词表内直接丢弃并 `LOG.warning`，绝不入库。

### 6.2 抽取 schema `app/vocab/schemas/*.json`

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

- `category` 是主路由：文章先归入唯一大类，再只跑该类的 schema，避免把项目申报模板套到其他类；`trigger_tags` 只保留给不传 category 的旧调用，新 schema 建议留空；
- 字段 `type` 目前支持 `string` / `date` / `array`（`materials` 这类清单字段输出字符串数组）；
- `date` 字段默认按截止日期语义归一：原文是「A 至 B」区间时取右端，早于发布日 180 天以上视为跨年并推进一年。例外是生效日期类字段（字段名 `effective_date`，或 schema 里显式写 `"past_ok": true`）：它们允许早于发布日，不推进年份；原文没写年份（「自1月1日起施行」）时采信模型给出的完整日期，但要求它是合法日历日期、模型月日与原文一致且年份与发布日相差不超过一年；原文是相对日期（「自发布之日起30日内」等没有月日可对齐）时一律按发布时间重算，否则退回按原文重算并降级可信度。新增同类字段必须显式加 `past_ok`，否则会自动继承截止日期的跨年启发（`past_ok` 只关闭单日期与「日」省略形式的过去日期保护，区间右端仍按左端年份补齐）；
- `deadline` 的日期归一与区间取右端逻辑在 `extraction.py`：左端写了完整年月日、右端只写「M月D日」时，右端年份按左端补齐（补出来早于左端就推进一年，`past_ok` 也不例外），不套用基于发布日的 180 天启发；左端没有完整日期时才回退到按发布日推断。schema 描述里写的「原文为起止区间时取区间结束日期」是行为约定，改代码要同步改描述。
- 延期/延长类表述（「由 A 延长至 B」「截止时间延期至 B」「截止时间调整为 B」）取延长/调整后的 B：`_extension_match()` 按逗号切分分句匹配 `_EXTENSION_RE`（动词只收明确词形：延长/延期/延迟/推迟/顺延/延后/延至/延到 + 可选至/到/为，调整/变更 + 至/到/为，或改为/改至/改到；「整改到」「拖延至」「修改至」「更改至」不算），返回 `_Extension(source=A, target=B, raw)`；匹配分句本身没写 A 时取前文带「截止」语义分句里最后一个日期作为 A；B 缺年份时交给 `_resolve_range_end(A, B, base)` 按 A 的年份补齐（补出来早于 A 就推进一年，支持「M月底」）。LLM 路径在 `_pick_range()`（返回 `(A, B)`）与 `normalize_deadline()` 最前面处理，规则引擎在 `extract_with_rules()` 里优先于区间分支（B 解析失败时不回退到第一个日期分支）。采信条件：延长分句自带「截止」语义（`_EXTENSION_HINT_RE`，刻意不含「截至」）；或前文（可跨句、可跨「现/经研究决定」等无日期分句）出现过「截止」语义且本分句不含「活动词 + 时间/延期动词」组合（评审/培训/会议/发放/实施等 + 时间/日期/期限/延期等，`_OTHER_ACTIVITY_RE`；材料名「实施方案」不算换题）；跨句只在下一句以延续词（现/经/决定/延期/延长/调整等，`_CONTINUATION_RE`）开头时继承前句语境，「截止时间为 A。发放时间延期至 B」这类另起话题的句子不继承；整段文本完全没有「截止」语义时，本分句不含其他活动词也采信。`SYSTEM_PROMPT` 规则 6 同步写明延期类表述取 B。

### 6.3 加分类 / 加标签 / 加 schema 的标准流程

1. 编辑 `app/vocab/categories.json`、`app/vocab/tags.json` 或新增 `app/vocab/schemas/<id>.json`；
2. **新标签必须被某个大类的 `tags` 引用**，否则没有文章能打到它（例外：`group=domain` 的标签在文章落到 `other` 时仍可能被规则引擎命中）；
3. 跑 `pytest`（词表与 schema 会被 demo 端到端用例加载，`tests/test_categories.py` 会校验类别引用的标签都存在）；
4. `python -m app analyze --limit 5`，检查 `/v1/categories/stats`、`/v1/tags/stats` 与 `/v1/extractions`；
5. 确认无回归后再提交；schema 变更要同步 README 与本文档。

---

## 7. 数据库设计

### 7.1 表结构

```sql
CREATE TABLE analyzed_articles (
    article_id       TEXT PRIMARY KEY,   -- 与上游 article id 对齐
    source           TEXT NOT NULL,
    url              TEXT NOT NULL,
    title            TEXT NOT NULL,
    published_at     TEXT,               -- 上游墙钟
    published_at_utc TEXT,               -- 真实时刻，相对日期换算基准
    content_length   INTEGER NOT NULL DEFAULT 0,
    body             TEXT,               -- 正文副本，供关键词检索；NULL = 落库时上游未提供（历史行，需 backfill-bodies）
    body_html        TEXT,               -- 清洗后的正文 HTML，详情页渲染用；同样可由 backfill-bodies 回填
    category         TEXT,               -- 一级分类 id；NULL = 分类上线前的历史行，与 'other' 不同
    category_confidence REAL,
    category_engine  TEXT,               -- llm / rules / none
    industry         TEXT,               -- 受控行业 id；NULL = 行业功能上线前的历史行
    industry_confidence REAL,
    industry_engine  TEXT,               -- llm / rules / none
    tag_engine       TEXT,               -- llm / rules
    extract_engine   TEXT,               -- llm / rules / none
    analyzed_at      TEXT NOT NULL
);

CREATE TABLE article_tags (
    article_id TEXT NOT NULL,
    tag        TEXT NOT NULL,
    confidence REAL NOT NULL,
    evidence   TEXT,
    engine     TEXT NOT NULL,            -- llm / rules
    PRIMARY KEY (article_id, tag)
);

CREATE TABLE extractions (
    article_id TEXT NOT NULL,
    schema_id  TEXT NOT NULL,
    field      TEXT NOT NULL,
    value_json TEXT NOT NULL,            -- JSON 文本（标量带引号、数组是 JSON）
    raw_text   TEXT,
    confidence REAL NOT NULL,
    verified   INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (article_id, schema_id, field)
);

CREATE TABLE article_checklists (        -- 派生视图：重新生成不碰事实表
    article_id   TEXT PRIMARY KEY,
    engine       TEXT NOT NULL,
    items_json   TEXT NOT NULL,
    generated_at TEXT NOT NULL
);

CREATE TABLE notifications (             -- 站内提醒：同一篇只提醒一次
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    article_id  TEXT NOT NULL UNIQUE,
    kind        TEXT NOT NULL,
    title       TEXT NOT NULL,
    message     TEXT NOT NULL,
    created_at  TEXT NOT NULL,           -- ISO8601 UTC 带 Z，前端直接 new Date()
    read_at     TEXT
);

CREATE TABLE runs (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at  TEXT NOT NULL,
    finished_at TEXT,
    mode        TEXT NOT NULL,
    scanned     INTEGER NOT NULL DEFAULT 0,
    analyzed    INTEGER NOT NULL DEFAULT 0,
    skipped     INTEGER NOT NULL DEFAULT 0,
    errors      INTEGER NOT NULL DEFAULT 0,
    detail      TEXT
);

CREATE TABLE analysis_jobs (
    id          TEXT PRIMARY KEY,
    status      TEXT NOT NULL,           -- queued/running/succeeded/failed
    payload     TEXT NOT NULL,           -- {"limit":..,"force":..,"concurrency":..}
    result      TEXT,
    error       TEXT,
    created_at  TEXT NOT NULL,
    started_at  TEXT,
    finished_at TEXT
);
```

索引：`idx_tags_tag(article_tags.tag)`、`idx_analysis_jobs_status(analysis_jobs.status, created_at)`、`idx_analyzed_published(analyzed_articles.published_at DESC)`、`idx_analyzed_category(analyzed_articles.category, published_at DESC)`、`idx_analyzed_recency(analyzed_articles(COALESCE(published_at, analyzed_at) DESC, article_id DESC))`、`idx_analyzed_recency_utc(_TIME_EXPR DESC, article_id DESC)`、`idx_analyzed_source_time(source, _TIME_EXPR DESC)`、`idx_analyzed_day(_DAY_EXPR DESC)`、`idx_analyzed_asc_undated_last((_TIME_EXPR IS NULL), _TIME_EXPR ASC, article_id ASC)`、WP8 的 `idx_analyzed_category_time(category, _TIME_EXPR DESC, article_id DESC)` / `idx_analyzed_source_time_id(source, _TIME_EXPR DESC, article_id DESC)` / `idx_analyzed_band_time(value_band, _TIME_EXPR DESC, article_id DESC)` / `idx_analyzed_industry_time(COALESCE(industry, ''), _TIME_EXPR DESC, article_id DESC)`、WP6 的 `idx_embeddings_model_article(article_embeddings.model, article_embeddings.article_id)`（覆盖索引：embedding 覆盖率 COUNT/JOIN 与筛选语义检索的 e 侧寻址不再回表读 2KB 向量；`_POST_MIGRATION_SQL` 中创建，自动进入 `_REQUIRED_INDEXES`，只读库缺失时 `_missing_schema` fail-fast）、`idx_extractions_schema(extractions.schema_id, field)`。

`idx_analyzed_category` 建在 `_POST_MIGRATION_SQL` 而不是 `SCHEMA_SQL`：`executescript` 会先于补列执行，旧库那时还没有 `category` 列，索引语句会直接报错。

`idx_analyzed_recency` 是**表达式索引**（SQLite ≥ 3.9，容器 python:3.12-slim 自带 ≥ 3.40），专门支撑 `search_candidates` 与回填候选集的 `ORDER BY COALESCE(published_at, analyzed_at) DESC, article_id DESC`。它的收益远大于「省掉一次排序」：没有索引时 SQLite 必须先算完全部命中行才能排序，于是每行的 `py_norm`（6000 字正文的归一）都会跑一遍，哪怕最后只留 `limit` 行；有索引后按索引顺序取满 `limit` 即停。实测 2 万行全命中、正文 6000 字、`limit=2000`（本机 min-of-2）：**标题命中 3.9s → 0.07s，仅正文命中 11.9s → 0.82s**。两者差一档，因为预筛的 `OR` 在标题命中后短路、根本不归一 6000 字正文——**用户查的行业词/细分词大多只在正文出现，别把 0.07s 当成常态成本**（与 §5 性能表同一条口径）。查询计划从 `SCAN a + TEMP B-TREE FOR ORDER BY` 变成 `SCAN a USING INDEX idx_analyzed_recency`。只测 `ORDER BY` 子句（不带 `py_norm`）会得到 0.01s → 0.002s，严重低估收益——那个计划本来就不用归一被丢弃的行。另注意用「命中数 ≤ limit」的数据测不出差异（那时两种写法都要全扫、都不截断）。

`idx_analyzed_asc_undated_last` 专门支撑 `published_asc` 的截断键（`(_TIME_EXPR IS NULL), _TIME_EXPR ASC, article_id ASC`）：升序时 SQLite 默认把 NULL 排最前，无日期行会占掉「最早 2000 行」的名额，所以查询必须加 `IS NULL` 前缀；前缀让排序表达式与 `idx_analyzed_recency_utc` 不同，没有配套索引时 2 万行全命中会退化为 `SCAN a + TEMP B-TREE FOR ORDER BY`（实测 2.0s → 0.05s，索引扫描可提前 `LIMIT`）。

WP8（索引/查询/只读校验）：上述四条过滤+时间复合索引与 `_LIST_ORDERS.published_desc`（`_TIME_EXPR DESC, article_id DESC`）逐字一致，带 `category`/`source`/`value_band`/`COALESCE(industry,'')` 过滤的分页由「旧索引 + TEMP B-TREE」变为单索引扫描（5000 条隔离磁盘基准见 `docs/implementation-reports/wp8-insight-report.md`；`category + date` 的日过滤仍需回表判断，个别日期窗口可能持平/略慢，属残余风险）。`_REQUIRED_INDEXES` 直接从 `_POST_MIGRATION_SQL` 解析，`_missing_schema` 同时检查表/列/必需索引：只读部署缺任一索引启动即抛清晰 `RuntimeError`（列出 `索引 <name>`），可写库启动自动补建且幂等。`list_analyzed` 在 COUNT 后 `offset>=total` 直接短路空 rows（total/undated/tags 形状不变）；`search_semantic` 首轮候选 SQL 只取元数据+向量，cosine 每类 top-k 后仅对入选 ID 批量取 `body/title_norm/body_norm` 再 rerank/score，`include_body` 与结果完全等价（单测对照旧实现）。只读缺失索引与旧库升级测试见 `tests/test_wp8_insight.py`。

### 7.2 注意事项

- **幂等替换**：`save_analysis()` 先 UPSERT 主行，再删旧 `article_tags`/`extractions` 并重插；同一 `article_id` 重跑不会产生重复行；
- **分类是「保留式」UPSERT**：`category` 传空串（= 本次没做分类）时由 `COALESCE` 保留库里已有的分类，不会被清成 NULL；明确判成 `other` 时写的是 `'other'`（非空值），因此能正常覆盖。代价是**没有「显式清空分类」的代码路径**——清空目前只能手写 SQL 或删行重分析，需要时应提供一次性脚本而不是复用空串；
- **三字段要同传**：`category`/`category_confidence`/`category_engine` 各自独立 `COALESCE`，只传其中一部分会得到「新类 + 旧置信度」这种拼接结果。唯一生产调用方 `_persist_result` 总是三字段一起传，新增调用方必须照此约定；
- **批量提交**：`save_analysis(commit=False)`/`save_checklist(commit=False)` 由调用方统一 commit；没有外层事务时会先 `BEGIN`（否则 SAVEPOINT 立即提交）；
- **`verified` 语义**：只表示「值能在原文定位」，不表示语义正确。LLM 抽取值经 `_locate()` 校验才可能 `verified=true`；规则引擎产出的一切恒为 `false`；
- **连接**：`connect()` 先 `PRAGMA busy_timeout=30000`，只在当前不是 WAL 时才切 `journal_mode=WAL`（每次连接都执行 WAL 会多拿一次写锁）；
- **迁移**：没有版本号，靠 `_migrate_columns()` 幂等补列——`PRAGMA table_info` 查已有列，缺则 `ALTER TABLE ADD COLUMN`（`_ADDED_COLUMNS` 声明期望的列与类型）。执行顺序固定为 `executescript(SCHEMA_SQL)` → `_migrate_columns()` → `executescript(_POST_MIGRATION_SQL)` → commit：依赖新列的索引必须放 `_POST_MIGRATION_SQL`，放 `SCHEMA_SQL` 会在老库上因列不存在而失败。**新增列要同时改 `SCHEMA_SQL`（新库直接建全）和 `_ADDED_COLUMNS`（老库补列）**，只改一处会导致新老库结构不一致；改字段类型或加约束仍必须写一次性迁移；
- **无外键**：删除顺序由代码保证（子表 → `analyzed_articles` → `runs` → 已完成 `analysis_jobs` → WP3/WP4 账本），`prune_old_data()` 在一个事务内执行，失败整体回滚；
- **保留期**：默认 `RETENTION_DAYS=90`，启动时、每次成功分析后、每次 job 成功后自动硬删除；`0` 表示永久保留；`VACUUM` 单独执行（不能在事务里）。除旧表外还清理 `analysis_article_inputs`（正文/标题/URL 快照）、`analysis_stage_runs`/`analysis_stage_results`/`analysis_runs`/`ingest_events`（仅终态且超期）、`operation_logs` 与已过期/撤销的 `sessions`；活跃阶段（queued/running/retryable）和仍在保留期内的当前投影所引用的输入/结果/事件永久保护。`_DRY_RUN_TABLES` 必须与清理表同步；
- **WP9 幂等键清理**：`idempotency_keys` 按 `expires_at <= now` 由 `prune()` 清理（默认 TTL 24h，`IDEMPOTENCY_TTL_SECONDS` 可调；`RETENTION_DAYS<=0` 早退路径也清理、dry-run 只读统计），结果记录 `idempotency_keys_pruned`；过期行在 `idempotency.lookup()` 内也会按未命中删除/重写。
- **正文列的覆盖语义**：`body` 走 `COALESCE(NULLIF(excluded.body, ''), body)`，与 `category` 同属「本次没拿到就保留旧值」；区别是 `body` 没有显式清空路径（正文是上游副本，清空没有业务意义）。回填走 `set_body()` 只 UPDATE 这一列，不碰 `analyzed_at` 与标签；
- **迁移只覆盖含 `content_length` 的库**：`_ADDED_COLUMNS` 是穷举式的显式清单，现声明 `body`、`body_html`、分类三列、行业三列、检索归一 `title_norm`/`body_norm` 与语义评分三列；新增列必须同时改 `SCHEMA_SQL` 与 `_ADDED_COLUMNS`。更老的、连 `content_length` 都没有的库不在支持范围内（`SCHEMA_SQL` 对已存在的表不会补列）；
- **降级模式下分类与标签可能不同源**：`categories.json` 缺失时 pipeline 退回单级打标（全词表），此时 `category` 为空 → 保留旧分类，但 `article_tags` 会被整体替换成全词表结果。于是可能出现 `category='project_application'` 却带 `ipo`/`tender` 之类类外标签的行。这是「移走词表文件后 force 重跑」这一罕见运维动作的已知取舍，恢复词表后再跑一次即回到类内一致状态；`tests/test_categories.py::test_single_stage_rerun_keeps_category_but_widens_tags` 固定了该行为。

---

## 8. CLI 命令速查

所有命令都通过 Docker 容器执行（在宿主机项目根目录运行，无需本地安装 Python）：

```bash
docker compose run --rm insight python -m app <子命令> [args]
```

| 子命令 | 说明 |
| --- | --- |
| `analyze --limit 10 [--force] [--concurrency 100]` | 跑一批分析；结束后自动执行一次 prune（失败只记日志） |
| `prune [--days 90] [--dry-run] [--vacuum]` | 删除超过保留期的分析结果；先 dry-run 看数量（只读打开现有库，不跑 init_db 迁移；缺表旧库提示先 init） |
| `init` | 只建库建表 |
| `backfill-bodies [--limit 500] [--batch 50]` | 给历史行补 `analyzed_articles.body` 与 `body_html`：逐篇调上游 detail 取 `raw_content or content` 与 `body_html`，只 UPDATE 两列且不覆盖已有值，不重跑模型、不改 `analyzed_at`；可重复执行（只挑任一侧为空的行），单篇失败不中断整批，打印 `{"filled","html_filled","failed","skipped","remaining"}`；`demo` 模式直接拒绝（不许碰网络）；候选与分批都按「最新优先 + `article_id` 兜底」取，因此死链不会永久占住小 `--limit` 窗口；每批先取回全部正文再开写事务，网络请求期间不持有未提交事务 |
| `backfill-industries [--limit 500] [--workers N]` | 给历史行补受控行业：只写 `industry`/`industry_confidence`/`industry_engine`，不重跑标签/抽取/清单；可重复执行（只挑 `industry` 为空的行），打印 `{"scanned","analyzed","skipped","errors","remaining","engines"}` |
| `backfill-relevance [--limit 500] [--workers N]` | 给历史行补旧文章级语义相关性：只写 `relevance_score`/`relevance_engine`/`relevance_reason`，不重跑标签/抽取/清单；只挑 `relevance_score IS NULL` 的行走独立 LLM 调用（无 LLM 降级规则），已有分不覆盖；可重复执行，打印同上六个统计键 |
| `backfill-value [--version value-v2] [--limit 50] [--dry-run] [--force] [--sample N] [--workers N]` | 价值分 v2 分批回填：缺行或 `engine=rules` 重试（`--force` 全量），`--sample` 按分类×旧分档分层抽取且受 `--limit` 封顶，干跑不调用 LLM；输出 `selected/written/errors/rules/remaining/bands/engines/statuses/avg/elapsed_seconds`；规则兜底仍写库并计入 `rules`（不算异常），后续运行会继续重试 `engine=rules` 行 |
| `backfill-embeddings [--limit 500] [--batch 32] [--force]` | 语义检索：给已分析文章补 `article_embeddings`（缺行或 `text_hash` 过期）；只写该表，可重复执行到 `remaining=0`；打印 `{"embedded","skipped","failed","remaining"}`；`--force` 全量重算 |
| `download-models` | 把 `LOCAL_EMBED_MODEL` + `LOCAL_RERANK_MODEL` 下载到 `LOCAL_MODEL_CACHE`（Docker build 用，不碰 DB）；若目录内已有受信 `MODEL_MANIFEST.json`（Dockerfile 在下载前复制仓库清单）则逐文件校验 size+sha256，失败抛错使构建失败；否则只写 `MODEL_DOWNLOAD_META.json` 构建元数据，并在配置了 `LOCAL_*_SHA256`/`LOCAL_*_REVISION` 时强制校验 |
| `verify-models` | 离线按 `MODEL_MANIFEST.json`（默认 `<LOCAL_MODEL_CACHE>/MODEL_MANIFEST.json`，或 `--manifest`/`MODEL_MANIFEST_PATH`）校验模型文件 size+sha256、model_name 与 revision；失败输出 `{"ok":false,...}` 并退出 1（Docker build 在下载后执行） |
| `health` | 打印当前配置（llm_enabled / 数据源模式 / news_base_url / db 路径 / 保留天数） |

示例：

```bash
# 小批量试跑
docker compose run --rm insight python -m app analyze --limit 5
# 定时批处理（目标 1 万篇/天以内，配合 ANALYZE_CONCURRENCY 调优）
docker compose run --rm insight python -m app analyze --limit 10000 --concurrency 100
# 清理（先看再删）
docker compose run --rm insight python -m app prune --dry-run
docker compose run --rm insight python -m app prune --vacuum
```

---

## 9. 部署机制

### 9.1 Docker（唯一部署方式）

- 文件：`Dockerfile`、`.dockerignore`、`docker-compose.yml`；
- 基础镜像 `python:3.12-slim`，`pip install .`，复制 `app/` 与 `fixtures/`；
- 容器以 **uid 10001 的 `insight` 用户**运行，`/app/data` 已 chown；
- `EXPOSE 8020`；`HEALTHCHECK` 用 `urllib` 打 `http://127.0.0.1:8020/health`（匿名最小响应，保持 Docker/readiness 兼容）；
- `CMD ["sh", "-c", "exec uvicorn app.main:app --host 0.0.0.0 --port 8020 --workers ${INSIGHT_API_WORKERS:-1}"]`：compose 默认 8 worker，直接 `docker run` 默认 1；`INSIGHT_API_WORKERS` 只提升 HTTP 查询并发。反向代理场景把 Nginx 固定 IP/CIDR 配入 `INSIGHT_TRUSTED_PROXY_IPS`（默认空不信任转发头）；若启用 uvicorn 代理头改写，显式传 `--forwarded-allow-ips <Nginx IP/CIDR>`（禁止 `*`），且不要直接把 8020 暴露给不可信网络。

`docker-compose.yml` 关键点：

- 端口：`${INSIGHT_BIND:-127.0.0.1}:${INSIGHT_PORT:-8020}:8020` —— **默认只绑回环**，因为 `POST /v1/analyze` 会消耗 LLM 额度；
- 数据卷：`${INSIGHT_DATA_DIR:-insight_data}:/app/data` —— 默认命名卷。bind mount 的 `./data` 由 docker daemon 以 `root:root` 创建，而容器以 uid 10001 运行，Linux 上首次启动会因 SQLite 无法读写而崩溃循环；想直接看库文件须先 `mkdir -p data && sudo chown 10001 data`；
- `extra_hosts: host.docker.internal:host-gateway` —— Linux 下容器访问宿主机爬虫 API 需要；
- `environment` 是**逐条显式列出**（见 `docker-compose.yml`）：compose 不支持 `NEWS_*` 这类前缀通配，`app/settings.py` 新增字段必须手工追加一行，否则运行期静默走默认值；`.env` 不进镜像也不进 Git；`INSIGHT_API_WORKERS` 默认 8，分析批次仍由 `DATA_DIR/.insight.analyze.lock` 跨进程串行；
- `restart: unless-stopped`。

### 9.2 CI 与仓库规则集

`.github/workflows/ci.yml` 在 PR 与 master 推送时运行三个 job（均为合并前必须通过）：

| job | 内容 |
| --- | --- |
| `python 3.10`–`3.14` | `compileall` + `ruff check .` + `mypy`（仅 3.12）+ `pytest`，五个版本矩阵 |
| `yaml lint` | `python tools/yaml_lint.py`：拒绝重复映射键、支持多文档、不误杀 `<<` 合并键 |
| `docker build + container smoke` | `docker compose config` + `docker build` + 容器内跑 pytest + 启动容器请求 `/health` |

仓库规则集 `pr-protection`（master）：禁止删除分支与强推；要求 `CodeRabbit`、`python 3.10`–`3.14`、`yaml lint`、`docker build + container smoke` 共 8 个检查全绿；要求所有 review thread 已解决；`required_approving_review_count=0`（GitHub 不允许仓库所有者批准自己的 PR，设 1 会永久卡死单人维护的 PR）；保留 `bypass_actors`（RepositoryRole / always）。

**bypass 仅允许一种情形**：CodeRabbit 侧故障或配额耗尽导致 required check 永久 pending（它返回 `skipped` / `Review paused`，GitHub 视为通过，但必须人工确认本地 `ruff check .`、`mypy`、`pytest -q`、`docker build` 全部通过后再合入）。GitHub Actions 的检查不允许 bypass —— 它们本地可复现。

---

## 10. 测试策略

### 10.1 现有测试资产（`tests/`，32 个文件）

| 文件 | 覆盖 |
| --- | --- |
| `test_api.py` | 鉴权（open/401/两种头）、checklist 端点、`/v1/analyze` limit 上限、异步 job 生命周期、`/v1/categories` 词表与按类过滤、`/v1/tags?category=`、`/v1/articles` 的 category/industry 多值归一 |
| `test_wire.py` | 统一响应信封：成功 `{code,msg,data}`、分页 `meta` 保留、401 业务码、422 `details`、404/409 业务码区分、`/health` 与 `/docs` 不包装、OpenAPI 信封/data schema/422 ApiError、ApiError 无 nullable、全部 /v1 操作的统一错误 schema、自定义 4xx 描述与 schema 保留 |
| `test_accounts_api.py` | 账号与会话：登录成功/失败、Bearer 会话、改密、管理员用户/站点 CRUD、重置密码、操作日志、管理员自保护（不能禁用/降级自己） |
| `test_notifications.py` | 项目申报公告生成通知、未读/单条已读/全部已读、`--force` 重分析不重复通知、404 |
| `test_categories.py` | 分类词表自洽（末位 other、other.tags 为空、引用标签都存在、新增业务标签必须被某类引用）、词表外大类回落兜底且 conf=0、非 dict payload 回落、置信度夹取、并列按声明顺序、缺 `categories.json` 退回单级、类内打标白名单交集、兜底类只留 `domain` 组、分类 UPSERT 保留式写入、降级重跑保留分类但标签退回全词表、降级重跑抽取路由沿用库中保留类别、老库迁移补列与索引幂等、规则引擎用原始分比较（高分先命中不被低分翻盘）、词表缺兜底类时告警 |
| `test_tagging.py` | 词表外标签丢弃、去重、max_tags 截断、规则引擎多标签 |
| `test_extraction_rules.py` | 日期区间取右端、裸开始日期不当截止、带 HH:MM 的截止日期取结束日、中文两位数、闰日、规则引擎不标 verified；延期类 9 例（规则引擎取延长日、`normalize_deadline` 延期句式、`_pick_range` 取延长日、评审延长不顶替截止、右端缺年份跨年、跨句/跨填充分句、纯活动文本不算截止、「整改到/拖延至/修改至/更改至/截至+会议」不误判、另起话题句不继承截止语境、冒号/括号/月底变体、「延迟」同义词与跨分句取前句日期补年份） |
| `test_extraction_categories.py` | 五类 schema 与 category 一一对应且字段非空；category 精确路由不被共享 tag 串类；无 category 保留旧标签路由；行业政策规则不造 deadline；人才规则抽截止/金额/联系方式 |
| `test_extraction_llm_range.py` | 20 个区间用例：右端仅「日」、跨年、多区间取最后、截止前缀优先、电话/时钟不误判、跨逗号不误取评审区间；延期类 7 例（模型取起始日被改取延长日并降级、模型取对延长日保持高置信、只摘出「延长至 B」片段、逗号后「现延长至 B」、右端缺年份按左端跨年补齐、跨句「现延长至 B」、评审时间延长不顶替截止日） |
| `test_deadline.py` | 绝对日期、相对发布日期、无基准不猜测、月日跨年、月底、未知文本 |
| `test_checklist.py` | 规则顺序、缺字段跳过、verified 传递、列表扁平化、上限保留截止项、LLM 丢弃不可定位/编造事实/过短依据、数字子序列误判、引擎降级、分析不自动生成/不补生成清单、force 重分析保留旧清单、非申报清理旧清单、JSON 损坏 |
| `test_pipeline.py` | demo 端到端、重跑跳过、`field` 与 `due_before` 正交、空正文不入库、单篇失败不拖垮、失败提交只记已提交数、auto 回退原因写入 runs |
| `test_concurrency.py` | 并发批次全部分析、小批量仍全部提交、`commit=False` 真正延迟提交 |
| `test_jobs_prune.py` | job 执行与结果、队列上限 429、锁占用快速失败、stale job 标记与复用、job 持锁至终态写入、prune 各表 dry-run/真删、dry-run 只读不迁移、缺表旧库预览安全、多 app 锁路径独立、保留 0 天 |
| `test_llm.py` | 429 重试成功、非对象 JSON 重试、401 不重试 |
| `test_news_client.py` | `published_desc`、page_size 不超过上游 100、live 报错、auto 回退记录原因、分页、坏 `total_pages`、坏 `content_length`、详情异常不崩、4xx 不回退、去重、详情覆盖顺序 |
| `test_search.py` | 检索层纯逻辑（`:memory:` 直插数据）：候选截断前按最新定序且保留最新 N 行、`published_at` 为空时按 `analyzed_at` 参与定序、短语映射闭集标签、子片段权重低于整词、空查询、未知词回落字面检索、标签命中压过纯正文命中、分数有界 `[0,1]`、无信号被过滤、按类分组且类内降序、未知词空 groups、正文命中不跨类复制、`per_category` 截断但 `count` 报全量、`categories` 过滤、默认不返回 body 且按需返回、`matched_tags`/`terms` 可排障、非 ASCII 大小写（Ärger/ÖBB/MÜLLER）不敏感、`\u2003`/`\u2009`/`\u2028` 等窄空格被折掉、同一处文本只计一次（含重叠出现）、`matched_terms` 不含被长形态吃掉的形态、高频短词记账不退化成 O(n²)、候选集截断只在真丢行时告警 |
| `test_search_api.py` | `GET /v1/search` 的 HTTP 契约：未带 key 401、返回 groups、类顺序符合 `categories.json`、类内降序、未知词空 groups、`q` 为空 422、默认无 `body` 字段、`include_body=true` 时有 `body`、`category` 过滤生效 |
| `test_semantic_search.py` | 语义检索纯逻辑（假 runtime 注入）：cosine 排序、每类 top-K 与 truncated、阈值、rerank 重排与失败回退、两种 sort、min_relevance、undated_excluded、API mode 分发/回退 |
| `test_model_runtime.py` | `LocalModelRuntime`：缺缓存 / 缺 fastembed → `available=False`、L2 归一与维度校验、rerank logit 的 sigmoid |
| `test_yaml_lint.py` | 合法/重复键/非法 YAML、SKIP 集合与顶层目录语义、工作目录无关、非 UTF-8、仓库全部 YAML 通过 |
| `test_backfill.py` | 回填正文与正文 HTML：demo 模式拒绝访问网络、网络请求期间不持有未提交事务（读**主连接**的 `in_transaction`，不是新连接；必须 `batch>1` **且行数 > batch**，否则只覆盖到「单 chunk 边取边写」而漏掉「事务跨过下一批请求」）、`--limit 1` 下死链不钉死窗口（扫描预算与写入上限解耦）、`limit<0`/`batch<1` 在发请求前被拒绝（SQLite 把 `LIMIT -1` 当成不限）、候选截断前排序确定、已有正文的行不被覆盖、已有正文但缺 HTML 时只补 HTML |
| `test_industries.py` | 受控行业：词表 10 项与缺失文件、规则引擎标题优先与 other 兜底、LLM 表外 id 丢弃并夹紧置信度、LLMError 降级规则、save_analysis 行业落库、set_industry 不覆盖已有值、backfill-industries 只补空行且负数 limit 拒绝、检索按行业过滤、/v1/industries 与 /v1/articles?industry= |
| `test_relevance.py` | 文章级语义相关性：规则分有界且项目申报类高于 other、LLM 独立一次调用并按 `relevance_body_chars` 截断正文、LLMError 降级规则、`_parse_llm_score` 的 0–100 映射/布尔拒绝/原因截断 |
| `test_backfill_relevance.py` | `backfill-relevance`：已有分不覆盖、缺失分补规则引擎、`remaining` 归零、二次运行 scanned=0、负数 limit 拒绝 |
| `test_valuation.py` | 价值分 v2.1 纯逻辑（18 项）：整体分类 rubric 与提示词、LLM `value_score` 解析/夹取、分类不合只标 `review` 不压分、`other`/空/未知分类不调 LLM 的 deterministic 短路与 0.30 封顶、错误页/空正文/过短门槛、LLM 失败规则兜底、阈值分档（0.82/0.60） |
| `test_value_api.py` | 价值分 API/DB 契约：版本表物化、v2 响应与 legacy 隐藏、服务端 `value_band`/`value_score` 排序、`min_relevance` 口径切换、详情维度证据、重分析无价值分时清理旧缓存、旧 relevance 不受影响 |
| `test_backfill_value.py` | `backfill-value`：干跑/写入/跳过、规则重试、deterministic `other` 不自动重试但 force 可选、分层抽样与 limit 封顶、非法参数 |
| `test_semantic_search.py` | 语义检索纯逻辑（假 runtime 注入）：cosine 排序、每类 top-K 与 truncated、阈值、rerank 重排与失败回退、两种 sort、min_relevance、价值分 v2/legacy 的 `value_band`/`min_relevance` 过滤、undated_excluded、API mode 分发/回退 |
| `test_wp9_*.py` | WP9 后端契约：统一 additive 错误信封+Retry-After 头体一致+旧顶层/旧形状兼容；分页 `total_scope/count/has_more`+favorites/history JOIN 口径+search 截断下界+jobs status/offset/meta；批量收藏删除（去重/混合结果/隔离/单事务回滚/幂等重放冲突/TTL/503 busy/readonly/审计）；幂等键（jobs 终态重放/checklist force/admin 建用户与重置密码临时密码脱敏/改密/login 不可重放）；历史详情 GET 单写与 `record_history=false`；`wp9-contract-v2` fixture 对齐（不在本机时跳过） |

基线：宿主机全量 `pytest` **530 passed**；只挂 `tests/`（不挂 `tools/`）时相应减少。

**宿主机跑 pytest 前必须清代理变量**：本机 `NO_PROXY` 形如 `localhost,...,[::1]` 会被 httpx 当成 mounts 模式解析，在 `httpx.Client` 构造处抛 `InvalidURL: invalid literal for int() with base 10: ':1]'`，表现为 19 个与代码无关的失败。`$env:X=''` 清不掉（PowerShell 空串赋值等于删除，子进程仍继承），要显式删除：

```powershell
Remove-Item Env:NO_PROXY,Env:no_proxy,Env:HTTP_PROXY,Env:HTTPS_PROXY,Env:http_proxy,Env:https_proxy -ErrorAction SilentlyContinue
```

### 10.2 运行方式

```bash
# 宿主机（推荐；dev 依赖已固定版本，与 CI 一致）
pip install -e ".[dev]"
ruff check .
mypy
python tools/yaml_lint.py
pytest -q

# 或在镜像里跑（tests/ 与 tools/ 不进镜像，必须挂载；镜像不带 pytest）
docker compose run --rm -v "$(pwd)/tests:/app/tests" -v "$(pwd)/tools:/app/tools" \
  --entrypoint sh insight -c "pip install --user -q pytest pyyaml && python -m pytest tests -q"
```

### 10.3 提交前必须执行

```bash
docker compose build
docker compose run --rm -v "$(pwd)/tests:/app/tests" -v "$(pwd)/tools:/app/tools" \
  --entrypoint sh insight -c "pip install --user -q pytest pyyaml && python -m pytest tests -q"
docker compose up -d --force-recreate && curl -f http://127.0.0.1:8020/health
```

有本地 Python 环境时再补 `ruff check .`、`mypy`、`python tools/yaml_lint.py` —— CI 用同样的命令卡住不通过的 PR。

### 10.4 测试缺口

- 没有真实 LLM 的契约测试：LLM 客户端用 mock，模型输出漂移无法在 CI 捕获；
- 真实上游联调依赖 `news-crawler` 与真实站点，CI 只跑 demo 模式；
- 并发压力未纳入 CI（设计目标 1 万篇/2 小时，但为避免消耗额度不做常驻压测）；
- `prune` 只验证计数与表清空，未验证大库 VACUUM 的耗时与磁盘回收效果。

---

## 11. 关键设计决策与已知问题

### 11.1 设计决策（改动前先理解）

1. **先分大类，再在类内闭集打标。** 一级分类把标签空间切成互不重叠的几块：模型先选唯一一类，第二级只能看到该类允许的标签（`categories.json` 的 `tags` 白名单）。好处是跨类污染从提示词层面就消失了（人才通知看不到资金补贴标签），代价是类别边界要人工维护；归到兜底类 `other` 的文章跳过第二次模型调用，只用规则引擎保住 `group=domain` 的行业标签，避免「不属于 5 大类」等于「一无所知」。
2. **闭集打标，标签外一律丢弃。** 放任模型自造标签，会把 `Artificial Intelligence` 和 `AI` 变成两个标签——这是 [karakeep](https://github.com/karakeep-app/karakeep) issue #111 记录的原始问题，#529 的解法是「只允许使用用户已建的标签」。本项目在 `tagging.py` 做了同样的守卫。标签集合与「标签→schema 路由」借鉴 [autolabel](https://github.com/refuel-ai/autolabel) 的闭集思路。
3. **打标与抽取分离。** 打标输出空间闭合（必须 `in` 词表），抽取输出空间固定（必须 schema 内字段）；打标漏标只是少一条线索，抽取编造会污染下游。因此两者不同 prompt、不同校验。
4. **相对时间以发布时间为基准。** 「自发布之日起30日内」「本月底」若用抓取时间换算会随重跑漂移；相对日期按站点墙钟 `published_at` 的日期推算（缺失回退 `published_at_utc`，否则东八区凌晨文章会差一天），`published_at_utc` 仍用于排序/语义评分。
5. **缺失字段返回 null，值要能在原文定位。** `_locate()` 做空白无关子串校验；定位不到保留但标 `verified=false`，供人工复核。模型给出的日期用原文重算，对不上就降级；生效日期是例外——原文没写年份时按发布年补齐会把它错推到次年，所以采信模型给出的完整日期，但先校验日历合法性、模型月日与原文一致与年份窗口（离发布日不超过一年）；相对日期（无月日可对齐）一律按发布时间重算，编错年份或月日的幻觉值仍走重算降级。规则引擎产出恒为 `verified=false` —— 正则只证明文本出现过，不证明语义正确（例如「报名时间3月1日至3月20日，评审时间4月1日至4月10日」里哪个才是截止，只有语义能判断）。
6. **结果独立成库。** 见 §1 对照表：SQLite 单写 + 许可证隔离 + 失败隔离。
7. **清单是派生视图，不是新事实。** 清单项要么引用已抽取事实（`basis="excerpt"`：原文片段必须能在正文定位，且 `text` 里的日期/金额/电话等事实 token 必须被该片段支持），要么显式标 `suggested`（盖章、留存回执这类流程建议，禁止出现任何数字）。规则生成的项沿用抽取行的 `verified`，不冒充已核验事实。清单单独存 `article_checklists`，重新生成不重写标签/抽取表。
8. **单篇失败不拖垮批次，但「没拿到正文」不算成功。** 见 §4 并发模型的第 4、5 条。
9. **检索排序由后端定，且是可解释的人工权重。** 搜索界面由前端实现，但前端拿不到标签置信度、默认也拿不到正文，没有重排的依据，所以 `groups[].items[]` 的顺序就是最终顺序。权重 0.70/0.20/0.10 和为 1，总分天然落在 `[0,1]`，可当前端的百分比直接用。刻意不用学习排序：一是没有标注数据，二是排序规则必须能被运维读懂并原地调整。覆盖度是**长度惩罚**而非语义消歧——「人才申报」里两类标签各覆盖一半、权重相同，区分它们的是标签置信度与标题命中。

### 11.2 已知问题与技术债

当前已知问题与技术债：

1. **抽取质量取决于模型与 prompt。** 本项目只保证「不越界」（不造标签、不造字段、值可定位），不保证召回；prompt 与模型变更必须用真实样本回归。
2. **相对截止时间覆盖有限。** 只覆盖 `N日内`/`N个工作日`/`本月底` 等常见表述，「公示结束后5个工作日」这类链式表述仍会漏。
3. **分析作业跨进程全局串行。** 同步接口与异步 job 共用 `ANALYZE_LOCK`（`DATA_DIR/.insight.analyze.lock` 文件锁），API 多 worker 只提升查询并发，分析仍单批次执行；多副本部署仍需外部队列（Redis/Celery 等）并改存储层。
4. **每篇最多 5 次自动 LLM 调用（当前单 schema 下）。** 组合分类（行业+大类）1 次 + 语义相关性 1 次 + 类内打标 1 次 + 每个命中 schema 各 1 次抽取 + 非 `other` 价值分 1 次；新增 schema 后按命中数线性增加。归到 `other`（含空/未知分类）的文章只做组合分类+语义相关性 2 次（价值分为 deterministic 短路），不打二级标签；清单不再自动生成，仅管理员 `POST /v1/articles/{id}/checklist` 按需额外 1 次。`categories.json` 缺失时退回单级打标/行业单次。吞吐取决于供应商并发与限流。`ANALYZE_CONCURRENCY` 只是本地上限，`LLM_MAX_CONCURRENCY` 另外限制真正同时在途的供应商请求；429/5xx 优先按 `Retry-After`、否则指数退避加抖动重试。
5. **保留期是硬删除。** `RETENTION_DAYS` 默认 90，不保留归档；`runs` 与已完成的 `analysis_jobs` 也一起清。
6. **数据库没有版本号，只有幂等补列。** `_migrate_columns()` 靠 `PRAGMA table_info` 补缺失列（见 §7.2），加列是自动的；改类型、加约束、改索引语义仍需手写一次性迁移。升级后历史行 `category` 为 `NULL`，要拿分类得 `analyze --force` 重跑。
7. **演示数据与规则引擎只用于跑通链路。** 不作为效果基线；生产必须配置 `LLM_API_KEY`。
8. **检索是字面 + 闭集标签的混合，没有分词与同义词扩展。** 同义关系靠 `tags.json` 的 `keywords` 打通（「补贴/资助」同属一个标签），拼音、错别字、跨词序都不容忍；候选集上限 2000 行，命中面极广的泛词会被截断。要更强的相关性得上分词或向量检索，那会引入新依赖与新的排序口径，需要单独决策。
9. **大类边界靠人工维护，双命中会丢另一类的二级标签。** 规则引擎按关键词计分单选，遇到「专项资金申报通知」这类同时像资金补贴与项目申报的文章会归到分数更高的一类，另一类白名单内的标签随之拿不到（`funding_subsidy` 的白名单不含 `project_application`，这类文章不会触发申报抽取）。需要时给该类补标签，或改用 LLM 分类（已在有 key 时生效，规则仅在降级时使用）。

---

## 12. 多 Agent 协作规范

### 12.1 分支与提交

- 每个 Agent 独立分支：`feat/xxx`、`fix/xxx`、`docs/xxx`、`ci/xxx`；
- 不直接改 `master`，通过 PR 合并；
- 提交信息使用 Conventional Commits：`feat:`、`fix:`、`docs:`、`test:`、`refactor:`、`chore:`；
- 合并前必须通过 CI 与 `docker compose build` + 容器冒烟。

### 12.2 建议的模块分工

| 工作流 | 负责范围 | 主要文件 |
| --- | --- | --- |
| A. 分类与打标 | 大类边界、标签语义、规则引擎、prompt | `app/tagging.py`、`app/vocab/categories.json`、`app/vocab/tags.json` |
| B. 抽取与 schema | 字段定义、日期归一、定位校验 | `app/extraction.py`、`app/vocab/schemas/` |
| C. 清单 | 清单生成、依据校验 | `app/checklist.py` |
| D. 管道与并发 | 批次编排、线程池、批量提交、作业 | `app/pipeline.py`、`app/jobs.py` |
| E. API 与配置 | 路由、鉴权、错误体、`Settings` | `app/main.py`、`app/settings.py` |
| F. 存储与保留 | schema、读写函数、prune | `app/db.py`、`app/prune.py` |
| G. 工程化 | Docker、CI、文档、发布 | `Dockerfile`、`docker-compose.yml`、`.github/`、`README.md`、`AGENTS.md` |

### 12.3 文件冲突风险

- `app/pipeline.py` 是最核心、最易冲突的文件，修改前先同步最新 `master`；
- `app/settings.py` 新增字段时，必须同步 `docker-compose.yml` 的 environment、`.env.example` 与 README 的吞吐/配置表；
- `app/vocab/tags.json` 的 `id` 是持久化契约，**改名不改 id**；新增标签不要复用已删除的 id；
- `app/vocab/categories.json` 的 `id` 同样是持久化契约（落 `analyzed_articles.category`），**改名不改 id**；调整 `categories` 的**声明顺序**会改变规则引擎的并列归属，属于行为变更；
- `app/db.py` 的 `SCHEMA_SQL` 与迁移顺序耦合，改表结构要同时考虑老库升级；
- `tests/` 与 `tools/` 不进镜像，CI 用挂载方式跑；改动测试时要确认容器内也能跑通。

### 12.4 共享接口约定

- `Settings`（frozen dataclass）：字段只从环境变量读取；`db_path=data_dir/insight.db`、`llm_enabled=bool(llm_api_key)`；
- `NewsClient.list_articles(limit: int, offset: int = 0) -> tuple[list[NewsArticle], str]`：返回实际使用的模式（`live`/`demo`）；`page_size` 不得超过上游上限 100；4xx 不得回退演示数据；
- `NewsClient.hydrate_bodies(articles: Iterable[NewsArticle], mode: str) -> list[NewsArticle]`：live 模式补正文；详情失败标 `body_ok=False`，不抛异常；
- `UpstreamError(message, *, status_code: int | None = None, fallbackable: bool = True)`：只有网络/5xx 允许 auto 回退；
- `LLMClient.chat_json(system: str, user: str, *, retries: int = 2) -> dict[str, Any]`：无 key 时 `available=False` 且抛 `LLMError`；调用方自行降级；
- `load_categories(vocab_dir: Path) -> tuple[dict[str, Any], list[CategoryDef]]`：读 `categories.json`，`lru_cache(maxsize=4)`；文件缺失返回 `({}, [])`，pipeline 据此退回单级打标；
- `classify_article(settings, llm, categories, title, body) -> CategoryHit`：单选；`categories` 为空时返回 `engine="none"`；LLM 不可用/失败降级规则引擎；`CategoryHit.confidence` 恒在 `[0, 1]`；
- `tags_for_category(categories, tags, category_id) -> list[TagDef]`：该类白名单与全量词表的交集，空列表表示该类不打二级标签；
- `tags_for_unclassified(tags) -> list[TagDef]`：兜底类专用，只保留 `OTHER_RULE_GROUPS = {"domain"}` 的行业标签；
- `tag_article(settings, llm, tags, title, body) -> tuple[list[TagHit], str]`：engine 为 `llm` 或 `rules`；**传入的 `tags` 必须是已按大类收窄的范围**，不要把全量词表直接传进来；
- `extract_article(settings, llm, schemas, hits, title, body, *, published_at_utc: str | None, published_at: str | None, category: str = "") -> list[ExtractionResult]`：category 非空时只跑该大类的 schema，不跨类套模板；category 为空时退回旧的 `trigger_tags` 路由；
- `build_checklist(llm, title, body, fields, *, raw_texts=None, verified=None, body_chars=6000) -> ChecklistResult`；
- `analyze_batch(settings, *, limit: int, force: bool = False, concurrency: int | None = None) -> dict`：返回 `{run_id, mode, scanned, analyzed, skipped, errors, tag_engines, llm_enabled}`；批次开始时读一次 `load_categories()`，整个批次共用同一份分类词表；
- `db.save_analysis(..., commit: bool = True)` / `db.save_checklist(..., commit: bool = True)`：`commit=False` 由调用方统一提交，且必须处于同一事务；
- `create_app(settings: Settings | None = None) -> FastAPI`：测试可注入独立设置；
- `POST /v1/jobs` 的 body schema（`type`/`limit`/`force`/`concurrency`）属于对外契约，新增字段必须保持向后兼容；
- 数据库字段与 `runs`/`analysis_jobs` 状态语义保持向后兼容，新增字段需要迁移策略；`analyzed_articles.category` 为 `NULL` 表示「分类上线前分析的历史行」，不得用 `other` 代替——两者在统计与过滤上语义不同。
- `db.search_grouped(conn, *, raw_query, tags, category_order=(), categories=None, sources=None, industries=None, published_from=None, published_to=None, min_relevance=None, per_category=20, include_body=False, sort="relevance") -> dict`：检索入口；`min_relevance`（0–1）按文章级语义评分过滤。返回 `{"query", "matched_tags", "terms", "groups": [{"category", "count", "items"}], "total", "returned", "truncated", "undated_excluded", "sort"}`。四个统计键的语义：`total` = 候选集（上限 `_CANDIDATE_LIMIT`=2000 行）内的命中数，`truncated=true` 时它只是下界；`returned` = 实际渲染条数（每类被 `per_category` 截断后），与 `total` 的差额即"还有更多没显示"；`undated_excluded` = 带日期过滤时"命中关键词与分类/来源条件、但两个时间列都判不出日期"而被排除的篇数（不带日期过滤时恒为 0，是 `COUNT(*)` 因而不受候选集截断影响，统计条件是 SQL 预筛命中，未过 `search.has_signal`）；**空查询（`q` 归一后为空）走早退分支，返回同样的键集合**，前端不必为它单独兜默认值。`count` 是漏斗后的全量命中数，`items` 被 `per_category` 截断。**返回顺序即最终展示顺序**（类按 `category_order`；类内顺序由 `sort` 决定：`relevance` 按 `score` 降序、`published_desc`/`published_asc` 按真实时刻 `_TIME_EXPR` 升/降序，两种模式都以相关度 `score` 为第一同分键、`article_id` 为最终兜底），改动排序等于改动前端可见行为；
- `search.resolve_query(raw: str, tags: list[TagDef]) -> Query` / `search.score_article(query, *, title, body, tag_confidences) -> Relevance` / `search._masked_hits(text, terms) -> tuple[int, float, list[str]]`：纯函数，无 I/O，可直接单测。纯函数，行为细节（标记数组记账、重叠只计一次、`+1` 步进的用意）见 §5 排序契约中的命中计数条目，此处只固定契约：按 `terms` 顺序（`resolve_query` 已按权重降序输出）逐个计数，同一处文本只计一次；第三个返回值是实际贡献命中的形态，供 `matched_terms` 使用（被长形态吃掉的短形态不列）；第三个返回值是实际贡献命中的形态，供 `matched_terms` 使用（被长形态吃掉的短形态不列）；
- `db._ensure_norm_func(conn)`：把 `search._norm` 注册为 SQL 函数 `py_norm`，预筛与打分共用同一份归一实现。新增涉及 `instr` 预筛的查询时必须先调用它，否则报 `no such function: py_norm`。权重常量在 `app/search.py` 顶部，改动须保持 `W_TAG + W_TITLE + W_BODY == 1.0`（否则 `score` 不再落在 `[0,1]`）并补用例；
- `db.set_body(conn, *, article_id, body, commit=True)`：只 UPDATE `body` 一列，不碰 `analyzed_at` 与标签，供回填使用；正文写入走 `COALESCE(NULLIF(excluded.body, ''), body)`，本次没拿到就保留旧值；
- `backfill_bodies(settings, *, limit=500, batch=50) -> dict`：给 `body IS NULL OR body = ''` 的历史行补正文，只搬文本不重跑模型；可重复执行，单篇失败不中断整批，返回 `{"filled", "failed", "skipped", "remaining"}`。`limit` 是**写入上限**，扫描预算为 `limit * _SCAN_FACTOR`（`_SCAN_FACTOR = 5`），否则不可回填的行（死链、上游无正文）会永久占满小 `--limit` 的窗口。这是**有界**的权衡：连续 `5×limit` 篇不可回填时仍会退回每轮重试同一批（实测 `--limit 1` 下 4 篇连续死链可达更早行、5 篇不可达），此时应调大 `--limit` 或先处理死链；彻底解决需要跨进程游标/失败清单，本命令刻意不做（避免库外隐式状态）。`remaining` 含这类行，不一定归零，**且 `remaining` 稳定不能单独作为「回填完成」的依据**：它稳定既可能是「只剩不可回填的行」，也可能是「被扫描预算卡住、每轮重试同一批、后面还有可回填的文章」。判据必须看「本轮是否扫描覆盖了全部剩余候选」，不能只看 `filled` 是否为 0：日志「已回填 X/Y（候选 Z）」的 `Z = 5×limit` 是本轮实际扫过的候选数，**`Z < remaining` 时 `filled=0` 什么都证明不了**（这一轮压根没扫完），`Z ≥ remaining` 且 `filled=0` 只代表**扫描覆盖完成**，不等于回填完成——还要看 `failed`：`failed > 0` 是上游临时故障（超时/5xx/连接失败），稍后重跑；`failed == 0` 才是上游明确无正文（`skipped`），此时可停。`skipped` 涵盖「请求成功但正文为空」与「返回 404/410」（`_GONE_STATUS_CODES`，死链重跑也不会有），`failed` 是超时/5xx/连接失败这类临时故障。反例（实测）：250 篇死链 + 1 篇可回填且可回填者在最旧处时，`--limit 1`（Z=5）与 `--limit 50`（Z=250）都是 `filled=0 / remaining=251`，调大 `--limit` 后 `filled` 没有变大，但回填并未完成——预算恰好被死链吃满。对比：5 篇死链 + 1 篇可回填时 `--limit 1` 得 `filled=0/remaining=6`、`--limit 50` 得 `filled=1/remaining=5`（此时 Z 够了）。`demo` 模式直接抛 `RuntimeError`（`NewsClient.get_article` 只有 live 路径，会违反 settings 的「demo 不碰网络」承诺）。参数非法抛 `BackfillUsageError`（`ValueError` 子类，CLI 只捕它 + `RuntimeError` 并返回 2；不捕裸 `ValueError`，否则内部意外 bug 会被静默成退出码 2）：`limit < 0`（SQLite 把 `LIMIT -1` 当不限，会回填整库）、`batch < 1`（`range(0, n, 0)` 中途抛错），都在 `mkdir`/`init_db` 与任何网络请求之前拒绝；`limit=0` 合法，等于空跑。

### 12.5 隐私与安全红线

- 不提交任何 `.env`、LLM key、`INSIGHT_API_KEY`、`NEWS_API_KEY`、真实抓取数据；
- 不在日志中打印完整请求头、Authorization 或 prompt 全文（`llm.py` 只截取响应体前 300 字符用于排障）；
- `/health` 等未鉴权端点不得回显内网地址；
- 演示数据（`fixtures/`）与测试里的 key 必须是假值；
- 生产部署默认只绑 `127.0.0.1`；对外暴露前必须设置 `INSIGHT_API_KEY`。

---

## 13. 发布流程

1. 确认 `master` 上所有改动已通过 CI（三个 job 全绿）；
2. 同步更新版本号（三处必须一致）：`pyproject.toml` 的 `version`、`app/__init__.py` 的 `__version__`、`docker-compose.yml:5` 的 `image: news-insight:x.y.z`；同时更新 `AGENTS.md` §1/§2 中的版本引用；
3. 提交：`release: 升级版本至 x.y.z`；
4. 推送 `master`，等待 `ci` 工作流成功；
5. 打标签并推送：

   ```bash
   git tag -a vX.Y.Z -m "news-insight vX.Y.Z"
   git push origin vX.Y.Z
   ```

6. 创建 GitHub Release，写清新增功能、修复内容与验证情况。

---

## 14. 快速上手命令（Agent 版）

```bash
# 1. 同步代码
git pull origin master

# 2. 准备环境（.env 不进库）
cp .env.example .env   # 填 LLM_API_KEY；不填也能跑（规则引擎降级）

# 3. 构建并启动
docker compose up -d --build
curl -f http://127.0.0.1:8020/health

# 4. 测试（tests/ 与 tools/ 需挂载，镜像不带 pytest）
docker compose run --rm -v "$(pwd)/tests:/app/tests" -v "$(pwd)/tools:/app/tools" \
  --entrypoint sh insight -c "pip install --user -q pytest pyyaml && python -m pytest tests -q"

# 5. 小批量分析
curl -s -X POST "http://127.0.0.1:8020/v1/analyze?limit=5" -H "X-API-Key: $INSIGHT_API_KEY"

# 6. 长批次异步作业
curl -s -X POST "http://127.0.0.1:8020/v1/jobs" \
  -H "X-API-Key: $INSIGHT_API_KEY" -H "Content-Type: application/json" \
  -d '{"limit":1000,"concurrency":100}'

# 7. 查结果
curl -s "http://127.0.0.1:8020/v1/extractions?field=deadline" -H "X-API-Key: $INSIGHT_API_KEY"
```

---

## 15. 语义检索（嵌入 + 重排，V3 新增）

`GET /v1/search` 默认走语义检索：本地 fastembed 嵌入模型（`BAAI/bge-small-zh-v1.5`，512 维）向量召回 + 重排模型（`BAAI/bge-reranker-base`）重排。两个模型在 news-insight 进程内加载（同镜像、同容器、同进程，无新容器/端口），权重烘焙在镜像 `/app/models`。`?mode=keyword` 保留原关键词路径。

**文号/数字类查询自动 hybrid**：`mode=semantic` 下若查询被判定为文号/数字类（含数字 / 文号标记 `〔〕号函` / 常见文号前缀词，见 `is_doc_number_query`），自动改走 hybrid（关键词候选 ∪ 语义候选 → 重排），响应 `mode:"hybrid"`；自然语言查询仍走纯 semantic（`mode:"semantic"`）。

### 15.1 配置（全部环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `SEARCH_MODE` | `semantic` | 默认检索模式：`semantic` / `keyword` / `hybrid` |
| `EMBEDDING_BACKEND` | `local` | `local` 进程内 fastembed；`none` 强制 keyword |
| `LOCAL_EMBED_MODEL` | `BAAI/bge-small-zh-v1.5` | 嵌入模型（dim 512） |
| `LOCAL_RERANK_MODEL` | `BAAI/bge-reranker-base` | 重排模型 |
| `LOCAL_EMBED_REVISION` / `LOCAL_RERANK_REVISION` | 空 | 期望的模型 revision；配置后在加载时强制与 `MODEL_MANIFEST.json` 一致（不触发额外下载） |
| `LOCAL_EMBED_SHA256` / `LOCAL_RERANK_SHA256` | 空 | 期望主权重 sha256；配置后在加载时强制校验（无清单时按缓存内 ONNX 权重哈希匹配） |
| `MODEL_MANIFEST_PATH` | 空 | 模型清单路径；空 = `<LOCAL_MODEL_CACHE>/MODEL_MANIFEST.json`。清单存在即逐文件校验 size+sha256，任何不匹配/缺失 fail-closed；显式路径缺失同样 fail-closed |
| `LOCAL_MODEL_CACHE` | `/app/models` | 模型缓存目录（镜像内烘焙） |
| `LOCAL_MODEL_THREADS` | `4` | ONNX 线程数 |
| `EMBEDDING_DIM` | `512` | 嵌入维度（校验） |
| `EMBED_MAX_CHARS` | `500` | 嵌入文本正文截断（`title` + `\n` + 正文前 N 字） |
| `RERANK_MAX_PER_CATEGORY` | `3` | 每类送重排候选上限 `K = min(per_category, 该值)` |
| `RERANK_DOC_CHARS` | `300` | 重排文档正文截断 |
| `RERANK_MIN_SCORE` | `0.2` | 最终分阈值（rerank 分；无重排时用 cosine） |
| `RERANK_ENABLED` | `1` | `0` 关闭重排（只用 cosine） |
| `HYBRID_KEYWORD_TOP` | `10` | hybrid 关键词侧并入的全局 top-N 候选上限 |

### 15.2 检索契约（只加字段）

- 请求：`/v1/search` 可选 `mode`：`semantic` | `keyword` | `hybrid`（默认 `SEARCH_MODE`；非法 422）。`mode=semantic` 对文号/数字类查询自动升级为 `hybrid`（响应 `mode:"hybrid"`）；`mode=hybrid` 可显式强制。
- 顶层新增 `mode` 与 `semantic: {embedding_model, reranked, rerank_model, candidates}`（hybrid 另有 `keyword_candidates`）；回退 keyword 时另有 `semantic.fallback_reason`。
- `item.relevance` 保留旧 6 键，另加 `semantic_score`（cosine 夹到 [0,1]；hybrid 的关键词侧候选无 cosine → `null`）与 `rerank_score`（无重排为 null）；`score` = rerank 分（有重排）或 `semantic_score`。
- 语义模式 `total` = 通过阈值的篇数（每类 top-K 候选内，K = `min(per_category, RERANK_MAX_PER_CATEGORY)`，6 类最多 K×6）；`count` = 每类过阈值数；`items` 再被 `per_category` 截断；`truncated` = 有类别的候选数超过 K 被 top-K 截断（不是 keyword 的 `_CANDIDATE_LIMIT=2000` 含义）。
- **hybrid**（`mode=hybrid` 或 semantic 自动路由）：`db.search_grouped` 的关键词结果按分取全局前 `HYBRID_KEYWORD_TOP` 篇 ∪ 语义每类 top-K，按 `article_id` 去重后统一重排、过 `RERANK_MIN_SCORE`、分组排序。`semantic.candidates` 为并集送去重排的篇数，`semantic.keyword_candidates` 为实际新增的关键词侧篇数；`truncated` 还包含「关键词候选超过 `HYBRID_KEYWORD_TOP` 被截」。hybrid 必须要有可用重排（`RERANK_ENABLED=0` 或重排失败 → 抛 `SemanticSearchUnavailable` → 回退 keyword 路径）。
- 过滤（category/industry/source/published_from/to/min_relevance）与 sort 口径同 keyword。
- 降级：runtime 不可用（无 fastembed / 无模型缓存 / 未回填 / 抛错）→ 自动回退 `db.search_grouped`，响应 `mode:"keyword"`；纯 semantic 重排失败 → 用 cosine，`reranked:false`；hybrid 重排不可用 → 回退 keyword。显式 `?mode=keyword` 与旧版一致（只多 `mode` 字段）。
- **查询判定**（`search_semantic.is_doc_number_query`）：含数字（含全角）→ True；含 `〔〕号函` → True；含 `DOC_NUMBER_KEYWORDS` 文号前缀（国科发/财教/工信部/国办发/发改财金/沪科/粤科函…）→ True；其余（含无数字的纯中文自然语言）→ False 走纯 semantic。
- 嵌入文本 = `title.strip() + "\n" + body[:EMBED_MAX_CHARS].strip()`；`text_hash = sha256(embed_text)[:16]`（标题/正文变化 → 自动重嵌）。

### 15.3 数据表与 CLI

- `article_embeddings(article_id PK, model, dim, vector BLOB float32 LE 已 L2 单位化, text_hash, created_at)` + `idx_embeddings_model(model)` + `idx_embeddings_model_article(model, article_id)`（WP6 覆盖索引，50k 覆盖率 COUNT ~440ms→17ms，约 +2.19MB/+0.33%）；`prune_old_data` 的 tables 已包含它。
- `python -m app backfill-embeddings --limit 500 --batch 32 [--force]` → `{"embedded","skipped","failed","remaining"}`；可重复执行到 `remaining=0`。
- `python -m app download-models` → 下载两个模型到 `LOCAL_MODEL_CACHE`（Docker build 阶段用，不碰 DB）；`python -m app verify-models` → 按清单离线复核权重（fail-closed，退出码 1）。
- `analyze_batch()` 收尾（提交后）best-effort 调 `embed_missing`（已分析文章缺向量也顺手补）。
- 依赖：`fastembed==0.10.0` 在 `[models]` 可选依赖里（CI 的 `[dev]` 不装；`import fastembed` 必须懒加载）；`numpy>=1.26` 是核心依赖。fastembed 的 cross-encoder 返回原始 logit，已用 sigmoid 压到 [0,1]。实测 `BAAI/bge-reranker-base` 的 ONNX 权重约 1.04GB（非 0.3GB 估），内存按实测为准。

### 15.4 代码入口

- `app/model_runtime.py`：`LocalModelRuntime`（懒 import fastembed、`local_files_only=True`、threading.Lock、`available`/`rerank_available`）；`build_model_runtime(settings)`；`set_active_runtime`/`get_active_runtime`。
- `app/search_semantic.py`：`search_semantic(..., hybrid=..., keyword_top=...)` / `is_doc_number_query()` / `DOC_NUMBER_KEYWORDS` / `SemanticSearchUnavailable` / `article_embed_text` 由 db 提供。
- `app/backfill_embeddings.py`：`backfill_embeddings()` / `embed_missing()` / `download_models()`。
- `app/main.py`：lifespan 建 runtime 放 `app.state.model_runtime`；`/v1/search` 的 mode 分发与回退。


---

## 16. 文章价值分 v2（value-v2，2026-12-30）

`app/valuation.py` + `app/vocab/value_rubrics.json` 实现按文章自身与分类的价值评分，**不使用任何用户行为/画像**；旧 `relevance.py` 继续保留供旧分兼容与现有 `recommend.py` 使用。

- **评分（v2.1，2026-12-30 盲评校准）**：按**当前分类**使用整体 G-Eval rubric 直接输出 0–100 总价值分（`value_score`），不再用旧六维加权/原型语义计算总分（`dimensions={}`；旧字段保留兼容）。LLM 返回 `value_score/category_fit/suggested_category/reason/evidence`；`category_fit` 直接采用 LLM 的分类贴合判断。`other`/空/未知分类不调用价值分 LLM：复用 `_rule_score` 确定性评分并由 `other_cap`（0.30）封顶，`engine=deterministic`、`status=review`、`scoring_mode=other_cap_short_circuit`；规则兜底封顶 0.65，错误页 0、过短正文封顶 0.35。`category_fit<0.60` 或 `suggested_category` 与当前分类不同只标 `status=review`，不自动改分类、不压价值分。阈值 `high≥0.82/medium≥0.60`（校准集 60 篇：Spearman 0.812、MAE 13.4、高价值召回 0.857；全量后复核）。
- **表**：`article_value_scores(article_id, score_version, category, value_score, value_band, category_fit, dimensions_json, evidence_json, reason, engine, model, prompt_version, status, computed_at)`，主键 `(article_id, score_version)`。`analyzed_articles.value_score/value_band/category_fit/value_engine/value_reason/value_score_version` 是当前版本物化缓存，在同一 SAVEPOINT 更新；旧 `relevance_*` 不动。带 `--limit 50 --sample N --dry-run --force --workers N` 的 `backfill-value` 只补缺行/规则行（`engine=deterministic` 不自动重试）或强制全量；重分析未产出 v2 时清空旧物化分与当前版本行，等待 backfill 重算。
- **开关与 API**：`VALUE_SCORE_ACTIVE=legacy|v2`（默认 legacy）。v2 模式下 `/v1/articles`、`/v1/search`、详情、推荐响应带 `value_score/value_band/category_fit/score_version`，旧 `relevance_score` 兼容映射为价值分；`value_band=high|medium|low` 服务端筛选；`value_score_desc/asc` 排序；`min_relevance` 按当前激活分过滤；legacy 下 `value_band`/`value_score_*` 映射到旧 `relevance_score` 口径，`value_*` 返回 null。详情额外返回 `value_dimensions`/`value_evidence`。**搜索排序仍是查询相关度 `relevance.score`，不被文章价值分替换。**
- **管道**：`analyze_batch` 正常路径与 `other`/空 scope 早退路径都会调用 `score_article_value`；其中 `other`/空/未知分类在 valuation 内确定性短路，不调用 LLM。v2 评分异常只记录日志不清空旧 relevance，`save_analysis` 负责清理旧 v2 缓存。成本优化后每篇自动 LLM 调用最多 5 次（`other` 2 次），清单按需 POST 生成额外 1 次。
- **校准与评估**：`.local/value-v2/` 存有 180 篇分层评估集、60 篇盲评 HTML（`blind-review.html`）与校准脚本（`calibrate_value_review.py`、`reband_value_scores.py`）。人工盲评 JSON 已收到（`E:\edge浏览器下载\value-blind-review-2026-12-30.json`，60/60，人工均分 43.25）；初版六维 v2.0 与人工偏差大（Spearman 0.30），据此改为 v2.1 整体分类 rubric 并重写 `valuation.py`/rubric。正式代码 60 篇实测 Spearman 0.812、MAE 13.4、高价值精确率 0.80/召回率 0.857（0.82/0.60 阈值）。阈值变更用 `reband_value_scores.py` 同步 rubric 与数据库，并重新构建 V3 insight 镜像。
- **部署**：`E:\newsdocker\v3` 的 compose 需显式透传 `VALUE_SCORE_ACTIVE/VALUE_BODY_CHARS/VALUE_BACKFILL_WORKERS`；v2 新镜像 `news-v3-insight:1.1.0`（基于旧 1.0.0 + COPY app，避免重复下载模型）。发布前备份 insight.db 并更新 start-v3.ps1/start.sh 镜像列表与归档 tar。**2026-12-30 晚当前状态**：7 天库 475 篇已全部分析（价值分 LLM 289 + deterministic 186、rules 0；高 72 / 中 50 / 低 353；清单 0；向量 475/475），`VALUE_SCORE_ACTIVE=v2` 已激活，Web `1.1.0` 需以 `VITE_BASE=/insight/` 构建（否则公网 `/assets/...` 404），公开验收全 PASS，调度器已恢复（下次 09:00）。

---

## 17. LLM 成本/延迟遥测、预算保护与脱敏（WP2，2026-12-30）

- **代码入口**：`app/telemetry.py`（attempt/stage 事件、价格表、预算、熔断、统计/报表、脱敏）、`app/llm.py`（每次物理 HTTP attempt、usage 优先/缺失估算、`LLMPauseError` 层级）、`app/pipeline.py`/`app/jobs.py`/`app/main.py`（阶段上下文与暂停传播、恢复接口）、`app/db.py`（`llm_attempts`/`llm_stage_events` 表与 prune）。
- **例外语义**：`LLMBudgetExceeded`/`LLMCircuitOpen` 继承 `LLMPauseError`；预算/熔断拒绝在 tagging/relevance/extraction/checklist/valuation/backfill 的降级分支必须 `except LLMPauseError: raise`，不得规则降级吞掉。批次中途暂停时只提交已完成文章，当前/剩余文章不落库；`analyze_batch` 记录 `analyzed=已完成, errors>=1` 并抛回上层，job 回写 `queued`（`mark_stale_jobs_failed` 跳过预算/熔断暂停的 queued job），可用 `POST /v1/jobs/{job_id}/resume` 或 `JobManager.resume()` 恢复。kill switch 与无 key/demo 才走显式规则降级（stage 记 `kill_switch`/`local_inference`，不伪造 llm 成功）。
- **价格与预算**：`LLM_PRICING_FILE`/`LLM_PRICE_*_PER_MTOK` 提供版本化价格（默认 `app/vocab/llm_pricing.json` 的 models 为空）；`valid=False`/缺 version 不计费（`cost=NULL`、`pricing_version=''`、`cost_complete=false`）。hard 成本预算（global/daily/job）在无当前模型有效价格时 fail-closed（`budget_pricing_missing`）、存在未定价 attempt 时 fail-closed（`budget_unpriced_attempts`）、币种不一致时 fail-closed（`budget_currency_mismatch`）；`LLM_BUDGET_*_MAX_ATTEMPTS` 提供不依赖价格的 attempt 硬上限（`budget_attempts_limit`）。预算检查是请求前快照，默认 `ANALYZE_CONCURRENCY=100` 下并发在途请求可能造成有限超限（幅度为在途并发 × 单次成本），抢先请求后一次检查即止损。
- **熔断与观测**：`LLM_CIRCUIT_*` 状态为进程内（多 uvicorn worker 不共享），冷却后仅放行单探针（`circuit_allow` 返回 half_open 并持 `probe` 标志）；`/v1/health/details`（需鉴权）的 `llm_metrics` 与 `/v1/stats/llm` 输出阶段耗时分位数/attempts/tokens/fallback/队列/最老等待/cache hit/provider/budget；`runs.detail`、job error 落库与输出均经 `telemetry.safe_error_summary`/`sanitize_stored_error`/`sanitize_stored_detail` 脱敏（不保留堆栈/密钥/token/任意响应标记）。
- **运维**：`python -m app cost-report --days 7 --group-by date,job,stage,engine,model`；遥测表随 `RETENTION_DAYS` 由 `prune_old_data` 清理（`llm_attempts`/`llm_stage_events` 计入 dry-run/真删）；旧 schema 只读库缺少 WP2 新表时仍需先以可写方式启动一次完成迁移。

---

## 18. WP3 增量事件、阶段幂等、对账与 freshness（2026-12-30）

- **模块**：`app/analysis_contract.py`（`news-analysis-input-v1` canonical hash/input_parts/UTC 与时区 helper/stage_key）、`app/ingest.py`（事件校验/幂等/阶段入队与复用/投影钩子）、`app/reconcile.py`（dry-run/apply 对账 CLI）、`app/freshness.py` 与 `app/freshness_report.py`（freshness 报表 CLI）；`app/db.py` 为 additive schema/迁移/API freshness 元数据；`app/main.py` 提供 `POST /v1/ingest/articles` 与列表/详情新增字段；`app/wire.py` 增补 41301/42202 业务码。
- **Schema（不改 `user_version` 检索归一语义）**：`analyzed_articles` 增 `content_hash/hash_version/analysis_version/input_parts_json/source_updated_at/source_run_id/ingested_at/analysis_state`（旧行默认 `legacy`）；`runs` 增 `run_key/trigger/namespace/analysis_version/cursor_from/cursor_to/heartbeat_at/error_category`；新表 `ingest_events`、`analysis_article_inputs`、`analysis_stage_runs`（含 WP4 预留 lease/heartbeat/attempt/retry/degraded 列与索引，但本包不实现 worker/reaper/heartbeat）、`analysis_stage_results`（含 result_hash/updated_at）。`_TABLE_ADDED_COLUMNS` 统一补列；`_missing_schema` 对只读库缺表/缺列启动即报 `RuntimeError`。
- **Ingest 契约**：`POST /v1/ingest/articles` 仅服务 API key（未配置 key 的本地模式例外；普通用户会话 403）。单批 ≤100、体积 ≤8MiB（`app/ingest.py` 常量 `MAX_EVENTS_PER_BATCH`/`MAX_BODY_BYTES`；未新增 env 配置），逐条重算 `news-analysis-input-v1` 并核对 `content_hash`/`input_parts`；`hash_mismatch`/`input_parts_mismatch` 按条 `rejected` 且 **HTTP 200**（不写不可变 `ingest_events`，修正后可复用同 `event_id`；历史 rejected 行重试时被忽略/清理），同批健康事件正常 `accepted/duplicate/superseded`；仅请求级畸形/不支持的 hash/payload 版本 422（`42202`）/超限 413（`41301`）。`event_id` 重放返回既有状态；较旧 `updated_at` 的事件标 `superseded`；同秒不同 hash 优先可选 `outbox_seq`/seq，否则按规范化 hash 确定性 tie-break；同 hash/version 已完成投影返回 `duplicate` 不建阶段；新 generation 接受时旧 active `ingest_events` 标 `superseded`，旧 generation 中 `stage_key`/stage_version 不再属于目标的 `queued/retryable` 阶段标 `skipped/error_category=superseded`（同 stage_version 未受影响阶段保留给当前 generation，不得误退役）。只入队、不调用 LLM、不创建 `analysis_jobs`；`ingest_events/analysis_stage_runs/analysis_stage_results` 不含标题/正文/密钥（正文仅存于 `analysis_article_inputs` 供 WP4 恢复）。
- **阶段矩阵与投影**：`stage_versions` 由 prompt 常量、categories/industries/tags/schemas/rubric 文件指纹及配置计算，并把上游 stage_version 摘要纳入下游版本（classify prompt/配置变化→classify/relevance/tags/extract/value；tags→tags/extract/value；extract→extract/value；relevance/value/embedding 各自独立）；`stage_key = sha256("v1\x1f"+namespace+article_id+content_hash+hash_version+stage+stage_version)`。受影响矩阵：title/body→全部阶段；published_at→normalize/extract/value；source→normalize/value。未受影响阶段按 `(namespace,article_id,stage,stage_version,stage_input_hash)` 复用，写 `status=succeeded/skipped/engine=cache/result_ref/reuse_of/fallback_reason=stage_reuse` 不复制 result_json；同 `stage_key` 已终态行在 ensure 时归到当前 `analysis_version`（旧 `skipped/superseded` 命中当前目标时重置回 queued）。`ingest.project_generation()`/`ingest.on_generation_ready()` 只认目标 `analysis_version` 的阶段集，必需 6 阶段全 succeeded 或有效 skipped（非 superseded）才投影；任一阶段 degraded=1 或规则/deterministic/local engine 时 `analysis_state=degraded`；结果缺失/输入缺失/阶段不全（含 superseded skipped）拒绝投影；旧 generation 不能覆盖新 generation（guard 返回 `superseded`）。embedding 非阻塞。
- **对账**：`python -m app reconcile --crawler-db PATH --insight-db PATH [--window-minutes 1440|--from/--to] [--crawler-tz Asia/Shanghai] [--source] [--include-legacy] [--stale-minutes 60] [--max-enqueue 100] [--apply] [--format json|table] [--fail-on-findings]`；也可 `--crawler-url` 只读 crawler `/v1/articles/changes`（API 模式无完整快照，跳过 orphan/outbox 并写 notes）。crawler `articles.updated_at`/`crawl_jobs.created_at` 为本地墙钟，统一按 `--crawler-tz`（默认 `CRAWLER_TZ` 或 `Asia/Shanghai`）转 UTC 后再比较窗口/陈旧阈值；DB 与 API 模式一致。阶段完成度按当前 `stage_version` 跨 `analysis_version` 复用行判断，不误报。分类 `missing_in_insight/hash_mismatch/stage_incomplete/queued_stale/outbox_backlog/orphan/legacy`；dry-run 打开 insight/crawler 只读（`mode=ro`）；`--apply` 仅对 insight 幂等入队（deterministic `reconcile-*` event_id，重复运行不新增事件/阶段），不写 crawler、不删数据；样本不含标题/正文/URL/密钥；退出码 0/1/2。
- **Freshness**：`python -m app freshness-report`（别名 `freshness`，或 `python -m app.freshness_report`）；分段 `published_to_commit/commit_to_ingest/ingest_to_analyzed/end_to_end_published/end_to_end_discovered` 及阶段 `stage_queue_wait/stage_exec/ingest_to_stage_done`；按 source/state/start_kind/analysis_version 分组，输出 count/mean/P50/P95/P99 与 raw/adjusted（`--quiet-window` + `--timezone`）；分组带 `counts`（missing_commit/missing_ingest/degraded/suspect_published/legacy）与 `error_rate`；stage group 的 `count`/`stage_rows` 为阶段行数，另给 `metric_sample_count`/`missing`/`degraded`/`error_count`/`error_rate`/`status_counts`；单列 missing_published/missing_commit/missing_ingest/invalid_timestamp/clock_anomaly/suspect_published/legacy/degraded。commit 需 `--crawler-db`（outbox.created_at；无 outbox 回退 articles.first_seen_at+timezone），否则 missing_commit 单列。Windows 无 tzdata 时 UTC 与常见 Asia 时区有内置回退。
- **API 兼容**：`/v1/articles` 列表/详情只追加 `content_hash/hash_version/analysis_version/source_updated_at/ingested_at/analysis_state` 与 `freshness` 对象（`first_seen_at`/`crawler_committed_at` 无可靠来源时诚实为 null，另给 `source_updated_at`，不再冒充），列表 `meta` 追加 `as_of/latest_analyzed_at`；旧字段/格式/错误信封不变；`/v1/sources` 形状未改（现有精确键断言保持通过）。
- **测试与门禁**：新增/扩展 `tests/test_wp3_migration.py`、`test_wp3_ingest.py`、`test_wp3_reconcile.py`、`test_wp3_freshness.py`（43 项，覆盖 M1–M4/S1–S5）；全量 `pytest -q` 见 `docs/implementation-reports/wp3-insight-fix-report.md`，`ruff check app tests tools` 与 `mypy` 通过。实现报告见 `docs/implementation-reports/wp3-insight-report.md`，审查修复见 `wp3-insight-fix-report.md`。

---

## 19. WP4 可恢复阶段队列、lease 与有限重试（2026-12-30/31）

- **模块与开关**：`app/stage_queue.py`（claim/heartbeat/fenced complete/fail/reaper/run 聚合/统计，纯短事务、不持事务做网络 I/O）、`app/stage_executors.py`（复用 tagging/relevance/extraction/valuation 与 WP2 LLMClient/telemetry 执行 normalize/classify/relevance/tags/extract/value/embedding）、`app/stage_worker.py`（`StageWorkerPool`：worker/heartbeat/reaper 线程、shutdown、CLI）、`app/concurrency.py`（进程内共享 provider/model/news_source 信号量）。`STAGE_QUEUE_MODE=off` 默认：不启动 worker，现有 `/v1/analyze`、`/v1/jobs` 路径不变；`enqueue_only` 只入队；`worker` 在 FastAPI lifespan 启动/优雅停止 pool。CLI：`python -m app stage-worker --once [--max-stages N] | --loop | --status`（`python -m app.stage_worker` 同）。显式 CLI 运行不受开关限制。
- **Schema（additive、不改 user_version=2）**：新增 `analysis_runs`（id/run_uid 唯一/job_id/legacy_run_id/namespace/trigger/trigger_ref/mode/analysis_version/params_json/status/lease_owner/lease_until/heartbeat_at/attempts/error_category/error_summary/retry_after_at/started_at/finished_at/created_at/updated_at）；`analysis_jobs` 补 `analysis_run_id/heartbeat_at/retry_after_at/error_category/partial/degraded/progress_json`；WP3 已建的 `analysis_stage_runs`（lease_epoch/retry_count/provider_attempts/budget_deferrals/retry_after_at/reuse_of/degraded/fallback_reason/duration_ms 等）与 `analysis_stage_results` 直接复用，无重复表。`_TABLE_ADDED_COLUMNS` 补 `analysis_jobs` 列；`_missing_schema`/只读库缺表缺列仍启动即报清晰 `RuntimeError`；`idx_analysis_jobs_run`/`idx_analysis_runs_{job,status,lease}` 在 `_POST_MIGRATION_SQL`。WP3 `init_db` 幂等重复运行保持。
- **ingest 与 run 账本**：`ingest._ensure_run` 同时写旧 `runs` 与 `analysis_runs`（`legacy_run_id` 关联旧 runs；返回 `analysis_runs.id` 供 `analysis_stage_runs/ingest_events.analysis_run_id` 使用）；批次结束对涉及 run 调 `stage_queue.refresh_run_status()`（仅复用已有成功行、无新阶段时置 succeeded）。旧 `runs` 行与 `/v1/runs` 形状不变。
- **claim/执行/fencing**：`claim_stages` 在 `BEGIN IMMEDIATE` 内取候选（status queued/retryable、next_attempt_at/lease_until 到期），按同 generation/analysis_version 依赖检查（normalize/classify/embedding 无依赖；relevance/tags←classify；extract←classify+tags；value←classify+tags+extract；skipped+superseded 不算满足），条件 UPDATE `status=running, lease_owner, lease_until, lease_epoch+1, attempt+1`，rowcount!=1 跳过；领取时更新 `analysis_runs` running/heartbeat/attempts。`complete_stage` 先按 `stage_key+status=running+lease_owner+lease_epoch` 条件 UPDATE，rowcount==1 才写 `analysis_stage_results`（result_json+result_hash）及可选 `article_embeddings`，同事务聚合 run；失租返回 `applied=False/lost_lease` 不写结果。结果超 `STAGE_RESULT_MAX_BYTES` 非重试失败 `input_invalid/result_too_large`。结果只存派生 JSON（normalize 只存 hash/长度，不存正文/title/prompt/密钥）。
- **错误分类/退避**：`rate_limit`(429)/`network`/`timeout`/`server_error`(5xx)/`internal` 可重试：`retry_count+1`，`delay=min(MAX, BASE*2^(retry_count-1))*(1±JITTER)`，有 Retry-After 时 `max(delay, min(Retry-After, RETRY_AFTER_MAX))`，==max_attempts 写 failed；`schema_invalid`/`input_invalid`/`auth_config`(401/403)/`invalid_request`/依赖失败不可重试（`retry_count` 不增）；`budget`/`circuit_open`（`LLMBudgetExceeded/LLMCircuitOpen`）为延迟：`budget_deferrals+1`，`retry_count`/`provider_attempts` 不增，保持 retryable，`STAGE_BUDGET_MAX_DEFERRALS>0` 达上限后固定最大间隔不转 failed；`input_missing`/`db_busy`/`shutdown_released` 短退避不耗 retry 额度；其中 `db_busy` 还保持 provider_attempts 不变且不入 failed；`STAGE_CLAIM_MAX_BUSY_RETRIES`（默认 10，0–100）控制 claim 遇 SQLite busy 的重试次数并传入 `claim_stages(busy_retries=...)`；阶段 failed 时同 generation 依赖阶段级联 `failed/dependency_failed`。LLMClient 内部物理重试（retries+1）计入 WP2 `llm_attempts` 与 stage `provider_attempts`；业务函数在 LLMError 后规则降级时，stage 执行器根据 stage state 的 last_status 把 429/超时/网络/5xx/schema/4xx 提升为阶段失败（避免瞬时错误被静默降级）；预算/熔断/ kill switch/无 key/demo 语义与 WP2 对齐：kill switch/无 key 显式规则降级 `degraded=1`、真实 engine（rules/deterministic/local/none）与 fallback_reason，不伪装 llm。`LLMError` 增 `retry_after`；`StageState` 增 last_http_status/retry_after；`record_attempt` 记 retry_after，`note_stage_status` 记无物理 attempt 的信号。全部 7 个阶段（`normalize/embedding` 及 `tags` 的 other 规则短路）都进入 `telemetry.stage_scope` 写 `llm_stage_events`（normalize deterministic/status success、embedding local/status success、other tags fallback_reason=other_rule_fallback）。
- **心跳/reaper/shutdown**：`heartbeat_stages` 续 `lease_until/heartbeat_at` 并刷新 `analysis_runs.heartbeat_at`，失租返回 lost；worker 每次 claim 的**整批**行立即登记 `_active`（含尚未执行的等待行），心跳线程按 `STAGE_HEARTBEAT_SECONDS` 续租全部已领取行（`run_once` 非常驻模式也启动临时心跳线程）；顺序执行等待行前用 `_lease_still_owned` touch+校验 owner/epoch，失租行直接跳过不调用 LLM/embedding，结果仍靠 fencing 丢弃。`reap_expired` 把 `status=running AND (lease_until IS NULL OR lease_until<now)` 置回 retryable（`retry_count+1`，达上限 failed）`error_category=lease_expired`，级联失败依赖、聚合 run；并收敛“无 active 阶段且无终态”的 run：有阶段但全 superseded skipped → `cancelled/error_category=superseded`（不计完成），无阶段孤儿 → `aborted/abandoned`（关联终态 job 则同步 succeeded/failed）；不删结果、不改 succeeded/skipped；启动与周期执行。`ingest._retire_old_stages` 收集受影响旧 `analysis_run_id` 并由 ingest 刷新旧 run；`db.mark_stale_jobs_failed` 在把 stale legacy job 标 failed 时同步关联 `analysis_runs`（failed/legacy_job_failed）。停机 `stop()`：置 stop_event 停止 claim，等待在途阶段完成最多 `STAGE_SHUTDOWN_GRACE_SECONDS`，超时对所有已领取未完成 handle（含等待行）执行 `release_stage_on_shutdown`（retryable/shutdown_released、retry_count 不变），随后停心跳/reaper 线程；异常 kill 后由下一次 worker/reaper 恢复，只续未完成阶段。compose 设 `stop_grace_period: 30s` 配合默认 grace 20s。
- **并发分层与配置校验**：`STAGE_WORKER_CONCURRENCY`（1–64，默认 1）、`LLM_MAX_CONCURRENCY`（1–200，默认 100，`concurrency.get_semaphore` 进程内共享）、`LLM_MODEL_MAX_CONCURRENCY`（0–200，默认 0，key=base_url|model）、`NEWS_SOURCE_MAX_CONCURRENCY`（1–32，默认 2，与 `NEWS_DETAIL_CONCURRENCY` 取小）、`STAGE_CLAIM_MAX_BUSY_RETRIES`（0–100，默认 10）。新 helper `_env_choice/_env_int_valid/_env_float_valid` 非法/越界回退默认并 warning（不再静默 clamp；`LLM_MAX_CONCURRENCY` 从 clamp 改为回退默认）；`normalize_stage_settings()` 校验 heartbeat<lease/2、retry_max>=base、defer_max>=base、grace<=lease。所有新变量默认安全且不提高现有默认并发；docker-compose/.env.example 已同步。
- **jobs API 兼容**：`/v1/jobs` 保留旧字段与 4 状态；`db._enrich_jobs` 批量按 `analysis_run_id IN (...)` 取 run 与阶段聚合（`stage_queue.load_run_progress_many` 一次 IN 查询），消除列表 N+1；追加 `analysis_run_id/run_uid/progress/attempts/retry_after_at/retry_after_seconds/partial/degraded/error_category/heartbeat_at`，移除内部 `progress_json` 原串；旧 job 无 run 返回 null/0/false 且不查阶段表；有 run 时聚合 progress（total/succeeded/running/queued/retryable/failed/skipped/percent/by_stage）与 attempts（max_attempts/max_retry_count/total_retries/provider_attempts/budget_deferrals/by_category）。`STAGE_QUEUE_MODE!=off` 时 `JobManager.submit` 为 job 建关联 `analysis_runs` 行并在 start/success/fail/pause 更新 run 状态/heartbeat/error_category/retry_after_at；旧 `analyze_batch` 执行路径本身不变（旧 job 不拆阶段）。错误输出继续经 `telemetry.sanitize_stored_error` 与统一 envelope。
- **统计**：`telemetry._attach_queue_stats` 保留旧 `queue`，按 `STAGE_QUEUE_STATS_ENABLED`（默认 1）追加 `stage_queue`（mode/counts/pending/by_stage/oldest_queued_wait_seconds/next_retry_at/active_leases/runs），字段不含 article_id/job_id/trace_id/article_ref/正文；旧库缺表时安全降级为 0。
- **测试与门禁**：新增 `tests/test_wp4_stage_queue.py`（42 项：迁移幂等/只读、ingest→worker→投影、复用零调用、并发 claim、lease/heartbeat/fencing、reaper/级联、429/Retry-After/jitter/上限、schema invalid/result too large、budget/circuit 延迟、kill switch、强杀重启续跑、整批 claim 等待行续租/失租跳过/停机全释放、superseded 旧 run 收敛、stale legacy job 同步 run、孤儿 run 收敛、db_busy 不耗额度、阶段遥测全 7 阶段、批量 job 聚合无 N+1、配置校验、per-model/per-source 并发、脱敏、CLI）；全量 `pytest -q` = 689 passed（既有 647 + 新增 42），`ruff check app tests tools`、`mypy`、`python tools/yaml_lint.py` 全通过，见 `docs/implementation-reports/wp4-implementation-report.md` 与 `wp4-fix-report.md`。未做：旧 job 的阶段化执行适配、多主机分布式 lease（单机 SQLite 假设）；阶段/运行/输入表 prune 清理已由 WP10 补上（见末节）。

---

## 20. WP8 数据库与搜索热路径（2026-12-31）

- **索引与只读校验**：`_POST_MIGRATION_SQL` 新增 `idx_analyzed_category_time`、`idx_analyzed_source_time_id`、`idx_analyzed_band_time`、`idx_analyzed_industry_time`（与 `_TIME_EXPR`/`_LIST_ORDERS` 同文，additive、幂等；旧 `idx_analyzed_source_time` 保留不删）。`_REQUIRED_INDEXES` 自动从该 SQL 解析，`_missing_schema` 增查缺失索引；只读库缺索引启动即 `RuntimeError`，可写启动自动补建。`list_analyzed` 在 COUNT 后 `offset>=total` 直接返回空 rows；未改 total+undated 两次 COUNT（无必要证据）。
- **语义检索去 body**：`app/search_semantic.py` 首轮 SQL 不再取 `body/body_norm/title_norm`，cosine 每类 top-k 后按入选 ID 批量取回再 rerank/score；`include_body`/排序/分数与旧实现等价（`tests/test_wp8_insight.py` 含旧实现对照与 trace 断言）。
- **基准与门禁**：`tools/wp8_insight_bench.py`（临时隔离库、WP1 5000 条固定 seed + 确定性假向量、无网络/无真实模型）输出 JSON+Markdown；`EXPLAIN` 四个过滤场景消除 TEMP B-TREE；报告 `docs/implementation-reports/wp8-insight-report.md`。全量 `pytest -q`（清除全部大小写代理变量）= 718 passed，`ruff check app tests tools`、`mypy` 通过。未做：FTS5（未达触发阈值，默认不引入）、query embedding 缓存（WP7）、profile 缓存（待 HTTP 证据）。

---

## 21. WP7 阶段缓存、输入规范化/预算、近重复提示与 embedding 复用（2026-12-31）

- **持久阶段缓存**：`app/stage_cache.py`；additive 表 `stage_cache`（键=sha256(content_hash/hash_version/stage/stage_version/schema_version/prompt_version/model_version/config_hash)，存 schema 校验通过的 result_json/result_hash/engine/model/degraded/fallback/meta，不存 prompt/正文/密钥）、`stage_cache_articles`（文章关联，用于撤销/隐私/级联）、`stage_cache_events`（hit/miss/store/evict/expired/corrupt/invalidate/schema_invalid/fallback 指标，无 query/正文/密钥）。默认 `STAGE_CACHE_ENABLED=1`，TTL `STAGE_CACHE_TTL_SECONDS=604800`，容量 `STAGE_CACHE_MAX_ENTRIES=10000`/`STAGE_CACHE_MAX_BYTES=67108864`，LRU 淘汰；损坏/过期/写入失败一律回退正常执行。WP4 `StageWorkerPool` 命中缓存直接返回结果（engine=cache，provider 调用 0），miss 执行后由 `stage_queue.complete_stage` 与阶段结果同事务写入；`prune_old_data` 级联清理关联/独占缓存与提示；`stage_cache.delete_article_cache`/`purge_stage_cache` 支持按文章撤销与隐私删除。
- **输入规范化/预算**：`app/input_budget.py` 确定性 `normalize_html`/`normalize_plain_text`（去 nav/header/footer/script/style/重复 footer/版权分享行，保留标题与正文段落；不改写已存 `content`/`raw_content`/`body_html`；`STAGE_INPUT_NORMALIZE_MODE=off` 默认，可选 `text|html|auto`）；`stage_char_limit`/`stage_token_limit`/`stage_budget` 默认继承现有 `TAG/RELEVANCE/EXTRACT/VALUE_BODY_CHARS`、`EMBED_MAX_CHARS`，`STAGE_BUDGET_{TAG,RELEVANCE,EXTRACT,VALUE,EMBEDDING}_{CHARS,TOKENS}` 仅在显式配置时覆盖；`STAGE_INPUT_BUDGET_MODE=legacy` 默认保守并完全复现旧 `body[:limit]`；显式设 `segmented` 后短文本保持逐字节旧行为，超预算按 `[段i/N 原文start-end]` 分段选摘（首尾段+关键词段落，可回溯 span，`as_meta` 不含正文），`legacy` 复现旧 `body[:limit]`。已接入 tagging/classify、relevance、extraction/FieldRouter、valuation、embedding 预算与 WP4 阶段执行器；实际有效上限不因新默认值缩小。
- **近重复提示**：`app/similarity.py` 严格 hash 复用 `analysis_contract`（与 WP3/WP4 一致）；`simhash64`/`minhash` 只写 `near_duplicate_hints` 指标与报表，`scan_near_duplicates`/`detect_for_article` 从不修改/合并/删除 `analyzed_articles`；阈值 `NEAR_DUPLICATE_SIMHASH_THRESHOLD=8`。
- **embedding 复用**：`article_embeddings` additive 增 `content_hash/hash_version/preprocess_version`；`db.embedding_source_signature`/`embedding_reusable`/`missing_embedding_ids`/`save_embedding`、`backfill_embeddings` 与 WP4 `_stage_embedding` 按内容签名+模型+`EMBEDDING_PREPROCESS_VERSION` 复用，未变时模型调用 0；旧行空签名+text_hash 匹配兼容。`app/query_cache.py` 进程内 per-runtime 短 TTL(默认 300s)/容量(默认 256)+LRU query embedding 缓存：键含模型/embed_model/预处理版本/规范化 query hash，`get_or_compute` 单飞并发同 query 只计算一次，失败不缓存可重试，损坏条目重算；`search_semantic` 接入但保持结果顺序/字段等价（结果字段未增）。WP6 起语义候选改为流式分块 + NumPy 批量矩阵乘 + 每类 top-K 堆：无筛选走「覆盖索引取 (article_id, category) + 向量表取向量」双扫描（同一显式只读事务快照），有筛选走 CROSS JOIN 让过滤索引先行；入选后才批量取完整元数据/正文；NumPy 不可用时模块内纯 Python 余弦回退（pyproject 仍声明 numpy 必需，API 进程无 numpy 不在正式支持范围）。
- **观测/配置/迁移**：`tools/wp7_cache_report.py`（`collect_cache_report`/`render_table`/`render_markdown`/CLI，默认只读连接；可选 `--near-duplicate-scan`）报告命中率、命中延迟 P50/P95、条数/字节/DB 空间、失效原因与 embedding 签名覆盖；`telemetry.collect_llm_stats` 追加 `stage_cache`（保留全部旧字段）。`.env.example`/`docker-compose.yml` 已同步全部 WP7 变量。迁移全部 additive：`_TABLE_ADDED_COLUMNS` 补 `article_embeddings` 三列，新表/索引由 `SCHEMA_SQL`/`_POST_MIGRATION_SQL` 幂等创建；只读库缺新表/列快速失败，可写旧库自动升级。
- **验证**：新增 `tests/test_wp7_cache.py`、`test_wp7_input_budget.py`、`test_wp7_embeddings.py`、`tests/tools/test_wp7_cache_report.py`（覆盖命中零 provider 调用、prompt/model/schema/config/content 失效、TTL/容量/损坏/写失败回退、按文章撤销/隐私/prune 级联、长文分段/HTML 噪声/边界、近重复不合并、embedding 复用与 query single-flight、报表）；结果见 `docs/implementation-reports/wp7-report.md`。
- **审查修复（task-50 / wp7-fix-report.md）**：M1 默认 legacy 下 `pipeline`/`stage_executors` 不再预截断 extraction body，规则/本地抽取看到完整正文，仅 LLM prompt 内部按 `EXTRACT_BODY_CHARS` 截断；显式 `segmented`/预算覆盖才预裁剪并保留首尾关键段（`body_for_extract`）。M2 `effective_embed_chars` 统一走 `stage_budget('embedding')['effective_chars']`（token 上限真正作用于 runtime/回填/版本/缺失判断）。M3 `STAGE_INPUT_NORMALIZE_MODE` 独立于预算模式，legacy 下也先规范化，`off` 默认逐字节旧行为。M4 只缓存主引擎非降级结果（LLM 阶段须 `engine=llm,degraded=0`；normalize 例外），规则/降级兜底不缓存，旧降级缓存命中会被删除并回退执行，provider 恢复后重新调用 LLM；缓存命中 engine=cache/cache_hit=1/degraded=0。TTL=0 统一表示禁用缓存（stage/query 均不落库，不再永不过期）；query 缓存键规范化但实际 embedding 输入保持原始 query（开/关/全角空白顺序一致）；similarity 修正 `detect_for_article` 内容 hash/exact_match、空正文不配对、`list_title` 回退，配置已接入 `analyze_batch`/WP4 投影；`prune_stage_cache` 接入 prune 与 worker 维护（事件表按保留期清理）；namespace 入缓存键且 namespace purge 不遗留悬挂关联；报表 `reuse_ready/stale` 按实际签名复核、只读 URI 用 `as_uri` 转义、dry-run 共享缓存计数修正。

---

## 22. WP10 安全、隐私、保留期与权限边界（2026-12-31）

- **保留期（M1）**：`prune_old_data` / `prune.py` 新增清理 `analysis_article_inputs`（完整正文/标题/URL 快照，按保留期且保护当前投影与活跃阶段引用）、`analysis_stage_runs`/`analysis_stage_results`/`analysis_runs`/`ingest_events`（仅终态超期；`queued`/`running`/`retryable` 阶段、被活跃 job 引用的 run、当前投影 generation 永不删）、`operation_logs`（超期硬删）与 `sessions`（过期/撤销即删）；dry-run 计数与真删同源，新增表同时列入 `prune.py::_DRY_RUN_TABLES`。news 侧 `article_outbox`/`crawl_runs`/`archive_trash` 仍保留现状（游标可重放与审计/取证需要，见 wp10-fix-report.md 评估）。
- **脱敏（M2/S1）**：`telemetry.redact_text` 先脱 `Authorization`/`Proxy-Authorization` 头与 `Bearer/Basic` token，再按键值对脱敏；键值支持双/单引号包裹的含空格值、`authorization`/`cookie` 等键与 `sk-` 独立 key。crawler `analysis_contract.sanitize_error_summary` 同步支持引号含空格值、独立 `sk-` key，且保持原有 URL/header/多行行为。
- **权限（M3）**：`main.py` 认证中间件对任何 `Authorization: Bearer`（服务 key 写法除外）只接受有效用户会话，无效/过期 Bearer 直接 401，不回落 `X-API-Key`/匿名；`X-API-Key` 仅精确匹配服务 key 才是 `auth_kind=api_key`（恒定时间比较）；`_require_admin/_require_operator/_require_service` 继续按 principal 判定。insight-web Nginx map 仅当既无 `Authorization` 也无 `X-API-Key` 时才回落 `INSIGHT_API_KEY`，compose 改用默认空的 `WEB_INSIGHT_API_KEY`，请求带 Authorization 时不再被补服务 key；模板测试同步。
- **jobs 鉴权（M4）**：`GET /v1/jobs`、`GET /v1/jobs/{job_id}` 增加 `_require_operator`（管理员/有效服务 key；普通登录用户 403；无鉴权本地模式保持开放），`POST /v1/jobs` 与 `resume` 已有同等限制。
- **资源上限（S2/S3）**：新增全局请求体上限中间件（8MiB，Content-Length 与流式计数双检查，超限 413，未认证 `/v1/auth/login` 同样适用）；`/v1/health/details` 的 24h 遥测聚合加 30 秒进程内缓存，匿名 `/health` 只做轻量存活探测不触发聚合。
- **WP10 insight 安全/隐私/保留修复（2027-01-01）**：422 校验 details 白名单 `loc/type/msg` + 敏感字段名遮蔽（`<redacted>`）+ msg 清洗；`/v1/*` 统一 `Cache-Control: no-store`；匿名 `/health` 仅最小字段、详细 `llm_metrics/embedding/stage_runtime` 移至需管理员/服务 key 的 `/v1/health/details`；prune/dry-run 覆盖 `stage_worker_heartbeats`（保护活跃/新鲜）、`ingest_article_seq_state`（窗口 `max(RETENTION_DAYS, INGEST_SEQ_STATE_RETENTION_DAYS)`，保护保留事件/活跃阶段/当前投影）、沉默用户 `user_search_history` 全局 180d、`extraction_shadow` 文件、`idempotency_keys` 保持；`INSIGHT_TRUSTED_PROXY_IPS` 默认空不信任转发头，仅可信代理解析 XFF/X-Real-IP 用于限速与审计；高风险管理日志改用 `article_ref` 伪名与安全异常摘要；测试见 `tests/test_wp10_security.py` 与 `tests/test_wp10_insight_fix.py`，报告见 `E:/news/docs/implementation-reports/wp10-insight-fix-report.md`。
- **HTML 清洗（S4）**：insight `html_sanitize._safe_url` 拒绝含 `<0x20`/`0x7f` 控制字符的 URL 属性（与 news 侧一致）。
- **模型供应链（S6，2027-01-01 WP10 加固）**：仓库根 `MODEL_MANIFEST.json`（schema `insight-model-manifest-1`）固化两个模型的 revision、逐文件 size+sha256、来源 URL、license（fastembed 0.10.0 元数据 + HF model API 均记 MIT，证据文本写入清单；py-rust-stemmers 等依赖许可见 `docs/supply-chain/insight-licenses.md`）。Dockerfile 在下载模型前把清单复制到 `/app/models/MODEL_MANIFEST.json`，`download-models` 不覆盖完整清单并逐文件校验，随后 `python -m app verify-models` 再校验一次，失败即构建失败。运行期 `LocalModelRuntime.load()` 若发现清单（默认 `<LOCAL_MODEL_CACHE>/MODEL_MANIFEST.json`，可配 `MODEL_MANIFEST_PATH`）或 `LOCAL_*_SHA256`/`LOCAL_*_REVISION`，先逐文件校验 size+sha256、model_name 与 revision，任何不匹配/缺文件/损坏清单/路径逃逸都 fail-closed（不构造 fastembed，`available=False`，语义检索回退关键词；无清单且无哈希配置的测试 mock/legacy 缓存保持旧行为）。缓存目录内新增 `MODEL_DOWNLOAD_META.json`（无完整清单时的下载元数据，不占用 `MODEL_MANIFEST.json`）。测试：`tests/test_model_integrity.py`（含篡改权重、缺文件、路径逃逸、名称/revision/hash 不匹配、损坏清单、legacy 兼容、download_models 校验、清单与 WP6 审计哈希对账）。`download-models` 仍不联网传 revision 给 fastembed，revision 漂移由清单路径+文件哈希 fail-closed 拦截。
- **验证**：`tests/test_wp10_security.py` 原 9 个 xfail 全部去标记真实通过并补 active/projection 保留、错误 key/无效 Bearer、普通用户/管理员/服务 key、health 缓存回归；news `regression/test_wp10_security.py` 去 expectedFailure 并补引号/`sk-` 回归。结果见 `docs/implementation-reports/wp10-fix-report.md`。

---

## 23. WP6 分阶段引擎路由、shadow 与离线评估（2026-12-31）

- **模块**：`app/stage_routing.py`（阶段路由、确定性 canary 分桶、规则版本常量、engine metadata 构造）、`app/shadow_results.py`（`analysis_shadow_results` 脱敏摘要构建/最佳努力写入）、`tools/eval_stage_strategies.py`（离线评估 CLI/库）。
- **开关（默认全 legacy）**：`CLASSIFY/RELEVANCE/TAGS/VALUE_ENGINE_MODE=legacy|shadow|rules`；非法值 `_env_choice` 告警并回退 legacy；`rules` 仅在显式配置时作为主引擎（关闭对应 LLM 调用），`shadow` 主路径（管道/WP4 阶段执行器/backfill）保持旧结果并附加规则候选。canary：统一 `STAGE_ENGINE_CANARY_SOURCES/PERCENT` 与阶段级 `{STAGE}_CANARY_SOURCES/PERCENT`；来源逗号列表，百分比 0-100，按 `sha256("wp6:"+stage+":"+article_id)` 前 8 位十六进制 % 10000 / 100 确定性分桶；阶段级非空覆盖统一配置；百分比非法/越界告警并回退 0（不选中）；已配置但无有效来源项时返回 fail-closed 哨兵（`invalid_canary_sources`，不会空白名单放大到全部来源），阶段级非法名单不回落全局；改回 legacy 即即时回滚。分类开关同时管 category/industry 两维，engine/rule_version 分维记录（category-rules-v1 vs industry-rules-v1，缺维不借用另一维）。
- **规则/值语义**：`rules` 模式调用现有 `category_with_rules`/`industry_with_rules`/`_rule_score`/`tag_with_rules`/valuation `_rule_score`；`other`/空/未知分类价值分保持 `deterministic` + `other_cap_short_circuit` 短路，不额外调 LLM、不重复规则。原 API/字段/响应不变。
- **版本/回退记录**：`analyzed_articles.engine_metadata_json`（additive 列）保存各阶段 engine/model_version/rule_version/prompt_version/confidence/fallback_reason/mode/canary_applied；WP4 `analysis_stage_runs` additive `rule_version`/`confidence`，`StageExecutionResult.extra` 承载，`complete_stage` 事务内写入，`ingest.project_generation` 重建 metadata 并随 `save_analysis(engine_metadata=...)` 落库。旧 `*_engine` 列与 API 输出保持原样。
- **shadow 表**：`analysis_shadow_results`（created_at/namespace/article_ref 去标识化伪名/source/stage/dimension/mode/baseline_engine/baseline_version/baseline_prompt_version/baseline_confidence/baseline_label/baseline_value_json/candidate_engine/candidate_version/candidate_confidence/candidate_label/candidate_value_json/agree/fallback_reason），仅标签/分数/版本，不含正文/标题/URL/prompt/evidence；`article_ref` 默认 128-bit（32 hex）SHA-256 截断哈希伪名（已知 article_id 可确认），配置 `ANALYSIS_SHADOW_REF_KEY` 后为 HMAC-SHA256 带密钥伪名。管道主线程在 save_analysis 后写、WP4 `complete_stage` 写、三个 backfill 写；WP7 缓存命中时用缓存正式结果 + 规则候选重建 shadow 行（每篇均有，同内容第二篇不缺行；`stage_config_hash` 纳入阶段路由模式，rules 不复用 llm 缓存），`cached_stage_extra` 同时恢复底层 engine/model/prompt/rule_version/confidence/fallback 并标 `cache_hit=true`；`insert_shadow_rows` 用嵌套 SAVEPOINT 并吞掉异常，调用方亦兜底；保留期 `ANALYSIS_SHADOW_RETENTION_DAYS`（7-3650）由 `prune_old_data(shadow_retention_days=...)` 清理并计入 dry-run（`prune.py` 包装器 dry-run 与真删同口径，含 7–90 天窗口），`RETENTION_DAYS<=0` 保留文章时仍独立按 shadow 保留期清理，`prune.py::_DRY_RUN_TABLES` 已同步；未写 shadow 时不产生行。
- **重分析/版本语义**：正式投影 latest 替换更新；`article_value_scores` 按 `(article_id, score_version)` 保留旧版本（同版本覆盖，不同版本保留），`get_value_score(score_version=...)` 可查旧版本，物化列与 API 读最新；阶段开关回滚 legacy 后新分析写回 llm 引擎。三个 backfill 在写正式列/价值分时调用 `db.merge_engine_metadata` 同步合并对应阶段/维度 metadata（rules 回填后不再残留 llm/空元数据；classify 仅合并 industry 维并保留 category）。shadow 行追加保留直至保留期清理。
- **离线评估**：`python tools/eval_stage_strategies.py` 读取 WP1 gold-1 JSONL（默认冻结 test，`--split all`/`--include-unfrozen` 仅诊断且阻断 acceptance）；输入 `--baseline-pred NAME=PATH`（`--baseline-name` 默认 llm）与可重复 `--candidate-pred NAME=PATH`/`--pred PATH`；预测键支持 record_id 或 article_hash（自动映射并统计 `prediction_key_map`）；输出 category/industry accuracy/宏微 P/R/F1/混淆矩阵、relevance MAE（缺失按 100 惩罚，单列 `mae_non_null`/`coverage`/`missing`）/Spearman/Kendall/NDCG@k/MRR@k、tags micro P/R/F1/macro/exact、value band accuracy/band ordinal MAE/Spearman（`--value-targets` 提供数值目标时输出 value_score MAE/Spearman）；切片 category/source/length/date（`--slice-map` 月份）/html_quality/content_quality/industry；全部阶段指标与切片默认带 bootstrap 95% percentile CI（slice 默认取 min(bootstrap,200)，可 `--slice-bootstrap` 指定；Kendall CI 最多 200 resamples）；缺失策略写入 `missing_policy`：分类/value band 缺失→`<null>` 类，tags 缺失→`<missing>` 错误哨兵降低 micro/macro/exact（不允许空集满分），relevance 缺失 MAE 按 100 惩罚且不参与排名，value_score 缺失从数值对排除并给 coverage；`provenance` 记录 baseline 版本/提示词/温度、输入文件 SHA-256 与 gold snapshot hash；`acceptance_eligible/final_report_eligible` 需同时满足冻结 test ≥500 篇、≥50 来源、每来源 ≥10、每个 stratum 值 ≥10 **且 baseline/候选所有阶段预测覆盖完整**（否则 `prediction_*_incomplete` blockers）。整体/切片/对比均脱敏；合成自测强制 false；真实业务阈值/观察周期/在线 canary 仍阻塞，见 `docs/implementation-reports/wp6-report.md` 与 `wp6-fix-report.md`。
- **验证**：`tests/test_wp6_routing.py`（20 项）、`tests/tools/test_eval_stage_strategies.py`（9 项）；compose/.env.example 已透传全部 WP6 变量（含可选 `ANALYSIS_SHADOW_REF_KEY`）。

---

## 24. WP2 接收端：payload v2 / outbox_seq 状态机、capabilities 与 readiness（2026-12-31）

- **模块**：`app/ingest.py`（payload_version 1/2 校验、`outbox_seq` 必填校验、`ingest_article_seq_state` 水位状态机、`conflict` 状态与原因码、`source_seq` 持久化、`effective_max_body_bytes`）、`app/readiness.py`（capabilities 与只读 readiness 聚合，不初始化/迁移 DB、不启动 worker）、`app/db.py`（additive schema/索引/幂等回填）、`app/settings.py`（`INSIGHT_MAX_BODY_BYTES`、`STAGE_WORKER_STALE_SECONDS`、`READINESS_*`）、`app/main.py`（`GET /v1/ingest/capabilities`、`GET /v1/ingest/readiness`、body limit 共用口径）。
- **DB（additive，不改 `PRAGMA user_version` 检索归一语义）**：`ingest_events.source_seq INTEGER`（旧行 NULL，通过 `_TABLE_ADDED_COLUMNS` 对旧库幂等 ADD COLUMN）；新表 `ingest_article_seq_state(namespace, article_id, max_accepted_seq, max_seq_event_id, max_seq_content_hash, max_seq_hash_version, updated_at)` 主键 `(namespace, article_id)`；新表 `stage_worker_heartbeats`（契约 §6.5 最小 DDL：worker_id/mode/started_at/heartbeat_at/stopped_at/pid/hostname，WP3 后续写入，readiness 只读）；索引 `idx_ingest_events_source_seq`（部分索引 WHERE source_seq IS NOT NULL）、`idx_stage_worker_heartbeats_active`、`idx_stage_runs_status_finished`。`init_db` 仅在发现带 source_seq 的 accepted/duplicate 行且对应水位缺失时幂等回填水位（正常旧库探测即早退；只读完整库不写）。`_missing_schema` 自动覆盖新表/列/索引。
- **事件契约**：`payload_version=1` 保持旧行为（`seq` 别名继续宽松解析、同秒 hash tie-break 不变，不创建/修改水位）；`payload_version=2` 必须有非 bool 正整数 `outbox_seq`（1..SQLite INTEGER 上限；同时出现 `seq` 必须相等；v2 缺/非法/冲突 → 逐条 rejected `invalid_outbox_seq`，不落 `ingest_events`、不推送水位）。v2 排序只按 `(namespace, article_id)` 水位：`seq<max` → `superseded/superseded_by_higher_outbox_seq`；`seq==max` 同 `content_hash/hash_version` → `duplicate/duplicate_seq_generation`（不建新 stage，`analysis_run_id` 取当前代际）；`seq==max` 不同内容 → `conflict/outbox_seq_content_conflict`（不覆盖输入/投影/阶段/水位，仍写 conflict 事件行）；`seq>max` 走现有代际接收逻辑并推进水位。`event_id` 重放：负载一致返回既有结果（`replayed+1`，不建 stage/不改 received_at）；内容或 v2 seq 不一致 → `conflict/event_id_payload_conflict`（保留既有行）。滚动升级引导：无水位但已有 legacy accepted/duplicate 事件时，v2 更旧时间戳 → `superseded_by_newer_legacy_event` 且不建水位；同时间同内容 → `duplicate` 并建水位；否则按新代际建水位。已有 v2 水位时 v1 旧事件：更旧 → superseded；同秒同内容 → duplicate；同秒不同内容 → `superseded_by_outbox_seq`；更新时间戳可 legacy 接收但不改写水位。对 v1 的 superseded 原因新增 `superseded_by_outbox_seq`，其余保持 `superseded_by_newer_generation`。响应 results 对 v2 事件追加 `outbox_seq`，summary.counts 新增 `conflict`（默认 0）。
- **API**：`GET /v1/ingest/capabilities` 与 `GET /v1/ingest/readiness` 均走 `_require_service`（服务 API key；本地无鉴权模式开放；普通用户会话 403）。readiness 在单个只读连接/事务快照内聚合 6 项检查（ingest/db、stage_worker heartbeat、queue 积压与窗口消费、projection pending/最近进展、failures 窗口阈值、legacy_handoff 活跃 job），返回契约 §6.2 全字段；未就绪 503 统一信封 `code=50301` 且保留 `data` 供排障；DB 读失败返回 503 `reasons=["db_unavailable"]` 且所有 checks.ok=false（不 500）。读 DB 使用 `mode=ro` URI，不建文件、不迁移、不写库。响应只含数字/时间/布尔/枚举码，不含 URL/密钥/正文/路径。
- **413/体积**：`INSIGHT_MAX_BODY_BYTES`（65536..33554432，默认 8388608）统一用于 ASGI body limit 中间件、ingest 路由 Content-Length 快拒与流式计数、capabilities/readiness 的 `max_body_bytes`；`ingest.MAX_BODY_BYTES` 常量仍可被测试 monkeypatch（生效优先级：monkeypatch 常量 > settings）。超限统一 HTTP 413 `{"code":41301,"msg":"请求体过大","data":null}`；恰好等于上限不拒；非法 JSON 仍 422。
- **配置（compose/.env.example 已透传）**：`INSIGHT_MAX_BODY_BYTES=8388608`、`STAGE_WORKER_STALE_SECONDS=60`（`normalize_stage_settings` 保证 ≥2×`STAGE_HEARTBEAT_SECONDS`）、`READINESS_QUEUE_MAX_OLDEST_SECONDS=300`、`READINESS_QUEUE_STALL_SECONDS=120`、`READINESS_PROJECTION_STALL_SECONDS=180`、`READINESS_FAILED_STAGES_WINDOW_SECONDS=300`、`READINESS_MAX_FAILED_STAGES=10`、`READINESS_MAX_ACTIVE_LEGACY_JOBS=0`。
- **WP3 依赖边界**：本包只建 `stage_worker_heartbeats` 最小 DDL 与 readiness 只读查询，未在 `stage_worker.py` 写心跳；在 WP3 实现 worker 启动/周期/停止写心跳前，readiness 对 `STAGE_QUEUE_MODE=worker` 会按契约返回 `worker_heartbeat_missing`（fail-closed，不乐观放行）。投影待处理以现有 accepted/duplicate 代际 + 必需 6 阶段终态 + analyzed_articles 匹配状态计算，未新增业务表。
- **测试**：新增 `tests/test_wp2_seq.py`（T-SEQ-01..13、T-413-10、旧库 additive 迁移/水位回填）与 `tests/test_wp2_readiness.py`（T-RDY-01..09、body limit 配置生效、stale 阈值校验）；全部用临时 DB/TestClient/手工心跳与队列行，不启动生产 worker、不触生产。既有 `test_wp3_ingest.py`/`test_wp3_migration.py`/`test_wp10_security.py` 兼容。实现报告见 `E:\news\docs\implementation-reports\wp2-insight-implementation-report.md`。
- **独立审查整改（M1/S1-S6）**：`ingest_batch` 在 `ensure_stages` 落入事件/推进水位后，若当前代际必需 6 阶段已全部终态且 `analyzed_articles` 未满足当前 hash/version/state，则同事务执行 `project_generation(commit=False)`（覆盖 A→B→A 复用终态阶段、v1 更新时间戳回退与 reconcile 重投自愈；不新建 queued stage、不重复计费）；复用/复活/未完成阶段的 `analysis_run_id` 归属到当前 run。`event_id` 查重短路前先完整执行 `_validate_event`（hash/input_parts/source/namespace/outbox_seq 校验失败仍逐条 rejected；校验通过后负载不一致才返回 `event_id_payload_conflict`，并补 namespace 比较）。v1 携带 `outbox_seq`/`seq` 时只用于旧 tie-break（保留在 result_summary），`ingest_events.source_seq` 列写 NULL 并进入 legacy 滚动升级引导。readiness 投影聚合改为 SQL 聚合（`json_extract` 关联 accepted/duplicate 代际，SQLite 无 JSON1 时回退小范围查询；新增 `idx_ingest_events_status_generation`、`idx_analyzed_analyzed_at`）；文档明确 mode=ro 不改主库、WAL 库可能创建/访问 `-shm/-wal` sidecar 且要求 DB 目录可写。新增 A→B→A（v1/v2/多次往复/reconcile 自愈）、并发水位/同 seq 冲突、重放非法负载、阶段 run 归属、v1+seq 引导、WAL 主库哈希/sidecar、缺表/损坏/空库/垃圾心跳、投影规模基线回归测试。

---

## 25. I1 单库单 namespace 绑定（2027-01-02）

- **决策**：本库采用单库单 namespace（本地单实例，保持 article_id/API 兼容）；不再支持同库服务多个 namespace。多租户复合主键不在本次修复范围。
- **模块与持久绑定**：`app/namespace_guard.py` 提供 `NamespaceBindingError`（稳定 `reason`）、`ensure_namespace_binding(conn, namespace)`、`assert_bound_namespace(conn, namespace)` 与仅输出 namespace 个数/冲突类型的脱敏 `namespace_binding_diagnostics()`；`db.SCHEMA_SQL` 新增 `analysis_store_identity(singleton INTEGER PRIMARY KEY CHECK(singleton=1), namespace TEXT NOT NULL, created_at TEXT NOT NULL)`。`PRAGMA user_version` 继续仅用于搜索归一化，不挪作业务迁移版本。
- **首次绑定与冲突**：`ensure_namespace_binding` 已绑定且一致时只读返回、不写 DDL/DML；首次绑定时读取有效历史（`ingest_events` 排除 `rejected`、水位、`analysis_article_inputs`、`analysis_stage_runs`、`analysis_runs`、`runs`），唯一值且与配置一致才绑定；无有效历史（空库/仅 legacy 行）按当前实例 `NEWS_NAMESPACE` 首次绑定并记录说明；多值或冲突不猜归属、不删数据，抛出 `namespace_binding_conflict`。无外层事务用 `BEGIN IMMEDIATE`，有外层事务用 savepoint，guard 不 commit/rollback 调用者事务；多进程竞争最多一个 namespace 成功。
- **写入口保护**：`ingest_batch` 在事件/水位/stage/run 写入前校验显式 namespace 与库绑定，不匹配抛 `IngestRequestError(reason='namespace_binding_conflict')`（HTTP 409 + 统一信封映射，不记录正文、不裸 500）；`project_generation` 只读断言绑定；worker 构造绑定、claim/complete/fail 校验、recovery/reaper 扫描与 `_project_completed` 均带 `WHERE namespace=?`；reconcile CLI 的 apply/补偿写入口与 dry-run 绑定校验；`save_analysis`（新增可选 `namespace`，缺省用配置）、`merge_engine_metadata`、checklist/notification、`set_body`/`set_industry`/`set_relevance`/`save_value_score`/`set_body_html`/embedding 写入口、`record_run_*`、`create_analysis_job/run`、非 dry-run `prune_old_data` 均使用库内持久绑定校验。
- **只读与 readiness**：已绑定只读完整库的 `init_db` 只读校验、GET/search 可读且不补写；未绑定旧只读库（缺 identity 表或无绑定行）启动不整体打死只读服务，但 readiness 返回 `503` 且 `reasons` 含 `namespace_binding_missing`（冲突为 `namespace_binding_conflict`），`checks.ingest.namespace_binding` 标明 state/count/conflict_type，写入口 fail-closed（迁移需在可写副本执行）。
- **测试**：`tests/test_namespace_guard.py` 覆盖首次绑定幂等、其他 namespace 入站前拒绝、直接投影拒绝、两连接竞争、rejected audit 不污染、混合有效历史只报告不变更、外层事务语义、只读已绑定可读、worker 恢复按 namespace 隔离、重启换 namespace 失败关闭；并更新 `test_wp2_seq.py` 两处依赖旧多 namespace 同库写入的断言为新单 namespace 契约。
