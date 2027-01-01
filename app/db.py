"""Dedicated SQLite store for analysis results.

Deliberately a separate file from the crawler's news.db: two processes writing
one SQLite database is the classic way to manufacture `database is locked`
errors, and the crawler already pins itself to a single writer. Linkage back to
the crawler is by `article_id` (the upstream `id` field).
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
import math
import re
import sqlite3
import uuid
from collections.abc import Iterable, Sequence
from contextlib import closing
from pathlib import Path
from typing import Any

from app import analysis_contract, html_sanitize, namespace_guard, telemetry
from app import search as search_mod
from app.lockfile import job_lease_lock
from app.tagging import TagDef

LOG = logging.getLogger("news_insight.db")

# SQL 侧的归一不能靠 SQL 自己拼：SQLite 的 lower() 只折 ASCII，把 "Ärger" 折完还是
# "Ärger"，而 Python 的 casefold() 会折成 "ärger" —— 两层判断一旦用不同实现，
# 预筛就会把打分阶段本可命中的行丢掉（用户看到 200 + 空结果，不报错）。
# 所以直接把 search._norm 注册成 SQL 函数，两边跑同一份代码，物理上不可能分叉。
# 代价是每行每列一次 Python 回调：1000 行 × 6000 字正文全表扫描实测 0.34s vs
# 纯 SQL 0.25s，而候选集上限只有 2000 行，这个量级可以接受。
_NORM_FUNC = "py_norm"

# 检索候选集上限：泛词会把整库都捞进来，用它兜住最坏情况下 Python 侧的内存占用。
_CANDIDATE_LIMIT = 2000

# search.WS_CHARS 的内容变了会改变 _norm 的结果；已持久化的 title_norm /
# body_norm 是旧算法的副本。用 PRAGMA user_version 记版本，升级时一次性清空
# 让 _backfill_norms 重算，否则新增空白字符对存量行不生效、检索会漏。
_NORM_VERSION = 2


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS analyzed_articles (
    article_id      TEXT PRIMARY KEY,
    source          TEXT NOT NULL,
    url             TEXT NOT NULL,
    title           TEXT NOT NULL,
    published_at    TEXT,
    published_at_utc TEXT,
    content_length  INTEGER NOT NULL DEFAULT 0,
    body            TEXT,               -- 正文纯文本；关键词检索用。NULL = 落库时上游未提供（历史行），不改写为空串
    body_html       TEXT,               -- 清洗后的正文 HTML；只有详情接口返回，列表不返回
    title_norm      TEXT,               -- search._norm(title) 的持久化副本，检索预筛避免逐行归一标题
    body_norm       TEXT,               -- search._norm(body) 的持久化副本；NULL = 正文缺失或尚未回填
    category        TEXT,               -- 一级分类（单选），categories.json 的 id；NULL = 分类功能上线前分析的历史行
    category_confidence REAL,
    category_engine TEXT,               -- llm / rules / none
    industry        TEXT,               -- 行业领域（单选），industries.json 的 id；NULL = 行业功能上线前分析的历史行
    industry_confidence REAL,
    industry_engine TEXT,               -- llm / rules / none
    relevance_score REAL,               -- 文章级语义相关性 v1（0-1）；旧口径，保留用于回滚/推荐
    relevance_engine TEXT,              -- llm / rules
    relevance_reason TEXT,              -- 评分依据（LLM 摘要或规则命中说明）
    value_score REAL,                   -- 文章价值分 v2（0-1），无用户行为；NULL = 尚未评分
    value_band TEXT,                    -- 高/中/低档位（high/medium/low），由服务端校准阈值计算
    category_fit REAL,                  -- 文章与所属分类的贴合度 0-1
    value_engine TEXT,                  -- llm / rules / deterministic（other 短路，不重试）
    value_reason TEXT,                  -- 价值分理由
    value_score_version TEXT,           -- 当前物化到本行的评分版本（如 value-v2）
    tag_engine      TEXT,
    extract_engine  TEXT,
    analyzed_at     TEXT NOT NULL,
    content_hash     TEXT,              -- WP3: 当前投影对应的分析输入 hash（sha256:...）
    hash_version     TEXT,              -- WP3: news-analysis-input-v1
    analysis_version TEXT,              -- WP3: 流水线版本集合
    input_parts_json TEXT,              -- WP3: 当前投影的输入分组 hash（无正文）
    source_updated_at TEXT,             -- WP3: 上游文章 updated_at 快照
    source_run_id    TEXT,              -- WP3: 上游 run_id（可空）
    ingested_at      TEXT,              -- WP3: 该版本进入 insight 的 UTC 时间
    analysis_state   TEXT NOT NULL DEFAULT 'legacy', -- legacy|pending|refreshing|complete|degraded
    engine_metadata_json TEXT             -- WP6: per-stage engine/model/rule/confidence/fallback metadata (no text/secrets)
);

CREATE TABLE IF NOT EXISTS article_tags (
    article_id  TEXT NOT NULL,
    tag         TEXT NOT NULL,
    confidence  REAL NOT NULL,
    evidence    TEXT,
    engine      TEXT NOT NULL,
    PRIMARY KEY (article_id, tag)
);

CREATE TABLE IF NOT EXISTS extractions (
    article_id  TEXT NOT NULL,
    schema_id   TEXT NOT NULL,
    field       TEXT NOT NULL,
    value_json  TEXT NOT NULL,
    raw_text    TEXT,
    confidence  REAL NOT NULL,
    verified    INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (article_id, schema_id, field)
);

CREATE TABLE IF NOT EXISTS runs (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at  TEXT NOT NULL,
    finished_at TEXT,
    mode        TEXT NOT NULL,
    scanned     INTEGER NOT NULL DEFAULT 0,
    analyzed    INTEGER NOT NULL DEFAULT 0,
    skipped     INTEGER NOT NULL DEFAULT 0,
    errors      INTEGER NOT NULL DEFAULT 0,
    detail      TEXT,
    run_key     TEXT,
    trigger     TEXT,
    namespace   TEXT,
    analysis_version TEXT,
    cursor_from TEXT,
    cursor_to   TEXT,
    heartbeat_at TEXT,
    error_category TEXT
);

-- 清单是抽取结果的派生视图：单独成表，重新生成不会碰事实表。
CREATE TABLE IF NOT EXISTS article_checklists (
    article_id   TEXT PRIMARY KEY,
    engine       TEXT NOT NULL,
    items_json   TEXT NOT NULL,
    generated_at TEXT NOT NULL
);

-- 站内消息提醒：目前只承载「新分析出项目申报类公告」这一种事件。
-- article_id 唯一键让同一篇文章重复分析（--force）不会反复冒红点；标题存快照，
-- 因为通知是「当时发生了什么」的记录，不随文章后续改名而改写。
CREATE TABLE IF NOT EXISTS notifications (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    article_id  TEXT NOT NULL UNIQUE,
    kind        TEXT NOT NULL,
    title       TEXT NOT NULL,
    message     TEXT NOT NULL,
    created_at  TEXT NOT NULL,   -- ISO8601 UTC，带 Z 后缀，前端可直接 new Date()
    read_at     TEXT
);

-- 本地账号：密码只存 PBKDF2-HMAC-SHA256 派生值，会话只存 token 的 SHA-256。
-- role 目前只有 admin / user 两档；status 只允许 active / disabled。
CREATE TABLE IF NOT EXISTS users (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    username           TEXT NOT NULL UNIQUE,
    password_hash      TEXT NOT NULL,
    password_salt      TEXT NOT NULL,
    password_iterations INTEGER NOT NULL DEFAULT 120000,
    display_name       TEXT NOT NULL DEFAULT '',
    department         TEXT NOT NULL DEFAULT '',
    role               TEXT NOT NULL DEFAULT 'user',
    status             TEXT NOT NULL DEFAULT 'active',
    must_change_password INTEGER NOT NULL DEFAULT 0,
    failed_attempts    INTEGER NOT NULL DEFAULT 0,
    locked_until       TEXT,
    last_login_at      TEXT,
    created_at         TEXT NOT NULL,
    updated_at         TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sessions (
    token_hash  TEXT PRIMARY KEY,
    user_id     INTEGER NOT NULL,
    created_at  TEXT NOT NULL,
    expires_at  TEXT NOT NULL,
    revoked_at  TEXT
);

-- 通知已读按用户记录；notifications.read_at 是旧版全局已读，保留给无账号的
-- 服务调用与历史数据，新接口一律以本表为准。
CREATE TABLE IF NOT EXISTS notification_reads (
    notification_id INTEGER NOT NULL,
    user_id         INTEGER NOT NULL,
    read_at         TEXT NOT NULL,
    PRIMARY KEY (notification_id, user_id)
);

CREATE TABLE IF NOT EXISTS favorites (
    user_id    INTEGER NOT NULL,
    article_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (user_id, article_id)
);

CREATE TABLE IF NOT EXISTS browse_history (
    user_id    INTEGER NOT NULL,
    article_id TEXT NOT NULL,
    viewed_at  TEXT NOT NULL,
    PRIMARY KEY (user_id, article_id)
);

-- 搜索历史单独成表：它记录的是「用户意图」而不是「看过哪篇」。
-- clicked_article_id 让「搜索→点击」形成归因闭环，个性化推荐据此加权。
CREATE TABLE IF NOT EXISTS user_search_history (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id            INTEGER NOT NULL,
    query              TEXT NOT NULL,
    result_count       INTEGER NOT NULL DEFAULT 0,
    clicked_article_id TEXT,
    clicked_at         TEXT,
    created_at         TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS user_preferences (
    user_id         INTEGER PRIMARY KEY,
    industries_json TEXT NOT NULL DEFAULT '[]',
    push_enabled    INTEGER NOT NULL DEFAULT 1,
    digest_time     TEXT NOT NULL DEFAULT '09:00',
    updated_at      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS operation_logs (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id    INTEGER,
    username   TEXT NOT NULL DEFAULT '',
    action     TEXT NOT NULL,
    target     TEXT NOT NULL DEFAULT '',
    detail     TEXT NOT NULL DEFAULT '',
    ip         TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);

-- WP9: Idempotency-Key 成功响应缓存。只存 key/请求体 hash 与脱敏响应，不存明文 key/body；
-- 主键作用域 (actor, method, route, key_hash)，跨用户/跨路由隔离。
CREATE TABLE IF NOT EXISTS idempotency_keys (
    actor_key      TEXT NOT NULL,
    method         TEXT NOT NULL,
    route          TEXT NOT NULL,
    key_hash       TEXT NOT NULL,
    request_hash   TEXT NOT NULL,
    status_code    INTEGER NOT NULL,
    response_json  TEXT NOT NULL,
    response_headers_json TEXT,
    created_at     TEXT NOT NULL,
    expires_at     TEXT NOT NULL,
    PRIMARY KEY (actor_key, method, route, key_hash)
);

CREATE TABLE IF NOT EXISTS sites (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    name       TEXT NOT NULL UNIQUE,
    list_url   TEXT NOT NULL,
    category   TEXT NOT NULL DEFAULT '',
    region     TEXT NOT NULL DEFAULT '',
    timezone   TEXT NOT NULL DEFAULT 'Asia/Shanghai',
    enabled    INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

-- 异步分析作业：API 提交后立即返回，后台线程执行；状态落库，进程重启后能看出中断。
CREATE TABLE IF NOT EXISTS analysis_jobs (
    id          TEXT PRIMARY KEY,
    status      TEXT NOT NULL,   -- queued/running/succeeded/failed
    payload     TEXT NOT NULL,   -- {"limit":..,"force":..,"concurrency":..}
    result      TEXT,
    error       TEXT,
    created_at  TEXT NOT NULL,
    started_at  TEXT,
    finished_at TEXT,
    analysis_run_id INTEGER,
    heartbeat_at TEXT,
    retry_after_at TEXT,
    error_category TEXT,
    partial     INTEGER NOT NULL DEFAULT 0,
    degraded    INTEGER NOT NULL DEFAULT 0,
    progress_json TEXT,
    recovery_attempts INTEGER NOT NULL DEFAULT 0,
    last_recovery_at TEXT,
    enqueue_complete INTEGER NOT NULL DEFAULT 1
);

-- WP4 运行/作业账本：把 ingest 批次、/v1/jobs 作业与阶段队列关联起来。
-- 不替代旧 runs / analysis_jobs；只存编排状态与脱敏摘要，不存正文/prompt/密钥。
CREATE TABLE IF NOT EXISTS analysis_runs (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    run_uid          TEXT NOT NULL UNIQUE,
    job_id           TEXT,
    legacy_run_id    INTEGER,
    namespace        TEXT NOT NULL DEFAULT 'news',
    trigger          TEXT NOT NULL,
    trigger_ref      TEXT,
    mode             TEXT NOT NULL DEFAULT '',
    analysis_version TEXT NOT NULL DEFAULT '',
    params_json      TEXT NOT NULL DEFAULT '{}',
    status           TEXT NOT NULL,  -- queued|running|succeeded|partial|failed|cancelled|aborted
    lease_owner      TEXT,
    lease_until      TEXT,
    heartbeat_at     TEXT,
    attempts         INTEGER NOT NULL DEFAULT 0,
    error_category   TEXT,
    error_summary    TEXT,
    retry_after_at   TEXT,
    started_at       TEXT,
    finished_at      TEXT,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL
);

-- Explicit job -> run dependencies: a job can depend on stages owned by
-- multiple runs (reused generations), so terminal aggregation and cancel must
-- consult every linked run instead of a single analysis_run_id.
CREATE TABLE IF NOT EXISTS analysis_job_runs (
    job_id          TEXT NOT NULL,
    analysis_run_id INTEGER NOT NULL,
    created_at      TEXT NOT NULL,
    PRIMARY KEY (job_id, analysis_run_id)
);
CREATE INDEX IF NOT EXISTS idx_analysis_job_runs_run
    ON analysis_job_runs(analysis_run_id, job_id);

CREATE INDEX IF NOT EXISTS idx_tags_tag ON article_tags(tag);
CREATE INDEX IF NOT EXISTS idx_analysis_jobs_status ON analysis_jobs(status, created_at);
CREATE INDEX IF NOT EXISTS idx_notifications_created ON notifications(created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_notifications_unread ON notifications(read_at, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_analyzed_published ON analyzed_articles(published_at DESC);
CREATE INDEX IF NOT EXISTS idx_extractions_schema ON extractions(schema_id, field);
CREATE INDEX IF NOT EXISTS idx_sessions_user ON sessions(user_id, expires_at);
CREATE INDEX IF NOT EXISTS idx_notification_reads_user ON notification_reads(user_id, notification_id);
CREATE INDEX IF NOT EXISTS idx_favorites_user ON favorites(user_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_history_user ON browse_history(user_id, viewed_at DESC);
CREATE INDEX IF NOT EXISTS idx_search_history_user ON user_search_history(user_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_operation_logs_created ON operation_logs(created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_operation_logs_action ON operation_logs(action, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_sites_enabled ON sites(enabled, name);

-- semantic search：每篇已分析文章的嵌入向量（float32 little-endian，L2 单位化后存，cosine = dot）。
-- 一个 article_id 一行；model 记录生成向量的模型，换模型后按 model 过滤旧行自动失效。
CREATE TABLE IF NOT EXISTS article_embeddings (
    article_id TEXT PRIMARY KEY,
    model      TEXT NOT NULL,
    dim        INTEGER NOT NULL,
    vector     BLOB NOT NULL,
    text_hash  TEXT NOT NULL,       -- sha256(embed_text)[:16]
    content_hash TEXT,             -- WP7: 复用签名（analysis content_hash）
    hash_version TEXT,             -- WP7: news-analysis-input-v1
    preprocess_version TEXT,       -- WP7: 嵌入文本预处理版本
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_embeddings_model ON article_embeddings(model);

-- WP1: legacy/补偿嵌入的 retryable 状态。成功写入 article_embeddings 时删除；
-- 失败保留 retryable + 退避时间，供有界补偿命令按 article_id/model/preprocess 幂等重试。
CREATE TABLE IF NOT EXISTS embedding_backfill_state (
    article_id     TEXT NOT NULL,
    model          TEXT NOT NULL,
    preprocess_version TEXT NOT NULL,
    content_hash   TEXT NOT NULL DEFAULT '',
    hash_version   TEXT NOT NULL DEFAULT '',
    status         TEXT NOT NULL DEFAULT 'retryable',
    attempts       INTEGER NOT NULL DEFAULT 0,
    last_error_category TEXT NOT NULL DEFAULT '',
    retry_after_at TEXT,
    updated_at     TEXT NOT NULL,
    PRIMARY KEY (article_id, model, preprocess_version)
);

-- 文章价值分 v2 的版本化记录：存完整维度、证据与引擎信息；analyzed_articles 上的 value_*
-- 是当前激活版本的物化缓存（读写热路径直接走主表，版本表供审计/回滚/重新校准）。
CREATE TABLE IF NOT EXISTS article_value_scores (
    article_id      TEXT NOT NULL,
    score_version   TEXT NOT NULL,
    category        TEXT NOT NULL DEFAULT '',
    value_score     REAL NOT NULL,
    value_band      TEXT NOT NULL,
    category_fit    REAL NOT NULL,
    dimensions_json TEXT NOT NULL DEFAULT '{}',
    evidence_json   TEXT NOT NULL DEFAULT '{}',
    reason          TEXT NOT NULL DEFAULT '',
    engine          TEXT NOT NULL,
    model           TEXT NOT NULL DEFAULT '',
    prompt_version  TEXT NOT NULL DEFAULT '',
    status          TEXT NOT NULL DEFAULT 'ok',
    computed_at     TEXT NOT NULL,
    PRIMARY KEY (article_id, score_version)
);
CREATE INDEX IF NOT EXISTS idx_value_scores_version_band ON article_value_scores(score_version, value_band);

-- WP2 成本/延迟遥测：物理 LLM HTTP attempt 与逻辑 stage 事件分开持久化。
-- 不记录 prompt、正文、API key 或请求头；article_ref 是不可逆短哈希，避免高基数或原文泄漏。
CREATE TABLE IF NOT EXISTS llm_attempts (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at      TEXT NOT NULL,
    trace_id        TEXT NOT NULL DEFAULT '',
    job_id          TEXT NOT NULL DEFAULT '',
    article_ref     TEXT NOT NULL DEFAULT '',
    stage           TEXT NOT NULL,
    engine          TEXT NOT NULL DEFAULT 'llm',
    model_version   TEXT NOT NULL DEFAULT '',
    provider        TEXT NOT NULL DEFAULT '',
    operation       TEXT NOT NULL DEFAULT '',
    prompt_version  TEXT NOT NULL DEFAULT '',
    attempt         INTEGER NOT NULL DEFAULT 1,
    duration_ms     INTEGER NOT NULL DEFAULT 0,
    status          TEXT NOT NULL,
    http_status     INTEGER,
    input_chars     INTEGER NOT NULL DEFAULT 0,
    input_tokens    INTEGER NOT NULL DEFAULT 0,
    output_tokens   INTEGER NOT NULL DEFAULT 0,
    cache_hit       INTEGER NOT NULL DEFAULT 0,
    cache_tokens    INTEGER NOT NULL DEFAULT 0,
    estimated       INTEGER NOT NULL DEFAULT 0,
    usage_missing   INTEGER NOT NULL DEFAULT 0,
    cost            REAL,
    currency        TEXT NOT NULL DEFAULT '',
    cost_estimated  INTEGER NOT NULL DEFAULT 0,
    pricing_version TEXT NOT NULL DEFAULT '',
    reservation_id  TEXT NOT NULL DEFAULT '',
    fallback_reason TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_llm_attempts_created ON llm_attempts(created_at);
CREATE INDEX IF NOT EXISTS idx_llm_attempts_job ON llm_attempts(job_id, created_at);
CREATE INDEX IF NOT EXISTS idx_llm_attempts_group ON llm_attempts(stage, model_version, created_at);

CREATE TABLE IF NOT EXISTS llm_stage_events (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at      TEXT NOT NULL,
    trace_id        TEXT NOT NULL DEFAULT '',
    job_id          TEXT NOT NULL DEFAULT '',
    article_ref     TEXT NOT NULL DEFAULT '',
    stage           TEXT NOT NULL,
    engine          TEXT NOT NULL DEFAULT '',
    model_version   TEXT NOT NULL DEFAULT '',
    prompt_version  TEXT NOT NULL DEFAULT '',
    duration_ms     INTEGER NOT NULL DEFAULT 0,
    status          TEXT NOT NULL,
    attempts        INTEGER NOT NULL DEFAULT 0,
    input_chars     INTEGER NOT NULL DEFAULT 0,
    input_tokens    INTEGER NOT NULL DEFAULT 0,
    output_tokens   INTEGER NOT NULL DEFAULT 0,
    cache_hit       INTEGER NOT NULL DEFAULT 0,
    fallback_reason TEXT NOT NULL DEFAULT '',
    error_type      TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_llm_stage_events_created ON llm_stage_events(created_at);
CREATE INDEX IF NOT EXISTS idx_llm_stage_events_stage ON llm_stage_events(stage, status, created_at);
CREATE INDEX IF NOT EXISTS idx_llm_stage_events_job ON llm_stage_events(job_id, created_at);

-- WP3 入站事件幂等记录：同一 event_id 重放返回既有状态；不存正文/密钥。
CREATE TABLE IF NOT EXISTS ingest_events (
    event_id         TEXT PRIMARY KEY,
    namespace        TEXT NOT NULL,
    article_id       TEXT NOT NULL,
    content_hash     TEXT NOT NULL,
    hash_version     TEXT NOT NULL,
    input_parts_json TEXT NOT NULL DEFAULT '{}',
    run_id           TEXT,
    origin           TEXT,
    payload_version  INTEGER NOT NULL,
    source_seq       INTEGER,
    received_at      TEXT NOT NULL,
    status           TEXT NOT NULL,      -- accepted | duplicate | superseded | conflict | rejected
    analysis_run_id  INTEGER,
    trace_id         TEXT,
    result_summary   TEXT
);
CREATE INDEX IF NOT EXISTS idx_ingest_events_article
  ON ingest_events(namespace, article_id, received_at);

-- WP2 接收端水位：按 (namespace, article_id) 只接受最高有效 outbox_seq 代际。
CREATE TABLE IF NOT EXISTS ingest_article_seq_state (
    namespace             TEXT NOT NULL,
    article_id            TEXT NOT NULL,
    max_accepted_seq      INTEGER NOT NULL,
    max_seq_event_id      TEXT NOT NULL,
    max_seq_content_hash  TEXT NOT NULL,
    max_seq_hash_version  TEXT NOT NULL,
    updated_at            TEXT NOT NULL,
    PRIMARY KEY (namespace, article_id)
);

-- 单库单 namespace 绑定：全局唯一 identity 行，防止同库被多配置/多入口混写。
CREATE TABLE IF NOT EXISTS analysis_store_identity (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    namespace TEXT NOT NULL,
    created_at TEXT NOT NULL
);

-- WP2/WP3 worker 心跳表（WP3 负责写入；readiness 只读判定；最小 DDL 见契约 §6.5）。
CREATE TABLE IF NOT EXISTS stage_worker_heartbeats (
    worker_id    TEXT PRIMARY KEY,
    mode         TEXT NOT NULL DEFAULT 'worker',
    started_at   TEXT NOT NULL,
    heartbeat_at TEXT NOT NULL,
    stopped_at   TEXT,
    pid          INTEGER,
    hostname     TEXT,
    reaper_at    TEXT,
    last_reaped_requeued INTEGER NOT NULL DEFAULT 0,
    last_reaped_failed   INTEGER NOT NULL DEFAULT 0,
    last_error   TEXT NOT NULL DEFAULT ''
);

-- WP3 跨 worker/跨进程共享并发额度（provider/model/source）。每行占一个 slot，
-- 事务内原子抢占；进程崩溃后由 expires_at 过期回收。不含密钥/正文。
CREATE TABLE IF NOT EXISTS concurrency_leases (
    bucket      TEXT NOT NULL,
    lease_key   TEXT NOT NULL,
    slot        INTEGER NOT NULL,
    owner       TEXT NOT NULL,
    acquired_at REAL NOT NULL,
    expires_at  REAL NOT NULL,
    PRIMARY KEY (bucket, lease_key, slot)
);

-- WP3 LLM 预算原子预留/结算：仅当配置了硬预算/attempt 上限时写入；
-- reserved_* 为该次物理请求预留的额度，settle 后保留审计记录。
CREATE TABLE IF NOT EXISTS llm_budget_reservations (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    reservation_id  TEXT NOT NULL UNIQUE,
    job_id          TEXT NOT NULL DEFAULT '',
    day_key         TEXT NOT NULL DEFAULT '',
    stage           TEXT NOT NULL DEFAULT '',
    reserved_global REAL NOT NULL DEFAULT 0,
    reserved_daily  REAL NOT NULL DEFAULT 0,
    reserved_job    REAL NOT NULL DEFAULT 0,
    reserved_attempt INTEGER NOT NULL DEFAULT 1,
    estimated_cost  REAL NOT NULL DEFAULT 0,
    settled_cost    REAL,
    currency        TEXT NOT NULL DEFAULT '',
    pricing_version TEXT NOT NULL DEFAULT '',
    status          TEXT NOT NULL DEFAULT 'reserved',
    created_at      TEXT NOT NULL,
    expires_at      REAL NOT NULL,
    settled_at      TEXT
);

-- WP3 持久/共享熔断器状态：冷却后仅一个 probe_owner 可进入 half-open。
CREATE TABLE IF NOT EXISTS llm_circuit_breakers (
    breaker_key TEXT PRIMARY KEY,
    opened_at   REAL,
    probe_owner TEXT NOT NULL DEFAULT '',
    probe_until REAL,
    updated_at  REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS llm_circuit_outcomes (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    breaker_key TEXT NOT NULL,
    ts          REAL NOT NULL,
    ok          INTEGER NOT NULL
);

-- WP3/WP4 输入快照：阶段恢复所需的当前 generation 文章输入（不存密钥/HTTP 头）。
CREATE TABLE IF NOT EXISTS analysis_article_inputs (
    namespace         TEXT NOT NULL,
    article_id        TEXT NOT NULL,
    content_hash      TEXT NOT NULL,
    hash_version      TEXT NOT NULL,
    input_parts_json  TEXT NOT NULL DEFAULT '{}',
    source            TEXT NOT NULL DEFAULT '',
    url               TEXT NOT NULL DEFAULT '',
    title             TEXT NOT NULL DEFAULT '',
    body              TEXT,
    body_html         TEXT,
    published_at      TEXT,
    published_at_utc  TEXT,
    timezone          TEXT NOT NULL DEFAULT '',
    content_length    INTEGER NOT NULL DEFAULT 0,
    source_updated_at TEXT,
    created_at        TEXT NOT NULL,
    updated_at        TEXT NOT NULL,
    PRIMARY KEY (namespace, article_id, content_hash, hash_version)
);
CREATE INDEX IF NOT EXISTS idx_article_inputs_article
  ON analysis_article_inputs(namespace, article_id);

-- WP3 阶段运行/幂等状态（含 WP4 增量列；WP4 只补 worker，不重命名列）。
CREATE TABLE IF NOT EXISTS analysis_stage_runs (
    stage_key         TEXT PRIMARY KEY,
    namespace         TEXT NOT NULL,
    article_id        TEXT NOT NULL,
    content_hash      TEXT NOT NULL,
    hash_version      TEXT NOT NULL,
    input_parts_json  TEXT NOT NULL DEFAULT '{}',
    stage             TEXT NOT NULL,
    stage_version     TEXT NOT NULL,
    analysis_version  TEXT NOT NULL,
    stage_input_hash  TEXT NOT NULL,
    status            TEXT NOT NULL,     -- queued|running|succeeded|failed|retryable|skipped
    attempt           INTEGER NOT NULL DEFAULT 0,
    next_attempt_at   TEXT,
    lease_owner       TEXT,
    lease_until       TEXT,
    heartbeat_at      TEXT,
    engine            TEXT,
    model             TEXT,
    prompt_version    TEXT,
    result_ref        TEXT,
    error_category    TEXT,
    error_summary     TEXT,
    analysis_run_id   INTEGER,
    trace_id          TEXT,
    started_at        TEXT,
    finished_at       TEXT,
    updated_at        TEXT NOT NULL,
    created_at        TEXT,
    queued_at         TEXT,
    retry_count       INTEGER NOT NULL DEFAULT 0,
    provider_attempts INTEGER NOT NULL DEFAULT 0,
    budget_deferrals  INTEGER NOT NULL DEFAULT 0,
    lease_epoch       INTEGER NOT NULL DEFAULT 0,
    retry_after_at    TEXT,
    reuse_of          TEXT,
    degraded          INTEGER NOT NULL DEFAULT 0,
    fallback_reason   TEXT NOT NULL DEFAULT '',
    duration_ms       INTEGER,
    rule_version      TEXT NOT NULL DEFAULT '',
    confidence        REAL,
    UNIQUE(namespace, article_id, content_hash, hash_version, stage, stage_version)
);
CREATE INDEX IF NOT EXISTS idx_stage_runs_article
  ON analysis_stage_runs(namespace, article_id, status);
CREATE INDEX IF NOT EXISTS idx_stage_runs_reuse
  ON analysis_stage_runs(namespace, article_id, stage, stage_version, stage_input_hash, status);
CREATE INDEX IF NOT EXISTS idx_stage_runs_lease
  ON analysis_stage_runs(status, lease_until);

-- WP3 阶段结果：仅派生输出，不含 prompt、原始正文、密钥。
CREATE TABLE IF NOT EXISTS analysis_stage_results (
    stage_key     TEXT PRIMARY KEY,
    result_json   TEXT NOT NULL,
    created_at    TEXT NOT NULL,
    result_hash   TEXT,
    updated_at    TEXT
);

-- WP7 持久阶段缓存：只存 schema 校验通过的派生结果 + engine metadata，
-- 不存 prompt/正文/密钥；键由 content_hash+stage/version+prompt/model/config 派生。
CREATE TABLE IF NOT EXISTS stage_cache (
    cache_key         TEXT PRIMARY KEY,
    namespace         TEXT NOT NULL DEFAULT 'news',
    content_hash      TEXT NOT NULL,
    hash_version      TEXT NOT NULL DEFAULT '',
    stage             TEXT NOT NULL,
    stage_version     TEXT NOT NULL,
    schema_version    TEXT NOT NULL DEFAULT '',
    prompt_version    TEXT NOT NULL DEFAULT '',
    model_version     TEXT NOT NULL DEFAULT '',
    config_hash       TEXT NOT NULL DEFAULT '',
    stage_input_hash  TEXT NOT NULL DEFAULT '',
    stage_key_ref     TEXT NOT NULL DEFAULT '',
    result_json       TEXT NOT NULL,
    result_hash       TEXT NOT NULL,
    engine            TEXT NOT NULL DEFAULT '',
    model             TEXT NOT NULL DEFAULT '',
    degraded          INTEGER NOT NULL DEFAULT 0,
    fallback_reason   TEXT NOT NULL DEFAULT '',
    meta_json         TEXT NOT NULL DEFAULT '{}',
    created_at        TEXT NOT NULL,
    updated_at        TEXT NOT NULL,
    expires_at        TEXT,
    last_hit_at       TEXT,
    hit_count         INTEGER NOT NULL DEFAULT 0,
    size_bytes        INTEGER NOT NULL DEFAULT 0,
    avoided_tokens_est INTEGER NOT NULL DEFAULT 0
);

-- 文章与缓存条目的关联：支持按文章撤销/删除、隐私删除与保留期级联清理。
CREATE TABLE IF NOT EXISTS stage_cache_articles (
    cache_key    TEXT NOT NULL,
    namespace    TEXT NOT NULL DEFAULT 'news',
    article_id   TEXT NOT NULL,
    content_hash TEXT NOT NULL DEFAULT '',
    linked_at    TEXT NOT NULL,
    PRIMARY KEY (cache_key, namespace, article_id)
);

-- WP7 缓存指标事件（不存 query/正文/密钥，只存事件/原因/耗时/大小）。
CREATE TABLE IF NOT EXISTS stage_cache_events (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at       TEXT NOT NULL,
    kind             TEXT NOT NULL DEFAULT 'stage',
    event            TEXT NOT NULL,
    reason           TEXT NOT NULL DEFAULT '',
    stage            TEXT NOT NULL DEFAULT '',
    cache_key_short  TEXT NOT NULL DEFAULT '',
    duration_ms      INTEGER NOT NULL DEFAULT 0,
    size_bytes       INTEGER NOT NULL DEFAULT 0,
    worker_id        TEXT NOT NULL DEFAULT '',
    avoided_attempts INTEGER NOT NULL DEFAULT 0,
    avoided_tokens   INTEGER NOT NULL DEFAULT 0,
    namespace        TEXT NOT NULL DEFAULT 'news'
);

-- WP5 query embedding shared cache (cross-worker, SQLite rather than Redis).
-- Only the derived vector + model/preprocess key hashes are stored; the raw
-- query text never enters the table or metric rows.
CREATE TABLE IF NOT EXISTS query_embedding_cache (
    cache_key          TEXT PRIMARY KEY,
    namespace          TEXT NOT NULL DEFAULT 'news',
    embedding_model    TEXT NOT NULL DEFAULT '',
    embed_model        TEXT NOT NULL DEFAULT '',
    preprocess_version TEXT NOT NULL DEFAULT '',
    query_hash         TEXT NOT NULL DEFAULT '',
    embed_text_hash    TEXT NOT NULL DEFAULT '',
    vector             BLOB NOT NULL,
    dim                INTEGER NOT NULL,
    created_at         TEXT NOT NULL,
    updated_at         TEXT NOT NULL,
    expires_at         TEXT NOT NULL,
    last_hit_at        TEXT,
    hit_count          INTEGER NOT NULL DEFAULT 0,
    size_bytes         INTEGER NOT NULL DEFAULT 0
);

-- WP7 近重复提示：仅记录候选 pair 指标，从不自动合并/删除用户可见文章。
-- WP6 shadow comparison table: labels/scores/engine versions only, no text/URL/prompt.
CREATE TABLE IF NOT EXISTS analysis_shadow_results (
    id                     INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at             TEXT NOT NULL,
    namespace              TEXT NOT NULL DEFAULT 'news',
    article_ref            TEXT NOT NULL DEFAULT '',
    source                 TEXT NOT NULL DEFAULT '',
    stage                  TEXT NOT NULL,
    dimension              TEXT NOT NULL DEFAULT '',
    mode                   TEXT NOT NULL DEFAULT 'shadow',
    baseline_engine        TEXT NOT NULL DEFAULT '',
    baseline_version       TEXT NOT NULL DEFAULT '',
    baseline_prompt_version TEXT NOT NULL DEFAULT '',
    baseline_confidence    REAL,
    baseline_label         TEXT NOT NULL DEFAULT '',
    baseline_value_json    TEXT NOT NULL DEFAULT '{}',
    candidate_engine       TEXT NOT NULL DEFAULT '',
    candidate_version      TEXT NOT NULL DEFAULT '',
    candidate_confidence   REAL,
    candidate_label        TEXT NOT NULL DEFAULT '',
    candidate_value_json   TEXT NOT NULL DEFAULT '{}',
    agree                  INTEGER NOT NULL DEFAULT 0,
    fallback_reason        TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS near_duplicate_hints (
    id                    INTEGER PRIMARY KEY AUTOINCREMENT,
    namespace             TEXT NOT NULL DEFAULT 'news',
    article_id            TEXT NOT NULL,
    candidate_article_id  TEXT NOT NULL,
    method                TEXT NOT NULL DEFAULT 'simhash64-v1',
    distance              INTEGER NOT NULL,
    similarity            REAL NOT NULL,
    exact_match           INTEGER NOT NULL DEFAULT 0,
    article_content_hash  TEXT NOT NULL DEFAULT '',
    candidate_content_hash TEXT NOT NULL DEFAULT '',
    detected_at           TEXT NOT NULL,
    UNIQUE(namespace, article_id, candidate_article_id, method)
);
"""

# --- 两套时间口径：定义必须在使用它们的 DDL 之前 ---------------------------
#
# 排序与聚合共用「真实时刻」：优先 published_at_utc，历史行 utc 缺失时回退站点墙钟
# published_at。混时区站点里墙钟最大的那篇不一定最新，按时间排必须用它。
#
# 日期**过滤**用的是另一套口径（_DAY_EXPR），两者不可互换，理由见下。
_TIME_EXPR = "COALESCE(NULLIF(published_at_utc, ''), published_at)"

# 日期筛选按「卡片上显示的那一天」判定，也就是站点本地墙钟日期。
#
# 为什么不用真实时刻做区间：两者在生产库上差得很远——472 行里 137 行（29%）墙钟日
# 与 UTC 日不同日。按 UTC 日筛 11-01，会返回卡片上标着「2026-11-03 00:00」的条目
# （东八区 11-03 00:00 == UTC 11-02 16:00），用户看到的第一反应是「筛错了」。
# 规范书要求的是「按发布时间范围筛选」，用户判定的依据只能是界面上那个日期，
# 所以区间必须跟展示同源。
#
# 代价：跨时区时「同一时刻」的两篇可能被分到不同天。当前 6 个源全是 Asia/Shanghai，
# 且 published_at 自带时区偏移，日期的本地性没有歧义。若将来接入多时区源并需要
# 「同一时刻」的严格全集，应改成给每次查询传一个展示时区、把边界换算成 UTC 再比，
# 而不是退回现在的写法。
# 墙钟优先、utc 兜底：与 _TIME_EXPR 的优先级相反，但这里要的是「界面上显示的那一天」。
# 两列都空的行无法判定，会被排除并计入 undated_excluded。
_DAY_EXPR = "substr(COALESCE(NULLIF(published_at, ''), NULLIF(published_at_utc, '')), 1, 10)"

# SQLite 内置的 trim(x) 只去掉 U+0020，'\t' / NBSP / 全角空格会原样留下，于是这类
# 「看起来是空的」日期既命中上界（'\t' < '2026-11-06'）又算不出 undated，行会被静默丢掉。
# 用第二参数显式给一张表，且直接由 search.WS_CHARS 生成：两处共用同一份码位表，
# 不会再出现「SQL 侧手写 8 个、Python 侧 22 个」这种静默丢行的缺口（U+2003、
# U+0085 等复制的日期此前会被既不算结果也不算 undated）。
_SQL_BLANK_CHARS = " || ".join(f"char({ord(ch)})" for ch in search_mod.WS_CHARS)
# 「日期不可判定」的统一判定：NULL，或只由空白组成（含制表符/全角空格）。
_DAY_MISSING_SQL = f"({_DAY_EXPR} IS NULL OR trim({_DAY_EXPR}, {_SQL_BLANK_CHARS}) = '')"


# 依赖新增列的索引不能写在 SCHEMA_SQL 里：executescript 先于补列执行，旧库会因为
# category 列还不存在而直接报错。放在 _migrate_columns 之后建。
#
# 索引表达式直接引用上面两个常量（f-string 拼接），而不是再抄一遍字面量：SQLite 的
# 表达式索引按语法文本匹配，DDL 与查询里的表达式差一处 NULLIF 就会退化成全表扫描，
# 且不会报错。抄写两遍等于给自己埋一个静默的性能退化。
_POST_MIGRATION_SQL = f"""
CREATE INDEX IF NOT EXISTS idx_analyzed_category ON analyzed_articles(category, published_at DESC);
CREATE INDEX IF NOT EXISTS idx_analyzed_recency ON analyzed_articles(COALESCE(published_at, analyzed_at) DESC, article_id DESC);
-- 时间排序/聚合按 _TIME_EXPR 比较，索引表达式必须与查询里一字不差才可能被用上；
-- 沿用 recency 那个表达式（不含 utc）会让 WHERE 走全表扫描。
CREATE INDEX IF NOT EXISTS idx_analyzed_recency_utc ON analyzed_articles({_TIME_EXPR} DESC, article_id DESC);
-- published_asc 的截断键是 ({_TIME_EXPR} IS NULL), {_TIME_EXPR} ASC, article_id ASC：
-- 升序时 SQLite 默认把 NULL 排最前（无日期行会占掉「最早 2000 行」的名额），
-- 加 IS NULL 前缀后排序表达式与 recency_utc 不同，需要一条同序索引，否则 2 万行
-- 全命中时退化为 SCAN + TEMP B-TREE（实测 2.0s → 0.05s，索引扫描可提前 LIMIT）。
CREATE INDEX IF NOT EXISTS idx_analyzed_asc_undated_last ON analyzed_articles(({_TIME_EXPR} IS NULL), {_TIME_EXPR} ASC, article_id ASC);
-- (source, 时间) 组合索引：来源筛选和「发布单位 + 时间范围」同时出现时，
-- 单列 source 索引仍要把命中行全取出来再排序。
CREATE INDEX IF NOT EXISTS idx_analyzed_source_time ON analyzed_articles(source, {_TIME_EXPR} DESC);
-- WP8 高频过滤 + 时间排序的表达式复合索引（与 _LIST_ORDERS 的排序键逐字一致）：
-- 过滤列在左、时间/ID 在右，带过滤的分页可以沿索引顺序扫描并提前 LIMIT，
-- 不再把命中行全取出来再走 TEMP B-TREE。idx_analyzed_source_time 保留观察，
-- 不删除旧索引（删除需另行评估写放大与全量查询回归）。
CREATE INDEX IF NOT EXISTS idx_analyzed_category_time
  ON analyzed_articles(category, {_TIME_EXPR} DESC, article_id DESC);
CREATE INDEX IF NOT EXISTS idx_analyzed_source_time_id
  ON analyzed_articles(source, {_TIME_EXPR} DESC, article_id DESC);
CREATE INDEX IF NOT EXISTS idx_analyzed_band_time
  ON analyzed_articles(value_band, {_TIME_EXPR} DESC, article_id DESC);
CREATE INDEX IF NOT EXISTS idx_analyzed_industry_time
  ON analyzed_articles(COALESCE(industry, ''), {_TIME_EXPR} DESC, article_id DESC);
-- 日期筛选按展示用的墙钟日（_DAY_EXPR）比较，与上面的真实时刻不是同一个表达式，
-- 需要单独的索引，否则带日期过滤的分页要把整表取出来再过筛。
CREATE INDEX IF NOT EXISTS idx_analyzed_day ON analyzed_articles({_DAY_EXPR} DESC);
-- 语义相关性排序：表达式必须与 _LIST_ORDERS 的 relevance_score_* 一字不差。
CREATE INDEX IF NOT EXISTS idx_analyzed_relevance_desc ON analyzed_articles((relevance_score IS NULL), relevance_score DESC, article_id DESC);
CREATE INDEX IF NOT EXISTS idx_analyzed_relevance_asc ON analyzed_articles((relevance_score IS NULL), relevance_score ASC, article_id ASC);
-- v2 文章价值分排序/档位筛选（列由 _migrate_columns 在老库补齐）。
CREATE INDEX IF NOT EXISTS idx_analyzed_value_score_desc ON analyzed_articles((value_score IS NULL), value_score DESC, article_id DESC);
CREATE INDEX IF NOT EXISTS idx_analyzed_value_score_asc ON analyzed_articles((value_score IS NULL), value_score ASC, article_id ASC);
CREATE INDEX IF NOT EXISTS idx_analyzed_value_band ON analyzed_articles(value_band);
-- WP3 freshness / 幂等队列索引（依赖 _migrate_columns 补列后的新列）。
CREATE INDEX IF NOT EXISTS idx_analyzed_content_hash ON analyzed_articles(content_hash);
CREATE INDEX IF NOT EXISTS idx_analyzed_state ON analyzed_articles(analysis_state);
CREATE INDEX IF NOT EXISTS idx_runs_started ON runs(started_at);
-- WP4 analysis_runs / analysis_jobs 扩展索引（analysis_jobs 新列由 _migrate_columns 补齐）。
CREATE INDEX IF NOT EXISTS idx_analysis_jobs_run ON analysis_jobs(analysis_run_id);
CREATE INDEX IF NOT EXISTS idx_analysis_runs_job ON analysis_runs(job_id);
CREATE INDEX IF NOT EXISTS idx_analysis_runs_status ON analysis_runs(status, created_at);
CREATE INDEX IF NOT EXISTS idx_analysis_runs_lease ON analysis_runs(status, lease_until);
CREATE INDEX IF NOT EXISTS idx_analysis_jobs_recovery
  ON analysis_jobs(status, error_category, retry_after_at);
CREATE INDEX IF NOT EXISTS idx_embedding_backfill_state_retry
  ON embedding_backfill_state(status, retry_after_at);
-- WP6: 语义检索覆盖率 COUNT/JOIN 只需 (model, article_id)；原 idx_embeddings_model(model)
-- 不含 article_id，必须回表读取含 2KB 向量的整行，5 万行实测 440ms。覆盖索引后同一查询
-- 降至 ~17ms（EXPLAIN: SEARCH e USING COVERING INDEX）。写入仅多维护一个窄索引。
CREATE INDEX IF NOT EXISTS idx_embeddings_model_article
  ON article_embeddings(model, article_id);
CREATE INDEX IF NOT EXISTS idx_stage_runs_claim
  ON analysis_stage_runs(status, next_attempt_at, lease_until);
CREATE INDEX IF NOT EXISTS idx_stage_runs_run_status
  ON analysis_stage_runs(analysis_run_id, status);
CREATE INDEX IF NOT EXISTS idx_stage_runs_generation
  ON analysis_stage_runs(namespace, article_id, content_hash, hash_version, analysis_version, stage, status);
-- WP2 readiness 常用索引（additive）。
CREATE INDEX IF NOT EXISTS idx_ingest_events_source_seq
  ON ingest_events(namespace, article_id, source_seq)
  WHERE source_seq IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_stage_worker_heartbeats_active
  ON stage_worker_heartbeats(stopped_at, heartbeat_at);
CREATE INDEX IF NOT EXISTS idx_stage_runs_status_finished
  ON analysis_stage_runs(status, finished_at, updated_at);
CREATE INDEX IF NOT EXISTS idx_ingest_events_status_generation
  ON ingest_events(status, namespace, article_id, content_hash, hash_version);
CREATE INDEX IF NOT EXISTS idx_analyzed_analyzed_at ON analyzed_articles(analyzed_at);
-- WP7 stage cache / metrics / near-duplicate hints indexes (additive).
CREATE INDEX IF NOT EXISTS idx_stage_cache_expires ON stage_cache(expires_at);
CREATE INDEX IF NOT EXISTS idx_stage_cache_lru ON stage_cache(last_hit_at, created_at);
CREATE INDEX IF NOT EXISTS idx_stage_cache_stage ON stage_cache(stage, stage_version);
CREATE INDEX IF NOT EXISTS idx_stage_cache_articles_article
  ON stage_cache_articles(namespace, article_id);
CREATE INDEX IF NOT EXISTS idx_stage_cache_events_created ON stage_cache_events(created_at);
CREATE INDEX IF NOT EXISTS idx_stage_cache_events_event ON stage_cache_events(event, created_at);
CREATE INDEX IF NOT EXISTS idx_query_embedding_cache_expires ON query_embedding_cache(expires_at);
CREATE INDEX IF NOT EXISTS idx_query_embedding_cache_lru ON query_embedding_cache(last_hit_at, created_at);
CREATE INDEX IF NOT EXISTS idx_query_embedding_cache_model ON query_embedding_cache(embedding_model, preprocess_version);
CREATE INDEX IF NOT EXISTS idx_query_embedding_cache_namespace ON query_embedding_cache(namespace);
CREATE INDEX IF NOT EXISTS idx_near_duplicate_hints_article
  ON near_duplicate_hints(namespace, article_id);
CREATE INDEX IF NOT EXISTS idx_analysis_shadow_created
  ON analysis_shadow_results(created_at);
CREATE INDEX IF NOT EXISTS idx_analysis_shadow_stage
  ON analysis_shadow_results(stage, created_at);
CREATE INDEX IF NOT EXISTS idx_analysis_shadow_article
  ON analysis_shadow_results(article_ref);
-- WP3 resilience tables (additive): shared concurrency leases, budget reservations,
-- persistent circuit breaker state/outcomes.
CREATE INDEX IF NOT EXISTS idx_concurrency_leases_expires
  ON concurrency_leases(expires_at);
CREATE INDEX IF NOT EXISTS idx_concurrency_leases_bucket
  ON concurrency_leases(bucket, lease_key, expires_at);
CREATE INDEX IF NOT EXISTS idx_budget_reservations_active
  ON llm_budget_reservations(status, expires_at);
CREATE INDEX IF NOT EXISTS idx_budget_reservations_job
  ON llm_budget_reservations(job_id, status);
CREATE INDEX IF NOT EXISTS idx_budget_reservations_day
  ON llm_budget_reservations(day_key, status);
CREATE INDEX IF NOT EXISTS idx_llm_circuit_outcomes_key
  ON llm_circuit_outcomes(breaker_key, ts);
CREATE INDEX IF NOT EXISTS idx_llm_attempts_reservation
  ON llm_attempts(reservation_id) WHERE reservation_id <> '';
CREATE INDEX IF NOT EXISTS idx_idempotency_keys_expires ON idempotency_keys(expires_at);
"""

# init_db 只有 CREATE TABLE IF NOT EXISTS，升级前建好的库不会自动长出新列。
# 新增列必须在这里补一次 ADD COLUMN，否则老库上的 INSERT 会因列不存在直接失败。
_ADDED_COLUMNS: tuple[tuple[str, str], ...] = (
    # (列, 列定义) —— 都落在 analyzed_articles 上
    ("body", "TEXT"),
    ("body_html", "TEXT"),
    ("category", "TEXT"),
    ("category_confidence", "REAL"),
    ("category_engine", "TEXT"),
    ("industry", "TEXT"),
    ("industry_confidence", "REAL"),
    ("industry_engine", "TEXT"),
    ("relevance_score", "REAL"),
    ("relevance_engine", "TEXT"),
    ("relevance_reason", "TEXT"),
    ("value_score", "REAL"),
    ("value_band", "TEXT"),
    ("category_fit", "REAL"),
    ("value_engine", "TEXT"),
    ("value_reason", "TEXT"),
    ("value_score_version", "TEXT"),
    ("title_norm", "TEXT"),
    ("body_norm", "TEXT"),
    ("content_hash", "TEXT"),
    ("hash_version", "TEXT"),
    ("analysis_version", "TEXT"),
    ("input_parts_json", "TEXT"),
    ("source_updated_at", "TEXT"),
    ("source_run_id", "TEXT"),
    ("ingested_at", "TEXT"),
    ("analysis_state", "TEXT NOT NULL DEFAULT 'legacy'"),
    ("engine_metadata_json", "TEXT"),
)

# WP3 新表/扩展表列迁移：新表由 SCHEMA_SQL 直接建全；老库（含未来 WP4
# 对 analysis_stage_runs 的扩展）只补缺列，不修改 PRAGMA user_version。
_TABLE_ADDED_COLUMNS: dict[str, tuple[tuple[str, str], ...]] = {
    "analyzed_articles": _ADDED_COLUMNS,
    "runs": (
        ("run_key", "TEXT"),
        ("trigger", "TEXT"),
        ("namespace", "TEXT"),
        ("analysis_version", "TEXT"),
        ("cursor_from", "TEXT"),
        ("cursor_to", "TEXT"),
        ("heartbeat_at", "TEXT"),
        ("error_category", "TEXT"),
    ),
    "analysis_stage_runs": (
        ("created_at", "TEXT"),
        ("queued_at", "TEXT"),
        ("retry_count", "INTEGER NOT NULL DEFAULT 0"),
        ("provider_attempts", "INTEGER NOT NULL DEFAULT 0"),
        ("budget_deferrals", "INTEGER NOT NULL DEFAULT 0"),
        ("lease_epoch", "INTEGER NOT NULL DEFAULT 0"),
        ("retry_after_at", "TEXT"),
        ("reuse_of", "TEXT"),
        ("degraded", "INTEGER NOT NULL DEFAULT 0"),
        ("fallback_reason", "TEXT NOT NULL DEFAULT ''"),
        ("duration_ms", "INTEGER"),
        ("rule_version", "TEXT NOT NULL DEFAULT ''"),
        ("confidence", "REAL"),
    ),
    "analysis_stage_results": (
        ("result_hash", "TEXT"),
        ("updated_at", "TEXT"),
    ),
    "article_embeddings": (
        ("content_hash", "TEXT"),
        ("hash_version", "TEXT"),
        ("preprocess_version", "TEXT"),
    ),
    "analysis_jobs": (
        ("analysis_run_id", "INTEGER"),
        ("heartbeat_at", "TEXT"),
        ("retry_after_at", "TEXT"),
        ("error_category", "TEXT"),
        ("partial", "INTEGER NOT NULL DEFAULT 0"),
        ("degraded", "INTEGER NOT NULL DEFAULT 0"),
        ("progress_json", "TEXT"),
        ("recovery_attempts", "INTEGER NOT NULL DEFAULT 0"),
        ("last_recovery_at", "TEXT"),
        ("enqueue_complete", "INTEGER NOT NULL DEFAULT 1"),
    ),
    "ingest_events": (
        ("source_seq", "INTEGER"),
    ),
    "stage_worker_heartbeats": (
        ("reaper_at", "TEXT"),
        ("last_reaped_requeued", "INTEGER NOT NULL DEFAULT 0"),
        ("last_reaped_failed", "INTEGER NOT NULL DEFAULT 0"),
        ("last_error", "TEXT NOT NULL DEFAULT ''"),
    ),
    "llm_attempts": (
        ("reservation_id", "TEXT NOT NULL DEFAULT ''"),
        ("provider", "TEXT NOT NULL DEFAULT ''"),
        ("operation", "TEXT NOT NULL DEFAULT ''"),
    ),
    "stage_cache": (
        ("avoided_tokens_est", "INTEGER NOT NULL DEFAULT 0"),
    ),
    "stage_cache_events": (
        ("worker_id", "TEXT NOT NULL DEFAULT ''"),
        ("avoided_attempts", "INTEGER NOT NULL DEFAULT 0"),
        ("avoided_tokens", "INTEGER NOT NULL DEFAULT 0"),
        ("namespace", "TEXT NOT NULL DEFAULT 'news'"),
    ),
}


def _load_json(raw: Any) -> Any:
    """库被手工改坏时不要让整个端点 500。"""
    try:
        return json.loads(raw)
    except (TypeError, ValueError):
        return raw


def _now() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _now_iso() -> str:
    """UTC ISO8601（带 Z）：通知要由浏览器解析相对时间，不能丢时区信息。"""
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _now_utc() -> str:
    """WP4 新表/新列统一时间：RFC3339 UTC 带毫秒 Z（字符串字典序即时间序）。"""
    return analysis_contract.format_utc()


# --- WP3 fix M3: unified paused-job contract -------------------------------
PAUSED_JOB_CATEGORIES = ("circuit_open", "budget", "kill_switch")
PAUSED_JOB_ERROR_PREFIXES = ("LLMCircuitOpen", "LLMBudgetExceeded", "LLMKillSwitch")
PAUSED_ERROR_PREFIX_MAP = {
    "circuit_open": "LLMCircuitOpen",
    "budget": "LLMBudgetExceeded",
    "kill_switch": "LLMKillSwitch",
}


def is_paused_job(status: Any, error: Any = "", error_category: Any = "") -> bool:
    """Single paused-job predicate shared by projection/recovery/resume/stale cleanup."""
    if str(status or "") != "queued":
        return False
    category = str(error_category or "")
    message = str(error or "")
    return category in PAUSED_JOB_CATEGORIES or message.startswith(
        PAUSED_JOB_ERROR_PREFIXES
    )


def is_auto_recoverable_paused_job(
    status: Any, error: Any = "", error_category: Any = ""
) -> bool:
    """Auto-resume applies to budget/circuit pause only; kill switch is manual."""
    if not is_paused_job(status, error, error_category):
        return False
    category = str(error_category or "")
    message = str(error or "")
    if category == "kill_switch" or message.startswith("LLMKillSwitch"):
        return False
    return True


def pause_error_prefix(error_category: Any) -> str:
    return PAUSED_ERROR_PREFIX_MAP.get(str(error_category or ""), "")


_UNSET = object()


def _ensure_norm_func(conn: sqlite3.Connection) -> None:
    """Register `search._norm` as the SQL function `py_norm`.

    Idempotent and cheap: `create_function` overwrites, so calling it per query is
    harmless. Registering here (not in connect()) keeps the dependency one-way -- a
    connection used only for reads never pays for it, and the function always matches
    whatever `search._norm` currently does, including future changes to WS_CHARS.
    """
    conn.create_function(_NORM_FUNC, 1, lambda value: search_mod._norm(value or ""), deterministic=True)


def is_readonly_error(exc: sqlite3.OperationalError) -> bool:
    """只读库造成的写入失败（部署形态差异，不是错误）。"""
    message = str(exc).lower()
    return "readonly" in message or "read-only" in message


def connect(db_path: Path, *, busy_timeout_ms: int = 30000) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=30.0)
    conn.row_factory = sqlite3.Row
    # Set the caller's timeout BEFORE the WAL switch: PRAGMA journal_mode=WAL is
    # a write and used to wait the hard-coded 30s before _write_conn's 3s /
    # _record_search_quietly's 200ms caps could take effect.
    conn.execute(f"PRAGMA busy_timeout={int(busy_timeout_ms)}")
    # Windows Docker 的 bind mount 上 SQLite 每次新连接都要走 9p/virtiofs 读取；
    # mmap 把文件映射进进程地址空间，检索型查询（正文归一列）实测快 4 倍以上。
    # 容量按库文件上限设置，超出部分 SQLite 会自动退回普通读。
    conn.execute("PRAGMA mmap_size=268435456")
    mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
    if str(mode).lower() != "wal":
        try:
            conn.execute("PRAGMA journal_mode=WAL")
        except sqlite3.OperationalError as exc:
            # 切 WAL 是一次写操作：库文件只读、或库正被别的连接持写锁时都会失败。
            #
            # 原来这里让异常直接冒泡，后果是所有走 db.connect 的路径都挂掉——不只是
            # 写，连 /v1/auth 中间件和 GET /v1/search 都变成 500。只读部署（把
            # insight.db 只读挂载）本来是合法形态，不该因为「切不了 WAL」就整个不可用。
            #
            # 退回原有 journal 模式继续用：只读场景下 DELETE 模式完全够用；真正的
            # 写操作会在执行时给出它自己的错误，那时再按各自语义处理（见
            # main._record_search_quietly 与写端点的 503）。锁争用同理——让调用方
            # 决定是重试还是降级，而不是在建立连接这一步就统一判死。
            message = str(exc).lower()
            if is_readonly_error(exc):
                LOG.debug("数据库只读，跳过 WAL 切换：%s", exc)
            elif "locked" in message or "busy" in message:
                LOG.debug("数据库繁忙，跳过 WAL 切换：%s", exc)
            else:
                LOG.warning("切换 WAL 失败（%s）：%s", type(exc).__name__, exc)
    return conn


def init_db(db_path: Path) -> None:
    # sqlite3 的上下文管理器只 commit/rollback、不 close，必须用 closing 兜住句柄
    with closing(connect(db_path)) as conn:
        try:
            conn.executescript(SCHEMA_SQL)
            # 8 个 uvicorn worker 会同时首次启动：必须先拿 SQLite 写锁，再读列名并
            # ALTER，否则多个进程同时读到旧 schema，后到的进程会 duplicate column。
            _migrate_columns(conn)
            _backfill_ingest_seq_state(conn)
            _ensure_norm_version(conn)
            # 回填按块独立加写锁：大库首次启动时不能把全表扫描塞进 ALTER 的写锁，
            # 否则其他 worker 会在 busy_timeout 内等不到锁。
            _backfill_norms(conn)
            conn.executescript(_POST_MIGRATION_SQL)
            conn.commit()
            try:
                namespace_guard.ensure_namespace_binding(
                    conn, analysis_contract.configured_namespace()
                )
            except namespace_guard.NamespaceBindingError as exc:
                if exc.readonly and exc.reason == namespace_guard.REASON_MISSING:
                    LOG.error(
                        "数据库只读且 namespace 尚未绑定（%s）：读服务继续，写操作 fail-closed；"
                        "请先在可写副本完成迁移。",
                        exc.reason,
                    )
                    return
                raise
        except sqlite3.OperationalError as exc:
            # init_db 在 lifespan 里，异常冒泡会让整个服务起不来。只读部署是合法形态
            # （库文件只读挂载）：schema 齐全时 DDL 全是空操作，实测
            # CREATE TABLE IF NOT EXISTS 与 ADD COLUMN 探测在只读库上都不抛；会抛的是
            # 「文件只读且 schema 落后」（ALTER 要写）或回填要写。
            #
            # 这里不能无条件放行：schema 落后又迁移不了时，检索会在请求期才炸
            # `no such column: a.title_norm`，而 /health 一直是 200，故障被推迟到最难
            # 排查的地方。只有确认列齐全才降级为「只读服务」，否则启动即失败并说清修法。
            if not is_readonly_error(exc):
                raise
            missing = _missing_schema(conn)
            identity_missing = f"表 {namespace_guard.IDENTITY_TABLE}"
            missing = [item for item in missing if item != identity_missing]
            if missing:
                LOG.error(
                    "数据库只读且 schema 落后，缺少 %s：无法提供服务。"
                    "请先以可写方式启动一次完成迁移，再切回只读挂载。",
                    ", ".join(missing),
                )
                raise RuntimeError(
                    "只读数据库 schema 落后，缺少: " + ", ".join(missing)
                ) from exc
            if _norm_version(conn) < _NORM_VERSION:
                LOG.error(
                    "数据库只读且检索归一版本落后（%d < %d）；旧缓存会漏检含新增空白的文章。"
                    "请先以可写方式启动一次完成重建，再切回只读挂载。",
                    _norm_version(conn),
                    _NORM_VERSION,
                )
                raise RuntimeError(
                    "只读数据库检索归一版本落后，请先以可写方式启动一次完成重建"
                ) from exc
            if identity_missing in _missing_schema(conn):
                LOG.error(
                    "只读旧库缺少 %s：readiness 将报告 %s，请先在可写副本升级。",
                    namespace_guard.IDENTITY_TABLE,
                    namespace_guard.REASON_MISSING,
                )
            LOG.debug("数据库只读，跳过 schema 初始化：%s", exc)
            return


def _backfill_ingest_seq_state(conn: sqlite3.Connection) -> None:
    """幂等回填 WP2 水位表：仅当库里已存在带 source_seq 的 accepted/duplicate 行。

    正常旧库引用升级后 source_seq 全为 NULL，探测即早退（只读部署不写任何字节）。
    每个 (namespace, article_id) 取最高 source_seq 的事件写入水位；已有水位不覆盖。
    """
    try:
        probe = conn.execute(
            "SELECT 1 FROM ingest_events e"
            " WHERE e.source_seq IS NOT NULL"
            " AND e.status IN ('accepted','duplicate')"
            " AND e.source_seq = ("
            "   SELECT MAX(e2.source_seq) FROM ingest_events e2"
            "   WHERE e2.namespace = e.namespace AND e2.article_id = e.article_id"
            "   AND e2.source_seq IS NOT NULL"
            "   AND e2.status IN ('accepted','duplicate')"
            " )"
            " AND NOT EXISTS ("
            "   SELECT 1 FROM ingest_article_seq_state s"
            "   WHERE s.namespace = e.namespace AND s.article_id = e.article_id"
            " )"
            " LIMIT 1"
        ).fetchone()
    except sqlite3.OperationalError:
        return
    if probe is None:
        return
    conn.execute("BEGIN IMMEDIATE")
    try:
        rows = conn.execute(
            "SELECT e.namespace, e.article_id, e.source_seq, e.event_id,"
            " e.content_hash, e.hash_version, e.received_at"
            " FROM ingest_events e"
            " WHERE e.source_seq IS NOT NULL AND e.status IN ('accepted','duplicate')"
            " AND e.source_seq = ("
            "   SELECT MAX(e2.source_seq) FROM ingest_events e2"
            "   WHERE e2.namespace = e.namespace AND e2.article_id = e.article_id"
            "   AND e2.source_seq IS NOT NULL"
            "   AND e2.status IN ('accepted','duplicate')"
            " )"
            " ORDER BY e.rowid ASC"
        ).fetchall()
        for row in rows:
            conn.execute(
                "INSERT OR IGNORE INTO ingest_article_seq_state"
                " (namespace, article_id, max_accepted_seq, max_seq_event_id,"
                "  max_seq_content_hash, max_seq_hash_version, updated_at)"
                " VALUES (?,?,?,?,?,?,?)",
                (
                    row["namespace"],
                    row["article_id"],
                    int(row["source_seq"]),
                    row["event_id"],
                    row["content_hash"],
                    row["hash_version"],
                    row["received_at"] or _now_utc(),
                ),
            )
        conn.commit()
    except BaseException:
        conn.rollback()
        raise


def _missing_columns(
    conn: sqlite3.Connection, table: str = "analyzed_articles"
) -> list[str]:
    """现有 schema 还缺哪些 _ADDED_COLUMNS 里的列。

    只读库上 ALTER 必然失败，所以「跳过迁移继续只读服务」必须先证明 schema 齐全，
    否则检索会在请求期才炸 `no such column`（健康检查却是绿的）。
    """
    if table not in _TABLE_ADDED_COLUMNS:
        return []
    existing = {row["name"] for row in conn.execute(f"PRAGMA table_info({table})")}
    return [
        f"{table}.{column}"
        for column, _ in _TABLE_ADDED_COLUMNS[table]
        if column not in existing
    ]


# 建表语句里的表名：`CREATE TABLE IF NOT EXISTS xxx (`。只从 SCHEMA_SQL 取，不另立一份
# 清单——否则新增表时这里会忘记同步，校验就成了假的安全感。
_SCHEMA_TABLES: tuple[str, ...] = tuple(
    re.findall(r"CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+(\w+)", SCHEMA_SQL, re.IGNORECASE)
)

# 必需索引同样从 _POST_MIGRATION_SQL 取，不另立第二份清单：新增索引忘记同步校验
# 时只读部署会静默带病（索引缺失→TEMP B-TREE/全表扫描），这里让校验自动覆盖。
_REQUIRED_INDEXES: tuple[str, ...] = tuple(
    re.findall(
        r"CREATE\s+INDEX\s+IF\s+NOT\s+EXISTS\s+(\w+)",
        _POST_MIGRATION_SQL,
        re.IGNORECASE,
    )
)


def _missing_schema(conn: sqlite3.Connection) -> list[str]:
    """只读库上还缺哪些表 / 列 / 必需索引。

    只检查列是不够的：缺表时 `CREATE TABLE IF NOT EXISTS` 同样要写，只读下会抛，
    而旧实现只看 analyzed_articles 的列就直接放行——随后查询 `sites` 报
    `no such table`，和缺列一样把故障推迟到请求期。
    缺索引不会让查询报错，只会退化成全表扫描/TEMP B-TREE（性能静默劣化）；
    只读部署无法在启动时 CREATE INDEX，所以必须像缺列一样快速失败并指出索引名。
    """
    missing: list[str] = []
    existing_tables = {
        row["name"]
        for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
    }
    missing.extend(f"表 {table}" for table in _SCHEMA_TABLES if table not in existing_tables)
    for table in _TABLE_ADDED_COLUMNS:
        if table in existing_tables:
            missing.extend(f"列 {column}" for column in _missing_columns(conn, table))
    existing_indexes = {
        row["name"]
        for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'index'")
    }
    missing.extend(
        f"索引 {name}" for name in _REQUIRED_INDEXES if name not in existing_indexes
    )
    return missing


def _migrate_columns(conn: sqlite3.Connection) -> None:
    """Idempotent ADD COLUMN for databases created before a column existed.

    SQLite has no ALTER TABLE ... IF NOT EXISTS, so the existing column set is
    read first; adding a column that already exists is the only failure mode
    worth avoiding and it is cheapest to avoid by inspection.

    先用 BEGIN IMMEDIATE 拿写锁再看列清单：多 worker 同时首次启动时，没有
    这把锁会出现「都读到旧 schema，第二个 ALTER 报 duplicate column」。
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        for table, columns in _TABLE_ADDED_COLUMNS.items():
            existing = {
                row["name"] for row in conn.execute(f"PRAGMA table_info({table})")
            }
            if not existing:
                continue
            for column, decl in columns:
                if column in existing:
                    continue
                conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {decl}")
                LOG.info("已为 %s 补列: %s", table, column)
        conn.commit()
    except BaseException:
        conn.rollback()
        raise


def _norm_version(conn: sqlite3.Connection) -> int:
    try:
        return int(conn.execute("PRAGMA user_version").fetchone()[0])
    except (sqlite3.Error, TypeError, ValueError):
        return 0


def _ensure_norm_version(conn: sqlite3.Connection) -> None:
    """Invalidate persisted norm columns when the normalization algorithm changes."""
    if _norm_version(conn) >= _NORM_VERSION:
        return
    conn.execute("BEGIN IMMEDIATE")
    try:
        while True:
            cur = conn.execute(
                """UPDATE analyzed_articles SET title_norm = NULL, body_norm = NULL
                   WHERE rowid IN (
                       SELECT rowid FROM analyzed_articles
                       WHERE title_norm IS NOT NULL OR body_norm IS NOT NULL LIMIT 500
                   )"""
            )
            conn.commit()
            if cur.rowcount == 0:
                break
        conn.execute(f"PRAGMA user_version = {_NORM_VERSION}")
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    LOG.info("检索归一版本升级到 %d：已清空旧 title_norm/body_norm 待回填", _NORM_VERSION)


def _backfill_norms(conn: sqlite3.Connection) -> None:
    """一次性补齐历史行的检索归一列；之后每次启动只做一次廉价探测。"""
    # 不要先 fetchall：回填完成后探测也要扫 60MB 正文列，8 worker 冷启动会叠加。
    # 先用 LIMIT 1 早退，有候选时才真正取行。
    probe = conn.execute(
        "SELECT 1 FROM analyzed_articles"
        " WHERE title_norm IS NULL OR (body_norm IS NULL AND body IS NOT NULL AND body <> '')"
        " LIMIT 1"
    ).fetchone()
    if probe is None:
        return
    chunk_size = 500
    filled = 0
    while True:
        # 分块重新拿写锁：单块只锁很短时间，其他 worker 不会因为全表回填
        # 在 busy_timeout=30s 内启动失败。重复扫描由 NULL 条件天然幂等。
        conn.execute("BEGIN IMMEDIATE")
        try:
            rows = conn.execute(
                "SELECT article_id, title, body FROM analyzed_articles"
                " WHERE title_norm IS NULL"
                "    OR (body_norm IS NULL AND body IS NOT NULL AND body <> '')"
                " LIMIT ?",
                (chunk_size,),
            ).fetchall()
            if not rows:
                conn.commit()
                return
            conn.executemany(
                "UPDATE analyzed_articles SET title_norm = ?, body_norm = ? WHERE article_id = ?",
                [
                    (
                        search_mod._norm(row["title"] or ""),
                        search_mod._norm(row["body"]) if row["body"] else None,
                        row["article_id"],
                    )
                    for row in rows
                ],
            )
            conn.commit()
        except BaseException:
            conn.rollback()
            raise
        filled += len(rows)
        if len(rows) < chunk_size:
            LOG.info("已回填 %d 行检索归一列", filled)
            return


def save_analysis(
    conn: sqlite3.Connection,
    *,
    article_id: str,
    source: str,
    url: str,
    title: str,
    published_at: str | None,
    published_at_utc: str | None,
    content_length: int,
    tag_engine: str,
    extract_engine: str,
    tags: Iterable[tuple[str, float, str, str]],
    extractions: Iterable[tuple[str, str, Any, str, float, bool]],
    category: str = "",
    category_confidence: float | None = None,
    category_engine: str = "",
    industry: str = "",
    industry_confidence: float | None = None,
    industry_engine: str = "",
    relevance_score: float | None = None,
    relevance_engine: str = "",
    relevance_reason: str = "",
    value_result: dict[str, Any] | None = None,
    body: str | None = None,
    body_html: str | None = None,
    engine_metadata: dict[str, Any] | None = None,
    commit: bool = True,
    namespace: str | None = None,
) -> None:
    """Replace any previous analysis for this article (idempotent re-runs).

    使用 SAVEPOINT 而不是整库 rollback：批量写入时一篇失败只回滚这一篇，
    不能让同一批里已经写好的文章被调用方的下一次 commit 连带回滚。
    commit=False 供批量事务使用，由调用方统一提交。
    """
    namespace_guard.ensure_namespace_binding(
        conn, namespace if namespace is not None else analysis_contract.configured_namespace()
    )
    body_html = html_sanitize.sanitize_body_html(body_html)
    engine_metadata_json = (
        json.dumps(engine_metadata, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        if engine_metadata is not None
        else None
    )
    now = _now()
    # SAVEPOINT 在无外层事务时是“最外层”，RELEASE 会立即提交；
    # commit=False 的批量场景必须先显式开事务，否则批量提交退化为逐篇提交。
    if not commit and not conn.in_transaction:
        conn.execute("BEGIN")
    conn.execute("SAVEPOINT save_analysis")
    try:
        _replace_analysis(
            conn,
            article_id=article_id,
            source=source,
            url=url,
            title=title,
            published_at=published_at,
            published_at_utc=published_at_utc,
            content_length=content_length,
            tag_engine=tag_engine,
            extract_engine=extract_engine,
            tags=tags,
            extractions=extractions,
            category=category,
            category_confidence=category_confidence,
            category_engine=category_engine,
            industry=industry,
            industry_confidence=industry_confidence,
            industry_engine=industry_engine,
            relevance_score=relevance_score,
            relevance_engine=relevance_engine,
            relevance_reason=relevance_reason,
            body=body,
            body_html=body_html,
            engine_metadata_json=engine_metadata_json,
            now=now,
        )
        if value_result is not None:
            # 价值分 v2 与文章分析在同一 SAVEPOINT 内落库（版本表 + 主表物化列）。
            save_value_score(conn, article_id=article_id, result=value_result, commit=False)
        else:
            # 重分析未产出 v2（评分异常/本次未计算）：清掉当前版本与物化列，避免旧价值分
            # 挂到新正文/新分类上；旧 relevance_* 不动，下次 backfill-value 会重算缺失项。
            conn.execute(
                "DELETE FROM article_value_scores WHERE article_id = ? AND score_version = ?",
                (article_id, VALUE_SCORE_VERSION),
            )
            conn.execute(
                "UPDATE analyzed_articles SET value_score = NULL, value_band = NULL,"
                " category_fit = NULL, value_engine = NULL, value_reason = NULL,"
                " value_score_version = NULL WHERE article_id = ?",
                (article_id,),
            )
    except Exception:
        conn.execute("ROLLBACK TO save_analysis")
        conn.execute("RELEASE save_analysis")
        raise
    else:
        conn.execute("RELEASE save_analysis")
        if commit:
            conn.commit()


def merge_engine_metadata(
    conn: sqlite3.Connection,
    *,
    article_id: str,
    stage: str,
    metadata: dict[str, Any],
    commit: bool = False,
) -> bool:
    """Merge one stage's traceability metadata into analyzed_articles.

    Used by backfill paths so formal engine columns and engine_metadata_json stay
    consistent; other stages/dimensions are preserved.
    """
    namespace_guard.ensure_namespace_binding(conn, analysis_contract.configured_namespace())
    row = conn.execute(
        "SELECT engine_metadata_json FROM analyzed_articles WHERE article_id = ?",
        (article_id,),
    ).fetchone()
    if row is None:
        return False
    raw = row["engine_metadata_json"] if "engine_metadata_json" in row.keys() else row[0]
    try:
        parsed = json.loads(raw) if raw else {}
    except (TypeError, ValueError):
        parsed = {}
    if not isinstance(parsed, dict):
        parsed = {}
    if stage == "classify" and isinstance(metadata, dict):
        # Drop legacy flat category/industry keys so they cannot contradict
        # the dimension-scoped classify metadata written below.
        parsed.pop("category", None)
        parsed.pop("industry", None)
        existing = parsed.get("classify")
        dims = dict(existing) if isinstance(existing, dict) else {}
        for dim, value in metadata.items():
            if isinstance(value, dict):
                dims[str(dim)] = value
        parsed["classify"] = dims
    else:
        parsed[stage] = dict(metadata) if isinstance(metadata, dict) else metadata
    conn.execute(
        "UPDATE analyzed_articles SET engine_metadata_json = ? WHERE article_id = ?",
        (
            json.dumps(parsed, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
            article_id,
        ),
    )
    if commit:
        conn.commit()
    return True


def _replace_analysis(
    conn: sqlite3.Connection,
    *,
    article_id: str,
    source: str,
    url: str,
    title: str,
    published_at: str | None,
    published_at_utc: str | None,
    content_length: int,
    tag_engine: str,
    extract_engine: str,
    tags: Iterable[tuple[str, float, str, str]],
    extractions: Iterable[tuple[str, str, Any, str, float, bool]],
    category: str,
    category_confidence: float | None,
    category_engine: str,
    industry: str,
    industry_confidence: float | None,
    industry_engine: str,
    relevance_score: float | None,
    relevance_engine: str,
    relevance_reason: str,
    body: str | None,
    body_html: str | None,
    engine_metadata_json: str | None,
    now: str,
) -> None:
    title_norm = search_mod._norm(title or "")
    body_norm = search_mod._norm(body) if body else None
    conn.execute(
        """
        INSERT INTO analyzed_articles
            (article_id, source, url, title, published_at, published_at_utc,
             content_length, body, body_html, title_norm, body_norm,
             category, category_confidence, category_engine,
             industry, industry_confidence, industry_engine,
             relevance_score, relevance_engine, relevance_reason,
             tag_engine, extract_engine, analyzed_at, engine_metadata_json)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(article_id) DO UPDATE SET
            source=excluded.source, url=excluded.url, title=excluded.title,
            published_at=excluded.published_at, published_at_utc=excluded.published_at_utc,
            content_length=excluded.content_length,
            -- 正文只在本次真的拿到时覆盖：早期行 body 为 NULL，重新分析若上游没返回正文
            -- （详情接口抖动、正文为空），不能被写成 NULL/空串，否则检索会静默丢文章。
            body         = COALESCE(NULLIF(excluded.body, ''), analyzed_articles.body),
            body_html    = COALESCE(NULLIF(excluded.body_html, ''), analyzed_articles.body_html),
            title_norm   = excluded.title_norm,
            body_norm    = COALESCE(NULLIF(excluded.body_norm, ''), analyzed_articles.body_norm),
            -- 空值表示「这次没做分类」（旧版本重跑、categories.json 被移走后退回单级打标），
            -- 不能拿它覆盖库里已有的分类；明确判成 other 时 category='other'，不是空值，会正常写入。
            category            = COALESCE(excluded.category, analyzed_articles.category),
            category_confidence = COALESCE(excluded.category_confidence, analyzed_articles.category_confidence),
            category_engine     = COALESCE(NULLIF(excluded.category_engine, ''), analyzed_articles.category_engine),
            industry            = COALESCE(excluded.industry, analyzed_articles.industry),
            industry_confidence = COALESCE(excluded.industry_confidence, analyzed_articles.industry_confidence),
            industry_engine     = COALESCE(NULLIF(excluded.industry_engine, ''), analyzed_articles.industry_engine),
            -- 评分失败（None）不能把上一次的有效分数抹掉；0 分是有效值，照常写入。
            relevance_score     = COALESCE(excluded.relevance_score, analyzed_articles.relevance_score),
            relevance_engine    = COALESCE(NULLIF(excluded.relevance_engine, ''), analyzed_articles.relevance_engine),
            relevance_reason    = COALESCE(NULLIF(excluded.relevance_reason, ''), analyzed_articles.relevance_reason),
            tag_engine=excluded.tag_engine,
            extract_engine=excluded.extract_engine, analyzed_at=excluded.analyzed_at,
            engine_metadata_json=COALESCE(
                excluded.engine_metadata_json, analyzed_articles.engine_metadata_json
            )
        """,
        (article_id, source, url, title, published_at, published_at_utc,
         content_length, body, body_html, title_norm, body_norm,
         category or None, category_confidence, category_engine,
         industry or None, industry_confidence, industry_engine,
         relevance_score, relevance_engine or None, relevance_reason or None,
         tag_engine, extract_engine, now, engine_metadata_json),
    )
    conn.execute("DELETE FROM article_tags WHERE article_id = ?", (article_id,))
    conn.executemany(
        "INSERT INTO article_tags (article_id, tag, confidence, evidence, engine) VALUES (?,?,?,?,?)",
        [(article_id, tag, conf, evidence, engine) for tag, conf, evidence, engine in tags],
    )
    conn.execute("DELETE FROM extractions WHERE article_id = ?", (article_id,))
    conn.executemany(
        """INSERT INTO extractions
           (article_id, schema_id, field, value_json, raw_text, confidence, verified)
           VALUES (?,?,?,?,?,?,?)""",
        [
            (article_id, schema_id, fname, json.dumps(value, ensure_ascii=False), raw, conf, int(verified))
            for schema_id, fname, value, raw, conf, verified in extractions
        ],
    )


def is_analyzed(conn: sqlite3.Connection, article_id: str) -> bool:
    row = conn.execute("SELECT 1 FROM analyzed_articles WHERE article_id = ?", (article_id,)).fetchone()
    return row is not None


def analyzed_ids(conn: sqlite3.Connection) -> set[str]:
    """一次取全量已分析 ID，避免 10000 篇时逐篇 SELECT。"""
    return {
        str(row[0])
        for row in conn.execute("SELECT article_id FROM analyzed_articles").fetchall()
    }


def analyzed_categories(conn: sqlite3.Connection) -> dict[str, str]:
    """已入库文章的非空大类 {article_id: category}。

    categories.json 缺失时（降级重跑）流水线没有本次分类，但写入端会保留
    历史 category；抽取路由需要沿用同一类别，否则会按标签路由写入与保留
    类别不一致的抽取结果。
    """
    return {
        str(row[0]): str(row[1])
        for row in conn.execute(
            "SELECT article_id, category FROM analyzed_articles"
            " WHERE category IS NOT NULL AND category <> ''"
        ).fetchall()
    }


def record_run_start(conn: sqlite3.Connection, mode: str) -> int:
    namespace_guard.ensure_namespace_binding(conn, analysis_contract.configured_namespace())
    cur = conn.execute("INSERT INTO runs (started_at, mode) VALUES (?,?)", (_now(), mode))
    conn.commit()
    # lastrowid 在 sqlite3 的类型存根里是 int | None；INSERT 成功后必然有值。
    assert cur.lastrowid is not None
    return cur.lastrowid


def record_run_finish(
    conn: sqlite3.Connection,
    run_id: int,
    *,
    scanned: int,
    analyzed: int,
    skipped: int,
    errors: int,
    detail: str = "",
) -> None:
    namespace_guard.ensure_namespace_binding(conn, analysis_contract.configured_namespace())
    conn.execute(
        "UPDATE runs SET finished_at=?, scanned=?, analyzed=?, skipped=?, errors=?, detail=? WHERE id=?",
        (_now(), scanned, analyzed, skipped, errors, detail[:2000], run_id),
    )
    conn.commit()


# ------------------------------------------------------------------ jobs
def create_analysis_job(
    conn: sqlite3.Connection, *, job_id: str, payload: dict[str, Any], commit: bool = True
) -> None:
    namespace_guard.ensure_namespace_binding(conn, analysis_contract.configured_namespace())
    conn.execute(
        "INSERT INTO analysis_jobs (id, status, payload, created_at) VALUES (?,?,?,?)",
        (job_id, "queued", json.dumps(payload, ensure_ascii=False, sort_keys=True), _now()),
    )
    if commit:
        conn.commit()


def update_analysis_job(
    conn: sqlite3.Connection,
    job_id: str,
    *,
    status: str | None = None,
    result: dict[str, Any] | None = None,
    error: str | None = None,
    started: bool = False,
    finished: bool = False,
    analysis_run_id: int | None = None,
    heartbeat: bool = False,
    retry_after_at: str | None | object = _UNSET,
    error_category: str | None = None,
    partial: bool | None = None,
    degraded: bool | None = None,
    progress: dict[str, Any] | None = None,
    recovery_attempts: int | None = None,
    last_recovery_at: str | None | object = _UNSET,
    enqueue_complete: int | None = None,
    allowed_statuses: tuple[str, ...] | None = None,
    commit: bool = True,
) -> bool:
    sets: list[str] = []
    args: list[Any] = []
    if status is not None:
        sets.append("status = ?")
        args.append(status)
    if result is not None:
        sets.append("result = ?")
        args.append(json.dumps(result, ensure_ascii=False))
    if error is not None:
        sets.append("error = ?")
        args.append(error[:2000])
    if started:
        sets.append("started_at = ?")
        args.append(_now())
    if finished:
        sets.append("finished_at = ?")
        args.append(_now())
    if analysis_run_id is not None:
        sets.append("analysis_run_id = ?")
        args.append(int(analysis_run_id))
    if heartbeat:
        sets.append("heartbeat_at = ?")
        args.append(_now_utc())
    if retry_after_at is not _UNSET:
        sets.append("retry_after_at = ?")
        args.append(None if retry_after_at in (None, "") else str(retry_after_at))
    if error_category is not None:
        sets.append("error_category = ?")
        args.append(error_category or None)
    if partial is not None:
        sets.append("partial = ?")
        args.append(1 if partial else 0)
    if degraded is not None:
        sets.append("degraded = ?")
        args.append(1 if degraded else 0)
    if progress is not None:
        sets.append("progress_json = ?")
        args.append(json.dumps(progress, ensure_ascii=False, sort_keys=True))
    if recovery_attempts is not None:
        sets.append("recovery_attempts = ?")
        args.append(int(recovery_attempts))
    if last_recovery_at is not _UNSET:
        sets.append("last_recovery_at = ?")
        args.append(last_recovery_at or None)
    if enqueue_complete is not None:
        sets.append("enqueue_complete = ?")
        args.append(int(enqueue_complete))
    if not sets:
        return False
    where = "id = ?"
    args.append(job_id)
    if allowed_statuses:
        placeholders = ",".join("?" for _ in allowed_statuses)
        where += f" AND status IN ({placeholders})"
        args.extend(allowed_statuses)
    cur = conn.execute(f"UPDATE analysis_jobs SET {', '.join(sets)} WHERE {where}", args)
    if commit:
        conn.commit()
    return cur.rowcount > 0


def _job_row(row: sqlite3.Row) -> dict[str, Any]:
    item = dict(row)
    for key in ("payload", "result"):
        if item.get(key):
            item[key] = _load_json(item[key])
    return item


def _enrich_jobs(
    conn: sqlite3.Connection, jobs: list[dict[str, Any]], *, max_attempts: int = 3
) -> list[dict[str, Any]]:
    """Append WP4 compatibility fields in batch (runs IN + stages IN, no per-job N+1)."""
    if not jobs:
        return []
    items: list[dict[str, Any]] = []
    base_progress: list[dict[str, Any] | None] = []
    attempts_default: dict[str, Any] = {
        "max_attempts": int(max_attempts),
        "max_retry_count": 0,
        "total_retries": 0,
        "provider_attempts": 0,
        "budget_deferrals": 0,
    }
    run_ids: list[int] = []
    for row in jobs:
        item = dict(row)
        raw_progress = item.pop("progress_json", None)
        progress_payload: dict[str, Any] | None = None
        if raw_progress:
            try:
                parsed = json.loads(raw_progress)
                if isinstance(parsed, dict):
                    progress_payload = parsed
            except (TypeError, ValueError):
                progress_payload = None
        item.setdefault("analysis_run_id", None)
        item.setdefault("heartbeat_at", None)
        item.setdefault("retry_after_at", None)
        item.setdefault("error_category", None)
        item.setdefault("run_uid", None)
        item["partial"] = bool(item.get("partial"))
        item["degraded"] = bool(item.get("degraded"))
        run_id = item.get("analysis_run_id")
        if run_id is not None:
            run_ids.append(int(run_id))
        items.append(item)
        base_progress.append(progress_payload)
    run_map: dict[int, sqlite3.Row] = {}
    if run_ids:
        unique_runs = sorted(set(run_ids))
        placeholders = ",".join("?" for _ in unique_runs)
        try:
            for run in conn.execute(
                "SELECT id, run_uid, heartbeat_at, error_category, retry_after_at"
                f" FROM analysis_runs WHERE id IN ({placeholders})",
                tuple(unique_runs),
            ).fetchall():
                run_map[int(run["id"])] = run
        except sqlite3.Error:
            run_map = {}
    progress_map: dict[int, dict[str, Any]] = {}
    if run_ids:
        try:
            from app import stage_queue

            progress_map = stage_queue.load_run_progress_many(
                conn, run_ids, max_attempts=max_attempts
            )
        except Exception:
            progress_map = {}
    now_utc = dt.datetime.now(dt.timezone.utc)
    for item, initial_progress in zip(items, base_progress, strict=True):
        progress_payload = initial_progress
        attempts_payload = {**attempts_default, "by_category": {}}
        run_id = item.get("analysis_run_id")
        info: dict[str, Any] | None = None
        if run_id is not None:
            run = run_map.get(int(run_id))
            if run is not None:
                item["run_uid"] = run["run_uid"]
                if item.get("heartbeat_at") is None:
                    item["heartbeat_at"] = run["heartbeat_at"]
                if not item.get("error_category"):
                    item["error_category"] = run["error_category"]
                if item.get("retry_after_at") is None and run["retry_after_at"]:
                    item["retry_after_at"] = run["retry_after_at"]
            info = progress_map.get(int(run_id))
            if info and info.get("total", 0) > 0:
                progress_payload = info["progress"]
                attempts_payload = info["attempts"]
                prog = info["progress"]
                if int(prog.get("failed") or 0) > 0 and (
                    int(prog.get("succeeded") or 0) + int(prog.get("skipped") or 0)
                ) > 0:
                    item["partial"] = True
                if int(info.get("degraded") or 0) > 0:
                    item["degraded"] = True
                if item.get("retry_after_at") is None:
                    item["retry_after_at"] = info.get("retry_after_at")
        item["progress"] = progress_payload
        item["attempts"] = attempts_payload
        job_status = str(item.get("status") or "")
        job_error = str(item.get("error") or "")
        job_category = str(item.get("error_category") or "")
        paused = is_paused_job(job_status, job_error, job_category)
        derived_from = "job_row"
        projection_paused = False
        if job_status == "cancelled":
            if info and int(info.get("total") or 0) > 0:
                derived_from = "stage_queue"
            projection_state = "cancelled"
        elif info and int(info.get("total") or 0) > 0:
            # WP3 fix S1: durable stage facts take priority over a stale paused job row.
            derived_from = "stage_queue"
            prog = info.get("progress") or {}
            running = int(prog.get("running") or 0)
            pending = int(prog.get("queued") or 0) + int(prog.get("retryable") or 0)
            failed_stages = int(prog.get("failed") or 0)
            cancelled_stages = int(prog.get("cancelled") or 0)
            done_stages = int(prog.get("succeeded") or 0) + int(prog.get("skipped") or 0)
            if running > 0:
                projection_state = "running"
            elif pending > 0:
                if paused:
                    projection_state = "paused"
                    projection_paused = True
                else:
                    projection_state = "queued"
            elif failed_stages > 0:
                projection_state = "partial" if done_stages > 0 else "failed"
            elif cancelled_stages > 0:
                projection_state = "cancelled"
            elif int(info.get("degraded") or 0) > 0:
                projection_state = "degraded"
            else:
                projection_state = "succeeded"
        elif paused:
            projection_state = "paused"
            projection_paused = True
        elif job_status == "succeeded":
            if item.get("partial"):
                projection_state = "partial"
            elif item.get("degraded"):
                projection_state = "degraded"
            else:
                projection_state = "succeeded"
        elif job_status == "failed":
            projection_state = "failed"
        elif job_status == "running":
            projection_state = "running"
        else:
            projection_state = "queued"
        item["projection"] = {
            "state": projection_state,
            "derived_from": derived_from,
            "partial": bool(item.get("partial")) or projection_state == "partial",
            "degraded": bool(item.get("degraded")) or projection_state == "degraded",
            "paused": projection_paused,
            "retry_after_at": item.get("retry_after_at"),
            "next_retry_at": (info or {}).get("retry_after_at"),
            "stage_counts": (progress_payload or {}).get("by_stage") if progress_payload else None,
            "progress": progress_payload,
        }
        retry_after_seconds: int | None = None
        retry_at = item.get("retry_after_at")
        if retry_at:
            parsed_time = analysis_contract.parse_utc(retry_at)
            if parsed_time is not None:
                delta = (parsed_time - now_utc).total_seconds()
                retry_after_seconds = max(0, int(math.ceil(delta)))
        item["retry_after_seconds"] = retry_after_seconds
    return items


def _enrich_job(
    conn: sqlite3.Connection, row: dict[str, Any], *, max_attempts: int = 3
) -> dict[str, Any]:
    return _enrich_jobs(conn, [row], max_attempts=max_attempts)[0]


def get_analysis_job(
    conn: sqlite3.Connection, job_id: str, *, max_attempts: int = 3
) -> dict[str, Any] | None:
    row = conn.execute("SELECT * FROM analysis_jobs WHERE id = ?", (job_id,)).fetchone()
    return _enrich_job(conn, _job_row(row), max_attempts=max_attempts) if row is not None else None


JOB_STATUSES = ("queued", "running", "succeeded", "failed", "cancelled")


def list_analysis_jobs_page(
    conn: sqlite3.Connection,
    limit: int = 20,
    *,
    offset: int = 0,
    status: str | None = None,
    max_attempts: int = 3,
) -> tuple[list[dict[str, Any]], int]:
    where = ""
    args: list[Any] = []
    if status:
        where = "WHERE status = ?"
        args.append(status)
    total = int(
        conn.execute(f"SELECT COUNT(*) FROM analysis_jobs {where}", args).fetchone()[0]
    )
    rows = conn.execute(
        f"SELECT * FROM analysis_jobs {where} ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?",
        [*args, limit, offset],
    ).fetchall()
    return _enrich_jobs(conn, [_job_row(r) for r in rows], max_attempts=max_attempts), total


def list_analysis_jobs(
    conn: sqlite3.Connection, limit: int = 20, *, max_attempts: int = 3
) -> list[dict[str, Any]]:
    items, _ = list_analysis_jobs_page(
        conn, limit, offset=0, status=None, max_attempts=max_attempts
    )
    return items


def find_active_job(
    conn: sqlite3.Connection, payload: dict[str, Any], *, max_attempts: int = 3
) -> dict[str, Any] | None:
    """Same-parameter queued/running job reuse: double-clicking POST must not burn tokens twice."""
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True)
    row = conn.execute(
        "SELECT * FROM analysis_jobs WHERE status IN ('queued','running') AND payload = ?"
        " ORDER BY created_at LIMIT 1",
        (raw,),
    ).fetchone()
    return _enrich_job(conn, _job_row(row), max_attempts=max_attempts) if row is not None else None


def count_active_analysis_jobs(conn: sqlite3.Connection) -> int:
    """queued + running：用于 POST /v1/jobs 的排队上限保护。"""
    row = conn.execute(
        "SELECT COUNT(*) FROM analysis_jobs WHERE status IN ('queued','running')"
    ).fetchone()
    return int(row[0])


def mark_stale_jobs_failed(
    conn: sqlite3.Connection, *, data_dir: str | Path | None = None
) -> int:
    """回收确实已无所属进程的 queued/running 作业，不能只看 status 就判中断。

    submit() 先把作业写成 queued，执行器之后才去拿 ANALYZE_LOCK。若在
    这个排队窗口用锁的归属粗略判定「进程重启」，活作业会被误标 failed。
    JobManager.submit() 为每个作业持有 .insight.job-<id>.lock 租约，直到
    终态写入后才释放：能拿到租约 → 所属进程已退出（OS 释放文件锁）→ 可回收；
    拿不到 → 所属进程还活着 → 跳过。
    """
    rows = conn.execute(
        "SELECT id, status, error, error_category, analysis_run_id FROM analysis_jobs"
        " WHERE status IN ('queued','running')"
    ).fetchall()
    if not rows:
        return 0
    if data_dir is None:
        # SQLite 可能把路径解析为真实路径，和 settings.data_dir 不一致；调用方
        # 有 settings 时应显式传入，保证与 submit() 用的是同一目录。
        db_file = conn.execute("PRAGMA database_list").fetchone()[2]
        if not db_file:  # 无文件库无从核对租约，宁可不动
            return 0
        data_dir = Path(db_file).parent
    lease_dir = Path(data_dir)
    marked = 0
    for row in rows:
        job_id = row["id"]
        # 预算 hard limit 主动暂停的作业保留可恢复的 queued 状态：不是崩溃遗留，
        # 进程重启时不应被 stale 回收改成 failed（等预算恢复后由恢复流程续跑）。
        if is_paused_job(row["status"], row["error"], row["error_category"]):
            continue
        lease = job_lease_lock(lease_dir, job_id)
        if not lease.acquire(blocking=False):
            continue
        try:
            cur = conn.execute(
                "UPDATE analysis_jobs SET status='failed',"
                " error=COALESCE(error, '进程重启，任务中断'), finished_at=?"
                " WHERE id=? AND status IN ('queued','running')",
                (_now(), job_id),
            )
            if cur.rowcount and row["analysis_run_id"] is not None:
                stamp = _now_utc()
                conn.execute(
                    "UPDATE analysis_runs SET status='failed',"
                    " finished_at=COALESCE(finished_at, ?),"
                    " error_category=COALESCE(NULLIF(error_category,''),'legacy_job_failed'),"
                    " error_summary=COALESCE(NULLIF(error_summary,''),'stale legacy job'),"
                    " retry_after_at=NULL, lease_owner=NULL, lease_until=NULL, updated_at=?"
                    " WHERE id=? AND status IN ('queued','running')",
                    (stamp, stamp, int(row["analysis_run_id"])),
                )
            conn.commit()
            marked += int(cur.rowcount)
        finally:
            lease.release()
    return marked


# ------------------------------------------------------------------ WP4 analysis_runs
def create_analysis_run(
    conn: sqlite3.Connection,
    *,
    trigger: str,
    namespace: str = "news",
    job_id: str | None = None,
    legacy_run_id: int | None = None,
    mode: str = "",
    analysis_version: str = "",
    params: dict[str, Any] | None = None,
    status: str = "queued",
    trigger_ref: str | None = None,
    run_uid: str | None = None,
    now: str | None = None,
    commit: bool = True,
) -> int:
    """Insert an analysis_runs ledger row and return its integer id."""
    namespace_guard.ensure_namespace_binding(conn, namespace)
    created = now or _now_utc()
    uid = run_uid or uuid.uuid4().hex
    cur = conn.execute(
        "INSERT INTO analysis_runs (run_uid, job_id, legacy_run_id, namespace, trigger,"
        " trigger_ref, mode, analysis_version, params_json, status, created_at, updated_at)"
        " VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            uid,
            job_id,
            legacy_run_id,
            namespace,
            trigger,
            trigger_ref,
            mode,
            analysis_version,
            json.dumps(params or {}, ensure_ascii=False, sort_keys=True),
            status,
            created,
            created,
        ),
    )
    if commit:
        conn.commit()
    assert cur.lastrowid is not None
    return int(cur.lastrowid)


def get_analysis_run(
    conn: sqlite3.Connection, run_id: int | None = None, *, run_uid: str | None = None
) -> dict[str, Any] | None:
    if run_id is not None:
        row = conn.execute("SELECT * FROM analysis_runs WHERE id = ?", (int(run_id),)).fetchone()
    elif run_uid:
        row = conn.execute(
            "SELECT * FROM analysis_runs WHERE run_uid = ?", (run_uid,)
        ).fetchone()
    else:
        return None
    if row is None:
        return None
    item = dict(row)
    if item.get("params_json"):
        item["params"] = _load_json(item["params_json"])
    else:
        item["params"] = {}
    return item


def update_analysis_run(
    conn: sqlite3.Connection,
    run_id: int,
    *,
    status: str | None = None,
    heartbeat: bool = False,
    started: bool = False,
    finished: bool = False,
    error_category: str | None | object = _UNSET,
    error_summary: str | None | object = _UNSET,
    retry_after_at: str | None | object = _UNSET,
    lease_owner: str | None | object = _UNSET,
    lease_until: str | None | object = _UNSET,
    attempts_delta: int = 0,
    now: str | None = None,
    commit: bool = True,
) -> None:
    """Partial update for analysis_runs; new timestamps use RFC3339 UTC ms Z."""
    stamp = now or _now_utc()
    sets: list[str] = ["updated_at = ?"]
    args: list[Any] = [stamp]
    if status is not None:
        sets.append("status = ?")
        args.append(status)
    if heartbeat:
        sets.append("heartbeat_at = ?")
        args.append(stamp)
    if started:
        sets.append("started_at = COALESCE(started_at, ?)")
        args.append(stamp)
    if finished:
        sets.append("finished_at = ?")
        args.append(stamp)
    if error_category is not _UNSET:
        sets.append("error_category = ?")
        args.append(error_category or None)
    if error_summary is not _UNSET:
        sets.append("error_summary = ?")
        args.append(str(error_summary or "")[:400] if error_summary is not None else None)
    if retry_after_at is not _UNSET:
        sets.append("retry_after_at = ?")
        args.append(retry_after_at or None)
    if lease_owner is not _UNSET:
        sets.append("lease_owner = ?")
        args.append(lease_owner or None)
    if lease_until is not _UNSET:
        sets.append("lease_until = ?")
        args.append(lease_until or None)
    if attempts_delta:
        sets.append("attempts = attempts + ?")
        args.append(int(attempts_delta))
    args.append(int(run_id))
    conn.execute(f"UPDATE analysis_runs SET {', '.join(sets)} WHERE id = ?", args)
    if commit:
        conn.commit()


def list_analysis_runs(
    conn: sqlite3.Connection, limit: int = 20, *, status: str | None = None
) -> list[dict[str, Any]]:
    if status:
        rows = conn.execute(
            "SELECT * FROM analysis_runs WHERE status = ? ORDER BY id DESC LIMIT ?",
            (status, limit),
        ).fetchall()
    else:
        rows = conn.execute(
            "SELECT * FROM analysis_runs ORDER BY id DESC LIMIT ?", (limit,)
        ).fetchall()
    out: list[dict[str, Any]] = []
    for row in rows:
        item = dict(row)
        item["params"] = _load_json(item["params_json"]) if item.get("params_json") else {}
        out.append(item)
    return out


# _TIME_EXPR / _DAY_EXPR 定义在文件上方（_POST_MIGRATION_SQL 之前），因为索引 DDL
# 要用 f-string 引用它们的同一份文本。这里只说明各自的用途分工：
# 排序与聚合（_LIST_ORDERS / cutoff_order / source_stats）用 _TIME_EXPR；
# 日期过滤（_time_clauses）用 _DAY_EXPR。两者不可互换。


def _time_clauses(
    published_from: str | None,
    published_to: str | None,
) -> tuple[list[str], list[Any]]:
    """[from, to) 半开区间，按 published_at 的日期前缀比较（纯日期字符串）。

    参数允许是 'YYYY-MM-DD' 或 'YYYY-MM-DD HH:MM:SS'；带时分秒的输入会被**截断为日期**
    （'2026-11-01 15:30:00' 当作整日窗口起点 11-01），调用方想精确到时刻请自己换算。
    """
    clauses: list[str] = []
    args: list[Any] = []
    # 只要带了任一端，就必须把「日期不可判定」的行排除掉，而不是只靠上下界。
    # 原因在 SQLite 的比较语义：published_at 是纯空白（'   ' / '\t' / 全角空格）时
    # NULLIF(published_at,'') 不会把它变成 NULL（它只认空串），于是 _DAY_EXPR 得到
    # '   ' 而不是 NULL，'   ' < '2026-11-07' 为真——这类行会被上界命中、同时又被
    # undated_excluded 统计为「未计入」，同一行既出现又被说成排除掉了。
    # 判空必须走 _DAY_MISSING_SQL：内置 trim() 只认半角空格，'\t' 会被漏掉。
    if published_from:
        clauses.append(f"{_DAY_EXPR} >= ?")
        args.append(published_from[:10])
    if published_to:
        # 用 < 而不是 <=：区间由调用方把日期转成「次日」，这样当天 23:59:59
        # 与带毫秒的时间戳都不会被漏掉。
        clauses.append(f"{_DAY_EXPR} < ?")
        args.append(published_to[:10])
    if published_from or published_to:
        # 与 _DAY_MISSING_SQL 严格互补：能被这项排除的行，恰好是 undated 统计数到的那批。
        clauses.append(f"NOT {_DAY_MISSING_SQL}")
    return clauses, args


_DAY_RE = re.compile(r"\d{4}-\d{2}-\d{2}")


def normalize_day(value: str | None) -> str | None:
    """把 'YYYY-MM-DD' 归一成 'YYYY-MM-DD 00:00:00'；空串/None 视为未传。

    保留时分秒是为了让调用方的区间语义（[from, to) 的 to 是「次日零点」）读起来
    仍是时间戳；_time_clauses 只取前 10 位做日期比较。

    只接受纯日期：检索条件里的日期来自日期选择器，带时分秒的输入没有明确语义
    （是区间起点还是整点截止？），与其猜不如在参数校验阶段就拒掉。
    """
    if not value:
        return None
    text = value.strip()
    if not text:
        return None
    # 先卡形状再解析：date.fromisoformat 从 3.11 起还接受 "20260301"，
    # strptime("%Y-%m-%d") 又会接受 "2026-3-1"，两者都是前端不该送来的形式。
    # 只认 YYYY-MM-DD，别的直接在参数校验阶段拒掉，避免同一天多种写法被当成
    # 不同的检索条件、或紧凑格式被悄悄解释成另一天。
    if not _DAY_RE.fullmatch(text):
        raise ValueError(f"日期格式应为 YYYY-MM-DD: {value}")
    try:
        parsed = dt.date.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(f"日期不合法: {value}") from exc
    return parsed.strftime("%Y-%m-%d 00:00:00")


def normalize_day_end(value: str | None) -> str | None:
    """把日期终点推到「次日 00:00:00」，与 _time_clauses 的 [from, to) 配套。"""
    start = normalize_day(value)
    if start is None:
        return None
    try:
        parsed = dt.date.fromisoformat(start[:10]) + dt.timedelta(days=1)
    except OverflowError as exc:
        # 日期控件常拿 9999-12-31 当「不限」，日期算术会越界；这是参数问题，
        # 应该按 422 拒掉，而不是让请求以 500 结束。
        raise ValueError(f"日期超出可比较范围: {value}") from exc
    return parsed.strftime("%Y-%m-%d 00:00:00")


# 未标注来源（source 为空串/NULL）没有天然可用的筛选值：空串在 HTTP 层表示「清空多选」，
# 会被 _split_multi 丢弃。这里给一个显式 token，前端从 /v1/sources 的 source_filter 拿到它，
# 筛选时原样回传，库里再映射成「source 为空」。
UNLABELED_SOURCE = "__unlabeled__"


def _source_clause(sources: Sequence[str] | None) -> tuple[list[str], list[Any]]:
    if sources is None:
        return [], []
    if not sources:
        # 空列表 = 「筛完什么都不剩」，与不传（None）不是一回事
        return ["0"], []
    names = [s for s in sources if s != UNLABELED_SOURCE]
    clauses: list[str] = []
    args: list[Any] = []
    if names:
        placeholders = ",".join("?" for _ in names)
        clauses.append(f"a.source IN ({placeholders})")
        args.extend(names)
    if len(names) != len(sources):
        clauses.append("COALESCE(a.source, '') = ''")
    if len(clauses) == 1:
        return clauses, args
    return ["(" + " OR ".join(clauses) + ")"], args


# 列表排序：默认最新优先。按 category_confidence 排时用 IS NULL 前缀把缺值的行
# 压到最后，否则 SQLite 把 NULL 当最小值，升序时一堆无评分行会排在最前面。
#
# 按时间排时**必须与时间过滤用同一个表达式**（_TIME_EXPR，真实时刻）。早先这里写的是
# COALESCE(published_at, analyzed_at)（站点墙钟），于是同一批数据在「按某天筛」和
# 「按时间排」上用了两套口径：生产库 472 行里 137 行（29%）utc 与墙钟差一天以上，
# 用户筛 11-01 会看到标着 11-02 的条目，同刻不同源的行还会排错位。
# 换成 _TIME_EXPR 后 ORDER BY 也能命中 idx_analyzed_recency_utc，省掉一次 TEMP B-TREE。
# 但**只有不带日期过滤时才省**：带 _DAY_EXPR 过滤时过滤键与排序键不是同一个表达式，
# 索引只能缩小扫描范围，排序仍需 TEMP B-TREE，成本随窗口内命中行数线性增长
# （2 万行、窗口命中大半、取 20 行实测 0.110s；无日期过滤 0.000s）。
# 代价：两列都空的行不再拿 analyzed_at 顶到最新，按「发布时间排序」的语义它们本就该排
# 最后（DESC 时 NULL 居末）；生产库当前 0 行两列皆空，先不为它单独建兜底索引。
def _band_filter_clause(band: str, value_active: bool) -> tuple[str, list[Any]]:
    """按服务端档位过滤；legacy 模式把新客户端的 value_band 映射到旧 relevance 分档。"""
    key = (band or "").strip().lower()
    if value_active:
        return "a.value_band = ?", [key]
    if key == "high":
        return "a.relevance_score IS NOT NULL AND a.relevance_score >= ?", [0.795]
    if key == "medium":
        return (
            "a.relevance_score IS NOT NULL AND a.relevance_score >= ? AND a.relevance_score < ?",
            [0.6, 0.795],
        )
    return "a.relevance_score IS NOT NULL AND a.relevance_score < ?", [0.6]


_LIST_ORDERS = {
    "published_desc": f"{_TIME_EXPR} DESC, a.article_id DESC",
    "published_asc": f"({_TIME_EXPR} IS NULL), {_TIME_EXPR} ASC, a.article_id ASC",
    "confidence_desc": "(a.category_confidence IS NULL), a.category_confidence DESC, a.article_id DESC",
    "confidence_asc": "(a.category_confidence IS NULL), a.category_confidence ASC, a.article_id ASC",
    # 文章级语义相关性：与 recommend 的用户画像 relevance_* 是两套不同分数，
    # 因此排序键单独命名，避免前端把「个性化推荐分」当成语义分。
    "relevance_score_desc": "(a.relevance_score IS NULL), a.relevance_score DESC, a.article_id DESC",
    "relevance_score_asc": "(a.relevance_score IS NULL), a.relevance_score ASC, a.article_id ASC",
    # 文章价值分 v2（无用户行为）：新客户端使用 value_score_*，旧键在 v2 激活时映射到同一列。
    "value_score_desc": "(a.value_score IS NULL), a.value_score DESC, a.article_id DESC",
    "value_score_asc": "(a.value_score IS NULL), a.value_score ASC, a.article_id ASC",
}
# relevance_* 由 API 层用 recommend.annotate_rows 在 Python 侧算完再排序；
# 这里只做校验白名单，不放进 _LIST_ORDERS，避免把没有 SQL 表达式可用的键传进 list_analyzed。
LIST_SORTS = (*tuple(_LIST_ORDERS), "relevance_desc", "relevance_asc")

# 列表只读卡片字段：正文/正文 HTML/归一化内部列都不返回，一页 20 条能少传几百 KB。
# 显式列而不是 SELECT *，新增加密/大字段时不会意外泄漏到列表响应。
_LIST_COLUMNS = (
    "a.article_id, a.source, a.url, a.title, a.published_at, a.published_at_utc,"
    " a.content_length, a.category, a.category_confidence, a.category_engine,"
    " a.industry, a.industry_confidence, a.industry_engine,"
    " a.relevance_score, a.relevance_engine, a.relevance_reason,"
    " a.value_score, a.value_band, a.category_fit, a.value_engine, a.value_reason, a.value_score_version,"
    " a.tag_engine, a.extract_engine, a.analyzed_at,"
    " a.content_hash, a.hash_version, a.analysis_version, a.source_updated_at,"
    " a.ingested_at, a.analysis_state"
)

# 检索的类内排序：默认按相关度，另外允许按时间翻。"相关度排序" 是产品默认，
# 按时间排是给「先看最新的」这类浏览型查询用的，两者都得由后端算完，
# 因为前端拿不到复算分数所需的查询覆盖度。
SEARCH_SORTS = ("relevance", "published_desc", "published_asc")


def list_analyzed(
    conn: sqlite3.Connection,
    *,
    tag: str | None,
    limit: int,
    offset: int,
    category: str | Sequence[str] | None = None,
    sources: Sequence[str] | None = None,
    industry: str | Sequence[str] | None = None,
    published_from: str | None = None,
    published_to: str | None = None,
    min_relevance: float | None = None,
    value_band: str | None = None,
    value_active: bool = False,
    sort: str = "published_desc",
) -> tuple[list[dict[str, Any]], int, int]:
    """分页列表；返回 (rows, total, undated_excluded)。

    undated_excluded 只在带了时间过滤时才有意义：它统计「本来能命中其他条件、
    但因为两个时间列都是 NULL 而无法判断是否在区间内」的行数。
    """
    clauses: list[str] = []
    args: list[Any] = []
    if tag:
        clauses.append("a.article_id IN (SELECT article_id FROM article_tags WHERE tag = ?)")
        args.append(tag)
    if min_relevance is not None:
        score_col = "a.value_score" if value_active else "a.relevance_score"
        clauses.append(f"{score_col} IS NOT NULL AND {score_col} >= ?")
        args.append(float(min_relevance))
    if value_band:
        clause, band_args = _band_filter_clause(value_band, value_active)
        clauses.append(clause)
        args.extend(band_args)
    def _values(value: str | Sequence[str] | None) -> list[str] | None:
        if value is None:
            return None
        return [value] if isinstance(value, str) else list(value)

    # 用 is not None 而不是真值判断：category= 空串是「筛一个不存在的类」，
    # 应该和未知类名一样返回空集，而不是静默退化成「不过滤」。空列表同理。
    categories = _values(category)
    if categories is not None:
        if categories:
            placeholders = ",".join("?" for _ in categories)
            clauses.append(f"a.category IN ({placeholders})")
            args.extend(categories)
        else:
            clauses.append("0")
    industries = _values(industry)
    if industries is not None:
        if industries:
            placeholders = ",".join("?" for _ in industries)
            clauses.append(f"COALESCE(a.industry, '') IN ({placeholders})")
            args.extend(industries)
        else:
            clauses.append("0")
    src_clauses, src_args = _source_clause(sources)
    clauses.extend(src_clauses)
    args.extend(src_args)

    time_clauses, time_args = _time_clauses(published_from, published_to)
    all_clauses = [*clauses, *time_clauses]
    where = f"WHERE {' AND '.join(all_clauses)}" if all_clauses else ""

    total = conn.execute(f"SELECT COUNT(*) FROM analyzed_articles a {where}", [*args, *time_args]).fetchone()[0]
    undated = 0
    if time_clauses:
        # 单独数一遍「两个时间列都空」的行：它们本来就命不中时间条件，
        # 不数出来的话用户看到的 total 会比预期少一截且无解释。
        undated_clauses = [
            *clauses,
            # 与 _time_clauses 里的排除条件共用 _DAY_MISSING_SQL：两处各写一套的话，
            # 纯空白行会被过滤条件排除却不计入 undated，total 少一截还没解释。
            _DAY_MISSING_SQL,
        ]
        undated = conn.execute(
            "SELECT COUNT(*) FROM analyzed_articles a WHERE " + " AND ".join(undated_clauses),
            args,
        ).fetchone()[0]
    order_sort = sort
    if value_active and sort in ("relevance_score_desc", "relevance_score_asc"):
        order_sort = "value_score_desc" if sort.endswith("desc") else "value_score_asc"
    elif not value_active and sort in ("value_score_desc", "value_score_asc"):
        order_sort = "relevance_score_desc" if sort.endswith("desc") else "relevance_score_asc"
    order = _LIST_ORDERS.get(order_sort)
    if order is None:
        raise ValueError(f"未知排序: {sort}")
    # COUNT 已经算出 total；offset 越界时旧路径仍会执行一次排序/分页 SELECT（深
    # offset 空跑），结果必然为空。这里直接短路，rows=[]，total/undated 与首页
    # 一致；tags 由空 rows 自然产出，响应形状不变。
    if offset >= int(total):
        return [], int(total), int(undated)
    rows = conn.execute(
        f"""SELECT {_LIST_COLUMNS} FROM analyzed_articles a {where}
            ORDER BY {order}
            LIMIT ? OFFSET ?""",
        [*args, *time_args, limit, offset],
    ).fetchall()
    out = [dict(row) for row in rows]
    # 标签一次 IN 批量取，替代每行一次 SELECT（1000 行时能省近千次往返）。
    ids = [item["article_id"] for item in out]
    tags_by_id: dict[str, list[dict[str, Any]]] = {aid: [] for aid in ids}
    for chunk_start in range(0, len(ids), 500):
        chunk = ids[chunk_start : chunk_start + 500]
        placeholders = ",".join("?" for _ in chunk)
        for tr in conn.execute(
            "SELECT article_id, tag, confidence, engine FROM article_tags"
            " WHERE article_id IN (" + placeholders + ") ORDER BY article_id, confidence DESC",
            chunk,
        ):
            tags_by_id[tr["article_id"]].append(
                {"tag": tr["tag"], "confidence": tr["confidence"], "engine": tr["engine"]}
            )
    for item in out:
        item["tags"] = tags_by_id.get(item["article_id"], [])
    attach_freshness(conn, out)
    return out, int(total), int(undated)



# 高相关卡片摘要只挑申报决策最需要的字段，避免把整份抽取结果塞进列表。
_HIGHLIGHT_FIELDS = (
    ("program_name", "项目名称"),
    ("deadline", "申报截止"),
    ("funding_amount", "资助额度"),
    ("eligible_applicants", "申报对象"),
    ("focus_areas", "重点领域"),
    ("application_channel", "申报渠道"),
    ("contact", "联系方式"),
    ("materials", "所需材料"),
)


def _highlight_text(value: Any) -> str:
    """把抽取值压成一行可读文本；列表用顿号、对象用 JSON，禁止把 None 当内容。"""
    if value is None:
        return ""
    if isinstance(value, list):
        return "、".join(_highlight_text(item) for item in value if _highlight_text(item))
    if isinstance(value, dict):
        return json.dumps(value, ensure_ascii=False, sort_keys=True)
    return str(value).strip()


def attach_highlights(
    conn: sqlite3.Connection,
    rows: list[dict[str, Any]],
    *,
    min_score: float = 0.8,
    value_active: bool = False,
) -> None:
    """给列表行挂「高相关要素摘要」，只对 relevance_score ≥ min_score 的文章生效。

    分类卡片需要一眼看到截止时间/额度等决策要素，但列表接口不能返回整份
    extractions（体积大且低相关时没有意义）。这里按文章批量取一次抽取结果，
    高相关行才填 highlights；低相关行返回空数组，前端无需再判断阈值。
    """
    for item in rows:
        item["highlights"] = []
    if value_active:
        eligible = [
            str(item.get("article_id") or "")
            for item in rows
            if item.get("value_band") == "high"
        ]
    else:
        eligible = [
            str(item.get("article_id") or "")
            for item in rows
            if float(item.get("relevance_score") or 0.0) >= min_score
        ]
    if not eligible:
        return
    wanted = set(eligible)
    values: dict[str, dict[str, Any]] = {article_id: {} for article_id in eligible}
    for chunk_start in range(0, len(eligible), 500):
        chunk = eligible[chunk_start : chunk_start + 500]
        placeholders = ",".join("?" for _ in chunk)
        for row in conn.execute(
            "SELECT article_id, field, value_json FROM extractions"
            " WHERE article_id IN (" + placeholders + ")",
            chunk,
        ):
            article_id = str(row["article_id"])
            if article_id not in wanted:
                continue
            field = str(row["field"])
            if field in values[article_id]:
                continue
            try:
                parsed = json.loads(row["value_json"])
            except (TypeError, ValueError):
                continue
            text = _highlight_text(parsed)
            if text:
                values[article_id][field] = text
    for item in rows:
        article_id = str(item.get("article_id") or "")
        if article_id not in values:
            continue
        item["highlights"] = [
            {"key": key, "label": label, "value": values[article_id][key]}
            for key, label in _HIGHLIGHT_FIELDS
            if key in values[article_id]
        ][:6]


def get_article(conn: sqlite3.Connection, article_id: str) -> dict[str, Any] | None:
    row = conn.execute("SELECT * FROM analyzed_articles WHERE article_id = ?", (article_id,)).fetchone()
    if row is None:
        return None
    item = dict(row)
    # 归一化列是检索内部字段，不属于对外契约。
    item.pop("title_norm", None)
    item.pop("body_norm", None)
    # Defense in depth for rows written before the sanitizer existed; the
    # stored value is already sanitized by save_analysis/set_body_html.
    item["body_html"] = html_sanitize.sanitize_body_html(item.get("body_html"))
    item["tags"] = [
        {"tag": r["tag"], "confidence": r["confidence"], "evidence": r["evidence"], "engine": r["engine"]}
        for r in conn.execute(
            "SELECT tag, confidence, evidence, engine FROM article_tags WHERE article_id = ? ORDER BY confidence DESC",
            (article_id,),
        )
    ]
    ext: dict[str, dict[str, Any]] = {}
    for r in conn.execute(
        "SELECT schema_id, field, value_json, raw_text, confidence, verified FROM extractions WHERE article_id = ?",
        (article_id,),
    ):
        ext.setdefault(r["schema_id"], {})[r["field"]] = {
            "value": _load_json(r["value_json"]),
            "raw_text": r["raw_text"],
            "confidence": r["confidence"],
            "verified": bool(r["verified"]),
        }
    item["extractions"] = ext
    attach_freshness(conn, [item])
    return item


def attach_freshness(
    conn: sqlite3.Connection, rows: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Attach additive public freshness metadata to article list/detail rows.

    Reads only public timestamps/states; never includes internal errors, logs,
    URLs with query strings, or secrets. Older hand-built test schemas without
    WP3 tables/columns still get a safe legacy-shaped object.
    """
    if not rows:
        return rows
    now_dt = dt.datetime.now(dt.timezone.utc)
    as_of = analysis_contract.format_utc(now_dt)
    ids = [str(row.get("article_id") or "") for row in rows]
    ids = [aid for aid in ids if aid]
    stage_rows: dict[str, list[dict[str, str]]] = {}
    try:
        if ids:
            for start in range(0, len(ids), 400):
                chunk = ids[start : start + 400]
                placeholders = ",".join("?" for _ in chunk)
                for r in conn.execute(
                    "SELECT article_id, stage, content_hash, hash_version, analysis_version, finished_at"
                    " FROM analysis_stage_runs WHERE article_id IN (" + placeholders + ")"
                    " AND status IN ('succeeded','skipped') AND finished_at IS NOT NULL"
                    " AND NOT (status='skipped' AND COALESCE(error_category,'')='superseded')",
                    chunk,
                ):
                    stage_rows.setdefault(str(r["article_id"]), []).append(
                        {
                            "stage": str(r["stage"]),
                            "content_hash": str(r["content_hash"] or ""),
                            "hash_version": str(r["hash_version"] or ""),
                            "analysis_version": str(r["analysis_version"] or ""),
                            "finished_at": str(r["finished_at"]),
                        }
                    )
    except sqlite3.Error:
        stage_rows = {}
    for item in rows:
        aid = str(item.get("article_id") or "")
        state = str(item.get("analysis_state") or "legacy")
        content_hash = str(item.get("content_hash") or "")
        hash_version = str(item.get("hash_version") or "")
        analysis_version = str(item.get("analysis_version") or "")
        completed: dict[str, str] = {}
        if content_hash:
            for sr in stage_rows.get(aid, []):
                if sr["content_hash"] != content_hash or sr["hash_version"] != hash_version:
                    continue
                if analysis_version and sr["analysis_version"] != analysis_version:
                    continue
                prev = completed.get(sr["stage"])
                if prev is None or sr["finished_at"] > prev:
                    completed[sr["stage"]] = sr["finished_at"]
        analyzed_at = item.get("analyzed_at")
        analyzed_dt = analysis_contract.parse_utc(analyzed_at)
        ingested_dt = analysis_contract.parse_utc(item.get("ingested_at"))
        base_dt = analyzed_dt or ingested_dt
        age_seconds = int((now_dt - base_dt).total_seconds()) if base_dt else None
        item["freshness"] = {
            "published_at": item.get("published_at_utc") or item.get("published_at"),
            # insight 事件不带 crawler first_seen_at / outbox commit 时间；
            # 不用 source_updated_at 冒充，缺失以 null 表示并在文档中说明。
            "first_seen_at": None,
            "crawler_committed_at": None,
            "source_updated_at": item.get("source_updated_at"),
            "ingested_at": item.get("ingested_at"),
            "analyzed_at": analyzed_at,
            "stage_completed_at": dict(sorted(completed.items())),
            "age_seconds": age_seconds,
            "state": state,
            "as_of": as_of,
        }
    return rows


def save_checklist(
    conn: sqlite3.Connection,
    *,
    article_id: str,
    engine: str,
    items: Iterable[dict[str, Any]],
    commit: bool = True,
) -> None:
    """Insert or replace one article's checklist (idempotent re-runs)."""
    namespace_guard.ensure_namespace_binding(conn, analysis_contract.configured_namespace())
    if not commit and not conn.in_transaction:
        conn.execute("BEGIN")
    conn.execute("SAVEPOINT save_checklist")
    try:
        conn.execute(
            """
            INSERT INTO article_checklists (article_id, engine, items_json, generated_at)
            VALUES (?,?,?,?)
            ON CONFLICT(article_id) DO UPDATE SET
                engine=excluded.engine, items_json=excluded.items_json,
                generated_at=excluded.generated_at
            """,
            (article_id, engine, json.dumps(list(items), ensure_ascii=False), _now()),
        )
    except Exception:
        conn.execute("ROLLBACK TO save_checklist")
        conn.execute("RELEASE save_checklist")
        raise
    else:
        conn.execute("RELEASE save_checklist")
        if commit:
            conn.commit()


def delete_checklist(conn: sqlite3.Connection, article_id: str, *, commit: bool = True) -> None:
    """Drop a stale checklist when a re-analysis no longer triggers the schema."""
    namespace_guard.ensure_namespace_binding(conn, analysis_contract.configured_namespace())
    if not commit and not conn.in_transaction:
        conn.execute("BEGIN")
    conn.execute("SAVEPOINT delete_checklist")
    try:
        conn.execute("DELETE FROM article_checklists WHERE article_id = ?", (article_id,))
    except Exception:
        conn.execute("ROLLBACK TO delete_checklist")
        conn.execute("RELEASE delete_checklist")
        raise
    else:
        conn.execute("RELEASE delete_checklist")
        if commit:
            conn.commit()


def get_checklist(conn: sqlite3.Connection, article_id: str) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT engine, items_json, generated_at FROM article_checklists WHERE article_id = ?",
        (article_id,),
    ).fetchone()
    if row is None:
        return None
    items = _load_json(row["items_json"])
    if not isinstance(items, list):
        LOG.warning(
            "清单 JSON 损坏，按空清单处理 article_ref=%s",
            telemetry.pseudonym(article_id),
        )
        items = []
    # 旧版清单没有 verified 字段：按未核验处理，避免下游把历史数据当已核验事实。
    items = [{**item, "verified": bool(item.get("verified", False))} if isinstance(item, dict) else item for item in items]
    return {
        "engine": row["engine"],
        "items": items,
        "generated_at": row["generated_at"],
    }


def category_stats(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    """One row per first-level category; unclassified (pre-upgrade) rows are excluded.

    NULL category means "analyzed before categorization existed", which is not
    the same as the 'other' bucket -- folding them together would make the
    'other' count jump on every deployment that predates this feature.
    """
    rows = conn.execute(
        "SELECT category, COUNT(*) AS count, ROUND(AVG(category_confidence), 3) AS avg_confidence "
        "FROM analyzed_articles WHERE category IS NOT NULL AND category <> '' "
        "GROUP BY category ORDER BY count DESC"
    ).fetchall()
    return [dict(r) for r in rows]


def industry_stats(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    """One row per controlled industry; unclassified (pre-upgrade) rows are excluded."""
    rows = conn.execute(
        "SELECT industry, COUNT(*) AS count, ROUND(AVG(industry_confidence), 3) AS avg_confidence "
        "FROM analyzed_articles WHERE industry IS NOT NULL AND industry <> '' "
        "GROUP BY industry ORDER BY count DESC"
    ).fetchall()
    return [dict(r) for r in rows]


def tag_stats(conn: sqlite3.Connection, *, category: str | None = None) -> list[dict[str, Any]]:
    # 与 list_analyzed 一致：空串是「筛一个不存在的类」，返回空集而不是全量
    if category is not None:
        rows = conn.execute(
            "SELECT t.tag, COUNT(*) AS count, ROUND(AVG(t.confidence), 3) AS avg_confidence "
            "FROM article_tags t JOIN analyzed_articles a ON a.article_id = t.article_id "
            "WHERE a.category = ? GROUP BY t.tag ORDER BY count DESC",
            (category,),
        ).fetchall()
        return [dict(r) for r in rows]
    rows = conn.execute(
        "SELECT tag, COUNT(*) AS count, ROUND(AVG(confidence), 3) AS avg_confidence "
        "FROM article_tags GROUP BY tag ORDER BY count DESC"
    ).fetchall()
    return [dict(r) for r in rows]


def source_stats(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    """One row per crawler source, for the source filter and the admin board.

    latest_published_at uses _TIME_EXPR rather than published_at on purpose: with
    mixed-timezone sources the row with the largest wall clock is not necessarily
    the newest one, and a board showing "last updated" must use real instants.
    """
    rows = conn.execute(
        "SELECT COALESCE(a.source, '') AS source, COUNT(*) AS count,"
        " ROUND(AVG(a.category_confidence), 3) AS avg_confidence,"
        f" MAX({_TIME_EXPR}) AS latest_published_at "
        "FROM analyzed_articles a GROUP BY COALESCE(a.source, '')"
        " ORDER BY count DESC, source ASC"
    ).fetchall()
    # 不在这里过滤空 source：/v1/articles 的 total 把它算进去，这里若跳过，
    # sum(count) 会比 total 少，前端「全部来源」与站点计数会对不上。
    # 空 source 由前端显示成「未标注来源」；它自己需要一个非空筛选值，
    # 因为空串在 HTTP 层是「清空多选」，无法选中这一组。
    return [
        {**dict(r), "source_filter": r["source"] or UNLABELED_SOURCE} for r in rows
    ]


def list_extractions(
    conn: sqlite3.Connection,
    *,
    schema_id: str,
    field: str | None,
    due_before: str | None,
    limit: int,
) -> list[dict[str, Any]]:
    """Flat view of extracted facts, joined back to the article metadata."""
    sql = """
        SELECT e.article_id, a.title, a.source, a.url, a.published_at, a.published_at_utc,
               e.schema_id, e.field, e.value_json, e.raw_text, e.confidence, e.verified
        FROM extractions e JOIN analyzed_articles a ON a.article_id = e.article_id
        WHERE e.schema_id = ?
    """
    args: list[Any] = [schema_id]
    if field:
        sql += " AND e.field = ?"
        args.append(field)
    if due_before:
        # 用子查询而不是再加一个 e.field='deadline'：否则 field 与 due_before
        # 同时传入时条件互斥（e.field='materials' AND e.field='deadline'）恒空集。
        # 未指定 field 时默认只看截止日期这一行，避免同一篇文章的多个字段行重复返回。
        if not field:
            sql += " AND e.field = 'deadline'"
        sql += (
            " AND e.article_id IN (SELECT d.article_id FROM extractions d"
            " WHERE d.schema_id = ? AND d.field = 'deadline'"
            " AND json_extract(d.value_json, '$') <= ?)"
        )
        args.extend([schema_id, due_before])
    sql += " ORDER BY COALESCE(a.published_at, a.analyzed_at) DESC LIMIT ?"
    args.append(limit)
    out = []
    for r in conn.execute(sql, args):
        item = dict(r)
        item["value"] = _load_json(item.pop("value_json"))
        item["verified"] = bool(item["verified"])
        out.append(item)
    return out


def list_runs(conn: sqlite3.Connection, limit: int) -> list[dict[str, Any]]:
    rows = conn.execute("SELECT * FROM runs ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
    return [dict(r) for r in rows]


# ------------------------------------------------------------------ notifications
def create_notification(
    conn: sqlite3.Connection,
    *,
    article_id: str,
    kind: str,
    title: str,
    message: str,
    commit: bool = True,
) -> bool:
    """为文章创建站内通知；同一篇文章只提醒一次（--force 重分析不会重复冒红点）。

    返回 True 表示这次真的插入了新通知。调用方在批量事务里传 commit=False。
    """
    namespace_guard.ensure_namespace_binding(conn, analysis_contract.configured_namespace())
    cur = conn.execute(
        "INSERT INTO notifications (article_id, kind, title, message, created_at)"
        " VALUES (?, ?, ?, ?, ?)"
        " ON CONFLICT(article_id) DO NOTHING",
        (article_id, kind, title, message, _now_iso()),
    )
    if commit:
        conn.commit()
    return int(cur.rowcount) > 0


def _notification_row(row: sqlite3.Row) -> dict[str, Any]:
    item = dict(row)
    # 用户维度查询会带 user_read；无账号的服务调用仍回落到全局 read_at。
    if "user_read" in item:
        item["read"] = bool(item.pop("user_read"))
    else:
        item["read"] = item["read_at"] is not None
    return item


def list_notifications(
    conn: sqlite3.Connection,
    *,
    user_id: int | None = None,
    limit: int = 20,
    unread_only: bool = False,
) -> tuple[list[dict[str, Any]], int, int]:
    """返回 (通知列表, 总数, 未读数)。

    user_id 为空时按旧版全局 read_at 统计（服务账号/无登录场景）；传了用户
    则读取 notification_reads，每个人各有一份已读状态，互不影响。total 与列表
    使用同一筛选条件，unread 始终是该用户（或全局）的未读总数。
    """
    if user_id is None:
        join = ""
        select_read = "n.read_at"
        base_args: list[Any] = []
        where = "WHERE n.read_at IS NULL" if unread_only else ""
        unread_where = "WHERE read_at IS NULL"
        unread_args: list[Any] = []
    else:
        join = "LEFT JOIN notification_reads r ON r.notification_id = n.id AND r.user_id = ?"
        select_read = "CASE WHEN r.read_at IS NULL THEN 0 ELSE 1 END AS user_read"
        base_args = [user_id]
        where = "WHERE r.read_at IS NULL" if unread_only else ""
        unread_where = (
            "WHERE n.id NOT IN (SELECT notification_id FROM notification_reads WHERE user_id = ?)"
        )
        unread_args = [user_id]
    rows = conn.execute(
        f"""SELECT n.id, n.article_id, n.kind, n.title, n.message, n.created_at,
                   {select_read},
                   a.url, a.source, a.category, a.published_at
            FROM notifications n
            {join}
            LEFT JOIN analyzed_articles a ON a.article_id = n.article_id
            {where}
            ORDER BY n.created_at DESC, n.id DESC
            LIMIT ?""",
        [*base_args, limit],
    ).fetchall()
    total = int(
        conn.execute(
            f"SELECT COUNT(*) FROM notifications n {join} {where}", base_args
        ).fetchone()[0]
    )
    unread = int(
        conn.execute(f"SELECT COUNT(*) FROM notifications n {unread_where}", unread_args).fetchone()[0]
    )
    return [_notification_row(r) for r in rows], total, unread


def mark_notification_read(
    conn: sqlite3.Connection, notification_id: int, *, user_id: int | None = None
) -> dict[str, Any] | None:
    """标记单条已读；重复调用保持首次已读时间不变。不存在返回 None。"""
    exists = conn.execute(
        "SELECT 1 FROM notifications WHERE id = ?", (notification_id,)
    ).fetchone()
    if exists is None:
        return None
    if user_id is None:
        conn.execute(
            "UPDATE notifications SET read_at = COALESCE(read_at, ?) WHERE id = ?",
            (_now_iso(), notification_id),
        )
        read_expr = "n.read_at"
        read_args: list[Any] = []
        join = ""
    else:
        conn.execute(
            "INSERT INTO notification_reads (notification_id, user_id, read_at) VALUES (?,?,?)"
            " ON CONFLICT(notification_id, user_id) DO NOTHING",
            (notification_id, user_id, _now_iso()),
        )
        read_expr = "CASE WHEN r.read_at IS NULL THEN 0 ELSE 1 END AS user_read"
        read_args = [user_id]
        join = "LEFT JOIN notification_reads r ON r.notification_id = n.id AND r.user_id = ?"
    row = conn.execute(
        f"""SELECT n.id, n.article_id, n.kind, n.title, n.message, n.created_at,
                   {read_expr},
                   a.url, a.source, a.category, a.published_at
           FROM notifications n
           {join}
           LEFT JOIN analyzed_articles a ON a.article_id = n.article_id
           WHERE n.id = ?""",
        [*read_args, notification_id],
    ).fetchone()
    conn.commit()
    return _notification_row(row) if row is not None else None


def mark_all_notifications_read(
    conn: sqlite3.Connection, *, user_id: int | None = None
) -> int:
    if user_id is None:
        cur = conn.execute(
            "UPDATE notifications SET read_at = ? WHERE read_at IS NULL", (_now_iso(),)
        )
    else:
        cur = conn.execute(
            """INSERT INTO notification_reads (notification_id, user_id, read_at)
               SELECT n.id, ?, ? FROM notifications n
               WHERE NOT EXISTS (
                   SELECT 1 FROM notification_reads r
                   WHERE r.notification_id = n.id AND r.user_id = ?)""",
            (user_id, _now_iso(), user_id),
        )
    conn.commit()
    return int(cur.rowcount)


# --------------------------------------------------------------- retention
def _retention_cutoff(retention_days: int) -> str:
    return (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=retention_days)).strftime(
        "%Y-%m-%d %H:%M:%S"
    )


def _retention_cutoff_iso(retention_days: int, *, millis: bool = True) -> str:
    current = dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=max(1, int(retention_days)))
    if millis:
        return current.strftime("%Y-%m-%dT%H:%M:%S.") + f"{current.microsecond // 1000:03d}Z"
    return current.strftime("%Y-%m-%dT%H:%M:%SZ")


def prune_user_search_history(
    conn: sqlite3.Connection,
    *,
    retention_days: int = 180,
    dry_run: bool = False,
) -> int:
    """Delete/count search-history rows older than the global retention window.

    Independent of per-user write-time cleanup so silent users' raw queries do
    not remain indefinitely. Caller owns the transaction/commit.
    """
    cutoff = _retention_cutoff_iso(retention_days, millis=False)
    if dry_run:
        return int(
            conn.execute(
                "SELECT COUNT(*) FROM user_search_history WHERE created_at < ?", (cutoff,)
            ).fetchone()[0]
        )
    cur = conn.execute("DELETE FROM user_search_history WHERE created_at < ?", (cutoff,))
    return int(cur.rowcount or 0)


_ACTIVE_STAGE_RUN_STATUSES = ("queued", "running", "retryable")
_STAGE_RUN_PROTECTED_SQL = (
    "(r.status IN ('queued','running','retryable') OR EXISTS ("
    "SELECT 1 FROM analyzed_articles a WHERE a.article_id = r.article_id"
    " AND a.content_hash = r.content_hash AND a.hash_version = r.hash_version"
    " AND a.analyzed_at >= ?))"
)


def _prune_wp3_wp4_data(
    conn: sqlite3.Connection,
    *,
    cutoff: str,
    dry_run: bool,
    worker_heartbeat_cutoff: str | None = None,
    ingest_seq_cutoff: str | None = None,
    ingest_events_cutoff_iso: str | None = None,
) -> dict[str, int]:
    """Retain-bounded deletion for WP3/WP4 snapshots, ledgers and audit rows.

    Ordering matters: stage runs are deleted before results/runs so the
    NOT EXISTS guards see only rows that survive this maintenance pass.
    Active stages (queued/running/retryable) and the current projection
    (analyzed_articles row still inside retention) are never deleted, and
    their inputs/results/events remain available for reuse and recovery.
    """
    counts: dict[str, int] = {}

    def _run(key: str, table: str, where: str, params: tuple[Any, ...]) -> None:
        if dry_run:
            counts[key] = int(
                conn.execute(f"SELECT COUNT(*) FROM {table} t WHERE {where}", params).fetchone()[0]
            )
            return
        cur = conn.execute(
            f"DELETE FROM {table} WHERE rowid IN (SELECT t.rowid FROM {table} t WHERE {where})",
            params,
        )
        counts[key] = int(cur.rowcount)

    input_where = (
        "COALESCE(t.updated_at, t.created_at) < ?"
        " AND NOT EXISTS (SELECT 1 FROM analyzed_articles a WHERE a.article_id = t.article_id"
        "   AND a.content_hash = t.content_hash AND a.hash_version = t.hash_version"
        "   AND a.analyzed_at >= ?)"
        " AND NOT EXISTS (SELECT 1 FROM analysis_stage_runs r"
        "   WHERE r.namespace = t.namespace AND r.article_id = t.article_id"
        "   AND r.content_hash = t.content_hash AND r.hash_version = t.hash_version"
        "   AND (r.status IN ('queued','running','retryable') OR EXISTS ("
        "     SELECT 1 FROM analyzed_articles a WHERE a.article_id = r.article_id"
        "     AND a.content_hash = r.content_hash AND a.hash_version = r.hash_version"
        "     AND a.analyzed_at >= ?)))"
    )
    _run(
        "analysis_article_inputs",
        "analysis_article_inputs",
        input_where,
        (cutoff, cutoff, cutoff),
    )

    stage_run_where = (
        "t.status NOT IN ('queued','running','retryable')"
        " AND COALESCE(t.updated_at, t.finished_at, t.created_at) < ?"
        " AND NOT EXISTS (SELECT 1 FROM analyzed_articles a WHERE a.article_id = t.article_id"
        "   AND a.content_hash = t.content_hash AND a.hash_version = t.hash_version"
        "   AND a.analyzed_at >= ?)"
    )
    _run(
        "analysis_stage_runs",
        "analysis_stage_runs",
        stage_run_where,
        (cutoff, cutoff),
    )

    stage_result_where = (
        "t.created_at < ?"
        " AND NOT EXISTS (SELECT 1 FROM analysis_stage_runs r WHERE r.stage_key = t.stage_key"
        "   AND (r.status IN ('queued','running','retryable') OR EXISTS ("
        "     SELECT 1 FROM analyzed_articles a WHERE a.article_id = r.article_id"
        "     AND a.content_hash = r.content_hash AND a.hash_version = r.hash_version"
        "     AND a.analyzed_at >= ?)))"
    )
    _run(
        "analysis_stage_results",
        "analysis_stage_results",
        stage_result_where,
        (cutoff, cutoff),
    )

    ingest_event_where = (
        "t.received_at < ?"
        " AND NOT EXISTS (SELECT 1 FROM analyzed_articles a WHERE a.article_id = t.article_id"
        "   AND a.content_hash = t.content_hash AND a.hash_version = t.hash_version"
        "   AND a.analyzed_at >= ?)"
        " AND NOT EXISTS (SELECT 1 FROM analysis_stage_runs r"
        "   WHERE r.namespace = t.namespace AND r.article_id = t.article_id"
        "   AND r.content_hash = t.content_hash AND r.hash_version = t.hash_version"
        "   AND (r.status IN ('queued','running','retryable') OR EXISTS ("
        "     SELECT 1 FROM analyzed_articles a WHERE a.article_id = r.article_id"
        "     AND a.content_hash = r.content_hash AND a.hash_version = r.hash_version"
        "     AND a.analyzed_at >= ?)))"
    )
    _run(
        "ingest_events",
        "ingest_events",
        ingest_event_where,
        (cutoff, cutoff, cutoff),
    )

    analysis_run_where = (
        "t.status NOT IN ('queued','running')"
        " AND COALESCE(t.finished_at, t.updated_at, t.created_at) < ?"
        " AND NOT EXISTS (SELECT 1 FROM analysis_jobs j WHERE j.analysis_run_id = t.id"
        "   AND j.status IN ('queued','running'))"
        " AND NOT EXISTS (SELECT 1 FROM analysis_stage_runs r WHERE r.analysis_run_id = t.id"
        "   AND (r.status IN ('queued','running','retryable') OR EXISTS ("
        "     SELECT 1 FROM analyzed_articles a WHERE a.article_id = r.article_id"
        "     AND a.content_hash = r.content_hash AND a.hash_version = r.hash_version"
        "     AND a.analyzed_at >= ?)))"
    )
    _run(
        "analysis_runs",
        "analysis_runs",
        analysis_run_where,
        (cutoff, cutoff),
    )

    _run(
        "operation_logs",
        "operation_logs",
        "t.created_at < ?",
        (cutoff,),
    )

    now_iso = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    _run(
        "sessions",
        "sessions",
        "t.expires_at <= ? OR t.revoked_at IS NOT NULL",
        (now_iso,),
    )
    # WP10 retention: bounded worker heartbeat history, preserving fresh active
    # workers and rows updated inside the heartbeat retention window.
    if worker_heartbeat_cutoff is not None:
        _run(
            "stage_worker_heartbeats",
            "stage_worker_heartbeats",
            "COALESCE(t.stopped_at, t.heartbeat_at) < ?",
            (worker_heartbeat_cutoff,),
        )
    # WP10 retention: outbox sequence watermark. Keep it while the article's
    # generation still has retained ingest events or an active/current stage,
    # because deleting the watermark while replay is still possible could let a
    # late older event be accepted as new. Cutoff is conservative and never
    # shorter than RETENTION_DAYS (default max(90, 180)).
    if ingest_seq_cutoff is not None:
        event_cutoff = ingest_events_cutoff_iso or cutoff
        seq_where = (
            "t.updated_at < ?"
            " AND NOT EXISTS (SELECT 1 FROM ingest_events e"
            "   WHERE e.namespace = t.namespace AND e.article_id = t.article_id"
            "   AND e.received_at >= ?)"
            " AND NOT EXISTS (SELECT 1 FROM analysis_stage_runs r"
            "   WHERE r.namespace = t.namespace AND r.article_id = t.article_id"
            "   AND r.status IN ('queued','running','retryable'))"
            " AND NOT EXISTS (SELECT 1 FROM analyzed_articles a"
            "   WHERE a.article_id = t.article_id AND a.analyzed_at >= ?)"
        )
        _run(
            "ingest_article_seq_state",
            "ingest_article_seq_state",
            seq_where,
            (ingest_seq_cutoff, event_cutoff, cutoff),
        )
    return counts


def prune_analysis_shadow(
    conn: sqlite3.Connection,
    *,
    shadow_retention_days: int,
    dry_run: bool = False,
    commit: bool = False,
) -> int:
    """Delete/count analysis_shadow_results older than the independent retention.

    Kept separate from article retention so operators can bound redacted shadow
    rows even when RETENTION_DAYS<=0 keeps articles forever. SQLite errors return 0.
    """
    cutoff = _retention_cutoff(max(1, int(shadow_retention_days)))
    try:
        if dry_run:
            return int(
                conn.execute(
                    "SELECT COUNT(*) FROM analysis_shadow_results WHERE created_at < ?",
                    (cutoff,),
                ).fetchone()[0]
            )
        cur = conn.execute(
            "DELETE FROM analysis_shadow_results WHERE created_at < ?", (cutoff,)
        )
        removed = int(cur.rowcount)
        if commit:
            conn.commit()
        return removed
    except sqlite3.Error:
        return 0


def prune_old_data(
    conn: sqlite3.Connection,
    *,
    retention_days: int,
    dry_run: bool = False,
    shadow_retention_days: int | None = None,
    worker_heartbeat_retention_days: int = 7,
    seq_state_retention_days: int = 180,
    search_history_retention_days: int = 180,
) -> dict[str, Any]:
    """Delete analysis results older than retention_days.

    SQLite has no foreign keys here, so child rows are removed explicitly before
    the article row. All deletes share one transaction; a failure leaves nothing
    half-deleted. VACUUM is a separate step because it cannot run in a transaction.
    """
    if not dry_run:
        namespace_guard.ensure_namespace_binding(conn, analysis_contract.configured_namespace())
    cutoff = _retention_cutoff(retention_days)
    shadow_retention = (
        retention_days if shadow_retention_days is None else max(1, int(shadow_retention_days))
    )
    article_subquery = "SELECT article_id FROM analyzed_articles WHERE analyzed_at < ?"
    tables = (
        "article_tags",
        "extractions",
        "article_checklists",
        "favorites",
        "browse_history",
        "notifications",
        "article_embeddings",
        "article_value_scores",
        "embedding_backfill_state",
    )
    counts: dict[str, int] = {}
    stage_cache_keys: list[str] = []
    cache_table_ok = True
    try:
        # WP7: article associations/cache entries/near-duplicate hints cascade.
        try:
            if dry_run:
                counts["stage_cache_articles"] = int(
                    conn.execute(
                        "SELECT COUNT(*) FROM stage_cache_articles WHERE article_id IN ("
                        + article_subquery + ")",
                        (cutoff,),
                    ).fetchone()[0]
                )
                counts["stage_cache"] = int(
                    conn.execute(
                        "SELECT COUNT(DISTINCT sca.cache_key) FROM stage_cache_articles sca"
                        " WHERE sca.article_id IN (" + article_subquery + ")"
                        " AND NOT EXISTS (SELECT 1 FROM stage_cache_articles other"
                        "   WHERE other.cache_key = sca.cache_key"
                        "   AND other.article_id NOT IN (" + article_subquery + "))",
                        (cutoff, cutoff),
                    ).fetchone()[0]
                )
                counts["near_duplicate_hints"] = int(
                    conn.execute(
                        "SELECT COUNT(*) FROM near_duplicate_hints WHERE article_id IN ("
                        + article_subquery + ") OR candidate_article_id IN (" + article_subquery + ")",
                        (cutoff, cutoff),
                    ).fetchone()[0]
                )
            else:
                stage_cache_keys = [
                    str(row[0])
                    for row in conn.execute(
                        "SELECT DISTINCT cache_key FROM stage_cache_articles WHERE article_id IN ("
                        + article_subquery + ")",
                        (cutoff,),
                    ).fetchall()
                ]
        except sqlite3.Error:
            cache_table_ok = False
            if dry_run:
                counts["stage_cache_articles"] = 0
                counts["stage_cache"] = 0
                counts["near_duplicate_hints"] = 0
        # notification_reads 没有 article_id，必须在 notifications 被删前按通知 id 清掉。
        if dry_run:
            counts["notification_reads"] = int(
                conn.execute(
                    "SELECT COUNT(*) FROM notification_reads WHERE notification_id IN ("
                    "SELECT id FROM notifications WHERE article_id IN (" + article_subquery + "))",
                    (cutoff,),
                ).fetchone()[0]
            )
        else:
            counts["notification_reads"] = int(
                conn.execute(
                    "DELETE FROM notification_reads WHERE notification_id IN ("
                    "SELECT id FROM notifications WHERE article_id IN (" + article_subquery + "))",
                    (cutoff,),
                ).rowcount
            )
        for table in tables:
            if dry_run:
                counts[table] = int(
                    conn.execute(
                        f"SELECT COUNT(*) FROM {table} WHERE article_id IN ({article_subquery})",
                        (cutoff,),
                    ).fetchone()[0]
                )
            else:
                cur = conn.execute(
                    f"DELETE FROM {table} WHERE article_id IN ({article_subquery})", (cutoff,)
                )
                counts[table] = int(cur.rowcount)
        if not dry_run and cache_table_ok:
            try:
                delete_keys = []
                for key in stage_cache_keys:
                    remaining = conn.execute(
                        "SELECT 1 FROM stage_cache_articles WHERE cache_key = ?"
                        " AND article_id NOT IN (" + article_subquery + ") LIMIT 1",
                        (key, cutoff),
                    ).fetchone()
                    if remaining is None:
                        delete_keys.append(key)
                if delete_keys:
                    placeholders = ",".join("?" for _ in delete_keys)
                    counts["stage_cache"] = int(
                        conn.execute(
                            "DELETE FROM stage_cache WHERE cache_key IN (" + placeholders + ")",
                            delete_keys,
                        ).rowcount
                    )
                else:
                    counts["stage_cache"] = 0
                counts["stage_cache_articles"] = int(
                    conn.execute(
                        "DELETE FROM stage_cache_articles WHERE article_id IN ("
                        + article_subquery + ")",
                        (cutoff,),
                    ).rowcount
                )
                counts["near_duplicate_hints"] = int(
                    conn.execute(
                        "DELETE FROM near_duplicate_hints WHERE article_id IN ("
                        + article_subquery + ") OR candidate_article_id IN (" + article_subquery + ")",
                        (cutoff, cutoff),
                    ).rowcount
                )
            except sqlite3.Error:
                counts.setdefault("stage_cache", 0)
                counts.setdefault("stage_cache_articles", 0)
                counts.setdefault("near_duplicate_hints", 0)
        if dry_run:
            counts["analyzed_articles"] = int(
                conn.execute(
                    "SELECT COUNT(*) FROM analyzed_articles WHERE analyzed_at < ?", (cutoff,)
                ).fetchone()[0]
            )
            counts["runs"] = int(
                conn.execute("SELECT COUNT(*) FROM runs WHERE started_at < ?", (cutoff,)).fetchone()[0]
            )
            counts["analysis_jobs"] = int(
                conn.execute(
                    "SELECT COUNT(*) FROM analysis_jobs"
                    " WHERE status IN ('succeeded','failed','cancelled')"
                    " AND substr(replace(COALESCE(finished_at, created_at), 'T', ' '), 1, 19) < ?",
                    (cutoff,),
                ).fetchone()[0]
            )
            counts["llm_attempts"] = int(
                conn.execute(
                    "SELECT COUNT(*) FROM llm_attempts WHERE created_at < ?", (cutoff,)
                ).fetchone()[0]
            )
            counts["llm_stage_events"] = int(
                conn.execute(
                    "SELECT COUNT(*) FROM llm_stage_events WHERE created_at < ?", (cutoff,)
                ).fetchone()[0]
            )
            counts["analysis_shadow_results"] = prune_analysis_shadow(
                conn,
                shadow_retention_days=shadow_retention,
                dry_run=True,
                commit=False,
            )
        else:
            counts["analyzed_articles"] = int(
                conn.execute("DELETE FROM analyzed_articles WHERE analyzed_at < ?", (cutoff,)).rowcount
            )
            counts["runs"] = int(
                conn.execute("DELETE FROM runs WHERE started_at < ?", (cutoff,)).rowcount
            )
            counts["analysis_jobs"] = int(
                conn.execute(
                    "DELETE FROM analysis_jobs"
                    " WHERE status IN ('succeeded','failed','cancelled')"
                    " AND substr(replace(COALESCE(finished_at, created_at), 'T', ' '), 1, 19) < ?",
                    (cutoff,),
                ).rowcount
            )
            # Job dependency links have no FK; drop links of pruned jobs.
            conn.execute(
                "DELETE FROM analysis_job_runs WHERE job_id NOT IN"
                " (SELECT id FROM analysis_jobs)"
            )
            counts["llm_attempts"] = int(
                conn.execute(
                    "DELETE FROM llm_attempts WHERE created_at < ?", (cutoff,)
                ).rowcount
            )
            counts["llm_stage_events"] = int(
                conn.execute(
                    "DELETE FROM llm_stage_events WHERE created_at < ?", (cutoff,)
                ).rowcount
            )
            counts["analysis_shadow_results"] = prune_analysis_shadow(
                conn,
                shadow_retention_days=shadow_retention,
                dry_run=False,
                commit=False,
            )
        counts["user_search_history"] = prune_user_search_history(
            conn,
            retention_days=max(1, int(search_history_retention_days)),
            dry_run=dry_run,
        )
        seq_cutoff_days = max(int(retention_days), max(1, int(seq_state_retention_days)))
        counts.update(
            _prune_wp3_wp4_data(
                conn,
                cutoff=cutoff,
                dry_run=dry_run,
                worker_heartbeat_cutoff=_retention_cutoff_iso(
                    max(1, int(worker_heartbeat_retention_days)), millis=True
                ),
                ingest_seq_cutoff=_retention_cutoff_iso(seq_cutoff_days, millis=True),
                # Use the same cutoff predicate as ingest_events so dry-run and
                # real prune protect exactly the rows that remain after deletion.
                ingest_events_cutoff_iso=cutoff,
            )
        )
        if not dry_run:
            conn.commit()
    except Exception:
        conn.rollback()
        raise
    return {
        "cutoff": cutoff,
        "retention_days": retention_days,
        "dry_run": dry_run,
        "deleted": counts,
    }


def vacuum(conn: sqlite3.Connection) -> None:
    """Reclaim file space after a large prune. Caller must have no open transaction."""
    conn.commit()
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    conn.execute("VACUUM")


# ------------------------------------------------------------------ search
def _undated_excluded(
    conn: sqlite3.Connection,
    *,
    terms: Sequence[str],
    tag_ids: Sequence[str],
    categories: Sequence[str] | None,
    sources: Sequence[str] | None,
    industries: Sequence[str] | None,
    published_from: str | None,
    published_to: str | None,
    min_relevance: float | None = None,
    value_band: str | None = None,
    value_active: bool = False,
) -> int:
    """带日期过滤时被排除的「无日期」命中数；不筛日期时返回 0。

    条件与 search_candidates 逐项同源（signal / category / source），只有日期那一段
    换成「判不出日期」——这就是「本来命中、只因日期不可判定而被筛掉」的那批。
    """
    if not (published_from or published_to):
        return 0
    clauses, args = _signal_clauses(
        conn, terms, tag_ids, min_relevance, value_band=value_band, value_active=value_active
    )
    if categories is not None:
        if not categories:
            return 0
        placeholders = ",".join("?" for _ in categories)
        clauses.append("COALESCE(a.category, '') IN (" + placeholders + ")")
        args.extend(categories)
    if industries is not None:
        if not industries:
            return 0
        placeholders = ",".join("?" for _ in industries)
        clauses.append("COALESCE(a.industry, '') IN (" + placeholders + ")")
        args.extend(industries)
    src_clauses, src_args = _source_clause(sources)
    clauses.extend(src_clauses)
    args.extend(src_args)
    clauses.append(_DAY_MISSING_SQL)
    row = conn.execute(
        "SELECT COUNT(*) FROM analyzed_articles a WHERE " + " AND ".join(clauses),
        args,
    ).fetchone()
    return int(row[0]) if row else 0


def _signal_clauses(
    conn: sqlite3.Connection,
    terms: Sequence[str],
    tag_ids: Sequence[str],
    min_relevance: float | None = None,
    *,
    value_band: str | None = None,
    value_active: bool = False,
) -> tuple[list[str], list[Any]]:
    """检索命中的信号条件：命中任一标签，或标题/正文包含任一词。

    抽出来是为了让 search_candidates（取候选）与 search_grouped 的
    undated_excluded 统计用同一份条件——两处各写一遍，将来改了一处就会出现
    「统计说排除了 N 篇，实际筛掉的却是另一批」。

    标签必须带正置信度才算信号：search.score_article 对 confidence<=0 的标签直接
    `continue`，has_signal 随后也会把这类行判为「无关系」。SQL 侧不跟着卡，
    零置信度标签的行会占掉候选集名额、并被算进 undated_excluded——报出「有 N 篇
    只因日期不可判定被排除」，而它们本来就不会出现在结果里。
    """
    clauses: list[str] = []
    args: list[Any] = []
    signal: list[str] = []
    if tag_ids:
        placeholders = ",".join("?" for _ in tag_ids)
        signal.append(
            "a.article_id IN (SELECT article_id FROM article_tags"
            " WHERE tag IN (" + placeholders + ") AND confidence > 0)"
        )
        args.extend(tag_ids)
    # term 与 title/body 都过同一个 _norm：空白（含 \u2003 这类从网页复制的窄空格）
    # 与非 ASCII 大小写（ÖBB / müller）都必须在预筛阶段就被折掉，否则 SQL 阶段丢行，
    # 打分阶段再准也没用。
    _ensure_norm_func(conn)
    for term in terms:
        needle = search_mod._norm(term)
        if not needle:
            continue
        signal.append(
            "(instr(COALESCE(a.title_norm, py_norm(a.title)), ?) > 0"
            " OR instr(COALESCE(a.body_norm, py_norm(a.body)), ?) > 0)"
        )
        args.extend([needle, needle])
    if signal:
        clauses.append("(" + " OR ".join(signal) + ")")
    if min_relevance is not None:
        score_col = "a.value_score" if value_active else "a.relevance_score"
        clauses.append(f"{score_col} IS NOT NULL AND {score_col} >= ?")
        args.append(float(min_relevance))
    if value_band:
        clause, band_args = _band_filter_clause(value_band, value_active)
        clauses.append(clause)
        args.extend(band_args)
    return clauses, args


def search_candidates(
    conn: sqlite3.Connection,
    *,
    terms: Sequence[str],
    tag_ids: Sequence[str],
    categories: Sequence[str] | None = None,
    sources: Sequence[str] | None = None,
    industries: Sequence[str] | None = None,
    published_from: str | None = None,
    published_to: str | None = None,
    min_relevance: float | None = None,
    value_band: str | None = None,
    value_active: bool = False,
    sort: str = "relevance",
    limit: int = _CANDIDATE_LIMIT,
    include_body: bool = False,
) -> list[dict[str, Any]]:
    """Rows that might match, prefiltered in SQL before scoring.

    Scoring needs the title, the body and the tag confidences, so it cannot be
    done in SQL. This function's only job is to keep the Python side from
    loading the whole table: a candidate must either carry one of the queried
    tags or contain one of the terms literally.

    Literal matching uses instr() rather than LIKE on purpose: a keyword is user
    input, and LIKE would let "%" and "_" act as wildcards, so searching for
    "50%" would quietly match every row.

    `limit` is a safety valve, not pagination -- it bounds worst-case memory when
    a one-character keyword matches everything. The caller re-ranks by relevance
    (see search_grouped), so this order is not the display order; it only decides
    *which* rows survive the cut.

    That choice has to be deterministic and meaningful. Without ORDER BY, SQLite
    returns rows in whatever order the scan happens to produce, so once a query
    exceeds `limit` two identical runs can truncate to different sets and the user
    sees results appear and disappear between refreshes. Newest-first is the same
    bias the product wants (recent news matters more), and `article_id` breaks
    full ties so the set never depends on scan order.

    `idx_analyzed_recency` exists to make that ordering cheap, and the win is much
    larger than the sort itself. Without the index SQLite has to evaluate every
    hit before it can order them, so the per-row `py_norm` scan runs over the whole
    match set even though only `limit` rows are kept. With the index it walks in
    index order and stops after `limit` rows. Measured on 20000 matching rows,
    limit=2000: 3.9s -> 0.07s when the term is in the title, 11.9s -> 0.82s when
    it is only in the body. The two differ by a factor because the prefilter's OR
    short-circuits on a title hit and never normalizes the 6000-char body, so do
    not quote the cheaper number as the normal case -- most specific terms only
    appear in the body. Benchmarking just the ORDER BY clause (no py_norm) shows
    0.01s vs 0.002s and badly understates this, because that plan never had to
    normalize the rows it discards.
    """
    clauses: list[str] = []
    args: list[Any] = []

    signal, signal_args = _signal_clauses(
        conn, terms, tag_ids, min_relevance, value_band=value_band, value_active=value_active
    )
    clauses.extend(signal)
    args.extend(signal_args)

    if categories is not None:
        if not categories:
            return []
        placeholders = ",".join("?" for _ in categories)
        clauses.append("COALESCE(a.category, '') IN (" + placeholders + ")")
        args.extend(categories)
    if industries is not None:
        if not industries:
            return []
        placeholders = ",".join("?" for _ in industries)
        clauses.append("COALESCE(a.industry, '') IN (" + placeholders + ")")
        args.extend(industries)

    # 时间与来源筛选和 list_analyzed 共用同一套子句，两处口径必须一致：
    # 否则同一批数据在「浏览」和「检索」里被筛出不同的集合，用户会以为丢数据。
    src_clauses, src_args = _source_clause(sources)
    clauses.extend(src_clauses)
    args.extend(src_args)
    time_clauses, time_args = _time_clauses(published_from, published_to)
    clauses.extend(time_clauses)
    args.extend(time_args)

    # ORDER BY 必须在截断前定序，否则同一查询两次可能截到不同集合，用户会看到
    # 结果忽有忽无。它同时决定「命中超过 limit 时保留哪些」——取最新的，所以
    # 顺序本身就是产品行为，不只是稳定性。该表达式有 idx_analyzed_recency
    # 支撑（见 _POST_MIGRATION_SQL）：没有这个索引时先算完全部命中行才能排序，
    # 于是每行的 py_norm 都要跑一遍，即使最后只留 limit 行。2 万行全命中、
    # limit=2000 实测（本机 min-of-2）：标题命中 3.9s → 0.07s；仅正文命中
    # 11.9s → 0.82s（预筛的 OR 在标题命中时短路，不会归一 6000 字正文，所以
    # 两条路径成本差一个档，别把 0.07s 当成常态——用户查的细分词大多只在正文）。
    #
    # 没有任何 signal（terms 与 tag_ids 都空）时 where 为空串，会退化成全表扫描。
    # 生产路径走不到：search_grouped 在 query.is_empty 处提前返回空结果。这里保留
    # 该行为而不是返回 []，是因为本函数是公开的候选集查询，"不限条件" 是合理语义，
    # 由调用方负责判空。
    # 排序必须和调用方的意图一致，因为它决定「超过 limit 时留哪一批」。
    # 按时间升序查却仍用「最新优先」截断，会把用户想看的最老的几条直接截掉，
    # 结果集里只剩最新的 2000 行——不报错，但答案是错的。
    # relevance 模式仍按最新优先截断：相关度要在 Python 侧算完才知道，SQL 阶段
    # 拿不到，只能先按一个与产品偏好一致（新的更重要）的次序取候选。
    # 截断键必须与 _LIST_ORDERS / search_grouped 用同一个时间表达式，否则「筛 11-01
    # 的窗口」和「留哪 2000 行」用的是两套时间口径：升序查会把真实时刻最老的行截掉，
    # 留下墙钟最老的（生产库 29% 的行两者不在同一天）。
    if sort not in SEARCH_SORTS:
        raise ValueError(f"未知排序: {sort}")
    # ASC 时 SQLite 把 NULL 排在最前，两列皆空的行会占掉「最早」的名额；加 IS NULL
    # 前缀把它们压到最后，只影响截断保留哪一批。空白文本键不是 NULL，本前缀不改变其顺序。
    # 该顺序由 idx_analyzed_asc_undated_last 支撑（DDL 见 _POST_MIGRATION_SQL），
    # 否则 2 万行全命中会退化成一整轮临时排序，LIMIT 无法提前停止。
    cutoff_order = (
        f"({_TIME_EXPR} IS NULL), {_TIME_EXPR} ASC, a.article_id ASC"
        if sort == "published_asc"
        else f"{_TIME_EXPR} DESC, a.article_id DESC"
    )
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    body_column = ", a.body" if include_body else ""
    rows = conn.execute(
        "SELECT a.article_id, a.source, a.url, a.title,"
        " a.published_at, a.published_at_utc, a.content_length,"
        " a.category, a.category_confidence, a.category_engine,"
        " a.industry, a.industry_confidence, a.industry_engine,"
        " a.relevance_score, a.relevance_engine, a.relevance_reason,"
        " a.value_score, a.value_band, a.category_fit, a.value_engine, a.value_reason, a.value_score_version,"
        " a.tag_engine, a.analyzed_at,"
        " COALESCE(a.title_norm, py_norm(a.title)) AS title_norm,"
        " COALESCE(a.body_norm, py_norm(a.body)) AS body_norm"
        + body_column
        + " FROM analyzed_articles a " + where
        + " ORDER BY " + cutoff_order
        + " LIMIT ?",
        [*args, limit],
    ).fetchall()

    out: list[dict[str, Any]] = []
    for row in rows:
        item = dict(row)
        item["tag_confidences"] = {}
        item["tags"] = []
        out.append(item)

    if not out:
        return out

    # 每个候选都要自己的标签置信度：这就是「标签置信度」这一项打分的输入。
    # 分批 IN 查询避免逐行往返，也避开 SQLite 的变量个数上限。
    ids = [r["article_id"] for r in out]
    by_id = {r["article_id"]: r for r in out}
    for chunk_start in range(0, len(ids), 500):
        chunk = ids[chunk_start : chunk_start + 500]
        placeholders = ",".join("?" for _ in chunk)
        for tr in conn.execute(
            "SELECT article_id, tag, confidence, evidence, engine FROM article_tags"
            " WHERE article_id IN (" + placeholders + ")",
            chunk,
        ):
            entry = by_id[tr["article_id"]]
            entry["tag_confidences"][tr["tag"]] = tr["confidence"]
            entry["tags"].append(
                {
                    "tag": tr["tag"],
                    "confidence": tr["confidence"],
                    "evidence": tr["evidence"],
                    "engine": tr["engine"],
                }
            )
    return out


def set_body(conn: sqlite3.Connection, *, article_id: str, body: str, commit: bool = True) -> bool:
    """Write only the body column, leaving every derived field untouched.

    The guard mirrors the candidate set used by the backfill command: only rows
    that still have no body are written. Without it, a snapshot taken before a
    concurrent analyse run could overwrite the body that run just wrote with an
    older copy.

    Returns whether the row was actually written. The guard can reject the write
    (another process filled the row first), and the backfill reports a `filled`
    count to the user -- counting a no-op as filled would make progress look better
    than it is.
    """
    namespace_guard.ensure_namespace_binding(conn, analysis_contract.configured_namespace())
    cur = conn.execute(
        "UPDATE analyzed_articles SET body = ?, body_norm = ?"
        " WHERE article_id = ? AND (body IS NULL OR body = '')",
        (body, search_mod._norm(body) if body else None, article_id),
    )
    written = cur.rowcount > 0
    if commit:
        conn.commit()
    return written


def set_industry(
    conn: sqlite3.Connection,
    *,
    article_id: str,
    industry: str,
    confidence: float | None,
    engine: str,
    commit: bool = True,
) -> bool:
    """Write only the industry columns, never overwriting an existing industry."""
    namespace_guard.ensure_namespace_binding(conn, analysis_contract.configured_namespace())
    cur = conn.execute(
        "UPDATE analyzed_articles SET industry = ?, industry_confidence = ?, industry_engine = ?"
        " WHERE article_id = ? AND (industry IS NULL OR industry = '')",
        (industry, confidence, engine, article_id),
    )
    written = cur.rowcount > 0
    if commit:
        conn.commit()
    return written


def set_relevance(
    conn: sqlite3.Connection,
    *,
    article_id: str,
    score: float,
    engine: str,
    reason: str,
    commit: bool = True,
) -> bool:
    """Write only the semantic relevance columns, never overwriting an existing score."""
    namespace_guard.ensure_namespace_binding(conn, analysis_contract.configured_namespace())
    cur = conn.execute(
        "UPDATE analyzed_articles SET relevance_score = ?, relevance_engine = ?, relevance_reason = ?"
        " WHERE article_id = ? AND relevance_score IS NULL",
        (score, engine, reason, article_id),
    )
    written = cur.rowcount > 0
    if commit:
        conn.commit()
    return written


VALUE_SCORE_VERSION = "value-v2"


def save_value_score(
    conn: sqlite3.Connection,
    *,
    article_id: str,
    result: dict[str, Any],
    score_version: str | None = None,
    commit: bool = True,
) -> bool:
    """写入/覆盖一条版本化价值分，并把当前 v2 物化到 analyzed_articles.value_*。

    版本表是详情/审计/未来重校准的来源；主表 value_* 仅是当前激活版本的热读缓存，
    两处更新在同一 SAVEPOINT 内完成。旧 relevance_* 列完全不动（用于 legacy 回滚与推荐）。
    """
    namespace_guard.ensure_namespace_binding(conn, analysis_contract.configured_namespace())
    version = str(score_version or result.get("score_version") or VALUE_SCORE_VERSION)
    exists = conn.execute(
        "SELECT 1 FROM analyzed_articles WHERE article_id = ?", (article_id,)
    ).fetchone()
    if exists is None:
        return False
    if not commit and not conn.in_transaction:
        conn.execute("BEGIN")
    conn.execute("SAVEPOINT save_value_score")
    try:
        value_score = float(result["value_score"])
        category_fit = float(result["category_fit"])
        value_band = str(result["value_band"])
        category = str(result.get("category") or "")
        reason = str(result.get("reason") or "")
        engine = str(result.get("engine") or "rules")
        model = str(result.get("model") or "")
        prompt_version = str(result.get("prompt_version") or "")
        status = str(result.get("status") or "ok")
        conn.execute(
            """INSERT INTO article_value_scores
               (article_id, score_version, category, value_score, value_band, category_fit,
                dimensions_json, evidence_json, reason, engine, model, prompt_version,
                status, computed_at)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
               ON CONFLICT(article_id, score_version) DO UPDATE SET
                 category=excluded.category, value_score=excluded.value_score,
                 value_band=excluded.value_band, category_fit=excluded.category_fit,
                 dimensions_json=excluded.dimensions_json, evidence_json=excluded.evidence_json,
                 reason=excluded.reason, engine=excluded.engine, model=excluded.model,
                 prompt_version=excluded.prompt_version, status=excluded.status,
                 computed_at=excluded.computed_at""",
            (
                article_id, version, category, value_score, value_band, category_fit,
                json.dumps(result.get("dimensions") or {}, ensure_ascii=False),
                json.dumps(result.get("evidence") or {}, ensure_ascii=False),
                reason, engine, model, prompt_version, status, _now(),
            ),
        )
        if version == VALUE_SCORE_VERSION:
            conn.execute(
                "UPDATE analyzed_articles SET value_score = ?, value_band = ?, category_fit = ?,"
                " value_engine = ?, value_reason = ?, value_score_version = ?"
                " WHERE article_id = ?",
                (value_score, value_band, category_fit, engine, reason, version, article_id),
            )
        conn.execute("RELEASE save_value_score")
        if commit:
            conn.commit()
        return True
    except Exception:
        conn.execute("ROLLBACK TO save_value_score")
        conn.execute("RELEASE save_value_score")
        raise


def get_value_score(
    conn: sqlite3.Connection, article_id: str, *, score_version: str = VALUE_SCORE_VERSION
) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT * FROM article_value_scores WHERE article_id = ? AND score_version = ?",
        (article_id, score_version),
    ).fetchone()
    if row is None:
        return None
    item = dict(row)
    item["dimensions"] = _load_json(item.pop("dimensions_json", "{}"))
    item["evidence"] = _load_json(item.pop("evidence_json", "{}"))
    return item


def value_score_stats(
    conn: sqlite3.Connection, *, score_version: str = VALUE_SCORE_VERSION
) -> dict[str, Any]:
    """按档位/引擎/状态/分类汇总版本表，供回填报告与校准验收。"""
    overall = conn.execute(
        "SELECT COUNT(*), AVG(value_score), MIN(value_score), MAX(value_score),"
        " AVG(category_fit) FROM article_value_scores WHERE score_version = ?",
        (score_version,),
    ).fetchone()
    def _group(col: str) -> dict[str, int]:
        return {
            str(r[0] if r[0] is not None else ""): int(r[1])
            for r in conn.execute(
                f"SELECT {col}, COUNT(*) FROM article_value_scores"
                " WHERE score_version = ? GROUP BY " + col + " ORDER BY COUNT(*) DESC",
                (score_version,),
            )
        }
    return {
        "version": score_version,
        "total": int(overall[0] or 0),
        "avg": round(float(overall[1]), 4) if overall[1] is not None else None,
        "min": round(float(overall[2]), 4) if overall[2] is not None else None,
        "max": round(float(overall[3]), 4) if overall[3] is not None else None,
        "avg_category_fit": round(float(overall[4]), 4) if overall[4] is not None else None,
        "bands": _group("value_band"),
        "engines": _group("engine"),
        "statuses": _group("status"),
        "categories": _group("category"),
    }


def shape_value_row(row: dict[str, Any], *, value_active: bool) -> dict[str, Any]:
    """按 VALUE_SCORE_ACTIVE 统一响应口径：v2 激活时把 value_* 暴露并映射旧字段；legacy 时隐藏 v2。"""
    has_value = row.get("value_score") is not None
    if value_active and has_value:
        score = float(row["value_score"])
        row["value_score"] = score
        row["value_band"] = row.get("value_band")
        fit = row.get("category_fit")
        row["category_fit"] = float(fit) if fit is not None else None
        row["score_version"] = str(row.get("value_score_version") or VALUE_SCORE_VERSION)
        row["relevance_score"] = score
        if row.get("value_engine") is not None:
            row["relevance_engine"] = row["value_engine"]
        if row.get("value_reason") is not None:
            row["relevance_reason"] = row["value_reason"]
    else:
        row["value_score"] = None
        row["value_band"] = None
        row["category_fit"] = None
        row["score_version"] = "legacy-v1"
    for internal_key in ("value_engine", "value_reason", "value_score_version"):
        row.pop(internal_key, None)
    return row


def shape_value_rows(rows: list[dict[str, Any]], *, value_active: bool) -> list[dict[str, Any]]:
    for row in rows:
        shape_value_row(row, value_active=value_active)
    return rows

def set_body_html(
    conn: sqlite3.Connection, *, article_id: str, body_html: str, commit: bool = True
) -> bool:
    """Write only the body_html column, with the same no-overwrite guard as set_body."""
    namespace_guard.ensure_namespace_binding(conn, analysis_contract.configured_namespace())
    body_html = html_sanitize.sanitize_body_html(body_html) or ""
    if not body_html.strip():
        # Upstream HTML that sanitizes to nothing is not a usable backfill:
        # report False so the caller does not count it or burn its --limit budget.
        return False
    cur = conn.execute(
        "UPDATE analyzed_articles SET body_html = ?"
        " WHERE article_id = ? AND (body_html IS NULL OR body_html = '')",
        (body_html, article_id),
    )
    written = cur.rowcount > 0
    if commit:
        conn.commit()
    return written


# --------------------------------------------------------------- search

def search_grouped(
    conn: sqlite3.Connection,
    *,
    raw_query: str,
    tags: list[TagDef],
    category_order: Sequence[str] = (),
    categories: Sequence[str] | None = None,
    sources: Sequence[str] | None = None,
    industries: Sequence[str] | None = None,
    published_from: str | None = None,
    published_to: str | None = None,
    min_relevance: float | None = None,
    value_band: str | None = None,
    value_active: bool = False,
    per_category: int = 20,
    include_body: bool = False,
    sort: str = "relevance",
) -> dict[str, Any]:
    """Score every candidate, then group by category and rank inside each group.

    Returning groups rather than one flat ranked list is the whole point: the
    product asks for five categories as the outer structure, and a flat list
    would force the frontend to re-sort by a score it never receives.
    """
    query = search_mod.resolve_query(raw_query, tags)
    if query.is_empty:
        # 形状与正常返回一致（缺键会让前端 branch 出 undefined）：空查询同样要带
        # sort/returned/truncated/undated_excluded，否则前端得为「空结果」单独
        # 兜一套字段默认值，而这套默认值迟早会跟真实返回漂移。
        return {
            "query": raw_query,
            "matched_tags": [],
            "terms": [],
            "groups": [],
            "total": 0,
            "sort": sort,
            "returned": 0,
            "truncated": False,
            "undated_excluded": 0,
        }

    # 多取一行用来判断「是否还有更多」：只比对 len(rows) == limit 的话，库里恰好
    # 2000 行时会误报截断（其实全取完了），而把 limit 传死又不随将来改动走。
    rows = search_candidates(
        conn,
        terms=query.term_texts,
        tag_ids=query.tag_ids,
        categories=categories,
        sources=sources,
        industries=industries,
        published_from=published_from,
        published_to=published_to,
        min_relevance=min_relevance,
        value_band=value_band,
        value_active=value_active,
        # 排序影响截断方向：按时间升序查时不能还按「最新优先」取候选，
        # 否则最老的那批恰好是被截掉的那批。
        sort=sort,
        limit=_CANDIDATE_LIMIT + 1,
        include_body=include_body,
    )
    undated_excluded = _undated_excluded(
        conn,
        terms=query.term_texts,
        tag_ids=query.tag_ids,
        categories=categories,
        sources=sources,
        industries=industries,
        published_from=published_from,
        published_to=published_to,
        min_relevance=min_relevance,
        value_band=value_band,
        value_active=value_active,
    )
    truncated = len(rows) > _CANDIDATE_LIMIT
    if truncated:
        rows = rows[:_CANDIDATE_LIMIT]
        # 打满上限说明预筛基本没起作用（典型的是一两个泛词），返回的 total 会偏小，
        # 且偏多少无法从响应里看出来。留一条 WARNING 让运维知道该收紧关键词，
        # 而不是把「排序看起来不对」当成打分逻辑的 bug。
        LOG.warning(
            "检索候选集打满上限 %d，结果可能不完整：terms=%d tag_ids=%d",
            _CANDIDATE_LIMIT,
            len(query.term_texts),
            len(query.tag_ids),
        )

    scored: list[tuple[float, dict[str, Any]]] = []
    for row in rows:
        rel = search_mod.score_article(
            query,
            title=row["title"],
            body=row.get("body"),
            tag_confidences=row["tag_confidences"],
            title_norm=row.get("title_norm"),
            body_norm=row.get("body_norm"),
        )
        if not search_mod.has_signal(rel):
            continue
        item = dict(row)
        item.pop("tag_confidences", None)
        item.pop("title_norm", None)
        item.pop("body_norm", None)
        item["relevance"] = rel.as_dict()
        if not include_body:
            item.pop("body", None)
        scored.append((rel.score, item))

    # 同分兜底：先按发布时间倒序，最后用 article_id 打破完全平局。少了最后这一
    # 层，同分同时间的多篇按 SQLite 返回顺序排，查询计划一变排列就会抖——而前端
    # 拿到的 items[] 顺序就是最终展示顺序，抖动等于用户看到列表顺序会变。
    if sort == "relevance":
        scored.sort(
            key=lambda pair: (
                pair[0],
                pair[1].get("published_at_utc") or pair[1].get("published_at") or "",
                pair[1]["article_id"],
            ),
            reverse=True,
        )
    elif sort in ("published_desc", "published_asc"):
        # 按时间排时相关度仍要能决定同秒内的顺序：同一批站点的发布时间常见
        # 精确到分钟甚至全是 00:00:00，只按时间排会让同一天的几十篇恒为某一种
        # 任意顺序。两级键都带上，时间主序、相关度次序。
        #
        # 相关度这一级始终「高的在前」，所以不能用 reverse 一刀切（升序时
        # reverse=False 会把低分排前面），只能把分数取负后统一升序。
        if sort == "published_desc":
            scored.sort(
                key=lambda pair: (
                    pair[1].get("published_at_utc") or pair[1].get("published_at") or "",
                    pair[0],
                    pair[1]["article_id"],
                ),
                reverse=True,
            )
        else:
            scored.sort(
                key=lambda pair: (
                    (pair[1].get("published_at_utc") or pair[1].get("published_at") or "") == "",
                    pair[1].get("published_at_utc") or pair[1].get("published_at") or "",
                    -pair[0],
                    pair[1]["article_id"],
                ),
            )
    else:
        raise ValueError(f"未知排序: {sort}")

    buckets: dict[str, list[dict[str, Any]]] = {}
    for _, item in scored:
        buckets.setdefault(item.get("category") or "", []).append(item)

    # 先按调用方给的固定类顺序输出（前端五段布局稳定），再补上不在顺序里
    # 的类（other、以及分类功能上线前的历史 NULL 行）。
    ordered = [c for c in category_order if c in buckets]
    known = set(ordered)
    ordered.extend(sorted(k for k in buckets if k not in known))

    groups: list[dict[str, Any]] = [
        {
            "category": key,
            "count": len(buckets[key]),
            "items": buckets[key][:per_category],
        }
        for key in ordered
    ]
    return {
        "query": raw_query,
        "matched_tags": list(query.tag_ids),
        "terms": list(query.term_texts),
        "sort": sort,
        "groups": groups,
        # 候选集（最多 2000 行）内命中的行数，不是全库真实命中数：泛词被截断时
        # 这个值会偏小。前端展示「共 N 条」时应理解为「本次返回范围内的条数」。
        "total": len(scored),
        # 实际渲染出去的条数（每类封顶 per_category 之后），与 total 的差额
        # 就是「还有更多没显示」，前端据此决定要不要显示「查看更多」。
        "returned": sum(len(g["items"]) for g in groups),
        # 候选集是否被 _CANDIDATE_LIMIT 截断。为 true 时 total 只是下界，
        # 前端必须提示「结果可能不完整」，不能把 total 当成全库命中数展示。
        "truncated": truncated,
        # 带日期过滤时，有多少篇「本来命中关键词与分类/来源条件，但两个时间列都
        # 判不出日期」的文章被排除在外。不带日期过滤时恒为 0（此时没有东西被排除）。
        #
        # 必须单独数：total 只数筛完剩下的，用户看到「共 20 条」而实际库里有 23 篇
        # 命中，会以为丢了数据。统计口径与 list_analyzed 的 undated_excluded 一致，
        # 且同样不受 _CANDIDATE_LIMIT 截断影响——它是 COUNT(*)，不是对 rows 数一遍。
        "undated_excluded": undated_excluded,
    }


# --- semantic embeddings（语义检索向量表）-----------------------------------


EMBEDDING_PREPROCESS_VERSION = "article-embed-v1"
# Legacy rows created before preprocess_version was recorded were embedded
# under the v1 preprocessing; an empty value must not be reusable under a new version.
LEGACY_EMBEDDING_PREPROCESS_VERSION = EMBEDDING_PREPROCESS_VERSION


def article_embed_text(title: str | None, body: str | None, *, max_chars: int = 500) -> str:
    """嵌入文本 = 标题 + 换行 + 正文前 max_chars 字（对齐 bge-small-zh 的 512 token 上限）。"""
    return f"{(title or '').strip()}\n{((body or '')[:max_chars]).strip()}".strip()


def embedding_source_signature(
    *,
    content_hash: str | None,
    hash_version: str | None,
    title: str | None,
    body: str | None,
) -> tuple[str, str]:
    """WP7 embedding reuse signature (content hash/hash_version).

    Rows produced by WP3 carry analysis content_hash/hash_version; legacy rows
    without one fall back to a deterministic title+body digest versioned
    separately, so embedding reuse never depends on a single article_id.
    """
    ch = str(content_hash or "").strip()
    hv = str(hash_version or "").strip()
    if ch:
        return ch, hv or analysis_contract.HASH_VERSION
    payload = {"title": str(title or ""), "body": str(body or "")}
    return analysis_contract.sha256_prefixed(analysis_contract.canonical_json(payload)), "embedding-content-v1"


def embedding_text_hash(text: str) -> str:
    """text_hash = sha256(embed_text)[:16]：标题/正文变了 hash 就变，自动重嵌。"""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def save_embedding(
    conn: sqlite3.Connection,
    *,
    article_id: str,
    model: str,
    dim: int,
    vector: bytes,
    text_hash: str,
    created_at: str | None = None,
    content_hash: str = "",
    hash_version: str = "",
    preprocess_version: str = EMBEDDING_PREPROCESS_VERSION,
    commit: bool = True,
) -> None:
    """UPSERT 一条向量：一个 article_id 只留当前最新的一行。

    WP7: also persists content_hash/hash_version/preprocess_version so reuse
    is keyed by content signature + model + preprocessing version, not just
    text_hash.  Existing callers keep the old keyword arguments.
    """
    namespace_guard.ensure_namespace_binding(conn, analysis_contract.configured_namespace())
    conn.execute(
        "INSERT INTO article_embeddings (article_id, model, dim, vector, text_hash,"
        " content_hash, hash_version, preprocess_version, created_at)"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
        " ON CONFLICT(article_id) DO UPDATE SET model = excluded.model, dim = excluded.dim,"
        " vector = excluded.vector, text_hash = excluded.text_hash,"
        " content_hash = excluded.content_hash, hash_version = excluded.hash_version,"
        " preprocess_version = excluded.preprocess_version, created_at = excluded.created_at",
        (
            article_id, model, int(dim), vector, text_hash,
            str(content_hash or ""), str(hash_version or ""), str(preprocess_version or ""),
            created_at or _now_iso(),
        ),
    )
    # Successful embedding clears any retryable compensation state (idempotent).
    try:
        conn.execute(
            "DELETE FROM embedding_backfill_state WHERE article_id = ?", (article_id,)
        )
    except sqlite3.Error:
        LOG.debug("清理 embedding 补偿状态失败（忽略旧库）", exc_info=False)
    if commit:
        conn.commit()


def missing_embedding_ids(
    conn: sqlite3.Connection,
    *,
    model: str,
    max_chars: int = 500,
    preprocess_version: str = EMBEDDING_PREPROCESS_VERSION,
    limit: int | None = None,
) -> list[str]:
    """缺当前模型向量、或内容/模型/预处理签名已变化的文章 id（新的在前）。

    WP7: reuse requires model + text_hash + content_hash/hash_version +
    preprocess_version match.  Legacy rows with empty signature columns are
    accepted when their model/text_hash match, avoiding a forced full rebuild.
    """
    rows = conn.execute(
        "SELECT a.article_id, a.title, a.body, a.content_hash, a.hash_version,"
        " e.text_hash AS existing_hash,"
        " e.content_hash AS existing_content_hash,"
        " e.hash_version AS existing_hash_version,"
        " e.preprocess_version AS existing_preprocess_version"
        " FROM analyzed_articles a"
        " LEFT JOIN article_embeddings e ON e.article_id = a.article_id AND e.model = ?"
        " ORDER BY COALESCE(a.published_at, a.analyzed_at) DESC, a.article_id DESC",
        (model,),
    ).fetchall()
    out: list[str] = []
    for row in rows:
        expected = embedding_text_hash(
            article_embed_text(row["title"], row["body"], max_chars=max_chars)
        )
        expected_ch, expected_hv = embedding_source_signature(
            content_hash=row["content_hash"],
            hash_version=row["hash_version"],
            title=row["title"],
            body=row["body"],
        )
        existing_ch = str(row["existing_content_hash"] or "")
        existing_hv = str(row["existing_hash_version"] or "")
        existing_pv = str(row["existing_preprocess_version"] or "")
        if not existing_pv:
            existing_pv = LEGACY_EMBEDDING_PREPROCESS_VERSION
        reusable = (
            row["existing_hash"] == expected
            and (not existing_ch or existing_ch == expected_ch)
            and (not existing_hv or existing_hv == expected_hv)
            and existing_pv == str(preprocess_version or EMBEDDING_PREPROCESS_VERSION)
        )
        if reusable:
            continue
        out.append(row["article_id"])
        if limit is not None and len(out) >= limit:
            break
    return out


def get_embedding(conn: sqlite3.Connection, article_id: str) -> dict[str, Any] | None:
    """Return one article_embeddings row as a dict (WP7 reuse helper)."""
    try:
        row = conn.execute(
            "SELECT * FROM article_embeddings WHERE article_id = ?", (article_id,)
        ).fetchone()
    except sqlite3.Error:
        return None
    return dict(row) if row is not None else None


def embedding_reusable(
    existing: dict[str, Any] | None,
    *,
    model: str,
    text_hash: str,
    content_hash: str,
    hash_version: str,
    preprocess_version: str = EMBEDDING_PREPROCESS_VERSION,
) -> bool:
    """Whether an existing article embedding matches the current signature."""
    if not existing:
        return False
    if str(existing.get("model") or "") != str(model):
        return False
    if str(existing.get("text_hash") or "") != str(text_hash):
        return False
    existing_ch = str(existing.get("content_hash") or "")
    existing_hv = str(existing.get("hash_version") or "")
    existing_pv = str(existing.get("preprocess_version") or "")
    if not existing_pv:
        existing_pv = LEGACY_EMBEDDING_PREPROCESS_VERSION
    if existing_ch and existing_ch != str(content_hash):
        return False
    if existing_hv and existing_hv != str(hash_version):
        return False
    if existing_pv != str(preprocess_version or EMBEDDING_PREPROCESS_VERSION):
        return False
    return True


def embedding_stats(conn: sqlite3.Connection, *, model: str) -> dict[str, Any]:
    """向量覆盖率（给回填 CLI / 运维报告用）。"""
    total = int(conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0])
    covered = int(
        conn.execute(
            "SELECT COUNT(*) FROM article_embeddings WHERE model = ?", (model,)
        ).fetchone()[0]
    )
    return {
        "total": total,
        "covered": covered,
        "missing": max(0, total - covered),
        "coverage": (covered / total) if total else 0.0,
        "model": model,
    }


# --- WP1 embedding compensation state / coverage health ----------------------


def embedding_coverage_summary(conn: sqlite3.Connection, *, model: str) -> dict[str, Any]:
    """Cheap SQL coverage snapshot for search/health (no body scan, no IDs)."""
    total = int(conn.execute("SELECT COUNT(*) FROM analyzed_articles").fetchone()[0])
    covered = int(
        conn.execute(
            "SELECT COUNT(*) FROM analyzed_articles a"
            " JOIN article_embeddings e ON e.article_id = a.article_id AND e.model = ?",
            (model,),
        ).fetchone()[0]
    )
    missing = max(0, total - covered)
    retryable = 0
    try:
        retryable = int(
            conn.execute(
                "SELECT COUNT(*) FROM embedding_backfill_state s"
                " JOIN analyzed_articles a ON a.article_id = s.article_id"
                " WHERE s.model = ? AND s.status = 'retryable'"
                " AND NOT EXISTS (SELECT 1 FROM article_embeddings e"
                "   WHERE e.article_id = s.article_id AND e.model = s.model)",
                (model,),
            ).fetchone()[0]
        )
    except sqlite3.Error:
        retryable = 0
    if total == 0:
        index_state = "empty"
    elif missing > 0 or retryable > 0:
        index_state = "updating"
    else:
        index_state = "ready"
    return {
        "model": model,
        "total": total,
        "covered": covered,
        "missing": missing,
        "coverage": round(covered / total, 6) if total else 0.0,
        "retryable": retryable,
        "index_state": index_state,
    }


def get_embedding_backfill_states(
    conn: sqlite3.Connection,
    article_ids: Sequence[str],
    *,
    model: str,
    preprocess_version: str,
) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    ids = [str(aid) for aid in article_ids]
    for start in range(0, len(ids), 500):
        chunk = ids[start : start + 500]
        placeholders = ",".join("?" for _ in chunk)
        try:
            rows = conn.execute(
                "SELECT * FROM embedding_backfill_state"
                " WHERE model = ? AND preprocess_version = ?"
                f" AND article_id IN ({placeholders})",
                [model, preprocess_version, *chunk],
            ).fetchall()
        except sqlite3.Error:
            continue
        for row in rows:
            item = dict(row)
            out[str(item["article_id"])] = item
    return out


def record_embedding_failure(
    conn: sqlite3.Connection,
    *,
    article_id: str,
    model: str,
    preprocess_version: str,
    content_hash: str,
    hash_version: str,
    error_category: str,
    retry_after_at: str | None,
    text_hash: str = "",
    now: str | None = None,
    commit: bool = False,
) -> int:
    """Upsert a retryable failure row; attempts reset when the input signature changes.

    When ``text_hash`` is supplied, the write is conditional in SQL and skipped if
    a valid (reusable) embedding already exists for this article/model/text hash.
    This closes the concurrent compensation race where a slower failing worker
    could otherwise recreate a stale retryable row after another worker succeeded.
    """
    namespace_guard.ensure_namespace_binding(conn, analysis_contract.configured_namespace())
    stamp = now or _now_utc()
    existing = conn.execute(
        "SELECT attempts, content_hash, hash_version FROM embedding_backfill_state"
        " WHERE article_id = ? AND model = ? AND preprocess_version = ?",
        (article_id, model, preprocess_version),
    ).fetchone()
    same_sig = (
        existing is not None
        and str(existing["content_hash"] or "") == str(content_hash or "")
        and str(existing["hash_version"] or "") == str(hash_version or "")
    )
    attempts = (int(existing["attempts"] or 0) + 1) if same_sig else 1
    values = (
        article_id, model, preprocess_version, str(content_hash or ""),
        str(hash_version or ""), "retryable", attempts, str(error_category or "")[:60],
        retry_after_at, stamp,
    )
    upsert_sql = (
        " ON CONFLICT(article_id, model, preprocess_version) DO UPDATE SET"
        " content_hash = excluded.content_hash, hash_version = excluded.hash_version,"
        " status = excluded.status, attempts = excluded.attempts,"
        " last_error_category = excluded.last_error_category,"
        " retry_after_at = excluded.retry_after_at, updated_at = excluded.updated_at"
    )
    if text_hash:
        cur = conn.execute(
            "INSERT INTO embedding_backfill_state (article_id, model, preprocess_version,"
            " content_hash, hash_version, status, attempts, last_error_category,"
            " retry_after_at, updated_at)"
            " SELECT ?,?,?,?,?,?,?,?,?,?"
            " WHERE NOT EXISTS ("
            "   SELECT 1 FROM article_embeddings e"
            "   WHERE e.article_id = ? AND e.model = ? AND e.text_hash = ?"
            "     AND (COALESCE(e.content_hash, '') = '' OR e.content_hash = ?)"
            "     AND (COALESCE(e.hash_version, '') = '' OR e.hash_version = ?)"
            "     AND (COALESCE(e.preprocess_version, '') = '' OR e.preprocess_version = ?)"
            " )" + upsert_sql,
            (
                *values,
                article_id, model, text_hash, str(content_hash or ""),
                str(hash_version or ""), preprocess_version,
            ),
        )
        if cur.rowcount == 0:
            # A valid embedding won the race; remove any leftover state for this key.
            conn.execute(
                "DELETE FROM embedding_backfill_state"
                " WHERE article_id = ? AND model = ? AND preprocess_version = ?",
                (article_id, model, preprocess_version),
            )
            if commit:
                conn.commit()
            return 0
    else:
        conn.execute(
            "INSERT INTO embedding_backfill_state (article_id, model, preprocess_version,"
            " content_hash, hash_version, status, attempts, last_error_category,"
            " retry_after_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)" + upsert_sql,
            values,
        )
    if commit:
        conn.commit()
    return attempts


def clear_embedding_state(
    conn: sqlite3.Connection, article_ids: Sequence[str], *, commit: bool = False
) -> None:
    namespace_guard.ensure_namespace_binding(conn, analysis_contract.configured_namespace())
    ids = [str(aid) for aid in article_ids]
    for start in range(0, len(ids), 500):
        chunk = ids[start : start + 500]
        placeholders = ",".join("?" for _ in chunk)
        try:
            conn.execute(
                f"DELETE FROM embedding_backfill_state WHERE article_id IN ({placeholders})",
                chunk,
            )
        except sqlite3.Error:
            pass
    if commit:
        conn.commit()


def embedding_retry_summary(
    conn: sqlite3.Connection,
    *,
    model: str,
    now: dt.datetime | None = None,
    article_ids: Sequence[str] | None = None,
) -> dict[str, Any]:
    current = now or dt.datetime.now(dt.timezone.utc)
    sql = (
        "SELECT s.article_id, s.status, s.attempts, s.retry_after_at"
        " FROM embedding_backfill_state s"
        " JOIN analyzed_articles a ON a.article_id = s.article_id"
        " WHERE s.model = ?"
    )
    if article_ids is None:
        # Defensive: never let a stale retryable row for an already-embedded
        # article keep health/search in "updating" forever.
        sql += (
            " AND NOT EXISTS (SELECT 1 FROM article_embeddings e"
            "   WHERE e.article_id = s.article_id AND e.model = s.model)"
        )
    try:
        rows = conn.execute(sql, (model,)).fetchall()
    except sqlite3.Error:
        rows = []
    allowed = {str(aid) for aid in article_ids} if article_ids is not None else None
    retryable = 0
    waiting = 0
    attempts = 0
    for row in rows:
        if str(row["status"] or "") != "retryable":
            continue
        if allowed is not None and str(row["article_id"] or "") not in allowed:
            continue
        retryable += 1
        attempts += int(row["attempts"] or 0)
        retry_at = analysis_contract.parse_utc(row["retry_after_at"]) if row["retry_after_at"] else None
        if retry_at is not None and retry_at > current:
            waiting += 1
    return {"retryable": retryable, "retry_waiting": waiting, "attempts_total": attempts}


# --- WP1 paused job recovery claim (cross-worker safe via BEGIN IMMEDIATE) ---


def list_paused_recovery_candidates(
    conn: sqlite3.Connection,
    *,
    max_attempts: int,
    now: dt.datetime | None = None,
    limit: int = 20,
) -> list[dict[str, Any]]:
    """Queued jobs paused by budget/circuit that are due and below the attempt cap."""
    current = now or dt.datetime.now(dt.timezone.utc)
    rows = conn.execute(
        "SELECT id, payload, analysis_run_id, recovery_attempts, retry_after_at,"
        " error, error_category, created_at FROM analysis_jobs"
        " WHERE status = 'queued' AND ("
        " error_category IN ('circuit_open','budget')"
        " OR error LIKE 'LLMCircuitOpen%' OR error LIKE 'LLMBudgetExceeded%')"
        " ORDER BY COALESCE(retry_after_at, created_at) ASC LIMIT 200"
    ).fetchall()
    out: list[dict[str, Any]] = []
    for row in rows:
        item = dict(row)
        attempts = int(item.get("recovery_attempts") or 0)
        if attempts >= int(max_attempts):
            continue
        retry_at = (
            analysis_contract.parse_utc(item["retry_after_at"])
            if item.get("retry_after_at")
            else None
        )
        if retry_at is not None and retry_at > current:
            continue
        payload = _load_json(item.get("payload") or "{}")
        item["payload"] = payload if isinstance(payload, dict) else {}
        out.append(item)
        if len(out) >= limit:
            break
    return out


def claim_paused_job_recovery(
    conn: sqlite3.Connection,
    *,
    job_id: str,
    expected_attempts: int,
    now_iso: str,
) -> bool:
    """Atomically move one due paused job back to runnable; returns False if lost."""
    cur = conn.execute(
        "UPDATE analysis_jobs SET error = '', error_category = NULL, retry_after_at = NULL,"
        " recovery_attempts = COALESCE(recovery_attempts, 0) + 1, last_recovery_at = ?,"
        " heartbeat_at = ?"
        " WHERE id = ? AND status = 'queued' AND COALESCE(recovery_attempts, 0) = ?"
        " AND (error_category IN ('circuit_open','budget')"
        " OR error LIKE 'LLMCircuitOpen%' OR error LIKE 'LLMBudgetExceeded%')",
        (now_iso, now_iso, job_id, int(expected_attempts)),
    )
    if cur.rowcount != 1:
        return False
    row = conn.execute(
        "SELECT analysis_run_id FROM analysis_jobs WHERE id = ?", (job_id,)
    ).fetchone()
    if row is not None and row["analysis_run_id"] is not None:
        update_analysis_run(
            conn,
            int(row["analysis_run_id"]),
            status="queued",
            error_category="",
            error_summary="",
            retry_after_at="",
            now=now_iso,
            commit=False,
        )
    return True
