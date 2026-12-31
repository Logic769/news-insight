# fixtures/eval —— 隔离评测数据与金标准标注（WP1）

本目录只保存 **schema、manifest 模板和说明**，不保存真实文章正文、真实 URL 凭据、API key 或 Cookie。
真实样本正文与去标识后的受控本地映射必须留在仓库之外（例如 `.local/eval/`，已在 `.gitignore` 中忽略）。

## 文件

| 文件 | 说明 |
| --- | --- |
| `schema.json` | 金标准评测记录/manifest 记录的 JSON Schema（`schema_version: gold-1`），含标注标签、抽取字段值/原文 span/空值原因、双标注/仲裁结构与可选 `annotation.agreement` 一致性统计 |
| `manifest.example.jsonl` | 6 条**合成占位**的 manifest 记录（覆盖 6 类/6 来源/3 种长度等分层维度）（`annotation.status=pending`、`gold=null`），仅用于展示格式，不是真实样本 |
| `README.md` | 本说明 |

生成/校验/评分/基准脚本在 `tools/`：

- `tools/eval_schema.py`：schema 加载与校验（不依赖第三方 jsonschema；也提供命令行）
- `tools/build_eval_manifest.py`：从本地候选池元数据分层抽样 500 篇，输出去标识 manifest 与受控本地映射
- `tools/score_quality_eval.py`：按字段/类别计算 P/R/F1、exact match、空值率、覆盖率、混淆矩阵与 bootstrap 95% CI
- `tools/eval_agreement.py`：双标注一致性统计（一致率与 Cohen kappa，按字段/标签/抽取字段）
- `tools/generate_perf_dataset.py`：确定性生成 ≥5,000 条性能数据（SQLite）
- `tools/benchmark_api.py`：本地隔离 API 基准（固定 warmup/并发/数据量/请求分布/机器信息，输出 JSON+Markdown）

## 数据与标注设计

### 1. 500 篇分层抽样

要求与程序校验口径（`build_eval_manifest.py validate` 会检查）：

- 样本总数 **≥ 500**；
- 去标识来源 **≥ 50** 个（`source_id` 形如 `src-<10位hex>`，由真实来源名加盐哈希得到，不落真实站点名）；
- 每个来源 **≥ 10** 条；
- 四个分层维度每个取值 **≥ 10** 条：`category`（6 类）、`length_bucket`（短/中/长）、`html_noise`（低/中/高）、`content_quality`（干净/噪声/残缺）；
- 按 `source_id` 分组切分 train/dev/test（默认 60%/20%/20%），同一来源不跨 split；`article_hash` 全局唯一，重复 hash 只保留一条，避免同源模板与同文泄漏；
- 仓库内 manifest 的 `local_locator` 必须为 `null`；只有单独生成的本地私有 manifest 才可通过 `--include-local-locators` 写入受控本地引用，且此时 `--out` 只允许写到仓库外或仓库 `.local/` 下（仓库内 fixtures/tracked 等路径一律拒绝）。

候选池由负责人从**已获授权**的隔离数据导出，**只含元数据**，每行示例：

```json
{"article_hash":"sha256:<64位hex>","source":"真实来源标识","category":"project_application","length_bucket":"medium","html_noise":"low","content_quality":"clean","local_path":"private//eval/0001.html"}
```

- `article_hash` 为正文/标题标准化后的 SHA-256，用于去重与切分；
- `local_path` 只在 `--include-local-locators` 时写入 manifest 的 `local_locator`，默认丢弃；
- 候选行中若出现 `title`/`body`/`content`/`raw_content`/`body_html`/`url` 等正文字段，工具**默认报错拒绝**；确需携带原表时显式加 `--strip-content`，输出只保留白名单元数据。

用法（本地私有目录示例）：

```bash
# 1) 构建（默认 seed=20261230、samples=500、min-sources=50、min-per-stratum=10）
python tools/build_eval_manifest.py build \
  --candidates .local/eval/candidates.private.jsonl \
  --out .local/eval/manifest.private.jsonl \
  --summary .local/eval/manifest-summary.json \
  --source-map-out .local/eval/source-map.private.json

# 2) 校验已提交/私有 manifest 的规模、分层与防泄漏约束
python tools/build_eval_manifest.py validate fixtures/eval/manifest.example.jsonl \
  --min-samples 6 --min-sources 6 --min-per-stratum 1

# 3) 单条记录 schema 校验
python tools/eval_schema.py --validate fixtures/eval/manifest.example.jsonl
```

`--source-map-out` 会把 `source_id -> 真实来源名` 写入受控本地文件（默认拒绝写到仓库根目录内的受控路径之外；只允许仓库内 `.local/` 或仓库外路径），不得提交。

真实 500 篇样本建议显式传非默认随机 `--source-salt`（默认 `wp1-eval-v1` 为公开固定值，仅用于模板/演示，不宣称强匿名），映射文件只保存在受控本地目录。

### 2. 金标准记录结构（`gold-1`）

完整约束见 `schema.json`，要点：

- `article_hash`：`sha256:<64 hex>`；
- `source_id`：`src-` + ≥4 位小写字母/数字/连字符；`stratum.source` 必须与之一致；
- `split`：`train` / `dev` / `test`；
- `stratum`：`source` / `category` / `length_bucket` / `html_noise` / `content_quality`；
- `annotation.status`：`pending` → `annotator_a_done` → `annotator_b_done` → `arbitrated`；
- `annotation.annotator_a` / `annotator_b`：各自独立标注，**盲评**（模型输出在标注完成前不可见）；
- `annotation.arbitration`：`arbitrator_id`、`resolved_at`、最终 `labels`、`disagreements` 列表；
- `annotation.agreement`（可选）：双标注一致性统计（`computed_at` / `n_records` / `fields` 等，结构见 `$defs.agreement_stats`）；由 `tools/eval_agreement.py` 计算后填写或另存。
- `gold`：仲裁后的冻结标签，必须与 `arbitration.labels` 一致；`gold_frozen=true` 时才进入最终评分；
- `labels` 字段：
  - `clean_body`：清洗后的正文纯文本（保留中文标点，去 HTML 噪声）；
  - `category`：`app/vocab/categories.json` 的 6 个 id 之一；
  - `industry`：`app/vocab/industries.json` 的 10 个 id 之一；
  - `tags`：`app/vocab/tags.json` 的闭集 id 数组（唯一）；
  - `relevance`：0–100 整数（口径同 `app/relevance.py` 提示词）；
  - `value_band`：`high` / `medium` / `low` / `null`（不适用时 null）；
  - `extractions`：对象，键为 `<schema_id>.<field>`（闭集见 `app/vocab/schemas/*.json`），值为：
    `{"value": 标准值|null, "raw_text": 原文片段|null, "spans": [{"start": int, "end": int}], "null_reason": "absent"|"parse_failed"|"not_applicable"|null}`。
    **空值三态必须区分**：`absent`（原文没有）、`parse_failed`（原文有但解析/归一失败）、`not_applicable`（字段不适用于该文/该 schema）；`value` 非 null 时 `null_reason` 必须为 null。
- 占位模板中 `annotation.status=pending`、`gold=null`、`gold_frozen=false`。

### 3. 标注与冻结流程（人工依赖，当前为待办）

1. 负责人确认样本来源授权并导出隔离候选池（本仓库不包含真实正文）；
2. 用 `build_eval_manifest.py` 抽样得到 500 篇 manifest（去标识）；
3. 两名标注者按 `schema.json` 独立盲标（原始两份分别保存在 `annotator_a` / `annotator_b`）；
4. 第三方对冲突项仲裁，填 `arbitration` 与 `disagreements`，`status=arbitrated`，`gold` 与仲裁 `labels` 一致；
   双人标注完成后、仲裁前可用 `python tools/eval_agreement.py --gold <双标注 jsonl> --out-json <agreement.json> --out-md <agreement.md>` 输出逐字段一致率/Cohen kappa，结果可写入 `annotation.agreement`。
5. 冻结 `test`：`gold_frozen=true`；train/dev 用于拟合/调阈值，最终指标只在冻结 test 上报告；
6. `score_quality_eval.py` 默认只统计 `gold` 非空且 `gold_frozen=true` 的记录（`--include-unfrozen` 仅用于试标），并且**默认 `--split test`**；显式 `--split train/dev/all` 仅用于诊断/调参，报告中 `final_report_eligible=false` 并给出 warning，不得当作最终指标。

**未完成项（不得在报告里冒充已完成）**：真实 500 篇样本采集与授权、50+ 来源授权清单、双人盲标与仲裁、冻结 test 标签。

### 4. 质量评分口径

```bash
python tools/score_quality_eval.py \
  --gold .local/eval/gold.frozen.jsonl \
  --pred .local/eval/predictions.jsonl \
  --bootstrap 1000 --seed 20261230 \
  --out-json .local/eval/quality.json --out-md .local/eval/quality.md
```

预测文件每行：`{"record_id": "eval-...", "predictions": { ...与 labels 同结构的字段... }}`（缺省字段按空值计）。
指标定义：

- 分类字段（`category` / `industry` / `value_band`）：每类 P/R/F1、support/pred_count、macro/micro P/R/F1、exact match（准确率）、null 率与覆盖率；`null` 作为一个显示为 `<null>` 的类参与混淆矩阵；分母为 0 的指标记 0.0。
- 多标签 `tags`：每标签二分类 P/R/F1/support/pred_count、micro/macro P/R/F1、集合 exact match、空标签率/覆盖率。
- 抽取字段：按 `<schema_id>.<field>` 分别统计 P/R/F1、exact match（双方归一值相等，含双方均为空）、预测空值率、覆盖率（预测非空比例）、gold 空值率、gold 空值原因计数，以及 `raw_text`/span 精确匹配率（存在 gold 时）。`value` 归一规则：字符串去首尾空白并折叠连续空白；数组元素递归归一后按稳定序列化排序比较；**bool / 数值 / 字符串带类型标签，互不混淆**（`True != 1`、`1 == 1.0`）。
- `clean_body`：原文 exact match、空白归一后 exact match、逐样本字符多重集 P/R/F1 的宏平均、空值率/覆盖率。
- `relevance`：exact match、容差内准确率（默认 ±10）、MAE、分档混淆矩阵、空值率/覆盖率。**MAE 缺失口径**：主字段 `mae` 对缺失预测按 100（0–100 满量程）计惩罚并纳入分母，同时单列 `mae_non_null`（仅非空预测）、`mae_non_null_count`、`mae_missing_count` 与 `mae_missing_policy`，不再把缺失预测静默排除成 0.0。
- 所有关键指标给出 bootstrap 95% 百分位置信区间（默认重采样 1000 次、固定 seed；输出 `ci_low`/`ci_high`）。指标脚本不输出正文文本，只输出标签、计数和分值。

## 性能数据与基准

```bash
# 生成 ≥5,000 条确定性性能数据（默认 seed=20261230；拒绝写入 data/、data_live/、backups/；已存在需 --force）
python tools/generate_perf_dataset.py --out-dir .local/perf-eval --seed 20261230 --count 5000

# 自托管隔离基准：临时目录建库 + 本地回环临时端口 + 禁用 LLM key，输出 JSON+Markdown
python tools/benchmark_api.py --out-dir .local/bench --rows 5000 --concurrency 20 --warmup 30 --requests-total 400

# 只在已有隔离实例上运行（必须回环 + 允许端口段 18000-29999，且 /v1/articles 总行数必须等于 --rows）
python tools/benchmark_api.py --base-url http://127.0.0.1:28021 --rows 5000 --out-dir .local/bench
```

安全约束：基准只接受回环地址且端口在 `18000-29999`，拒绝生产端口 8020 与非回环地址；自托管模式的数据目录是临时目录，LLM key 等环境变量会被清空，只调用只读 GET 接口；外部模式会先校验目标数据集行数，避免误连生产库。

性能数据覆盖：固定 seed、≥5,000 条、多来源（60）与多时区（6）、长/中/短正文、中文标点、HTML 噪声、重复内容、缺失字段（正文/时间/分类/行业/打分/标签）、标签/抽取/价值分关联表。生成不联网、不读取生产数据，`dataset-meta.json` 记录 seed、计数、数据摘要及 `sqlite_schema`（`user_version`、表清单、列清单、索引清单）；基准报告（自托管模式）同样记录 `sqlite_schema`（外部模式注明未直接读取目标库）。生成可确定性重建。

基准报告安全：`--name` 仅允许 `[A-Za-z0-9][A-Za-z0-9._-]{0,63}`，拒绝路径分隔符、`..`、绝对路径与 Windows 保留名，并在写入前校验最终解析路径严格位于 out-dir 内；自托管子进程环境按关键字清理所有凭据/代理变量（`*_API_KEY`、`*_PASSWORD`、`*_SECRET`、`*_TOKEN`、`*_KEY`、`PROXY`、`COOKIE`、`CREDENTIAL` 等），只保留白名单配置。

## 约束

- 不在本目录或测试产物中写入真实 API key、密码、Cookie、私有 URL 凭据、真实文章正文；
- 不修改生产目录/生产数据库；性能与评测只在隔离临时目录运行；
- 指标阈值（如字段准确率门限）待业务按规范原页确认后另行批准，本目录脚本不内置通过/失败阈值。
