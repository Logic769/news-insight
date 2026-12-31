# WP5 实现报告：字段级确定性抽取、统一结构、候选适配器与离线规则基准

> 执行时间：2026-12-31（Asia/Shanghai）  
> 仓库：`E:\news-insight`；共享任务：`task-42`（tree-beec32e3d5753222）  
> 约束遵守：未执行 git commit/push/stash/reset/clean；未改 `E:\news`、生产目录/生产 DB、`.env`；未下载模型权重或第三方包；未触真实 LLM/网络；未改 `app/db.py`、`app/search*.py`、`app/main.py`、`app/pipeline.py`、`tools/wp8_insight_bench.py`（这些文件的工作区改动来自并行 WP8/其他工作包，本工作包未触碰）。

## 1. 开始状态与改动文件

- 开始 HEAD：`2a4c55c`（工作区已有大量未提交改动，均原样保留）。
- 修改（仅最小增量）：
  - `app/extraction.py`：抽取流程接入字段级 extractor / 统一元数据 / 路由器；保留既有未提交的日志脱敏与 `LLMPauseError` 改动。
  - `app/settings.py`：仅新增 WP5 路由/shadow/本地模型配置字段（默认 `legacy`）；未动其他工作包字段。
- 新增：
  - `app/extractors/`：`base.py`（`FieldExtraction` 统一结构与 `locate_span`）、`dates.py`（deadline/deadline_raw/effective_date/validity_period）、`amounts.py`（funding_amount/funding_standard）、`contacts.py`（contact）、`document_numbers.py`（document_number）、`registry.py`、`adapters.py`（规则适配器与本地模型占位适配器）、`router.py`（legacy/shadow/hybrid 字段路由器）。
  - `app/extraction_shadow.py`：shadow 脱敏摘要 JSONL 存储、保留期清理。
  - `tools/eval_extraction_rules.py`：离线规则评估/基准（gold JSONL 或内置合成自测；规则 vs LLM；归一正确率；P/R/F1/exact/空值率/覆盖/CI；p50/p95）。
  - 测试：`tests/test_extraction_field_extractors.py`、`tests/test_extraction_routing.py`、`tests/tools/test_eval_extraction_rules.py`（共 39 个新增用例）。
  - 本地自测产物（不提交）：`.local/wp5/eval-synthetic.json`、`.local/wp5/eval-synthetic.md`。

## 2. 行为与契约变化

### 2.1 统一内部结构与外部兼容

- 字段级内部结构统一为：
  `{value, normalized_value, evidence_span, confidence, engine, version, warnings}`；`rule_version = rules-v2`。
- 外部 `FieldValue` 保留 `name/value/raw_text/confidence/verified` 位置构造兼容，并在末尾追加默认值字段 `normalized_value/evidence_span/engine/version/warnings`；`ExtractionResult` 追加默认值字段 `engine_version/warnings`。API/DB 落库字段结构不变。
- 规则结果仍恒 `verified=False`；LLM 结果仍按原 `_locate` 与日期区间/延期/跨年逻辑校验，`SYSTEM_PROMPT` 与 LLM 主路径未改。

### 2.2 强化后的确定性规则

- **金额**：支持中文单位万/亿/元、中文数字（如“五百万元”）、区间（“10万元至50万元”“10-50万元”）、上限/下限、“单个企业不超过…”承接分句；排除美元/欧元等外币与总投资/营收/注册资本等非资助语境；多个不同金额候选保留首个并降置信、标 `multiple_amount_candidates`；比例/计算方式（“按实际投入的30%给予补助”）进入 `funding_standard`。
- **日期**：自然日 `日/天/自然日` 仍按日历日推进；`工作日` 改为跳过周末（未建模法定节假日 → confidence ≤0.65 + `workday_holidays_not_modeled`，hybrid 下会继续路由 LLM）；保留区间取右端、延期取延长后日期、跨年/闰日/月底等既有已测语义；新增 `effective_date`（自 YYYY年M月D日起施行/实施/执行/生效，允许追溯；缺年份降置信）与 `validity_period`（长期有效 / 有效期N年或N个月）；多个截止/有效期候选冲突时降置信并标 warning，不猜。
- **联系人/电话/邮箱**：按标签区分联系人、电话、邮箱，解析出 `normalized_value={person, phones, emails}`；仅有人名无电话/邮箱时降置信并标 `no_phone_or_email`；多个来源/多个号码标 `multiple_contact_candidates` 并降置信；监督/举报/投诉/纪检/传真渠道不算联系人（带否定前后文约束）。
- **文号**：支持 `国办发〔2026〕1号`、`浙科发[2026]12号`、`国务院令第123号`；括号统一为规范 `〔年份〕序号号` 的 `normalized_value`；负例（电话、`2026年第1号`、裸 `第1号`）不产出；多个不同文号降置信并标 `multiple_document_numbers`。
- 新规则只对 schema 声明的字段生效；`industry_policy` 等原先无规则字段的 schema 仍不会凭空产生 deadline/contact。

### 2.3 字段路由器与开关

`EXTRACTION_ENGINE_MODE`（默认 `legacy`）：

| 模式 | 行为 |
| --- | --- |
| `legacy`（默认） | 与既有行为一致：LLM 可用走 LLM，LLM 失败/不可用回退规则；不写 shadow、不改响应。 |
| `shadow` | 返回 legacy 正式结果不变；另跑规则候选（及可用本地模型候选），把脱敏摘要/得分/span 写入受控 JSONL；任何 shadow 错误仅 warning，不影响主路径。 |
| `hybrid` | 先跑规则，高置信确定性字段（默认阈值 0.75，可配）直接采用；本地模型已配置且达阈值（默认 0.80，可配）的字段直接采用；其余字段才构造精简 schema 调 LLM；无高置信字段时走完整 legacy（LLM 或规则）；LLM 失败/不可用回退规则结果；本地模型缺失/加载失败/推理异常被隔离，继续规则+LLM 或回退旧路径。 |

其他新增配置（均有安全默认，非法值回退/告警）：

- `EXTRACTION_RULE_MIN_CONFIDENCE=0.75`（**暂定阈值，待业务/dev 校准批准**）
- `EXTRACTION_LOCAL_MIN_CONFIDENCE=0.80`（**暂定阈值，待批准**）
- `EXTRACTION_LOCAL_MODEL_BACKEND`、`EXTRACTION_LOCAL_MODEL_PATH`（默认空 → 明确 unavailable）
- `EXTRACTION_SHADOW_DIR`（默认 `{DATA_DIR}/extraction_shadow`）
- `EXTRACTION_SHADOW_RETENTION_DAYS=7`（0 表示不清理；非法/超范围回退）

### 2.4 候选模型适配器

- 接口：`extract_fields(text, schema, context) -> ExtractionResult`；`RuleExtractionAdapter` 为纯规则适配器。
- `LocalModelAdapter`：懒加载、进程内按 `(backend, model_path)` 复用缓存；无配置/无路径/未注册 backend/加载失败时 `status()` 明确返回 unavailable 原因，`extract_fields` 抛 `AdapterUnavailable`；首次加载失败后不反复重试；推理异常按次隔离；**不自动联网、不下载权重、不导入第三方库**。未来经授权的本地模型可通过 `register_local_loader(backend, loader)` 接入。
- GFiNER/GLiNER2/PaddleNLP UIE/轻量编码器仅保留评估方案与命令骨架（见 §6），本工作包未安装、未下载、未宣称 license 已核验。

### 2.5 Shadow 脱敏数据

- 写入 `{DATA_DIR}/extraction_shadow/shadow-YYYY-MM-DD.jsonl`（或 `EXTRACTION_SHADOW_DIR`），线程锁保护追加；按保留期在写入时清理过期文件。
- 每行仅含：`ts/mode/schema_id/field/candidate_engine/candidate_version/candidate_present/candidate_confidence/candidate_value_sha256/candidate_normalized_sha256/evidence_span/evidence_len/warnings/baseline_engine/baseline_present/baseline_confidence/baseline_value_sha256/agree`。
- 不写正文、标题、URL、`raw_text`、`value` 原文或规范化值原文；写盘失败只 warning。

## 3. 测试与门禁（实际执行结果）

> 环境说明：宿主进程向每个 PowerShell 调用注入大小写代理变量；已按要求在 pytest 进程内清理所有名字含 `proxy` 的环境变量后运行（PowerShell 内直接清除会被宿主重新注入）。测试均不触网。

| 门禁 | 命令（摘要） | 结果 |
| --- | --- | --- |
| 全量 pytest | `.venv/Scripts/python.exe` 清理 `*proxy*` 后 `pytest.main(['-q'])` | **757 passed in 119.12s**（基线 718 + 新增 39；≥689 要求满足） |
| 新增定向 | 3 个新增测试文件 | **39 passed** |
| ruff | `ruff check app tests tools` | **All checks passed!**（exit 0） |
| mypy | `mypy app tools` | **Success: no issues found in 61 source files**（exit 0） |
| 合成自测评估 | `python tools/eval_extraction_rules.py --bootstrap 1000 --out-json .local/wp5/eval-synthetic.json --out-md .local/wp5/eval-synthetic.md` | 见 §4；**acceptance_eligible=false** |

新增测试覆盖：规则正负样例；统一内部结构与兼容 FieldValue/ExtractionResult；legacy 默认不变；shadow 不改正式结果、文件不含正文/值/电话（仅哈希与 span）、过期清理；hybrid 仅把剩余字段送给 LLM、高置信规则/本地字段直写、LLM 失败回退规则、无高置信走 legacy、无 LLM 走规则、本地模型 unavailable/加载失败/推理失败不中断；懒加载与进程复用；评估脚本手算 P/R/F1/exact/空值率/覆盖/宏微平均、归一统计、规则 vs LLM 对比、gold-1 记录模式与 CLI 合成自测。

## 4. 离线评估结果与质量/成本缺口（不宣称达标）

### 4.1 内置合成自测（非验收）

- 数据集：`builtin_synthetic`，6 条合成样例，`acceptance_eligible=false`、`final_report_eligible=false`。
- micro：P=0.846154，R=1.0，F1=0.916667，exact=0.974359；macro F1=0.846154。
  - 宏平均下降仅因 2 个 `deadline_raw` 预测不在合成 gold 键中（FP），所有合成 gold 标注字段均命中（micro recall=1.0）；这也验证了评估脚本对多余预测的扣分。
- 延迟（仅规则抽取）：count=6，mean=0.8741ms，p50=0.4135ms，p95=2.5038ms，max=2.8623ms（单机热身后短文本，不代表生产长文）。
- 归一正确率（合成预期）：日期 3/3=1.0；金额单位 2/2=1.0；比例 1/1=1.0；`expected_normalized` 单位/比例 6/6、日期 3/3。

### 4.2 与真实 gold / LLM 基线的缺口（诚实说明）

- **真实 500 篇 gold 质量验收尚不可执行**：`fixtures/eval/` 目前只有 `schema.json` 与占位 manifest，没有已授权、双人盲标并仲裁冻结的 500 篇 gold 与冻结 test split；本工作包未使用任何真实正文或生产数据。
- **真实 LLM 基线对比尚未执行**：未调用真实 LLM；工具已支持 `--pred`（预测 JSONL，结构与 `score_quality_eval.py` 一致）输出规则 vs LLM 每字段 F1/exact/覆盖率差值与胜负计数，但需要负责人提供冻结 LLM 预测文件后才能给出真实差距。
- **规范≥90% 抽取准确率、响应 ≤5s 等指标不得据合成样例宣称达标**；阈值/质量非劣门槛需业务批准。
- **本地模型未实测**：无模型文件、无第三方依赖、未做 license 核验，也没有 CPU/RSS/吞吐/冷启动数据；当前仅能证明“缺失/失败明确 unavailable 且不中断”。
- **暂定路由阈值**（0.75/0.80）未在真实 dev 集校准，不能视为已批准阈值；默认仍为 `legacy`，未改变现网/正式字段。

## 5. 安全、数据与回滚

- 无数据库 schema 变更，无生产 DB/环境/部署改动；未新增依赖。
- Shadow 仅落脱敏摘要（哈希/得分/span/警告），不含正文、标题、URL、原文值；默认保存在 `DATA_DIR/extraction_shadow`，保留期可配；写失败不影响业务。
- 回滚：保持或切回 `EXTRACTION_ENGINE_MODE=legacy` 即回到旧路径；清空本地模型 backend/path 即禁用本地适配器；可删除 shadow 目录；无数据迁移需回退。

## 6. 第三方候选模型评估方案与命令骨架（仅方案，未安装/未下载）

- 候选：PaddleNLP UIE（中文零样本/可微调）、GLiNER/GLiNER2（多语言零样本实体）、轻量中文 encoder 分类/蒸馏模型；LLM 作为复杂语义字段对照组。
- 准入前置（待负责人授权）：核验模型仓库 LICENSE 原件与商用/分发条款；离线权重包 hash/来源/体积；CPU/GPU 内存与吞吐实测；中文长文 chunk 与 span 回映射；超时/畸形输入；冻结 test 每字段 P/R/F1、覆盖、单位/日期归一与 p50/p95。第三方模型未获批准前不进入生产、不安装包、不联网下载。
- 接入方式（获批后）：实现 loader 对象（`extract_fields(text, schema, context) -> ExtractionResult`），通过 `register_local_loader(backend, loader)` 注册；配置 `EXTRACTION_LOCAL_MODEL_BACKEND/PATH`，在 golden 上评估后先 `shadow` 再 `hybrid`。
- 命令骨架：
  ```bash
  # 规则基线（合成自测，非验收）
  python tools/eval_extraction_rules.py --bootstrap 1000 --out-json .local/wp5/eval-synthetic.json --out-md .local/wp5/eval-synthetic.md
  # 规则 vs 冻结 LLM 预测（需授权 gold.frozen.jsonl + predictions.jsonl）
  python tools/eval_extraction_rules.py --gold .local/eval/gold.frozen.jsonl \
    --pred .local/eval/predictions.jsonl --split test --bootstrap 1000 \
    --base-map .local/eval/published-base.json --out-json .local/wp5/rules.json --out-md .local/wp5/rules.md
  ```
- 相对日期（“自发布之日起N日内”）需发布时间基准；gold-1 schema 不携带发布时间，可用受控本地 `--base-map`（`record_id -> YYYY-MM-DD`）传入；未提供时相对日期无法归一会在报告中体现。

## 7. 待负责人授权/决策项

1. 提供隔离、已授权的 500+ 篇分层 gold 样本与双人盲标/仲裁/冻结 test；提供来源授权与本地受控位置。
2. 提供冻结的 LLM 基线预测 JSONL，用于真实规则 vs LLM 对比报告。
3. 批准路由阈值（`EXTRACTION_RULE_MIN_CONFIDENCE` / `EXTRACTION_LOCAL_MIN_CONFIDENCE`）并在 dev 集校准后冻结。
4. 如引入本地模型：批准选型、LICENSE/离线分发、权重包与资源/性能基准；批准前保持 unavailable。
5. 是否将 shadow 摘要改为 DB 受控表（因避让并行 WP8 的 `app/db.py` 改动，本工作包先落受控 JSONL；后续如需 SQL 查询需与 DB 迁移一起排期）。
6. 生产 canary、真实流量开启与镜像发布均不在本次授权范围，未执行。

## 8. 是否触碰生产

否。仅本机 `E:\news-insight` 工作区离线代码/测试/本地 `.local` 自测产物；未连接生产、未调用 LLM、未读取/修改生产 DB 或 `.env`、未下载模型。

## 9. 审查修复修订说明（2026-12-31，task-46 / wp5-fix-report.md）

> 本节修订前文已过时/不准确的契约描述；完整修复细节与测试证据见 `docs/implementation-reports/wp5-fix-report.md`。

- **legacy 兼容（覆盖 §2.3 原表述）**：`EXTRACTION_ENGINE_MODE=legacy`（默认）在无 LLM/LLM 失败时使用恢复为 HEAD 旧实现的 `extract_with_rules()`：仅 `deadline`/`deadline_raw`（conf=0.5）、`funding_amount`/`contact`（conf=0.4），`value`/`raw_text` 与 HEAD 完全一致，不产生 `effective_date`/`validity_period`/`document_number`/`funding_standard` 等新字段，`engine_version` 为空。强化字段级规则与置信度只通过 `extract_with_rules_v2()` 在 `hybrid` 直接路由与 `shadow` 候选中使用；模型失败/缺失时 `hybrid` 回退旧 `extract_with_rules()` 旧路径。
- **工作日日期（覆盖 §2.2）**：`normalize_deadline()` 默认/LLM/legacy 路径保持 HEAD 既有「工作日按日历日」语义；仅强化规则显式传 `count_workdays=True` 时按周一至周五推进并降低 confidence/标 `workday_holidays_not_modeled`。
- **规则边界修正**：联系人负向上下文同句窗口（防投诉电子邮箱/监督举报、咨询电话/举报或联系电话等绕过）、手机号数字边界并拒绝不可解析编号；金额中文 `百/千` 隐式 1 与 `百分之百`=100、外币后缀含回溯路径排除；文号裁剪上下文并排除 `文件（2026）1号` 及保留完整 `中华人民共和国国务院令`；截止日期跨分支冲突检测降置信+warning。
- **评估口径修正**：`acceptance_eligible`/`final_report_eligible` 仅在冻结 test 同时满足 ≥500 篇、≥50 来源、每来源≥10、四分层维度各层≥10 时为 true，否则 false 并在 `acceptance_checks.blockers`/warning 说明；归一正确率改为比较归一后的数值+单位/日期/百分比语义，并单列 `text_exact_rate`；LLM 预测缺失覆盖率不足时 `comparison.available=false`；延迟增加 p99/error_count/error_rate。
- **其他加固**：settings 非法/负值回退默认并告警（不再静默夹紧）；标准多行同一联系人不误报多候选；shadow 使用完整 SHA-256 并在每次抽取（含 legacy）顺手清理过期文件；本地适配器无版本时标 `local-unversioned`、本地字段中途异常整体丢弃不回滚污染。

### 9.1 最新自测（非验收）

- 内置合成自测 6 条：`acceptance_eligible=false`；micro P=0.846154/R=1.0/F1=0.916667/exact=0.974359（macro F1 下降仍仅因合成 gold 未含 `deadline_raw` 键产生 2 个 FP）；延迟 mean=0.7532ms、p50=0.2083ms、p95=2.8361ms、p99=3.5143ms、error_rate=0；日期/金额单位/比例语义归一正确率均 1.0（合成 3/3、2/2、1/1）。
- 真实 500 篇授权 gold、冻结 LLM 基线、本地模型 license/资源基准仍未提供；不宣称规范达标，默认 `legacy` 未启用任何线上路由。
