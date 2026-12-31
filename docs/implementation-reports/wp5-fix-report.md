# WP5 审查修复报告（task-46）

> 修复时间：2026-12-31（Asia/Shanghai）  
> 仓库：`E:\news-insight`；共享任务：`task-46`（tree=tree-beec32e3d5753222）；审查依据：`E:\news\docs\implementation-reports\wp5-review.md`（CHANGES REQUIRED）。  
> 约束遵守：未执行 git commit/push/stash/reset/clean；未改 `E:\news`、生产目录/DB、`.env`；未改并行 WP7 的 `app/ingest.py`、`app/pipeline.py`、`app/search_semantic.py`、`app/db.py`、`app/input_budget.py`、`app/tagging.py` 等文件；`app/settings.py` 仅改 WP5 三行校验器并保留 WP7/其他工作包既有改动。

## 1. 修复摘要（Must 1–7 + 可行 Should）

### M1 联系人负向上下文绕过 + 手机号边界（已修）

- 文件：`app/extractors/contacts.py`。
- 改为手动扫描标签匹配：同句（截止 `，,。；;\n`）前 16 字窗口内出现 `投诉|举报|监督|纪检|传真|控告|申诉|信访` 即跳过该标签，且只跳过当前标签不吞掉后续正常联系人；覆盖 `投诉电子邮箱`、`监督举报、咨询电话`、`举报或联系电话`、`监督举报、联系方式`。
- 手机/座机正则增加 `(?<!\d)` / `(?!\d)` 数字边界；统一社会信用代码/超长数字（如 `913301001234567890`、`138001380001234`）不再截出假手机号。无法解析出人名/电话/邮箱的标签值直接不产出（避免低质量 contact）。
- Should S2：多行 `联系人/联系电话/邮箱` 同一联系人只合并、不误报 `multiple_contact_candidates`（conf=0.82）；仅多人名/多号码/多邮箱告警并降置信。
- 测试：新增参数化负例 8 类 + 监督电话后合法咨询电话 + 多联系人告警 + 多行合并断言。

### M2 金额中文百/千/百分之百归一 0 + 港币误判（已修）

- 文件：`app/extractors/amounts.py`。
- `_parse_number`/`_parse_percent`：中文单位 `十/百/千` 前无数字时补隐式 1，`百万元`→1,000,000、`千万元`→10,000,000、`百分之百`→100.0、`百分之一百`→100.0。
- `_UNIT_NEG` 改为 `(?!元?(?:美|欧|港|台|日|英|外|澳|加|瑞|韩|新|卢|泰|俄))`，堵住 `万元` 回溯为 `万` 后 `元` 放行的漏洞；`500万元港币/500万港币/500万美元` 均不产出。
- 新增公开辅助 `normalize_amount_value()`、`parse_percent_value()` 供评估脚本做语义归一比较。
- 测试：百万元/千万元/百分之百/百分之一百金额与比例、港币/美元/欧元负例。

### M3 文号前缀污染/截断/假阳性（已修）

- 文件：`app/extractors/document_numbers.py`。
- 前缀扫描不再把 `和/与/及/或/的` 当边界（保留 `中华人民共和国` 完整），最大扫描 16 个汉字，按长度倒序裁剪介词/动词/泛称（新增 `认真贯彻/详见/参见/文件/通知/通知…` 等），并允许裁剪至空；新增泛称前缀/后缀黑名单（`文件/通知/公告/报告/方案/意见/办法/规定/计划/...`）。
- 结果：`认真贯彻国办发〔2026〕1号`/`详见国办发〔2026〕1号` → `国办发〔2026〕1号`；`中华人民共和国国务院令第123号` 不再截断；`文件（2026）1号`/`通知（2026）1号` 不产出；既有 `国办发`、`浙科发[2026]12号`（归一 `〔〕`）、`国办发〔2026〕第1号`、`《...》` 保持。
- 测试：新增正例 5 类与负例 4 类。

### M4 截止日期跨分支冲突漏检（已修）

- 文件：`app/extractors/dates.py`。
- 新增 `_collect_deadline_mentions()` 收集所有截止区间与各 `_RULE_PATTERNS`（相对/绝对/月日/月底）候选并去重；在选定分支后排除选定 span 内部、所有区间内部以及延期公告被取代的原截止日（避免误报延期公告），只要存在不同日期即追加 `multiple_deadline_candidates` 并降 confidence ≤0.45。
- 测试：两个截止日期（完整+缺年份）、相对 vs 绝对、区间 vs 单日期三组均得 warning 且 conf≤0.45；`原定截止时间为 A。现延长至 B` 不误报冲突且保持高置信。

### M5 legacy 默认输出与 HEAD 完全一致（已修）

- 文件：`app/extraction.py`、`app/extractors/router.py`、`app/extractors/adapters.py`。
- 恢复 `extract_with_rules()` 为 HEAD 旧实现（逐行保留旧规则逻辑）：仅 `deadline`/`deadline_raw`（conf=0.5）、`funding_amount`/`contact`（conf=0.4），`value`/`raw_text`/字段顺序与 HEAD 一致；legacy 结果的 `engine_version` 为空、FieldValue 新元数据保持默认值。
- 新增 `extract_with_rules_v2()` 承载 WP5 强化字段级规则/rules-v2，仅用于 `shadow` 候选与 `hybrid` 直接路由；`RuleExtractionAdapter` 指向 v2；`hybrid`/LLM 失败/LLM 不可用/无高置信字段均回退旧 `extract_with_rules()` 旧路径；`shadow` 正式结果仍完全来自 legacy。
- `normalize_deadline()` 新增 `count_workdays: bool = False` 默认保持 HEAD 日历日语义（legacy/LLM 不变）；仅 v2 规则显式开启按工作日（跳过周末）。
- 测试：新增 legacy 对照回归（字段名/顺序、value/raw_text/confidence=0.5/0.4/0.4、version 空、无新字段、工作日旧语义）；原有 100 个抽取/日期/审计测试全通过。
- 报告：已在 `wp5-report.md` 追加 §9 修订说明，覆盖原「legacy 不改响应」等不准确表述。

### M6 验收标记门槛（已修）

- 文件：`tools/eval_extraction_rules.py`。
- 新增 `check_acceptance_eligibility()`：仅当 `split=test`、不含 unfrozen、样本数≥500、去重来源数≥50、每来源≥10、四分层维度（category 6 值 / length_bucket 3 值 / html_noise 3 值 / content_quality 3 值）每层≥10 时 `eligible=true`；否则 `acceptance_eligible`/`final_report_eligible=false`，在 `dataset.acceptance_checks.blockers` 与 `dataset.warning` 明确列出未满足项。
- 测试：1 条冻结 test 记录现为 false 且 warning/blockers 明确；构造 500 条/50 来源/各层≥10 通过；改 split/dev、include_unfrozen、缺层、499 条均 false。

### M7 归一指标改为语义比较（已修）

- 文件：`tools/eval_extraction_rules.py`。
- 日期：比较归一后的 ISO 日期语义（优先 `normalized_value`，否则 value 解析），而非原字符串；金额：比较 `currency=CNY/unit=yuan/kind/amount|min|max` 数值语义（缺 `kind` 可按字段推断）；比例：比较归一 percent（支持 `30%`、`百分之百`）。新增 `text_exact`/`text_exact_rate` 与 `accuracy` 分离；空格/非 ISO 文本但归一值正确判对，`百万元→0.0`/`百分之百→0.0`/错误币种判错。
- 测试：原手算样例 + 新增多空格文本、非 ISO 文本、0.0 错误归一、0.0 百分比错误归一、错误币种等。

### Should 项

- **S1**：`app/settings.py` 三个 WP5 数值字段改用 `_env_float_valid`/`_env_int_valid`（越界/非法回退默认并 warning，不再夹紧；retention<0 回退 7 而非静默 0）。测试覆盖 -5/2.5/-1/99999。
- **S3**：评估输出 `llm_availability`（provided/n_records/n_predicted/n_missing/coverage/min_coverage/available/reason）；覆盖 <0.5 或 0 时拒绝比较（`comparison.available=false`、reason=`insufficient_prediction_coverage`）并给 warning；部分缺失时标注覆盖与谨慎提示。测试覆盖全部不匹配。
- **S4**：延迟指标增加 `p99_ms`、`error_count`、`error_rate`；gold 循环捕获单条规则异常并计入错误率继续评估；合成/gold 输出同步。
- **S5**：shadow 摘要改为完整 64 位 hex SHA-256（`sha256:`+64 hex）；新增 `prune_shadow_files()`，`FieldRouter.extract()` 每次抽取（含 legacy）顺手清理过期文件且不创建目录，`record_shadow_rows` 仍内联清理；写失败/清理失败仅 warning。
- **S6**：本地模型无 version 时 loaded 状态标 `local-unversioned`；`hybrid` 本地字段先收集到临时字典、整轮成功后才合并，异常时丢弃部分本地字段；测试加载/推理异常与中途坏 confidence 不污染 direct。

## 2. 修改文件

- `app/extraction.py`（legacy 恢复 + v2 入口 + normalize_deadline count_workdays；保留 WP7 input_budget 既有改动）
- `app/extractors/contacts.py`、`amounts.py`、`document_numbers.py`、`dates.py`、`router.py`、`adapters.py`
- `app/extraction_shadow.py`、`app/settings.py`（仅 3 行校验器）
- `tools/eval_extraction_rules.py`
- 测试：`tests/test_extraction_field_extractors.py`、`tests/test_extraction_routing.py`、`tests/tools/test_eval_extraction_rules.py`
- 报告：`docs/implementation-reports/wp5-report.md`（§9 修订）、本文件

## 3. 门禁与实测结果

> 代理变量：在 Python 进程内删除所有名字含 `proxy` 的环境变量后运行 pytest（大小写不敏感）。

| 门禁 | 结果 |
| --- | --- |
| WP5/抽取定向测试（8 文件） | **164 passed**（含新增边界回归） |
| 全量 pytest | **802 passed, 1 failed**（总计 803）；唯一失败 `tests/test_industries.py::test_combined_classification_truncates_body_by_settings` 属并行 WP7 的 tagging/input_budget 截断行为（提示词 `<article>` 变为 `[第1/1 原文` 占位），本工作包未改 `tagging.py`/`input_budget.py`；其余包含全部新增测试通过。 |
| ruff（全仓） | **All checks passed!**（exit 0；并行 WP7 的临时 lint 问题在修复期间已由对应工作包消除） |
| mypy（全仓 app tools） | **Success: no issues found in 66 source files**（exit 0） |
| 合成自测（非验收） | 6 条：acceptance_eligible=false；micro P=0.846154/R=1.0/F1=0.916667/exact=0.974359；macro F1=0.846154（仅 2 个 deadline_raw 合成 gold 未标注 FP）；latency p50=0.2083ms/p95=2.8361ms/p99=3.5143ms/error_rate=0；日期/金额单位/比例语义归一 1.0（3/3、2/2、1/1）。 |

说明：全量测试唯一失败已定位为并行 WP7 文件行为回归（非 WP5 改动范围内文件）；WP5 相关文件与新增回归测试全部通过。该失败与 WP7 归属已如实上报，未越权修改 WP7 文件。

## 4. 未解决/待授权项（不宣称达标）

- 真实 500 篇授权、双人盲标+仲裁、冻结 test gold 仍缺失；真实 LLM 基线预测文件缺失；本地模型 license/资源/离线包未核验未安装；路由阈值 0.75/0.80 仍为暂定待业务批准。
- 不宣称规范 ≥90% 抽取准确率、响应 ≤5s、成本下降等达标；默认 `legacy` 未启用线上路由。
- 未触碰生产、未调用真实 LLM/网络、未提交。
