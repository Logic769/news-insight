# WP1 金标准标注规范与盲评流程（模板）

> 版本：wp1-annotation-guide-1；对应 schema：fixtures/eval/schema.json（gold-1）。
> 真实样本、真实标题/正文/URL、真实来源映射只在受控本地目录（仓库 .local/eval/gold/ 或仓库外），不在本文件。

## 0. 当前状态与硬约束

- WP1 采集产物中的 annotation.status 全为 pending，gold=null，gold_frozen=false；**尚不存在人工 gold**。
- 严禁把 LLM/规则/分析库既有 category/industry/tags/relevance/value_band/extractions 当作人工 gold。
- 严禁把非人工生成的标签伪装为 human gold。若做模型辅助试标，必须记录非人类身份（见第 7 节），且不得冻结为最终测试金标准。
- 真实正文只允许留受控本地目录；报告/仓库/提交只写聚合统计、匿名 source_id 与路径。

## 1. 盲标隔离规则

- 两名标注者分别只读自己的目录：
  - annotator-a/packet.jsonl
  - annotator-b/packet.jsonl
- 每行 input 只给：title、body（抽取正文纯文本）、body_html（清洗后正文 HTML，可能为空）、published_at。
- 包内**不含**：抽样模型 category/industry、模型 tags/relevance/value/extractions、真实来源名、split、分层标签、另一标注者标签。
- 两份 packet 顺序彼此独立打乱；必须按各自 presentation_index 顺序作答，不要按 record_id 重排。
- 标注完成前不得互看；不得查询原文 URL/外部资料补全字段（仅凭 input 判断）。
- 建议标注者在正式全量前先做 20 篇试标并记录平均用时，用于校准人时。

## 2. 标签字段级 schema

每行 annotation 模板：

    {"annotator_id": "annotator-a", "annotated_at": null, "labels": null}

完成后：

    {"annotator_id": "annotator-a", "annotated_at": "2026-12-31T10:00:00+08:00", "labels": { ... }}

labels 必填字段（闭集见 app/vocab；每个标注者目录的 label-schema.json 为本地副本）：

| 字段 | 类型/闭集 | 口径 |
| --- | --- | --- |
| clean_body | string | 清洗后的正文纯文本；保留中文标点，去 HTML 标签/脚本/导航/广告/页脚/推荐阅读等噪声，折叠多余空白；不得摘要或改写事实；以 input.body/body_html 为素材校对，不能凭空补全 |
| category | 6 类单选 | 见 app/vocab/categories.json 的 name/description/keywords；按文章主要意图判定，other 为兜底 |
| industry | 10 类单选 | 见 app/vocab/industries.json；按文章主要行业领域判定，other 为兜底 |
| tags | 闭集多标签、不重复 | 只能选 categories.json 中该 category 的 tags 列表内标签（other 为空数组） |
| relevance | 0-100 整数 | 企业读者业务相关性；口径同 app/relevance.py 提示词，不得放宽为一般新闻价值 |
| value_band | high/medium/low/null | 按 app/vocab/value_rubrics.json 的 holistic 价值口径：high≥82，medium 60-81，low<60；other 类恒为 low；null 仅在不适用/不可判定时 |
| extractions | object | 键为 <schema_id>.<field>；只填所选 category 对应的 schema；category=other 时为空对象 {} |

### 2.1 抽取字段结构

字段定义见 app/vocab/schemas/*.json（每个标注者目录 label-schema.json 的 extraction_fields 已带 name/type/description）。每个出现的字段必须写：

    {"value": <标准化值|null>, "raw_text": <原文片段|null>, "spans": [{"start": 0, "end": 5}], "null_reason": <absent|parse_failed|not_applicable|null>}

- value：按 schema 类型归一；日期类（deadline/effective_date）统一 YYYY-MM-DD，区间取结束日期；数组类逐项列出；金额保留原文单位与数值含义。
- raw_text：支撑该值的原文片段（可空）；原文有信息但解析失败时保留原文片段。
- spans：0 起始、[start,end) 左闭右开的 Unicode 码点偏移，基准为 input.body；证据仅在 input.title 时 spans=[]、raw_text=标题片段（不编造 span）。
- null_reason 三态必须区分：
  - absent：原文没有该信息；
  - parse_failed：原文有相关信息但无法解析/归一（如截止时间写“另行通知”、口径不清）；
  - not_applicable：字段不适用于该文/该 schema（如文档类型不涉及该字段）。
- value=null 时 null_reason 必须是三态之一；value 非 null 时 null_reason 必须为 null。
- 禁止推测：原文未出现不得编造；不得用常识补全。

### 2.2 类别判定优先级（减少争议）

1. 文章的主要可执行目的：项目/课题申报通知 → project_application；
2. 人才计划、人才项目、人才评选/职称 → talent_application；
3. 高新技术企业、专精特新、科技型中小企业等企业资质认定/入库 → enterprise_certification；
4. 财政补贴、奖补、贴息、资助、奖励兑现 → funding_subsidy；
5. 产业规划、实施意见、管理办法、标准规范等政策文件 → industry_policy；
6. 不满足以上或仅为一般新闻/动态/名单 → other。
边界文章按主要意图单选；无法确定时选 other，并在 notes?（schema 无 notes 字段）不写额外字段；由仲裁统一口径。tags 必须服从所选 category 的允许标签。

## 3. 双标、一致性与仲裁流程

1. 负责人向 annotator-a 与 annotator-b 分别分发各自目录（不共享目录）。
2. 标注者按第 2 节完成自己 packet 每行的 annotation.annotated_at 与 annotation.labels。
3. 格式预检（不查看对方标签的脚本仅校验结构）：
   - python tools/build_annotation_packets.py validate --manifest .local/eval/gold/manifest.private.jsonl --local-dir .local/eval/gold --allow-filled
4. 两份完成后合并并计算一致性：
   - python tools/build_annotation_packets.py merge --manifest ... --annotator-a .../annotator-a/packet.jsonl --annotator-b .../annotator-b/packet.jsonl --out .../merged.gold.jsonl
   - python tools/build_annotation_packets.py agreement --gold .../merged.gold.jsonl --out-json .../agreement.json --out-md .../agreement.md
   - 也可直接：python tools/eval_agreement.py --gold .../merged.gold.jsonl --out-json ... --out-md ...
   - 统计输出：分类/industry/value_band/relevance 的一致率与 Cohen kappa；tags 集合一致率/Jaccard；clean_body 归一一致率；逐抽取字段 presence/value kappa。
5. 生成仲裁包（含双方标签与差异字段）：
   - python tools/build_annotation_packets.py arbiter --manifest ... --articles .../articles.private.jsonl --annotator-a ... --annotator-b ... --out .../arbiter/arbitration-template.jsonl
6. 第三方仲裁者在每行 arbitration 填 arbitrator_id、resolved_at、最终 labels、disagreements（可沿用行内计算差异）、summary（可选）。只有仲裁者决定冲突，标注者不得互改。
7. 应用仲裁并冻结：
   - python tools/build_annotation_packets.py apply-arbitration --merged .../merged.gold.jsonl --arbiter .../arbiter/arbitration-template.jsonl --out .../gold.frozen.jsonl --freeze-test
   - 仅 split=test 且 gold_frozen=true 的记录进入最终质量评分；train/dev 仅用于调阈值/诊断。
8. 评分（预测文件由模型基线另行授权生成）：
   - python tools/score_quality_eval.py --gold .../gold.frozen.jsonl --pred .../predictions.jsonl --bootstrap 1000 --seed 20261230 --out-json ... --out-md ...

一致性门槛未在仓库内置硬阈值；建议由负责人根据 pilot 结果与业务规范批准。未完成双标/仲裁/冻结前不得报告最终质量指标。

## 4. 人时估计（600 篇样本）

| 阶段 | 估计 | 说明 |
| --- | --- | --- |
| Pilot 校准（每标注者 20 篇） | 2-3 小时/人 | 统一 clean_body/category/value 口径与争议样例 |
| annotator-a 全量 600 篇 | 45-70 小时 | 加权约 5-7 分钟/篇；other 类（约 170 篇）较快，其余含 9-12 个抽取字段 |
| annotator-b 全量 600 篇 | 45-70 小时 | 同上，独立盲标 |
| 一致性统计与数据清理 | 2-4 小时 | merge/agreement/修补格式 |
| 第三方仲裁 | 10-25 小时 | 假设 20%-35% 记录有字段级冲突（120-210 篇 ×5-8 分钟） |
| 冻结/QA/审计留档 | 4-8 小时 | apply-arbitration、gold.frozen 抽查、报告 |
| 合计 | 约 110-180 人时 | 不含模型基线预测生成与评审 |

若 clean_body 需要逐字誊写而非校对已有 body，时间约再增加 30%-50%。建议先用 pilot 实测校准。

## 5. 标注者身份与审计

- packet 的 annotator_id 为匿名别名 annotator-a / annotator-b；负责人必须在受控本地留签核表（别名→真实人员、起止时间、独立性声明），不得写进仓库。
- annotated_at 必须为该标注者实际填写时间（ISO-8601，带时区）。
- 如多人接力同一别名，需在本地签核表记录分段；不得事后回填虚假时间。

## 6. 非人工标签与模型基线

- 模型输出、规则输出、既有分析库字段、LLM 草稿都不得写入人工 annotator_a/annotator_b 记录，也不得作为人类仲裁结果。
- 模型基线预测存放于单独的 predictions.jsonl，按 score_quality_eval.py 评分；与 gold 分开审计。
- 若开展半自动预标注试验，必须使用独立目录/独立字段标注来源（例如 annotator_id 以 nonhuman- 前缀），并在实验报告中明确声明；**这类数据不得冻结为 human gold**，不得声称达到了人工金标准。

## 7. 交付与保留

- 本地：articles.private.jsonl、manifest.private.jsonl、source-map.private.json、source-salt.private.txt、hash-manifest.jsonl、annotator-a/、annotator-b/、arbiter/、README.md。
- 仓库：fixtures/eval/wp1-gold-manifest.jsonl、wp1-gold-summary.json、本指南与模板；仅匿名 source_id 与聚合统计。
- 保留：受控本地数据集仅供授权人员在隔离环境使用；复制/上传/提交前须再次脱敏。

## 8. 常见争议口径

- clean_body 与 body 不一致：以 input.body_html 可读正文与 input.body 交叉核对；导航/标题重复/图片说明/推荐阅读/版权声明/联系方式页脚不算正文；政策附件清单若属文章主体可保留。
- 申报截止时间区间：取结束日期；原文“长期受理/常年受理/另行通知”无法归一 → value=null, null_reason=parse_failed（有原文）/absent（原文未提）。
- 名单/公示类：按文章主要目的归类，不因出现“申报”二字就归 project_application。
- 金额：保留原文口径（如“最高 500 万元”“按 30% 补助”）；不得换算币种/单位或推算未给出的金额。
- tags：只能取所选 category 允许列表；不确定时不打；禁止自造。
