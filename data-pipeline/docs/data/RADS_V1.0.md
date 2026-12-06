# RADS V1.0 居民诉求数据标准（候选版）

> **状态：candidate / pending_approval。** 本标准不是已批准标准，也不代表已核对最新 PRD。最新《居民诉求分析Agent-PRD.pdf》在本地缺失；本版本仅依据 Phase1 合同、代码和两份现有辅助 PDF 制定。

## 1. 范围与版本

- 标准标识：RADS；版本：`RADS-V1.0-candidate`；Schema：`rads-v1.0-candidate`。
- 清洗版本：`rads-cleaning-1.0-candidate`；审计日期：`2026-12-01`（显式参数，不隐式依赖运行日）。
- 机器配置：`configs/rads_v1.json`；公共接口：`national_agent.phase2.standard`。
- 候选用途：描述统计、分类输入、RAG 输入。不得据此声称已批准生产发布、因果识别、全国代表性或自动政策决策。
- Phase1 合同保持只读；RADS 是 Phase2 映射层，不回写 Phase1 Silver 或原始数据。

## 2. 来源与证据边界

1. Phase1 `contracts/standard_message_schema.json` 1.1.0：原始值、标准化值、分类和质量证据分层。
2. Phase1 `pipeline/normalization.py`：日期精度/状态、NFKC、HTML 清理、PII 与质量标记、内容哈希。
3. Phase1 `pipeline/schema.py`：稳定 Silver/Arrow 字段与去重版本字段。
4. 辅助 PDF《1.主题标签与问题清单(1).pdf》5页：提出16个核心字段、18类一级标签（文本称15类但表格列18类）、ctype六类、先聚合后检索。
5. 辅助 PDF《2.研究报告体例-2026-06-02(1).pdf》5页：总体/主题/对比/回应/建议、城乡与城市层次、高共识建议、季度变化。
6. **缺失**：最新 PRD 原文。因此所有 PRD 对应关系均标为 `auxiliary_only` 或 `not_verified_latest_prd`，不得表述为“已与最新PRD核对”。

## 3. 四级数据模型

| 级别 | 内容 | 访问约束 |
|---|---|---|
| L1 原始层 | 来源文件、原始行/JSON指针、文件SHA-256、原始字段 | 只读封存；按来源授权访问；不对外 |
| L2 标准观察层 | `standard_observations`；Phase1清洗后的原文、日期、来源、版本、质量与分类状态 | 内部受控；`title/content/reply/dept`保留清洗后原文，禁止公开展示 |
| L3 脱敏分析层 | `title_masked/content_masked/reply_masked/department_masked`；PII标记；分类/RAG输入投影 | 分类、检索、模型输入优先使用 `build_public_projection`；仍非完全匿名化保证 |
| L4 聚合发布层 | 城市/季度汇总、主题占比、榜单、地图指数、报告引用 | 仅发布聚合及审批后的脱敏案例；小样本和覆盖不足须显式标注 |

**禁止**把 L3 脱敏副本写回 L2 原文字段，也禁止用 `redacted or raw` 方式在脱敏字段为空时回退原文。

## 4. 十六核心字段

| 字段 | 类型 | 来源/映射 | 空值与规则 |
|---|---|---|---|
| source_id | string | Phase1 `platform_key/source_id` | 缺失为 `unknown` |
| external_id | string | Phase1 `platform_message_id` | 未知为 null，不伪造平台ID |
| source_url | string | Phase1 `original_link` | 未知为 null |
| province | string | `source_province_name`（来源地统计口径） | 未知为 null；诉求发生地另存record_province_name |
| city | string | `source_city_name`（来源地统计口径） | 未知为 null；诉求发生地另存record_city_name |
| city_code | string | `official_admin_code` | 缺失为 `unknown`；禁止用内部城市码替代 |
| post_date | date | `message_date` | 保留状态/精度；无效不猜日期 |
| title | string | Phase1 `title` | L2清洗后原文；对外用 masked |
| content | string | Phase1 `body` | L2清洗后原文；对外用 masked |
| reply_date | date | `reply_date` | 缺失表示无回复证据，不填补 |
| reply | string | Phase1 `reply_body` | L2清洗后原文；对外用 masked |
| dept | string | Phase1 `department` | L2清洗后原文；对外用 masked |
| ctype_raw | string | Phase1 `raw_category` | 仅原始性质参照；不等于统一ctype |
| topic_l1 | string/null | Phase2分类尚未运行 | 标准映射固定 null |
| topic_l2 | string/null | Phase2聚类尚未运行 | 标准映射固定 null |
| collected_at | timestamp UTC/null | 显式采集时间 | Phase1未知时 null，禁止填处理时间 |

### 4.1 必要扩展

- 身份与追溯：`message_id, observation_id, source_observation_id, source_file_id, source_row_locator, content_hash, identity_key, identity_key_type, version_no, is_current, raw_hash`。
- 脱敏与质量：`title_masked, content_masked, reply_masked, department_masked, quality_flags, pii_flags, mapping_status`。
- 时间证据：`message_time_raw, reply_time_raw, message_date_status, reply_date_status, message_date_precision, reply_date_precision, message_datetime, reply_datetime, ingested_at`。
- 版本与用途：`schema_version, standard_version, status, cleaning_version, mapping_version, pipeline_version, valid_for`。
- 分类：`classification_status=not_run`；`ctype=null`，原始性质仅在 `ctype_raw`。
- 其他：`region`（来源省份，非完整地理编码）、`embedding`（可选，须绑定模型/版本后才可使用）。
- 地理口径：`internal_city_id` 始终来自 `source_city_code`；`source_province_name/source_city_name` 表示统计来源地；`record_*` 表示诉求发生地；`resident_*` 表示居民所在地（来自显式字段或 raw_extension）。三者不得混用。
- 有效性：`valid_for_text_analysis/valid_for_time_statistics/valid_for_city_statistics/valid_for_reply_statistics/eligible_for_public_case` 由 Phase2 validity 显式计算；标准映射缺失时默认 false，不虚构分析或公开资格。
- 时间：无时区本地时间按 `Asia/Shanghai` 解释后转 UTC；已知时区时间保留其瞬时值；未知采集/入库时间仍为 null。

## 5. 清洗、有效性与异常

- 文本：NFKC、去控制字符、HTML转文本、保留段落、水平空白折叠；不重写语义。
- 脱敏：复用 Phase1 `privacy.redact_text`，覆盖手机、固话、身份证、邮箱、长数字、URL、地址及有限姓名模式；正则并非完整匿名化。
- 日期：显式 ISO 日期/日期时间；月精度不得伪装成精确日；回复早于来件、未来日期通过质量标记报告；malformed 值抛 `StandardError`。
- 缺失：null、空串、NaN 等按 Phase1 语义处理；不静默丢行；`mapping_status=partial` 表示关键语义字段缺失。
- 去重：保留 Phase1 身份优先级和版本，不因内容相似自动合并；RADS 映射不重新定义身份。
- 异常：配置加载/版本错误 `RADS-STD-001..003`；非映射行 `RADS-MAP-001`；日期/时间 `RADS-MAP-002..003`；非candidate输入 `RADS-MAP-004`。
- 校验：`validate_standard_record` 返回错误列表，不修改输入；Arrow 类型错误向调用方传播。

## 6. PRD能力对应与缺口

- 统计排名：依赖 `post_date + city + topic_l1/l2`；当前分类未运行，只能做类型/部门/时间描述统计。
- 议题深挖：依赖 `topic_l2 + content + embedding`；当前仅可做关键词案例检索，不得声称语义聚类完成。
- 地域对比：依赖 `region/city/province`；省份可映射区域，但完整地理区划和城乡/城市层级字段尚缺。
- 趋势/季节性：`post_date` 支持切片；覆盖率、采集频率和观察截止必须另行提供。
- 建议/高共识：ctype六类中“建议”需模型/规则统一判定；当前 `ctype=null`，原始分类仅作参照。
- 报告：回复比例/时长可由日期推导；是否敷衍、情感、共识建议、城乡对比、城市层次、东中西东北分区均需新增字段/模型/ Gold 集。
- 18类一级标签来自辅助 PDF 表格；PDF正文“15类”与表格数量冲突，已按18类候选处理，待最新PRD确认。

## 7. 规则与测试

`configs/rads_v1.json` 中35条规则均包含 `rule_id/version/object/method/exception/test/status`，状态全部为 candidate。规则族：

- `RADS-V1-R001..013`：标准加载、脱敏、日期、身份、去重版本、哈希、映射、质量、分类状态、未知时间、用途、Arrow、验证。
- `RADS-TXT-001..010`：文本清洗、L2原文、L3脱敏、公开投影。
- `RADS-MISS-001..005`：缺失语义与不臆造。
- `RADS-DATE-001..006`：日期解析、精度、原始证据、时区、顺序、审计日。
- `RADS-VALID-001`：确定性校验。

测试：`national-agent/tests/test_phase2_standard.py`，指定 Python + `PYTHONNOUSERSITE=1`，22项通过。测试覆盖16字段契约、配置加载、原文保留、脱敏投影、日期状态、身份回退、哈希、质量、分类未运行、未知时间、Arrow与校验异常。

## 8. 审批前必须补充

1. 获取并核对最新 PRD，关闭所有 `not_verified_latest_prd` 项。
2. 明确数据许可、个人信息处理依据、访问角色、保留期限和发布审批。
3. 建立18类标签及二级标签 Gold 集、分类基准、低置信拒识和人工复核流程。
4. 增加地理区划、城乡/城市层级、区域、覆盖与采集频率字段。
5. 增加统一ctype、建议提取、共识归并、回复质量等模型输出及版本证据。
6. 完成 API/Parquet/报告端到端测试、隐私攻击性测试和发布前独立验收。

## 9. 文本清洗规则
- 适用对象：L2 `title/content/reply/dept` 与输入批次同义文本。
- 处理：Unicode NFKC、HTML 转文本、转义字符、首尾空白、不可见控制字符、重复空行、空文本识别、异常编码标记、长度统计。
- 异常：无法解码或明显乱码保留原值并标记 `mojibake/encoding_replacement_character`，进入复核，不静默删除。
- 禁止：自动改写语义、纠错、补写、模型截断；规则与测试见 `RADS-TXT-001..010`。

## 10. 缺失值规则
- 区分 Null、空字符串、明确零值、未知、未采集、未公开、尚未处理。
- 标题/正文均缺失、日期缺失、回复缺失、城市未知分别标记，不相互替代。
- 字段缺失是否入库、是否影响具体统计由字段字典 `required/nullable/missing_impact` 与 `RADS-MISS-001..005` 定义。
- 回复缺失不得推断为政府未回复；历史未覆盖不得推断为零诉求。

## 11. 去重规则
- D0：同一观察重复导入，自动去重并保留观察证据。
- D1：可信平台编号命名空间或经验证稳定链接，归并留言实体。
- D2：明确来源继承关系的跨文件重复，规则确认前仅候选，不自动归并。
- D3：文本/时间/语义相似但无明确身份依据，仅候选复核，不自动合并。
- 无强标识记录不得仅凭相同正文合并；相同正文可共享分类缓存，但实体与统计数量独立。
- 规则、来源证据、复核对和影响量见 `_phase2_data_evidence/dedupe/`。

## 12. 留言版本规则
- 历史观察全部保留；当前版本由 `is_current` 与 `current_message_index` 表达。
- 新增回复、回复变化、正文修订、空值冲突、时间冲突和来源优先级冲突分别记录。
- 新值不无条件覆盖全部历史字段；无法确定最新版本时保留旧当前版本并生成候选冲突。
- Phase1 的 `source_rank DESC, source_file_id ASC, source_order ASC` 是确定性来源优先级，不冒充时间最新。
- 增量候选规则只有在优先级或真实采集时间可解释时才接受更新；否则 `candidate_conflict_unresolved`。

## 13. 敏感信息与数据分级
- L1 原始、L2 内部标准化、L3 脱敏分析、L4 经审核可展示四级访问边界见第3节。
- 确定性模式覆盖手机、固话、身份证、邮箱、账户、有限姓名和精确地址；复杂非结构化 PII 仍有残余风险。
- 脱敏不等同于完全匿名化；`eligible_for_public_case=true` 也不等于已通过人工公开展示审核。
- 规则、测试集、泄露扫描和访问矩阵见 `_phase2_data_evidence/privacy/`。

## 14. 有效数据定义
- `valid_for_text_analysis`：标题或正文存在必要文本，且无阻断编码/质量异常。
- `valid_for_time_statistics`：来件日期可解析、精度满足统计粒度、非未来日期。
- `valid_for_city_statistics`：存在可用内部城市键，未知城市不进入城市统计。
- `valid_for_reply_statistics`：回复文本与回复日期满足相应回复分析条件。
- `eligible_for_public_case`：文本、城市、日期和直接标识符检查均通过；仍须独立人工审核。
- 各视图数量必须由真实数据统计，不得以一条规则缺失排除整个正常城市季度。

## 15. 数据存储
- 离线主格式为 Parquet，Zstandard 压缩；PyArrow/Polars 读写，SQLite 仅作本地状态/匹配索引。
- `standard_observations` 全量文本只存一份；`current_message_index`（43字段）与 `history_versions`（10字段）保存标识、版本和指针，不复制全文或部门原文。
- `classification_input`（10字段）只保存脱敏分析字段；聚合/发布数据从 Gold 或 candidate 视图生成。
- 文件分片、行组、压缩、小文件、空间和读取性能记录于存储报告；生产数据库方案见 `PRODUCTION_DB_CANDIDATE.md`。

## 16. 数据增量更新
- 顺序：批次接入 → 校验 → 标准化 → 身份匹配 → 版本更新 → 质量检查 → 构建新快照 → 经确认发布。
- 相同 `batch_id + file_sha256` 幂等跳过；不同内容复用批次编号必须拒绝。
- 新批次失败不得破坏上一有效快照；staging、快照和 CURRENT 指针分离。
- 本轮增量测试使用 synthetic 或本地历史切片，不冒充在线新采集数据。

## 17. 数据质量标记
- `quality_flags` 保存文本、日期、映射、PII、版本和解析异常；计数进入质量证据。
- `mapping_status` 表示字段/地域映射状态；`classification_status=not_run` 表示尚未正式分类。
- 质量检查输出 PASS/FAIL/REVIEW_REQUIRED/NOT_RUN/BLOCKED；未运行项目不得标 PASS。
- 每条正式输入记录必须能追溯到 `source_file_id + source_row_locator` 或明确隔离记录。

## 18. 分类接口
- 输入：`message_id/content_hash/title_masked/content_masked/city_code/post_date/ctype_raw/schema_version/cleaning_version/classification_status`。
- 输出：`message_id/content_hash/topic_l1_id/topic_l2_id/classification_status/confidence/model_version/taxonomy_version/classified_at`。
- 回写校验关联、文本哈希、版本、重复、过期、置信度和 taxonomy/model 兼容。
- 分类结果由下游独立生产；本团队不训练正式全国分类器、不确认模型效果。

## 19. 数据发布与回滚
- candidate 快照写入不可变 `snapshots/<snapshot_id>/`，发布清单记录文件路径、SHA256、字节数、行数和数据集计数。
- `CURRENT` 通过原子替换切换；发布前完整校验，失败保留旧指针。
- 回滚切换到上一已校验快照，不删除历史、不回写 Phase1。
- 核心业务规则未确认前，candidate 不得提升为正式生产版本。

## 20. 模块验收标准
- 16 字段、类型、可空性、来源映射和 JSON Schema 全部通过。
- 全量输入/观察/当前身份/隔离数量对账，差额为0或逐条说明。
- D0/D1 与 Phase1 一致；D2/D3 仅候选，复核对脱敏且 `no_auto_merge`。
- 分类输入无原始正文字段，分类回写异常被拒绝。
- 增量重复、新增、回复变化、正文变化、冲突、日期异常、未知地域、缺字段、失败、中断恢复、发布失败和回滚均有测试。
- 真实性能、内存、磁盘、原始 SHA256、敏感扫描、Phase1 回归和 Git 边界证据完整；未运行项不得标记 PASS。

## 21. 变更记录与审批责任

| 版本 | 日期 | 变更 | 状态 | 编制/复核/批准 |
|---|---|---|---|---|
| RADS-V1.0-candidate | 2026-12-01 | 建立16核心字段、83标准/扩展字段、清洗/有效性、去重版本、隐私、交接与存储候选规范 | pending_approval | 数据标准编制：待指定；业务复核：待指定；隐私/安全复核：待指定；批准：待指定 |

字段级来源、类型、空值策略、质量规则、负责人和更新时间见 `data_dictionary.csv`。未完成签字前，本文件仅为候选标准。
