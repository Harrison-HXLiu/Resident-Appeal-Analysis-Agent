# PRD 第3.1节、第6.1节、第6.2节补充文案（RADS V1.0 candidate）

> 本文仅补充数据标准化、公共技术规范和模块交接，不修改其他 PRD 章节。
> 状态：candidate，待项目负责人书面确认；本地最新版 PRD PDF 缺失，本轮未声称完成逐条 PRD 核对。

## 3.1 数据标准化

项目建立居民诉求数据标准 RADS V1.0（候选）。对外16个核心字段为：
`source_id、external_id、source_url、province、city、city_code、post_date、title、content、reply_date、reply、dept、ctype_raw、topic_l1、topic_l2、collected_at`。
内部扩展字段包括 `message_id、observation_id、platform_id、internal_city_id、source_file_id、source_row_locator、content_hash、identity_key_type、version_no、is_current、title_masked、content_masked、reply_masked、mapping_status、quality_flags、classification_status、schema_version、cleaning_version、ingested_at、batch_id`。

原始观察记录全部保留并映射到标准字段；`external_id`、`city_code` 使用字符串，避免前导零丢失。`collected_at` 表示真实采集时间，未知时为 Null；`ingested_at` 表示实际入库时间，两者不得混用。日期保留原始值、解析值、精度和状态，统一为日期或带时区时间；无时区采集时间按候选规则 `Asia/Shanghai` 解释。未来日期、回复早于来件、模糊日期和无法解析日期保留质量标记，不进入相应有效性统计视图。

文本仅进行 Unicode、HTML、转义、空白、控制字符和重复空行等确定性清理，不改写居民语义、不纠正错别字、不生成缺失正文、不因模型长度限制截断正式存储。缺失值区分 Null、空字符串、零值、未知、未采集、未公开和尚未处理。

去重采用 D0–D3 分级：D0 同一观察重复导入可自动去重；D1 可信平台编号命名空间或经验证稳定链接归并；D2 仅有明确来源继承证据的跨文件重复，经规则确认后归并；D3 文本/时间相似但无明确身份依据，仅建立候选关系，不自动合并。相同正文可共享分类缓存，但留言实体和统计数量保持独立。

留言版本采用可解释的字段更新与冲突规则。新增回复、回复变化、正文修订、空值冲突、时间冲突和来源优先级冲突均保留历史；无法确定最新版本时保留旧当前版本并生成候选冲突，不无条件覆盖。核心业务规则未确认前，candidate 快照不得提升为正式生产版本。

## 6.1 公共技术规范

数据清洗与存储模块使用本地 CPU、PyArrow/Parquet 和磁盘-backed SQLite 状态索引，运行不依赖 AI Agent、GPU、大模型 API 或网络服务。唯一允许的 Python 解释器为项目指定环境，禁止在运行时安装依赖。

Parquet 使用 Zstandard 压缩；正式文本只在内部标准化观察数据集保存一份，当前留言索引和历史版本关系保存标识、版本和指针，避免无意义复制全文。分类输入仅导出脱敏字段。所有批次和快照记录文件 SHA256、行数、字节数、Schema 版本、清洗版本、输入范围和观察截止日期。

候选快照采用不可变版本目录和原子 `CURRENT` 指针。发布前验证文件集合、SHA256、行数和快照清单；发布或回滚失败时保留上一有效指针。新批次按“接入校验→标准化→身份匹配→版本更新→质量检查→构建新快照→经确认发布”执行，失败不得破坏已有有效快照。

数据分为内部原始、内部标准化、脱敏分析、经审核可展示四级。确定性模式识别作为脱敏第一层；姓名、非结构化地址和复杂个人信息存在残余风险，脱敏不等同于完全匿名化。公开展示的典型留言必须具有独立审核状态。

## 6.2 模块交接

### 爬虫采集 → 数据清洗
采集方提交 UTF-8 JSONL 或 Parquet 批次，至少包含来源/平台、外部编号、原始链接、来件与回复时间、标题/正文/回复、回复部门、原始类型、来源城市、真实采集时间、批次标识、覆盖范围、采集状态、记录数量和文件 SHA256。`validate-batch` 对缺失、重复、异常和失败批次返回结构化结果及明确退出码。

### 数据清洗 → 分类团队
分类输入包含 `message_id、content_hash、title_masked、content_masked、city_code、post_date、ctype_raw、schema_version、cleaning_version、classification_status`，不默认导出原始正文。分类结果独立生产，回写字段为 `message_id、content_hash、topic_l1_id、topic_l2_id、classification_status、confidence、model_version、taxonomy_version、classified_at`。回写校验关联、文本哈希、版本兼容、重复和过期结果。

### 数据清洗 → 后端及统计团队
批量交付标准化当前留言索引、脱敏分类输入、行政区划/平台/部门主数据、覆盖与质量信息、批次和发布清单。Phase 1 已发布的只读 API 保持兼容；本团队不强制后端采用未经确认的技术栈。生产 PostgreSQL 接入由项目组统一决策，本轮只提供候选 DDL/导入导出方案，不连接正式数据库。
