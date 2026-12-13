# Phase 8.0 验收报告（数据采集、增量更新与全国数据仓库扩展）

日期：2026-12-13
分支：`research/phase8-collection-incremental`（基于 `research/phase7-taxonomy-modeling` e4e7afc）
状态：**工程链路可运行；在线留言级采集全部待授权；MacBERT 工件缺陷单列。**

## 1. 交付项对照

| # | 要求 | 证据 | 结果 |
|---|---|---|---|
| 1 | 旧爬虫审计与复用清单 | `01_LEGACY_CRAWLER_AUDIT/`（489 文件/78,517 行；TLS 关闭 39、代理 19、凭据 3、验证码 1；10 候选静态检查 10/10、授权 0/10） | DONE |
| 2 | 全国来源与授权登记表 | `02_SOURCE_REGISTRY/sources_registry.json` + `SOURCE_REGISTRY.csv`：A2 / B6 / C5 / D221 / E114 / F9，共 357 条 | DONE |
| 3 | 可执行接入与增量框架 | `03_FRAMEWORK/`（collection 包、CLI、schema、测试）；31 项测试全通过（11 核心 + 20 上游） | DONE |
| 4 | 实际接入来源与质量报告 | `04_IMPORT_QUALITY/`：广州 xlsx 5,151 行 → 有效 5,149；隐私过滤 146；历史重复内容 515；新增唯一 4,636；南京因内容缺失 65.2% 被质量门禁拒绝（0 入库） | DONE（PARTIAL，原因如实记录） |
| 5 | 清洗/去重/回复刷新/入库测试 | `05_WAREHOUSE_TESTS/`：合成闭环 run1 新增 3；run2 NOOP；run3 回复刷新 2、内容重复 1；回滚 5→3；中断→恢复 3 条无损 | DONE |
| 6 | 自动更新闭环演示 | `06_AUTO_UPDATE/`：来源检查→导入→脱敏→去重→质量→聚合(4 行)→候选报告；月度包装器 rc=0；幂等 NOOP；状态区分采集时间/数据日期/统计时间 | DONE |
| 7 | 服务器日志与恢复机制 | `07_SERVER/`：GPU 任务 PID 管理、setsid 日志、Qwen 修复版 16 条合成分类 PASS；MacBERT 工件缺 tokenizer（32/32 恒定 c17）→ BLOCKED_ARTIFACT | DONE（含缺陷） |
| 8 | 新增数据覆盖/时间/唯一数 | `08_NEW_DATA_COVERAGE.json`：1 城（广州）、2019-01-08~2026-05-31、索引 5,149、新增唯一 4,636 | DONE |
| 9 | 待甲方权限与接口清单 | `09_PENDING_PERMISSIONS/`（D/E 类平台、开放平台许可、官方统计自动访问） | DONE |
| 10 | 安全分支/交接 | 分支提交 + `10_ACCEPTANCE_HANDOFF/`（本报告、HANDOFF、代码 SHA256 清单） | DONE |

## 2. 关键指标

- 候选仓库：5,149 条（广州），0 条正式表写入；正式 4,582,548 行身份与全部历史资产只读。
- 去重：批次幂等（同 SHA → 0 重复导入）；身份键规则与 Phase-2 一致；历史 content_date 索引 4,582,548 条，命中 515 条。
- 隐私：146 条记录命中手机号/身份证等模式并脱敏；无联系方式/身份证入库。
- 回复版本：合成演示 2 条 reply_refreshed，version_no=2，历史版本写入 `history/versions.jsonl`。
- 恢复：staged 事务可清理；提交事务可回滚（索引 5→3）；中断导入恢复后 3 条无损。
- 状态语义：`last_collected_at`=2026-12-13T22:28:56+08:00；`last_data_date`=2026-05-31；`last_stats_at` 独立记录。

## 3. 扫描分片核查与缺陷

- 20 分片（1,995,671 行）为 **QWEN4B_V4B 旧模型发布**，非修复版；`continuation_allowed=false`。
- **MacBERT v4_r1 工件缺 tokenizer**：旧目录 32/32 恒 c17；已建 `macbert_v4_r1_tokfix`（复制 tokenizer、软链权重、不重训）恢复为 16 类输出。旧 199 万扫描仍须全量重扫，分类钩子默认关闭。
- Qwen 修复版适配器（ckpt_QWEN4B_FIXED，adapter_e2+heads_e2）在 16 条合成文本上输出 9 类 L1 与 L2/atype，GPU 兼容性 PASS。
- 结论：旧扫描不续写、不混版；修复版全国重扫须新建目录与 Manifest 并先修复 MacBERT 工件。

## 4. 约束遵守

- 未修改正式事实表/CURRENT、48 条 API、腾讯云平台；候选仓库独立。
- 未绕过验证码/登录/签名/403/频率限制；无代理轮换；未采集未授权个人信息。
- 未上传真实居民原文/模型权重/凭据到 Git；Git 仅代码、Schema、合成数据、审计聚合。
- 未重复训练模型、未重复生成 Phase 7.3 送审材料。
- 服务器仅用既有 cty 环境与 /ssd，无驱动/系统变更。

## 5. 未完成与阻塞（非本工程可单方解决）

1. 十个候选适配器及 114 个 E 类来源：无书面授权 → BLOCKED。
2. B 类开放平台：逐数据集许可未核验 → 不采集。
3. C 类官方统计：需人工下载或 robots/转载政策核对后启用自动访问。
4. MacBERT 工件 tokenizer 缺失：已通过 tokfix 恢复复用；旧扫描重扫仍需批准。
5. 自动月度任务注册：需运维批准后执行 `register_windows_task.ps1`。

分支提交：`1b2a974`（已推送 origin/research/phase8-collection-incremental）。
