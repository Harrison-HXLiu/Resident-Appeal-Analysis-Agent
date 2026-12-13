# 待甲方提供的数据权限与接口清单（Phase 8.0）

依据：`02_SOURCE_REGISTRY`（357 条来源）。本清单只列需要甲方/平台方动作的事项；本工程在授权前不进行任何在线留言级采集。

## 1. 十个候选适配器（E 类，逐城市）

南京、广州、成都、杭州、武汉、深圳、济南、厦门、乌鲁木齐、银川。当前 `authorization_evidence` 全部为空，`AUTHORIZATION_REQUIRED`。

每项需要书面确认：
1. 授权主体与联系人；2. 允许访问的端点/路径（含详情页/回复页）；3. 允许频率与并发（默认单城串行、≤30 次/分）；4. 允许字段（标题/正文/回复/部门/时间/分类）；5. 留存期限与销毁要求；6. 历史回复刷新范围（重叠窗口，默认 90 天）；7. 是否允许自动化访问及 robots/服务条款依据。

平台键：`szxx.nanjing.gov.cn`、`www.gz.gov.cn`、`www.chengdu.gov.cn`、`zxts.zjzwfw.gov.cn`、`www.wuhan.gov.cn`、`www.sz.gov.cn`、`www.jinan.gov.cn`、`xm12345.xm.gov.cn`、`www.wlmq.gov.cn`、`app.12345.nx.gov.cn`。

## 2. D 类已有历史数据的可更新来源（221 项）

需要“增量 + 历史回复刷新”授权；Phase-0 标记 P0 且已有历史数据的平台优先。清单见 `SOURCE_REGISTRY.csv`（`category=D_*`），字段含平台键、覆盖城市、最晚来信/回复时间、更新就绪度、风险。

建议首批：Phase-0 中“P0 / 待定或否（是否需甲方接口）”且已有数据完整、旧代码分页语义清晰的平台；先单城小样本，再扩量。

## 3. B 类开放数据平台（6 项）

北京、上海、浙江、广东、深圳、贵州。需要逐数据集提供/确认：数据集 ID、许可文本（是否允许批量下载与研究使用）、允许字段、署名要求、再分发限制、更新频率。**未核验前不采集。**

## 4. C 类官方 12345 聚合统计（5 项）

北京、上海、广州、成都、武汉的周报/月报/年报。需要：可自动访问的正式页面/接口；或由甲方提供 PDF/XLSX；robots 与转载政策说明；留存要求。聚合数据只进独立表，不混入留言计数。

## 5. 甲方语料新批次

按 Task-8 契约交付（source_id、platform_id、external_id、source_url、province、city、city_code、post_date、title、content、reply_date、reply、dept、ctype_raw、collected_at、batch_id、coverage、status、count、synthetic），并附字段说明与脱敏证明。缺失回复字段请标注，不填充。

## 6. 内部事项（非甲方）

- MacBERT v4_r1 工件缺 tokenizer 文件：请模型负责人补齐或重新导出（不重训）。
- 修复版全国重扫需批准并新建 `national_scan_fixed` 发布目录。
- Windows 月度任务注册需运维批准。

## 7. 授权到位后的动作顺序

1) 小样本单城 → 2) 字段对账与日期核验 → 3) 重复检测（身份+内容+内容日期）→ 4) 稳定性/频率验证 → 5) 扩量 → 6) 质量门禁与发布候选（仍不发布生产）。
