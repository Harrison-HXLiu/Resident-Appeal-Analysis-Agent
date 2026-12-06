# TAXONOMY_V1.1（RADS Phase 4.1 · 冻结）

- 版本：`phase41-taxonomy-1.1.0`（status: `frozen`）
- 生效日期：2026-12-05
- 父版本：`phase4-taxonomy-1.0.0`（18 L1 / 126 L2）
- 本版规模：**18 个一级主题（ID 与名称不变）+ 133 个二级议题**
- 组成：124 项 v1 保留 + 9 项证据新增；2 项退役并迁移为标注维度
- 研究复用：77,801 条 BGE 向量/80 聚类（不重算）；新增定向探针 77,801 条；教师标注 6,250 条；200 条独立复核

## 一、修订原则

1. 一级主题严格采用甲方 18 类，ID（c01–c18）与名称零变更。
2. 二级议题只做有限修订：仅当真实样本、200 条复核与聚类证据同时支持时新增；不删除困难类别。
3. 表扬感谢、平台表单噪声退出主题体系：前者是诉求性质，后者是数据质量状态。
4. 未知、拒识、无效数据与其他/综合严格区分：文本不足/噪声不得兜底进 c18；拒识是模型状态而非标签。
5. 每个标签具备稳定 ID、父级、定义、纳入、排除、相邻易混、判定优先级、合成正反例与迁移映射。

## 二、新增二级议题（9 项，全部含证据）

| L2 ID | 名称 | 父级 | 77,801 探针命中 | 200 条复核行 | 聚类线索 |
| --- | --- | --- | --- | --- | --- |
| c01s09 | 保障性住房 | c01_housing | 426 | 131, 156 | 36 |
| c01s10 | 危房及老旧住房改造 | c01_housing | 469 | 8, 27, 79 | 15, 2 |
| c05s08 | 交通事故处理 | c05_transport | 693 | 111 | — |
| c06s09 | 考试、教学与假期安排 | c06_education | 1398 | 113, 152, 160, 162 | 20 |
| c06s10 | 教师队伍与教育人事 | c06_education | 804 | 176, 177, 185 | 13, 29, 53 |
| c07s07 | 医疗机构与执业监管 | c07_healthcare | 40 | 99 | — |
| c08s08 | 退役军人安置 | c08_social_security_assistance | 497 | 161, 200 | 36 |
| c08s09 | 医疗救助 | c08_social_security_assistance | 176 | 59 | 40 |
| c09s13 | 工伤与职业病 | c09_labor_employment_income | 234 | 183 | 1, 51 |

判定说明：
- **保障性住房**：探针 426 行，复核第 131、156 行明确因缺该类只能近邻归类；聚类 36（718 行，含廉租房）。
- **危房及老旧住房改造**：探针 469 行，复核第 8、27、79 行（老建筑保护、老旧小区改造停工、危房处理）；聚类 15（1,151 行规划改造）与 2（1,751 行房屋维修）。
- **考试、教学与假期安排**：探针 1,398 行，复核第 113、152、160、162 行；聚类 20（1,228 行，中考/开学/放假/补课）。
- **教师队伍与教育人事**：探针 804 行，复核第 176、177、185 行；聚类 13（973 行教师资格）、29（1,179 行人事考试）、53（898 行）。
- **交通事故处理**：探针 693 行，复核第 111 行明确“L2 缺交通事故类”。
- **医疗机构与执业监管**：探针 40 行且主题高度一致（非法行医、执业许可、诊所备案、过度医疗），复核第 99 行。
- **退役军人安置**：探针 497 行，复核第 161、200 行；聚类 36（718 行，含转业/安置/廉租房）。
- **医疗救助**：探针 176 行（大病/医疗救助/重病/因病致贫），复核第 59 行明确缺医疗救助子类；聚类 40（1,152 行社保报销，含大病线索）。
- **工伤与职业病**：探针 234 行，复核第 183 行；聚类 1（742 行）、51（401 行）含工伤线索。

## 三、退役主题（2 项）

| v1 ID | 名称 | 处置 | 理由 |
| --- | --- | --- | --- |
| c17s09 | 表扬感谢 | 迁移为 `demand_nature=表扬` | 表扬是诉求性质，不是主题；v1 中 1,059 行聚类证据实为感谢信，主题应归被表扬事项领域 |
| c18s03 | 平台表单噪声 | 迁移为 `data_quality_status=form_noise` | 表单噪声是数据质量状态，不应占用主题标签；v1 中 2,197 行证据被错误计入主题统计 |

## 四、标注维度（独立于主题）

- **主诉求主题**：恰 1 个，用于统计。
- **辅助主题**：0–2 个，仅用于检索，不参与统计。
- **诉求性质 demand_nature**：投诉 / 举报 / 求助 / 咨询 / 建议 / 表扬 / 其他。
- **数据质量 data_quality_status**：ok / insufficient_text / form_noise。
- **拒识**：模型低置信输出状态，不是标签；全国统计须单列拒识率，不得回填 c18。

## 五、未采纳的候选议题（留痕）

- **环保政策及绿色低碳**：探针 192 行，但内容以新能源停车收费、共享电单车、油改电等“建议/政策咨询”为主，且分散在交通、收费、能源等既有主题；无独立聚类支持。决定不新增独立二级：具体污染按 c10 既有 7 类，政策建议以主诉求领域归类并用 `demand_nature=建议` 标记。
- **教师评优并入教师师德**：不合并。评优/人事属于队伍建设，师德属于失范行为，二者判定对象不同；新增 c06s10 并保留 c06s06。
- **农村居民收入统计咨询等个别复核行**：属于统计咨询或跨领域事项，按主诉求归 c17s01 或 c18s01，不为此新增标签。

## 六、二级议题总表

| L1 | L2 ID | 名称 | 变更 |
| --- | --- | --- | --- |
| c01_housing | c01s01 | 商品房买卖与交付 | unchanged |
| c01_housing | c01s02 | 物业服务 | unchanged |
| c01_housing | c01s03 | 业主维权 | unchanged |
| c01_housing | c01s04 | 房屋质量 | unchanged |
| c01_housing | c01s05 | 产权办理 | unchanged |
| c01_housing | c01s06 | 维修基金 | unchanged |
| c01_housing | c01s07 | 住房租赁 | unchanged |
| c01_housing | c01s08 | 公积金 | unchanged |
| c01_housing | c01s09 | 保障性住房 | added |
| c01_housing | c01s10 | 危房及老旧住房改造 | added |
| c02_urban_planning_construction_renewal | c02s01 | 城市规划 | unchanged |
| c02_urban_planning_construction_renewal | c02s02 | 片区开发 | unchanged |
| c02_urban_planning_construction_renewal | c02s03 | 棚改动迁 | unchanged |
| c02_urban_planning_construction_renewal | c02s04 | 征收拆迁安置 | unchanged |
| c02_urban_planning_construction_renewal | c02s05 | 道路桥梁修建 | unchanged |
| c02_urban_planning_construction_renewal | c02s06 | 工程建设管理 | unchanged |
| c03_urban_management | c03s01 | 市容市貌 | unchanged |
| c03_urban_management | c03s02 | 占道经营 | unchanged |
| c03_urban_management | c03s03 | 流动摊贩 | unchanged |
| c03_urban_management | c03s04 | 违章建筑 | unchanged |
| c03_urban_management | c03s05 | 垃圾清运与分类 | unchanged |
| c03_urban_management | c03s06 | 乱堆乱放 | unchanged |
| c03_urban_management | c03s07 | 不文明行为(养犬/广场舞) | unchanged |
| c03_urban_management | c03s08 | 市政设施维护（路灯/井盖） | unchanged |
| c04_public_utilities | c04s01 | 供暖 | unchanged |
| c04_public_utilities | c04s02 | 供水/停水 | unchanged |
| c04_public_utilities | c04s03 | 供电 | unchanged |
| c04_public_utilities | c04s04 | 燃气 | unchanged |
| c04_public_utilities | c04s05 | 排水/下水道 | unchanged |
| c04_public_utilities | c04s06 | 通信网络(宽带/话费/信号) | unchanged |
| c04_public_utilities | c04s07 | 公用事业收费 | unchanged |
| c04_public_utilities | c04s08 | 充电设施安装 | unchanged |
| c05_transport | c05s01 | 公交地铁 | unchanged |
| c05_transport | c05s02 | 道路通行/拥堵 | unchanged |
| c05_transport | c05s03 | 停车难 | unchanged |
| c05_transport | c05s04 | 交通信号 | unchanged |
| c05_transport | c05s05 | 驾照车辆管理 | unchanged |
| c05_transport | c05s06 | 共享单车 | unchanged |
| c05_transport | c05s07 | 客运班线 | unchanged |
| c05_transport | c05s08 | 交通事故处理 | added |
| c06_education | c06s01 | 学区入学/招生 | unchanged |
| c06_education | c06s02 | 义务教育 | unchanged |
| c06_education | c06s03 | 幼儿园/学前 | unchanged |
| c06_education | c06s04 | 校外培训 | unchanged |
| c06_education | c06s05 | 校园安全 | unchanged |
| c06_education | c06s06 | 教师师德 | unchanged |
| c06_education | c06s07 | 教育收费 | unchanged |
| c06_education | c06s08 | 毕业生档案 | unchanged |
| c06_education | c06s09 | 考试、教学与假期安排 | added |
| c06_education | c06s10 | 教师队伍与教育人事 | added |
| c07_healthcare | c07s01 | 就医/挂号 | unchanged |
| c07_healthcare | c07s02 | 医患纠纷 | unchanged |
| c07_healthcare | c07s03 | 药品安全 | unchanged |
| c07_healthcare | c07s04 | 医院服务 | unchanged |
| c07_healthcare | c07s05 | 医疗费用 | unchanged |
| c07_healthcare | c07s06 | 公共卫生 | unchanged |
| c07_healthcare | c07s07 | 医疗机构与执业监管 | added |
| c08_social_security_assistance | c08s01 | 养老保险 | unchanged |
| c08_social_security_assistance | c08s02 | 医疗保险(参保缴费) | unchanged |
| c08_social_security_assistance | c08s03 | 社保缴纳/补缴/转移 | unchanged |
| c08_social_security_assistance | c08s04 | 低保/特困救助 | unchanged |
| c08_social_security_assistance | c08s05 | 残疾人/优抚 | unchanged |
| c08_social_security_assistance | c08s06 | 临时救助 | unchanged |
| c08_social_security_assistance | c08s07 | 生育保险待遇 | unchanged |
| c08_social_security_assistance | c08s08 | 退役军人安置 | added |
| c08_social_security_assistance | c08s09 | 医疗救助 | added |
| c09_labor_employment_income | c09s01 | 欠薪/讨薪 | unchanged |
| c09_labor_employment_income | c09s02 | 劳动合同 | unchanged |
| c09_labor_employment_income | c09s03 | 加班工时 | unchanged |
| c09_labor_employment_income | c09s04 | 招聘考试 | unchanged |
| c09_labor_employment_income | c09s05 | 失业 | unchanged |
| c09_labor_employment_income | c09s06 | 劳动争议 | unchanged |
| c09_labor_employment_income | c09s07 | 职业资格 | unchanged |
| c09_labor_employment_income | c09s08 | 个税 | unchanged |
| c09_labor_employment_income | c09s09 | 就业创业扶持 | unchanged |
| c09_labor_employment_income | c09s10 | 职称评审 | unchanged |
| c09_labor_employment_income | c09s11 | 职业技能培训 | unchanged |
| c09_labor_employment_income | c09s12 | 人才引进 | unchanged |
| c09_labor_employment_income | c09s13 | 工伤与职业病 | added |
| c10_environmental_pollution | c10s01 | 噪音扰民 | unchanged |
| c10_environmental_pollution | c10s02 | 餐饮油烟 | unchanged |
| c10_environmental_pollution | c10s03 | 废气/大气污染 | unchanged |
| c10_environmental_pollution | c10s04 | 水污染 | unchanged |
| c10_environmental_pollution | c10s05 | 土壤污染 | unchanged |
| c10_environmental_pollution | c10s06 | 异味 | unchanged |
| c10_environmental_pollution | c10s07 | 扬尘 | unchanged |
| c11_public_safety | c11s01 | 社会治安 | unchanged |
| c11_public_safety | c11s02 | 消防安全 | unchanged |
| c11_public_safety | c11s03 | 食品药品安全 | unchanged |
| c11_public_safety | c11s04 | 诈骗 | unchanged |
| c11_public_safety | c11s05 | 社会秩序 | unchanged |
| c11_public_safety | c11s06 | 应急防疫 | unchanged |
| c11_public_safety | c11s07 | 安全生产 | unchanged |
| c12_market_regulation_consumer | c12s01 | 消费投诉 | unchanged |
| c12_market_regulation_consumer | c12s02 | 预付式消费/商家跑路 | unchanged |
| c12_market_regulation_consumer | c12s03 | 虚假宣传 | unchanged |
| c12_market_regulation_consumer | c12s04 | 产品质量 | unchanged |
| c12_market_regulation_consumer | c12s05 | 企业经营 | unchanged |
| c12_market_regulation_consumer | c12s06 | 营业执照 | unchanged |
| c12_market_regulation_consumer | c12s07 | 招商 | unchanged |
| c12_market_regulation_consumer | c12s08 | 价格与收费监管 | unchanged |
| c12_market_regulation_consumer | c12s09 | 消费补贴(以旧换新) | unchanged |
| c13_finance | c13s01 | 网贷/网络借贷纠纷 | unchanged |
| c13_finance | c13s02 | 非法集资/理财骗局 | unchanged |
| c13_finance | c13s03 | 银行服务与收费 | unchanged |
| c13_finance | c13s04 | 征信问题 | unchanged |
| c13_finance | c13s05 | 保险纠纷 | unchanged |
| c13_finance | c13s06 | 民间借贷 | unchanged |
| c14_culture_sports_tourism | c14s01 | 景区/旅游服务 | unchanged |
| c14_culture_sports_tourism | c14s02 | 文体设施 | unchanged |
| c14_culture_sports_tourism | c14s03 | 文化活动 | unchanged |
| c14_culture_sports_tourism | c14s04 | 公园 | unchanged |
| c14_culture_sports_tourism | c14s05 | 大型演出活动审批 | unchanged |
| c15_agriculture_rural | c15s01 | 土地承包/流转 | unchanged |
| c15_agriculture_rural | c15s02 | 宅基地纠纷 | unchanged |
| c15_agriculture_rural | c15s03 | 惠农补贴 | unchanged |
| c15_agriculture_rural | c15s04 | 农村基础设施(村路/饮水) | unchanged |
| c15_agriculture_rural | c15s05 | 农村人居环境 | unchanged |
| c16_civil_affairs | c16s01 | 婚姻登记 | unchanged |
| c16_civil_affairs | c16s02 | 殡葬服务 | unchanged |
| c16_civil_affairs | c16s03 | 社会组织 | unchanged |
| c16_civil_affairs | c16s04 | 社区养老服务 | unchanged |
| c17_government_services | c17s01 | 政策咨询 | unchanged |
| c17_government_services | c17s02 | 办事流程 | unchanged |
| c17_government_services | c17s03 | 证照办理 | unchanged |
| c17_government_services | c17s04 | 户籍户政 | unchanged |
| c17_government_services | c17s05 | 政府信息公开 | unchanged |
| c17_government_services | c17s06 | 行政效率 | unchanged |
| c17_government_services | c17s07 | 行政不作为/执法争议 | unchanged |
| c17_government_services | c17s08 | 税务(契税/各类规费，不含个税) | unchanged |
| c17_government_services | c17s10 | 政务网站服务 | unchanged |
| c18_other_comprehensive | c18s01 | 跨领域综合事项 | unchanged |
| c18_other_comprehensive | c18s02 | 其他明确事项 | unchanged |

## 七、冻结与迁移

- 迁移映射：`taxonomy_migration_v1_to_v1.1.json`（v1_id 可直接对齐；新增为超集）。
- 边界判定：`LABEL_BOUNDARY_DECISION_TABLE.csv`（新增与高混淆边界逐条给出纳入/排除/优先级）。
- 标注操作规范：`LABELING_GUIDELINE_V2.md`。
- 冻结清单与哈希：`FREEZE_MANIFEST.json`。
