/**
 * Phase 9.0 local mock UI QA (no network to production, no LLM calls).
 *
 * Serves the production build in frontend/dist from a local Node HTTP server,
 * mocks /api/ endpoints per report_v9_api_contract.json + existing RADS envelope,
 * and runs headless system Chrome (playwright-core) against:
 *   - /search (standard report auto-load, 5 SVG chart kinds, period switch, server download, AI tab v-show)
 *   - /city-profile (6 dimension cards, heatmap, structure table, client filters, M percentage, resource chip)
 *   - /appeals (appeal search with offset pagination)
 *   - /report/370200/2025-ALL (existing city brief route not broken)
 * Writes FRONTEND_MOCK_UI_QA.json and two full-page screenshots into 05_validation/.
 */
import http from 'node:http'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { chromium } from 'playwright-core'

const __dirname = path.dirname(fileURLToPath(import.meta.url))
const frontendDir = path.resolve(__dirname, '..')
const distDir = path.join(frontendDir, 'dist')
const repoDir = path.resolve(frontendDir, '..')
const phaseDir = path.resolve(repoDir, '..')
const outDir = path.join(phaseDir, '05_validation')
fs.mkdirSync(outDir, { recursive: true })

const RESULT_JSON = path.join(outDir, 'FRONTEND_MOCK_UI_QA.json')
const SHOT_NATIONAL = path.join(outDir, 'ui_mock_national_report.png')
const SHOT_CITY = path.join(outDir, 'ui_mock_city_profile.png')
const CHROME_EXE = process.env.CHROME_EXE || 'C:/Program Files/Google/Chrome/Application/chrome.exe'

const RELEASE_ID = 'rads-product-8.3.0-candidate'
const TAXONOMY_VERSION = 'rads-taxonomy-v0.2-l2-confirmed'

const TAXONOMY_L1 = [
  { id: 'L01', name: '住房及服务', l2: [{ id: 'T001', name: '商品房交易与一般交付' }, { id: 'T002', name: '物业服务与物业费' }, { id: 'T003', name: '业主自治与共同权益' }] },
  { id: 'L02', name: '城市规划建设与更新', l2: [{ id: 'T014', name: '城市规划' }, { id: 'T015', name: '片区开发' }, { id: 'T016', name: '棚改动迁' }] },
  { id: 'L03', name: '城市管理', l2: [{ id: 'T020', name: '市容市貌' }, { id: 'T021', name: '占道经营与摊贩管理' }, { id: 'T023', name: '违章建筑' }] },
  { id: 'L04', name: '公用事业', l2: [{ id: 'T029', name: '供暖' }, { id: 'T030', name: '供水与停水' }, { id: 'T031', name: '供电' }] },
  { id: 'L05', name: '交通出行', l2: [{ id: 'T037', name: '公交地铁' }, { id: 'T038', name: '道路通行与拥堵' }, { id: 'T039', name: '停车供给与收费' }] },
  { id: 'L06', name: '教育', l2: [{ id: 'T045', name: '入学办理与学籍管理' }, { id: 'T046', name: '义务教育教学与课后服务' }, { id: 'T047', name: '学前教育' }] },
  { id: 'L07', name: '医疗', l2: [{ id: 'T060', name: '就医与挂号' }, { id: 'T061', name: '医患纠纷' }, { id: 'T062', name: '药品供应与临床用药' }] },
  { id: 'L08', name: '社会保障与社会救助', l2: [{ id: 'T067', name: '养老保险' }, { id: 'T068', name: '医保参保与待遇' }, { id: 'T069', name: '综合社保缴纳、补缴与转移' }] },
  { id: 'L09', name: '劳动就业与收入', l2: [{ id: 'T077', name: '欠薪与讨薪' }, { id: 'T078', name: '劳动合同' }, { id: 'T079', name: '加班工时' }] },
  { id: 'L10', name: '生态环境', l2: [{ id: 'T092', name: '噪音扰民' }, { id: 'T093', name: '餐饮油烟' }, { id: 'T094', name: '废气与大气污染' }] },
  { id: 'L11', name: '公共安全', l2: [{ id: 'T102', name: '社会治安' }, { id: 'T103', name: '消防安全' }, { id: 'T104', name: '食品药品安全监管' }] },
  { id: 'L12', name: '市场监管与消费维权', l2: [{ id: 'T110', name: '消费合同履约与售后服务' }, { id: 'T111', name: '预付式消费与商家跑路' }, { id: 'T112', name: '虚假宣传' }] },
  { id: 'L13', name: '金融理财', l2: [{ id: 'T119', name: '网络借贷纠纷' }, { id: 'T120', name: '非法集资清退与理财欺诈纠纷' }, { id: 'T121', name: '银行服务与收费' }] },
  { id: 'L14', name: '文体旅游', l2: [{ id: 'T126', name: '景区与旅游服务' }, { id: 'T127', name: '文体设施' }, { id: 'T128', name: '文化活动' }] },
  { id: 'L15', name: '农业农村', l2: [{ id: 'T134', name: '土地承包与流转' }, { id: 'T135', name: '宅基地纠纷' }, { id: 'T136', name: '惠农补贴' }] },
  { id: 'L16', name: '民政与社会事务', l2: [{ id: 'T143', name: '婚姻登记' }, { id: 'T144', name: '殡葬服务' }, { id: 'T145', name: '社会组织' }] },
  { id: 'L17', name: '政务服务', l2: [{ id: 'T150', name: '通用办事流程与材料规则' }, { id: 'T151', name: '通用证照申领与办理' }, { id: 'T152', name: '户籍户政' }] },
  { id: 'L18', name: '其他/综合', l2: [{ id: 'T160', name: '其他明确事项' }] },
]

const ALL_L2 = []
for (const l1 of TAXONOMY_L1) {
  for (const t of l1.l2) ALL_L2.push({ ...t, l1_id: l1.id })
}

function sharesFor(weights) {
  const sum = weights.reduce((a, b) => a + b, 0) || 1
  const vals = weights.map((w) => Math.round((w / sum) * 10000) / 100)
  const s = vals.reduce((a, b) => a + b, 0)
  vals[vals.length - 1] = Math.round((vals[vals.length - 1] + (100 - s)) * 100) / 100
  return vals
}

function periodLabelOf(period) {
  if (/^\d{4}-ALL$/.test(period)) return `${period.slice(0, 4)}年全年`
  if (/^\d{4}-H1$/.test(period)) return `${period.slice(0, 4)}年上半年`
  return period
}

function envelope(data) {
  return {
    api_version: 'v1',
    schema_version: '1.1',
    release_id: RELEASE_ID,
    statistics_version: 'rads-statistics-v8.3',
    taxonomy_version: TAXONOMY_VERSION,
    generated_at: '2026-12-22T00:00:00Z',
    data,
  }
}

/* ---------- National report v9 fixture (UI test fixture only, local mock server) ---------- */

function makeNationalReport(period) {
  const plabel = periodLabelOf(period)
  const stackLabels = ['东部地区', '中部地区', '西部地区', '东北地区', '综合抽样城市']
  const stackL2 = ['物业服务与物业费', '商品房交易与一般交付', '公交地铁', '医保参保与待遇', '养老保险']
  const stackSeries = stackL2.map((nm, i) => ({
    name: nm,
    values: stackLabels.map((_, r) => sharesFor([28 - i * 3 + r, 22 - i * 2 + (4 - r), 18 + i + r, 16 + (i % 3) * 2, 14 - i])[i]),
  }))
  // Normalize each row across segments so every row sums to ~100.
  for (let r = 0; r < stackLabels.length; r++) {
    const colVals = stackSeries.map((s) => s.values[r])
    const norm = sharesFor(colVals)
    stackSeries.forEach((s, i) => { s.values[r] = norm[i] })
  }

  const barhLabelsFixed = ['物业服务与物业费', '商品房交易与一般交付', '业主自治与共同权益', '城市规划', '公交地铁', '医保参保与待遇', '养老保险', '欠薪与讨薪']

  const lineLabels = ['2019', '2020', '2021', '2022', '2023', '2024', '2025']

  const blocks = [
    {
      type: 'meta',
      items: [
        { label: '统计时段', value: `${plabel}（${period}）` },
        { label: '覆盖城市', value: '289 个地级及以上城市' },
        { label: '统计口径', value: '有效分类留言（topic_ok）' },
        { label: '生成方式', value: '服务端确定性统计与模板渲染' },
      ],
    },
    { type: 'h1', text: `${plabel}全国居民政策诉求研究报告` },
    { type: 'h2', text: '一、居民政策诉求总体分析' },
    {
      type: 'p',
      text: `研究正文段落：本期统计时段为${plabel}（${period}），正文标记 NATIONAL_BODY_MARKER_${period}。从全国有效分类留言结构看，住房及服务、社会保障与社会救助、交通出行等领域保持较高关注，物业服务与物业费、商品房交易与一般交付、公交地铁等事项在居民日常诉求中占据主要位置。`,
    },
    { type: 'h3', text: '（一）全国居民政策诉求主要领域结构' },
    {
      type: 'p',
      text: '研究正文段落：分区域观察显示，各区域在共性议题之外呈现差异化侧重。东部地区住房交易与物业服务议题相对集中，中部地区城市规划建设与更新相关事项占比上升，西部与东北地区在社会保障、公用事业等领域的诉求具有稳定基础。以下图表分别展示构成、排序、趋势、分组对照与热力分布。',
    },
    { type: 'note', text: '口径提示：本报告所有占比指标均以对应分组内有效分类留言为分母；跨期比较受样本覆盖变化影响，解读时结合城市覆盖说明。' },
    {
      type: 'chart',
      chart: {
        id: 'fig1_stacked',
        title: '图1 各区域代表性二级事项诉求构成（堆叠条形图）',
        kind: 'stacked_barh',
        unit: '%',
        labels: stackLabels,
        series: stackSeries,
        note: '每行分段为该区域代表性二级事项组内合并占比，行合计约为100%。',
        extra: {
          items_by_label: {
            [stackLabels[0]]: ['物业服务与物业费', '商品房交易与一般交付', '公交地铁', '医保参保与待遇', '养老保险'],
            [stackLabels[1]]: ['物业服务与物业费', '片区开发与棚改动迁', '公交地铁', '养老保险', '医保参保与待遇'],
            [stackLabels[2]]: ['物业服务与物业费', '供暖与公用事业', '城乡道路通行', '养老保险', '医疗就诊'],
            // stackLabels[3] intentionally omitted to exercise fallback series names
          },
        },
      },
    },
    {
      type: 'chart',
      chart: {
        id: 'fig2_barh',
        title: '图2 高频二级事项占比排序（横向条形图，含一条空值验证“—”）',
        kind: 'barh',
        unit: '%',
        labels: barhLabelsFixed,
        series: [{ name: '占有效分类留言比重', values: [14.25, 11.8, 8.4, 7.1, 6.4, 5.9, 5.2, null] }],
        note: '占比分母为统计期内有效分类留言总数；空值事项不做估算。',
      },
    },
    {
      type: 'chart',
      chart: {
        id: 'fig3_line',
        title: '图3 重点一级领域历年诉求占比变化（折线图）',
        kind: 'line',
        unit: '%',
        labels: lineLabels,
        x_label: '年份',
        series: [
          { name: '住房及服务', values: [22.4, 21.8, 23.1, 24.6, 23.9, 24.2, 23.8] },
          { name: '交通出行', values: [11.2, 9.8, 10.6, 10.1, 11.4, 11.9, 12.1] },
          { name: '社会保障与社会救助', values: [9.4, 10.2, 9.8, 10.5, 10.9, 11.1, null] },
        ],
        note: '折线按各年度已分类留言占比计算，末段缺失年份不绘制终点值。',
      },
    },
    {
      type: 'chart',
      chart: {
        id: 'fig4_gbar',
        title: '图4 四大区域前三个一级领域占比对照（分组柱状图）',
        kind: 'grouped_bar',
        unit: '%',
        labels: ['东部', '中部', '西部', '东北'],
        series: [
          { name: '住房及服务', values: [26.4, 23.1, 21.8, 19.6] },
          { name: '城市规划建设与更新', values: [12.8, 14.6, 13.2, 10.4] },
          { name: '交通出行', values: [12.1, 11.5, 10.8, 11.3] },
        ],
        note: '柱高为该区域组内有效分类留言占比（%）。',
      },
    },
    {
      type: 'chart',
      chart: {
        id: 'fig5_heatmap',
        title: '图5 不同规模城市一级领域结构热力图（含空值单元格）',
        kind: 'heatmap',
        unit: '%',
        labels: ['超大城市', '特大城市', '大城市', '中小城市'],
        series: TAXONOMY_L1.slice(0, 6).map((l1, c) => ({
          name: l1.name,
          l2_id_or_l1_id: l1.id,
          values: [0, 1, 2, 3].map((r) => (r === 2 && c === 3 ? null : Number((18 + c * 1.3 - r * 1.8 + (c * r) % 3).toFixed(2)))),
        })),
        note: '色阶由浅至深对应合并占比由低到高，单元格数值单位 %。',
      },
    },
    { type: 'h2', text: '二、结构特征与统计明细' },
    {
      type: 'table',
      title: '表1 主要一级领域留言量与占比明细',
      columns: [
        { key: 'name', label: '一级领域' },
        { key: 'count', label: '有效分类留言量' },
        { key: 'share', label: '占比（%）' },
        { key: 'delta', label: '较上期变化' },
      ],
      rows: [
        { name: '住房及服务', count: 128340, share: 23.4567, delta: 1.24 },
        { name: '城市规划建设与更新', count: 68210, share: 12.475, delta: null },
        { name: '交通出行', count: 65980, share: 12.066, delta: -0.35 },
        { name: '社会保障与社会救助', count: 61240, share: 11.198, delta: 0.42 },
      ],
      note: '注：留言量为有效分类记录条数；占比单位为%，直接展示服务端百分比数值。',
    },
  ]

  return {
    schema: 'rads-phase9-national-report-v1',
    report_id: `fixture-report-${period}`,
    template_version: 'national-report-v9.0.0',
    period,
    period_label: plabel,
    title: `${plabel}全国居民政策诉求研究报告`,
    release_id: RELEASE_ID,
    taxonomy_version: TAXONOMY_VERSION,
    generated_at: '2026-12-22T00:00:00Z',
    factpack_sha256: 'a94f2c81d03b77e6c419b85a60d2f3e8b1749c2d5e6f708192a3b4c5d6e7f8091',
    city_master_version: 'city-master-local-1',
    han_char_count: 4321,
    non_space_char_count: 5980,
    paid_api_used: false,
    blocks,
    available_periods: ['2025-ALL', '2024-ALL', '2025-H1'],
    downloads: {
      markdown: `/api/v1/reports/national-v9/export?period=${encodeURIComponent(period)}&format=markdown`,
      html: `/api/v1/reports/national-v9/export?period=${encodeURIComponent(period)}&format=html`,
      pdf: `/api/v1/reports/national-v9/export?period=${encodeURIComponent(period)}&format=pdf`,
      xlsx: `/api/v1/reports/national-v9/export?period=${encodeURIComponent(period)}&format=xlsx`,
      docx: `/api/v1/reports/national-v9/export?period=${encodeURIComponent(period)}&format=docx`,
      factpack: `/api/v1/reports/national-v9/export?period=${encodeURIComponent(period)}&format=json`,
    },
  }
}

/* ---------- City profile fixtures ---------- */

const OV_DIM_DEFS = [
  {
    key: 'city_size', label: '城市规模', definition: '按城区常住人口规模将城市划分为超大、特大、大、中小城市组。',
    formula: '城区常住人口（万人）对照规模分级切点分组', classification_text: '超大城市 ≥1000 万人；特大城市 500–1000 万人；大城市 100–500 万人；中小城市 <100 万人。',
    classification_text_detail: '优先采用统计年鉴城区常住人口口径，缺失时使用全市常住人口口径并标注口径列。',
    coverage_cities: 286, missing_cities: 3, year_note: '规模指标以 2023—2024 年统计资料为主，个别城市采用最近可得年份。',
    groups: [{ group: '超大城市', cities: 17 }, { group: '特大城市', cities: 56 }, { group: '大城市', cities: 158 }, { group: '中小城市', cities: 55 }],
  },
  {
    key: 'economic', label: '经济发展水平', definition: '以人均地区生产总值（人均GDP）衡量城市经济发展水平。',
    formula: '地区生产总值 ÷ 年平均常住人口（元/人）', classification_text: '按全体样本城市四分位数划分为高收入水平组、中高收入组、中等收入组、偏低收入组。',
    classification_text_detail: '同年 GDP 与常住人口计算值标注「同期计算」，统计公报直接公布值标注「官方公布」。',
    coverage_cities: 289, missing_cities: 0, year_note: '优先采用 2024 年人均 GDP，部分城市采用 2025 年公报值。',
    groups: [{ group: '高收入水平组', cities: 42 }, { group: '中高收入组', cities: 96 }, { group: '中等收入组', cities: 110 }, { group: '偏低收入组', cities: 41 }],
  },
  {
    key: 'income', label: '居民富裕程度', definition: '以城镇居民人均可支配收入衡量城市居民富裕程度。',
    formula: '城镇居民人均可支配收入（元/年）按样本分布分组', classification_text: '按人均可支配收入水平划分为收入水平一组至四组。',
    classification_text_detail: '仅采用城镇居民口径，不与全体居民人均可支配收入混用。',
    coverage_cities: 285, missing_cities: 4, year_note: '主要采用 2024 年城镇居民人均可支配收入公报值。',
    groups: [{ group: '收入水平一组', cities: 60 }, { group: '收入水平二组', cities: 80 }, { group: '收入水平三组', cities: 90 }, { group: '收入水平四组', cities: 55 }],
  },
  {
    key: 'industry', label: '产业结构', definition: '按三次产业增加值占地区生产总值比重划分产业结构类型，并独立标注 2013 名单资源型城市属性。',
    formula: '第二产业占比与第三产业占比对照结构切点分组', classification_text: '第三产业占比明显占优为服务业主导型，第二产业占比占优为工业主导型，其余为均衡混合型。',
    classification_text_detail: '资源型属性依据 2013 年全国资源型城市名单独立标识，不与产业结构分组混同。',
    coverage_cities: 281, missing_cities: 8, year_note: '三次产业占比取最近公布年份（2024 或 2025 年）。',
    groups: [{ group: '工业主导型', cities: 118 }, { group: '服务业主导型', cities: 96 }, { group: '均衡混合型', cities: 67 }],
  },
  {
    key: 'population', label: '人口结构', definition: '以常住人口与户籍人口差额构造集聚代理指标 M，刻画人口集聚或净流出方向。',
    formula: 'M =（常住人口 − 户籍人口）相关归一化百分比', classification_text: '按 M 正负与分布区间划分为人口集聚流入型、人口相对平衡型、人口净流出型。',
    classification_text_detail: '表中 M 已为百分比数值，直接展示百分号；常住人口与户籍人口配对年份必须一致。',
    coverage_cities: 279, missing_cities: 10, year_note: '常住与户籍人口配对采用同一年度，配对年份见各城市行。',
    groups: [{ group: '人口集聚流入型', cities: 112 }, { group: '人口相对平衡型', cities: 104 }, { group: '人口净流出型', cities: 63 }],
  },
  {
    key: 'region', label: '区域位置', definition: '按国家统计局四大区域划分标准将城市划入东部、中部、西部、东北。',
    formula: '省级行政区映射国家统计局四大区域代码', classification_text: '东部（10 省区市）、中部（6 省）、西部（12 省区市）、东北（3 省）。',
    classification_text_detail: '国家统计局四大区域划分口径固定，不随年份变动。',
    coverage_cities: 289, missing_cities: 0, year_note: '区域划分为静态标准口径。',
    groups: [{ group: '东部', cities: 99 }, { group: '中部', cities: 101 }, { group: '西部', cities: 62 }, { group: '东北', cities: 27 }],
  },
]

const TOP5_L1 = TAXONOMY_L1.slice(0, 5)
const TOP5_L2 = ALL_L2.slice(0, 5)

function buildStructureDimension(def, di) {
  const l1slice = TAXONOMY_L1.slice(0, 10)
  const groups = def.groups.map((g, gi) => {
    const weights = l1slice.map((_, i) => 10 + ((i * 7 + gi * 5 + di * 3) % 19) + (i === gi % 10 ? 12 : 0))
    const pooled = sharesFor(weights)
    const eq = sharesFor(weights.map((w) => w * 0.7 + 5))
    const shareGroup = sharesFor(def.groups.map(() => 100))[gi]
    const l2Base = (gi * 2 + di) % (ALL_L2.length - 6)
    return {
      group: g.group,
      cities: g.cities,
      topic_ok_rows: 42000 + gi * 13500 + di * 2300,
      share_of_all_classified_pct: shareGroup,
      l1_shares_pooled_pct: pooled,
      l1_shares_city_equal_pct: eq,
      top_l2: ALL_L2.slice(l2Base, l2Base + 5).map((t, k) => ({
        l2_id: t.id,
        l2_name: t.name,
        count: 6200 - k * 780 + gi * 120,
        share_in_group_pct: Number((15.4 - k * 2.35 + gi * 0.6).toFixed(2)),
      })),
    }
  })
  // Normalize group share across groups to sum to 100.
  const rawShares = groups.map((g) => g.share_of_all_classified_pct)
  const normShares = sharesFor(rawShares)
  groups.forEach((g, i) => { g.share_of_all_classified_pct = normShares[i] })

  return {
    key: def.key,
    label: def.label,
    definition: def.definition,
    formula: def.formula,
    classification_text: def.classification_text,
    cutpoints: def.key === 'city_size' ? { '超大城市下限（万人）': 1000, '特大城市下限（万人）': 500, '大城市下限（万人）': 100 } : '样本分位数切点（25% / 50% / 75%）',
    sample_cities: def.coverage_cities,
    missing_cities: def.missing_cities,
    missing_share_of_cities_pct: Number(((def.missing_cities / 289) * 100).toFixed(2)),
    year_distribution: { '2023': 58 + di * 3, '2024': 104, '2025': Math.max(20, def.coverage_cities - 162 - di * 3) },
    l1_ids: l1slice.map((x) => x.id),
    l1_names: l1slice.map((x) => x.name),
    groups,
  }
}

function makeResourceSide(topBase) {
  return {
    top_l1: TOP5_L1.map((l1, i) => ({ l1_id: l1.id, l1_name: l1.name, count: 32000 - i * 3800 + topBase, share_pct: Number((22.4 - i * 2.6 + topBase * 0.001).toFixed(2)) })),
    focus_l2: TOP5_L2.map((t, i) => ({ l2_id: t.id, l2_name: t.name, count: 8600 - i * 1100, share_in_group_pct: Number((12.8 - i * 1.4).toFixed(2)) })),
  }
}

function makeOverviewFixture() {
  return {
    master_version: 'city-master-v9.0-ui-fixture',
    rules_version: 'city-profile-rules-v9.0.1',
    total_cities: 289,
    dimensions: OV_DIM_DEFS.map((d) => ({
      key: d.key,
      label: d.label,
      definition: d.definition,
      formula: d.formula,
      classification_text: d.classification_text,
      classification_text_detail: d.classification_text_detail,
      coverage_cities: d.coverage_cities,
      missing_cities: d.missing_cities,
      coverage_pct: Number(((d.coverage_cities / 289) * 100).toFixed(2)),
      year_note: d.year_note,
      groups: d.groups.map((g) => ({ group: g.group, cities: g.cities })),
    })),
    source_note: '城市属性来自公开统计年鉴、统计公报与名单资料整理，按城市底表版本统一管理。',
    proxy_and_scope_notes: [
      '人均GDP优先使用公报直接公布值；缺失公布值时按同年地区生产总值与常住人口同期计算并标注口径。',
      '人口结构代理 M 为常住与户籍人口关系的百分比指标，非人口流动直接统计量，解读时需结合配对年份。',
    ],
    rule_alternatives_summary: { size_caliber: '城区常住优先，全市常住备选' },
  }
}

function makeStructureFixture() {
  const r1 = makeResourceSide(1200)
  const r2 = makeResourceSide(0)
  r2.top_l1 = [TAXONOMY_L1[1], TAXONOMY_L1[0], TAXONOMY_L1[2], TAXONOMY_L1[5], TAXONOMY_L1[3]].map((l1, i) => ({
    l1_id: l1.id, l1_name: l1.name, count: 51000 - i * 4200, share_pct: Number((19.8 - i * 2.1).toFixed(2)),
  }))
  return {
    period: '2025-ALL',
    denominator_rule: '各分组内有效分类留言（topic_ok_rows）合计作为该组占比分母',
    weighting_note: '合并占比按组内留言条数汇总加权；城市等权占比仅作参考，不代表人口加权结果。',
    dimensions: OV_DIM_DEFS.map((d, i) => buildStructureDimension(d, i)),
    resource_comparison: {
      resource_group: { label: '资源型城市（2013名单）', cities: 126, ...r1 },
      non_resource_group: { label: '未列入2013资源型城市名单', cities: 163, ...r2 },
    },
    l1_overall_top10: TAXONOMY_L1.slice(0, 10).map((l1, i) => ({
      l1_id: l1.id, l1_name: l1.name, count: 128340 - i * 9200, share_pct: Number((23.46 - i * 1.68).toFixed(2)),
    })),
  }
}

function makeCityBase(over) {
  return {
    reporting_city_id: over.reporting_city_id,
    city_name: over.city_name,
    province: over.province,
    region_official: over.region_official,
    city_size_pop_wan: null,
    city_size_caliber: '城区常住人口口径',
    city_size_group_4: null,
    gdp_per_capita_yuan: null,
    gdp_per_capita_year: null,
    gdp_per_capita_basis: null,
    economic_group: null,
    urban_income_yuan: null,
    urban_income_year: null,
    income_group: null,
    first_industry_value_yi: null,
    second_industry_value_yi: null,
    third_industry_value_yi: null,
    industry_value_year: 2024,
    first_industry_share: null,
    second_industry_share: null,
    third_industry_share: null,
    industry_share_year: 2024,
    industry_share_basis: '统计公报',
    industry_structure_group: null,
    permanent_pop_wan: null,
    permanent_pop_year: 2024,
    registered_pop_wan: null,
    registered_pop_year: 2024,
    population_m_pct: null,
    pop_struct_perm_wan: null,
    pop_struct_reg_wan: null,
    pop_struct_year: null,
    population_structure_group: null,
    resource_city_2013: 'NOT_IN_2013_LIST',
    resource_city_label: '否（未列入2013名单）',
    resource_city_type_2013: null,
    missing_dimensions: [],
    ...over,
  }
}

const CITY_FIXTURES = [
  makeCityBase({
    reporting_city_id: '370200', city_name: '青岛市', province: '山东省', region_official: '东部',
    city_size_pop_wan: 1034.2, city_size_group_4: '特大城市',
    gdp_per_capita_yuan: 161200, gdp_per_capita_year: 2024, gdp_per_capita_basis: 'derived_same_year_official', economic_group: '高收入水平组',
    urban_income_yuan: 68800, urban_income_year: 2024, income_group: '收入水平一组',
    second_industry_share: 33.5, third_industry_share: 63.6, industry_structure_group: '服务业主导型',
    permanent_pop_wan: 1052.3, registered_pop_wan: 950.1, population_m_pct: 19.42, pop_struct_year: 2024, population_structure_group: '人口集聚流入型',
  }),
  makeCityBase({
    reporting_city_id: '110100', city_name: '北京市', province: '北京市', region_official: '东部',
    city_size_pop_wan: 1778.6, city_size_group_4: '超大城市',
    gdp_per_capita_yuan: 200278, gdp_per_capita_year: 2024, gdp_per_capita_basis: 'official_published', economic_group: '高收入水平组',
    urban_income_yuan: 88650, urban_income_year: 2024, income_group: '收入水平一组',
    second_industry_share: 15.8, third_industry_share: 83.7, industry_structure_group: '服务业主导型',
    permanent_pop_wan: 2185.8, registered_pop_wan: 1421.3, population_m_pct: 8.64, pop_struct_year: 2024, population_structure_group: '人口集聚流入型',
  }),
  makeCityBase({
    reporting_city_id: '440300', city_name: '深圳市', province: '广东省', region_official: '东部',
    city_size_pop_wan: 1768.2, city_size_group_4: '超大城市',
    gdp_per_capita_yuan: 195230, gdp_per_capita_year: 2024, gdp_per_capita_basis: 'derived_same_year_official', economic_group: '高收入水平组',
    urban_income_yuan: 81100, urban_income_year: 2024, income_group: '收入水平一组',
    second_industry_share: 35.1, third_industry_share: 64.6, industry_structure_group: '工业主导型',
    permanent_pop_wan: 1779.0, registered_pop_wan: 606.2, population_m_pct: 25.81, pop_struct_year: 2024, population_structure_group: '人口集聚流入型',
  }),
  makeCityBase({
    reporting_city_id: '310100', city_name: '上海市', province: '上海市', region_official: '东部',
    city_size_pop_wan: 2475.9, city_size_group_4: '超大城市',
    gdp_per_capita_yuan: 189600, gdp_per_capita_year: 2024, gdp_per_capita_basis: 'official_published', economic_group: '高收入水平组',
    urban_income_yuan: 91600, urban_income_year: 2024, income_group: '收入水平一组',
    second_industry_share: 24.2, third_industry_share: 75.5, industry_structure_group: '服务业主导型',
    permanent_pop_wan: 2487.5, registered_pop_wan: 1518.0, population_m_pct: 6.35, pop_struct_year: 2024, population_structure_group: '人口相对平衡型',
  }),
  makeCityBase({
    reporting_city_id: '510100', city_name: '成都市', province: '四川省', region_official: '西部',
    city_size_pop_wan: 1320.5, city_size_group_4: '特大城市',
    gdp_per_capita_yuan: 109800, gdp_per_capita_year: 2024, gdp_per_capita_basis: 'derived_same_year_official', economic_group: '中高收入组',
    urban_income_yuan: 57400, urban_income_year: 2024, income_group: '收入水平二组',
    second_industry_share: 28.4, third_industry_share: 68.5, industry_structure_group: '服务业主导型',
    permanent_pop_wan: 2140.3, registered_pop_wan: 1620.0, population_m_pct: 14.62, pop_struct_year: 2024, population_structure_group: '人口集聚流入型',
  }),
  makeCityBase({
    reporting_city_id: '420100', city_name: '武汉市', province: '湖北省', region_official: '中部',
    city_size_pop_wan: 1094.0, city_size_group_4: '特大城市',
    gdp_per_capita_yuan: 138900, gdp_per_capita_year: 2024, gdp_per_capita_basis: 'official_published', economic_group: '高收入水平组',
    urban_income_yuan: 64200, urban_income_year: 2024, income_group: '收入水平二组',
    second_industry_share: 35.8, third_industry_share: 62.1, industry_structure_group: '均衡混合型',
    permanent_pop_wan: 1380.9, registered_pop_wan: 960.4, population_m_pct: 11.28, pop_struct_year: 2024, population_structure_group: '人口集聚流入型',
  }),
  makeCityBase({
    reporting_city_id: '410300', city_name: '洛阳市', province: '河南省', region_official: '中部',
    city_size_pop_wan: 265.4, city_size_group_4: '大城市',
    gdp_per_capita_yuan: 82000, gdp_per_capita_year: 2024, gdp_per_capita_basis: 'derived_same_year_official', economic_group: '中等收入组',
    urban_income_yuan: 46800, urban_income_year: 2024, income_group: '收入水平三组',
    second_industry_share: 44.2, third_industry_share: 50.8, industry_structure_group: '工业主导型',
    population_m_pct: -9.8, pop_struct_year: 2024, population_structure_group: '人口净流出型',
    resource_city_2013: 'YES', resource_city_label: '是', resource_city_type_2013: '成熟型',
  }),
  makeCityBase({
    reporting_city_id: '140600', city_name: '朔州市', province: '山西省', region_official: '中部',
    city_size_pop_wan: 90.5, city_size_group_4: '中小城市',
    gdp_per_capita_yuan: null, gdp_per_capita_year: null, gdp_per_capita_basis: null, economic_group: null,
    urban_income_yuan: null, urban_income_year: null, income_group: null,
    second_industry_share: null, third_industry_share: null, industry_structure_group: '工业主导型',
    population_m_pct: -15.2, pop_struct_year: 2023, population_structure_group: '人口净流出型',
    resource_city_2013: 'YES', resource_city_label: '是', resource_city_type_2013: '成长型',
    missing_dimensions: ['economic', 'income'],
  }),
  makeCityBase({
    reporting_city_id: '210800', city_name: '营口市', province: '辽宁省', region_official: '东北',
    city_size_pop_wan: 228.0, city_size_group_4: null,
    gdp_per_capita_yuan: 96000, gdp_per_capita_year: 2024, gdp_per_capita_basis: 'official_published', economic_group: '中高收入组',
    urban_income_yuan: 43200, urban_income_year: 2024, income_group: '收入水平三组',
    second_industry_share: 38.6, third_industry_share: 53.4, industry_structure_group: '均衡混合型',
    population_m_pct: -4.5, pop_struct_year: 2024, population_structure_group: '人口净流出型',
    resource_city_2013: 'YES', resource_city_label: '是', resource_city_type_2013: '衰退型',
    missing_dimensions: ['city_size'],
  }),
  makeCityBase({
    reporting_city_id: '230100', city_name: '哈尔滨市', province: '黑龙江省', region_official: '东北',
    city_size_pop_wan: 551.3, city_size_group_4: '特大城市',
    gdp_per_capita_yuan: 65000, gdp_per_capita_year: 2024, gdp_per_capita_basis: 'derived_same_year_official', economic_group: '中等收入组',
    urban_income_yuan: 51500, urban_income_year: 2024, income_group: '收入水平二组',
    second_industry_share: 23.4, third_industry_share: 70.2, industry_structure_group: '服务业主导型',
    population_m_pct: null, pop_struct_year: null, population_structure_group: null,
    missing_dimensions: ['population'],
  }),
]

const META_CITY_ROWS = CITY_FIXTURES.map((c, i) => ({
  reporting_city_id: c.reporting_city_id,
  reporting_city_name: c.city_name,
  reporting_province: c.province,
  reporting_region: c.region_official,
  messages: 18000 - i * 900,
  topic_ok_rows: 17500 - i * 880,
  ctype_ok_rows: 16800 - i * 840,
  valid_reply_interval_rows: 12000 - i * 500,
  reply_date_present_rows: 13000 - i * 520,
  valid_post_date_rows: 17900 - i * 890,
  distinct_quarters: 36,
}))

const BRIEF_FIXTURE = {
  release: RELEASE_ID,
  start: 2025,
  end: 2025,
  scope: ['青岛市'],
  topics: [],
  messages: 12000,
  classified: 11500,
  matched: 11500,
  cities: 1,
  half_year: false,
  l1: TOP5_L1.map((l, i) => ({ id: l.id, name: l.name, count: 3100 - i * 400, pct: Number((26 - i * 2.5).toFixed(2)) })),
  l2: ALL_L2.slice(0, 8).map((t, i) => ({ id: t.id, name: t.name, count: 1400 - i * 110, pct: Number((12.2 - i * 0.9).toFixed(2)), details: [] })),
  annual: [
    { year: '2024', messages: 11000, quarters: 4, cities: 1, matched: 10600, leading: [] },
    { year: '2025', messages: 12000, quarters: 4, cities: 1, matched: 11500, leading: [] },
  ],
  definition: '统计口径为青岛市 2025 年全年有效分类留言（本地 UI 验证夹具）。',
  groups: {},
  attributes: { 城市规模: '特大城市', 区域位置: '东部' },
  history: [
    { year: '2024', messages: 11000, quarters: 4, cities: 1, matched: 10600, leading: [] },
    { year: '2025', messages: 12000, quarters: 4, cities: 1, matched: 11500, leading: [] },
  ],
  periods: ['2025-Q1', '2025-Q2', '2025-Q3', '2025-Q4'],
  days: 365,
  reply_dates: 10800,
  reference: { 商品房交易与一般交付: 11.4, 物业服务与物业费: 10.8, 业主自治与共同权益: 6.2 },
  summary: '青岛市 2025 年全年诉求以住房及服务与城市运行议题为主，整体结构保持稳定（本地路由验证数据）。',
}

/* ---------- Local HTTP server: static SPA + API fixtures ---------- */

const state = {
  reportRequests: [],
  modelPostCalls: 0,
  searchBodies: [],
  unmockedApi: [],
}

function sendJson(res, status, body, extraHeaders = {}) {
  const text = JSON.stringify(body)
  const buf = Buffer.from(text, 'utf8')
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': buf.length,
    'Cache-Control': 'no-store',
    ...extraHeaders,
  })
  res.end(buf)
}

function readBody(req) {
  return new Promise((resolve) => {
    const chunks = []
    req.on('data', (c) => chunks.push(c))
    req.on('end', () => {
      const raw = Buffer.concat(chunks).toString('utf8')
      try { resolve(raw ? JSON.parse(raw) : {}) } catch { resolve({}) }
    })
    req.on('error', () => resolve({}))
  })
}

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.mjs': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon',
  '.woff': 'font/woff',
  '.woff2': 'font/woff2',
  '.txt': 'text/plain; charset=utf-8',
}

async function handleApi(req, res, url) {
  const method = req.method || 'GET'
  const p = url.pathname

  if (method === 'POST' && p === '/api/v1/research/report') {
    state.modelPostCalls += 1
    sendJson(res, 200, envelope({ text: '一、测试\n正文', facts: BRIEF_FIXTURE }))
    return
  }

  if (method === 'GET' && p === '/api/v1/data/versions') {
    sendJson(res, 200, envelope({
      api_version: 'v1', release_id: RELEASE_ID, statistics_version: 'rads-statistics-v8.3',
      taxonomy_version: TAXONOMY_VERSION, template_version: 'brief-v8.3', data_updated_at: '2026-12-20 12:00 UTC',
      data_status: 'RELEASED',
    }))
    return
  }
  if (method === 'GET' && p === '/api/v1/dictionaries/topics') {
    sendJson(res, 200, envelope({
      l1: TAXONOMY_L1.map((l, i) => ({ id: l.id, name: l.name, messages: 120000 - i * 4000 })),
      l2: ALL_L2.map((t, i) => ({ id: t.id, name: t.name, l1_id: t.l1_id, messages: 20000 - i * 200 })),
    }))
    return
  }
  const dictMatch = /^\/api\/v1\/dictionaries\/(quarters|years|regions|provinces)$/.exec(p)
  if (method === 'GET' && dictMatch) {
    const kind = dictMatch[1]
    const map = {
      quarters: ['2025-Q1', '2025-Q2', '2025-Q3', '2025-Q4'],
      years: ['2020', '2021', '2022', '2023', '2024', '2025'],
      regions: ['东部', '中部', '西部', '东北'],
      provinces: ['北京市', '山东省', '广东省', '四川省', '湖北省', '河南省', '山西省', '辽宁省', '黑龙江省', '上海市'],
    }
    sendJson(res, 200, envelope({ kind, values: map[kind] }))
    return
  }
  if (method === 'GET' && p === '/api/v1/statistics/cities') {
    sendJson(res, 200, envelope(META_CITY_ROWS))
    return
  }
  if (method === 'GET' && p === '/api/v1/attributes/overview') {
    sendJson(res, 200, envelope({ schema: 'attributes-overview-local', generated_at: '2026-12-22T00:00:00Z', dimensions: {} }))
    return
  }

  if (method === 'GET' && p === '/api/v1/search/coverage') {
    sendJson(res, 200, envelope({
      status: 'READY', search_documents: 286400, documents_with_tsv: 286400,
      research_eligible_rows: 295000, statistical_eligible_rows: 292000,
      coverage_of_eligible: 0.9708, coverage_of_statistical: 0.9808,
    }))
    return
  }
  if (method === 'POST' && p === '/api/v1/search/query') {
    const body = await readBody(req)
    state.searchBodies.push(body)
    const limit = Number(body.limit) || 20
    const offset = Number(body.offset) || 0
    const total = 55
    const count = Math.max(0, Math.min(limit, total - offset))
    const results = Array.from({ length: count }, (_, i) => ({
      record_key: `fixture-${offset + i}`,
      reporting_city_id: CITY_FIXTURES[i % CITY_FIXTURES.length].reporting_city_id,
      quarter_effective: '2025-Q1',
      v3_topic_l1_id: 'L01',
      v3_topic_l2_id: 'T002',
      predicted_ctype: '投诉建议',
      snippet: `物业收费与小区公共收益检索摘要片段（偏移 ${offset + i}）`,
      rank: offset + i + 1,
    }))
    sendJson(res, 200, envelope({
      mode: body.mode || 'fulltext',
      keyword: body.keyword ?? null,
      filters: body.filters || {},
      results,
      total,
    }))
    return
  }

  if (method === 'GET' && p === '/api/v1/reports/national-v9') {
    const period = url.searchParams.get('period') || '2025-ALL'
    state.reportRequests.push(period)
    sendJson(res, 200, envelope(makeNationalReport(period)))
    return
  }
  if (method === 'GET' && p === '/api/v1/reports/national-v9/export') {
    const period = url.searchParams.get('period') || '2025-ALL'
    const format = url.searchParams.get('format') || 'markdown'
    const spec = {
      markdown: { ext: 'md', ct: 'text/markdown; charset=utf-8' },
      html: { ext: 'html', ct: 'text/html; charset=utf-8' },
      pdf: { ext: 'pdf', ct: 'application/pdf' },
      xlsx: { ext: 'xlsx', ct: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet' },
      docx: { ext: 'docx', ct: 'application/vnd.openxmlformats-officedocument.wordprocessingml.document' },
      json: { ext: 'json', ct: 'application/json; charset=utf-8' },
      factpack: { ext: 'json', ct: 'application/json; charset=utf-8' },
    }[format] || { ext: 'txt', ct: 'text/plain; charset=utf-8' }

    let payload
    if (format === 'pdf') {
      payload = Buffer.from('%PDF-1.4\n1 0 obj << /Type /Catalog >> endobj\ntrailer << /Root 1 0 R >>\n%%EOF\n', 'utf8')
    } else if (format === 'json' || format === 'factpack') {
      payload = Buffer.from(JSON.stringify({ period, fixture_export: true }, null, 2), 'utf8')
    } else if (format === 'html') {
      payload = Buffer.from(`<!doctype html><meta charset="utf-8"><title>全国总报告 ${period}</title><h1>${periodLabelOf(period)}全国总报告</h1>`, 'utf8')
    } else {
      payload = Buffer.from(`# 全国居民政策诉求研究报告（${periodLabelOf(period)} ${period}）\n\n服务端导出测试正文。\n`, 'utf8')
    }
    const asciiName = `national-v9-${period}.${spec.ext}`
    const utf8Name = encodeURIComponent(`全国总报告-${period}.${spec.ext}`)
    res.writeHead(200, {
      'Content-Type': spec.ct,
      'Content-Length': payload.length,
      'Content-Disposition': `attachment; filename="${asciiName}"; filename*=UTF-8''${utf8Name}`,
      'Cache-Control': 'no-store',
    })
    res.end(payload)
    return
  }

  if (method === 'GET' && p === '/api/v1/city-profile/overview') {
    sendJson(res, 200, envelope(makeOverviewFixture()))
    return
  }
  if (method === 'GET' && p === '/api/v1/city-profile/structure') {
    sendJson(res, 200, envelope(makeStructureFixture()))
    return
  }
  if (method === 'GET' && p === '/api/v1/city-profile/cities') {
    const dim = url.searchParams.get('dimension') || ''
    const grp = url.searchParams.get('group') || ''
    const reg = url.searchParams.get('region') || ''
    const q = (url.searchParams.get('q') || '').toLowerCase()
    const limit = Number(url.searchParams.get('limit') || 500)
    const fieldMap = {
      city_size: 'city_size_group_4', economic: 'economic_group', income: 'income_group',
      industry: 'industry_structure_group', population: 'population_structure_group', region: 'region_official',
    }
    const items = CITY_FIXTURES.filter((c) => {
      if (reg && !c.region_official.startsWith(reg)) return false
      if (q && !c.city_name.toLowerCase().includes(q)) return false
      if (grp && dim && c[fieldMap[dim]] !== grp) return false
      return true
    }).slice(0, limit)
    sendJson(res, 200, envelope({ total: items.length, total_unfiltered: 289, items }))
    return
  }

  const cqMatch = /^\/api\/v1\/statistics\/city\/([^/]+)\/quarters$/.exec(p)
  if (method === 'GET' && cqMatch) {
    const cid = decodeURIComponent(cqMatch[1])
    sendJson(res, 200, envelope([
      { reporting_city_id: cid, quarter: '2025-ALL', messages: 12000, level: 'COMPLETE' },
      { reporting_city_id: cid, quarter: '2025-Q4', messages: 3200, level: 'COMPLETE' },
      { reporting_city_id: cid, quarter: '2025-Q1', messages: 2900, level: 'COMPLETE' },
      { reporting_city_id: cid, quarter: '2024-ALL', messages: 11000, level: 'COMPLETE' },
    ]))
    return
  }
  const briefMatch = /^\/api\/v1\/research\/city\/([^/]+)\/([^/]+)$/.exec(p)
  if (method === 'GET' && briefMatch) {
    if (url.searchParams.get('voices') === 'true') {
      sendJson(res, 200, envelope([]))
      return
    }
    sendJson(res, 200, envelope({ ...BRIEF_FIXTURE, scope: ['青岛市'] }))
    return
  }

  state.unmockedApi.push(`${method} ${p}${url.search}`)
  sendJson(res, 404, { api_version: 'v1', schema_version: '1.1', release_id: RELEASE_ID, generated_at: new Date().toISOString(), error: { status: 404, detail: `local mock not configured: ${method} ${p}` } })
}

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url || '/', 'http://127.0.0.1')
    const p = decodeURIComponent(url.pathname)
    if (p.startsWith('/api/')) {
      await handleApi(req, res, url)
      return
    }
    if (req.method !== 'GET' && req.method !== 'HEAD') {
      res.writeHead(405); res.end(); return
    }
    const rel = p === '/' ? 'index.html' : p.replace(/^\/+/, '')
    const full = path.resolve(distDir, rel)
    if (full.startsWith(distDir + path.sep) || full === path.join(distDir, 'index.html')) {
      if (fs.existsSync(full) && fs.statSync(full).isFile()) {
        const ext = path.extname(full).toLowerCase()
        const buf = fs.readFileSync(full)
        res.writeHead(200, { 'Content-Type': MIME[ext] || 'application/octet-stream', 'Content-Length': buf.length })
        res.end(req.method === 'HEAD' ? undefined : buf)
        return
      }
    }
    if (!path.extname(p) || (req.headers.accept || '').includes('text/html')) {
      const html = fs.readFileSync(path.join(distDir, 'index.html'))
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Content-Length': html.length })
      res.end(req.method === 'HEAD' ? undefined : html)
      return
    }
    res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' })
    res.end('Not found')
  } catch (err) {
    console.error('[mock-server 500]', req.method, req.url, err && err.stack ? err.stack : err)
    sendJson(res, 500, { error: { detail: String(err?.message || err) } })
  }
})

/* ---------- Playwright QA driver ---------- */

const FORBIDDEN = [
  '研究候选系统', '技术标识', 'Phase 8', 'v3_r17', 'SAME_SOURCE', '甲方尚未批准', '未达甲方', '模拟数据', '模拟研究样稿',
]

const checks = []
const pageErrorsAll = []
let benignIgnored = []
const consoleErrors = []
const failedRequests = []

function check(id, name, passed, detail) {
  checks.push({ id, name, passed: !!passed, detail: detail === undefined ? '' : typeof detail === 'string' ? detail : JSON.stringify(detail) })
  console.log(`${passed ? 'PASS' : 'FAIL'}  ${id}  ${name}${passed ? '' : `  -> ${typeof detail === 'string' ? detail : JSON.stringify(detail)}`}`)
}

async function step(id, name, fn) {
  try {
    const r = await fn()
    if (r === undefined) check(id, name, true, 'ok')
    else if (r === false) check(id, name, false, 'returned false')
    else check(id, name, true, r)
  } catch (e) {
    check(id, name, false, (e && e.message ? e.message : String(e)).slice(0, 500))
  }
}

function expect(cond, msg, extra) {
  if (!cond) throw new Error(msg + (extra !== undefined ? ` | ${typeof extra === 'string' ? extra : JSON.stringify(extra)}` : ''))
}

function arraysEqual(a, b) {
  return Array.isArray(a) && Array.isArray(b) && a.length === b.length && a.every((x, i) => x === b[i])
}

async function checkHeatmapLabels(page) {
  return page.evaluate(() => {
    const root = document.querySelector('[data-chart-kind="heatmap"]')
    if (!root) return { ok: false, reason: 'no heatmap root' }
    const svg = root.querySelector('svg')
    const cells = Array.from(svg.querySelectorAll('rect[data-cell="1"]')).map((r) => r.getBoundingClientRect())
    const labelGroup = svg.querySelector('g.heat-col-labels')
    if (!labelGroup) return { ok: false, reason: 'no column label group' }
    const labels = Array.from(labelGroup.querySelectorAll('text')).map((t) => {
      const b = t.getBoundingClientRect()
      return { text: t.textContent.trim(), left: b.left, right: b.right, top: b.top, bottom: b.bottom }
    })
    const svgTop = svg.getBoundingClientRect().top
    let minTop = Infinity
    const overlapsCells = []
    const overlapsLabels = []
    for (let i = 0; i < labels.length; i++) {
      const L = labels[i]
      minTop = Math.min(minTop, L.top)
      for (let j = 0; j < cells.length; j++) {
        const C = cells[j]
        if (L.bottom > C.top + 2 && L.top < C.bottom - 2 && L.right > C.left + 2 && L.left < C.right - 2) {
          overlapsCells.push(L.text)
          break
        }
      }
      for (let k = i + 1; k < labels.length; k++) {
        const M = labels[k]
        const ix = Math.min(L.right, M.right) - Math.max(L.left, M.left)
        const iy = Math.min(L.bottom, M.bottom) - Math.max(L.top, M.top)
        if (ix > 3 && iy > 3) overlapsLabels.push(`${L.text} x ${M.text}`)
      }
    }
    return {
      ok: labels.length > 0 && minTop >= svgTop && overlapsCells.length === 0 && overlapsLabels.length === 0,
      minLabelClearanceFromSvgTop: Math.round((minTop - svgTop) * 10) / 10,
      overlapsCells,
      overlapsLabels,
      labelCount: labels.length,
    }
  })
}

async function run() {
  await new Promise((resolve, reject) => {
    server.once('error', reject)
    server.listen(0, '127.0.0.1', () => resolve())
  })
  const port = server.address().port
  const base = `http://127.0.0.1:${port}`
  console.log(`Local mock server listening at ${base} (dist=${distDir})`)

  const browser = await chromium.launch({
    executablePath: CHROME_EXE,
    headless: true,
    windowsHide: true,
    args: ['--no-sandbox', '--disable-dev-shm-usage'],
  })

  try {
    const context = await browser.newContext({
      viewport: { width: 1440, height: 1000 },
      acceptDownloads: true,
      locale: 'zh-CN',
    })
    const page = await context.newPage()
    page.on('pageerror', (e) => pageErrorsAll.push(String(e?.message || e)))
    page.on('console', (m) => {
      if (m.type() === 'error') consoleErrors.push(m.text().slice(0, 300))
    })
    page.on('requestfailed', (req) => {
      const f = req.failure()
      // Aborted requests from our own AbortController on route change / period change are expected.
      if (f && !String(f.errorText).includes('ERR_ABORTED')) {
        failedRequests.push(`${req.method()} ${req.url()} -> ${f.errorText}`)
      }
    })

    // ================= /search =================
    await step('S01', '/search 默认标准总报告挂载后自动加载（无点击），正文 10s 内出现', async () => {
      await page.goto(`${base}/search`, { waitUntil: 'domcontentloaded' })
      await page.waitForFunction(() => document.body.innerText.includes('NATIONAL_BODY_MARKER_2025-ALL'), null, { timeout: 10000 })
      const text = await page.evaluate(() => document.body.innerText)
      expect(text.includes('正文'), 'body text missing 正文')
      expect(text.includes('总报告'), 'body text missing 总报告')
      expect(state.reportRequests.length >= 1, 'no GET /reports/national-v9 received')
      return `reportRequests=${JSON.stringify(state.reportRequests)}`
    })

    await step('S02', '/search 页面 h1 总报告可见，报告标题与导出链接齐全', async () => {
      const h1 = page.locator('h1', { hasText: '总报告' }).first()
      expect(await h1.isVisible(), 'h1 总报告 not visible')
      for (const key of ['markdown', 'html', 'pdf', 'docx', 'xlsx', 'factpack']) {
        const a = page.locator(`a.export-link[data-format="${key}"]`)
        expect((await a.count()) === 1, `download link missing for ${key}`)
        const href = await a.getAttribute('href')
        expect(href && href.startsWith('/api/v1/reports/national-v9/export?'), `bad href for ${key}`, href)
      }
    })

    await step('S03', 'textarea#question 在 DOM 中恰好 1 个且默认隐藏，AI 费用提示默认隐藏', async () => {
      expect((await page.locator('textarea#question').count()) === 1, 'textarea#question count != 1')
      expect(!(await page.locator('textarea#question').isVisible()), 'textarea#question should be hidden on standard tab')
      expect(!(await page.locator('[data-test="ai-cost-notice"]').isVisible()), 'cost notice should be hidden on standard tab')
      expect(state.modelPostCalls === 0, `model calls so far = ${state.modelPostCalls}`)
    })

    await step('S04', '全部 5 种图表均渲染 SVG（rect/polyline 非零）且零 NaN / Infinity', async () => {
      const stats = await page.evaluate(() => {
        const kinds = ['stacked_barh', 'barh', 'line', 'grouped_bar', 'heatmap']
        const list = kinds.map((k) => {
          const root = document.querySelector(`[data-chart-kind="${k}"]`)
          const svg = root ? root.querySelector('svg') : null
          return {
            kind: k,
            hasSvg: !!svg,
            rects: svg ? svg.querySelectorAll('rect').length : 0,
            polylines: svg ? svg.querySelectorAll('polyline').length : 0,
            hasNaN: svg ? svg.outerHTML.includes('NaN') : true,
            hasInfinity: svg ? svg.outerHTML.includes('Infinity') : true,
          }
        })
        const allSvgHasNaN = Array.from(document.querySelectorAll('svg')).some((s) => s.outerHTML.includes('NaN'))
        return { list, allSvgHasNaN }
      })
      expect(!stats.allSvgHasNaN, 'some SVG outerHTML contains NaN')
      for (const s of stats.list) {
        expect(s.hasSvg, `missing svg for ${s.kind}`, s)
        expect(!s.hasNaN && !s.hasInfinity, `NaN/Infinity in ${s.kind}`, s)
        expect(s.rects + s.polylines > 0, `no rect/polyline in ${s.kind}`, s)
        if (s.kind === 'line') expect(s.polylines >= 2, 'line chart polyline count < 2', s)
        else expect(s.rects > 0, `rect count 0 in ${s.kind}`, s)
      }
      return stats.list
    })

    await step('S05', 'stacked_barh 展示二级事项名称，block table 千分位与小数格式化正确', async () => {
      const text = await page.evaluate(() => document.body.innerText)
      expect(text.includes('物业服务与物业费'), 'L2 item name not shown in stacked_barh subtext')
      expect(text.includes('128,340'), 'integer thousands separator missing (128,340)')
      expect(text.includes('23.46'), 'float 2-decimal format missing (23.46)')
      expect(!text.includes('2345.67'), 'percentage value was multiplied by 100')
    })

    await step('S06', '图表「显示数据表 / 收起数据表」切换可访问 HTML 表格', async () => {
      const btn = page.locator('.rcs-toggle-btn').first()
      await btn.click()
      expect(await btn.innerText() === '收起数据表', 'toggle button did not switch to 收起数据表')
      const tbl = page.locator('.rcs-table').first()
      await page.waitForSelector('.rcs-table', { state: 'visible', timeout: 3000 })
      expect(await tbl.locator('tbody tr').count() >= 3, 'chart data table rows too few')
      await btn.click()
      expect(await btn.innerText() === '显示数据表', 'toggle button did not switch back to 显示数据表')
    })

    await step('S07', '报告期下拉切换 2024-ALL 触发请求并更新正文与元信息', async () => {
      const before = state.reportRequests.length
      await page.selectOption('#nr9-period', '2024-ALL')
      await page.waitForFunction(() => document.body.innerText.includes('NATIONAL_BODY_MARKER_2024-ALL'), null, { timeout: 10000 })
      expect(state.reportRequests.length > before, 'no new national-v9 request after period change')
      expect(state.reportRequests[state.reportRequests.length - 1] === '2024-ALL', 'last period requested was not 2024-ALL', state.reportRequests)
      const val = await page.locator('#nr9-period').inputValue()
      expect(val === '2024-ALL', `select value = ${val}, expected 2024-ALL`)
      const text = await page.evaluate(() => document.body.innerText)
      expect(text.includes('2024年全年') && text.includes('2024-ALL'), 'period label / raw period missing in body')
    })

    await step('S08', 'Markdown 服务端导出链接触发真实浏览器下载事件且文件非空', async () => {
      const [dl] = await Promise.all([
        page.waitForEvent('download', { timeout: 10000 }),
        page.locator('a.export-link[data-format="markdown"]').click(),
      ])
      const fname = dl.suggestedFilename()
      expect(typeof fname === 'string' && fname.length > 0, `empty suggested filename: ${fname}`)
      const fp = await dl.path()
      expect(fp && fs.existsSync(fp), 'downloaded file path missing')
      const size = fs.statSync(fp).size
      expect(size > 10, `downloaded file too small: ${size}`)
      return `filename=${fname}, bytes=${size}`
    })

    await step('S09', '/search 标准页默认加载及交互全程未调用 POST /api/v1/research/report', async () => {
      expect(state.modelPostCalls === 0, `modelPostCalls=${state.modelPostCalls}`)
    })

    await step('S10', '/search 标准页无禁用词与 NaN，且无横向页面溢出（1440px）', async () => {
      const res = await page.evaluate((forbidden) => {
        const text = document.body.innerText
        return {
          found: forbidden.filter((w) => text.includes(w)),
          hasNaN: text.includes('NaN'),
          scrollWidth: document.documentElement.scrollWidth,
          innerWidth: window.innerWidth,
        }
      }, FORBIDDEN)
      expect(res.found.length === 0, 'forbidden strings found', res.found)
      expect(!res.hasNaN, 'NaN found in body innerText')
      expect(res.scrollWidth <= res.innerWidth + 5, 'horizontal page overflow', res)
      return res
    })

    await step('S10B', '/search 热力图顶部旋转列标签不被裁切且不与单元格/相邻标签重叠', async () => {
      const r = await checkHeatmapLabels(page)
      expect(r.ok, 'heatmap label geometry overlap/clipping detected', r)
      return r
    })

    // Switch back to default period 2025-ALL for canonical screenshot.
    await page.selectOption('#nr9-period', '2025-ALL')
    await page.waitForFunction(() => document.body.innerText.includes('NATIONAL_BODY_MARKER_2025-ALL'), null, { timeout: 10000 })

    await step('S11', '顶部导航 6 项顺序正确（含六维城市画像、总报告、诉求检索）', async () => {
      const nav = await page.locator('.main-nav a').allInnerTexts()
      expect(arraysEqual(nav, ['全国概览', '城市分析', '六维城市画像', '总报告', '诉求检索', '数据说明']), 'nav order mismatch', nav)
      return nav
    })

    await page.evaluate(() => window.scrollTo(0, 0))
    await page.waitForTimeout(300)
    await page.screenshot({ path: SHOT_NATIONAL, fullPage: true })
    check('S12', '保存全国总报告整页截图', fs.existsSync(SHOT_NATIONAL), SHOT_NATIONAL)

    await step('S13', '切换 AI 标签页：费用提示与 textarea 可见、报告生成标题可见、仍 0 次模型调用', async () => {
      await page.click('#tab-ai')
      await page.waitForSelector('[data-test="ai-cost-notice"]', { state: 'visible', timeout: 3000 })
      expect(await page.locator('textarea#question').isVisible(), 'textarea#question not visible on AI tab')
      expect((await page.locator('textarea#question').count()) === 1, 'textarea#question count changed on tab switch')
      const notice = await page.locator('[data-test="ai-cost-notice"]').innerText()
      const expectedNotice = 'AI 专题/半年报告为可选功能，提交时将研究需求与聚合统计发送至服务端配置的模型服务（可能产生费用），请勿填写个人信息；默认全国总报告不调用模型。'
      expect(notice.replace(/\s+/g, '') === expectedNotice.replace(/\s+/g, ''), 'cost notice text mismatch', notice)
      const visibleText = await page.evaluate(() => document.body.innerText)
      expect(visibleText.includes('AI 专题报告（报告生成）'), 'AI heading not in visible text')
      expect(visibleText.includes('2025年上半年全国报告'), 'H1 example button not visible')
      const aiBtn = page.locator('button', { hasText: '生成' })
      expect((await aiBtn.count()) >= 1, 'no button containing 生成')
      expect(state.modelPostCalls === 0, `modelPostCalls after tab switch = ${state.modelPostCalls}`)
      await page.click('#tab-standard')
      expect(await page.locator('h1', { hasText: '总报告' }).first().isVisible(), 'standard h1 not visible after switching back')
      expect(state.modelPostCalls === 0, 'model called on switching back')
    })

    // ================= /city-profile =================
    await step('C01', '/city-profile 标题与六维副标题加载，6 张维度卡片出现', async () => {
      await page.goto(`${base}/city-profile`, { waitUntil: 'domcontentloaded' })
      await page.waitForFunction(() => document.querySelectorAll('.dim-card').length === 6, null, { timeout: 10000 })
      await page.waitForFunction(() => document.querySelectorAll('.city-table tbody tr').length > 0, null, { timeout: 10000 })
      const h1 = await page.locator('h1', { hasText: '六维城市画像' }).first().isVisible()
      expect(h1, 'h1 六维城市画像 not visible')
      const body = await page.evaluate(() => document.body.innerText)
      expect(body.includes('城市规模、人均GDP（经济发展水平）'), 'subtitle missing')
      expect((await page.locator('.dim-card').count()) === 6, 'dim-card count != 6')
      expect(body.includes('289') && body.includes('master_version'), 'summary master version / total cities missing')
    })

    await step('C02', '/city-profile 默认维度热力图 rect > 20，分组对照表行数 > 0，SVG 无 NaN', async () => {
      await page.waitForSelector('.group-compare-table tbody tr', { timeout: 10000 })
      const stats = await page.evaluate(() => {
        const svgs = Array.from(document.querySelectorAll('svg'))
        const hm = document.querySelector('[data-chart-kind="heatmap"] svg')
        return {
          heatRects: hm ? hm.querySelectorAll('rect').length : 0,
          rows: document.querySelectorAll('.group-compare-table tbody tr').length,
          anyNaN: svgs.some((s) => s.outerHTML.includes('NaN')),
          svgCount: svgs.length,
        }
      })
      expect(stats.heatRects > 20, `heatmap rect count = ${stats.heatRects}`, stats)
      expect(stats.rows > 0, 'group comparison table has 0 rows', stats)
      expect(!stats.anyNaN && stats.svgCount >= 2, 'SVG NaN or missing charts', stats)
      const hmLabels = await checkHeatmapLabels(page)
      expect(hmLabels.ok, 'city-profile heatmap labels overlap or clipped', hmLabels)
      return { ...stats, hmLabels }
    })

    await step('C03', 'population_m_pct 显示单个百分号（含 19.42% 而非 1942%，负值正确）与千分位金额', async () => {
      const body = await page.evaluate(() => document.body.innerText)
      expect(body.includes('19.42%'), '19.42% not found')
      expect(!body.includes('1942%'), 'multiplied 1942% found')
      expect(body.includes('-15.2%') && body.includes('-9.8%'), 'negative M percentages not formatted correctly')
      expect(!body.includes('%%'), 'double %% found')
      expect(body.includes('161,200 元'), 'GDP thousands separator missing')
      expect(body.includes('同期计算') && body.includes('官方公布'), 'GDP basis badges missing')
    })

    await step('C04', '缺失值显示「—」，资源型标记 chip 仅出现在 YES 城市行，无 undefined/null 泄漏', async () => {
      const tableInfo = await page.evaluate(() => {
        const trs = Array.from(document.querySelectorAll('.city-table tbody tr'))
        const byCity = {}
        for (const tr of trs) {
          const link = tr.querySelector('.city-link')
          if (link) byCity[link.textContent.trim()] = {
            text: tr.innerText,
            resChips: tr.querySelectorAll('.resource-chip').length,
          }
        }
        return { byCity, full: document.querySelector('.city-table').innerText }
      })
      expect(tableInfo.byCity['营口市'] && tableInfo.byCity['营口市'].text.includes('—（缺失）'), '营口市 missing size group did not render —（缺失）')
      expect(tableInfo.byCity['哈尔滨市'] && tableInfo.byCity['哈尔滨市'].text.includes('—'), '哈尔滨市 missing population did not render —')
      expect(tableInfo.byCity['朔州市'] && tableInfo.byCity['朔州市'].text.includes('—'), '朔州市 missing GDP/income did not render —')
      expect(!tableInfo.full.includes('NaN') && !tableInfo.full.includes('undefined') && !tableInfo.full.includes('null'), 'NaN/undefined/null leaked into city table')
      expect(tableInfo.byCity['洛阳市'].resChips === 1 && tableInfo.byCity['洛阳市'].text.includes('资源型'), '洛阳市 resource chip missing')
      expect(tableInfo.byCity['青岛市'].resChips === 0, '青岛市 should not have resource chip')
    })

    await step('C05', '点击维度卡片切换选中维度、高亮详情卡并更新图表与对照表', async () => {
      await page.click('.dim-card[data-dim="industry"]')
      await page.waitForFunction(() => document.getElementById('dim-detail-card')?.getAttribute('data-active-dim') === 'industry', null, { timeout: 5000 })
      await page.waitForSelector('.resource-panel', { state: 'visible', timeout: 5000 })
      expect(await page.locator('.dim-card[data-dim="industry"]').evaluate((el) => el.classList.contains('active')), 'industry card not active')
      await page.waitForFunction(() => document.querySelectorAll('.group-compare-table tbody tr').length === 3, null, { timeout: 5000 })
      const body = await page.evaluate(() => document.body.innerText)
      expect(body.includes('资源型城市（2013名单）') && body.includes('未列入2013资源型城市名单'), 'resource comparison group labels missing')
      expect(await page.locator('.city-table th.dim-hl').innerText() === '产业结构', 'selected dimension column highlight not on 产业结构')
      await page.click('.dim-pill[data-dim="city_size"]')
      await page.waitForFunction(() => document.getElementById('dim-detail-card')?.getAttribute('data-active-dim') === 'city_size', null, { timeout: 5000 })
      await page.waitForFunction(() => document.querySelectorAll('.group-compare-table tbody tr').length === 4, null, { timeout: 5000 })
    })

    await step('C06', '区域筛选「东部」精确过滤为已知 4 个东部城市（确定性客户端过滤）', async () => {
      await page.selectOption('.region-select', '东部')
      await page.waitForFunction(() => document.querySelectorAll('.city-table tbody tr').length === 4, null, { timeout: 3000 })
      const names = await page.locator('.city-table .city-link').allInnerTexts()
      expect(arraysEqual(names, ['青岛市', '北京市', '深圳市', '上海市']), 'east city names mismatch', names)
      await page.selectOption('.region-select', '')
      await page.waitForFunction(() => document.querySelectorAll('.city-table tbody tr').length === 10, null, { timeout: 3000 })
    })

    await step('C07', '分组筛选「特大城市」精确过滤为 4 个特大城市', async () => {
      await page.selectOption('.group-select', '特大城市')
      await page.waitForFunction(() => document.querySelectorAll('.city-table tbody tr').length === 4, null, { timeout: 3000 })
      const names = await page.locator('.city-table .city-link').allInnerTexts()
      expect(arraysEqual(names, ['青岛市', '成都市', '武汉市', '哈尔滨市']), '特大城市 filtered names mismatch', names)
      await page.selectOption('.group-select', '')
      await page.waitForFunction(() => document.querySelectorAll('.city-table tbody tr').length === 10, null, { timeout: 3000 })
    })

    await step('C08', '关键词防抖过滤（青岛 -> 1 行）与重置筛选恢复 10 行', async () => {
      await page.fill('.city-q-input', '青岛')
      await page.waitForFunction(() => document.querySelectorAll('.city-table tbody tr').length === 1, null, { timeout: 3000 })
      const names = await page.locator('.city-table .city-link').allInnerTexts()
      expect(arraysEqual(names, ['青岛市']), 'keyword filter did not yield 青岛市 only', names)
      await page.click('button:has-text("重置筛选")')
      await page.waitForFunction(() => document.querySelectorAll('.city-table tbody tr').length === 10, null, { timeout: 3000 })
    })

    await step('C09', '/city-profile 无横向页面溢出（1440px）', async () => {
      const dims = await page.evaluate(() => ({ sw: document.documentElement.scrollWidth, iw: window.innerWidth }))
      expect(dims.sw <= dims.iw + 5, 'horizontal overflow on /city-profile', dims)
      return dims
    })

    await page.evaluate(() => window.scrollTo(0, 0))
    await page.waitForTimeout(400)
    await page.screenshot({ path: SHOT_CITY, fullPage: true })
    check('C10', '保存六维城市画像整页截图', fs.existsSync(SHOT_CITY), SHOT_CITY)

    // ================= /appeals =================
    await step('A01', '/appeals 页面加载并开始检索返回结果 snippet', async () => {
      await page.goto(`${base}/appeals`, { waitUntil: 'domcontentloaded' })
      await page.waitForSelector('button:has-text("开始检索")', { state: 'visible', timeout: 10000 })
      await page.fill('input[aria-label="关键词"]', '物业')
      await page.click('button:has-text("开始检索")')
      await page.waitForFunction(() => document.body.innerText.includes('检索摘要片段（偏移 0）'), null, { timeout: 10000 })
      const items = await page.locator('.result-list .result-item').count()
      expect(items === 20, `expected 20 result items, got ${items}`)
      expect(state.searchBodies.some((b) => b.offset === 0), 'mock did not receive offset=0')
    })

    await step('A02', '/appeals 下一页携带 offset=20 请求并渲染对应摘要', async () => {
      await page.locator('button', { hasText: '下一页' }).click()
      await page.waitForFunction(() => document.body.innerText.includes('检索摘要片段（偏移 20）'), null, { timeout: 10000 })
      expect(state.searchBodies.some((b) => b.offset === 20), 'mock did not receive offset=20', state.searchBodies.map((b) => b.offset))
      return state.searchBodies.map((b) => b.offset)
    })

    // ================= Router / nav SPA & existing city report route =================
    await step('R01', 'SPA 导航链接可达 /city-profile 与 /search 且不触发模型调用', async () => {
      await page.click('.main-nav a[href="/city-profile"]')
      await page.waitForFunction(() => location.pathname === '/city-profile' && !!document.querySelector('h1'), null, { timeout: 10000 })
      expect((await page.locator('h1').first().innerText()) === '六维城市画像', 'SPA navigation to /city-profile failed')
      await page.click('.main-nav a[href="/search"]')
      await page.waitForFunction(() => location.pathname === '/search' && document.body.innerText.includes('NATIONAL_BODY_MARKER_2025-ALL'), null, { timeout: 10000 })
      expect(state.modelPostCalls === 0, `model calls during SPA nav = ${state.modelPostCalls}`)
    })

    await step('R02', '既有路由 /report/370200/2025-ALL 正常解析渲染（非 NotFound）', async () => {
      await page.goto(`${base}/report/370200/2025-ALL`, { waitUntil: 'domcontentloaded' })
      await page.waitForSelector('article.brief', { state: 'visible', timeout: 15000 })
      const info = await page.evaluate(() => ({ title: document.title, text: document.body.innerText }))
      expect(!info.text.includes('页面不存在') && !info.title.includes('未找到'), 'rendered NotFound instead of city report', info.title)
      expect(info.text.includes('青岛市'), 'city report does not contain 青岛市')
      return info.title
    })

    await step('F01', '模型接口 POST /api/v1/research/report 全程调用次数为 0', async () => {
      expect(state.modelPostCalls === 0, `modelPostCalls = ${state.modelPostCalls}`)
    })

    benignIgnored = pageErrorsAll.filter((e) => e.includes('ResizeObserver loop'))
    const realPageErrors = pageErrorsAll.filter((e) => !e.includes('ResizeObserver loop'))

    await step('F02', '浏览器 pageerror 数量为 0', async () => {
      expect(realPageErrors.length === 0, `pageerrors: ${JSON.stringify(realPageErrors)}`)
      return { count: realPageErrors.length, benignResizeObserverIgnored: benignIgnored.length }
    })

    await step('F03', '无未预期的 console.error 与网络失败请求、无未 mock 的 API 请求', async () => {
      expect(consoleErrors.length === 0, `consoleErrors: ${JSON.stringify(consoleErrors)}`)
      expect(failedRequests.length === 0, `failedRequests: ${JSON.stringify(failedRequests)}`)
      expect(state.unmockedApi.length === 0, `unmocked API calls: ${JSON.stringify(state.unmockedApi)}`)
    })

    await context.close()
  } finally {
    await browser.close().catch(() => {})
    await new Promise((resolve) => server.close(() => resolve()))
  }
}

async function main() {
  try {
    await run()
  } catch (err) {
    check('FATAL', 'QA 脚本主流程异常中止', false, (err && err.stack ? err.stack : String(err)).slice(0, 1200))
  }
  const passed = checks.filter((c) => c.passed).length
  const failed = checks.length - passed
  const result = {
    schema: 'rads-phase9-frontend-mock-ui-qa-v1',
    generated_at: new Date().toISOString(),
    status: failed === 0 && checks.length > 0 ? 'PASS' : 'FAIL',
    total_checks: checks.length,
    passed_checks: passed,
    failed_checks: failed,
    model_post_calls: state.modelPostCalls,
    report_requests_periods: state.reportRequests,
    search_offsets_received: state.searchBodies.map((b) => b.offset),
    page_errors_all: pageErrorsAll,
    benign_resize_observer_ignored: benignIgnored,
    console_errors: consoleErrors,
    failed_requests: failedRequests,
    unmocked_api: state.unmockedApi,
    screenshots: [SHOT_NATIONAL, SHOT_CITY],
    checks,
  }
  fs.writeFileSync(RESULT_JSON, JSON.stringify(result, null, 2), 'utf8')
  console.log(`\nRESULT: ${result.status} (${passed}/${checks.length} passed, ${failed} failed)`)
  console.log(`Wrote ${RESULT_JSON}`)
  process.exitCode = failed === 0 ? 0 : 1
}

main()
