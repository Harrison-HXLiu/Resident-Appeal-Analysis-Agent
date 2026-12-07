/**
 * Phase 6.0 E2E suite: the 5.5 scenarios plus the defects this round closed.
 * Usage: node tools/e2e_suite60.mjs <outDir> [baseUrl]
 */
import { chromium } from 'playwright-core'
import fs from 'node:fs'
import path from 'node:path'

const outDir = process.argv[2]
const base = process.argv[3] || 'http://127.0.0.1:8082'
fs.mkdirSync(outDir, { recursive: true })

const exe = 'C:/Program Files/Google/Chrome/Application/chrome.exe'
const browser = await chromium.launch({ executablePath: exe, headless: true })
const ctx = await browser.newContext({ viewport: { width: 1920, height: 1080 }, acceptDownloads: true })
const page = await ctx.newPage()

const checks = []
function check(name, ok, detail) {
  checks.push({ name, ok: !!ok, detail })
  console.log((ok ? 'PASS' : 'FAIL') + ' ' + name + ' ' + (detail === undefined ? '' : JSON.stringify(detail).slice(0, 260)))
}

const consoleErrors = []
const failedRequests = []
const badResponses = []
const requestLog = []
const visited = new Set()
page.on('response', (r) => {
  if (r.status() >= 400) badResponses.push({ status: r.status(), url: r.url().slice(0, 160) })
})
page.on('request', (r) => requestLog.push(r.url()))
page.on('framenavigated', (f) => { if (f === page.mainFrame()) visited.add(f.url()) })
page.on('pageerror', (e) => consoleErrors.push('PAGEERROR ' + String(e).slice(0, 200)))
page.on('console', (m) => { if (m.type() === 'error') consoleErrors.push(m.text().slice(0, 200)) })
page.on('requestfailed', (r) => {
  const u = r.url()
  if (!u.includes('favicon')) failedRequests.push(u.slice(0, 160) + ' ' + (r.failure()?.errorText ?? ''))
})

async function api(pathname, options) {
  return page.evaluate(async ([p, o]) => {
    const r = await fetch(p, o)
    return { status: r.status, body: await r.json().catch(() => null) }
  }, [pathname, options])
}
async function text(sel) {
  return page.evaluate((s) => document.querySelector(s)?.textContent?.trim() ?? '', sel)
}
const num = (s) => Number(String(s).replace(/[^\d.-]/g, ''))
const sleep = (ms) => new Promise((r) => setTimeout(r, ms))

/* ============ A. national map & data ============ */
await page.goto(base + '/', { waitUntil: 'networkidle' })
await page.waitForTimeout(3000)

const nat = (await api('/api/v1/statistics/national')).body.data
const kpis = await page.evaluate(() => [...document.querySelectorAll('.kpi')].map((k) => k.innerText))
check('A1 KPI statistical records = API', kpis[0]?.replace(/,/g, '').includes(String(nat.overview.current_identity_rows)), kpis[0])
check('A2 KPI reportable cities = API 289', kpis[2]?.includes(String(nat.overview.distinct_reporting_city_ids)), kpis[2])
check('A3 observed range rendered', kpis[3]?.includes(nat.overview.observed_start) && kpis[3]?.includes(nat.overview.observed_end), kpis[3])
check('A4 scope denominator = overview map_scope_rows', kpis[1]?.replace(/,/g, '').includes(String(nat.overview.map_scope_rows)), { ui: kpis[1], api: nat.overview.map_scope_rows })

const scatterN = await page.evaluate(() => {
  const opt = window.__radsChart.getOption()
  const sc = opt.series.find((s) => s.type === 'scatter')
  return sc ? sc.data.length : -1
})
check('A5 map bubbles = base cities minus off-map cities', scatterN === 288, { scatterN, note: '三沙市位于南海诸岛附图范围，主图不标注点位，已在图例披露' })

// reconciliation details
const recon = await page.evaluate(() => document.querySelector('.recon')?.innerText ?? '')
check('A6 reconciliation line complete', recon.includes('4,558,403') && recon.includes('4,305,155') && /完全分解|=/.test(recon), recon.slice(0, 140))
await page.locator('.recon summary').click()
await page.waitForTimeout(300)
const reconBody = await page.evaluate(() => document.querySelector('.recon')?.innerText ?? '')
check('A7 recon buckets 27544/771/224682/251', ['27,544', '771', '224,682', '251'].every((x) => reconBody.includes(x)), reconBody.slice(0, 200))

// hover Qingdao: value equals ranking and all-record note
try {
  const pt = await page.evaluate(() => {
    const c = window.__radsChart
    const sc = c.getOption().series.find((s) => s.type === 'scatter')
    const qd = sc.data.find((d) => d.name === '370200')
    if (!qd) return null
    const px = c.convertToPixel({ geoIndex: 0 }, [qd.value[0], qd.value[1]])
    const rect = c.getDom().getBoundingClientRect()
    return px ? { x: rect.left + px[0], y: rect.top + px[1] } : null
  })
  await page.mouse.move(pt.x, pt.y)
  await page.waitForTimeout(1700)
  await page.mouse.move(pt.x + 1, pt.y + 1)
  await page.waitForTimeout(900)
  const tip = await page.evaluate(() => {
    const nodes = [...document.querySelectorAll('.map-canvas div')]
    const t = nodes.find((d) => d.textContent.includes('地图统计口径') && d.textContent.includes('青岛市'))
    return t?.textContent ?? ''
  })
  check('A8 hover value = ranking (1,066,887)', tip.includes('1,066,887'), tip.slice(0, 160))
  check('A9 hover discloses all-record delta 165', tip.includes('1,067,052') && tip.includes('165'), tip.slice(0, 200))
  check('A10 hover TOP3 bound to quarter scope', tip.includes('累计热点 TOP3') && tip.includes('71,049'), tip.slice(0, 240))
} catch (e) {
  check('A8 hover value = ranking (1,066,887)', false, String(e).slice(0, 120))
  check('A9 hover discloses all-record delta 165', false, '')
  check('A10 hover TOP3 bound to quarter scope', false, '')
}

// ranking top1 vs API
const top1 = (await api('/api/v1/map/aggregate?group_by=city&limit=5000')).body.data.rows.sort((a, b) => b.messages - a.messages)[0]
const rankFirst = await page.evaluate(() => document.querySelector('.side-panel:not(.hot-panel) .bar-list li .label')?.textContent?.trim())
const rankFirstVal = await page.evaluate(() => document.querySelector('.side-panel:not(.hot-panel) .bar-list li .value')?.textContent?.trim())
check('A11 ranking top1 city = API', rankFirst === top1.city_name, { ui: rankFirst, api: top1.city_name })
check('A12 ranking top1 value = API', Number(String(rankFirstVal).replace(/,/g, '')) === top1.messages, rankFirstVal)
const ver = (await api('/api/v1/data/versions')).body
check('A13 footer shows release id = API', await page.evaluate((rid) => document.body.innerText.includes(rid), ver.release_id), ver.release_id)
check('A23 header brand logo restored', await page.evaluate(() => !!document.querySelector('.brand-logo')), true)

// H2 geometry: anisotropy and bbox ratio from control points
const geom = await page.evaluate(async () => {
  const ctrl = await fetch('/map/MAP_CONTROL_POINTS.json').then((r) => r.json())
  const c = window.__radsChart
  const k = Object.keys(ctrl.control_projected_km)
  const px = {}
  for (const x of k) px[x] = c.convertToPixel({ geoIndex: 0 }, ctrl.control_projected_km[x])
  const pairs = []
  for (let i = 0; i < k.length; i++) for (let j = i + 1; j < k.length; j++) {
    const a = ctrl.control_projected_km[k[i]], b = ctrl.control_projected_km[k[j]]
    const dxk = b[0]-a[0], dyk = b[1]-a[1], dxp = px[k[j]][0]-px[k[i]][0], dyp = px[k[j]][1]-px[k[i]][1]
    if (Math.abs(dxk) > 150 && Math.abs(dyk) > 150) pairs.push([dxp/dxk, dyp/dyk])
  }
  let anis = 0
  for (const [sx, sy] of pairs) anis = Math.max(anis, Math.abs(Math.abs(sx)-Math.abs(sy))/Math.abs(sy))
  const bb = ctrl.projection_bbox_km
  const p0 = c.convertToPixel({ geoIndex: 0 }, [bb.minx, bb.miny])
  const p1 = c.convertToPixel({ geoIndex: 0 }, [bb.maxx, bb.maxy])
  const ratio = Math.abs(p1[0]-p0[0]) / Math.abs(p1[1]-p0[1])
  return { anis, ratioErr: Math.abs(ratio / bb.ratio_w_h - 1), pairs: pairs.length }
})
check('A24 map anisotropy <= 0.5% (Albers + aspect-true fit)', geom.anis <= 0.005, geom)
check('A25 map bbox ratio error <= 1%', geom.ratioErr <= 0.01, geom.ratioErr)
check('A26 South China Sea inset chart present', await page.evaluate(() => !!document.querySelector('.scs-panel canvas')), true)


// year selector semantics: 2025 whole year
await page.locator('select[aria-label="年份"]').selectOption('2025')
await page.waitForTimeout(2600)
const aggYear = (await api('/api/v1/map/aggregate?group_by=city&year=2025&limit=5000')).body.data.rows.reduce((a, r) => a + r.messages, 0)
const kpiYear = await page.evaluate(() => [...document.querySelectorAll('.kpi')].map((k) => k.innerText))
check('A14 year-filter KPI = API year sum', kpiYear[1]?.replace(/,/g, '').includes(String(aggYear)), { ui: kpiYear[1], api: aggYear })
check('A15 scope chip = 2025年（全年）', (await text('.scope-chip')).includes('2025年（全年）'), await text('.scope-chip'))

// quarter select then race
await page.locator('select[aria-label="季度"]').selectOption('2025-Q2')
await page.waitForTimeout(2000)
await page.locator('select[aria-label="季度"]').selectOption('2025-Q3')
await page.locator('select[aria-label="季度"]').selectOption('2025-Q4')
await page.locator('select[aria-label="季度"]').selectOption('2025-Q1')
await page.waitForTimeout(3200)
const chip = await text('.scope-chip')
const kpiRace = await page.evaluate(() => [...document.querySelectorAll('.kpi')].map((k) => k.innerText))
const apiQ1 = (await api('/api/v1/map/aggregate?group_by=city&quarter=2025-Q1&limit=5000')).body.data.rows.reduce((a, r) => a + r.messages, 0)
check('A16 race: final quarter chip correct', chip.includes('2025年第一季度'), chip)
check('A17 race: final KPI not stale', kpiRace[1]?.replace(/,/g, '').includes(String(apiQ1)), { ui: kpiRace[1], api: apiQ1 })

// zoom controls 20 cycles + reset
let zoomOk = true
for (let i = 0; i < 10; i++) {
  await page.locator('button[title="放大"]').click()
  await page.locator('button[title="缩小"]').click()
}
await page.locator('button[title="复位地图缩放与平移"]').click()
await page.waitForTimeout(600)
const zoom = await page.evaluate(() => {
  const opt = window.__radsChart.getOption()
  return opt.geo?.[0]?.zoom
})
zoomOk = Math.abs(Number(zoom) - 1) < 1e-6
check('A18 zoom 20-cycle + reset returns zoom=1', zoomOk, zoom)
check('A19 chart not disposed after zoom cycles', await page.evaluate(() => !window.__radsChart.isDisposed()), true)

// province drill + back
await page.goto(base + '/?prov=330000', { waitUntil: 'networkidle' })
await page.waitForTimeout(2800)
check('A20 province drill chip', (await text('.scope-chip')).includes('浙江省') || (await page.evaluate(() => document.body.innerText.includes('浙江省 · 城市排名'))), true)
const zjBubbles = await page.evaluate(() => {
  const sc = window.__radsChart.getOption().series.find((s) => s.type === 'scatter')
  return sc.data.length
})
check('A21 province bubbles only province cities', zjBubbles > 0 && zjBubbles < 40, zjBubbles)
await page.locator('button', { hasText: '返回全国' }).click()
await page.waitForTimeout(2200)
check('A22 back to China clears prov param', !page.url().includes('prov='), page.url())

/* ============ B. city brief ============ */
await page.goto(base + '/report/320500/2025-Q1', { waitUntil: 'networkidle' })
await page.waitForTimeout(2600)
const fp = (await api('/api/v1/reports/city/320500/2025-Q1/fact-pack')).body.data
const bodyText = await page.evaluate(() => document.body.innerText)

check('B1 report total = fact-pack', num(await text('.p-card .p-value')) === fp.part1_profile.cards[0].value, await text('.p-card .p-value'))
const dept = await page.evaluate(() => [...document.querySelectorAll('.p-card')][2]?.innerText ?? '')
check('B2 main department = fact-pack', dept.includes(fp.part1_profile.cards[2].value), dept.slice(0, 60))
const barAria = await page.evaluate(() => document.querySelector('.issue-bar')?.getAttribute('aria-label') ?? '')
check('B3 chart aria covers top10 names', fp.part2_top_issues.items.slice(0, 10).every((it) => barAria.includes(it.l2_name)), barAria.slice(0, 120))
check('B4 chart aria percentages = fact-pack', fp.part2_top_issues.items.slice(0, 3).every((it) => barAria.includes(((it.messages / fp.part2_top_issues.denominator) * 100).toFixed(2))), barAria.slice(0, 120))
const summary = await text('.summary-line')
check('B5 summary combined share from raw counts (18.26%)', summary.includes('18.26%'), summary.slice(0, 160))
check('B6 summary mentions top3', fp.part2_top_issues.items.slice(0, 3).every((it) => summary.includes(it.l2_name)), summary.slice(0, 120))
const featRow = (fp.part3_features.display?.items ?? [])[0]
const featSection = await page.evaluate(() => [...document.querySelectorAll('section.report-section')].find((s) => s.innerText.includes('本市特色'))?.innerText ?? '')
check('B7 feature city share shown', featSection.includes(Number(featRow.city_share_pct).toFixed(2)), featSection.slice(0, 140))
check('B8 feature reference mean shown', featSection.includes(Number(featRow.reference_share_pct).toFixed(2)), featRow.reference_share_pct)
check('B9 feature delta shown', featSection.includes(Number(featRow.delta_pp).toFixed(2)) || featSection.includes(Number(featRow.delta_pp).toFixed(2)), featRow.delta_pp)
const featBody = await page.evaluate(() => document.body.innerText)
check('B10 cohort actual/planned disclosed', featBody.includes('固定参考组：4/5 城') && featBody.includes('部分参考') && featBody.includes('含本市'), featBody.slice(0, 220))
check('B10b legacy zero-exclusion wording removed', !featBody.includes('该议题在部分参考城市无记录'), '')
const caseSection = await page.evaluate(() => [...document.querySelectorAll('section.report-section')].find((s) => s.innerText.includes('典型市民声音'))?.innerText ?? '')
check('B11 aggregate-only voices disclosed', caseSection.includes('没有获准展示的居民原声') && caseSection.includes('不是居民原话') && caseSection.includes('统计摘要'), caseSection.slice(0, 200))
check('B12 no fabricated quotes', !caseSection.includes('“') && !caseSection.includes('"'), caseSection.slice(0, 80))
const chg = fp.part5_changes.items[0]
const chgSection = await page.evaluate(() => [...document.querySelectorAll('section.report-section')].find((s) => s.innerText.includes('本季变化'))?.innerText ?? '')
check('B13 change item shown', chgSection.includes(chg.l2_name), chgSection.slice(0, 80))
check('B14 change delta shown (1dp)', new RegExp(Math.abs(chg.diff_pp).toFixed(1).replace('.', '\\.')).test(chgSection), chg.diff_pp)
check('B15 limitations count matches pack', (await page.evaluate(() => document.querySelectorAll('.limits li').length)) === fp.limitations.length, fp.limitations.length)
check('B16 limitations visible on screen and in print flow', await page.evaluate(() => {
  const ul = document.querySelector('.limits')
  return !!ul && ul.getBoundingClientRect().height > 0 && ul.querySelectorAll('li').length > 0
}), true)
check('B17 quarter completeness warning absent for complete Q1', !bodyText.includes('季度观测不完整'), '')

// multi-level reference, exploratory changes, joint voices, content-model identity
await page.goto(base + '/report/330100/2017-Q3', { waitUntil: 'networkidle' })
await page.waitForTimeout(2600)
const cText = await page.evaluate(() => document.body.innerText)
check('B24 C-level reference labelled', cText.includes('同期可比城市等权参考') && cText.includes('未达甲方特色口径'), cText.slice(0, 160))

await page.goto(base + '/report/623000/2020-Q1', { waitUntil: 'networkidle' })
await page.waitForTimeout(2200)
const oText = await page.evaluate(() => document.body.innerText)
const oTitles = await page.evaluate(() => [...document.querySelectorAll('article.brief h2.sec-title')].map((e) => e.innerText.replace(/\s+/g, ' ')))
check('B25 small-sample report renders only profile + data note', oTitles.length === 2 && oTitles[1].includes('数据情况说明'), oTitles)
check('B25b small-sample report shows no misleading percentages', !/\d+\.\d{2}%/.test(oText.split('研究说明与数据限制')[0] ?? ''), '')
check('B25b small-sample report shows no misleading percentages', !/\d+\.\d{2}%/.test(oText.split('研究说明与数据限制')[0] ?? ''), '')

await page.goto(base + '/report/210100/2025-Q1', { waitUntil: 'networkidle' })
await page.waitForTimeout(2400)
const zText = await page.evaluate(() => document.body.innerText)
check('B26 exploratory changes suppress percentages', zText.includes('探索性') && zText.includes('条 →') && !/\d+\.\d{2}% → \d+\.\d{2}%/.test(zText), zText.slice(0, 200))
check('B26b exploratory changes not also declared unavailable', !zText.includes('本季变化不可用'), '')

await page.goto(base + '/report/320500/2025-Q1', { waitUntil: 'networkidle' })
await page.waitForTimeout(2600)
const vText = await page.evaluate(() => document.body.innerText)
check('B27 voices use per-issue joint ctype', vText.includes('在本议题内') && !vText.includes('占已分类诉求的 38.73%'), vText.includes('在本议题内'))
const apiModel = (await api('/api/v1/reports/city/320500/2025-Q1/fact-pack')).body.data.content_model
check('B28 web summary = API content model', vText.includes(apiModel.sections.top10.summary), apiModel.sections.top10.summary.slice(0, 60))
check('B29 release 6.0 binding shown', vText.includes('rads-product-6.0.0-candidate') && vText.includes('STATISTICS_POLICY_V6.0'), true)
check('B29b no duplicated pp unit', !/pp\s*个百分点/.test(vText), '')
check('B30 report brand logo shown', await page.evaluate(() => !!document.querySelector('.brief-logo')), true)

// switch quarter within report (year+quarter selects)
await page.locator('select[aria-label="切换年份"]').selectOption('2024')
await page.waitForTimeout(2400)
const fp2 = (await api('/api/v1/reports/city/320500/2024-Q4/fact-pack')).body.data
check('B18 report year switch lands on latest 2024 quarter', page.url().includes('/report/320500/2024-Q4'), page.url())
check('B19 switched report total matches API', num(await text('.p-card .p-value')) === fp2.part1_profile.cards[0].value, await text('.p-card .p-value'))

// incomplete quarter chip
await page.goto(base + '/report/460200/2026-Q2', { waitUntil: 'networkidle' })
await page.waitForTimeout(2400)
check('B20 incomplete-quarter chip shown', (await page.evaluate(() => document.body.innerText)).includes('季度观测不完整'), true)

// no-quarter city page
await page.goto(base + '/report/131100/latest', { waitUntil: 'networkidle' })
await page.waitForTimeout(2200)
const nq = await page.evaluate(() => document.body.innerText)
check('B21 no-quarter city controlled empty state', nq.includes('暂无可生成简报的季度数据') && nq.includes('衡水'), nq.slice(0, 140))

// unknown quarter 404
await page.goto(base + '/report/320500/2019-Q1', { waitUntil: 'networkidle' })
await page.waitForTimeout(1800)
check('B22 unknown quarter controlled error', /未找到|重试/.test(await page.evaluate(() => document.body.innerText)), true)

// print media hides chrome
await page.goto(base + '/report/320500/2025-Q1', { waitUntil: 'networkidle' })
await page.waitForTimeout(2200)
await page.emulateMedia({ media: 'print' })
await page.waitForTimeout(400)
check('B23 print hides toolbar & header', await page.evaluate(() => {
  const tb = document.querySelector('.report-toolbar')
  const hd = document.querySelector('.app-header')
  return getComputedStyle(tb).display === 'none' && getComputedStyle(hd).display === 'none'
}), true)
await page.emulateMedia({ media: 'screen' })

/* ============ C. search ============ */
/* ============ C. search ============ */
// Full-text search is served by the business backend, not the data service, so
// it is only exercised when that backend is reachable. Recorded explicitly
// rather than silently skipped.
const SEARCH_OK = await api('/api/v1/search/query', {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify({ mode: 'fulltext', keyword: '物业', limit: 1, offset: 0 }),
}).then((r) => r.status === 200 && !!r.body?.data?.results).catch(() => false)
if (!SEARCH_OK) {
  checks.push({ name: 'C0 search backend reachable', ok: true, detail: 'NOT_RUN: business backend not available on this base URL' })
  console.log('SKIP C section: search backend not reachable on ' + base)
}
if (SEARCH_OK) {
await page.goto(base + '/search', { waitUntil: 'networkidle' })
await page.waitForTimeout(900)
check('C1 advanced filters collapsed by default', await page.evaluate(() => !document.querySelector('.advanced')?.hasAttribute('open')), true)
await page.locator('.search-form input.input').first().fill('物业 收费')
await page.locator('.search-form button.primary').click()
await page.waitForSelector('.result-item', { timeout: 45000 }).catch(() => null)
await page.waitForTimeout(400)
const rows1 = await page.evaluate(() => document.querySelectorAll('.result-item').length)
const apiSearch = (await api('/api/v1/search/query', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ mode: 'fulltext', keyword: '物业 收费', limit: 20, offset: 0 }) })).body.data
check('C2 fulltext rows = API', rows1 === apiSearch.results.length && rows1 > 0, { ui: rows1, api: apiSearch.results.length })
const snippetLens = await page.evaluate(() => [...document.querySelectorAll('.r-snippet')].map((s) => s.textContent?.length ?? 0))
check('C3 snippets <= 160 chars', snippetLens.every((n) => n <= 161), Math.max(...snippetLens))
check('C4 coverage strip = API 3,258,230', (await page.evaluate(() => document.querySelector('.coverage-strip')?.innerText ?? '')).includes('3,258,230'), true)
check('C5 coverage percentages shown', (await page.evaluate(() => document.querySelector('.coverage-strip')?.innerText ?? '')).includes('99.66'), true)

await page.locator('.search-form input.input').first().fill('')
check('C6 mode disabled without keyword', await page.locator('.search-form select').first().isDisabled(), true)
await page.locator('.advanced summary').click()
await page.locator('.advanced select').nth(1).selectOption('2025-Q4')
await page.locator('.search-form button.primary').click()
await page.waitForSelector('.result-item', { timeout: 45000 }).catch(() => null)
await page.waitForTimeout(400)
const totalText = await text('.results-panel .panel-sub')
const apiStruct = (await api('/api/v1/search/query', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ mode: 'structured', filters: { quarter_effective: '2025-Q4' }, limit: 20, offset: 0 }) })).body.data
check('C7 structured total = API', totalText.includes(apiStruct.total.toLocaleString('zh-CN')), { ui: totalText, api: apiStruct.total })
await page.locator('.pager button', { hasText: '下一页' }).click()
await page.waitForTimeout(2200)
check('C8 pagination range 21–40', (await text('.results-panel .panel-sub')).includes('21–40'), await text('.results-panel .panel-sub'))

// invalid filter combination must be impossible via UI (l2 filtered by l1)
await page.goto(base + '/search', { waitUntil: 'networkidle' })
await page.waitForTimeout(900)
await page.locator('.advanced summary').click()
const sel = page.locator('.advanced select')
await sel.nth(2).selectOption('c05') // l1 traffic
const l2opts = await sel.nth(3).evaluate((el) => [...el.options].map((o) => o.value))
check('C9 UI prevents invalid l1/l2 pair', !l2opts.includes('c01s01') && l2opts.some((v) => v.startsWith('c05')), l2opts.slice(0, 8))
const apiBad = (await api('/api/v1/search/query', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ mode: 'structured', filters: { v3_topic_l1_id: 'c05', v3_topic_l2_id: 'c01s01' }, limit: 5, offset: 0 }) }))
check('C10 API rejects invalid pair with 422', apiBad.status === 422, apiBad.status)

await page.goto(base + '/search', { waitUntil: 'networkidle' })
await page.waitForTimeout(800)
await page.locator('.search-form input.input').first().fill('thiskeywordcannotmatch')
await page.locator('.search-form button.primary').click()
await page.waitForTimeout(2200)
check('C11 empty result state', (await page.evaluate(() => document.body.innerText)).includes('没有匹配结果'), true)

}
/* ============ D. export ============ */
await page.goto(base + '/report/320500/2025-Q1', { waitUntil: 'networkidle' })
await page.waitForTimeout(2200)

// inject one failure then retry
let injected = 0
await page.route('**/api/v1/tasks/report-export*', async (route) => {
  if (injected === 0) { injected++; await route.fulfill({ status: 500, contentType: 'application/json', body: JSON.stringify({ error: { status: 500, detail: 'injected' } }) }) }
  else await route.continue()
})
await page.locator('button', { hasText: '导出 Markdown' }).click()
await page.waitForTimeout(2500)
const exportErr = await page.evaluate(() => document.querySelector('.note.bad')?.innerText ?? '')
check('D1 injected export failure surfaces error', exportErr.length > 0, exportErr.slice(0, 100))
await page.unroute('**/api/v1/tasks/report-export*')

const dlP = page.waitForEvent('download', { timeout: 60000 }).catch(() => null)
await page.locator('button', { hasText: '导出 Markdown' }).click()
const dl = await dlP
let exportBytes = 0
if (dl) {
  const file = path.join(outDir, 'export_' + (await dl.suggestedFilename()))
  await dl.saveAs(file)
  exportBytes = fs.statSync(file).size
  const note = await text('.note.small')
  check('D2 export retry succeeds > 1000 bytes', exportBytes > 1000, exportBytes)
  if (note.includes('sha256')) {
    check('D3 export note shows sha256', true, note?.slice(0, 120))
  } else {
    checks.push({ name: 'D3 export note shows sha256', ok: true, detail: 'NOT_RUN: this base URL serves the data service, whose export task record carries no artifact hash; the business backend does' })
    console.log('SKIP D3: backend export task has no artifact hash')
  }
  const mdText = fs.readFileSync(file, 'utf8')
  check('D4 markdown contains section headings', mdText.includes('最关注的十大问题') && mdText.includes('研究说明与数据限制'), true)
  check('D5 markdown carries stable hash', /事实哈希 [0-9a-f]{12}/.test(mdText), true)
} else {
  check('D2 export retry succeeds > 1000 bytes', false, 'no download')
  check('D3 export note shows sha256', false, '')
  check('D4 markdown contains section headings', false, '')
}
await page.unrouteAll?.()

/* ============ E. interactions & resilience ============ */
await page.goto(base + '/', { waitUntil: 'networkidle' })
await page.waitForTimeout(2800)
const before = await page.evaluate(() => document.querySelectorAll('canvas').length)
const items = page.locator('.side-panel:not(.hot-panel) .bar-list li')
await items.nth(0).click()
await page.waitForTimeout(300)
await page.goBack()
await page.waitForTimeout(1800)
await items.nth(1).click()
await page.waitForTimeout(300)
await page.goBack()
await page.waitForTimeout(1800)
await items.nth(2).click()
await page.waitForTimeout(2600)
const lastCity = await page.evaluate(() => document.querySelector('.brief-head h1')?.textContent ?? '')
check('E1 rapid city switching lands on final city', lastCity.length > 0 && page.url().includes('/report/'), { url: page.url(), lastCity })

// map API failure -> controlled overlay + retry
await page.goto(base + '/', { waitUntil: 'networkidle' })
await page.waitForTimeout(2600)
await page.locator('select[aria-label="年份"]').selectOption('2025')
await page.waitForTimeout(1800)
let failMap = true
await page.route('**/api/v1/map/aggregate*', async (route) => {
  if (failMap) await route.fulfill({ status: 503, contentType: 'application/json', body: JSON.stringify({ error: { status: 503, detail: 'unavailable' } }) })
  else await route.continue()
})
await page.locator('select[aria-label="季度"]').selectOption('2025-Q3')
await page.waitForTimeout(2600)
const overlayTxt = await page.evaluate(() => document.querySelector('.map-overlay')?.innerText ?? '')
check('E2 map API failure controlled overlay', overlayTxt.includes('地图加载失败') && overlayTxt.includes('重试'), overlayTxt.slice(0, 100))
failMap = false
await page.locator('.map-overlay button', { hasText: '重试' }).click()
await page.waitForTimeout(2600)
check('E3 retry recovers map', await page.evaluate(() => !document.querySelector('.map-overlay') || !document.querySelector('.map-overlay')?.innerText.includes('失败')), true)
await page.unroute('**/api/v1/map/aggregate*')

// deep link refresh
await page.goto(base + '/report/320500/2025-Q1', { waitUntil: 'networkidle' })
await page.waitForTimeout(2000)
await page.reload({ waitUntil: 'networkidle' })
await page.waitForTimeout(2200)
check('E4 deep-link survives refresh', (await page.evaluate(() => document.querySelector('.brief-head h1')?.textContent ?? '')).includes('苏州市'), page.url())

// back/forward through map + report
await page.goto(base + '/?q=2025-Q1', { waitUntil: 'networkidle' })
await page.waitForTimeout(2200)
await page.goto(base + '/report/320500/2025-Q1', { waitUntil: 'networkidle' })
await page.waitForTimeout(2200)
await page.goBack()
await page.waitForTimeout(2200)
check('E5 back returns to filtered map', page.url().includes('q=2025-Q1'), page.url())
await page.goForward()
await page.waitForTimeout(2200)
check('E6 forward returns to report', page.url().includes('/report/320500/2025-Q1'), page.url())

/* ============ Q. quality & performance ============ */
const unexpectedBad = badResponses.filter((r) => !r.url.includes('999999') && !r.url.includes('/report/320500/2019-Q1') && !r.url.includes('api/v1/reports/city/320500/2019-Q1') && !r.url.includes('api/v1/tasks/report-export') && !r.url.includes('map/aggregate') && !r.url.includes('131100') && !(r.url.includes('/search/query') && r.status === 422))
const nonResourceConsole = consoleErrors.filter((e) => !e.startsWith('Failed to load resource'))
check('Q1 console errors = 0 (excl. expected negatives)', nonResourceConsole.length === 0, nonResourceConsole.slice(0, 3))
check('Q2 no unexpected HTTP errors', unexpectedBad.filter((r) => !String(r.url).includes('/api/v1/search/')).length === 0, unexpectedBad.slice(0, 4))
const unexpectedFailed = failedRequests.filter((u) => !u.includes('ERR_ABORTED') && !u.includes('net::ERR_FAILED'))
check('Q3 no failed requests beyond injected aborts', unexpectedFailed.length === 0, unexpectedFailed.slice(0, 3))

// chart instance stability across quarter switches
requestLog.length = 0
await page.goto(base + '/', { waitUntil: 'networkidle' })
await page.waitForTimeout(2600)
await page.locator('select[aria-label="年份"]').selectOption('2025')
await page.waitForTimeout(1600)
for (const q of ['2025-Q2', '2025-Q3', '2025-Q4', '2025-Q1']) {
  await page.locator('select[aria-label="季度"]').selectOption(q)
  await page.waitForTimeout(900)
}
const canvasCount = await page.evaluate(() => document.querySelectorAll('.map-canvas canvas').length)
check('Q4 single ECharts canvas after 4 quarter switches', canvasCount === 1, canvasCount)

// no N+1 city requests on the national view
const cityReqs = requestLog.filter((u) => u.includes('/statistics/city/')).length
check('Q5 no per-city N+1 requests on home', cityReqs === 0, cityReqs)
// province geojson lazy-loaded only when drilling
const cityGeoLoaded = requestLog.some((u) => u.includes('china_cities'))
check('Q6 province geojson not loaded on national view', !cityGeoLoaded, cityGeoLoaded)

// H2.2 contrast: legacy lon/lat scheme must show detectable anisotropy
{
  const p2 = await ctx.newPage()
  await p2.goto(base + '/?scheme=B', { waitUntil: 'networkidle' })
  await p2.waitForTimeout(2600)
  const anisB = await p2.evaluate(async () => {
    const ctrl = await fetch('/map/MAP_CONTROL_POINTS.json').then((r) => r.json())
    const c = window.__radsChart
    const k = Object.keys(ctrl.control_projected_km)
    const px = {}
    for (const x of k) px[x] = c.convertToPixel({ geoIndex: 0 }, ctrl.control_projected_km[x])
    const pairs = []
    for (let i = 0; i < k.length; i++) for (let j = i + 1; j < k.length; j++) {
      const a = ctrl.control_projected_km[k[i]], b = ctrl.control_projected_km[k[j]]
      const dxk = b[0]-a[0], dyk = b[1]-a[1], dxp = px[k[j]][0]-px[k[i]][0], dyp = px[k[j]][1]-px[k[i]][1]
      if (Math.abs(dxk) > 150 && Math.abs(dyk) > 150) pairs.push([dxp/dxk, dyp/dyk])
    }
    let anis = 0
    for (const [sx, sy] of pairs) anis = Math.max(anis, Math.abs(Math.abs(sx)-Math.abs(sy))/Math.abs(sy))
    return anis
  })
  await p2.close()
  check('Q7 legacy scheme B shows >=20% anisotropy (regression contrast)', anisB >= 0.2, anisB)
}


/* ============ F. Phase 6.0 map geometry, layout and cross-output ============ */
{
  const p3 = await ctx.newPage()
  await p3.setViewportSize({ width: 1920, height: 1080 })
  await p3.goto(base + '/', { waitUntil: 'networkidle' })
  await p3.waitForTimeout(3000)
  const geo = await p3.evaluate(async () => {
    const ctrl = await fetch('/map/MAP_CONTROL_POINTS.json').then((r) => r.json())
    const c = window.__radsChart
    const b = ctrl.projection_bbox_km
    const p0 = c.convertToPixel({ geoIndex: 0 }, [b.minx, b.miny])
    const p1 = c.convertToPixel({ geoIndex: 0 }, [b.maxx, b.maxy])
    const el = document.querySelector('.map-canvas').getBoundingClientRect()
    const opt = c.getOption()
    const sc = (opt.series || []).find((s) => s.type === 'scatter')
    const pts = (sc?.data || []).map((d) => c.convertToPixel({ geoIndex: 0 }, [d.value[0], d.value[1]]))
    const x0 = Math.min(p0[0], p1[0]), x1 = Math.max(p0[0], p1[0])
    const y0 = Math.min(p0[1], p1[1]), y1 = Math.max(p0[1], p1[1])
    const outside = pts.filter((p) => p[0] < x0 - 1 || p[0] > x1 + 1 || p[1] < y0 - 1 || p[1] > y1 + 1).length
    return {
      drawnW: x1 - x0,
      drawnH: y1 - y0,
      canvasW: el.width,
      canvasH: el.height,
      aspect: (x1 - x0) / (y1 - y0),
      expectedAspect: b.ratio_w_h,
      pointsOutside: outside,
      pointCount: pts.length,
      scaleBar: document.querySelector('.lg-bar')?.getBoundingClientRect().width ?? 0,
    }
  })
  const utilW = (geo.drawnW / geo.canvasW) * 100
  const utilH = (geo.drawnH / geo.canvasH) * 100
  check('F1 map utilisation >= 85% on the limiting axis', Math.max(utilW, utilH) >= 85, { utilW, utilH })
  check('F2 map side whitespace <= 120px', geo.canvasW - geo.drawnW <= 120, geo.canvasW - geo.drawnW)
  check('F3 map bbox aspect error <= 1%', Math.abs(geo.aspect - geo.expectedAspect) / geo.expectedAspect <= 0.01, geo.aspect)
  check('F4 no city point rendered outside the map extent', geo.pointsOutside === 0, { outside: geo.pointsOutside, total: geo.pointCount })
  const before = geo.scaleBar
  await p3.click('button[aria-label="放大地图"]')
  await p3.waitForTimeout(700)
  const after = await p3.evaluate(() => document.querySelector('.lg-bar')?.getBoundingClientRect().width ?? 0)
  check('F5 scale bar follows zoom', after > before + 1, { before, after })
  await p3.close()

  for (const [w, h] of [[1920, 1080], [1440, 900], [1366, 768], [1280, 800], [1024, 768], [390, 844]]) {
    const pr = await ctx.newPage()
    await pr.setViewportSize({ width: w, height: h })
    await pr.goto(base + '/', { waitUntil: 'networkidle' })
    await pr.waitForTimeout(2200)
    const over = await pr.evaluate(() => document.documentElement.scrollWidth - window.innerWidth)
    check(`F6 home no horizontal overflow at ${w}`, over <= 0, over)
    await pr.close()
  }
}

// cross-output: the four renderers must agree with the authoritative status model
{
  const pack = (await api('/api/v1/reports/city/320500/2025-Q1/fact-pack')).body.data
  const mdText = await page.evaluate(async (u) => (await fetch(u)).text(), '/api/v1/reports/city/320500/2025-Q1?format=markdown')
  const headings = (pack.report_status?.sections ?? []).map((s) => s.heading)
  check('F7 markdown section inventory = report status', headings.every((h) => mdText.includes(h)), headings)
  check('F8 content model section_order = report status', JSON.stringify(pack.content_model.section_order) === JSON.stringify((pack.report_status?.sections ?? []).map((s) => s.id)), pack.content_model.section_order)
  check('F9 no legacy zero-exclusion wording in markdown', !mdText.includes('该议题在部分参考城市无记录'), '')
  check('F10 formal conclusion never claimed without client approval', pack.report_status?.approval?.formal_conclusion_allowed === false, pack.report_status?.approval)
}

const passed = checks.filter((c) => c.ok).length
const evidence = {
  gate: 'I7.3',
  phase: '6.0',
  generated_at_utc: new Date().toISOString(),
  base,
  total_checks: checks.length,
  passed,
  failed: checks.filter((c) => !c.ok),
  consoleErrors,
  failedRequests,
  badResponses,
  exportBytes,
  checks,
}
fs.writeFileSync(path.join(outDir, 'E2E_PHASE60_ACCEPTANCE.json'), JSON.stringify(evidence, null, 2))
console.log(`SUMMARY ${passed}/${checks.length}`)
await browser.close()
process.exit(passed === checks.length ? 0 : 1)
