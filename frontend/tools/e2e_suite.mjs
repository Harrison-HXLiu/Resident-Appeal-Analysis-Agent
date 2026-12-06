/**
 * Gate F8 E2E suite: scenarios A-E, >=30 data cross-checks against the real API,
 * console/network quality, request-race behaviour. Writes JSON evidence.
 */
import { chromium } from 'playwright-core'
import fs from 'node:fs'
import path from 'node:path'

const outDir = process.argv[2]
const base = process.argv[3] || 'http://127.0.0.1:4173'
fs.mkdirSync(outDir, { recursive: true })

const exe = 'C:/Program Files/Google/Chrome/Application/chrome.exe'
const browser = await chromium.launch({ executablePath: exe, headless: true })
const ctx = await browser.newContext({ viewport: { width: 1920, height: 1080 }, acceptDownloads: true })
const page = await ctx.newPage()

const checks = []
function check(name, ok, detail) {
  checks.push({ name, ok: !!ok, detail })
  console.log((ok ? 'PASS' : 'FAIL') + ' ' + name + ' ' + (detail === undefined ? '' : JSON.stringify(detail).slice(0, 300)))
}

const consoleErrors = []
const failedRequests = []
const badResponses = []
const visited = new Set()
page.on('response', (r) => {
  if (r.status() >= 400) badResponses.push({ status: r.status(), url: r.url().slice(0, 160) })
})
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

/* ================= Scenario A: national research ================= */
await page.goto(base + '/', { waitUntil: 'networkidle' })
await page.waitForTimeout(2800)

const nat = (await api('/api/v1/statistics/national')).body.data
const kpis = await page.evaluate(() => [...document.querySelectorAll('.kpi')].map((k) => k.innerText))
check('A1 KPI statistical records = API 4,558,403', kpis[0]?.includes(nat.overview.current_identity_rows.toLocaleString('zh-CN')), kpis[0])
check('A2 KPI reportable cities = API 289', kpis[1]?.includes(String(nat.overview.distinct_reporting_city_ids)), kpis[1])
check('A3 observed range rendered', kpis[3]?.includes(nat.overview.observed_start) && kpis[3]?.includes(nat.overview.observed_end), kpis[3])

const aggAll = (await api('/api/v1/map/aggregate?group_by=city&limit=5000')).body.data.rows
const aggSum = aggAll.reduce((a, r) => a + r.messages, 0)
check('A4 scope KPI = aggregate city sum', kpis[2]?.replace(/,/g, '').includes(String(aggSum)), { ui: kpis[2], api: aggSum })

const scatterN = await page.evaluate(() => {
  const sc = window.__radsChart.getOption().series.find((s) => s.type === 'effectScatter')
  return sc.data.length
})
check('A5 map bubbles = 289 base cities', scatterN === 289, scatterN)

// quarter filter updates scope
await page.locator('.filter-bar select').first().selectOption('2025-Q4')
await page.waitForTimeout(2600)
const aggQ = (await api('/api/v1/map/aggregate?group_by=city&quarter=2025-Q4&limit=5000')).body.data.rows
const aggQSum = aggQ.reduce((a, r) => a + r.messages, 0)
const kpiQ = await page.evaluate(() => [...document.querySelectorAll('.kpi')].map((k) => k.innerText))
check('A6 quarter-filtered scope = API sum', kpiQ[2]?.replace(/,/g, '').includes(String(aggQSum)), { ui: kpiQ[2], api: aggQSum })
check('A7 scope chip shows quarter', (await text('.scope-chip'))?.includes('2025年第四季度'), await text('.scope-chip'))

// ranking top1 matches API
const top1 = (await api('/api/v1/map/aggregate?group_by=city&quarter=2025-Q4&limit=5000')).body.data.rows
  .sort((a, b) => b.messages - a.messages)[0]
const rankFirst = await page.evaluate(() => document.querySelector('.bar-list li .label')?.textContent?.trim())
const rankFirstVal = await page.evaluate(() => document.querySelector('.bar-list li .value')?.textContent?.trim())
check('A8 ranking top1 city = API', rankFirst === top1.city_name, { ui: rankFirst, api: top1.city_name })
check('A9 ranking top1 count = API', Number(String(rankFirstVal).replace(/,/g, '')) === top1.messages, rankFirstVal)

// release consistency
const ver = (await api('/api/v1/data/versions')).body
check('A10 header release chip = API release_id', (await text('.header-meta .chip'))?.includes(ver.release_id), ver.release_id)

/* ================= Scenario B: city research ================= */
await page.goto(base + '/report/320500/2025-Q1', { waitUntil: 'networkidle' })
await page.waitForTimeout(2400)
const fp = (await api('/api/v1/reports/city/320500/2025-Q1/fact-pack')).body.data

const totalCard = await text('.p-card .p-value')
check('B1 report total = fact-pack 723', num(totalCard) === fp.part1_profile.cards[0].value, { ui: totalCard, api: fp.part1_profile.cards[0].value })
const dept = await page.evaluate(() => [...document.querySelectorAll('.p-card')][2]?.innerText ?? '')
check('B2 main department = fact-pack', dept.includes(fp.part1_profile.cards[2].value), dept.slice(0, 80))

const issueCount = await page.evaluate(() => document.querySelectorAll('.bar-list li').length)
check('B3 top issues count = min(10, items)', issueCount === Math.min(10, fp.part2_top_issues.items.length), issueCount)
const firstIssue = await page.evaluate(() => document.querySelector('.bar-list li .label')?.textContent?.trim())
const firstIssueVal = await page.evaluate(() => document.querySelector('.bar-list li .value')?.textContent?.trim())
check('B4 top1 issue name = fact-pack', firstIssue === fp.part2_top_issues.items[0].l2_name, firstIssue)
check('B5 top1 issue messages = fact-pack', Number(firstIssueVal) === fp.part2_top_issues.items[0].messages, firstIssueVal)
const summary = await text('.summary-line')
check('B6 summary mentions top3', summary?.includes(fp.part2_top_issues.items[0].l2_name) && summary?.includes(fp.part2_top_issues.items[2].l2_name), summary?.slice(0, 120))

const sec3 = await page.evaluate(() => document.querySelectorAll('section.report-section')[2]?.innerText ?? '')
const feat = fp.part3_features.items[0]
const featStat = feat.statistics[fp.part3_features.primary_statistic_id]
check('B7 feature city share shown', sec3.includes((feat.city_share * 100).toFixed(2)), sec3.slice(0, 200))
check('B8 feature reference mean shown', sec3.includes((featStat.reference_share * 100).toFixed(2)), featStat.reference_share)
check('B9 feature delta shown', sec3.includes(featStat.delta_pp.toFixed(2)), featStat.delta_pp)
check('B10 PARTIAL_COHORT disclosed', sec3.includes('PARTIAL_COHORT') && sec3.includes('4 城'), sec3.slice(0, 160))
check('B11 aggregate-only voice disclosed', (await page.evaluate(() => document.body.innerText)).includes('聚合议题摘要'), true)

const chg = fp.part5_changes.items[0]
const chgText = await page.evaluate(() => document.querySelectorAll('section.report-section')[4]?.innerText ?? '')
check('B12 change item shown', chgText.includes(chg.l2_name), chgText.slice(0, 120))
check('B13 change delta shown', chgText.includes(chg.diff_pp.toFixed(2)), chg.diff_pp)
check('B14 limitations rendered', (await page.evaluate(() => document.querySelectorAll('.limits li').length)) === fp.limitations.length, fp.limitations.length)

// quarter switch within report
await page.locator('.report-toolbar select').first().selectOption('2024-Q4')
await page.waitForTimeout(2200)
check('B15 report quarter switch updates URL', page.url().includes('/report/320500/2024-Q4'), page.url())
const fp2 = (await api('/api/v1/reports/city/320500/2024-Q4/fact-pack')).body.data
const totalCard2 = await text('.p-card .p-value')
check('B16 switched report total matches API', num(totalCard2) === fp2.part1_profile.cards[0].value, { ui: totalCard2, api: fp2.part1_profile.cards[0].value })

/* ================= Scenario C: search ================= */
await page.goto(base + '/search', { waitUntil: 'networkidle' })
await page.waitForTimeout(1000)
await page.locator('.search-form input.input').first().fill('物业 收费')
await page.locator('.search-form button.primary').click()
await page.waitForTimeout(2600)
const rows1 = await page.evaluate(() => document.querySelectorAll('.result-item').length)
check('C1 fulltext returns rows', rows1 > 0, rows1)
const apiSearch = (await api('/api/v1/search/query', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ mode: 'fulltext', keyword: '物业 收费', limit: 20, offset: 0 }) })).body.data
check('C2 rows = API result length', rows1 === apiSearch.results.length, { ui: rows1, api: apiSearch.results.length })
const snippetLens = await page.evaluate(() => [...document.querySelectorAll('.r-snippet')].map((s) => s.textContent?.length ?? 0))
check('C3 snippets <= 160 chars', snippetLens.every((n) => n <= 161), Math.max(...snippetLens))

// structured + filters
await page.locator('.search-form input.input').first().fill('')
await page.locator('.search-form select').nth(2).selectOption('2025-Q4')
await page.locator('.search-form select').nth(0).isDisabled() // mode select disabled without keyword
check('C4 mode select disabled for structured', await page.locator('.search-form select').nth(0).isDisabled(), true)
await page.locator('.search-form button.primary').click()
await page.waitForTimeout(2600)
const totalText = await text('.results-panel .panel-sub')
const apiStruct = (await api('/api/v1/search/query', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ mode: 'structured', filters: { quarter_effective: '2025-Q4' }, limit: 20, offset: 0 }) })).body.data
check('C5 structured total = API total', totalText?.includes(apiStruct.total.toLocaleString('zh-CN')), { ui: totalText, api: apiStruct.total })

// pagination
await page.locator('.pager button', { hasText: '下一页' }).click()
await page.waitForTimeout(2200)
check('C6 pagination next page changes range', (await text('.results-panel .panel-sub'))?.includes('21–40'), await text('.results-panel .panel-sub'))
const apiPage2 = (await api('/api/v1/search/query', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ mode: 'structured', filters: { quarter_effective: '2025-Q4' }, limit: 20, offset: 20 }) })).body.data
check('C7 page2 total consistent', apiPage2.total === apiStruct.total, { p1: apiStruct.total, p2: apiPage2.total })

/* ================= Scenario D: export ================= */
await page.goto(base + '/report/320500/2025-Q1', { waitUntil: 'networkidle' })
await page.waitForTimeout(2000)
const dlP = page.waitForEvent('download', { timeout: 45000 }).catch(() => null)
await page.locator('button', { hasText: '导出 Markdown' }).click()
const dl = await dlP
let exportInfo = null
if (dl) {
  const file = path.join(outDir, 'export_' + (await dl.suggestedFilename()))
  await dl.saveAs(file)
  const bytes = fs.statSync(file).size
  const note = await text('.note.small')
  exportInfo = { file: path.basename(file), bytes, note: note?.slice(0, 120) }
  check('D1 export download > 1000 bytes', bytes > 1000, bytes)
  check('D2 export note shows sha256', note?.includes('sha256'), note)
} else {
  check('D1 export download > 1000 bytes', false, 'no download event')
  check('D2 export note shows sha256', false, '')
}

/* ================= Scenario E: edge cases ================= */
await page.goto(base + '/report/999999/2025-Q1', { waitUntil: 'networkidle' }).catch(() => {})
await page.waitForTimeout(1600)
const edgeText = await page.evaluate(() => document.body.innerText)
check('E1 unknown city shows controlled error', /未找到|暂无|重试/.test(edgeText), edgeText.slice(0, 120))

await page.goto(base + '/report/623000/2020-Q1', { waitUntil: 'networkidle' })
await page.waitForTimeout(1800)
const smallChip = await text('.period-line')
check('E2 small-sample city renders level chip', (smallChip ?? '').includes('样本不足'), smallChip)

// rapid quarter switching race
await page.goto(base + '/', { waitUntil: 'networkidle' })
await page.waitForTimeout(2200)
const qsel = page.locator('.filter-bar select').first()
await qsel.selectOption('2025-Q2')
await qsel.selectOption('2025-Q3')
await qsel.selectOption('2025-Q1')
await page.waitForTimeout(3200)
const chip = await text('.scope-chip')
const kpiRace = await page.evaluate(() => [...document.querySelectorAll('.kpi')].map((k) => k.innerText))
const apiQ1 = (await api('/api/v1/map/aggregate?group_by=city&quarter=2025-Q1&limit=5000')).body.data.rows.reduce((a, r) => a + r.messages, 0)
check('E3 race: final quarter chip correct', chip?.includes('2025年第一季度'), chip)
check('E4 race: final KPI not stale', kpiRace[2]?.replace(/,/g, '').includes(String(apiQ1)), { ui: kpiRace[2], api: apiQ1 })

// browser back/forward
await page.goBack()
await page.waitForTimeout(1500)
const backUrl = page.url()
check('E5 back navigation works', visited.has(backUrl) && backUrl !== base + '/', backUrl)
await page.goForward()
await page.waitForTimeout(1200)
check('E6 forward navigation works', visited.has(page.url()) && page.url().includes('q=2025-Q1'), page.url())

/* ================= quality ================= */
const unexpectedBad = badResponses.filter((r) => !r.url.includes('999999'))
const nonResourceConsole = consoleErrors.filter((e) => !e.startsWith('Failed to load resource'))
check('Q1 console errors = 0 (excl. expected 404 probe)', nonResourceConsole.length === 0, nonResourceConsole.slice(0, 3))
check('Q2 no unexpected HTTP errors', unexpectedBad.length === 0, unexpectedBad.slice(0, 4))
const unexpectedFailed = failedRequests.filter((u) => !u.includes('ERR_ABORTED'))
check('Q3 no failed requests (excl. intentional aborts)', unexpectedFailed.length === 0, unexpectedFailed.slice(0, 3))

const passed = checks.filter((c) => c.ok).length
const evidence = {
  gate: 'F8',
  generated_at_utc: new Date().toISOString(),
  base,
  total_checks: checks.length,
  passed,
  failed: checks.filter((c) => !c.ok),
  consoleErrors,
  failedRequests,
  badResponses,
  exportInfo,
  checks,
}
fs.writeFileSync(path.join(outDir, 'F8_E2E_ACCEPTANCE.json'), JSON.stringify(evidence, null, 2))
console.log(`SUMMARY ${passed}/${checks.length}`)
await browser.close()
process.exit(passed === checks.length ? 0 : 1)
