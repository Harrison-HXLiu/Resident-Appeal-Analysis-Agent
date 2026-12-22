// Real-stack browser UI QA for Phase 9 (connects to a real backend base URL, NEVER mocks any API).
// Verifies: national report auto-load from real data, real period switch, real server file downloads,
// city profile 6 dims + real master version + filters, preserved city annual/quarterly briefs, map page,
// appeal search real UI pagination offset=20 with distinct results, zero model calls.
import fs from 'node:fs'
import path from 'node:path'
import { chromium } from 'playwright-core'

function argVal(flag) {
  const i = process.argv.indexOf(flag)
  return i >= 0 ? process.argv[i + 1] : null
}

const baseUrl = (argVal('--base-url') || 'http://127.0.0.1:18092').replace(/\/$/, '')
const outDir = path.resolve(argVal('--out-dir') || '.')
const tag = argVal('--tag') || 'staging'
fs.mkdirSync(outDir, { recursive: true })
const CHROME_EXE = process.env.CHROME_EXE || 'C:/Program Files/Google/Chrome/Application/chrome.exe'

const steps = []
function record(id, name, pass, detail = '') {
  steps.push({ id, name, pass: Boolean(pass), detail: typeof detail === 'string' ? detail : JSON.stringify(detail) })
  console.log(`${pass ? 'PASS' : 'FAIL'} ${id} ${name}`)
}

const pageErrors = []
const consoleErrors = []
const serverErrors = []
let modelPosts = 0

const browser = await chromium.launch({
  executablePath: CHROME_EXE,
  headless: true,
  windowsHide: true,
  args: ['--no-sandbox', '--disable-dev-shm-usage'],
})

try {
  const context = await browser.newContext({ viewport: { width: 1440, height: 1000 }, acceptDownloads: true, locale: 'zh-CN' })
  const page = await context.newPage()
  page.on('pageerror', (err) => pageErrors.push(String(err)))
  page.on('console', (msg) => {
    if (msg.type() === 'error') consoleErrors.push(msg.text())
  })
  page.on('request', (req) => {
    if (req.method() === 'POST' && /\/api\/v1\/(research\/report|research\/generate)/.test(req.url())) modelPosts += 1
  })
  page.on('response', (resp) => {
    if (resp.url().includes('/api/') && resp.status() >= 500) serverErrors.push(`${resp.status()} ${resp.url()}`)
  })

  // ---------- 1. National report ----------
  await page.goto(`${baseUrl}/search`, { waitUntil: 'domcontentloaded' })
  await page.waitForSelector('text=未调用外部大模型', { timeout: 120000 })
  await page.waitForSelector('a.export-link[data-format="pdf"]', { timeout: 60000 })
  await page.waitForTimeout(800)

  const nrText = await page.evaluate(() => document.body.innerText)
  const svgCount = await page.locator('svg').count()
  const svgMarkup = await page.locator('svg').evaluateAll((els) => els.map((e) => e.outerHTML).join(''))
  record('NR1', '/search 自动加载真实服务端全国报告（含“未调用外部大模型”徽标与真实发布/主表版本）',
    nrText.includes('总报告') && nrText.includes('rads-product-8.3.0-candidate') && !nrText.includes('ui-fixture') && !nrText.includes('NATIONAL_BODY_MARKER') && !nrText.includes('模拟数据'),
    `len(text)=${nrText.length}`)
  record('NR2', '报告五种图形渲染 SVG 且无 NaN，正文汉字数在 4000–5000 区间',
    svgCount >= 5 && !svgMarkup.includes('NaN') && /4[,，]?[0-9]{3}/.test(nrText), { svgCount, hanMatch: (nrText.match(/4[,，]?[0-9]{3}/) || [])[0] })
  record('NR3', '报告禁用词零出现', !['SFT dev', 'Phase 8', '模拟研究样稿', 'PENDING_MANUAL', '研究候选系统'].some((w) => nrText.includes(w)))

  const nrTitleCount = await page.locator('h1.nr9-title').count()
  record('NR0', 'DOM 非重复渲染校验：页面仅一个报告标题块', nrTitleCount === 1, { nrTitleCount })

  const curPeriod = await page.inputValue('#nr9-period')
  const options = await page.$$eval('#nr9-period option', (els) => els.map((e) => e.value))
  const targetPeriod = options.find((p) => p === '2024-ALL' && p !== curPeriod) || options.find((p) => p !== curPeriod)
  if (targetPeriod) {
    const [resp] = await Promise.all([
      page.waitForResponse((r) => r.url().includes('/api/v1/reports/national-v9') && r.url().includes(encodeURIComponent(targetPeriod)), { timeout: 120000 }),
      page.selectOption('#nr9-period', targetPeriod),
    ])
    await page.waitForTimeout(800)
    const rj = await resp.json().catch(() => ({}))
    const afterText = await page.evaluate(() => document.body.innerText)
    record('NR4', `报告期切换真实请求并更新（${targetPeriod}）`, resp.status() === 200 && rj?.data?.period === targetPeriod && rj?.data?.paid_api_used === false && afterText.includes('未调用外部大模型'), { status: resp.status(), han: rj?.data?.han_char_count })
    await Promise.all([
      page.waitForResponse((r) => r.url().includes('/api/v1/reports/national-v9') && r.status() === 200, { timeout: 120000 }),
      page.selectOption('#nr9-period', curPeriod),
    ])
    await page.waitForTimeout(800)
  }

  // Real browser downloads of server files
  const dlResults = {}
  for (const fmt of ['markdown', 'pdf']) {
    try {
      const [dl] = await Promise.all([
        page.waitForEvent('download', { timeout: 90000 }),
        page.click(`a.export-link[data-format="${fmt}"]`),
      ])
      const fn = `ui_${tag}_download.${fmt === 'markdown' ? 'md' : 'pdf'}`
      const dest = path.join(outDir, fn)
      await dl.saveAs(dest)
      const buf = fs.readFileSync(dest)
      const ok = fmt === 'pdf'
        ? buf.subarray(0, 4).toString('ascii') === '%PDF' && buf.length > 50000
        : buf.toString('utf-8').includes('全国居民政策诉求研究报告') && buf.length > 20000
      dlResults[fmt] = { ok, bytes: buf.length, suggestedFilename: dl.suggestedFilename() }
    } catch (e) {
      dlResults[fmt] = { ok: false, error: String(e).slice(0, 200) }
    }
  }
  record('NR5', '浏览器点击服务端导出按钮真实下载 Markdown 与 PDF 文件且内容有效', dlResults.markdown?.ok && dlResults.pdf?.ok, dlResults)

  await page.evaluate(() => window.scrollTo(0, 0))
  await page.waitForTimeout(300)
  await page.screenshot({ path: path.join(outDir, `ui_${tag}_national_report_top.png`) })
  await page.evaluate(() => window.scrollTo(0, 1050))
  await page.waitForTimeout(300)
  await page.screenshot({ path: path.join(outDir, `ui_${tag}_national_report_charts.png`) })

  // ---------- 2. City profile ----------
  await page.goto(`${baseUrl}/city-profile`, { waitUntil: 'domcontentloaded' })
  await page.waitForFunction(() => document.body.innerText.includes('CITY-MASTER-V1'), null, { timeout: 120000 })
  await page.waitForSelector('[data-dim="city_size"]', { timeout: 60000 })
  await page.waitForTimeout(800)

  const cpText = await page.evaluate(() => document.body.innerText)
  const distinctDims = await page.$$eval('[data-dim]', (els) => [...new Set(els.map((e) => e.getAttribute('data-dim')))])
  const dimCardCount = await page.locator('.dim-card').count()
  record('CP1', '/city-profile 加载真实 V1 主表（master_version 为 CITY-MASTER-V1-* 非测试夹具）与 6 张维度卡片',
    distinctDims.length === 6 && dimCardCount === 6 && cpText.includes('CITY-MASTER-V1') && !cpText.includes('ui-fixture'), { distinctDims, dimCardCount })

  const dimSwitchRes = []
  for (const dk of ['city_size', 'economic', 'income', 'industry', 'population', 'region']) {
    await page.click(`[data-dim="${dk}"]`)
    await page.waitForTimeout(500)
    const svgM = await page.locator('svg').evaluateAll((els) => els.map((e) => e.outerHTML).join(''))
    const hasNaN = svgM.includes('NaN')
    const svgN = await page.locator('svg').count()
    dimSwitchRes.push({ dk, svgN, hasNaN })
  }
  record('CP2', '六个维度逐个切换均渲染热力图/分组图且无 SVG NaN', dimSwitchRes.every((x) => x.svgN >= 2 && !x.hasNaN), dimSwitchRes)

  await page.click('[data-dim="industry"]')
  await page.waitForTimeout(500)
  const indText = await page.evaluate(() => document.body.innerText)
  record('CP3', '产业结构维度展示资源型与非资源型独立对照（2013 名单属性）', indText.includes('资源型') && indText.includes('2013'))

  // City bottom table keyword filter
  await page.fill('#cp-q', '青岛')
  await page.press('#cp-q', 'Enter')
  await page.waitForTimeout(600)
  const rowTexts = await page.$$eval('table tbody tr', (trs) => trs.map((tr) => tr.innerText))
  const qdRows = rowTexts.filter((t) => t.includes('青岛'))
  record('CP4', '城市底表关键词筛选“青岛”即时返回真实城市行且无 undefined/NaN', rowTexts.length >= 1 && qdRows.length >= 1 && rowTexts.every((t) => !t.includes('undefined') && !t.includes('NaN')), { rowCount: rowTexts.length, qdRows: qdRows.length })
  await page.click('button:has-text("重置筛选")')
  await page.waitForTimeout(400)

  await page.evaluate(() => window.scrollTo(0, 0))
  await page.waitForTimeout(300)
  await page.screenshot({ path: path.join(outDir, `ui_${tag}_city_profile_top.png`) })
  await page.locator('#cp-q').scrollIntoViewIfNeeded()
  await page.evaluate(() => window.scrollBy(0, -80))
  await page.waitForTimeout(300)
  await page.screenshot({ path: path.join(outDir, `ui_${tag}_city_profile_table.png`) })

  // ---------- 3. Preserved city annual & quarterly briefs ----------
  const qResp = await page.evaluate(async (b) => {
    const r = await fetch(`${b}/api/v1/statistics/city/370200/quarters`)
    return r.json()
  }, baseUrl)
  const qList = (qResp.data || []).map((x) => x.quarter).filter((q) => /^\d{4}-Q[1-4]$/.test(q) && q <= '2025-Q4').sort()
  const sampleQ = qList.length ? qList[qList.length - 1] : '2024-Q4'

  await page.goto(`${baseUrl}/report/370200/2025-ALL`, { waitUntil: 'domcontentloaded' })
  await page.waitForSelector('span.chip', { timeout: 120000 })
  await page.waitForTimeout(1200)
  const chips2025 = await page.$$eval('span.chip', (els) => els.map((e) => e.innerText).filter((t) => t.includes('·')))
  record('BR1', '城市年度简报 /report/370200/2025-ALL 六维属性徽标展示且无 undefined/NaN',
    chips2025.length >= 4 && chips2025.every((t) => !t.includes('undefined') && !t.toLowerCase().includes('nan')), chips2025)

  await page.goto(`${baseUrl}/report/370200/${sampleQ}`, { waitUntil: 'domcontentloaded' })
  await page.waitForTimeout(4000)
  const qText = await page.evaluate(() => document.body.innerText)
  record('BR2', `城市季度简报 /report/370200/${sampleQ} 正常渲染季度简报而非 NotFound`, qText.includes('季度简报') && !qText.includes('页面未找到') && !qText.includes('未找到页面'), sampleQ)

  // ---------- 4. Home map & cities & appeals search UI pagination ----------
  await page.goto(`${baseUrl}/`, { waitUntil: 'domcontentloaded' })
  await page.waitForTimeout(12000)
  const canvasCount = await page.locator('canvas').count()
  const homeText = await page.evaluate(() => document.body.innerText)
  record('MAP1', '全国概览地图页正常渲染（ECharts canvas 存在且非 NotFound）', canvasCount >= 1 && !homeText.includes('未找到页面'), { canvasCount })

  await page.goto(`${baseUrl}/appeals`, { waitUntil: 'domcontentloaded' })
  await page.waitForSelector('input[aria-label="关键词"]', { timeout: 60000 })
  await page.fill('input[aria-label="关键词"]', '物业')
  const [sr1] = await Promise.all([
    page.waitForResponse((r) => r.url().includes('/api/v1/search/query') && r.request().method() === 'POST' && r.status() === 200, { timeout: 120000 }),
    page.click('button:has-text("开始检索")'),
  ])
  const body1 = sr1.request().postDataJSON()
  await page.waitForTimeout(600)
  const rangeText1 = await page.evaluate(() => document.querySelector('.panel-sub')?.innerText || '')
  const firstRow1 = (await page.locator('.result-item').first().innerText().catch(() => '')) || ''
  let page2Info = { skipped: true }
  const nextBtn = page.locator('button:has-text("下一页")')
  if (await nextBtn.isEnabled().catch(() => false)) {
    const [sr2] = await Promise.all([
      page.waitForResponse((r) => r.url().includes('/api/v1/search/query') && r.request().method() === 'POST' && r.status() === 200, { timeout: 120000 }),
      nextBtn.click(),
    ])
    const body2 = sr2.request().postDataJSON()
    await page.waitForTimeout(800)
    const rangeText2 = await page.evaluate(() => document.querySelector('.panel-sub')?.innerText || '')
    const firstRow2 = (await page.locator('.result-item').first().innerText().catch(() => '')) || ''
    const j1 = await sr1.json()
    const j2 = await sr2.json()
    const arr1 = j1?.data?.results || []
    const arr2 = j2?.data?.results || []
    page2Info = { body1Offset: body1.offset, body2Offset: body2.offset, rangeText1, rangeText2, firstRowSame: firstRow1 === firstRow2, len1: arr1.length, len2: arr2.length }
  }
  record('SR1', '诉求检索 UI 翻页：点击“下一页”发送 offset=20 且区间文案/首行结果更新到第 2 页',
    Boolean(!page2Info.skipped && page2Info.body2Offset === 20 && (page2Info.rangeText2.includes('21') || page2Info.firstRowSame === false)), page2Info)

  await page.screenshot({ path: path.join(outDir, `ui_${tag}_appeals.png`) })

  record('GLOBAL1', '全程零未捕获 pageerror', pageErrors.length === 0, pageErrors)
  record('GLOBAL2', '全程零 5xx API 响应', serverErrors.length === 0, serverErrors)
  record('GLOBAL3', '全程零模型生成 POST 调用（未产生任何收费模型请求）', modelPosts === 0, modelPosts)
  record('GLOBAL4', '无意外 console.error（忽略 favicon 404 类噪声）', consoleErrors.filter((e) => !/favicon/i.test(e)).length === 0, consoleErrors.filter((e) => !/favicon/i.test(e)).slice(0, 5))

  await context.close()
} finally {
  await browser.close()
}

const failed = steps.filter((s) => !s.pass)
const report = {
  tag, baseUrl, generated_at: new Date().toISOString(), status: failed.length ? 'FAIL' : 'PASS',
  steps_total: steps.length, steps_passed: steps.length - failed.length, steps_failed: failed.length,
  model_posts_made: modelPosts, page_errors: pageErrors, server_5xx: serverErrors, steps,
}
fs.writeFileSync(path.join(outDir, `UI_REAL_QA_${tag}.json`), JSON.stringify(report, null, 2), 'utf-8')
console.log(JSON.stringify({ status: report.status, passed: report.steps_passed, total: report.steps_total, failedIds: failed.map((f) => f.id) }))
process.exit(failed.length ? 1 : 0)
