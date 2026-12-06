/**
 * Round-1 interaction walk: hover, province drill, filters, search, export,
 * print preview, mobile. Captures screenshots + console errors + timings.
 */
import { chromium } from 'playwright-core'
import fs from 'node:fs'
import path from 'node:path'

const outDir = process.argv[2]
const base = process.argv[3] || 'http://127.0.0.1:5173'
fs.mkdirSync(outDir, { recursive: true })
const report = { consoleErrors: [], steps: [] }
const exe = 'C:/Program Files/Google/Chrome/Application/chrome.exe'

const browser = await chromium.launch({ executablePath: exe, headless: true })
const ctx = await browser.newContext({ viewport: { width: 1920, height: 1080 }, acceptDownloads: true })
const page = await ctx.newPage()
page.on('console', (m) => {
  if (m.type() === 'error') report.consoleErrors.push(m.text().slice(0, 240))
})
page.on('pageerror', (e) => report.consoleErrors.push('PAGEERROR ' + String(e).slice(0, 240)))

async function shot(name, opts = {}) {
  const file = path.join(outDir, name + '.png')
  await page.screenshot({ path: file, ...opts })
  console.log('shot', name)
}

// 1. home + hover a big bubble (Qingdao ~ east coast)
await page.goto(base + '/', { waitUntil: 'networkidle' })
await page.waitForTimeout(2500)
const box = await page.locator('.map-canvas').boundingBox()
const toPage = async (lng, lat) => {
  const px = await page.evaluate(([lo, la]) => {
    const p = window.__radsChart.convertToPixel({ geoIndex: 0 }, [lo, la])
    return p
  }, [lng, lat])
  return { x: box.x + px[0], y: box.y + px[1] }
}
if (box) {
  const hz = await toPage(119.49, 29.87)
  await page.mouse.move(hz.x, hz.y)
  await page.waitForTimeout(1500)
  const qd = await toPage(120.22, 36.32)
  await page.mouse.move(qd.x, qd.y)
  await page.waitForTimeout(1500)
}
await shot('30_hover_city', { clip: box ?? undefined })
const tipText = await page.evaluate(() => document.querySelector('.map-canvas')?.innerText ?? '')

// 2. drill Zhejiang via deep link (validates URL state)
await page.goto(base + '/?prov=330000', { waitUntil: 'networkidle' })
await page.waitForTimeout(2500)
await shot('31_province_drill')
const drillCrumb = await page.evaluate(() => document.querySelector('.crumb')?.innerText ?? '')

// 3. click a city bubble (Jinhua 330700) and confirm navigation to report
const box2 = await page.locator('.map-canvas').boundingBox()
let clickNav = ''
if (box2) {
  const jh = await page.evaluate(() => window.__radsChart.convertToPixel({ geoIndex: 0 }, [119.65, 29.08]))
  await page.mouse.click(box2.x + jh[0], box2.y + jh[1])
  await page.waitForTimeout(2500)
  clickNav = page.url()
}
await page.goto(base + '/', { waitUntil: 'networkidle' })
await page.waitForTimeout(2000)

// 4. quarter filter -> 2025-Q4 via select
const qsel = page.locator('.filter-bar select').first()
await qsel.selectOption({ label: '2025年第四季度' })
await page.waitForTimeout(2500)
await shot('32_quarter_filter')

// 5. search flow
await page.goto(base + '/search', { waitUntil: 'networkidle' })
await page.waitForTimeout(800)
await page.locator('.search-form input.input').first().fill('物业 收费')
const selects = page.locator('.search-form select')
await selects.nth(1).selectOption("320500") // city selector (0=method,1=city? order: 检索方式, 城市, 季度)
await page.waitForTimeout(200)
await page.locator('button.primary', { hasText: '开始检索' }).click()
await page.waitForTimeout(2500)
await shot('33_search_results')
const searchMeta = await page.evaluate(() => document.querySelector('.results-panel .panel-sub')?.textContent ?? '')

// 6. report + export
await page.goto(base + '/report/320500/2025-Q1', { waitUntil: 'networkidle' })
await page.waitForTimeout(2000)
const dlPromise = page.waitForEvent('download', { timeout: 45000 }).catch(() => null)
await page.locator('button', { hasText: '导出 Markdown' }).click()
const dl = await dlPromise
let dlInfo = null
if (dl) {
  const p = path.join(outDir, '_download_' + (await dl.suggestedFilename()))
  await dl.saveAs(p)
  dlInfo = { file: path.basename(p), bytes: fs.statSync(p).size }
}
await page.waitForTimeout(600)
await shot('34_report_export')

// 7. print preview
await page.emulateMedia({ media: 'print' })
await page.waitForTimeout(600)
await shot('35_print_preview', { fullPage: true })
await page.emulateMedia({ media: 'screen' })

// 8. mobile
const mob = await ctx.newPage()
await mob.setViewportSize({ width: 390, height: 844 })
await mob.goto(base + '/', { waitUntil: 'networkidle' })
await mob.waitForTimeout(2500)
await mob.screenshot({ path: path.join(outDir, '36_mobile_home.png') })
await mob.goto(base + '/report/320500/2025-Q1', { waitUntil: 'networkidle' })
await mob.waitForTimeout(1500)
await mob.screenshot({ path: path.join(outDir, '37_mobile_report.png'), fullPage: true })
await mob.close()

report.steps.push({ tipText: tipText.slice(0, 500), drillCrumb, clickNav, searchMeta, dlInfo })
fs.writeFileSync(path.join(outDir, 'round1_interactions.json'), JSON.stringify(report, null, 2))
await browser.close()
console.log('DONE', JSON.stringify({ errors: report.consoleErrors.length, dlInfo }))
