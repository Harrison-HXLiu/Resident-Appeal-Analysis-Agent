/**
 * Phase 5.4 iteration screenshot runner. Usage:
 *   node tools/round_shots.mjs <outDir> [baseUrl] [tag]
 */
import { chromium } from 'playwright-core'
import fs from 'node:fs'
import path from 'node:path'

const outDir = process.argv[2] || 'shots_round'
const base = process.argv[3] || 'http://127.0.0.1:5173'
const tag = process.argv[4] || ''
fs.mkdirSync(outDir, { recursive: true })

const exe = 'C:/Program Files/Google/Chrome/Application/chrome.exe'
const browser = await chromium.launch({ executablePath: exe, headless: true })
const errors = []

async function newPage(w = 1920, h = 1080) {
  const page = await browser.newPage({ viewport: { width: w, height: h }, deviceScaleFactor: 1 })
  page.on('pageerror', (e) => errors.push('PAGEERROR ' + String(e).slice(0, 200)))
  page.on('console', (m) => {
    if (m.type() === 'error') errors.push('CONSOLE ' + m.text().slice(0, 200))
  })
  return page
}

async function snap(page, name, opts = {}) {
  await page.waitForTimeout(opts.wait ?? 2400)
  await page.screenshot({ path: path.join(outDir, name + '.png'), fullPage: !!opts.full })
  console.log('shot', name)
}

let page = await newPage()
await page.goto(base + '/', { waitUntil: 'networkidle', timeout: 90000 })
await snap(page, '01_home_cumulative_1920')

await page.goto(base + '/?q=2025-Q1', { waitUntil: 'networkidle', timeout: 90000 })
await snap(page, '02_home_2025Q1_1920')

// hover Qingdao on cumulative map
await page.goto(base + '/', { waitUntil: 'networkidle', timeout: 90000 })
await page.waitForTimeout(3000)
try {
  const pt = await page.evaluate(() => {
    const c = window.__radsChart
    if (!c) return null
    const px = c.convertToPixel({ geoIndex: 0 }, [120.38, 36.07])
    const rect = c.getDom().getBoundingClientRect()
    return px ? { x: rect.left + px[0], y: rect.top + px[1] } : null
  })
  if (pt) {
    await page.mouse.move(pt.x, pt.y)
    await page.waitForTimeout(1500)
    await page.mouse.move(pt.x + 1, pt.y + 1)
    await page.waitForTimeout(900)
  }
} catch (e) {
  console.log('HOVER FAIL', String(e).slice(0, 200))
}
await page.screenshot({ path: path.join(outDir, '03_hover_qingdao.png') })
console.log('shot 03_hover_qingdao')

// province drill zhejiang
await page.goto(base + '/?prov=330000', { waitUntil: 'networkidle', timeout: 90000 })
await snap(page, '04_province_zhejiang_1920', { wait: 2800 })

// elongated province inner mongolia
await page.goto(base + '/?prov=150000', { waitUntil: 'networkidle', timeout: 90000 })
await snap(page, '05_province_neimenggu_1920', { wait: 2800 })

// report
await page.goto(base + '/report/320500/2025-Q1', { waitUntil: 'networkidle', timeout: 90000 })
await page.waitForTimeout(3200)
await page.screenshot({ path: path.join(outDir, '06_report_suzhou_viewport.png') })
await page.screenshot({ path: path.join(outDir, '07_report_suzhou_full.png'), fullPage: true })
console.log('shot 06/07 report')
for (const [anchor, name] of [
  ['最关注的十大问题', '08_report_top10'],
  ['本市特色', '09_report_features'],
  ['本季变化', '10_report_changes'],
]) {
  try {
    const el = page.locator(`text=${anchor}`).first()
    await el.scrollIntoViewIfNeeded()
    await page.waitForTimeout(700)
    const sec = el.locator('xpath=ancestor::section[1]').first()
    await sec.screenshot({ path: path.join(outDir, name + '.png') })
    console.log('shot', name)
  } catch (e) {
    console.log('SECTION FAIL', name, String(e).slice(0, 140))
  }
}

// print preview + real PDF
try {
  await page.emulateMedia({ media: 'print' })
  await page.waitForTimeout(800)
  await page.screenshot({ path: path.join(outDir, '11_print_preview.png'), fullPage: true })
  console.log('shot 11_print_preview')
  await page.emulateMedia({ media: 'screen' })
} catch (e) {
  console.log('PRINT FAIL', String(e).slice(0, 140))
}

// search
await page.goto(base + '/search', { waitUntil: 'networkidle', timeout: 90000 })
await snap(page, '12_search_idle_1920')
try {
  await page.locator('input').first().fill('物业 收费')
  await page.locator('button:has-text("开始检索")').click()
  await snap(page, '13_search_results_1920', { wait: 2800 })
} catch (e) {
  console.log('SEARCH FAIL', String(e).slice(0, 160))
}

// cities + notes
await page.goto(base + '/cities', { waitUntil: 'networkidle', timeout: 90000 })
await snap(page, '14_cities_1920')
await page.goto(base + '/notes', { waitUntil: 'networkidle', timeout: 90000 })
await snap(page, '15_notes_1920')

await page.close()
await browser.close()
if (errors.length) {
  console.log('CONSOLE_ERRORS ' + errors.length)
  for (const e of errors.slice(0, 20)) console.log(' ', e)
} else console.log('CONSOLE_ERRORS 0')
console.log('DONE', tag)
