/**
 * Phase 5.4 G0.3 baseline screenshots of the deployed v5.3.0 frontend.
 * Usage: node tools/g0_baseline.mjs <outDir> [baseUrl]
 */
import { chromium } from 'playwright-core'
import fs from 'node:fs'
import path from 'node:path'

const outDir = process.argv[2] || 'shots_g0'
const base = process.argv[3] || 'http://127.0.0.1:8082'
fs.mkdirSync(outDir, { recursive: true })

const exe = 'C:/Program Files/Google/Chrome/Application/chrome.exe'
const browser = await chromium.launch({ executablePath: exe, headless: true })

async function newPage(w = 1920, h = 1080) {
  const page = await browser.newPage({ viewport: { width: w, height: h }, deviceScaleFactor: 1 })
  page.on('pageerror', (e) => console.log('PAGEERROR', String(e).slice(0, 200)))
  return page
}

async function shot(page, name, opts = {}) {
  const file = path.join(outDir, name + '.png')
  await page.waitForTimeout(opts.wait ?? 2200)
  await page.screenshot({ path: file, fullPage: !!opts.full })
  console.log('shot', name)
}

// --- national cumulative map ---
let page = await newPage()
await page.goto(base + '/', { waitUntil: 'networkidle', timeout: 90000 })
await page.waitForTimeout(2600)
await shot(page, '01_home_cumulative_1920', { wait: 600 })

// --- quarter map 2025-Q1 ---
await page.goto(base + '/?q=2025-Q1', { waitUntil: 'networkidle', timeout: 90000 })
await shot(page, '02_home_2025Q1_1920')

// --- city hover (Qingdao) on cumulative map ---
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
    await page.waitForTimeout(1600)
    await page.mouse.move(pt.x, pt.y)
    await page.waitForTimeout(900)
  } else console.log('HOVER no pixel')
} catch (e) {
  console.log('HOVER FAIL', String(e).slice(0, 200))
}
await page.screenshot({ path: path.join(outDir, '03_city_hover_qingdao.png') })
console.log('shot 03_city_hover_qingdao')

// --- province drill Zhejiang ---
await page.goto(base + '/?prov=330000', { waitUntil: 'networkidle', timeout: 90000 })
await shot(page, '04_province_zhejiang_1920', { wait: 2800 })

// --- Suzhou brief ---
await page.goto(base + '/report/320500/2025-Q1', { waitUntil: 'networkidle', timeout: 90000 })
await page.waitForTimeout(3200)
await page.screenshot({ path: path.join(outDir, '05_suzhou_brief_viewport.png') })
console.log('shot 05_suzhou_brief_viewport')
await page.screenshot({ path: path.join(outDir, '06_suzhou_brief_full.png'), fullPage: true })
console.log('shot 06_suzhou_brief_full')

// section elements (best-effort by text headings)
for (const [anchor, name] of [
  ['最关注的十大问题', '07_top10'],
  ['本市特色', '08_features'],
  ['本季变化', '09_changes'],
]) {
  try {
    const el = page.locator(`text=${anchor}`).first()
    await el.scrollIntoViewIfNeeded()
    await page.waitForTimeout(500)
    const sec = await el.locator('xpath=ancestor::section[1]').first()
    await sec.screenshot({ path: path.join(outDir, name + '.png') })
    console.log('shot', name)
  } catch (e) {
    console.log('SECTION FAIL', name, String(e).slice(0, 160))
  }
}

// --- print preview of Suzhou brief ---
try {
  await page.emulateMedia({ media: 'print' })
  await page.waitForTimeout(700)
  await page.screenshot({ path: path.join(outDir, '10_print_preview.png'), fullPage: true })
  console.log('shot 10_print_preview')
  await page.emulateMedia({ media: 'screen' })
} catch (e) {
  console.log('PRINT FAIL', String(e).slice(0, 160))
}

// --- search page with results ---
await page.goto(base + '/search', { waitUntil: 'networkidle', timeout: 90000 })
await shot(page, '11_search_empty_1920')
try {
  await page.locator('input[type="text"], input[type="search"], input:not([type])').first().fill('物业 收费')
  await page.locator('button:has-text("检索"), button:has-text("搜索")').first().click()
  await shot(page, '12_search_results_1920', { wait: 2600 })
} catch (e) {
  console.log('SEARCH FAIL', String(e).slice(0, 200))
}

// --- cities page ---
await page.goto(base + '/cities', { waitUntil: 'networkidle', timeout: 90000 })
await shot(page, '13_cities_1920')

// --- notes page ---
await page.goto(base + '/notes', { waitUntil: 'networkidle', timeout: 90000 })
await shot(page, '14_notes_1920')

await page.close()
await browser.close()
console.log('DONE')
