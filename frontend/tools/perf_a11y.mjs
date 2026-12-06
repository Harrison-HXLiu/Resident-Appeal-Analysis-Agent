/**
 * G10 performance + accessibility probes against the deployed app.
 * Usage: node tools/perf_a11y.mjs <outJson> [baseUrl]
 */
import { chromium } from 'playwright-core'
import fs from 'node:fs'

const outJson = process.argv[2] || 'perf.json'
const base = process.argv[3] || 'http://127.0.0.1:8082'

const exe = 'C:/Program Files/Google/Chrome/Application/chrome.exe'
const browser = await chromium.launch({ executablePath: exe, headless: true })
const page = await browser.newPage({ viewport: { width: 1440, height: 900 } })

const rows = []
async function measure(name, fn) {
  const t0 = Date.now()
  await fn()
  rows.push({ name, ms: Date.now() - t0 })
}

// home first load: timing + map draw
await page.goto(base + '/', { waitUntil: 'networkidle' })
const nav = await page.evaluate(() => {
  const n = performance.getEntriesByType('navigation')[0]
  return { domContentLoaded: Math.round(n.domContentLoadedEventEnd), load: Math.round(n.loadEventEnd), transferKB: Math.round((n.transferSize || 0) / 1024) }
})
let mapDraw = 0
{
  const t0 = Date.now()
  await page.waitForFunction(() => {
    const c = window.__radsChart
    if (!c) return false
    const sc = c.getOption().series?.find((s) => s.type === 'scatter')
    return sc && sc.data && sc.data.length > 250
  }, { timeout: 30000 }).catch(() => null)
  mapDraw = Date.now() - t0
}
const res = await page.evaluate(() => {
  const out = {}
  for (const e of performance.getEntriesByType('resource')) {
    if (e.name.includes('/api/v1/')) {
      const k = e.name.replace(location.origin, '').split('?')[0]
      out[k] = Math.max(out[k] || 0, Math.round(e.duration))
    }
  }
  return out
})

await measure('quarter_switch_render', async () => {
  await page.locator('select[aria-label="年份"]').selectOption('2025')
  await page.waitForTimeout(1200)
  await page.locator('select[aria-label="季度"]').selectOption('2025-Q3')
  await page.waitForFunction(() => document.querySelector('.scope-chip')?.textContent?.includes('2025年第三季度'), { timeout: 15000 })
})
await measure('report_load_render', async () => {
  await page.goto(base + '/report/320500/2025-Q1', { waitUntil: 'networkidle' })
  await page.waitForSelector('.issue-bar canvas', { timeout: 20000 })
})
await measure('report_quarter_switch', async () => {
  await page.locator('select[aria-label="切换年份"]').selectOption('2024')
  await page.waitForFunction(() => document.body.innerText.includes('769'), { timeout: 15000 }).catch(() => null)
  await page.waitForTimeout(600)
})
await measure('search_query', async () => {
  await page.goto(base + '/search', { waitUntil: 'networkidle' })
  await page.locator('.search-form input.input').first().fill('物业 收费')
  await page.locator('.search-form button.primary').click()
  await page.waitForSelector('.result-item', { timeout: 30000 })
})

const a11y = await page.evaluate(() => {
  const issues = []
  const imgs = [...document.querySelectorAll('img')].filter((i) => !i.alt)
  if (imgs.length) issues.push(`${imgs.length} images without alt`)
  const mapDiv = document.querySelector('.map-canvas')
  if (mapDiv && !mapDiv.getAttribute('role')) issues.push('map div missing role')
  const selects = [...document.querySelectorAll('select')]
  const unlabeled = selects.filter((s) => !s.getAttribute('aria-label') && !s.closest('label'))
  if (unlabeled.length) issues.push(`${unlabeled.length} selects without label`)
  const buttons = [...document.querySelectorAll('button')]
  const unlabeledBtn = buttons.filter((b) => !b.textContent.trim() && !b.getAttribute('aria-label') && !b.getAttribute('title'))
  if (unlabeledBtn.length) issues.push(`${unlabeledBtn.length} icon buttons without name`)
  return issues
})

// focus visibility: tab to first nav link and inspect outline
await page.keyboard.press('Tab')
const focus = await page.evaluate(() => {
  const el = document.activeElement
  const st = el ? getComputedStyle(el) : null
  return { tag: el?.tagName, outline: st?.outlineStyle + ' ' + st?.outlineWidth, text: el?.textContent?.slice(0, 20) }
})

const contrast = await page.evaluate(() => {
  function lum(rgb) {
    const [r, g, b] = rgb.map((v) => {
      v /= 255
      return v <= 0.03928 ? v / 12.92 : Math.pow((v + 0.055) / 1.055, 2.4)
    })
    return 0.2126 * r + 0.7152 * g + 0.0722 * b
  }
  function parse(c) {
    const m = c.match(/\d+/g)
    return m ? m.slice(0, 3).map(Number) : null
  }
  function ratio(a, b) {
    const l1 = lum(parse(a)), l2 = lum(parse(b))
    const [hi, lo] = l1 > l2 ? [l1, l2] : [l2, l1]
    return +((hi + 0.05) / (lo + 0.05)).toFixed(2)
  }
  const body = getComputedStyle(document.body)
  const ink = getComputedStyle(document.querySelector('h1') || document.body).color
  const bg = body.backgroundColor
  const mutedEl = document.querySelector('.muted')
  const muted = mutedEl ? getComputedStyle(mutedEl).color : null
  return {
    ink_on_bg: ratio(ink, bg),
    muted_on_bg: muted ? ratio(muted, bg) : null,
  }
})

const out = { base, generated_at: new Date().toISOString(), navigation: nav, map_draw_ms: mapDraw, api_resource_ms: res, interactions: rows, a11y_issues: a11y, focus, contrast }
fs.writeFileSync(outJson, JSON.stringify(out, null, 2))
console.log(JSON.stringify(out, null, 2))
await browser.close()
