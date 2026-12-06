/**
 * G7 stratified browser rendering: 20 of the 60 sampled combos.
 * Usage: node tools/g7_render.mjs <sampleJson> <outDir> [baseUrl]
 */
import { chromium } from 'playwright-core'
import fs from 'node:fs'
import path from 'node:path'

const sampleJson = process.argv[2]
const outDir = process.argv[3] || 'g7_renders'
const base = process.argv[4] || 'http://127.0.0.1:5173'
fs.mkdirSync(outDir, { recursive: true })

const data = JSON.parse(fs.readFileSync(sampleJson, 'utf8'))
const sample = data.stratified_sample_60 || []

// take 20: 10 COMPLETE, 7 DESCRIPTIVE_ONLY, 3 INSUFFICIENT_SAMPLE
const picks = [
  ...sample.filter((s) => s.level === 'COMPLETE').slice(0, 10),
  ...sample.filter((s) => s.level === 'DESCRIPTIVE_ONLY').slice(0, 7),
  ...sample.filter((s) => s.level === 'INSUFFICIENT_SAMPLE').slice(0, 3),
]

const exe = 'C:/Program Files/Google/Chrome/Application/chrome.exe'
const browser = await chromium.launch({ executablePath: exe, headless: true })
const report = []

for (const c of picks) {
  const name = `${c.level}_${c.city}_${c.quarter}`
  const page = await browser.newPage({ viewport: { width: 1440, height: 900 } })
  const errs = []
  page.on('pageerror', (e) => errs.push(String(e).slice(0, 160)))
  try {
    await page.goto(`${base}/report/${c.city}/${c.quarter}`, { waitUntil: 'networkidle', timeout: 120000 })
    await page.waitForTimeout(2600)
    const text = await page.locator('article.brief').innerText().catch(() => '')
    await page.screenshot({ path: path.join(outDir, name + '.png'), fullPage: true })
    const bad = /NaN|undefined|Infinity/.test(text)
    report.push({ ...c, ok: text.length > 0 && !bad && errs.length === 0, chars: text.length, pageErrors: errs })
    console.log('shot', name, 'ok=', report[report.length - 1].ok)
  } catch (e) {
    report.push({ ...c, ok: false, error: String(e).slice(0, 200) })
    console.log('FAIL', name, String(e).slice(0, 160))
  }
  await page.close()
}
await browser.close()
const failed = report.filter((r) => !r.ok)
fs.writeFileSync(path.join(outDir, 'G7_RENDER_REPORT.json'), JSON.stringify({ base, generated_at: new Date().toISOString(), picks: report, failed: failed.length }, null, 2))
console.log('DONE failed=', failed.length)
