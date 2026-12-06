/**
 * G6 responsive + zoom-equivalent + cross-browser shots.
 * Usage: node tools/responsive_shots.mjs <outDir> [baseUrl]
 */
import { chromium } from 'playwright-core'
import fs from 'node:fs'
import path from 'node:path'

const outDir = process.argv[2] || 'shots_resp'
const base = process.argv[3] || 'http://127.0.0.1:5173'
fs.mkdirSync(outDir, { recursive: true })

const chrome = 'C:/Program Files/Google/Chrome/Application/chrome.exe'
const edge = 'C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe'
const errors = []

async function run(browserPath, label, shots) {
  const browser = await chromium.launch({ executablePath: browserPath, headless: true })
  for (const s of shots) {
    const page = await browser.newPage({ viewport: { width: s.w, height: s.h }, deviceScaleFactor: 1 })
    page.on('pageerror', (e) => errors.push(`${label} PAGEERROR ${s.name} ${String(e).slice(0, 160)}`))
    page.on('console', (m) => { if (m.type() === 'error') errors.push(`${label} CONSOLE ${s.name} ${m.text().slice(0, 160)}`) })
    await page.goto(base + s.url, { waitUntil: 'networkidle', timeout: 120000 })
    await page.waitForTimeout(s.wait ?? 2600)
    await page.screenshot({ path: path.join(outDir, `${label}_${s.name}.png`), fullPage: !!s.full })
    console.log('shot', label, s.name)
    await page.close()
  }
  await browser.close()
}

// 100% resolutions
await run(chrome, 'chrome', [
  { name: 'home_1920x1080', url: '/', w: 1920, h: 1080 },
  { name: 'home_1440x900', url: '/', w: 1440, h: 900 },
  { name: 'home_1366x768', url: '/', w: 1366, h: 768 },
  { name: 'home_1280x800', url: '/', w: 1280, h: 800 },
  { name: 'home_1024x768', url: '/', w: 1024, h: 768 },
  { name: 'home_390x844', url: '/', w: 390, h: 844 },
  // zoom-equivalents: 1920 screen at 125% / 150% → 1536 / 1280 CSS px
  { name: 'home_zoom125_1536x864', url: '/', w: 1536, h: 864 },
  { name: 'home_zoom150_1280x720', url: '/', w: 1280, h: 720 },
  { name: 'report_1440x900', url: '/report/320500/2025-Q1', w: 1440, h: 900 },
  { name: 'report_1280x800', url: '/report/320500/2025-Q1', w: 1280, h: 800 },
  { name: 'report_1024x768', url: '/report/320500/2025-Q1', w: 1024, h: 768, full: true },
  { name: 'report_390x844', url: '/report/320500/2025-Q1', w: 390, h: 844, full: true },
  { name: 'search_1440x900', url: '/search', w: 1440, h: 900 },
  { name: 'search_1024x768', url: '/search', w: 1024, h: 768 },
  { name: 'search_390x844', url: '/search', w: 390, h: 844 },
  { name: 'cities_1024x768', url: '/cities', w: 1024, h: 768 },
  { name: 'notes_1024x768', url: '/notes', w: 1024, h: 768 },
])

// Edge cross-browser key pages
await run(edge, 'edge', [
  { name: 'home_1440x900', url: '/', w: 1440, h: 900 },
  { name: 'report_1440x900', url: '/report/320500/2025-Q1', w: 1440, h: 900 },
  { name: 'search_1440x900', url: '/search', w: 1440, h: 900 },
])

fs.writeFileSync(path.join(outDir, 'RESPONSIVE_ERRORS.json'), JSON.stringify({ errors }, null, 2))
console.log('ERRORS', errors.length)
console.log('DONE')
