/**
 * Round-1 viewport screenshots against the dev server (real Chrome, real API
 * through the SSH tunnel). Usage: node tools/shots.mjs <outDir> [baseUrl]
 */
import { chromium } from 'playwright-core'
import fs from 'node:fs'
import path from 'node:path'

const outDir = process.argv[2] || 'shots'
const base = process.argv[3] || 'http://127.0.0.1:5173'
fs.mkdirSync(outDir, { recursive: true })

const exe = 'C:/Program Files/Google/Chrome/Application/chrome.exe'
const browser = await chromium.launch({ executablePath: exe, headless: true })

const shots = [
  { name: '10_home_1920', url: '/', w: 1920, h: 1080 },
  { name: '11_home_1440', url: '/', w: 1440, h: 900 },
  { name: '12_home_1280', url: '/', w: 1280, h: 800 },
  { name: '13_home_390', url: '/', w: 390, h: 844 },
  { name: '14_cities_1920', url: '/cities', w: 1920, h: 1080 },
  { name: '15_search_1920', url: '/search', w: 1920, h: 1080 },
  { name: '16_notes_1920', url: '/notes', w: 1920, h: 1080 },
  { name: '17_report_1920', url: '/report/320500/2025-Q1', w: 1920, h: 1080, full: true },
]

for (const s of shots) {
  const page = await browser.newPage({ viewport: { width: s.w, height: s.h }, deviceScaleFactor: 1 })
  page.on('pageerror', (e) => console.log('PAGEERROR', s.name, String(e).slice(0, 200)))
  page.on('console', (m) => {
    if (m.type() === 'error') console.log('CONSOLE', s.name, m.text().slice(0, 200))
  })
  await page.goto(base + s.url, { waitUntil: 'networkidle', timeout: 60000 })
  await page.waitForTimeout(2500)
  const file = path.join(outDir, s.name + '.png')
  await page.screenshot({ path: file, fullPage: !!s.full })
  console.log('shot', s.name)
  await page.close()
}

await browser.close()
console.log('DONE')
