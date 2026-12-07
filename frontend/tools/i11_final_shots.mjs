/** Gate I11 final screenshots from the deployed candidate. */
import { chromium } from 'playwright-core'
import fs from 'node:fs'

const outDir = process.argv[2]
const base = process.argv[3] || 'http://127.0.0.1:8082'
const exe = process.env.RADS_CHROME || 'C:/Program Files/Google/Chrome/Application/chrome.exe'
const browser = await chromium.launch({ executablePath: exe, headless: true })
fs.mkdirSync(outDir, { recursive: true })

const shots = [
  { name: '01_home_1920', url: '/', w: 1920, h: 1080 },
  { name: '02_home_1440', url: '/', w: 1440, h: 900 },
  { name: '03_home_1024', url: '/', w: 1024, h: 768 },
  { name: '04_home_390', url: '/', w: 390, h: 844 },
  { name: '05_drill_neimenggu', url: '/?prov=150000', w: 1920, h: 1080 },
  { name: '06_drill_zhejiang', url: '/?prov=330000', w: 1920, h: 1080 },
  { name: '07_cities_workbench', url: '/cities', w: 1920, h: 1080 },
  { name: '08_cities_1024', url: '/cities', w: 1024, h: 768 },
  { name: '09_search', url: '/search', w: 1920, h: 1080 },
  { name: '10_notes', url: '/notes', w: 1920, h: 1080 },
  { name: '11_report_suzhou_partial_cohort', url: '/report/320500/2025-Q1', w: 1440, h: 900 },
  { name: '12_report_hangzhou_alternative', url: '/report/330100/2017-Q3', w: 1440, h: 900 },
  { name: '13_report_shenyang_exploratory', url: '/report/210100/2025-Q1', w: 1440, h: 900 },
  { name: '14_report_gannan_data_note', url: '/report/623000/2020-Q1', w: 1440, h: 900 },
]

for (const s of shots) {
  const page = await browser.newPage({ viewport: { width: s.w, height: s.h } })
  await page.goto(base + s.url, { waitUntil: 'networkidle', timeout: 120000 })
  await page.waitForTimeout(3200)
  await page.screenshot({ path: `${outDir}/${s.name}.png`, fullPage: false })
  await page.close()
  console.log('shot', s.name)
}
await browser.close()
