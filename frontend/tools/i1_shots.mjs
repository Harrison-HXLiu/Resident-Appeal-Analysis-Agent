/** Gate I1 before/after screenshots of the national home map. */
import { chromium } from 'playwright-core'
import fs from 'node:fs'

const outDir = process.argv[2] || '.'
const base = process.argv[3] || 'http://127.0.0.1:5173'
const exe = 'C:/Program Files/Google/Chrome/Application/chrome.exe'
const browser = await chromium.launch({ executablePath: exe, headless: true })
fs.mkdirSync(outDir, { recursive: true })

for (const [w, h] of [[1920, 1080], [1440, 900]]) {
  const page = await browser.newPage({ viewport: { width: w, height: h } })
  await page.goto(base + '/', { waitUntil: 'networkidle' })
  await page.waitForTimeout(3200)
  await page.screenshot({ path: `${outDir}/home_${w}x${h}.png`, fullPage: false })
  await page.screenshot({ path: `${outDir}/home_${w}x${h}_full.png`, fullPage: true })
  await page.close()
  console.log(`shot ${w}x${h}`)
}
await browser.close()
