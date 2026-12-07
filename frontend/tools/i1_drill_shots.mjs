/** Gate I1 drill-down screenshots (wide and tall provinces). */
import { chromium } from 'playwright-core'
import fs from 'node:fs'

const outDir = process.argv[2] || '.'
const base = process.argv[3] || 'http://127.0.0.1:5173'
const exe = 'C:/Program Files/Google/Chrome/Application/chrome.exe'
const browser = await chromium.launch({ executablePath: exe, headless: true })
fs.mkdirSync(outDir, { recursive: true })

for (const [adcode, label] of [['150000', 'neimenggu'], ['460000', 'hainan'], ['330000', 'zhejiang']]) {
  const page = await browser.newPage({ viewport: { width: 1920, height: 1080 } })
  await page.goto(`${base}/?prov=${adcode}`, { waitUntil: 'networkidle' })
  await page.waitForTimeout(3500)
  const info = await page.evaluate(() => {
    const c = window.__radsChart
    const opt = c.getOption()
    const sc = (opt.series || []).find((s) => s.type === 'scatter')
    const el = document.querySelector('.map-canvas').getBoundingClientRect()
    return {
      canvas: { w: Math.round(el.width), h: Math.round(el.height) },
      geoMap: opt.geo?.[0]?.map,
      scatterCount: sc?.data?.length ?? 0,
      scaleBar: document.querySelector('.lg-bar')?.getBoundingClientRect().width ?? 0,
    }
  })
  console.log(label, JSON.stringify(info))
  await page.screenshot({ path: `${outDir}/drill_${label}.png` })
  await page.close()
}
await browser.close()
