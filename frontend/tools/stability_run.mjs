/**
 * G9.4 stability run: continuous/interval browser use against the deployed app.
 * Usage: node tools/stability_run.mjs <outFile> <baseUrl> <minutes>
 */
import { chromium } from 'playwright-core'
import fs from 'node:fs'

const outFile = process.argv[2] || 'stability.jsonl'
const base = process.argv[3] || 'http://127.0.0.1:8082'
const minutes = Number(process.argv[4] || 35)

const exe = 'C:/Program Files/Google/Chrome/Application/chrome.exe'
const browser = await chromium.launch({ executablePath: exe, headless: true })
const ctx = await browser.newContext({ viewport: { width: 1440, height: 900 } })
const page = await ctx.newPage()

let errors = 0
let failures = 0
let requests = 0
page.on('pageerror', () => errors++)
page.on('request', () => requests++)
page.on('requestfailed', () => failures++)

const urls = [
  '/',
  '/?q=2025-Q1',
  '/?prov=330000',
  '/cities',
  '/report/320500/2025-Q1',
  '/report/370200/2025-Q1',
  '/search',
  '/notes',
]
const start = Date.now()
const endAt = start + minutes * 60 * 1000
const out = fs.createWriteStream(outFile, { flags: 'a' })
let i = 0
let n = 0

async function snapshot() {
  const m = await page.evaluate(() => {
    const mem = performance.memory
    return {
      heapUsedMB: mem ? +(mem.usedJSHeapSize / 1048576).toFixed(1) : null,
      domNodes: document.getElementsByTagName('*').length,
      canvases: document.querySelectorAll('canvas').length,
      charts: typeof window.__radsChart !== 'undefined' ? 1 : 0,
    }
  })
  const line = {
    t: new Date().toISOString(),
    elapsed_min: +((Date.now() - start) / 60000).toFixed(1),
    ...m,
    requests,
    errors,
    failures,
    url: page.url().replace(base, ''),
  }
  out.write(JSON.stringify(line) + '\n')
  console.log('SNAP', JSON.stringify(line))
}

while (Date.now() < endAt) {
  const u = urls[i % urls.length]
  try {
    await page.goto(base + u, { waitUntil: 'networkidle', timeout: 90000 })
    await page.waitForTimeout(2500)
  } catch (e) {
    console.log('NAV_FAIL', u, String(e).slice(0, 120))
  }
  i++
  n++
  if (n % 2 === 0) await snapshot()
  await page.waitForTimeout(1500)
}
await snapshot()
out.close()
await browser.close()
console.log('STABILITY_DONE', i, 'navigations')
