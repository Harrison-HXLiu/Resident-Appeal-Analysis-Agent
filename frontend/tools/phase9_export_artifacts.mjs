// Offline artifact renderer for Phase 9 national report (PDF via Chrome print + chart PNGs for DOCX).
// No network access (loads local file:// HTML only), no LLM calls, windowsHide=true, closes browser in finally.
// Usage: node phase9_export_artifacts.mjs --jobs <jobs.json> --result <result.json>
import fs from 'node:fs'
import path from 'node:path'
import { pathToFileURL } from 'node:url'
import { chromium } from 'playwright-core'

function argVal(flag) {
  const i = process.argv.indexOf(flag)
  return i >= 0 ? process.argv[i + 1] : null
}

const jobsPath = argVal('--jobs')
const resultPath = argVal('--result')
if (!jobsPath || !resultPath) {
  console.error('missing --jobs or --result')
  process.exit(2)
}

const jobs = JSON.parse(fs.readFileSync(jobsPath, 'utf-8'))
const CHROME_EXE = process.env.CHROME_EXE || 'C:/Program Files/Google/Chrome/Application/chrome.exe'

const browser = await chromium.launch({
  executablePath: CHROME_EXE,
  headless: true,
  windowsHide: true,
  args: ['--no-sandbox', '--disable-dev-shm-usage'],
})

const results = []
try {
  for (const job of jobs) {
    fs.mkdirSync(path.dirname(job.pdf_path), { recursive: true })
    fs.mkdirSync(job.png_dir, { recursive: true })
    for (const old of fs.readdirSync(job.png_dir)) {
      if (/^chart_\d+\.png$/.test(old)) fs.unlinkSync(path.join(job.png_dir, old))
    }
    const context = await browser.newContext({
      viewport: { width: 1240, height: 900 },
      deviceScaleFactor: 2,
      locale: 'zh-CN',
      offline: true,
    })
    try {
      const page = await context.newPage()
      await page.goto(pathToFileURL(path.resolve(job.html_path)).href, { waitUntil: 'load', timeout: 60000 })
      await page.addStyleTag({
        content: '@media print { figure.chart-block, .table-wrap, .meta-table { break-inside: avoid; page-break-inside: avoid; } h2, h3 { break-after: avoid; page-break-after: avoid; } }',
      })
      await page.emulateMedia({ media: 'print' })
      const figs = page.locator('figure.chart-block .svg-wrap')
      const count = await figs.count()
      if (count !== Number(job.expected_chart_count)) {
        throw new Error(`period ${job.period}: svg-wrap count ${count} != expected chart blocks ${job.expected_chart_count}`)
      }
      const pngFiles = []
      for (let i = 0; i < count; i++) {
        const outPng = path.join(job.png_dir, `chart_${String(i).padStart(3, '0')}.png`)
        await figs.nth(i).screenshot({ path: outPng, type: 'png' })
        const bytes = fs.statSync(outPng).size
        if (bytes < 200) throw new Error(`chart png too small: ${outPng}`)
        pngFiles.push(outPng)
      }
      await page.pdf({
        path: job.pdf_path,
        format: 'A4',
        printBackground: true,
        margin: { top: '15mm', bottom: '15mm', left: '13mm', right: '13mm' },
      })
      const pdfBytes = fs.statSync(job.pdf_path).size
      const head = fs.readFileSync(job.pdf_path).subarray(0, 4).toString('ascii')
      if (head !== '%PDF' || pdfBytes < 2000) throw new Error(`invalid PDF output for ${job.period}`)
      results.push({ period: job.period, pdf_path: job.pdf_path, pdf_bytes: pdfBytes, png_files: pngFiles, png_count: pngFiles.length })
    } finally {
      await context.close()
    }
  }
} finally {
  await browser.close()
}

fs.writeFileSync(resultPath, JSON.stringify({ ok: true, results }, null, 2), 'utf-8')
console.log(JSON.stringify({ ok: true, count: results.length }))
