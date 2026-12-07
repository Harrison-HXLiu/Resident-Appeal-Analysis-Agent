/**
 * Phase 6.0 PDF batch generator + page renders + structured verification.
 * Usage: node tools/make_pdfs.mjs <baseUrl> <outRoot> <commit>
 *
 * Environment overrides:
 *   RADS_CHROME   path to a Chrome/Chromium executable
 *   RADS_PYTHON   path to the approved Python interpreter (needs PyMuPDF)
 */
import { chromium } from 'playwright-core'
import fs from 'node:fs'
import path from 'node:path'
import crypto from 'node:crypto'
import { execFileSync } from 'node:child_process'

const base = process.argv[2] || 'http://127.0.0.1:5173'
const outRoot = process.argv[3] || 'reports_out'
const commit = process.argv[4] || 'unknown'

const combos = [
  { city: '320500', quarter: '2025-Q1', role: 'regression_suzhou_partial_fixed_cohort' },
  { city: '330100', quarter: '2017-Q3', role: 'regression_hangzhou_alternative_reference' },
  { city: '210100', quarter: '2025-Q1', role: 'regression_shenyang_exploratory' },
  { city: '623000', quarter: '2020-Q1', role: 'regression_gannan_small_sample' },
  { city: '370200', quarter: '2026-Q2', role: 'large_city_truncated' },
  { city: '460200', quarter: '2026-Q2', role: 'truncated_reference_missing' },
  { city: '420600', quarter: '2025-Q1', role: 'mid_sample' },
  { city: '341100', quarter: '2025-Q1', role: 'feature_unavailable' },
  { city: '370200', quarter: '2025-Q1', role: 'sufficient_reference' },
  { city: '460200', quarter: '2026-Q1', role: 'first_quarter_no_history' },
  { city: '510100', quarter: '2025-Q1', role: 'southwest_truncated' },
  { city: '320500', quarter: '2024-Q4', role: 'previous_quarter_comparison' },
  { city: '370200', quarter: '2005-Q3', role: 'first_truncated' },
  { city: '110000', quarter: '2025-Q1', role: 'municipality' },
  { city: '440100', quarter: '2025-Q1', role: 'south_china_large' },
  { city: '420100', quarter: '2025-Q2', role: 'central_china' },
  { city: '320600', quarter: '2025-Q1', role: 'east_china_mid' },
  { city: '532300', quarter: '2025-Q3', role: 'southwest_small' },
  { city: '510700', quarter: '2025-Q3', role: 'stratified_complete' },
  { city: '330100', quarter: '2025-Q1', role: 'high_sample' },
]

const pdfDir = path.join(outRoot, 'pdf')
const renderDir = path.join(outRoot, 'page_renders')
fs.mkdirSync(pdfDir, { recursive: true })
fs.mkdirSync(renderDir, { recursive: true })

async function getJson(url) {
  const r = await fetch(url)
  if (!r.ok) throw new Error(`HTTP ${r.status} ${url}`)
  return r.json()
}

const exe = process.env.RADS_CHROME || 'C:/Program Files/Google/Chrome/Application/chrome.exe'
const browser = await chromium.launch({ executablePath: exe, headless: true })
const meta = []

const FOOTER_TEMPLATE = `<div style="width:100%;font-size:7pt;color:#5f6b77;padding:0 14mm;display:flex;justify-content:space-between;font-family:'Microsoft YaHei',sans-serif;">
  <span>全国居民诉求研究平台 · 研究候选版本 · 人工质量验证尚未完成</span>
  <span>第 <span class="pageNumber"></span> / <span class="totalPages"></span> 页</span>
</div>`

for (const combo of combos) {
  const name = `${combo.city}_${combo.quarter}`
  const api = `${base}/api/v1/reports/city/${combo.city}/${combo.quarter}/fact-pack`
  const pack = (await getJson(api)).data
  const page = await browser.newPage({ viewport: { width: 1280, height: 900 } })
  const errs = []
  page.on('pageerror', (e) => errs.push(String(e).slice(0, 160)))
  await page.goto(`${base}/report/${combo.city}/${combo.quarter}`, { waitUntil: 'networkidle', timeout: 120000 })
  // Wait for the report body itself rather than a fixed sleep.
  await page.waitForSelector('article.brief', { timeout: 30000 })
  await page.waitForTimeout(1200)

  const status = pack.report_status ?? {}
  const expectedSections = (status.sections ?? []).map((s) => s.heading)
  const bodyText = await page.locator('article.brief').innerText().catch(() => '')
  const renderedSections = await page
    .locator('article.brief h2.sec-title')
    .allInnerTexts()
    .catch(() => [])
  const checks = {
    has_city: bodyText.includes(pack.city.city_name),
    has_quarter: bodyText.includes(pack.period.label),
    sections_match_status: expectedSections.every((h) => renderedSections.some((r) => r.includes(h.replace(/^\d+\s*/, '')))),
    no_extra_sections: renderedSections.length === expectedSections.length,
    mode_shown: !status.mode_label || bodyText.includes(status.mode_label),
    has_limits: bodyText.includes('研究说明与数据限制'),
    no_nan: !/NaN|undefined|Infinity/.test(bodyText),
    no_legacy_zero_text: !bodyText.includes('该议题在部分参考城市无记录'),
    no_pp_duplication: !/pp\s*个百分点/.test(bodyText),
  }

  const pdfFile = path.join(pdfDir, `${name}.pdf`)
  await page.pdf({
    path: pdfFile,
    format: 'A4',
    printBackground: true,
    preferCSSPageSize: true,
    displayHeaderFooter: true,
    headerTemplate: '<div></div>',
    footerTemplate: FOOTER_TEMPLATE,
  })
  await page.close()
  const buf = fs.readFileSync(pdfFile)
  const sha = crypto.createHash('sha256').update(buf).digest('hex')
  meta.push({
    file: `${name}.pdf`,
    city_id: combo.city,
    city_name: pack.city.city_name,
    quarter: combo.quarter,
    role: combo.role,
    level: pack.level,
    report_mode: status.mode,
    comparison_method: status.comparison_method,
    reference_availability: status.reference_availability,
    release_id: pack.binding.release_id,
    facts_hash: pack.facts_hash,
    facts_hash_stable: pack.facts_hash_stable,
    report_id: pack.report_id,
    pdf_sha256: sha,
    pdf_bytes: buf.length,
    generated_at_utc: new Date().toISOString(),
    source: base,
    commit,
    checks,
    page_errors: errs,
  })
  const ok = Object.values(checks).every(Boolean)
  console.log('pdf', name, pack.level, status.mode, buf.length, ok ? 'checks OK' : JSON.stringify(checks))
}

await browser.close()
fs.writeFileSync(
  path.join(outRoot, 'PDF_MANIFEST.json'),
  JSON.stringify({ generated_at: new Date().toISOString(), source: base, commit, entries: meta }, null, 2)
)
console.log('META', path.join(outRoot, 'PDF_MANIFEST.json'))

const py = process.env.RADS_PYTHON || 'D:/Anaconda_envs/PulseWeave/python.exe'
const script = path.join(outRoot, 'render_pages.py')
fs.writeFileSync(script, `
import fitz, json, os, sys
root = r"${outRoot}"
man = json.load(open(os.path.join(root, "PDF_MANIFEST.json"), encoding="utf-8"))
ok = True
for e in man["entries"]:
    pdf = os.path.join(root, "pdf", e["file"])
    doc = fitz.open(pdf)
    d = os.path.join(root, "page_renders", e["file"].replace(".pdf", ""))
    os.makedirs(d, exist_ok=True)
    texts = []
    near_empty = []
    for i, page in enumerate(doc):
        pix = page.get_pixmap(dpi=110)
        pix.save(os.path.join(d, f"p{i+1}.png"))
        t = page.get_text("text")
        texts.append(t)
        # A trailing page that carries only the disclaimer is the pagination
        # defect this round is closing; count body text, not the page footer.
        body = t.split("全国居民诉求研究平台")[0].strip()
        if len(body) < 200:
            near_empty.append(i + 1)
    full = "\\n".join(texts)
    open(os.path.join(d, "text.txt"), "w", encoding="utf-8").write(full)
    e["pages"] = doc.page_count
    e["near_empty_pages"] = near_empty
    e["pdf_text_has_city"] = e["city_name"] in full
    e["pdf_text_has_page_numbers"] = ("第 1 /" in full) or ("/ " in full and "页" in full)
    e["pdf_text_has_limits"] = "研究说明与数据限制" in full
    if not e["pdf_text_has_city"]:
        ok = False
        print("TEXT_CHECK_FAIL", e["file"])
    if near_empty:
        print("NEAR_EMPTY_PAGE", e["file"], near_empty)
    doc.close()
json.dump(man, open(os.path.join(root, "PDF_MANIFEST.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
print("RENDER_DONE", "OK" if ok else "FAIL")
`)
const out = execFileSync(py, ['-s', script], { encoding: 'utf8' })
console.log(out.split('\n').filter((l) => /RENDER|BLANK|FAIL|TEXT|NEAR_EMPTY/.test(l)).join('\n'))
