/**
 * Phase 5.4 PDF batch generator + page renders + metadata.
 * Usage: node tools/make_pdfs.mjs <baseUrl> <outRoot> <commit>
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
  { city: '320500', quarter: '2025-Q1', role: 'flagship_A_level' },
  { city: '370200', quarter: '2026-Q2', role: 'large_city_truncated' },
  { city: '330100', quarter: '2025-Q1', role: 'high_sample' },
  { city: '460200', quarter: '2026-Q2', role: 'truncated_reference_missing' },
  { city: '420600', quarter: '2025-Q1', role: 'mid_sample' },
  { city: '341100', quarter: '2025-Q1', role: 'feature_unavailable' },
  { city: '623000', quarter: '2020-Q1', role: 'insufficient_sample' },
  { city: '330100', quarter: '2017-Q3', role: 'no_five_city_reference' },
  { city: '370200', quarter: '2025-Q1', role: 'sufficient_reference' },
  { city: '460200', quarter: '2026-Q1', role: 'first_quarter_no_history' },
  { city: '210100', quarter: '2025-Q1', role: 'zero_transition_exploratory' },
  { city: '510100', quarter: '2025-Q1', role: 'southwest_truncated' },
  { city: '320500', quarter: '2024-Q4', role: 'previous_quarter_comparison' },
  { city: '370200', quarter: '2005-Q3', role: 'first_truncated' },
  { city: '110000', quarter: '2025-Q1', role: 'municipality' },
  { city: '440100', quarter: '2025-Q1', role: 'south_china_large' },
  { city: '420100', quarter: '2025-Q2', role: 'central_china' },
  { city: '320600', quarter: '2025-Q1', role: 'east_china_mid' },
  { city: '532300', quarter: '2025-Q3', role: 'southwest_small' },
  { city: '510700', quarter: '2025-Q3', role: 'stratified_complete' },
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

const exe = 'C:/Program Files/Google/Chrome/Application/chrome.exe'
const browser = await chromium.launch({ executablePath: exe, headless: true })
const meta = []

for (const combo of combos) {
  const name = `${combo.city}_${combo.quarter}`
  const api = `${base}/api/v1/reports/city/${combo.city}/${combo.quarter}/fact-pack`
  const pack = (await getJson(api)).data
  const page = await browser.newPage({ viewport: { width: 1280, height: 900 } })
  const errs = []
  page.on('pageerror', (e) => errs.push(String(e).slice(0, 160)))
  await page.goto(`${base}/report/${combo.city}/${combo.quarter}`, { waitUntil: 'networkidle', timeout: 120000 })
  await page.waitForTimeout(3200)
  const bodyText = await page.locator('article.brief').innerText().catch(() => '')
  const checks = {
    has_city: bodyText.includes(pack.city.city_name),
    has_quarter: bodyText.includes(pack.period.label),
    has_profile: bodyText.includes('城市画像'),
    has_top10: bodyText.includes('最关注的十大问题'),
    has_features: bodyText.includes('本市特色') || bodyText.includes('特色议题'),
    has_voices: bodyText.includes('典型市民声音'),
    has_changes: bodyText.includes('本季变化'),
    has_limits: bodyText.includes('研究说明与数据限制'),
    no_nan: !/NaN|undefined|Infinity/.test(bodyText),
  }
  const pdfFile = path.join(pdfDir, `${name}.pdf`)
  await page.pdf({ path: pdfFile, format: 'A4', printBackground: true, preferCSSPageSize: true })
  await page.close()
  const buf = fs.readFileSync(pdfFile)
  const sha = crypto.createHash('sha256').update(buf).digest('hex')
  const entry = {
    file: `${name}.pdf`,
    city_id: combo.city,
    city_name: pack.city.city_name,
    quarter: combo.quarter,
    role: combo.role,
    level: pack.level,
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
  }
  meta.push(entry)
  console.log('pdf', name, pack.level, buf.length, 'checks', Object.values(checks).every(Boolean) ? 'OK' : JSON.stringify(checks))
}

await browser.close()
fs.writeFileSync(path.join(outRoot, 'PDF_MANIFEST.json'), JSON.stringify({ generated_at: new Date().toISOString(), source: base, commit, entries: meta }, null, 2))
console.log('META', path.join(outRoot, 'PDF_MANIFEST.json'))

// page renders via the approved python runtime
const py = 'D:/Anaconda_envs/PulseWeave/python.exe'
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
    for i, page in enumerate(doc):
        pix = page.get_pixmap(dpi=110)
        pix.save(os.path.join(d, f"p{i+1}.png"))
        t = page.get_text("text")
        texts.append(t)
        if len(t.strip()) < 5 and not list(page.get_drawings()):
            print("BLANK_PAGE", e["file"], i+1)
    full = "\\n".join(texts)
    open(os.path.join(d, "text.txt"), "w", encoding="utf-8").write(full)
    e["pages"] = doc.page_count
    e["pdf_text_has_city"] = e["city_name"] in full
    e["pdf_text_has_quarter_label"] = e["quarter"].replace("-Q", "年第").replace("1", "一").replace("2", "二").replace("3", "三").replace("4", "四") + "季度" in full or "季度" in full
    e["pdf_text_has_top10"] = "十大问题" in full
    e["pdf_text_has_limits"] = "研究说明与数据限制" in full or "研究限制" in full
    if not (e["pdf_text_has_city"] and e["pdf_text_has_top10"]):
        ok = False
        print("TEXT_CHECK_FAIL", e["file"])
    doc.close()
json.dump(man, open(os.path.join(root, "PDF_MANIFEST.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
print("RENDER_DONE", "OK" if ok else "FAIL")
`)
const out = execFileSync(py, ['-s', script], { encoding: 'utf8' })
console.log(out.split('\n').filter(l => /RENDER|BLANK|FAIL|TEXT/.test(l)).join('\n'))
