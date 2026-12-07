/**
 * H2.2 objective geometry verification.
 * Compares pixel scales for control-city pairs against Albers km distances,
 * for scheme B (legacy lon/lat) and C (projected, default), at 3 viewports
 * and after 2x zoom. Writes JSON evidence.
 * Usage: node tools/h2_verify.mjs <outJson>
 */
import { chromium } from 'playwright-core'
import fs from 'node:fs'

const outJson = process.argv[2] || 'h2_verify.json'
const base = process.argv[3] || 'http://127.0.0.1:5173'
const control = JSON.parse(fs.readFileSync('E:/居民政治诉求分析AGENT/collaboration/worktrees/frontend/frontend/public/map/MAP_CONTROL_POINTS.json', 'utf8'))

const exe = 'C:/Program Files/Google/Chrome/Application/chrome.exe'
const browser = await chromium.launch({ executablePath: exe, headless: true })

async function measureScheme(scheme, w, h, zoom = 1) {
  const page = await browser.newPage({ viewport: { width: w, height: h } })
  const url = base + '/' + (scheme === 'B' ? '?scheme=B' : '')
  await page.goto(url, { waitUntil: 'networkidle' })
  await page.waitForTimeout(2800)
  if (zoom !== 1) {
    await page.evaluate((z) => window.__radsChart.setOption({ geo: { zoom: z } }), zoom)
    await page.waitForTimeout(600)
  }
  const data = await page.evaluate((ctrl) => {
    const c = window.__radsChart
    const px = {}
    const proj = ctrl.control_projected_km
    for (const k of Object.keys(proj)) {
      const p = c.convertToPixel({ geoIndex: 0 }, [proj[k][0], proj[k][1]])
      px[k] = [p[0], p[1]]
    }
    const b = ctrl.projection_bbox_km
    const p0 = c.convertToPixel({ geoIndex: 0 }, [b.minx, b.miny])
    const p1 = c.convertToPixel({ geoIndex: 0 }, [b.maxx, b.maxy])
    return { px, bboxPx: { x0: p0[0], y0: p0[1], x1: p1[0], y1: p1[1] } }
  }, control)
  await page.close()
  return data
}

function analyze(data, ctrl) {
  const names = Object.keys(ctrl.control_projected_km)
  const rows = []
  for (let i = 0; i < names.length; i++) {
    for (let j = i + 1; j < names.length; j++) {
      const a = names[i], b = names[j]
      const ka = ctrl.control_projected_km[a], kb = ctrl.control_projected_km[b]
      const pa = data.px[a], pb = data.px[b]
      const dxk = kb[0] - ka[0], dyk = kb[1] - ka[1]
      const dxp = pb[0] - pa[0], dyp = pb[1] - pa[1]
      const distKm = Math.hypot(dxk, dyk)
      const distPx = Math.hypot(dxp, dyp)
      const row = { pair: `${a}-${b}`, distKm: +distKm.toFixed(1), distPx: +distPx.toFixed(1), scale: +(distPx / distKm).toFixed(4) }
      if (Math.abs(dxk) > 150) row.sx = +(dxp / dxk).toFixed(4)
      if (Math.abs(dyk) > 150) row.sy = +(dyp / dyk).toFixed(4)
      rows.push(row)
    }
  }
  // distance-consistency: std of scale across pairs
  const scales = rows.map((r) => r.scale)
  const mean = scales.reduce((s, v) => s + v, 0) / scales.length
  const dev = Math.max(...scales.map((v) => Math.abs(v - mean) / mean))
  // anisotropy: compare sx vs sy within rows that have both
  const both = rows.filter((r) => r.sx && r.sy)
  let anis = 0
  for (const r of both) anis = Math.max(anis, Math.abs(Math.abs(r.sx) - Math.abs(r.sy)) / Math.abs(r.sy))
  const bb = data.bboxPx
  return {
    pairs: rows,
    scale_mean_px_per_km: +mean.toFixed(4),
    max_pair_scale_deviation: +dev.toFixed(4),
    anisotropy_xy: +anis.toFixed(4),
    rendered_bbox_ratio: +((Math.abs(bb.x1 - bb.x0)) / (Math.abs(bb.y1 - bb.y0))).toFixed(4),
    expected_bbox_ratio: ctrl.projection_bbox_km.ratio_w_h,
    bbox_ratio_error: +(Math.abs((Math.abs(bb.x1 - bb.x0) / Math.abs(bb.y1 - bb.y0)) / ctrl.projection_bbox_km.ratio_w_h - 1)).toFixed(4),
  }
}

const out = { generated_at: new Date().toISOString(), base, control_source: 'MAP_CONTROL_POINTS.json', runs: {} }
for (const scheme of ['B', 'C']) {
  for (const [w, h] of [[1920, 1080], [1440, 900], [1024, 768], [1366, 768]]) {
    const d = await measureScheme(scheme, w, h)
    out.runs[`scheme${scheme}_${w}x${h}`] = analyze(d, control)
  }
  // dynamic container resize: 1440 -> 1180 while the page stays open
  {
    const page = await browser.newPage({ viewport: { width: 1440, height: 900 } })
    await page.goto(base + '/' + (scheme === 'B' ? '?scheme=B' : ''), { waitUntil: 'networkidle' })
    await page.waitForTimeout(2600)
    await page.setViewportSize({ width: 1180, height: 860 })
    await page.waitForTimeout(1600)
    const d = await page.evaluate((ctrl) => {
      const c = window.__radsChart
      const px = {}
      for (const k of Object.keys(ctrl.control_projected_km)) {
        px[k] = c.convertToPixel({ geoIndex: 0 }, ctrl.control_projected_km[k])
      }
      const b = ctrl.projection_bbox_km
      const p0 = c.convertToPixel({ geoIndex: 0 }, [b.minx, b.miny])
      const p1 = c.convertToPixel({ geoIndex: 0 }, [b.maxx, b.maxy])
      return { px, bboxPx: { x0: p0[0], y0: p0[1], x1: p1[0], y1: p1[1] } }
    }, control)
    out.runs[`scheme${scheme}_resize_1440to1180`] = analyze(d, control)
    await page.close()
  }
  const dz = await measureScheme(scheme, 1440, 900, 2)
  const az = analyze(dz, control)
  const baseA = out.runs[`scheme${scheme}_1440x900`]
  az.zoom_scale_ratio = +(az.scale_mean_px_per_km / baseA.scale_mean_px_per_km).toFixed(3)
  out.runs[`scheme${scheme}_1440x900_zoom2`] = az
}
fs.writeFileSync(outJson, JSON.stringify(out, null, 1))
for (const [k, v] of Object.entries(out.runs)) {
  console.log(k, 'anisotropy', v.anisotropy_xy, 'pair-dev', v.max_pair_scale_deviation, 'bbox-err', v.bbox_ratio_error, v.zoom_scale_ratio ? `zoom×${v.zoom_scale_ratio}` : '')
}
await browser.close()
