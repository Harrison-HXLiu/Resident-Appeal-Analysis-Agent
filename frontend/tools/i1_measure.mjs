/**
 * Gate I1 objective measurement of the national map: real pixel bounding box,
 * container utilisation on the limiting axis, side whitespace, control-point
 * anisotropy, out-of-extent city points and scale-bar correctness (incl. zoom).
 * Usage: node tools/i1_measure.mjs [outJson] [baseUrl]
 */
import { chromium } from 'playwright-core'
import fs from 'node:fs'
import { fileURLToPath } from 'node:url'

const here = fileURLToPath(new URL('.', import.meta.url))
const outJson = process.argv[2] || 'i1_measure.json'
const base = process.argv[3] || 'http://127.0.0.1:5173'
const control = JSON.parse(fs.readFileSync(here + '../public/map/MAP_CONTROL_POINTS.json', 'utf8'))
const centroids = JSON.parse(fs.readFileSync(here + '../public/map/city_centroids_ea.json', 'utf8'))

// National boundary geometry, used to prove the overlay panel covers no land.
const provinces = JSON.parse(fs.readFileSync(here + '../public/map/china_provinces_ea.json', 'utf8'))

const exe = 'C:/Program Files/Google/Chrome/Application/chrome.exe'
const browser = await chromium.launch({ executablePath: exe, headless: true })
const VIEWPORTS = [
  [1920, 1080],
  [1440, 900],
  [1366, 768],
  [1280, 800],
  [1024, 768],
]

function round(n, d = 2) {
  return Math.round(n * 10 ** d) / 10 ** d
}

async function measure(w, h) {
  const page = await browser.newPage({ viewport: { width: w, height: h } })
  await page.goto(base + '/', { waitUntil: 'networkidle' })
  await page.waitForTimeout(3000)

  const probe = async () =>
    page.evaluate(
      ({ ctrl, cents, geoArg }) => {
        const c = window.__radsChart
        const rect = (sel) => {
          const el = document.querySelector(sel)
          if (!el) return null
          const r = el.getBoundingClientRect()
          return { x: r.x, y: r.y, w: r.width, h: r.height }
        }
        const b = ctrl.projection_bbox_km
        const p0 = c.convertToPixel({ geoIndex: 0 }, [b.minx, b.miny])
        const p1 = c.convertToPixel({ geoIndex: 0 }, [b.maxx, b.maxy])
        const px = {}
        for (const k of Object.keys(ctrl.control_projected_km)) {
          const p = c.convertToPixel({ geoIndex: 0 }, ctrl.control_projected_km[k])
          px[k] = [p[0], p[1]]
        }
        const opt = c.getOption()
        const sc = (opt.series || []).find((s) => s.type === 'scatter')
        const pts = (sc?.data || []).map((d) => {
          const v = d.value
          const p = c.convertToPixel({ geoIndex: 0 }, [v[0], v[1]])
          return { name: d.name, x: p[0], y: p[1], mode: d.mode, value: v[2] }
        })
        const canvas = rect('.map-canvas')
        // Land coverage test for the overlay panel: exact polygon test, not just
        // bounding boxes — a province's bbox corner is often empty sea.
        const scsRect = rect('.scs-panel')
        const landHits = []
        if (scsRect && geoArg) {
          const sx0 = scsRect.x - canvas.x, sx1 = sx0 + scsRect.w
          const sy0 = scsRect.y - canvas.y, sy1 = sy0 + scsRect.h
          const inRect = (x, y) => x >= sx0 && x <= sx1 && y >= sy0 && y <= sy1
          for (const f of geoArg.features) {
            let minx = Infinity, miny = Infinity, maxx = -Infinity, maxy = -Infinity
            const walkBox = (co) => {
              if (typeof co[0] === 'number') {
                minx = Math.min(minx, co[0]); maxx = Math.max(maxx, co[0])
                miny = Math.min(miny, co[1]); maxy = Math.max(maxy, co[1])
                return
              }
              for (const x of co) walkBox(x)
            }
            walkBox(f.geometry.coordinates)
            const [ax0, ay0] = c.convertToPixel({ geoIndex: 0 }, [minx, miny])
            const [ax1, ay1] = c.convertToPixel({ geoIndex: 0 }, [maxx, maxy])
            const bx0 = Math.min(ax0, ax1), bx1 = Math.max(ax0, ax1)
            const by0 = Math.min(ay0, ay1), by1 = Math.max(ay0, ay1)
            if (!(bx0 < sx1 && bx1 > sx0 && by0 < sy1 && by1 > sy0)) continue
            let hit = false
            const walkHit = (co) => {
              if (hit) return
              if (typeof co[0] === 'number') {
                const p = c.convertToPixel({ geoIndex: 0 }, co)
                if (inRect(p[0], p[1])) hit = true
                return
              }
              for (let i = 0; i < co.length; i++) {
                const ring = co[i]
                if (typeof ring[0] === 'number') {
                  // sample along the edge so a long segment crossing the rect is caught
                  for (let k = 0; k < ring.length - 1 && !hit; k++) {
                    const a = ring[k], b = ring[k + 1]
                    for (let s = 0; s <= 8 && !hit; s++) {
                      const t = s / 8
                      const p = c.convertToPixel({ geoIndex: 0 }, [a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t])
                      if (inRect(p[0], p[1])) hit = true
                    }
                  }
                  return
                }
                walkHit(ring)
              }
            }
            walkHit(f.geometry.coordinates)
            if (hit) landHits.push(f.properties?.name ?? '?')
          }
        }
        const inside = (p) => p.x >= 0 && p.x <= canvas.w && p.y >= 0 && p.y <= canvas.h
        const outsideBbox = pts.filter((p) => p.x < Math.min(p0[0], p1[0]) - 1 || p.x > Math.max(p0[0], p1[0]) + 1 || p.y < Math.min(p0[1], p1[1]) - 1 || p.y > Math.max(p0[1], p1[1]) + 1)
        return {
          canvas,
          panel: rect('.map-panel'),
          legend: rect('.map-legend'),
          scs: rect('.scs-panel'),
          side: rect('.side-col'),
          grid: rect('.workbench-grid'),
          docScrollH: document.documentElement.scrollHeight,
          bboxPx: { x0: Math.min(p0[0], p1[0]), y0: Math.min(p0[1], p1[1]), x1: Math.max(p0[0], p1[0]), y1: Math.max(p0[1], p1[1]) },
          controlPx: px,
          scatterCount: pts.length,
          scsLandHits: landHits,
          pointsOutsideBbox: outsideBbox.map((p) => ({ name: p.name, x: Math.round(p.x * 100) / 100, y: Math.round(p.y * 100) / 100, mode: p.mode })),
          pointsOutsideCanvas: pts.filter((p) => !inside(p)).length,
          scaleBarPx: rect('.lg-bar')?.w ?? 0,
          scaleLabel: document.querySelector('.lg-item.scale')?.textContent?.trim() ?? '',
          legendNote: [...document.querySelectorAll('.lg-note')].map((n) => n.textContent.trim()),
          zoom: Number(opt.geo?.[0]?.zoom ?? 1),
        }
      },
      { ctrl: control, cents: centroids, geoArg: provinces }
    )

  const atZoom1 = await probe()

  // anisotropy: px per km must be identical for every control pair and in x/y
  const pairs = control.pairwise_km
  const names = Object.keys(control.control_projected_km)
  const scales = []
  for (const key of Object.keys(pairs)) {
    const [a, b2] = key.split('-')
    const dx = atZoom1.controlPx[a][0] - atZoom1.controlPx[b2][0]
    const dy = atZoom1.controlPx[a][1] - atZoom1.controlPx[b2][1]
    const d = Math.hypot(dx, dy)
    scales.push({ pair: key, km: pairs[key], px: round(d, 3), pxPerKm: round(d / pairs[key], 6) })
  }
  const vals = scales.map((s) => s.pxPerKm)
  const mean = vals.reduce((s, v) => s + v, 0) / vals.length
  const aniso = ((Math.max(...vals) - Math.min(...vals)) / mean) * 100

  // axis-wise scale (x vs y) using axis-aligned control pairs
  const pxPerKmX = Math.abs((atZoom1.controlPx.shanghai[0] - atZoom1.controlPx.lhasa[0]) / (control.control_projected_km.shanghai[0] - control.control_projected_km.lhasa[0]))
  const pxPerKmY = Math.abs((atZoom1.controlPx.harbin[1] - atZoom1.controlPx.sanya[1]) / (control.control_projected_km.harbin[1] - control.control_projected_km.sanya[1]))

  // zoom through the real UI control so the scale bar's zoom handling is exercised
  await page.click('button[aria-label="放大地图"]')
  await page.click('button[aria-label="放大地图"]')
  await page.waitForTimeout(700)
  const atZoom2 = await probe()
  await page.click('button[title="复位地图缩放与平移"]')
  await page.waitForTimeout(400)

  await page.close()

  const bb = atZoom1.bboxPx
  const drawnW = bb.x1 - bb.x0
  const drawnH = bb.y1 - bb.y0
  const cw = atZoom1.canvas.w
  const ch = atZoom1.canvas.h
  const utilW = (drawnW / cw) * 100
  const utilH = (drawnH / ch) * 100
  const bb2 = atZoom2.bboxPx
  const drawnW2 = bb2.x1 - bb2.x0

  return {
    viewport: `${w}x${h}`,
    canvas: { w: round(cw), h: round(ch) },
    drawnMapPx: { w: round(drawnW), h: round(drawnH), aspect: round(drawnW / drawnH, 4) },
    expectedAspect: round(control.projection_bbox_km.ratio_w_h, 4),
    aspectErrorPct: round(Math.abs(drawnW / drawnH - control.projection_bbox_km.ratio_w_h) / control.projection_bbox_km.ratio_w_h * 100, 3),
    utilisation: { widthPct: round(utilW), heightPct: round(utilH), limitingAxis: utilW > utilH ? 'width' : 'height' },
    sideWhitespacePx: round(cw - drawnW),
    anisotropyPct: round(aniso, 4),
    pxPerKmX: round(pxPerKmX, 6),
    pxPerKmY: round(pxPerKmY, 6),
    xyScaleMismatchPct: round(Math.abs(pxPerKmX - pxPerKmY) / pxPerKmX * 100, 4),
    scaleBar: {
      atZoom1Px: round(atZoom1.scaleBarPx),
      atZoom2Px: round(atZoom2.scaleBarPx),
      correctPxAtZoom1: round(500 * pxPerKmX, 1),
      correctPxAtZoom2: round(500 * pxPerKmX * (drawnW2 / drawnW), 1),
      followsZoom: Math.abs(atZoom2.scaleBarPx - atZoom1.scaleBarPx) > 1,
      label: atZoom1.scaleLabel,
    },
    scatter: {
      count: atZoom1.scatterCount,
      outsideBbox: atZoom1.pointsOutsideBbox,
      outsideCanvas: atZoom1.pointsOutsideCanvas,
      scsCoversLand: atZoom1.scsLandHits,
    },
    layout: {
      panel: atZoom1.panel,
      legend: atZoom1.legend,
      scs: atZoom1.scs,
      side: atZoom1.side,
      docScrollH: atZoom1.docScrollH,
      mapBottomBelowFold: atZoom1.panel.y + atZoom1.panel.h > h,
      legendOverlapsMap: !!atZoom1.legend && !!atZoom1.canvas && atZoom1.legend.y < atZoom1.canvas.y + atZoom1.canvas.h,
      scsOverlapsMap: !!atZoom1.scs && !!atZoom1.canvas && atZoom1.scs.y < atZoom1.canvas.y + atZoom1.canvas.h,
    },
    controlScales: scales,
  }
}

const out = { generatedAt: new Date().toISOString(), base, viewports: [] }
for (const [w, h] of VIEWPORTS) {
  out.viewports.push(await measure(w, h))
  console.log(`measured ${w}x${h}`)
}
await browser.close()
fs.writeFileSync(outJson, JSON.stringify(out, null, 2))
console.log('wrote', outJson)
