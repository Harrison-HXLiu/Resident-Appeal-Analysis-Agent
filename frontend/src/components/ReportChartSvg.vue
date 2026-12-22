<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import type { ReportChart, ReportChartSeries } from '../api/phase9'

const props = defineProps<{ chart: ReportChart }>()

const PALETTE = [
  '#2a5570', '#4a90d9', '#2f9e6f', '#e69f00', '#cc79a7', '#d55e00', '#56b4e9', '#7c6bb0',
  '#009e73', '#b06a28', '#1f4e79', '#88a0b8', '#c25e5e', '#6f96b4', '#8c6d46', '#3f6d92',
]

const showTable = ref(false)
const hidden = ref<number[]>([])

watch(
  () => props.chart,
  () => {
    hidden.value = []
  }
)

function num(v: unknown): number | null {
  return typeof v === 'number' && Number.isFinite(v) ? v : null
}

/** Safe numeric formatter for SVG attributes — never emits NaN/Infinity. */
function coord(n: number): string {
  return Number.isFinite(n) ? String(Math.round(n * 100) / 100) : '0'
}

function fmtVal(v: number | null | undefined, digits = 1): string {
  if (v === null || v === undefined || !Number.isFinite(v)) return '—'
  return Number(v.toFixed(digits)).toLocaleString('zh-CN', { maximumFractionDigits: digits })
}

function unitSuffix(): string {
  const u = props.chart?.unit
  if (!u || u === '%') return '%'
  return ` ${u}`
}

function fmtUnit(v: number | null | undefined): string {
  if (v === null || v === undefined || !Number.isFinite(v)) return '—'
  return `${fmtVal(v, 1)}${unitSuffix()}`
}

function colorOf(i: number): string {
  const c = props.chart.series?.[i]?.color
  if (typeof c === 'string' && /^#[0-9a-fA-F]{3}([0-9a-fA-F]{3})?$/.test(c)) return c
  return PALETTE[i % PALETTE.length]
}

function contrastText(hex: string): string {
  const m = /^#([0-9a-fA-F]{6})$/.exec(hex)
  if (!m) return '#1f2d3d'
  const n = parseInt(m[1], 16)
  const r = (n >> 16) & 255
  const g = (n >> 8) & 255
  const b = n & 255
  const lum = (0.299 * r + 0.587 * g + 0.114 * b) / 255
  return lum < 0.55 ? '#ffffff' : '#1f2d3d'
}

function heatColor(tRaw: number): string {
  const tClamped = Math.max(0, Math.min(1, Number.isFinite(tRaw) ? tRaw : 0))
  const t = Math.pow(tClamped, 0.85)
  const r = Math.round(243 + (31 - 243) * t)
  const g = Math.round(246 + (78 - 246) * t)
  const b = Math.round(251 + (121 - 251) * t)
  return `#${[r, g, b].map((x) => x.toString(16).padStart(2, '0')).join('')}`
}

function visualUnits(s: string): number {
  let u = 0
  for (const ch of s) u += (ch.codePointAt(0) ?? 0) > 255 ? 1 : 0.55
  return u
}

function truncateUnits(s: string, maxUnits: number): string {
  if (visualUnits(s) <= maxUnits) return s
  let acc = 0
  let out = ''
  for (const ch of s) {
    const w = (ch.codePointAt(0) ?? 0) > 255 ? 1 : 0.55
    if (acc + w > maxUnits) break
    out += ch
    acc += w
  }
  return `${out}…`
}

function wrapLines(text: string, maxUnits: number, maxLines = 2): string[] {
  const chars = Array.from(text.replace(/\s+/g, ' ').trim())
  if (!chars.length) return []
  const lines: string[] = []
  let idx = 0
  while (idx < chars.length && lines.length < maxLines) {
    if (lines.length === maxLines - 1) {
      lines.push(truncateUnits(chars.slice(idx).join(''), maxUnits))
      break
    }
    let cur = ''
    let u = 0
    while (idx < chars.length) {
      const ch = chars[idx]
      const w = (ch.codePointAt(0) ?? 0) > 255 ? 1 : 0.55
      if (u + w > maxUnits && cur) break
      cur += ch
      u += w
      idx++
    }
    lines.push(cur)
  }
  return lines
}

function extractItems(raw: unknown): string[] {
  if (raw === null || raw === undefined) return []
  if (typeof raw === 'string') return raw.split(/[、,，;；|]/).map((s) => s.trim()).filter(Boolean)
  if (Array.isArray(raw)) {
    const out: string[] = []
    for (const it of raw) {
      if (it === null || it === undefined) continue
      if (typeof it === 'string' || typeof it === 'number') {
        const s = String(it).trim()
        if (s) out.push(s)
      } else if (typeof it === 'object') {
        const o = it as Record<string, unknown>
        const nm = o.l2_name ?? o.name ?? o.label ?? o.item ?? o.title ?? o.l1_name
        if (typeof nm === 'string' && nm.trim()) out.push(nm.trim())
      }
    }
    return out
  }
  if (typeof raw === 'object') {
    const o = raw as Record<string, unknown>
    return extractItems(o.names ?? o.items ?? o.labels ?? [])
  }
  return []
}

function rowRawItems(rowIdx: number, label: string): string[] {
  const ibl = props.chart.extra?.items_by_label
  if (ibl === null || ibl === undefined) return []
  if (Array.isArray(ibl)) return rowIdx < ibl.length ? extractItems(ibl[rowIdx]) : []
  if (typeof ibl === 'object') {
    const map = ibl as Record<string, unknown>
    return extractItems(map[label])
  }
  return []
}

function isHidden(i: number): boolean {
  return hidden.value.includes(i)
}

function toggleSeries(i: number) {
  hidden.value = isHidden(i) ? hidden.value.filter((x) => x !== i) : [...hidden.value, i]
}

interface AxisScale {
  min: number
  max: number
  ticks: number[]
  decimals: number
}

function axisScale(vals: (number | null)[]): AxisScale {
  const finite = vals.filter((v): v is number => v !== null && Number.isFinite(v))
  const maxRaw = finite.length ? Math.max(...finite) : 0
  const minRaw = finite.length ? Math.min(0, ...finite) : 0
  if (maxRaw <= 0 && minRaw >= 0) {
    return { min: 0, max: 10, ticks: [0, 2.5, 5, 7.5, 10], decimals: 1 }
  }
  const span = Math.max(1e-6, maxRaw - minRaw)
  const rough = span / 4
  const pow = Math.pow(10, Math.floor(Math.log10(rough)))
  const norm = rough / pow
  let step = (norm <= 1 ? 1 : norm <= 2 ? 2 : norm <= 2.5 ? 2.5 : norm <= 5 ? 5 : 10) * pow
  let minTick = Math.floor(minRaw / step) * step
  let maxTick = Math.ceil(maxRaw / step) * step || step
  while (Math.round((maxTick - minTick) / step) > 8) {
    step *= 2
    minTick = Math.floor(minRaw / step) * step
    maxTick = Math.ceil(maxRaw / step) * step || step
  }
  const decimals = step < 0.1 ? 2 : step < 1 ? 1 : 0
  const ticks: number[] = []
  for (let i = 0; i <= 12; i++) {
    const v = Number((minTick + i * step).toFixed(6))
    if (v > maxTick + step * 0.001) break
    ticks.push(v)
  }
  return { min: minTick, max: maxTick, ticks, decimals }
}

function fmtTick(v: number, decimals: number): string {
  const n = Number(v.toFixed(Math.max(0, decimals)))
  return `${n}${props.chart.unit === undefined || props.chart.unit === '%' ? '%' : ''}`
}

/* ---- template row models (all geometry precomputed as safe strings) ---- */

interface RectModel {
  key: string
  x: string
  y: string
  w: string
  h: string
  fill: string
  title: string
  label?: string
  labelX?: string
  labelY?: string
  labelFill?: string
}

interface StackRowModel {
  key: string
  label: string
  labelY: string
  totalText: string
  segs: RectModel[]
  subLines: { y: string; text: string; full: string }[]
}

interface BarRowModel {
  key: string
  label: string
  labelY: string
  bars: RectModel[]
  valLabels: { x: string; y: string; text: string; anchor: string }[]
  naMarks: { x: string; y: string }[]
}

interface GroupModel {
  key: string
  label: string
  fullLabel: string
  labelX: string
  labelY: string
  rotate: boolean
  bars: RectModel[]
  valLabels: { x: string; y: string; text: string; anchor: string }[]
  naMarks: { x: string; y: string }[]
}

interface LineModel {
  key: string
  name: string
  color: string
  points: string
  circles: { cx: string; cy: string; title: string }[]
  lastLabel?: { x: string; y: string; text: string }
}

interface HeatCellModel {
  key: string
  x: string
  y: string
  w: string
  h: string
  fill: string
  text: string
  textX: string
  textY: string
  textFill: string
  title: string
}

interface Layout {
  w: number
  h: number
  empty: boolean
  legend: { idx: number; name: string; color: string }[]
  stacks: StackRowModel[]
  stackGrid: { x1: string; x2: string; y1: string; y2: string }[]
  stackTicks: { x: string; y: string; text: string }[]
  barRows: BarRowModel[]
  barGrid: { x1: string; x2: string; y1: string; y2: string }[]
  barTicks: { x: string; y: string; text: string }[]
  barBase: { x: string; y1: string; y2: string } | null
  lines: LineModel[]
  lineGrid: { x1: string; x2: string; y1: string; y2: string }[]
  lineYTicks: { x: string; y: string; text: string }[]
  lineXTicks: { x: string; y: string; text: string; full: string; rotate: boolean }[]
  lineAxis: { x1: string; y1: string; x2: string; y2: string }[]
  unitText: string
  groups: GroupModel[]
  gGrid: { x1: string; x2: string; y1: string; y2: string }[]
  gYTicks: { x: string; y: string; text: string }[]
  gAxis: { x1: string; y1: string; x2: string; y2: string }[]
  heatRows: { key: string; label: string; full: string; y: string }[]
  heatCols: { key: string; name: string; full: string; x: string; y: string }[]
  heatCells: HeatCellModel[]
  heatLegendY: number
  heatSwatches: { x: string; y: string; fill: string }[]
  heatMaxLabel: string
}

function seriesValuesAt(s: ReportChartSeries | undefined, r: number): number | null {
  return s && Array.isArray(s.values) ? num(s.values[r]) : null
}

const layout = computed<Layout>(() => {
  const c = props.chart
  const kind = c?.kind
  const labels = Array.isArray(c?.labels) ? c.labels.map((x) => String(x ?? '')) : []
  const series = Array.isArray(c?.series) ? c.series : []
  const visIdx = series.map((_, i) => i).filter((i) => !hidden.value.includes(i))
  const legend = series.map((s, i) => ({ idx: i, name: s.name || `系列${i + 1}`, color: colorOf(i) }))

  const L: Layout = {
    w: 960,
    h: 300,
    empty: false,
    legend,
    stacks: [],
    stackGrid: [],
    stackTicks: [],
    barRows: [],
    barGrid: [],
    barTicks: [],
    barBase: null,
    lines: [],
    lineGrid: [],
    lineYTicks: [],
    lineXTicks: [],
    lineAxis: [],
    unitText: '',
    groups: [],
    gGrid: [],
    gYTicks: [],
    gAxis: [],
    heatRows: [],
    heatCols: [],
    heatCells: [],
    heatLegendY: 0,
    heatSwatches: [],
    heatMaxLabel: '',
  }

  if (kind === 'heatmap') {
    const extra = c.extra ?? {}
    const matrix = Array.isArray(extra.matrix) ? extra.matrix : null
    const useMatrix = series.length === 0 && matrix !== null
    const colNames = useMatrix
      ? Array.isArray(extra.col_labels) && extra.col_labels.length
        ? extra.col_labels.map((x) => String(x))
        : Array.from({ length: matrix?.[0]?.length ?? 0 }, (_, i) => `列${i + 1}`)
      : series.map((s, i) => s.name || `系列${i + 1}`)
    if (!labels.length || !colNames.length) {
      L.empty = true
      return L
    }
    const cellVal = (r: number, col: number): number | null => {
      if (useMatrix) return num(matrix?.[r]?.[col])
      return seriesValuesAt(series[col], r)
    }
    const allVals: number[] = []
    for (let r = 0; r < labels.length; r++) {
      for (let col = 0; col < colNames.length; col++) {
        const v = cellVal(r, col)
        if (v !== null) allVals.push(v)
      }
    }
    const maxData = allVals.length ? Math.max(...allVals) : 1
    const scaleMax = maxData > 0 ? Math.ceil(maxData * 10) / 10 || 1 : 1
    const colW = Math.max(84, Math.min(108, Math.floor(820 / colNames.length)))
    const leftPad = 168
    L.w = Math.max(920, Math.round(leftPad + colNames.length * colW + 56))
    const dispCols = colNames.map((n) => truncateUnits(n, 13))
    const maxColUnits = Math.max(1, ...dispCols.map((s) => visualUnits(s)))
    const rad40 = (40 * Math.PI) / 180
    const rise = maxColUnits * 12.5 * Math.sin(rad40) + 12.5 * Math.cos(rad40)
    const headerH = Math.ceil(rise + 34)
    const rowH = 38

    L.heatCols = colNames.map((full, col) => {
      const ax = leftPad + col * colW + colW - 6
      const ay = headerH - 18
      return {
        key: `c-${col}`,
        name: dispCols[col],
        full,
        x: coord(ax),
        y: coord(ay),
      }
    })

    labels.forEach((rlabel, r) => {
      const rowTop = headerH + r * rowH
      L.heatRows.push({
        key: `r-${r}`,
        label: truncateUnits(rlabel, 13),
        full: rlabel,
        y: coord(rowTop + rowH / 2 + 4.5),
      })
      for (let col = 0; col < colNames.length; col++) {
        const v = cellVal(r, col)
        const cellX = leftPad + col * colW + 1.5
        const cellW = colW - 3
        const fill = v === null ? '#f0efeb' : heatColor(v / scaleMax)
        L.heatCells.push({
          key: `cell-${r}-${col}`,
          x: coord(cellX),
          y: coord(rowTop + 2),
          w: coord(cellW),
          h: coord(rowH - 4),
          fill,
          text: v === null ? '—' : fmtUnit(v),
          textX: coord(cellX + cellW / 2),
          textY: coord(rowTop + rowH / 2 + 4),
          textFill: v === null ? '#8a94a0' : contrastText(fill),
          title: `${rlabel} · ${colNames[col]}：${fmtUnit(v)}`,
        })
      }
    })

    L.heatLegendY = Math.round(headerH + labels.length * rowH + 20)
    const swY = L.heatLegendY
    for (let k = 0; k < 24; k++) {
      L.heatSwatches.push({
        x: coord(leftPad + 28 + k * 14),
        y: coord(swY),
        fill: heatColor(k / 23),
      })
    }
    L.heatMaxLabel = `${fmtVal(scaleMax, 1)}${unitSuffix()}`
    L.h = Math.round(swY + 32)
    return L
  }

  // Other kinds require labels and at least one visible series.
  if (!labels.length || !visIdx.length || !series.length) {
    L.empty = true
    return L
  }

  if (kind === 'stacked_barh') {
    const left = 156
    const right = 64
    const barW = L.w - left - right
    const barH = 22
    const top = 22
    const bottom = 34
    const maxUnits = Math.max(20, Math.floor((barW - 12) / 11))

    const rowMeta = labels.map((label, r) => {
      const rawItems = rowRawItems(r, label)
      const textItems = rawItems.length ? rawItems : visIdx.slice(0, 6).map((i) => series[i].name)
      const joined = textItems.filter(Boolean).join('、')
      return { r, label, rawItems, lines: wrapLines(joined, maxUnits, 2), fullText: joined }
    })
    const hasSub = rowMeta.some((m) => m.lines.length > 0)
    const maxLines = hasSub ? Math.max(1, ...rowMeta.map((m) => m.lines.length)) : 0
    const pitch = barH + (hasSub ? 14 + maxLines * 14 : 0) + 14

    const sums: number[] = labels.map((_, r) => {
      let s = 0
      for (const si of visIdx) {
        const v = seriesValuesAt(series[si], r)
        if (v !== null && v > 0) s += v
      }
      return s
    })
    const scaleMax = Math.max(100, ...sums)

    for (const meta of rowMeta) {
      const { r, label } = meta
      const barY = top + r * pitch
      const labelY = barY + barH / 2 + 4
      const segs: RectModel[] = []
      let xCursor = left
      for (const si of visIdx) {
        const v = seriesValuesAt(series[si], r)
        if (v === null || v < 0) continue
        const remain = left + barW - xCursor
        const w = Math.max(0, Math.min((v / scaleMax) * barW, remain))
        const itemName = meta.rawItems.length === visIdx.length ? meta.rawItems[visIdx.indexOf(si)] : ''
        const title = itemName
          ? `${label} · ${itemName}（${series[si].name}）：${fmtUnit(v)}`
          : `${label} · ${series[si].name}：${fmtUnit(v)}`
        if (w > 0.2) {
          const fill = colorOf(si)
          segs.push({
            key: `seg-${r}-${si}`,
            x: coord(xCursor),
            y: coord(barY),
            w: coord(w),
            h: coord(barH),
            fill,
            title,
            label: w >= 36 ? fmtUnit(v) : undefined,
            labelX: coord(xCursor + w / 2),
            labelY: coord(barY + 15),
            labelFill: contrastText(fill),
          })
        }
        xCursor += w
      }
      L.stacks.push({
        key: `srow-${r}`,
        label: truncateUnits(label, 16),
        labelY: coord(labelY),
        totalText: sums[r] > 0 ? fmtUnit(sums[r]) : '',
        segs,
        subLines: meta.lines.map((text, k) => ({
          y: coord(barY + barH + 16 + k * 14),
          text,
          full: meta.fullText,
        })),
      })
    }

    const plotBottom = top + labels.length * pitch - 10
    for (const f of [0, 0.25, 0.5, 0.75, 1]) {
      const gx = coord(left + barW * f)
      L.stackGrid.push({ x1: gx, x2: gx, y1: coord(top - 4), y2: coord(plotBottom) })
      L.stackTicks.push({
        x: gx,
        y: coord(plotBottom + 22),
        text: !props.chart.unit || props.chart.unit === '%' ? `${Math.round(f * 100)}%` : fmtVal(f * scaleMax, 0),
      })
    }
    L.h = Math.round(plotBottom + bottom)
    return L
  }

  if (kind === 'barh') {
    const left = 164
    const right = 76
    const plotW = L.w - left - right
    const allVals: (number | null)[] = []
    for (const si of visIdx) for (let r = 0; r < labels.length; r++) allVals.push(seriesValuesAt(series[si], r))
    const axis = axisScale(allVals)
    const scaleX = (v: number) => left + ((v - axis.min) / (axis.max - axis.min || 1)) * plotW
    const baseX = scaleX(0)
    const nVis = visIdx.length
    const bh = nVis === 1 ? 22 : nVis <= 3 ? 14 : 11
    const slot = bh + 4
    const rowSpan = nVis * slot + 12
    const pitch = rowSpan + 8
    const top = 16
    const bottom = 32
    L.h = Math.round(top + labels.length * pitch + bottom)

    for (let r = 0; r < labels.length; r++) {
      const label = labels[r]
      const rowTop = top + r * pitch
      const bars: RectModel[] = []
      const valLabels: { x: string; y: string; text: string; anchor: string }[] = []
      const naMarks: { x: string; y: string }[] = []
      visIdx.forEach((si, k) => {
        const v = seriesValuesAt(series[si], r)
        const y = rowTop + 6 + k * slot
        if (v === null) {
          naMarks.push({ x: coord(baseX + 4), y: coord(y + bh - 3) })
          return
        }
        const vx = scaleX(v)
        const bx = Math.min(baseX, vx)
        const bw = Math.max(0, Math.abs(vx - baseX))
        bars.push({
          key: `b-${r}-${si}`,
          x: coord(bx),
          y: coord(y),
          w: coord(bw),
          h: coord(bh),
          fill: colorOf(si),
          title: `${label} · ${series[si].name}：${fmtUnit(v)}`,
        })
        valLabels.push({
          x: coord(v >= 0 ? bx + bw + 5 : bx - 5),
          y: coord(y + bh - 3.5),
          text: fmtUnit(v),
          anchor: v >= 0 ? 'start' : 'end',
        })
      })
      L.barRows.push({
        key: `br-${r}`,
        label: truncateUnits(label, 14),
        labelY: coord(rowTop + rowSpan / 2 + 4),
        bars,
        valLabels,
        naMarks,
      })
    }

    for (const t of axis.ticks) {
      const gx = coord(scaleX(t))
      L.barGrid.push({ x1: gx, x2: gx, y1: coord(top), y2: coord(top + labels.length * pitch - 4) })
      L.barTicks.push({ x: gx, y: coord(top + labels.length * pitch + 22), text: fmtTick(t, axis.decimals) })
    }
    L.barBase = { x: coord(baseX), y1: coord(top), y2: coord(top + labels.length * pitch - 4) }
    return L
  }

  if (kind === 'line') {
    const left = 60
    const right = 78
    const top = 32
    L.h = 370
    const maxUnits = Math.max(0, ...labels.map((l) => visualUnits(l)))
    const rotateX = labels.length > 10 || maxUnits > 8
    const bottom = rotateX ? 68 : 46
    const plotW = L.w - left - right
    const plotH = L.h - top - bottom

    const allVals: (number | null)[] = []
    for (const si of visIdx) for (let r = 0; r < labels.length; r++) allVals.push(seriesValuesAt(series[si], r))
    const axis = axisScale(allVals)
    const xAt = (j: number) => (labels.length <= 1 ? left + plotW / 2 : left + (plotW * j) / (labels.length - 1))
    const yAt = (v: number) => top + plotH - ((v - axis.min) / (axis.max - axis.min || 1)) * plotH

    for (const t of axis.ticks) {
      const gy = coord(yAt(t))
      L.lineGrid.push({ x1: coord(left), x2: coord(left + plotW), y1: gy, y2: gy })
      L.lineYTicks.push({ x: coord(left - 8), y: coord(yAt(t) + 4), text: fmtTick(t, axis.decimals) })
    }
    L.lineAxis.push(
      { x1: coord(left), y1: coord(top), x2: coord(left), y2: coord(top + plotH) },
      { x1: coord(left), y1: coord(top + plotH), x2: coord(left + plotW), y2: coord(top + plotH) }
    )
    labels.forEach((lbl, j) => {
      const x = xAt(j)
      L.lineXTicks.push({
        x: coord(x),
        y: coord(top + plotH + 22),
        text: truncateUnits(lbl, 12),
        full: lbl,
        rotate: rotateX,
      })
    })

    for (const si of visIdx) {
      const pts: { x: number; y: number; v: number; j: number }[] = []
      for (let j = 0; j < labels.length; j++) {
        const v = seriesValuesAt(series[si], j)
        if (v !== null) pts.push({ x: xAt(j), y: yAt(v), v, j })
      }
      const color = colorOf(si)
      L.lines.push({
        key: `ln-${si}`,
        name: series[si].name,
        color,
        points: pts.map((p) => `${coord(p.x)},${coord(p.y)}`).join(' '),
        circles: pts.map((p) => ({
          cx: coord(p.x),
          cy: coord(p.y),
          title: `${labels[p.j]} · ${series[si].name}：${fmtUnit(p.v)}`,
        })),
        lastLabel:
          pts.length && visIdx.length <= 6
            ? { x: coord(pts[pts.length - 1].x + 9), y: coord(pts[pts.length - 1].y + 4), text: fmtUnit(pts[pts.length - 1].v) }
            : undefined,
      })
    }
    L.unitText = c.unit ? `单位：${c.unit}` : ''
    return L
  }

  if (kind === 'grouped_bar') {
    const left = 60
    const right = 26
    const top = 34
    L.h = 410
    const maxUnits = Math.max(0, ...labels.map((l) => visualUnits(l)))
    const rotateX = maxUnits > 6 || labels.length > 10
    const bottom = rotateX ? Math.ceil(Math.min(maxUnits, 18) * 12 * Math.sin((26 * Math.PI) / 180)) + 32 : 48
    L.h = top + Math.round(L.h - top - 48) + bottom
    const plotW = L.w - left - right
    const plotH = L.h - top - bottom

    const allVals: (number | null)[] = []
    for (const si of visIdx) for (let r = 0; r < labels.length; r++) allVals.push(seriesValuesAt(series[si], r))
    const axis = axisScale(allVals)
    const yAt = (v: number) => top + plotH - ((v - axis.min) / (axis.max - axis.min || 1)) * plotH
    const zeroY = yAt(0)

    for (const t of axis.ticks) {
      const gy = coord(yAt(t))
      L.gGrid.push({ x1: coord(left), x2: coord(left + plotW), y1: gy, y2: gy })
      L.gYTicks.push({ x: coord(left - 8), y: coord(yAt(t) + 4), text: fmtTick(t, axis.decimals) })
    }
    L.gAxis.push({ x1: coord(left), y1: coord(zeroY), x2: coord(left + plotW), y2: coord(zeroY) })

    const bandW = plotW / Math.max(1, labels.length)
    const nVis = visIdx.length
    const barW = Math.min(42, (bandW * 0.78) / Math.max(1, nVis))
    const groupOffset = (bandW - barW * nVis) / 2
    const showVals = labels.length <= 12 && nVis <= 5

    labels.forEach((label, j) => {
      const labelX = left + j * bandW + bandW / 2
      const labelY = top + plotH + 20
      const bars: RectModel[] = []
      const valLabels: { x: string; y: string; text: string; anchor: string }[] = []
      const naMarks: { x: string; y: string }[] = []
      visIdx.forEach((si, k) => {
        const v = seriesValuesAt(series[si], j)
        const bx = left + j * bandW + groupOffset + k * barW
        if (v === null) {
          naMarks.push({ x: coord(bx + barW / 2), y: coord(zeroY - 6) })
          return
        }
        const vy = yAt(v)
        const by = Math.min(zeroY, vy)
        const bh = Math.max(0, Math.abs(zeroY - vy))
        bars.push({
          key: `gb-${j}-${si}`,
          x: coord(bx),
          y: coord(by),
          w: coord(barW),
          h: coord(bh),
          fill: colorOf(si),
          title: `${label} · ${series[si].name}：${fmtUnit(v)}`,
        })
        if (showVals) {
          valLabels.push({
            x: coord(bx + barW / 2),
            y: coord(v >= 0 ? by - 5 : by + bh + 12),
            text: fmtVal(v, 1),
            anchor: 'middle',
          })
        }
      })
      L.groups.push({
        key: `grp-${j}`,
        label: truncateUnits(label, 18),
        fullLabel: label,
        labelX: coord(labelX),
        labelY: coord(labelY),
        rotate: rotateX,
        bars,
        valLabels,
        naMarks,
      })
    })
    return L
  }

  L.empty = true
  return L
})

const viewBox = computed(() => `0 0 ${coord(layout.value.w)} ${coord(layout.value.h)}`)

/* ---- accessible table model ---- */
const tableCols = computed(() => {
  const c = props.chart
  if (c?.series?.length) return c.series.map((s, i) => s.name || `系列${i + 1}`)
  if (Array.isArray(c?.extra?.matrix) && c.extra?.col_labels?.length) return c.extra.col_labels.map((x) => String(x))
  return []
})

function tableCell(r: number, cIdx: number): string {
  const s = props.chart.series?.[cIdx]
  let v: number | null = null
  if (s) v = seriesValuesAt(s, r)
  else if (Array.isArray(props.chart.extra?.matrix)) v = num(props.chart.extra?.matrix?.[r]?.[cIdx])
  if (v === null) return '—'
  return Number.isInteger(v) ? v.toLocaleString('zh-CN') : v.toLocaleString('zh-CN', { maximumFractionDigits: 2 })
}
</script>

<template>
  <div class="rcs-root" :data-chart-kind="chart.kind">
    <div v-if="layout.legend.length && chart.kind !== 'heatmap'" class="rcs-legend" aria-label="图表图例">
      <button
        v-for="lg in layout.legend"
        :key="lg.idx"
        type="button"
        class="rcs-legend-chip"
        :class="{ off: isHidden(lg.idx) }"
        :aria-pressed="!isHidden(lg.idx)"
        :title="isHidden(lg.idx) ? '点击显示该系列' : '点击隐藏该系列'"
        @click="toggleSeries(lg.idx)"
      >
        <span class="rcs-swatch" :style="{ backgroundColor: lg.color }"></span>
        <span class="rcs-lg-name">{{ lg.name }}</span>
      </button>
    </div>

    <p v-if="layout.empty" class="rcs-empty muted">暂无图表数据</p>

    <div v-else class="rcs-svg-box">
      <svg
        :viewBox="viewBox"
        class="rcs-svg"
        role="img"
        :aria-label="chart.title || '统计图表'"
        preserveAspectRatio="xMidYMid meet"
      >
        <!-- stacked_barh -->
        <g v-if="chart.kind === 'stacked_barh'">
          <g stroke="#edf1f5" stroke-width="1">
            <line v-for="(g, i) in layout.stackGrid" :key="'sg' + i" :x1="g.x1" :y1="g.y1" :x2="g.x2" :y2="g.y2" />
          </g>
          <g v-for="row in layout.stacks" :key="row.key">
            <text x="146" :y="row.labelY" text-anchor="end" font-size="12" fill="#22313d">
              {{ row.label }}
            </text>
            <rect
              v-for="seg in row.segs"
              :key="seg.key"
              :x="seg.x"
              :y="seg.y"
              :width="seg.w"
              :height="seg.h"
              :fill="seg.fill"
              stroke="#ffffff"
              stroke-width="0.8"
            >
              <title>{{ seg.title }}</title>
            </rect>
            <template v-for="seg in row.segs" :key="seg.key + '-lbl'">
              <text
                v-if="seg.label"
                :x="seg.labelX"
                :y="seg.labelY"
                text-anchor="middle"
                font-size="10.5"
                :fill="seg.labelFill"
              >{{ seg.label }}</text>
            </template>
            <text v-if="row.totalText" :x="layout.w - 8" :y="row.labelY" text-anchor="end" font-size="11" fill="#5f6b77">
              {{ row.totalText }}
            </text>
            <text v-for="(sl, i) in row.subLines" :key="row.key + '-sub' + i" :x="156" :y="sl.y" font-size="11" fill="#5f6b77">
              {{ sl.text }}
              <title>{{ sl.full }}</title>
            </text>
          </g>
          <g font-size="11" fill="#5f6b77" text-anchor="middle">
            <text v-for="(t, i) in layout.stackTicks" :key="'st' + i" :x="t.x" :y="t.y">{{ t.text }}</text>
          </g>
        </g>

        <!-- barh -->
        <g v-else-if="chart.kind === 'barh'">
          <g stroke="#edf1f5" stroke-width="1">
            <line v-for="(g, i) in layout.barGrid" :key="'bg' + i" :x1="g.x1" :y1="g.y1" :x2="g.x2" :y2="g.y2" />
          </g>
          <line
            v-if="layout.barBase"
            :x1="layout.barBase.x"
            :y1="layout.barBase.y1"
            :x2="layout.barBase.x"
            :y2="layout.barBase.y2"
            stroke="#cbd5e1"
            stroke-width="1"
          />
          <g v-for="row in layout.barRows" :key="row.key">
            <text x="154" :y="row.labelY" text-anchor="end" font-size="12" fill="#22313d">{{ row.label }}</text>
            <rect
              v-for="b in row.bars"
              :key="b.key"
              :x="b.x"
              :y="b.y"
              :width="b.w"
              :height="b.h"
              :fill="b.fill"
              rx="2"
            >
              <title>{{ b.title }}</title>
            </rect>
            <text
              v-for="(vl, i) in row.valLabels"
              :key="row.key + '-vl' + i"
              :x="vl.x"
              :y="vl.y"
              :text-anchor="vl.anchor"
              font-size="11"
              fill="#3c4a58"
            >{{ vl.text }}</text>
            <text
              v-for="(nm, i) in row.naMarks"
              :key="row.key + '-na' + i"
              :x="nm.x"
              :y="nm.y"
              font-size="11"
              fill="#8a94a0"
            >—</text>
          </g>
          <g font-size="11" fill="#5f6b77" text-anchor="middle">
            <text v-for="(t, i) in layout.barTicks" :key="'bt' + i" :x="t.x" :y="t.y">{{ t.text }}</text>
          </g>
        </g>

        <!-- line -->
        <g v-else-if="chart.kind === 'line'">
          <text v-if="layout.unitText" x="12" y="16" font-size="11" fill="#5f6b77">{{ layout.unitText }}</text>
          <g stroke="#edf1f5" stroke-width="1">
            <line v-for="(g, i) in layout.lineGrid" :key="'lg' + i" :x1="g.x1" :y1="g.y1" :x2="g.x2" :y2="g.y2" />
          </g>
          <g stroke="#cbd5e1" stroke-width="1">
            <line v-for="(a, i) in layout.lineAxis" :key="'la' + i" :x1="a.x1" :y1="a.y1" :x2="a.x2" :y2="a.y2" />
          </g>
          <g font-size="11" fill="#5f6b77" text-anchor="end">
            <text v-for="(t, i) in layout.lineYTicks" :key="'lyt' + i" :x="t.x" :y="t.y">{{ t.text }}</text>
          </g>
          <g v-for="ln in layout.lines" :key="ln.key">
            <polyline
              v-if="ln.circles.length >= 2"
              :points="ln.points"
              fill="none"
              :stroke="ln.color"
              stroke-width="2.2"
              stroke-linejoin="round"
              stroke-linecap="round"
            />
            <circle
              v-for="(pt, i) in ln.circles"
              :key="ln.key + '-pt' + i"
              :cx="pt.cx"
              :cy="pt.cy"
              r="3.6"
              :fill="ln.color"
              stroke="#ffffff"
              stroke-width="1.2"
            >
              <title>{{ pt.title }}</title>
            </circle>
            <text
              v-if="ln.lastLabel"
              :x="ln.lastLabel.x"
              :y="ln.lastLabel.y"
              font-size="10.5"
              :fill="ln.color"
            >{{ ln.lastLabel.text }}</text>
          </g>
          <g font-size="11" fill="#5f6b77">
            <text
              v-for="(t, i) in layout.lineXTicks"
              :key="'lxt' + i"
              :x="t.x"
              :y="t.y"
              :text-anchor="t.rotate ? 'end' : 'middle'"
              :transform="t.rotate ? `rotate(-30 ${t.x} ${t.y})` : undefined"
            >{{ t.text }}<title>{{ t.full }}</title></text>
          </g>
        </g>

        <!-- grouped_bar -->
        <g v-else-if="chart.kind === 'grouped_bar'">
          <g stroke="#edf1f5" stroke-width="1">
            <line v-for="(g, i) in layout.gGrid" :key="'gg' + i" :x1="g.x1" :y1="g.y1" :x2="g.x2" :y2="g.y2" />
          </g>
          <g font-size="11" fill="#5f6b77" text-anchor="end">
            <text v-for="(t, i) in layout.gYTicks" :key="'gyt' + i" :x="t.x" :y="t.y">{{ t.text }}</text>
          </g>
          <g stroke="#cbd5e1" stroke-width="1">
            <line v-for="(a, i) in layout.gAxis" :key="'ga' + i" :x1="a.x1" :y1="a.y1" :x2="a.x2" :y2="a.y2" />
          </g>
          <g v-for="grp in layout.groups" :key="grp.key">
            <rect
              v-for="b in grp.bars"
              :key="b.key"
              :x="b.x"
              :y="b.y"
              :width="b.w"
              :height="b.h"
              :fill="b.fill"
              rx="2"
            >
              <title>{{ b.title }}</title>
            </rect>
            <text
              v-for="(vl, i) in grp.valLabels"
              :key="grp.key + '-vl' + i"
              :x="vl.x"
              :y="vl.y"
              :text-anchor="vl.anchor"
              font-size="10.5"
              fill="#3c4a58"
            >{{ vl.text }}</text>
            <text
              v-for="(nm, i) in grp.naMarks"
              :key="grp.key + '-na' + i"
              :x="nm.x"
              :y="nm.y"
              text-anchor="middle"
              font-size="10.5"
              fill="#8a94a0"
            >—</text>
            <text
              :x="grp.labelX"
              :y="grp.labelY"
              :text-anchor="grp.rotate ? 'end' : 'middle'"
              :transform="grp.rotate ? `rotate(-26 ${grp.labelX} ${grp.labelY})` : undefined"
              font-size="11.5"
              fill="#3c4a58"
            >{{ grp.label }}<title>{{ grp.fullLabel }}</title></text>
          </g>
        </g>

        <!-- heatmap -->
        <g v-else-if="chart.kind === 'heatmap'">
          <g class="heat-col-labels" font-size="12.5" fill="#22313d">
            <text
              v-for="c in layout.heatCols"
              :key="c.key"
              :x="c.x"
              :y="c.y"
              text-anchor="end"
              :transform="`rotate(40 ${c.x} ${c.y})`"
            >{{ c.name }}<title>{{ c.full }}</title></text>
          </g>
          <g font-size="12.5" fill="#22313d">
            <text v-for="r in layout.heatRows" :key="r.key" x="156" :y="r.y" text-anchor="end">
              {{ r.label }}<title>{{ r.full }}</title>
            </text>
          </g>
          <g>
            <rect
              v-for="cell in layout.heatCells"
              :key="cell.key"
              data-cell="1"
              :x="cell.x"
              :y="cell.y"
              :width="cell.w"
              :height="cell.h"
              :fill="cell.fill"
              rx="3"
            >
              <title>{{ cell.title }}</title>
            </rect>
            <text
              v-for="cell in layout.heatCells"
              :key="cell.key + '-t'"
              :x="cell.textX"
              :y="cell.textY"
              text-anchor="middle"
              font-size="11.5"
              :fill="cell.textFill"
            >{{ cell.text }}</text>
          </g>
          <g font-size="11" fill="#5f6b77">
            <text x="190" :y="Number(layout.heatLegendY) + 10" text-anchor="end">{{ !chart.unit || chart.unit === '%' ? '0%' : '0' }}</text>
            <rect
              v-for="(sw, i) in layout.heatSwatches"
              :key="'sw' + i"
              :x="sw.x"
              :y="sw.y"
              width="14"
              height="11"
              :fill="sw.fill"
            />
            <text :x="Number(168 + 28 + layout.heatSwatches.length * 14 + 6)" :y="Number(layout.heatLegendY) + 10">
              {{ layout.heatMaxLabel }}
            </text>
          </g>
        </g>
      </svg>
    </div>

    <div v-if="chart.labels?.length || tableCols.length" class="rcs-table-area">
      <button
        type="button"
        class="btn small ghost rcs-toggle-btn no-print"
        :aria-expanded="showTable"
        @click="showTable = !showTable"
      >{{ showTable ? '收起数据表' : '显示数据表' }}</button>
      <div v-show="showTable" class="rcs-table-panel">
        <table class="rcs-table">
          <caption>{{ chart.title || '图表数据表' }}<template v-if="chart.unit">（单位：{{ chart.unit }}）</template></caption>
          <thead>
            <tr>
              <th scope="col">{{ chart.x_label || '分类' }}</th>
              <th v-for="(name, i) in tableCols" :key="i" scope="col" class="r">{{ name }}</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="(label, r) in chart.labels" :key="r">
              <th scope="row">{{ label }}</th>
              <td v-for="(_, cIdx) in tableCols" :key="cIdx" class="r num">{{ tableCell(r, cIdx) }}</td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>
  </div>
</template>

<style scoped>
.rcs-root { width: 100%; max-width: 100%; }
.rcs-legend {
  display: flex; flex-wrap: wrap; gap: 6px 8px; align-items: center;
  margin: 2px 0 10px;
}
.rcs-legend-chip {
  display: inline-flex; align-items: center; gap: 6px;
  border: 1px solid var(--c-line); background: #fff; color: var(--c-ink);
  border-radius: 999px; padding: 2px 10px; font: inherit; font-size: 12px;
  cursor: pointer; line-height: 1.5; max-width: 100%;
}
.rcs-legend-chip:hover { border-color: var(--c-chart); background: var(--c-surface-soft); }
.rcs-legend-chip.off { opacity: 0.45; }
.rcs-legend-chip.off .rcs-lg-name { text-decoration: line-through; }
.rcs-swatch { width: 10px; height: 10px; border-radius: 2px; flex: 0 0 auto; display: inline-block; }
.rcs-lg-name { overflow-wrap: anywhere; }
.rcs-svg-box { width: 100%; max-width: 100%; overflow: hidden; }
.rcs-svg { display: block; width: 100%; height: auto; max-width: 100%; font-family: var(--font-sans); }
.rcs-empty {
  padding: 28px 12px; text-align: center; background: var(--c-surface-soft);
  border: 1px dashed var(--c-line); border-radius: var(--r-md); font-size: 13px;
}
.rcs-table-area { margin-top: 6px; }
.rcs-toggle-btn { font-size: 11px; }
.rcs-table-panel { margin-top: 8px; max-width: 100%; }
.rcs-table-scroll, .rcs-table { max-width: 100%; }
.rcs-table-panel { overflow-x: auto; }
.rcs-table { width: 100%; border-collapse: collapse; font-size: 12px; background: #fff; }
.rcs-table caption { text-align: left; font-size: 11px; color: var(--c-muted); margin-bottom: 6px; }
.rcs-table th, .rcs-table td { padding: 6px 9px; border-bottom: 1px solid var(--c-line); text-align: left; vertical-align: top; }
.rcs-table thead th { background: var(--c-surface-soft); color: var(--c-muted); font-weight: 500; }
.rcs-table tbody th { font-weight: 500; color: var(--c-ink); }
.rcs-table .r { text-align: right; }
@media print {
  .rcs-toggle-btn { display: none !important; }
  .rcs-table-panel { display: block !important; overflow-x: visible; }
  .rcs-legend-chip { border-color: #d5d0c6; cursor: default; }
  .rcs-legend-chip.off { display: none; }
}
</style>
