<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, reactive, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { api } from '../api'
import AsyncBlock from './AsyncBlock.vue'
import BarList from './BarList.vue'
import KpiStrip from './KpiStrip.vue'
import { AbortedError } from '../api/http'
import { disposeOnUnmount, echarts, ensureChinaMap, ensureChinaMapLegacy, ensureProvinceMap, ensureScsMap, tooltipBase } from '../charts/echarts'
import { ensureMeta, fmtInt, fmtShare, isAttributeRetired, l2Name, meta, quarterLabel } from '../state/meta'
import type { CityTopicRow, MapRow, NationalPayload } from '../types'

const router = useRouter()
const route = useRoute()

const MUNICIPALITIES = new Set(['110000', '120000', '310000', '500000'])

// Dev-only comparison harness for H2.2: scheme=B renders the legacy lon/lat
// file with layoutCenter/layoutSize; default is the Albers-projected map.
const mapScheme = String(route.query.scheme ?? '') === 'B' ? 'B' : 'C'

function initQuarter(): string {
  const q = String(route.query.q ?? '')
  return /^\d{4}-Q[1-4]$/.test(q) ? q : 'ALL'
}

const state = reactive({
  year: /^\d{4}$/.test(String(route.query.y ?? '')) ? String(route.query.y) : initQuarter() !== 'ALL' ? initQuarter().slice(0, 4) : '',
  quarter: initQuarter(),
  l1: (route.query.l1 as string) || '',
  ctype: (route.query.ctype as string) || '',
  provAdcode: (route.query.prov as string) || '',
})

const ctypeRetired = computed(() => isAttributeRetired('ctype'))
const ctypeFilter = computed(() => (ctypeRetired.value ? '' : state.ctype))

const provincesMeta = ref<Record<string, string>>({})
const centroids = ref<Record<string, [number, number]>>({})
const baseCities = ref<MapRow[]>([])
const cityRows = ref<MapRow[]>([])
const missingInMap = ref<string[]>([])
const provRows = ref<{ province: string; messages: number }[]>([])
const national = ref<NationalPayload | null>(null)
const loading = ref(false)
const error = ref('')
const scopeDenom = ref<number | null>(null)

const kmBBox = ref<{ minx: number; miny: number; maxx: number; maxy: number; width: number; height: number } | null>(null)
const scalePx = ref(0)
const scaleLat = ref(0)
const offMapCities = ref<string[]>([])
const mapEl = ref<HTMLDivElement | null>(null)
const scsEl = ref<HTMLDivElement | null>(null)
let chart: echarts.ECharts | null = null
let scsChart: echarts.ECharts | null = null
let currentAc: AbortController | null = null
let ro: ResizeObserver | null = null

/* ---- year / quarter selectors ---- */

const yearOptions = computed(() => {
  const ys = new Set<string>()
  for (const q of meta.quarters) ys.add(q.slice(0, 4))
  return [...ys].sort((a, b) => b.localeCompare(a))
})

const quarterOptions = computed(() => {
  if (!state.year) return []
  return meta.quarters
    .filter((q) => q.startsWith(state.year + '-'))
    .map((q) => ({ value: q, label: quarterLabel(q) }))
    .sort((a, b) => b.value.localeCompare(a.value))
})

function onYearChange() {
  if (!state.year) state.quarter = 'ALL'
  else state.quarter = 'ALL'
  syncQuery()
}
function onQuarterChange() {
  if (state.quarter !== 'ALL') state.year = state.quarter.slice(0, 4)
  syncQuery()
}
const scopeLabel = computed(() => {
  if (state.quarter !== 'ALL') return quarterLabel(state.quarter)
  if (state.year) return `${state.year}年（全年）`
  return '全部季度累计'
})

/* ---- scope helpers ---- */

function normName(s: string): string {
  return s
    .replace(/省$|市$|壮族自治区$|回族自治区$|维吾尔自治区$|自治区$|特别行政区$/g, '')
    .replace(/^内蒙古$/, '内蒙古')
    .replace(/^广西$/, '广西')
    .replace(/^西藏$/, '西藏')
    .replace(/^宁夏$/, '宁夏')
    .replace(/^新疆$/, '新疆')
}

const provinceFeatureIndex = computed(() => {
  const idx = new Map<string, string>()
  for (const name of Object.values(provincesMeta.value)) idx.set(normName(name), name)
  return idx
})

const provAdcodeByName = computed(() => {
  const m = new Map<string, string>()
  for (const [ad, name] of Object.entries(provincesMeta.value)) m.set(normName(name), ad)
  return m
})

const drilledProvinceName = computed(() =>
  state.provAdcode ? provincesMeta.value[state.provAdcode] ?? '' : ''
)

const scopeTotal = computed(() => cityRows.value.reduce((s, r) => s + (r.messages || 0), 0))

const rankingRows = computed(() =>
  [...cityRows.value].sort((a, b) => b.messages - a.messages).slice(0, 10)
)

/* ---- tooltip hover data (city TOP3 topics, bound to scope) ---- */

const topicCache = new Map<string, string[]>()
const pendingTopics = new Set<string>()
let lastHoverCity = ''

function topicKey(cityId: string): string {
  const scope = state.quarter !== 'ALL' ? state.quarter : state.year ? `Y${state.year}` : 'ALL'
  const rid = meta.versions?.release_id ?? ''
  return `${rid}|${cityId}|${scope}|${state.l1}|${state.ctype}`
}

async function fetchTopics(cityId: string): Promise<CityTopicRow[]> {
  const filters = { l1: state.l1 || undefined, ctype: ctypeFilter.value || undefined }
  if (state.quarter !== 'ALL') return (await api.cityTopics(cityId, state.quarter, filters)).data ?? []
  if (state.year) {
    const qs = meta.quarters.filter((q) => q.startsWith(state.year + '-'))
    const parts = await Promise.all(qs.map((q) => api.cityTopics(cityId, q, filters).catch(() => null)))
    const sum = new Map<string, number>()
    for (const part of parts) {
      for (const row of part?.data ?? []) sum.set(row.v3_topic_l2_id, (sum.get(row.v3_topic_l2_id) ?? 0) + (row.messages || 0))
    }
    return [...sum.entries()].map(([id, messages]) => ({ v3_topic_l2_id: id, messages }) as CityTopicRow)
  }
  return (await api.cityTopics(cityId, null, filters)).data ?? []
}

async function loadTopicTip(cityId: string) {
  const key = topicKey(cityId)
  if (topicCache.has(key) || pendingTopics.has(key)) return
  pendingTopics.add(key)
  try {
    const rows = await fetchTopics(cityId)
    const top = rows
      .slice()
      .sort((a, b) => (b.messages || 0) - (a.messages || 0))
      .slice(0, 3)
      .map((t) => `${l2Name(t.v3_topic_l2_id)} ${fmtInt(t.messages)}`)
    topicCache.set(key, top)
    if (lastHoverCity === cityId && chart) {
      chart.dispatchAction({ type: 'showTip', seriesIndex: 1, name: cityId })
    }
  } catch {
    topicCache.set(key, [])
  } finally {
    pendingTopics.delete(key)
  }
}

/* ---- chart option ---- */

function fmtCompact(n: number): string {
  if (n >= 1e8) return (n / 1e8).toFixed(1).replace(/\.0$/, '') + '亿'
  if (n >= 1e4) return (n / 1e4).toFixed(1).replace(/\.0$/, '') + '万'
  return String(Math.round(n))
}

function roundNice(n: number): number {
  if (n <= 0) return 0
  const mag = Math.pow(10, Math.floor(Math.log10(n)))
  const norm = n / mag
  const nice = norm < 1.5 ? 1 : norm < 3.5 ? 2 : norm < 7.5 ? 5 : 10
  return nice * mag
}

const mapPalette = ['#c9d9e6', '#9fbcd2', '#6f96b4', '#3f6d92', '#1d3b52']

interface LegendSeg { gte: number; lt: number | null; label: string; color: string }

function quantileSegments(values: number[]): LegendSeg[] {
  const nz = values.filter((v) => v > 0).sort((a, b) => a - b)
  if (!nz.length) return []
  const qs = [0.2, 0.4, 0.6, 0.8].map((q) => nz[Math.min(nz.length - 1, Math.floor(q * nz.length))])
  const breaks: number[] = []
  for (const q of qs) {
    const r = roundNice(q)
    const prev = breaks.length ? breaks[breaks.length - 1] : 0
    if (r > prev * 1.15) breaks.push(r)
  }
  const segs: LegendSeg[] = []
  let prev = 0
  breaks.forEach((b, i) => {
    segs.push({ gte: prev, lt: b, label: `${fmtCompact(prev)}–${fmtCompact(b)}`, color: mapPalette[Math.min(i, 4)] })
    prev = b
  })
  segs.push({ gte: prev, lt: null, label: `≥ ${fmtCompact(prev)}`, color: mapPalette[Math.min(breaks.length, 4)] })
  return segs
}

const legendSegs = ref<LegendSeg[]>([])

function colorFor(value: number, segs: LegendSeg[]): string {
  if (!value) return '#e9e6df'
  for (const s of segs) {
    if (value >= s.gte && (s.lt === null || value < s.lt)) return s.color
  }
  return mapPalette[4]
}

const NATIONAL_MAP = 'china_ea'

/* ---- aspect-true layout ----
 * ECharts stretches the GeoJSON bounding box to the geo rect when
 * left/right/top/bottom are used (even with aspectScale=1). layoutCenter +
 * layoutSize with an explicit aspect keeps x/y pixel scales identical. */
function mapBBoxRatio(name: string): number {
  const geo = echarts.getMap(name)?.geoJSON as
    | { features?: { geometry?: { type?: string; coordinates?: unknown } }[] }
    | undefined
  if (!geo?.features) return 1.2
  let minX = Infinity, minY = Infinity, maxX = -Infinity, maxY = -Infinity
  const walk = (coords: unknown) => {
    if (!Array.isArray(coords)) return
    if (typeof coords[0] === 'number' && typeof coords[1] === 'number') {
      const [x, y] = coords as number[]
      if (x < minX) minX = x
      if (x > maxX) maxX = x
      if (y < minY) minY = y
      if (y > maxY) maxY = y
      return
    }
    for (const c of coords) walk(c)
  }
  for (const f of geo.features) walk(f.geometry?.coordinates)
  if (!Number.isFinite(minX) || maxX <= minX || maxY <= minY) return 1.2
  return (maxX - minX) / (maxY - minY)
}

function mapFitLayout(name: string, aspectScale: number, target?: HTMLElement | null) {
  const el = target ?? mapEl.value
  const W = el?.clientWidth ?? 900
  const Hpx = el?.clientHeight ?? 520
  const m = 22
  const ratio = mapBBoxRatio(name) * aspectScale
  const maxW = Math.max(40, W - 2 * m)
  const maxH = Math.max(40, Hpx - 2 * m)
  const size = ratio >= 1 ? Math.min(maxW, maxH * ratio) : Math.min(maxH, maxW / ratio)
  return { layoutCenter: ['50%', '50%'] as [string, string], layoutSize: Math.round(size), aspectScale, ratio }
}

/* ---- scale bar ----
 * Albers is equal-area, so its linear scale is not constant: it is exactly 1
 * on the two standard parallels and drifts by a few percent towards the edges.
 * The bar is therefore measured at one stated latitude (the vertical centre of
 * the map) and labelled with it, rather than pretending a single linear scale
 * holds everywhere. */
const ALBERS = { R: 6371.0088, phi1: 25, phi2: 47 }
const D2R = Math.PI / 180
const ALBERS_N = (Math.sin(ALBERS.phi1 * D2R) + Math.sin(ALBERS.phi2 * D2R)) / 2
const ALBERS_C = Math.cos(ALBERS.phi1 * D2R) ** 2 + 2 * ALBERS_N * Math.sin(ALBERS.phi1 * D2R)

/** Scale factor along a parallel: projected km per ground km. */
function albersScaleAtLatitude(phiDeg: number): number {
  const rho = (ALBERS.R * Math.sqrt(ALBERS_C - 2 * ALBERS_N * Math.sin(phiDeg * D2R))) / ALBERS_N
  return (rho * ALBERS_N) / (ALBERS.R * Math.cos(phiDeg * D2R))
}

/** Inverse of the projection on the central meridian: northing (km) -> latitude. */
function latitudeAtNorthing(yKm: number): number {
  const rho0 = (ALBERS.R * Math.sqrt(ALBERS_C)) / ALBERS_N
  const rho = rho0 - yKm
  const s = (ALBERS_C - ((rho * ALBERS_N) / ALBERS.R) ** 2) / (2 * ALBERS_N)
  return Math.asin(Math.max(-1, Math.min(1, s))) / D2R
}

const SCALE_KM = 500

function updateScaleBar() {
  const b = kmBBox.value
  if (!chart || state.provAdcode || !b) {
    scalePx.value = 0
    return
  }
  const cx = (b.minx + b.maxx) / 2
  const cy = (b.miny + b.maxy) / 2
  const p0 = chart.convertToPixel({ geoIndex: 0 }, [cx, cy])
  const p1 = chart.convertToPixel({ geoIndex: 0 }, [cx + 100, cy])
  const pxPerProjectedKm = Math.abs(p1[0] - p0[0]) / 100
  const phi = latitudeAtNorthing(cy)
  scaleLat.value = phi
  scalePx.value = Math.round(SCALE_KM * albersScaleAtLatitude(phi) * pxPerProjectedKm)
}

/* ---- zoom controls ---- */

function currentZoom(): number {
  const opt = chart?.getOption() as { geo?: { zoom?: number }[] } | undefined
  return Number(opt?.geo?.[0]?.zoom ?? 1)
}

function zoomBy(factor: number) {
  if (!chart) return
  const z = Math.min(8, Math.max(0.9, currentZoom() * factor))
  chart.setOption({ geo: { zoom: z } })
  updateScaleBar()
}

function resetZoom() {
  if (!chart) return
  chart.setOption({ geo: { zoom: 1, center: null } })
  updateScaleBar()
}

function currentRegionName(): string {
  return state.provAdcode ? `prov-${state.provAdcode}` : mapScheme === 'B' ? 'china' : NATIONAL_MAP
}

function buildOption() {
  if (!chart) return
  const isDrill = !!state.provAdcode
  const regionName = currentRegionName()
  const fit = mapFitLayout(regionName, mapScheme === 'B' ? 0.75 : 1)

  const featureVals = new Map<string, number>()
  if (!isDrill) {
    const byName = new Map<string, number>()
    for (const r of provRows.value) byName.set(normName(r.province), r.messages)
    for (const [norm, featName] of provinceFeatureIndex.value.entries()) {
      featureVals.set(featName, byName.get(norm) ?? 0)
    }
  } else {
    const byCity = new Map<string, number>()
    for (const r of cityRows.value) byCity.set(r.city_id, r.messages)
    for (const r of cityRows.value) featureVals.set(r.city_name, r.messages)
    const geo = echarts.getMap(regionName)
    const feats = (geo?.geoJSON as { features?: { properties?: { name?: string; adcode?: string } }[] })?.features ?? []
    for (const f of feats) {
      const name = f.properties?.name ?? ''
      const code = String(f.properties?.adcode ?? '')
      if (!featureVals.has(name)) featureVals.set(name, byCity.get(code) ?? 0)
    }
  }

  if (isDrill) {
    const feats = (echarts.getMap(regionName)?.geoJSON as { features?: { properties?: { name?: string } }[] })?.features ?? []
    const known = new Set(cityRows.value.map((r) => r.city_name))
    drillUnmapped.value = feats
      .map((f) => f.properties?.name ?? '')
      .filter((n) => n && !known.has(n))
  } else {
    drillUnmapped.value = []
  }

  const valuesList = [...featureVals.entries()]
  const segs = quantileSegments(valuesList.map(([, v]) => v))
  legendSegs.value = segs
  const mapData = valuesList.map(([name, value]) => ({ name, value }))
  const hiddenLabels = new Set(['天津市', '上海市', '香港特别行政区', '澳门特别行政区'])
  const geoRegions = valuesList.map(([name, value]) => {
    const special = name === '海南省' || name === '台湾省'
    return {
      name,
      itemStyle: {
        areaColor: colorFor(value, segs),
        ...(special ? { borderColor: '#3f5568', borderWidth: 1.2 } : {}),
      },
      ...(hiddenLabels.has(name) ? { label: { show: false } } : {}),
      emphasis: { itemStyle: { areaColor: value ? '#8fb0c8' : '#efece5' } },
    }
  })
  const aggById = new Map(cityRows.value.map((r) => [r.city_id, r.messages]))
  const missing: string[] = []
  const scatterRows = isDrill
    ? cityRows.value.map((r) => ({ base: r, agg: r.messages, all: r.messages }))
    : baseCities.value.map((b) => {
        const aggVal = aggById.get(b.city_id)
        if (aggVal === undefined) missing.push(b.city_name)
        return { base: b, agg: aggVal, all: b.messages }
      })
  missingInMap.value = state.quarter === 'ALL' && !state.year && !isDrill ? missing : []
  // A city whose centroid falls outside the main map's legal extent (the South
  // China Sea islands, drawn in the separate 南海诸岛 inset) must not be plotted
  // here: it would render in empty space below the map. It stays in the ranking
  // list and is disclosed in the legend instead of being silently dropped.
  const offMap: string[] = []
  const extent = kmBBox.value
  const scatterData = scatterRows
    .map((x) => {
      const c = centroids.value[x.base.city_id]
      if (!c || (c[0] === 0 && c[1] === 0)) return null
      if (!isDrill && extent && (c[0] < extent.minx || c[0] > extent.maxx || c[1] < extent.miny || c[1] > extent.maxy)) {
        offMap.push(x.base.city_name)
        return null
      }
      let value: number | null = null
      let mode: 'map' | 'all' | 'nomap' = 'nomap'
      if (x.agg !== undefined) {
        value = x.agg
        mode = 'map'
      } else if (state.quarter === 'ALL' && !state.year) {
        value = x.all
        mode = 'all'
      }
      return {
        name: x.base.city_id,
        value: [c[0], c[1], value ?? 0],
        city: x.base,
        agg: x.agg ?? null,
        all: x.all,
        mode,
        noMap: value === null,
      }
    })
    .filter(Boolean)
  offMapCities.value = isDrill ? [] : offMap
  const maxBubble = Math.max(1, ...scatterRows.map((x) => x.agg ?? x.all ?? 0))
  const bubbleSize = (v: number) => 6 + 16 * Math.sqrt(v / maxBubble)

  chart.setOption(
    {
      animationDuration: 240,
      tooltip: {
        ...tooltipBase,
        trigger: 'item',
        formatter: (p: any) => {
          const scopeTip = scopeLabel.value
          if (p.seriesType === 'map') {
            const v = p.value as number
            if (!v) return `<b>${p.name}</b><br/><span style="color:#67737f">该范围无可用数据</span>`
            const total = isDrill ? scopeTotal.value : provRows.value.reduce((s, r) => s + r.messages, 0)
            return [
              `<div class="tt-head"><b>${p.name}</b></div>`,
              `<div class="tt-scope">${scopeTip} · ${isDrill ? '省内城市合计' : '省级汇总'}</div>`,
              `<div class="tt-main">诉求量 <b>${fmtInt(v)}</b> 条 · 占当前范围 ${fmtShare(total ? v / total : 0)}</div>`,
              `<div class="tt-hint">${isDrill ? '点击色块进入城市简报' : '点击省份查看省内城市'}</div>`,
            ].join('')
          }
          if (p.seriesType !== 'scatter') return ''
          const d = p.data as { city: MapRow; agg: number | null; all: number; mode: string }
          const city = d.city
          const head = `<div class="tt-head"><b>${city.city_name}</b> <span class="tt-prov">${city.province}</span></div>`
          const scope = `<div class="tt-scope">${scopeTip} · 地图统计口径</div>`
          if (d.mode === 'nomap') {
            const reason =
              state.quarter !== 'ALL' || state.year
                ? '该城市所选时段无可用季度数据'
                : '该城市无有效发帖日期，未进入季度地图'
            return [
              head,
              `<div class="tt-warn">${reason}</div>`,
              `<div class="tt-main">城市累计记录 <b>${fmtInt(d.all)}</b> 条（不含日期归属）</div>`,
              `<div class="tt-hint">点击查看城市简报</div>`,
            ].join('')
          }
          const value = d.mode === 'map' ? (d.agg as number) : d.all
          const lines = [head, scope, `<div class="tt-main">诉求量 <b>${fmtInt(value)}</b> 条</div>`]
          if (d.mode === 'all') {
            lines.push(`<div class="tt-sub">不足：该城市记录无有效发帖日期，未计入季度地图，此处为累计记录</div>`)
          } else if (d.all > (d.agg ?? 0)) {
            lines.push(
              `<div class="tt-sub">城市全部记录 ${fmtInt(d.all)} 条（含无日期或未分类 ${fmtInt(d.all - (d.agg ?? 0))} 条，未计入地图口径）</div>`
            )
          }
          const tips = topicCache.get(topicKey(city.city_id))
          const filterTag = state.l1 || ctypeFilter.value ? '（当前筛选）' : ''
          const tipLabel = state.quarter !== 'ALL' ? `本季热点 TOP3${filterTag}` : state.year ? `本年热点 TOP3${filterTag}` : `累计热点 TOP3${filterTag}`
          lines.push(`<div class="tt-sub">${tipLabel}</div>`)
          lines.push(
            tips && tips.length
              ? `<div class="tt-topics">${tips.map((t) => `<span>${t}</span>`).join('')}</div>`
              : `<div class="tt-sub" style="color:#67737f">热点议题加载中…</div>`
          )
          lines.push(`<div class="tt-hint">点击查看城市季度简报</div>`)
          return lines.join('')
        },
      },
      geo: {
        map: regionName,
        roam: true,
        scaleLimit: { min: 0.9, max: 10 },
        zoom: 1,
        ...fit,
        label: isDrill
          ? { show: false }
          : {
              show: true,
              fontSize: 10,
              color: '#26343f',
              textBorderColor: 'rgba(255,255,255,.8)',
              textBorderWidth: 2,
              formatter: (pp: { name?: string }) =>
                String(pp.name ?? '')
                  .replace(/省$|市$|壮族自治区$|回族自治区$|维吾尔自治区$|自治区$|特别行政区$/g, ''),
            },
        regions: geoRegions,
        itemStyle: { areaColor: '#e9e6df', borderColor: '#ffffff', borderWidth: 1 },
        emphasis: { itemStyle: { areaColor: '#8fb0c8' } },
        select: { disabled: true },
      },
      series: [
        {
          type: 'map',
          geoIndex: 0,
          selectedMode: false,
          data: mapData,
        },
        {
          type: 'scatter',
          coordinateSystem: 'geo',
          geoIndex: 0,
          symbolSize: (val: number[]) =>
            val[2] ? bubbleSize(val[2]) : 5,
          itemStyle: { color: 'rgba(29,59,82,.78)', borderColor: '#ffffff', borderWidth: 1 },
          emphasis: { scale: 1.35, itemStyle: { color: '#1d3b52' } },
          data: scatterData as never[],
          z: 3,
        },
      ],
    } as never,
    { notMerge: true }
  )
  updateScaleBar()
}

/** Re-apply the aspect-true fit after a container resize; ECharts keeps the
 *  previous layoutSize otherwise, so the map would stay at the old size. */
function refit() {
  if (!chart) return
  chart.resize()
  chart.setOption({ geo: { ...mapFitLayout(currentRegionName(), mapScheme === 'B' ? 0.75 : 1) } } as never)
  updateScaleBar()
}

/* ---- data loading ---- */

async function load() {
  currentAc?.abort()
  const ac = new AbortController()
  currentAc = ac
  loading.value = true
  error.value = ''
  try {
    if (!national.value) {
      api.national({ signal: ac.signal }).then((r) => (national.value = r.data)).catch(() => {})
    }
    const base = {
      year: state.quarter === 'ALL' && state.year ? state.year : undefined,
      quarter: state.quarter !== 'ALL' ? state.quarter : undefined,
      l1: state.l1 || undefined,
      ctype: ctypeFilter.value || undefined,
    }
    if (!state.provAdcode) {
      const [prov, city] = await Promise.all([
        api.mapAggregate({ ...base, group_by: 'province' }, { signal: ac.signal }),
        api.mapAggregate({ ...base, group_by: 'city' }, { signal: ac.signal }),
      ])
      provRows.value = (prov.data.rows ?? []) as never
      cityRows.value = (city.data.rows ?? []) as MapRow[]
      scopeDenom.value = city.data.scope?.topic_ok_rows ?? null
    } else {
      await ensureProvinceMap(state.provAdcode)
      const city = await api.mapAggregate(
        { ...base, group_by: 'city', province: drilledProvinceName.value },
        { signal: ac.signal, timeoutMs: 30000 }
      )
      cityRows.value = (city.data.rows ?? []) as MapRow[]
      provRows.value = []
      scopeDenom.value = city.data.scope?.topic_ok_rows ?? null
    }
    if (ac.signal.aborted) return
    buildOption()
  } catch (e) {
    if (e instanceof AbortedError) return
    if ((e as Error).name === 'AbortError') return
    error.value = (e as Error).message || '加载失败'
  } finally {
    if (!ac.signal.aborted) loading.value = false
  }
}

function syncQuery() {
  const q: Record<string, string> = {}
  if (state.quarter !== 'ALL') q.q = state.quarter
  else if (state.year) q.y = state.year
  if (state.l1) q.l1 = state.l1
  if (ctypeFilter.value) q.ctype = ctypeFilter.value
  if (state.provAdcode) q.prov = state.provAdcode
  router.replace({ query: q })
}

function onL1Change() {
  syncQuery()
}
function onCtypeChange() {
  syncQuery()
}

function drillProvince(adcode: string) {
  state.provAdcode = adcode
  syncQuery()
}

function backToChina() {
  state.provAdcode = ''
  syncQuery()
}

function openCity(cityId: string) {
  const quarter = state.quarter === 'ALL' ? 'latest' : state.quarter
  router.push(`/report/${cityId}/${quarter}`)
}

function onMapClick(params: any) {
  if (params.seriesType === 'map') {
    if (!state.provAdcode) {
      const ad = provAdcodeByName.value.get(normName(params.name))
      if (ad) {
        if (MUNICIPALITIES.has(ad)) openCity(ad)
        else drillProvince(ad)
      }
    } else {
      const row = cityRows.value.find((r) => r.city_name === params.name)
      if (row) openCity(row.city_id)
    }
  } else if (params.seriesType === 'scatter') {
    const city = (params.data as { city?: MapRow } | undefined)?.city
    if (city) openCity(city.city_id)
  }
}

/* ---- lifecycle ---- */

onMounted(async () => {
  const [pm, ct, ctrl] = await Promise.all([
    fetch('/map/provinces_meta.json').then((r) => r.json()),
    fetch('/map/city_centroids_ea.json').then((r) => r.json()),
    fetch('/map/MAP_CONTROL_POINTS.json').then((r) => r.json()).catch(() => null),
  ])
  if (ctrl?.projection_bbox_km) kmBBox.value = ctrl.projection_bbox_km
  provincesMeta.value = pm
  centroids.value = ct
  try {
    const mc = await api.mapCities()
    const rows = (mc.data ?? []) as unknown as {
      reporting_city_id: string
      reporting_city_name: string
      reporting_province: string
      reporting_region: string
      messages: number
    }[]
    baseCities.value = rows.map((r) => ({
      city_id: r.reporting_city_id,
      city_name: r.reporting_city_name,
      province: r.reporting_province,
      region: r.reporting_region,
      messages: r.messages,
    }))
  } catch {
    baseCities.value = []
  }
  await ensureMeta()
  if (mapScheme === 'B') await ensureChinaMapLegacy()
  else await ensureChinaMap()
  if (mapScheme !== 'B') {
    await ensureScsMap()
    if (scsEl.value) {
      scsChart = echarts.init(scsEl.value, undefined, { renderer: 'canvas' })
      scsChart.setOption({
        animation: false,
        geo: {
          map: 'scs',
          silent: true,
          ...mapFitLayout('scs', 1, scsEl.value),
          label: { show: false },
          itemStyle: { areaColor: '#f7f6f2', borderColor: '#3f5568', borderWidth: 1.05 },
          regions: [
            {
              name: '南海诸岛',
              itemStyle: { areaColor: '#f7f6f2', borderColor: '#3f5568', borderWidth: 1.05 },
              label: { show: true, color: '#22313d', fontSize: 10 },
            },
          ],
          emphasis: { disabled: true },
        },
      } as never)
    }
  }
  if (mapEl.value) {
    chart = echarts.init(mapEl.value, undefined, { renderer: 'canvas' })
    ;(window as unknown as { __radsChart?: unknown }).__radsChart = chart
    chart.on('click', onMapClick)
    chart.on('mouseover', (p: any) => {
      if (p.seriesType === 'scatter' && p.data?.city) {
        lastHoverCity = p.data.city.city_id
        loadTopicTip(p.data.city.city_id)
      }
    })
    chart.on('mouseout', () => { lastHoverCity = '' })
    chart.on('georoam', () => updateScaleBar())
    await load()
  }
  ro = new ResizeObserver(() => {
    refit()
    if (scsChart && scsEl.value) {
      scsChart.resize()
      scsChart.setOption({ geo: mapFitLayout('scs', 1, scsEl.value) } as never)
    }
  })
  if (mapEl.value) ro.observe(mapEl.value)
})

watch(
  () => [state.quarter, state.year, state.l1, ctypeFilter.value, state.provAdcode],
  async () => {
    if (!chart) return
    try {
      if (state.provAdcode) await ensureProvinceMap(state.provAdcode)
    } catch {
      error.value = '省地图加载失败'
      return
    }
    load()
  }
)

onBeforeUnmount(() => {
  currentAc?.abort()
  ro?.disconnect()
  disposeOnUnmount(chart)
  disposeOnUnmount(scsChart)
})

/* ---- KPI & reconciliation ---- */

const ov = computed(() => national.value?.overview ?? null)

const mapScopeValue = computed(() => {
  if (scopeDenom.value !== null) return scopeDenom.value
  const o = ov.value as Record<string, unknown> | null
  return o && typeof o.map_scope_rows === 'number' ? o.map_scope_rows : null
})

const kpiItems = computed(() => [
  {
    label: '统计可用记录（全国）',
    value: fmtInt(ov.value?.current_identity_rows),
    sub: ov.value ? `身份 ${fmtInt(ov.value.identity_rows)} − 重复入库 ${fmtInt(ov.value.duplicate_ingestion_rows)}` : '',
  },
  {
    label: '地图统计口径',
    value: fmtInt(mapScopeValue.value),
    sub: `${scopeLabel.value}${drilledProvinceName.value ? ' · ' + drilledProvinceName.value : ''} · 有日期且主题分类成功`,
  },
  {
    label: '可报告城市（全国）',
    value: fmtInt(ov.value?.distinct_reporting_city_ids),
    sub: `覆盖 ${meta.provinces.length || '—'} 个省级单位；仅含已验证地域编码`,
  },
  {
    label: '全国观测范围',
    value: ov.value?.observed_start ? `${ov.value.observed_start} → ${ov.value.observed_end}` : '—',
    sub: ov.value?.date_cutoff ? `统计截止 ${ov.value.date_cutoff}（不随筛选变化）` : '',
  },
])

const recon = computed(() => {
  const o = ov.value as Record<string, unknown> | null
  if (!o) return null
  const total = Number(o.current_identity_rows ?? 0)
  const mapScope =
    typeof o.map_scope_rows === 'number' ? Number(o.map_scope_rows) : scopeDenom.value !== null ? scopeDenom.value : null
  const noQuarter = typeof o.reportable_no_valid_quarter_rows === 'number' ? Number(o.reportable_no_valid_quarter_rows) : null
  const notOk = typeof o.reportable_dated_topic_not_ok_rows === 'number' ? Number(o.reportable_dated_topic_not_ok_rows) : null
  const unknown = Number(o.unknown_geography_rows ?? 0)
  const unverified = Number(o.unverified_geography_rows ?? 0)
  const unmapped = Number(o.unmapped_geography_rows ?? 0)
  const override = Number(o.reassigned_by_override_rows ?? 0)
  if (mapScope === null) return null
  const parts: { label: string; n: number }[] = [{ label: '地图统计口径', n: mapScope }]
  if (noQuarter !== null) parts.push({ label: '无有效发帖日期', n: noQuarter })
  if (notOk !== null) parts.push({ label: '主题未成功分类', n: notOk })
  if (noQuarter === null && notOk === null) {
    const combined = Number(o.reportable_geography_rows ?? 0) - mapScope
    if (combined > 0) parts.push({ label: '无有效日期或主题未分类', n: combined })
  }
  if (unknown) parts.push({ label: '未知地域', n: unknown })
  if (unverified) parts.push({ label: '未确认归属', n: unverified })
  if (unmapped) parts.push({ label: '未映射来源编码', n: unmapped })
  if (override) parts.push({ label: '覆盖重指派待确认', n: override })
  const explained = parts.reduce((s, p) => s + p.n, 0)
  return { total, parts, explained, complete: explained === total }
})

const showRecon = computed(
  () => !state.provAdcode && !state.l1 && !ctypeFilter.value && state.quarter === 'ALL' && !state.year && !!recon.value
)

function l2L1Name(id: string): string {
  return meta.topics?.l1.find((x) => x.id === id)?.name ?? id
}

const nationalHot = computed(() => {
  const rows = national.value?.l1 ?? []
  const denom = ov.value?.topic_ok_rows ?? 0
  return [...rows]
    .map((r) => ({ id: String(r.v3_topic_l1_id), name: l2L1Name(String(r.v3_topic_l1_id)), value: Number(r.messages) || 0, sharePct: denom ? (Number(r.messages) / denom) * 100 : null }))
    .sort((a, b) => b.value - a.value)
    .slice(0, 5)
})

// This panel is built from the unfiltered national payload. There is no
// filtered national topic endpoint in the frozen API contract, so the panel
// must say so rather than sit next to a filtered map looking like it follows.
const hotPanelFiltered = computed(
  () => !!state.l1 || !!ctypeFilter.value || state.quarter !== 'ALL' || !!state.year
)
const hotScopeLabel = computed(() =>
  hotPanelFiltered.value ? '全国口径 · 不随筛选变化' : '全部季度累计'
)

const rankingTitle = computed(() => (state.provAdcode ? `${drilledProvinceName.value} · 城市排名` : '城市诉求量 TOP10'))

const drillUnmapped = ref<string[]>([])

const drillMissing = computed(() => {
  if (!state.provAdcode) return [] as string[]
  const have = new Set(cityRows.value.map((r) => r.city_id))
  return baseCities.value
    .filter((b) => b.province === drilledProvinceName.value && !have.has(b.city_id))
    .map((b) => b.city_name)
})

const emptyScope = computed(() => !loading.value && !error.value && cityRows.value.length === 0)
</script>

<template>
  <section class="map-workbench">
    <div class="filter-bar no-print">
      <div class="field">
        <label>年份</label>
        <select class="select" v-model="state.year" @change="onYearChange" aria-label="年份">
          <option value="">全部年份</option>
          <option v-for="y in yearOptions" :key="y" :value="y">{{ y }} 年</option>
        </select>
      </div>
      <div class="field">
        <label>季度</label>
        <select class="select" v-model="state.quarter" :disabled="!state.year" @change="onQuarterChange" aria-label="季度">
          <option value="ALL">{{ state.year ? '全年累计' : '全部季度（累计）' }}</option>
          <option v-for="q in quarterOptions" :key="q.value" :value="q.value">{{ q.label }}</option>
        </select>
      </div>
      <div class="field">
        <label>一级主题</label>
        <select class="select" v-model="state.l1" @change="onL1Change" aria-label="一级主题">
          <option value="">全部主题</option>
          <option v-for="t in meta.topics?.l1 ?? []" :key="t.id" :value="t.id">{{ t.name }}</option>
        </select>
      </div>
      <div v-if="!ctypeRetired" class="field">
        <label>诉求性质</label>
        <select class="select" v-model="state.ctype" @change="onCtypeChange" aria-label="诉求性质">
          <option value="">全部性质</option>
          <option v-for="c in meta.ctypes" :key="c.id" :value="c.id">{{ c.id }}</option>
        </select>
      </div>
      <div class="field grow">
        <label>当前视域</label>
        <div class="crumb">
          <a href="javascript:void(0)" @click="backToChina">全国</a>
          <template v-if="state.provAdcode">
            <span class="crumb-sep">/</span>
            <span class="crumb-cur">{{ drilledProvinceName }}</span>
          </template>
        </div>
      </div>
      <span class="chip scope-chip">图表口径：{{ scopeLabel }}</span>
    </div>

    <KpiStrip :items="kpiItems" class="kpi-row" />

    <details v-if="showRecon && recon" class="recon box">
      <summary class="tiny muted">
        统计口径对账：全国统计可用 {{ fmtInt(recon.total) }} 条，其中地图统计口径 {{ fmtInt(recon.parts[0].n) }} 条（
        {{ recon.complete ? '差额已完全分解' : '差额部分解释' }}）
      </summary>
      <p class="tiny muted">
        {{ fmtInt(recon.total) }}
        <template v-for="(p, i) in recon.parts" :key="p.label">
          {{ i === 0 ? '=' : '+' }} {{ p.label }} {{ fmtInt(p.n) }}
        </template>
        <template v-if="!recon.complete"> ；未解释差额 {{ fmtInt(recon.total - recon.explained) }}</template>
        。「无有效发帖日期」记录无法归属季度；「主题未成功分类」记录不进入议题统计；两类都不并入城市季度地图，也不做推断分配。
      </p>
    </details>

    <div class="workbench-grid">
      <div class="map-panel panel">
        <div class="map-toolbar no-print">
          <div class="crumb">
            <a href="javascript:void(0)" @click="backToChina" :class="{ strong: !!state.provAdcode }">全国</a>
            <template v-if="state.provAdcode">
              <span class="crumb-sep">/</span>
              <span class="crumb-cur">{{ drilledProvinceName }}</span>
            </template>
          </div>
          <div class="map-actions">
            <button v-if="state.provAdcode" class="btn small" @click="backToChina">← 返回全国</button>
            <button class="icon-btn" title="缩小" aria-label="缩小地图" @click="zoomBy(0.8)">−</button>
            <button class="icon-btn" title="放大" aria-label="放大地图" @click="zoomBy(1.25)">＋</button>
            <button class="icon-btn wide" title="复位地图缩放与平移" @click="resetZoom">复位</button>
          </div>
        </div>
        <div class="map-stage">
          <div ref="mapEl" class="map-canvas" role="img" aria-label="全国城市诉求分布地图"></div>
          <div v-if="loading" class="map-overlay">
            <span class="spinner" aria-hidden="true"></span><span class="small muted">地图加载中…</span>
          </div>
          <div v-else-if="error" class="map-overlay">
            <span class="chip bad">地图加载失败</span><span class="small">{{ error }}</span>
            <button class="btn small" @click="load">重试</button>
          </div>
          <div v-else-if="emptyScope" class="map-overlay">
            <div class="empty-text">
              <p><b>该筛选范围暂无可用数据</b></p>
              <p class="small muted">可切换季度或清除主题/性质筛选后重试；未知地域记录不并入任何城市。</p>
            </div>
          </div>
          <div v-if="mapScheme !== 'B' && !state.provAdcode" class="scs-panel" aria-label="南海诸岛附图">
            <div ref="scsEl" class="scs-canvas"></div>
          </div>
        </div>
        <div class="map-legend">
          <div class="lg-title">图例与读图说明</div>
          <div class="lg-row">
            <span v-for="s in legendSegs" :key="s.label" class="lg-item">
              <i class="lg-swatch" :style="{ background: s.color }"></i>{{ s.label }}
            </span>
            <span class="lg-item"><i class="lg-swatch" style="background: #e9e6df"></i>无可用数据</span>
          </div>
          <div class="lg-row">
            <span class="lg-item"><i class="lg-dot"></i>城市点位（大小∝诉求量）</span>
            <span v-if="scalePx" class="lg-item scale">
              <i class="lg-bar" :style="{ width: scalePx + 'px' }"></i>{{ SCALE_KM }} km（北纬 {{ scaleLat.toFixed(0) }}° 处量测）
            </span>
          </div>
          <p class="lg-note">点击省份下钻；点击点位或右侧列表进入城市简报。滚轮缩放，拖动平移。颜色为诉求量分位分档，不代表满意度或治理水平；省级色块与城市点位分别表示省、市两级统计。</p>
          <p v-if="offMapCities.length" class="lg-note">
            {{ offMapCities.join('、') }} 位于南海诸岛附图范围，主图不标注点位；其诉求量仍计入右侧排名与城市简报。
          </p>
        </div>
      </div>

      <div class="side-col">
      <aside class="side-panel panel hot-panel">
        <div class="panel-head">
          <span class="panel-title">全国热点一级议题 TOP5</span>
          <span class="panel-sub">{{ hotScopeLabel }}</span>
        </div>
        <div class="panel-body side-body">
          <BarList
            :items="nationalHot"
            :max="nationalHot[0]?.value ?? 1"
            @select="(id) => { state.l1 = id; syncQuery() }"
          />
          <div class="side-note tiny muted">
            <template v-if="hotPanelFiltered">
              本面板为全国全部季度的边际分布，<b>不随当前年份、季度、主题或性质筛选变化</b>；
              地图与城市排名的口径见上方「图表口径」。点击任一议题可按该一级主题筛选地图。
            </template>
            <template v-else>按诉求量降序，点击可筛选一级主题。</template>
          </div>
        </div>
      </aside>
      <aside class="side-panel panel">
        <div class="panel-head">
          <span class="panel-title">{{ rankingTitle }}</span>
          <span class="panel-sub">按诉求量降序</span>
        </div>
        <div class="panel-body side-body">
          <AsyncBlock :loading="loading" :error="error" :empty="rankingRows.length === 0">
            <BarList
              :items="rankingRows.map((r) => ({
                id: r.city_id,
                name: r.city_name,
                value: r.messages,
                meta: r.province,
              }))"
              @select="(id) => openCity(id)"
            />
          </AsyncBlock>
          <div class="side-note tiny muted">
            <template v-if="!state.provAdcode">
              <template v-if="missingInMap.length">
                {{ missingInMap.join('、') }} 无有效发帖日期，累计记录可见、无季度地图数据（点击仍可查看城市页）。
                <br/>
              </template>
              点击列表或地图进入城市简报；点击省份在地图上查看省内城市。
              <router-link to="/cities">查看全部城市 →</router-link>
            </template>
            <template v-else>
              <template v-if="drillMissing.length">
                {{ drillMissing.join('、') }} 在所选的时段无可用季度数据（灰色显示，不计入排名）。
                <br/>
              </template>
              <template v-if="drillUnmapped.length">
                {{ drillUnmapped.join('、') }} 未纳入可报告城市（无统计记录或地域映射未确认），不计入排名。
                <br/>
              </template>
              当前为 {{ drilledProvinceName }} 省内城市；<a href="javascript:void(0)" @click="backToChina">返回全国</a>。
            </template>
          </div>
        </div>
      </aside>
      </div>
    </div>

    <p class="scope-note tiny muted">
      口径：{{ state.quarter === 'ALL' ? (state.year ? state.year + '年累计' : '全部季度累计') : quarterLabel(state.quarter) + ' 单季' }}；
      未知地域记录单列，不并入任何城市。数据更新时间：{{ meta.versions?.data_updated_at || '未记录（不以系统时间替代）' }}。数据版本 {{ meta.versions?.release_id ?? '—' }} ·
      <router-link to="/notes">数据说明</router-link>
    </p>
  </section>
</template>

<style scoped>
.filter-bar {
  display: flex; align-items: flex-end; gap: 14px; flex-wrap: wrap;
  padding: 10px 14px;
  background: var(--c-surface); border: 1px solid var(--c-line); border-radius: var(--r-lg);
}
.filter-bar .select { min-width: 130px; }
.filter-bar .field { flex: 0 0 auto; }
.filter-bar .field.grow { flex: 1 1 160px; }
.crumb { display: flex; align-items: center; gap: 8px; height: 34px; white-space: nowrap; min-width: 100px; }
.crumb a { color: var(--c-brand); }
.crumb a.strong { font-weight: 600; }
.crumb-sep { color: var(--c-faint); }
.crumb-cur { font-weight: 600; }
.scope-chip { margin-left: auto; align-self: center; }

.kpi-row { margin-top: 12px; }

.recon.box {
  margin-top: 8px; padding: 8px 14px;
  background: var(--c-surface); border: 1px solid var(--c-line); border-radius: var(--r-lg);
}
.recon summary { cursor: pointer; }
.recon p { margin: 6px 0 2px; line-height: 1.8; }

.workbench-grid {
  display: grid;
  grid-template-columns: auto minmax(340px, 1fr);
  gap: 12px;
  margin-top: 12px;
  align-items: start;
}
.side-col { display: grid; grid-template-columns: repeat(auto-fit, minmax(320px, 1fr)); gap: 12px; min-width: 0; align-items: start; }
.map-panel { position: relative; overflow: hidden; display: flex; flex-direction: column; }
.map-toolbar {
  display: flex; align-items: center; justify-content: space-between; gap: 12px;
  padding: 10px 14px 8px;
}
.map-actions { display: flex; align-items: center; gap: 6px; }
.icon-btn {
  min-width: 30px; height: 30px; padding: 0 8px;
  border: 1px solid var(--c-line-strong); border-radius: var(--r-md);
  background: var(--c-surface); color: var(--c-ink); font-size: 14px; cursor: pointer;
}
.icon-btn:hover { background: var(--c-surface-soft); }
.icon-btn.wide { font-size: 12px; }
/* The canvas is aspect-locked to the national map's projected bounding box
 * (4820.1 x 4054.5 km), so the panel hugs the map instead of leaving wide
 * empty margins on both sides. Height drives the size; width follows. */
.map-stage { position: relative; }
.map-canvas {
  height: clamp(460px, calc(100vh - 560px), 760px);
  aspect-ratio: 1.18884;
  width: auto;
}
.map-overlay {
  position: absolute; inset: 0; display: flex; align-items: center; justify-content: center;
  gap: 10px; text-align: center; background: rgba(255,255,255,.82);
}
.map-overlay .empty-text p { margin: 3px 0; }
.scs-panel {
  position: absolute; right: 10px; bottom: 10px; z-index: 2;
  width: 22%; max-width: 176px; aspect-ratio: 0.8156; padding: 4px;
  background: rgba(255,255,255,.94);
  border: 1px solid var(--c-line); border-radius: var(--r-md);
  pointer-events: none;
}
.scs-canvas { width: 100%; height: 100%; }
.map-legend {
  /* width:0 + min-width:100% keeps the legend's long prose from widening the
   * panel beyond the map; the panel width must follow the aspect-locked canvas. */
  width: 0; min-width: 100%;
  padding: 8px 14px 10px; font-size: var(--text-2xs); color: var(--c-muted);
  border-top: 1px solid var(--c-line);
}
.lg-title { font-size: var(--text-xs); color: var(--c-ink); font-weight: 600; margin-bottom: 4px; }
.lg-row { display: flex; flex-wrap: wrap; gap: 8px 10px; align-items: center; }
.lg-note { margin: 4px 0 0; line-height: 1.6; }
.lg-bar { display: inline-block; height: 5px; border: 1px solid var(--c-muted); border-top: 0; vertical-align: middle; }
.lg-item { display: inline-flex; align-items: center; gap: 5px; }
.lg-swatch { width: 13px; height: 10px; border-radius: 2px; display: inline-block; }
.lg-dot { width: 8px; height: 8px; border-radius: 50%; background: rgba(29,59,82,.78); display: inline-block; }
.side-body { display: flex; flex-direction: column; gap: 12px; }
.side-note { border-top: 1px dashed var(--c-line); padding-top: 10px; line-height: 1.7; }
.scope-note { margin-top: 10px; }

/* tooltip card */
:deep(.tt-head) { font-size: 13px; }
:deep(.tt-prov) { color: var(--c-faint); font-weight: 400; }
:deep(.tt-scope) { color: var(--c-muted); font-size: 11px; margin-top: 2px; }
:deep(.tt-main) { margin-top: 4px; font-size: 12px; }
:deep(.tt-sub) { color: var(--c-muted); font-size: 11px; margin-top: 4px; }
:deep(.tt-topics) { margin-top: 2px; display: flex; flex-direction: column; gap: 1px; font-size: 12px; }
:deep(.tt-warn) { color: var(--c-warn); font-size: 11px; margin-top: 3px; }
:deep(.tt-hint) { color: var(--c-faint); font-size: 10px; margin-top: 5px; }

@media (max-width: 1180px) {
  .workbench-grid { grid-template-columns: 1fr; }
  .map-canvas { width: min(100%, calc(70vh * 1.18884)); height: auto; margin: 0 auto; }
  .scs-panel { position: absolute; }
}
</style>
