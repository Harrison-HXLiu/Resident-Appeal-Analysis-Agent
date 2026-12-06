<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, reactive, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { api } from '../api'
import AsyncBlock from './AsyncBlock.vue'
import BarList from './BarList.vue'
import KpiStrip from './KpiStrip.vue'
import { AbortedError } from '../api/http'
import { chartColors, disposeOnUnmount, echarts, ensureChinaMap, ensureProvinceMap, tooltipBase } from '../charts/echarts'
import { ensureMeta, fmtInt, fmtShare, l2Name, meta, quarterLabel } from '../state/meta'
import type { MapAggregate, MapRow, NationalPayload } from '../types'

const router = useRouter()
const route = useRoute()

const MUNICIPALITIES = new Set(['110000', '120000', '310000', '500000'])

const state = reactive({
  quarter: (route.query.q as string) || 'ALL',
  l1: (route.query.l1 as string) || '',
  ctype: (route.query.ctype as string) || '',
  provAdcode: (route.query.prov as string) || '',
})

const provincesMeta = ref<Record<string, string>>({})
const centroids = ref<Record<string, [number, number]>>({})
const baseCities = ref<MapRow[]>([])
const cityRows = ref<MapRow[]>([])
const missingInMap = ref<string[]>([])
const provRows = ref<{ province: string; messages: number }[]>([])
const national = ref<NationalPayload | null>(null)
const loading = ref(false)
const error = ref('')
const hoverTip = reactive<{ cityId: string; lines: string[] }>({ cityId: '', lines: [] })

const mapEl = ref<HTMLDivElement | null>(null)
let chart: echarts.ECharts | null = null
let currentAc: AbortController | null = null
let ro: ResizeObserver | null = null

const quarterGroups = computed(() => {
  const byYear = new Map<string, string[]>()
  for (const q of meta.quarters) {
    const y = q.slice(0, 4)
    if (!byYear.has(y)) byYear.set(y, [])
    byYear.get(y)!.push(q)
  }
  return [...byYear.entries()]
    .sort((a, b) => b[0].localeCompare(a[0]))
    .slice(0, 12)
    .map(([year, qs]) => ({ year, quarters: qs.slice().reverse() }))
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
  // feature display name (as in geojson) keyed by normalized name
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
  [...cityRows.value].sort((a, b) => b.messages - a.messages).slice(0, 15)
)

/* ---- tooltip hover data (city TOP3) ---- */

const topicCache = new Map<string, string[]>()
const pendingTopics = new Set<string>()
let lastHoverCity = ''

function cacheKey(cityId: string): string {
  return `${cityId}|${state.quarter === 'ALL' ? '' : state.quarter}`
}

async function loadTopicTip(cityId: string) {
  const key = cacheKey(cityId)
  if (topicCache.has(key) || pendingTopics.has(key)) return
  pendingTopics.add(key)
  try {
    const r = await api.cityTopics(cityId, state.quarter === 'ALL' ? null : state.quarter)
    const top = (r.data ?? [])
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

const mapPalette = ['#b9cfe0', '#8fb2cb', '#5f8fb1', '#35678e', '#1c4666']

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
  if (!value) return '#e6ebf0'
  for (const s of segs) {
    if (value >= s.gte && (s.lt === null || value < s.lt)) return s.color
  }
  return mapPalette[4]
}

function buildOption() {
  if (!chart) return
  const isDrill = !!state.provAdcode
  const regionName = isDrill ? `prov-${state.provAdcode}` : 'china'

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
    // fetch feature names from registered map via getMap
    const geo = echarts.getMap(regionName)
    const feats = (geo?.geoJSON as { features?: { properties?: { name?: string; adcode?: string } }[] })?.features ?? []
    for (const f of feats) {
      const name = f.properties?.name ?? ''
      const code = String(f.properties?.adcode ?? '')
      if (!featureVals.has(name)) featureVals.set(name, byCity.get(code) ?? 0)
    }
  }

  const valuesList = [...featureVals.entries()]
  const segs = quantileSegments(valuesList.map(([, v]) => v))
  legendSegs.value = segs
  const mapData = valuesList.map(([name, value]) => ({ name, value }))
  const geoRegions = valuesList.map(([name, value]) => ({
    name,
    itemStyle: { areaColor: colorFor(value, segs) },
    emphasis: { itemStyle: { areaColor: value ? '#9db9d0' : '#dde4ea' } },
  }))
  const aggById = new Map(cityRows.value.map((r) => [r.city_id, r.messages]))
  const missing: string[] = []
  const scatterRows = baseCities.value.map((b) => {
    const aggVal = aggById.get(b.city_id)
    let value: number | null
    if (aggVal !== undefined) value = aggVal
    else if (state.quarter === 'ALL') value = b.messages
    else value = null
    if (aggVal === undefined) missing.push(b.city_name)
    return { base: b, value }
  })
  missingInMap.value = missing
  const scatterData = scatterRows
    .map((x) => {
      const c = centroids.value[x.base.city_id]
      if (!c || (c[0] === 0 && c[1] === 0)) return null
      return {
        name: x.base.city_id,
        value: [c[0], c[1], x.value ?? 0],
        city: x.base,
        noMap: x.value === null,
      }
    })
    .filter(Boolean)
  const maxBubble = Math.max(1, ...scatterRows.map((x) => x.value ?? 0))
  const bubbleSize = (v: number) => 5 + 17 * Math.sqrt(v / maxBubble)

  chart.setOption(
    {
      animationDuration: 260,
      tooltip: {
        ...tooltipBase,
        trigger: 'item',
        formatter: (p: any) => {
          if (p.seriesType === 'map') {
            const v = p.value as number
            if (!v) return `<b>${p.name}</b><br/><span style="color:#8ea0b3">该范围无可用数据</span>`
            const total = isDrill ? scopeTotal.value : provRows.value.reduce((s, r) => s + r.messages, 0)
            return `<b>${p.name}</b><br/>诉求量：<b>${fmtInt(v)}</b> 条<br/><span style="color:#64748b">占当前范围 ${fmtShare(total ? v / total : 0)}</span>${
              isDrill ? '<br/><span style="color:#8ea0b3;font-size:11px">点击进入城市简报</span>' : '<br/><span style="color:#8ea0b3;font-size:11px">点击查看省内城市</span>'
            }`
          }
          if (p.seriesType === 'effectScatter' && p.data?.noMap) {
            const city = p.data.city as MapRow
            return `<b>${city.city_name}</b> <span style="color:#8ea0b3">· ${city.province}</span><br/><span style="color:#b07a2a">该季度地图聚合暂缺此城市</span><br/><span style="color:#64748b;font-size:11px">城市统计存在记录；点击仍可打开季度简报</span>`
          }
          if (p.seriesType === 'scatter' || p.seriesType === 'effectScatter') {
            const city = p.data.city as MapRow
            const tips = topicCache.get(cacheKey(city.city_id))
            const tipLine = tips && tips.length ? tips.map((t) => `· ${t}`).join('<br/>') : '<span style="color:#8ea0b3">热点议题加载中…</span>'
            return `<b>${city.city_name}</b> <span style="color:#8ea0b3">· ${city.province}</span><br/>诉求量：<b>${fmtInt(city.messages)}</b> 条<br/><span style="color:#64748b">热点议题 TOP3</span><br/>${tipLine}<br/><span style="color:#8ea0b3;font-size:11px">点击进入城市简报</span>`
          }
          return ''
        },
      },
      geo: {
        map: regionName,
        roam: true,
        scaleLimit: { min: 0.9, max: 12 },
        zoom: isDrill ? 1.05 : 1.02,
        top: 10,
        bottom: 44,
        left: 8,
        right: 8,
        silent: false,
        label: { show: false },
        regions: geoRegions,
        itemStyle: {
          areaColor: '#e6ebf0',
          borderColor: '#ffffff',
          borderWidth: 1,
        },
        emphasis: { itemStyle: { areaColor: '#9db9d0' } },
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
          type: 'effectScatter',
          coordinateSystem: 'geo',
          geoIndex: 0,
          rippleEffect: { scale: 2.2, brushType: 'stroke' },
          symbolSize: (val: number[], p: { data?: { noMap?: boolean } }) =>
            p?.data?.noMap ? 5 : bubbleSize(val[2]),
          itemStyle: { color: 'rgba(24,53,75,.82)', borderColor: '#ffffff', borderWidth: 1 },
          emphasis: { itemStyle: { color: '#244c6a' } },
          data: scatterData as never[],
          zlevel: 2,
        },
      ],
    } as never,
    { notMerge: true }
  )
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
      quarter: state.quarter === 'ALL' ? undefined : state.quarter,
      l1: state.l1 || undefined,
      ctype: state.ctype || undefined,
    }
    if (!state.provAdcode) {
      const [prov, city] = await Promise.all([
        api.mapAggregate({ ...base, group_by: 'province' }, { signal: ac.signal }),
        api.mapAggregate({ ...base, group_by: 'city' }, { signal: ac.signal }),
      ])
      provRows.value = (prov.data.rows ?? []) as never
      cityRows.value = (city.data.rows ?? []) as MapRow[]
    } else {
      await ensureProvinceMap(state.provAdcode)
      const city = await api.mapAggregate(
        { ...base, group_by: 'city', province: drilledProvinceName.value },
        { signal: ac.signal, timeoutMs: 30000 }
      )
      cityRows.value = (city.data.rows ?? []) as MapRow[]
      provRows.value = []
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
  if (state.l1) q.l1 = state.l1
  if (state.ctype) q.ctype = state.ctype
  if (state.provAdcode) q.prov = state.provAdcode
  router.replace({ query: q })
}

function onQuarterChange() {
  syncQuery()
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
      // city polygon click → find row by name
      const row = cityRows.value.find((r) => r.city_name === params.name)
      if (row) openCity(row.city_id)
    }
  } else if (params.seriesType === 'effectScatter') {
    const city = (params.data as { city?: MapRow } | undefined)?.city
    if (city) openCity(city.city_id)
  }
}

/* ---- lifecycle ---- */

onMounted(async () => {
  const [pm, ct] = await Promise.all([
    fetch('/map/provinces_meta.json').then((r) => r.json()),
    fetch('/map/city_centroids.json').then((r) => r.json()),
  ])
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
  await ensureChinaMap()
  if (mapEl.value) {
    chart = echarts.init(mapEl.value, undefined, { renderer: 'canvas' })
    ;(window as unknown as { __radsChart?: unknown }).__radsChart = chart
    chart.on('click', onMapClick)
    chart.on('mouseover', (p: any) => {
      if (p.seriesType === 'effectScatter' && p.data?.city) {
        lastHoverCity = p.data.city.city_id
        loadTopicTip(p.data.city.city_id)
      }
    })
    chart.on('mouseout', () => { lastHoverCity = '' })
    chart.on('georoam', () => undefined)
    await load()
  }
  ro = new ResizeObserver(() => chart?.resize())
  if (mapEl.value) ro.observe(mapEl.value)
})

watch(
  () => [state.quarter, state.l1, state.ctype, state.provAdcode],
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
})

const kpiItems = computed(() => {
  const ov = national.value?.overview
  const scopeText = [
    state.quarter === 'ALL' ? '全部季度' : quarterLabel(state.quarter),
    state.l1 ? l2L1Label.value : '',
    state.ctype || '',
    drilledProvinceName.value || '全国',
  ]
    .filter(Boolean)
    .join(' · ')
  return [
    { label: '统计可用记录（全国）', value: fmtInt(ov?.current_identity_rows), sub: '进入业务统计的记录' },
    { label: '可报告城市', value: fmtInt(ov?.distinct_reporting_city_ids), sub: '仅含已验证地域编码' },
    { label: '当前范围诉求量', value: fmtInt(scopeTotal.value), sub: (scopeText || '全部季度 · 全国') + ' · 地图可归属城市' },
    {
      label: '观测范围',
      value: ov?.observed_start ? `${ov.observed_start} → ${ov.observed_end}` : '—',
      sub: ov?.date_cutoff ? `统计截止 ${ov.date_cutoff}` : '',
    },
  ]
})

const l2L1Label = computed(() => meta.topics?.l1.find((x) => x.id === state.l1)?.name ?? state.l1)

const rankingTitle = computed(() => (state.provAdcode ? `${drilledProvinceName.value} · 城市排名` : '城市诉求量 TOP15'))

const emptyScope = computed(() => !loading.value && !error.value && cityRows.value.length === 0)
</script>

<template>
  <section class="map-workbench">
    <div class="filter-bar panel no-print">
      <div class="field">
        <label>季度</label>
        <select class="select" v-model="state.quarter" @change="onQuarterChange" aria-label="季度">
          <option value="ALL">全部季度</option>
          <optgroup v-for="g in quarterGroups" :key="g.year" :label="g.year + ' 年'">
            <option v-for="q in g.quarters" :key="q" :value="q">{{ quarterLabel(q) }}</option>
          </optgroup>
        </select>
      </div>
      <div class="field">
        <label>一级主题</label>
        <select class="select" v-model="state.l1" @change="onL1Change" aria-label="一级主题">
          <option value="">全部主题</option>
          <option v-for="t in meta.topics?.l1 ?? []" :key="t.id" :value="t.id">{{ t.name }}</option>
        </select>
      </div>
      <div class="field">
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
      <div class="chip info scope-chip">图表口径：{{ state.quarter === 'ALL' ? '全部季度累计' : quarterLabel(state.quarter) }}</div>
    </div>

    <KpiStrip :items="kpiItems" class="kpi-row" />

    <div class="workbench-grid">
      <div class="map-panel panel">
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
        <div class="map-legend" v-if="legendSegs.length">
          <span v-for="s in legendSegs" :key="s.label" class="lg-item">
            <i class="lg-swatch" :style="{ background: s.color }"></i>{{ s.label }}
          </span>
          <span class="lg-item"><i class="lg-swatch" style="background: #e6ebf0"></i>无可用数据</span>
        </div>
        <p class="map-foot tiny muted">
          地图颜色为可解释的诉求量分级（分位数分档）；颜色深浅不代表满意度、治理水平或人口标准化诉求率。点击省份下钻、点击城市进入季度简报。
        </p>
      </div>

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
              点击列表或地图进入城市简报；点击省份在地图上查看省内城市。
              <template v-if="missingInMap.length">
                <br/>{{ missingInMap.join('、') }} 暂缺{{ state.quarter === 'ALL' ? '地图季度聚合，全时段值取自城市统计' : '该季度地图聚合' }}（仍可点击查看简报）。
              </template>
            </template>
            <template v-else>
              当前为 {{ drilledProvinceName }} 省内城市；<a href="javascript:void(0)" @click="backToChina">返回全国</a>。
            </template>
          </div>
        </div>
      </aside>
    </div>

    <p class="scope-note tiny muted">
      范围口径：{{ state.quarter === 'ALL' ? '全部季度累计数量' : quarterLabel(state.quarter) + ' 单季数量' }}；
      全国统计可用记录与地图可归属城市数量分母不同，未知地域（{{ fmtInt(national?.overview.unknown_geography_rows) }} 条）单列，不并入任何城市。
      数据版本 {{ meta.versions?.release_id ?? '—' }} · 统计口径 {{ meta.versions?.statistics_version ?? '—' }}。
    </p>
  </section>
</template>

<style scoped>
.filter-bar {
  display: flex; align-items: flex-end; gap: 14px; flex-wrap: wrap;
  padding: 10px 14px;
}
.filter-bar .select { min-width: 140px; }
.filter-bar .field { flex: 0 0 auto; }
.filter-bar .field.grow { flex: 1 1 160px; }
.crumb { display: flex; align-items: center; gap: 8px; height: 34px; white-space: nowrap; min-width: 120px; }
.crumb a { color: var(--c-brand); }
.crumb-sep { color: var(--c-faint); }
.crumb-cur { font-weight: 600; }
.scope-chip { margin-left: auto; align-self: center; }

.kpi-row { margin-top: 12px; }

.workbench-grid {
  display: grid;
  grid-template-columns: minmax(0, 1fr) 360px;
  gap: 14px;
  margin-top: 12px;
}
.map-panel { position: relative; overflow: hidden; display: flex; flex-direction: column; }
.map-canvas { width: 100%; height: clamp(520px, calc(100vh - 330px), 760px); }
.map-overlay {
  position: absolute; inset: 0 0 30px 0; display: flex; align-items: center; justify-content: center;
  gap: 10px; text-align: center; background: rgba(255,255,255,.82);
}
.map-overlay .empty-text p { margin: 3px 0; }
.map-foot { padding: 0 16px 10px; }
.map-legend {
  position: absolute; left: 14px; bottom: 34px; z-index: 3;
  display: flex; flex-wrap: wrap; gap: 10px; align-items: center;
  padding: 6px 10px; font-size: var(--text-2xs); color: var(--c-muted);
  background: rgba(255,255,255,.92); border: 1px solid var(--c-line); border-radius: var(--r-md);
}
.lg-item { display: inline-flex; align-items: center; gap: 5px; }
.lg-swatch { width: 12px; height: 9px; border-radius: 2px; display: inline-block; }
.side-body { display: flex; flex-direction: column; gap: 12px; }
.side-note { border-top: 1px dashed var(--c-line); padding-top: 10px; }
.scope-note { margin-top: 10px; }

@media (max-width: 1180px) {
  .workbench-grid { grid-template-columns: 1fr; }
  .map-canvas { height: 480px; }
}
</style>
