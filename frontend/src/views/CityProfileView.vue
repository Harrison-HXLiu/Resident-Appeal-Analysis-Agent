<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import {
  fetchCityProfileCities,
  fetchCityProfileOverview,
  fetchCityProfileStructure,
  type CityProfileCity,
  type CityProfileOverview,
  type CityProfileOverviewDimension,
  type CityProfileStructure,
  type CityProfileStructureDimension,
  type CityProfileStructureGroup,
  type ProfileRankItem,
  type ReportChart,
} from '../api/phase9'
import { fmtInt } from '../state/meta'
import ReportChartSvg from '../components/ReportChartSvg.vue'

const DIM_ORDER = ['city_size', 'economic', 'income', 'industry', 'population', 'region'] as const
const DIM_SHORT: Record<string, string> = {
  city_size: '城市规模',
  economic: '经济发展水平',
  income: '居民富裕程度',
  industry: '产业结构',
  population: '人口结构',
  region: '区域位置',
}
const MISS_SHORT: Record<string, string> = {
  city_size: '规模',
  economic: '经济',
  income: '收入',
  industry: '产业',
  population: '人口',
  region: '区域',
}
const DIM_GROUP_FIELD: Record<string, keyof CityProfileCity> = {
  city_size: 'city_size_group_4',
  economic: 'economic_group',
  income: 'income_group',
  industry: 'industry_structure_group',
  population: 'population_structure_group',
  region: 'region_official',
}

const overview = ref<CityProfileOverview | null>(null)
const overviewLoading = ref(false)
const overviewError = ref('')

const structure = ref<CityProfileStructure | null>(null)
const structureLoading = ref(false)
const structureError = ref('')

const cities = ref<CityProfileCity[]>([])
const citiesLoading = ref(false)
const citiesError = ref('')
const citiesTotalUnfiltered = ref<number | null>(null)

const selectedDim = ref<string>('city_size')
const selectedGroupFilter = ref<string>('')
const keyword = ref('')
const debouncedKeyword = ref('')
const regionFilter = ref('')
const onlyCovered = ref(false)

const dimDetailRef = ref<HTMLElement | null>(null)
const cityTableRef = ref<HTMLElement | null>(null)
let ovAc: AbortController | null = null
let stAc: AbortController | null = null
let ciAc: AbortController | null = null
let kwTimer: number | undefined

watch(keyword, (v) => {
  if (kwTimer !== undefined) window.clearTimeout(kwTimer)
  kwTimer = window.setTimeout(() => {
    debouncedKeyword.value = v
  }, 300)
})

watch(selectedDim, () => {
  selectedGroupFilter.value = ''
})

onBeforeUnmount(() => {
  ovAc?.abort()
  stAc?.abort()
  ciAc?.abort()
  if (kwTimer !== undefined) window.clearTimeout(kwTimer)
})

onMounted(() => {
  loadOverview()
  loadStructure()
  loadCities()
})

function orderIndex(key: string): number {
  const i = DIM_ORDER.indexOf(key as (typeof DIM_ORDER)[number])
  return i >= 0 ? i : 99
}

function isAbortErr(e: unknown): boolean {
  return (e as { name?: string })?.name === 'AbortError' || (e as Error)?.message === 'aborted'
}

async function loadOverview() {
  ovAc?.abort()
  const abc = new AbortController()
  ovAc = abc
  overviewLoading.value = true
  overviewError.value = ''
  try {
    const data = await fetchCityProfileOverview(abc.signal)
    if (abc.signal.aborted) return
    overview.value = data
    const dims = data.dimensions ?? []
    if (dims.length && !dims.some((d) => d.key === selectedDim.value)) {
      selectedDim.value = dims[0].key
    }
  } catch (e) {
    if (abc.signal.aborted || isAbortErr(e)) return
    overviewError.value = (e as Error)?.message || '加载城市画像概览失败'
  } finally {
    if (!abc.signal.aborted) overviewLoading.value = false
  }
}

async function loadStructure() {
  stAc?.abort()
  const abc = new AbortController()
  stAc = abc
  structureLoading.value = true
  structureError.value = ''
  try {
    const data = await fetchCityProfileStructure({}, abc.signal)
    if (abc.signal.aborted) return
    structure.value = data
  } catch (e) {
    if (abc.signal.aborted || isAbortErr(e)) return
    structureError.value = (e as Error)?.message || '加载城市画像维度结构失败'
  } finally {
    if (!abc.signal.aborted) structureLoading.value = false
  }
}

async function loadCities() {
  ciAc?.abort()
  const abc = new AbortController()
  ciAc = abc
  citiesLoading.value = true
  citiesError.value = ''
  try {
    const data = await fetchCityProfileCities({ limit: 500 }, abc.signal)
    if (abc.signal.aborted) return
    cities.value = Array.isArray(data.items) ? data.items : []
    citiesTotalUnfiltered.value = typeof data.total_unfiltered === 'number' ? data.total_unfiltered : null
  } catch (e) {
    if (abc.signal.aborted || isAbortErr(e)) return
    citiesError.value = (e as Error)?.message || '加载城市属性底表失败'
  } finally {
    if (!abc.signal.aborted) citiesLoading.value = false
  }
}

const overviewDimensions = computed<CityProfileOverviewDimension[]>(() => {
  const dims = overview.value?.dimensions ?? []
  return [...dims].sort((a, b) => orderIndex(a.key) - orderIndex(b.key))
})

const dimensionOptions = computed(() => {
  if (overviewDimensions.value.length) {
    return overviewDimensions.value.map((d) => ({ key: d.key, label: d.label }))
  }
  if (structure.value?.dimensions?.length) {
    return structure.value.dimensions
      .map((d) => ({ key: d.key, label: d.label }))
      .sort((a, b) => orderIndex(a.key) - orderIndex(b.key))
  }
  return DIM_ORDER.map((k) => ({ key: k, label: DIM_SHORT[k] }))
})

const activeOverviewDim = computed(
  () => overviewDimensions.value.find((d) => d.key === selectedDim.value) ?? null
)
const activeStructDim = computed<CityProfileStructureDimension | null>(
  () => structure.value?.dimensions?.find((d) => d.key === selectedDim.value) ?? null
)

const activeDimLabel = computed(
  () => activeStructDim.value?.label || activeOverviewDim.value?.label || DIM_SHORT[selectedDim.value] || selectedDim.value
)

const groupFilterOptions = computed(() => {
  const out: string[] = []
  for (const g of activeOverviewDim.value?.groups ?? []) {
    if (g.group && !out.includes(g.group)) out.push(g.group)
  }
  for (const g of activeStructDim.value?.groups ?? []) {
    if (g.group && !out.includes(g.group)) out.push(g.group)
  }
  for (const r of cities.value) {
    const v = dimGroupValue(r, selectedDim.value)
    if (v && !out.includes(v)) out.push(v)
  }
  return out
})

function dimGroupValue(r: CityProfileCity, dimKey: string): string | null {
  const field = DIM_GROUP_FIELD[dimKey]
  if (!field) return null
  const v = r[field]
  return typeof v === 'string' && v.trim() ? v : null
}

function selectDim(key: string, scrollToDetail = false) {
  selectedDim.value = key
  if (scrollToDetail) {
    nextTick(() => {
      dimDetailRef.value?.scrollIntoView({ behavior: 'smooth', block: 'start' })
    })
  }
}

function applyKeywordNow() {
  if (kwTimer !== undefined) window.clearTimeout(kwTimer)
  debouncedKeyword.value = keyword.value
}

function resetFilters() {
  keyword.value = ''
  debouncedKeyword.value = ''
  regionFilter.value = ''
  selectedGroupFilter.value = ''
  onlyCovered.value = false
}

function toggleGroupChip(g: string) {
  selectedGroupFilter.value = selectedGroupFilter.value === g ? '' : g
  nextTick(() => {
    cityTableRef.value?.scrollIntoView({ behavior: 'smooth', block: 'start' })
  })
}

const filteredCities = computed(() => {
  const q = debouncedKeyword.value.trim().toLowerCase()
  const reg = regionFilter.value
  const grp = selectedGroupFilter.value
  return cities.value.filter((r) => {
    if (reg && !String(r.region_official || '').startsWith(reg)) return false
    if (q && !String(r.city_name || '').toLowerCase().includes(q)) return false
    const gv = dimGroupValue(r, selectedDim.value)
    if (grp && gv !== grp) return false
    if (onlyCovered.value && !gv) return false
    return true
  })
})

/* ---- formatting helpers ---- */

function safeNum(v: unknown): number | null {
  return typeof v === 'number' && Number.isFinite(v) ? v : null
}

function fmtPctDirect(v: unknown, digits = 1): string {
  const n = safeNum(v)
  return n === null ? '—' : `${Number(n.toFixed(digits))}%`
}

function fmtM(v: unknown): string {
  const n = safeNum(v)
  return n === null ? '—' : `${Number(n.toFixed(2))}%`
}

function fmtYuan(v: unknown): string {
  const n = safeNum(v)
  return n === null ? '—' : `${fmtInt(n)} 元`
}

function fmtSharePct(v: unknown): string {
  const n = safeNum(v)
  return n === null ? '—' : `${Number(n.toFixed(2))}%`
}

function pctWidth(cov: unknown, total: unknown): string {
  const c = safeNum(cov)
  const t = safeNum(total)
  if (c === null || t === null || t <= 0) return '0%'
  return `${Math.min(100, Math.max(0, (c / t) * 100)).toFixed(1)}%`
}

function fmtSimple(v: unknown): string {
  if (v === null || v === undefined || v === '') return '—'
  if (typeof v === 'number') return Number.isFinite(v) ? fmtInt(v) : '—'
  if (typeof v === 'boolean') return v ? '是' : '否'
  if (Array.isArray(v)) return v.map((x) => fmtSimple(x)).join('、')
  if (typeof v === 'object') return JSON.stringify(v)
  return String(v)
}

function fmtCutpoints(cp: unknown): string {
  if (cp === null || cp === undefined || cp === '') return '—'
  if (typeof cp === 'string' || typeof cp === 'number') return String(cp)
  if (Array.isArray(cp)) return cp.length ? cp.map((x) => fmtSimple(x)).join('、') : '—'
  if (typeof cp === 'object') {
    const entries = Object.entries(cp as Record<string, unknown>)
    return entries.length ? entries.map(([k, v]) => `${k}：${fmtSimple(v)}`).join('；') : '—'
  }
  return '—'
}

function basisText(basis: string | null | undefined): string {
  if (basis === 'derived_same_year_official') return '同期计算'
  if (basis === 'official_published') return '官方公布'
  return ''
}

function basisCls(basis: string | null | undefined): string {
  if (basis === 'derived_same_year_official') return 'info'
  if (basis === 'official_published') return 'ok'
  return ''
}

function completeCount(r: CityProfileCity): number {
  const miss = Array.isArray(r.missing_dimensions) ? r.missing_dimensions.length : 0
  return Math.max(0, Math.min(6, 6 - miss))
}

function missingLabels(r: CityProfileCity): string {
  const arr = Array.isArray(r.missing_dimensions) ? r.missing_dimensions : []
  if (!arr.length) return ''
  return arr.map((k) => MISS_SHORT[k] || k).join('、')
}

function isResourceCity(r: CityProfileCity): boolean {
  return r.resource_city_label === '是' || (r.resource_city_label == null && r.resource_city_2013 === 'YES')
}

/* ---- structure derived views ---- */

function rankedL1Indices(dim: CityProfileStructureDimension): number[] {
  const n = dim.l1_ids?.length ?? 0
  const scores: { i: number; s: number }[] = []
  for (let i = 0; i < n; i++) {
    let wSum = 0
    let wVal = 0
    let plainSum = 0
    let plainN = 0
    for (const g of dim.groups || []) {
      const v = safeNum(g.l1_shares_pooled_pct?.[i])
      if (v === null) continue
      plainSum += v
      plainN++
      const w = safeNum(g.topic_ok_rows)
      if (w !== null && w > 0) {
        wSum += w
        wVal += v * w
      }
    }
    const s = wSum > 0 ? wVal / wSum : plainN > 0 ? plainSum / plainN : -1
    scores.push({ i, s })
  }
  scores.sort((a, b) => (b.s !== a.s ? b.s - a.s : a.i - b.i))
  return scores.map((x) => x.i)
}

const heatmapChart = computed<ReportChart | null>(() => {
  const dim = activeStructDim.value
  if (!dim || !dim.groups?.length || !dim.l1_ids?.length) return null
  const idxs = rankedL1Indices(dim).slice(0, 8)
  return {
    id: `cp-hm-${dim.key}`,
    title: `${dim.label} · 各分组一级领域合并占比（前 ${idxs.length} 个一级领域）`,
    kind: 'heatmap',
    unit: '%',
    labels: dim.groups.map((g) => g.group),
    series: idxs.map((i) => ({
      name: dim.l1_names?.[i] || dim.l1_ids?.[i] || `领域${i + 1}`,
      l2_id_or_l1_id: dim.l1_ids?.[i],
      values: dim.groups.map((g) => safeNum(g.l1_shares_pooled_pct?.[i])),
    })),
    note: '组内留言合并占比分母为组内有效分类留言',
  }
})

const top5BarChart = computed<ReportChart | null>(() => {
  const dim = activeStructDim.value
  if (!dim || !dim.groups?.length || !dim.l1_ids?.length) return null
  const idxs = rankedL1Indices(dim).slice(0, 5)
  return {
    id: `cp-gb-${dim.key}`,
    title: `${dim.label} · 各组头部 ${idxs.length} 个一级领域占比对照`,
    kind: 'grouped_bar',
    unit: '%',
    labels: dim.groups.map((g) => g.group),
    series: idxs.map((i) => ({
      name: dim.l1_names?.[i] || dim.l1_ids?.[i] || `领域${i + 1}`,
      l2_id_or_l1_id: dim.l1_ids?.[i],
      values: dim.groups.map((g) => safeNum(g.l1_shares_pooled_pct?.[i])),
    })),
    note: '数值为该分组内各一级领域合并占比（%），分母为组内有效分类留言。',
  }
})

interface GroupRowView {
  key: string
  group: string
  citiesText: string
  denomText: string
  shareText: string
  top3: { name: string; val: string }[]
  topL2: { name: string; val: string }[]
  leadText: string
}

const groupRowsView = computed<GroupRowView[]>(() => {
  const dim = activeStructDim.value
  if (!dim) return []
  return (dim.groups || []).map((g: CityProfileStructureGroup, gi: number) => {
    const pairs: { i: number; v: number }[] = []
    ;(g.l1_shares_pooled_pct || []).forEach((raw, i) => {
      const v = safeNum(raw)
      if (v !== null) pairs.push({ i, v })
    })
    pairs.sort((a, b) => b.v - a.v || a.i - b.i)
    const top3 = pairs.slice(0, 3).map((p) => ({
      name: dim.l1_names?.[p.i] || dim.l1_ids?.[p.i] || `领域${p.i + 1}`,
      val: fmtPctDirect(p.v, 2),
    }))
    const topL2 = (g.top_l2 || []).slice(0, 3).map((t) => ({
      name: t.l2_name || t.l2_id || '—',
      val: fmtSharePct(t.share_in_group_pct),
    }))
    return {
      key: `${g.group}-${gi}`,
      group: g.group || '—',
      citiesText: safeNum(g.cities) !== null ? fmtInt(g.cities) : '—',
      denomText: safeNum(g.topic_ok_rows) !== null ? fmtInt(g.topic_ok_rows) : '—',
      shareText: fmtPctDirect(g.share_of_all_classified_pct, 2),
      top3,
      topL2,
      leadText: top3[0] ? `${top3[0].name} ${top3[0].val}` : '—',
    }
  })
})

/* ---- resource comparison (industry) ---- */

function rankName(it: ProfileRankItem): string {
  return it.l1_name || it.l2_name || it.name || it.label || it.l1_id || it.l2_id || '—'
}

function rankShare(it: ProfileRankItem): number | null {
  const direct = safeNum(it.share_in_group_pct) ?? safeNum(it.share_pct) ?? safeNum(it.pct)
  if (direct !== null) return direct
  const s = safeNum(it.share)
  if (s === null) return null
  return Math.abs(s) <= 1 ? s * 100 : s
}

const resourceView = computed(() => {
  if (selectedDim.value !== 'industry') return null
  const rc = structure.value?.resource_comparison
  if (!rc || !rc.resource_group || !rc.non_resource_group) return null
  const rg = rc.resource_group
  const ng = rc.non_resource_group

  const names: string[] = []
  const rMap = new Map<string, number | null>()
  const nMap = new Map<string, number | null>()
  for (const it of (rg.top_l1 || []).slice(0, 6)) {
    const nm = rankName(it)
    if (!rMap.has(nm)) {
      rMap.set(nm, rankShare(it))
      names.push(nm)
    }
  }
  for (const it of (ng.top_l1 || []).slice(0, 6)) {
    const nm = rankName(it)
    if (!nMap.has(nm)) {
      nMap.set(nm, rankShare(it))
      if (!names.includes(nm) && names.length < 8) names.push(nm)
    }
  }
  const chart: ReportChart | null = names.length
    ? {
        id: 'cp-resource-bar',
        title: '资源型与非资源型城市一级领域诉求结构对照',
        kind: 'grouped_bar',
        unit: '%',
        labels: names,
        series: [
          { name: rg.label || '资源型城市（2013名单）', values: names.map((n) => rMap.get(n) ?? null) },
          { name: ng.label || '非资源型城市', values: names.map((n) => nMap.get(n) ?? null) },
        ],
        note: '分别取两类城市各自头部一级领域并集对比；占比口径为各自组内合并占比（%）。',
      }
    : null

  const toList = (arr: ProfileRankItem[] | undefined, max: number) =>
    (arr || []).slice(0, max).map((it) => ({
      name: rankName(it),
      share: fmtSharePct(rankShare(it)),
      count: safeNum(it.count) !== null ? `${fmtInt(it.count)} 条` : '',
    }))

  return {
    chart,
    groups: [
      {
        key: 'res',
        label: rg.label || '资源型城市',
        cities: safeNum(rg.cities) !== null ? fmtInt(rg.cities) : '—',
        topL1: toList(rg.top_l1, 5),
        focus: toList(rg.focus_l2, 6),
      },
      {
        key: 'non',
        label: ng.label || '非资源型城市',
        cities: safeNum(ng.cities) !== null ? fmtInt(ng.cities) : '—',
        topL1: toList(ng.top_l1, 5),
        focus: toList(ng.focus_l2, 6),
      },
    ],
  }
})

const cutpointsText = computed(() => {
  const s = activeStructDim.value
  if (!s) return '—'
  const cp = s.cutpoints
  if (cp !== undefined && cp !== null && cp !== '') return fmtCutpoints(cp)
  return fmtCutpoints(s.classification_text)
})
</script>

<template>
  <div class="cp-root">
    <header class="cp-head">
      <h1>六维城市画像</h1>
      <p class="cp-sub muted">
        城市规模、人均GDP（经济发展水平）、城镇居民人均可支配收入（居民富裕程度）、产业结构（含独立资源型属性）、人口结构（常住/户籍集聚代理 M）、区域位置（国家统计局四大区域）
      </p>
    </header>

    <!-- Overview summary strip -->
    <section class="cp-summary">
      <div v-if="overviewLoading && !overview" class="panel cp-loading">
        <span class="spinner"></span><span>正在加载城市画像概览…</span>
      </div>
      <div v-else-if="overviewError" class="note bad cp-err" role="alert">
        <span>{{ overviewError }}</span>
        <button type="button" class="btn small" @click="loadOverview">重试</button>
      </div>
      <template v-else-if="overview">
        <div class="summary-top panel">
          <div class="st-item">
            <span class="st-label muted small">目标城市数</span>
            <strong class="st-num num">{{ fmtInt(overview.total_cities) }}</strong>
          </div>
          <div class="st-item">
            <span class="st-label muted small">属性底表版本 master_version</span>
            <strong class="st-text">{{ overview.master_version || '—' }}</strong>
          </div>
          <div class="st-item">
            <span class="st-label muted small">规则版本</span>
            <strong class="st-text">{{ overview.rules_version || '—' }}</strong>
          </div>
          <p class="st-hint tiny muted">点击下方维度卡片查看定义、切点、分组诉求结构并联动筛选下方城市底表。</p>
        </div>

        <div class="dim-cards">
          <button
            v-for="(d, i) in overviewDimensions"
            :key="d.key"
            type="button"
            class="dim-card panel"
            :class="{ active: selectedDim === d.key }"
            :aria-pressed="selectedDim === d.key"
            :data-dim="d.key"
            @click="selectDim(d.key, true)"
          >
            <div class="dc-top">
              <span class="dc-idx num">0{{ i + 1 }}</span>
              <span class="dc-label">{{ d.label }}</span>
            </div>
            <div class="dc-num num">{{ fmtInt(d.coverage_cities) }} / {{ fmtInt(overview.total_cities) }}</div>
            <div class="cov-track" aria-hidden="true">
              <div class="cov-fill" :style="{ width: pctWidth(d.coverage_cities, overview.total_cities) }"></div>
            </div>
            <div class="dc-meta tiny muted">
              覆盖率 {{ fmtPctDirect(d.coverage_pct, 2) }} · 缺失 {{ fmtInt(d.missing_cities) }} 城
            </div>
          </button>
        </div>

        <p v-if="overview.source_note" class="tiny muted cp-src-note">数据来源：{{ overview.source_note }}</p>
        <ul v-if="overview.proxy_and_scope_notes?.length" class="proxy-notes tiny muted">
          <li v-for="(n, i) in overview.proxy_and_scope_notes" :key="i">{{ n }}</li>
        </ul>
      </template>
    </section>

    <!-- Dimension detail & structure -->
    <section class="cp-struct-section">
      <div class="dim-pills no-print" aria-label="画像维度切换">
        <button
          v-for="d in dimensionOptions"
          :key="d.key"
          type="button"
          :aria-pressed="selectedDim === d.key"
          class="dim-pill"
          :class="{ active: selectedDim === d.key }"
          :data-dim="d.key"
          @click="selectDim(d.key, false)"
        >{{ d.label }}</button>
      </div>

      <div v-if="structureLoading && !structure" class="panel cp-loading">
        <span class="spinner"></span><span>正在加载维度结构数据…</span>
      </div>
      <div v-else-if="structureError" class="note bad cp-err" role="alert">
        <span>{{ structureError }}</span>
        <button type="button" class="btn small" @click="loadStructure">重试</button>
      </div>

      <!-- Dimension definition card -->
      <section
        id="dim-detail-card"
        ref="dimDetailRef"
        class="panel dim-detail-card"
        :data-active-dim="selectedDim"
      >
        <div class="panel-head">
          <span class="panel-title">{{ activeDimLabel }} · 维度口径与分类标准</span>
          <span v-if="structure?.period" class="panel-sub">统计期 {{ structure.period }}</span>
        </div>
        <div class="panel-body">
          <div class="def-grid">
            <div class="def-item">
              <div class="def-label muted small">定义</div>
              <p class="def-val">{{ activeStructDim?.definition || activeOverviewDim?.definition || '—' }}</p>
            </div>
            <div class="def-item">
              <div class="def-label muted small">计算口径 / 公式</div>
              <p class="def-val">{{ activeStructDim?.formula || activeOverviewDim?.formula || '—' }}</p>
            </div>
            <div class="def-item">
              <div class="def-label muted small">分类标准与切点</div>
              <p class="def-val">{{ activeStructDim?.classification_text || activeOverviewDim?.classification_text || '—' }}</p>
              <p v-if="cutpointsText && cutpointsText !== activeStructDim?.classification_text && cutpointsText !== '—'" class="tiny muted cut-extra">
                数值切点：{{ cutpointsText }}
              </p>
            </div>
            <div class="def-item">
              <div class="def-label muted small">分类细则说明</div>
              <p class="def-val">
                {{ activeOverviewDim?.classification_text_detail || activeStructDim?.classification_text_detail || '—' }}
              </p>
            </div>
            <div class="def-item">
              <div class="def-label muted small">样本城市与缺失</div>
              <p class="def-val">
                <template v-if="activeStructDim">
                  样本 {{ fmtInt(activeStructDim.sample_cities) }} 城 · 缺失 {{ fmtInt(activeStructDim.missing_cities) }} 城（缺失占比 {{ fmtPctDirect(activeStructDim.missing_share_of_cities_pct, 2) }}）
                </template>
                <template v-else-if="activeOverviewDim">
                  覆盖 {{ fmtInt(activeOverviewDim.coverage_cities) }} 城 · 缺失 {{ fmtInt(activeOverviewDim.missing_cities) }} 城
                </template>
                <template v-else>—</template>
              </p>
            </div>
            <div class="def-item">
              <div class="def-label muted small">年份分布与年份说明</div>
              <div v-if="activeStructDim && Object.keys(activeStructDim.year_distribution || {}).length" class="yr-chips">
                <span
                  v-for="(cnt, yr) in activeStructDim.year_distribution"
                  :key="yr"
                  class="chip info"
                >{{ yr }} 年：{{ fmtInt(cnt) }} 城</span>
              </div>
              <p v-else class="def-val">—</p>
              <p v-if="activeOverviewDim?.year_note" class="tiny muted cut-extra">{{ activeOverviewDim.year_note }}</p>
            </div>
          </div>

          <div v-if="activeOverviewDim?.groups?.length" class="ov-groups">
            <span class="small muted og-label">属性底表分组分布（点击可筛选下方底表）：</span>
            <button
              v-for="g in activeOverviewDim.groups"
              :key="g.group"
              type="button"
              class="group-chip no-print"
              :class="{ on: selectedGroupFilter === g.group }"
              @click="toggleGroupChip(g.group)"
            >{{ g.group }}：{{ fmtInt(g.cities) }} 城</button>
          </div>

          <div v-if="structure" class="weight-note note">
            <p v-if="structure.weighting_note">权重口径：{{ structure.weighting_note }}</p>
            <p v-if="structure.denominator_rule">分母规则：{{ structure.denominator_rule }}</p>
          </div>
        </div>
      </section>

      <!-- Structure charts & tables -->
      <template v-if="activeStructDim">
        <figure v-if="heatmapChart" class="panel cp-fig">
          <figcaption class="fig-cap">{{ heatmapChart.title }}</figcaption>
          <ReportChartSvg :chart="heatmapChart" />
          <p class="tiny muted fig-note">注：{{ heatmapChart.note }}</p>
        </figure>

        <figure v-if="top5BarChart" class="panel cp-fig">
          <figcaption class="fig-cap">{{ top5BarChart.title }}</figcaption>
          <ReportChartSvg :chart="top5BarChart" />
          <p class="tiny muted fig-note">{{ top5BarChart.note }}</p>
        </figure>

        <!-- Industry special: resource comparison -->
        <section v-if="selectedDim === 'industry'" class="panel resource-panel">
          <div class="panel-head">
            <span class="panel-title">资源型城市属性专项对照（2013 名单口径，独立于产业结构分组）</span>
          </div>
          <div class="panel-body">
            <template v-if="resourceView">
              <figure v-if="resourceView.chart" class="res-fig">
                <figcaption class="fig-cap">{{ resourceView.chart.title }}</figcaption>
                <ReportChartSvg :chart="resourceView.chart" />
              </figure>
              <div class="res-cards">
                <div v-for="g in resourceView.groups" :key="g.key" class="res-card">
                  <div class="rc-head">
                    <strong>{{ g.label }}</strong>
                    <span class="chip" :class="g.key === 'res' ? 'warn' : 'info'">{{ g.cities }} 城</span>
                  </div>
                  <div class="rc-sub muted tiny">头部一级领域（组内合并占比）</div>
                  <ul class="rc-list">
                    <li v-for="(it, i) in g.topL1" :key="'t1' + i">{{ it.name }} <span class="num">{{ it.share }}</span></li>
                  </ul>
                  <div class="rc-sub muted tiny">重点二级事项（组内占比）</div>
                  <ul class="rc-list focus">
                    <li v-for="(it, i) in g.focus" :key="'f2' + i">
                      {{ it.name }} <span class="num">{{ it.share }}</span>
                      <span v-if="it.count" class="muted tiny">（{{ it.count }}）</span>
                    </li>
                  </ul>
                </div>
              </div>
            </template>
            <p v-else class="muted small">暂未返回资源型对照汇总数据；产业结构分组数据见上方图表与下方对照表。</p>

            <div v-if="groupRowsView.length" class="dim-group-cards">
              <div v-for="g in groupRowsView" :key="'gc' + g.key" class="dg-card">
                <strong>{{ g.group }}</strong>
                <span class="tiny muted">城市 {{ g.citiesText }} 个 · 有效留言 {{ g.denomText }} 条</span>
                <span class="tiny muted">首位领域：{{ g.leadText }}</span>
              </div>
            </div>
          </div>
        </section>

        <!-- Group comparison table -->
        <section class="panel cp-table-panel">
          <div class="panel-head">
            <span class="panel-title">{{ activeDimLabel }} · 分组诉求结构对照表</span>
            <span class="panel-sub">组数 {{ groupRowsView.length }} 组</span>
          </div>
          <div class="panel-body">
            <div class="table-wrap">
              <table class="table group-compare-table">
                <thead>
                  <tr>
                    <th>分组</th>
                    <th class="r">城市数</th>
                    <th class="r">有效分类留言分母</th>
                    <th class="r">该组留言占同期比</th>
                    <th>头部 3 个一级领域占比</th>
                    <th>高频二级事项前3</th>
                  </tr>
                </thead>
                <tbody>
                  <tr v-for="g in groupRowsView" :key="g.key">
                    <td><strong>{{ g.group }}</strong></td>
                    <td class="r num">{{ g.citiesText }}</td>
                    <td class="r num">{{ g.denomText }}</td>
                    <td class="r num">{{ g.shareText }}</td>
                    <td>
                      <div v-for="(t, i) in g.top3" :key="i" class="cell-line">{{ t.name }} <span class="num muted">{{ t.val }}</span></div>
                      <span v-if="!g.top3.length" class="muted">—</span>
                    </td>
                    <td>
                      <div v-for="(t, i) in g.topL2" :key="i" class="cell-line">{{ t.name }} <span class="num muted">{{ t.val }}</span></div>
                      <span v-if="!g.topL2.length" class="muted">—</span>
                    </td>
                  </tr>
                  <tr v-if="!groupRowsView.length">
                    <td colspan="6" class="muted center-td">暂无分组结构数据</td>
                  </tr>
                </tbody>
              </table>
            </div>
            <p class="tiny muted tbl-note">注：组内留言合并占比分母为组内有效分类留言；城市数与分母均直接取自服务端结构统计接口。</p>
          </div>
        </section>
      </template>
    </section>

    <!-- City master table -->
    <section ref="cityTableRef" id="city-master-table" class="panel city-master-panel">
      <div class="panel-head city-panel-head">
        <span class="panel-title">城市六维属性底表</span>
        <span class="panel-sub">
          显示 {{ filteredCities.length }} / {{ cities.length }} 个已加载城市
          <template v-if="citiesTotalUnfiltered !== null">（底表目标城市 {{ overview?.total_cities ?? citiesTotalUnfiltered }} 个）</template>
        </span>
      </div>
      <div class="panel-body">
        <div class="cp-filters no-print">
          <div class="field">
            <label for="cp-q">城市名称搜索</label>
            <input
              id="cp-q"
              v-model="keyword"
              class="input city-q-input"
              aria-label="城市名称搜索"
              placeholder="输入城市名称，如 青岛"
              @keyup.enter="applyKeywordNow"
            />
          </div>
          <div class="field">
            <label for="cp-region">区域</label>
            <select id="cp-region" v-model="regionFilter" class="select region-select" aria-label="区域筛选">
              <option value="">全部区域</option>
              <option value="东部">东部</option>
              <option value="中部">中部</option>
              <option value="西部">西部</option>
              <option value="东北">东北</option>
            </select>
          </div>
          <div class="field">
            <label for="cp-dim">分组维度</label>
            <select id="cp-dim" v-model="selectedDim" class="select dim-select" aria-label="分组维度筛选">
              <option v-for="d in dimensionOptions" :key="d.key" :value="d.key">{{ d.label }}</option>
            </select>
          </div>
          <div class="field">
            <label for="cp-group">所属分组</label>
            <select id="cp-group" v-model="selectedGroupFilter" class="select group-select" aria-label="分组筛选">
              <option value="">全部组（不限）</option>
              <option v-for="g in groupFilterOptions" :key="g" :value="g">{{ g }}</option>
            </select>
          </div>
          <label class="chk-label small">
            <input v-model="onlyCovered" type="checkbox" /> 仅显示所选维度有数据城市
          </label>
          <div class="filter-btns">
            <button type="button" class="btn small" @click="resetFilters">重置筛选</button>
            <button type="button" class="btn small ghost" :disabled="citiesLoading" @click="loadCities">刷新底表</button>
          </div>
        </div>

        <p class="tiny muted cur-filter-line">
          当前分组维度：<strong>{{ activeDimLabel }}</strong>
          <template v-if="selectedGroupFilter"> · 已选分组：<strong>{{ selectedGroupFilter }}</strong></template>
          <template v-if="regionFilter"> · 区域：<strong>{{ regionFilter }}</strong></template>
        </p>

        <div v-if="citiesError" class="note bad cp-err" role="alert">
          <span>{{ citiesError }}</span>
          <button type="button" class="btn small" @click="loadCities">重试</button>
        </div>
        <div v-else-if="citiesLoading && !cities.length" class="cp-loading">
          <span class="spinner"></span><span>正在加载城市属性底表…</span>
        </div>
        <template v-else>
          <div class="table-wrap city-table-wrap">
            <table class="table city-table">
              <thead>
                <tr>
                  <th class="col-city">城市</th>
                  <th>省份</th>
                  <th :class="{ 'dim-hl': selectedDim === 'region' }">区域</th>
                  <th :class="{ 'dim-hl': selectedDim === 'city_size' }">城市规模组</th>
                  <th :class="{ 'dim-hl': selectedDim === 'economic' }">人均GDP</th>
                  <th :class="{ 'dim-hl': selectedDim === 'income' }">城镇收入</th>
                  <th :class="{ 'dim-hl': selectedDim === 'industry' }">产业结构</th>
                  <th :class="{ 'dim-hl': selectedDim === 'population' }">人口结构</th>
                  <th>数据完整度</th>
                </tr>
              </thead>
              <tbody>
                <tr v-for="r in filteredCities" :key="r.reporting_city_id">
                  <td class="col-city">
                    <router-link :to="`/report/${r.reporting_city_id}/2025-ALL`" class="city-link" title="查看该城市年度简报">{{ r.city_name || '—' }}</router-link>
                  </td>
                  <td>{{ r.province || '—' }}</td>
                  <td :class="{ 'dim-hl': selectedDim === 'region' }">{{ r.region_official || '—' }}</td>
                  <td :class="{ 'dim-hl': selectedDim === 'city_size' }">
                    <div>{{ r.city_size_group_4 || '—（缺失）' }}</div>
                    <div class="tiny muted cell-sub">
                      人口口径 {{ r.city_size_pop_wan !== null && r.city_size_pop_wan !== undefined ? fmtInt(r.city_size_pop_wan) + ' 万人' : '—' }}
                    </div>
                  </td>
                  <td :class="{ 'dim-hl': selectedDim === 'economic' }">
                    <div class="num">{{ r.gdp_per_capita_yuan !== null && r.gdp_per_capita_yuan !== undefined ? fmtInt(r.gdp_per_capita_yuan) + ' 元' : '—' }}</div>
                    <div class="tiny muted cell-sub row-badges">
                      <span>{{ r.gdp_per_capita_year !== null && r.gdp_per_capita_year !== undefined ? r.gdp_per_capita_year + ' 年' : '—' }}</span>
                      <span v-if="basisText(r.gdp_per_capita_basis)" class="chip basis-chip" :class="basisCls(r.gdp_per_capita_basis)">
                        {{ basisText(r.gdp_per_capita_basis) }}
                      </span>
                    </div>
                    <div v-if="r.economic_group" class="tiny muted cell-sub">分组：{{ r.economic_group }}</div>
                  </td>
                  <td :class="{ 'dim-hl': selectedDim === 'income' }">
                    <div>{{ fmtYuan(r.urban_income_yuan) }}</div>
                    <div class="tiny muted cell-sub">{{ r.urban_income_year !== null && r.urban_income_year !== undefined ? r.urban_income_year + ' 年' : '—' }}</div>
                    <div v-if="r.income_group" class="tiny muted cell-sub">分组：{{ r.income_group }}</div>
                  </td>
                  <td :class="{ 'dim-hl': selectedDim === 'industry' }">
                    <div class="row-badges">
                      <span>{{ r.industry_structure_group || '—' }}</span>
                      <span v-if="isResourceCity(r)" class="chip warn resource-chip" :title="r.resource_city_type_2013 || '2013 资源型城市名单'">资源型</span>
                    </div>
                    <div class="tiny muted cell-sub">
                      二产 {{ fmtPctDirect(r.second_industry_share, 1) }} / 三产 {{ fmtPctDirect(r.third_industry_share, 1) }}
                    </div>
                  </td>
                  <td :class="{ 'dim-hl': selectedDim === 'population' }">
                    <div>{{ r.population_structure_group || '—' }}</div>
                    <div v-if="r.population_m_pct !== null && r.population_m_pct !== undefined" class="tiny muted cell-sub num">
                      M：{{ fmtM(r.population_m_pct) }}<template v-if="r.pop_struct_year !== null && r.pop_struct_year !== undefined"> · {{ r.pop_struct_year }} 年</template>
                    </div>
                    <div v-else-if="r.pop_struct_year !== null && r.pop_struct_year !== undefined" class="tiny muted cell-sub">配对年份 {{ r.pop_struct_year }}</div>
                  </td>
                  <td>
                    <div class="num"><strong>{{ completeCount(r) }}</strong>/6</div>
                    <div v-if="missingLabels(r)" class="tiny muted cell-sub">缺失：{{ missingLabels(r) }}</div>
                  </td>
                </tr>
                <tr v-if="!filteredCities.length">
                  <td colspan="9" class="muted center-td">没有符合当前筛选条件的城市</td>
                </tr>
              </tbody>
            </table>
          </div>
          <p class="tiny muted tbl-note">
            注：「—」表示该维度官方底表缺失或未分组，不做补零或推算填补；人均GDP「同期计算」为按同年地区生产总值与常住人口计算值，其余「官方公布」为公报直接公布值；人口结构 M 直接按底表百分比展示（含负值表示人口净流出方向），配对年份为该比值使用的人口数据年份。
          </p>
        </template>
      </div>
    </section>
  </div>
</template>

<style scoped>
.cp-root { width: 100%; max-width: 1440px; margin: 0 auto; }
.cp-head { margin-bottom: 14px; }
.cp-head h1 { font-size: 24px; color: var(--c-primary); }
.cp-sub { margin-top: 6px; font-size: 13.5px; line-height: 1.7; max-width: 1180px; }

.cp-summary { margin-bottom: 16px; }
.summary-top {
  display: flex; flex-wrap: wrap; align-items: center; gap: 14px 32px;
  padding: 14px 20px; margin-bottom: 12px;
}
.st-item { display: flex; flex-direction: column; gap: 2px; }
.st-label { font-size: 12px; }
.st-num { font-size: 26px; color: var(--c-primary); line-height: 1.2; }
.st-text { font-size: 14px; font-weight: 600; }
.st-hint { flex: 1 1 260px; text-align: right; }

.dim-cards {
  display: grid; grid-template-columns: repeat(6, minmax(0, 1fr)); gap: 10px;
}
.dim-card {
  text-align: left; padding: 13px 14px 12px; cursor: pointer; font: inherit; color: var(--c-ink);
  border: 1px solid var(--c-line); border-top: 3px solid transparent; transition: border-color .12s ease, box-shadow .12s ease;
  min-width: 0; display: flex; flex-direction: column; gap: 6px;
}
.dim-card:hover { border-color: #b7c8d8; box-shadow: var(--shadow-2); }
.dim-card.active { border-color: var(--c-brand); border-top-color: var(--c-primary); background: #f4f8fc; box-shadow: 0 0 0 1px rgba(42,85,112,.15); }
.dc-top { display: flex; align-items: baseline; gap: 7px; min-width: 0; }
.dc-idx { font-size: 11px; color: var(--c-faint); font-weight: 600; }
.dc-label { font-size: 14px; font-weight: 600; color: var(--c-ink); overflow-wrap: anywhere; }
.dim-card.active .dc-label { color: var(--c-primary); }
.dc-num { font-size: 19px; font-weight: 700; color: var(--c-primary); }
.cov-track { height: 5px; background: #edf1f5; border-radius: 4px; overflow: hidden; }
.cov-fill { height: 100%; background: #4a90d9; border-radius: 4px; }
.dc-meta { line-height: 1.5; }
.cp-src-note { margin-top: 8px; line-height: 1.6; }
.proxy-notes { margin: 6px 0 0; padding-left: 18px; line-height: 1.65; }

.dim-pills { display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 12px; }
.dim-pill {
  border: 1px solid var(--c-line-strong); background: var(--c-surface); color: var(--c-ink);
  border-radius: 999px; padding: 6px 16px; font: inherit; font-size: 13px; font-weight: 500; cursor: pointer;
}
.dim-pill:hover { border-color: var(--c-brand); color: var(--c-primary); }
.dim-pill.active { background: var(--c-primary); border-color: var(--c-primary); color: #fff; }

.dim-detail-card { margin-bottom: 14px; border-top: 3px solid var(--c-primary); scroll-margin-top: 72px; }
.def-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 14px 26px; }
.def-item { min-width: 0; }
.def-label { font-weight: 600; margin-bottom: 4px; color: var(--c-primary); }
.def-val { font-size: 13.5px; line-height: 1.75; color: var(--c-ink); overflow-wrap: anywhere; }
.cut-extra { margin-top: 4px; line-height: 1.6; overflow-wrap: anywhere; }
.yr-chips { display: flex; flex-wrap: wrap; gap: 6px; }
.ov-groups { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; margin-top: 16px; padding-top: 14px; border-top: 1px dashed var(--c-line); }
.og-label { font-size: 12px; }
.group-chip {
  border: 1px solid #d6e2ec; background: #f6f9fc; color: #2a4d68; border-radius: 999px;
  padding: 3px 11px; font: inherit; font-size: 12px; cursor: pointer;
}
.group-chip:hover { border-color: var(--c-brand); }
.group-chip.on { background: var(--c-primary); border-color: var(--c-primary); color: #fff; }
.weight-note { margin-top: 14px; display: grid; gap: 4px; line-height: 1.65; }

.cp-fig { margin: 0 0 14px; padding: 16px 20px 14px; max-width: 100%; break-inside: avoid; }
.fig-cap { font-weight: 600; font-size: 15px; color: var(--c-ink); margin-bottom: 10px; }
.fig-note { margin-top: 8px; line-height: 1.65; }

.resource-panel { margin-bottom: 14px; }
.res-fig { margin: 0 0 16px; }
.res-cards { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 14px; }
.res-card { border: 1px solid var(--c-line); border-radius: 10px; padding: 14px 16px; background: var(--c-surface-soft); min-width: 0; }
.rc-head { display: flex; justify-content: space-between; align-items: center; gap: 10px; flex-wrap: wrap; margin-bottom: 8px; font-size: 14.5px; }
.rc-sub { margin-top: 8px; margin-bottom: 4px; }
.rc-list { margin: 0; padding-left: 18px; font-size: 12.5px; line-height: 1.7; }
.rc-list.focus { color: #33475b; }

.cp-table-panel { margin-bottom: 16px; }
.table-wrap { width: 100%; max-width: 100%; overflow-x: auto; }
.group-compare-table { min-width: 900px; }
.city-table { min-width: 1260px; }
.group-compare-table th, .city-table th { white-space: nowrap; }
.cell-line { line-height: 1.65; font-size: 12.5px; }
.cell-sub { margin-top: 2px; line-height: 1.5; }
.center-td { text-align: center; padding: 24px 10px !important; }
.tbl-note { margin-top: 10px; line-height: 1.65; }

.city-master-panel { margin-bottom: 12px; scroll-margin-top: 72px; }
.city-panel-head { flex-wrap: wrap; }
.cp-filters {
  display: flex; flex-wrap: wrap; align-items: flex-end; gap: 12px;
  padding-bottom: 12px; border-bottom: 1px dashed var(--c-line);
}
.cp-filters .input, .cp-filters .select { width: auto; min-width: 150px; }
.cp-filters .city-q-input { min-width: 200px; }
.chk-label { display: inline-flex; align-items: center; gap: 6px; height: 34px; color: var(--c-ink); cursor: pointer; white-space: nowrap; }
.filter-btns { display: flex; gap: 8px; align-items: center; }
.cur-filter-line { margin: 10px 0; }

.dim-hl { background: #eef5fc !important; }
.city-table tbody tr:hover td.dim-hl { background: #e3effa !important; }
thead th.dim-hl { color: var(--c-primary); font-weight: 600; border-bottom: 2px solid var(--c-brand); }
.city-link { font-weight: 600; color: var(--c-brand); white-space: nowrap; }
.city-link:hover { text-decoration: underline; }
.basis-chip { font-size: 10px; padding: 0 6px; }
.resource-chip { font-size: 10.5px; padding: 0 8px; }
.row-badges { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; }

.cp-loading { display: flex; align-items: center; justify-content: center; gap: 10px; padding: 34px 20px; color: var(--c-muted); font-size: 13px; }
.cp-err { display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap; gap: 12px; margin-bottom: 12px; padding: 14px 18px; font-size: 13px; }

@media (max-width: 1240px) {
  .dim-cards { grid-template-columns: repeat(3, minmax(0, 1fr)); }
  .st-hint { text-align: left; }
}
@media (max-width: 820px) {
  .dim-cards { grid-template-columns: repeat(2, minmax(0, 1fr)); }
  .def-grid, .res-cards { grid-template-columns: minmax(0, 1fr); }
  .cp-filters .field { flex: 1 1 180px; }
  .cp-filters .input, .cp-filters .select { width: 100%; min-width: 0; }
}
@media print {
  .no-print { display: none; }
  .dim-card { break-inside: avoid; }
  .dim-hl { background: #f3f7fb !important; print-color-adjust: exact; }
}
</style>
