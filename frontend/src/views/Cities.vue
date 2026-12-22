<script setup lang="ts">
import { computed, onMounted, reactive, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { api } from '../api'
import AsyncBlock from '../components/AsyncBlock.vue'
import { ensureMeta, fmtInt, fmtPct, levelLabel, meta, quarterLabel } from '../state/meta'
import type { CityRow, ReportIndexRow } from '../types'

/* ------------------------------------------------------------------ *
 * 城市季度索引（/api/v1/reports/index）
 * 该端点是 cityQuarters 的批量等价物，返回全部「城市 × 季度」可生成简报
 * 组合及其就绪等级；单页上限 1000，按 pagination.total 分页拉全。
 * ------------------------------------------------------------------ */

const INDEX_PAGE = 1000
let indexCache: ReportIndexRow[] | null = null
let indexPromise: Promise<ReportIndexRow[]> | null = null

async function fetchReportIndex(onPage: (done: number, total: number) => void): Promise<ReportIndexRow[]> {
  const first = await api.reportIndex(INDEX_PAGE, 0)
  const total = first.pagination?.total ?? first.data.length
  const rows: ReportIndexRow[] = [...first.data]
  const offsets: number[] = []
  for (let o = INDEX_PAGE; o < total; o += INDEX_PAGE) offsets.push(o)
  onPage(1, offsets.length + 1)
  let done = 1
  const rest = await Promise.all(
    offsets.map((offset) =>
      api.reportIndex(INDEX_PAGE, offset).then((r) => {
        done += 1
        onPage(done, offsets.length + 1)
        return r.data
      })
    )
  )
  for (const chunk of rest) rows.push(...chunk)
  return rows
}

function loadReportIndex(
  onPage: (done: number, total: number) => void,
  force = false
): Promise<ReportIndexRow[]> {
  if (force) {
    indexCache = null
    indexPromise = null
  }
  if (indexCache) return Promise.resolve(indexCache)
  if (!indexPromise) {
    indexPromise = fetchReportIndex(onPage)
      .then((rows) => {
        indexCache = rows
        return rows
      })
      .catch((e) => {
        indexPromise = null
        throw e
      })
  }
  return indexPromise
}

/* ------------------------------------------------------------------ */

const router = useRouter()
const route = useRoute()

const state = reactive({
  province: String(route.query.province ?? ''),
  region: String(route.query.region ?? ''),
  text: String(route.query.text ?? ''),
  quarter: /^\d{4}-(?:Q[1-4]|ALL)$/.test(String(route.query.q ?? '')) ? String(route.query.q) : '',
  level: '',
  onlyWithPeriod: false,
  sort: 'messages' as 'messages' | 'period' | 'coverage' | 'quarters' | 'latest' | 'name',
  page: 1,
  pageSize: 25,
})

const cities = ref<CityRow[]>([])
const citiesTotal = ref<number | null>(null)
const regionOptions = computed(() => {
  const order = ['东部', '中部', '西部', '东北']
  const present = new Set(cities.value.map((c) => c.reporting_macro_region || c.reporting_region).filter(Boolean))
  return order.filter((r) => present.has(r)).concat([...present].filter((r) => !order.includes(r)).sort())
})
const indexRows = ref<ReportIndexRow[]>([])
const provinceAdcodes = ref<Record<string, string>>({})
const expanded = reactive<Record<string, boolean>>({})

const loading = ref(true)
const indexLoading = ref(true)
const indexProgress = ref('')
const error = ref('')
const indexError = ref('')

onMounted(async () => {
  try {
    await ensureMeta()
    const [cityRes, provMeta] = await Promise.all([
      api.cities(1000),
      fetch('/map/provinces_meta.json').then((r) => r.json()).catch(() => ({})),
    ])
    cities.value = cityRes.data ?? []
    citiesTotal.value = cityRes.pagination?.total ?? null
    const byName: Record<string, string> = {}
    for (const [adcode, name] of Object.entries(provMeta as Record<string, string>)) byName[name] = adcode
    provinceAdcodes.value = byName
  } catch (e) {
    error.value = (e as Error).message || '加载失败'
  } finally {
    loading.value = false
  }
  try {
    indexLoading.value = true
    indexRows.value = await loadReportIndex((done, total) => {
      indexProgress.value = `正在加载城市季度索引（${done}/${total}）…`
    })
    indexError.value = ''
  } catch (e) {
    indexError.value = (e as Error).message || '城市季度索引加载失败'
  } finally {
    indexLoading.value = false
    indexProgress.value = ''
  }
})

async function retryIndex() {
  try {
    indexLoading.value = true
    indexRows.value = await loadReportIndex((done, total) => {
      indexProgress.value = `正在加载城市季度索引（${done}/${total}）…`
    }, true)
    indexError.value = ''
  } catch (e) {
    indexError.value = (e as Error).message || '城市季度索引加载失败'
  } finally {
    indexLoading.value = false
    indexProgress.value = ''
  }
}

/* ---- 索引派生 ---- */

const byCity = computed(() => {
  const m = new Map<string, ReportIndexRow[]>()
  for (const r of indexRows.value) {
    const arr = m.get(r.reporting_city_id)
    if (arr) arr.push(r)
    else m.set(r.reporting_city_id, [r])
  }
  for (const arr of m.values()) arr.sort((a, b) => b.quarter.localeCompare(a.quarter))
  return m
})

interface QuarterStat {
  cities: number
  complete: number
  descriptive: number
  insufficient: number
  messages: number
}

const quarterStats = computed(() => {
  const m = new Map<string, QuarterStat>()
  for (const r of indexRows.value) {
    let s = m.get(r.quarter)
    if (!s) {
      s = { cities: 0, complete: 0, descriptive: 0, insufficient: 0, messages: 0 }
      m.set(r.quarter, s)
    }
    s.cities += 1
    s.messages += r.messages ?? 0
    if (r.level === 'COMPLETE') s.complete += 1
    else if (r.level === 'DESCRIPTIVE_ONLY') s.descriptive += 1
    else s.insufficient += 1
  }
  return m
})

const quarterGroups = computed(() => {
  const groups = new Map<string, { value: string; label: string }[]>()
  for (const q of [...quarterStats.value.keys()].sort((a, b) => b.localeCompare(a))) {
    const s = quarterStats.value.get(q)!
    const year = q.slice(0, 4)
    const arr = groups.get(year) ?? []
    arr.push({ value: q, label: `${quarterLabel(q)} · ${s.cities} 城（结构完整 ${s.complete}）` })
    groups.set(year, arr)
  }
  return [...groups.entries()].sort((a, b) => b[0].localeCompare(a[0])).map(([year, options]) => ({ year, options }))
})

/** 数据更完整的季度：按「结构完整」城市数排序的前三个季度。 */
const recommendedQuarters = computed(() =>
  [...quarterStats.value.entries()]
    .sort((a, b) => b[1].complete - a[1].complete || b[1].cities - a[1].cities)
    .slice(0, 3)
    .map(([q, s]) => ({ quarter: q, ...s }))
)

const calendarLatestQuarter = computed(() => {
  const all = meta.quarters.length ? meta.quarters : [...quarterStats.value.keys()]
  return all.length ? [...all].sort((a, b) => b.localeCompare(a))[0] : ''
})

const calendarLatestStat = computed(() => quarterStats.value.get(calendarLatestQuarter.value) ?? null)

const indexCityCount = computed(() => byCity.value.size)

/* ---- 行模型 ---- */

interface WorkbenchRow {
  city: CityRow
  quarterList: ReportIndexRow[]
  latest: ReportIndexRow | null
  selected: ReportIndexRow | null
  topicPct: number
  datePct: number
  replyPct: number
}

const isAnnual = computed(() => state.quarter.endsWith('-ALL'))
watch(isAnnual, () => { state.level = '' })

function selectedPeriod(list: ReportIndexRow[]) {
  if (!isAnnual.value) return list.find(r=>r.quarter===state.quarter) ?? null
  const a = list.filter(r=>r.quarter.slice(0,4)===state.quarter.slice(0,4))
  if (!a.length) return null
  const total = a.reduce((n,r)=>n+r.messages,0)
  const topics = a.reduce((n,r)=>n+r.topic_ok_rows,0)
  return {...a[0], quarter:state.quarter, messages:total, topic_ok_rows:topics,
    topic_coverage:total ? topics/total : 0, level:'ANNUAL', has_previous_quarter:false, previous_quarter:null}
}
const rows = computed<WorkbenchRow[]>(() =>
  cities.value.map((city) => {
    const list = byCity.value.get(city.reporting_city_id) ?? []
    const selected = state.quarter ? selectedPeriod(list) : null
    const denom = Math.max(1, city.messages)
    return {
      city,
      quarterList: list,
      latest: list.length ? list[0] : null,
      selected,
      topicPct: (city.topic_ok_rows / denom) * 100,
      datePct: (city.valid_post_date_rows / denom) * 100,
      replyPct: (city.valid_reply_interval_rows / denom) * 100,
    }
  })
)

const filtered = computed(() => {
  let list = rows.value
  if (state.province) list = list.filter((r) => r.city.reporting_province === state.province)
  if (state.region) list = list.filter((r) => (r.city.reporting_macro_region || r.city.reporting_region) === state.region)
  const t = state.text.trim()
  if (t) {
    list = list.filter(
      (r) =>
        r.city.reporting_city_name.includes(t) ||
        r.city.reporting_city_id.includes(t) ||
        r.city.reporting_province.includes(t) ||
        (r.city.reporting_macro_region || r.city.reporting_region).includes(t)
    )
  }
  if (state.level) {
    list = list.filter((r) => periodLevelOf(r) === state.level)
  }
  if (state.quarter && state.onlyWithPeriod) list = list.filter((r) => !!r.selected)
  const copy = [...list]
  const periodOf = (r: WorkbenchRow) => (state.quarter ? r.selected : r.latest)
  if (state.sort === 'messages') copy.sort((a, b) => b.city.messages - a.city.messages)
  else if (state.sort === 'period') copy.sort((a, b) => (periodOf(b)?.messages ?? -1) - (periodOf(a)?.messages ?? -1))
  else if (state.sort === 'coverage') copy.sort((a, b) => b.topicPct - a.topicPct)
  else if (state.sort === 'quarters') copy.sort((a, b) => b.quarterList.length - a.quarterList.length)
  else if (state.sort === 'latest')
    copy.sort((a, b) => (b.latest?.quarter ?? '').localeCompare(a.latest?.quarter ?? '') || b.city.messages - a.city.messages)
  else copy.sort((a, b) => a.city.reporting_city_name.localeCompare(b.city.reporting_city_name, 'zh-CN'))
  return copy
})

/** 所选周期（未指定时取该城市最新可用季度）的就绪等级。 */
function periodLevelOf(r: WorkbenchRow): string {
  const p = state.quarter ? r.selected : r.latest
  if (!p) return 'NONE'
  return p.level
}

const totalPages = computed(() => Math.max(1, Math.ceil(filtered.value.length / state.pageSize)))
const paged = computed(() => {
  const start = (state.page - 1) * state.pageSize
  return filtered.value.slice(start, start + state.pageSize)
})
const rangeText = computed(() => {
  if (!filtered.value.length) return '0'
  const start = (state.page - 1) * state.pageSize + 1
  const end = Math.min(filtered.value.length, state.page * state.pageSize)
  return `${start}–${end}`
})

watch(
  () => [state.province, state.region, state.text, state.quarter, state.level, state.onlyWithPeriod, state.sort, state.pageSize],
  () => {
    state.page = 1
  }
)
watch(totalPages, (n) => {
  if (state.page > n) state.page = n
})

/* ---- 汇总 ---- */

const summary = computed(() => ({
  cities: filtered.value.length,
  messages: filtered.value.reduce((s, r) => s + r.city.messages, 0),
  withPeriod: filtered.value.filter((r) => (state.quarter ? !!r.selected : !!r.latest)).length,
  complete: filtered.value.filter((r) => periodLevelOf(r) === 'COMPLETE').length,
  descriptive: filtered.value.filter((r) => periodLevelOf(r) === 'DESCRIPTIVE_ONLY').length,
  insufficient: filtered.value.filter((r) => periodLevelOf(r) === 'INSUFFICIENT_SAMPLE').length,
  none: filtered.value.filter((r) => periodLevelOf(r) === 'NONE').length,
}))

const selectedStat = computed(() => (state.quarter ? quarterStats.value.get(state.quarter) ?? null : null))

/* ---- 操作 ---- */

function openBrief(r: WorkbenchRow, quarter?: string) {
  const q = quarter ?? (state.quarter && r.selected ? state.quarter : r.latest?.quarter ?? 'latest')
  router.push(`/report/${r.city.reporting_city_id}/${q}`)
}

function locate(r: WorkbenchRow) {
  const province = r.city.reporting_province
  const adcode = provinceAdcodes.value[province]
  if (!adcode) return
  const query: Record<string, string> = { prov: adcode }
  if (state.quarter) query.q = state.quarter
  router.push({ path: '/', query })
}

function toggle(id: string) {
  expanded[id] = !expanded[id]
}

function meterClass(p: number): string {
  if (p >= 95) return 'ok'
  if (p >= 80) return 'warn'
  return 'bad'
}

function quartersByYear(list: ReportIndexRow[]): { year: string; items: ReportIndexRow[] }[] {
  const groups = new Map<string, ReportIndexRow[]>()
  for (const r of list) {
    const y = r.quarter.slice(0, 4)
    const arr = groups.get(y) ?? []
    arr.push(r)
    groups.set(y, arr)
  }
  return [...groups.entries()].sort((a, b) => b[0].localeCompare(a[0])).map(([year, items]) => ({ year, items }))
}

function shortQuarter(q: string): string {
  const m = /^(\d{4})-Q([1-4])$/.exec(q)
  return m ? `${m[1]}Q${m[2]}` : q
}

const truncated = computed(() => citiesTotal.value !== null && cities.value.length < citiesTotal.value)
const colSpan = computed(() => (state.quarter ? 9 : 8))
</script>

<template>
  <div class="cities-page">
    <header class="page-head">
      <h1>城市分析</h1>
      <p class="muted small">
        以城市和季度为单位查看各地诉求统计、可生成简报的季度与数据完整性；共 {{ fmtInt(cities.length) }} 个报告城市，未知地域记录单列，不并入城市。
      </p>
    </header>

    <!-- 数据周期 -->
    <section class="panel period-bar">
      <div class="period-main">
        <div class="field grow">
          <label for="period-select">数据周期</label>
          <select id="period-select" class="select" v-model="state.quarter" aria-label="数据周期">
            <option value="">各城市最新可用季度（默认）</option>
            <optgroup v-for="g in quarterGroups" :key="g.year" :label="`${g.year} 年`">
              <option :value="g.year+'-ALL'">{{ g.year }} 年 · 全年</option>
              <option v-for="o in g.options"  :key="o.value" :value="o.value">{{ o.label }}</option>
            </optgroup>
          </select>
        </div>
        <div class="period-quick">
          <span class="tiny muted">数据更完整的季度：</span>
          <button
            v-for="r in recommendedQuarters"
            :key="r.quarter"
            class="q-pick"
            :class="{ on: state.quarter === r.quarter }"
            @click="state.quarter = state.quarter === r.quarter ? '' : r.quarter"
          >
            {{ shortQuarter(r.quarter) }}
            <span class="tiny">结构完整 {{ r.complete }} 城</span>
          </button>
        </div>
      </div>

      <p v-if="state.quarter && selectedStat" class="period-note small">
        已选 {{ quarterLabel(state.quarter) }}：{{ selectedStat.cities }} 个城市可生成简报
        （结构完整 {{ selectedStat.complete }} · 描述性报告 {{ selectedStat.descriptive }} · 样本不足
        {{ selectedStat.insufficient }}），合计 {{ fmtInt(selectedStat.messages) }} 条记录。
        其余城市在本期无可用数据，仍保留在列表中并标注。
      </p>
      <p v-else-if="!state.quarter" class="period-note small">
        未指定周期时，每行显示该城市<b>自身</b>的最新可用季度，而不是最近一个日历季度。
        <template v-if="calendarLatestQuarter">
          最近日历季度（{{ quarterLabel(calendarLatestQuarter) }}）仅
          {{ calendarLatestStat?.cities ?? 0 }} 个城市有可生成简报的数据。
        </template>
      </p>
      <p v-if="indexError" class="note bad small">
        城市季度索引加载失败：{{ indexError }}
        <button class="btn small" style="margin-left: 8px" @click="retryIndex">重试</button>
      </p>
    </section>

    <!-- 筛选 -->
    <section class="panel filters">
      <div class="field">
        <label>省份</label>
        <select class="select" v-model="state.province" aria-label="省份">
          <option value="">全部省份</option>
          <option v-for="p in meta.provinces" :key="p" :value="p">{{ p }}</option>
        </select>
      </div>
      <div class="field">
        <label>区域</label>
        <select class="select" v-model="state.region" aria-label="区域">
          <option value="">全部区域</option>
          <option v-for="r in regionOptions" :key="r" :value="r">{{ r }}</option>
        </select>
      </div>
      <div class="field">
        <label>数据就绪等级</label>
        <select class="select" v-model="state.level" aria-label="数据就绪等级">
          <option value="">全部等级</option>
          <option v-if="isAnnual" value="ANNUAL">年度有数据</option>
          <option v-if="!isAnnual" value="COMPLETE">结构完整</option>
          <option v-if="!isAnnual" value="DESCRIPTIVE_ONLY">描述性报告</option>
          <option v-if="!isAnnual" value="INSUFFICIENT_SAMPLE">样本不足</option>
          <option value="NONE">{{ state.quarter ? '本期无可用数据' : '无可用季度' }}</option>
        </select>
      </div>
      <div class="field">
        <label>排序</label>
        <select class="select" v-model="state.sort" aria-label="排序方式">
          <option value="messages">累计统计诉求量</option>
          <option value="period">{{ state.quarter ? '所选周期样本量' : '最新季度样本量' }}</option>
          <option value="coverage">主题分类覆盖率</option>
          <option value="quarters">可简报季度数</option>
          <option value="latest">最新可用季度</option>
          <option value="name">城市名称</option>
        </select>
      </div>
      <div class="field grow">
        <label>快速查找</label>
        <input class="input" v-model="state.text" aria-label="快速查找" placeholder="输入城市名、省份、区域或编码" />
      </div>
      <label v-if="state.quarter" class="check">
        <input type="checkbox" v-model="state.onlyWithPeriod" />
        <span class="small">仅显示本期有数据的城市</span>
      </label>
    </section>

    <section class="summary-strip">
      <span class="sum-item">当前 <b class="num">{{ fmtInt(summary.cities) }}</b> 城</span>
      <span class="sum-item">合计 <b class="num">{{ fmtInt(summary.messages) }}</b> 条</span>
      <span v-if="!isAnnual" class="sum-item">结构完整 <b class="num">{{ fmtInt(summary.complete) }}</b></span>
      <span v-if="!isAnnual" class="sum-item">描述性报告 <b class="num">{{ fmtInt(summary.descriptive) }}</b></span>
      <span v-if="!isAnnual" class="sum-item">样本不足 <b class="num">{{ fmtInt(summary.insufficient) }}</b></span>
      <span class="sum-item">{{ state.quarter ? '本期无数据' : '无可用季度' }} <b class="num">{{ fmtInt(summary.none) }}</b></span>
      <span v-if="truncated" class="chip bad">列表被接口上限截断（{{ cities.length }} / {{ citiesTotal }}）</span>
    </section>

    <p v-if="indexLoading && indexProgress" class="tiny muted progress">{{ indexProgress }}</p>

    <section class="panel table-wrap">
      <AsyncBlock
        :loading="loading || indexLoading"
        :error="error"
        :empty="filtered.length === 0"
        empty-text="没有匹配的城市"
        :min-height="320"
      >
        <table class="table wb-table">
          <thead>
            <tr>
              <th class="r" style="width: 56px">排名</th>
              <th>城市</th>
              <th>省份 / 区域</th>
              <th class="r">累计统计诉求量</th>
              <th class="r">可简报季度</th>
              <th>最新可用季度</th>
              <th v-if="state.quarter">{{ quarterLabel(state.quarter) }}</th>
              <th>数据质量</th>
              <th style="width: 210px">操作</th>
            </tr>
          </thead>
          <tbody>
            <template v-for="(r, i) in paged" :key="r.city.reporting_city_id">
              <tr>
                <td class="r num muted" data-label="排名">{{ (state.page - 1) * state.pageSize + i + 1 }}</td>
                <td data-label="城市">
                  <div class="cell-v">
                    <button class="city-link" @click="openBrief(r)">{{ r.city.reporting_city_name }}</button>
                    <span class="tiny faint city-id">编码 {{ r.city.reporting_city_id }}</span>
                  </div>
                </td>
                <td class="small" data-label="省份 / 区域">
                  <div class="cell-v">
                    {{ r.city.reporting_province }} <span class="muted">/ {{ r.city.reporting_macro_region || r.city.reporting_region }}</span>
                  </div>
                </td>
                <td class="r num" data-label="累计统计诉求量">{{ fmtInt(r.city.messages) }}</td>
                <td class="r num" data-label="可简报季度">
                  <div class="cell-v">
                    <button class="count-btn" @click="toggle(r.city.reporting_city_id)">
                      {{ r.quarterList.length }} 个
                      <span class="tiny muted">{{ expanded[r.city.reporting_city_id] ? '收起' : '展开' }}</span>
                    </button>
                    <span class="tiny faint block">记录覆盖 {{ r.city.distinct_quarters }} 个季度</span>
                  </div>
                </td>
                <td data-label="最新可用季度">
                  <div class="cell-v">
                    <template v-if="r.latest">
                      <span class="num">{{ quarterLabel(r.latest.quarter) }}</span>
                      <span class="chip" :class="levelLabel(r.latest.level).cls">{{ levelLabel(r.latest.level).text }}</span>
                      <span class="tiny faint block">{{ fmtInt(r.latest.messages) }} 条</span>
                    </template>
                    <span v-else class="chip bad">无可用季度</span>
                  </div>
                </td>
                <td v-if="state.quarter" data-label="所选周期">
                  <div class="cell-v">
                    <template v-if="r.selected">
                      <span v-if="isAnnual" class="chip">年度汇总</span><span v-else class="chip" :class="levelLabel(r.selected.level).cls">{{ levelLabel(r.selected.level).text }}</span>
                      <span class="tiny faint block">{{ fmtInt(r.selected.messages) }} 条 · 主题覆盖 {{ fmtPct(r.selected.topic_coverage * 100, 1) }}</span>
                      <span v-if="!isAnnual" class="tiny faint block">{{ r.selected.has_previous_quarter ? '有可比上一季度' : '无可比上一季度' }}</span>
                    </template>
                    <span v-else class="chip bad">本期无可用数据</span>
                  </div>
                </td>
                <td data-label="数据质量">
                  <div class="dq">
                    <div class="dq-row">
                      <span class="dq-k">主题分类</span>
                      <span class="dq-bar"><i :class="meterClass(r.topicPct)" :style="{ width: Math.min(100, r.topicPct) + '%' }"></i></span>
                      <span class="dq-v num">{{ fmtPct(r.topicPct, 1) }}</span>
                    </div>
                    <div class="dq-row">
                      <span class="dq-k">有效发帖日期</span>
                      <span class="dq-bar"><i :class="meterClass(r.datePct)" :style="{ width: Math.min(100, r.datePct) + '%' }"></i></span>
                      <span class="dq-v num">{{ fmtPct(r.datePct, 1) }}</span>
                    </div>
                    <div class="dq-row">
                      <span class="dq-k">回复时间差</span>
                      <span class="dq-bar"><i :class="meterClass(r.replyPct)" :style="{ width: Math.min(100, r.replyPct) + '%' }"></i></span>
                      <span class="dq-v num">{{ fmtPct(r.replyPct, 1) }}</span>
                    </div>
                  </div>
                </td>
                <td data-label="操作">
                  <div class="ops">
                    <button
                      class="btn small primary"
                      :disabled="state.quarter ? !r.selected : !r.latest"
                      :title="state.quarter && r.selected ? `打开 ${quarterLabel(state.quarter)} 简报` : r.latest ? `打开 ${quarterLabel(r.latest.quarter)} 简报` : '该城市无可用季度'"
                      @click="openBrief(r)"
                    >
                      {{ state.quarter && r.selected ? '打开简报' : r.latest ? '打开最新简报' : '无简报' }}
                    </button>
                    <button
                      class="btn ghost small"
                      :disabled="!provinceAdcodes[r.city.reporting_province]"
                      :title="`在地图中定位 ${r.city.reporting_province}`"
                      @click="locate(r)"
                    >
                      地图定位
                    </button>
                  </div>
                </td>
              </tr>
              <tr v-if="expanded[r.city.reporting_city_id]" class="detail-row">
                <td :colspan="colSpan">
                  <div class="q-panel">
                    <p class="tiny muted q-panel-head">
                      {{ r.city.reporting_city_name }} 可生成简报的季度（{{ r.quarterList.length }} 个，按年份分组；点击打开对应季度简报）。
                      等级由数据服务按样本量判定，低质量季度同样保留并标注。
                    </p>
                    <p v-if="!r.quarterList.length" class="small muted">该城市没有可生成简报的季度。</p>
                    <div v-for="g in quartersByYear(r.quarterList)" :key="g.year" class="q-year">
                      <span class="q-year-label num">{{ g.year }}</span>
                      <div class="q-chips">
                        <button class="q-chip" @click="openBrief(r,g.year+'-ALL')">全年</button>
                        <button
                          v-for="q in g.items"
                          :key="q.quarter"
                          class="q-chip"
                          :class="levelLabel(q.level).cls"
                          :title="`${quarterLabel(q.quarter)} · ${levelLabel(q.level).text} · ${fmtInt(q.messages)} 条`"
                          @click="openBrief(r, q.quarter)"
                        >
                          {{ shortQuarter(q.quarter) }}
                          <span class="q-chip-n num">{{ fmtInt(q.messages) }}</span>
                        </button>
                      </div>
                    </div>
                  </div>
                </td>
              </tr>
            </template>
          </tbody>
        </table>

        <div class="pager">
          <button class="btn small" :disabled="state.page <= 1" @click="state.page = 1">首页</button>
          <button class="btn small" :disabled="state.page <= 1" @click="state.page -= 1">上一页</button>
          <span class="tiny muted">第 {{ state.page }} / {{ totalPages }} 页 · 显示第 {{ rangeText }} 条 / 共 {{ filtered.length }} 城</span>
          <button class="btn small" :disabled="state.page >= totalPages" @click="state.page += 1">下一页</button>
          <button class="btn small" :disabled="state.page >= totalPages" @click="state.page = totalPages">末页</button>
          <label class="tiny muted page-size">
            每页
            <select class="select" v-model.number="state.pageSize" aria-label="每页条数">
              <option :value="25">25</option>
              <option :value="50">50</option>
              <option :value="100">100</option>
            </select>
            条
          </label>
        </div>
      </AsyncBlock>
    </section>

    <p class="tiny muted foot">
      主题分类覆盖率 = 主题分类成功记录 / 统计可用记录；有效发帖日期率决定记录能否归属到自然季度；回复时间差可用率 = 有效回复时间差记录 / 统计可用记录。
      合计为地图可归属城市全部记录（含无有效日期与未分类），与「地图统计口径」（有日期且分类成功）不同。
      「可简报季度」来自报告索引（{{ fmtInt(indexRows.length) }} 个城市季度组合，覆盖 {{ indexCityCount }} 个城市）；数据更新时间：{{ meta.versions?.data_updated_at || '—' }}。
    </p>
  </div>
</template>

<style scoped>
.page-head { margin-bottom: 12px; }
.page-head h1 { font-size: var(--text-xl); }
.page-head p { margin-top: 4px; max-width: 1100px; }

.period-bar { padding: 12px 16px; }
.period-main { display: flex; align-items: flex-end; gap: 16px; flex-wrap: wrap; }
.period-main .select { min-width: 260px; width: 100%; }
.period-quick { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
.q-pick {
  display: inline-flex; align-items: baseline; gap: 6px;
  border: 1px solid var(--c-line-strong); background: var(--c-surface);
  border-radius: 999px; padding: 4px 12px; font: inherit; font-size: var(--text-xs);
  color: var(--c-ink); cursor: pointer;
}
.q-pick:hover { border-color: var(--c-brand); color: var(--c-brand); }
.q-pick.on { background: var(--c-info-bg); border-color: #bdd2e2; color: var(--c-primary); font-weight: 600; }
.q-pick .tiny { color: var(--c-muted); }
.period-note { margin-top: 10px; color: var(--c-muted); line-height: 1.7; }

.filters {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(170px, 1fr));
  align-items: end; gap: 12px 14px;
  padding: 12px 16px; margin-top: 10px;
}
.filters .field { display: flex; }
.filters .select, .filters .input { width: 100%; min-width: 0; }
.check { display: inline-flex; align-items: center; gap: 6px; align-self: center; cursor: pointer; }

.summary-strip {
  display: flex; align-items: center; gap: 8px 18px; flex-wrap: wrap;
  margin-top: 10px; padding: 8px 16px;
  background: var(--c-surface-soft); border: 1px solid var(--c-line); border-radius: var(--r-md);
  font-size: var(--text-xs); color: var(--c-muted);
}
.sum-item b { color: var(--c-ink); font-weight: 600; }

.table-wrap { margin-top: 10px; overflow-x: auto; }
.wb-table td { vertical-align: top; }
.cell-v { min-width: 0; }
.cell-v > .chip:not(:first-child) { margin-left: 6px; }
.city-link { background: none; border: 0; padding: 0; font: inherit; color: var(--c-brand); cursor: pointer; text-align: left; }
.city-link:hover { text-decoration: underline; }
.city-id { display: block; margin-top: 1px; }
.block { display: block; margin-top: 2px; }
.count-btn {
  background: none; border: 0; padding: 0; font: inherit; color: var(--c-brand);
  cursor: pointer; display: inline-flex; align-items: baseline; gap: 6px;
}
.count-btn:hover { text-decoration: underline; }

.dq { display: flex; flex-direction: column; gap: 4px; min-width: 190px; }
.dq-row { display: flex; align-items: center; gap: 6px; font-size: var(--text-2xs); }
.dq-k { color: var(--c-muted); flex: 0 0 68px; white-space: nowrap; }
.dq-bar { flex: 1 1 auto; height: 5px; background: var(--c-nodata); border-radius: 3px; overflow: hidden; min-width: 40px; }
.dq-bar i { display: block; height: 100%; background: var(--c-up); }
.dq-bar i.warn { background: var(--c-warn); }
.dq-bar i.bad { background: var(--c-down); }
.dq-v { flex: 0 0 auto; color: var(--c-ink); min-width: 44px; text-align: right; }

.ops { display: flex; flex-wrap: wrap; gap: 6px; }

.detail-row td { background: var(--c-surface-soft); }
.q-panel { padding: 4px 2px 8px; }
.q-panel-head { margin-bottom: 8px; }
.q-year { display: flex; align-items: flex-start; gap: 10px; margin-bottom: 6px; }
.q-year-label { flex: 0 0 44px; font-size: var(--text-xs); color: var(--c-muted); padding-top: 3px; }
.q-chips { display: flex; flex-wrap: wrap; gap: 6px; }
.q-chip {
  display: inline-flex; align-items: baseline; gap: 5px;
  border: 1px solid var(--c-line-strong); background: var(--c-surface);
  border-radius: var(--r-sm); padding: 2px 8px;
  font: inherit; font-size: var(--text-2xs); color: var(--c-ink); cursor: pointer;
}
.q-chip:hover { border-color: var(--c-brand); color: var(--c-brand); }
.q-chip.ok { border-color: #bcd9cd; background: var(--c-up-bg); }
.q-chip.info { border-color: #bdd2e2; background: var(--c-info-bg); }
.q-chip.warn { border-color: #e6d3ac; background: var(--c-warn-bg); }
.q-chip.bad { border-color: #e3bcbc; background: var(--c-down-bg); }
.q-chip-n { color: var(--c-muted); }

.pager {
  display: flex; align-items: center; justify-content: center;
  gap: 8px 12px; flex-wrap: wrap; padding: 14px 10px 4px;
}
.page-size { display: inline-flex; align-items: center; gap: 6px; }
.page-size .select { height: 28px; padding: 2px 6px; font-size: var(--text-xs); }
.progress { padding: 8px 4px 0; }
.foot { margin-top: 10px; line-height: 1.75; }

/* ---- 窄屏：表格转为卡片 ---- */
@media (max-width: 1180px) {
  .wb-table thead { display: none; }
  .wb-table, .wb-table tbody, .wb-table tr, .wb-table td { display: block; width: 100%; }
  .wb-table tr { border: 1px solid var(--c-line); border-radius: var(--r-md); padding: 8px 10px; margin-bottom: 10px; }
  .wb-table td {
    display: flex; align-items: flex-start; justify-content: space-between; gap: 12px;
    border-bottom: 1px dashed var(--c-line); padding: 6px 2px; text-align: left;
  }
  .wb-table td:last-child { border-bottom: 0; }
  .wb-table td::before {
    content: attr(data-label);
    flex: 0 0 auto; font-size: var(--text-2xs); color: var(--c-muted);
    padding-top: 2px; max-width: 44%;
  }
  .wb-table td.r { text-align: left; }
  .wb-table .detail-row { border: 0; padding: 0; margin: -6px 0 10px; }
  .wb-table .detail-row td { display: block; border: 0; padding: 0; }
  .wb-table .detail-row td::before { content: none; }
  .dq { min-width: 0; flex: 1 1 auto; }
  .ops { justify-content: flex-end; }
}

@media (max-width: 640px) {
  .period-main .select { min-width: 0; }
  .filters { grid-template-columns: 1fr; }
  .summary-strip { gap: 6px 12px; }
  .wb-table td { flex-direction: column; gap: 4px; }
  .wb-table td::before { max-width: none; }
  .ops { justify-content: flex-start; }
  .pager { justify-content: flex-start; }
}
</style>
