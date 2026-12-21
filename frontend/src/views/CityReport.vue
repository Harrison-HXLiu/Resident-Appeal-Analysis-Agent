<script setup lang="ts">
import { computed, onBeforeUnmount, reactive, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { cityFacts, quotes, saveText, type Brief, type Quote } from '../api/research'
import { api } from '../api'
import { AbortedError } from '../api/http'
import AsyncBlock from '../components/AsyncBlock.vue'
import ChangeCards from '../components/ChangeCards.vue'
import FeatureDiff, { type FeatureRow } from '../components/FeatureDiff.vue'
import IssueBarChart from '../components/IssueBarChart.vue'
import {
  cityOf, ensureMeta, fmtInt, fmtPct, levelLabel, meta, quarterLabel,
} from '../state/meta'
import type { CityQuarterRow, FactPack } from '../types'

const route = useRoute()
const router = useRouter()

const cityId = computed(() => String(route.params.cityId ?? ''))
const quarterParam = computed(() => String(route.params.quarter ?? 'latest'))

const detail = ref<Brief>()
const snippets = ref<Quote[]>([])
const annual = computed(() => quarterParam.value.endsWith('-ALL'))
const pack = ref<FactPack | null>(null)
const quarters = ref<CityQuarterRow[]>([])
const loading = ref(false)
const error = ref('')
const errorStatus = ref(0)
const resolving = ref(false)
const noQuarter = ref(false)
const autoPicked = ref(false)

let ac: AbortController | null = null

const cityInfo = computed(() => cityOf(cityId.value))
const model = computed(() => pack.value?.content_model ?? null)
const level = computed(() => levelLabel(pack.value?.level))
const title = computed(() => model.value?.title || (pack.value ? `${pack.value.city.city_name}居民政策诉求季度简报` : ''))

const sortedQuarters = computed(() => {
  const rows = [...quarters.value]
  rows.sort((a, b) => String(b.quarter).localeCompare(String(a.quarter)))
  return rows
})
// Every historical quarter stays reachable; low-quality ones are labelled
// rather than hidden.
const usableQuarters = computed(() => sortedQuarters.value)
const yearOptions = computed(() => {
  const ys = new Set<string>()
  for (const q of usableQuarters.value) ys.add(String(q.quarter).slice(0, 4))
  return [...ys].sort((a, b) => b.localeCompare(a))
})
const currentYear = computed(() => (/^\d{4}-(?:Q[1-4]|ALL)$/.test(quarterParam.value) ? quarterParam.value.slice(0, 4) : (yearOptions.value[0] ?? '')))
const quarterOptions = computed(() =>
  usableQuarters.value
    .filter((r) => String(r.quarter).startsWith(currentYear.value + '-'))
    .map((r) => ({
      value: String(r.quarter),
      label: `${quarterLabel(String(r.quarter))}${String(r.level ?? '') === 'NO_DATA' ? '（无可用数据）' : ''}`,
    }))
    .sort((a, b) => b.value.localeCompare(a.value))
)

function pickQuarter(): string | null {
  const rows = usableQuarters.value
  const withData = rows.filter((r) => String(r.level ?? '') !== 'NO_DATA')
  const pool = withData.length ? withData : rows
  return pool.length ? String(pool[0].quarter) : null
}

async function resolveAndLoad() {
  ac?.abort()
  const abc = new AbortController()
  ac = abc
  error.value = ''
  errorStatus.value = 0
  noQuarter.value = false
  autoPicked.value = false
  detail.value = undefined
  snippets.value = []
  pack.value = null
  loading.value = true
  try {
    await ensureMeta()
    if (abc.signal.aborted) return
    if (!quarters.value.length || quarters.value[0]?.reporting_city_id !== cityId.value) {
      resolving.value = true
      const qr = await api.cityQuarters(cityId.value, { signal: abc.signal })
      if (abc.signal.aborted) return
      quarters.value = qr.data ?? []
      resolving.value = false
    }
    let target = quarterParam.value
    if (!/^\d{4}-(?:Q[1-4]|ALL)$/.test(target)) {
      const picked = pickQuarter()
      if (!picked) {
        noQuarter.value = true
        pack.value = null
        return
      }
      target = picked
      autoPicked.value = true
      router.replace(`/report/${cityId.value}/${target}`)
      return
    }
    if (abc.signal.aborted) return
    const id = cityId.value
    const extra = cityFacts(id, target, abc.signal)
    if (annual.value) {
      const response = await extra
      if (abc.signal.aborted) return
      detail.value = response.data
    } else {
      const [base, supplement] = await Promise.all([
        api.factPack(id, target, {signal: abc.signal}), extra.catch(() => null)
      ])
      if (abc.signal.aborted) return
      pack.value = base.data
      if (base.release_id === supplement?.release_id) detail.value = supplement?.data
    }
    if (detail.value) {
      quotes(id, target, abc.signal).then(r => {
        if (!abc.signal.aborted && r.release_id === detail.value?.release) snippets.value = r.data
      }).catch(() => { /* 无检索库时保留聚合摘要 */ })
    }
    if (abc.signal.aborted) return

  } catch (e) {
    if (e instanceof AbortedError) return
    if ((e as Error).name === 'AbortError') return
    pack.value = null
    const status = (e as { status?: number }).status ?? 0
    errorStatus.value = status
    const msg = (e as { message?: string }).message ?? String(e)
    error.value = status === 404 ? '未找到该城市季度的报告数据' : msg || '报告加载失败'
  } finally {
    resolving.value = false
    if (!abc.signal.aborted) loading.value = false
  }
}

watch([cityId, quarterParam], resolveAndLoad, { immediate: true })

function switchQuarter(q: string) {
  if (q) router.push(`/report/${cityId.value}/${q}`)
}
function onYearPick(ev: Event) {
  const y = (ev.target as HTMLSelectElement).value
  if (annual.value) return switchQuarter(y + '-ALL')
  const q = usableQuarters.value.find((r) => String(r.quarter).startsWith(y + '-'))
  if (q) switchQuarter(String(q.quarter))
}
function switchCity(id: string) {
  if (id) router.push(`/report/${id}/latest`)
}
function back() {
  router.push('/')
}

/* ---- section data ---- */

const profileCards = computed(() => {
  if (annual.value && detail.value) {
    const d = detail.value
    return [
      {label:'有效日期留言',value_text:fmtInt(d.messages),sub_text:'条'},
      {label:'已分类留言',value_text:fmtInt(d.classified),sub_text:'条'},
      {label:'有回复日期',value_text:fmtInt(d.reply_dates),sub_text:'条 · 不等同于办结'},
      {label:'有记录天数',value_text:fmtInt(d.days),sub_text:d.periods.map(q=>q.slice(-2)).join(' · ')}
    ]
  }
  const m = model.value?.sections.profile
  if (m?.cards?.length) return m.cards
  return (pack.value?.part1_profile?.cards ?? []).map((c) => ({
    label: c.label,
    value_text: `${typeof c.value === 'number' ? fmtInt(c.value) : (c.value ?? '不可用')}${c.unit ?? ''}`,
    sub_text:
      c.key === 'main_department'
        ? `${c.category_label ?? ''}${c.messages ? ` · ${fmtInt(c.messages)} 条（${fmtPct(c.share_pct)}）` : ''}`
        : c.key === 'period'
          ? `观测 ${c.observed ?? ''}`
          : c.key === 'total_messages'
            ? c.definition ?? ''
            : '',
  }))
})

const topIssues = computed(() => {
  if (annual.value && detail.value) {
    const d = detail.value
    if (d.classified < (d.floor ?? 1)) return null
    return {denominator:d.classified, warning:'', items:d.l2.map(t=>({
      l2_id:t.id, l2_name:t.name, messages:t.count, share_pct:t.pct, share:t.pct/100,
      denominator:d.classified, l1_id:'', l1_name:''
    }))}
  }
  const p = pack.value?.part2_top_issues
  if (!p || p.status !== 'AVAILABLE') return null
  return p
})
const issueItems = computed(() => topIssues.value?.items ?? [])
const topSummary = computed(() => model.value?.sections.top10.summary ?? '')
const topNote = computed(() => model.value?.sections.top10.note ?? '')
const topWarning = computed(() => model.value?.sections.top10.warning ?? topIssues.value?.warning ?? '')

const reportStatus = computed(() => pack.value?.report_status ?? null)
const sectionOrder = computed<string[]>(
  () => model.value?.section_order ?? ['profile', 'top10', 'features', 'voices', 'changes']
)
const sectionBlock = computed(() => model.value?.sections ?? ({} as never))
const dataNote = computed(() => sectionBlock.value.data_note ?? null)
const modeLabel = computed(() => model.value?.mode_label ?? reportStatus.value?.mode_label ?? '')

const featurePart = computed(() => pack.value?.part3_features ?? null)
const featureDisplay = computed(() => featurePart.value?.display ?? null)
const featureRows = computed<FeatureRow[]>(() => {
  if (annual.value && detail.value) {
    const d = detail.value
    if (d.classified < (d.floor ?? 1)) return []
    return d.l2.map(t => {
      const ref = d.reference?.[t.name] ?? null
      return {name:t.name, messages:t.count, cityPct:t.pct, refPct:ref,
        deltaPp:ref === null ? null : t.pct-ref}
    }).filter(t=>t.deltaPp !== null).sort((a,b)=>Math.abs(b.deltaPp!) - Math.abs(a.deltaPp!)).slice(0,4)
  }
  const d = featureDisplay.value
  if (d?.items?.length) {
    return d.items.map((it) => ({
      name: it.l2_name,
      l1: it.l1_name,
      messages: it.messages,
      cityPct: it.city_share_pct ?? it.city_share * 100,
      refPct: it.reference_share_pct ?? (it.reference_share !== null && it.reference_share !== undefined ? it.reference_share * 100 : null),
      deltaPp: it.delta_pp,
      lowSupport: it.support?.low_support,
    }))
  }
  const part = featurePart.value
  if (!part?.items?.length) return []
  const statId = part.primary_statistic_id ?? ''
  return part.items
    .map((it) => {
      const s = it.statistics?.[statId]
      if (!s) return null
      return {
        name: it.l2_name,
        l1: it.l1_name,
        messages: it.messages,
        cityPct: it.city_share * 100,
        refPct: s.reference_share !== null && s.reference_share !== undefined ? s.reference_share * 100 : null,
        deltaPp: s.delta_pp,
        lowSupport: s.sample_support?.low_support,
      }
    })
    .filter(Boolean) as FeatureRow[]
})
const featureShowRef = computed(() => featureDisplay.value?.level !== 'structure_observation' && featureRows.value.some((r) => r.refPct !== null))
const featureLegend = computed(() => annual.value ? '同年全国已分类留言占比' : (model.value?.sections.features.level_label || featureDisplay.value?.label || '参考均值'))
const featureOfficial = computed(() => !!model.value?.sections.features.official_feature_met)
const featureSection = computed(() => model.value?.sections.features ?? null)

const casesPart = computed(() => pack.value?.part4_cases ?? null)
const voiceCards = computed(() => {
  if (snippets.value.length) return snippets.value.map(v=>({topic:v.topic+' · '+quarterLabel(v.period),text:v.text,quote:true}))
  if (annual.value) return (detail.value?.voices ?? []).map(v=>({...v,quote:false}))
  const m = model.value?.sections.voices?.cards
  if (m?.length) return m.map((c) => ({ topic: c.topic, text: c.text, quote: !!c.is_resident_quote }))
  return (casesPart.value?.aggregate_descriptions ?? []).map((d) => ({
    topic: d.topic_name,
    text: d.text,
    quote: false,
  }))
})

const changesPart = computed(() => pack.value?.part5_changes ?? null)
const changesSection = computed(() => model.value?.sections.changes ?? null)
const changesMode = computed<'trend' | 'exploratory' | 'none'>(() => {
  const m = model.value?.sections.changes.mode
  if (m) return m
  const s = changesPart.value?.status
  if (s === 'AVAILABLE') return 'trend'
  if (s === 'EXPLORATORY_SAMPLE_DIFF') return 'exploratory'
  return 'none'
})
const changesCards = computed(() => model.value?.sections.changes.cards ?? [])
const changesLead = computed(() => model.value?.sections.changes.lead ?? '')
const changesNote = computed(() => model.value?.sections.changes.note ?? '')
const changesWarning = computed(() => model.value?.sections.changes.warning ?? String(changesPart.value?.comparability?.coverage_warning ?? ''))

const warnings = computed(() => (pack.value?.degradations ?? []).filter(code => !code.startsWith('CASE_')))
const limitations = computed(() => model.value?.limitations ?? pack.value?.limitations ?? [])
const footerBinding = computed(() => model.value?.footer.binding ?? '')
const footerDisclaimer = computed(() => model.value?.footer.disclaimer ?? '')
const yearlyChange = computed(() => {
  if (!annual.value || !detail.value) return ''
  const rows = detail.value.history
  const current = rows[rows.length-1], previous = rows[rows.length-2]
  if (!previous || !current || Number(current.year)-Number(previous.year)!==1 ||
      current.quarters!==4 || previous.quarters!==4 || !previous.messages) return '相邻年度季度覆盖不足，暂不计算同比。'
  const change = (current.messages / previous.messages - 1)*100
  return '同比' + (change > 0 ? '增加 ' : change < 0 ? '减少 ' : '持平 ') + Math.abs(change).toFixed(1) + '%'
})
const periodCoverageText = computed(() => {
  const cov = pack.value?.period?.coverage as
    | { observed_days?: number; observed_days_ratio?: number }
    | undefined
  if (!cov) return ''
  const ratio = cov.observed_days_ratio
  return `观测 ${cov.observed_days ?? '—'} 天${ratio !== undefined ? `（${(ratio * 100).toFixed(1)}%）` : ''}`
})
const quarterComplete = computed(() => {
  const cov = pack.value?.period?.coverage as { complete?: boolean; observed_days_ratio?: number } | undefined
  if (!cov) return true
  if (cov.complete === false) return false
  if (cov.observed_days_ratio !== undefined && cov.observed_days_ratio < 0.6) return false
  return true
})

/* ---- export ---- */

const exportState = reactive({
  running: false,
  error: '',
  taskId: '',
  format: '' as '' | 'markdown' | 'html',
  sha: '',
  bytes: 0,
})

async function runExport(format: 'markdown' | 'html') {
  if (detail.value) {
    const el = document.querySelector<HTMLElement>('article.brief')
    if (!el) return
    const copy = el.cloneNode(true) as HTMLElement
    copy.querySelectorAll('canvas').forEach(c=>c.remove())
    copy.querySelectorAll('.print-list').forEach(node=>node.removeAttribute('class'))
    const safe = copy.outerHTML
    saveText(cityId.value+'-'+quarterParam.value+(format==='html'?'.html':'.md'),
      format==='html'? '<!doctype html><meta charset="utf-8"><style>body{max-width:850px;margin:auto;font:16px/1.8 sans-serif}.chip{margin-right:12px}</style>'+safe : el.innerText + '\n\n十大事项明细\n' +
        issueItems.value.map(t => '- '+t.l2_name+' '+t.messages+' 条').join('\n'))
    return
  }
  if (exportState.running || !pack.value) return
  exportState.running = true
  exportState.error = ''
  exportState.taskId = ''
  exportState.sha = ''
  try {
    const key = `ui-${cityId.value}-${pack.value.period.quarter}-${format}-${Date.now()}`
    const created = await api.createExport(cityId.value, pack.value.period.quarter, format, key)
    const taskId = created.data.task_id
    exportState.taskId = taskId
    exportState.format = format
    for (let i = 0; i < 90; i++) {
      const t = await api.task(taskId)
      const st = t.data.status
      if (st === 'COMPLETED' || st === 'READY' || st === 'SUCCEEDED') {
        exportState.sha = t.data.artifact_sha256 ?? ''
        exportState.bytes = t.data.artifact_bytes ?? 0
        const a = document.createElement('a')
        a.href = api.downloadUrl(taskId)
        a.download = `${cityId.value}-${pack.value.period.quarter}.${format === 'markdown' ? 'md' : 'html'}`
        document.body.appendChild(a)
        a.click()
        a.remove()
        return
      }
      if (st === 'FAILED') throw new Error('导出任务失败，请稍后重试')
      await new Promise((r) => setTimeout(r, 1000))
    }
    throw new Error('导出任务超时，请重试')
  } catch (e) {
    exportState.error = (e as Error).message ?? '导出失败'
  } finally {
    exportState.running = false
  }
}

function printPage() {
  window.print()
}

const cityOptions = computed(() => meta.cities.map((c) => `${c.reporting_city_name}（${c.reporting_province}）`))

const DEGRADATION_LABELS: Record<string, string> = {
  CASE_UNAVAILABLE: '案例原声不可用（以聚合议题摘要呈现）',
  AGGREGATE_ONLY: '案例仅聚合呈现（无居民原话）',
  CASE_AGGREGATE_ONLY: '案例仅聚合呈现（无居民原话）',
  NO_COMPARABLE_QUARTER: '无上一可比季度',
  EXPLORATORY_SAMPLE_DIFF: '本季变化为探索性样本差异，不构成季度趋势',
  FEATURE_UNAVAILABLE: '特色议题不可用（参考或样本条件不足）',
  FEATURE_ALTERNATIVE_REFERENCE: '特色分析采用替代参考口径（非固定五城）',
  FEATURE_FIXED_COHORT_PARTIAL: '固定参考组未满五城，按实际城数等权',
  TARGET_CITY_NOT_COMPARABLE: '目标城市本期未通过可比性门槛',
  AGGREGATION_INCOMPLETE: '议题聚合不完整，占比类结论已抑制',
  DEPARTMENT_UNAVAILABLE: '主要回复部门不可用',
  INSUFFICIENT_SAMPLE: '样本不足（仅数据情况说明）',
  DESCRIPTIVE_ONLY: '描述性报告（不做结论性推断）',
  NO_DATA: '该季度无可用数据',
}
function degradationLabel(code: string): string {
  return DEGRADATION_LABELS[code] ?? code
}

function onCityPick(ev: Event) {
  const val = (ev.target as HTMLInputElement).value
  const m = /^(.+?)（/.exec(val)
  if (!m) return
  const found = meta.cities.find((c) => c.reporting_city_name === m[1])
  if (found) switchCity(found.reporting_city_id)
  ;(ev.target as HTMLInputElement).value = ''
}

onBeforeUnmount(() => ac?.abort())
</script>

<template>
  <div class="report-page">
    <div class="report-toolbar no-print">
      <button class="btn ghost small" @click="back">← 返回全国地图</button>
      <div class="row grow wrap" style="gap: 8px">
        <select class="select" :value="currentYear" @change="onYearPick" aria-label="切换年份" :disabled="!yearOptions.length">
          <option v-for="y in yearOptions" :key="y" :value="y">{{ y }} 年</option>
        </select>
        <select class="select" :value="quarterParam" @change="switchQuarter(($event.target as HTMLSelectElement).value)" aria-label="切换季度">
          <option :value="currentYear+'-ALL'">全年</option>
          <option v-for="q in quarterOptions"  :key="q.value" :value="q.value">{{ q.label }}</option>
        </select>
        <input class="input" list="city-switch-list" placeholder="切换城市…" @change="onCityPick" aria-label="切换城市" style="width: 180px" />
        <datalist id="city-switch-list">
          <option v-for="opt in cityOptions" :key="opt" :value="opt" />
        </datalist>
      </div>
      <div class="row" style="gap: 8px">
        <button class="btn small" :disabled="exportState.running" @click="runExport('markdown')">
          {{ exportState.running && exportState.format === 'markdown' ? '导出中…' : '导出 Markdown' }}
        </button>
        <button class="btn small" :disabled="exportState.running" @click="runExport('html')">
          {{ exportState.running && exportState.format === 'html' ? '导出中…' : '导出 HTML' }}
        </button>
        <button class="btn small primary" @click="printPage">打印 / 另存 PDF</button>
      </div>
    </div>

    <p v-if="exportState.error" class="note bad small no-print">导出失败：{{ exportState.error }}</p>
    <p v-else-if="exportState.sha" class="note small no-print">
      导出完成，已开始下载 · {{ exportState.bytes.toLocaleString() }} 字节
    </p>

    <AsyncBlock :loading="loading || resolving" :error="error" :min-height="420">
      <template #retry>
        <button class="btn small" @click="resolveAndLoad">重试</button>
      </template>

      <article v-if="noQuarter" class="brief empty-brief">
        <header class="brief-head">
          <div>
            <p class="kicker">{{ cityInfo?.reporting_province ?? '' }}<template v-if="cityInfo?.reporting_macro_region || cityInfo?.reporting_region"> · {{ cityInfo.reporting_macro_region || cityInfo.reporting_region }}</template></p>
            <h1>{{ cityInfo?.reporting_city_name ?? cityId }} · 季度简报</h1>
          </div>
        </header>
        <div class="empty-body">
          <p class="empty-title">该城市暂无可生成简报的季度数据</p>
          <p class="muted">该城市记录缺少有效发帖日期，无法归属到任何自然季度，因此不生成季度简报，也不虚构季度归属。</p>
          <p class="muted small" v-if="cityInfo">
            城市累计记录 {{ fmtInt(cityInfo.messages) }} 条（主题成功分类 {{ fmtInt(cityInfo.topic_ok_rows) }} 条），可在城市分析页查看。
          </p>
          <div class="row" style="gap: 10px; margin-top: 12px">
            <router-link class="btn small" to="/cities">打开城市分析</router-link>
            <button class="btn small ghost" @click="back">返回全国地图</button>
          </div>
        </div>
      </article>

      <article v-else-if="pack || (annual && detail)" class="brief" :class="{ 'brief--note': reportStatus?.mode === 'D_DATA_NOTE' }">
        <header class="brief-head report-section">
          <div class="brief-head-row">
            <div>
              <p class="kicker">{{ annual ? cityInfo?.reporting_province : model?.kicker || `${pack?.city.province}${pack?.city.macro_region || pack?.city.region ? ' · ' + (pack?.city.macro_region || pack?.city.region) : ''}` }}</p>
              <h1>{{ annual ? detail?.scope[0]+'居民政策诉求年度简报' : title }}</h1>
              <p class="period-line">
                <span class="period num">{{ annual ? currentYear+' 年 · 全年' : model?.period_label || pack?.period.label }}</span>
                <span v-if="annual" class="chip" :class="{warn:detail?.periods.length!==4}">覆盖 {{ detail?.periods.length }} 个季度</span>
                <span v-else class="chip" :class="level.cls">{{ model?.level_text || level.text }}</span>
                <span v-if="modeLabel" class="chip info">{{ modeLabel }}</span>
                <span v-if="periodCoverageText" class="chip">{{ periodCoverageText }}</span>
                <span v-if="!quarterComplete" class="chip warn">季度观测不完整</span>
                <span v-if="autoPicked" class="chip info">自动选择最近有数据季度</span>
              </p>
            </div>
            <img src="/brand/logo.png" alt="中国社会科学院数量经济与技术经济研究所" class="brief-logo" />
          </div>
        </header>

        <p v-if="warnings.length" class="note warn small report-section degradation">
          数据说明：{{ warnings.map(degradationLabel).join('；') }}。本简报仅呈现数据可支持的内容。
        </p>

        <template v-for="sid in sectionOrder" :key="sid">
          <section v-if="sid === 'profile'" class="report-section">
            <h2 class="sec-title"><span class="sec-no">01</span>城市画像</h2>
            <div v-if="detail" class="profile-tags">
              <span class="chip" v-for="(value,label) in detail.attributes" :key="label">{{ label }} · {{ value || '暂无数据' }}</span>
            </div>
            <div class="portrait-cards">
              <article v-for="(c, i) in profileCards" :key="i" class="p-card">
                <p class="p-label">{{ c.label }}</p>
                <p class="p-value" :class="{ text: !/\d$/.test(c.value_text), dept: c.label.includes('部门') }">{{ c.value_text }}</p>
                <p v-if="c.sub_text" class="p-sub tiny muted">{{ c.sub_text }}</p>
              </article>
            </div>
            <p class="tiny muted mt8">{{ annual ? '年度统计仅含已覆盖季度，缺失季度不补零。' : sectionBlock.profile?.note || '画像卡口径：诉求总量为该季度保留记录数；时段为自然季度；部门为「主要回复部门」（回复部门口径，不代表实际承办部门）。' }}</p>
          </section>

          <section v-else-if="sid === 'data_note'" class="report-section">
            <h2 class="sec-title"><span class="sec-no">02</span>数据情况说明</h2>
            <ul class="limits">
              <li v-for="(line, i) in dataNote?.lines ?? []" :key="i">{{ line }}</li>
            </ul>
            <p class="tiny muted mt8">
              本期记录 {{ fmtInt(dataNote?.counts?.messages ?? 0) }} 条，主题成功分类
              {{ fmtInt(dataNote?.counts?.topic_ok_rows ?? 0) }} 条。
            </p>
            <p v-if="dataNote?.note" class="note small mt8">{{ dataNote.note }}</p>
          </section>

          <section v-else-if="sid === 'top10'" class="report-section">
            <h2 class="sec-title"><span class="sec-no">02</span>最关注的十大问题</h2>
            <template v-if="topIssues && issueItems.length">
              <IssueBarChart :items="issueItems" :denominator="topIssues.denominator ?? 0" />
              <ol class="print-list"><li v-for="t in issueItems" :key="t.l2_id">{{ t.l2_name }} · {{ t.messages }} 条 · {{ t.share_pct }}%</li></ol>
              <p v-if="topSummary"  class="summary-line">{{ topSummary }}</p>
              <p v-if="topWarning" class="note warn small">{{ topWarning }}</p>
              <p class="tiny muted mt6">{{ topNote }}</p>
            </template>
            <p v-else class="note small">{{ topWarning || '本期议题数据不可用或样本不足，未生成十大问题排名。' }}</p>
          </section>

          <section v-else-if="sid === 'features'" class="report-section">
            <h2 class="sec-title"><span class="sec-no">03</span>本市特色</h2>
            <template v-if="featureRows.length">
              <div class="cohort-strip">
                <span class="chip" :class="featureOfficial ? 'info' : 'warn'">{{ featureLegend }}</span>
                <span v-if="annual" class="chip info">年度描述性对照</span>
              </div>
              <p class="sec-lead">{{ annual ? '从本市十大问题中选取与全国占比差距最大的四项。实柱为本市占比，虚线为全国占比。' : featureSection?.lead || '柱长为该市议题占比，虚线为参考均值；柱越过虚线即高于参考平均。' }}</p>
              <FeatureDiff :rows="featureRows" :legend-label="featureLegend" :show-reference="featureShowRef" />
              <ul class="feature-lines">
                <li v-for="r in annual ? featureRows : []" :key="r.name">
                  {{ r.name }}占本市已分类留言的 {{ r.cityPct.toFixed(2) }}%，{{ r.deltaPp ? (r.deltaPp > 0 ? '高于' : '低于') + '全国 ' + Math.abs(r.deltaPp).toFixed(2) + ' 个百分点' : '与全国持平' }}。
                </li>
                <li v-for="(line, i) in featureSection?.items ?? []" :key="i">{{ line }}</li>
              </ul>
              <p v-if="featureSection?.cohort_note" class="tiny muted mt6">{{ featureSection.cohort_note }}</p>
              <p v-if="featureSection?.low_support_note" class="note warn small mt6">{{ featureSection.low_support_note }}</p>
            </template>
            <p v-else class="note small">{{ featureSection?.unavailable_reason || '本期没有可展示的本市特色或结构观察。' }}</p>
          </section>

          <section v-else-if="sid === 'voices'" class="report-section">
            <h2 class="sec-title"><span class="sec-no">04</span>典型市民声音</h2>

            <template v-if="voiceCards.length">
              <article v-for="(card, i) in voiceCards" :key="i" class="aggregate-card">
                <header class="row" style="justify-content: space-between">
                  <strong>{{ card.topic }}</strong>
                  <span class="chip tiny">{{ card.quote ? '脱敏摘录' : '统计摘要' }}</span>
                </header>
                <p class="agg-text">{{ card.text }}</p>
              </article>
              <p v-if="!snippets.length" class="tiny muted mt6">根据本期诉求统计归纳，非居民直接引语。</p>
            </template>
            <p v-else class="note small">{{ '本期暂无可展示的议题摘要。' }}</p>

          </section>

          <section v-else-if="sid === 'changes'" class="report-section">
            <h2 class="sec-title"><span class="sec-no">05</span>{{ annual ? '年度变化趋势' : '本季变化' }}</h2>
            <template v-if="annual && detail">
              <p class="sec-lead">{{ Number(currentYear)-1 }} 年 → {{ currentYear }} 年 · {{ yearlyChange }}</p>
              <ChangeCards v-if="detail.changes?.length" :items="detail.changes" />
              <p v-if="detail.comparison_note" class="note warn small mt8">{{ detail.comparison_note }}</p>
              <p v-if="detail.changes?.length" class="tiny muted mt8">按二级事项在各年已分类留言中的占比变化排序，箭头表示百分点变化。</p>
            </template>
            <template v-else-if="changesMode !== 'none' && changesCards.length">
              <p class="sec-lead">{{ changesLead }}</p>
              <div v-if="changesMode === 'exploratory'" class="explore-grid">
                <article v-for="(card, i) in changesCards" :key="i" class="explore-card">
                  <header>
                    <strong>{{ card.name }}</strong>
                    <span class="chip tiny warn">探索性</span>
                  </header>
                  <p class="num">{{ card.shares }}</p>
                  <p v-if="card.delta_pp !== null && card.delta_pp !== undefined" class="tiny muted">
                    差值 {{ card.delta_pp > 0 ? '+' : '' }}{{ card.delta_pp.toFixed(2) }} 个百分点{{ card.zero_transition ? '（含零值变动）' : '' }}
                  </p>
                </article>
              </div>
              <ChangeCards v-else :items="changesPart?.items ?? []" />
              <p v-if="changesWarning" class="note warn small mt8">{{ changesWarning }}</p>
              <p class="tiny muted mt8">{{ changesNote }}</p>
            </template>
            <p v-else class="note small">{{ changesNote || '无上一可比季度（首季或上季不可比），本部分留空。' }}</p>
          </section>
        </template>

        <section class="report-section">
          <h2 class="sec-title"><span class="sec-no">06</span>城市综合分析小结</h2>
          <template v-if="detail?.analysis">
            <p v-if="detail.analysis.status === 'empty'" class="muted">本期暂无已分类留言。</p>
            <template v-else>
              <p v-for="part in detail.analysis.sections" :key="part.ids.join('-')" class="analysis finding">
                {{ part.text }}
              </p>
              <p class="tiny muted">{{ detail.analysis.status === 'reviewed'
                ? '模型预生成并经复核，供研究参考。'
                : '本期分析未通过生成或复核，仅展示统计摘要。' }}</p>
              <details class="basis">
                <summary>查看分析依据</summary>
                <div v-for="part in detail.analysis.sections" :key="part.ids.join('-')">
                  <ul>
                    <li v-for="id in part.ids" :key="id">
                      {{ detail.analysis.evidence[id]?.text }}
                      <span class="muted small"> · {{ detail.analysis.evidence[id]?.source }}</span>
                    </li>
                  </ul>
                </div>
              </details>
            </template>
          </template>
          <template v-else>
            <p class="analysis">{{ detail?.summary || '本期小结尚未生成。' }}</p>
            <p v-if="detail?.summary" class="tiny muted">模型基于本期统计预生成，供研究参考。</p>
          </template>
        </section>
        <footer class="brief-foot report-section">
          <h3 class="notes-title">研究说明与数据限制</h3>
          <ul class="limits">
            <li v-for="(l, i) in limitations" :key="i">{{ l }}</li>
          </ul>
          <p class="tiny muted">{{ footerBinding || '数据绑定：见事实包。' }}</p>
          <p class="tiny muted">{{ footerDisclaimer || '本简报为研究分析结果，人工质量验证尚未完成，不构成官方结论。' }}</p>
        </footer>
      </article>
    </AsyncBlock>
  </div>
</template>

<style scoped>
.profile-tags {display:flex; gap:8px; flex-wrap:wrap; margin:12px 0}
.finding {margin:0 0 12px}
.basis {border-top:1px solid var(--c-line); margin-top:14px; padding-top:10px; font-size:14px}
.basis summary {cursor:pointer; color:#285682}
.basis > div {margin-top:12px}
.basis ul {padding-left:1.4em; margin:5px 0; line-height:1.9}
.analysis {white-space:pre-wrap; line-height:2}
.print-list {display:none}
@media print {.print-list {display:block}}

.report-toolbar {
  display: flex; align-items: center; gap: 10px; flex-wrap: wrap;
  padding: 8px 12px; background: var(--c-surface);
  border: 1px solid var(--c-line); border-radius: var(--r-lg);
  max-width: 1080px; margin: 0 auto;
}
.brief {
  margin-top: 14px;
  background: var(--c-surface);
  border: 1px solid var(--c-line);
  border-radius: var(--r-lg);
  box-shadow: var(--shadow-1);
  padding: 34px 46px 32px;
  max-width: 1080px;
  margin-left: auto; margin-right: auto;
  font-size: 15px;
  line-height: 1.7;
}
.brief-head { padding-bottom: 12px; border-bottom: 2px solid var(--c-primary); }
.brief-head-row { display: flex; justify-content: space-between; align-items: flex-start; gap: 18px; }
.brief-logo { height: 40px; width: auto; flex: 0 0 auto; }
.kicker { font-size: var(--text-xs); letter-spacing: .12em; color: var(--c-muted); }
.brief-head h1 { font-size: 28px; letter-spacing: .01em; margin-top: 4px; line-height: 1.35; }
.period-line { display: flex; align-items: center; gap: 8px; margin-top: 8px; font-size: var(--text-sm); flex-wrap: wrap; }
.period { font-weight: 600; color: var(--c-ink); }
.degradation { margin-top: 12px; }

.sec-title { display: flex; align-items: baseline; gap: 10px; font-size: 19px; margin: 30px 0 10px; }
.sec-no { font-family: var(--font-num); color: var(--c-chart); font-size: var(--text-sm); font-weight: 700; }
.sec-lead { font-size: var(--text-sm); color: var(--c-muted); margin-bottom: 8px; }

.portrait-cards { display: grid; grid-template-columns: repeat(3, 1fr); gap: 12px; }
.p-card { border-radius: var(--r-md); padding: 14px 18px; background: #f7f6f2; }
.p-label { font-size: var(--text-xs); color: var(--c-muted); }
.p-value { font-size: 26px; font-weight: 600; margin-top: 6px; letter-spacing: -0.01em; line-height: 1.3; }
.p-value.text { font-size: 22px; }
.p-value.dept { font-size: 19px; line-height: 1.45; }
.p-sub { margin-top: 4px; }

.summary-line {
  font-size: var(--text-sm); line-height: 1.75; color: var(--c-ink);
  background: #f2f6fb; border-left: 3px solid var(--c-chart);
  padding: 10px 12px; border-radius: var(--r-md); margin-top: 10px;
}
.feature-lines { margin: 8px 0 0; padding-left: 18px; font-size: var(--text-sm); color: var(--c-ink); }
.feature-lines li { margin: 3px 0; }
.cohort-strip { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; margin-bottom: 8px; }

.aggregate-card { border-radius: var(--r-md); padding: 12px 16px; margin-bottom: 10px; background: #f7f6f2; border-left: 3px solid #d3cec3; }
.aggregate-card strong { font-size: var(--text-sm); }
.agg-text { font-size: var(--text-sm); line-height: 1.8; margin: 6px 0; color: var(--c-ink); }

.explore-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(210px, 1fr)); gap: 10px; }
.explore-card { border: 1px dashed var(--c-line-strong); border-radius: var(--r-md); padding: 10px 14px; background: var(--c-surface-soft); }
.explore-card header { display: flex; justify-content: space-between; gap: 8px; align-items: baseline; }
.explore-card p.num { margin-top: 4px; font-size: var(--text-sm); }

.limits { margin: 8px 0 10px; padding-left: 18px; font-size: var(--text-xs); color: var(--c-muted); }
.limits li { margin: 2px 0; line-height: 1.7; }
.mt6 { margin-top: 6px; }
.mt8 { margin-top: 8px; }
.empty-brief { min-height: 320px; }
.empty-title { font-size: 19px; font-weight: 600; margin: 18px 0 8px; }
.empty-body { padding-top: 8px; }

@media (max-width: 980px) {
  .brief { padding: 18px 16px; }
  .portrait-cards { grid-template-columns: 1fr; }
  .brief-head-row { flex-direction: column-reverse; }
  .brief-logo { height: 32px; }
  .brief-head h1 { font-size: 22px; }
}

@media print {
  .report-toolbar { display: none; }
  .brief { border: 0; box-shadow: none; padding: 0; max-width: none; margin: 0; font-size: 10.5pt; line-height: 1.6; }
  .sec-title { break-after: avoid; font-size: 14pt; margin-top: 18pt; }
  .brief-head { display: block; border-bottom: 1.5pt solid #1d3b52; }
  .brief-head h1 { font-size: 20pt; }
  .brief-logo { height: 30pt; }
  .portrait-cards { grid-template-columns: repeat(3, minmax(0, 1fr)); }
  :deep(.change-grid) { grid-template-columns: repeat(4, minmax(0, 1fr)); }
  .p-card, .aggregate-card, .change-grid > *, .voice-quote, .explore-card { break-inside: avoid; }
  .portrait-cards, .explore-grid, :deep(.change-grid) { break-inside: avoid; }
  /* A data-situation note has almost no analysis content; tighten the vertical
   * rhythm so the disclaimer does not spill onto a page of its own. */
  .brief--note .sec-title { margin-top: 10pt; }
  .brief--note .degradation { padding: 6pt 10pt; margin: 8pt 0; }
  .brief--note .limits li { margin: 1pt 0; line-height: 1.45; }
  .brief--note .brief-head { padding-bottom: 6pt; }
  .summary-line { background: #f2f6fb !important; -webkit-print-color-adjust: exact; print-color-adjust: exact; }
  .p-card, .aggregate-card { background: #f7f6f2 !important; -webkit-print-color-adjust: exact; print-color-adjust: exact; }
}
</style>
