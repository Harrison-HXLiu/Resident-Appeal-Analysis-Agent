<script setup lang="ts">
import { computed, onBeforeUnmount, reactive, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { api } from '../api'
import { AbortedError } from '../api/http'
import AsyncBlock from '../components/AsyncBlock.vue'
import ChangeCards from '../components/ChangeCards.vue'
import FeatureDiff from '../components/FeatureDiff.vue'
import IssueBarChart from '../components/IssueBarChart.vue'
import {
  cityOf, ensureMeta, fmtInt, fmtPct, fmtPct2, fmtPP, levelLabel, meta, quarterLabel,
} from '../state/meta'
import type { CityQuarterRow, FactPack } from '../types'

const route = useRoute()
const router = useRouter()

const cityId = computed(() => String(route.params.cityId ?? ''))
const quarterParam = computed(() => String(route.params.quarter ?? 'latest'))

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
const level = computed(() => levelLabel(pack.value?.level))
const title = computed(() => {
  if (!pack.value) return ''
  return `${pack.value.city.city_name}居民政策诉求季度简报`
})

const sortedQuarters = computed(() => {
  const rows = [...quarters.value]
  rows.sort((a, b) => String(b.quarter).localeCompare(String(a.quarter)))
  return rows
})

const usableQuarters = computed(() => sortedQuarters.value.filter((r) => String(r.level ?? '') !== 'NO_DATA'))

const yearOptions = computed(() => {
  const ys = new Set<string>()
  for (const q of usableQuarters.value) ys.add(String(q.quarter).slice(0, 4))
  return [...ys].sort((a, b) => b.localeCompare(a))
})

const currentYear = computed(() => (/^\d{4}-Q[1-4]$/.test(quarterParam.value) ? quarterParam.value.slice(0, 4) : (yearOptions.value[0] ?? '')))

const quarterOptions = computed(() =>
  usableQuarters.value
    .filter((r) => String(r.quarter).startsWith(currentYear.value + '-'))
    .map((r) => ({ value: String(r.quarter), label: quarterLabel(String(r.quarter)) }))
    .sort((a, b) => b.value.localeCompare(a.value))
)

function pickQuarter(): string | null {
  const rows = usableQuarters.value
  return rows.length ? String(rows[0].quarter) : null
}

async function resolveAndLoad() {
  ac?.abort()
  const abc = new AbortController()
  ac = abc
  error.value = ''
  errorStatus.value = 0
  noQuarter.value = false
  autoPicked.value = false
  loading.value = true
  try {
    await ensureMeta()
    if (!quarters.value.length || quarters.value[0]?.reporting_city_id !== cityId.value) {
      resolving.value = true
      const qr = await api.cityQuarters(cityId.value, { signal: abc.signal })
      quarters.value = qr.data ?? []
      resolving.value = false
    }
    let target = quarterParam.value
    if (!/^\d{4}-Q[1-4]$/.test(target)) {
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
    const r = await api.factPack(cityId.value, target, { signal: abc.signal })
    if (abc.signal.aborted) return
    pack.value = r.data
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
  if (!q) return
  router.push(`/report/${cityId.value}/${q}`)
}
function onYearPick(ev: Event) {
  const y = (ev.target as HTMLSelectElement).value
  const q = usableQuarters.value.find((r) => String(r.quarter).startsWith(y + '-'))
  if (q) switchQuarter(String(q.quarter))
}
function switchCity(id: string) {
  if (!id) return
  router.push(`/report/${id}/latest`)
}
function back() {
  router.push('/')
}

/* ---- section content ---- */

const cards = computed(() => pack.value?.part1_profile?.cards ?? [])

const topIssues = computed(() => {
  const p = pack.value?.part2_top_issues
  if (!p || p.status !== 'AVAILABLE') return null
  return p
})

const issueItems = computed(() => (topIssues.value?.items ?? []).slice(0, 10))

const issueLead = computed(() => {
  const items = (topIssues.value?.items ?? []).slice(0, 3)
  if (items.length < 3) return ''
  return `本季最集中：${items.map((x) => x.l2_name).join('、')}`
})

const issueSummary = computed(() => {
  const p = topIssues.value
  if (!p) return ''
  // Always derive the combined share from raw counts; summing already-rounded
  // percentages can drift by 0.01pp (9.82+4.70+3.73=18.25 vs 132/723=18.26).
  const items = p.items.slice(0, 3)
  const denom = p.denominator ?? 0
  if (!items.length || !denom) return p.summary_sentence ?? ''
  const sum = items.reduce((s, x) => s + x.messages, 0)
  const parts = items.map((x) => `${x.l2_name}（${((x.messages / denom) * 100).toFixed(2)}%）`).join('、')
  return `本期诉求最集中于${parts}，前三项合计占已成功分类诉求的${((sum / denom) * 100).toFixed(2)}%。`
})

const featurePart = computed(() => pack.value?.part3_features ?? null)

const featureStat = computed(() => featurePart.value?.primary_statistic_id ?? 'A_fixed_five_equal_weight')

const featureCohort = computed(() => {
  const part = featurePart.value
  if (!part?.reference_cohorts) return null
  return part.reference_cohorts[featureStat.value] ?? null
})

const featureItems = computed(() => featurePart.value?.items ?? [])

const featureLines = computed(() =>
  featureItems.value.map((it) => {
    const s = it.statistics?.[featureStat.value]
    if (!s) return ''
    const cmp = s.comparability_status && s.comparability_status !== 'comparable' ? '（不可比：' + s.comparability_status + '）' : ''
    return `「${it.l2_name}」本市 ${fmtPct2(it.city_share * 100)}%，参考均值 ${fmtPct2(s.reference_share * 100)}%，差异 ${fmtPP(s.delta_pp)}${cmp}`
  })
)

const casesPart = computed(() => pack.value?.part4_cases ?? null)
const changesPart = computed(() => pack.value?.part5_changes ?? null)

const periodCoverageText = computed(() => {
  const cov = pack.value?.period?.coverage as
    | { observed_days?: number; quarter_days?: number; observed_days_ratio?: number; complete?: boolean }
    | undefined
  if (!cov) return ''
  const days = cov.observed_days ?? null
  const ratio = cov.observed_days_ratio
  return `观测 ${days ?? '—'} 天${ratio !== undefined ? `（${(ratio * 100).toFixed(1)}%）` : ''}`
})

const quarterComplete = computed(() => {
  const cov = pack.value?.period?.coverage as { complete?: boolean; observed_days_ratio?: number } | undefined
  if (!cov) return true
  if (cov.complete === false) return false
  if (cov.observed_days_ratio !== undefined && cov.observed_days_ratio < 0.6) return false
  return true
})

const featureLowSupport = computed(() => {
  const part = featurePart.value
  if (!part || part.status !== 'AVAILABLE') return [] as string[]
  return (part.items ?? [])
    .filter((it) => {
      const s = it.statistics?.[featureStat.value]
      return s?.sample_support?.low_support
    })
    .map((it) => it.l2_name)
})

const cohortIncludesTarget = computed(() =>
  (featureCohort.value?.used ?? []).some((u) => u.city_id === (pack.value?.city.city_id ?? ''))
)

const cohortNames = computed(() => {
  const used = featureCohort.value?.used ?? []
  const names = used.map((u) => u.city_name).filter(Boolean)
  return names.length ? names.join('、') : '见事实包'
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
  FEATURE_UNAVAILABLE: '特色议题不可用（参考队列条件不足）',
  DEPARTMENT_UNAVAILABLE: '主要回复部门不可用',
  INSUFFICIENT_SAMPLE: '样本不足（仅描述性呈现）',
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
          <option v-for="q in quarterOptions" :key="q.value" :value="q.value">{{ q.label }}</option>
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
      导出完成 · {{ exportState.bytes.toLocaleString() }} 字节 · sha256 <code>{{ exportState.sha.slice(0, 16) }}…</code>（任务 {{ exportState.taskId.slice(0, 8) }}…）
    </p>

    <AsyncBlock :loading="loading || resolving" :error="error" :min-height="420">
      <template #retry>
        <button class="btn small" @click="resolveAndLoad">重试</button>
      </template>

      <!-- no quarter state -->
      <article v-if="noQuarter" class="brief empty-brief">
        <header class="brief-head">
          <div>
            <p class="kicker">{{ cityInfo?.reporting_province ?? '' }}<template v-if="cityInfo?.reporting_region"> · {{ cityInfo.reporting_region }}</template></p>
            <h1>{{ cityInfo?.reporting_city_name ?? cityId }} · 季度简报</h1>
          </div>
        </header>
        <div class="empty-body">
          <p class="empty-title">该城市暂无可生成简报的季度数据</p>
          <p class="muted">
            该城市记录缺少有效发帖日期，无法归属到任何自然季度，因此不生成季度简报，也不虚构季度归属。
          </p>
          <p class="muted small" v-if="cityInfo">
            城市累计记录 {{ fmtInt(cityInfo.messages) }} 条（主题成功分类 {{ fmtInt(cityInfo.topic_ok_rows) }} 条），可在城市分析页查看。
          </p>
          <div class="row" style="gap: 10px; margin-top: 12px">
            <router-link class="btn small" to="/cities">打开城市分析</router-link>
            <button class="btn small ghost" @click="back">返回全国地图</button>
          </div>
        </div>
      </article>

      <article v-else-if="pack" class="brief">
        <header class="brief-head report-section">
          <p class="kicker">{{ pack.city.province }}<template v-if="pack.city.region"> · {{ pack.city.region }}</template></p>
          <h1>{{ title }}</h1>
          <p class="period-line">
            <span class="period num">{{ pack.period.label }}</span>
            <span class="chip" :class="level.cls">{{ level.text }}</span>
            <span v-if="periodCoverageText" class="chip">{{ periodCoverageText }}</span>
            <span v-if="!quarterComplete" class="chip warn">季度观测不完整</span>
            <span v-if="autoPicked" class="chip info">自动选择最近有数据季度</span>
            <span v-if="!pack.full_report_available && pack.level !== 'COMPLETE'" class="chip warn">非完整报告</span>
          </p>
        </header>

        <p v-if="pack.degradations?.length" class="note warn small report-section degradation">
          降级说明：{{ pack.degradations.map(degradationLabel).join('；') }}。本简报按实际数据就绪等级呈现，不生成虚构内容。
        </p>

        <!-- 1. 城市画像 -->
        <section class="report-section">
          <h2 class="sec-title"><span class="sec-no">01</span>城市画像</h2>
          <div class="portrait-cards">
            <article v-for="c in cards" :key="c.key" class="p-card">
              <p class="p-label">{{ c.label }}</p>
              <p class="p-value" :class="{ num: typeof c.value === 'number', text: typeof c.value !== 'number', dept: c.key === 'main_department' }">
                <template v-if="c.value === null || c.value === undefined || c.value === ''">不可用</template>
                <template v-else>{{ typeof c.value === 'number' ? fmtInt(c.value) : c.value }}<span v-if="c.unit" class="p-unit">{{ c.unit }}</span></template>
              </p>
              <p v-if="c.key === 'total_messages' && c.definition" class="p-sub tiny muted">{{ c.definition }}</p>
              <p v-else-if="c.key === 'period'" class="p-sub tiny muted">观测 {{ c.observed ?? (pack.period.observed_start + ' 至 ' + pack.period.observed_end) }}</p>
              <p v-else-if="c.key === 'main_department'" class="p-sub tiny muted">
                <template v-if="c.value">
                  {{ c.category_label ?? '' }}<template v-if="c.messages"> · {{ fmtInt(c.messages) }} 条（{{ fmtPct(c.share_pct) }}）</template>
                </template>
                <template v-else>该季度无可用回复部门记录</template>
              </p>
            </article>
            <article v-if="!cards.length" class="p-card">
              <p class="p-label">城市画像</p>
              <p class="p-value">不可用</p>
            </article>
          </div>
          <p class="tiny muted mt8">画像卡口径：诉求总量为当前身份记录数；时段为自然季度；部门为「主要回复部门」（回复部门口径，不代表实际承办部门）。</p>
        </section>

        <!-- 2. 最关注的十大问题 -->
        <section class="report-section">
          <h2 class="sec-title"><span class="sec-no">02</span>最关注的十大问题</h2>
          <template v-if="topIssues && issueItems.length">
            <p v-if="issueLead" class="sec-lead">{{ issueLead }}</p>
            <IssueBarChart :items="issueItems" :denominator="topIssues.denominator ?? 0" />
            <p v-if="issueSummary" class="summary-line">{{ issueSummary }}</p>
            <p v-if="topIssues.warning" class="note warn small">{{ topIssues.warning }}</p>
            <p class="tiny muted mt6">
              占比分母为本季度主题成功分类记录（{{ fmtInt(topIssues.denominator) }} 条）；横轴为占比，自 0 起始，十项共用同一尺度。
              不足十项时展示实际有效议题（当前 {{ topIssues.items?.length ?? 0 }} 项）。
            </p>
          </template>
          <p v-else class="note small">
            {{ topIssues?.warning ?? '该季度议题数据不可用或样本不足，未生成十大问题排名。' }}
          </p>
        </section>

        <!-- 3. 本市特色 -->
        <section class="report-section">
          <h2 class="sec-title"><span class="sec-no">03</span>本市特色</h2>
          <template v-if="featurePart && featurePart.status === 'AVAILABLE' && featureItems.length">
            <p class="sec-lead">柱长为该市议题占比，虚线为参考均值；柱越过虚线即高于参考平均。</p>
            <FeatureDiff
              :items="featureItems"
              :statistic-id="featureStat"
              :cohort-label="`参考均值（${featureCohort?.actual_city_count ?? featureCohort?.reference_city_count ?? 0} 城等权）`"
              :cohort-count="featureCohort?.actual_city_count ?? featureCohort?.reference_city_count ?? 0"
            />
            <ul class="feature-lines">
              <li v-for="(line, i) in featureLines" :key="i">{{ line }}</li>
            </ul>
            <div class="cohort-strip">
              <span class="chip" :class="featureCohort?.reference_quality_status === 'PARTIAL_COHORT' ? 'warn' : 'info'">
                参考均值集合 · {{ featureCohort?.actual_city_count ?? featureCohort?.reference_city_count ?? '—' }} 城等权（{{ cohortIncludesTarget ? '含本市' : '不含本市' }}）
              </span>
              <span class="tiny muted">
                政策：固定五城等权 · 计划 {{ featureCohort?.planned_city_count ?? 5 }} 城 · 实际
                {{ featureCohort?.actual_city_count ?? featureCohort?.reference_city_count ?? '—' }} 城
                <template v-if="featureCohort?.reference_quality_status === 'PARTIAL_COHORT'">（部分队列，未按完整五城呈现）</template>
              </span>
              <span class="chip warn tiny">候选参考口径 · 甲方尚未批准</span>
            </div>
            <p class="tiny muted mt6">
              差异 = 本市占比 − 参考均值（各议题使用自身参考均值）；参考城市：{{ cohortNames }}。
              仅展示达到本市最小样本且差值显著为正的议题；单个议题的参考城数可能少于队列城数（该议题在部分参考城市无记录），
              以逐议题实际参与数为准；参考集合中单城条数低于支持阈值时，参考均值仅作方向性参考。
            </p>
            <p v-if="featureLowSupport.length" class="note warn small mt6">
              参考支持受限：{{ featureLowSupport.join('、') }} 在参考城市中条数低于最小支持阈值（10 条/城），
              对应虚线位置噪声较大，请勿据此作强结论。
            </p>
          </template>
          <p v-else class="note small">
            {{ featurePart?.warning ?? '参考队列未达最小样本或本季度不可比，未生成特色议题分析。' }}
          </p>
        </section>

        <!-- 4. 典型市民声音 -->
        <section class="report-section">
          <h2 class="sec-title"><span class="sec-no">04</span>典型市民声音</h2>
          <template v-if="casesPart && casesPart.cases && casesPart.cases.length">
            <blockquote v-for="(c, i) in casesPart.cases" :key="i" class="voice-quote">
              <p>{{ c.text }}</p>
              <footer class="tiny muted">—— 已授权脱敏摘录 · {{ c.topic_name ?? '' }}</footer>
            </blockquote>
          </template>
          <template v-else-if="casesPart && casesPart.aggregate_descriptions && casesPart.aggregate_descriptions.length">
            <p class="sec-lead">本期未获展示授权的居民原声，以下为基于真实统计的议题摘要（非居民原话）。</p>
            <article v-for="(d, i) in casesPart.aggregate_descriptions.slice(0, 3)" :key="i" class="aggregate-card">
              <header class="row" style="justify-content: space-between">
                <strong>{{ d.topic_name }}</strong>
                <span class="chip tiny">统计摘要</span>
              </header>
              <p class="agg-text">{{ d.text }}</p>
              <p class="tiny muted">{{ d.source_description ?? '议题级聚合描述，不含任何具体居民信息。' }}</p>
            </article>
          </template>
          <p v-else class="note small">{{ casesPart?.reason ?? '该季度未提供案例内容。' }}</p>
          <p class="tiny muted mt6">
            受控案例候选 {{ casesPart?.candidate_count ?? 0 }} 条，获准展示 {{ casesPart?.cases?.length ?? 0 }} 条；
            直接引用居民原话需逐条复核与展示授权，本轮未获得。
          </p>
        </section>

        <!-- 5. 本季变化 -->
        <section class="report-section">
          <h2 class="sec-title"><span class="sec-no">05</span>本季变化</h2>
          <template v-if="changesPart && changesPart.status === 'AVAILABLE' && changesPart.items.length">
            <p class="sec-lead">较上季（{{ changesPart.previous_quarter_label ?? changesPart.previous_quarter }}）议题占比变动（百分点）。</p>
            <ChangeCards :items="changesPart.items" />
            <p v-if="changesPart.comparability?.coverage_warning" class="note warn small mt8">
              {{ String(changesPart.comparability.coverage_warning) }}
            </p>
            <p class="tiny muted mt8">
              {{ String(changesPart.comparability?.note ?? '占比变化仅代表议题结构变化，不代表治理成效或问题严重程度。') }}
            </p>
          </template>
          <p v-else class="note small">
            {{ changesPart?.status === 'NO_COMPARABLE_QUARTER' ? '无上一可比季度（首季或上季不可比），本部分留空。' : '该季度变化数据不可用。' }}
          </p>
        </section>

        <footer class="brief-foot report-section">
          <h3 class="notes-title">研究说明与数据限制</h3>
          <ul class="limits">
            <li v-for="(l, i) in pack.limitations" :key="i">{{ l }}</li>
          </ul>
          <p class="tiny muted">
            数据绑定：{{ pack.binding.release_id }} · {{ pack.binding.statistics_version }} · {{ pack.binding.taxonomy_version }} ·
            模板 {{ pack.binding.template_version ?? '—' }} · 事实哈希 {{ ((pack.facts_hash_stable ?? pack.facts_hash) ?? '').slice(0, 12) }}…
          </p>
          <p class="tiny muted">本简报为研究候选版本，人工质量验证尚未完成，不构成官方结论。</p>
          <p class="print-foot tiny muted">全国居民诉求研究平台 · 研究候选版本 · 数据版本 {{ pack.binding.release_id }}</p>
        </footer>
      </article>
    </AsyncBlock>
  </div>
</template>

<style scoped>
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
.kicker { font-size: var(--text-xs); letter-spacing: .12em; color: var(--c-muted); }
.brief-head h1 { font-size: 28px; letter-spacing: .01em; margin-top: 4px; line-height: 1.35; }
.period-line { display: flex; align-items: center; gap: 8px; margin-top: 8px; font-size: var(--text-sm); flex-wrap: wrap; }
.period { font-weight: 600; color: var(--c-ink); }
.degradation { margin-top: 12px; }

.sec-title {
  display: flex; align-items: baseline; gap: 10px;
  font-size: 19px; margin: 30px 0 10px;
}
.sec-no { font-family: var(--font-num); color: var(--c-chart); font-size: var(--text-sm); font-weight: 700; }
.sec-lead { font-size: var(--text-sm); color: var(--c-muted); margin-bottom: 8px; }

.portrait-cards { display: grid; grid-template-columns: repeat(3, 1fr); gap: 12px; }
.p-card { border-radius: var(--r-md); padding: 14px 18px; background: #f7f6f2; }
.p-label { font-size: var(--text-xs); color: var(--c-muted); }
.p-value { font-size: 26px; font-weight: 600; margin-top: 6px; letter-spacing: -0.01em; line-height: 1.3; }
.p-value.text { font-size: 22px; }
.p-value.dept { font-size: 19px; line-height: 1.45; }
.p-unit { font-size: var(--text-sm); font-weight: 400; color: var(--c-muted); margin-left: 4px; }
.p-sub { margin-top: 4px; }

.summary-line {
  font-size: var(--text-sm); line-height: 1.75; color: var(--c-ink);
  background: #f2f6fb; border-left: 3px solid var(--c-chart);
  padding: 10px 12px; border-radius: var(--r-md); margin-top: 10px;
}

.feature-lines { margin: 8px 0 0; padding-left: 18px; font-size: var(--text-sm); color: var(--c-ink); }
.feature-lines li { margin: 3px 0; }
.cohort-strip { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; margin-top: 8px; }

.voice-quote { margin: 0 0 12px; padding: 12px 16px; border-left: 3px solid var(--c-chart); background: #f7f6f2; border-radius: var(--r-md); }
.aggregate-card { border-radius: var(--r-md); padding: 12px 16px; margin-bottom: 10px; background: #f7f6f2; border-left: 3px solid #d3cec3; }
.aggregate-card strong { font-size: var(--text-sm); }
.agg-text { font-size: var(--text-sm); line-height: 1.8; margin: 6px 0; color: var(--c-ink); }

.brief-foot { margin-top: 30px; border-top: 1px solid var(--c-line); padding-top: 12px; }
.notes-title { font-size: var(--text-sm); color: var(--c-ink); margin-bottom: 6px; }
.limits { margin: 8px 0 10px; padding-left: 18px; font-size: var(--text-xs); color: var(--c-muted); }
.limits li { margin: 2px 0; line-height: 1.7; }
.mt6 { margin-top: 6px; }
.mt8 { margin-top: 8px; }
.empty-brief { min-height: 320px; }
.empty-title { font-size: 19px; font-weight: 600; margin: 18px 0 8px; }
.empty-body { padding-top: 8px; }
.print-foot { display: none; }

@media (max-width: 980px) {
  .brief { padding: 18px 16px; }
  .portrait-cards { grid-template-columns: 1fr; }
  .brief-head h1 { font-size: 22px; }
}

@media print {
  .report-toolbar { display: none; }
  .brief { border: 0; box-shadow: none; padding: 0; max-width: none; margin: 0; font-size: 10.5pt; line-height: 1.6; }
  .sec-title { break-after: avoid; font-size: 14pt; margin-top: 18pt; }
  .brief-head { display: block; border-bottom: 1.5pt solid #1d3b52; }
  .brief-head h1 { font-size: 20pt; }
  .portrait-cards { grid-template-columns: repeat(3, minmax(0, 1fr)); }
  :deep(.change-grid) { grid-template-columns: repeat(4, minmax(0, 1fr)); }
  .p-card, .aggregate-card, .change-grid > *, .voice-quote { break-inside: avoid; }
  .notes-title { color: #22313d; }
  .print-foot { display: block; margin-top: 8pt; }
  .summary-line { background: #f2f6fb !important; -webkit-print-color-adjust: exact; print-color-adjust: exact; }
  .p-card, .aggregate-card { background: #f7f6f2 !important; -webkit-print-color-adjust: exact; print-color-adjust: exact; }
}
</style>
