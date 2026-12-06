<script setup lang="ts">
import { computed, onBeforeUnmount, reactive, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { api } from '../api'
import { AbortedError } from '../api/http'
import AsyncBlock from '../components/AsyncBlock.vue'
import BarList from '../components/BarList.vue'
import ChangeCards from '../components/ChangeCards.vue'
import FeatureDiff from '../components/FeatureDiff.vue'
import {
  cityName, cityOf, ensureMeta, fmtInt, fmtPct, fmtPP, levelLabel, meta, quarterLabel,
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
const resolving = ref(false)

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

function pickQuarter(): string | null {
  const rows = sortedQuarters.value
  if (!rows.length) return null
  const usable = rows.find((r) => String(r.level ?? '') !== 'NO_DATA') ?? rows[0]
  return String(usable.quarter)
}

async function resolveAndLoad() {
  ac?.abort()
  const abc = new AbortController()
  ac = abc
  error.value = ''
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
      if (!picked) throw new Error('该城市暂无可生成报告的季度')
      target = picked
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
    const msg = (e as { status?: number; message?: string }).message ?? String(e)
    error.value = (e as { status?: number }).status === 404 ? '未找到该城市季度的报告数据' : msg || '报告加载失败'
  } finally {
    resolving.value = false
    if (!abc.signal.aborted) loading.value = false
  }
}

watch([cityId, quarterParam], resolveAndLoad, { immediate: true })

function switchQuarter(q: string) {
  router.push(`/report/${cityId.value}/${q}`)
}

function switchCity(id: string) {
  if (!id) return
  router.push(`/report/${id}/latest`)
}

function back() {
  router.push('/')
}

/* ---- section content helpers ---- */

const cards = computed(() => pack.value?.part1_profile?.cards ?? [])

const topIssues = computed(() => {
  const p = pack.value?.part2_top_issues
  if (!p || p.status !== 'AVAILABLE') return null
  return p
})

const issueItems = computed(() =>
  (topIssues.value?.items ?? []).slice(0, 10).map((it) => ({
    id: it.l2_id,
    name: it.l2_name,
    value: it.messages,
    sharePct: it.share_pct,
  }))
)

const issueSummary = computed(() => {
  const items = topIssues.value?.items ?? []
  if (items.length < 3) return ''
  const [a, b, c] = items
  return `本期最集中的三类议题为「${a.l2_name}」（${a.share_pct.toFixed(2)}%）、「${b.l2_name}」（${b.share_pct.toFixed(2)}%）与「${c.l2_name}」（${c.share_pct.toFixed(2)}%），合计占已成功分类诉求的 ${(a.share_pct + b.share_pct + c.share_pct).toFixed(2)}%。`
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
    const cmp = s.comparability_status && s.comparability_status !== 'comparable' ? `（不可比：${s.comparability_status}）` : ''
    return `「${it.l2_name}」本市占比 ${(it.city_share * 100).toFixed(2)}%，参考均值 ${(s.reference_share * 100).toFixed(2)}%，差异 ${fmtPP(s.delta_pp)}${cmp}`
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
  DESCRIPTIVE_ONLY: '描述性报告（无对比结论）',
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
      <div class="row grow wrap" style="gap: 10px">
        <select class="select" :value="quarterParam" @change="switchQuarter(($event.target as HTMLSelectElement).value)" aria-label="切换季度">
          <option v-for="q in sortedQuarters" :key="q.quarter" :value="q.quarter">
            {{ quarterLabel(String(q.quarter)) }}{{ q.level === 'NO_DATA' ? '（无数据）' : '' }}
          </option>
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
        <button class="btn small" @click="printPage">打印 / PDF</button>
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

      <article v-if="pack" class="brief">
        <header class="brief-head report-section">
          <div class="head-left">
            <p class="kicker">{{ pack.city.province }} · {{ pack.city.region }}</p>
            <h1>{{ title }}</h1>
            <p class="period-line">
              <span class="num">{{ pack.period.label }}</span>
              <span class="chip" :class="level.cls">{{ level.text }}</span>
              <span v-if="periodCoverageText" class="chip">{{ periodCoverageText }}</span>
              <span v-if="!pack.full_report_available && pack.level !== 'COMPLETE'" class="chip warn">非完整报告</span>
            </p>
          </div>
          <dl class="head-meta">
            <div><dt>数据版本</dt><dd class="tiny">{{ pack.binding.release_id }}</dd></div>
            <div><dt>统计口径</dt><dd class="tiny">{{ pack.binding.statistics_version }}</dd></div>
            <div><dt>报告编号</dt><dd class="tiny num">{{ (pack.report_id ?? '').slice(-12) }}</dd></div>
          </dl>
        </header>

        <p v-if="pack.degradations?.length" class="note warn small report-section">
          降级说明：{{ pack.degradations.map(degradationLabel).join('；') }}。本简报按实际数据就绪等级呈现，不生成虚构内容。
        </p>

        <!-- 1. 城市画像 -->
        <section class="report-section">
          <h2 class="sec-title"><span class="sec-no">01</span>城市画像</h2>
          <div class="portrait-cards">
            <article v-for="c in cards" :key="c.key" class="p-card">
              <p class="p-label">{{ c.label }}</p>
              <p class="p-value num">
                {{ typeof c.value === 'number' ? fmtInt(c.value) : c.value }}<span v-if="c.unit" class="p-unit">{{ c.unit }}</span>
              </p>
              <p v-if="c.key === 'total_messages' && c.definition" class="p-sub tiny muted">{{ c.definition }}</p>
              <p v-else-if="c.key === 'period'" class="p-sub tiny muted">观测 {{ c.observed ?? pack.period.observed_start + ' 至 ' + pack.period.observed_end }}</p>
              <p v-else-if="c.key === 'main_department'" class="p-sub tiny muted">
                {{ c.category_label ?? '' }}<template v-if="c.messages"> · {{ fmtInt(c.messages) }} 条（{{ fmtPct(c.share_pct) }}）</template>
              </p>
            </article>
            <article v-if="!cards.length" class="p-card">
              <p class="p-label">城市画像</p>
              <p class="p-value">不可用</p>
              <p class="p-sub tiny muted">{{ pack.sections_status?.profile === 'unavailable' ? '该季度无可用记录' : '画像数据缺失' }}</p>
            </article>
          </div>
          <p class="tiny muted mt6">画像卡口径：诉求总量为当前身份记录数；时段为自然季度；部门为“主要回复部门”（回复部门口径，不代表实际承办部门）。</p>
        </section>

        <!-- 2. 最关注十大问题 -->
        <section class="report-section">
          <h2 class="sec-title"><span class="sec-no">02</span>最关注十大问题</h2>
          <template v-if="topIssues && issueItems.length">
            <div class="two-col">
              <BarList :items="issueItems" />
              <div class="side-facts">
                <p class="summary-line">{{ issueSummary }}</p>
                <dl class="mini-facts">
                  <div><dt>占比分母</dt><dd class="num">{{ fmtInt(topIssues.denominator) }}</dd></div>
                  <div><dt>分母口径</dt><dd class="tiny muted">{{ topIssues.denominator_definition ?? '主题分类成功记录' }}</dd></div>
                </dl>
                <p v-if="topIssues.warning" class="note warn small">{{ topIssues.warning }}</p>
              </div>
            </div>
          </template>
          <p v-else class="note small">
            {{ topIssues?.warning ?? '该季度议题数据不可用或样本不足，未生成十大问题排名。' }}
          </p>
          <p class="tiny muted mt6">议题占比分母与事实包一致，前端不重新归一化；不足十项时展示实际有效议题。</p>
        </section>

        <!-- 3. 本市特色 -->
        <section class="report-section">
          <h2 class="sec-title"><span class="sec-no">03</span>本市特色</h2>
          <template v-if="featurePart && featurePart.status === 'AVAILABLE' && featureItems.length">
            <div class="cohort-strip">
              <span class="chip" :class="featureCohort?.reference_quality_status === 'PARTIAL_COHORT' ? 'warn' : 'info'">
                {{ featureCohort?.label ?? '参考均值' }}
              </span>
              <span class="tiny muted">
                计划 {{ featureCohort?.planned_city_count ?? 5 }} 城 · 实际参与
                {{ featureCohort?.actual_city_count ?? featureCohort?.reference_city_count ?? '—' }} 城
                <template v-if="featureCohort?.reference_quality_status === 'PARTIAL_COHORT'">（部分队列 PARTIAL_COHORT，未按完整五城均值呈现）</template>
              </span>
              <span class="chip warn tiny">候选参考口径 · 甲方尚未批准</span>
            </div>
            <FeatureDiff
              :items="featureItems"
              :statistic-id="featureStat"
              :cohort-label="featureCohort?.label ?? '参考均值'"
              :cohort-count="featureCohort?.actual_city_count ?? featureCohort?.reference_city_count ?? 0"
            />
            <ul class="feature-lines">
              <li v-for="(line, i) in featureLines" :key="i">{{ line }}</li>
            </ul>
            <p class="tiny muted mt6">
              差异 = 本市占比 − 参考均值；每个议题使用其自身参考均值（虚线）。参考集合
              {{ (featureCohort?.reference_city_ids ?? []).length ? '：' + (featureCohort?.reference_city_ids ?? []).join(' / ') : '见事实包' }}；
              仅当差值最显著且满足最小样本时展示，无可比条件时不强行输出结论。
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
            <div class="aggregate-tags">
              <span class="chip info">聚合议题摘要</span>
              <span class="tiny muted">基于真实统计的议题概述，<b>不是</b>居民原话；真实脱敏原声待逐条复核与展示授权。</span>
            </div>
            <article v-for="(d, i) in casesPart.aggregate_descriptions.slice(0, 2)" :key="i" class="aggregate-card">
              <header class="row" style="justify-content: space-between">
                <strong>{{ d.topic_name }}</strong>
                <span class="chip tiny">{{ d.review_status ?? 'AGGREGATE_STAT_ONLY' }}</span>
              </header>
              <p class="agg-text">{{ d.text }}</p>
              <p class="tiny muted">{{ d.source_description ?? '议题级聚合描述，不含任何具体居民信息。' }}</p>
            </article>
            <p class="note small mt6">{{ casesPart.reason }}</p>
          </template>
          <p v-else class="note small">{{ casesPart?.reason ?? '该季度未提供案例内容。' }}</p>
          <p class="tiny muted mt6">
            当前状态：{{ casesPart?.status ?? '—' }}；受控案例候选 {{ casesPart?.candidate_count ?? 0 }} 条，获准展示 {{ casesPart?.cases?.length ?? 0 }} 条。
          </p>
        </section>

        <!-- 5. 本季变化 -->
        <section class="report-section">
          <h2 class="sec-title"><span class="sec-no">05</span>本季变化</h2>
          <template v-if="changesPart && changesPart.status === 'AVAILABLE' && changesPart.items.length">
            <ChangeCards :items="changesPart.items" />
            <p class="tiny muted mt6">
              对比 {{ changesPart.previous_quarter_label ?? changesPart.previous_quarter }}；
              {{ String(changesPart.comparability?.note ?? '占比变化仅代表议题结构变化，不代表治理成效。') }}
            </p>
          </template>
          <p v-else class="note small">
            {{ changesPart?.status === 'NO_COMPARABLE_QUARTER' ? '无上一可比季度（首季或上季不可比），本部分留空。' : '该季度变化数据不可用。' }}
          </p>
        </section>

        <footer class="brief-foot report-section">
          <h3 class="tiny muted">研究限制</h3>
          <ul class="limits">
            <li v-for="(l, i) in pack.limitations" :key="i">{{ l }}</li>
          </ul>
          <p class="tiny muted">
            数据绑定：{{ pack.binding.release_id }} · {{ pack.binding.statistics_version }} · {{ pack.binding.taxonomy_version }} ·
            模板 {{ pack.binding.template_version ?? '—' }} · 事实哈希 {{ (pack.facts_hash ?? '').slice(0, 12) }}…
          </p>
          <p class="tiny muted">本简报为研究候选版本（{{ pack.data_status ?? 'candidate_pending_approval' }}），人工验证状态 PENDING_MANUAL_VALIDATION，不构成官方结论。</p>
        </footer>
      </article>
    </AsyncBlock>
  </div>
</template>

<style scoped>
.report-toolbar {
  display: flex; align-items: center; gap: 10px; flex-wrap: wrap;
  padding: 10px 12px; background: var(--c-surface);
  border: 1px solid var(--c-line); border-radius: var(--r-lg);
}
.brief {
  margin-top: 14px;
  background: var(--c-surface);
  border: 1px solid var(--c-line);
  border-radius: var(--r-lg);
  box-shadow: var(--shadow-1);
  padding: 28px 34px 30px;
  max-width: 1080px;
  margin-left: auto; margin-right: auto;
}
.brief-head {
  display: flex; justify-content: space-between; gap: 24px; flex-wrap: wrap;
  border-bottom: 2px solid var(--c-primary);
  padding-bottom: 14px;
}
.kicker { font-size: var(--text-xs); letter-spacing: .08em; color: var(--c-muted); }
.brief-head h1 { font-size: 26px; letter-spacing: .01em; margin-top: 2px; }
.period-line { display: flex; align-items: center; gap: 8px; margin-top: 8px; font-size: var(--text-sm); }
.head-meta { display: flex; gap: 18px; margin: 0; align-items: flex-end; }
.head-meta dt { font-size: var(--text-2xs); color: var(--c-faint); }
.head-meta dd { margin: 2px 0 0; max-width: 220px; word-break: break-all; }

.sec-title {
  display: flex; align-items: baseline; gap: 10px;
  font-size: var(--text-lg); margin: 26px 0 12px;
  padding-bottom: 6px; border-bottom: 1px solid var(--c-line);
}
.sec-no { font-family: var(--font-num); color: var(--c-chart); font-size: var(--text-sm); }

.portrait-cards { display: grid; grid-template-columns: repeat(3, 1fr); gap: 12px; }
.p-card { border: 1px solid var(--c-line); border-radius: var(--r-md); padding: 14px 16px; background: var(--c-surface-soft); }
.p-label { font-size: var(--text-xs); color: var(--c-muted); }
.p-value { font-size: 28px; font-weight: 600; margin-top: 4px; letter-spacing: -0.01em; }
.p-unit { font-size: var(--text-sm); font-weight: 400; color: var(--c-muted); margin-left: 4px; }
.p-sub { margin-top: 4px; }

.two-col { display: grid; grid-template-columns: minmax(0, 1.15fr) minmax(0, 1fr); gap: 22px; }
.side-facts { display: flex; flex-direction: column; gap: 12px; }
.summary-line { font-size: var(--text-sm); line-height: 1.75; color: var(--c-ink); background: var(--c-info-bg); border-left: 3px solid var(--c-chart); padding: 10px 12px; border-radius: var(--r-md); }
.mini-facts { display: flex; gap: 26px; margin: 0; }
.mini-facts dt { font-size: var(--text-2xs); color: var(--c-faint); }
.mini-facts dd { margin: 2px 0 0; }

.cohort-strip { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; margin-bottom: 8px; }
.feature-lines { margin: 8px 0 0; padding-left: 18px; font-size: var(--text-sm); color: var(--c-ink); }
.feature-lines li { margin: 3px 0; }

.voice-quote { margin: 0 0 12px; padding: 12px 16px; border-left: 3px solid var(--c-chart); background: var(--c-surface-soft); border-radius: var(--r-md); }
.aggregate-tags { display: flex; align-items: baseline; gap: 10px; flex-wrap: wrap; margin-bottom: 8px; }
.aggregate-card { border: 1px dashed var(--c-line-strong); border-radius: var(--r-md); padding: 12px 14px; margin-bottom: 10px; }
.agg-text { font-size: var(--text-sm); line-height: 1.8; margin: 6px 0; }

.brief-foot { margin-top: 28px; border-top: 1px solid var(--c-line); padding-top: 14px; }
.limits { margin: 8px 0 10px; padding-left: 18px; font-size: var(--text-xs); color: var(--c-muted); }
.limits li { margin: 2px 0; }
.mt6 { margin-top: 6px; }

@media (max-width: 980px) {
  .brief { padding: 18px 16px; }
  .portrait-cards { grid-template-columns: 1fr; }
  .two-col { grid-template-columns: 1fr; }
  .head-meta { flex-wrap: wrap; }
}

@media print {
  .brief { border: 0; box-shadow: none; padding: 0; max-width: none; margin: 0; }
  .sec-title { break-after: avoid; }
  .p-card, .aggregate-card, .change-grid > * { break-inside: avoid; }
  .brief-head { display: block; }
  .head-meta { margin-top: 8px; gap: 22px; }
  .head-meta dd { max-width: none; }
  .brief-head h1 { font-size: 20pt; }
}
</style>
