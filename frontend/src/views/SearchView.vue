<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, reactive, ref } from 'vue'
import { api } from '../api'
import { AbortedError } from '../api/http'
import { cityName, ensureMeta, fmtInt, isAttributeRetired, l1Name, l2Name, meta, quarterLabel } from '../state/meta'
import type { SearchCoverage, SearchPayload } from '../types'

const form = reactive({
  keyword: '',
  mode: 'fulltext' as 'structured' | 'fulltext' | 'hybrid',
  cityId: '',
  quarter: '',
  l1: '',
  l2: '',
  ctype: '',
  limit: 20,
})

const state = reactive({
  loading: false,
  error: '',
  payload: null as SearchPayload | null,
  offset: 0,
  elapsed: 0,
  coverage: null as SearchCoverage | null,
  ran: false,
})

let ac: AbortController | null = null
const ctypeRetired = computed(() => isAttributeRetired('ctype'))

const l2Options = computed(() => {
  const all = meta.topics?.l2 ?? []
  return form.l1 ? all.filter((t) => t.l1_id === form.l1) : all
})

/** 诉求性质字典：meta.ctypes 只提供 { id, messages }，id 本身即中文名称。 */
function ctypeLabel(id: string | null | undefined): string {
  if (!id) return ''
  return meta.ctypes.find((c) => c.id === id)?.id ?? id
}

function onL1Change() {
  if (form.l2 && !l2Options.value.some((t) => t.id === form.l2)) form.l2 = ''
}

function currentMode(): 'structured' | 'fulltext' | 'hybrid' {
  const kw = form.keyword.trim()
  if (!kw) return 'structured'
  return form.mode === 'structured' ? 'fulltext' : form.mode
}

async function run(offset = 0) {
  ac?.abort()
  const abc = new AbortController()
  ac = abc
  await ensureMeta()
  if (!state.coverage) {
    api.searchCoverage().then((r) => (state.coverage = r.data)).catch(() => {})
  }
  const mode = currentMode()
  const kw = form.keyword.trim()
  state.loading = true
  state.error = ''
  state.ran = true
  const t0 = performance.now()
  try {
    const filters: Record<string, string> = {}
    if (form.cityId) filters.reporting_city_id = form.cityId
    if (form.quarter) filters.quarter_effective = form.quarter
    if (form.l1) filters.v3_topic_l1_id = form.l1
    if (form.l2) filters.v3_topic_l2_id = form.l2
    if (form.ctype && !ctypeRetired.value) filters.predicted_ctype = form.ctype
    const r = await api.search(
      {
        mode,
        keyword: mode === 'structured' ? undefined : kw,
        filters,
        limit: form.limit,
        offset,
      },
      { signal: abc.signal, timeoutMs: 30000 }
    )
    if (abc.signal.aborted) return
    state.payload = r.data
    state.offset = offset
    state.elapsed = Math.round(performance.now() - t0)
  } catch (e) {
    if (e instanceof AbortedError) return
    if ((e as Error).name === 'AbortError') return
    state.error = (e as Error).message || '检索失败'
    state.payload = null
  } finally {
    if (!abc.signal.aborted) state.loading = false
  }
}

function clearAll() {
  form.keyword = ''
  form.cityId = ''
  form.quarter = ''
  form.l1 = ''
  form.l2 = ''
  form.ctype = ''
  state.payload = null
  state.ran = false
  state.error = ''
}

function cancel() {
  ac?.abort()
  state.loading = false
}

const total = computed(() => state.payload?.total ?? null)
const rows = computed(() => state.payload?.results ?? [])
const hasPrev = computed(() => state.offset > 0)
const hasNext = computed(() => {
  if (rows.value.length < form.limit) return false
  if (total.value !== null) return state.offset + form.limit < total.value
  return true
})

function prevPage() {
  run(Math.max(0, state.offset - form.limit))
}
function nextPage() {
  if (hasNext.value) run(state.offset + form.limit)
}

const resultCountText = computed(() => {
  if (!state.ran) return ''
  if (state.loading) return '检索中…'
  if (total.value !== null) return `共 ${fmtInt(total.value)} 条匹配记录 · 第 ${state.offset + 1}–${state.offset + rows.value.length} 条`
  return `第 ${state.offset + 1}–${state.offset + rows.value.length} 条（全文模式按页展示匹配样本）`
})

onMounted(() => {
  api.searchCoverage().then((r) => (state.coverage = r.data)).catch(() => {})
})
onBeforeUnmount(() => ac?.abort())
</script>

<template>
  <div class="search-page">
    <header class="page-head">
      <h1>全国诉求检索</h1>
      <p class="muted small">
        输入关键词即可检索居民诉求文本（数据库中文分词全文索引）。「联合检索」= 结构化条件与关键词同时过滤，
        <b>不是</b>向量语义检索；语义检索尚未建设。检索结果为匹配样本，精确排名与占比请使用统计页面。
      </p>
    </header>

    <section class="panel search-form">
      <div class="row wrap form-row">
        <div class="field grow kw-field">
          <label>关键词</label>
          <input class="input" v-model="form.keyword" aria-label="关键词" placeholder="如：物业 收费 / 噪音 / 医保报销（留空则为纯结构化查询）" @keyup.enter="run(0)" />
        </div>
        <div class="field">
          <label>检索方式</label>
          <select class="select" v-model="form.mode" aria-label="检索方式" :disabled="!form.keyword.trim()">
            <option value="fulltext">关键词全文检索</option>
            <option value="hybrid">结构 + 关键词联合</option>
          </select>
        </div>
        <div class="row form-actions">
          <button class="btn ghost small" @click="clearAll">清除条件</button>
          <button v-if="state.loading" class="btn small" @click="cancel">取消查询</button>
          <button class="btn primary" @click="run(0)">开始检索</button>
        </div>
      </div>
      <details class="advanced">
        <summary class="tiny muted">高级筛选（城市 / 季度 / 主题 / 性质）</summary>
        <div class="row wrap adv-row">
          <div class="field">
            <label>城市</label>
            <select class="select" v-model="form.cityId" aria-label="城市">
              <option value="">全部城市</option>
              <option v-for="c in meta.cities" :key="c.reporting_city_id" :value="c.reporting_city_id">
                {{ c.reporting_city_name }}（{{ c.reporting_province }}）
              </option>
            </select>
          </div>
          <div class="field">
            <label>季度</label>
            <select class="select" v-model="form.quarter" aria-label="季度">
              <option value="">全部季度</option>
              <option v-for="q in meta.quarters" :key="q" :value="q">{{ quarterLabel(q) }}</option>
            </select>
          </div>
          <div class="field">
            <label>一级主题</label>
            <select class="select" v-model="form.l1" aria-label="一级主题" @change="onL1Change">
              <option value="">全部</option>
              <option v-for="t in meta.topics?.l1 ?? []" :key="t.id" :value="t.id">{{ t.name }}</option>
            </select>
          </div>
          <div class="field">
            <label>二级议题</label>
            <select class="select" v-model="form.l2" aria-label="二级议题">
              <option value="">全部</option>
              <option v-for="t in l2Options" :key="t.id" :value="t.id">{{ t.name }}</option>
            </select>
          </div>
          <div v-if="!ctypeRetired" class="field">
            <label>诉求性质</label>
            <select class="select" v-model="form.ctype" aria-label="诉求性质">
              <option value="">全部</option>
              <option v-for="c in meta.ctypes" :key="c.id" :value="c.id">{{ ctypeLabel(c.id) }}（{{ fmtInt(c.messages) }} 条）</option>
            </select>
          </div>
        </div>
      </details>
    </section>

    <section class="coverage-strip panel">
      <template v-if="state.coverage && state.coverage.status === 'READY'">
        <div class="cov-item">
          <span class="cov-label">全文索引记录</span>
          <span class="cov-value num">{{ fmtInt(state.coverage.search_documents) }}</span>
        </div>
        <div class="cov-item">
          <span class="cov-label">准入语料覆盖率</span>
          <span class="cov-value num">{{ ((state.coverage.coverage_of_eligible ?? 0) * 100).toFixed(2) }}%</span>
          <span class="tiny muted">（{{ fmtInt(state.coverage.research_eligible_rows) }} 条准入语料）</span>
        </div>
        <div class="cov-item">
          <span class="cov-label">统计可用记录覆盖率</span>
          <span class="cov-value num">{{ ((state.coverage.coverage_of_statistical ?? 0) * 100).toFixed(2) }}%</span>
          <span class="tiny muted">（{{ fmtInt(state.coverage.statistical_eligible_rows) }} 条统计可用）</span>
        </div>
        <div class="cov-note tiny muted">
          命中数量是全文索引口径的匹配样本，不等于全国相关诉求的精确统计量；索引使用中文分词预切分。
        </div>
      </template>
      <span v-else class="tiny muted">检索覆盖信息加载中…</span>
    </section>

    <section class="panel results-panel">
      <div class="panel-head">
        <span class="panel-title">检索结果</span>
        <span class="panel-sub">{{ resultCountText }}<template v-if="state.elapsed"> · {{ state.elapsed }}ms</template></span>
      </div>
      <div class="panel-body">
        <p v-if="state.error" class="note bad small">
          {{ state.error }}
          <button class="btn small" style="margin-left: 10px" @click="run(state.offset)">重试</button>
        </p>

        <div v-else-if="!state.ran" class="empty-hint">
          <p class="muted">输入关键词或条件后开始检索。</p>
          <p class="tiny muted">示例：「物业 收费」+ 城市 苏州市 + 2025-Q1；或纯结构化：全部主题 × 2025-Q4。</p>
        </div>

        <template v-else>
          <div v-if="state.loading" class="rows-skeleton">
            <div v-for="i in 5" :key="i" class="skeleton" style="height: 58px; margin-bottom: 10px"></div>
          </div>
          <div v-else-if="!rows.length" class="empty-hint">
            <p class="muted">没有匹配结果。</p>
            <p class="tiny muted">可尝试减少筛选条件或更换关键词（中文按分词匹配，如“物业费”可拆为“物业 费”）。</p>
          </div>
          <ul v-else class="result-list">
            <li v-for="(r, i) in rows" :key="i" class="result-item">
              <div class="r-main">
                <p class="r-topics">
                  <span class="r-l2">{{ l2Name(r.v3_topic_l2_id) || '未分类' }}</span>
                  <span class="tiny muted">{{ l1Name(r.v3_topic_l1_id) }}</span>
                  <span v-if="r.predicted_ctype && !ctypeRetired" class="chip">{{ ctypeLabel(r.predicted_ctype) }}</span>
                </p>
                <p v-if="r.snippet" class="r-snippet">{{ r.snippet }}</p>
                <p v-else class="r-snippet muted tiny">（结构化结果不含文本摘要）</p>
              </div>
              <div class="r-side tiny muted">
                <span>{{ cityName(r.reporting_city_id) }}</span>
                <span>{{ quarterLabel(r.quarter_effective) }}</span>
              </div>
            </li>
          </ul>

          <div class="pager">
            <button class="btn small" :disabled="!hasPrev || state.loading" @click="prevPage">上一页</button>
            <span class="tiny muted">每页 {{ form.limit }} 条</span>
            <button class="btn small" :disabled="!hasNext || state.loading" @click="nextPage">下一页</button>
          </div>
        </template>
      </div>
    </section>

    <p class="tiny muted foot-note">
      检索仅用于获准的研究访问场景；不提供个人身份、联系方式或政治观点画像，不展示原始未脱敏全文。
      受控内部访问：正式权限体系上线前，明细检索不对外公开。检索保留原始入库记录，可能包含近似重复条目；统计口径已按重复政策排除。检索展示的文本为脱敏摘要，不代表可直接引用。
      数据更新时间：{{ meta.versions?.data_updated_at || '未记录（不以系统时间替代）' }}。
    </p>
  </div>
</template>

<style scoped>
.page-head { margin-bottom: 12px; }
.page-head h1 { font-size: var(--text-xl); }
.page-head p { margin-top: 4px; max-width: 980px; }
.search-form { padding: 14px 16px; }
.advanced { margin-top: 10px; border-top: 1px dashed var(--c-line); padding-top: 8px; }
.advanced summary { cursor: pointer; }
.coverage-strip {
  display: flex; align-items: center; gap: 26px; flex-wrap: wrap;
  padding: 10px 16px; margin-top: 10px;
}
.cov-item { display: flex; align-items: baseline; gap: 6px; }
.cov-label { font-size: var(--text-xs); color: var(--c-muted); }
.cov-value { font-size: var(--text-lg); font-weight: 600; }
.cov-note { flex: 1 1 260px; }
.results-panel { margin-top: 10px; }
.results-panel .panel-head { flex-wrap: wrap; }
.results-panel .panel-title { white-space: nowrap; }
.empty-hint { padding: 26px 6px; text-align: center; }
.result-list { list-style: none; margin: 0; padding: 0; }
.result-item {
  display: flex; gap: 16px; justify-content: space-between;
  padding: 12px 6px; border-bottom: 1px solid var(--c-line);
}
.result-item:last-child { border-bottom: 0; }
.r-main { min-width: 0; }
.r-topics { display: flex; align-items: center; gap: 8px; }
.r-l2 { font-weight: 600; font-size: var(--text-sm); }
.r-snippet { font-size: var(--text-sm); color: #33475b; margin-top: 4px; line-height: 1.65; }
.r-side { display: flex; flex-direction: column; align-items: flex-end; gap: 2px; white-space: nowrap; }
.pager { display: flex; align-items: center; gap: 14px; justify-content: center; margin-top: 14px; flex-wrap: wrap; }
.foot-note { margin-top: 10px; max-width: 980px; line-height: 1.75; }

/* ---- form layout ---- */
.form-row { gap: 12px; align-items: flex-end; }
.kw-field { min-width: 260px; }
.form-actions { gap: 8px; align-self: flex-end; }
.adv-row { gap: 12px; margin-top: 10px; align-items: flex-end; }
.adv-row .field { min-width: 180px; }
.adv-row .select { width: 100%; }

@media (max-width: 1180px) {
  .adv-row .field { min-width: 160px; flex: 1 1 200px; }
  .kw-field { flex: 1 1 260px; }
}
@media (max-width: 760px) {
  .form-row { flex-direction: column; align-items: stretch; }
  .form-row .field, .kw-field { min-width: 0; width: 100%; flex: 0 0 auto; }
  .form-row .select, .form-row .input { width: 100%; }
  .form-actions { align-self: stretch; flex-wrap: wrap; }
  .form-actions .btn { flex: 1 1 auto; justify-content: center; }
  .adv-row { flex-direction: column; align-items: stretch; }
  .adv-row .field { min-width: 0; flex: 1 1 auto; }
  .coverage-strip { gap: 10px 18px; }
  .cov-note { flex: 1 1 100%; }
  .result-item { flex-direction: column; gap: 6px; }
  .r-side { flex-direction: row; align-items: center; gap: 10px; white-space: normal; }
  .r-topics { flex-wrap: wrap; }
  .pager { justify-content: flex-start; }
}
</style>
