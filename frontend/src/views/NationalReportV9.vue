<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import {
  fetchNationalReportV9,
  type NationalReportV9 as NationalReportData,
} from '../api/phase9'
import { fmtInt } from '../state/meta'
import ReportBlocks from '../components/ReportBlocks.vue'

const props = defineProps<{ initialPeriod?: string }>()

const report = ref<NationalReportData | null>(null)
const selectedPeriod = ref(props.initialPeriod || '')
const availablePeriods = ref<string[]>([])
const loading = ref(false)
const error = ref('')
let ac: AbortController | null = null

const DOWNLOAD_DEFS: { key: string; label: string }[] = [
  { key: 'markdown', label: 'Markdown' },
  { key: 'html', label: 'HTML' },
  { key: 'pdf', label: 'PDF' },
  { key: 'docx', label: 'Word (DOCX)' },
  { key: 'xlsx', label: 'Excel 附表 (XLSX)' },
  { key: 'factpack', label: '数据包 JSON' },
]

function periodLabel(p: string): string {
  if (!p) return '—'
  if (/^\d{4}-ALL$/.test(p)) return `${p.slice(0, 4)}年全年`
  if (/^\d{4}-H1$/.test(p)) return `${p.slice(0, 4)}年上半年`
  const m = /^(\d{4})-Q([1-4])$/.exec(p)
  if (m) return `${m[1]}年第${m[2]}季度`
  return p
}

const periodOptions = computed(() => {
  const out: string[] = []
  for (const p of [...availablePeriods.value, report.value?.period ?? '', selectedPeriod.value]) {
    if (p && !out.includes(p)) out.push(p)
  }
  return out
})

const downloadLinks = computed(() => {
  const d = report.value?.downloads
  if (!d || typeof d !== 'object') return []
  const out: { key: string; label: string; url: string }[] = []
  const used = new Set<string>()
  for (const def of DOWNLOAD_DEFS) {
    let url = d[def.key]
    if (!url && def.key === 'factpack' && d.json) {
      url = d.json
      used.add('json')
    }
    if (typeof url === 'string' && url) {
      out.push({ key: def.key, label: def.label, url })
      used.add(def.key)
    }
  }
  for (const [k, v] of Object.entries(d)) {
    if (!used.has(k) && typeof v === 'string' && v) {
      out.push({ key: k, label: k.toUpperCase(), url: v })
    }
  }
  return out
})

const metaCards = computed(() => {
  const r = report.value
  if (!r) return []
  return [
    { label: '报告期', value: r.period_label || periodLabel(r.period), sub: r.period },
    { label: '数据版本 release_id', value: r.release_id || '—', sub: '' },
    { label: '标签体系 taxonomy_version', value: r.taxonomy_version || '—', sub: '' },
    { label: '正文汉字数 han_char_count（目标4000–5000字）', value: fmtInt(r.han_char_count), sub: '' },
    {
      label: '数据包哈希前12位',
      value: r.factpack_sha256 ? r.factpack_sha256.slice(0, 12) : '—',
      sub: r.template_version ? `模板 ${r.template_version}` : '',
    },
  ]
})

async function load() {
  ac?.abort()
  const abc = new AbortController()
  ac = abc
  loading.value = true
  error.value = ''
  report.value = null
  try {
    const data = await fetchNationalReportV9(selectedPeriod.value || undefined, abc.signal)
    if (abc.signal.aborted) return
    report.value = data
    if (Array.isArray(data.available_periods) && data.available_periods.length) {
      availablePeriods.value = [...data.available_periods]
    } else if (data.period) {
      availablePeriods.value = Array.from(new Set([...availablePeriods.value, data.period]))
    }
    if (data.period) selectedPeriod.value = data.period
  } catch (e) {
    if (abc.signal.aborted) return
    const msg = (e as Error)?.message || ''
    if ((e as Error)?.name === 'AbortError' || msg === 'aborted') return
    error.value = msg || '加载全国总报告失败，请稍后重试'
  } finally {
    if (!abc.signal.aborted) loading.value = false
  }
}

function onPeriodChange() {
  load()
}

onMounted(() => {
  load()
})

onBeforeUnmount(() => {
  ac?.abort()
})
</script>

<template>
  <div class="nr9">
    <section class="panel nr9-toolbar no-print">
      <h1 class="nr9-title">总报告</h1>
      <p class="nr9-sub muted">
        全国居民政策诉求研究报告（服务端确定性统计与真实数据模板生成，无需调用外部大模型）
      </p>
      <div class="nr9-controls">
        <label class="small muted" for="nr9-period">报告期</label>
        <select
          id="nr9-period"
          v-model="selectedPeriod"
          class="select period-select"
          aria-label="报告期"
          @change="onPeriodChange"
        >
          <option v-for="p in periodOptions" :key="p" :value="p">{{ periodLabel(p) }}</option>
        </select>
        <button type="button" class="btn reload-btn" :disabled="loading" @click="load">重新加载</button>
        <span v-if="report && report.paid_api_used === false" class="chip ok">未调用外部大模型</span>
      </div>
      <div v-if="downloadLinks.length" class="nr9-downloads" aria-label="服务端导出">
        <span class="small muted dl-lead">服务端导出：</span>
        <a
          v-for="dl in downloadLinks"
          :key="dl.key"
          :href="dl.url"
          download
          class="btn small export-link"
          :data-format="dl.key"
        >{{ dl.label }}</a>
      </div>
      <p class="tiny muted dl-note">
        导出文件由服务端按同一报告数据包生成；PDF/Word/Excel 使用服务端预生成快照，如某项未生成会明确提示。
      </p>
    </section>

    <div v-if="loading" class="panel nr9-state" role="status" aria-live="polite">
      <span class="spinner" aria-hidden="true"></span>
      <span>正在加载服务端报告数据…</span>
    </div>

    <div v-if="error && !loading" class="note bad nr9-error" role="alert">
      <span class="err-msg">{{ error }}</span>
      <button type="button" class="btn small" @click="load">重试</button>
    </div>

    <template v-if="report && !loading">
      <section class="nr9-meta-grid" aria-label="报告元信息">
        <div v-for="m in metaCards" :key="m.label" class="nr9-meta-card">
          <div class="nr9-meta-label">{{ m.label }}</div>
          <div class="nr9-meta-val">{{ m.value }}</div>
          <div v-if="m.sub" class="nr9-meta-sub tiny muted">{{ m.sub }}</div>
        </div>
      </section>

      <article class="panel nr9-paper" :data-period="report.period">
        <ReportBlocks :blocks="report.blocks || []" />
      </article>
    </template>
  </div>
</template>

<style scoped>
.nr9 { max-width: 1160px; margin: 0 auto; width: 100%; }
.nr9-toolbar { padding: 20px 24px 16px; margin-bottom: 14px; }
.nr9-title { font-size: 24px; line-height: 1.3; color: var(--c-primary); }
.nr9-sub { margin-top: 6px; font-size: 13px; line-height: 1.65; }
.nr9-controls { display: flex; flex-wrap: wrap; align-items: center; gap: 10px; margin-top: 16px; }
.period-select { min-width: 168px; }
.nr9-downloads { display: flex; flex-wrap: wrap; align-items: center; gap: 8px; margin-top: 14px; }
.dl-lead { margin-right: 2px; }
.export-link { text-decoration: none; }
.export-link:hover { text-decoration: none; }
.dl-note { margin-top: 10px; line-height: 1.6; }

.nr9-state {
  display: flex; align-items: center; justify-content: center; gap: 10px;
  padding: 52px 20px; font-size: 14px; color: var(--c-muted); margin-bottom: 14px;
}
.nr9-error {
  display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap; gap: 12px;
  padding: 16px 20px; margin-bottom: 14px; font-size: 14px;
}
.err-msg { line-height: 1.65; overflow-wrap: anywhere; }

.nr9-meta-grid {
  display: grid; grid-template-columns: repeat(auto-fit, minmax(195px, 1fr));
  gap: 10px; margin-bottom: 14px;
}
.nr9-meta-card {
  background: var(--c-surface); border: 1px solid var(--c-line); border-radius: var(--r-lg);
  padding: 12px 14px; min-width: 0; box-shadow: var(--shadow-1);
}
.nr9-meta-label { font-size: 11px; color: var(--c-muted); line-height: 1.5; }
.nr9-meta-val { font-size: 15px; font-weight: 600; color: var(--c-ink); margin-top: 4px; overflow-wrap: anywhere; }
.nr9-meta-sub { margin-top: 3px; overflow-wrap: anywhere; }

.nr9-paper { padding: clamp(18px, 4vw, 48px); }

@media print {
  .nr9 { max-width: none; }
  .nr9-paper { border: none; box-shadow: none; padding: 0; }
}
</style>
