<script setup lang="ts">
import ReportTrend from '../components/ReportTrend.vue'
import NationalReportV9 from './NationalReportV9.vue'
import { computed, ref, onBeforeUnmount } from 'vue'
import { generate, saveText, type Report } from '../api/research'
import { fmtInt } from '../state/meta'

const activeTab = ref<'standard' | 'ai'>('standard')
const input = ref('')
const busy = ref(false)
const error = ref('')
const result = ref<Report>()
const sections = computed(() => {
  const parts: { heading: string; paragraphs: string[] }[] = []
  for (const raw of result.value?.text.split('\n') ?? []) {
    const line = raw.trim().replace(/^#+\s*/, '').replace(/\*\*/g, '')
    if (!line) continue
    const heading = line.match(/^[一二三四五六七八九十]+[、.．]\s*(.{1,32})$/)
    if (heading) parts.push({ heading: heading[1], paragraphs: [] })
    else {
      if (!parts.length) parts.push({ heading: '研究概述', paragraphs: [] })
      parts[parts.length - 1].paragraphs.push(line)
    }
  }
  return parts
})
const ranking = computed(() => result.value?.facts.topics.length ? result.value.facts.l2 : result.value?.facts.l1 ?? [])
const title = ref('')
const examples = ['2025年上半年全国报告', '2019 至 2025 年住房诉求有哪些变化？', '青岛市 2025 年交通出行诉求分析']
let controller: AbortController | undefined
onBeforeUnmount(() => controller?.abort())
async function submit() {
  if (busy.value || activeTab.value !== 'ai') return
  title.value = input.value.trim()
  error.value = ''
  busy.value = true
  result.value = undefined
  controller?.abort()
  controller = new AbortController()
  try {
    result.value = (await generate(title.value, controller.signal)).data
  } catch (e) {
    error.value = (e as Error).message === 'aborted' ? '生成超时，请稍后重试' : (e as Error).message
  } finally {
    busy.value = false
  }
}
function printReport() { window.print() }
</script>

<template>
  <div class="search-view">
    <div class="report-tabs no-print" role="tablist" aria-label="报告类型">
      <button
        id="tab-standard"
        type="button"
        role="tab"
        aria-controls="pane-standard"
        :aria-selected="activeTab === 'standard'"
        class="report-tab"
        :class="{ active: activeTab === 'standard' }"
        @click="activeTab = 'standard'"
      >全国总报告</button>
      <button
        id="tab-ai"
        type="button"
        role="tab"
        aria-controls="pane-ai"
        :aria-selected="activeTab === 'ai'"
        class="report-tab"
        :class="{ active: activeTab === 'ai' }"
        @click="activeTab = 'ai'"
      >AI 专题与半年报告</button>
    </div>
    <p class="tiny muted tab-note no-print">
      默认展示服务端确定性统计生成的全国总报告；AI 专题报告生成仅在切换到「AI 专题与半年报告」并手动提交后触发。
    </p>

    <div id="pane-standard" v-show="activeTab === 'standard'" role="tabpanel" aria-labelledby="tab-standard">
      <NationalReportV9 />
    </div>

    <div
      id="pane-ai"
      v-show="activeTab === 'ai'"
      role="tabpanel"
      aria-labelledby="tab-ai"
      class="research ai-pane"
    >
      <form class="panel ai-form" @submit.prevent="submit">
        <div class="panel-body">
          <h2 class="ai-h">AI 专题报告（报告生成）</h2>
          <p class="note warn cost-notice" data-test="ai-cost-notice" role="note">
            AI 专题/半年报告为可选功能，提交时将研究需求与聚合统计发送至服务端配置的模型服务（可能产生费用），请勿填写个人信息；默认全国总报告不调用模型。
          </p>
          <label for="question" class="q-label">研究需求（选填）</label>
          <textarea
            id="question"
            v-model="input"
            :disabled="busy"
            class="input"
            maxlength="600"
            rows="4"
            placeholder="描述关注的城市、年份或诉求主题。留空生成 2017—2025 年全国默认报告。"
          ></textarea>
          <div class="row examples">
            <button
              v-for="ex in examples"
              :key="ex"
              type="button"
              class="btn small ghost"
              :disabled="busy"
              @click="input = ex"
            >{{ ex }}</button>
            <button type="submit" class="btn primary ai-submit" :disabled="busy">
              {{ busy ? '正在生成…' : '生成 AI 专题报告（可能收费）' }}
            </button>
          </div>
          <p class="tiny muted">
            支持全国总报告、上半年全国报告与专题报告生成。研究需求及汇总统计将提供给 DeepSeek 分析，请勿填写个人信息。默认报告涵盖十大问题、历年趋势与结构分析。
          </p>
          <p v-if="busy" role="status">正在获取统计数据并撰写报告，请稍候。</p>
          <p v-if="error" class="note bad" role="alert">{{ error }}</p>
        </div>
      </form>

      <article v-if="result" class="panel panel-body paper">
        <div class="row no-print">
          <button type="button" class="btn small" @click="saveText('居民政策诉求研究报告.md', (title || '全国居民政策诉求研究报告') + '\n\n' + result.text + '\n\n' + result.facts.release)">导出 Markdown</button>
          <button type="button" class="btn small primary" @click="printReport">打印 / 另存 PDF</button>
        </div>
        <h1>{{ title || '全国居民政策诉求研究报告' }}</h1>
        <p>{{ result.facts.half_year ? result.facts.end + ' 年上半年' : result.facts.start + '—' + result.facts.end + ' 年' }} · {{ result.facts.scope.join('、') }} · {{ result.facts.topics.join('、') || '全部主题' }}</p>
        <p class="muted small">{{ result.facts.cities }} 个城市 · 匹配 {{ fmtInt(result.facts.matched) }} 条分类记录 · {{ result.facts.release }}</p>
        <section v-for="(part, i) in sections" :key="i">
          <h2><span>{{ String(i + 1).padStart(2, '0') }}</span>{{ part.heading }}</h2>
          <figure v-if="(result.facts.half_year ? part.heading.includes('总体分析') : i === 1) && ranking.length">
            <figcaption>{{ result.facts.topics.length ? '匹配的二级事项' : '十大一级诉求' }} · 已分类留言占比</figcaption>
            <div v-for="r in ranking" :key="r.id" class="ranking">
              <span>{{ r.name }}</span>
              <div class="rail"><div :style="{ width: (r.pct / (ranking[0].pct || 1) * 100) + '%' }"></div></div>
              <b>{{ r.pct }}%</b><span class="small muted count">{{ fmtInt(r.count) }} 条</span>
            </div>
          </figure>
          <figure v-if="result.facts.half_year && part.heading.includes('总体分析')">
            <figcaption>前五大领域 · 主要二级事项占所属领域的比例</figcaption>
            <div v-for="field in ranking.slice(0, 5)" :key="field.id">
              <strong>{{ field.name }}</strong>
              <div v-for="item in field.details" :key="item.id" class="ranking">
                <span>{{ item.name }}</span>
                <div class="rail"><div :style="{ width: item.pct + '%' }"></div></div>
                <b>{{ item.pct }}%</b><span class="count">{{ fmtInt(item.count) }} 条</span>
              </div>
            </div>
          </figure>
          <ReportTrend v-if="i === 2 && result.facts.annual.length > 1" :facts="result.facts" />
          <figure v-if="(result.facts.half_year ? part.heading.includes('结构特征') : i === 3) && result.facts.groups?.region_official">
            <figcaption>各区域首位诉求 · 组内已分类留言占比</figcaption>
            <div class="regions">
              <div v-for="(r, name) in result.facts.groups.region_official" :key="name">
                <small>{{ name }} · {{ r.cities }} 城</small>
                <strong>{{ r.leading[0]?.name || '暂无记录' }}</strong>
                <b>{{ r.leading[0] ? r.leading[0].pct + '%' : '—' }}</b>
              </div>
            </div>
          </figure>
          <p v-for="(paragraph, j) in part.paragraphs" :key="j" class="prose">{{ paragraph }}</p>
        </section>
        <h2>统计依据</h2>
        <p class="small">{{ result.facts.definition }}</p>
        <table>
          <thead><tr><th>年份</th><th>城市数</th><th>范围内留言</th><th>匹配分类记录</th></tr></thead>
          <tbody>
            <tr v-for="row in result.facts.annual" :key="row.year">
              <td>{{ row.year }}</td><td>{{ row.cities }}</td><td>{{ fmtInt(row.messages) }}</td><td>{{ fmtInt(row.matched) }}</td>
            </tr>
          </tbody>
        </table>
        <p class="tiny muted">AI 辅助研究草稿，请核实统计范围和结论。不同年度样本覆盖可能变化。</p>
      </article>
    </div>
  </div>
</template>

<style scoped>
.search-view { max-width: 100%; }
.report-tabs {
  display: flex; flex-wrap: wrap; gap: 6px;
  border-bottom: 1px solid var(--c-line); margin-bottom: 6px;
}
.report-tab {
  appearance: none; background: transparent; border: none;
  border-bottom: 3px solid transparent; padding: 10px 18px 9px;
  font: inherit; font-size: 15px; font-weight: 600; color: var(--c-muted);
  cursor: pointer; margin-bottom: -1px; border-radius: 8px 8px 0 0;
  transition: background .12s ease, color .12s ease;
}
.report-tab:hover { color: var(--c-primary); background: rgba(42, 85, 112, 0.06); }
.report-tab.active { color: var(--c-primary); border-bottom-color: var(--c-primary); background: #fff; }
.tab-note { margin: 0 0 12px; line-height: 1.6; }

.research { max-width: 1080px; margin: 0 auto; }
.ai-pane { padding-top: 4px; }
.ai-form { margin: 12px auto; padding: 20px; }
.ai-h { font-size: 20px; margin: 0 0 12px; color: var(--c-ink); }
.cost-notice {
  font-size: 13px; line-height: 1.75; color: #7a531b;
  margin: 0 0 16px; padding: 11px 14px;
}
.q-label { font-size: 13px; font-weight: 500; color: var(--c-ink); }
textarea.input { display: block; width: 100%; height: auto; padding: 14px; line-height: 1.7; resize: vertical; margin: 8px 0 12px; }
.row { display: flex; align-items: center; gap: 10px; }
.row.examples { flex-wrap: wrap; margin-bottom: 12px; }
.ai-submit { margin-left: auto; }

.paper { margin: 18px auto; padding: clamp(16px, 5vw, 64px); font-size: 16px; color: var(--c-ink); }
.paper h1 { font-size: clamp(22px, 3vw, 30px); line-height: 1.4; margin: 14px 0; }
.paper h2 { font-size: 20px; border-top: 1px solid var(--c-line); padding-top: 22px; margin: 32px 0 14px; break-after: avoid; }
.paper h2 span { color: var(--c-primary); margin-right: 12px; font-variant-numeric: tabular-nums; }
.paper section:first-of-type .prose:first-of-type { border-left: 3px solid var(--c-primary); background: #f1f6fb; padding: 14px 20px; }
.prose { line-height: 1.95; margin: 12px auto; overflow-wrap: anywhere; text-align: justify; }
.paper figure { margin: 20px 0; padding: 18px; border: 1px solid var(--c-line); border-radius: 10px; break-inside: avoid; font-size: 14px; }
.paper figcaption { font-weight: 600; margin-bottom: 16px; }
.ranking { display: grid; grid-template-columns: minmax(108px, 1fr) 3fr 65px 90px; align-items: center; gap: 10px; margin: 10px 0; font-variant-numeric: tabular-nums; }
.ranking b, .count { text-align: right; }
.rail, .rail > div { height: 10px; background: #eef2f7; border-radius: 3px; print-color-adjust: exact; }
.rail > div { background: #366798; }
.regions { display: grid; grid-template-columns: repeat(auto-fit, minmax(130px, 1fr)); gap: 12px; }
.regions > div { display: grid; gap: 6px; padding: 14px; background: #f3f6fa; border-radius: 6px; }
.regions b { font-size: 20px; color: var(--c-primary); }
.paper table { width: 100%; text-align: left; border-collapse: collapse; }
.paper td, .paper th { padding: 8px; border-bottom: 1px solid var(--c-line); }

@media (max-width: 650px) {
  .count { display: none; }
  .ranking { grid-template-columns: 96px 1fr 56px; font-size: 12px; }
  .paper { font-size: 15px; }
  .ai-submit { margin-left: 0; }
}
@media print {
  .no-print { display: none; }
  .ai-pane { max-width: none; }
  .paper { box-shadow: none; border: none; padding: 0; overflow: visible; }
}
</style>
