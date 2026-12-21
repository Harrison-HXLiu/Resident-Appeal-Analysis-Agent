<script setup lang="ts">
import {ref, onBeforeUnmount} from 'vue'
import {generate, saveText, type Report} from '../api/research'
import {fmtInt} from '../state/meta'
const input = ref('')
const busy = ref(false)
const error = ref('')
const result = ref<Report>()
const title = ref('')
const examples = ['2019 至 2025 年住房诉求有哪些变化？', '青岛市 2025 年交通出行诉求分析']
let controller: AbortController | undefined
onBeforeUnmount(() => controller?.abort())
async function submit() {
  if (busy.value) return
  title.value = input.value.trim()
  error.value = ''
  busy.value = true
  result.value = undefined
  controller = new AbortController()
  try {
    result.value = (await generate(title.value, controller.signal)).data
  } catch (e) {
    error.value = (e as Error).message === 'aborted' ? '生成超时，请稍后重试' : (e as Error).message
  } finally { busy.value = false }
}
function printReport() { window.print() }
</script>
<template>
  <main class="research">
    <form class="panel no-print" @submit.prevent="submit">
      <div class="panel-body">
        <h1>总报告</h1>
        <label for="question">研究需求（选填）</label>
        <textarea id="question" v-model="input" :disabled="busy" class="input" maxlength="600" rows="4"
          placeholder="描述关注的城市、年份或诉求主题。留空生成 2017—2025 年全国默认报告。"></textarea>
        <div class="row examples">
          <button v-for="ex in examples" :key="ex" type="button" class="btn small ghost" :disabled="busy" @click="input=ex">{{ ex }}</button>
          <button class="btn primary" :disabled="busy">{{ busy ? '正在生成…' : '生成研究报告' }}</button>
        </div>
        <p class="tiny muted">研究需求及汇总统计将提供给 DeepSeek 分析，请勿填写个人信息。默认报告涵盖十大问题、历年趋势与结构分析。</p>
        <p v-if="busy" role="status">正在获取统计数据并撰写报告，请稍候。</p>
        <p v-if="error" class="note bad" role="alert">{{ error }}</p>
      </div>
    </form>
    <article v-if="result" class="panel panel-body">
      <div class="row no-print">
        <button class="btn small" @click="saveText('居民政策诉求研究报告.md', (title || '全国居民政策诉求研究报告')+'\n\n'+result.text+'\n\n'+result.facts.release)">导出 Markdown</button>
        <button class="btn small primary" @click="printReport">打印 / 另存 PDF</button>
      </div>
      <h1>{{ title || '全国居民政策诉求研究报告' }}</h1>
      <p>{{ result.facts.start }}—{{ result.facts.end }} 年 · {{ result.facts.scope.join('、') }} · {{ result.facts.topics.join('、') || '全部主题' }}</p>
      <p class="muted small">{{ result.facts.cities }} 个城市 · 匹配 {{ fmtInt(result.facts.matched) }} 条分类记录 · {{ result.facts.release }}</p>
      <div class="prose">{{ result.text }}</div>
      <h2>统计依据</h2>
      <p class="small">{{ result.facts.definition }}</p>
      <table><thead><tr><th>年份</th><th>城市数</th><th>范围内留言</th><th>匹配分类记录</th></tr></thead>
        <tbody><tr v-for="row in result.facts.annual" :key="row.year"><td>{{ row.year }}</td><td>{{ row.cities }}</td><td>{{ fmtInt(row.messages) }}</td><td>{{ fmtInt(row.matched) }}</td></tr></tbody>
      </table>
      <p class="tiny muted">AI 辅助研究草稿，请核实统计范围和结论。不同年度样本覆盖可能变化。</p>
    </article>
  </main>
</template>
<style scoped>
.research {max-width: 1000px; margin: 0 auto}
.panel {margin: 18px auto; padding: 20px}
h1 {font-size: 22px; margin: 0 0 18px}
textarea.input {display:block; width:100%; height:auto; padding:14px; line-height:1.7; resize:vertical; margin:10px 0}
.row {gap:10px; flex-wrap:wrap; margin-bottom:15px}
.primary {margin-left:auto}
.prose {white-space:pre-wrap; line-height:2; margin:24px auto; overflow-wrap:anywhere}
table {width:100%; text-align:left}
td,th {padding:8px; border-bottom:1px solid var(--c-line)}
@media print { .no-print {display:none} .panel {box-shadow:none; border:none; padding:0; overflow:visible} }
</style>
