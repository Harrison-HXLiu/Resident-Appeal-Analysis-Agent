<script setup lang="ts">
import type { ReportBlock } from '../api/phase9'
import ReportChartSvg from './ReportChartSvg.vue'

defineProps<{ blocks: ReportBlock[] }>()

function fmtCell(v: unknown): string {
  if (v === null || v === undefined || v === '') return v === '' ? '' : '—'
  if (typeof v === 'number') {
    if (!Number.isFinite(v)) return '—'
    return Number.isInteger(v)
      ? v.toLocaleString('zh-CN')
      : v.toLocaleString('zh-CN', { maximumFractionDigits: 2 })
  }
  if (typeof v === 'boolean') return v ? '是' : '否'
  if (Array.isArray(v)) return v.map((x) => fmtCell(x)).join('、')
  return String(v)
}
</script>

<template>
  <div class="rep-blocks">
    <template v-for="(b, i) in blocks" :key="i">
      <div v-if="b.type === 'meta'" class="meta-grid">
        <div v-for="(it, j) in b.items || []" :key="j" class="meta-card">
          <div class="meta-label">{{ it.label }}</div>
          <div class="meta-value">{{ fmtCell(it.value) }}</div>
        </div>
      </div>

      <h2 v-else-if="b.type === 'h1'" class="rep-h1">{{ b.text }}</h2>

      <h2 v-else-if="b.type === 'h2'" class="rep-h2">{{ b.text }}</h2>

      <h3 v-else-if="b.type === 'h3'" class="rep-h3">{{ b.text }}</h3>

      <p v-else-if="b.type === 'p'" class="rep-p">{{ b.text }}</p>

      <div v-else-if="b.type === 'note'" class="note-block" role="note">{{ b.text }}</div>

      <figure v-else-if="b.type === 'chart' && b.chart" class="rep-figure">
        <figcaption class="rep-figcap">{{ b.chart.title || '统计图表' }}</figcaption>
        <ReportChartSvg :chart="b.chart" />
        <p v-if="b.chart.note" class="rep-fig-note tiny muted">{{ b.chart.note }}</p>
      </figure>

      <div v-else-if="b.type === 'table'" class="rep-table-block">
        <h3 v-if="b.title" class="rep-table-title">{{ b.title }}</h3>
        <div class="rep-table-wrap">
          <table class="rep-table">
            <thead>
              <tr>
                <th v-for="col in b.columns || []" :key="col.key" scope="col">{{ col.label }}</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="(row, ri) in b.rows || []" :key="ri">
                <td
                  v-for="col in b.columns || []"
                  :key="col.key"
                  :class="{ num: typeof row[col.key] === 'number' }"
                >{{ fmtCell(row[col.key]) }}</td>
              </tr>
              <tr v-if="!(b.rows || []).length">
                <td :colspan="Math.max(1, (b.columns || []).length)" class="muted empty-td">暂无表格数据</td>
              </tr>
            </tbody>
          </table>
        </div>
        <p v-if="b.note" class="rep-table-note tiny muted">{{ b.note }}</p>
      </div>
    </template>
  </div>
</template>

<style scoped>
.rep-blocks { color: var(--c-ink); }

.meta-grid {
  display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
  gap: 10px; margin: 8px 0 18px;
}
.meta-card {
  background: var(--c-surface-soft); border: 1px solid var(--c-line);
  border-radius: var(--r-md); padding: 10px 13px; min-width: 0;
}
.meta-label { font-size: 12px; color: var(--c-muted); margin-bottom: 3px; }
.meta-value { font-size: 14px; font-weight: 600; color: var(--c-ink); overflow-wrap: anywhere; }

.rep-h1 {
  font-size: clamp(21px, 2.4vw, 27px); font-weight: 700; text-align: center;
  line-height: 1.45; margin: 22px auto 24px; padding-bottom: 16px;
  border-bottom: 2px solid var(--c-primary); color: var(--c-ink);
  break-after: avoid; page-break-after: avoid;
}
.rep-h2 {
  font-size: 19px; font-weight: 600; color: var(--c-ink);
  border-bottom: 1.5px solid #cdd8e2; padding-bottom: 8px;
  margin: 34px 0 16px; line-height: 1.45; font-variant-numeric: tabular-nums;
  break-after: avoid; page-break-after: avoid;
}
.rep-h3 {
  font-size: 16px; font-weight: 600; color: var(--c-primary);
  margin: 22px 0 10px; line-height: 1.5;
  break-after: avoid; page-break-after: avoid;
}
.rep-p {
  font-size: 15.5px; line-height: 1.9; text-align: justify; text-justify: inter-ideograph;
  text-indent: 2em; margin: 10px 0; color: var(--c-ink); overflow-wrap: anywhere;
}
.note-block {
  background: var(--c-info-bg); border: 1px solid #d8e4ee; border-left: 3px solid var(--c-brand);
  border-radius: var(--r-md); padding: 11px 15px; margin: 14px 0;
  font-size: 13px; line-height: 1.75; color: #33475b; overflow-wrap: anywhere;
  break-inside: avoid;
}

.rep-figure {
  margin: 20px 0; padding: 18px 20px 14px;
  border: 1px solid var(--c-line); border-radius: 10px; background: #fff;
  break-inside: avoid; max-width: 100%;
}
.rep-figcap { font-weight: 600; font-size: 14.5px; margin-bottom: 12px; color: var(--c-ink); }
.rep-fig-note { margin-top: 10px; line-height: 1.65; }

.rep-table-block { margin: 18px 0; max-width: 100%; }
.rep-table-title { font-size: 14.5px; font-weight: 600; margin-bottom: 10px; break-after: avoid; }
.rep-table-wrap {
  width: 100%; max-width: 100%; overflow-x: auto;
  border: 1px solid var(--c-line); border-radius: 8px; background: #fff;
}
.rep-table { width: 100%; border-collapse: collapse; font-size: 13px; }
.rep-table th, .rep-table td {
  padding: 8px 11px; border-bottom: 1px solid var(--c-line); text-align: left; vertical-align: top;
}
.rep-table thead th {
  background: var(--c-surface-soft); font-weight: 500; color: var(--c-muted);
  font-size: 12px; white-space: nowrap;
}
.rep-table tbody tr:last-child td { border-bottom: 0; }
.rep-table td.num { text-align: right; font-variant-numeric: tabular-nums; white-space: nowrap; }
.empty-td { text-align: center !important; padding: 20px 10px !important; }
.rep-table-note { margin-top: 8px; line-height: 1.65; }

@media print {
  .rep-figure, .rep-table-block { break-inside: avoid; }
  .rep-p { text-indent: 2em; }
}
</style>
