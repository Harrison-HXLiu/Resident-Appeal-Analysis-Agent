<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { disposeOnUnmount, echarts, tooltipBase } from '../charts/echarts'
import { fmtInt } from '../state/meta'
import type { TopIssueItem } from '../types'

const props = defineProps<{
  items: TopIssueItem[]
  denominator: number
}>()

const el = ref<HTMLDivElement | null>(null)
let chart: echarts.ECharts | null = null
let ro: ResizeObserver | null = null

const rows = computed(() => props.items.slice(0, 10))

function niceMax(v: number): number {
  if (v <= 0) return 5
  const step = v <= 10 ? 2 : v <= 25 ? 5 : 10
  return Math.max(step, Math.ceil(v / step) * step)
}

function render() {
  if (!el.value) return
  if (!chart) chart = echarts.init(el.value, undefined, { renderer: 'canvas' })
  const data = rows.value
  const pcts = data.map((d) => (props.denominator ? (d.messages / props.denominator) * 100 : 0))
  const max = niceMax(Math.max(...pcts, 0.01))
  el.value.style.height = Math.max(180, 56 + data.length * 34) + 'px'
  chart.resize()

  chart.setOption(
    {
      animationDuration: 220,
      grid: { left: 6, right: 64, top: 8, bottom: 4, containLabel: true },
      tooltip: {
        ...tooltipBase,
        trigger: 'axis',
        axisPointer: { type: 'shadow' },
        formatter: (params: any) => {
          const idx = params?.[0]?.dataIndex ?? 0
          const d = data[idx]
          if (!d) return ''
          const pct = props.denominator ? ((d.messages / props.denominator) * 100).toFixed(2) : '—'
          return [
            `<b>${d.l2_name}</b> <span style="color:#67737f">· ${d.l1_name}</span>`,
            `占比：<b>${pct}%</b>（${fmtInt(d.messages)} 条）`,
            `分母：${fmtInt(props.denominator)} 条主题成功分类记录`,
          ].join('<br/>')
        },
      },
      xAxis: {
        type: 'value',
        max,
        min: 0,
        axisLabel: { formatter: '{value}%', color: '#67737f', fontSize: 12, hideOverlap: true },
        axisLine: { show: false },
        axisTick: { show: false },
        splitLine: { lineStyle: { color: '#efede7' } },
      },
      yAxis: {
        type: 'category',
        data: data.map((d) => d.l2_name),
        inverse: true,
        axisLine: { show: false },
        axisTick: { show: false },
        axisLabel: { color: '#22313d', fontSize: 13, width: 170, overflow: 'break', lineHeight: 17, interval: 0 },
        splitLine: { show: false },
      },
      series: [
        {
          type: 'bar',
          barWidth: 17,
          itemStyle: { color: '#4a90d9', borderRadius: [2, 2, 2, 2] },
          data: pcts.map((v, i) => ({ value: +v.toFixed(3), itemStyle: { color: data[i] ? '#4a90d9' : '#c9d9e6' } })),
          label: {
            show: true,
            position: 'right',
            distance: 6,
            formatter: (p: any) => `${Number(p.value).toFixed(2)}%`,
            color: '#55636f',
            fontSize: 12,
          },
          emphasis: { itemStyle: { color: '#2a5570' } },
        },
      ],
    },
    { notMerge: true }
  )
}

onMounted(() => {
  render()
  ro = new ResizeObserver(() => chart?.resize())
  if (el.value) ro.observe(el.value)
})
watch(() => [props.items, props.denominator], render, { deep: true })
onBeforeUnmount(() => {
  ro?.disconnect()
  disposeOnUnmount(chart)
})

const ariaText = computed(() =>
  rows.value
    .map((d) => `${d.l2_name} ${props.denominator ? ((d.messages / props.denominator) * 100).toFixed(2) : '—'}%`)
    .join('；')
)
</script>

<template>
  <div ref="el" class="issue-bar" role="img" :aria-label="`十大问题占比图：${ariaText}`"></div>
</template>

<style scoped>
.issue-bar { width: 100%; min-height: 180px; }
</style>
