<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { disposeOnUnmount, echarts, tooltipBase } from '../charts/echarts'
import { fmtInt, fmtPct2, fmtPP } from '../state/meta'

export interface FeatureRow {
  name: string
  l1?: string
  messages: number
  cityPct: number
  refPct: number | null
  deltaPp: number | null
  lowSupport?: boolean
}

const props = defineProps<{
  rows: FeatureRow[]
  legendLabel: string
  showReference: boolean
}>()

const el = ref<HTMLDivElement | null>(null)
let chart: echarts.ECharts | null = null
let ro: ResizeObserver | null = null

function niceMax(v: number): number {
  if (v <= 0) return 5
  const step = v <= 10 ? 2 : v <= 25 ? 5 : 10
  return Math.max(step, Math.ceil(v / step) * step)
}

function render() {
  if (!el.value) return
  if (!chart) chart = echarts.init(el.value, undefined, { renderer: 'canvas' })
  const data = props.rows
  const max = niceMax(Math.max(...data.map((d) => Math.max(d.cityPct, d.refPct ?? 0)), 0.01))
  el.value.style.height = Math.max(140, 50 + data.length * 52) + 'px'
  chart.resize()

  const series: unknown[] = [
    {
      type: 'bar',
      barWidth: 18,
      data: data.map((d) => ({ value: d.cityPct, itemStyle: { color: '#2f9e6f', borderRadius: [2, 2, 2, 2] } })),
      label: {
        show: true,
        position: 'right',
        distance: 6,
        formatter: (p: { value: number }) => `${fmtPct2(Number(p.value))}%`,
        color: '#55636f',
        fontSize: 12,
      },
      emphasis: { itemStyle: { color: '#24805a' } },
    },
  ]
  if (props.showReference) {
    series.push({
      type: 'custom',
      silent: true,
      z: 5,
      data: data.map((d, i) => [d.refPct, i]),
      renderItem: (_params: unknown, api: any) => {
        const v = api.value(0)
        if (v === null) return null
        const x = api.coord([v, api.value(1)])[0]
        const yCenter = api.coord([0, api.value(1)])[1]
        const half = 13
        return {
          type: 'group',
          children: [
            {
              type: 'line',
              shape: { x1: x, y1: yCenter - half, x2: x, y2: yCenter + half },
              style: { stroke: '#6b7683', lineWidth: 1.4, lineDash: [4, 3] },
            },
            {
              type: 'text',
              style: {
                x: x + 4,
                y: yCenter - half - 14,
                text: `${fmtPct2(Number(v))}%`,
                fill: '#67737f',
                fontSize: 10,
              },
            },
          ],
        }
      },
    })
  }

  chart.setOption(
    {
      animationDuration: 220,
      grid: { left: 6, right: 64, top: 10, bottom: 6, containLabel: true },
      tooltip: {
        ...tooltipBase,
        trigger: 'axis',
        axisPointer: { type: 'shadow' },
        formatter: (params: any) => {
          const idx = params?.[0]?.dataIndex ?? 0
          const d = data[idx]
          if (!d) return ''
          const lines = [
            `<b>${d.name}</b>${d.l1 ? ` <span style="color:#67737f">· ${d.l1}</span>` : ''}`,
            `本市占比：<b>${fmtPct2(d.cityPct)}%</b>（${fmtInt(d.messages)} 条）`,
          ]
          if (d.refPct !== null) lines.push(`${props.legendLabel}：${fmtPct2(d.refPct)}%`)
          if (d.deltaPp !== null) lines.push(`差异：<b>${fmtPP(d.deltaPp)}</b>`)
          if (d.lowSupport) lines.push('参考支持低于阈值，虚线仅作方向性参考')
          return lines.join('<br/>')
        },
      },
      xAxis: {
        type: 'value',
        min: 0,
        max,
        axisLabel: { formatter: '{value}%', color: '#67737f', fontSize: 12, hideOverlap: true },
        axisLine: { show: false },
        axisTick: { show: false },
        splitLine: { lineStyle: { color: '#efede7' } },
      },
      yAxis: {
        type: 'category',
        data: data.map((d) => d.name),
        inverse: true,
        axisLine: { show: false },
        axisTick: { show: false },
        axisLabel: { color: '#22313d', fontSize: 13, width: 190, overflow: 'break', lineHeight: 17, interval: 0 },
      },
      series,
    } as never,
    { notMerge: true }
  )
}

onMounted(() => {
  render()
  ro = new ResizeObserver(() => chart?.resize())
  if (el.value) ro.observe(el.value)
})
watch(() => [props.rows, props.showReference, props.legendLabel], render, { deep: true })
onBeforeUnmount(() => {
  ro?.disconnect()
  disposeOnUnmount(chart)
})

const ariaText = computed(() =>
  props.rows
    .map((d) => `${d.name} 本市 ${fmtPct2(d.cityPct)}%${d.refPct !== null ? `，参考 ${fmtPct2(d.refPct)}%` : ''}`)
    .join('；')
)
</script>

<template>
  <div class="feature-chart-wrap">
    <div class="legend-row">
      <span class="lg"><i class="sw-green"></i>本市占比</span>
      <span v-if="showReference" class="lg"><i class="sw-line"></i>{{ legendLabel }}</span>
    </div>
    <div ref="el" class="feature-chart" role="img" :aria-label="ariaText"></div>
  </div>
</template>

<style scoped>
.feature-chart { width: 100%; height: 170px; }
.legend-row { display: flex; gap: 18px; align-items: center; margin: 2px 0 4px; font-size: var(--text-xs); color: var(--c-muted); }
.lg { display: inline-flex; align-items: center; gap: 6px; }
.sw-green { width: 12px; height: 10px; border-radius: 2px; background: #2f9e6f; display: inline-block; }
.sw-line { width: 2px; height: 12px; background: repeating-linear-gradient(180deg, #6b7683 0 3px, transparent 3px 5px); display: inline-block; }
</style>
