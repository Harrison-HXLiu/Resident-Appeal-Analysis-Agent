<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { disposeOnUnmount, echarts, tooltipBase } from '../charts/echarts'
import { fmtInt, fmtPP } from '../state/meta'
import type { FeatureItem } from '../types'

const props = defineProps<{
  items: FeatureItem[]
  statisticId: string
  cohortLabel: string
  cohortCount: number
}>()

const el = ref<HTMLDivElement | null>(null)
let chart: echarts.ECharts | null = null
let ro: ResizeObserver | null = null

const picked = computed(() =>
  props.items
    .map((it) => ({ item: it, stat: it.statistics?.[props.statisticId] }))
    .filter((x) => !!x.stat)
)

function niceMax(v: number): number {
  if (v <= 0) return 5
  const step = v <= 10 ? 2 : v <= 25 ? 5 : 10
  return Math.max(step, Math.ceil(v / step) * step)
}

function render() {
  if (!el.value) return
  if (!chart) chart = echarts.init(el.value, undefined, { renderer: 'canvas' })
  const rows = picked.value
  const names = rows.map((x) => x.item.l2_name)
  const cityVals = rows.map((x) => +(x.item.city_share * 100).toFixed(3))
  const refVals = rows.map((x) => +(x.stat!.reference_share * 100).toFixed(3))
  const max = niceMax(Math.max(...cityVals, ...refVals, 0.01))
  el.value.style.height = Math.max(150, 50 + rows.length * 52) + 'px'
  chart.resize()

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
          const x = rows[idx]
          if (!x) return ''
          const s = x.stat!
          return [
            `<b>${x.item.l2_name}</b> <span style="color:#67737f">· ${x.item.l1_name}</span>`,
            `本市占比：<b>${cityVals[idx].toFixed(2)}%</b>（${fmtInt(x.item.messages)} 条）`,
            `${props.cohortLabel}（${s.reference_city_count} 城）：${refVals[idx].toFixed(2)}%`,
            `差异：<b>${fmtPP(s.delta_pp)}</b>`,
            s.comparability_status === 'comparable' ? '' : '不可比：' + (s.comparability_status ?? ''),
          ]
            .filter(Boolean)
            .join('<br/>')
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
        data: names,
        inverse: true,
        axisLine: { show: false },
        axisTick: { show: false },
        axisLabel: { color: '#22313d', fontSize: 13, width: 170, overflow: 'break', lineHeight: 17, interval: 0 },
      },
      series: [
        {
          type: 'bar',
          barWidth: 18,
          data: cityVals.map((v) => ({ value: v, itemStyle: { color: '#2f9e6f', borderRadius: [2, 2, 2, 2] } })),
          label: {
            show: true,
            position: 'right',
            distance: 6,
            formatter: (p: any) => `${Number(p.value).toFixed(2)}%`,
            color: '#55636f',
            fontSize: 12,
          },
          emphasis: { itemStyle: { color: '#24805a' } },
        },
        {
          type: 'custom',
          silent: true,
          z: 5,
          data: refVals.map((v, i) => [v, i]),
          renderItem: (_params: any, api: any) => {
            const x = api.coord([api.value(0), api.value(1)])[0]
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
                    text: `${(api.value(0) as number).toFixed(2)}%`,
                    fill: '#67737f',
                    fontSize: 10,
                  },
                },
              ],
            }
          },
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
watch(() => [props.items, props.statisticId], render, { deep: true })
onBeforeUnmount(() => {
  ro?.disconnect()
  disposeOnUnmount(chart)
})

const ariaText = computed(() =>
  picked.value
    .map(
      (x) =>
        `${x.item.l2_name} 本市 ${(x.item.city_share * 100).toFixed(2)}%，参考均值 ${(x.stat!.reference_share * 100).toFixed(2)}%`
    )
    .join('；')
)
</script>

<template>
  <div class="feature-chart-wrap">
    <div class="legend-row">
      <span class="lg"><i class="sw-green"></i>本市占比</span>
      <span class="lg"><i class="sw-line"></i>{{ cohortLabel }}（{{ cohortCount }} 城等权）</span>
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
