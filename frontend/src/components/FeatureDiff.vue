<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { chartColors, disposeOnUnmount, echarts, tooltipBase } from '../charts/echarts'
import { fmtPP } from '../state/meta'
import type { FeatureItem } from '../types'

const props = defineProps<{
  items: FeatureItem[]
  statisticId: string
  cohortLabel: string
  cohortCount: number
}>()

const el = ref<HTMLDivElement | null>(null)
let chart: echarts.ECharts | null = null

const picked = computed(() =>
  props.items
    .map((it) => ({ item: it, stat: it.statistics?.[props.statisticId] }))
    .filter((x) => !!x.stat)
)

function render() {
  if (!el.value) return
  if (!chart) chart = echarts.init(el.value, undefined, { renderer: 'canvas' })
  const rows = picked.value
  const names = rows.map((x) => x.item.l2_name)
  const cityVals = rows.map((x) => +(x.item.city_share * 100).toFixed(2))
  const refVals = rows.map((x) => +(x.stat!.reference_share * 100).toFixed(2))
  const maxVal = Math.max(...cityVals, ...refVals, 1)

  chart.setOption(
    {
      grid: { left: 8, right: 96, top: 10, bottom: 8, containLabel: true },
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
            `<b>${x.item.l2_name}</b> <span style="color:#8ea0b3">· ${x.item.l1_name}</span>`,
            `本市占比：<b>${cityVals[idx].toFixed(2)}%</b>（${x.item.messages} 条）`,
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
        max: Math.ceil(maxVal * 1.18 * 10) / 10,
        axisLabel: { formatter: '{value}%', color: chartColors.label, fontSize: 11 },
        splitLine: { lineStyle: { color: '#edf1f5' } },
      },
      yAxis: {
        type: 'category',
        data: names,
        inverse: true,
        axisLine: { show: false },
        axisTick: { show: false },
        axisLabel: { color: chartColors.ink, fontSize: 12, width: 150, overflow: 'truncate' },
      },
      series: [
        {
          type: 'bar',
          barWidth: 16,
          data: cityVals.map((v) => ({ value: v, itemStyle: { color: chartColors.up, borderRadius: [2, 2, 2, 2] } })),
          label: {
            show: true,
            position: 'right',
            formatter: (p: any) => `${Number(p.value).toFixed(2)}%`,
            color: chartColors.ink,
            fontSize: 11,
          },
        },
        {
          type: 'custom',
          silent: true,
          z: 5,
          data: refVals.map((v, i) => [v, i]),
          renderItem: (_params: any, api: any) => {
            const x = api.coord([api.value(0), api.value(1)])[0]
            const yCenter = api.coord([0, api.value(1)])[1]
            const half = 12
            return {
              type: 'group',
              children: [
                {
                  type: 'line',
                  shape: { x1: x, y1: yCenter - half, x2: x, y2: yCenter + half },
                  style: { stroke: '#5b6b7c', lineWidth: 1.4, lineDash: [4, 3] },
                },
                {
                  type: 'text',
                  style: {
                    x: x + 3,
                    y: yCenter - half - 13,
                    text: `${(api.value(0) as number).toFixed(1)}%`,
                    fill: '#64748b',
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

let ro: ResizeObserver | null = null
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

const ariaText = computed(
  () =>
    picked.value
      .map((x) => `${x.item.l2_name} 本市 ${(x.item.city_share * 100).toFixed(2)}%，参考均值 ${(x.stat!.reference_share * 100).toFixed(2)}%`)
      .join('；')
)
</script>

<template>
  <div class="feature-chart-wrap">
    <div ref="el" class="feature-chart" role="img" :aria-label="ariaText"></div>
    <p class="legend tiny muted">
      绿色柱 = 本市议题占比 · 灰色虚线 = {{ cohortLabel }}（实际 {{ cohortCount }} 城） · 柱越过虚线幅度即高于均值
    </p>
  </div>
</template>

<style scoped>
.feature-chart { width: 100%; height: 190px; }
.legend { margin-top: 6px; }
</style>
