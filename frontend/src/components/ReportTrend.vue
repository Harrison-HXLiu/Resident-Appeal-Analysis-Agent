<script setup lang="ts">
import {computed, ref, onMounted, onBeforeUnmount, watch} from 'vue'
import {echarts} from '../charts/echarts'
import type {Facts} from '../api/research'
const props = defineProps<{facts: Facts}>()
const selected = ref('')
const el = ref<HTMLDivElement>()
const themes = computed(()=>props.facts.l1.slice(0,4))
const topic = computed(()=>themes.value.find(t=>t.id===selected.value) ?? themes.value[0])
let chart: echarts.ECharts | undefined
let observer: ResizeObserver | undefined
function render(){
  if (!el.value || !topic.value) return
  chart ??= echarts.init(el.value,undefined,{renderer:'canvas'})
  const f = props.facts
  const key = topic.value.id
  const years = Array.from({length:f.end-f.start+1},(_,i)=>String(f.start+i))
  const rows = years.map(y=>f.annual.find(a=>a.year===y))
  const fixed = (f.continuous_cities ?? 0)>0 && f.continuous_cities!==f.cities
  const series = (name:string,field:'shares'|'continuous_shares',color:string)=>({
    type:'line' as const, name, symbolSize:7, itemStyle:{color},lineStyle:{width:2.5},
    data:rows.map(r=>r?.[field]?.[key] ?? null)
  })
  chart.setOption({
    animation:false,grid:{left:50,right:28,top:40,bottom:32},
    tooltip:{trigger:'axis',valueFormatter:(n:unknown)=> n==null?'无数据':n+'%'},
    legend:{top:0,left:10}, xAxis:{type:'category',data:years,boundaryGap:false},
    yAxis:{type:'value',axisLabel:{formatter:'{value}%'},splitLine:{lineStyle:{color:'#e6ebef'}}},
    series:[series('当年有记录城市','shares','#205088'),
      ...(fixed?[series('连续有记录的 '+f.continuous_cities+' 城','continuous_shares','#b06a28')]:[])]
  },true)
}
onMounted(()=>{
  render()
  observer = new ResizeObserver(()=>chart?.resize())
  if(el.value) observer.observe(el.value)
})
watch([topic,()=>props.facts],render)
onBeforeUnmount(()=>{observer?.disconnect();chart?.dispose()})
</script>
<template>
  <figure v-if="topic">
    <figcaption>{{ topic.name }} · 各年已分类留言中的占比</figcaption>
    <div class="row no-print">
      <button v-for="t in themes" :key="t.id" class="btn small" :class="{primary:topic.id===t.id}" @click="selected=t.id">{{ t.name }}</button>
    </div>
    <div ref="el" style="height:260px" role="img" :aria-label="topic.name+'年度占比趋势'"></div>
    <small>缺失年份留空。连续样本要求每年有记录，组内仍按留言量加权。</small>
  </figure>
</template>
<style scoped>
.row {gap:6px;flex-wrap:wrap;margin:12px 0}
@media print {.no-print{display:none}}
</style>
