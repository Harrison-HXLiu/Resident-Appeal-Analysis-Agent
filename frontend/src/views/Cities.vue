<script setup lang="ts">
import { computed, onMounted, reactive, ref } from 'vue'
import { useRouter } from 'vue-router'
import AsyncBlock from '../components/AsyncBlock.vue'
import { ensureMeta, fmtInt, fmtPct, meta } from '../state/meta'
import type { CityRow } from '../types'

const router = useRouter()

const state = reactive({
  province: '',
  region: '',
  text: '',
  sort: 'messages' as 'messages' | 'coverage' | 'quarters' | 'name',
  loading: true,
  error: '',
})

const rows = ref<CityRow[]>([])

onMounted(async () => {
  try {
    await ensureMeta()
    rows.value = meta.cities
  } catch (e) {
    state.error = (e as Error).message || '加载失败'
  } finally {
    state.loading = false
  }
})

const filtered = computed(() => {
  let list = rows.value
  if (state.province) list = list.filter((r) => r.reporting_province === state.province)
  if (state.region) list = list.filter((r) => r.reporting_region === state.region)
  const t = state.text.trim()
  if (t) list = list.filter((r) => r.reporting_city_name.includes(t) || r.reporting_city_id.includes(t) || r.reporting_province.includes(t))
  const copy = [...list]
  if (state.sort === 'messages') copy.sort((a, b) => b.messages - a.messages)
  else if (state.sort === 'coverage')
    copy.sort((a, b) => b.topic_ok_rows / Math.max(1, b.messages) - a.topic_ok_rows / Math.max(1, a.messages))
  else if (state.sort === 'quarters') copy.sort((a, b) => b.distinct_quarters - a.distinct_quarters)
  else copy.sort((a, b) => a.reporting_city_name.localeCompare(b.reporting_city_name, 'zh-CN'))
  return copy
})

function coveragePct(r: CityRow): number {
  return (r.topic_ok_rows / Math.max(1, r.messages)) * 100
}

function openReport(id: string) {
  router.push(`/report/${id}/latest`)
}

function locate(id: string) {
  router.push({ path: '/', query: { prov: id.slice(0, 2) + '0000' } })
}

const totals = computed(() => ({
  cities: filtered.value.length,
  messages: filtered.value.reduce((s, r) => s + r.messages, 0),
}))

const noQuarterNames = computed(() => rows.value.filter((r) => r.distinct_quarters === 0).map((r) => r.reporting_city_name))
</script>

<template>
  <div class="cities-page">
    <header class="page-head">
      <h1>城市分析</h1>
      <p class="muted small">
        按统计诉求量排序的候选报告城市（{{ meta.cities.length }} 个）；仅含已验证 reporting_city_id，未知地域单列不并入。
      </p>
    </header>

    <section class="panel filters">
      <div class="field">
        <label>省份</label>
        <select class="select" v-model="state.province" aria-label="省份">
          <option value="">全部省份</option>
          <option v-for="p in meta.provinces" :key="p" :value="p">{{ p }}</option>
        </select>
      </div>
      <div class="field">
        <label>区域</label>
        <select class="select" v-model="state.region" aria-label="区域">
          <option value="">全部区域</option>
          <option v-for="r in meta.regions" :key="r" :value="r">{{ r }}</option>
        </select>
      </div>
      <div class="field">
        <label>排序</label>
        <select class="select" v-model="state.sort" aria-label="排序方式">
          <option value="messages">统计诉求量</option>
          <option value="coverage">主题覆盖率</option>
          <option value="quarters">覆盖季度数</option>
          <option value="name">城市名称</option>
        </select>
      </div>
      <div class="field grow">
        <label>快速查找</label>
        <input class="input" v-model="state.text" aria-label="快速查找" placeholder="输入城市名、省份或编码" />
      </div>
      <div class="summary tiny muted">
        当前 {{ totals.cities }} 城 · 合计 {{ fmtInt(totals.messages) }} 条
      </div>
    </section>

    <section class="panel table-wrap">
      <AsyncBlock :loading="state.loading" :error="state.error" :empty="filtered.length === 0" empty-text="没有匹配的城市">
        <table class="table">
          <thead>
            <tr>
              <th class="r" style="width: 60px">排名</th>
              <th>城市</th>
              <th>省份 / 区域</th>
              <th class="r">统计诉求量</th>
              <th class="r">主题分类覆盖率</th>
              <th class="r">覆盖季度数</th>
              <th>数据状态</th>
              <th style="width: 160px">操作</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="(r, i) in filtered" :key="r.reporting_city_id">
              <td class="r num muted">{{ i + 1 }}</td>
              <td>
                <button class="city-link" @click="openReport(r.reporting_city_id)">{{ r.reporting_city_name }}</button>
                <span class="tiny faint city-id">编码 {{ r.reporting_city_id }}</span>
              </td>
              <td class="small">{{ r.reporting_province }} <span class="muted">/ {{ r.reporting_region }}</span></td>
              <td class="r num">{{ fmtInt(r.messages) }}</td>
              <td class="r num">{{ fmtPct(coveragePct(r), 1) }}</td>
              <td class="r num">{{ r.distinct_quarters }}</td>
              <td>
                <span v-if="r.distinct_quarters === 0" class="chip warn">无季度数据</span>
                <span v-else class="chip ok">可生成简报</span>
              </td>
              <td>
                <button class="btn small" @click="openReport(r.reporting_city_id)">查看简报</button>
                <button class="btn ghost small" @click="locate(r.reporting_city_id)">地图定位</button>
              </td>
            </tr>
          </tbody>
        </table>
      </AsyncBlock>
    </section>

    <p class="tiny muted foot">
      覆盖率 = 主题分类成功记录 / 统计可用记录。列表合计为地图可归属城市全部记录（含无有效日期与未分类），与“地图统计口径”（有日期且分类成功）不同；身份总量另含已确认重复入库记录（仅从统计层排除，不物理删除）。
      <template v-if="noQuarterNames.length">
        <br/>无季度数据城市：{{ noQuarterNames.join('、') }}（记录无有效发帖日期，不虚构季度；累计量正常显示）。
      </template>
    </p>
  </div>
</template>

<style scoped>
.page-head { margin-bottom: 12px; }
.page-head h1 { font-size: var(--text-xl); }
.page-head p { margin-top: 4px; }
.filters {
  display: flex; align-items: flex-end; gap: 14px; flex-wrap: wrap;
  padding: 12px 16px;
}
.filters .select { min-width: 140px; }
.summary { align-self: center; margin-left: auto; }
.table-wrap { margin-top: 10px; overflow: auto; }
.city-link { background: none; border: 0; padding: 0; font: inherit; color: var(--c-brand); cursor: pointer; }
.city-link:hover { text-decoration: underline; }
.city-id { display: block; margin-top: 1px; }
.foot { margin-top: 10px; }
</style>
