<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { useRouter } from 'vue-router'
import { api, HttpError } from '../api/client'

const router = useRouter()
const years = ref<string[]>([])
const quarters = ref<string[]>([])
const provinces = ref<string[]>([])
const regions = ref<string[]>([])
const topicsL1 = ref<any[]>([])
const topicsL2 = ref<any[]>([])
const ctypes = ref<any[]>([])

const year = ref('')
const quarter = ref('')
const province = ref('')
const region = ref('')
const l1 = ref('')
const l2 = ref('')
const ctype = ref('')
const groupBy = ref<'city' | 'province' | 'national'>('city')

const rows = ref<any[]>([])
const joint = ref('')
const denom = ref<number | null>(null)
const limitations = ref<string[]>([])
const error = ref<string | null>(null)
const loading = ref(false)

const l2Options = computed(() => (l1.value ? topicsL2.value.filter((t) => t.l1_id === l1.value) : topicsL2.value))

async function load() {
  loading.value = true
  error.value = null
  try {
    const response = await api.mapAggregate({
      year: year.value || undefined,
      quarter: quarter.value || undefined,
      province: province.value || undefined,
      region: region.value || undefined,
      l1: l1.value || undefined,
      l2: l2.value || undefined,
      ctype: ctype.value || undefined,
      group_by: groupBy.value,
      limit: '500'
    })
    rows.value = response.data.rows
    joint.value = response.data.joint
    denom.value = response.denominators?.topic_ok_rows ?? null
    limitations.value = response.limitations ?? []
  } catch (e) {
    error.value = e instanceof HttpError ? `${e.status} ${e.detail}` : String(e)
    rows.value = []
  } finally {
    loading.value = false
  }
}

function openCity(cityId: string) {
  const targetQuarter = quarter.value
  if (!targetQuarter) {
    error.value = '请先选择季度，再打开城市报告'
    return
  }
  router.push(`/report/${cityId}/${targetQuarter}`)
}

onMounted(async () => {
  try {
    const [y, q, p, r, t, c] = await Promise.all([
      api.dictionaries('years'),
      api.dictionaries('quarters'),
      api.dictionaries('provinces'),
      api.dictionaries('regions'),
      api.dictionaries('topics'),
      api.dictionaries('ctypes')
    ])
    years.value = y.data.values
    quarters.value = [...q.data.values].reverse()
    provinces.value = p.data.values
    regions.value = r.data.values
    topicsL1.value = t.data.values.l1
    topicsL2.value = t.data.values.l2
    ctypes.value = c.data.values
    await load()
  } catch (e) {
    error.value = e instanceof HttpError ? `${e.status} ${e.detail}` : String(e)
  }
})
</script>

<template>
  <h2>城市与筛选</h2>
  <div class="notice">
    地图部分阻塞：缺少来源合法的行政区划 GeoJSON。本页以真实城市列表 + 真实预聚合筛选替代，
    所有数字来自接口，前端不计算分母。
  </div>

  <div class="card">
    <div class="row">
      <label>年份
        <select v-model="year" @change="quarter = ''">
          <option value="">全部</option>
          <option v-for="y in years" :key="y" :value="y">{{ y }}</option>
        </select>
      </label>
      <label>季度
        <select v-model="quarter">
          <option value="">全部</option>
          <option v-for="q in quarters" :key="q" :value="q">{{ q }}</option>
        </select>
      </label>
      <label>省份
        <select v-model="province">
          <option value="">全部</option>
          <option v-for="p in provinces" :key="p" :value="p">{{ p }}</option>
        </select>
      </label>
      <label>区域
        <select v-model="region">
          <option value="">全部</option>
          <option v-for="r in regions" :key="r" :value="r">{{ r }}</option>
        </select>
      </label>
      <label>一级主题
        <select v-model="l1" @change="l2 = ''">
          <option value="">全部</option>
          <option v-for="t in topicsL1" :key="t.id" :value="t.id">{{ t.id }} {{ t.name }}</option>
        </select>
      </label>
      <label>二级议题
        <select v-model="l2">
          <option value="">全部</option>
          <option v-for="t in l2Options" :key="t.id" :value="t.id">{{ t.id }} {{ t.name }}</option>
        </select>
      </label>
      <label>诉求性质
        <select v-model="ctype">
          <option value="">全部</option>
          <option v-for="c in ctypes" :key="c.id" :value="c.id">{{ c.id }}</option>
        </select>
      </label>
      <label>聚合
        <select v-model="groupBy">
          <option value="city">按城市</option>
          <option value="province">按省份</option>
          <option value="national">全国</option>
        </select>
      </label>
      <button class="primary" :disabled="loading" @click="load">{{ loading ? '查询中…' : '查询' }}</button>
    </div>
    <p class="meta" style="margin-top: 8px">
      联合表：<code>{{ joint || '—' }}</code> ｜ 主题分母：
      {{ denom === null ? '—' : denom.toLocaleString('zh-CN') }}
    </p>
    <p v-for="(item, idx) in limitations" :key="idx" class="meta">· {{ item }}</p>
  </div>

  <div v-if="error" class="card notice bad">{{ error }}</div>

  <div class="card">
    <table v-if="rows.length">
      <thead>
        <tr>
          <th>#</th>
          <th v-if="groupBy === 'city'">城市</th>
          <th v-if="groupBy !== 'national'">省份</th>
          <th v-if="groupBy === 'city'">区域</th>
          <th>条数</th>
        </tr>
      </thead>
      <tbody>
        <tr v-for="(row, idx) in rows" :key="idx" @click="groupBy === 'city' && openCity(row.city_id)">
          <td>{{ idx + 1 }}</td>
          <td v-if="groupBy === 'city'">{{ row.city_name }}（{{ row.city_id }}）</td>
          <td v-if="groupBy !== 'national'">{{ row.province }}</td>
          <td v-if="groupBy === 'city'">{{ row.region }}</td>
          <td>{{ row.messages.toLocaleString('zh-CN') }}</td>
        </tr>
      </tbody>
    </table>
    <p v-else class="meta">所选组合没有真实数据；不做事后推断。</p>
  </div>
</template>
