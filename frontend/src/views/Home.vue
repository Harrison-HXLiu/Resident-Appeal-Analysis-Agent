<script setup lang="ts">
import { onMounted, ref } from 'vue'
import * as echarts from 'echarts'
import { api, HttpError } from '../api/client'
import type { NationalOverview } from '../types'

const overview = ref<NationalOverview | null>(null)
const versions = ref<Record<string, any> | null>(null)
const l1 = ref<any[]>([])
const ctype = ref<any[]>([])
const error = ref<string | null>(null)
const loading = ref(true)
const chartEl = ref<HTMLDivElement | null>(null)

function fmt(n: number | undefined | null) {
  return n === null || n === undefined ? '—' : n.toLocaleString('zh-CN')
}

onMounted(async () => {
  try {
    const [v, n] = await Promise.all([api.versions(), api.national()])
    versions.value = v.data
    overview.value = n.data.overview
    l1.value = n.data.l1
    ctype.value = n.data.ctype
    if (chartEl.value) {
      const chart = echarts.init(chartEl.value)
      chart.setOption({
        grid: { left: 90, right: 30, top: 20, bottom: 30 },
        tooltip: {},
        xAxis: { type: 'value' },
        yAxis: {
          type: 'category',
          data: l1.value.map((r) => r.v3_topic_l1_id).reverse()
        },
        series: [
          {
            type: 'bar',
            data: l1.value.map((r) => r.messages).reverse(),
            itemStyle: { color: '#1a56db' }
          }
        ]
      })
      window.addEventListener('resize', () => chart.resize())
    }
  } catch (e) {
    error.value = e instanceof HttpError ? `${e.status} ${e.detail}` : String(e)
  } finally {
    loading.value = false
  }
})
</script>

<template>
  <div v-if="loading" class="card">加载中…</div>
  <div v-else-if="error" class="card notice bad">加载失败：{{ error }}</div>
  <div v-else>
    <h2>全国累计统计</h2>
    <p class="meta">
      数据版本 <code>{{ versions?.release_id }}</code> ｜ 统计口径
      <code>{{ versions?.statistics_version }}</code> ｜ 标签体系
      <code>{{ versions?.taxonomy_version }}</code> ｜ 审批状态
      <span class="badge warn">{{ versions?.approval_status }}</span> ｜ 人工验证
      <span class="badge warn">{{ versions?.manual_validation }}</span>
    </p>

    <div class="cards">
      <div class="card">
        <div class="label">当前留言身份量</div>
        <div class="value">{{ fmt(overview?.identity_rows) }}</div>
        <div class="note">全部当前身份，含已标记的重复入库记录</div>
      </div>
      <div class="card">
        <div class="label">统计可用记录</div>
        <div class="value">{{ fmt(overview?.current_identity_rows) }}</div>
        <div class="note">进入业务统计的记录</div>
      </div>
      <div class="card">
        <div class="label">确认重复排除</div>
        <div class="value">{{ fmt(overview?.duplicate_ingestion_rows) }}</div>
        <div class="note">身份量 − 重复 = 统计可用量</div>
      </div>
      <div class="card">
        <div class="label">主题成功分类</div>
        <div class="value">{{ fmt(overview?.topic_ok_rows) }}</div>
        <div class="note">主题占比的分母</div>
      </div>
      <div class="card">
        <div class="label">候选报告城市</div>
        <div class="value">{{ fmt(overview?.distinct_reporting_city_ids) }}</div>
        <div class="note">仅含已验证 reporting_city_id</div>
      </div>
      <div class="card">
        <div class="label">未知地域</div>
        <div class="value">{{ fmt(overview?.unknown_geography_rows) }}</div>
        <div class="note">单列，不并入任何城市</div>
      </div>
      <div class="card">
        <div class="label">观测范围</div>
        <div class="value" style="font-size: 15px">
          {{ overview?.observed_start }} → {{ overview?.observed_end }}
        </div>
        <div class="note">统计截止 {{ overview?.date_cutoff }}（冻结口径）</div>
      </div>
      <div class="card">
        <div class="label">有效回复日期间隔</div>
        <div class="value">{{ fmt(overview?.valid_reply_interval_rows) }}</div>
        <div class="note">公开回复日期间隔，非行政办结耗时</div>
      </div>
    </div>

    <div class="card">
      <h3>一级主题分布（条数）</h3>
      <div ref="chartEl" class="chart"></div>
      <p class="meta">
        分母：主题成功分类 {{ fmt(overview?.topic_ok_rows) }} 条。标签为 V3 模型候选，
        参考来源为同源 AI 盲标，不是人工真值。
      </p>
    </div>

    <div class="card">
      <h3>诉求性质（模型候选）</h3>
      <table>
        <thead>
          <tr><th>类别</th><th>条数</th></tr>
        </thead>
        <tbody>
          <tr v-for="row in ctype" :key="row.v3_predicted_type">
            <td>{{ row.v3_predicted_type }}</td>
            <td>{{ fmt(row.messages) }}</td>
          </tr>
        </tbody>
      </table>
      <p class="meta">
        分母：ctype 成功分类 {{ fmt(overview?.ctype_ok_rows) }} 条。高置信子集仅作辅助展示，
        不代表全部诉求结构。
      </p>
    </div>

    <div class="notice">
      地图部分阻塞：项目内缺少来源合法、行政边界适当且与 reporting_city_id 兼容的 GeoJSON，
      按要求先提供真实城市列表与筛选，不用静态截图冒充可运行地图。
    </div>
  </div>
</template>
