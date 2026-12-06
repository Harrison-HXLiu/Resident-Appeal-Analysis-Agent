<script setup lang="ts">
import { nextTick, onMounted, ref } from 'vue'
import * as echarts from 'echarts'
import { api, HttpError } from '../api/client'
import type { FactPack } from '../types'

const props = defineProps<{ cityId: string; quarter: string }>()

const pack = ref<FactPack | null>(null)
const error = ref<string | null>(null)
const loading = ref(true)
const exportMsg = ref<string | null>(null)
const exporting = ref(false)
const featureEl = ref<HTMLDivElement | null>(null)
const issueEl = ref<HTMLDivElement | null>(null)

function fmt(n: number | undefined | null) {
  return n === null || n === undefined ? '—' : n.toLocaleString('zh-CN')
}
function pct(v: number | undefined | null) {
  return v === null || v === undefined ? '—' : `${(v * 100).toFixed(2)}%`
}
function pp(v: number | undefined | null) {
  return v === null || v === undefined ? '—' : `${v > 0 ? '+' : ''}${v.toFixed(2)}pp`
}
function badgeClass(status: string) {
  if (status === 'available') return 'badge ok'
  if (status === 'degraded') return 'badge warn'
  if (status === 'pending_approval') return 'badge warn'
  return 'badge bad'
}

async function doExport() {
  exporting.value = true
  exportMsg.value = null
  try {
    const response = await api.exportTask(
      props.cityId,
      props.quarter,
      'markdown',
      `web-${props.cityId}-${props.quarter}`
    )
    const task = response.data
    exportMsg.value = `导出完成：${task.status}，${fmt(task.artifact_bytes)} 字节`
    window.open(api.downloadUrl(task.task_id), '_blank')
  } catch (e) {
    exportMsg.value = e instanceof HttpError ? `导出失败 ${e.status}：${e.detail}` : String(e)
  } finally {
    exporting.value = false
  }
}

onMounted(async () => {
  try {
    const response = await api.factPack(props.cityId, props.quarter)
    pack.value = response.data
    await nextTick()

    const top = pack.value.part2_top_issues
    if (issueEl.value && top?.items?.length) {
      const chart = echarts.init(issueEl.value)
      chart.setOption({
        grid: { left: 150, right: 60, top: 10, bottom: 24 },
        tooltip: {},
        xAxis: { type: 'value' },
        yAxis: { type: 'category', data: top.items.map((i: any) => i.l2_name).reverse() },
        series: [
          {
            type: 'bar',
            data: top.items.map((i: any) => i.share_pct).reverse(),
            itemStyle: { color: '#1a56db' },
            label: { show: true, position: 'right', formatter: '{c}%' }
          }
        ]
      })
      window.addEventListener('resize', () => chart.resize())
    }

    const feat = pack.value.part3_features
    if (featureEl.value && feat?.status === 'AVAILABLE' && feat.items?.length) {
      const primaryId = feat.primary_statistic_id
      const items = feat.items
      const cityShares = items.map((i: any) => i.statistics[primaryId].city_share * 100)
      const refShares = items.map((i: any) => i.statistics[primaryId].reference_share * 100)
      const chart = echarts.init(featureEl.value)
      chart.setOption({
        grid: { left: 130, right: 40, top: 20, bottom: 30 },
        tooltip: { trigger: 'axis' },
        legend: { data: ['本市占比', '参考均值'] },
        xAxis: { type: 'value' },
        yAxis: { type: 'category', data: items.map((i: any) => i.l2_name) },
        series: [
          { name: '本市占比', type: 'bar', data: cityShares, itemStyle: { color: '#2f7d32' } },
          {
            name: '参考均值',
            type: 'scatter',
            symbol: 'rect',
            symbolSize: [3, 22],
            data: refShares,
            itemStyle: { color: '#c62828' }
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
  <div v-else-if="error" class="card notice bad">{{ error }}</div>
  <div v-else-if="pack">
    <h2>
      {{ pack.city.city_name }}（{{ pack.binding?.city_id || cityId }}）{{ pack.period.label }}
    </h2>
    <p class="meta">
      报告ID <code>{{ pack.report_id }}</code> ｜ 数据就绪等级 <code>{{ pack.data_readiness }}</code> ｜
      完整报告 <strong>{{ pack.full_report_available ? '是' : '否' }}</strong>
    </p>
    <p class="meta">
      章节状态：
      <span v-for="(status, key) in pack.sections_status" :key="key" style="margin-right: 8px">
        {{ key }} <span :class="badgeClass(status)">{{ status }}</span>
      </span>
    </p>
    <p class="meta">
      身份量 {{ fmt(pack.identity_accounting.identity_count as number) }} ｜ 统计可用量
      {{ fmt(pack.identity_accounting.statistical_record_count as number) }} ｜ 确认重复排除
      {{ fmt(pack.identity_accounting.confirmed_duplicate_count as number) }}
    </p>

    <div class="card">
      <h3>一、城市画像</h3>
      <div class="cards">
        <div class="card" v-for="card in pack.part1_profile.cards" :key="card.key">
          <div class="label">{{ card.label }}</div>
          <div class="value" style="font-size: 18px">
            {{ card.key === 'total_messages' ? `${fmt(card.value)} 条` : card.value || '—' }}
          </div>
          <div class="note">{{ card.category_label || card.observed || '' }}</div>
        </div>
      </div>
      <p class="meta">{{ pack.part1_profile.department?.selection_note }}</p>
    </div>

    <div class="card">
      <h3>二、最关注十大问题</h3>
      <p class="meta">分母：主题成功分类 {{ fmt(pack.part2_top_issues.denominator) }} 条</p>
      <div v-if="pack.part2_top_issues.warning" class="notice">{{ pack.part2_top_issues.warning }}</div>
      <div ref="issueEl" class="chart tall"></div>
      <p><strong>{{ pack.part2_top_issues.summary_sentence }}</strong></p>
      <table>
        <thead>
          <tr><th>#</th><th>二级议题</th><th>一级领域</th><th>条数</th><th>占比</th><th>低支持</th></tr>
        </thead>
        <tbody>
          <tr v-for="(item, idx) in pack.part2_top_issues.items" :key="item.l2_id">
            <td>{{ idx + 1 }}</td>
            <td>{{ item.l2_name }}（{{ item.l2_id }}）</td>
            <td>{{ item.l1_name }}</td>
            <td>{{ fmt(item.messages) }}</td>
            <td>{{ item.share_pct }}%</td>
            <td>{{ item.low_support ? '是' : '否' }}</td>
          </tr>
        </tbody>
      </table>
    </div>

    <div class="card">
      <h3>三、本市特色</h3>
      <p class="meta">
        参考政策 <code>{{ pack.part3_features.policy?.policy_id }}</code> ｜ 假设状态
        <span class="badge warn">{{ pack.part3_features.policy?.approval_status }}</span>
      </p>
      <template v-if="pack.part3_features.status === 'AVAILABLE'">
        <div ref="featureEl" class="chart"></div>
        <table>
          <thead>
            <tr><th>议题</th><th>统计</th><th>本市占比</th><th>参考均值</th><th>差异</th><th>参考城市数</th><th>可比性</th></tr>
          </thead>
          <tbody>
            <template v-for="item in pack.part3_features.items" :key="item.l2_id">
              <tr v-for="(payload, statId) in item.statistics" :key="statId">
                <td>{{ item.l2_name }}</td>
                <td><code>{{ statId }}</code></td>
                <td>{{ pct(payload.city_share) }}</td>
                <td>{{ pct(payload.reference_share) }}</td>
                <td>{{ pp(payload.delta_pp) }}</td>
                <td>{{ payload.reference_city_count }}</td>
                <td>{{ payload.comparability_status }}</td>
              </tr>
            </template>
          </tbody>
        </table>
        <p v-for="(cohort, statId) in pack.part3_features.reference_cohorts" :key="statId" class="meta">
          <code>{{ statId }}</code>：计划 {{ cohort.planned_city_count }} 城，实际 {{ cohort.actual_city_count }} 城，
          质量 <code>{{ cohort.reference_quality_status }}</code>，有效权重 <code>{{ cohort.effective_weighting }}</code>
        </p>
      </template>
      <div v-else class="notice">不生成特色议题：{{ pack.part3_features.reason }}</div>
    </div>

    <div class="card">
      <h3>四、典型市民声音</h3>
      <template v-if="pack.part4_cases.status === 'AGGREGATE_ONLY'">
        <p class="meta">
          本节为议题级聚合描述，由本期真实统计归纳，<strong>不是具体居民案例，也不是居民原话</strong>。
        </p>
        <blockquote v-for="(desc, idx) in pack.part4_cases.aggregate_descriptions" :key="idx">
          {{ desc.text }}
        </blockquote>
        <p class="meta">{{ pack.part4_cases.reason_for_no_quotes }}</p>
      </template>
      <div v-else class="notice">{{ pack.part4_cases.reason || '案例不可用' }}</div>
    </div>

    <div class="card">
      <h3>五、本季变化</h3>
      <template v-if="pack.part5_changes.status === 'AVAILABLE'">
        <div class="cards">
          <div class="card" v-for="item in pack.part5_changes.items" :key="item.l2_id">
            <div class="label">{{ item.l2_name }}</div>
            <div class="value" style="font-size: 16px">
              {{ item.previous_share_pct }}% → {{ item.current_share_pct }}%
            </div>
            <div class="note">
              {{ pp(item.diff_pp) }} {{ item.direction === 'up' ? '↗ 上升' : item.direction === 'down' ? '↘ 下降' : '→ 持平' }}
            </div>
          </div>
        </div>
        <p class="meta">{{ pack.part5_changes.comparability?.note }}</p>
      </template>
      <div v-else class="notice">{{ pack.part5_changes.reason || '无可比季度' }}</div>
    </div>

    <div class="card">
      <h3>数据覆盖与限制</h3>
      <dl class="kv">
        <dt>观测天数比例</dt><dd>{{ pack.period.coverage?.observed_days_ratio }}</dd>
        <dt>观测日期跨度</dt>
        <dd>{{ pack.period.coverage?.observed_date_span?.start }} → {{ pack.period.coverage?.observed_date_span?.end }}</dd>
        <dt>采集覆盖率</dt><dd>{{ pack.period.coverage?.acquisition_coverage }}</dd>
        <dt>季度完整度</dt><dd>{{ pack.period.coverage?.quarter_completeness }}</dd>
      </dl>
      <ul>
        <li v-for="(item, idx) in pack.limitations" :key="idx">{{ item }}</li>
      </ul>
      <button class="primary" :disabled="exporting" @click="doExport">
        {{ exporting ? '导出中…' : '导出 Markdown 报告' }}
      </button>
      <p v-if="exportMsg" class="meta">{{ exportMsg }}</p>
    </div>
  </div>
</template>
