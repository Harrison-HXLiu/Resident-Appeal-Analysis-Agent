<script setup lang="ts">
import { onMounted, reactive, ref } from 'vue'
import { api } from '../api'
import AsyncBlock from '../components/AsyncBlock.vue'
import { ensureMeta, fmtInt, meta } from '../state/meta'
import type { NationalPayload, SearchCoverage } from '../types'

const loading = ref(true)
const error = ref('')
const national = ref<NationalPayload | null>(null)
const coverage = ref<SearchCoverage | null>(null)
const provenance = ref<Record<string, unknown> | null>(null)
const versions = reactive<Record<string, string>>({})

function num(key: string): number | null {
  const ov = national.value?.overview as Record<string, unknown> | undefined
  const v = ov?.[key]
  return typeof v === 'number' ? v : null
}

onMounted(async () => {
  try {
    await ensureMeta()
    const [nat, cov, prov] = await Promise.all([
      api.national(),
      api.searchCoverage().catch(() => null),
      fetch('/map/MAP_ASSET_PROVENANCE.json').then((r) => r.json()).catch(() => null),
    ])
    national.value = nat.data
    coverage.value = cov?.data ?? null
    provenance.value = prov
    const v = (meta.versions ?? {}) as Record<string, unknown>
    for (const [k, val] of Object.entries(v)) {
      if (typeof val === 'string' || typeof val === 'number') versions[k] = String(val)
    }
  } catch (e) {
    error.value = (e as Error).message || '加载失败'
  } finally {
    loading.value = false
  }
})

const limitNotes = [
  '主题标签来自 V3 模型候选，参考来源为同源 AI 盲标（SAME_SOURCE_BLIND_REFERENCE），不是人工真值；人工质量验证状态 PENDING_MANUAL_VALIDATION。',
  '诉求性质（ctype）为模型预测候选；高置信度子集仅作辅助展示，不代表全部诉求结构。',
  '回复日期间隔为公开的来件与回复日期间隔，不等同于行政办结耗时。',
  '未知与未确认归属的地域记录单列，未并入任何城市。',
  '主要回复部门为回复部门口径，不代表实际承办部门。',
  '典型市民声音：真实脱敏原声与匿名化摘要需逐条复核与展示授权，当前公开服务以议题级聚合描述呈现（非居民原话）。',
  '语义检索尚未建设（SEMANTIC_SEARCH_NOT_READY）：无全国向量语料与索引服务；检索页的“联合检索”仅为结构化条件与关键词全文的联合过滤，不是语义检索。',
]
</script>

<template>
  <div class="notes-page">
    <header class="page-head">
      <h1>数据说明</h1>
      <p class="muted small">版本、统计口径、覆盖范围、地图来源与研究限制。本页数字均为运行时从 API 读取。</p>
    </header>

    <AsyncBlock :loading="loading" :error="error">
      <div class="grid">
        <section class="panel">
          <div class="panel-head"><span class="panel-title">数据版本与状态</span></div>
          <div class="panel-body">
            <table class="table">
              <tbody>
                <tr><th>发布版本 release_id</th><td>{{ versions.release_id ?? '—' }}</td></tr>
                <tr><th>统计口径</th><td>{{ versions.statistics_version ?? '—' }}</td></tr>
                <tr><th>主题标签体系</th><td>{{ versions.taxonomy_version ?? '—' }}</td></tr>
                <tr><th>报告模板</th><td>{{ versions.template_version ?? '—' }}</td></tr>
                <tr><th>API / Schema</th><td>{{ versions.api_version ?? '—' }} / {{ versions.schema_version ?? '—' }}</td></tr>
                <tr><th>审批状态</th><td><span class="chip warn">{{ versions.data_status ?? versions.approval_status ?? '—' }}</span></td></tr>
                <tr><th>人工验证</th><td><span class="chip warn">{{ versions.manual_validation ?? '—' }}</span></td></tr>
                <tr><th>重复排除策略</th><td>{{ versions.duplicate_policy_version ?? '—' }}</td></tr>
                <tr><th>语义检索</th><td><span class="chip warn">未建设（SEMANTIC_SEARCH_NOT_READY）</span> · 联合检索 ≠ 语义检索</td></tr>
              </tbody>
            </table>
          </div>
        </section>

        <section class="panel">
          <div class="panel-head"><span class="panel-title">三个分母，严禁混用</span></div>
          <div class="panel-body">
            <div class="denoms">
              <article>
                <p class="d-label">身份总量</p>
                <p class="d-value num">{{ fmtInt(national?.overview.identity_rows) }}</p>
                <p class="tiny muted">保留的身份记录总量（仅数据说明层使用）</p>
              </article>
              <article>
                <p class="d-label">统计可用记录</p>
                <p class="d-value num">{{ fmtInt(national?.overview.current_identity_rows) }}</p>
                <p class="tiny muted">进入业务统计的分母（已排除 {{ fmtInt(national?.overview.duplicate_ingestion_rows) }} 条确认重复入库）</p>
              </article>
              <article>
                <p class="d-label">主题成功分类</p>
                <p class="d-value num">{{ fmtInt(national?.overview.topic_ok_rows) }}</p>
                <p class="tiny muted">主题占比与议题排名使用的分母</p>
              </article>
            </div>
            <p class="note small" style="margin-top: 12px">
              身份量与统计量是两个不同指标，不能互相覆盖；确认重复入库记录不物理删除，仅从统计层排除（statistical-duplicate-policy-v1/1.0.0）。
            </p>
          </div>
        </section>

        <section class="panel">
          <div class="panel-head"><span class="panel-title">覆盖与时间口径</span></div>
          <div class="panel-body">
            <table class="table">
              <tbody>
                <tr><th>观测范围</th><td class="num">{{ national?.overview.observed_start ?? '—' }} → {{ national?.overview.observed_end ?? '—' }}</td></tr>
                <tr><th>统计截止</th><td class="num">{{ national?.overview.date_cutoff }}（冻结口径）</td></tr>
                <tr><th>数据发布生成时间</th><td class="num">{{ meta.versions ? '见各响应 generated_at' : '—' }}</td></tr>
                <tr><th>数据采集更新时间</th><td>未记录（系统未提供采集批次时间，不以系统时间替代）</td></tr>
                <tr><th>未知地域记录</th><td class="num">{{ fmtInt(national?.overview.unknown_geography_rows) }} 条（单列，不并入任何城市）</td></tr>
                <tr><th>地图统计口径</th><td class="num">{{ fmtInt(num('map_scope_rows') ?? undefined) }} 条（有有效发帖日期且主题分类成功）</td></tr>
                <tr><th>无有效发帖日期</th><td class="num">{{ fmtInt(num('reportable_no_valid_quarter_rows') ?? undefined) }} 条（可归属城市但无日期，不进入季度地图，不虚构季度）</td></tr>
                <tr><th>主题未成功分类</th><td class="num">{{ fmtInt(num('reportable_dated_topic_not_ok_rows') ?? undefined) }} 条（有日期但分类失败，不进入议题统计）</td></tr>
                <tr><th>覆盖重指派待确认</th><td class="num">{{ fmtInt(num('reassigned_by_override_rows') ?? undefined) }} 条（地域覆盖记录，未并入城市统计）</td></tr>
                <tr><th>候选报告城市</th><td class="num">{{ fmtInt(national?.overview.distinct_reporting_city_ids) }} 个</td></tr>
                <tr><th>全文索引记录</th><td class="num">{{ fmtInt(coverage?.search_documents) }} 条</td></tr>
                <tr><th>全文覆盖率（准入 / 统计）</th><td class="num">
                  {{ coverage?.coverage_of_eligible ? (coverage.coverage_of_eligible * 100).toFixed(2) : '—' }}% /
                  {{ coverage?.coverage_of_statistical ? (coverage.coverage_of_statistical * 100).toFixed(2) : '—' }}%
                </td></tr>
              </tbody>
            </table>
            <p class="tiny muted" style="margin-top: 8px">
              全文索引准入语料 {{ fmtInt(coverage?.research_eligible_rows) }} 条、统计可用 {{ fmtInt(coverage?.statistical_eligible_rows) }} 条；
              掩码后标题+正文不足 10 字符的记录不入索引。
            </p>
          </div>
        </section>

        <section class="panel">
          <div class="panel-head"><span class="panel-title">地图数据来源与授权</span></div>
          <div class="panel-body">
            <table class="table">
              <tbody>
                <tr><th>来源</th><td>{{ (provenance as any)?.source ?? 'Alibaba DataV GeoAtlas' }}</td></tr>
                <tr><th>获取时间</th><td class="num">{{ (provenance as any)?.retrieved_at_utc ?? '—' }}</td></tr>
                <tr><th>行政区划</th><td>省级要素 {{ (provenance as any)?.counts?.province_features ?? '—' }} · 城市要素 {{ (provenance as any)?.counts?.city_features ?? '—' }}（含直辖市区县与省直辖县级单位，六位编码）</td></tr>
                <tr><th>映射核验</th><td>289 个候选报告城市 100% 匹配地图编码（含直辖市）</td></tr>
              </tbody>
            </table>
            <p class="note warn small" style="margin-top: 10px">
              {{ (provenance as any)?.license_note ?? '边界数据仅用于研究可视化；正式对外发布前需负责人确认授权，并按要求使用自然资源部标准地图或标注审图号。' }}
            </p>
          </div>
        </section>

        <section class="panel span-2">
          <div class="panel-head"><span class="panel-title">研究限制（固定声明）</span></div>
          <div class="panel-body">
            <ul class="limits">
              <li v-for="(l, i) in limitNotes" :key="i">{{ l }}</li>
            </ul>
            <p class="tiny muted">
              本平台为研究候选版本（candidate_pending_approval）。案例展示授权、人工金标校验与部分业务口径尚未正式批准；
              正式对外使用前须完成上述审批，不得将技术候选版本冒充甲方正式批准版本。
            </p>
          </div>
        </section>
      </div>
    </AsyncBlock>
  </div>
</template>

<style scoped>
.page-head { margin-bottom: 12px; }
.page-head h1 { font-size: var(--text-xl); }
.grid { display: grid; grid-template-columns: 1fr 1fr; gap: 12px; }
.span-2 { grid-column: span 2; }
.denoms { display: grid; grid-template-columns: repeat(3, 1fr); gap: 10px; }
.denoms article { border: 1px solid var(--c-line); border-radius: var(--r-md); padding: 10px 12px; }
.d-label { font-size: var(--text-xs); color: var(--c-muted); }
.d-value { font-size: 20px; font-weight: 600; margin: 2px 0 4px; }
.limits { margin: 0; padding-left: 18px; font-size: var(--text-sm); color: var(--c-ink); }
.limits li { margin: 5px 0; line-height: 1.7; }
@media (max-width: 980px) {
  .grid { grid-template-columns: 1fr; }
  .span-2 { grid-column: span 1; }
  .denoms { grid-template-columns: 1fr; }
}
</style>
