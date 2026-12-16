<script setup lang="ts">
import { computed, onMounted, reactive, ref } from 'vue'
import { api } from '../api'
import AsyncBlock from '../components/AsyncBlock.vue'
import { ensureMeta, fmtInt, meta } from '../state/meta'
import type { AttributeDimension, AttributesOverview, NationalPayload, SearchCoverage } from '../types'

const loading = ref(true)
const error = ref('')
const national = ref<NationalPayload | null>(null)
const coverage = ref<SearchCoverage | null>(null)
const provenance = ref<Record<string, unknown> | null>(null)
const generatedAt = ref('')
const mapCodes = ref<string[]>([])
const versions = reactive<Record<string, string>>({})
const attributes = ref<AttributesOverview | null>(null)

function num(key: string): number | null {
  const ov = national.value?.overview as Record<string, unknown> | undefined
  const v = ov?.[key]
  return typeof v === 'number' ? v : null
}

onMounted(async () => {
  try {
    await ensureMeta()
    const [nat, cov, prov, codes] = await Promise.all([
      api.national(),
      api.searchCoverage().catch(() => null),
      fetch('/map/MAP_ASSET_PROVENANCE.json').then((r) => r.json()).catch(() => null),
      fetch('/map/city_centroids_ea.json')
        .then((r) => r.json())
        .then((j) => Object.keys(j as Record<string, unknown>))
        .catch(() => [] as string[]),
    ])
    national.value = nat.data
    generatedAt.value = nat.generated_at ?? ''
    api.attributesOverview().then((r) => { attributes.value = r.data }).catch(() => { attributes.value = null })
    coverage.value = cov?.data ?? null
    provenance.value = prov
    mapCodes.value = codes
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

/* ---- 四维研究属性（仅四维；旧 ctype 接口保留兼容，不在新版展示） ---- */

const attributeDims = computed<AttributeDimension[]>(() => {
  const dims = attributes.value?.dimensions
  if (!dims) return []
  const order = ['nature', 'sentiment', 'response_efficiency', 'response_mode']
  return order.map((k) => dims[k]).filter((d): d is AttributeDimension => !!d)
})

function pctOrDash(v: number | null | undefined): string {
  return typeof v === 'number' ? `${(v * 100).toFixed(2)}%` : '—'
}

function dimSummary(d: AttributeDimension): string {
  if (d.key === 'response_efficiency') {
    const dur = d.duration_nonnegative ?? {}
    return `${d.metric_name ?? '已记录回复时间差'} · 有效样本 ${fmtInt(Number(dur.n ?? 0))} · 中位数 ${dur.median_days ?? '—'} 天 · P90 ${dur.p90_days ?? '—'} 天`
  }
  if (d.key === 'response_mode') {
    return `可归类率 ${pctOrDash(d.final_is_applicable_rate)} · 多标签率 ${pctOrDash(d.multi_label_rate_among_applicable)} · n=${fmtInt(d.n)}`
  }
  return `SFT dev 与 AI 参考一致 ${pctOrDash(d.sft_dev_vs_ai_ref)}（基座 ${pctOrDash(d.base_zero_shot_dev_vs_ai_ref)}；样本 n=${fmtInt(d.sample_n)}）`
}

function dimTop(d: AttributeDimension) {
  return (d.distribution ?? []).slice(0, 5)
}

/* ---- 地图编码匹配（运行时计算，不写死数字） ---- */

const cityCount = computed(() => num('distinct_reporting_city_ids') ?? meta.cities.length)

const matchedCities = computed(() => {
  if (!mapCodes.value.length) return null
  const set = new Set(mapCodes.value)
  return meta.cities.filter((c) => set.has(c.reporting_city_id))
})

const unmatchedCities = computed(() => {
  if (!matchedCities.value) return []
  const ok = new Set(matchedCities.value.map((c) => c.reporting_city_id))
  return meta.cities.filter((c) => !ok.has(c.reporting_city_id))
})

const matchPct = computed(() => {
  if (!matchedCities.value || !meta.cities.length) return null
  return (matchedCities.value.length / meta.cities.length) * 100
})

const mapCodeCount = computed(() => mapCodes.value.length)

/* ---- 状态码中文化 ---- */

const statusLabel = computed(() => {
  const s = versions.data_status ?? versions.approval_status ?? ''
  if (/candidate/i.test(s)) return '研究候选（待审批）'
  if (/approved/i.test(s)) return '已审批'
  return s || '—'
})

const validationLabel = computed(() => {
  const s = versions.manual_validation ?? ''
  if (/pending/i.test(s)) return '人工质量验证尚未完成'
  if (/done|complete|passed/i.test(s)) return '人工质量验证已完成'
  return s || '—'
})

const limitNotes = [
  '主题标签来自模型候选，参考来源为同源 AI 盲标，不是人工真值；人工质量验证尚未完成。',
  '诉求性质为模型预测候选；高置信度子集仅作辅助展示，不代表全部诉求结构。',
  '“已记录回复时间差”为平台记录的回复时间减留言发布时间（天）；单一回复时间字段无法区分首次与最新回复，不等同于行政办结耗时。',
  '未知与未确认归属的地域记录单列，未并入任何城市。',
  '主要回复部门为回复部门口径，不代表实际承办部门。',
  '典型市民声音：真实脱敏原声与匿名化摘要需逐条复核与展示授权，当前公开服务以议题级聚合描述呈现（非居民原话）。',
  '语义检索尚未建设：无全国向量语料与索引服务；检索页的「联合检索」仅为结构化条件与关键词全文的联合过滤，不是语义检索。',
  '四维研究属性（诉求性质、情感倾向、政府回应效率、政府回应方式）为研究候选/AI 参考或确定性日期算术结果，无人工金标；旧版诉求性质（ctype）仅保留接口兼容，不在新版研究展示中呈现。',
]

const technicalRows = computed(() => [
  { k: '发布版本标识', v: versions.release_id ?? '—' },
  { k: '统计口径标识', v: versions.statistics_version ?? '—' },
  { k: '主题标签体系标识', v: versions.taxonomy_version ?? '—' },
  { k: '主题分类模型标识', v: versions.topic_classification_version ?? '—' },
  { k: '四维属性版本', v: versions.attributes_version ?? '—' },
  { k: '属性模型版本', v: versions.attribute_model_version ?? '—' },
  { k: '报告模板标识', v: versions.template_version ?? '—' },
  { k: '发布包生成时间', v: versions.release_generated_at ?? '—' },
  { k: '数据更新时间', v: versions.data_updated_at ?? '未记录' },
  { k: '接口 / 响应结构版本', v: `${versions.api_version ?? '—'} / ${versions.schema_version ?? '—'}` },
  { k: '数据状态码', v: versions.data_status ?? versions.approval_status ?? '—' },
  { k: '人工验证状态码', v: versions.manual_validation ?? '—' },
  { k: '重复排除策略标识', v: versions.duplicate_policy_version ?? '—' },
])
</script>

<template>
  <div class="notes-page">
    <header class="page-head">
      <h1>数据说明</h1>
      <p class="muted small">版本、统计口径、覆盖范围、地图来源与研究限制。本页数字均为运行时从接口读取，不写死。</p>
    </header>

    <AsyncBlock :loading="loading" :error="error">
      <div class="grid">
        <section class="panel">
          <div class="panel-head"><span class="panel-title">数据版本与状态</span></div>
          <div class="panel-body">
            <table class="table kv">
              <tbody>
                <tr><th>数据状态</th><td><span class="chip warn">{{ statusLabel }}</span></td></tr>
                <tr><th>人工验证</th><td><span class="chip warn">{{ validationLabel }}</span></td></tr>
                <tr><th>语义检索</th><td><span class="chip warn">未建设</span> · 联合检索 ≠ 语义检索</td></tr>
                <tr><th>数据更新时间</th><td><span :class="versions.data_updated_at ? 'chip' : 'chip warn'">{{ versions.data_updated_at || '采集更新时间未记录' }}</span></td></tr>
                <tr><th>发布包生成时间</th><td class="num">{{ versions.release_generated_at || '—' }}</td></tr>
                <tr><th>数据发布生成时间</th><td class="num">{{ generatedAt || '—' }}（接口响应生成时间，不是数据更新时间）</td></tr>
              </tbody>
            </table>
            <details class="tech">
              <summary class="tiny muted">技术标识（供工程核对）</summary>
              <table class="table kv tech-table">
                <tbody>
                  <tr v-for="r in technicalRows" :key="r.k"><th>{{ r.k }}</th><td class="num wrap-any">{{ r.v }}</td></tr>
                </tbody>
              </table>
            </details>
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
              身份量与统计量是两个不同指标，不能互相覆盖；确认重复入库记录不物理删除，仅从统计层排除。
            </p>
          </div>
        </section>

        <section class="panel">
          <div class="panel-head"><span class="panel-title">覆盖与时间口径</span></div>
          <div class="panel-body">
            <table class="table kv">
              <tbody>
                <tr><th>观测范围</th><td class="num">{{ national?.overview.observed_start ?? '—' }} → {{ national?.overview.observed_end ?? '—' }}</td></tr>
                <tr><th>统计截止</th><td class="num">{{ national?.overview.date_cutoff }}（冻结口径）</td></tr>
                <tr><th>未知地域记录</th><td class="num">{{ fmtInt(national?.overview.unknown_geography_rows) }} 条（单列，不并入任何城市）</td></tr>
                <tr><th>地图统计口径</th><td class="num">{{ fmtInt(num('map_scope_rows') ?? undefined) }} 条（有有效发帖日期且主题分类成功）</td></tr>
                <tr><th>无有效发帖日期</th><td class="num">{{ fmtInt(num('reportable_no_valid_quarter_rows') ?? undefined) }} 条（可归属城市但无日期，不进入季度地图，不虚构季度）</td></tr>
                <tr><th>主题未成功分类</th><td class="num">{{ fmtInt(num('reportable_dated_topic_not_ok_rows') ?? undefined) }} 条（有日期但分类失败，不进入议题统计）</td></tr>
                <tr><th>覆盖重指派待确认</th><td class="num">{{ fmtInt(num('reassigned_by_override_rows') ?? undefined) }} 条（地域覆盖记录，未并入城市统计）</td></tr>
                <tr><th>候选报告城市</th><td class="num">{{ fmtInt(cityCount) }} 个</td></tr>
                <tr><th>全国季度数</th><td class="num">{{ fmtInt(national?.overview.distinct_quarters) }} 个（各城市可生成简报的季度组合见城市分析页）</td></tr>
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
            <table class="table kv">
              <tbody>
                <tr><th>来源</th><td>{{ (provenance as any)?.source ?? 'Alibaba DataV GeoAtlas' }}</td></tr>
                <tr><th>获取时间</th><td class="num">{{ (provenance as any)?.retrieved_at_utc ?? '—' }}</td></tr>
                <tr><th>行政区划</th><td>省级要素 {{ (provenance as any)?.counts?.province_features ?? '—' }} · 城市要素 {{ (provenance as any)?.counts?.city_features ?? '—' }}（含直辖市区县与省直辖县级单位，六位编码）</td></tr>
                <tr>
                  <th>映射核验</th>
                  <td class="num">
                    <template v-if="matchedCities">
                      {{ fmtInt(matchedCities.length) }} / {{ fmtInt(meta.cities.length) }} 个候选报告城市在地图城市编码中匹配（{{ matchPct?.toFixed(1) }}%）
                      <span v-if="unmatchedCities.length" class="tiny muted block">未匹配：{{ unmatchedCities.map((c) => c.reporting_city_name).join('、') }}</span>
                      <span v-else class="tiny muted block">当前无未匹配城市（地图城市编码共 {{ fmtInt(mapCodeCount) }} 个）。</span>
                    </template>
                    <template v-else>地图城市编码清单未加载，无法核验。</template>
                  </td>
                </tr>
              </tbody>
            </table>
            <p class="note warn small" style="margin-top: 10px">
              {{ (provenance as any)?.license_note ?? '边界数据仅用于研究可视化；正式对外发布前需负责人确认授权，并按要求使用自然资源部标准地图或标注审图号。' }}
            </p>
          </div>
        </section>

        <section v-if="attributes" class="panel span-2">
          <div class="panel-head"><span class="panel-title">四维研究属性（AI 参考，非人工金标）</span></div>
          <div class="panel-body">
            <p class="tiny muted">
              版本：{{ attributes.version || '—' }} · 属性模型：{{ attributes.attribute_model_version || '—' }} ·
              状态：{{ attributes.four_dim_status || 'research_candidate_pending_client_confirmation' }}；旧版 ctype 仅保留接口兼容，不在新版页面展示。
            </p>
            <div class="denoms" style="margin-top: 10px">
              <article v-for="d in attributeDims" :key="d.key">
                <p class="d-label">{{ d.label }}</p>
                <p class="tiny muted">{{ dimSummary(d) }}</p>
                <ul class="limits" style="margin-top: 6px">
                  <li v-for="row in dimTop(d)" :key="row.label" class="small">
                    {{ row.label }}：{{ fmtInt(row.count) }}（{{ row.share_pct == null ? '—' : row.share_pct + '%' }}）
                  </li>
                </ul>
              </article>
            </div>
          </div>
        </section>

        <section class="panel span-2">
          <div class="panel-head"><span class="panel-title">研究限制（固定声明）</span></div>
          <div class="panel-body">
            <ul class="limits">
              <li v-for="(l, i) in limitNotes" :key="i">{{ l }}</li>
            </ul>
            <p class="tiny muted">
              本平台为研究候选版本，案例展示授权、人工金标校验与部分业务口径尚未正式批准；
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
.grid { display: grid; grid-template-columns: 1fr 1fr; gap: 12px; align-items: start; }
.grid > * { min-width: 0; }
.span-2 { grid-column: span 2; }
.kv th { width: 38%; white-space: normal; }
.kv td { word-break: break-word; }
.wrap-any { overflow-wrap: anywhere; }
.block { display: block; margin-top: 2px; }
.tech { margin-top: 10px; }
.tech summary { cursor: pointer; }
.tech-table { margin-top: 6px; }
.denoms { display: grid; grid-template-columns: repeat(3, 1fr); gap: 10px; }
.denoms article { border: 1px solid var(--c-line); border-radius: var(--r-md); padding: 10px 12px; min-width: 0; }
.d-label { font-size: var(--text-xs); color: var(--c-muted); }
.d-value { font-size: 20px; font-weight: 600; margin: 2px 0 4px; }
.limits { margin: 0; padding-left: 18px; font-size: var(--text-sm); color: var(--c-ink); }
.limits li { margin: 5px 0; line-height: 1.7; }
@media (max-width: 980px) {
  .grid { grid-template-columns: 1fr; }
  .span-2 { grid-column: span 1; }
  .denoms { grid-template-columns: 1fr; }
  .kv th { width: 42%; }
}
</style>
