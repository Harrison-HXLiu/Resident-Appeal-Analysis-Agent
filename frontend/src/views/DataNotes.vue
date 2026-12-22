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

/* ---- 四维属性（按实际数据范围展示，不混用不同分母） ---- */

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
    return `全量正式历史 · 有效样本 ${fmtInt(Number(dur.n ?? 0))} · 中位数 ${dur.median_days ?? '—'} 天 · P90 ${dur.p90_days ?? '—'} 天`
  }
  if (d.key === 'response_mode') {
    return `专项研究样本 n=${fmtInt(d.n ?? d.sample_n)} · 可归类率 ${pctOrDash(d.final_is_applicable_rate)} · 多标签率 ${pctOrDash(d.multi_label_rate_among_applicable)}`
  }
  const full = Boolean((d as Record<string, unknown>).national_full_scope)
  const n = d.sample_n ?? d.n
  return full
    ? `全国去重候选池批量推理 n=${fmtInt(n)}（经去重回映至正式历史记录）`
    : `试标样本 n=${fmtInt(n)}（全国批量推理尚未完成）`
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

/* ---- 状态文字 ---- */

const statusLabel = computed(() => {
  const s = versions.data_status ?? versions.approval_status ?? ''
  if (/^cand/i.test(s)) return '研究分析版（研究口径待确认）'
  if (/approved/i.test(s)) return '已确认'
  return s || '—'
})

const validationLabel = computed(() => {
  const s = versions.manual_validation ?? ''
  if (/pending/i.test(s)) return '人工质量验证待完成'
  if (/done|complete|passed/i.test(s)) return '人工质量验证已完成'
  return s || '—'
})

const fourDimLabel = computed(() => {
  const s = attributes.value?.four_dim_status ?? ''
  if (/pend|research/i.test(s)) return '研究版（部分口径待确认）'
  return s || '研究版'
})

const limitNotes = [
  '主题标签由分类模型辅助生成（AI参考，非人工金标）；低支持议题不作为强结论，人工质量验证尚未完成。',
  '“已记录回复时间差”为平台记录的回复时间减留言发布时间（天）；单一回复时间字段无法区分首次与最新回复，不等同于行政办结耗时。缺失回复时间不视为零回应，观察窗口回应率按具备完整观察窗口的留言计算。',
  '未知或未确认归属的地域记录单列，不并入任何城市；主要回复部门为回复部门口径，不代表实际承办部门。',
  '典型市民声音以议题级聚合描述呈现，不含居民原话；直接引用居民原话需逐条复核与展示授权。',
  '四维属性按各自实际数据范围展示，不混用不同分母：政府回应效率覆盖全量正式历史记录，诉求性质与情感倾向按实际完成批次展示，政府回应方式仅展示专项研究样本范围；旧版诉求性质（ctype）不在新版研究展示中呈现。',
  '诉求检索为关键词全文检索，不是语义检索；检索结果为匹配样本，不代表全国精确统计量。“联合检索（hybrid）”仅是结构化条件与关键词全文的联合过滤，不等于向量语义检索（语义检索尚未建设）。',
]
</script>

<template>
  <div class="notes-page">
    <header class="page-head">
      <h1>数据说明</h1>
      <p class="muted small">数据版本、统计口径、覆盖范围、地图来源与研究方法说明。</p>
    </header>

    <AsyncBlock :loading="loading" :error="error">
      <div class="grid">
        <section class="panel">
          <div class="panel-head"><span class="panel-title">数据版本与状态</span></div>
          <div class="panel-body">
            <table class="table kv">
              <tbody>
                <tr><th>数据版本</th><td>2026年12月全量数据版</td></tr>
                <tr><th>数据状态</th><td><span class="chip warn">{{ statusLabel }}</span></td></tr>
                <tr><th>人工质量验证</th><td><span class="chip warn">{{ validationLabel }}</span></td></tr>
                <tr><th>数据更新时间</th><td><span :class="versions.data_updated_at ? 'chip' : 'chip warn'">{{ versions.data_updated_at || '采集更新时间未记录' }}</span></td></tr>
                <tr><th>发布包生成时间</th><td class="num">{{ versions.release_generated_at || '—' }}</td></tr>
                <tr><th>数据发布生成时间</th><td class="num">{{ versions.generated_at || '—' }}（接口响应生成时间，不是数据更新时间）</td></tr>
              </tbody>
            </table>
            <p class="tiny muted" style="margin-top: 8px">研究口径、标签体系与属性范围详见下方说明；原始留言不对外展示。</p>
          </div>
        </section>

        <section class="panel">
          <div class="panel-head"><span class="panel-title">统计分母说明</span></div>
          <div class="panel-body">
            <div class="denoms">
              <article>
                <p class="d-label">身份总量</p>
                <p class="d-value num">{{ fmtInt(national?.overview.identity_rows) }}</p>
                <p class="tiny muted">保留的身份记录总量</p>
              </article>
              <article>
                <p class="d-label">统计可用记录</p>
                <p class="d-value num">{{ fmtInt(national?.overview.current_identity_rows) }}</p>
                <p class="tiny muted">业务统计分母（已排除 {{ fmtInt(national?.overview.duplicate_ingestion_rows) }} 条重复入库）</p>
              </article>
              <article>
                <p class="d-label">主题成功分类</p>
                <p class="d-value num">{{ fmtInt(national?.overview.topic_ok_rows) }}</p>
                <p class="tiny muted">主题占比与议题排名使用的分母</p>
              </article>
            </div>
            <p class="note small" style="margin-top: 12px">
              身份总量与统计量口径不同，分别列示；确认重复入库记录仅从统计层排除。
            </p>
          </div>
        </section>

        <section class="panel">
          <div class="panel-head"><span class="panel-title">覆盖与时间口径</span></div>
          <div class="panel-body">
            <table class="table kv">
              <tbody>
                <tr><th>观测范围</th><td class="num">{{ national?.overview.observed_start ?? '—' }} → {{ national?.overview.observed_end ?? '—' }}</td></tr>
                <tr><th>统计截止</th><td class="num">{{ national?.overview.date_cutoff }}</td></tr>
                <tr><th>未知地域记录</th><td class="num">{{ fmtInt(national?.overview.unknown_geography_rows) }} 条（单列，不并入任何城市）</td></tr>
                <tr><th>地图统计口径</th><td class="num">{{ fmtInt(num('map_scope_rows') ?? undefined) }} 条（有有效发帖日期且主题分类成功）</td></tr>
                <tr><th>无有效发帖日期</th><td class="num">{{ fmtInt(num('reportable_no_valid_quarter_rows') ?? undefined) }} 条（可归属城市但无日期，不进入季度地图）</td></tr>
                <tr><th>主题未成功分类</th><td class="num">{{ fmtInt(num('reportable_dated_topic_not_ok_rows') ?? undefined) }} 条（有日期但分类失败，不进入议题统计）</td></tr>
                <tr><th>报告城市</th><td class="num">{{ fmtInt(cityCount) }} 个</td></tr>
                <tr><th>全国季度数</th><td class="num">{{ fmtInt(national?.overview.distinct_quarters) }} 个（城市季度组合见城市分析页）</td></tr>
                <tr><th>全文索引记录</th><td class="num">{{ fmtInt(coverage?.search_documents) }} 条</td></tr>
                <tr><th>全文覆盖率（准入 / 统计）</th><td class="num">
                  {{ coverage?.coverage_of_eligible ? (coverage.coverage_of_eligible * 100).toFixed(2) : '—' }}% /
                  {{ coverage?.coverage_of_statistical ? (coverage.coverage_of_statistical * 100).toFixed(2) : '—' }}%
                </td></tr>
              </tbody>
            </table>
            <p class="tiny muted" style="margin-top: 8px">
              全文索引准入语料 {{ fmtInt(coverage?.research_eligible_rows) }} 条、统计可用 {{ fmtInt(coverage?.statistical_eligible_rows) }} 条。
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
              {{ (provenance as any)?.license_note ?? '地图边界数据仅用于研究可视化；正式对外发布前需确认地图授权要求。' }}
            </p>
          </div>
        </section>

        <section v-if="attributes" class="panel span-2">
          <div class="panel-head"><span class="panel-title">四维属性（按实际数据范围展示）</span></div>
          <div class="panel-body">
            <p class="tiny muted">
              属性体系：诉求性质、情感倾向、政府回应效率、政府回应方式 · 状态：{{ fourDimLabel }}；各维度按实际数据范围展示，不混用不同分母。
            </p>
            <div class="denoms" style="margin-top: 10px">
              <article v-for="d in attributeDims" :key="d.key">
                <p class="d-label">{{ d.label }}</p>
                <p class="tiny muted">{{ dimSummary(d) }}</p>
                <ul v-if="dimTop(d).length" class="limits" style="margin-top: 6px">
                  <li v-for="row in dimTop(d)" :key="row.label" class="small">
                    {{ row.label }}：{{ fmtInt(row.count) }}（{{ row.share_pct == null ? '—' : row.share_pct + '%' }}）
                  </li>
                </ul>
              </article>
            </div>
          </div>
        </section>

        <section class="panel span-2">
          <div class="panel-head"><span class="panel-title">研究方法与数据限制</span></div>
          <div class="panel-body">
            <ul class="limits">
              <li v-for="(l, i) in limitNotes" :key="i">{{ l }}</li>
            </ul>
            <p class="tiny muted">
              本平台展示内容为研究分析结果，部分研究口径尚待确认；原始留言、模型权重与内部工程文件不在平台展示范围。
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
