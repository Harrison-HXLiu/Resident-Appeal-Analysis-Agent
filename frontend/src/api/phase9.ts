/** Phase 9.0 typed client: server-generated national report (v9) and six-dimension city profiles.
 *  All functions unwrap the standard RADS envelope and return its `data` payload typed per
 *  00_control/report_v9_api_contract.json. Errors carry readable Chinese text with HTTP status. */
import { getJSON, qs, AbortedError } from './http'
import type { Envelope } from '../types'

export type ReportChartKind = 'stacked_barh' | 'barh' | 'line' | 'grouped_bar' | 'heatmap'

export interface ReportChartSeries {
  name: string
  values: (number | null)[]
  l2_id_or_l1_id?: string
  color?: string
}

export interface ReportChartExtra {
  matrix?: (number | null)[][]
  items_by_label?: unknown
  col_labels?: string[]
  [key: string]: unknown
}

export interface ReportChart {
  id?: string
  title?: string
  kind: ReportChartKind | (string & {})
  unit?: string
  labels: string[]
  series: ReportChartSeries[]
  note?: string
  x_label?: string
  extra?: ReportChartExtra
}

export type ReportBlock =
  | { type: 'meta'; items: { label: string; value: unknown }[] }
  | { type: 'h1' | 'h2' | 'h3' | 'p' | 'note'; text: string }
  | { type: 'chart'; chart: ReportChart }
  | {
      type: 'table'
      title?: string
      columns: { key: string; label: string }[]
      rows: Record<string, unknown>[]
      note?: string
    }

export interface ReportDownloads {
  markdown?: string
  html?: string
  pdf?: string
  xlsx?: string
  docx?: string
  factpack?: string
  json?: string
  [key: string]: string | undefined
}

export interface NationalReportV9 {
  schema: string
  report_id: string
  template_version: string
  period: string
  period_label: string
  title: string
  release_id: string
  taxonomy_version: string
  generated_at: string
  factpack_sha256: string
  city_master_version?: string
  han_char_count: number
  non_space_char_count?: number
  paid_api_used?: boolean
  blocks: ReportBlock[]
  available_periods: string[]
  downloads: ReportDownloads
}

export interface CityProfileGroupOverview {
  group: string
  cities: number
  color?: string
}

export interface CityProfileOverviewDimension {
  key: string
  label: string
  definition: string
  formula: string
  classification_text: string
  classification_text_detail?: string
  coverage_cities: number
  missing_cities: number
  coverage_pct: number
  year_note?: string
  groups: CityProfileGroupOverview[]
}

export interface CityProfileOverview {
  master_version: string
  rules_version: string
  total_cities: number
  dimensions: CityProfileOverviewDimension[]
  source_note?: string
  proxy_and_scope_notes?: string[]
  rule_alternatives_summary?: Record<string, unknown>
}

export interface CityProfileCitiesQuery {
  dimension?: string
  group?: string
  region?: string
  province?: string
  q?: string
  limit?: number
}

export interface CityProfileCity {
  reporting_city_id: string
  city_name: string
  province: string
  region_official: string
  city_size_pop_wan: number | null
  city_size_caliber?: string | null
  city_size_group_4: string | null
  gdp_per_capita_yuan: number | null
  gdp_per_capita_year: number | string | null
  gdp_per_capita_basis: 'official_published' | 'derived_same_year_official' | string | null
  economic_group: string | null
  urban_income_yuan: number | null
  urban_income_year: number | string | null
  income_group: string | null
  first_industry_value_yi?: number | null
  second_industry_value_yi?: number | null
  third_industry_value_yi?: number | null
  industry_value_year?: number | string | null
  first_industry_share?: number | null
  second_industry_share?: number | null
  third_industry_share?: number | null
  industry_share_year?: number | string | null
  industry_share_basis?: string | null
  industry_structure_group: string | null
  permanent_pop_wan?: number | null
  permanent_pop_year?: number | string | null
  registered_pop_wan?: number | null
  registered_pop_year?: number | string | null
  population_m_pct: number | null
  pop_struct_perm_wan?: number | null
  pop_struct_reg_wan?: number | null
  pop_struct_year: number | string | null
  population_structure_group: string | null
  resource_city_2013: string
  resource_city_label: string
  resource_city_type_2013?: string | null
  missing_dimensions: string[]
}

export interface CityProfileCitiesData {
  total: number
  total_unfiltered: number
  items: CityProfileCity[]
}

export interface CityProfileTopL2 {
  l2_id: string
  l2_name: string
  count: number
  share_in_group_pct: number
}

export interface CityProfileStructureGroup {
  group: string
  cities: number
  topic_ok_rows: number
  share_of_all_classified_pct: number
  l1_shares_pooled_pct: (number | null)[]
  l1_shares_city_equal_pct?: (number | null)[]
  top_l2: CityProfileTopL2[]
  top_l2_by_l1_note?: string
}

export interface CityProfileStructureDimension {
  key: string
  label: string
  definition: string
  formula: string
  classification_text: string
  classification_text_detail?: string
  cutpoints?: unknown
  sample_cities: number
  missing_cities: number
  missing_share_of_cities_pct: number
  year_distribution: Record<string, number>
  l1_ids: string[]
  l1_names: string[]
  groups: CityProfileStructureGroup[]
}

export interface ProfileRankItem {
  l1_id?: string
  l2_id?: string
  l1_name?: string
  l2_name?: string
  name?: string
  label?: string
  count?: number
  share_pct?: number | null
  share_in_group_pct?: number | null
  pct?: number | null
  share?: number | null
  [key: string]: unknown
}

export interface ResourceProfileGroup {
  label: string
  cities: number
  top_l1: ProfileRankItem[]
  focus_l2: ProfileRankItem[]
}

export interface CityProfileResourceComparison {
  resource_group: ResourceProfileGroup
  non_resource_group: ResourceProfileGroup
}

export interface CityProfileL1OverallItem {
  l1_id: string
  l1_name: string
  count: number
  share_pct: number
}

export interface CityProfileStructure {
  period: string
  denominator_rule: string
  weighting_note: string
  dimensions: CityProfileStructureDimension[]
  resource_comparison?: CityProfileResourceComparison | null
  l1_overall_top10?: CityProfileL1OverallItem[]
}

function isAbort(err: unknown): boolean {
  if (err instanceof AbortedError) return true
  const name = (err as { name?: string })?.name
  return name === 'AbortError' || (err as Error)?.message === 'aborted'
}

function cleanDetail(raw: string): string {
  const text = (raw || '').trim()
  if (!text) return '服务未返回具体原因'
  try {
    const body = JSON.parse(text) as { detail?: unknown; error?: { detail?: unknown }; message?: unknown }
    if (typeof body?.detail === 'string' && body.detail) return body.detail
    if (typeof body?.error?.detail === 'string' && body.error.detail) return body.error.detail
    if (typeof body?.message === 'string' && body.message) return body.message
  } catch {
    /* not JSON */
  }
  return text.length > 240 ? `${text.slice(0, 240)}…` : text
}

async function fetchData<T>(path: string, signal: AbortSignal | undefined, label: string): Promise<T> {
  try {
    const res: Envelope<T> = await getJSON<T>(path, { signal, timeoutMs: 90000 })
    return res.data
  } catch (err) {
    if (isAbort(err)) throw err
    const status = (err as { status?: number })?.status ?? 0
    const msg = cleanDetail((err as Error)?.message ?? String(err))
    if (status > 0) throw new Error(`${label}失败（HTTP ${status}）：${msg}`)
    throw new Error(`${label}失败：${msg}`)
  }
}

/** Server-side export URL helper (passes through report.downloads URLs directly). */
export function downloadUrl(url: string | undefined | null): string {
  if (!url) return ''
  if (/^(https?:)?\/\//i.test(url) || url.startsWith('/')) return url
  return `/${url}`
}

export function fetchNationalReportV9(period?: string, signal?: AbortSignal): Promise<NationalReportV9> {
  const query = qs({ period: period || undefined })
  return fetchData<NationalReportV9>(`/api/v1/reports/national-v9${query}`, signal, '加载全国总报告')
}

export function fetchCityProfileOverview(signal?: AbortSignal): Promise<CityProfileOverview> {
  return fetchData<CityProfileOverview>('/api/v1/city-profile/overview', signal, '加载城市画像概览')
}

export function fetchCityProfileCities(
  params: CityProfileCitiesQuery = {},
  signal?: AbortSignal
): Promise<CityProfileCitiesData> {
  const query = qs({
    dimension: params.dimension,
    group: params.group,
    region: params.region,
    province: params.province,
    q: params.q,
    limit: params.limit,
  })
  return fetchData<CityProfileCitiesData>(`/api/v1/city-profile/cities${query}`, signal, '加载城市属性底表')
}

export function fetchCityProfileStructure(
  params: { period?: string } = {},
  signal?: AbortSignal
): Promise<CityProfileStructure> {
  const query = qs({ period: params.period })
  return fetchData<CityProfileStructure>(`/api/v1/city-profile/structure${query}`, signal, '加载城市画像维度结构')
}
