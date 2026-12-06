/** Types mirroring the frozen API v1.0 response envelope. */

export interface Envelope<T> {
  api_version: string
  schema_version: string
  release_id: string
  statistics_version?: string
  taxonomy_version?: string
  data_status?: string
  manual_validation?: string
  generated_at: string
  data: T
  denominators?: Record<string, number>
  coverage?: Record<string, unknown>
  limitations?: string[]
  pagination?: { total: number; limit: number; offset: number }
}

export interface ApiError {
  api_version: string
  schema_version: string
  release_id: string
  generated_at: string
  error: { status: number; detail: string }
}

export interface NationalOverview {
  identity_rows: number
  current_identity_rows: number
  duplicate_ingestion_rows: number
  reassigned_by_override_rows: number
  classification_input_rows: number
  topic_ok_rows: number
  ctype_ok_rows: number
  valid_post_date_rows: number
  valid_reply_date_rows: number
  valid_reply_interval_rows: number
  reportable_geography_rows: number
  unknown_geography_rows: number
  unverified_geography_rows: number
  distinct_reporting_city_ids: number
  distinct_quarters: number
  observed_start: string | null
  observed_end: string | null
  date_cutoff: string
  denominator_note?: string
}

export interface CityRow {
  city_id: string
  city_name: string
  province: string
  region: string
  messages: number
  topic_ok_rows: number
}

export interface QuarterRow {
  reporting_city_id: string
  quarter: string
  messages: number
  topic_ok_rows: number
  topic_coverage: number
  has_previous_quarter: boolean
  level: string
}

export interface TopicRow {
  v3_topic_l1_id?: string
  v3_topic_l2_id?: string
  l1_name?: string
  l2_name?: string
  messages: number
  share?: number
  share_pct?: number
  low_support?: boolean
}

export interface FactPack {
  report_id: string
  binding?: any
  level: string
  data_readiness: string
  sections_status: Record<string, string>
  full_report_available: boolean
  identity_accounting: Record<string, unknown>
  degradations: string[]
  city: Record<string, string>
  period: any
  denominators: Record<string, number>
  part1_profile: any
  part2_top_issues: any
  part3_features: any
  part4_cases: any
  part5_changes: any
  ctype: any
  stability: any
  limitations: string[]
  facts_hash: string
}
