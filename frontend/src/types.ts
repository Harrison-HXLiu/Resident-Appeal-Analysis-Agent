/** Types mirroring the frozen API v1.1 response envelope. */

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
  pagination?: { total: number | null; limit: number; offset: number }
}

export interface ApiErrorBody {
  api_version: string
  schema_version: string
  release_id: string | null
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
  unmapped_geography_rows: number
  reportable_no_valid_quarter_rows?: number
  reportable_dated_topic_not_ok_rows?: number
  map_scope_rows?: number
  map_scope_note?: string
  distinct_reporting_city_ids: number
  distinct_quarters: number
  distinct_l1: number
  distinct_l2: number
  distinct_predicted_ctype: number
  distinct_departments: number
  observed_start: string | null
  observed_end: string | null
  date_cutoff: string
  date_cutoff_note?: string
  denominator_note?: string
}

export interface NationalPayload {
  overview: NationalOverview
  l1: { v3_topic_l1_id: string; messages: number; [k: string]: unknown }[]
  l2: { v3_topic_l2_id: string; v3_topic_l1_id?: string; messages: number; [k: string]: unknown }[]
  ctype: { v3_predicted_type: string; messages: number }[]
  reply_interval: Record<string, unknown>
}

export interface CityRow {
  reporting_city_id: string
  reporting_city_name: string
  reporting_province: string
  reporting_region: string
  reporting_macro_region?: string
  messages: number
  topic_ok_rows: number
  ctype_ok_rows: number
  valid_reply_interval_rows: number
  reply_date_present_rows: number
  valid_post_date_rows: number
  distinct_quarters: number
}

export interface CityQuarterRow {
  reporting_city_id: string
  quarter: string
  messages?: number
  level?: string
  [k: string]: unknown
}

/** Row of /api/v1/reports/index — every reportable city-quarter combination. */
export interface ReportIndexRow {
  reporting_city_id: string
  quarter: string
  messages: number
  topic_ok_rows: number
  topic_coverage: number
  has_previous_quarter: boolean
  previous_quarter: string | null
  level: string
}

export interface CityTopicRow {
  reporting_city_id?: string
  quarter_effective?: string
  v3_topic_l1_id: string
  v3_topic_l2_id: string
  messages: number
  mean_l2_confidence?: number
}

export interface MapRow {
  city_id: string
  city_name: string
  province: string
  region: string
  messages: number
}

export interface MapAggregate {
  rows: MapRow[]
  group_by?: string
  scope?: {
    kind: string
    kinds?: string[]
    city_id?: string | null
    province?: string | null
    topic_ok_rows?: number
    statistical_record_count?: number
    quarters?: string[]
  }
  coverage?: Record<string, unknown>
  [k: string]: unknown
}

export interface VersionInfo {
  api_version?: string
  release_id?: string
  statistics_version?: string
  taxonomy_version?: string
  template_version?: string
  data_status?: string
  manual_validation?: string
  duplicate_policy_version?: string
  approval_status?: string
  topic_classification_version?: string
  ctype_classification_version?: string
  attributes_version?: string
  attribute_model_version?: string
  active_attributes?: string[]
  retired_attributes?: string[]
  release_generated_at?: string
  data_updated_at?: string
  [k: string]: unknown
}

export interface AttributeDistributionRow {
  label: string
  count: number
  share_pct: number | null
}

export interface AttributeDimension {
  key: string
  label: string
  sample_n?: number
  n?: number
  distribution?: AttributeDistributionRow[]
  primary_distribution?: AttributeDistributionRow[]
  final_is_applicable_rate?: number
  multi_label_rate_among_applicable?: number
  metric_name?: string
  duration_nonnegative?: Record<string, number>
  observation_window_reply_rates_pct?: Record<string, number>
  sft_dev_vs_ai_ref?: number
  base_zero_shot_dev_vs_ai_ref?: number
  [k: string]: unknown
}

export interface AttributesOverview {
  schema: string
  generated_at: string
  version?: string
  attribute_model_version?: string
  label_source?: string
  four_dim_status?: string
  dimensions: Record<string, AttributeDimension>
  limitations?: string[]
  [k: string]: unknown
}

export interface DictionaryPayload {
  kind: string
  values: unknown
}

export interface TopicDictionaries {
  l1: { id: string; name: string | null; messages: number }[]
  l2: { id: string; name: string | null; l1_id: string; messages: number; low_support?: boolean }[]
}

/* ---- search ---- */

export interface SearchFilters {
  reporting_city_id?: string
  quarter_effective?: string
  v3_topic_l1_id?: string
  v3_topic_l2_id?: string
  predicted_ctype?: string
}

export interface SearchQueryBody {
  mode: 'structured' | 'fulltext' | 'hybrid'
  keyword?: string
  filters?: SearchFilters
  limit?: number
  offset?: number
}

export interface SearchResultRow {
  record_key: string | null
  reporting_city_id: string | null
  quarter_effective: string | null
  v3_topic_l1_id: string | null
  v3_topic_l2_id: string | null
  predicted_ctype: string | null
  snippet: string | null
  rank: number
}

export interface SearchPayload {
  mode: string
  keyword: string | null
  filters: SearchFilters
  results: SearchResultRow[]
  total: number | null
}

/* ---- index coverage ---- */

export interface SearchCoverage {
  status: string
  search_documents: number
  documents_with_tsv: number
  research_eligible_rows: number
  statistical_eligible_rows: number
  coverage_of_eligible: number | null
  coverage_of_statistical: number | null
  coverage_definitions?: Record<string, string>
  tokenizer?: string
  semantic?: string
  cached_at_utc?: string
  cache_ttl_seconds?: number
}

/* ---- report fact pack ---- */

export interface FactBinding {
  city_id: string
  quarter: string
  release_id: string
  statistics_version: string
  taxonomy_version: string
  template_version?: string
}

export interface ProfileCard {
  key: string
  label: string
  value: number | string
  unit?: string
  definition?: string
  observed?: string
  category_label?: string
  messages?: number
  share_pct?: number
  denominator?: number
}

export interface TopIssueItem {
  l2_id: string
  l2_name: string
  l1_id: string
  l1_name: string
  messages: number
  share: number
  share_pct: number
  denominator: number
  denominator_definition?: string
  mean_l2_confidence?: number
  national_support?: number
  low_support?: boolean
}

export interface CohortStat {
  policy_id: string
  reference_label: string
  reference_city_count: number
  reference_city_ids: string[]
  city_share: number
  reference_share: number
  delta_pp: number
  comparability_status?: string
  limitations?: string[]
  sample_support?: {
    city_messages?: number
    reference_city_messages?: number
    min_reference_city_messages?: number
    low_support?: boolean
  } | null
}

export interface FeatureItem {
  l2_id: string
  l2_name: string
  l1_id: string
  l1_name: string
  messages: number
  city_share: number
  statistics: Record<string, CohortStat>
}

export interface FeatureCohort {
  label: string
  role?: string
  planned_city_count?: number
  planned_city_ids?: string[]
  actual_city_count?: number
  reference_city_count?: number
  reference_city_ids?: string[]
  reference_quality_status?: string
  is_full_cohort?: boolean
  effective_weighting?: string
  used?: { city_id: string; city_name: string; topic_ok_rows?: number; messages?: number }[]
}

export interface FeaturePart {
  status: string
  policy?: {
    policy_id?: string
    version?: string
    approval_status?: string
    approved_by_client?: boolean
    minimum_sample_size?: number
    [k: string]: unknown
  }
  primary_statistic_id?: string
  reference_cohorts?: Record<string, FeatureCohort>
  items: FeatureItem[]
  candidate_count?: number
  chart?: Record<string, unknown>
  warning?: string | null
}

export interface ChangeItem {
  l2_id: string
  l2_name: string
  l1_id: string
  l1_name: string
  previous_share_pct: number | null
  current_share_pct: number
  diff_pp: number
  direction: 'up' | 'down' | string
  previous_messages?: number
  current_messages?: number
  zero_transition?: boolean
  national_low_support?: boolean
}

export interface ReferenceDisplayItem {
  l2_id: string
  l2_name: string
  l1_id: string
  l1_name: string
  messages: number
  city_share: number
  city_share_pct: number | null
  reference_share: number | null
  reference_share_pct: number | null
  delta_pp: number | null
  support?: { low_support?: boolean; reference_messages?: number; reference_quarters?: string[] } | null
  comparability_status?: string
  limitations?: string[]
  statistic_id?: string
}

export interface ReportStatusSection {
  id: string
  heading: string
  status: 'available' | 'degraded' | 'unavailable'
  reason: string
}

export interface ReportStatus {
  schema: string
  mode: 'A_STANDARD' | 'B_ALTERNATIVE' | 'C_DESCRIPTIVE' | 'D_DATA_NOTE'
  mode_label: string
  data_readiness: string
  profile_status: string
  hotspot_status: string
  comparison_method: string
  reference_availability: 'FULL' | 'PARTIAL' | 'NONE'
  reference_includes_target: boolean
  target_city_comparable: boolean
  case_display_status: string
  quarter_change_mode: 'trend' | 'exploratory' | 'none'
  reading_mode: string
  approval: {
    policy_approved_by_client: boolean
    formal_conclusion_allowed: boolean
    manual_validation?: string
    data_status?: string
  }
  sections: ReportStatusSection[]
}

export interface ContentModel {
  schema: string
  title: string
  kicker: string
  period_label: string
  level_text: string
  mode?: ReportStatus['mode']
  mode_label?: string
  section_order?: string[]
  section_status?: Record<string, { status: string; reason: string }>
  sections: {
    profile: { heading: string; cards: { label: string; value_text: string; sub_text: string }[]; note?: string }
    top10: { heading: string; lead?: string; summary?: string; note?: string; warning?: string | null; status?: string }
    features: {
      heading: string
      level: string
      level_label: string
      official_feature_met: boolean
      formal_conclusion_allowed?: boolean
      policy_approved_by_client?: boolean
      fixed_cohort?: string
      lead?: string
      items: string[]
      cohort_note?: string
      level_note?: string
      low_support_note?: string
      unavailable_reason?: string
    }
    voices: {
      heading: string
      lead?: string
      cards: { topic: string; text: string; note?: string; is_resident_quote?: boolean; percentages_suppressed?: boolean }[]
      note?: string
      footer?: string
      reason?: string
    }
    changes: {
      heading: string
      mode: 'trend' | 'exploratory' | 'none'
      status?: string
      percentages_suppressed?: boolean
      lead?: string
      note?: string
      warning?: string
      cards: {
        name: string
        l1: string
        shares: string
        delta_text: string
        delta_pp: number | null
        direction?: string
        zero_transition?: boolean
        exploratory?: boolean
        percentages_suppressed?: boolean
      }[]
    }
    data_note?: {
      heading: string
      lines: string[]
      counts: { messages?: number | null; topic_ok_rows?: number | null }
      note?: string
    }
  }
  limitations: string[]
  footer: { binding?: string; disclaimer?: string }
}

export interface ChangePart {
  status: string
  previous_quarter?: string
  previous_quarter_label?: string
  comparability?: Record<string, unknown>
  items: ChangeItem[]
  warning?: string | null
}

export interface CasesPart {
  status: string
  reason?: string
  cases: { topic_name?: string; text?: string; [k: string]: unknown }[]
  candidate_count?: number
  authorization_required?: boolean
  resident_quotes_available?: boolean
  aggregate_descriptions?: {
    display_type: string
    topic_id: string
    topic_name: string
    text: string
    is_resident_quote: boolean
    display_status: string
    review_status?: string
    source_description?: string
    limitations?: string[]
  }[]
}

export interface FactPack {
  binding: FactBinding
  level: string
  data_readiness: string
  sections_status: Record<string, string>
  full_report_available: boolean
  identity_accounting?: Record<string, number | string>
  degradations: string[]
  generated_at_utc: string
  city: { city_id: string; city_name: string; province: string; region: string; macro_region?: string }
  period: {
    quarter: string
    label: string
    bounds: { start: string; end: string }
    observed_start: string | null
    observed_end: string | null
    coverage?: Record<string, unknown>
  }
  denominators: Record<string, number>
  part1_profile: {
    header?: Record<string, string>
    cards?: ProfileCard[]
    department?: Record<string, unknown>
    [k: string]: unknown
  } | null
  part2_top_issues: {
    status: string
    warning?: string | null
    denominator?: number
    denominator_definition?: string
    items: TopIssueItem[]
    summary_sentence?: string
    available_issue_count?: number
    topic_coverage?: number | null
  } | null
  part3_features: (FeaturePart & {
    display?: {
      level: string
      label: string
      reference_label?: string | null
      items: ReferenceDisplayItem[]
      official_feature_met: boolean
    }
    reference_levels?: Record<string, { status: string; item_count?: number; note?: string; periods?: string[] }>
  }) | null
  part4_cases: CasesPart | null
  part5_changes: ChangePart | null
  ctype?: { denominator: number; items: { predicted_type: string; messages: number; share_pct: number }[] }
  stability?: Record<string, unknown>
  limitations: string[]
  data_status?: string
  facts_hash?: string
  facts_hash_stable?: string
  content_model?: ContentModel
  report_status?: ReportStatus
  report_id?: string
}

export interface ExportTask {
  task_id: string
  status: string
  report_id?: string
  city_id?: string
  quarter?: string
  format?: string
  created_at?: string
  expires_at?: string
  artifact_bytes?: number
  artifact_sha256?: string
  reused?: boolean
  download_url?: string
  error_code?: string | null
}
