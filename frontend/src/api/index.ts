/** Typed read/write endpoints for the frozen API (v1.1, 48 paths). */
import { getJSON, postJSON, qs, type RequestOptions } from './http'
import type {
  CityQuarterRow,
  CityRow,
  CityTopicRow,
  DictionaryPayload,
  ExportTask,
  FactPack,
  MapAggregate,
  MapRow,
  NationalPayload,
  ReportIndexRow,
  SearchCoverage,
  SearchPayload,
  SearchQueryBody,
  TopicDictionaries,
  VersionInfo,
  AttributesOverview,
} from '../types'

export const api = {
  versions: () => getJSON<VersionInfo>('/api/v1/data/versions'),
  attributesOverview: (o?: RequestOptions) => getJSON<AttributesOverview>('/api/v1/attributes/overview', o),
  national: (o?: RequestOptions) => getJSON<NationalPayload>('/api/v1/statistics/national', o),
  cities: (limit = 500, o?: RequestOptions) => getJSON<CityRow[]>(`/api/v1/statistics/cities${qs({ limit })}`, o),
  cityQuarters: (cityId: string, o?: RequestOptions) =>
    getJSON<CityQuarterRow[]>(`/api/v1/statistics/city/${encodeURIComponent(cityId)}/quarters`, o),
  reportIndex: (limit = 1000, offset = 0, o?: RequestOptions) =>
    getJSON<ReportIndexRow[]>(`/api/v1/reports/index${qs({ limit, offset })}`, o),
  cityTopics: (
    cityId: string,
    quarter: string | null,
    filters: { year?: string; l1?: string; ctype?: string } = {},
    o?: RequestOptions
  ) =>
    getJSON<CityTopicRow[]>(
      `/api/v1/statistics/city/${encodeURIComponent(cityId)}/topics${qs({
        quarter: quarter ?? undefined,
        year: filters.year,
        l1: filters.l1,
        ctype: filters.ctype,
        level: 'l2',
        limit: 10,
      })}`,
      o
    ),
  mapAggregate: (
    p: {
      year?: string
      quarter?: string
      province?: string
      region?: string
      city_id?: string
      l1?: string
      l2?: string
      ctype?: string
      group_by?: 'national' | 'province' | 'city'
      limit?: number
    },
    o?: RequestOptions
  ) => getJSON<MapAggregate>(`/api/v1/map/aggregate${qs({ ...p, limit: p.limit ?? 5000 })}`, o),
  mapCities: (o?: RequestOptions) => getJSON<MapRow[]>(`/api/v1/map/cities${qs({ limit: 500 })}`, o),
  dictionaries: (kind: string, o?: RequestOptions) =>
    getJSON<DictionaryPayload>(`/api/v1/dictionaries/${kind}`, o),
  topics: (o?: RequestOptions) => getJSON<TopicDictionaries>('/api/v1/dictionaries/topics', o),
  factPack: (cityId: string, quarter: string, o?: RequestOptions) =>
    getJSON<FactPack>(
      `/api/v1/reports/city/${encodeURIComponent(cityId)}/${encodeURIComponent(quarter)}/fact-pack`,
      o
    ),
  search: (body: SearchQueryBody, o?: RequestOptions) => postJSON<SearchPayload>('/api/v1/search/query', body, o),
  searchCoverage: (o?: RequestOptions) => getJSON<SearchCoverage>('/api/v1/search/coverage', o),
  createExport: (cityId: string, quarter: string, format: 'markdown' | 'html', idempotencyKey: string) =>
    postJSON<ExportTask>(`/api/v1/tasks/report-export${qs({ city_id: cityId, quarter, format, idempotency_key: idempotencyKey })}`),
  task: (taskId: string, o?: RequestOptions) => getJSON<ExportTask>(`/api/v1/tasks/${encodeURIComponent(taskId)}`, o),
  downloadUrl: (taskId: string) => `/api/v1/tasks/${encodeURIComponent(taskId)}?download=true`,
}
