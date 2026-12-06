/** Frozen API v1.0 client. All numbers come from the backend; the frontend
 *  never recomputes denominators, rankings or the reference cohort mean. */
import type { ApiError, CityRow, Envelope, FactPack, NationalOverview, QuarterRow, TopicRow } from '../types'

const BASE = ''

export class HttpError extends Error {
  status: number
  detail: string
  constructor(status: number, detail: string) {
    super(detail)
    this.status = status
    this.detail = detail
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<Envelope<T>> {
  const response = await fetch(BASE + path, init)
  const text = await response.text()
  if (!response.ok) {
    let detail = text
    try {
      detail = (JSON.parse(text) as ApiError).error?.detail ?? text
    } catch {
      /* keep raw text */
    }
    throw new HttpError(response.status, detail)
  }
  return JSON.parse(text) as Envelope<T>
}

export const api = {
  health: () => request<Record<string, unknown>>('/health'),
  ready: () => request<Record<string, unknown>>('/ready'),
  versions: () => request<Record<string, unknown>>('/api/v1/data/versions'),
  capabilities: () => request<Record<string, unknown>>('/api/v1/backend/capabilities'),
  national: () =>
    request<{ overview: NationalOverview; l1: any[]; l2: any[]; ctype: any[]; reply_interval: any }>(
      '/api/v1/statistics/national'
    ),
  cities: (limit = 200) => request<CityRow[]>(`/api/v1/statistics/cities?limit=${limit}`),
  provinces: () => request<any[]>('/api/v1/statistics/provinces'),
  cityQuarters: (cityId: string) => request<QuarterRow[]>(`/api/v1/statistics/city/${cityId}/quarters`),
  cityTopics: (cityId: string, quarter: string) =>
    request<TopicRow[]>(`/api/v1/statistics/city/${cityId}/topics?quarter=${quarter}&level=l2&limit=10`),
  mapAggregate: (params: Record<string, string | undefined>) => {
    const search = new URLSearchParams()
    Object.entries(params).forEach(([k, v]) => {
      if (v) search.set(k, v)
    })
    return request<{ rows: any[]; joint: string; filters: Record<string, unknown> }>(
      `/api/v1/map/aggregate?${search.toString()}`
    )
  },
  dictionaries: (kind: string) => request<{ kind: string; values: any }>(`/api/v1/dictionaries/${kind}`),
  factPack: (cityId: string, quarter: string) =>
    request<FactPack>(`/api/v1/reports/city/${cityId}/${quarter}/fact-pack`),
  exportTask: (cityId: string, quarter: string, format: 'markdown' | 'html', idem: string) =>
    request<any>(
      `/api/v1/tasks/report-export?city_id=${cityId}&quarter=${quarter}&format=${format}&idempotency_key=${idem}`,
      { method: 'POST' }
    ),
  downloadUrl: (taskId: string) => `/api/v1/tasks/${taskId}?download=true`
}
