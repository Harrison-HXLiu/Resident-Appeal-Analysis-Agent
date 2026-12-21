/** Global metadata store: versions, dictionaries, topic/city name lookups.
 *  Loaded once per session; all pages read through the same source. */
import { reactive } from 'vue'
import { api } from '../api'
import type { CityRow, TopicDictionaries, VersionInfo } from '../types'

export const meta = reactive({
  versions: null as VersionInfo | null,
  versionsError: '' as string,
  topics: null as TopicDictionaries | null,
  cities: [] as CityRow[],
  quarters: [] as string[],
  years: [] as string[],
  regions: [] as string[],
  provinces: [] as string[],
  ctypes: [] as { id: string; messages: number }[],
  ready: false,
  loading: false,
})

let started: Promise<void> | null = null

export function ensureMeta(): Promise<void> {
  if (started) return started
  started = (async () => {
    meta.loading = true
    const tasks: Promise<unknown>[] = []
    tasks.push(
      api.versions().then((r) => { meta.versions = r.data }).catch((e) => { meta.versionsError = String(e?.message ?? e) })
    )
    tasks.push(
      api.topics().then((r) => {
        const v = (r.data as unknown as { values?: TopicDictionaries }).values
        meta.topics = v && v.l1 && v.l2 ? v : (r.data as unknown as TopicDictionaries)
      })
    )
    tasks.push(api.cities(1000).then((r) => { meta.cities = r.data }))
    tasks.push(api.dictionaries('quarters').then((r) => { meta.quarters = (r.data.values as string[]) ?? [] }))
    tasks.push(api.dictionaries('years').then((r) => { meta.years = (r.data.values as string[]) ?? [] }))
    tasks.push(api.dictionaries('regions').then((r) => { meta.regions = (r.data.values as string[]) ?? [] }))
    tasks.push(api.dictionaries('provinces').then((r) => { meta.provinces = (r.data.values as string[]) ?? [] }))
    tasks.push(api.dictionaries('ctypes').then((r) => { meta.ctypes = (r.data.values as { id: string; messages: number }[]) ?? [] }))
    await Promise.allSettled(tasks)
    meta.loading = false
    meta.ready = !!meta.topics && meta.cities.length > 0
  })()
  return started
}

const l2Cache = new Map<string, { name: string; l1: string }>()

export function l2Name(id: string | null | undefined): string {
  if (!id) return ''
  if (!l2Cache.size && meta.topics) {
    for (const t of meta.topics.l2) l2Cache.set(t.id, { name: t.name ?? t.id, l1: t.l1_id })
  }
  return l2Cache.get(id)?.name ?? id
}

const l1Cache = new Map<string, string>()
export function l1Name(id: string | null | undefined): string {
  if (!id) return ''
  if (!l1Cache.size && meta.topics) {
    for (const t of meta.topics.l1) l1Cache.set(t.id, t.name ?? t.id)
  }
  return l1Cache.get(id) ?? id
}

export function isAttributeRetired(key: string): boolean {
  const retired = meta.versions?.retired_attributes
  return Array.isArray(retired) && retired.includes(key)
}

export function cityName(id: string | null | undefined): string {
  if (!id) return ''
  return meta.cities.find((c) => c.reporting_city_id === id)?.reporting_city_name ?? id
}

export function cityOf(id: string | null | undefined): CityRow | undefined {
  if (!id) return undefined
  return meta.cities.find((c) => c.reporting_city_id === id)
}

/* ---- formatting ---- */

export function fmtInt(n: number | null | undefined): string {
  if (n === null || n === undefined || Number.isNaN(n)) return '—'
  return n.toLocaleString('zh-CN')
}

export function fmtPct(n: number | null | undefined, digits = 2): string {
  if (n === null || n === undefined || Number.isNaN(n)) return '—'
  return `${n.toFixed(digits)}%`
}

export function fmtShare(share: number | null | undefined): string {
  if (share === null || share === undefined || Number.isNaN(share)) return '—'
  return `${(share * 100).toFixed(2)}%`
}

export function fmtPct2(pctValue: number): string {
  return (Math.round(pctValue * 100) / 100).toFixed(2)
}

export function fmtPP(delta: number | null | undefined): string {
  if (delta === null || delta === undefined || Number.isNaN(delta)) return '—'
  const sign = delta > 0 ? '+' : ''
  return `${sign}${delta.toFixed(2)}pp`
}

export function quarterLabel(q: string | null | undefined): string {
  if (!q) return ''
  if (q.endsWith('-ALL')) return q.slice(0,4)+'年全年'
  const m = /^(\d{4})-Q([1-4])$/.exec(q)
  if (!m) return q
  const cn = ['一', '二', '三', '四'][Number(m[2]) - 1]
  return `${m[1]}年${cn === undefined ? m[2] : `第${cn}季度`}`
}

export function levelLabel(level: string | null | undefined): { text: string; cls: string } {
  switch (level) {
    case 'COMPLETE':
      return { text: '结构完整', cls: 'ok' }
    case 'DESCRIPTIVE_ONLY':
      return { text: '描述性报告', cls: 'info' }
    case 'INSUFFICIENT_SAMPLE':
      return { text: '样本不足', cls: 'warn' }
    case 'NO_DATA':
      return { text: '无可用数据', cls: 'bad' }
    case 'GEOGRAPHY_UNVERIFIED':
      return { text: '地域未验证', cls: 'warn' }
    default:
      return { text: level ?? '—', cls: '' }
  }
}
