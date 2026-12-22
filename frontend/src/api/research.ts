import { getJSON, postJSON } from './http'

export interface Topic {id: string; name: string; count: number; pct: number; details?: Topic[]}
export interface Year {year: string; messages: number; quarters: number; cities: number; matched: number; leading: Topic[]; shares?: Record<string,number|null>; continuous_shares?: Record<string,number|null>}
export interface Facts {
  half_year?: boolean
  continuous_cities?: number; groups?: Record<string, Record<string,{cities:number; classified:number; leading:Topic[]}>>
  release: string; start: number; end: number; scope: string[]; topics: string[]
  messages: number; classified: number; matched: number; cities: number
  l1: Topic[]; l2: Topic[]; annual: Year[]; definition: string
}
export interface Brief extends Facts {
  analysis?: {
    status: 'reviewed' | 'fallback' | 'empty'
    evidence_ids: string[]
    evidence: Record<string, { category: string; text: string; source: string }>
  }
  attributes: Record<string,string>; history: Year[]; periods: string[]; days: number
  changes?: import('../types').ChangeItem[]
  comparison_note?: string; floor?: number; voices?: {topic:string; text:string}[]
  reply_dates: number; reference?: Record<string,number>; summary: string
}
export interface Quote {topic: string; text: string; period: string}
export interface Report {facts: Facts; text: string}
export const cityFacts = (id: string, period: string, signal: AbortSignal) =>
  getJSON<Brief>(`/api/v1/research/city/${id}/${period}`, { signal })
export const quotes = (id: string, period: string, signal: AbortSignal) =>
  getJSON<Quote[]>(`/api/v1/research/city/${id}/${period}?voices=true`, { signal })
export const generate = (question: string, signal: AbortSignal) =>
  postJSON<Report>('/api/v1/research/report', { question }, { signal, timeoutMs: question.includes('上半年') ? 1500000 : 300000 })

export function saveText(name: string, content: string) {
  const link = document.createElement('a')
  link.href = URL.createObjectURL(new Blob([content], {type: 'text/plain;charset=utf-8'}))
  link.download = name
  link.click()
  setTimeout(() => URL.revokeObjectURL(link.href), 30000)
}
