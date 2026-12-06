/** Single HTTP layer: envelope unwrapping, error normalization, abort support,
 *  and a release-consistency guard shared by every page. */
import type { ApiErrorBody, Envelope } from '../types'

export class HttpError extends Error {
  status: number
  detail: string
  constructor(status: number, detail: string) {
    super(detail)
    this.status = status
    this.detail = detail
  }
}

export class AbortedError extends Error {}

const listeners = new Set<(releaseId: string) => void>()
export const releaseEvents = {
  onRelease(fn: (releaseId: string) => void): () => void {
    listeners.add(fn)
    return () => listeners.delete(fn)
  },
}

let firstReleaseId: string | null = null
export function currentReleaseId(): string | null {
  return firstReleaseId
}
function noteRelease(id: string | null | undefined): void {
  if (!id) return
  if (firstReleaseId === null) {
    firstReleaseId = id
    return
  }
  if (id !== firstReleaseId) {
    // A different release appeared mid-session: notify UI to reload state.
    for (const fn of listeners) fn(id)
    firstReleaseId = id
  }
}

export interface RequestOptions {
  signal?: AbortSignal
  timeoutMs?: number
}

async function parseError(response: Response): Promise<HttpError> {
  const text = await response.text().catch(() => '')
  let detail = text
  try {
    const body = JSON.parse(text) as ApiErrorBody
    detail = body.error?.detail ?? text
  } catch {
    /* keep raw */
  }
  return new HttpError(response.status, detail || `HTTP ${response.status}`)
}

export async function requestJSON<T>(
  path: string,
  init: RequestInit = {},
  opts: RequestOptions = {}
): Promise<Envelope<T>> {
  const controller = new AbortController()
  const timeout = window.setTimeout(() => controller.abort(), opts.timeoutMs ?? 30000)
  const onAbort = () => controller.abort()
  opts.signal?.addEventListener('abort', onAbort)

  let response: Response
  try {
    response = await fetch(path, { ...init, signal: controller.signal })
  } catch (err) {
    window.clearTimeout(timeout)
    opts.signal?.removeEventListener('abort', onAbort)
    if ((err as Error).name === 'AbortError') throw new AbortedError('aborted')
    throw new HttpError(0, '网络请求失败，请检查连接后重试')
  }
  window.clearTimeout(timeout)
  opts.signal?.removeEventListener('abort', onAbort)

  if (!response.ok) throw await parseError(response)
  const body = (await response.json()) as Envelope<T>
  noteRelease(body.release_id)
  return body
}

export function getJSON<T>(path: string, opts: RequestOptions = {}): Promise<Envelope<T>> {
  return requestJSON<T>(path, { method: 'GET' }, opts)
}

export function postJSON<T>(path: string, payload?: unknown, opts: RequestOptions = {}): Promise<Envelope<T>> {
  return requestJSON<T>(
    path,
    {
      method: 'POST',
      headers: payload === undefined ? undefined : { 'Content-Type': 'application/json' },
      body: payload === undefined ? undefined : JSON.stringify(payload),
    },
    opts
  )
}

export function qs(params: Record<string, string | number | undefined | null>): string {
  const parts = Object.entries(params)
    .filter(([, v]) => v !== undefined && v !== null && v !== '')
    .map(([k, v]) => `${encodeURIComponent(k)}=${encodeURIComponent(String(v))}`)
  return parts.length ? `?${parts.join('&')}` : ''
}
