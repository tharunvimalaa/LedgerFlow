import type { Problem } from './types'

export type ApiErrorKind = 'network' | 'problem' | 'invalid_response' | 'aborted'

/** Every failure of a read, classified so the screen can say what happened without guessing at the ledger. */
export class ApiError extends Error {
  readonly kind: ApiErrorKind
  readonly status: number | null
  readonly code: string | null
  readonly detail: string | null
  readonly errorId: string | null
  readonly retryAfterSeconds: number | null

  constructor(
    kind: ApiErrorKind,
    message: string,
    extra: {
      status?: number
      code?: string
      detail?: string
      errorId?: string
      retryAfterSeconds?: number
    } = {},
  ) {
    super(message)
    this.name = 'ApiError'
    this.kind = kind
    this.status = extra.status ?? null
    this.code = extra.code ?? null
    this.detail = extra.detail ?? null
    this.errorId = extra.errorId ?? null
    this.retryAfterSeconds = extra.retryAfterSeconds ?? null
  }

  /** Worth retrying: the server or the network, not a rejected request. */
  get transient(): boolean {
    return this.kind === 'network' || this.status === 503 || (this.status !== null && this.status >= 500 && this.status !== 501)
  }
}

export const TENANT_PATTERN = /^[a-z0-9][a-z0-9-]{0,62}$/

export type Params = Record<string, string | number | undefined | null>

export function buildQuery(params: Params | undefined): string {
  if (!params) return ''
  const q = new URLSearchParams()
  for (const key of Object.keys(params).sort()) {
    const v = params[key]
    if (v !== undefined && v !== null && v !== '') q.set(key, String(v))
  }
  const s = q.toString()
  return s ? `?${s}` : ''
}

interface GetOptions {
  tenant: string
  signal?: AbortSignal
  params?: Params
}

function isProblem(x: unknown): x is Problem {
  return typeof x === 'object' && x !== null
}

/** GET a JSON document from the same origin. Money stays a string: the body is parsed, never re-serialised. */
export async function getJson<T>(path: string, { tenant, signal, params }: GetOptions): Promise<T> {
  let response: Response
  try {
    response = await fetch(`${path}${buildQuery(params)}`, {
      method: 'GET',
      headers: { Accept: 'application/json, application/problem+json', 'X-LedgerFlow-Tenant': tenant },
      credentials: 'omit',
      cache: 'no-store',
      signal: signal ?? null,
    })
  } catch (e) {
    if (signal?.aborted || (e instanceof DOMException && e.name === 'AbortError')) {
      throw new ApiError('aborted', 'Request cancelled')
    }
    throw new ApiError('network', 'The API could not be reached')
  }

  let text: string
  try {
    text = await response.text()
  } catch {
    if (signal?.aborted) throw new ApiError('aborted', 'Request cancelled')
    throw new ApiError('network', 'The connection was lost while reading the response')
  }

  let body: unknown = null
  if (text.length > 0) {
    try {
      body = JSON.parse(text) as unknown
    } catch {
      body = null
    }
  }

  if (!response.ok) {
    const retryAfter = Number(response.headers.get('Retry-After'))
    const p = isProblem(body) ? body : {}
    throw new ApiError('problem', p.title ?? `HTTP ${response.status}`, {
      status: response.status,
      ...(typeof p.code === 'string' ? { code: p.code } : {}),
      ...(typeof p.detail === 'string' ? { detail: p.detail } : {}),
      ...(typeof p.error_id === 'string' ? { errorId: p.error_id } : {}),
      ...(Number.isFinite(retryAfter) && retryAfter > 0 ? { retryAfterSeconds: retryAfter } : {}),
    })
  }
  if (typeof body !== 'object' || body === null) {
    throw new ApiError('invalid_response', 'The API answered with something that is not a JSON document', {
      status: response.status,
    })
  }
  return body as T
}
