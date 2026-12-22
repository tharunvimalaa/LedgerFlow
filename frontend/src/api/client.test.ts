import { afterEach, describe, expect, it, vi } from 'vitest'
import { ApiError, buildQuery, getJson } from './client'

function respond(status: number, body: string, headers: Record<string, string> = {}) {
  return vi.fn().mockResolvedValue(new Response(body, { status, headers }))
}

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('getJson', () => {
  it('keeps amounts beyond 2^53 as the exact strings the server sent', async () => {
    vi.stubGlobal('fetch', respond(200, '{"amount_minor":"9223372036854775807","n":5}'))
    const body = await getJson<{ amount_minor: string }>('/v1/x', { tenant: 'demo-a' })
    expect(body.amount_minor).toBe('9223372036854775807')
  })

  it('sends the tenant header, sorted non-empty params, and no credentials', async () => {
    const f = respond(200, '{}')
    vi.stubGlobal('fetch', f)
    await getJson('/v1/invoices', { tenant: 'demo-a', params: { status: 'OPEN', limit: 25, source: '', z: undefined } })
    const [url, init] = f.mock.calls[0] as [string, RequestInit]
    expect(url).toBe('/v1/invoices?limit=25&status=OPEN')
    expect((init.headers as Record<string, string>)['X-LedgerFlow-Tenant']).toBe('demo-a')
    expect(init.credentials).toBe('omit')
  })

  it('classifies problem responses', async () => {
    vi.stubGlobal(
      'fetch',
      respond(503, '{"title":"Unavailable","status":503,"code":"SERVICE_UNAVAILABLE","detail":"x"}', { 'Retry-After': '1' }),
    )
    const e = await getJson('/v1/x', { tenant: 'demo-a' }).catch((x: unknown) => x)
    expect(e).toBeInstanceOf(ApiError)
    const err = e as ApiError
    expect(err.kind).toBe('problem')
    expect(err.status).toBe(503)
    expect(err.code).toBe('SERVICE_UNAVAILABLE')
    expect(err.retryAfterSeconds).toBe(1)
    expect(err.transient).toBe(true)
  })

  it('treats 4xx as final and a non-JSON success as an invalid response', async () => {
    vi.stubGlobal('fetch', respond(404, '{"code":"NOT_FOUND"}'))
    const nf = (await getJson('/v1/x', { tenant: 'demo-a' }).catch((x: unknown) => x)) as ApiError
    expect(nf.transient).toBe(false)
    vi.stubGlobal('fetch', respond(200, '<html>'))
    const bad = (await getJson('/v1/x', { tenant: 'demo-a' }).catch((x: unknown) => x)) as ApiError
    expect(bad.kind).toBe('invalid_response')
  })

  it('reports a dropped connection as a network error and an abort as an abort', async () => {
    vi.stubGlobal('fetch', vi.fn().mockRejectedValue(new TypeError('Failed to fetch')))
    const net = (await getJson('/v1/x', { tenant: 'demo-a' }).catch((x: unknown) => x)) as ApiError
    expect(net.kind).toBe('network')
    expect(net.transient).toBe(true)

    const ctl = new AbortController()
    ctl.abort()
    vi.stubGlobal('fetch', vi.fn().mockRejectedValue(new DOMException('aborted', 'AbortError')))
    const ab = (await getJson('/v1/x', { tenant: 'demo-a', signal: ctl.signal }).catch((x: unknown) => x)) as ApiError
    expect(ab.kind).toBe('aborted')
  })
})

describe('buildQuery', () => {
  it('is empty without params and encodes values', () => {
    expect(buildQuery(undefined)).toBe('')
    expect(buildQuery({ occurred_from: '2026-01-05T09:30:00+02:00' })).toBe('?occurred_from=2026-01-05T09%3A30%3A00%2B02%3A00')
  })
})
