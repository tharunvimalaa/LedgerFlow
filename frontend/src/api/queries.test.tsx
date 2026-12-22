import { QueryClient, QueryClientProvider, useQuery } from '@tanstack/react-query'
import { act, renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { describe, expect, it } from 'vitest'
import { LiveProvider, useLive } from '../state/live'
import { backoffInterval, createFailureCounter, useAutoRefresh } from './queries'

describe('createFailureCounter', () => {
  it('counts consecutive failures, and a success restores the normal interval', () => {
    const failures = createFailureCounter()
    // errorUpdateCount only ever grows; status says whether the latest settled refresh failed.
    expect(failures({ status: 'success', errorUpdateCount: 0 })).toBe(0)
    expect(failures({ status: 'error', errorUpdateCount: 1 })).toBe(1)
    expect(failures({ status: 'error', errorUpdateCount: 2 })).toBe(2)
    expect(failures({ status: 'pending', errorUpdateCount: 2 })).toBe(2) // retrying with no data yet is not a recovery
    expect(failures({ status: 'success', errorUpdateCount: 2 })).toBe(0) // recovered
    expect(failures({ status: 'error', errorUpdateCount: 3 })).toBe(1) // a NEW outage starts again at one, not three
  })

  it('maps failures to intervals with a cap', () => {
    expect([0, 1, 2, 3, 4, 20].map((n) => backoffInterval(10_000, n))).toEqual([10_000, 20_000, 40_000, 60_000, 60_000, 60_000])
  })
})

function harness(queryFn: () => Promise<string>) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: Infinity } } })
  const seen: (number | false)[] = []
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={client}>
      <LiveProvider>{children}</LiveProvider>
    </QueryClientProvider>
  )
  const hook = renderHook(
    () => {
      const auto = useAutoRefresh()
      const live = useLive()
      const q = useQuery({
        queryKey: ['t'],
        queryFn,
        ...auto,
        refetchInterval: (query) => {
          const v = auto.refetchInterval(query)
          seen.push(v)
          return v // the real policy; the intervals (10 s and up) never elapse within a test
        },
      })
      return { q, live, auto }
    },
    { wrapper },
  )
  return { hook, seen }
}

describe('useAutoRefresh', () => {
  it('backs off over consecutive failures and returns to the base interval after one success', async () => {
    let mode: 'fail' | 'ok' = 'fail'
    const { hook, seen } = harness(() => (mode === 'fail' ? Promise.reject(new Error('down')) : Promise.resolve('fine')))
    await waitFor(() => { expect(hook.result.current.q.isError).toBe(true) })
    expect(seen.at(-1)).toBe(20_000) // first failure
    await act(async () => { await hook.result.current.q.refetch() })
    expect(seen.at(-1)).toBe(40_000) // second consecutive failure
    mode = 'ok'
    await act(async () => { await hook.result.current.q.refetch() })
    await waitFor(() => { expect(hook.result.current.q.isSuccess).toBe(true) })
    expect(seen.at(-1)).toBe(10_000) // recovered: normal interval at once
    mode = 'fail'
    await act(async () => { await hook.result.current.q.refetch() })
    expect(seen.at(-1)).toBe(20_000) // a later failure starts the backoff again, not from the lifetime total
  })

  it('stops interval, focus and reconnect refreshes while paused, and restores them on resume', async () => {
    const { hook } = harness(() => Promise.resolve('x'))
    await waitFor(() => { expect(hook.result.current.q.isSuccess).toBe(true) })
    expect(hook.result.current.auto.refetchOnWindowFocus).toBe(true)
    expect(hook.result.current.auto.refetchOnReconnect).toBe(true)
    act(() => { hook.result.current.live.setPaused(true) })
    expect(hook.result.current.auto.refetchOnWindowFocus).toBe(false)
    expect(hook.result.current.auto.refetchOnReconnect).toBe(false)
    expect(hook.result.current.auto.refetchInterval({ state: { status: 'success', errorUpdateCount: 0, data: 'x' } })).toBe(false)
    act(() => { hook.result.current.live.resume() })
    expect(hook.result.current.auto.refetchOnWindowFocus).toBe(true)
  })

  it('is fully off when the view is not meant to refresh itself (a deep page)', () => {
    const client = new QueryClient()
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={client}><LiveProvider>{children}</LiveProvider></QueryClientProvider>
    )
    const { result } = renderHook(() => useAutoRefresh({ enabled: false }), { wrapper })
    expect(result.current.refetchOnWindowFocus).toBe(false)
    expect(result.current.refetchInterval({ state: { status: 'success', errorUpdateCount: 0, data: 1 } })).toBe(false)
  })
})
