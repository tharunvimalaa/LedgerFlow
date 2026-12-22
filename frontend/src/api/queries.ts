import { useInfiniteQuery, useQuery, useQueryClient, type InfiniteData } from '@tanstack/react-query'
import { useCallback, useState } from 'react'
import { ApiError, getJson, type Params } from './client'
import type {
  DashboardSummary,
  Invoice,
  InvoiceTimelinePage,
  Journal,
  Page,
  Payment,
  PaymentDetail,
  PaymentEventStatus,
  PaymentTimelinePage,
  ProcessingStatus,
  ReviewItem,
} from './types'
import { BASE_POLL_MS, MAX_BACKOFF_MS, useLive } from '../state/live'
import { useTenant } from '../state/tenant'

export function retryPolicy(failureCount: number, error: Error): boolean {
  return error instanceof ApiError && error.transient && failureCount < 2
}

export function retryDelay(failureCount: number, error: Error): number {
  const hinted = error instanceof ApiError && error.retryAfterSeconds ? error.retryAfterSeconds * 1000 : 0
  return Math.max(hinted, Math.min(1000 * 2 ** failureCount, 8000))
}

/**
 * Counts CONSECUTIVE failed refreshes, not failures over the query's lifetime: `errorUpdateCount` only ever grows, so
 * using it directly would leave the interval stretched forever after one outage. The baseline is the error count at
 * the last settled success; a success therefore restores the normal interval at once.
 */
export function createFailureCounter() {
  let baseline = 0
  return (state: { status: string; errorUpdateCount: number }): number => {
    // Only a settled success resets. A retry of a query that never had data reports 'pending', which is not a recovery.
    if (state.status === 'success') baseline = state.errorUpdateCount
    return Math.max(0, state.errorUpdateCount - baseline)
  }
}

/** Interval after `failures` consecutive failed refreshes: doubles each time, capped (no hammering a server that is down). */
export function backoffInterval(baseMs: number, failures: number): number {
  return Math.min(baseMs * 2 ** Math.min(failures, 10), MAX_BACKOFF_MS)
}

/**
 * Automatic-refresh options for a query. Everything automatic is gated on `active` (not paused, not idle-stopped) and
 * on `enabled`: the interval, the refresh on window focus and the refresh on network reconnect. Pausing therefore stops
 * all three on the current view; navigating to another view and the manual Refresh button still fetch. TanStack Query
 * skips an interval tick while the previous request is in flight (no overlap) and aborts a request whose query is no
 * longer observed (tenant or filter change, unmount) through its AbortSignal.
 */
export function useAutoRefresh(options: { enabled?: boolean; baseMs?: number | ((data: unknown) => number) } = {}) {
  const { enabled = true, baseMs = BASE_POLL_MS } = options
  const { active } = useLive()
  const [failuresOf] = useState(createFailureCounter)
  const allowed = enabled && active
  return {
    refetchInterval: (query: { state: { status: string; errorUpdateCount: number; data: unknown } }): number | false => {
      const failures = failuresOf(query.state) // always updated, even while not polling, so the baseline stays right
      if (!allowed) return false
      return backoffInterval(typeof baseMs === 'function' ? baseMs(query.state.data) : baseMs, failures)
    },
    refetchOnWindowFocus: allowed,
    refetchOnReconnect: allowed,
  }
}

/** Why a view does not refresh by itself, shown next to its freshness. Absent means it does. */
export interface RefreshInfo {
  autoRefresh: boolean
  reason?: string
}

function useTenantId() {
  return useTenant().tenant
}

export function useSummary() {
  const tenant = useTenantId()
  const auto = useAutoRefresh()
  return useQuery({
    queryKey: [tenant, 'summary'],
    queryFn: ({ signal }) => getJson<DashboardSummary>('/v1/dashboard/summary', { tenant, signal }),
    ...auto,
    retry: retryPolicy,
    retryDelay,
  })
}

export function useProcessing() {
  const tenant = useTenantId()
  const auto = useAutoRefresh()
  return useQuery({
    queryKey: [tenant, 'processing'],
    queryFn: ({ signal }) => getJson<ProcessingStatus>('/v1/processing/status', { tenant, signal }),
    ...auto,
    retry: retryPolicy,
    retryDelay,
  })
}

function usePagedList<T>(name: string, path: string, params: Params, cursor: string | undefined) {
  const tenant = useTenantId()
  // Only the first page refreshes by itself: a page deep in a walk is not replaced under the reader.
  const firstPage = cursor === undefined
  const auto = useAutoRefresh({ enabled: firstPage })
  const q = useQuery({
    queryKey: [tenant, name, params, cursor ?? null],
    queryFn: ({ signal }) => getJson<Page<T>>(path, { tenant, signal, params: { ...params, cursor } }),
    ...auto,
    retry: retryPolicy,
    retryDelay,
  })
  const refresh: RefreshInfo = firstPage
    ? { autoRefresh: true }
    : { autoRefresh: false, reason: 'Deeper pages are not replaced under the reader; use Refresh, or go back to the first page.' }
  return Object.assign(q, { refresh })
}

export const useInvoices = (params: Params, cursor: string | undefined) =>
  usePagedList<Invoice>('invoices', '/v1/invoices', params, cursor)
export const usePayments = (params: Params, cursor: string | undefined) =>
  usePagedList<Payment>('payments', '/v1/payments', params, cursor)
export const useExceptions = (params: Params, cursor: string | undefined) =>
  usePagedList<ReviewItem>('exceptions', '/v1/exceptions', params, cursor)

export function useInvoice(id: string) {
  const tenant = useTenantId()
  const auto = useAutoRefresh()
  return useQuery({
    queryKey: [tenant, 'invoice', id],
    queryFn: ({ signal }) => getJson<Invoice>(`/v1/invoices/${id}`, { tenant, signal }),
    ...auto,
    retry: retryPolicy,
    retryDelay,
  })
}

/** How long a payment that is still PENDING_EVALUATION is polled quickly before falling back to the normal interval. */
export const PENDING_POLL_MS = 2_000
export const PENDING_POLL_BUDGET_MS = 2 * 60 * 1000

export function usePaymentDetail(id: string) {
  const tenant = useTenantId()
  const [startedAt] = useState(() => Date.now())
  const auto = useAutoRefresh({
    baseMs: (data) => {
      const pending = (data as PaymentDetail | undefined)?.payment.reconciliation_state === 'PENDING_EVALUATION'
      return pending && Date.now() - startedAt < PENDING_POLL_BUDGET_MS ? PENDING_POLL_MS : BASE_POLL_MS
    },
  })
  const q = useQuery({
    queryKey: [tenant, 'payment', id],
    queryFn: ({ signal }) => getJson<PaymentDetail>(`/v1/payments/${id}`, { tenant, signal }),
    ...auto,
    retry: retryPolicy,
    retryDelay,
  })
  // Derived from the query's own clock, not from render time: still pending at the last refresh after the budget.
  const pendingTooLong =
    q.data?.payment.reconciliation_state === 'PENDING_EVALUATION' && q.dataUpdatedAt - startedAt >= PENDING_POLL_BUDGET_MS
  return Object.assign(q, { pendingTooLong })
}

export function usePaymentEvent(id: string | null) {
  const tenant = useTenantId()
  return useQuery({
    queryKey: [tenant, 'payment-event', id],
    queryFn: ({ signal }) => getJson<PaymentEventStatus>(`/v1/payment-events/${id ?? ''}`, { tenant, signal }),
    enabled: id !== null,
    // A delivery's outcome is a recorded fact: opened on demand, never refreshed behind the reader.
    refetchOnWindowFocus: false,
    refetchOnReconnect: false,
    retry: retryPolicy,
    retryDelay,
  })
}

export function useJournal(id: string) {
  const tenant = useTenantId()
  const q = useQuery({
    queryKey: [tenant, 'journal', id],
    queryFn: ({ signal }) => getJson<Journal>(`/v1/journals/${id}`, { tenant, signal }),
    // A posted journal is immutable, so there is nothing to poll for; Refresh re-reads it on request.
    refetchOnWindowFocus: false,
    refetchOnReconnect: false,
    retry: retryPolicy,
    retryDelay,
  })
  const refresh: RefreshInfo = { autoRefresh: false, reason: 'A posted journal never changes, so it is read once; use Refresh to read it again.' }
  return Object.assign(q, { refresh })
}

type TimelineKind = 'invoices' | 'payments'

/**
 * A timeline is read page by page ("Load more"). An infinite query refetches EVERY loaded page, so automatic refresh
 * is bounded: it runs only while a single page is loaded (one request per tick). Once the reader has loaded more
 * pages, automatic refresh (interval, focus and reconnect) is suspended, and `refreshFromStart` is the explicit way
 * to update: it drops the extra pages and re-reads the first one.
 */
export function useTimeline<K extends TimelineKind>(kind: K, id: string) {
  const tenant = useTenantId()
  const client = useQueryClient()
  type P = K extends 'invoices' ? InvoiceTimelinePage : PaymentTimelinePage
  const key = [tenant, kind, id, 'timeline']
  // Read from the cache at render time: the query re-renders this component whenever its data changes.
  const loadedPages = client.getQueryData<InfiniteData<P, string | undefined>>(key)?.pages.length ?? 1
  const autoOn = loadedPages <= 1
  const auto = useAutoRefresh({ enabled: autoOn })
  const q = useInfiniteQuery({
    queryKey: key,
    initialPageParam: undefined as string | undefined,
    queryFn: ({ signal, pageParam }) =>
      getJson<P>(`/v1/${kind}/${id}/timeline`, { tenant, signal, params: { limit: 100, cursor: pageParam } }),
    getNextPageParam: (last) => last.next_cursor ?? undefined,
    ...auto,
    retry: retryPolicy,
    retryDelay,
  })
  const refreshFromStart = useCallback(async () => {
    client.setQueryData<InfiniteData<P, string | undefined>>(key, (d) =>
      d ? { pages: d.pages.slice(0, 1), pageParams: d.pageParams.slice(0, 1) } : d,
    )
    await client.refetchQueries({ queryKey: key })
  }, [client, tenant, kind, id]) // eslint-disable-line react-hooks/exhaustive-deps
  const refresh: RefreshInfo & { loadedPages: number } = autoOn
    ? { autoRefresh: true, loadedPages }
    : { autoRefresh: false, loadedPages, reason: `${loadedPages} pages are loaded; refreshing them all every few seconds would be unbounded, so automatic refresh is off.` }
  return Object.assign(q, { refresh, refreshFromStart })
}
