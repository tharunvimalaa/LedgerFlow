import { useEffect, useState, type ReactNode } from 'react'
import type { UseQueryResult } from '@tanstack/react-query'
import { ApiError } from '../api/client'
import { formatTimestamp, humanSeconds } from '../lib/time'
import { useLive } from '../state/live'
import { Button, Notice, Skeleton, type Tone } from './ui'

export interface ErrorDescription {
  title: string
  body: string
  tone: Tone
  retryable: boolean
  /** The error says the cursor no longer fits: the fix is to go back to the first page. */
  cursor: boolean
}

/** What a failed read means for the person looking at the screen. It never implies anything about the ledger itself. */
export function describeError(error: unknown): ErrorDescription {
  if (!(error instanceof ApiError)) {
    return { title: 'Something went wrong in the console', body: 'The page could not be drawn from the data it received. Reload the page; the ledger is not affected.', tone: 'danger', retryable: false, cursor: false }
  }
  if (error.kind === 'network') {
    return {
      title: 'The LedgerFlow API cannot be reached',
      body: 'The browser could not connect: the network may be disconnected, or the gateway or API may be down or restarting. Nothing was changed, and the console retries on its own while live updates are on.',
      tone: 'danger',
      retryable: true,
      cursor: false,
    }
  }
  if (error.kind === 'invalid_response') {
    return { title: 'Unexpected response', body: 'The server answered, but not with a JSON document. This usually means something other than the LedgerFlow API replied (for example a proxy).', tone: 'danger', retryable: true, cursor: false }
  }
  if (error.kind === 'aborted') {
    return { title: 'Request cancelled', body: 'The request was cancelled because the view changed.', tone: 'neutral', retryable: true, cursor: false }
  }
  switch (error.status) {
    case 400:
      if (error.code === 'UNKNOWN_TENANT') {
        return { title: 'This tenant does not exist on this server', body: 'The server has no tenant with that id. Choose another tenant. The selector is a data scope, not a login.', tone: 'warn', retryable: false, cursor: false }
      }
      if (error.code === 'INVALID_CURSOR') {
        return { title: 'This page of results is no longer valid', body: 'A page cursor only fits the filters it was issued for. Go back to the first page.', tone: 'warn', retryable: false, cursor: true }
      }
      return { title: 'The server rejected the request', body: error.detail ?? 'The request had an invalid parameter.', tone: 'warn', retryable: false, cursor: false }
    case 404:
      return { title: 'Not found in this tenant', body: 'No such record exists for the selected tenant. Another tenant\u2019s records are never shown here, so it may belong to a different tenant.', tone: 'warn', retryable: false, cursor: false }
    case 403:
    case 421:
      return { title: 'The gateway refused the request', body: 'The gateway only serves this console on 127.0.0.1, localhost or [::1], to same-origin pages. Open the console from one of those addresses.', tone: 'danger', retryable: false, cursor: false }
    case 503:
      return { title: 'The API is temporarily unavailable', body: 'The database was briefly unavailable. Reads are safe to repeat; the console retries automatically.', tone: 'warn', retryable: true, cursor: false }
    default:
      return {
        title: 'The server failed to answer',
        body: `The API reported an internal error${error.errorId ? ` (error id ${error.errorId}; the server log repeats it)` : ''}. No internals are exposed to the browser.`,
        tone: 'danger',
        retryable: true,
        cursor: false,
      }
  }
}

export function ErrorPanel({ error, onRetry, onFirstPage }: { error: unknown; onRetry?: () => void; onFirstPage?: () => void }) {
  const d = describeError(error)
  return (
    <div className="p-4">
      <Notice
        tone={d.tone}
        role="alert"
        title={d.title}
        actions={
          <div className="flex gap-2">
            {d.cursor && onFirstPage ? <Button onClick={onFirstPage}>Back to first page</Button> : null}
            {d.retryable && onRetry ? <Button onClick={onRetry}>Try again</Button> : null}
          </div>
        }
      >
        {d.body}
      </Notice>
    </div>
  )
}

/** Seconds since `timestamp`, re-rendered each second while mounted. */
export function useAgeSeconds(timestamp: number): number {
  const [now, setNow] = useState(() => Date.now())
  useEffect(() => {
    const id = window.setInterval(() => {
      setNow(Date.now())
    }, 1000)
    return () => {
      window.clearInterval(id)
    }
  }, [])
  return timestamp > 0 ? Math.max(0, Math.floor((now - timestamp) / 1000)) : 0
}

export function Freshness({
  q,
  asOf,
  refresh,
  onRefresh,
}: {
  q: Pick<UseQueryResult, 'dataUpdatedAt' | 'isRefetchError' | 'isFetching' | 'data' | 'refetch'>
  asOf?: string | null
  /** Whether this view refreshes by itself, and if not why. Defaults to "yes". */
  refresh?: { autoRefresh: boolean; reason?: string } | undefined
  /** Replaces the plain refetch (a timeline refreshes from its first page). */
  onRefresh?: () => unknown
}) {
  const live = useLive()
  const age = useAgeSeconds(q.dataUpdatedAt)
  if (q.data === undefined) return null
  const auto = refresh?.autoRefresh ?? true
  let state: { tone: Tone; text: string }
  if (q.isRefetchError) state = { tone: 'danger', text: 'Stale: the last refresh failed' }
  else if (q.isFetching) state = { tone: 'neutral', text: 'Refreshing…' }
  else if (!auto) state = { tone: 'neutral', text: 'Not refreshed automatically' }
  else if (!live.active) state = { tone: 'neutral', text: live.paused ? 'Live updates paused' : 'Live updates stopped (idle)' }
  else state = { tone: 'ok', text: 'Live' }
  const asOfText = formatTimestamp(asOf ?? null)
  const color = { ok: 'text-ok', danger: 'text-danger', neutral: 'text-ink-3', warn: 'text-warn', info: 'text-info' }[state.tone]
  return (
    <div className="flex flex-wrap items-center justify-end gap-x-3 gap-y-1">
      <p className="text-[12px] text-ink-3" data-testid="freshness">
        {asOfText ? <>Snapshot as of <span className="num">{asOfText}</span> · </> : null}
        fetched <span className="num">{humanSeconds(age)}</span> ago · <span className={`font-medium ${color}`}>{state.text}</span>
        {!auto && refresh?.reason ? <span className="block max-w-prose text-right">{refresh.reason}</span> : null}
      </p>
      <Button
        onClick={() => {
          if (onRefresh) onRefresh()
          else void q.refetch()
        }}
        disabled={q.isFetching}
      >
        Refresh
      </Button>
    </div>
  )
}

/**
 * Renders a query: skeleton while the first answer is pending, an error panel when there is nothing to show, and the
 * data otherwise, with a stale notice when a later refresh failed (the last good data stays visible and labelled).
 */
export function Async<T>({
  q,
  children,
  skeletonRows,
  onFirstPage,
}: {
  q: UseQueryResult<T>
  children: (data: T) => ReactNode
  skeletonRows?: number
  onFirstPage?: () => void
}) {
  if (q.isPending) return <Skeleton rows={skeletonRows ?? 5} />
  if (q.data === undefined) {
    return <ErrorPanel error={q.error} onRetry={() => void q.refetch()} {...(onFirstPage ? { onFirstPage } : {})} />
  }
  const stale = q.isRefetchError
  return (
    <>
      {stale ? (
        <div className="px-4 pt-3">
          <Notice tone="warn" role="status" title="Showing the last data received">
            It was fetched {formatTimestamp(new Date(q.dataUpdatedAt).toISOString())}. Refreshing failed: {describeError(q.error).title}. The figures below may be out of date.
          </Notice>
        </div>
      ) : null}
      {children(q.data)}
    </>
  )
}
