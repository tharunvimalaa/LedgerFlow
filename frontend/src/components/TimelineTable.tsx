import { Link, useLocation } from 'react-router-dom'
import { useLive } from '../state/live'
import { useAgeSeconds } from './Async'
import { humanSeconds } from '../lib/time'
import type { TimelineEntry } from '../api/types'
import { formatTimestamp } from '../lib/time'
import { KindBadge, labelOf } from './badges'
import { Absent, Button, Money, Mono, Ref, ShortId } from './ui'

/** Where a journal link should lead back to: the page the reader is on. */
export function journalHref(journalId: string, from: string): string {
  return `/ledger/journals/${journalId}?from=${encodeURIComponent(from)}`
}

function Detail({ e, mode }: { e: TimelineEntry; mode: 'invoice' | 'payment' }) {
  const parts: React.ReactNode[] = []
  if (e.event_id) {
    parts.push(
      <span key="ev">
        event <Mono>{e.event_source ? `${e.event_source}/` : ''}{e.event_id}</Mono>
      </span>,
    )
  }
  if (e.detail) parts.push(<span key="d">{labelOf(e.detail)}</span>)
  if (mode === 'invoice' && e.payment_id) {
    parts.push(
      <span key="p">
        payment <Link to={`/payments/${e.payment_id}`}>{e.payment_ref ?? 'open'}</Link>
      </span>,
    )
  }
  if (mode === 'payment' && e.invoice_id) {
    parts.push(
      <span key="i">
        invoice <Link to={`/invoices/${e.invoice_id}`}><Ref source={e.invoice_source ?? null} reference={e.invoice_ref ?? null} /></Link>
      </span>,
    )
  }
  if (parts.length === 0) return <Absent kind="none" />
  return (
    <span className="flex flex-col gap-0.5">
      {parts.map((p, i) => (
        <span key={i}>{p}</span>
      ))}
    </span>
  )
}

/**
 * What the timeline refreshes and how. While one page is loaded it refreshes on its own like the rest of the console;
 * once more pages are loaded it does not (re-reading every page each time would be unbounded), and Refresh re-reads
 * from the first page, dropping the extra pages.
 */
export function TimelineStatus({
  t,
}: {
  t: {
    dataUpdatedAt: number
    isFetching: boolean
    isRefetchError: boolean
    data: unknown
    refresh: { autoRefresh: boolean; loadedPages: number; reason?: string }
    refreshFromStart: () => Promise<unknown>
  }
}) {
  const live = useLive()
  const age = useAgeSeconds(t.dataUpdatedAt)
  if (t.data === undefined) return <span>Recorded history, oldest first</span>
  let text: string
  if (t.isRefetchError) text = 'Stale: the last refresh failed'
  else if (!t.refresh.autoRefresh) text = `${t.refresh.loadedPages} pages loaded · not refreshed automatically`
  else if (!live.active) text = live.paused ? 'Live updates paused' : 'Live updates stopped (idle)'
  else text = 'Live (first page)'
  return (
    <span className="flex flex-wrap items-center justify-end gap-x-3 gap-y-1" data-testid="timeline-status">
      <span>
        Oldest first · fetched <span className="num">{humanSeconds(age)}</span> ago · {text}
        {!t.refresh.autoRefresh && t.refresh.reason ? <span className="block max-w-prose text-right">{t.refresh.reason}</span> : null}
      </span>
      <Button
        onClick={() => {
          void t.refreshFromStart()
        }}
        disabled={t.isFetching}
        aria-label={t.refresh.loadedPages > 1 ? 'Refresh timeline from the first page' : 'Refresh timeline'}
      >
        {t.refresh.loadedPages > 1 ? 'Refresh from start' : 'Refresh'}
      </Button>
    </span>
  )
}

export function TimelineTable({
  entries,
  mode,
  onOpenDelivery,
  caption,
}: {
  entries: TimelineEntry[]
  mode: 'invoice' | 'payment'
  onOpenDelivery?: (ingestId: string, trigger: HTMLElement) => void
  caption: string
}) {
  const location = useLocation()
  const here = location.pathname + location.search
  return (
    <div className="overflow-x-auto" tabIndex={0} role="region" aria-label="Timeline table, scrollable">
      <table className="rtable cards text-[13px]">
        <caption className="sr-only">{caption}</caption>
        <thead>
          <tr>
            <th scope="col">Recorded (UTC)</th>
            <th scope="col">Record</th>
            <th scope="col">Detail</th>
            <th scope="col" className="right">Amount</th>
            <th scope="col">Journal</th>
          </tr>
        </thead>
        <tbody>
          {entries.map((e) => (
            <tr key={`${e.kind}-${e.entry_id}`}>
              <td data-label="Recorded (UTC)" className="num text-ink-2">{formatTimestamp(e.recorded_at, true) ?? <Absent kind="unavailable" />}</td>
              <td data-label="Record">
                <span className="flex flex-wrap items-center gap-2">
                  <KindBadge value={e.kind} />
                  {e.kind === 'PAYMENT_DELIVERY' && onOpenDelivery ? (
                    <Button
                      onClick={(ev) => {
                        onOpenDelivery(e.entry_id, ev.currentTarget)
                      }}
                      aria-label={`Delivery details for event ${e.event_id ?? e.entry_id}`}
                    >
                      Delivery details
                    </Button>
                  ) : null}
                </span>
              </td>
              <td data-label="Detail"><Detail e={e} mode={mode} /></td>
              <td data-label="Amount" className="right">
                {e.amount_minor === null ? <Absent kind="none" /> : <Money value={e.amount_minor} currency={e.currency ?? 'USD'} />}
              </td>
              <td data-label="Journal">
                {e.journal_id ? (
                  <Link to={journalHref(e.journal_id, here)} className="no-underline hover:underline">
                    <ShortId id={e.journal_id} />
                  </Link>
                ) : (
                  <Absent kind="none" />
                )}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
