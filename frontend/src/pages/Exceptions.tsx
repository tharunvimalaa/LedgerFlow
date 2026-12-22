import { useState } from 'react'
import { Link } from 'react-router-dom'
import { useExceptions } from '../api/queries'
import { EXCEPTION_REASONS, type ReviewItem } from '../api/types'
import { Async, Freshness } from '../components/Async'
import { Evidence } from '../components/Evidence'
import { FilterBar, SelectFilter } from '../components/FilterBar'
import { Pager } from '../components/Pager'
import { REASON_INFO, ReasonBadge, ReviewStatusBadge } from '../components/badges'
import { Absent, Button, Card, EmptyState, Notice, PageHeader, Ref, ShortId } from '../components/ui'
import { formatTimestamp } from '../lib/time'
import { useFilters } from '../state/filters'
import { usePaging } from '../state/paging'

const KEYS = ['reason', 'status'] as const
const DEFAULTS = { status: 'OPEN' }

export function Exceptions() {
  const f = useFilters(KEYS, DEFAULTS)
  const paging = usePaging(f.resetKey)
  const status = f.values.status === 'ALL' ? '' : f.values.status
  const q = useExceptions({ reason: f.values.reason, status, limit: f.limit }, paging.cursor)
  return (
    <>
      <PageHeader
        title="Exceptions"
        description="The review queue: payments the system could not or should not match on its own, oldest first. The console only reads the queue; there are no review decisions yet, so nothing here can be resolved from this screen."
        actions={q.data ? <Freshness q={q} refresh={q.refresh} /> : null}
      />
      <div className="mb-4">
        <Notice tone="neutral" title="Read-only">
          Each item keeps the evidence recorded when it was opened. Follow the payment link for its full history.
        </Notice>
      </div>
      <Card>
        <FilterBar label="Exception filters" active={f.active} onClear={f.clear} limit={f.limit} onLimit={f.setLimit}>
          <SelectFilter label="Reason" value={f.values.reason ?? ''} onChange={(v) => { f.set('reason', v) }}
            options={EXCEPTION_REASONS.map((r) => ({ value: r, label: REASON_INFO[r].label }))} anyLabel="Any reason" />
          <SelectFilter label="Status" value={f.values.status ?? 'OPEN'} onChange={(v) => { f.set('status', v === 'OPEN' ? '' : v) }} anyLabel={null}
            options={[{ value: 'OPEN', label: 'Open' }, { value: 'RESOLVED', label: 'Resolved' }, { value: 'ALL', label: 'All' }]} />
        </FilterBar>
        <Async q={q} onFirstPage={paging.first}>
          {(page) =>
            page.items.length === 0 ? (
              <EmptyState title={f.values.status === 'OPEN' && !f.values.reason ? 'No open exceptions' : 'No exception matches these filters'}>
                {f.values.status === 'OPEN' && !f.values.reason ? 'Nothing is waiting for review for this tenant. That is a real zero.' : 'Try another reason or status.'}
              </EmptyState>
            ) : (
              <>
                <ExceptionTable items={page.items} />
                <Pager page={paging.page} isFirst={paging.isFirst} hasNext={page.next_cursor !== null} count={page.items.length} fetching={q.isFetching}
                  onPrevious={paging.previous} onNext={() => { if (page.next_cursor) paging.next(page.next_cursor) }} />
              </>
            )
          }
        </Async>
      </Card>
    </>
  )
}

function ExceptionTable({ items }: { items: ReviewItem[] }) {
  const [open, setOpen] = useState<string | null>(null)
  return (
    <div className="overflow-x-auto" tabIndex={0} role="region" aria-label="Review queue table, scrollable">
      <table className="rtable cards text-[13px]">
        <caption className="sr-only">Review queue</caption>
        <thead>
          <tr>
            <th scope="col">Reason</th>
            <th scope="col">Status</th>
            <th scope="col">Payment</th>
            <th scope="col">Invoice named</th>
            <th scope="col">Opened (UTC)</th>
            <th scope="col">Resolved (UTC)</th>
            <th scope="col"><span className="sr-only">Evidence</span></th>
          </tr>
        </thead>
        <tbody>
          {items.map((it) => {
            const expanded = open === it.id
            return [
              <tr key={it.id}>
                <td data-label="Reason">
                  <div className="flex flex-col items-start max-md:items-end max-md:text-right">
                    <ReasonBadge value={it.reason} />
                    <p className="mt-1 max-w-xs text-[12px] text-ink-3">{(REASON_INFO as Record<string, { meaning: string }>)[it.reason]?.meaning ?? ''}</p>
                  </div>
                </td>
                <td data-label="Status"><ReviewStatusBadge value={it.status} /></td>
                <td data-label="Payment">{it.payment_id ? <Link to={`/payments/${it.payment_id}`}><ShortId id={it.payment_id} /></Link> : <Absent kind="none" />}</td>
                <td data-label="Invoice named">
                  {it.invoice_ref ? (
                    it.invoice_source ? (
                      <Link to={`/invoices?source=${encodeURIComponent(it.invoice_source)}&external_ref=${encodeURIComponent(it.invoice_ref)}`}><Ref source={it.invoice_source} reference={it.invoice_ref} /></Link>
                    ) : (
                      <Ref source={null} reference={it.invoice_ref} />
                    )
                  ) : (
                    <Absent kind="none" />
                  )}
                </td>
                <td data-label="Opened (UTC)" className="num text-ink-2">{formatTimestamp(it.created_at) ?? <Absent kind="unavailable" />}</td>
                <td data-label="Resolved (UTC)" className="num text-ink-2">{it.resolved_at ? (formatTimestamp(it.resolved_at) ?? <Absent kind="unavailable" />) : <Absent kind="not-applicable" reason="Still open" />}</td>
                <td data-label="">
                  <Button onClick={() => { setOpen(expanded ? null : it.id) }} aria-expanded={expanded} aria-controls={`ev-${it.id}`}>
                    {expanded ? 'Hide evidence' : 'Show evidence'}
                  </Button>
                </td>
              </tr>,
              expanded ? (
                <tr key={`${it.id}-ev`}>
                  <td colSpan={7} id={`ev-${it.id}`} className="evidence-cell bg-paper !p-4">
                    <Evidence value={it.evidence} id={`ev-${it.id}`} />
                  </td>
                </tr>
              ) : null,
            ]
          })}
        </tbody>
      </table>
    </div>
  )
}
