import { useRef, useState } from 'react'
import * as Tabs from '@radix-ui/react-tabs'
import { Link, useParams } from 'react-router-dom'
import { usePaymentDetail, usePayments, useTimeline } from '../api/queries'
import type { Payment, TimelineEntry } from '../api/types'
import { PAYMENT_STATUSES, RECONCILIATION_STATES } from '../api/types'
import { Async, ErrorPanel, Freshness } from '../components/Async'
import { DeliveryDialog } from '../components/DeliveryDialog'
import { FilterBar, SelectFilter, TextFilter } from '../components/FilterBar'
import { Pager } from '../components/Pager'
import { PaymentStatusBadge, RECON_LABEL, ReconciliationBadge, labelOf } from '../components/badges'
import { TimelineStatus, TimelineTable } from '../components/TimelineTable'
import { Absent, Button, Card, EmptyState, KeyValue, LinkButton, Money, Notice, PageHeader, Ref } from '../components/ui'
import { isUuid } from '../lib/ids'
import { formatTimestamp, localInputToUtc } from '../lib/time'
import { useFilters } from '../state/filters'
import { usePaging } from '../state/paging'
import { BadId } from './Invoices'

const FILTER_KEYS = ['reconciliation_state', 'status', 'source', 'payment_ref', 'invoice_source', 'invoice_ref', 'occurred_from', 'occurred_to', 'order'] as const
const DEFAULTS = { order: 'desc' }

/** `datetime-local` values in the URL are UTC wall times; the API wants RFC 3339 with an offset. */
function toUtcParam(v: string | undefined): string | undefined {
  if (!v) return undefined
  return localInputToUtc(v) ?? undefined
}

export function PaymentList() {
  const f = useFilters(FILTER_KEYS, DEFAULTS)
  const paging = usePaging(f.resetKey)
  const v = f.values
  const q = usePayments(
    {
      reconciliation_state: v.reconciliation_state,
      status: v.status,
      source: v.source,
      payment_ref: v.payment_ref,
      invoice_source: v.invoice_source,
      invoice_ref: v.invoice_ref,
      occurred_from: toUtcParam(v.occurred_from),
      occurred_to: toUtcParam(v.occurred_to),
      order: v.order,
      limit: f.limit,
    },
    paging.cursor,
  )
  const badRange = Boolean(v.occurred_from && v.occurred_to && (toUtcParam(v.occurred_from) ?? '') >= (toUtcParam(v.occurred_to) ?? 'Z'))
  return (
    <>
      <PageHeader
        title="Payments"
        description="Business payments (one row per payment, however many times it was delivered). Newest first by default. Reference filters are exact matches; the time range is in UTC, from inclusive to exclusive."
        actions={q.data ? <Freshness q={q} refresh={q.refresh} /> : null}
      />
      <Card>
        <FilterBar label="Payment filters" active={f.active} onClear={f.clear} limit={f.limit} onLimit={f.setLimit}>
          <SelectFilter label="Reconciliation" value={v.reconciliation_state ?? ''} onChange={(x) => { f.set('reconciliation_state', x) }}
            options={RECONCILIATION_STATES.map((s) => ({ value: s, label: RECON_LABEL[s] }))} />
          <SelectFilter label="Payment status" value={v.status ?? ''} onChange={(x) => { f.set('status', x) }}
            options={PAYMENT_STATUSES.map((s) => ({ value: s, label: labelOf(s) }))} />
          <TextFilter label="Source (exact)" value={v.source ?? ''} onCommit={(x) => { f.set('source', x) }} placeholder="ledgersim" />
          <TextFilter label="Payment ref (exact)" value={v.payment_ref ?? ''} onCommit={(x) => { f.set('payment_ref', x) }} placeholder="PAY-1001" />
          <TextFilter label="Invoice source (exact)" value={v.invoice_source ?? ''} onCommit={(x) => { f.set('invoice_source', x) }} placeholder="billing" />
          <TextFilter label="Invoice ref (exact)" value={v.invoice_ref ?? ''} onCommit={(x) => { f.set('invoice_ref', x) }} placeholder="INV-1001" />
          <TextFilter label="Occurred from (UTC)" type="datetime-local" value={v.occurred_from ?? ''} onCommit={(x) => { f.set('occurred_from', x) }} />
          <TextFilter label="Occurred before (UTC)" type="datetime-local" value={v.occurred_to ?? ''} onCommit={(x) => { f.set('occurred_to', x) }} />
          <SelectFilter label="Order" value={v.order === 'asc' ? 'asc' : ''} onChange={(x) => { f.set('order', x) }} anyLabel="Newest first"
            options={[{ value: 'asc', label: 'Oldest first' }]} />
        </FilterBar>
        {badRange ? (
          <div className="p-4 pb-0"><Notice tone="warn" role="status" title="Empty time range">&ldquo;Occurred from&rdquo; is not before &ldquo;Occurred before&rdquo;, so nothing can match.</Notice></div>
        ) : null}
        <Async q={q} onFirstPage={paging.first}>
          {(page) =>
            page.items.length === 0 ? (
              <EmptyState title={f.active > 0 ? 'No payment matches these filters' : 'No payments recorded for this tenant'}>
                {f.active > 0 ? 'Reference filters are exact; check spelling and case.' : 'Payments appear here as events are submitted through the API.'}
              </EmptyState>
            ) : (
              <>
                <PaymentTable items={page.items} />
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

export function PaymentTable({ items }: { items: Payment[] }) {
  return (
    <div className="overflow-x-auto" tabIndex={0} role="region" aria-label="Payments table, scrollable">
      <table className="rtable cards text-[13px]">
        <caption className="sr-only">Payments</caption>
        <thead>
          <tr>
            <th scope="col">Payment</th>
            <th scope="col">Reconciliation</th>
            <th scope="col">Status</th>
            <th scope="col" className="right">Amount</th>
            <th scope="col" className="right">Applied</th>
            <th scope="col" className="right">Unapplied</th>
            <th scope="col">Names invoice</th>
            <th scope="col">Occurred (UTC)</th>
          </tr>
        </thead>
        <tbody>
          {items.map((p) => (
            <tr key={p.id}>
              <td data-label="Payment"><Link to={`/payments/${p.id}`}><Ref source={p.source} reference={p.payment_ref} /></Link></td>
              <td data-label="Reconciliation"><ReconciliationBadge value={p.reconciliation_state} /></td>
              <td data-label="Status"><PaymentStatusBadge value={p.status} /></td>
              <td data-label="Amount" className="right"><Money value={p.amount_minor} currency={p.currency} /></td>
              <td data-label="Applied" className="right"><Money value={p.applied_minor} currency={p.currency} /></td>
              <td data-label="Unapplied" className="right"><Money value={p.unapplied_minor} currency={p.currency} /></td>
              <td data-label="Names invoice"><Ref source={p.invoice_source} reference={p.invoice_ref} /></td>
              <td data-label="Occurred (UTC)" className="num text-ink-2">{formatTimestamp(p.occurred_at) ?? <Absent kind="unavailable" />}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}

export function PaymentDetail() {
  const { id = '' } = useParams()
  if (!isUuid(id)) return <BadId what="payment" back="/payments" />
  return <PaymentDetailInner id={id} />
}

type TabKey = 'all' | 'deliveries' | 'allocations' | 'review'
const TAB_KINDS: Record<TabKey, readonly string[] | null> = {
  all: null,
  deliveries: ['PAYMENT_DELIVERY', 'EVENT_ID_REUSE_REJECTED'],
  allocations: ['ALLOCATION'],
  review: ['REVIEW_ITEM_OPENED'],
}

function PaymentDetailInner({ id }: { id: string }) {
  const q = usePaymentDetail(id)
  const t = useTimeline('payments', id)
  const [tab, setTab] = useState<TabKey>('all')
  const [delivery, setDelivery] = useState<string | null>(null)
  const opener = useRef<HTMLElement | null>(null)
  const entries: TimelineEntry[] = t.data?.pages.flatMap((p) => p.entries) ?? []
  const kinds = TAB_KINDS[tab]
  const shown = kinds ? entries.filter((e) => kinds.includes(e.kind)) : entries
  const d = q.data
  const r = d?.records
  const tabLabel = (label: string, n: number | undefined) => `${label}${n === undefined ? '' : ` (${n})`}`

  return (
    <>
      <p className="mb-2 text-[12.5px]"><Link to="/payments">← Payments</Link></p>
      <PageHeader
        title={d ? `${d.payment.source}/${d.payment.payment_ref}` : 'Payment'}
        description={d ? <span className="flex flex-wrap gap-2"><ReconciliationBadge value={d.payment.reconciliation_state} /><PaymentStatusBadge value={d.payment.status} /></span> : undefined}
        actions={d ? <LinkButton to={`/ledger/payments/${d.payment.id}`}>Journals of this payment</LinkButton> : null}
      />
      <div className="space-y-5">
        {d?.payment.reconciliation_state === 'PENDING_EVALUATION' ? (
          q.pendingTooLong ? (
            <Notice tone="warn" role="status" title="Still waiting for reconciliation after two minutes">
              The payment is recorded but has not been evaluated yet. This page now refreshes at the normal rate. Check <Link to="/operations">System operations</Link> for the backlog, or use Try again below.
            </Notice>
          ) : (
            <Notice tone="info" role="status" title="Reconciliation is still in progress">
              The payment is recorded; matching it to an invoice happens asynchronously. This page refreshes every few seconds and will update by itself.
            </Notice>
          )
        ) : null}
        {d?.payment.reconciliation_state === 'AWAITING_INVOICE' ? (
          <Notice tone="neutral" role="status" title="Waiting for an invoice">
            The payment names an invoice that does not exist yet. It will be reconciled when that invoice is issued; this is not a failure.
          </Notice>
        ) : null}

        <Card title="Payment" aside={q.data ? <Freshness q={q} asOf={q.data.as_of} /> : null} id="payment">
          <Async q={q}>
            {({ payment: p, records }) => (
              <KeyValue
                items={[
                  { label: 'Amount', value: <Money value={p.amount_minor} currency={p.currency} strong /> },
                  { label: 'Applied', value: <Money value={p.applied_minor} currency={p.currency} strong /> },
                  { label: 'Unapplied', value: <Money value={p.unapplied_minor} currency={p.currency} strong /> },
                  { label: 'Names invoice', value: p.invoice_ref ? <Ref source={p.invoice_source} reference={p.invoice_ref} /> : <Absent kind="none" />,
                    hint: p.invoice_ref && !p.invoice_source ? 'No invoice source: never matched' : undefined },
                  { label: 'Occurred (UTC)', value: <span className="num">{formatTimestamp(p.occurred_at) ?? '—'}</span> },
                  { label: 'Version', value: <span className="num">{p.version}</span> },
                  { label: 'Deliveries', value: <span className="num">{records.deliveries}</span>, hint: 'Submissions that resolved to this payment' },
                  { label: 'Rejected event-id reuses', value: <span className="num">{records.event_id_reuses}</span> },
                  { label: 'Open review items', value: <span className="num">{records.open_review_items}</span>, hint: `${records.review_items} of any status` },
                  { label: 'Payment id', value: <span className="mono break-all">{p.id}</span> },
                ]}
              />
            )}
          </Async>
        </Card>

        <Card title="Transaction timeline" aside={<TimelineStatus t={t} />} id="payment-timeline">
          <Tabs.Root value={tab} onValueChange={(v) => { setTab(v as TabKey) }}>
            <Tabs.List aria-label="Timeline sections" className="flex gap-1 overflow-x-auto border-b border-line px-3 pt-2">
              {([['all', 'All'], ['deliveries', 'Deliveries'], ['allocations', 'Allocations'], ['review', 'Review items']] as const).map(([k, label]) => (
                <Tabs.Trigger key={k} value={k}
                  className="whitespace-nowrap rounded-t border-b-2 border-transparent px-3 py-2 text-[13px] text-ink-2 hover:text-ink data-[state=active]:border-accent data-[state=active]:font-semibold data-[state=active]:text-ink">
                  {tabLabel(label, r === undefined ? undefined : k === 'all' ? undefined : k === 'deliveries' ? r.deliveries + r.event_id_reuses : k === 'allocations' ? r.allocations : r.review_items)}
                </Tabs.Trigger>
              ))}
            </Tabs.List>
            <Tabs.Content value={tab} className="focus:outline-none">
              {t.isPending ? (
                <p role="status" className="p-4 text-[13px] text-ink-2">Loading timeline…</p>
              ) : t.isError && t.data === undefined ? (
                <ErrorPanel error={t.error} onRetry={() => void t.refetch()} />
              ) : shown.length === 0 ? (
                <EmptyState title={tab === 'all' ? 'No recorded history' : `No ${tab === 'review' ? 'review items' : tab} recorded${t.hasNextPage ? ' in the entries loaded so far' : ''}`}>
                  {t.hasNextPage ? 'Load more entries to look further back.' : 'Nothing of this kind exists for the payment.'}
                </EmptyState>
              ) : (
                <TimelineTable entries={shown} mode="payment" caption="Payment timeline" onOpenDelivery={(id, el) => { opener.current = el; setDelivery(id) }} />
              )}
              <div className="border-t border-line px-4 py-2.5 text-[12px] text-ink-3">
                {t.hasNextPage ? (
                  <span className="flex items-center justify-between gap-3">
                    <span>{entries.length} entries loaded; more exist.</span>
                    <Button onClick={() => void t.fetchNextPage()} disabled={t.isFetchingNextPage}>{t.isFetchingNextPage ? 'Loading…' : 'Load more entries'}</Button>
                  </span>
                ) : (
                  <span>End of timeline · {entries.length} entries</span>
                )}
              </div>
            </Tabs.Content>
          </Tabs.Root>
        </Card>
      </div>
      <DeliveryDialog ingestId={delivery} returnFocusTo={opener} onClose={() => { setDelivery(null) }} />
    </>
  )
}
