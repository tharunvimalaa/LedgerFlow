import { Link } from 'react-router-dom'
import { useProcessing, useSummary } from '../api/queries'
import type { DashboardSummary, ProcessingStatus } from '../api/types'
import { RECONCILIATION_STATES } from '../api/types'
import { Async, Freshness } from '../components/Async'
import { Notice, Card, EmptyState, Money, PageHeader, Stat, Absent } from '../components/ui'
import { RECON_LABEL, RECON_TONE, INVOICE_LABEL, INVOICE_TONE, REASON_INFO } from '../components/badges'
import { ShareBar, StackedCounts, type Segment } from '../components/Bars'
import { compareMinor, permille } from '../lib/money'
import { durationBetween } from '../lib/time'
import { INVOICE_STATUSES, EXCEPTION_REASONS } from '../api/types'
import { useTenant } from '../state/tenant'

function currencies(s: DashboardSummary): string[] {
  return [...new Set([...Object.keys(s.invoices.totals), ...Object.keys(s.payments.totals), ...Object.keys(s.allocations.totals)])].sort()
}

function CurrencyPanel({ s, currency }: { s: DashboardSummary; currency: string }) {
  const inv = s.invoices.totals[currency]
  const pay = s.payments.totals[currency]
  const alloc = s.allocations.totals[currency]
  const disagree = inv && alloc ? compareMinor(inv.allocated_minor, alloc.amount_minor) !== 0 : false
  return (
    <Card title={`${currency} totals`} aside="Never added across currencies" id={`cur-${currency}`}>
      <div className="grid grid-cols-1 gap-3 p-4 sm:grid-cols-2 xl:grid-cols-3">
        <Stat
          label="Invoiced"
          currency={currency}
          value={inv ? <Money value={inv.amount_minor} currency={currency} strong /> : <Absent kind="none" />}
          raw={inv?.amount_minor ?? null}
          sub={inv ? `${inv.count} invoice${inv.count === 1 ? '' : 's'}` : `No ${currency} invoices recorded`}
        />
        <Stat
          label="Reconciled (allocated to invoices)"
          currency={currency}
          value={inv ? <Money value={inv.allocated_minor} currency={currency} strong /> : <Absent kind="none" />}
          raw={inv?.allocated_minor ?? null}
          sub={alloc ? `${alloc.count} allocation${alloc.count === 1 ? '' : 's'}` : 'No allocations yet'}
        />
        <Stat
          label="Outstanding receivables"
          currency={currency}
          value={inv ? <Money value={inv.outstanding_minor} currency={currency} strong /> : <Absent kind="none" />}
          raw={inv?.outstanding_minor ?? null}
          sub="Invoiced minus allocated"
        />
        <Stat
          label="Payments received"
          currency={currency}
          value={pay ? <Money value={pay.received_minor} currency={currency} strong /> : <Absent kind="none" />}
          raw={pay?.received_minor ?? null}
          sub={pay ? `${pay.count} payment${pay.count === 1 ? '' : 's'}` : `No ${currency} payments recorded`}
        />
        <Stat
          label="Applied to invoices"
          currency={currency}
          value={pay ? <Money value={pay.applied_minor} currency={currency} strong /> : <Absent kind="none" />}
          raw={pay?.applied_minor ?? null}
        />
        <Stat
          label="Unapplied receipts"
          currency={currency}
          value={pay ? <Money value={pay.unapplied_minor} currency={currency} strong /> : <Absent kind="none" />}
          raw={pay?.unapplied_minor ?? null}
          sub="Received but not yet matched to an invoice"
        />
      </div>
      <div className="grid grid-cols-1 gap-5 border-t border-line p-4 md:grid-cols-2">
        <div>
          <p className="mb-1.5 flex justify-between text-[12.5px] text-ink-2">
            <span>Invoices funded</span>
            <span className="num">{inv ? `${((permille(inv.allocated_minor, inv.amount_minor) ?? 0) / 10).toFixed(1)}%` : '—'}</span>
          </p>
          <ShareBar label="Invoices funded" tone="ok" permille={inv ? permille(inv.allocated_minor, inv.amount_minor) : null} />
        </div>
        <div>
          <p className="mb-1.5 flex justify-between text-[12.5px] text-ink-2">
            <span>Receipts applied</span>
            <span className="num">{pay ? `${((permille(pay.applied_minor, pay.received_minor) ?? 0) / 10).toFixed(1)}%` : '—'}</span>
          </p>
          <ShareBar label="Receipts applied" tone="info" permille={pay ? permille(pay.applied_minor, pay.received_minor) : null} />
        </div>
      </div>
      {disagree ? (
        <div className="px-4 pb-4">
          <Notice tone="danger" role="alert" title="Allocation totals disagree">
            Invoices report <Money value={inv?.allocated_minor} currency={currency} /> allocated, but allocations sum to{' '}
            <Money value={alloc?.amount_minor} currency={currency} />. Both come from one snapshot, so this should not happen.
          </Notice>
        </div>
      ) : null}
    </Card>
  )
}

function InFlight({ p }: { p: ProcessingStatus }) {
  const b = p.reconciliation_backlog
  if (b.availability !== 'AVAILABLE' || b.total === 0) return null
  const age = durationBetween(b.oldest_since, p.as_of)
  return (
    <Notice tone="info" role="status" title={`${b.total} payment${b.total === 1 ? '' : 's'} still waiting for a reconciliation attempt`}>
      Totals below reflect only what has been reconciled so far{age ? `; the oldest has waited ${age}` : ''}. They update on their own.{' '}
      <Link to="/operations">System operations</Link> shows the backlog.
    </Notice>
  )
}

function Dashboard({ s }: { s: DashboardSummary }) {
  const reconSegments: Segment[] = [
    ...RECONCILIATION_STATES.map((k) => ({ key: k, label: RECON_LABEL[k], value: s.payments.by_reconciliation_state[k] ?? 0, tone: RECON_TONE[k] })),
    ...Object.keys(s.payments.by_reconciliation_state)
      .filter((k) => !(RECONCILIATION_STATES as readonly string[]).includes(k))
      .map((k) => ({ key: k, label: k, value: s.payments.by_reconciliation_state[k] ?? 0, tone: 'neutral' as const })),
  ]
  const invSegments: Segment[] = INVOICE_STATUSES.map((k) => ({
    key: k,
    label: INVOICE_LABEL[k],
    value: s.invoices.by_status[k] ?? 0,
    tone: INVOICE_TONE[k],
  }))
  const currencyList = currencies(s)
  return (
    <div className="space-y-5">
      {s.invoices.count === 0 && s.payments.count === 0 ? (
        <Card>
          <EmptyState title="Nothing recorded for this tenant yet">
            No invoices or payments exist for this tenant. This is a real zero, not a failed load. Records appear here as they are submitted through the API.
          </EmptyState>
        </Card>
      ) : (
        currencyList.map((c) => <CurrencyPanel key={c} s={s} currency={c} />)
      )}

      <div className="grid grid-cols-1 gap-5 lg:grid-cols-2">
        <Card title="Payment reconciliation states" aside={`${s.payments.count} payments`} id="recon-states">
          <div className="p-4">
            <StackedCounts segments={reconSegments} label="Payments by reconciliation state" empty="No payments recorded." />
          </div>
        </Card>
        <Card title="Invoice status" aside={`${s.invoices.count} invoices`} id="invoice-status">
          <div className="p-4">
            <StackedCounts segments={invSegments} label="Invoices by status" empty="No invoices recorded." />
          </div>
        </Card>
      </div>

      <div className="grid grid-cols-1 gap-5 lg:grid-cols-2">
        <Card title="Open exceptions" aside={<Link to="/exceptions?status=OPEN">Review queue</Link>} id="open-exceptions">
          <div className="p-4">
            <p className="text-[26px] font-semibold leading-none num" data-testid="open-exceptions">{s.review_items.open}</p>
            <p className="mt-1 text-[12.5px] text-ink-2">{s.review_items.open === 0 ? 'Nothing is waiting for review.' : 'Waiting for a person to look at them.'}</p>
            <ul className="mt-3 divide-y divide-line text-[13px]">
              {EXCEPTION_REASONS.map((r) => {
                const n = s.review_items.open_by_reason[r] ?? 0
                return (
                  <li key={r} className="flex items-baseline justify-between gap-3 py-1.5">
                    {n > 0 ? <Link to={`/exceptions?status=OPEN&reason=${r}`}>{REASON_INFO[r].label}</Link> : <span className="text-ink-2">{REASON_INFO[r].label}</span>}
                    <span className="num font-medium">{n}</span>
                  </li>
                )
              })}
            </ul>
          </div>
        </Card>
        <Card title="Recorded activity" aside="Counts from the same snapshot" id="activity">
          <dl className="grid grid-cols-2 gap-x-6 gap-y-3 p-4 text-[13px]">
            <div><dt className="text-ink-3">Payment deliveries stored</dt><dd className="num text-[18px] font-semibold">{s.payment_events.stored}</dd></div>
            <div><dt className="text-ink-3">Allocations</dt><dd className="num text-[18px] font-semibold">{s.allocations.count}</dd></div>
            <div><dt className="text-ink-3">Event-id reuses rejected</dt><dd className="num text-[18px] font-semibold">{s.payment_events.rejected_event_id_reuses}</dd></div>
            <div>
              <dt className="text-ink-3">Deliveries by outcome</dt>
              <dd className="mt-0.5 space-y-0.5">
                {Object.keys(s.payment_events.by_status).length === 0 ? <Absent kind="none" /> : Object.entries(s.payment_events.by_status).map(([k, v]) => (
                  <span key={k} className="flex justify-between gap-3"><span className="text-ink-2">{k.toLowerCase().replaceAll('_', ' ')}</span><span className="num">{v}</span></span>
                ))}
              </dd>
            </div>
          </dl>
        </Card>
      </div>
    </div>
  )
}

export function Overview() {
  const { tenant } = useTenant()
  const summary = useSummary()
  const processing = useProcessing()
  return (
    <>
      <PageHeader
        title="Overview"
        description={
          <>
            Derived totals for tenant <span className="mono">{tenant}</span>, read from one consistent snapshot. Amounts are exact: every digit is the server&rsquo;s.
          </>
        }
        actions={<Freshness q={summary} asOf={summary.data?.as_of ?? null} />}
      />
      <div className="mb-5">
        {processing.data ? <InFlight p={processing.data} /> : null}
        {processing.isError && processing.data === undefined ? (
          <Notice tone="neutral" role="status" title="Processing status unavailable">
            Whether reconciliation work is still in flight could not be read just now, so these totals may not include work that is pending.
          </Notice>
        ) : null}
      </div>
      <Async q={summary} skeletonRows={8}>
        {(s) => <Dashboard s={s} />}
      </Async>
    </>
  )
}
