import type { ReactNode } from 'react'
import { Link } from 'react-router-dom'
import { useProcessing } from '../api/queries'
import type { Availability, ProcessingStatus } from '../api/types'
import { Async, Freshness } from '../components/Async'
import { Absent, Badge, Card, Notice, PageHeader, type Tone } from '../components/ui'
import { durationBetween, formatTimestamp } from '../lib/time'
import { useTenant } from '../state/tenant'

function Metric({ label, value, availability, reason, hint }: { label: string; value: ReactNode; availability: Availability; reason: string | null; hint?: string }) {
  return (
    <div className="min-w-0">
      <dt className="text-[12px] text-ink-3">{label}</dt>
      <dd className="mt-0.5 text-[18px] font-semibold leading-tight">
        {availability === 'NOT_APPLICABLE' ? <Absent kind="not-applicable" reason={reason} /> : availability === 'UNAVAILABLE' ? <Absent kind="unavailable" reason={reason} /> : value}
      </dd>
      {hint ? <dd className="mt-0.5 text-[11.5px] text-ink-3">{hint}</dd> : null}
    </div>
  )
}

const count = (n: number | null): ReactNode => (n === null ? <Absent kind="none" /> : <span className="num">{n}</span>)
const when = (t: string | null, none = 'None yet'): ReactNode => (t === null ? <span className="text-[13px] font-normal italic text-ink-3">{none}</span> : <span className="num text-[13px] font-normal">{formatTimestamp(t) ?? '—'}</span>)

function AvailabilityNote({ availability, reason }: { availability: Availability; reason: string | null }) {
  if (availability === 'AVAILABLE') return null
  return (
    <div className="border-b border-line px-4 py-2.5">
      <Notice tone={availability === 'UNAVAILABLE' ? 'warn' : 'neutral'} title={availability === 'NOT_APPLICABLE' ? 'Not applicable in this configuration' : 'Cannot be known by this API'}>
        {reason}
      </Notice>
    </div>
  )
}

const RECOVERY: { key: string; label: string; tone: Tone; meaning: string; unresolved: boolean }[] = [
  { key: 'NOT_ENROLLED', label: 'Not enrolled', tone: 'danger', meaning: 'Parked and not yet picked up by the recovery process', unresolved: true },
  { key: 'SCHEDULED', label: 'Scheduled', tone: 'warn', meaning: 'Recovery is scheduled', unresolved: true },
  { key: 'LEASED', label: 'In progress', tone: 'info', meaning: 'A recovery worker holds it now', unresolved: true },
  { key: 'MANUAL_REVIEW', label: 'Manual review', tone: 'danger', meaning: 'Automatic recovery gave up; a person must look', unresolved: true },
  { key: 'RECOVERED', label: 'Recovered', tone: 'ok', meaning: 'Resolved; not an active failure', unresolved: false },
]

function RecoveryBanner({ p }: { p: ProcessingStatus }) {
  const b = p.parked_notifications
  if (b.availability === 'NOT_APPLICABLE') {
    return <Notice tone="neutral" role="status" title="Recovery: not applicable">{b.reason}</Notice>
  }
  if (b.availability === 'UNAVAILABLE') {
    return <Notice tone="warn" role="status" title="Recovery state cannot be determined">{b.reason}</Notice>
  }
  const unresolved = b.unresolved ?? 0
  if (unresolved > 0) {
    return (
      <Notice tone="danger" role="alert" title={`${unresolved} parked notification${unresolved === 1 ? '' : 's'} not yet recovered`}>
        These need attention now: they are parked and recovery has not completed. History ({b.parked_ever ?? 0} ever parked, {b.recovered ?? 0} recovered) is shown below and is not what raises this alert.
      </Notice>
    )
  }
  return (
    <Notice tone="ok" role="status" title="No unresolved recovery work">
      Nothing is parked and waiting. {(b.parked_ever ?? 0) > 0 ? `History: ${b.parked_ever} notification${b.parked_ever === 1 ? ' was' : 's were'} parked at some point and ${b.recovered === b.parked_ever ? 'all have since recovered' : 'the rest are resolved'}. That is history, not an alert.` : 'No notification has ever been parked for this tenant.'}
    </Notice>
  )
}

function Body({ p }: { p: ProcessingStatus }) {
  const cfg = p.configuration
  const bl = p.reconciliation_backlog
  const ob = p.outbox
  const np = p.notification_processing
  const pk = p.parked_notifications
  const age = durationBetween(bl.oldest_since, p.as_of)
  const obAge = durationBetween(ob.oldest_pending_since, p.as_of)
  return (
    <div className="space-y-5">
      <RecoveryBanner p={p} />
      {bl.availability === 'AVAILABLE' && bl.total > 0 ? (
        <Notice tone="info" role="status" title={`${bl.total} payment${bl.total === 1 ? '' : 's'} waiting for a reconciliation attempt`}>
          This is work in flight, not a failure{age ? `; the oldest has waited ${age}` : ''}. In {cfg.reconciliation_performed_by === 'REQUEST' ? 'synchronous mode requests reconcile before answering, so a backlog here means an attempt failed and awaits a retry' : 'asynchronous mode workers and the sweeper drain it'}.
        </Notice>
      ) : null}

      <div className="grid grid-cols-1 gap-5 lg:grid-cols-2">
        <Card title="Processing configuration" aside="Of the API instance that answered" id="cfg">
          <dl className="grid grid-cols-1 gap-4 p-4 sm:grid-cols-2">
            <Metric label="Processing mode" availability="AVAILABLE" reason={null} value={<span className="text-[15px]">{cfg.processing_mode === 'ASYNCHRONOUS' ? 'Asynchronous' : 'Synchronous'}</span>}
              hint={cfg.processing_mode === 'SYNCHRONOUS' ? 'Each request reconciles before it answers' : 'Requests record and announce; workers reconcile'} />
            <Metric label="Reconciliation performed by" availability="AVAILABLE" reason={null} value={<span className="text-[15px]">{cfg.reconciliation_performed_by === 'REQUEST' ? 'The request itself' : 'Workers and sweeper'}</span>} />
            <Metric label="Notifications" availability="AVAILABLE" reason={null} value={<span className="text-[15px]">{cfg.notification_mode === 'OUTBOX' ? 'Outbox (Kafka)' : 'None'}</span>} />
            <Metric label="Consumer group" availability="AVAILABLE" reason={null} value={<span className="mono text-[13px] font-normal break-all">{cfg.consumer_group}</span>} />
          </dl>
        </Card>

        <Card title="Reconciliation backlog" aside="Payments needing an attempt" id="backlog">
          <AvailabilityNote availability={bl.availability} reason={bl.reason} />
          {bl.availability === 'AVAILABLE' ? (
            <dl className="grid grid-cols-2 gap-4 p-4 sm:grid-cols-3">
            <Metric label="Backlog total" availability={bl.availability} reason={bl.reason} value={<span className="num" data-testid="backlog-total">{bl.total}</span>} />
            <Metric label="Pending evaluation" availability={bl.availability} reason={bl.reason} value={count(bl.pending_evaluation)} />
            <Metric label="Awaiting resolvable invoice" availability={bl.availability} reason={bl.reason} value={count(bl.awaiting_resolvable_invoice)} hint="Its invoice now exists" />
            <Metric label="Oldest waiting since" availability={bl.availability} reason={bl.reason} value={when(bl.oldest_since, 'Nothing waiting')} hint={age ? `waiting ${age}` : undefined} />
            <Metric label="Waiting for an invoice" availability={bl.availability} reason={bl.reason} value={count(bl.waiting_for_invoice)} hint="Business state, not backlog: the invoice does not exist yet" />
          </dl>
          ) : null}
        </Card>

        <Card title="Outbox" aside="Notifications written for Kafka" id="outbox">
          <AvailabilityNote availability={ob.availability} reason={ob.reason} />
          {ob.availability === 'AVAILABLE' ? (
            <dl className="grid grid-cols-2 gap-4 p-4 sm:grid-cols-3">
            <Metric label="Pending" availability={ob.availability} reason={ob.reason} value={count(ob.pending)} hint="Written, not yet published" />
            <Metric label="Leased now" availability={ob.availability} reason={ob.reason} value={count(ob.leased)} hint="A publisher holds it" />
            <Metric label="Retrying" availability={ob.availability} reason={ob.reason} value={count(ob.retrying)} hint="A previous attempt failed" />
            <Metric label="Published" availability={ob.availability} reason={ob.reason} value={count(ob.published)} />
            <Metric label="Oldest pending since" availability={ob.availability} reason={ob.reason} value={when(ob.oldest_pending_since, 'Nothing pending')} hint={obAge ? `pending ${obAge}` : undefined} />
            <Metric label="Last published" availability={ob.availability} reason={ob.reason} value={when(ob.last_published_at)} />
          </dl>
          ) : null}
        </Card>

        <Card title="Processed notifications" aside="Consumer processed markers" id="processed">
          <AvailabilityNote availability={np.availability} reason={np.reason} />
          {np.availability === 'AVAILABLE' ? (
            <dl className="grid grid-cols-2 gap-4 p-4 sm:grid-cols-3">
            <Metric label="Processed" availability={np.availability} reason={np.reason} value={count(np.processed?.total ?? null)} />
            <Metric label="Invoice created" availability={np.availability} reason={np.reason} value={count(np.processed?.invoice_created ?? null)} />
            <Metric label="Payment received" availability={np.availability} reason={np.reason} value={count(np.processed?.payment_received ?? null)} />
            <Metric label="Published, not processed" availability={np.availability} reason={np.reason} value={count(np.published_not_processed)} hint="PostgreSQL-side measure; includes parked. Not Kafka lag" />
            <Metric label="Last processed" availability={np.availability} reason={np.reason} value={when(np.last_processed_at)} />
          </dl>
          ) : null}
        </Card>
      </div>

      <Card title="Recovery of parked notifications" aside="Alert on unresolved, never on history" id="recovery">
        <AvailabilityNote availability={pk.availability} reason={pk.reason} />
        {pk.availability === 'AVAILABLE' && pk.by_recovery ? (
          <>
            <dl className="grid grid-cols-1 gap-4 border-b border-line p-4 sm:grid-cols-3">
              <Metric label="Unresolved (needs attention)" availability={pk.availability} reason={pk.reason} value={<span className={`num ${(pk.unresolved ?? 0) > 0 ? 'text-danger' : ''}`} data-testid="unresolved">{pk.unresolved}</span>} hint="Parked and not recovered" />
              <Metric label="Recovered (resolved)" availability={pk.availability} reason={pk.reason} value={count(pk.recovered)} />
              <Metric label="Parked ever (history)" availability={pk.availability} reason={pk.reason} value={count(pk.parked_ever)} hint="Includes recovered. Not an alert figure" />
            </dl>
            <div className="overflow-x-auto" tabIndex={0} role="region" aria-label="Recovery table, scrollable">
              <table className="rtable text-[13px]">
                <caption className="sr-only">Parked notifications by recovery state</caption>
                <thead><tr><th scope="col">Recovery state</th><th scope="col">Counts as</th><th scope="col">Meaning</th><th scope="col" className="right">Notifications</th></tr></thead>
                <tbody>
                  {RECOVERY.map((r) => {
                    const n = pk.by_recovery?.[r.key]
                    return (
                      <tr key={r.key}>
                        <td><Badge tone={n ? r.tone : 'neutral'}>{r.label}</Badge></td>
                        <td className="text-ink-2">{r.unresolved ? 'Unresolved' : 'Resolved'}</td>
                        <td className="text-ink-2">{r.meaning}</td>
                        <td className="right num font-medium">{n === undefined ? <Absent kind="unavailable" reason="This state was not reported" /> : n}</td>
                      </tr>
                    )
                  })}
                </tbody>
              </table>
            </div>
          </>
        ) : null}
      </Card>

      <Card title="What this console does not know" aside="Never estimated" id="not-provided">
        <ul className="divide-y divide-line">
          {Object.entries(p.not_provided).map(([k, v]) => (
            <li key={k} className="flex flex-wrap items-baseline justify-between gap-x-6 gap-y-1 px-4 py-2.5 text-[13px]">
              <span className="font-medium">{k.replaceAll('_', ' ').replace(/^./, (c) => c.toUpperCase())}</span>
              <span className="flex flex-wrap items-center gap-2 text-ink-2">
                <Badge tone={v.availability === 'UNAVAILABLE' ? 'warn' : 'neutral'}>{v.availability === 'NOT_APPLICABLE' ? 'Not applicable' : v.availability === 'UNAVAILABLE' ? 'Unavailable' : 'Available'}</Badge>
                <span className="max-w-xl">{v.reason}</span>
              </span>
            </li>
          ))}
        </ul>
      </Card>
    </div>
  )
}

export function Operations() {
  const { tenant } = useTenant()
  const q = useProcessing()
  return (
    <>
      <PageHeader
        title="System operations"
        description={<>Processing state for tenant <span className="mono">{tenant}</span>: whether work is in flight and whether anything needs recovery. This is infrastructure state; it says nothing about the money (see <Link to="/">Overview</Link>). Read from PostgreSQL only: no worker health, Kafka lag, throughput or history exists to show.</>}
        actions={q.data ? <Freshness q={q} asOf={q.data.as_of} /> : null}
      />
      <Async q={q} skeletonRows={8}>{(p) => <Body p={p} />}</Async>
    </>
  )
}
