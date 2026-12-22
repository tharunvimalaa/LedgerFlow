import { useId, useState } from 'react'
import { Link, useNavigate, useParams, useSearchParams } from 'react-router-dom'
import { useInvoices, useJournal, usePayments, useTimeline } from '../api/queries'
import type { Journal } from '../api/types'
import { Async, ErrorPanel, Freshness } from '../components/Async'
import { KindBadge } from '../components/badges'
import { journalHref, TimelineStatus } from '../components/TimelineTable'
import { Absent, Badge, Button, Card, EmptyState, Field, INPUT, KeyValue, LinkButton, Money, Mono, Notice, PageHeader, Ref, ShortId } from '../components/ui'
import { isUuid, safeInternalPath } from '../lib/ids'
import { compareMinor, parseMinor } from '../lib/money'
import { formatTimestamp } from '../lib/time'
import { BadId } from './Invoices'

const JOURNAL_KIND: Record<string, string> = {
  INVOICE_ISSUED: 'Invoice issued',
  PAYMENT_RECEIVED: 'Payment received',
  ALLOCATION: 'Allocation',
  COMPENSATION: 'Compensation',
}

export function LedgerHome() {
  const navigate = useNavigate()
  const id = useId()
  const [draft, setDraft] = useState('')
  const [error, setError] = useState<string | null>(null)
  const invoices = useInvoices({ limit: 10 }, undefined)
  const payments = usePayments({ limit: 10, order: 'desc' }, undefined)
  return (
    <>
      <PageHeader
        title="Ledger explorer"
        description="Every financial effect is a balanced, immutable journal. Journals are reached through the invoice or payment records that caused them: pick a record, then a journal."
      />
      <div className="space-y-5">
        <Card title="Open a journal by id" id="open-journal">
          <form
            className="flex flex-wrap items-end gap-3 p-4"
            onSubmit={(e) => {
              e.preventDefault()
              const v = draft.trim().toLowerCase()
              if (!isUuid(v)) { setError('A journal id is a UUID, like 019b4a52-3c1f-7b35-8a46-7d8e9fa0b013.'); return }
              setError(null)
              void navigate(`/ledger/journals/${v}`)
            }}
          >
            <Field label="Journal id" htmlFor={id} className="w-[26rem] max-w-full">
              <input id={id} value={draft} onChange={(e) => { setDraft(e.target.value) }} className={`${INPUT} mono`} spellCheck={false} autoComplete="off"
                aria-invalid={error !== null} aria-describedby={error ? `${id}-e` : undefined} />
            </Field>
            <Button type="submit" variant="primary">Open journal</Button>
            {error ? <p id={`${id}-e`} role="alert" className="basis-full text-[12px] text-danger">{error}</p> : null}
          </form>
        </Card>

        <div className="grid grid-cols-1 gap-5 xl:grid-cols-2">
          <Card title="Newest payments" aside={<Link to="/payments">All payments</Link>} id="ledger-payments">
            <Async q={payments} skeletonRows={4}>
              {(p) => p.items.length === 0 ? <EmptyState title="No payments recorded" /> : (
                <ul className="divide-y divide-line">
                  {p.items.map((x) => (
                    <li key={x.id} className="flex flex-wrap items-center justify-between gap-2 px-4 py-2 text-[13px]">
                      <span className="min-w-0"><Ref source={x.source} reference={x.payment_ref} /> <span className="ml-2"><Money value={x.amount_minor} currency={x.currency} /></span></span>
                      <LinkButton to={`/ledger/payments/${x.id}`}>Journals</LinkButton>
                    </li>
                  ))}
                </ul>
              )}
            </Async>
          </Card>
          <Card title="Oldest invoices" aside={<Link to="/invoices">All invoices</Link>} id="ledger-invoices">
            <Async q={invoices} skeletonRows={4}>
              {(p) => p.items.length === 0 ? <EmptyState title="No invoices recorded" /> : (
                <ul className="divide-y divide-line">
                  {p.items.map((x) => (
                    <li key={x.id} className="flex flex-wrap items-center justify-between gap-2 px-4 py-2 text-[13px]">
                      <span className="min-w-0"><Ref source={x.source} reference={x.external_ref} /> <span className="ml-2"><Money value={x.amount_minor} currency={x.currency} /></span></span>
                      <LinkButton to={`/ledger/invoices/${x.id}`}>Journals</LinkButton>
                    </li>
                  ))}
                </ul>
              )}
            </Async>
          </Card>
        </div>
        <p className="text-[12.5px] text-ink-3">To find a specific record, use the exact source and reference filters on <Link to="/invoices">Invoices</Link> or <Link to="/payments">Payments</Link>.</p>
      </div>
    </>
  )
}

/** The journals that belong to one invoice or payment, from its recorded timeline. */
export function RecordJournals({ kind }: { kind: 'invoices' | 'payments' }) {
  const { id = '' } = useParams()
  if (!isUuid(id)) return <BadId what={kind === 'invoices' ? 'invoice' : 'payment'} back="/ledger" />
  return <RecordJournalsInner kind={kind} id={id} />
}

function RecordJournalsInner({ kind, id }: { kind: 'invoices' | 'payments'; id: string }) {
  const t = useTimeline(kind, id)
  const entries = (t.data?.pages.flatMap((p) => p.entries) ?? []).filter((e) => e.journal_id !== null)
  const here = `/ledger/${kind}/${id}`
  const head = kind === 'invoices' ? (t.data?.pages[0] as { invoice?: { source: string; external_ref: string } } | undefined)?.invoice : undefined
  const headP = kind === 'payments' ? (t.data?.pages[0] as { payment?: { source: string; payment_ref: string } } | undefined)?.payment : undefined
  const label = head ? `${head.source}/${head.external_ref}` : headP ? `${headP.source}/${headP.payment_ref}` : null
  return (
    <>
      <p className="mb-2 text-[12.5px]"><Link to="/ledger">← Ledger explorer</Link></p>
      <PageHeader
        title={`Journals of ${kind === 'invoices' ? 'invoice' : 'payment'}${label ? ` ${label}` : ''}`}
        description="Journal-bearing entries from the record's timeline, in the order they were recorded."
        actions={<LinkButton to={`/${kind}/${id}`}>Open the {kind === 'invoices' ? 'invoice' : 'payment'}</LinkButton>}
      />
      <Card aside={<TimelineStatus t={t} />}>
        {t.isPending ? <p role="status" className="p-4 text-[13px] text-ink-2">Loading…</p> : t.isError && t.data === undefined ? (
          <ErrorPanel error={t.error} onRetry={() => void t.refetch()} />
        ) : entries.length === 0 ? (
          <EmptyState title="No journals found in the entries loaded">
            {t.hasNextPage ? 'More timeline entries exist; load them to look further.' : 'This record has no journal-bearing entries (for example, a delivery that had no financial effect).'}
          </EmptyState>
        ) : (
          <div className="overflow-x-auto" tabIndex={0} role="region" aria-label="Journals table, scrollable">
            <table className="rtable cards text-[13px]">
              <caption className="sr-only">Journals</caption>
              <thead><tr><th scope="col">Recorded (UTC)</th><th scope="col">Cause</th><th scope="col" className="right">Amount</th><th scope="col">Journal</th></tr></thead>
              <tbody>
                {entries.map((e) => (
                  <tr key={`${e.kind}-${e.entry_id}`}>
                    <td data-label="Recorded (UTC)" className="num text-ink-2">{formatTimestamp(e.recorded_at, true) ?? '—'}</td>
                    <td data-label="Cause"><KindBadge value={e.kind} /></td>
                    <td data-label="Amount" className="right">{e.amount_minor === null ? <Absent kind="none" /> : <Money value={e.amount_minor} currency={e.currency ?? 'USD'} />}</td>
                    <td data-label="Journal">{e.journal_id ? <Link to={journalHref(e.journal_id, here)}><Mono>{e.journal_id}</Mono></Link> : null}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
        {t.hasNextPage ? (
          <div className="border-t border-line p-3 text-center">
            <Button onClick={() => void t.fetchNextPage()} disabled={t.isFetchingNextPage}>{t.isFetchingNextPage ? 'Loading…' : 'Load more entries'}</Button>
          </div>
        ) : null}
      </Card>
    </>
  )
}

export function JournalPage() {
  const { id = '' } = useParams()
  const [search] = useSearchParams()
  if (!isUuid(id)) return <BadId what="journal" back="/ledger" />
  return <JournalInner id={id} from={safeInternalPath(search.get('from'))} />
}

interface Balance {
  debit: bigint
  credit: bigint
  lineCountOk: boolean | null
  totalOk: boolean | null
  invalidLines: number
}

/** The checks a reader would do by hand, on the lines as received (BigInt, exact). */
export function checkJournal(j: Pick<Journal, 'lines' | 'line_count' | 'total_minor'>): Balance {
  let debit = 0n
  let credit = 0n
  let invalidLines = 0
  for (const l of j.lines) {
    const n = parseMinor(l.amount_minor)
    if (n === null) { invalidLines++; continue }
    if (l.side === 'DEBIT') debit += n
    else credit += n
  }
  return {
    debit,
    credit,
    invalidLines,
    lineCountOk: j.line_count === null ? null : j.line_count === j.lines.length,
    totalOk: j.total_minor === null ? null : compareMinor(j.total_minor, debit.toString()) === 0,
  }
}

function Check({ ok, label, detail }: { ok: boolean | null; label: string; detail?: string }) {
  return (
    <li className="flex items-start gap-2">
      {ok === null ? <Badge tone="neutral">Not checked</Badge> : ok ? <Badge tone="ok">Pass</Badge> : <Badge tone="danger">Fail</Badge>}
      <span>{label}{detail ? <span className="text-ink-3"> · {detail}</span> : null}</span>
    </li>
  )
}

function JournalInner({ id, from }: { id: string; from: string | null }) {
  const q = useJournal(id)
  return (
    <>
      <p className="mb-2 text-[12.5px]">{from ? <Link to={from}>← Back to the record</Link> : <Link to="/ledger">← Ledger explorer</Link>}</p>
      <PageHeader title="Journal" description={<span className="mono break-all">{id}</span>} actions={q.data ? <Freshness q={q} asOf={q.data.as_of} refresh={q.refresh} /> : null} />
      <Async q={q}>
        {(j) => {
          const b = checkJournal(j)
          const balanced = b.debit === b.credit && b.invalidLines === 0
          const sealed = j.sealed_at !== null
          return (
            <div className="space-y-5">
              {!balanced ? (
                <Notice tone="danger" role="alert" title="This journal does not balance in the data received">
                  Debits and credits differ{b.invalidLines > 0 ? ` or a line has an invalid amount (${b.invalidLines})` : ''}. Posted journals are required to balance, so treat this as an integrity problem.
                </Notice>
              ) : null}
              <Card title="Journal" id="journal">
                <KeyValue
                  items={[
                    { label: 'Kind', value: <Badge tone={j.kind === 'COMPENSATION' ? 'warn' : 'neutral'}>{JOURNAL_KIND[j.kind] ?? j.kind}</Badge> },
                    { label: 'Currency', value: j.currency },
                    { label: 'Created (UTC)', value: <span className="num">{formatTimestamp(j.created_at, true) ?? '—'}</span> },
                    { label: 'Seal', value: sealed ? <Badge tone="ok">Sealed</Badge> : <Badge tone="warn">Not sealed</Badge>,
                      hint: sealed ? formatTimestamp(j.sealed_at, true) ?? undefined : 'Line count and total are recorded at sealing' },
                    { label: 'Sealed line count', value: j.line_count === null ? <Absent kind="not-applicable" reason="Recorded when the journal is sealed" /> : <span className="num">{j.line_count}</span> },
                    { label: 'Sealed total', value: j.total_minor === null ? <Absent kind="not-applicable" reason="Recorded when the journal is sealed" /> : <Money value={j.total_minor} currency={j.currency} strong /> },
                    { label: 'Operation key', value: <Mono>{j.operation_key}</Mono>, hint: 'The business operation this journal is the one effect of' },
                    { label: 'Reverses', value: j.reverses_journal_id ? <Link to={`/ledger/journals/${j.reverses_journal_id}`}><ShortId id={j.reverses_journal_id} /></Link> : <Absent kind="none" /> },
                    { label: 'Compensated by', value: j.compensated_by_journal_id ? <Link to={`/ledger/journals/${j.compensated_by_journal_id}`}><ShortId id={j.compensated_by_journal_id} /></Link> : <Absent kind="none" />,
                      hint: 'Posted journals never change; a correction is a separate compensating journal' },
                  ]}
                />
              </Card>

              <Card title="Lines" aside={`${j.lines.length} line${j.lines.length === 1 ? '' : 's'}`} id="journal-lines">
                <div className="overflow-x-auto" tabIndex={0} role="region" aria-label="Journal lines table, scrollable">
                  <table className="rtable cards text-[13px]">
                    <caption className="sr-only">Journal lines</caption>
                    <thead><tr><th scope="col">#</th><th scope="col">Account</th><th scope="col" className="right">Debit</th><th scope="col" className="right">Credit</th></tr></thead>
                    <tbody>
                      {j.lines.map((l) => (
                        <tr key={l.line_no}>
                          <td data-label="Line" className="num text-ink-3">{l.line_no}</td>
                          <td data-label="Account"><Mono>{l.account}</Mono></td>
                          <td data-label="Debit" className="right">{l.side === 'DEBIT' ? <Money value={l.amount_minor} currency={j.currency} /> : null}</td>
                          <td data-label="Credit" className="right">{l.side === 'CREDIT' ? <Money value={l.amount_minor} currency={j.currency} /> : null}</td>
                        </tr>
                      ))}
                    </tbody>
                    <tfoot>
                      <tr className="border-t-2 border-line-strong font-semibold">
                        <th scope="row" colSpan={2} className="!bg-surface">Totals (computed from the lines)</th>
                        <td data-label="Total debits" className="right"><Money value={b.debit.toString()} currency={j.currency} strong /></td>
                        <td data-label="Total credits" className="right"><Money value={b.credit.toString()} currency={j.currency} strong /></td>
                      </tr>
                    </tfoot>
                  </table>
                </div>
                <ul className="space-y-2 border-t border-line px-4 py-3 text-[13px]" aria-label="Integrity checks">
                  <Check ok={b.debit === b.credit && b.invalidLines === 0} label="Debits equal credits" detail={b.debit === b.credit ? undefined : `difference ${(b.debit - b.credit).toString()} minor units`} />
                  <Check ok={b.totalOk} label="Sealed total equals the debits" />
                  <Check ok={b.lineCountOk} label="Sealed line count equals the lines shown" />
                </ul>
              </Card>
            </div>
          )
        }}
      </Async>
    </>
  )
}
