import { Link, useParams } from 'react-router-dom'
import { useInvoice, useInvoices, useTimeline } from '../api/queries'
import type { Invoice } from '../api/types'
import { INVOICE_STATUSES } from '../api/types'
import { Async, ErrorPanel, Freshness } from '../components/Async'
import { INVOICE_LABEL, InvoiceStatusBadge } from '../components/badges'
import { ShareBar } from '../components/Bars'
import { FilterBar, SelectFilter, TextFilter } from '../components/FilterBar'
import { Pager } from '../components/Pager'
import { TimelineStatus, TimelineTable } from '../components/TimelineTable'
import { Absent, Button, Card, EmptyState, KeyValue, LinkButton, Money, PageHeader, Ref } from '../components/ui'
import { isUuid } from '../lib/ids'
import { permille } from '../lib/money'
import { formatTimestamp } from '../lib/time'
import { usePaging } from '../state/paging'
import { useFilters } from '../state/filters'

const FILTER_KEYS = ['status', 'source', 'external_ref'] as const

export function InvoiceList() {
  const f = useFilters(FILTER_KEYS)
  const paging = usePaging(f.resetKey)
  const q = useInvoices(
    { status: f.values.status, source: f.values.source, external_ref: f.values.external_ref, limit: f.limit },
    paging.cursor,
  )
  return (
    <>
      <PageHeader
        title="Invoices"
        description="Invoices in creation order. Source and reference are exact matches (an invoice is identified by tenant, source and reference); there is no partial-text search."
        actions={q.data ? <Freshness q={q} refresh={q.refresh} /> : null}
      />
      <Card>
        <FilterBar label="Invoice filters" active={f.active} onClear={f.clear} limit={f.limit} onLimit={f.setLimit}>
          <SelectFilter
            label="Status"
            value={f.values.status ?? ''}
            onChange={(v) => { f.set('status', v) }}
            options={INVOICE_STATUSES.map((s) => ({ value: s, label: INVOICE_LABEL[s] }))}
          />
          <TextFilter label="Source (exact)" value={f.values.source ?? ''} onCommit={(v) => { f.set('source', v) }} placeholder="billing" />
          <TextFilter label="Reference (exact)" value={f.values.external_ref ?? ''} onCommit={(v) => { f.set('external_ref', v) }} placeholder="INV-1001" />
        </FilterBar>
        <Async q={q} onFirstPage={paging.first}>
          {(page) =>
            page.items.length === 0 ? (
              <EmptyState title={f.active > 0 ? 'No invoice matches these filters' : 'No invoices recorded for this tenant'}>
                {f.active > 0 ? 'Exact matches only: check the spelling and case of source and reference.' : 'Invoices appear here as they are issued through the API.'}
              </EmptyState>
            ) : (
              <>
                <InvoiceTable items={page.items} />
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

export function InvoiceTable({ items }: { items: Invoice[] }) {
  return (
    <div className="overflow-x-auto" tabIndex={0} role="region" aria-label="Invoices table, scrollable">
      <table className="rtable cards text-[13px]">
        <caption className="sr-only">Invoices</caption>
        <thead>
          <tr>
            <th scope="col">Invoice</th>
            <th scope="col">Status</th>
            <th scope="col" className="right">Amount</th>
            <th scope="col" className="right">Allocated</th>
            <th scope="col" className="right">Outstanding</th>
            <th scope="col">Issued (UTC)</th>
            <th scope="col">Due (UTC)</th>
          </tr>
        </thead>
        <tbody>
          {items.map((i) => (
            <tr key={i.id}>
              <td data-label="Invoice"><Link to={`/invoices/${i.id}`}><Ref source={i.source} reference={i.external_ref} /></Link></td>
              <td data-label="Status"><InvoiceStatusBadge value={i.status} /></td>
              <td data-label="Amount" className="right"><Money value={i.amount_minor} currency={i.currency} /></td>
              <td data-label="Allocated" className="right"><Money value={i.allocated_minor} currency={i.currency} /></td>
              <td data-label="Outstanding" className="right"><Money value={i.outstanding_minor} currency={i.currency} /></td>
              <td data-label="Issued (UTC)" className="num text-ink-2">{formatTimestamp(i.issued_at) ?? <Absent kind="unavailable" />}</td>
              <td data-label="Due (UTC)" className="num text-ink-2">{i.due_at ? (formatTimestamp(i.due_at) ?? <Absent kind="unavailable" />) : <Absent kind="not-applicable" reason="No due date was set" />}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}

export function InvoiceDetail() {
  const { id = '' } = useParams()
  if (!isUuid(id)) return <BadId what="invoice" back="/invoices" />
  return <InvoiceDetailInner id={id} />
}

export function BadId({ what, back }: { what: string; back: string }) {
  return (
    <Card>
      <EmptyState title={`That is not a valid ${what} id`} actions={<LinkButton to={back}>Back to the list</LinkButton>}>
        Ids are UUIDs. Nothing was requested from the server.
      </EmptyState>
    </Card>
  )
}

function InvoiceDetailInner({ id }: { id: string }) {
  const q = useInvoice(id)
  const t = useTimeline('invoices', id)
  const entries = t.data?.pages.flatMap((p) => p.entries) ?? []
  const inv = q.data
  return (
    <>
      <p className="mb-2 text-[12.5px]"><Link to="/invoices">← Invoices</Link></p>
      <PageHeader
        title={inv ? `${inv.source}/${inv.external_ref}` : 'Invoice'}
        description={inv ? <InvoiceStatusBadge value={inv.status} /> : undefined}
        actions={inv ? <LinkButton to={`/ledger/invoices/${inv.id}`}>Journals of this invoice</LinkButton> : null}
      />
      <div className="space-y-5">
        <Card title="Invoice" aside={q.data ? <Freshness q={q} /> : null} id="invoice">
          <Async q={q}>
            {(i) => (
              <>
                <KeyValue
                  items={[
                    { label: 'Amount', value: <Money value={i.amount_minor} currency={i.currency} strong /> },
                    { label: 'Allocated', value: <Money value={i.allocated_minor} currency={i.currency} strong /> },
                    { label: 'Outstanding', value: <Money value={i.outstanding_minor} currency={i.currency} strong /> },
                    { label: 'Issued (UTC)', value: <span className="num">{formatTimestamp(i.issued_at) ?? '—'}</span> },
                    { label: 'Due (UTC)', value: i.due_at ? <span className="num">{formatTimestamp(i.due_at) ?? '—'}</span> : <Absent kind="not-applicable" reason="No due date was set" /> },
                    { label: 'Version', value: <span className="num">{i.version}</span>, hint: 'Increments each time the invoice changes' },
                    { label: 'Invoice id', value: <span className="mono break-all">{i.id}</span> },
                  ]}
                />
                <div className="border-t border-line px-4 py-3">
                  <p className="mb-1.5 text-[12.5px] text-ink-2">Funded</p>
                  <ShareBar label="Invoice funded" tone="ok" permille={permille(i.allocated_minor, i.amount_minor)} />
                </div>
              </>
            )}
          </Async>
        </Card>

        <Card title="Timeline" aside={<TimelineStatus t={t} />} id="invoice-timeline">
          {t.isPending ? (
            <p role="status" className="p-4 text-[13px] text-ink-2">Loading timeline…</p>
          ) : t.isError && t.data === undefined ? (
            <ErrorPanel error={t.error} onRetry={() => void t.refetch()} />
          ) : entries.length === 0 ? (
            <EmptyState title="No recorded history">An issued invoice always has its issuance entry; if you see this the timeline could not be read.</EmptyState>
          ) : (
            <>
              <TimelineTable entries={entries} mode="invoice" caption="Invoice timeline" />
              {t.hasNextPage ? (
                <div className="border-t border-line p-3 text-center">
                  <Button onClick={() => void t.fetchNextPage()} disabled={t.isFetchingNextPage}>
                    {t.isFetchingNextPage ? 'Loading…' : 'Load more entries'}
                  </Button>
                </div>
              ) : (
                <p className="border-t border-line px-4 py-2 text-[12px] text-ink-3">End of timeline · {entries.length} entries</p>
              )}
            </>
          )}
        </Card>
      </div>
    </>
  )
}
