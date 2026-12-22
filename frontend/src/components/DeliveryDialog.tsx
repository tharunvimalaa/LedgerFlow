import * as Dialog from '@radix-ui/react-dialog'
import { Link } from 'react-router-dom'
import { usePaymentEvent } from '../api/queries'
import { formatTimestamp } from '../lib/time'
import { Async } from './Async'
import { CloseIcon } from './icons'
import { Badge, KeyValue, Money, Mono, Notice, Ref, ShortId } from './ui'
import { REASON_INFO, labelOf } from './badges'
import { journalHref } from './TimelineTable'
import { useLocation } from 'react-router-dom'

/** One stored delivery (POST /v1/payment-events): what was submitted, what ingestion decided, and the payment now. */
export function DeliveryDialog({ ingestId, onClose, returnFocusTo }: { ingestId: string | null; onClose: () => void; returnFocusTo: React.RefObject<HTMLElement | null> }) {
  const q = usePaymentEvent(ingestId)
  const loc = useLocation()
  return (
    <Dialog.Root open={ingestId !== null} onOpenChange={(o) => { if (!o) onClose() }}>
      <Dialog.Portal>
        <Dialog.Overlay className="fixed inset-0 z-40 bg-black/40" />
        <Dialog.Content
          aria-describedby="delivery-desc"
          onCloseAutoFocus={(e) => {
            // The dialog has no Trigger of its own (it opens from a table row), so focus goes back to the row's button.
            e.preventDefault()
            returnFocusTo.current?.focus()
          }}
          className="fixed inset-x-3 top-[5vh] z-50 mx-auto max-h-[90vh] max-w-3xl overflow-y-auto rounded-md border border-line bg-surface shadow-lg"
        >
          <div className="flex items-start justify-between gap-3 border-b border-line px-4 py-3">
            <div>
              <Dialog.Title className="text-[15px] font-semibold">Payment delivery</Dialog.Title>
              <Dialog.Description id="delivery-desc" className="text-[12.5px] text-ink-2">
                A delivery is one submission of a payment event. The submitted fields and the ingestion result never change once stored.
              </Dialog.Description>
            </div>
            <Dialog.Close asChild>
              <button type="button" aria-label="Close delivery details" className="rounded p-1 text-ink-2 hover:bg-sunken"><CloseIcon /></button>
            </Dialog.Close>
          </div>
          <Async q={q}>
            {(d) => (
              <div>
                {d.ingestion.financial_effect === 'NONE' ? (
                  <div className="p-4 pb-0">
                    <Notice tone="neutral" title="No financial effect">
                      This delivery changed no balances ({d.ingestion.status === 'DUPLICATE_PAYMENT' ? 'a duplicate of an existing payment' : labelOf(d.ingestion.status)}).
                    </Notice>
                  </div>
                ) : null}
                <KeyValue
                  items={[
                    { label: 'Event', value: <Mono>{d.source}/{d.event_id}</Mono> },
                    { label: 'Received (UTC)', value: <span className="num">{formatTimestamp(d.received_at, true) ?? '—'}</span> },
                    { label: 'Ingestion', value: <Badge tone={d.ingestion.status === 'PROCESSED' ? 'ok' : d.ingestion.status === 'CONFLICT' ? 'danger' : 'neutral'}>{labelOf(d.ingestion.status)}</Badge>, hint: labelOf(d.ingestion.outcome) },
                    { label: 'Submitted amount', value: <Money value={d.submitted.amount_minor} currency={d.submitted.currency} strong /> },
                    { label: 'Submitted payment ref', value: <Mono>{d.submitted.payment_ref}</Mono> },
                    { label: 'Names invoice', value: <Ref source={d.submitted.invoice_source} reference={d.submitted.invoice_ref} /> },
                    { label: 'Occurred (UTC)', value: <span className="num">{formatTimestamp(d.submitted.occurred_at) ?? '—'}</span> },
                    {
                      label: 'Receipt journal',
                      value: d.ingestion.receipt_journal_id ? (
                        <Link to={journalHref(d.ingestion.receipt_journal_id, loc.pathname + loc.search)}><ShortId id={d.ingestion.receipt_journal_id} /></Link>
                      ) : (
                        <span className="text-ink-3">None: no receipt was posted</span>
                      ),
                    },
                    { label: 'Payment now', value: <Link to={`/payments/${d.payment.id}`}>{labelOf(d.payment.reconciliation_state)}</Link>, hint: `as of ${formatTimestamp(d.as_of) ?? '—'}` },
                  ]}
                />
                {d.allocations.length > 0 ? (
                  <div className="border-t border-line px-4 py-3">
                    <h3 className="mb-1 text-[13px] font-semibold">Allocations of the payment</h3>
                    <ul className="text-[13px]">
                      {d.allocations.map((a) => (
                        <li key={a.id} className="flex justify-between gap-3 py-0.5">
                          <Link to={`/invoices/${a.invoice_id}`}><ShortId id={a.invoice_id} /></Link>
                          <Money value={a.amount_minor} currency={a.currency} />
                        </li>
                      ))}
                    </ul>
                  </div>
                ) : null}
                {d.open_review_items.length > 0 ? (
                  <div className="border-t border-line px-4 py-3">
                    <h3 className="mb-1 text-[13px] font-semibold">Open review items</h3>
                    <ul className="text-[13px]">
                      {d.open_review_items.map((r) => (
                        <li key={r.id}>{(REASON_INFO as Record<string, { label: string }>)[r.reason]?.label ?? r.reason} · <span className="num text-ink-3">{formatTimestamp(r.created_at)}</span></li>
                      ))}
                    </ul>
                  </div>
                ) : null}
              </div>
            )}
          </Async>
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  )
}
