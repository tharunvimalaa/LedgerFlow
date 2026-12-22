import type { ExceptionReason, InvoiceStatus, PaymentStatus, ReconciliationState, TimelineKind } from '../api/types'
import { Badge, type Tone } from './ui'

function title(value: string): string {
  const s = value.toLowerCase().replaceAll('_', ' ')
  return s.charAt(0).toUpperCase() + s.slice(1)
}

const INVOICE: Record<InvoiceStatus, Tone> = { OPEN: 'neutral', PARTIALLY_PAID: 'warn', PAID: 'ok' }
const PAYMENT: Record<PaymentStatus, Tone> = { UNAPPLIED: 'neutral', PARTIALLY_APPLIED: 'warn', APPLIED: 'ok' }
const RECON: Record<ReconciliationState, Tone> = {
  PENDING_EVALUATION: 'info',
  AWAITING_INVOICE: 'neutral',
  RECONCILED: 'ok',
  NEEDS_REVIEW: 'danger',
}

// An unknown value from a newer API is shown as it is, in neutral, never dropped or mislabelled.
export const InvoiceStatusBadge = ({ value }: { value: string }) => (
  <Badge tone={(INVOICE as Record<string, Tone>)[value] ?? 'neutral'}>{title(value)}</Badge>
)
export const PaymentStatusBadge = ({ value }: { value: string }) => (
  <Badge tone={(PAYMENT as Record<string, Tone>)[value] ?? 'neutral'}>{title(value)}</Badge>
)
export const ReconciliationBadge = ({ value }: { value: string }) => (
  <Badge tone={(RECON as Record<string, Tone>)[value] ?? 'neutral'}>{title(value)}</Badge>
)
export const ReviewStatusBadge = ({ value }: { value: string }) => (
  <Badge tone={value === 'OPEN' ? 'danger' : value === 'RESOLVED' ? 'ok' : 'neutral'}>{title(value)}</Badge>
)

export const RECON_LABEL: Record<ReconciliationState, string> = {
  PENDING_EVALUATION: 'Pending evaluation',
  AWAITING_INVOICE: 'Awaiting invoice',
  RECONCILED: 'Reconciled',
  NEEDS_REVIEW: 'Needs review',
}
export const RECON_TONE = RECON
export const INVOICE_LABEL: Record<InvoiceStatus, string> = { OPEN: 'Open', PARTIALLY_PAID: 'Partially paid', PAID: 'Paid' }
export const INVOICE_TONE = INVOICE

export const REASON_INFO: Record<ExceptionReason, { label: string; meaning: string }> = {
  MISSING_REFERENCE: { label: 'Missing reference', meaning: 'The payment names no invoice, so there is nothing to match it to.' },
  UNQUALIFIED_REFERENCE: {
    label: 'Unqualified reference',
    meaning: 'The payment gives an invoice reference without the invoice source. It is kept but never matched.',
  },
  OVERPAYMENT: { label: 'Overpayment', meaning: 'The payment is larger than what the invoice has outstanding.' },
  CONFLICTING_DUPLICATE: {
    label: 'Conflicting duplicate',
    meaning: 'The same payment reference arrived again with different business fields. The original stands.',
  },
  EVENT_ID_CONFLICT: {
    label: 'Event id conflict',
    meaning: 'An event id was reused for a different payload. The original delivery stands.',
  },
}

export function ReasonBadge({ value }: { value: string }) {
  const info = (REASON_INFO as Record<string, { label: string }>)[value]
  return <Badge tone="warn">{info?.label ?? title(value)}</Badge>
}

export const KIND_LABEL: Record<TimelineKind, string> = {
  INVOICE_ISSUED: 'Invoice issued',
  PAYMENT_DELIVERY: 'Payment delivery',
  EVENT_ID_REUSE_REJECTED: 'Event id reuse rejected',
  ALLOCATION: 'Allocation',
  REVIEW_ITEM_OPENED: 'Review item opened',
}
export const KIND_TONE: Record<TimelineKind, Tone> = {
  INVOICE_ISSUED: 'neutral',
  PAYMENT_DELIVERY: 'info',
  EVENT_ID_REUSE_REJECTED: 'danger',
  ALLOCATION: 'ok',
  REVIEW_ITEM_OPENED: 'warn',
}
export function KindBadge({ value }: { value: string }) {
  const label = (KIND_LABEL as Record<string, string>)[value] ?? title(value)
  return <Badge tone={(KIND_TONE as Record<string, Tone>)[value] ?? 'neutral'}>{label}</Badge>
}

export const labelOf = title
