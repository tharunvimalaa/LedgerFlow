/** Response shapes of the LedgerFlow API (docs/api/openapi.yaml, 1.1.0-stage3b). Amounts are decimal strings. */

export type Minor = string
export type Iso = string

export type InvoiceStatus = 'OPEN' | 'PARTIALLY_PAID' | 'PAID'
export type PaymentStatus = 'UNAPPLIED' | 'PARTIALLY_APPLIED' | 'APPLIED'
export type ReconciliationState = 'PENDING_EVALUATION' | 'AWAITING_INVOICE' | 'RECONCILED' | 'NEEDS_REVIEW'
export type ExceptionReason =
  | 'MISSING_REFERENCE'
  | 'UNQUALIFIED_REFERENCE'
  | 'OVERPAYMENT'
  | 'CONFLICTING_DUPLICATE'
  | 'EVENT_ID_CONFLICT'

export const INVOICE_STATUSES: readonly InvoiceStatus[] = ['OPEN', 'PARTIALLY_PAID', 'PAID']
export const PAYMENT_STATUSES: readonly PaymentStatus[] = ['UNAPPLIED', 'PARTIALLY_APPLIED', 'APPLIED']
export const RECONCILIATION_STATES: readonly ReconciliationState[] = [
  'PENDING_EVALUATION',
  'AWAITING_INVOICE',
  'RECONCILED',
  'NEEDS_REVIEW',
]
export const EXCEPTION_REASONS: readonly ExceptionReason[] = [
  'MISSING_REFERENCE',
  'UNQUALIFIED_REFERENCE',
  'OVERPAYMENT',
  'CONFLICTING_DUPLICATE',
  'EVENT_ID_CONFLICT',
]

export interface Invoice {
  id: string
  source: string
  external_ref: string
  currency: string
  amount_minor: Minor
  allocated_minor: Minor
  outstanding_minor: Minor
  status: InvoiceStatus
  issued_at: Iso
  due_at: Iso | null
  version: number
}

export interface Payment {
  id: string
  source: string
  payment_ref: string
  invoice_source: string | null
  invoice_ref: string | null
  currency: string
  amount_minor: Minor
  applied_minor: Minor
  unapplied_minor: Minor
  status: PaymentStatus
  reconciliation_state: ReconciliationState
  occurred_at: Iso
  version: number
}

export interface Page<T> {
  items: T[]
  next_cursor: string | null
  limit: number
}

export interface ReviewItem {
  id: string
  reason: ExceptionReason
  status: 'OPEN' | 'RESOLVED'
  payment_id: string | null
  invoice_source: string | null
  invoice_ref: string | null
  created_at: Iso
  resolved_at: Iso | null
  evidence: Record<string, unknown>
}

export type TimelineKind =
  | 'INVOICE_ISSUED'
  | 'PAYMENT_DELIVERY'
  | 'EVENT_ID_REUSE_REJECTED'
  | 'ALLOCATION'
  | 'REVIEW_ITEM_OPENED'

export interface TimelineEntry {
  recorded_at: Iso
  kind: TimelineKind
  entry_id: string
  payment_id?: string | null
  payment_ref?: string | null
  event_source: string | null
  event_id: string | null
  detail: string | null
  amount_minor: Minor | null
  currency: string | null
  journal_id: string | null
  invoice_id?: string | null
  invoice_source?: string | null
  invoice_ref?: string | null
}

export interface InvoiceTimelinePage {
  as_of: Iso
  invoice: Invoice
  entries: TimelineEntry[]
  next_cursor: string | null
  limit: number
}

export interface PaymentTimelinePage {
  as_of: Iso
  payment: Payment
  entries: TimelineEntry[]
  next_cursor: string | null
  limit: number
}

export interface PaymentDetail {
  as_of: Iso
  consistency: 'SNAPSHOT'
  payment: Payment
  records: {
    deliveries: number
    event_id_reuses: number
    allocations: number
    review_items: number
    open_review_items: number
  }
  links: { self: string; timeline: string }
}

export interface PaymentEventStatus {
  ingest_id: string
  as_of: Iso
  type: string
  schema_version: number
  source: string
  event_id: string
  received_at: Iso
  submitted: {
    payment_ref: string
    invoice_source: string | null
    invoice_ref: string | null
    amount_minor: Minor
    currency: string
    occurred_at: Iso
  }
  ingestion: {
    status: 'PROCESSED' | 'DUPLICATE_PAYMENT' | 'CONFLICT'
    outcome: string
    result_code: string
    payment_id: string
    receipt_journal_id: string | null
    financial_effect: 'RECEIPT_POSTED' | 'NONE'
  }
  payment: Payment
  allocations: { id: string; invoice_id: string; amount_minor: Minor; currency: string; created_at: Iso }[]
  open_review_items: { id: string; reason: ExceptionReason; created_at: Iso }[]
}

export interface Journal {
  as_of: Iso
  id: string
  kind: 'INVOICE_ISSUED' | 'PAYMENT_RECEIVED' | 'ALLOCATION' | 'COMPENSATION'
  operation_key: string
  currency: string
  created_at: Iso
  sealed_at: Iso | null
  line_count: number | null
  total_minor: Minor | null
  reverses_journal_id: string | null
  compensated_by_journal_id: string | null
  lines: { line_no: number; account: string; side: 'DEBIT' | 'CREDIT'; amount_minor: Minor }[]
}

export interface CurrencyTotals<T> {
  [currency: string]: T
}

export interface DashboardSummary {
  as_of: Iso
  consistency: 'SNAPSHOT'
  invoices: {
    count: number
    by_status: Record<string, number>
    totals: CurrencyTotals<{ count: number; amount_minor: Minor; allocated_minor: Minor; outstanding_minor: Minor }>
  }
  payments: {
    count: number
    by_reconciliation_state: Record<string, number>
    totals: CurrencyTotals<{ count: number; received_minor: Minor; applied_minor: Minor; unapplied_minor: Minor }>
  }
  allocations: { count: number; totals: CurrencyTotals<{ count: number; amount_minor: Minor }> }
  payment_events: { stored: number; by_status: Record<string, number>; rejected_event_id_reuses: number }
  review_items: { open: number; open_by_reason: Record<string, number> }
}

export type Availability = 'AVAILABLE' | 'NOT_APPLICABLE' | 'UNAVAILABLE'

export interface ProcessingStatus {
  as_of: Iso
  consistency: 'SNAPSHOT'
  configuration: {
    processing_mode: 'SYNCHRONOUS' | 'ASYNCHRONOUS'
    notification_mode: 'NONE' | 'OUTBOX'
    reconciliation_performed_by: 'REQUEST' | 'WORKERS_AND_SWEEPER'
    consumer_group: string
  }
  reconciliation_backlog: {
    availability: Availability
    reason: string | null
    pending_evaluation: number
    awaiting_resolvable_invoice: number
    total: number
    oldest_since: Iso | null
    waiting_for_invoice: number
  }
  outbox: {
    availability: Availability
    reason: string | null
    pending: number | null
    leased: number | null
    retrying: number | null
    published: number | null
    oldest_pending_since: Iso | null
    last_published_at: Iso | null
  }
  notification_processing: {
    availability: Availability
    reason: string | null
    processed: { total: number; invoice_created: number; payment_received: number } | null
    published_not_processed: number | null
    last_processed_at: Iso | null
  }
  parked_notifications: {
    availability: Availability
    reason: string | null
    parked_ever: number | null
    unresolved: number | null
    recovered: number | null
    by_recovery: Record<string, number> | null
  }
  not_provided: Record<string, { availability: Availability; reason: string }>
}

export interface Problem {
  type?: string
  title?: string
  status?: number
  detail?: string
  code?: string
  errors?: { field: string; message: string }[]
  error_id?: string
}
