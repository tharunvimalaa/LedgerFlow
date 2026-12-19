package dev.ledgerflow.domain.ledger;

/** Business event that a journal transaction records. */
public enum JournalKind {
    /** Debit accounts receivable, credit revenue. */
    INVOICE_ISSUED,
    /** Debit cash, credit unapplied receipts. */
    PAYMENT_RECEIVED,
    /** Debit unapplied receipts, credit accounts receivable. */
    ALLOCATION,
    /** Reverses exactly one earlier journal; posted entries are never edited. */
    COMPENSATION
}
