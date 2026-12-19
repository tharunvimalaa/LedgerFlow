package dev.ledgerflow.domain.ledger;

/**
 * Prototype chart of accounts (blueprint section 4). Simplified bookkeeping model, not certified
 * accounting practice.
 */
public enum AccountCode {
    /** Asset: money received. */
    CASH,
    /** Asset: amounts customers owe on issued invoices. */
    ACCOUNTS_RECEIVABLE,
    /** Income recognised when an invoice is issued. */
    REVENUE,
    /** Liability: received money not yet applied to an invoice. */
    UNAPPLIED_RECEIPTS
}
