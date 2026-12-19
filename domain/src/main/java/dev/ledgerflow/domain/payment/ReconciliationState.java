package dev.ledgerflow.domain.payment;

/**
 * Where a payment stands in reconciliation. Orthogonal to {@link PaymentStatus}: status says how
 * much money is applied, this says why any remainder is still unapplied.
 */
public enum ReconciliationState {
    /** Stored, matching not yet run (normal only inside a transaction, or in the Stage 2 async path). */
    PENDING_EVALUATION,
    /** Has an invoice reference that does not exist yet; re-evaluated when that invoice is created. */
    AWAITING_INVOICE,
    /** Fully applied. Nothing left to do. */
    RECONCILED,
    /** Needs a person: missing or ambiguous reference, overpayment residual or conflict. */
    NEEDS_REVIEW
}
