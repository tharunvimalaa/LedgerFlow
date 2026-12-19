package dev.ledgerflow.domain.reconciliation;

/** Why a payment needs human review. Matches the {@code reconciliation_exceptions_reason_valid} CHECK. */
public enum ExceptionReason {
    /** Payment carries no invoice reference; no link is invented. */
    MISSING_REFERENCE,
    /**
     * Payment names an invoice reference but not its source system. References are never matched
     * across sources, so this always goes to review.
     */
    UNQUALIFIED_REFERENCE,
    /** Payment exceeded the invoice's outstanding balance; the residual stays unapplied. */
    OVERPAYMENT,
    /** Same business payment identity arrived with different business fields. */
    CONFLICTING_DUPLICATE,
    /** Same transport event identity arrived with a different payload (V4). The original event stands. */
    EVENT_ID_CONFLICT
}
