package dev.ledgerflow.domain.payment;

/** Outcome of processing one transport event. */
public enum PaymentEventStatus {
    /** Durably accepted; not yet evaluated (Stage 2 async path). */
    RECEIVED,
    /** First event for its business payment; the payment was created and evaluated. */
    PROCESSED,
    /** New event id, same business payment, identical business fields: no new financial effect. */
    DUPLICATE_PAYMENT,
    /** New event id, same business payment, different business fields: recorded for review. */
    CONFLICT
}
