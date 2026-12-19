package dev.ledgerflow.domain.payment;

/**
 * Outcome of ingesting one transport event. Every status except RECEIVED is terminal: once
 * resolved, an event never changes again (enforced by V4).
 */
public enum PaymentEventStatus {
    /** Durably claimed, not yet evaluated. Never committed by the synchronous 1C path (Stage 2 async). */
    RECEIVED(null),
    /** First accepted delivery of its business payment: the payment and its receipt journal were created. */
    PROCESSED("PAYMENT_ACCEPTED"),
    /** New event id, same business payment, identical business fields: delivery kept, no financial effect. */
    DUPLICATE_PAYMENT("DUPLICATE_PAYMENT"),
    /** New event id, same business payment, different business fields: delivery kept, no effect, sent to review. */
    CONFLICT("PAYMENT_CONFLICT");

    private final String resultCode;

    PaymentEventStatus(String resultCode) {
        this.resultCode = resultCode;
    }

    /** The {@code payment_ingest.result_code} stored for this status; V4 enforces the mapping. */
    public String resultCode() {
        return resultCode;
    }
}
