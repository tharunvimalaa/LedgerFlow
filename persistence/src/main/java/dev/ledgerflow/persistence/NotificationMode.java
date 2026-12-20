package dev.ledgerflow.persistence;

/**
 * Whether invoice issuance and payment ingestion also write Kafka notifications to the transactional
 * outbox (Stage 2B, ADR-0014). Reconciliation is synchronous in both modes: the outbox only records
 * notifications for a relay to publish; nothing consumes them yet.
 */
public enum NotificationMode {
    /** The Stage 1 synchronous path, unchanged: no outbox row is ever written. The default. */
    NONE,
    /**
     * Explicit opt-in: each new invoice and each new accepted or duplicate delivery writes exactly one
     * notification in the same transaction. If that write fails, the whole financial transaction rolls back.
     */
    OUTBOX
}
