package dev.ledgerflow.persistence;

/**
 * Whether invoice issuance and payment ingestion also write Kafka notifications to the transactional
 * outbox (Stage 2B, ADR-0014). Who reconciles is the separate {@link ProcessingMode} (Stage 2C.1): synchronous
 * processing works with either value; asynchronous processing requires {@link #OUTBOX}.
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
