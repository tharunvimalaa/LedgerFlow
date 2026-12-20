package dev.ledgerflow.persistence;

/**
 * Test-only fault injection points inside the ingestion transaction. A hook that throws simulates
 * an unexpected failure at that point; the whole transaction must then roll back. Package-private:
 * production code always uses {@link #NONE}.
 */
@FunctionalInterface
interface IngestionFaults {

    enum Point {
        /** The event row (RECEIVED) is inserted; nothing else yet. */
        EVENT_CLAIMED,
        /** The new payment is inserted; its receipt journal is not posted yet. */
        PAYMENT_INSERTED,
        /** The receipt journal is posted and sealed; the event is not resolved yet. */
        JOURNAL_POSTED,
        /** NotificationMode.OUTBOX only: the event is resolved and its outbox notification written; not committed. */
        NOTIFICATION_RECORDED,
        /** The event is resolved (accepted or duplicate); the transaction has not committed yet. */
        OUTCOME_RECORDED,
        /** Conflict evidence and the review item are written; the transaction has not committed yet. */
        CONFLICT_RECORDED
    }

    IngestionFaults NONE = point -> {
    };

    void at(Point point);
}
