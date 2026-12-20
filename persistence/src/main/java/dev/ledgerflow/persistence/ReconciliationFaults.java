package dev.ledgerflow.persistence;

/**
 * Test-only fault injection for 1D. A hook that throws simulates a crash at that point. Inside a
 * transaction the whole transaction rolls back; between transactions the work already committed
 * stays and must be recoverable. Package-private: production code always uses {@link #NONE}.
 */
@FunctionalInterface
interface ReconciliationFaults {

    enum Point {
        // ---- inside a reconciliation transaction ----
        /** A (re)attempt has started its transaction; nothing read or locked yet. */
        ATTEMPT_STARTED,
        /** Reference, invoice and payment locks are held; nothing written yet. */
        LOCKS_HELD,
        /** The allocation row is inserted; counters and journal not yet. */
        ALLOCATION_INSERTED,
        /** Invoice and payment counters are updated; the allocation journal is not posted yet. */
        COUNTERS_UPDATED,
        /** The allocation journal is posted; the review item (if any) is not written yet. */
        JOURNAL_POSTED,
        /** Everything is written; the transaction has not committed yet. */
        BEFORE_COMMIT,
        /** The caller's {@code BeforeCommit} work (2C.0: the consumer marker) ran too; not committed yet. */
        HOOK_RAN,
        // ---- inside an invoice creation transaction ----
        /** The invoice row is inserted; its issuance journal is not posted yet. */
        INVOICE_INSERTED,
        /** NotificationMode.OUTBOX only: invoice, journal and its outbox notification are written; not committed. */
        INVOICE_NOTIFICATION_RECORDED,
        // ---- between transactions ----
        /** The invoice transaction committed; awaiting payments have not been woken up yet. */
        INVOICE_COMMITTED,
        /** The ingestion transaction committed; the payment has not been reconciled yet. */
        PAYMENT_INGESTED
    }

    ReconciliationFaults NONE = point -> {
    };

    void at(Point point);

    /** Reconciliation points also name the payment; by default the payment is ignored. */
    default void at(Point point, java.util.UUID paymentId) {
        at(point);
    }
}
