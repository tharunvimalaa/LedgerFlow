package dev.ledgerflow.persistence;

import java.util.Objects;
import java.util.UUID;

/**
 * Outcome of ingesting one payment event. Expected conflicts are results, not exceptions, so their
 * durable evidence commits with the transaction.
 *
 * @param replayed   true when nothing new was written: the identical delivery was already ingested
 *                   (or the identical conflicting delivery already recorded), and this is the original result
 * @param ingestId   the stored delivery: this event's row, or for EVENT_CONFLICT the original event's row
 * @param paymentId  the business payment the delivery resolved to
 * @param journalId  the payment receipt journal; only for ACCEPTED
 * @param conflictId the conflict evidence row; only for PAYMENT_CONFLICT and EVENT_CONFLICT
 */
public record IngestionResult(Outcome outcome, boolean replayed, UUID ingestId, UUID paymentId, UUID journalId,
                              UUID conflictId) {

    public enum Outcome {
        /** First delivery of a new business payment: payment, receipt journal and outcome committed together. */
        ACCEPTED,
        /** New event id for an existing payment with identical business fields: delivery recorded, no effect. */
        DUPLICATE_PAYMENT,
        /** New event id for an existing payment with different business fields: delivery and evidence recorded, no effect. */
        PAYMENT_CONFLICT,
        /** Existing event id with a different payload: original kept, evidence recorded, no effect. */
        EVENT_CONFLICT
    }

    public IngestionResult {
        Objects.requireNonNull(outcome, "outcome");
        Objects.requireNonNull(ingestId, "ingestId");
        if ((outcome == Outcome.ACCEPTED) != (journalId != null)) {
            throw new IllegalArgumentException("a journal is reported exactly for ACCEPTED");
        }
        boolean conflict = outcome == Outcome.PAYMENT_CONFLICT || outcome == Outcome.EVENT_CONFLICT;
        if (conflict != (conflictId != null)) {
            throw new IllegalArgumentException("conflict evidence is reported exactly for conflicts");
        }
    }
}
