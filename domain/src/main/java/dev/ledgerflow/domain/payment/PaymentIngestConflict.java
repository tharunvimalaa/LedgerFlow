package dev.ledgerflow.domain.payment;

import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.Timestamps;
import dev.ledgerflow.domain.reconciliation.ExceptionReason;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Durable, immutable evidence that a delivery reused an identity with different content
 * ({@code payment_ingest_conflicts}). The original record is never changed; the conflicting
 * financial effect is not applied; this row and a review item record what was attempted.
 *
 * @param attempted           the conflicting delivery, exactly as received (its own hashes included)
 * @param expectedHash        the hash it was compared with: the original event's event hash for
 *                            {@link Kind#EVENT_ID_REUSED}, the payment's business hash for {@link Kind#PAYMENT_REF_REUSED}
 * @param existingIngestId    EVENT_ID_REUSED: the original event that owns the event id; else null
 * @param conflictingIngestId PAYMENT_REF_REUSED: the stored CONFLICT delivery; else null
 * @param paymentId           the existing business payment whose identity was reused (null only if the
 *                            original event was never resolved, impossible in the synchronous path)
 */
public record PaymentIngestConflict(
        UUID id,
        Kind kind,
        PaymentEvent attempted,
        PayloadHash expectedHash,
        UUID existingIngestId,
        UUID conflictingIngestId,
        UUID paymentId,
        Instant createdAt) {

    public enum Kind {
        /** Same (tenant, source, eventId), different event content. No second event row can exist. */
        EVENT_ID_REUSED(ExceptionReason.EVENT_ID_CONFLICT),
        /** New event id, same (tenant, source, paymentRef), different business fields. */
        PAYMENT_REF_REUSED(ExceptionReason.CONFLICTING_DUPLICATE);

        private final ExceptionReason reviewReason;

        Kind(ExceptionReason reviewReason) {
            this.reviewReason = reviewReason;
        }

        public ExceptionReason reviewReason() {
            return reviewReason;
        }
    }

    public PaymentIngestConflict {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(attempted, "attempted");
        Objects.requireNonNull(expectedHash, "expectedHash");
        Timestamps.requireMicros("createdAt", createdAt);
        switch (kind) {
            case EVENT_ID_REUSED -> {
                if (existingIngestId == null || conflictingIngestId != null) {
                    throw new IllegalArgumentException("EVENT_ID_REUSED references the original event only");
                }
                if (attempted.eventHash().equals(expectedHash)) {
                    throw new IllegalArgumentException("an identical event is a replay, not a conflict");
                }
            }
            case PAYMENT_REF_REUSED -> {
                if (conflictingIngestId == null || existingIngestId != null || paymentId == null) {
                    throw new IllegalArgumentException("PAYMENT_REF_REUSED references the stored delivery and the payment");
                }
                if (attempted.businessHash().equals(expectedHash)) {
                    throw new IllegalArgumentException("an identical business payment is a duplicate, not a conflict");
                }
            }
        }
    }
}
