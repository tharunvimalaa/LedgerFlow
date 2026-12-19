package dev.ledgerflow.domain.payment;

import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.common.Timestamps;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.money.Money;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * One transport delivery of a payment, identified by (tenant, source, eventId), stored as received
 * in {@code payment_ingest}. Its identity is separate from the business payment it describes: the
 * same payment can arrive under several event ids.
 *
 * <p>The hashes are never trusted from the caller or the database: the constructor recomputes them
 * from the submission and rejects a mismatch, so a loaded event is always self-consistent.
 *
 * @param hashVersion  canonical form version of both hashes ({@link PaymentCanonicalForm})
 * @param eventHash    hash of the whole submitted event: detects conflicting reuse of an eventId
 * @param businessHash hash of the business payment fields: detects conflicting reuse of a paymentRef
 * @param paymentId    business payment this event resolved to; null only while RECEIVED
 * @param journalId    payment receipt journal this event posted; set only for PROCESSED
 */
public record PaymentEvent(
        UUID id,
        PaymentSubmission submission,
        Instant receivedAt,
        int hashVersion,
        PayloadHash eventHash,
        PayloadHash businessHash,
        PaymentEventStatus status,
        UUID paymentId,
        UUID journalId) {

    public PaymentEvent {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(submission, "submission");
        Timestamps.requireMicros("receivedAt", receivedAt);
        Objects.requireNonNull(eventHash, "eventHash");
        Objects.requireNonNull(businessHash, "businessHash");
        Objects.requireNonNull(status, "status");
        if (!PaymentCanonicalForm.isSupported(hashVersion)) {
            throw new IllegalArgumentException("unsupported hash version " + hashVersion);
        }
        if (!eventHash.equals(PaymentCanonicalForm.eventHash(hashVersion, submission))) {
            throw new IllegalArgumentException("eventHash does not match the event's canonical form");
        }
        if (!businessHash.equals(PaymentCanonicalForm.businessHash(hashVersion, submission))) {
            throw new IllegalArgumentException("businessHash does not match the payment's canonical form");
        }
        switch (status) {
            case RECEIVED -> {
                if (paymentId != null || journalId != null) {
                    throw new IllegalArgumentException("a RECEIVED event has no payment or journal yet");
                }
            }
            case PROCESSED -> {
                if (paymentId == null || journalId == null) {
                    throw new IllegalArgumentException("PROCESSED requires the payment and its receipt journal");
                }
            }
            case DUPLICATE_PAYMENT, CONFLICT -> {
                if (paymentId == null || journalId != null) {
                    throw new IllegalArgumentException(status + " requires the existing payment and no journal");
                }
            }
        }
    }

    /** A delivery just received, hashed with the current canonical form, not yet evaluated. */
    public static PaymentEvent received(UUID id, PaymentSubmission submission, Instant receivedAt) {
        int version = PaymentCanonicalForm.CURRENT_VERSION;
        return new PaymentEvent(id, submission, receivedAt, version,
                PaymentCanonicalForm.eventHash(version, submission),
                PaymentCanonicalForm.businessHash(version, submission),
                PaymentEventStatus.RECEIVED, null, null);
    }

    /** Records the terminal outcome. Only a RECEIVED event can be resolved, exactly once. */
    public PaymentEvent resolved(PaymentEventStatus newStatus, UUID resolvedPaymentId, UUID receiptJournalId) {
        if (newStatus == PaymentEventStatus.RECEIVED) {
            throw new IllegalArgumentException("cannot resolve back to RECEIVED");
        }
        if (status != PaymentEventStatus.RECEIVED) {
            throw new IllegalStateException("event already resolved as " + status);
        }
        return new PaymentEvent(id, submission, receivedAt, hashVersion, eventHash, businessHash, newStatus,
                resolvedPaymentId, receiptJournalId);
    }

    public TenantId tenantId() {
        return submission.tenantId();
    }

    public String source() {
        return submission.source();
    }

    public String eventId() {
        return submission.eventId();
    }

    public String paymentRef() {
        return submission.paymentRef();
    }

    public InvoiceReference invoiceRef() {
        return submission.invoiceRef();
    }

    public Money amount() {
        return submission.amount();
    }

    /** Stable outcome code stored with the event; null while RECEIVED. */
    public String resultCode() {
        return status.resultCode();
    }
}
