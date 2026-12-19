package dev.ledgerflow.domain.payment;

import dev.ledgerflow.domain.common.Identifiers;
import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.common.Timestamps;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.money.Money;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * One transport delivery of a payment, identified by (tenant, source, eventId). Stored as received
 * in {@code payment_ingest}. Its identity is separate from the business payment it describes:
 * the same payment can arrive under several event ids.
 *
 * @param payloadHash hash of the canonical full event, used to detect conflicting reuse of an eventId
 * @param paymentId   business payment this event resolved to; null only while {@link PaymentEventStatus#RECEIVED}
 * @param resultCode  stable outcome code of evaluation; null only while RECEIVED
 */
public record PaymentEvent(
        UUID id,
        TenantId tenantId,
        String source,
        String eventId,
        String paymentRef,
        InvoiceReference invoiceRef,
        Money amount,
        Instant occurredAt,
        Instant receivedAt,
        PayloadHash payloadHash,
        PaymentEventStatus status,
        UUID paymentId,
        String resultCode) {

    public PaymentEvent {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(tenantId, "tenantId");
        Identifiers.requireSource(source);
        Identifiers.requireReference("eventId", eventId);
        Identifiers.requireReference("paymentRef", paymentRef);
        Objects.requireNonNull(amount, "amount");
        Objects.requireNonNull(payloadHash, "payloadHash");
        Objects.requireNonNull(status, "status");
        Timestamps.requireMicros("occurredAt", occurredAt);
        Timestamps.requireMicros("receivedAt", receivedAt);
        if (!amount.isPositive()) {
            throw new IllegalArgumentException("payment amount must be positive");
        }
        boolean resolved = status != PaymentEventStatus.RECEIVED;
        if (resolved && (paymentId == null || resultCode == null)) {
            throw new IllegalArgumentException(status + " requires paymentId and resultCode");
        }
    }

    public static PaymentEvent received(UUID id, TenantId tenantId, String source, String eventId, String paymentRef,
                                        InvoiceReference invoiceRef, Money amount, Instant occurredAt, Instant receivedAt,
                                        PayloadHash payloadHash) {
        return new PaymentEvent(id, tenantId, source, eventId, paymentRef, invoiceRef, amount, occurredAt, receivedAt,
                payloadHash, PaymentEventStatus.RECEIVED, null, null);
    }

    public PaymentEvent resolved(PaymentEventStatus newStatus, UUID resolvedPaymentId, String code) {
        if (newStatus == PaymentEventStatus.RECEIVED) {
            throw new IllegalArgumentException("cannot resolve back to RECEIVED");
        }
        if (status != PaymentEventStatus.RECEIVED) {
            throw new IllegalStateException("event already resolved as " + status);
        }
        return new PaymentEvent(id, tenantId, source, eventId, paymentRef, invoiceRef, amount, occurredAt, receivedAt,
                payloadHash, newStatus, resolvedPaymentId, code);
    }

    public Optional<InvoiceReference> invoiceRefOptional() {
        return Optional.ofNullable(invoiceRef);
    }
}
