package dev.ledgerflow.events;

import dev.ledgerflow.domain.common.CanonicalText;
import dev.ledgerflow.domain.common.Identifiers;
import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * {@code payment.received}: a payment delivery was durably accepted into {@code payment_ingest}. Topic
 * {@code ledger.payment.v1}. It says nothing about reconciliation; the outcome is read from PostgreSQL.
 * {@code invoice} is the payment's claimed invoice and has three forms: null (no reference), unqualified
 * (reference without a source, preserved as received) or fully source-qualified. Only a qualified claim is an
 * invoice identity, so only it contributes to the partition key. {@code recordedAt} is
 * {@code payment_ingest.received_at}.
 */
public record PaymentReceived(UUID eventId, TenantId tenantId, Instant recordedAt, UUID recordId, PayloadHash recordHash,
                              SourceRef payment, String transportEventId, InvoiceClaim invoice) implements LedgerEvent {

    public PaymentReceived {
        Objects.requireNonNull(eventId, "eventId");
        Objects.requireNonNull(tenantId, "tenantId");
        CanonicalText.requireCanonicalInstant("recordedAt", Objects.requireNonNull(recordedAt, "recordedAt"));
        Objects.requireNonNull(recordId, "recordId");
        Objects.requireNonNull(recordHash, "recordHash");
        Objects.requireNonNull(payment, "payment");
        Identifiers.requireReference("transportEventId", transportEventId);
    }

    /** Builds the notification with its deterministic identity; {@code ingestId} is {@code payment_ingest.id}. */
    public static PaymentReceived of(TenantId tenant, UUID ingestId, PayloadHash ingestHash, SourceRef payment,
                                     String transportEventId, InvoiceClaim invoiceOrNull, Instant receivedAt) {
        return new PaymentReceived(EventIds.derive(EventType.PAYMENT_RECEIVED, tenant, ingestId), tenant, receivedAt,
                ingestId, ingestHash, payment, transportEventId, invoiceOrNull);
    }

    @Override
    public EventType type() {
        return EventType.PAYMENT_RECEIVED;
    }

    @Override
    public String partitionKey() {
        return invoice != null && invoice.isQualified()
                ? PartitionKeys.of(tenantId, new SourceRef(invoice.source(), invoice.ref()))
                : PartitionKeys.of(tenantId, payment);
    }

    @Override
    public CanonicalText canonicalFields() {
        return EventCodec.common(this)
                .field("payment.source", payment.source())
                .field("payment.ref", payment.ref())
                .field("payment.transport_event_id", transportEventId)
                .field("invoice.source", invoice == null ? null : invoice.source())
                .field("invoice.ref", invoice == null ? null : invoice.ref());
    }
}
