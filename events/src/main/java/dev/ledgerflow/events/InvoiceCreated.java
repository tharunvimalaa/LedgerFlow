package dev.ledgerflow.events;

import dev.ledgerflow.domain.common.CanonicalText;
import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** {@code invoice.created}: the invoice and its issuance journal were committed; {@code recordedAt} is {@code invoices.created_at}. Topic {@code ledger.invoice.v1}. */
public record InvoiceCreated(UUID eventId, TenantId tenantId, Instant recordedAt, UUID recordId, PayloadHash recordHash,
                             SourceRef invoice) implements LedgerEvent {

    public InvoiceCreated {
        Objects.requireNonNull(eventId, "eventId");
        Objects.requireNonNull(tenantId, "tenantId");
        CanonicalText.requireCanonicalInstant("recordedAt", Objects.requireNonNull(recordedAt, "recordedAt"));
        Objects.requireNonNull(recordId, "recordId");
        Objects.requireNonNull(recordHash, "recordHash");
        Objects.requireNonNull(invoice, "invoice");
    }

    /** Builds the notification with its deterministic identity. */
    public static InvoiceCreated of(TenantId tenant, UUID invoiceId, PayloadHash invoiceHash, SourceRef invoice,
                                    Instant createdAt) {
        return new InvoiceCreated(EventIds.derive(EventType.INVOICE_CREATED, tenant, invoiceId), tenant, createdAt,
                invoiceId, invoiceHash, invoice);
    }

    @Override
    public EventType type() {
        return EventType.INVOICE_CREATED;
    }

    @Override
    public String partitionKey() {
        return PartitionKeys.of(tenantId, invoice);
    }

    @Override
    public CanonicalText canonicalFields() {
        return EventCodec.common(this).field("invoice.source", invoice.source()).field("invoice.ref", invoice.ref());
    }
}
