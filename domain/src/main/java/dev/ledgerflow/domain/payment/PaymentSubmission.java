package dev.ledgerflow.domain.payment;

import dev.ledgerflow.domain.common.Identifiers;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.common.Timestamps;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.money.Money;
import java.time.Instant;
import java.util.Objects;

/**
 * A {@code payment.received} event exactly as a producer submitted it, before receipt.
 *
 * <p>It carries two identities that are never mixed:
 * <ul>
 *   <li>transport event identity: (tenant, source, eventId), one per delivery</li>
 *   <li>business payment identity: (tenant, source, paymentRef), one per payment</li>
 * </ul>
 * The receipt time is not part of the submission: the ingesting service assigns it.
 *
 * @param schemaVersion version of the event envelope; only {@link #SCHEMA_VERSION_1} is supported
 * @param invoiceRef    invoice the producer says this pays; null when none was given
 * @param occurredAt    when the payment happened at the provider, at most microsecond precision
 */
public record PaymentSubmission(
        TenantId tenantId,
        String source,
        String eventId,
        int schemaVersion,
        String paymentRef,
        InvoiceReference invoiceRef,
        Money amount,
        Instant occurredAt) {

    public static final int SCHEMA_VERSION_1 = 1;
    public static final String TYPE = "payment.received";

    /** Canonical timestamps are rendered with a four-digit year; PostgreSQL agrees on this range. */
    static final Instant EARLIEST = Instant.parse("1970-01-01T00:00:00Z");
    static final Instant LATEST = Instant.parse("9999-12-31T23:59:59.999999Z");

    public PaymentSubmission {
        Objects.requireNonNull(tenantId, "tenantId");
        Identifiers.requireSource(source);
        Identifiers.requireReference("eventId", eventId);
        Identifiers.requireReference("paymentRef", paymentRef);
        Objects.requireNonNull(amount, "amount");
        Timestamps.requireMicros("occurredAt", occurredAt);
        if (schemaVersion != SCHEMA_VERSION_1) {
            throw new IllegalArgumentException("unsupported payment event schema version " + schemaVersion);
        }
        if (!amount.isPositive()) {
            throw new IllegalArgumentException("payment amount must be positive");
        }
        if (occurredAt.isBefore(EARLIEST) || occurredAt.isAfter(LATEST)) {
            throw new IllegalArgumentException("occurredAt must be between " + EARLIEST + " and " + LATEST);
        }
    }

    public static PaymentSubmission v1(TenantId tenantId, String source, String eventId, String paymentRef,
                                       InvoiceReference invoiceRef, Money amount, Instant occurredAt) {
        return new PaymentSubmission(tenantId, source, eventId, SCHEMA_VERSION_1, paymentRef, invoiceRef, amount,
                occurredAt);
    }

    /** The same delivery under another transport event id (a redelivery of the same business payment). */
    public PaymentSubmission withEventId(String otherEventId) {
        return new PaymentSubmission(tenantId, source, otherEventId, schemaVersion, paymentRef, invoiceRef, amount,
                occurredAt);
    }
}
