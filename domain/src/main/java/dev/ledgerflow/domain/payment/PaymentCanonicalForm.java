package dev.ledgerflow.domain.payment;

import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.common.Timestamps;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.money.Money;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/**
 * Deterministic, versioned canonical forms of a payment event, and their SHA-256 hashes (ADR-0006).
 *
 * <p>Two hashes, for the two identities:
 * <ul>
 *   <li><b>business hash</b>: every immutable business field of the payment (tenant, source,
 *       paymentRef, invoice source and reference, amount, currency, occurredAt). It excludes the
 *       transport identity (eventId), the envelope (type, schemaVersion) and the receipt time, so the
 *       same payment delivered under another event id has the same business hash.</li>
 *   <li><b>event hash</b>: the whole submitted event: the envelope, the eventId and every business field.
 *       It excludes only the receipt time, which the receiver assigns.</li>
 * </ul>
 *
 * <p>Canonical form, version 1. The text is UTF-8; each line ends with {@code \n}:
 * <pre>
 *   ledgerflow.payment            (or ledgerflow.payment-event for the event hash)
 *   v=1
 *   name=&lt;field&gt;                 one line per field, in a fixed order
 * </pre>
 * A field is {@code ~} when null, otherwise {@code <UTF-8 byte length>:<value>}. The length prefix
 * makes field boundaries unambiguous, and {@code ~} is distinct from every non-null value
 * (a non-null value always starts with a digit). Amounts are decimal minor units without leading
 * zeros. Timestamps are UTC with exactly six fractional digits, {@code 2026-01-01T10:00:00.000000Z},
 * so equal instants always render identically whatever offset or precision they were parsed from.
 *
 * <p>A hash version is stored with every hash. Changing anything in this class that changes an
 * output requires a new version, an ADR and a migration; the golden vectors in the tests pin v1.
 * {@code BusinessPostingAudit} recomputes v1 in SQL, independently of this class.
 */
public final class PaymentCanonicalForm {

    public static final int V1 = 1;
    public static final int CURRENT_VERSION = V1;

    private static final DateTimeFormatter TIMESTAMP =
            DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSSSSS'Z'").withZone(ZoneOffset.UTC);

    private PaymentCanonicalForm() {
    }

    public static String businessCanonical(int version, PaymentSubmission s) {
        return business(version, s.tenantId(), s.source(), s.paymentRef(), s.invoiceRef(), s.amount(), s.occurredAt());
    }

    /** The business canonical form of a stored payment: comparable with that of any submission. */
    public static String businessCanonical(int version, Payment p) {
        return business(version, p.tenantId(), p.source(), p.paymentRef(), p.invoiceRef(), p.amount(), p.occurredAt());
    }

    public static PayloadHash businessHash(int version, PaymentSubmission s) {
        return PayloadHash.sha256(businessCanonical(version, s));
    }

    public static PayloadHash businessHash(int version, Payment p) {
        return PayloadHash.sha256(businessCanonical(version, p));
    }

    public static String eventCanonical(int version, PaymentSubmission s) {
        requireSupported(version);
        return new Builder("ledgerflow.payment-event", version)
                .field("type", PaymentSubmission.TYPE)
                .field("schema_version", Integer.toString(s.schemaVersion()))
                .field("tenant_id", s.tenantId().value())
                .field("source", s.source())
                .field("event_id", s.eventId())
                .field("payment_ref", s.paymentRef())
                .field("invoice_source", s.invoiceRef() == null ? null : s.invoiceRef().source())
                .field("invoice_ref", s.invoiceRef() == null ? null : s.invoiceRef().externalRef())
                .field("amount_minor", Long.toString(s.amount().amountMinor()))
                .field("currency", s.amount().currency().name())
                .field("occurred_at", timestamp(s.occurredAt()))
                .toString();
    }

    public static PayloadHash eventHash(int version, PaymentSubmission s) {
        return PayloadHash.sha256(eventCanonical(version, s));
    }

    public static boolean isSupported(int version) {
        return version == V1;
    }

    private static String business(int version, TenantId tenant, String source, String paymentRef,
                                   InvoiceReference invoiceRef, Money amount, Instant occurredAt) {
        requireSupported(version);
        return new Builder("ledgerflow.payment", version)
                .field("tenant_id", tenant.value())
                .field("source", source)
                .field("payment_ref", paymentRef)
                .field("invoice_source", invoiceRef == null ? null : invoiceRef.source())
                .field("invoice_ref", invoiceRef == null ? null : invoiceRef.externalRef())
                .field("amount_minor", Long.toString(amount.amountMinor()))
                .field("currency", amount.currency().name())
                .field("occurred_at", timestamp(occurredAt))
                .toString();
    }

    /** UTC, exactly six fractional digits. Sub-microsecond values are rejected, never truncated. */
    static String timestamp(Instant instant) {
        Timestamps.requireMicros("timestamp", instant);
        if (instant.isBefore(PaymentSubmission.EARLIEST) || instant.isAfter(PaymentSubmission.LATEST)) {
            throw new IllegalArgumentException("timestamp outside the canonical range: " + instant);
        }
        return TIMESTAMP.format(instant);
    }

    private static void requireSupported(int version) {
        if (!isSupported(version)) {
            throw new IllegalArgumentException("unsupported canonical hash version " + version);
        }
    }

    private static final class Builder {
        private final StringBuilder out = new StringBuilder(256);

        Builder(String domain, int version) {
            out.append(domain).append('\n').append("v=").append(version).append('\n');
        }

        Builder field(String name, String value) {
            out.append(name).append('=');
            if (value == null) {
                out.append('~');
            } else {
                out.append(value.getBytes(StandardCharsets.UTF_8).length).append(':').append(value);
            }
            out.append('\n');
            return this;
        }

        @Override
        public String toString() {
            return out.toString();
        }
    }
}
