package dev.ledgerflow.domain.invoice;

import dev.ledgerflow.domain.common.CanonicalText;
import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.money.Money;
import java.time.Instant;

/**
 * Canonical form of an invoice and its SHA-256 hash (ADR-0007), built with {@link CanonicalText}:
 * <pre>
 *   ledgerflow.invoice
 *   v=1
 *   tenant_id=, source=, external_ref=, amount_minor=, currency=, issued_at=, due_at=   (one line each)
 * </pre>
 * Every field of the creation request is immutable and included; {@code due_at} is {@code ~} when
 * absent. Stored in {@code invoices.payload_hash}. Recomputed in SQL by {@code BusinessPostingAudit}.
 */
public final class InvoiceCanonicalForm {

    public static final int V1 = 1;
    public static final int CURRENT_VERSION = V1;

    private InvoiceCanonicalForm() {
    }

    public static String canonical(int version, InvoiceSubmission s) {
        return canonical(version, s.tenantId(), s.source(), s.externalRef(), s.amount(), s.issuedAt(), s.dueAt());
    }

    /** The canonical form of a stored invoice: comparable with that of any submission. */
    public static String canonical(int version, Invoice i) {
        return canonical(version, i.tenantId(), i.source(), i.externalRef(), i.amount(), i.issuedAt(), i.dueAt());
    }

    public static PayloadHash hash(int version, InvoiceSubmission s) {
        return PayloadHash.sha256(canonical(version, s));
    }

    public static PayloadHash hash(int version, Invoice i) {
        return PayloadHash.sha256(canonical(version, i));
    }

    private static String canonical(int version, TenantId tenant, String source, String externalRef, Money amount,
                                    Instant issuedAt, Instant dueAt) {
        if (version != V1) {
            throw new IllegalArgumentException("unsupported canonical hash version " + version);
        }
        return CanonicalText.begin("ledgerflow.invoice", version)
                .field("tenant_id", tenant.value())
                .field("source", source)
                .field("external_ref", externalRef)
                .field("amount_minor", Long.toString(amount.amountMinor()))
                .field("currency", amount.currency().name())
                .field("issued_at", CanonicalText.timestamp(issuedAt))
                .field("due_at", CanonicalText.timestamp(dueAt))
                .build();
    }
}
