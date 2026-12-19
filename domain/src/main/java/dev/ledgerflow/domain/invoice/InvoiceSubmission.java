package dev.ledgerflow.domain.invoice;

import dev.ledgerflow.domain.common.CanonicalText;
import dev.ledgerflow.domain.common.Identifiers;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.money.Money;
import java.time.Instant;
import java.util.Objects;

/**
 * An invoice creation request as submitted. Its identity is (tenant, source, externalRef); a retry
 * with the same identity is idempotent when every field is identical and a conflict otherwise.
 *
 * @param dueAt optional due date; null when the producer gave none
 */
public record InvoiceSubmission(
        TenantId tenantId,
        String source,
        String externalRef,
        Money amount,
        Instant issuedAt,
        Instant dueAt) {

    public InvoiceSubmission {
        Objects.requireNonNull(tenantId, "tenantId");
        Identifiers.requireSource(source);
        Identifiers.requireReference("externalRef", externalRef);
        Objects.requireNonNull(amount, "amount");
        CanonicalText.requireCanonicalInstant("issuedAt", issuedAt);
        if (dueAt != null) {
            CanonicalText.requireCanonicalInstant("dueAt", dueAt);
            if (dueAt.isBefore(issuedAt)) {
                throw new IllegalArgumentException("dueAt must not be before issuedAt");
            }
        }
        if (!amount.isPositive()) {
            throw new IllegalArgumentException("invoice amount must be positive");
        }
    }

    /** The reference a payment uses to name this invoice. */
    public InvoiceReference reference() {
        return InvoiceReference.qualified(source, externalRef);
    }
}
