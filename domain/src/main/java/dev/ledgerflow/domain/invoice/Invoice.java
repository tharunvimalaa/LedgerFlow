package dev.ledgerflow.domain.invoice;

import dev.ledgerflow.domain.common.Identifiers;
import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.common.Timestamps;
import dev.ledgerflow.domain.money.Money;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * An issued invoice. Identity is (tenant, source, externalRef). Amount and identity never change;
 * only the allocated total grows, and the status is always derived from it.
 *
 * @param payloadHash hash of the canonical creation request, used to detect conflicting replays
 * @param version     optimistic version, incremented on every allocation
 */
public record Invoice(
        UUID id,
        TenantId tenantId,
        String source,
        String externalRef,
        Money amount,
        Instant issuedAt,
        Instant dueAt,
        Money allocated,
        InvoiceStatus status,
        long version,
        PayloadHash payloadHash) {

    public Invoice {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(tenantId, "tenantId");
        Identifiers.requireSource(source);
        Identifiers.requireReference("externalRef", externalRef);
        Objects.requireNonNull(amount, "amount");
        Objects.requireNonNull(allocated, "allocated");
        Objects.requireNonNull(status, "status");
        Objects.requireNonNull(payloadHash, "payloadHash");
        Timestamps.requireMicros("issuedAt", issuedAt);
        Timestamps.optionalMicros("dueAt", dueAt);
        if (!amount.isPositive()) {
            throw new IllegalArgumentException("invoice amount must be positive");
        }
        if (allocated.isNegative() || allocated.compareTo(amount) > 0) {
            throw new IllegalArgumentException("allocated must be between 0 and amount");
        }
        if (status != InvoiceStatus.derive(allocated, amount)) {
            throw new IllegalArgumentException("status " + status + " inconsistent with allocated " + allocated.amountMinor());
        }
        if (dueAt != null && dueAt.isBefore(issuedAt)) {
            throw new IllegalArgumentException("dueAt must not be before issuedAt");
        }
        if (version < 0) {
            throw new IllegalArgumentException("version must be non-negative");
        }
    }

    /** A newly issued invoice: nothing allocated yet. */
    public static Invoice issue(UUID id, TenantId tenantId, String source, String externalRef, Money amount,
                                Instant issuedAt, Instant dueAt, PayloadHash payloadHash) {
        return new Invoice(id, tenantId, source, externalRef, amount, issuedAt, dueAt,
                Money.zero(amount.currency()), InvoiceStatus.OPEN, 0, payloadHash);
    }

    public Money outstanding() {
        return amount.minus(allocated);
    }

    public Optional<Instant> dueAtOptional() {
        return Optional.ofNullable(dueAt);
    }

    /**
     * Returns the invoice after applying {@code applied}. Rejects non-positive amounts and anything
     * above the outstanding balance: the caller decides how much to apply, the invoice guards bounds.
     */
    public Invoice withAllocation(Money applied) {
        if (!applied.isPositive()) {
            throw new IllegalArgumentException("applied amount must be positive");
        }
        if (applied.compareTo(outstanding()) > 0) {
            throw new IllegalArgumentException("applied " + applied.amountMinor()
                    + " exceeds outstanding " + outstanding().amountMinor());
        }
        Money newAllocated = allocated.plus(applied);
        return new Invoice(id, tenantId, source, externalRef, amount, issuedAt, dueAt, newAllocated,
                InvoiceStatus.derive(newAllocated, amount), Math.addExact(version, 1), payloadHash);
    }
}
