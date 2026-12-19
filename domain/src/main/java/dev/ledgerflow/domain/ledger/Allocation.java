package dev.ledgerflow.domain.ledger;

import dev.ledgerflow.domain.common.Identifiers;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.common.Timestamps;
import dev.ledgerflow.domain.money.Money;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Application of part or all of a payment to one invoice, within one tenant. Immutable once stored.
 * The database guarantees allocation totals equal the invoice and payment counters at commit.
 *
 * @param operationKey idempotency key of this allocation; unique per tenant
 */
public record Allocation(
        UUID id,
        TenantId tenantId,
        UUID paymentId,
        UUID invoiceId,
        Money amount,
        String operationKey,
        Instant createdAt) {

    public Allocation {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(tenantId, "tenantId");
        Objects.requireNonNull(paymentId, "paymentId");
        Objects.requireNonNull(invoiceId, "invoiceId");
        Objects.requireNonNull(amount, "amount");
        Identifiers.requireOperationKey(operationKey);
        Timestamps.requireMicros("createdAt", createdAt);
        if (!amount.isPositive()) {
            throw new IllegalArgumentException("allocation amount must be positive");
        }
    }
}
