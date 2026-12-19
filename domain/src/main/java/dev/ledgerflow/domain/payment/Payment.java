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
 * A business payment, identified by (tenant, source, paymentRef). Several transport events
 * ({@link PaymentEvent}) may describe the same payment; it is posted to the ledger once.
 *
 * @param invoiceRef  invoice the producer says this pays; null if none given. Matched only when qualified.
 * @param payloadHash hash of the canonical business fields (amount, currency, invoiceRef, occurredAt);
 *                    a later event with the same identity but a different hash is a conflict
 */
public record Payment(
        UUID id,
        TenantId tenantId,
        String source,
        String paymentRef,
        InvoiceReference invoiceRef,
        Money amount,
        Money unapplied,
        PaymentStatus status,
        ReconciliationState reconciliationState,
        Instant occurredAt,
        PayloadHash payloadHash,
        long version) {

    public Payment {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(tenantId, "tenantId");
        Identifiers.requireSource(source);
        Identifiers.requireReference("paymentRef", paymentRef);
        Objects.requireNonNull(amount, "amount");
        Objects.requireNonNull(unapplied, "unapplied");
        Objects.requireNonNull(status, "status");
        Objects.requireNonNull(reconciliationState, "reconciliationState");
        Objects.requireNonNull(payloadHash, "payloadHash");
        Timestamps.requireMicros("occurredAt", occurredAt);
        if (!amount.isPositive()) {
            throw new IllegalArgumentException("payment amount must be positive");
        }
        if (unapplied.isNegative() || unapplied.compareTo(amount) > 0) {
            throw new IllegalArgumentException("unapplied must be between 0 and amount");
        }
        if (status != PaymentStatus.derive(unapplied, amount)) {
            throw new IllegalArgumentException("status " + status + " inconsistent with unapplied " + unapplied.amountMinor());
        }
        if (reconciliationState == ReconciliationState.RECONCILED && !unapplied.isZero()) {
            throw new IllegalArgumentException("RECONCILED requires the payment to be fully applied");
        }
        if (reconciliationState == ReconciliationState.AWAITING_INVOICE && (invoiceRef == null || !invoiceRef.isQualified())) {
            throw new IllegalArgumentException("AWAITING_INVOICE requires a source-qualified invoice reference");
        }
        if (version < 0) {
            throw new IllegalArgumentException("version must be non-negative");
        }
    }

    /** A newly received payment: nothing applied, matching not yet run. */
    public static Payment receive(UUID id, TenantId tenantId, String source, String paymentRef, InvoiceReference invoiceRef,
                                  Money amount, Instant occurredAt, PayloadHash payloadHash) {
        return new Payment(id, tenantId, source, paymentRef, invoiceRef, amount, amount, PaymentStatus.UNAPPLIED,
                ReconciliationState.PENDING_EVALUATION, occurredAt, payloadHash, 0);
    }

    public Optional<InvoiceReference> invoiceRefOptional() {
        return Optional.ofNullable(invoiceRef);
    }

    public Money applied() {
        return amount.minus(unapplied);
    }

    /** Returns the payment after applying {@code applied} to an invoice. Never exceeds the unapplied balance. */
    public Payment withApplication(Money applied) {
        if (!applied.isPositive()) {
            throw new IllegalArgumentException("applied amount must be positive");
        }
        if (applied.compareTo(unapplied) > 0) {
            throw new IllegalArgumentException("applied " + applied.amountMinor()
                    + " exceeds unapplied " + unapplied.amountMinor());
        }
        Money remaining = unapplied.minus(applied);
        ReconciliationState state = remaining.isZero() ? ReconciliationState.RECONCILED : reconciliationState;
        return new Payment(id, tenantId, source, paymentRef, invoiceRef, amount, remaining,
                PaymentStatus.derive(remaining, amount), state, occurredAt, payloadHash, Math.addExact(version, 1));
    }

    public Payment withReconciliationState(ReconciliationState state) {
        return new Payment(id, tenantId, source, paymentRef, invoiceRef, amount, unapplied, status, state,
                occurredAt, payloadHash, Math.addExact(version, 1));
    }
}
