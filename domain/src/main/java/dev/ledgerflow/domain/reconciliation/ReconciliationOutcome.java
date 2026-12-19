package dev.ledgerflow.domain.reconciliation;

import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceStatus;
import dev.ledgerflow.domain.money.Money;
import dev.ledgerflow.domain.payment.ReconciliationState;
import java.util.Objects;
import java.util.UUID;

/**
 * Result of reconciling one payment (1D). Exhaustive: callers switch over every case.
 * {@link #code()} is a stable outcome code for results and logs.
 */
public sealed interface ReconciliationOutcome {

    UUID paymentId();

    String code();

    /**
     * Money was applied to exactly one invoice. {@code residual} is what stayed unapplied
     * (positive means overpayment, which also opens an OVERPAYMENT issue).
     */
    record Matched(UUID paymentId, UUID invoiceId, Money applied, Money residual, InvoiceStatus invoiceStatus)
            implements ReconciliationOutcome {
        public Matched {
            Objects.requireNonNull(paymentId, "paymentId");
            Objects.requireNonNull(invoiceId, "invoiceId");
            Objects.requireNonNull(invoiceStatus, "invoiceStatus");
            if (!applied.isPositive()) {
                throw new IllegalArgumentException("applied must be positive");
            }
            if (residual.isNegative()) {
                throw new IllegalArgumentException("residual must not be negative");
            }
        }

        @Override
        public String code() {
            return residual.isPositive() ? "MATCHED_WITH_RESIDUAL" : "MATCHED";
        }
    }

    /** The referenced invoice does not exist yet; the payment waits and is matched when it arrives. */
    record AwaitingInvoice(UUID paymentId, InvoiceReference invoiceRef) implements ReconciliationOutcome {
        public AwaitingInvoice {
            Objects.requireNonNull(paymentId, "paymentId");
            Objects.requireNonNull(invoiceRef, "invoiceRef");
            if (!invoiceRef.isQualified()) {
                throw new IllegalArgumentException("only a source-qualified reference can await an invoice");
            }
        }

        @Override
        public String code() {
            return "AWAITING_INVOICE";
        }
    }

    /** No automatic decision is safe; an issue was opened. */
    record NeedsReview(UUID paymentId, ExceptionReason reason) implements ReconciliationOutcome {
        public NeedsReview {
            Objects.requireNonNull(paymentId, "paymentId");
            Objects.requireNonNull(reason, "reason");
        }

        @Override
        public String code() {
            return "NEEDS_REVIEW_" + reason.name();
        }
    }

    /** The payment was already evaluated to {@code state}; a repeated attempt had no effect. */
    record Unchanged(UUID paymentId, ReconciliationState state)
            implements ReconciliationOutcome {
        public Unchanged {
            Objects.requireNonNull(paymentId, "paymentId");
            Objects.requireNonNull(state, "state");
        }

        @Override
        public String code() {
            return "UNCHANGED_" + state.name();
        }
    }

    /** Identical repeat of an already processed business payment: no new financial effect. */
    record Duplicate(UUID paymentId) implements ReconciliationOutcome {
        public Duplicate {
            Objects.requireNonNull(paymentId, "paymentId");
        }

        @Override
        public String code() {
            return "DUPLICATE";
        }
    }
}
