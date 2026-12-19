package dev.ledgerflow.domain.reconciliation;

import dev.ledgerflow.domain.invoice.Invoice;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.money.Money;
import dev.ledgerflow.domain.payment.Payment;
import dev.ledgerflow.domain.payment.ReconciliationState;
import java.util.Objects;

/**
 * Deterministic exact-reference matching rules (ADR-0007). Pure: no I/O, no clock. The caller looks
 * up the invoice by the payment's own source-qualified reference, holding the locks, and applies
 * the decision atomically.
 *
 * <ul>
 *   <li>Only PENDING_EVALUATION and AWAITING_INVOICE payments are evaluated; anything else is unchanged.</li>
 *   <li>No reference → review (MISSING_REFERENCE). Reference without source → review
 *       (UNQUALIFIED_REFERENCE). Nothing is ever guessed.</li>
 *   <li>Qualified reference, invoice not (yet) in this tenant → AWAITING_INVOICE.</li>
 *   <li>Invoice found → allocate min(payment unapplied, invoice outstanding). Any residual stays
 *       unapplied on the payment and goes to review (OVERPAYMENT); it is never discarded. An already
 *       settled invoice gets no allocation and the whole payment goes to review.</li>
 * </ul>
 */
public final class ExactMatching {

    private ExactMatching() {
    }

    public sealed interface Decision {
    }

    /** The payment was already evaluated to a final state; repeated attempts have no effect. */
    public record NoChange(ReconciliationState state) implements Decision {
    }

    /** No automatic match is possible (missing or unqualified reference). */
    public record Review(ExceptionReason reason) implements Decision {
    }

    /** The referenced invoice does not exist yet in this tenant. */
    public record Await(InvoiceReference reference) implements Decision {
    }

    /** Apply {@code amount} (positive) to the invoice; {@code residual} stays unapplied and goes to review if positive. */
    public record Allocate(Money amount, Money residual) implements Decision {
        public Allocate {
            if (!amount.isPositive() || residual.isNegative()) {
                throw new IllegalArgumentException("allocate a positive amount with a non-negative residual");
            }
        }
    }

    /** The invoice is already fully paid: nothing is applied, the whole payment goes to review. */
    public record InvoiceAlreadySettled(Money residual) implements Decision {
    }

    /**
     * @param invoice the invoice named by {@code payment}'s qualified reference in the same tenant,
     *                or null if none exists. Must be the locked, current row.
     */
    public static Decision decide(Payment payment, Invoice invoice) {
        Objects.requireNonNull(payment, "payment");
        ReconciliationState state = payment.reconciliationState();
        if (state != ReconciliationState.PENDING_EVALUATION && state != ReconciliationState.AWAITING_INVOICE) {
            return new NoChange(state);
        }
        if (!payment.unapplied().equals(payment.amount())) {
            throw new IllegalStateException("payment " + payment.id() + " is unevaluated but already partly applied");
        }
        InvoiceReference ref = payment.invoiceRef();
        if (ref == null) {
            requireNoInvoice(invoice);
            return new Review(ExceptionReason.MISSING_REFERENCE);
        }
        if (!ref.isQualified()) {
            requireNoInvoice(invoice);
            return new Review(ExceptionReason.UNQUALIFIED_REFERENCE);
        }
        if (invoice == null) {
            return new Await(ref);
        }
        if (!invoice.tenantId().equals(payment.tenantId()) || !invoice.source().equals(ref.source())
                || !invoice.externalRef().equals(ref.externalRef())) {
            throw new IllegalArgumentException("invoice " + invoice.id() + " is not the one payment "
                    + payment.id() + " references (" + ref + ")");
        }
        if (invoice.amount().currency() != payment.amount().currency()) {
            throw new IllegalArgumentException("currency mismatch between payment and invoice");
        }
        Money amount = Money.min(payment.unapplied(), invoice.outstanding());
        if (!amount.isPositive()) {
            return new InvoiceAlreadySettled(payment.unapplied());
        }
        return new Allocate(amount, payment.unapplied().minus(amount));
    }

    private static void requireNoInvoice(Invoice invoice) {
        if (invoice != null) {
            throw new IllegalArgumentException("a payment without a qualified reference cannot be matched to an invoice");
        }
    }
}
