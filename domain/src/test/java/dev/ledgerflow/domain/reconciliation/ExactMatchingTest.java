package dev.ledgerflow.domain.reconciliation;

import static dev.ledgerflow.domain.Fixtures.HASH;
import static dev.ledgerflow.domain.Fixtures.T0;
import static dev.ledgerflow.domain.Fixtures.TENANT;
import static dev.ledgerflow.domain.Fixtures.usd;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.Ids;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.Invoice;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.payment.Payment;
import dev.ledgerflow.domain.payment.ReconciliationState;
import org.junit.jupiter.api.Test;

class ExactMatchingTest {

    private static final InvoiceReference REF = InvoiceReference.qualified("billing", "inv-1");

    private static Payment payment(InvoiceReference ref, long amount) {
        return Payment.receive(Ids.newId(), TENANT, "ledgersim", "pay-1", ref, usd(amount), T0, HASH);
    }

    private static Invoice invoice(long amount, long alreadyAllocated) {
        Invoice inv = Invoice.issue(Ids.newId(), TENANT, "billing", "inv-1", usd(amount), T0, null, HASH);
        return alreadyAllocated == 0 ? inv : inv.withAllocation(usd(alreadyAllocated));
    }

    @Test
    void exactPaymentAllocatesEverythingWithoutResidual() {
        assertThat(ExactMatching.decide(payment(REF, 100), invoice(100, 0)))
                .isEqualTo(new ExactMatching.Allocate(usd(100), usd(0)));
    }

    @Test
    void partialPaymentAllocatesThePayment() {
        assertThat(ExactMatching.decide(payment(REF, 40), invoice(100, 0)))
                .isEqualTo(new ExactMatching.Allocate(usd(40), usd(0)));
    }

    @Test
    void overpaymentAllocatesTheOutstandingAndKeepsTheResidual() {
        assertThat(ExactMatching.decide(payment(REF, 150), invoice(100, 30)))
                .isEqualTo(new ExactMatching.Allocate(usd(70), usd(80)));
    }

    @Test
    void paymentAgainstAPaidInvoiceAllocatesNothing() {
        assertThat(ExactMatching.decide(payment(REF, 25), invoice(100, 100)))
                .isEqualTo(new ExactMatching.InvoiceAlreadySettled(usd(25)));
    }

    @Test
    void missingAndUnqualifiedReferencesGoToReviewAndNeverMatch() {
        assertThat(ExactMatching.decide(payment(null, 10), null))
                .isEqualTo(new ExactMatching.Review(ExceptionReason.MISSING_REFERENCE));
        assertThat(ExactMatching.decide(payment(InvoiceReference.unqualified("inv-1"), 10), null))
                .isEqualTo(new ExactMatching.Review(ExceptionReason.UNQUALIFIED_REFERENCE));
        // Even if a caller found an invoice with the same bare reference, it must not be matched.
        assertThatThrownBy(() -> ExactMatching.decide(payment(InvoiceReference.unqualified("inv-1"), 10), invoice(100, 0)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void qualifiedReferenceWithoutInvoiceAwaitsIt() {
        assertThat(ExactMatching.decide(payment(REF, 10), null)).isEqualTo(new ExactMatching.Await(REF));
        Payment waiting = payment(REF, 10).withReconciliationState(ReconciliationState.AWAITING_INVOICE);
        assertThat(ExactMatching.decide(waiting, null)).isEqualTo(new ExactMatching.Await(REF));
        assertThat(ExactMatching.decide(waiting, invoice(100, 0))).isEqualTo(new ExactMatching.Allocate(usd(10), usd(0)));
    }

    @Test
    void evaluatedPaymentsAreNeverEvaluatedAgain() {
        Payment reconciled = payment(REF, 100).withApplication(usd(100));
        assertThat(ExactMatching.decide(reconciled, invoice(100, 100)))
                .isEqualTo(new ExactMatching.NoChange(ReconciliationState.RECONCILED));
        Payment review = payment(REF, 150).withApplication(usd(100))
                .withReconciliationState(ReconciliationState.NEEDS_REVIEW);
        assertThat(ExactMatching.decide(review, invoice(100, 100)))
                .isEqualTo(new ExactMatching.NoChange(ReconciliationState.NEEDS_REVIEW));
    }

    @Test
    void anInvoiceOtherThanTheReferencedOneIsRefused() {
        Invoice otherRef = Invoice.issue(Ids.newId(), TENANT, "billing", "inv-2", usd(100), T0, null, HASH);
        Invoice otherSource = Invoice.issue(Ids.newId(), TENANT, "erp", "inv-1", usd(100), T0, null, HASH);
        Invoice otherTenant = Invoice.issue(Ids.newId(), TenantId.of("other-tenant"), "billing", "inv-1", usd(100), T0,
                null, HASH);
        for (Invoice wrong : new Invoice[] {otherRef, otherSource, otherTenant}) {
            assertThatThrownBy(() -> ExactMatching.decide(payment(REF, 10), wrong))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void anUnevaluatedButPartlyAppliedPaymentIsAnInconsistency() {
        Payment odd = payment(REF, 100).withApplication(usd(10));
        assertThatThrownBy(() -> ExactMatching.decide(odd, invoice(100, 0))).isInstanceOf(IllegalStateException.class);
    }
}
