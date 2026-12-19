package dev.ledgerflow.domain.payment;

import static dev.ledgerflow.domain.Fixtures.HASH;
import static dev.ledgerflow.domain.Fixtures.T0;
import static dev.ledgerflow.domain.Fixtures.TENANT;
import static dev.ledgerflow.domain.Fixtures.usd;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.Ids;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class PaymentTest {

    private static final UUID ID = Ids.newId();

    private static final InvoiceReference REF = InvoiceReference.qualified("billing", "inv-000001");

    private static Payment payment(long amount, InvoiceReference invoiceRef) {
        return Payment.receive(ID, TENANT, "ledgersim", "pay-000001", invoiceRef, usd(amount), T0, HASH);
    }

    @Test
    void newPaymentIsUnappliedAndPendingEvaluation() {
        Payment p = payment(5_000, REF);
        assertThat(p.status()).isEqualTo(PaymentStatus.UNAPPLIED);
        assertThat(p.unapplied()).isEqualTo(usd(5_000));
        assertThat(p.applied()).isEqualTo(usd(0));
        assertThat(p.reconciliationState()).isEqualTo(ReconciliationState.PENDING_EVALUATION);
    }

    @Test
    void fullApplicationReconciles() {
        Payment p = payment(5_000, REF).withApplication(usd(5_000));
        assertThat(p.status()).isEqualTo(PaymentStatus.APPLIED);
        assertThat(p.reconciliationState()).isEqualTo(ReconciliationState.RECONCILED);
        assertThat(p.version()).isEqualTo(1);
    }

    @Test
    void partialApplicationLeavesResidual() {
        Payment p = payment(5_000, REF).withApplication(usd(3_000));
        assertThat(p.status()).isEqualTo(PaymentStatus.PARTIALLY_APPLIED);
        assertThat(p.unapplied()).isEqualTo(usd(2_000));
        assertThat(p.reconciliationState()).isEqualTo(ReconciliationState.PENDING_EVALUATION);
    }

    @Test
    void cannotApplyMoreThanUnapplied() {
        assertThatThrownBy(() -> payment(5_000, REF).withApplication(usd(5_001)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("exceeds unapplied");
    }

    @Test
    void invoiceReferenceIsOptional() {
        assertThat(payment(100, null).invoiceRefOptional()).isEmpty();
    }

    @Test
    void awaitingInvoiceRejectsUnqualifiedReference() {
        Payment unqualified = payment(100, InvoiceReference.unqualified("inv-1"));
        assertThatThrownBy(() -> unqualified.withReconciliationState(ReconciliationState.AWAITING_INVOICE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("source-qualified");
    }

    @Test
    void awaitingInvoiceRequiresReference() {
        assertThatThrownBy(() -> payment(100, null).withReconciliationState(ReconciliationState.AWAITING_INVOICE))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(payment(100, REF).withReconciliationState(ReconciliationState.AWAITING_INVOICE)
                .reconciliationState()).isEqualTo(ReconciliationState.AWAITING_INVOICE);
    }

    @Test
    void reconciledRequiresFullApplication() {
        assertThatThrownBy(() -> payment(100, REF).withReconciliationState(ReconciliationState.RECONCILED))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void amountMustBePositive() {
        assertThatThrownBy(() -> payment(0, REF)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void eventStartsReceivedAndResolvesOnce() {
        PaymentEvent e = PaymentEvent.received(Ids.newId(), TENANT, "ledgersim", "evt-1", "pay-1", REF,
                usd(100), T0, T0.plusSeconds(1), HASH);
        assertThat(e.status()).isEqualTo(PaymentEventStatus.RECEIVED);
        assertThat(e.paymentId()).isNull();

        PaymentEvent done = e.resolved(PaymentEventStatus.PROCESSED, ID, "MATCHED");
        assertThat(done.status()).isEqualTo(PaymentEventStatus.PROCESSED);
        assertThatThrownBy(() -> done.resolved(PaymentEventStatus.DUPLICATE_PAYMENT, ID, "DUPLICATE"))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void resolvedEventRequiresPaymentAndResult() {
        PaymentEvent e = PaymentEvent.received(Ids.newId(), TENANT, "ledgersim", "evt-1", "pay-1", null,
                usd(100), T0, T0, HASH);
        assertThatThrownBy(() -> e.resolved(PaymentEventStatus.PROCESSED, null, "MATCHED"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> e.resolved(PaymentEventStatus.RECEIVED, ID, "X"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
