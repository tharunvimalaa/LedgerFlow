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

    private static PaymentSubmission submission(InvoiceReference invoiceRef) {
        return PaymentSubmission.v1(TENANT, "ledgersim", "evt-1", "pay-1", invoiceRef, usd(100), T0);
    }

    @Test
    void eventStartsReceivedAndResolvesOnce() {
        PaymentEvent e = PaymentEvent.received(Ids.newId(), submission(REF), T0.plusSeconds(1));
        assertThat(e.status()).isEqualTo(PaymentEventStatus.RECEIVED);
        assertThat(e.paymentId()).isNull();
        assertThat(e.resultCode()).isNull();
        assertThat(e.hashVersion()).isEqualTo(PaymentCanonicalForm.CURRENT_VERSION);

        PaymentEvent done = e.resolved(PaymentEventStatus.PROCESSED, ID, Ids.newId());
        assertThat(done.status()).isEqualTo(PaymentEventStatus.PROCESSED);
        assertThat(done.resultCode()).isEqualTo("PAYMENT_ACCEPTED");
        assertThatThrownBy(() -> done.resolved(PaymentEventStatus.DUPLICATE_PAYMENT, ID, null))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void resolvedEventRequiresPaymentAndJournalAsTheStatusDemands() {
        PaymentEvent e = PaymentEvent.received(Ids.newId(), submission(null), T0);
        assertThatThrownBy(() -> e.resolved(PaymentEventStatus.PROCESSED, null, Ids.newId()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> e.resolved(PaymentEventStatus.PROCESSED, ID, null))
                .as("an accepted delivery always has its receipt journal").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> e.resolved(PaymentEventStatus.DUPLICATE_PAYMENT, ID, Ids.newId()))
                .as("a duplicate never posts").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> e.resolved(PaymentEventStatus.CONFLICT, null, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> e.resolved(PaymentEventStatus.RECEIVED, ID, null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void eventHashesAreRecomputedAndNeverTrusted() {
        PaymentEvent e = PaymentEvent.received(Ids.newId(), submission(REF), T0);
        assertThatThrownBy(() -> new PaymentEvent(e.id(), e.submission(), e.receivedAt(), 1, HASH, e.businessHash(),
                PaymentEventStatus.RECEIVED, null, null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("eventHash");
        assertThatThrownBy(() -> new PaymentEvent(e.id(), e.submission(), e.receivedAt(), 1, e.eventHash(), HASH,
                PaymentEventStatus.RECEIVED, null, null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("businessHash");
        assertThatThrownBy(() -> new PaymentEvent(e.id(), e.submission(), e.receivedAt(), 2, e.eventHash(),
                e.businessHash(), PaymentEventStatus.RECEIVED, null, null))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("hash version");
    }

    @Test
    void conflictEvidenceMustDescribeARealDifference() {
        PaymentEvent original = PaymentEvent.received(Ids.newId(), submission(REF), T0);
        PaymentEvent sameAgain = PaymentEvent.received(Ids.newId(), submission(REF), T0.plusSeconds(5));
        assertThatThrownBy(() -> new PaymentIngestConflict(Ids.newId(), PaymentIngestConflict.Kind.EVENT_ID_REUSED,
                sameAgain, original.eventHash(), original.id(), null, ID, T0))
                .as("an identical event is a replay").isInstanceOf(IllegalArgumentException.class);
        PaymentEvent stored = sameAgain.resolved(PaymentEventStatus.CONFLICT, ID, null);
        assertThatThrownBy(() -> new PaymentIngestConflict(Ids.newId(), PaymentIngestConflict.Kind.PAYMENT_REF_REUSED,
                stored, original.businessHash(), null, stored.id(), ID, T0))
                .as("identical business fields are a duplicate").isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new PaymentIngestConflict(Ids.newId(), PaymentIngestConflict.Kind.PAYMENT_REF_REUSED,
                stored, HASH, original.id(), null, ID, T0))
                .as("links must match the kind").isInstanceOf(IllegalArgumentException.class);
        assertThat(PaymentIngestConflict.Kind.EVENT_ID_REUSED.reviewReason().name()).isEqualTo("EVENT_ID_CONFLICT");
        assertThat(PaymentIngestConflict.Kind.PAYMENT_REF_REUSED.reviewReason().name()).isEqualTo("CONFLICTING_DUPLICATE");
    }
}
