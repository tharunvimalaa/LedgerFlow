package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.Invoice;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceStatus;
import dev.ledgerflow.domain.payment.Payment;
import dev.ledgerflow.domain.payment.PaymentStatus;
import dev.ledgerflow.domain.payment.ReconciliationState;
import dev.ledgerflow.domain.reconciliation.ReconciliationOutcome;
import dev.ledgerflow.persistence.ReconciliationFaults.Point;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** Crashes between and inside transactions, and the bounded recovery sweep (Stage 1D). */
class ReconciliationRecoveryIT extends ReconciliationTestSupport {

    private PaymentIntake crashingIntake(Point point) {
        return new PaymentIntake(TXM, JDBC, Clock.systemUTC(), crashAt(point));
    }

    private ReconciliationService crashingReconciliation(Point point) {
        return new ReconciliationService(TXM, JDBC, Clock.systemUTC(), crashAt(point));
    }

    // ---- crash after ingestion, before matching ------------------------------------------------

    @Test
    void aCrashAfterIngestionLeavesADurablePendingPaymentThatTheSweepReconciles() {
        TenantId t = tenant();
        issue(t, "inv-1", 10_000);
        assertThatThrownBy(() -> crashingIntake(Point.PAYMENT_INGESTED).receive(paymentSub(t, "pay-1", INV, 10_000)))
                .isInstanceOf(SimulatedCrash.class);

        // The 1C transaction committed: payment and receipt are durable, matching never ran.
        Payment pending = payments.findByIdentity(t, "ledgersim", "pay-1").orElseThrow();
        assertThat(pending.reconciliationState()).isEqualTo(ReconciliationState.PENDING_EVALUATION);
        assertThat(journals(t, "PAYMENT_RECEIVED")).isOne();
        assertThat(count("allocations", t)).isZero();

        ReconciliationService.BatchReport swept = reconciliation.sweep(t, 10);
        assertThat(swept.outcomes()).extracting(ReconciliationOutcome::code).containsExactly("MATCHED");
        assertThat(swept.failures()).isEmpty();
        assertThat(payment(t, pending.id()).reconciliationState()).isEqualTo(ReconciliationState.RECONCILED);
        assertThat(reconciliation.sweep(t, 10).outcomes()).as("nothing left").isEmpty();
    }

    @Test
    void aCrashBeforeAnyInvoiceExistsRecoversToAwaitingInvoice() {
        TenantId t = tenant();
        assertThatThrownBy(() -> crashingIntake(Point.PAYMENT_INGESTED).receive(paymentSub(t, "pay-1", INV, 500)))
                .isInstanceOf(SimulatedCrash.class);
        assertThat(reconciliation.sweep(t, 10).outcomes()).extracting(ReconciliationOutcome::code)
                .containsExactly("AWAITING_INVOICE");
        assertThat(reconciliation.sweep(t, 10).outcomes()).as("waiting without an invoice is not pending work").isEmpty();
        assertThat(issue(t, "inv-1", 500).woken().outcomes()).extracting(ReconciliationOutcome::code)
                .containsExactly("MATCHED");
    }

    @Test
    void aRedeliveryAfterTheCrashAlsoFinishesTheWork() {
        TenantId t = tenant();
        issue(t, "inv-1", 10_000);
        assertThatThrownBy(() -> crashingIntake(Point.PAYMENT_INGESTED).receive(paymentSub(t, "pay-1", INV, 10_000)))
                .isInstanceOf(SimulatedCrash.class);
        PaymentIntake.Result redelivered = intake.receive(paymentSub(t, "pay-1", INV, 10_000));
        assertThat(redelivered.ingestion().replayed()).isTrue();
        assertThat(redelivered.reconciliation().code()).isEqualTo("MATCHED");
    }

    @Test
    void aCrashAfterTheInvoiceCommitsBeforeWakeUpIsRecovered() {
        TenantId t = tenant();
        UUID id = pay(t, "pay-1", INV, 4_000).ingestion().paymentId();
        InvoiceIssuanceService crashing = new InvoiceIssuanceService(TXM, JDBC, Clock.systemUTC(),
                crashAt(Point.INVOICE_COMMITTED));
        assertThatThrownBy(() -> crashing.issue(invoiceSub(t, "inv-1", 10_000))).isInstanceOf(SimulatedCrash.class);

        assertThat(invoice(t, "inv-1").status()).as("the invoice committed").isEqualTo(InvoiceStatus.OPEN);
        assertThat(payment(t, id).reconciliationState()).isEqualTo(ReconciliationState.AWAITING_INVOICE);

        ReconciliationService.BatchReport swept = reconciliation.sweep(t, 10);
        assertThat(swept.outcomes()).extracting(ReconciliationOutcome::code).containsExactly("MATCHED");
        assertThat(payment(t, id).reconciliationState()).isEqualTo(ReconciliationState.RECONCILED);
    }

    @Test
    void retryingTheInvoiceAfterThatCrashAlsoWakesThePayment() {
        TenantId t = tenant();
        UUID id = pay(t, "pay-1", INV, 4_000).ingestion().paymentId();
        InvoiceIssuanceService crashing = new InvoiceIssuanceService(TXM, JDBC, Clock.systemUTC(),
                crashAt(Point.INVOICE_COMMITTED));
        assertThatThrownBy(() -> crashing.issue(invoiceSub(t, "inv-1", 10_000))).isInstanceOf(SimulatedCrash.class);

        InvoiceIssuanceService.Result retry = issue(t, "inv-1", 10_000);
        assertThat(retry.outcome()).isEqualTo(InvoiceIssuanceService.Outcome.REPLAYED);
        assertThat(retry.woken().outcomes()).extracting(ReconciliationOutcome::paymentId).containsExactly(id);
    }

    // ---- rollback inside a reconciliation transaction ------------------------------------------

    @ParameterizedTest
    @EnumSource(value = Point.class, names = {"LOCKS_HELD", "ALLOCATION_INSERTED", "COUNTERS_UPDATED", "JOURNAL_POSTED",
            "BEFORE_COMMIT"})
    void aCrashMidAllocationRollsEverythingBack(Point point) {
        TenantId t = tenant();
        Invoice inv = issue(t, "inv-1", 10_000).invoice();
        UUID id = ingestOnly(t, "pay-1", INV, 12_000); // overpayment: allocation, counters, journal and review item
        List<Long> before = footprint(t);
        Payment unchanged = payment(t, id);

        assertThatThrownBy(() -> crashingReconciliation(point).reconcile(t, id)).isInstanceOf(SimulatedCrash.class);

        assertThat(footprint(t)).as("no row, version or journal survived the rollback").isEqualTo(before);
        assertThat(payment(t, id)).isEqualTo(unchanged);
        assertThat(invoice(t, "inv-1")).isEqualTo(inv);
        assertThat(count("allocations", t)).isZero();
        assertThat(journals(t, "ALLOCATION")).isZero();
        assertThat(count("reconciliation_exceptions", t)).isZero();

        // The durable pending state is intact, so the next attempt does the whole job once.
        ReconciliationOutcome retried = reconciliation.reconcile(t, id);
        assertThat(retried.code()).isEqualTo("MATCHED_WITH_RESIDUAL");
        assertThat(payment(t, id).unapplied()).isEqualTo(usd(2_000));
        assertThat(payment(t, id).status()).isEqualTo(PaymentStatus.PARTIALLY_APPLIED);
        assertThat(count("reconciliation_exceptions", t)).isOne();
    }

    @Test
    void aCrashBeforeCommittingAReviewDecisionRollsItBack() {
        TenantId t = tenant();
        UUID id = ingestOnly(t, "pay-1", null, 100);
        assertThatThrownBy(() -> crashingReconciliation(Point.BEFORE_COMMIT).reconcile(t, id))
                .isInstanceOf(SimulatedCrash.class);
        assertThat(payment(t, id).reconciliationState()).isEqualTo(ReconciliationState.PENDING_EVALUATION);
        assertThat(count("reconciliation_exceptions", t)).isZero();
        assertThat(reconciliation.sweep(t, 5).outcomes()).extracting(ReconciliationOutcome::code)
                .containsExactly("NEEDS_REVIEW_MISSING_REFERENCE");
    }

    // ---- the sweep -----------------------------------------------------------------------------

    @Test
    void theSweepIsBoundedAndWorksOldestFirst() {
        TenantId t = tenant();
        issue(t, "inv-1", 100_000);
        List<UUID> pending = new ArrayList<>();
        for (int i = 6; i >= 0; i--) { // ingested newest first
            pending.add(0, ingestOnly(paymentSub(t, "pay-" + i, INV, 100, T0.plusSeconds(i))));
        }

        ReconciliationService.BatchReport first = reconciliation.sweep(t, 3);
        assertThat(first.outcomes()).extracting(ReconciliationOutcome::paymentId).containsExactlyElementsOf(pending.subList(0, 3));
        assertThat(first.limitReached()).isTrue();
        assertThat(payment(t, pending.get(3)).reconciliationState()).isEqualTo(ReconciliationState.PENDING_EVALUATION);

        ReconciliationService.BatchReport second = reconciliation.sweep(t, 3);
        assertThat(second.outcomes()).extracting(ReconciliationOutcome::paymentId).containsExactlyElementsOf(pending.subList(3, 6));
        ReconciliationService.BatchReport third = reconciliation.sweep(t, 3);
        assertThat(third.outcomes()).extracting(ReconciliationOutcome::paymentId).containsExactly(pending.get(6));
        assertThat(third.limitReached()).isFalse();
        assertThat(reconciliation.sweep(t, 3).outcomes()).isEmpty();
        assertThat(invoice(t, "inv-1").allocated()).isEqualTo(usd(700));
    }

    @Test
    void theSweepOnlyPicksUpWaitingPaymentsWhoseInvoiceNowExists() {
        TenantId t = tenant();
        UUID stillWaiting = pay(t, "pay-1", InvoiceReference.qualified("billing", "never-issued"), 100).ingestion().paymentId();
        assertThat(reconciliation.sweep(t, 10).outcomes()).isEmpty();
        assertThat(payment(t, stillWaiting).reconciliationState()).isEqualTo(ReconciliationState.AWAITING_INVOICE);
    }
}
