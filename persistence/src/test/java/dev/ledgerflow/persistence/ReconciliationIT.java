package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.Invoice;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceStatus;
import dev.ledgerflow.domain.ledger.Allocation;
import dev.ledgerflow.domain.ledger.OperationKeys;
import dev.ledgerflow.domain.payment.Payment;
import dev.ledgerflow.domain.payment.PaymentStatus;
import dev.ledgerflow.domain.payment.ReconciliationState;
import dev.ledgerflow.domain.reconciliation.ExceptionReason;
import dev.ledgerflow.domain.reconciliation.ReconciliationIssue;
import dev.ledgerflow.domain.reconciliation.ReconciliationOutcome;
import java.math.BigInteger;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Exact-reference reconciliation and allocation, one case at a time (Stage 1D). */
class ReconciliationIT extends ReconciliationTestSupport {

    private static BigInteger big(long v) {
        return BigInteger.valueOf(v);
    }

    private void assertBalances(TenantId t, long receivable, long unapplied) {
        assertThat(balance(t, "ACCOUNTS_RECEIVABLE")).as("AR").isEqualTo(big(receivable));
        assertThat(balance(t, "UNAPPLIED_RECEIPTS").negate()).as("unapplied receipts").isEqualTo(big(unapplied));
    }

    // ---- matching cases -----------------------------------------------------------------------

    @Test
    void exactPaymentSettlesTheInvoice() {
        TenantId t = tenant();
        Invoice inv = issue(t, "inv-1", 10_000).invoice();
        PaymentIntake.Result r = pay(t, "pay-1", INV, 10_000);

        assertThat(r.reconciliation()).isEqualTo(new ReconciliationOutcome.Matched(r.ingestion().paymentId(), inv.id(),
                usd(10_000), usd(0), InvoiceStatus.PAID));
        assertThat(r.reconciliation().code()).isEqualTo("MATCHED");
        Payment p = payment(t, r.ingestion().paymentId());
        assertThat(p.reconciliationState()).isEqualTo(ReconciliationState.RECONCILED);
        assertThat(p.status()).isEqualTo(PaymentStatus.APPLIED);
        assertThat(p.unapplied()).isEqualTo(usd(0));
        assertThat(invoice(t, "inv-1").status()).isEqualTo(InvoiceStatus.PAID);

        List<Allocation> rows = allocationsOf(t, p.id());
        assertThat(rows).singleElement().satisfies(a -> {
            assertThat(a.invoiceId()).isEqualTo(inv.id());
            assertThat(a.amount()).isEqualTo(usd(10_000));
            assertThat(a.operationKey()).isEqualTo(OperationKeys.allocation(p.id(), inv.id()));
        });
        assertThat(journals(t, "ALLOCATION")).isOne();
        assertThat(openIssues(t, p.id())).isEmpty();
        assertBalances(t, 0, 0);
    }

    @Test
    void partialPaymentLeavesTheRestOutstanding() {
        TenantId t = tenant();
        issue(t, "inv-1", 10_000);
        PaymentIntake.Result r = pay(t, "pay-1", INV, 4_000);

        assertThat(r.reconciliation()).isInstanceOfSatisfying(ReconciliationOutcome.Matched.class, m -> {
            assertThat(m.applied()).isEqualTo(usd(4_000));
            assertThat(m.residual()).isEqualTo(usd(0));
            assertThat(m.invoiceStatus()).isEqualTo(InvoiceStatus.PARTIALLY_PAID);
        });
        Invoice inv = invoice(t, "inv-1");
        assertThat(inv.outstanding()).isEqualTo(usd(6_000));
        assertThat(inv.status()).isEqualTo(InvoiceStatus.PARTIALLY_PAID);
        assertThat(payment(t, r.ingestion().paymentId()).reconciliationState()).isEqualTo(ReconciliationState.RECONCILED);
        assertBalances(t, 6_000, 0);
    }

    @Test
    void multiplePaymentsSettleOneInvoiceTogether() {
        TenantId t = tenant();
        issue(t, "inv-1", 10_000);
        pay(t, "pay-1", INV, 3_000);
        pay(t, "pay-2", INV, 3_000);
        assertThat(invoice(t, "inv-1").status()).isEqualTo(InvoiceStatus.PARTIALLY_PAID);
        PaymentIntake.Result last = pay(t, "pay-3", INV, 4_000);

        assertThat(last.reconciliation().code()).isEqualTo("MATCHED");
        Invoice inv = invoice(t, "inv-1");
        assertThat(inv.status()).isEqualTo(InvoiceStatus.PAID);
        assertThat(allocations.findByInvoice(t, inv.id())).extracting(a -> a.amount().amountMinor())
                .containsExactlyInAnyOrder(3_000L, 3_000L, 4_000L);
        assertThat(journals(t, "ALLOCATION")).isEqualTo(3);
        assertBalances(t, 0, 0);
    }

    @Test
    void overpaymentAppliesTheOutstandingAndKeepsTheResidualUnderReview() {
        TenantId t = tenant();
        Invoice inv = issue(t, "inv-1", 10_000).invoice();
        pay(t, "pay-1", INV, 3_000);
        PaymentIntake.Result r = pay(t, "pay-2", INV, 9_000);

        assertThat(r.reconciliation()).isEqualTo(new ReconciliationOutcome.Matched(r.ingestion().paymentId(), inv.id(),
                usd(7_000), usd(2_000), InvoiceStatus.PAID));
        assertThat(r.reconciliation().code()).isEqualTo("MATCHED_WITH_RESIDUAL");
        Payment p = payment(t, r.ingestion().paymentId());
        assertThat(p.unapplied()).as("residual kept, never discarded").isEqualTo(usd(2_000));
        assertThat(p.status()).isEqualTo(PaymentStatus.PARTIALLY_APPLIED);
        assertThat(p.reconciliationState()).isEqualTo(ReconciliationState.NEEDS_REVIEW);

        assertThat(openIssues(t, p.id())).singleElement().satisfies(issue -> {
            assertThat(issue.reason()).isEqualTo(ExceptionReason.OVERPAYMENT);
            assertThat(issue.invoiceRef()).isEqualTo(INV);
            assertThat(issue.operationKey()).isEqualTo(OperationKeys.review(p.id(), ExceptionReason.OVERPAYMENT));
        });
        assertThat(evidence(t, p.id(), "residual_minor")).isEqualTo("2000");
        assertThat(evidence(t, p.id(), "applied_minor")).isEqualTo("7000");
        assertThat(evidence(t, p.id(), "invoice_outstanding_before_minor")).isEqualTo("7000");
        assertBalances(t, 0, 2_000);
    }

    @Test
    void paymentAgainstAnAlreadyPaidInvoiceIsKeptWholeUnderReview() {
        TenantId t = tenant();
        issue(t, "inv-1", 10_000);
        pay(t, "pay-1", INV, 10_000);
        PaymentIntake.Result r = pay(t, "pay-2", INV, 2_500);

        assertThat(r.reconciliation()).isEqualTo(
                new ReconciliationOutcome.NeedsReview(r.ingestion().paymentId(), ExceptionReason.OVERPAYMENT));
        Payment p = payment(t, r.ingestion().paymentId());
        assertThat(allocationsOf(t, p.id())).isEmpty();
        assertThat(p.unapplied()).isEqualTo(usd(2_500));
        assertThat(p.status()).isEqualTo(PaymentStatus.UNAPPLIED);
        assertThat(p.reconciliationState()).isEqualTo(ReconciliationState.NEEDS_REVIEW);
        assertThat(openIssues(t, p.id())).extracting(ReconciliationIssue::reason).containsExactly(ExceptionReason.OVERPAYMENT);
        assertThat(evidence(t, p.id(), "applied_minor")).isEqualTo("0");
        assertThat(evidence(t, p.id(), "residual_minor")).isEqualTo("2500");
        assertBalances(t, 0, 2_500);
    }

    @Test
    void missingReferenceGoesToReviewEvenWhenInvoicesExist() {
        TenantId t = tenant();
        issue(t, "inv-1", 10_000);
        PaymentIntake.Result r = pay(t, "pay-1", null, 10_000);

        UUID id = r.ingestion().paymentId();
        assertThat(r.reconciliation()).isEqualTo(new ReconciliationOutcome.NeedsReview(id, ExceptionReason.MISSING_REFERENCE));
        assertThat(allocationsOf(t, id)).isEmpty();
        assertThat(payment(t, id).reconciliationState()).isEqualTo(ReconciliationState.NEEDS_REVIEW);
        assertThat(openIssues(t, id)).singleElement().satisfies(i -> {
            assertThat(i.reason()).isEqualTo(ExceptionReason.MISSING_REFERENCE);
            assertThat(i.invoiceRef()).isNull();
        });
        assertBalances(t, 10_000, 10_000);
    }

    @Test
    void unqualifiedReferenceIsNeverGuessedEvenIfOneInvoiceHasThatRef() {
        TenantId t = tenant();
        issue(t, "inv-1", 10_000);
        PaymentIntake.Result r = pay(t, "pay-1", InvoiceReference.unqualified("inv-1"), 10_000);

        UUID id = r.ingestion().paymentId();
        assertThat(r.reconciliation()).isEqualTo(new ReconciliationOutcome.NeedsReview(id, ExceptionReason.UNQUALIFIED_REFERENCE));
        assertThat(allocationsOf(t, id)).isEmpty();
        assertThat(invoice(t, "inv-1").status()).isEqualTo(InvoiceStatus.OPEN);
        assertThat(openIssues(t, id)).singleElement().satisfies(i -> {
            assertThat(i.reason()).isEqualTo(ExceptionReason.UNQUALIFIED_REFERENCE);
            assertThat(i.invoiceRef()).isEqualTo(InvoiceReference.unqualified("inv-1"));
        });
        assertBalances(t, 10_000, 10_000);
    }

    @Test
    void aReferenceFromAnotherSourceDoesNotMatch() {
        TenantId t = tenant();
        issuance.issue(invoiceSub(t, InvoiceReference.qualified("erp", "inv-1"), 10_000));
        PaymentIntake.Result r = pay(t, "pay-1", INV, 10_000);
        assertThat(r.reconciliation()).isEqualTo(new ReconciliationOutcome.AwaitingInvoice(r.ingestion().paymentId(), INV));
        assertBalances(t, 10_000, 10_000);
    }

    // ---- delivery order ------------------------------------------------------------------------

    @Test
    void paymentBeforeInvoiceWaitsAndIsMatchedWhenTheInvoiceArrives() {
        TenantId t = tenant();
        PaymentIntake.Result r = pay(t, "pay-1", INV, 4_000);
        UUID id = r.ingestion().paymentId();
        assertThat(r.reconciliation()).isEqualTo(new ReconciliationOutcome.AwaitingInvoice(id, INV));
        assertThat(payment(t, id).reconciliationState()).isEqualTo(ReconciliationState.AWAITING_INVOICE);
        assertThat(count("allocations", t)).isZero();
        assertThat(openIssues(t, id)).as("waiting is not an exception").isEmpty();

        InvoiceIssuanceService.Result created = issue(t, "inv-1", 10_000);
        assertThat(created.woken().outcomes()).singleElement().isEqualTo(new ReconciliationOutcome.Matched(id,
                created.invoice().id(), usd(4_000), usd(0), InvoiceStatus.PARTIALLY_PAID));
        assertThat(created.woken().failures()).isEmpty();
        assertThat(created.woken().limitReached()).isFalse();
        assertThat(payment(t, id).reconciliationState()).isEqualTo(ReconciliationState.RECONCILED);
        assertBalances(t, 6_000, 0);
    }

    @Test
    void invoiceBeforePaymentMatchesImmediately() {
        TenantId t = tenant();
        InvoiceIssuanceService.Result created = issue(t, "inv-1", 10_000);
        assertThat(created.woken().outcomes()).isEmpty();
        assertThat(pay(t, "pay-1", INV, 10_000).reconciliation().code()).isEqualTo("MATCHED");
        assertBalances(t, 0, 0);
    }

    @Test
    void waitingPaymentsAreWokenOldestFirstSoTheResultIsDeterministic() {
        TenantId t = tenant();
        // Delivered newest first: arrival order must not decide who is paid first.
        UUID late = pay(t, "pay-late", INV, 6_000).ingestion().paymentId();
        intake.receive(paymentSub(t, "pay-mid", INV, 6_000, T0.minusSeconds(60)));
        intake.receive(paymentSub(t, "pay-old", INV, 6_000, T0.minusSeconds(120)));
        UUID mid = payments.findByIdentity(t, "ledgersim", "pay-mid").orElseThrow().id();
        UUID old = payments.findByIdentity(t, "ledgersim", "pay-old").orElseThrow().id();

        InvoiceIssuanceService.Result created = issue(t, "inv-1", 10_000);
        assertThat(created.woken().outcomes()).extracting(ReconciliationOutcome::paymentId).containsExactly(old, mid, late);
        assertThat(created.woken().outcomes()).extracting(ReconciliationOutcome::code)
                .containsExactly("MATCHED", "MATCHED_WITH_RESIDUAL", "NEEDS_REVIEW_OVERPAYMENT");
        assertThat(payment(t, old).unapplied()).isEqualTo(usd(0));
        assertThat(payment(t, mid).unapplied()).isEqualTo(usd(2_000));
        assertThat(payment(t, late).unapplied()).isEqualTo(usd(6_000));
        assertBalances(t, 0, 8_000);
    }

    // ---- idempotency ---------------------------------------------------------------------------

    @Test
    void repeatedReconciliationHasNoFurtherEffect() {
        TenantId t = tenant();
        issue(t, "inv-1", 10_000);
        UUID exact = pay(t, "pay-1", INV, 4_000).ingestion().paymentId();
        UUID over = pay(t, "pay-2", INV, 9_000).ingestion().paymentId();
        UUID missing = pay(t, "pay-3", null, 1_000).ingestion().paymentId();
        List<Long> before = footprint(t);

        for (int i = 0; i < 5; i++) {
            assertThat(reconciliation.reconcile(t, exact))
                    .isEqualTo(new ReconciliationOutcome.Unchanged(exact, ReconciliationState.RECONCILED));
            assertThat(reconciliation.reconcile(t, over))
                    .isEqualTo(new ReconciliationOutcome.Unchanged(over, ReconciliationState.NEEDS_REVIEW));
            assertThat(reconciliation.reconcile(t, missing))
                    .isEqualTo(new ReconciliationOutcome.Unchanged(missing, ReconciliationState.NEEDS_REVIEW));
        }
        assertThat(reconciliation.sweep(t, 10).outcomes()).as("nothing pending").isEmpty();
        assertThat(footprint(t)).as("no row, version or journal changed").isEqualTo(before);
    }

    @Test
    void repeatedEvaluationOfAWaitingPaymentWritesNothing() {
        TenantId t = tenant();
        UUID id = pay(t, "pay-1", INV, 4_000).ingestion().paymentId();
        List<Long> before = footprint(t);
        for (int i = 0; i < 3; i++) {
            assertThat(reconciliation.reconcile(t, id)).isEqualTo(new ReconciliationOutcome.AwaitingInvoice(id, INV));
        }
        assertThat(footprint(t)).isEqualTo(before);
    }

    @Test
    void redeliveringAReconciledPaymentChangesNothing() {
        TenantId t = tenant();
        issue(t, "inv-1", 10_000);
        PaymentIntake.Result first = pay(t, "pay-1", INV, 10_000);
        List<Long> before = footprint(t);

        PaymentIntake.Result replay = intake.receive(paymentSub(t, "pay-1", INV, 10_000));
        assertThat(replay.ingestion().replayed()).isTrue();
        assertThat(replay.reconciliation()).isEqualTo(
                new ReconciliationOutcome.Unchanged(first.ingestion().paymentId(), ReconciliationState.RECONCILED));
        assertThat(footprint(t)).isEqualTo(before);
    }

    @Test
    void reconciliationNeverChangesThePaymentIdentity() {
        TenantId t = tenant();
        issue(t, "inv-1", 10_000);
        UUID id = ingestOnly(t, "pay-1", INV, 12_000);
        Payment before = payment(t, id);
        reconciliation.reconcile(t, id);
        Payment after = payment(t, id);
        assertThat(List.of(after.id(), after.tenantId(), after.source(), after.paymentRef(), after.invoiceRef(),
                after.amount(), after.occurredAt(), after.payloadHash()))
                .isEqualTo(List.of(before.id(), before.tenantId(), before.source(), before.paymentRef(),
                        before.invoiceRef(), before.amount(), before.occurredAt(), before.payloadHash()));
    }

    // ---- tenant isolation and misuse -----------------------------------------------------------

    @Test
    void tenantsNeverMatchEachOther() {
        TenantId a = tenant();
        TenantId b = tenant();
        issue(a, "inv-1", 10_000);
        PaymentIntake.Result inB = pay(b, "pay-1", INV, 10_000);
        assertThat(inB.reconciliation()).as("same source and ref, other tenant")
                .isEqualTo(new ReconciliationOutcome.AwaitingInvoice(inB.ingestion().paymentId(), INV));
        assertThat(invoice(a, "inv-1").status()).isEqualTo(InvoiceStatus.OPEN);

        // Sweeping tenant A must not touch B; B's own invoice then matches only B's payment.
        assertThat(reconciliation.sweep(a, 10).outcomes()).isEmpty();
        InvoiceIssuanceService.Result bInvoice = issue(b, "inv-1", 10_000);
        assertThat(bInvoice.woken().outcomes()).extracting(ReconciliationOutcome::code).containsExactly("MATCHED");
        assertThat(invoice(a, "inv-1").status()).isEqualTo(InvoiceStatus.OPEN);
        assertThat(invoice(b, "inv-1").status()).isEqualTo(InvoiceStatus.PAID);
        assertThat(count("allocations", a)).isZero();
    }

    @Test
    void anotherTenantsPaymentCannotBeReconciled() {
        TenantId a = tenant();
        TenantId b = tenant();
        UUID inA = ingestOnly(a, "pay-1", INV, 100);
        assertThatThrownBy(() -> reconciliation.reconcile(b, inA))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("not found in tenant");
        assertThat(payment(a, inA).reconciliationState()).isEqualTo(ReconciliationState.PENDING_EVALUATION);
        reconciliation.reconcile(a, inA); // leave tenant A fully evaluated
    }

    @Test
    void servicesRefuseToJoinACallersTransaction() {
        TenantId t = tenant();
        UUID id = ingestOnly(t, "pay-1", INV, 100);
        assertThatThrownBy(() -> TX.executeWithoutResult(s -> reconciliation.reconcile(t, id)))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("owns its transactions");
        assertThatThrownBy(() -> TX.executeWithoutResult(s -> reconciliation.sweep(t, 1)))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> TX.executeWithoutResult(s -> issue(t, "inv-1", 100)))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> reconciliation.sweep(t, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThat(reconciliation.reconcile(t, id).code()).isEqualTo("AWAITING_INVOICE");
    }

    private static String evidence(TenantId t, UUID paymentId, String field) {
        return JDBC.sql("""
                SELECT evidence_json ->> :f FROM reconciliation_exceptions
                 WHERE tenant_id = :t AND payment_id = :p AND reason_code = 'OVERPAYMENT'""")
                .param("f", field).param("t", t.value()).param("p", paymentId).query(String.class).single();
    }
}
