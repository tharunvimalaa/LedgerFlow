package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.Invoice;
import dev.ledgerflow.domain.invoice.InvoiceStatus;
import dev.ledgerflow.domain.ledger.OperationKeys;
import dev.ledgerflow.domain.payment.Payment;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.domain.payment.ReconciliationState;
import dev.ledgerflow.domain.reconciliation.ReconciliationOutcome;
import dev.ledgerflow.persistence.ReconciliationFaults.Point;
import dev.ledgerflow.persistence.ReconciliationService.BatchReport;
import dev.ledgerflow.persistence.ReconciliationService.Failure;
import dev.ledgerflow.persistence.ReconciliationService.FailureKind;
import dev.ledgerflow.persistence.ReconciliationService.SweepCursor;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Failure handling (1D review corrections): no starvation of the sweep, structured failure
 * reports, retry exhaustion without partial effects, and conflicting deliveries that can never
 * start an allocation.
 */
class ReconciliationFailureIT extends ReconciliationTestSupport {

    /** Fails permanently, with a domain invariant violation, whenever {@code victim} is reconciled. */
    private static ReconciliationService permanentlyFailing(UUID victim) {
        return new ReconciliationService(TXM, JDBC, Clock.systemUTC(), new ReconciliationFaults() {
            @Override
            public void at(Point point) {
            }

            @Override
            public void at(Point point, UUID paymentId) {
                if (point == Point.LOCKS_HELD && paymentId.equals(victim)) {
                    throw new IllegalStateException("simulated permanent defect in payment " + paymentId);
                }
            }
        });
    }

    // ---- sweep starvation ----------------------------------------------------------------------

    @Test
    void aPermanentlyFailingOldestPaymentDoesNotStarveLaterHealthyOnes() {
        TenantId t = tenant();
        issue(t, "inv-1", 100_000);
        List<UUID> ids = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            ids.add(ingestOnly(paymentSub(t, "pay-" + i, INV, 1_000, T0.plusSeconds(i))));
        }
        UUID oldest = ids.getFirst();
        ReconciliationService broken = permanentlyFailing(oldest);

        // Starting from the beginning, the oldest payment is always first, and always fails ...
        BatchReport first = broken.sweep(t, 1);
        assertThat(first.outcomes()).isEmpty();
        assertThat(first.failures()).singleElement().satisfies(f -> {
            assertThat(f.paymentId()).isEqualTo(oldest);
            assertThat(f.tenantId()).isEqualTo(t);
            assertThat(f.kind()).isEqualTo(FailureKind.INVARIANT_VIOLATION);
            assertThat(f.retryable()).isFalse();
            assertThat(f.exceptionType()).isEqualTo(IllegalStateException.class.getName());
            assertThat(f.message()).contains("simulated permanent defect");
            assertThat(f.sqlState()).isNull();
        });
        assertThat(first.next()).isEqualTo(new SweepCursor(payment(t, oldest).occurredAt(), t, oldest));

        // ... but the cursor moves past it, so every later payment is reached in the same pass.
        List<UUID> reconciled = new ArrayList<>();
        List<UUID> failed = new ArrayList<>(first.failedPaymentIds());
        SweepCursor cursor = first.next();
        int pages = 1;
        while (cursor != null) {
            BatchReport page = broken.sweep(t, 1, cursor);
            page.outcomes().forEach(o -> reconciled.add(o.paymentId()));
            failed.addAll(page.failedPaymentIds());
            cursor = page.next();
            assertThat(++pages).as("one pass is bounded").isLessThanOrEqualTo(ids.size() + 1);
        }
        assertThat(reconciled).containsExactlyElementsOf(ids.subList(1, 4));
        assertThat(failed).as("attempted once per pass, never in a tight loop").containsExactly(oldest);

        // The failed payment kept its durable pending state, without any financial effect.
        Payment stillPending = payment(t, oldest);
        assertThat(stillPending.reconciliationState()).isEqualTo(ReconciliationState.PENDING_EVALUATION);
        assertThat(allocationsOf(t, oldest)).isEmpty();
        assertThat(openIssues(t, oldest)).isEmpty();

        // A new pass with a large page tries it again, once, and finds no other work.
        BatchReport secondPass = broken.sweep(t, 10);
        assertThat(secondPass.outcomes()).isEmpty();
        assertThat(secondPass.failedPaymentIds()).containsExactly(oldest);
        assertThat(secondPass.next()).isNull();

        // Once the defect is gone, it is recovered like any other pending payment.
        assertThat(reconciliation.sweep(t, 10).outcomes()).extracting(ReconciliationOutcome::paymentId)
                .containsExactly(oldest);
        assertThat(invoice(t, "inv-1").allocated()).isEqualTo(usd(4_000));
    }

    @Test
    void aFailingPaymentInsideAPageDoesNotStopTheRestOfThatPage() {
        TenantId t = tenant();
        issue(t, "inv-1", 100_000);
        List<UUID> ids = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            ids.add(ingestOnly(paymentSub(t, "pay-" + i, INV, 1_000, T0.plusSeconds(i))));
        }
        BatchReport page = permanentlyFailing(ids.get(1)).sweep(t, 10);
        assertThat(page.outcomes()).extracting(ReconciliationOutcome::paymentId).containsExactly(ids.get(0), ids.get(2));
        assertThat(page.failedPaymentIds()).containsExactly(ids.get(1));
        assertThat(page.next()).isNull();
        reconciliation.reconcile(t, ids.get(1)); // leave the tenant fully evaluated
    }

    // ---- retry exhaustion ----------------------------------------------------------------------

    @Test
    void retryExhaustionKeepsThePaymentPendingWithNoPartialEffects() throws Exception {
        TenantId t = tenant();
        Invoice inv = issue(t, "inv-1", 10_000).invoice();
        UUID id = ingestOnly(t, "pay-1", INV, 12_000); // overpayment: would write allocation, counters, journal, review
        String journalKey = OperationKeys.allocation(id, inv.id());

        // Another transaction holds an uncommitted journal under this allocation's key. Each attempt
        // gets as far as the allocation row and both counters, then waits on that key and times out.
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<Void> holder = CompletableFuture.runAsync(() -> TX.executeWithoutResult(s -> {
            JDBC.sql("""
                    INSERT INTO journal_transactions (id, tenant_id, operation_key, kind, currency)
                    VALUES (gen_random_uuid(), :t, :k, 'ALLOCATION', 'USD')""")
                    .param("t", t.value()).param("k", journalKey).update();
            held.countDown();
            try {
                release.await(60, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            s.setRollbackOnly();
        }));
        assertThat(held.await(10, TimeUnit.SECONDS)).isTrue();

        AtomicInteger attempts = new AtomicInteger();
        AtomicInteger countersWritten = new AtomicInteger();
        ReconciliationService impatient = new ReconciliationService(TXM, JDBC, Clock.systemUTC(), new ReconciliationFaults() {
            @Override
            public void at(Point point) {
            }

            @Override
            public void at(Point point, UUID paymentId) {
                if (point == Point.ATTEMPT_STARTED) {
                    attempts.incrementAndGet();
                } else if (point == Point.COUNTERS_UPDATED) {
                    countersWritten.incrementAndGet();
                }
            }
        }, Duration.ofMillis(300));
        List<Long> before = footprint(t);
        Payment unchanged = payment(t, id);
        try {
            assertThatThrownBy(() -> impatient.reconcile(t, id))
                    .satisfies(e -> assertThat(TransientFailures.sqlState(e)).isEqualTo("55P03"));
            assertThat(attempts).as("bounded: exactly MAX_ATTEMPTS").hasValue(ReconciliationService.MAX_ATTEMPTS);
            assertThat(countersWritten).as("every attempt had written counters before it failed")
                    .hasValue(ReconciliationService.MAX_ATTEMPTS);

            // Through the sweep, the same exhaustion is reported as a structured, retryable failure.
            BatchReport page = impatient.sweep(t, 10);
            assertThat(page.outcomes()).isEmpty();
            Failure f = page.failures().getFirst();
            assertThat(page.failures()).hasSize(1);
            assertThat(f.kind()).isEqualTo(FailureKind.RETRIES_EXHAUSTED);
            assertThat(f.retryable()).isTrue();
            assertThat(f.sqlState()).isEqualTo("55P03");
            assertThat(attempts).hasValue(2 * ReconciliationService.MAX_ATTEMPTS);
        } finally {
            release.countDown();
            holder.get(30, TimeUnit.SECONDS);
        }

        assertThat(footprint(t)).as("no row, version or journal survived any attempt").isEqualTo(before);
        assertThat(payment(t, id)).isEqualTo(unchanged);
        assertThat(invoice(t, "inv-1")).isEqualTo(inv);
        assertThat(allocationsOf(t, id)).isEmpty();
        assertThat(journals(t, "ALLOCATION")).isZero();
        assertThat(openIssues(t, id)).isEmpty();

        // The pending state survived, so recovery does the whole job exactly once.
        assertThat(reconciliation.sweep(t, 10).outcomes()).extracting(ReconciliationOutcome::code)
                .containsExactly("MATCHED_WITH_RESIDUAL");
        assertThat(allocationsOf(t, id)).hasSize(1);
        assertThat(journals(t, "ALLOCATION")).isOne();
    }

    // ---- conflicting deliveries ----------------------------------------------------------------

    @Test
    void conflictingDeliveriesNeverStartReconciliationEvenWhileTheOriginalIsPending() {
        TenantId t = tenant();
        issue(t, "inv-1", 10_000);
        PaymentSubmission original = paymentSub(t, "pay-1", INV, 10_000);
        PaymentIntake crashing = new PaymentIntake(TXM, JDBC, Clock.systemUTC(), crashAt(Point.PAYMENT_INGESTED));
        assertThatThrownBy(() -> crashing.receive(original)).isInstanceOf(SimulatedCrash.class);
        UUID id = payments.findByIdentity(t, "ledgersim", "pay-1").orElseThrow().id();
        assertThat(payment(t, id).reconciliationState()).isEqualTo(ReconciliationState.PENDING_EVALUATION);

        // Same payment ref, different amount, new event id: PAYMENT_CONFLICT.
        PaymentSubmission otherAmount = PaymentSubmission.v1(t, "ledgersim", "evt-other", "pay-1", INV, usd(7_000), T0);
        // Same event id, different payload: EVENT_CONFLICT.
        PaymentSubmission reusedEvent = PaymentSubmission.v1(t, "ledgersim", "evt-pay-1", "pay-1", INV, usd(9_000), T0);
        List<PaymentIntake.Result> results = List.of(intake.receive(otherAmount), intake.receive(reusedEvent),
                intake.receive(otherAmount), intake.receive(reusedEvent)); // and their replays
        assertThat(results).extracting(r -> r.ingestion().outcome()).containsExactly(
                IngestionResult.Outcome.PAYMENT_CONFLICT, IngestionResult.Outcome.EVENT_CONFLICT,
                IngestionResult.Outcome.PAYMENT_CONFLICT, IngestionResult.Outcome.EVENT_CONFLICT);
        assertThat(results).extracting(PaymentIntake.Result::reconciliation).containsOnlyNulls();

        assertThat(payment(t, id).reconciliationState()).as("still pending").isEqualTo(ReconciliationState.PENDING_EVALUATION);
        assertThat(count("allocations", t)).isZero();
        assertThat(journals(t, "ALLOCATION")).isZero();
        assertThat(invoice(t, "inv-1").status()).isEqualTo(InvoiceStatus.OPEN);

        // The original is recovered on its own terms, for its own amount.
        assertThat(reconciliation.sweep(t, 10).outcomes()).singleElement().isEqualTo(new ReconciliationOutcome.Matched(
                id, invoice(t, "inv-1").id(), usd(10_000), usd(0), InvoiceStatus.PAID));
    }

    @Test
    void aLegitimateDuplicateDeliveryMayStillRecoverThePendingPayment() {
        TenantId t = tenant();
        issue(t, "inv-1", 10_000);
        PaymentSubmission original = paymentSub(t, "pay-1", INV, 10_000);
        PaymentIntake crashing = new PaymentIntake(TXM, JDBC, Clock.systemUTC(), crashAt(Point.PAYMENT_INGESTED));
        assertThatThrownBy(() -> crashing.receive(original)).isInstanceOf(SimulatedCrash.class);

        PaymentIntake.Result duplicate = intake.receive(original.withEventId("evt-redelivered"));
        assertThat(duplicate.ingestion().outcome()).isEqualTo(IngestionResult.Outcome.DUPLICATE_PAYMENT);
        assertThat(duplicate.reconciliation().code()).isEqualTo("MATCHED");
        assertThat(journals(t, "PAYMENT_RECEIVED")).as("no second receipt").isOne();
        assertThat(journals(t, "ALLOCATION")).isOne();
    }
}
