package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.Invoice;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceStatus;
import dev.ledgerflow.domain.payment.Payment;
import dev.ledgerflow.domain.payment.ReconciliationState;
import dev.ledgerflow.domain.reconciliation.ReconciliationOutcome;
import dev.ledgerflow.persistence.ReconciliationFaults.Point;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/**
 * Races between reconciliations and invoice creation (Stage 1D). Each test checks that the final
 * state is exact, not merely that nothing crashed. The two interleaving tests use fault hooks to
 * pause a transaction while it holds its locks, so they prove the ordering deterministically
 * instead of hoping a race happens.
 */
class ReconciliationConcurrencyIT extends ReconciliationTestSupport {

    private static <T> List<T> race(List<Callable<T>> calls) throws Exception {
        CyclicBarrier start = new CyclicBarrier(calls.size());
        ExecutorService pool = Executors.newFixedThreadPool(calls.size());
        try {
            List<Future<T>> futures = new ArrayList<>();
            for (Callable<T> c : calls) {
                futures.add(pool.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    return c.call();
                }));
            }
            List<T> results = new ArrayList<>();
            for (Future<T> f : futures) {
                results.add(f.get(120, TimeUnit.SECONDS));
            }
            return results;
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void manyPaymentsRacingForOneInvoiceNeverOverAllocate() throws Exception {
        TenantId t = tenant();
        Invoice inv = issue(t, "inv-1", 10_000).invoice();
        List<UUID> ids = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            ids.add(ingestOnly(t, "pay-" + i, INV, 700));
        }
        List<Callable<ReconciliationOutcome>> calls = new ArrayList<>();
        ids.forEach(id -> calls.add(() -> reconciliation.reconcile(t, id)));
        List<ReconciliationOutcome> outcomes = race(calls);

        // 20 x 700 = 14,000 against 10,000: 14 paid in full, one split 200 / 500, five untouched.
        assertThat(outcomes).filteredOn(o -> o.code().equals("MATCHED")).hasSize(14);
        assertThat(outcomes).filteredOn(o -> o.code().equals("MATCHED_WITH_RESIDUAL")).singleElement()
                .isInstanceOfSatisfying(ReconciliationOutcome.Matched.class, m -> {
                    assertThat(m.applied()).isEqualTo(usd(200));
                    assertThat(m.residual()).isEqualTo(usd(500));
                });
        assertThat(outcomes).filteredOn(o -> o.code().equals("NEEDS_REVIEW_OVERPAYMENT")).hasSize(5);

        Invoice after = invoice(t, "inv-1");
        assertThat(after.allocated()).isEqualTo(usd(10_000));
        assertThat(after.status()).isEqualTo(InvoiceStatus.PAID);
        assertThat(after.version()).as("one version step per allocation").isEqualTo(inv.version() + 15);
        assertThat(count("allocations", t)).isEqualTo(15);
        assertThat(journals(t, "ALLOCATION")).isEqualTo(15);
        assertThat(count("reconciliation_exceptions", t)).isEqualTo(6);
        assertThat(balance(t, "UNAPPLIED_RECEIPTS").negate().longValueExact()).isEqualTo(4_000);
    }

    @Test
    void oneProcessingOfAPaymentEvenWhenManyWorkersTryAtOnce() throws Exception {
        TenantId t = tenant();
        issue(t, "inv-1", 10_000);
        UUID id = ingestOnly(t, "pay-1", INV, 12_000);
        List<Callable<ReconciliationOutcome>> calls = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            calls.add(() -> reconciliation.reconcile(t, id));
        }
        List<ReconciliationOutcome> outcomes = race(calls);

        assertThat(outcomes).filteredOn(o -> o instanceof ReconciliationOutcome.Matched).hasSize(1);
        assertThat(outcomes).filteredOn(o -> o instanceof ReconciliationOutcome.Unchanged).hasSize(11);
        assertThat(allocationsOf(t, id)).hasSize(1);
        assertThat(journals(t, "ALLOCATION")).isOne();
        assertThat(count("reconciliation_exceptions", t)).isOne();
    }

    @Test
    void invoiceCreationRacingWithPaymentsNeverStrandsAPayment() throws Exception {
        // Without the reference lock, a payment could see "no invoice", the invoice could commit and
        // wake nobody, and the payment could then commit AWAITING_INVOICE: stranded until a sweep.
        for (int round = 0; round < 25; round++) {
            TenantId t = tenant();
            List<UUID> ids = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                ids.add(ingestOnly(t, "pay-" + i, INV, 2_000));
            }
            List<Callable<Object>> calls = new ArrayList<>();
            calls.add(() -> issue(t, "inv-1", 10_000));
            ids.forEach(id -> calls.add(() -> reconciliation.reconcile(t, id)));
            race(calls);

            // No sweep: the services alone must have finished the work.
            for (UUID id : ids) {
                assertThat(payment(t, id).reconciliationState()).as("round %d", round)
                        .isEqualTo(ReconciliationState.RECONCILED);
            }
            assertThat(invoice(t, "inv-1").allocated()).isEqualTo(usd(8_000));
        }
    }

    @Test
    void invoiceCreationWaitsForAPaymentThatHasJustSeenNoInvoice() throws Exception {
        TenantId t = tenant();
        UUID id = ingestOnly(t, "pay-1", INV, 3_000);
        AtomicReference<CompletableFuture<InvoiceIssuanceService.Result>> creation = new AtomicReference<>();
        ReconciliationService paused = new ReconciliationService(TXM, JDBC, Clock.systemUTC(), point -> {
            if (point == Point.LOCKS_HELD) {
                // The payment found no invoice and holds the reference lock. Start the invoice now.
                creation.set(CompletableFuture.supplyAsync(() -> issue(t, "inv-1", 10_000)));
                assertBlocked(creation.get());
            }
        });

        assertThat(paused.reconcile(t, id)).isEqualTo(new ReconciliationOutcome.AwaitingInvoice(id, INV));
        InvoiceIssuanceService.Result created = creation.get().get(30, TimeUnit.SECONDS);
        // The invoice committed after the payment's AWAITING_INVOICE, so its wake-up found it.
        assertThat(created.woken().outcomes()).extracting(ReconciliationOutcome::code).containsExactly("MATCHED");
        assertThat(payment(t, id).reconciliationState()).isEqualTo(ReconciliationState.RECONCILED);
    }

    @Test
    void aPaymentWaitsForAnInvoiceBeingCreatedAndThenSeesIt() throws Exception {
        TenantId t = tenant();
        UUID id = ingestOnly(t, "pay-1", INV, 3_000);
        AtomicReference<CompletableFuture<ReconciliationOutcome>> matching = new AtomicReference<>();
        InvoiceIssuanceService paused = new InvoiceIssuanceService(TXM, JDBC, Clock.systemUTC(), point -> {
            if (point == Point.INVOICE_INSERTED) {
                // The invoice is inserted but not committed; the payment must not decide "no invoice" now.
                matching.set(CompletableFuture.supplyAsync(() -> reconciliation.reconcile(t, id)));
                assertBlocked(matching.get());
            }
        });

        InvoiceIssuanceService.Result created = paused.issue(invoiceSub(t, "inv-1", 10_000));
        assertThat(created.outcome()).isEqualTo(InvoiceIssuanceService.Outcome.CREATED);
        assertThat(matching.get().get(30, TimeUnit.SECONDS)).isInstanceOf(ReconciliationOutcome.Matched.class);
        assertThat(payment(t, id).reconciliationState()).isEqualTo(ReconciliationState.RECONCILED);
    }

    @Test
    void paymentsForDifferentInvoicesDoNotBlockEachOther() throws Exception {
        TenantId t = tenant();
        InvoiceReference other = InvoiceReference.qualified("billing", "inv-2");
        issue(t, "inv-1", 1_000);
        issue(t, "inv-2", 1_000);
        UUID first = ingestOnly(t, "pay-1", INV, 1_000);
        UUID second = ingestOnly(t, "pay-2", other, 1_000);
        AtomicReference<CompletableFuture<ReconciliationOutcome>> elsewhere = new AtomicReference<>();
        ReconciliationService paused = new ReconciliationService(TXM, JDBC, Clock.systemUTC(), point -> {
            if (point == Point.LOCKS_HELD && elsewhere.get() == null) {
                elsewhere.set(CompletableFuture.supplyAsync(() -> reconciliation.reconcile(t, second)));
                try {
                    assertThat(elsewhere.get().get(30, TimeUnit.SECONDS).code()).isEqualTo("MATCHED");
                } catch (Exception e) {
                    throw new AssertionError("a payment for another invoice was blocked", e);
                }
            }
        });
        assertThat(paused.reconcile(t, first).code()).isEqualTo("MATCHED");
    }

    @Test
    void manyInvoicesAndPaymentsInterleavedStayExact() throws Exception {
        TenantId t = tenant();
        List<Callable<Object>> calls = new ArrayList<>();
        for (int inv = 0; inv < 6; inv++) {
            String ref = "inv-" + inv;
            calls.add(() -> issue(t, ref, 5_000));
            for (int p = 0; p < 4; p++) {
                String payRef = "pay-" + ref + "-" + p;
                calls.add(() -> pay(t, payRef, InvoiceReference.qualified("billing", ref), 1_500));
            }
        }
        race(calls);

        for (int inv = 0; inv < 6; inv++) {
            Invoice i = invoice(t, "inv-" + inv);
            assertThat(i.allocated()).as(i.externalRef()).isEqualTo(usd(5_000));
        }
        List<Payment> all = JDBC.sql("SELECT id FROM payments WHERE tenant_id = :t").param("t", t.value())
                .query(UUID.class).list().stream().map(id -> payment(t, id)).toList();
        assertThat(all).extracting(Payment::reconciliationState).doesNotContain(
                ReconciliationState.PENDING_EVALUATION, ReconciliationState.AWAITING_INVOICE);
        // Per invoice 4 x 1,500 = 6,000 against 5,000: 1,000 residual each, all still unapplied.
        assertThat(balance(t, "UNAPPLIED_RECEIPTS").negate().longValueExact()).isEqualTo(6 * 1_000);
    }

    @Test
    void aLockTimeoutIsRetriedWithinTheBound() throws Exception {
        TenantId t = tenant();
        issue(t, "inv-1", 1_000);
        UUID id = ingestOnly(t, "pay-1", INV, 1_000);
        java.util.concurrent.CountDownLatch held = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch retryStarted = new java.util.concurrent.CountDownLatch(1);
        // Another transaction holds the reference lock through the whole first attempt (one lock_timeout, 5 s) and
        // lets go only when the retry has started. Releasing on that event, rather than after a fixed sleep, makes
        // the ordering independent of how slow the machine is: the first attempt must time out, the retry must win.
        CompletableFuture<Void> holder = CompletableFuture.runAsync(() -> TX.executeWithoutResult(s -> {
            ReferenceLocks.lock(JDBC, t, INV);
            held.countDown();
            try {
                assertThat(retryStarted.await(60, TimeUnit.SECONDS)).as("the retry started").isTrue();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
        assertThat(held.await(10, TimeUnit.SECONDS)).isTrue();
        java.util.concurrent.atomic.AtomicInteger attempts = new java.util.concurrent.atomic.AtomicInteger();
        ReconciliationService service = new ReconciliationService(TXM, JDBC, Clock.systemUTC(), point -> {
            if (point == Point.ATTEMPT_STARTED && attempts.incrementAndGet() == 2) {
                retryStarted.countDown();
            }
        });
        long start = System.nanoTime();
        ReconciliationOutcome outcome;
        try {
            outcome = service.reconcile(t, id);
        } finally {
            retryStarted.countDown();           // never leave the holder waiting if the call failed
        }
        long waitedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        holder.get(30, TimeUnit.SECONDS);

        assertThat(outcome.code()).isEqualTo("MATCHED");
        assertThat(waitedMs).as("the first attempt timed out, a retry succeeded").isGreaterThanOrEqualTo(5_000);
        assertThat(attempts).as("exactly one retry").hasValue(2);
        assertThat(allocationsOf(t, id)).hasSize(1);
    }

    /**
     * {@code future} must still be running after a pause: it is waiting for our locks. A pause cannot prove a
     * negative, so this can only let a defect pass on a slow machine, never fail a correct implementation.
     */
    private static void assertBlocked(CompletableFuture<?> future) {
        try {
            future.get(750, TimeUnit.MILLISECONDS);
            throw new AssertionError("expected the other transaction to wait for the reference lock");
        } catch (TimeoutException expected) {
            // still waiting, as it must
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }
}
