package dev.ledgerflow.persistence;

import static dev.ledgerflow.persistence.PaymentIngestionIT.count;
import static dev.ledgerflow.persistence.PaymentIngestionIT.footprint;
import static dev.ledgerflow.persistence.PaymentIngestionIT.receiptJournals;
import static dev.ledgerflow.persistence.PaymentIngestionIT.sub;
import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.persistence.IngestionResult.Outcome;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;
import java.util.stream.Collectors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

/**
 * Concurrent deliveries released together by a barrier, each on its own connection and transaction.
 * Duplicate decisions rest on the database's unique keys alone.
 */
class PaymentIngestionConcurrencyIT extends PostgresTestSupport {

    private static final int THREADS = 8;

    private final PaymentIngestionService ingestion =
            new PaymentIngestionService(PaymentIngestionIT.TXM, JDBC, Clock.systemUTC());
    private final List<TenantId> audited = new ArrayList<>();

    private TenantId tenant() {
        TenantId t = newTenant();
        audited.add(t);
        return t;
    }

    @AfterEach
    void auditsStayClean() {
        assertThat(new LedgerAudit(JDBC).run().nonZero()).isEmpty();
        for (TenantId t : audited) {
            assertThat(new BusinessPostingAudit(JDBC).run(t).nonZero()).as("business audit of %s", t).isEmpty();
        }
    }

    /** Runs {@code THREADS} ingestions of {@code submission.apply(i)} at once; returns results in thread order. */
    private List<IngestionResult> race(IntFunction<PaymentSubmission> submission) throws Exception {
        CyclicBarrier start = new CyclicBarrier(THREADS);
        ExecutorService pool = Executors.newFixedThreadPool(THREADS);
        try {
            List<Future<IngestionResult>> futures = new ArrayList<>();
            for (int i = 0; i < THREADS; i++) {
                PaymentSubmission s = submission.apply(i);
                futures.add(pool.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    return ingestion.ingest(s);
                }));
            }
            List<IngestionResult> results = new ArrayList<>();
            for (Future<IngestionResult> f : futures) {
                results.add(f.get(60, TimeUnit.SECONDS));
            }
            return results;
        } finally {
            pool.shutdownNow();
        }
    }

    private static Map<Outcome, Long> tally(List<IngestionResult> results) {
        return results.stream().collect(Collectors.groupingBy(IngestionResult::outcome, Collectors.counting()));
    }

    @RepeatedTest(3)
    void identicalConcurrentDeliveriesAcceptOnceAndReplayTheRest() throws Exception {
        TenantId t = tenant();
        List<IngestionResult> results = race(i -> sub(t, "evt-1", "pay-1", 100));

        assertThat(results).extracting(IngestionResult::outcome).containsOnly(Outcome.ACCEPTED);
        assertThat(results).filteredOn(r -> !r.replayed()).hasSize(1);
        assertThat(results).extracting(IngestionResult::ingestId).containsOnly(results.getFirst().ingestId());
        assertThat(results).extracting(IngestionResult::journalId).containsOnly(results.getFirst().journalId());
        assertThat(footprint(t)).containsExactly(1L, 1L, 1L, 0L, 0L);
    }

    @RepeatedTest(3)
    void samePaymentUnderConcurrentEventIdsPostsOnce() throws Exception {
        TenantId t = tenant();
        List<IngestionResult> results = race(i -> sub(t, "evt-" + i, "pay-1", 100));

        assertThat(tally(results)).isEqualTo(Map.of(Outcome.ACCEPTED, 1L, Outcome.DUPLICATE_PAYMENT, (long) THREADS - 1));
        assertThat(results).extracting(IngestionResult::paymentId).containsOnly(results.getFirst().paymentId());
        assertThat(footprint(t)).containsExactly((long) THREADS, 1L, 1L, 0L, 0L);
    }

    @RepeatedTest(3)
    void concurrentConflictingPayloadsForOneEventIdKeepExactlyOne() throws Exception {
        TenantId t = tenant();
        List<IngestionResult> results = race(i -> sub(t, "evt-1", "pay-1", 100 + i));

        assertThat(tally(results)).isEqualTo(Map.of(Outcome.ACCEPTED, 1L, Outcome.EVENT_CONFLICT, (long) THREADS - 1));
        assertThat(receiptJournals(t)).isOne();
        assertThat(count("payment_ingest_conflicts", t)).isEqualTo(THREADS - 1);
        assertThat(count("reconciliation_exceptions", t)).as("one open item per payment and reason").isOne();
        assertThat(footprint(t)).containsExactly(1L, 1L, 1L, (long) THREADS - 1, 1L);
    }

    @RepeatedTest(3)
    void concurrentConflictingPayloadsForOnePaymentRefKeepExactlyOne() throws Exception {
        TenantId t = tenant();
        List<IngestionResult> results = race(i -> sub(t, "evt-" + i, "pay-1", 100 + i));

        assertThat(tally(results)).isEqualTo(Map.of(Outcome.ACCEPTED, 1L, Outcome.PAYMENT_CONFLICT, (long) THREADS - 1));
        assertThat(receiptJournals(t)).isOne();
        assertThat(footprint(t)).containsExactly((long) THREADS, 1L, 1L, (long) THREADS - 1, 1L);
    }

    @Test
    void mixedConcurrentDeliveriesHaveOneEffectPerPayment() throws Exception {
        TenantId t = tenant();
        // Threads 0-3: identical; 4-5: same payment, new event ids; 6: payment conflict; 7: event conflict.
        List<IngestionResult> results = race(i -> switch (i) {
            case 0, 1, 2, 3 -> sub(t, "evt-1", "pay-1", 100);
            case 4, 5 -> sub(t, "evt-" + i, "pay-1", 100);
            case 6 -> sub(t, "evt-6", "pay-1", 600);
            default -> sub(t, "evt-1", "pay-1", 700);
        });
        assertThat(receiptJournals(t)).isOne();
        assertThat(count("payments", t)).isOne();
        assertThat(results).filteredOn(r -> r.outcome() == Outcome.ACCEPTED && !r.replayed()).hasSize(1);
    }

    @Test
    void manyPaymentsInParallelEachPostOnce() throws Exception {
        TenantId t = tenant();
        for (int round = 0; round < 3; round++) {
            race(i -> sub(t, "evt-" + i, "pay-" + i, 1_000 + i)); // first round accepts, later rounds replay
        }
        assertThat(footprint(t)).containsExactly((long) THREADS, (long) THREADS, (long) THREADS, 0L, 0L);
    }
}
