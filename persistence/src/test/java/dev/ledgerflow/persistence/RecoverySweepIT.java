package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceSubmission;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.events.LedgerTopics;
import dev.ledgerflow.events.PartitionKeys;
import dev.ledgerflow.persistence.ReconciliationFaults.Point;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

/**
 * Stage 2C.1 (ADR-0016): the recovery sweep's pass, fairness, failure handling and recovery of work whose
 * notification was published and then lost. Each test uses its own scratch database, because the sweep looks at
 * every tenant.
 */
class RecoverySweepIT {

    private static final Instant T0 = Instant.parse("2026-01-01T10:00:00.123456Z");
    private static final Clock CLOCK = Clock.systemUTC();
    private static final UUID TOPIC_ID = UUID.randomUUID();

    private static Money usd(long minor) {
        return Money.ofMinor(minor, CurrencyCode.USD);
    }

    private static InvoiceReference ref(String r) {
        return InvoiceReference.qualified("billing", r);
    }

    private static TenantId tenant(ScratchDatabase db, String id) {
        TenantId t = TenantId.of(id);
        new TenantRepository(db.jdbc).ensureExists(t);
        return t;
    }

    private static void invoice(ScratchDatabase db, TenantId t, String r, long amount) {
        db.issuance.issue(new InvoiceSubmission(t, "billing", r, usd(amount), T0, null));
    }

    /** Ingested only: PENDING_EVALUATION, as after an asynchronous acceptance whose notification never arrived. */
    private static UUID pending(ScratchDatabase db, TenantId t, String paymentRef, String invoiceRef, long amount,
                                Instant occurredAt) {
        IngestionResult r = db.ingestion.ingest(PaymentSubmission.v1(t, "ledgersim", "evt-" + paymentRef, paymentRef,
                invoiceRef == null ? null : ref(invoiceRef), usd(amount), occurredAt));
        assertThat(r.outcome()).isEqualTo(IngestionResult.Outcome.ACCEPTED);
        return r.paymentId();
    }

    private static String state(ScratchDatabase db, TenantId t, UUID paymentId) {
        return db.jdbc.sql("SELECT reconciliation_state FROM payments WHERE tenant_id = :t AND id = :id")
                .param("t", t.value()).param("id", paymentId).query(String.class).single();
    }

    private static long countState(ScratchDatabase db, TenantId t, String state) {
        return db.jdbc.sql("SELECT count(*) FROM payments WHERE tenant_id = :t AND reconciliation_state = :s")
                .param("t", t.value()).param("s", state).query(Long.class).single();
    }

    private static RecoverySweep sweep(ScratchDatabase db, RecoverySweep.Limits limits) {
        return new RecoverySweep(db.txm, db.jdbc, CLOCK, limits);
    }

    private static RecoverySweep sweep(ScratchDatabase db, RecoverySweep.Limits limits, ReconciliationFaults faults) {
        return new RecoverySweep(new ReconciliationService(db.txm, db.jdbc, CLOCK, faults),
                new PaymentRepository(db.jdbc), CLOCK, limits);
    }

    private static void auditsClean(ScratchDatabase db, TenantId... tenants) {
        assertThat(db.ledgerAudit.run().nonZero()).as("structural audit").isEmpty();
        for (TenantId t : tenants) {
            assertThat(db.audit.run(t).nonZero()).as("business audit of %s", t).isEmpty();
        }
    }

    @Test
    void aSmallTenantIsNotQueuedBehindALargeTenantsOlderBacklog() {
        try (ScratchDatabase db = new ScratchDatabase("sweep_fair")) {
            TenantId big = tenant(db, "a-big");
            TenantId small = tenant(db, "z-small");
            invoice(db, big, "inv-big", 60_000);
            invoice(db, small, "inv-small", 300);
            for (int i = 0; i < 60; i++) {
                pending(db, big, "pay-" + i, "inv-big", 1_000, T0.plusSeconds(i));          // older
            }
            List<UUID> smallPayments = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                smallPayments.add(pending(db, small, "pay-" + i, "inv-small", 100, T0.plusSeconds(10_000 + i)));
            }
            // The Stage 1D global order would reach the small tenant only after all 60 older payments.
            assertThat(db.reconciliation.sweep(null, 13).outcomes()).isNotEmpty();      // reconciles 13 of a-big ...
            assertThat(countState(db, small, "PENDING_EVALUATION")).as("... and none of z-small").isEqualTo(3);

            RecoverySweep fair = sweep(db, new RecoverySweep.Limits(10, 10, 1, 20));
            RecoverySweep.PassReport first = fair.runPass();
            assertThat(first.tenantsListed()).isEqualTo(2);
            assertThat(first.examined()).isEqualTo(13);
            assertThat(first.moreWork()).isTrue();
            for (UUID p : smallPayments) {
                assertThat(state(db, small, p)).as("the small tenant is done in the first pass").isEqualTo("RECONCILED");
            }
            assertThat(first.completedCycles()).isEqualTo(1);

            int passes = 1;
            RecoverySweep.PassReport last = first;
            while (last.moreWork()) {
                last = fair.runPass();
                passes++;
                assertThat(last.examined()).isLessThanOrEqualTo((int) fair.limits().maxPaymentsPerPass());
                assertThat(passes).as("bounded number of passes").isLessThan(10);
            }
            assertThat(countState(db, big, "RECONCILED")).isEqualTo(60);
            assertThat(fair.runPass().examined()).as("idle: nothing listed").isZero();
            auditsClean(db, big, small);
        }
    }

    @Test
    void tenantsAreRotatedAcrossPassesSoEveryTenantIsReached() {
        try (ScratchDatabase db = new ScratchDatabase("sweep_rotate")) {
            List<TenantId> tenants = new ArrayList<>();
            for (int i = 1; i <= 5; i++) {
                TenantId t = tenant(db, "t-" + i);
                invoice(db, t, "inv-1", 100);
                pending(db, t, "pay-1", "inv-1", 100, T0);
                tenants.add(t);
            }
            RecoverySweep rotating = sweep(db, new RecoverySweep.Limits(2, 10, 1, 20));
            List<Integer> listed = new ArrayList<>();
            List<Boolean> more = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                RecoverySweep.PassReport r = rotating.runPass();
                listed.add(r.tenantsListed());
                more.add(r.moreWork());
            }
            assertThat(listed).containsExactly(2, 2, 1);
            assertThat(more).containsExactly(true, true, false);
            for (TenantId t : tenants) {
                assertThat(countState(db, t, "RECONCILED")).as("tenant %s", t).isEqualTo(1);
            }
            auditsClean(db, tenants.toArray(TenantId[]::new));
        }
    }

    @Test
    void paymentsThatKeepFailingDoNotStarveTheOnesAfterThemAndAreRetriedOnTheNextCycle() {
        try (ScratchDatabase db = new ScratchDatabase("sweep_starve")) {
            TenantId t = tenant(db, "starved");
            invoice(db, t, "inv-1", 1_000_000);
            Set<UUID> failing = ConcurrentHashMap.newKeySet();
            for (int i = 0; i < 25; i++) {
                failing.add(pending(db, t, "bad-" + i, "inv-1", 10, T0.plusSeconds(i)));              // oldest first
            }
            List<UUID> healthy = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                healthy.add(pending(db, t, "good-" + i, "inv-1", 10, T0.plusSeconds(100 + i)));
            }
            ReconciliationFaults faults = new ReconciliationFaults() {
                @Override
                public void at(Point point) {
                }

                @Override
                public void at(Point point, UUID paymentId) {
                    if (point == Point.ATTEMPT_STARTED && failing.contains(paymentId)) {
                        throw new IllegalStateException("injected failure for " + paymentId + "\nDetail: secret row");
                    }
                }
            };
            ReconciliationService failingService = new ReconciliationService(db.txm, db.jdbc, CLOCK, faults);
            // A sweep that restarted at the beginning every pass would never get past the failing payments:
            assertThat(failingService.sweep(t, 10).failures()).hasSize(10);
            assertThat(failingService.sweep(t, 10).failures()).as("again the same ten").hasSize(10);

            RecoverySweep s = sweep(db, new RecoverySweep.Limits(10, 10, 1, 3), faults);
            RecoverySweep.PassReport p1 = s.runPass();
            RecoverySweep.PassReport p2 = s.runPass();
            RecoverySweep.PassReport p3 = s.runPass();
            assertThat(List.of(p1.failures(), p2.failures(), p3.failures())).containsExactly(10, 10, 5);
            assertThat(p3.outcomes()).containsEntry("MATCHED", 5);
            for (UUID p : healthy) {
                assertThat(state(db, t, p)).as("reached in the third pass despite 25 failures before it")
                        .isEqualTo("RECONCILED");
            }
            // Structured, bounded failure reports: kind, retryable, exception, first line only.
            assertThat(p1.failureSample()).hasSize(3);
            RecoverySweep.FailureReport f = p1.failureSample().getFirst();
            assertThat(f.kind()).isEqualTo(ReconciliationService.FailureKind.INVARIANT_VIOLATION);
            assertThat(f.retryable()).isFalse();
            assertThat(f.exceptionType()).isEqualTo(IllegalStateException.class.getName());
            assertThat(f.firstLine()).startsWith("injected failure for ").doesNotContain("Detail", "secret");
            assertThat(f.toLogFields()).contains("tenant=starved", "kind=INVARIANT_VIOLATION", "retryable=false",
                    "sql_state=-").doesNotContain("secret");
            assertThat(p1.toLogFields()).contains("pass=1", "examined=10", "failures=10", "more_work=true");
            for (UUID p : failing) {
                assertThat(state(db, t, p)).as("a failed payment keeps its durable pending state")
                        .isEqualTo("PENDING_EVALUATION");
            }

            // The end of the tenant's traversal, then a new cycle: the failures are tried again and now succeed.
            RecoverySweep.PassReport end = s.runPass();
            assertThat(end.examined()).isZero();
            assertThat(end.completedCycles()).isEqualTo(1);
            failing.clear();
            int passes = 0;
            RecoverySweep.PassReport r;
            do {
                r = s.runPass();
                passes++;
            } while (r.moreWork() && passes < 10);
            assertThat(countState(db, t, "RECONCILED")).isEqualTo(30);
            assertThat(countState(db, t, "PENDING_EVALUATION")).isZero();
            auditsClean(db, t);
        }
    }

    @Test
    void workWhoseNotificationsWerePublishedAndLostIsRecoveredWithoutTouchingTheOutboxOrRestingPayments() {
        try (ScratchDatabase db = new ScratchDatabase("sweep_lost")) {
            TenantId t = tenant(db, "lost");
            // Resting states, written synchronously beforehand: none of them may change.
            UUID neverInvoiced = db.intake.receive(PaymentSubmission.v1(t, "ledgersim", "evt-r1", "rest-1",
                    ref("inv-never"), usd(50), T0)).ingestion().paymentId();
            UUID missingRef = db.intake.receive(PaymentSubmission.v1(t, "ledgersim", "evt-r2", "rest-2", null, usd(60),
                    T0)).ingestion().paymentId();
            invoice(db, t, "inv-done", 70);
            UUID reconciled = db.intake.receive(PaymentSubmission.v1(t, "ledgersim", "evt-r3", "rest-3",
                    ref("inv-done"), usd(70), T0)).ingestion().paymentId();
            assertThat(state(db, t, neverInvoiced)).isEqualTo("AWAITING_INVOICE");
            assertThat(state(db, t, missingRef)).isEqualTo("NEEDS_REVIEW");
            assertThat(state(db, t, reconciled)).isEqualTo("RECONCILED");

            // Asynchronous records: an early payment (evaluated to AWAITING before its invoice), then the invoice,
            // then a payment for it, all announced in the outbox.
            InvoiceIssuanceService asyncIssuance = new InvoiceIssuanceService(db.txm, db.jdbc, CLOCK,
                    NotificationMode.OUTBOX, ProcessingMode.ASYNCHRONOUS);
            PaymentIntake asyncIntake = new PaymentIntake(db.txm, db.jdbc, CLOCK, NotificationMode.OUTBOX,
                    ProcessingMode.ASYNCHRONOUS);
            UUID early = asyncIntake.accept(PaymentSubmission.v1(t, "ledgersim", "evt-a1", "early", ref("inv-late"),
                    usd(300), T0)).ingestion().paymentId();
            db.reconciliation.reconcile(t, early);                       // a worker saw it before the invoice
            assertThat(state(db, t, early)).isEqualTo("AWAITING_INVOICE");
            asyncIssuance.issue(new InvoiceSubmission(t, "billing", "inv-late", usd(1_000), T0, null));
            UUID later = asyncIntake.accept(PaymentSubmission.v1(t, "ledgersim", "evt-a2", "later", ref("inv-late"),
                    usd(500), T0.plusSeconds(1))).ingestion().paymentId();

            // The relay publishes everything and Kafka acknowledges it; then the messages are lost (never consumed).
            OutboxRepository outbox = new OutboxRepository(db.jdbc);
            long offset = 0;
            for (OutboxRepository.Claim c : outbox.claim(100, Duration.ofMinutes(1))) {
                assertThat(outbox.markPublished(c.eventId(), c.leaseToken(), 0, offset++)).isTrue();
            }
            assertThat(outbox.summary().pending()).isZero();
            List<String> outboxBefore = outboxRows(db);
            List<String> restingBefore = restingRows(db, t, neverInvoiced, missingRef, reconciled);

            RecoverySweep s = sweep(db, RecoverySweep.Limits.defaults());
            RecoverySweep.PassReport r = s.runPass();
            assertThat(r.failures()).isZero();
            assertThat(r.examined()).as("only the two payments with work").isEqualTo(2);
            assertThat(r.moreWork()).isFalse();
            assertThat(state(db, t, early)).isEqualTo("RECONCILED");
            assertThat(state(db, t, later)).isEqualTo("RECONCILED");
            assertThat(db.jdbc.sql("SELECT allocated_minor FROM invoices WHERE tenant_id = :t AND external_ref = 'inv-late'")
                    .param("t", t.value()).query(Long.class).single()).isEqualTo(800);

            assertThat(outboxRows(db)).as("published rows are never reset, re-sent or added to").isEqualTo(outboxBefore);
            assertThat(restingRows(db, t, neverInvoiced, missingRef, reconciled)).as("resting payments untouched")
                    .isEqualTo(restingBefore);
            assertThat(db.jdbc.sql("SELECT count(*) FROM consumer_processed_events").query(Long.class).single())
                    .as("the sweep writes no consumer markers").isZero();
            assertThat(new PaymentRepository(db.jdbc).findTenantsWithPendingWork(null, 10)).isEmpty();
            assertThat(s.runPass().examined()).as("the never-invoiced payment stays at rest").isZero();
            assertThat(state(db, t, neverInvoiced)).isEqualTo("AWAITING_INVOICE");
            auditsClean(db, t);
        }
    }

    @Test
    void concurrentSweepsAndNotificationProcessorsProduceExactlyOneFinancialEffect() throws Exception {
        try (ScratchDatabase db = new ScratchDatabase("sweep_race")) {
            TenantId t = tenant(db, "race");
            PaymentIntake asyncIntake = new PaymentIntake(db.txm, db.jdbc, CLOCK, NotificationMode.OUTBOX,
                    ProcessingMode.ASYNCHRONOUS);
            InvoiceIssuanceService asyncIssuance = new InvoiceIssuanceService(db.txm, db.jdbc, CLOCK,
                    NotificationMode.OUTBOX, ProcessingMode.ASYNCHRONOUS);
            List<UUID> paymentIds = new ArrayList<>();
            for (int i = 0; i < 7; i++) {                                // 7 x 300 against 1000: over-subscribed
                paymentIds.add(asyncIntake.accept(PaymentSubmission.v1(t, "ledgersim", "evt-" + i, "pay-" + i,
                        ref("inv-1"), usd(300), T0.plusSeconds(i))).ingestion().paymentId());
            }
            asyncIssuance.issue(new InvoiceSubmission(t, "billing", "inv-1", usd(1_000), T0, null));
            asyncIntake.accept(PaymentSubmission.v1(t, "ledgersim", "evt-dup", "pay-0", ref("inv-1"), usd(300),
                    T0));                                                    // duplicate business payment
            List<NotificationProcessor.Delivery> deliveries = new ArrayList<>();
            long offset = 0;
            for (OutboxRepository.Entry e : new OutboxRepository(db.jdbc).findByTenant(t)) {
                byte[] key = e.partitionKey().getBytes(StandardCharsets.UTF_8);
                deliveries.add(new NotificationProcessor.Delivery(e.topic(), TOPIC_ID,
                        PartitionKeys.partitionFor(e.partitionKey(), LedgerTopics.PARTITIONS), offset++, key,
                        e.payload(), 1));
            }
            assertThat(deliveries).hasSize(9);

            int threads = 8;
            CyclicBarrier start = new CyclicBarrier(threads);
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            List<Future<?>> futures = new ArrayList<>();
            try {
                for (int i = 0; i < threads; i++) {
                    boolean sweeper = i % 2 == 0;
                    futures.add(pool.submit(() -> {
                        start.await();
                        if (sweeper) {
                            RecoverySweep s = sweep(db, new RecoverySweep.Limits(5, 2, 2, 20));
                            for (int pass = 0; pass < 20; pass++) {
                                s.runPass();
                            }
                        } else {
                            NotificationProcessor processor = new NotificationProcessor("it-race-group", db.txm,
                                    db.jdbc, CLOCK, NotificationProcessor.Limits.defaults());
                            List<NotificationProcessor.Delivery> mine = new ArrayList<>(deliveries);
                            Collections.shuffle(mine);
                            for (NotificationProcessor.Delivery d : mine) {
                                for (int attempt = 1; ; attempt++) {
                                    try {
                                        processor.process(d);
                                        break;
                                    } catch (RuntimeException e) {     // not done: a redelivery would follow
                                        if (attempt >= 20) {
                                            throw e;
                                        }
                                    }
                                }
                            }
                        }
                        return null;
                    }));
                }
                for (Future<?> f : futures) {
                    f.get(3, TimeUnit.MINUTES);
                }
            } finally {
                pool.shutdownNow();
            }
            // Whatever ran first, the financial result is the order-independent one, exactly once.
            sweep(db, RecoverySweep.Limits.defaults()).runPass();
            assertThat(db.jdbc.sql("SELECT allocated_minor FROM invoices WHERE tenant_id = :t").param("t", t.value())
                    .query(Long.class).single()).isEqualTo(1_000);
            assertThat(db.jdbc.sql("SELECT coalesce(sum(amount_minor), 0) FROM allocations WHERE tenant_id = :t")
                    .param("t", t.value()).query(Long.class).single()).isEqualTo(1_000);
            assertThat(db.jdbc.sql("SELECT count(*) FROM (SELECT payment_id FROM allocations WHERE tenant_id = :t "
                    + "GROUP BY payment_id HAVING count(*) > 1) d").param("t", t.value()).query(Long.class).single())
                    .as("no payment allocated twice").isZero();
            assertThat(countState(db, t, "PENDING_EVALUATION") + countState(db, t, "AWAITING_INVOICE")).isZero();
            assertThat(db.jdbc.sql("SELECT count(*) FROM consumer_processed_events WHERE consumer_group = 'it-race-group'")
                    .query(Long.class).single()).as("every notification completed once for the group").isEqualTo(9);
            Set<UUID> distinct = new HashSet<>(paymentIds);
            assertThat(distinct).hasSize(7);
            auditsClean(db, t);
        }
    }

    @Test
    void limitsAreValidated() {
        for (int[] bad : List.of(new int[]{0, 1, 1, 0}, new int[]{1, 0, 1, 0}, new int[]{1, 1, 0, 0},
                new int[]{1, 1, 1, -1}, new int[]{1001, 1, 1, 0}, new int[]{1, 1001, 1, 0}, new int[]{1, 1, 101, 0},
                new int[]{1, 1, 1, 1001})) {
            org.assertj.core.api.Assertions.assertThatThrownBy(
                    () -> new RecoverySweep.Limits(bad[0], bad[1], bad[2], bad[3]))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThat(RecoverySweep.Limits.defaults().maxPaymentsPerPass()).isEqualTo(10_000);
        assertThat(RecoverySweep.firstLine("ERROR: x\nDetail: (secret)")).isEqualTo("ERROR: x");
        assertThat(RecoverySweep.firstLine(null)).isEqualTo("-");
        assertThat(RecoverySweep.firstLine("a\u0000\"b")).isEqualTo("a??b");
    }

    private static List<String> outboxRows(ScratchDatabase db) {
        return db.jdbc.sql("SELECT row_to_json(o)::text FROM outbox o ORDER BY event_id").query(String.class).list();
    }

    private static List<String> restingRows(ScratchDatabase db, TenantId t, UUID... ids) {
        List<String> rows = new ArrayList<>();
        for (UUID id : ids) {
            rows.add(db.jdbc.sql("SELECT row_to_json(p)::text FROM payments p WHERE tenant_id = :t AND id = :id")
                    .param("t", t.value()).param("id", id).query(String.class).single());
        }
        rows.add(db.jdbc.sql("SELECT count(*)::text FROM reconciliation_exceptions WHERE tenant_id = :t")
                .param("t", t.value()).query(String.class).single());
        return rows;
    }
}
