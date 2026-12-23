package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceSubmission;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.events.EventCodec;
import dev.ledgerflow.events.EventType;
import dev.ledgerflow.events.PaymentReceived;
import dev.ledgerflow.persistence.NotificationProcessor.Completed;
import dev.ledgerflow.persistence.NotificationProcessor.Delivery;
import dev.ledgerflow.persistence.NotificationProcessor.Limits;
import dev.ledgerflow.persistence.NotificationProcessor.Parked;
import dev.ledgerflow.persistence.NotificationProcessor.RedriveRejected;
import dev.ledgerflow.persistence.ParkedRecovery.ItemOutcome;
import dev.ledgerflow.persistence.ParkedRecovery.PassReport;
import dev.ledgerflow.persistence.RecoveryRepository.Claim;
import dev.ledgerflow.persistence.RecoveryRepository.Completion;
import dev.ledgerflow.persistence.RecoveryRepository.RedriveOutcome;
import dev.ledgerflow.persistence.RecoveryRepository.State;
import dev.ledgerflow.persistence.RecoveryRepository.Status;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

/**
 * Stage 2E.1 (ADR-0020), without Kafka: parked notifications recovered from the bytes PostgreSQL stored, under leases
 * with database-time expiry; budgets per round, infrastructure counted apart; MANUAL_REVIEW and operator redrive;
 * crashes and failed or uncertain writes at every step; races with other recovery workers, the periodic sweeper and
 * the Kafka path. Every test checks that V9's evidence is unchanged and that no second financial effect appears.
 */
class ParkedRecoveryIT extends PostgresTestSupport {

    private static final Instant T0 = Instant.parse("2026-01-01T10:00:00.123456Z");
    private static final DataSourceTransactionManager TXM = new DataSourceTransactionManager(DATA_SOURCE);
    private static final Clock CLOCK = Clock.systemUTC();
    private static final AtomicLong OFFSETS = new AtomicLong(5_000_000);
    private static final UUID TOPIC_ID = UUID.randomUUID();
    private static final Duration LEASE = Duration.ofSeconds(1);

    private final InvoiceIssuanceService issuing = new InvoiceIssuanceService(TXM, JDBC, CLOCK, NotificationMode.OUTBOX);
    private final PaymentIngestionService ingesting = new PaymentIngestionService(TXM, JDBC, CLOCK, NotificationMode.OUTBOX);
    private final OutboxRepository outbox = new OutboxRepository(JDBC);
    private final ProcessedEventRepository markers = new ProcessedEventRepository(JDBC);
    private final ConsumerFailureRepository failures = new ConsumerFailureRepository(JDBC);
    private final RecoveryRepository recoveries = new RecoveryRepository(JDBC);
    private final ReconciliationService reconciliation = new ReconciliationService(TXM, JDBC, CLOCK);

    // ---- helpers ----------------------------------------------------------------------------------------------

    private static String group() {
        byte[] b = new byte[4];
        ThreadLocalRandom.current().nextBytes(b);
        return "it-recovery-" + HexFormat.of().formatHex(b);
    }

    private static Money usd(long minor) {
        return Money.ofMinor(minor, CurrencyCode.USD);
    }

    private static NotificationProcessor processor(String group, ReconciliationFaults faults) {
        return new NotificationProcessor(group, TXM, JDBC, new Limits(3, 2, 10, 10, 1),
                new ReconciliationService(TXM, JDBC, CLOCK, faults));
    }

    private static ParkedRecovery.Limits limits(int budget) {
        return new ParkedRecovery.Limits(100, 10, LEASE, budget, Duration.ofMillis(10), Duration.ofMillis(20));
    }

    private static ParkedRecovery recovery(String group, ReconciliationFaults faults, int budget) {
        return new ParkedRecovery(processor(group, faults), JDBC, limits(budget));
    }

    private static ParkedRecovery recovery(String group, ReconciliationFaults faults, int budget,
                                           ParkedRecovery.Faults hooks) {
        return new ParkedRecovery(processor(group, faults), JDBC, limits(budget), hooks);
    }

    /** Fails every reconciliation of {@code paymentId} with {@code failure} (thrown by {@code supplier}). */
    private static ReconciliationFaults failing(UUID paymentId, java.util.function.Supplier<RuntimeException> supplier,
                                                AtomicBoolean enabled) {
        return new ReconciliationFaults() {
            @Override
            public void at(Point point) {
            }

            @Override
            public void at(Point point, UUID payment) {
                if (point == Point.LOCKS_HELD && payment.equals(paymentId) && enabled.get()) {
                    throw supplier.get();
                }
            }
        };
    }

    private static ReconciliationFaults failing(UUID paymentId) {
        return failing(paymentId, () -> new IllegalStateException("injected invariant failure"), new AtomicBoolean(true));
    }

    private Delivery stored(TenantId t, UUID recordId) {
        OutboxRepository.Entry e = outbox.findByTenant(t).stream().filter(x -> x.recordId().equals(recordId))
                .findFirst().orElseThrow();
        return new Delivery(e.topic(), TOPIC_ID, 0, OFFSETS.incrementAndGet(),
                e.partitionKey().getBytes(StandardCharsets.UTF_8), e.payload(), 1);
    }

    private void invoice(TenantId t, String ref, long amount) {
        issuing.issue(new InvoiceSubmission(t, "billing", ref, usd(amount), T0, null));
    }

    private IngestionResult payment(TenantId t, String ref, String invoiceRef, long amount) {
        return ingesting.ingest(PaymentSubmission.v1(t, "ledgersim", "evt-" + ref, ref,
                invoiceRef == null ? null : InvoiceReference.qualified("billing", invoiceRef), usd(amount), T0));
    }

    /** A payment whose notification is parked in {@code group} (PROCESSING_FAILED after one attempt). */
    private UUID parkedPayment(String group, TenantId t, IngestionResult pay) {
        Delivery d = stored(t, pay.ingestId());
        assertThat(processor(group, failing(pay.paymentId())).process(d)).isInstanceOf(Parked.class);
        return failures.findRecord(group, d.topic(), d.topicId(), d.partition(), d.offset()).orElseThrow().id();
    }

    private static String state(TenantId t, UUID paymentId) {
        return JDBC.sql("SELECT reconciliation_state FROM payments WHERE tenant_id = :t AND id = :id")
                .param("t", t.value()).param("id", paymentId).query(String.class).single();
    }

    private static long allocations(TenantId t) {
        return JDBC.sql("SELECT count(*) FROM allocations WHERE tenant_id = :t").param("t", t.value())
                .query(Long.class).single();
    }

    private static String financialSnapshot(TenantId t) {
        StringBuilder out = new StringBuilder();
        for (String table : List.of("invoices", "payments", "payment_ingest", "payment_ingest_conflicts", "allocations",
                "journal_transactions", "journal_lines", "reconciliation_exceptions")) {
            out.append(table).append(':').append(ADMIN.sql("SELECT coalesce(string_agg(x::text, '|' ORDER BY x::text), '')"
                    + " FROM " + table + " x WHERE tenant_id = :t").param("t", t.value()).query(String.class).single())
                    .append('\n');
        }
        return out.toString();
    }

    /** Every V9 row of the group, as text: must never change. */
    private static String v9Evidence(String group) {
        return ADMIN.sql("""
                SELECT (SELECT coalesce(string_agg(f::text, '|' ORDER BY f.id), '') FROM consumer_failed_records f
                         WHERE f.consumer_group = :g) || '#'
                    || (SELECT coalesce(string_agg(a::text, '|' ORDER BY a.failed_record_id, a.attempt_no), '')
                          FROM consumer_retry_attempts a JOIN consumer_failed_records f ON f.id = a.failed_record_id
                         WHERE f.consumer_group = :g) || '#'
                    || (SELECT coalesce(string_agg(p::text, '|' ORDER BY p.failed_record_id), '')
                          FROM consumer_parked_notifications p JOIN consumer_failed_records f ON f.id = p.failed_record_id
                         WHERE f.consumer_group = :g)""").param("g", group).query(String.class).single();
    }

    private static long quarantined(String group) {
        return JDBC.sql("SELECT count(*) FROM consumer_quarantine WHERE consumer_group = :g").param("g", group)
                .query(Long.class).single();
    }

    private static void auditsClean(TenantId t) {
        assertThat(new LedgerAudit(JDBC).run().nonZero()).as("ledger audit").isEmpty();
        assertThat(new BusinessPostingAudit(JDBC).run(t).nonZero()).as("business posting audit").isEmpty();
    }

    /** The parked notification with other value bytes (in memory only: V9 rows cannot be changed). */
    private static ConsumerFailureRepository.Parked withValue(ConsumerFailureRepository.Parked p, byte[] value) {
        ConsumerFailureRepository.FailedRecord r = p.record();
        return new ConsumerFailureRepository.Parked(new ConsumerFailureRepository.FailedRecord(r.id(), r.consumerGroup(),
                r.topic(), r.topicId(), r.partition(), r.offset(), r.key(), value, r.claimedEventId(),
                r.claimedTenantId(), r.claimedEventType(), r.claimedRecordId(), r.firstFailedAt()), p.category(),
                p.attempts(), p.verifiedEventId(), p.detail(), p.parkedAt());
    }

    private State recovery(UUID id) {
        return recoveries.find(id).orElseThrow();
    }

    private static void awaitDatabaseTimePast(Instant instant) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!JDBC.sql("SELECT now() > :t").param("t", OffsetDateTime.ofInstant(instant, ZoneOffset.UTC))
                .query(Boolean.class).single()) {
            assertThat(System.nanoTime()).as("database time past %s", instant).isLessThan(deadline);
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
    }

    /** Waits until the recovery is due (its retry delay or lease has passed in database time). */
    private void awaitDue(UUID id) {
        java.util.Optional<State> found = recoveries.find(id);
        if (found.isEmpty()) {
            return;                                       // not enrolled yet: the next pass enrols it, due at once
        }
        State s = found.get();
        awaitDatabaseTimePast(s.status() == Status.LEASED ? s.leaseExpiresAt() : s.nextAttemptAt());
    }

    /** Runs passes (waiting for the recovery to be due between them) until {@code done} holds for it. */
    private List<PassReport> passUntil(ParkedRecovery r, UUID id, Predicate<State> done, int maxPasses) {
        List<PassReport> reports = new ArrayList<>();
        for (int i = 0; i < maxPasses && recoveries.find(id).filter(done).isEmpty(); i++) {
            awaitDue(id);
            reports.add(r.runPass("recovery:it", () -> true));
        }
        assertThat(recovery(id)).as("after %s passes", reports.size()).matches(done);
        return reports;
    }

    private static PassReport pass(ParkedRecovery r) {
        return r.runPass("recovery:it", () -> true);
    }

    // ---- recovery from the stored bytes ------------------------------------------------------------------------

    /** Stage 3D.0: the recovery-state counts of OperationalState stop at their cap and flag it. */
    @Test
    void operationalStateCountsUnresolvedRecoveryWithExplicitCaps() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        String g = group();
        for (int i = 0; i < 3; i++) {
            parkedPayment(g, t, payment(t, "pay-cap-" + i, "inv-1", 100));
        }
        assertThat(recoveries.enroll(g, 10)).isEqualTo(3);
        OperationalState.Observation all = new OperationalState(TXM, JDBC, g).observe();
        assertThat(all.recoveryScheduled()).isEqualTo(3);
        assertThat(all.recoveryScheduledCapped()).isFalse();
        assertThat(all.recoveryLeased()).isZero();
        assertThat(all.recoveryManualReview()).isZero();
        OperationalState.Observation two = new OperationalState(TXM, JDBC, g, 2).observe();
        assertThat(two.recoveryScheduled()).isEqualTo(2);
        assertThat(two.recoveryScheduledCapped()).isTrue();
        assertThat(two.recoveryLeasedCapped()).isFalse();
        // Another group's rows are never counted.
        assertThat(new OperationalState(TXM, JDBC, group()).observe().recoveryScheduled()).isZero();
    }

    @Test
    void aParkedNotificationIsRecoveredFromItsStoredBytesAndV9EvidenceIsKept() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 600);
        String g = group();
        UUID id = parkedPayment(g, t, pay);
        String evidence = v9Evidence(g);
        assertThat(recoveries.find(id)).as("nothing is invented before enrolment").isEmpty();

        PassReport report = pass(recovery(g, ReconciliationFaults.NONE, 3));
        assertThat(report.enrolled()).isEqualTo(1);
        assertThat(report.items()).singleElement().satisfies(i -> {
            assertThat(i.outcome()).isEqualTo(ItemOutcome.RECOVERED);
            assertThat(i.detail()).isEqualTo("recovered by redrive: MATCHED");
        });
        State s = recovery(id);
        assertThat(s.status()).isEqualTo(Status.RECOVERED);
        assertThat(s.completion()).isEqualTo(Completion.PROCESSED);
        assertThat(s.leaseToken()).isNull();
        assertThat(recoveries.history(id)).extracting(RecoveryRepository.Event::event)
                .containsExactly("ENROLLED", "CLAIMED", "RECOVERED");
        assertThat(markers.findByTenant(g, t)).singleElement().satisfies(m -> {
            assertThat(m.outcome()).isEqualTo("MATCHED");
            assertThat(m.offset()).as("the marker names the parked coordinates").isEqualTo(
                    failures.findParked(id).orElseThrow().record().offset());
        });
        assertThat(state(t, pay.paymentId())).isEqualTo("RECONCILED");
        assertThat(allocations(t)).isEqualTo(1);
        assertThat(v9Evidence(g)).as("V9 evidence unchanged").isEqualTo(evidence);
        assertThat(quarantined(g)).isZero();

        // Nothing more to do, ever: a recovered notification is final.
        PassReport idle = pass(recovery(g, ReconciliationFaults.NONE, 3));
        assertThat(idle.enrolled()).isZero();
        assertThat(idle.claimed()).isZero();
        assertThat(recoveries.requestRedrive(id, 1, "ops", "try again").outcome())
                .isEqualTo(RedriveOutcome.ALREADY_RECOVERED);
        auditsClean(t);
    }

    @Test
    void aParkedWakeUpIsRecoveredByRedrivingTheInvoiceNotification() {
        TenantId t = newTenant();
        String g = group();
        List<IngestionResult> waiting = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            IngestionResult p = payment(t, "pay-" + i, "inv-1", 100);
            new NotificationProcessor(g, TXM, JDBC, CLOCK, new Limits(3, 2, 10)).process(stored(t, p.ingestId()));
            waiting.add(p);
        }
        InvoiceIssuanceService asyncIssuing = new InvoiceIssuanceService(TXM, JDBC, CLOCK, point -> {
            if (point == ReconciliationFaults.Point.INVOICE_COMMITTED) {
                throw new IllegalStateException("no inline wake-up");
            }
        }, outbox);
        assertThatThrownBy(() -> asyncIssuing.issue(new InvoiceSubmission(t, "billing", "inv-1", usd(1000), T0, null)));
        UUID inv = JDBC.sql("SELECT id FROM invoices WHERE tenant_id = :t").param("t", t.value()).query(UUID.class).single();
        Delivery note = stored(t, inv);
        NotificationProcessor oneAtATime = new NotificationProcessor(g, TXM, JDBC, new Limits(3, 1, 1, 1, 5),
                new ReconciliationService(TXM, JDBC, CLOCK));
        assertThat(oneAtATime.process(note)).isEqualTo(new Parked(FailureCategory.WAKE_INCOMPLETE, 1, true));
        UUID id = failures.findRecord(g, note.topic(), note.topicId(), note.partition(), note.offset()).orElseThrow().id();

        assertThat(pass(recovery(g, ReconciliationFaults.NONE, 3)).count(ItemOutcome.RECOVERED)).isEqualTo(1);
        assertThat(waiting).allSatisfy(p -> assertThat(state(t, p.paymentId())).isEqualTo("RECONCILED"));
        assertThat(markers.findByTenant(g, t)).extracting(ProcessedEventRepository.Marker::type)
                .contains(EventType.INVOICE_CREATED);
        assertThat(recovery(id).completion()).isEqualTo(Completion.PROCESSED);
        assertThat(allocations(t)).isEqualTo(3);
        auditsClean(t);
    }

    // ---- budgets, backoff, manual review and operator redrive --------------------------------------------------

    @Test
    void aPersistentBusinessFailureIsRetriedWithBackoffThenNeedsManualReviewAndARedriveStartsANewRound() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 600);
        String g = group();
        UUID id = parkedPayment(g, t, pay);
        String before = financialSnapshot(t);
        String evidence = v9Evidence(g);
        AtomicBoolean broken = new AtomicBoolean(true);
        ParkedRecovery r = recovery(g, failing(pay.paymentId(), () -> new IllegalStateException("x"), broken), 3);

        List<PassReport> reports = passUntil(r, id, s -> s.status() == Status.MANUAL_REVIEW, 10);
        assertThat(reports).flatExtracting(PassReport::items).extracting(ParkedRecovery.ItemReport::outcome)
                .containsExactly(ItemOutcome.RETRY_SCHEDULED, ItemOutcome.RETRY_SCHEDULED, ItemOutcome.EXHAUSTED);
        State exhausted = recovery(id);
        assertThat(exhausted.businessAttempts()).isEqualTo(3);
        assertThat(exhausted.infrastructureAttempts()).isZero();
        assertThat(exhausted.lastCategory()).isEqualTo("PROCESSING_FAILED");
        assertThat(exhausted.lastDetail()).startsWith("budget of 3 used in round 1").doesNotContain("x\"");
        // Backoff doubles from the base: each retry is due later than the failure that scheduled it.
        List<RecoveryRepository.Event> failed = recoveries.history(id).stream()
                .filter(e -> e.event().equals("ATTEMPT_FAILED")).toList();
        assertThat(failed).hasSize(2).allSatisfy(e -> assertThat(e.nextAttemptAt()).isAfter(e.recordedAt()));
        // MANUAL_REVIEW stops consuming resources: nothing is claimed however often passes run.
        for (int i = 0; i < 3; i++) {
            assertThat(pass(r).claimed()).isZero();
        }
        assertThat(financialSnapshot(t)).as("failed attempts change nothing").isEqualTo(before);
        assertThat(markers.findByTenant(g, t)).isEmpty();

        // The operator redrives round 1; asking again for round 1 is stale and changes nothing; round 1's history stays.
        assertThat(recoveries.requestRedrive(id, 1, "alice", "cause fixed").outcome()).isEqualTo(RedriveOutcome.REQUESTED);
        assertThat(recoveries.requestRedrive(id, 1, "bob", "again").outcome()).isEqualTo(RedriveOutcome.STALE);
        assertThat(recoveries.requestRedrive(id, 2, "bob", "again").outcome()).as("round 2 is running")
                .isEqualTo(RedriveOutcome.NOT_IN_MANUAL_REVIEW);
        State redriven = recovery(id);
        assertThat(redriven.status()).isEqualTo(Status.SCHEDULED);
        assertThat(redriven.budgetRound()).isEqualTo(2);
        assertThat(redriven.businessAttempts()).isZero();
        assertThat(redriven.totalAttempts()).as("the total of every round is kept").isEqualTo(3);
        assertThat(redriven.lastActor()).isEqualTo("operator:alice");

        broken.set(false);
        assertThat(pass(r).count(ItemOutcome.RECOVERED)).isEqualTo(1);
        assertThat(recovery(id).status()).isEqualTo(Status.RECOVERED);
        assertThat(recoveries.history(id)).extracting(RecoveryRepository.Event::event).containsExactly("ENROLLED",
                "CLAIMED", "ATTEMPT_FAILED", "CLAIMED", "ATTEMPT_FAILED", "CLAIMED", "EXHAUSTED", "REDRIVE_REQUESTED",
                "CLAIMED", "RECOVERED");
        assertThat(recoveries.history(id)).extracting(RecoveryRepository.Event::seq)
                .isEqualTo(java.util.stream.IntStream.rangeClosed(1, 10).boxed().toList());
        assertThat(recoveries.requestRedrive(id, 2, "alice", "again").outcome()).isEqualTo(RedriveOutcome.ALREADY_RECOVERED);
        assertThat(v9Evidence(g)).isEqualTo(evidence);
        assertThat(allocations(t)).isEqualTo(1);
        auditsClean(t);
    }

    @Test
    void infrastructureFailuresNeverUseTheBusinessBudget() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 600);
        String g = group();
        UUID id = parkedPayment(g, t, pay);
        AtomicBoolean down = new AtomicBoolean(true);
        // One claim per pass. With the 10 ms test backoff a failed attempt is due again almost at once, and a pass keeps
        // claiming what is due, so on a slow runner (GitHub Actions) one pass made two attempts and the exact
        // one-attempt-per-pass counts below did not hold. The behaviour is right; the test must not depend on speed.
        ParkedRecovery r = new ParkedRecovery(processor(g, failing(pay.paymentId(),
                () -> new DataAccessResourceFailureException("connection lost"), down)), JDBC,
                new ParkedRecovery.Limits(100, 1, LEASE, 2, Duration.ofMillis(10), Duration.ofMillis(20)));
        for (int i = 0; i < 5; i++) {
            awaitDue(id);
            assertThat(pass(r).items()).singleElement().extracting(ParkedRecovery.ItemReport::outcome)
                    .isEqualTo(ItemOutcome.INFRASTRUCTURE_RETRY);
        }
        // A revoked privilege is the environment too.
        OWNER.sql("REVOKE INSERT ON consumer_processed_events FROM ledgerflow_runtime").update();
        try {
            down.set(false);
            awaitDue(id);
            assertThat(pass(r).items()).singleElement().satisfies(i -> {
                assertThat(i.outcome()).isEqualTo(ItemOutcome.INFRASTRUCTURE_RETRY);
                assertThat(i.detail()).contains("42501");
            });
        } finally {
            OWNER.sql("GRANT INSERT ON consumer_processed_events TO ledgerflow_runtime").update();
        }
        State s = recovery(id);
        assertThat(s.status()).isEqualTo(Status.SCHEDULED);
        assertThat(s.infrastructureAttempts()).isEqualTo(6);
        assertThat(s.businessAttempts()).as("budget of 2 untouched").isZero();
        assertThat(s.lastSqlState()).isEqualTo("42501");
        assertThat(state(t, pay.paymentId())).isEqualTo("PENDING_EVALUATION");

        awaitDue(id);
        assertThat(pass(r).count(ItemOutcome.RECOVERED)).isEqualTo(1);
        assertThat(allocations(t)).isEqualTo(1);
        auditsClean(t);
    }

    @Test
    void aNotificationThatNoLongerVerifiesIsRejectedWithoutWritingAnything() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 600);
        String g = group();
        UUID id = parkedPayment(g, t, pay);
        ConsumerFailureRepository.Parked genuine = failures.findParked(id).orElseThrow();
        ConsumerFailureRepository.FailedRecord r = genuine.record();
        String before = financialSnapshot(t);
        NotificationProcessor healthy = processor(g, ReconciliationFaults.NONE);

        // Bytes changed in place: the contract check (the message digest) still runs on a redrive.
        byte[] flipped = r.value().clone();
        flipped[flipped.length / 2] ^= 1;
        assertThat(healthy.redrive(withValue(genuine, flipped))).isInstanceOf(RedriveRejected.class);
        // A well-formed message for the same record and identity with another record hash: PostgreSQL verification
        // (tenant-scoped lookup, field-by-field comparison) still runs on a redrive.
        PaymentReceived real = (PaymentReceived) EventCodec.parse(EventType.PAYMENT_RECEIVED, r.key(), r.value());
        PaymentReceived forged = PaymentReceived.of(t, real.recordId(),
                dev.ledgerflow.domain.common.PayloadHash.of(new byte[32]), real.payment(), real.transportEventId(),
                real.invoice(), real.recordedAt());
        assertThat(forged.eventId()).isEqualTo(genuine.verifiedEventId());
        assertThat(healthy.redrive(withValue(genuine, EventCodec.serialize(forged))))
                .isInstanceOfSatisfying(RedriveRejected.class, rej -> {
                    assertThat(rej.reason()).isEqualTo(QuarantineRepository.Reason.RECORD_MISMATCH);
                    assertThat(rej.detail()).contains("record.hash");
                });
        // Another verified identity than the parked one.
        ConsumerFailureRepository.Parked otherIdentity = new ConsumerFailureRepository.Parked(r, genuine.category(),
                genuine.attempts(), UUID.randomUUID(), genuine.detail(), genuine.parkedAt());
        assertThat(healthy.redrive(otherIdentity)).isInstanceOfSatisfying(RedriveRejected.class, rej ->
                assertThat(rej.reason()).isEqualTo(QuarantineRepository.Reason.RECORD_MISMATCH));
        // A record of another group is never redriven by this one.
        assertThatThrownBy(() -> processor(group(), ReconciliationFaults.NONE).redrive(genuine))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(quarantined(g)).as("a redrive never quarantines").isZero();
        assertThat(markers.findByTenant(g, t)).isEmpty();
        assertThat(financialSnapshot(t)).isEqualTo(before);

        // The repository path: a rejection goes to MANUAL_REVIEW at once and is never RECOVERED.
        recoveries.enroll(g, 10);
        Claim claim = recoveries.claim(g, 10, LEASE, "recovery:it").getFirst();
        assertThat(recoveries.reject(claim.id(), claim.token(), "rejected RECORD_MISMATCH: x", "recovery:it")).isTrue();
        assertThat(recovery(id).status()).isEqualTo(Status.MANUAL_REVIEW);
        assertThat(recovery(id).lastCategory()).isEqualTo("REJECTED");
        auditsClean(t);
    }

    // ---- leases ------------------------------------------------------------------------------------------------

    @Test
    void concurrentClaimersNeverShareARecovery() throws Exception {
        TenantId t = newTenant();
        String g = group();
        int n = 20;
        for (int i = 0; i < n; i++) {
            invoice(t, "inv-" + i, 1000);
            parkedPayment(g, t, payment(t, "pay-" + i, "inv-" + i, 100));
        }
        assertThat(recoveries.enroll(g, 1000)).isEqualTo(n);
        int claimers = 8;
        CyclicBarrier start = new CyclicBarrier(claimers);
        ExecutorService pool = Executors.newFixedThreadPool(claimers);
        try {
            List<Future<List<Claim>>> futures = new ArrayList<>();
            for (int c = 0; c < claimers; c++) {
                String owner = "recovery:w" + c;
                futures.add(pool.submit(() -> {
                    start.await(30, TimeUnit.SECONDS);
                    return recoveries.claim(g, 5, Duration.ofMinutes(1), owner);
                }));
            }
            List<UUID> claimed = new ArrayList<>();
            Set<UUID> tokens = new HashSet<>();
            for (Future<List<Claim>> f : futures) {
                for (Claim c : f.get(60, TimeUnit.SECONDS)) {
                    claimed.add(c.id());
                    tokens.add(c.token());
                }
            }
            assertThat(claimed).as("no recovery claimed twice").doesNotHaveDuplicates().hasSize(n);
            assertThat(tokens).as("a unique token per claim").hasSize(n);
            assertThat(recoveries.claim(g, 100, Duration.ofMinutes(1), "recovery:late")).as("all leased").isEmpty();
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void anExpiredLeaseIsReclaimedAndTheStaleHolderChangesNothing() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 600);
        String g = group();
        UUID id = parkedPayment(g, t, pay);
        recoveries.enroll(g, 10);
        Claim stale = recoveries.claim(g, 10, LEASE, "recovery:a").getFirst();
        assertThat(recoveries.claim(g, 10, LEASE, "recovery:b")).as("an unexpired lease is never claimed").isEmpty();
        // Not even with raw SQL: V10 refuses to claim an unexpired lease.
        assertViolation(() -> JDBC.sql("""
                UPDATE consumer_recovery_state SET lease_token = gen_random_uuid(), lease_owner = 'x',
                       lease_expires_at = now() + interval '1 minute', last_event = 'CLAIMED', last_detail = 'x',
                       last_actor = 'x', version = version + 1, updated_at = now()
                 WHERE failed_record_id = :id""").param("id", id).update(), CHECK_VIOLATION,
                "consumer_recovery_state_transition");

        awaitDatabaseTimePast(stale.state().leaseExpiresAt());
        Claim fresh = recoveries.claim(g, 10, LEASE, "recovery:b").getFirst();
        assertThat(fresh.token()).isNotEqualTo(stale.token());
        assertThat(fresh.state().lastDetail()).isEqualTo("claimed after the lease of recovery:a expired");
        State held = recovery(id);
        // The stale holder (token a) is fenced: every transition it tries changes nothing.
        assertThat(recoveries.complete(id, stale.token(), Completion.PROCESSED, "recovery:a", "x")).isFalse();
        assertThat(recoveries.fail(id, stale.token(), FailureCategory.PROCESSING_FAILED, null, "x", Duration.ZERO,
                "recovery:a")).isFalse();
        assertThat(recoveries.exhaust(id, stale.token(), FailureCategory.PROCESSING_FAILED, null, "x", "recovery:a"))
                .isFalse();
        assertThat(recoveries.reject(id, stale.token(), "x", "recovery:a")).isFalse();
        assertThat(recoveries.release(id, stale.token(), "recovery:a")).isFalse();
        assertThat(recovery(id)).as("the newer owner's state").isEqualTo(held);

        // The stale holder's processing itself is harmless: if it completes the work, the new owner finds it done.
        assertThat(processor(g, ReconciliationFaults.NONE).redrive(stale.parked()))
                .isInstanceOf(NotificationProcessor.Redriven.class);
        assertThat(processor(g, ReconciliationFaults.NONE).redrive(fresh.parked()))
                .isInstanceOfSatisfying(NotificationProcessor.Redriven.class, r -> assertThat(r.result())
                        .isInstanceOf(NotificationProcessor.AlreadyComplete.class));
        assertThat(recoveries.complete(id, fresh.token(), Completion.ALREADY_COMPLETE, "recovery:b", "done")).isTrue();
        assertThat(allocations(t)).isEqualTo(1);
        auditsClean(t);
    }

    @Test
    void aWorkerThatDiesAfterItsClaimIsReplacedAfterTheLeaseExpires() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 600);
        String g = group();
        UUID id = parkedPayment(g, t, pay);
        ParkedRecovery dying = recovery(g, ReconciliationFaults.NONE, 3, new ParkedRecovery.Faults() {
            @Override
            public void afterClaim(Claim claim) {
                throw new IllegalStateException("killed after the claim");
            }
        });
        assertThatThrownBy(() -> pass(dying)).hasMessage("killed after the claim");
        assertThat(recovery(id).status()).isEqualTo(Status.LEASED);
        assertThat(state(t, pay.paymentId())).isEqualTo("PENDING_EVALUATION");

        ParkedRecovery restarted = recovery(g, ReconciliationFaults.NONE, 3);
        assertThat(pass(restarted).claimed()).as("not before the lease expires").isZero();
        awaitDue(id);
        assertThat(pass(restarted).count(ItemOutcome.RECOVERED)).isEqualTo(1);
        assertThat(recovery(id).completion()).isEqualTo(Completion.PROCESSED);
        assertThat(allocations(t)).isEqualTo(1);
        auditsClean(t);
    }

    @Test
    void aShutdownStopsClaimingAndGivesBackAClaimItHasNotStarted() {
        TenantId t = newTenant();
        String g = group();
        List<UUID> ids = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            invoice(t, "inv-" + i, 1000);
            ids.add(parkedPayment(g, t, payment(t, "pay-" + i, "inv-" + i, 100)));
        }
        // A stop requested after the first item was processed: nothing more is claimed.
        AtomicBoolean running = new AtomicBoolean(true);
        PassReport report = recovery(g, ReconciliationFaults.NONE, 3, new ParkedRecovery.Faults() {
            @Override
            public void afterProcessing(Claim claim, NotificationProcessor.RedriveOutcome outcome) {
                running.set(false);
            }
        }).runPass("recovery:it", running::get);
        assertThat(report.claimed()).isEqualTo(1);
        assertThat(report.count(ItemOutcome.RECOVERED)).isEqualTo(1);
        assertThat(ids.stream().map(this::recovery).filter(s -> s.status() == Status.SCHEDULED))
                .as("never claimed").hasSize(2).allSatisfy(s -> assertThat(s.lastEvent()).isEqualTo("ENROLLED"));

        // A stop requested between a claim and its processing: that claim is given back unattempted.
        AtomicBoolean stillRunning = new AtomicBoolean(true);
        PassReport stopped = recovery(g, ReconciliationFaults.NONE, 3, new ParkedRecovery.Faults() {
            @Override
            public void afterClaim(Claim claim) {
                stillRunning.set(false);
            }

            @Override
            public void afterProcessing(Claim claim, NotificationProcessor.RedriveOutcome outcome) {
                throw new AssertionError("nothing may be processed after the stop");
            }
        }).runPass("recovery:it", stillRunning::get);
        assertThat(stopped.claimed()).isEqualTo(1);
        assertThat(stopped.count(ItemOutcome.RELEASED)).isEqualTo(1);
        assertThat(ids.stream().map(this::recovery).filter(s -> s.lastEvent().equals("RELEASED")))
                .singleElement().satisfies(s -> {
                    assertThat(s.status()).isEqualTo(Status.SCHEDULED);
                    assertThat(s.totalAttempts()).as("a release counts nothing").isZero();
                });
        assertThat(pass(recovery(g, ReconciliationFaults.NONE, 3)).count(ItemOutcome.RECOVERED)).isEqualTo(2);
        assertThat(allocations(t)).isEqualTo(3);
        auditsClean(t);
    }

    @Test
    void aSlowFirstNotificationNeverLetsAQueuedLeaseExpireUnderAnotherWorker() throws Exception {
        // Two parked notifications. Worker A claims the first and is slowed down past its lease; worker B then takes
        // the expired first item and the second one. Claims are made one at a time just before processing, so A
        // never held a lease on the second notification, and A re-checks its lease before processing the first,
        // so it does not start work that B has already taken over.
        TenantId t = newTenant();
        String g = group();
        invoice(t, "inv-1", 1000);
        invoice(t, "inv-2", 1000);
        UUID parked1 = parkedPayment(g, t, payment(t, "pay-1", "inv-1", 100));
        UUID parked2 = parkedPayment(g, t, payment(t, "pay-2", "inv-2", 100));
        recoveries.enroll(g, 10);
        // Both are enrolled due at the same now(); the claim breaks the tie by failed_record_id, a random UUID. So
        // "first" is whichever A claims, not whichever was parked first (2F: this assumption made the test flaky).

        CountDownLatch claimedFirst = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        List<UUID> processedByA = java.util.Collections.synchronizedList(new ArrayList<>());
        List<UUID> claimedByA = java.util.Collections.synchronizedList(new ArrayList<>());
        ParkedRecovery a = recovery(g, ReconciliationFaults.NONE, 3, new ParkedRecovery.Faults() {
            @Override
            public void afterClaim(Claim claim) {
                claimedByA.add(claim.id());
                if (claimedByA.size() == 1) {
                    claimedFirst.countDown();
                    try {
                        if (!resume.await(60, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("never resumed");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(e);
                    }
                }
            }

            @Override
            public void afterProcessing(Claim claim, NotificationProcessor.RedriveOutcome outcome) {
                processedByA.add(claim.id());
            }
        });
        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            Future<PassReport> passA = pool.submit(() -> a.runPass("recovery:a", () -> true));
            assertThat(claimedFirst.await(30, TimeUnit.SECONDS)).isTrue();
            assertThat(claimedByA).hasSize(1);
            UUID first = claimedByA.getFirst();
            assertThat(first).isIn(parked1, parked2);
            UUID second = first.equals(parked1) ? parked2 : parked1;
            assertThat(recovery(second).status()).as("A holds no lease on the second notification")
                    .isEqualTo(Status.SCHEDULED);
            awaitDue(first);                                  // A's lease has expired by the database clock

            PassReport b = recovery(g, ReconciliationFaults.NONE, 3).runPass("recovery:b", () -> true);
            assertThat(b.count(ItemOutcome.RECOVERED)).isEqualTo(2);

            resume.countDown();
            PassReport reportA = passA.get(60, TimeUnit.SECONDS);
            assertThat(reportA.items()).singleElement().satisfies(i -> {
                assertThat(i.failedRecordId()).isEqualTo(first);
                assertThat(i.outcome()).isEqualTo(ItemOutcome.LEASE_LOST);
                assertThat(i.detail()).contains("before processing started");
            });
            assertThat(processedByA).as("A started no processing at all").isEmpty();
            assertThat(claimedByA).as("A never claimed the second notification").containsExactly(first);
        } finally {
            resume.countDown();
            pool.shutdownNow();
        }
        UUID first = claimedByA.getFirst();
        UUID second = first.equals(parked1) ? parked2 : parked1;
        assertThat(recoveries.history(second)).extracting(RecoveryRepository.Event::actor)
                .as("only B ever touched the second notification").containsExactly("enrolment", "recovery:b", "recovery:b");
        assertThat(recoveries.history(first)).extracting(RecoveryRepository.Event::event)
                .containsExactly("ENROLLED", "CLAIMED", "CLAIMED", "RECOVERED");
        assertThat(recoveries.history(first).get(2).detail()).isEqualTo("claimed after the lease of recovery:a expired");
        assertThat(allocations(t)).isEqualTo(2);
        auditsClean(t);
    }

    // ---- the window between the financial commit and the completion record -------------------------------------

    @Test
    void aCrashAfterTheFinancialCommitBeforeCompletionIsRecordedCreatesNoSecondEffect() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 600);
        String g = group();
        UUID id = parkedPayment(g, t, pay);
        ParkedRecovery crashing = recovery(g, ReconciliationFaults.NONE, 3, new ParkedRecovery.Faults() {
            @Override
            public void afterProcessing(Claim claim, NotificationProcessor.RedriveOutcome outcome) {
                assertThat(outcome).isInstanceOf(NotificationProcessor.Redriven.class);
                throw new IllegalStateException("killed before recording completion");
            }
        });
        assertThatThrownBy(() -> pass(crashing)).hasMessage("killed before recording completion");
        // The financial work and its marker committed; the recovery does not know it yet.
        assertThat(state(t, pay.paymentId())).isEqualTo("RECONCILED");
        assertThat(allocations(t)).isEqualTo(1);
        assertThat(markers.findByTenant(g, t)).hasSize(1);
        assertThat(recovery(id).status()).isEqualTo(Status.LEASED);
        String after = financialSnapshot(t);

        awaitDue(id);
        PassReport retry = pass(recovery(g, ReconciliationFaults.NONE, 3));
        assertThat(retry.items()).singleElement().satisfies(i -> {
            assertThat(i.outcome()).isEqualTo(ItemOutcome.RECOVERED);
            assertThat(i.detail()).startsWith("already complete");
        });
        assertThat(recovery(id).completion()).isEqualTo(Completion.ALREADY_COMPLETE);
        assertThat(financialSnapshot(t)).as("the retry created no financial effect").isEqualTo(after);
        assertThat(markers.findByTenant(g, t)).hasSize(1);
        auditsClean(t);
    }

    @Test
    void aFailedCompletionWriteIsUncertainAndTheRetryFindsTheWorkComplete() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 600);
        String g = group();
        UUID id = parkedPayment(g, t, pay);
        // PostgreSQL refuses only the completion of this recovery (a test-only trigger).
        ADMIN.sql("""
                CREATE OR REPLACE FUNCTION it_refuse_completion() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    RAISE EXCEPTION 'injected completion failure' USING ERRCODE = 'check_violation';
                END $$""").update();
        ADMIN.sql("CREATE TRIGGER it_refuse_completion BEFORE UPDATE ON consumer_recovery_state FOR EACH ROW WHEN "
                + "(NEW.last_event = 'RECOVERED' AND NEW.failed_record_id = '" + id + "') EXECUTE FUNCTION "
                + "it_refuse_completion()").update();
        try {
            PassReport report = pass(recovery(g, ReconciliationFaults.NONE, 3));
            assertThat(report.items()).singleElement().satisfies(i -> {
                assertThat(i.outcome()).as("never labelled recovered").isEqualTo(ItemOutcome.UNCERTAIN);
                assertThat(i.detail()).contains("23514").doesNotContain("injected");
            });
        } finally {
            ADMIN.sql("DROP TRIGGER it_refuse_completion ON consumer_recovery_state").update();
            ADMIN.sql("DROP FUNCTION it_refuse_completion()").update();
        }
        assertThat(recovery(id).status()).isEqualTo(Status.LEASED);
        assertThat(allocations(t)).isEqualTo(1);
        String after = financialSnapshot(t);

        awaitDue(id);
        assertThat(pass(recovery(g, ReconciliationFaults.NONE, 3)).count(ItemOutcome.RECOVERED)).isEqualTo(1);
        assertThat(recovery(id).completion()).isEqualTo(Completion.ALREADY_COMPLETE);
        assertThat(financialSnapshot(t)).isEqualTo(after);

        // An uncertain write that did commit: asking again with the same lease changes nothing more.
        State done = recovery(id);
        assertThat(recoveries.complete(id, UUID.randomUUID(), Completion.PROCESSED, "recovery:it", "again")).isFalse();
        assertThat(recovery(id)).isEqualTo(done);
        assertThat(recoveries.history(id)).filteredOn(e -> e.event().equals("RECOVERED")).hasSize(1);
        auditsClean(t);
    }

    // ---- races with the sweeper and the Kafka path -------------------------------------------------------------

    @Test
    void recoveryRacingTheSweeperAndTheKafkaPathAllocatesEveryPaymentOnce() throws Exception {
        TenantId t = newTenant();
        String g = group();
        int n = 6;
        List<IngestionResult> pays = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            invoice(t, "inv-" + i, 1000);
            IngestionResult p = payment(t, "pay-" + i, "inv-" + i, 400);
            parkedPayment(g, t, p);
            pays.add(p);
        }
        recoveries.enroll(g, 100);
        // Genuine copies of the same notifications at other coordinates, as Kafka would redeliver them.
        List<Delivery> copies = pays.stream().map(p -> stored(t, p.ingestId())).toList();
        CyclicBarrier start = new CyclicBarrier(4);
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            List<Future<?>> tasks = new ArrayList<>();
            tasks.add(pool.submit((Callable<Object>) () -> {
                start.await(30, TimeUnit.SECONDS);
                return recovery(g, ReconciliationFaults.NONE, 3).runPass("recovery:a", () -> true);
            }));
            tasks.add(pool.submit((Callable<Object>) () -> {
                start.await(30, TimeUnit.SECONDS);
                return recovery(g, ReconciliationFaults.NONE, 3).runPass("recovery:b", () -> true);
            }));
            tasks.add(pool.submit((Callable<Object>) () -> {
                start.await(30, TimeUnit.SECONDS);
                return reconciliation.sweep(t, 100);
            }));
            tasks.add(pool.submit((Callable<Object>) () -> {
                start.await(30, TimeUnit.SECONDS);
                NotificationProcessor kafkaPath = new NotificationProcessor(g, TXM, JDBC, CLOCK, new Limits(3, 2, 10));
                List<Object> results = new ArrayList<>();
                for (Delivery d : copies) {
                    results.add(kafkaPath.process(d));
                }
                return results;
            }));
            for (Future<?> f : tasks) {
                f.get(120, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }
        // Whatever is not recovered yet (claimed by nobody in time) is recovered by a later pass.
        ParkedRecovery later = recovery(g, ReconciliationFaults.NONE, 3);
        for (int i = 0; i < 5 && recoveries.list(g, Status.RECOVERED, 100).size() < n; i++) {
            recoveries.list(g, null, 100).stream().filter(s -> s.status() != Status.RECOVERED)
                    .forEach(s -> awaitDue(s.failedRecordId()));
            pass(later);
        }
        assertThat(recoveries.list(g, null, 100)).hasSize(n)
                .allSatisfy(s -> assertThat(s.status()).isEqualTo(Status.RECOVERED));
        assertThat(pays).allSatisfy(p -> assertThat(state(t, p.paymentId())).isEqualTo("RECONCILED"));
        assertThat(allocations(t)).as("one allocation per payment, whoever came first").isEqualTo(n);
        assertThat(JDBC.sql("""
                SELECT count(*) FROM allocations WHERE tenant_id = :t GROUP BY payment_id HAVING count(*) > 1""")
                .param("t", t.value()).query(Long.class).list()).isEmpty();
        assertThat(markers.findByTenant(g, t)).as("one marker per notification").hasSize(n);
        auditsClean(t);
    }

    @Test
    void aKafkaCopyThatCompletedFirstMakesTheRecoveryAlreadyComplete() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 600);
        String g = group();
        UUID id = parkedPayment(g, t, pay);
        assertThat(new NotificationProcessor(g, TXM, JDBC, CLOCK, new Limits(3, 2, 10)).process(stored(t, pay.ingestId())))
                .isInstanceOf(Completed.class);
        String after = financialSnapshot(t);
        assertThat(pass(recovery(g, ReconciliationFaults.NONE, 3)).count(ItemOutcome.RECOVERED)).isEqualTo(1);
        assertThat(recovery(id).completion()).isEqualTo(Completion.ALREADY_COMPLETE);
        assertThat(financialSnapshot(t)).isEqualTo(after);
        auditsClean(t);
    }

    @Test
    void aPaymentTheSweeperReconciledIsRecoveredWithAnUnchangedMarker() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 600);
        String g = group();
        UUID id = parkedPayment(g, t, pay);
        assertThat(reconciliation.sweep(t, 10).failures()).isEmpty();
        String after = financialSnapshot(t);
        assertThat(pass(recovery(g, ReconciliationFaults.NONE, 3)).items()).singleElement()
                .satisfies(i -> assertThat(i.detail()).isEqualTo("recovered by redrive: UNCHANGED"));
        assertThat(recovery(id).completion()).isEqualTo(Completion.PROCESSED);
        assertThat(financialSnapshot(t)).isEqualTo(after);
        auditsClean(t);
    }

    // ---- database guards (V10) ---------------------------------------------------------------------------------

    @Test
    void theDatabaseEnforcesTheStateMachineTheHistoryAndImmutability() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 600);
        String g = group();
        UUID id = parkedPayment(g, t, pay);
        String tx = "consumer_recovery_state_transition";

        // Enrolment: only a parked notification, in its own group, starting from nothing.
        assertViolation(() -> JDBC.sql("""
                INSERT INTO consumer_recovery_state (failed_record_id, consumer_group, status, budget_round,
                    business_attempts, infrastructure_attempts, total_attempts, next_attempt_at, last_event, last_detail,
                    last_actor, version)
                VALUES (:id, 'another-group', 'SCHEDULED', 1, 0, 0, 0, now(), 'ENROLLED', 'x', 'x', 1)""")
                .param("id", id).update(), CHECK_VIOLATION, tx);
        assertViolation(() -> JDBC.sql("""
                INSERT INTO consumer_recovery_state (failed_record_id, consumer_group, status, budget_round,
                    business_attempts, infrastructure_attempts, total_attempts, next_attempt_at, last_event, last_detail,
                    last_actor, version)
                VALUES (:id, :g, 'MANUAL_REVIEW', 1, 0, 0, 0, now(), 'ENROLLED', 'x', 'x', 1)""")
                .param("id", id).param("g", g).update(), CHECK_VIOLATION, tx);
        assertViolation(() -> JDBC.sql("""
                INSERT INTO consumer_recovery_state (failed_record_id, consumer_group, status, budget_round,
                    business_attempts, infrastructure_attempts, total_attempts, next_attempt_at, last_event, last_detail,
                    last_actor, version)
                VALUES (gen_random_uuid(), :g, 'SCHEDULED', 1, 0, 0, 0, now(), 'ENROLLED', 'x', 'x', 1)""")
                .param("g", g).update(), CHECK_VIOLATION, tx);
        assertThat(recoveries.enroll(g, 10)).isEqualTo(1);
        assertThat(recoveries.enroll(g, 10)).as("once").isZero();

        // Transitions that do not exist.
        assertViolation(() -> JDBC.sql("""
                UPDATE consumer_recovery_state SET status = 'RECOVERED', completion = 'PROCESSED', completed_at = now(),
                       total_attempts = total_attempts + 1, last_event = 'RECOVERED', version = version + 1,
                       updated_at = now() WHERE failed_record_id = :id""").param("id", id).update(), CHECK_VIOLATION, tx);
        assertViolation(() -> JDBC.sql("""
                UPDATE consumer_recovery_state SET status = 'SCHEDULED', budget_round = 2, next_attempt_at = now(),
                       last_event = 'REDRIVE_REQUESTED', last_actor = 'operator:x', version = version + 1,
                       updated_at = now() WHERE failed_record_id = :id""").param("id", id).update(), CHECK_VIOLATION, tx);
        assertViolation(() -> JDBC.sql("""
                UPDATE consumer_recovery_state SET last_detail = 'quiet edit', version = version + 2, updated_at = now()
                 WHERE failed_record_id = :id""").param("id", id).update(), CHECK_VIOLATION, tx);

        Claim claim = recoveries.claim(g, 10, Duration.ofMinutes(1), "recovery:it").getFirst();
        // RECOVERED requires the processed-event marker: the payment was not processed.
        assertViolation(() -> recoveries.complete(id, claim.token(), Completion.PROCESSED, "recovery:it", "claimed"),
                CHECK_VIOLATION, tx);
        // An infrastructure failure never exhausts a budget, not even with raw SQL.
        assertViolation(() -> JDBC.sql("""
                UPDATE consumer_recovery_state SET status = 'MANUAL_REVIEW', lease_token = NULL, lease_owner = NULL,
                       lease_expires_at = NULL, business_attempts = business_attempts + 1,
                       total_attempts = total_attempts + 1, last_event = 'EXHAUSTED', last_category = 'INFRASTRUCTURE',
                       version = version + 1, updated_at = now() WHERE failed_record_id = :id""").param("id", id)
                .update(), CHECK_VIOLATION, tx);
        assertThatThrownBy(() -> recoveries.exhaust(id, claim.token(), FailureCategory.INFRASTRUCTURE, null, "x",
                "recovery:it")).isInstanceOf(IllegalArgumentException.class);
        // A redrive is an operator's.
        assertThat(recoveries.exhaust(id, claim.token(), FailureCategory.PROCESSING_FAILED, null, "x", "recovery:it"))
                .isTrue();
        assertViolation(() -> JDBC.sql("""
                UPDATE consumer_recovery_state SET status = 'SCHEDULED', budget_round = budget_round + 1,
                       business_attempts = 0, infrastructure_attempts = 0, next_attempt_at = now(),
                       last_event = 'REDRIVE_REQUESTED', last_category = NULL, last_actor = 'recovery:it',
                       version = version + 1, updated_at = now() WHERE failed_record_id = :id""").param("id", id)
                .update(), CHECK_VIOLATION, tx);
        assertThatThrownBy(() -> recoveries.requestRedrive(id, 1, "Not An Operator", "x"))
                .isInstanceOf(IllegalArgumentException.class);

        // History: written by the database, equal to the state version, immutable.
        int version = recovery(id).version();
        assertThat(recoveries.history(id)).hasSize(version).last().satisfies(e -> assertThat(e.event()).isEqualTo("EXHAUSTED"));
        assertViolation(() -> JDBC.sql("""
                INSERT INTO consumer_recovery_events (failed_record_id, seq, event, from_status, to_status, budget_round,
                    business_attempts, infrastructure_attempts, total_attempts, detail, actor, next_attempt_at)
                VALUES (:id, :seq, 'RECOVERED', 'LEASED', 'RECOVERED', 1, 0, 0, 1, 'forged', 'x', now())""")
                .param("id", id).param("seq", version + 1).update(), CHECK_VIOLATION,
                "consumer_recovery_events_matches_state");
        assertDeniedToRuntimeAndRefusedForOwner("UPDATE consumer_recovery_events SET detail = detail", "immutable");
        assertDeniedToRuntimeAndRefusedForOwner("DELETE FROM consumer_recovery_events", "immutable");
        assertDeniedToRuntimeAndRefusedForOwner("TRUNCATE consumer_recovery_events", "immutable");
        assertDeniedToRuntimeAndRefusedForOwner("DELETE FROM consumer_recovery_state", "immutable");
        assertDeniedToRuntimeAndRefusedForOwner("TRUNCATE consumer_recovery_state CASCADE", "immutable");
        // Identity columns are not even updatable by the runtime role.
        assertThatThrownBy(() -> JDBC.sql("UPDATE consumer_recovery_state SET consumer_group = consumer_group").update())
                .hasMessageContaining("permission denied");
        assertThatThrownBy(() -> JDBC.sql("UPDATE consumer_recovery_state SET created_at = created_at").update())
                .hasMessageContaining("permission denied");

        // A final state is final, for the owner too.
        assertThatThrownBy(() -> recoveries.requestRedrive(id, 0, "ops", "x")).isInstanceOf(IllegalArgumentException.class);
        assertThat(recoveries.requestRedrive(id, 1, "ops", "fixed").outcome()).isEqualTo(RedriveOutcome.REQUESTED);
        assertThat(pass(recovery(g, ReconciliationFaults.NONE, 3)).count(ItemOutcome.RECOVERED)).isEqualTo(1);
        assertViolation(() -> OWNER.sql("""
                UPDATE consumer_recovery_state SET status = 'SCHEDULED', completion = NULL, completed_at = NULL,
                       last_event = 'RELEASED', version = version + 1, updated_at = now()
                 WHERE failed_record_id = :id""").param("id", id).update(), CHECK_VIOLATION, tx);
        assertThat(recovery(id).status()).isEqualTo(Status.RECOVERED);
        auditsClean(t);
    }

    @Test
    void aRedriveAppliesAtMostOncePerRoundEvenWhenRepeatedRacedOrDelayed() throws Exception {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 600);
        String g = group();
        UUID id = parkedPayment(g, t, pay);
        assertThat(recoveries.requestRedrive(id, 1, "ops", "early").outcome()).as("not enrolled yet")
                .isEqualTo(RedriveOutcome.NOT_FOUND);
        ParkedRecovery broken = recovery(g, failing(pay.paymentId()), 1);
        assertThat(pass(broken).count(ItemOutcome.EXHAUSTED)).isEqualTo(1);
        List<RecoveryRepository.Event> firstRound = recoveries.history(id);

        // Round 1 is redriven; round 2 fails too and ends in MANUAL_REVIEW again.
        assertThat(recoveries.requestRedrive(id, 1, "ops", "cause fixed").outcome()).isEqualTo(RedriveOutcome.REQUESTED);
        assertThat(pass(broken).count(ItemOutcome.EXHAUSTED)).isEqualTo(1);
        State exhaustedAgain = recovery(id);
        assertThat(exhaustedAgain.status()).isEqualTo(Status.MANUAL_REVIEW);
        assertThat(exhaustedAgain.budgetRound()).isEqualTo(2);
        List<RecoveryRepository.Event> beforeDuplicate = recoveries.history(id);

        // A delayed duplicate of the round-1 request arrives now. Without the expected round it would open round 3;
        // with it, it is stale: no state change, no history row.
        RecoveryRepository.RedriveResult duplicate = recoveries.requestRedrive(id, 1, "ops", "cause fixed");
        assertThat(duplicate.outcome()).isEqualTo(RedriveOutcome.STALE);
        assertThat(duplicate.state()).contains(exhaustedAgain);
        assertThat(recovery(id)).isEqualTo(exhaustedAgain);
        assertThat(recoveries.history(id)).isEqualTo(beforeDuplicate);

        // An intentional redrive of round 2, raced by six operators: exactly one opens round 3, the rest are stale.
        int racers = 6;
        CyclicBarrier start = new CyclicBarrier(racers);
        ExecutorService pool = Executors.newFixedThreadPool(racers);
        try {
            List<Future<RedriveOutcome>> futures = new ArrayList<>();
            for (int i = 0; i < racers; i++) {
                String operator = "ops" + i;
                futures.add(pool.submit(() -> {
                    start.await(30, TimeUnit.SECONDS);
                    return recoveries.requestRedrive(id, 2, operator, "second fix").outcome();
                }));
            }
            List<RedriveOutcome> outcomes = new ArrayList<>();
            for (Future<RedriveOutcome> f : futures) {
                outcomes.add(f.get(60, TimeUnit.SECONDS));
            }
            assertThat(outcomes).filteredOn(o -> o == RedriveOutcome.REQUESTED).hasSize(1);
            assertThat(outcomes).filteredOn(o -> o == RedriveOutcome.STALE).hasSize(racers - 1);
        } finally {
            pool.shutdownNow();
        }
        State s = recovery(id);
        assertThat(s.budgetRound()).as("one new round per accepted request").isEqualTo(3);
        assertThat(recoveries.requestRedrive(id, 3, "ops", "too soon").outcome()).as("round 3 has not ended")
                .isEqualTo(RedriveOutcome.NOT_IN_MANUAL_REVIEW);
        assertThat(recovery(id)).isEqualTo(s);
        assertThat(recoveries.history(id)).startsWith(firstRound.toArray(RecoveryRepository.Event[]::new));
        assertThat(recoveries.history(id)).filteredOn(e -> e.event().equals("REDRIVE_REQUESTED")).hasSize(2);
        assertThat(pass(recovery(g, ReconciliationFaults.NONE, 1)).count(ItemOutcome.RECOVERED)).isEqualTo(1);
        assertThat(recoveries.requestRedrive(id, 3, "ops", "late").outcome()).isEqualTo(RedriveOutcome.ALREADY_RECOVERED);
        assertThat(allocations(t)).isEqualTo(1);
        auditsClean(t);
    }

    @Test
    void theStoredBytesAreWhatIsRedrivenNotKafka() {
        // The parked record's bytes are the notification itself: parsing them yields the parked verified identity.
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 600);
        String g = group();
        UUID id = parkedPayment(g, t, pay);
        ConsumerFailureRepository.Parked parked = failures.findParked(id).orElseThrow();
        assertThat(EventCodec.parse(EventType.PAYMENT_RECEIVED, parked.record().key(), parked.record().value()).eventId())
                .isEqualTo(parked.verifiedEventId());
        // The outbox row may say anything about publication; recovery neither reads nor changes it.
        String outboxBefore = ADMIN.sql("SELECT string_agg(o::text, '|' ORDER BY event_id) FROM outbox o WHERE tenant_id = :t")
                .param("t", t.value()).query(String.class).single();
        assertThat(pass(recovery(g, ReconciliationFaults.NONE, 3)).count(ItemOutcome.RECOVERED)).isEqualTo(1);
        assertThat(ADMIN.sql("SELECT string_agg(o::text, '|' ORDER BY event_id) FROM outbox o WHERE tenant_id = :t")
                .param("t", t.value()).query(String.class).single()).isEqualTo(outboxBefore);
        auditsClean(t);
    }
}
