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
import dev.ledgerflow.events.LedgerEvent;
import dev.ledgerflow.events.LedgerTopics;
import dev.ledgerflow.events.PartitionKeys;
import dev.ledgerflow.events.PaymentReceived;
import dev.ledgerflow.persistence.ConsumerFailureRepository.Attempt;
import dev.ledgerflow.persistence.ConsumerFailureRepository.FailedRecord;
import dev.ledgerflow.persistence.NotificationProcessor.AlreadyComplete;
import dev.ledgerflow.persistence.NotificationProcessor.Completed;
import dev.ledgerflow.persistence.NotificationProcessor.Delivery;
import dev.ledgerflow.persistence.NotificationProcessor.Limits;
import dev.ledgerflow.persistence.NotificationProcessor.Parked;
import dev.ledgerflow.persistence.NotificationProcessor.Quarantined;
import dev.ledgerflow.persistence.NotificationProcessor.Result;
import dev.ledgerflow.persistence.QuarantineRepository.Reason;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

/**
 * Stage 2E.0 (ADR-0019), without Kafka: durable retry evidence, retry budgets that survive restarts (a new processor
 * per attempt, its in-memory delivery attempt always 1), parking only after the parking row commits, recognition of a
 * parked notification on redelivery, exact-byte collisions, and the V9 database guards. Parking never writes a
 * processed-event marker and never changes a financial row; the recovery sweep still reconciles from PostgreSQL.
 */
class ConsumerRetryParkingIT extends PostgresTestSupport {

    private static final Instant T0 = Instant.parse("2026-01-01T10:00:00.123456Z");
    private static final DataSourceTransactionManager TXM = new DataSourceTransactionManager(DATA_SOURCE);
    private static final Clock CLOCK = Clock.systemUTC();
    private static final AtomicLong OFFSETS = new AtomicLong(1_000_000);
    private static final UUID TOPIC_ID = UUID.randomUUID();

    private final InvoiceIssuanceService issuing = new InvoiceIssuanceService(TXM, JDBC, CLOCK, NotificationMode.OUTBOX);
    private final PaymentIngestionService ingesting = new PaymentIngestionService(TXM, JDBC, CLOCK, NotificationMode.OUTBOX);
    private final OutboxRepository outbox = new OutboxRepository(JDBC);
    private final ProcessedEventRepository markers = new ProcessedEventRepository(JDBC);
    private final ConsumerFailureRepository failures = new ConsumerFailureRepository(JDBC);
    private final ReconciliationService reconciliation = new ReconciliationService(TXM, JDBC, CLOCK);

    // ---- helpers ----------------------------------------------------------------------------------------------

    private static String group() {
        byte[] b = new byte[4];
        ThreadLocalRandom.current().nextBytes(b);
        return "it-retry-" + HexFormat.of().formatHex(b);
    }

    private static Money usd(long minor) {
        return Money.ofMinor(minor, CurrencyCode.USD);
    }

    private static NotificationProcessor processor(String group, Limits limits, ReconciliationFaults faults) {
        return new NotificationProcessor(group, TXM, JDBC, limits, new ReconciliationService(TXM, JDBC, CLOCK, faults));
    }

    /** Fails every reconciliation of {@code paymentId} with {@code failure}, once its locks are held. */
    private static ReconciliationFaults failing(UUID paymentId, RuntimeException failure) {
        return new ReconciliationFaults() {
            @Override
            public void at(Point point) {
            }

            @Override
            public void at(Point point, UUID payment) {
                if (point == Point.LOCKS_HELD && payment.equals(paymentId)) {
                    throw failure;
                }
            }
        };
    }

    private static Delivery delivery(String topic, UUID topicId, byte[] key, byte[] value) {
        int partition = key == null ? 0
                : PartitionKeys.partitionFor(new String(key, StandardCharsets.UTF_8), LedgerTopics.PARTITIONS);
        return new Delivery(topic, topicId, partition, OFFSETS.incrementAndGet(), key, value, 1);
    }

    private static Delivery delivery(LedgerEvent event) {
        return delivery(event.type().topic(), TOPIC_ID, EventCodec.keyBytes(event), EventCodec.serialize(event));
    }

    /** The same coordinates and bytes, delivered again (by a restarted consumer: attempt 1 again). */
    private static Delivery again(Delivery d) {
        return new Delivery(d.topic(), d.topicId(), d.partition(), d.offset(), d.key(), d.value(), 1);
    }

    private Delivery stored(TenantId t, UUID recordId) {
        OutboxRepository.Entry e = outbox.findByTenant(t).stream().filter(x -> x.recordId().equals(recordId))
                .findFirst().orElseThrow();
        return delivery(e.topic(), TOPIC_ID, e.partitionKey().getBytes(StandardCharsets.UTF_8), e.payload());
    }

    private void invoice(TenantId t, String ref, long amount) {
        issuing.issue(new InvoiceSubmission(t, "billing", ref, usd(amount), T0, null));
    }

    private IngestionResult payment(TenantId t, String ref, String invoiceRef, long amount) {
        return ingesting.ingest(PaymentSubmission.v1(t, "ledgersim", "evt-" + ref, ref,
                invoiceRef == null ? null : InvoiceReference.qualified("billing", invoiceRef), usd(amount), T0));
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

    private static void auditsClean(TenantId t) {
        assertThat(new LedgerAudit(JDBC).run().nonZero()).as("ledger audit").isEmpty();
        assertThat(new BusinessPostingAudit(JDBC).run(t).nonZero()).as("business posting audit").isEmpty();
    }

    private FailedRecord failedRecord(String group, Delivery d) {
        return failures.findRecord(group, d.topic(), d.topicId(), d.partition(), d.offset()).orElseThrow();
    }

    private List<Attempt> attempts(String group, Delivery d) {
        return failures.attempts(failedRecord(group, d).id());
    }

    private static void asOwner(String sql) {
        OWNER.sql(sql).update();
    }

    // ---- processing failures: counted durably, parked, recognised, recovered by the sweep ----------------------

    @Test
    void aProcessingFailureIsParkedAfterItsDurableBudgetAcrossRestartsAndRecognisedOnRedelivery() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 600);
        String g = group();
        Limits limits = new Limits(3, 2, 10, 10, 3);
        ReconciliationFaults broken = failing(pay.paymentId(), new IllegalStateException("injected invariant failure"));
        Delivery d = stored(t, pay.ingestId());
        PaymentReceived message = (PaymentReceived) EventCodec.parse(EventType.PAYMENT_RECEIVED, d.key(), d.value());
        String before = financialSnapshot(t);

        // Three restarts: each process starts its in-memory delivery count at 1; the durable count decides.
        for (int attempt = 1; attempt <= 2; attempt++) {
            assertThatThrownBy(() -> processor(g, limits, broken).process(again(d)))
                    .as("attempt within the budget: not acknowledged").hasMessageContaining("injected invariant failure");
        }
        Result third = processor(g, limits, broken).process(again(d));
        assertThat(third).isEqualTo(new Parked(FailureCategory.PROCESSING_FAILED, 3, true));

        FailedRecord record = failedRecord(g, d);
        assertThat(record.key()).isEqualTo(d.key());
        assertThat(record.value()).isEqualTo(d.value());
        assertThat(record.topicId()).isEqualTo(TOPIC_ID);
        assertThat(record.claimedEventId()).isEqualTo(message.eventId());
        assertThat(record.claimedTenantId()).isEqualTo(t.value());
        assertThat(record.claimedEventType()).isEqualTo("payment.received");
        assertThat(record.claimedRecordId()).isEqualTo(pay.ingestId());
        assertThat(attempts(g, d)).extracting(Attempt::attemptNo).containsExactly(1, 2, 3);
        assertThat(attempts(g, d)).allSatisfy(a -> {
            assertThat(a.category()).isEqualTo(FailureCategory.PROCESSING_FAILED);
            assertThat(a.deliveryAttempt()).as("the in-memory count restarted every time").isEqualTo(1);
            assertThat(a.detail()).isEqualTo("PROCESSING_FAILED: IllegalStateException")
                    .as("never the exception text").doesNotContain("injected");
        });
        ConsumerFailureRepository.Parked parked = failures.findParkedByGroup(g).getFirst();
        assertThat(parked.verifiedEventId()).as("verified against PostgreSQL").isEqualTo(message.eventId());
        assertThat(parked.attempts()).isEqualTo(3);

        // Parking is not reconciliation.
        assertThat(markers.findByTenant(g, t)).as("no processed-event marker").isEmpty();
        assertThat(state(t, pay.paymentId())).isEqualTo("PENDING_EVALUATION");
        assertThat(financialSnapshot(t)).as("no financial row changed").isEqualTo(before);

        // Redelivered (even to a healthy processor): recognised as parked, not attempted again, nothing written.
        assertThat(processor(g, limits, ReconciliationFaults.NONE).process(again(d)))
                .isEqualTo(new Parked(FailureCategory.PROCESSING_FAILED, 3, false));
        assertThat(attempts(g, d)).hasSize(3);
        assertThat(markers.findByTenant(g, t)).isEmpty();

        // The payment's durable pending state is what recovery reads: once the cause is gone, the sweep reconciles it.
        assertThat(reconciliation.sweep(t, 10).failures()).isEmpty();
        assertThat(state(t, pay.paymentId())).isEqualTo("RECONCILED");
        assertThat(allocations(t)).isEqualTo(1);
        assertThat(markers.findByTenant(g, t)).as("the sweep writes no marker either").isEmpty();
        // A later genuine copy at other coordinates completes normally, with no second financial effect.
        assertThat(processor(g, limits, ReconciliationFaults.NONE).process(stored(t, pay.ingestId())))
                .isInstanceOfSatisfying(Completed.class, c -> assertThat(c.outcome()).isEqualTo("UNCHANGED"));
        assertThat(allocations(t)).isEqualTo(1);
        auditsClean(t);
    }

    @Test
    void aNotificationThatCompletedAfterFailingIsNeverParked() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 1000);
        String g = group();
        Delivery d = stored(t, pay.ingestId());
        // The first attempt fails; then another copy completes the work (a lost commit acknowledgment looks the same).
        assertThatThrownBy(() -> processor(g, new Limits(3, 2, 10, 10, 2),
                failing(pay.paymentId(), new IllegalStateException("x"))).process(again(d)));
        assertThat(processor(g, new Limits(3, 2, 10), ReconciliationFaults.NONE).process(stored(t, pay.ingestId())))
                .isInstanceOf(Completed.class);
        // The failed coordinates delivered again: complete, not a second failure towards the budget.
        Result r = processor(g, new Limits(3, 2, 10, 10, 2), failing(pay.paymentId(), new IllegalStateException("x")))
                .process(again(d));
        assertThat(r).isInstanceOf(AlreadyComplete.class);
        assertThat(attempts(g, d)).hasSize(1);
        assertThat(failures.findParkedByGroup(g)).as("a complete notification is never parked").isEmpty();
        // And the database refuses to park it whoever tries (the processor also checks the marker before parking).
        // With the genuine verified identity, so that the marker is the only reason.
        FailedRecord stored = failedRecord(g, d);
        assertViolation(() -> failures.park(stored.id(), FailureCategory.PROCESSING_FAILED, stored.claimedEventId(), "x"),
                CHECK_VIOLATION, "consumer_parked_notifications_matches_attempts");
        auditsClean(t);
    }

    // ---- infrastructure: recorded, never parked ----------------------------------------------------------------

    @Test
    void infrastructureFailuresAreRecordedButNeverParked() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 400);
        String g = group();
        Limits tight = new Limits(1, 2, 10, 1, 1);              // every parking budget is one attempt
        Delivery d = stored(t, pay.ingestId());
        ReconciliationFaults down = failing(pay.paymentId(), new DataAccessResourceFailureException("connection lost"));
        for (int i = 0; i < 4; i++) {
            assertThatThrownBy(() -> processor(g, tight, down).process(again(d)))
                    .isInstanceOf(DataAccessResourceFailureException.class);
        }
        // A revoked privilege is the environment too, not the record.
        asOwner("REVOKE INSERT ON consumer_processed_events FROM ledgerflow_runtime");
        try {
            assertThatThrownBy(() -> processor(g, tight, ReconciliationFaults.NONE).process(again(d)))
                    .hasMessageContaining("permission denied");
        } finally {
            asOwner("GRANT INSERT ON consumer_processed_events TO ledgerflow_runtime");
        }
        assertThat(attempts(g, d)).hasSize(5).allSatisfy(a -> assertThat(a.category())
                .isEqualTo(FailureCategory.INFRASTRUCTURE));
        assertThat(attempts(g, d).getLast().sqlState()).isEqualTo("42501");
        assertThat(failures.findParkedByGroup(g)).as("never parked, whatever the count").isEmpty();
        assertThat(state(t, pay.paymentId())).isEqualTo("PENDING_EVALUATION");

        assertThat(processor(g, tight, ReconciliationFaults.NONE).process(again(d))).isInstanceOf(Completed.class);
        assertThat(attempts(g, d)).as("the history stays").hasSize(5);
        assertThat(markers.findByTenant(g, t)).hasSize(1);
        assertThat(allocations(t)).isEqualTo(1);
        auditsClean(t);
    }

    // ---- nothing durable, nothing acknowledged ----------------------------------------------------------------

    @Test
    void whenTheEvidenceCannotBeWrittenTheOriginalFailureIsThrown() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 400);
        String g = group();
        Delivery d = stored(t, pay.ingestId());
        asOwner("REVOKE INSERT ON consumer_retry_attempts FROM ledgerflow_runtime");
        try {
            Throwable thrown = org.assertj.core.api.Assertions.catchThrowable(() -> processor(g, new Limits(3, 2, 10, 1, 1),
                    failing(pay.paymentId(), new IllegalStateException("injected"))).process(again(d)));
            assertThat(thrown).isInstanceOf(IllegalStateException.class).hasMessage("injected");
            assertThat(thrown.getSuppressed()).singleElement().satisfies(s ->
                    assertThat(serverError(s).sqlState()).isEqualTo(INSUFFICIENT_PRIVILEGE));
        } finally {
            asOwner("GRANT INSERT ON consumer_retry_attempts TO ledgerflow_runtime");
        }
        assertThat(attempts(g, d)).as("no attempt stored").isEmpty();
        assertThat(failures.findParkedByGroup(g)).isEmpty();
    }

    @Test
    void aFailedParkingTransactionIsNotAcknowledgedAndTheRedeliveryParks() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 400);
        String g = group();
        Limits limits = new Limits(3, 2, 10, 10, 2);
        ReconciliationFaults broken = failing(pay.paymentId(), new IllegalStateException("injected"));
        Delivery d = stored(t, pay.ingestId());
        assertThatThrownBy(() -> processor(g, limits, broken).process(again(d))).hasMessage("injected");
        asOwner("REVOKE INSERT ON consumer_parked_notifications FROM ledgerflow_runtime");
        try {
            Throwable thrown = org.assertj.core.api.Assertions.catchThrowable(
                    () -> processor(g, limits, broken).process(again(d)));
            assertThat(thrown).as("budget reached but parking failed: not acknowledged").hasMessage("injected");
            assertThat(serverError(thrown.getSuppressed()[0]).sqlState()).isEqualTo(INSUFFICIENT_PRIVILEGE);
        } finally {
            asOwner("GRANT INSERT ON consumer_parked_notifications TO ledgerflow_runtime");
        }
        assertThat(failures.findParkedByGroup(g)).isEmpty();
        assertThat(processor(g, limits, broken).process(again(d)))
                .isEqualTo(new Parked(FailureCategory.PROCESSING_FAILED, 3, true));
        assertThat(attempts(g, d)).extracting(Attempt::attemptNo).containsExactly(1, 2, 3);
        assertThat(markers.findByTenant(g, t)).isEmpty();
        auditsClean(t);
    }

    // ---- missing records: counted durably, then quarantined ----------------------------------------------------

    @Test
    void aMissingRecordIsCountedDurablyAcrossRestartsThenQuarantined() {
        TenantId a = newTenant();
        TenantId b = newTenant();
        invoice(a, "inv-1", 1000);
        IngestionResult pay = payment(a, "pay-1", "inv-1", 1000);
        PaymentReceived real = outbox.paymentReceivedFor(a, pay.ingestId()).orElseThrow();
        PaymentReceived crossTenant = PaymentReceived.of(b, real.recordId(), real.recordHash(), real.payment(),
                real.transportEventId(), real.invoice(), real.recordedAt());
        String g = group();
        Delivery d = delivery(crossTenant);
        Limits limits = new Limits(3, 2, 10);
        for (int i = 0; i < 2; i++) {
            assertThatThrownBy(() -> processor(g, limits, ReconciliationFaults.NONE).process(again(d)))
                    .isInstanceOf(NotificationProcessor.RecordNotVisibleException.class);
        }
        assertThat(processor(g, limits, ReconciliationFaults.NONE).process(again(d)))
                .isEqualTo(new Quarantined(Reason.RECORD_NOT_FOUND, true));
        assertThat(attempts(g, d)).extracting(Attempt::category).containsOnly(FailureCategory.RECORD_NOT_FOUND)
                .hasSize(3);
        assertThat(failures.findParkedByGroup(g)).as("missing records are quarantined, never parked").isEmpty();
        assertThat(new QuarantineRepository(JDBC).findByGroup(g)).singleElement()
                .satisfies(q -> assertThat(q.detail()).endsWith("after 3 attempts"));
    }

    // ---- incomplete wake-ups ----------------------------------------------------------------------------------

    @Test
    void anIncompleteWakeUpIsParkedKeepingItsProgressAndTheSweepFinishesIt() {
        TenantId t = newTenant();
        String g = group();
        List<IngestionResult> waiting = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            IngestionResult p = payment(t, "pay-" + i, "inv-1", 100);
            processor(g, new Limits(3, 2, 10), ReconciliationFaults.NONE).process(stored(t, p.ingestId()));
            waiting.add(p);
        }
        assertThat(waiting).allSatisfy(p -> assertThat(state(t, p.paymentId())).isEqualTo("AWAITING_INVOICE"));
        // The invoice arrives without its inline wake-up (asynchronous mode, or a crash after its commit).
        InvoiceIssuanceService asyncIssuing = new InvoiceIssuanceService(TXM, JDBC, CLOCK, point -> {
            if (point == ReconciliationFaults.Point.INVOICE_COMMITTED) {
                throw new IllegalStateException("no inline wake-up");
            }
        }, outbox);
        assertThatThrownBy(() -> asyncIssuing.issue(new InvoiceSubmission(t, "billing", "inv-1", usd(1000), T0, null)));
        UUID inv = JDBC.sql("SELECT id FROM invoices WHERE tenant_id = :t").param("t", t.value()).query(UUID.class).single();
        Delivery note = stored(t, inv);

        Limits oneAtATime = new Limits(3, 1, 1, 2, 5);           // one payment per attempt, two attempts
        assertThatThrownBy(() -> processor(g, oneAtATime, ReconciliationFaults.NONE).process(again(note)))
                .isInstanceOf(NotificationProcessor.WakeIncompleteException.class);
        assertThat(processor(g, oneAtATime, ReconciliationFaults.NONE).process(again(note)))
                .isEqualTo(new Parked(FailureCategory.WAKE_INCOMPLETE, 2, true));
        long woken = waiting.stream().filter(p -> state(t, p.paymentId()).equals("RECONCILED")).count();
        assertThat(woken).as("what each attempt woke is committed").isEqualTo(2);
        assertThat(markers.findByTenant(g, t)).extracting(ProcessedEventRepository.Marker::type)
                .as("no invoice marker for a parked wake-up").doesNotContain(EventType.INVOICE_CREATED);

        assertThat(reconciliation.sweep(t, 10).failures()).isEmpty();
        assertThat(waiting).allSatisfy(p -> assertThat(state(t, p.paymentId())).isEqualTo("RECONCILED"));
        assertThat(processor(g, oneAtATime, ReconciliationFaults.NONE).process(again(note)))
                .isEqualTo(new Parked(FailureCategory.WAKE_INCOMPLETE, 2, false));
        assertThat(allocations(t)).isEqualTo(3);
        auditsClean(t);
    }

    // ---- collisions -------------------------------------------------------------------------------------------

    @Test
    void aDifferentRecordAtParkedOrFailedCoordinatesIsACollisionAndChangesNothing() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 400);
        String g = group();
        Limits once = new Limits(3, 2, 10, 10, 1);
        ReconciliationFaults broken = failing(pay.paymentId(), new IllegalStateException("injected"));
        Delivery d = stored(t, pay.ingestId());
        assertThat(processor(g, once, broken).process(again(d))).isInstanceOf(Parked.class);

        byte[] otherValue = d.value().clone();
        otherValue[otherValue.length - 2] ^= 1;
        List<Delivery> impostors = List.of(
                new Delivery(d.topic(), d.topicId(), d.partition(), d.offset(), d.key(), otherValue, 1),
                new Delivery(d.topic(), d.topicId(), d.partition(), d.offset(), null, d.value(), 1),
                new Delivery(d.topic(), d.topicId(), d.partition(), d.offset(), d.key(), null, 1),
                new Delivery(d.topic(), d.topicId(), d.partition(), d.offset(), new byte[0], d.value(), 1));
        for (Delivery impostor : impostors) {
            assertThatThrownBy(() -> processor(g, once, ReconciliationFaults.NONE).process(impostor))
                    .isInstanceOf(QuarantineRepository.CollisionException.class)
                    .hasMessageContaining("parked-record collision");
        }

        // Failed but not parked: the collision is found when the second record fails at the same coordinates.
        IngestionResult other = payment(t, "pay-2", "inv-1", 100);
        Limits roomy = new Limits(3, 2, 10, 10, 5);
        Delivery first = stored(t, other.ingestId());
        assertThatThrownBy(() -> processor(g, roomy, failing(other.paymentId(), new IllegalStateException("x")))
                .process(again(first)));
        Delivery different = new Delivery(first.topic(), first.topicId(), first.partition(), first.offset(), first.key(),
                d.value(), 1);
        assertThatThrownBy(() -> processor(g, roomy, broken).process(different))
                .isInstanceOf(QuarantineRepository.CollisionException.class)
                .hasMessageContaining("failed-record collision").hasMessageContaining("value differs");
        assertThat(attempts(g, first)).as("nothing recorded for the impostor").hasSize(1);
        assertThat(failedRecord(g, first).value()).isEqualTo(first.value());

        // The same coordinates of another topic incarnation are another record: their own rows, no collision.
        Delivery recreated = new Delivery(d.topic(), UUID.randomUUID(), d.partition(), d.offset(), d.key(), d.value(), 1);
        assertThat(processor(g, once, broken).process(recreated))
                .isEqualTo(new Parked(FailureCategory.PROCESSING_FAILED, 1, true));
        assertThat(failures.findParkedByGroup(g)).extracting(p -> p.record().topicId())
                .containsExactlyInAnyOrder(d.topicId(), recreated.topicId());
    }

    // ---- concurrency ------------------------------------------------------------------------------------------

    @Test
    void concurrentCopiesNumberAttemptsContiguouslyAndParkOnce() throws Exception {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 400);
        String g = group();
        Limits limits = new Limits(3, 2, 10, 10, 3);
        ReconciliationFaults broken = failing(pay.paymentId(), new IllegalStateException("injected"));
        Delivery d = stored(t, pay.ingestId());
        int copies = 6;
        CyclicBarrier start = new CyclicBarrier(copies);
        ExecutorService pool = Executors.newFixedThreadPool(copies);
        List<Future<Object>> results = new ArrayList<>();
        try {
            for (int i = 0; i < copies; i++) {
                Callable<Object> task = () -> {
                    start.await(30, TimeUnit.SECONDS);
                    try {
                        return processor(g, limits, broken).process(again(d));
                    } catch (RuntimeException e) {
                        return e;
                    }
                };
                results.add(pool.submit(task));
            }
            List<Object> outcomes = new ArrayList<>();
            for (Future<Object> f : results) {
                outcomes.add(f.get(60, TimeUnit.SECONDS));
            }
            List<Attempt> stored = attempts(g, d);
            assertThat(stored).extracting(Attempt::attemptNo).as("contiguous, unique")
                    .isEqualTo(java.util.stream.IntStream.rangeClosed(1, stored.size()).boxed().toList());
            assertThat(failures.findParkedByGroup(g)).as("parked exactly once").hasSize(1);
            assertThat(outcomes).filteredOn(o -> o instanceof Parked p && p.newlyParked()).hasSize(1);
            assertThat(outcomes).allSatisfy(o -> assertThat(o).isInstanceOfAny(Parked.class, IllegalStateException.class));
        } finally {
            pool.shutdownNow();
        }
        assertThat(state(t, pay.paymentId())).isEqualTo("PENDING_EVALUATION");
        assertThat(allocations(t)).isZero();
        auditsClean(t);
    }

    // ---- review corrections (2E.0) ----------------------------------------------------------------------------

    @Test
    void aValidOrMalformedReplacementAtFailedButUnparkedCoordinatesIsACollisionBeforeAnyProcessing() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult poisoned = payment(t, "pay-1", "inv-1", 400);
        IngestionResult healthy = payment(t, "pay-2", "inv-1", 300);
        String g = group();
        Limits roomy = new Limits(3, 2, 10, 10, 5);
        Delivery failedOnce = stored(t, poisoned.ingestId());
        assertThatThrownBy(() -> processor(g, roomy, failing(poisoned.paymentId(), new IllegalStateException("x")))
                .process(again(failedOnce)));
        String before = financialSnapshot(t);

        // A different, valid notification that WOULD succeed at the failed coordinates: refused before processing.
        Delivery valid = stored(t, healthy.ingestId());
        Delivery validThere = new Delivery(failedOnce.topic(), failedOnce.topicId(), failedOnce.partition(),
                failedOnce.offset(), valid.key(), valid.value(), 1);
        assertThatThrownBy(() -> processor(g, roomy, ReconciliationFaults.NONE).process(validThere))
                .isInstanceOf(QuarantineRepository.CollisionException.class)
                .hasMessageContaining("failed-record collision");
        // Malformed bytes there: refused before parsing, never quarantined.
        for (byte[][] kv : new byte[][][] {{failedOnce.key(), "{not json".getBytes(StandardCharsets.UTF_8)},
                {failedOnce.key(), null}, {null, failedOnce.value()}, {new byte[0], failedOnce.value()}}) {
            Delivery malformed = new Delivery(failedOnce.topic(), failedOnce.topicId(), failedOnce.partition(),
                    failedOnce.offset(), kv[0], kv[1], 1);
            assertThatThrownBy(() -> processor(g, roomy, ReconciliationFaults.NONE).process(malformed))
                    .isInstanceOf(QuarantineRepository.CollisionException.class)
                    .hasMessageContaining("failed-record collision");
        }
        assertThat(state(t, healthy.paymentId())).as("the replacement was not processed").isEqualTo("PENDING_EVALUATION");
        assertThat(markers.findByTenant(g, t)).isEmpty();
        assertThat(new QuarantineRepository(JDBC).findByGroup(g)).as("nothing quarantined").isEmpty();
        assertThat(attempts(g, failedOnce)).as("nothing recorded for the replacements").hasSize(1);
        assertThat(failedRecord(g, failedOnce).value()).isEqualTo(failedOnce.value());
        assertThat(financialSnapshot(t)).isEqualTo(before);

        // The genuine record at those coordinates still proceeds, and the healthy one at its own coordinates.
        assertThat(processor(g, roomy, ReconciliationFaults.NONE).process(again(failedOnce))).isInstanceOf(Completed.class);
        assertThat(processor(g, roomy, ReconciliationFaults.NONE).process(valid)).isInstanceOf(Completed.class);
        assertThat(allocations(t)).isEqualTo(2);
        auditsClean(t);
    }

    @Test
    void aForgedNotificationNamingAProcessedEventWhoseQuarantineCannotBeWrittenStaysUnacknowledged() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 1000);
        String g = group();
        assertThat(processor(g, new Limits(3, 2, 10), ReconciliationFaults.NONE).process(stored(t, pay.ingestId())))
                .isInstanceOf(Completed.class);                        // the genuine event has its marker
        PaymentReceived real = outbox.paymentReceivedFor(t, pay.ingestId()).orElseThrow();
        // Same tenant and record, so the same event id; a different hash: a forgery (RECORD_MISMATCH).
        PaymentReceived forged = PaymentReceived.of(t, real.recordId(),
                dev.ledgerflow.domain.common.PayloadHash.of(new byte[32]), real.payment(), real.transportEventId(),
                real.invoice(), real.recordedAt());
        assertThat(forged.eventId()).isEqualTo(real.eventId());
        Delivery d = delivery(forged);
        String before = financialSnapshot(t);
        // The quarantine write fails for a reason that is not environmental (a check violation).
        ADMIN.sql("""
                CREATE OR REPLACE FUNCTION it_refuse_quarantine() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    RAISE EXCEPTION 'injected quarantine refusal' USING ERRCODE = 'check_violation';
                END $$""").update();
        ADMIN.sql("CREATE TRIGGER it_refuse_quarantine BEFORE INSERT ON consumer_quarantine FOR EACH ROW WHEN "
                + "(NEW.consumer_group = '" + g + "') EXECUTE FUNCTION it_refuse_quarantine()").update();
        Limits parkAtOnce = new Limits(1, 2, 10, 1, 1);               // every budget would be used up at once
        try {
            for (int i = 0; i < 3; i++) {
                assertThatThrownBy(() -> processor(g, parkAtOnce, ReconciliationFaults.NONE).process(again(d)))
                        .as("neither AlreadyComplete (an unverified claim) nor parked: not acknowledged")
                        .hasMessageContaining("injected quarantine refusal");
            }
        } finally {
            ADMIN.sql("DROP TRIGGER it_refuse_quarantine ON consumer_quarantine").update();
            ADMIN.sql("DROP FUNCTION it_refuse_quarantine()").update();
        }
        assertThat(attempts(g, d)).hasSize(3).allSatisfy(a -> {
            assertThat(a.category()).isEqualTo(FailureCategory.VERIFICATION_FAILED);
            assertThat(a.sqlState()).isEqualTo("23514");
        });
        assertThat(failures.findParkedByGroup(g)).isEmpty();
        assertThat(financialSnapshot(t)).isEqualTo(before);

        // Once the quarantine can be written, the forgery is quarantined as what it is.
        assertThat(processor(g, parkAtOnce, ReconciliationFaults.NONE).process(again(d)))
                .isEqualTo(new Quarantined(Reason.RECORD_MISMATCH, true));
        assertThat(allocations(t)).isEqualTo(1);
        auditsClean(t);
    }

    @Test
    void onlyDurableNotFoundAttemptsUseTheNotFoundBudget() {
        TenantId a = newTenant();
        TenantId b = newTenant();
        invoice(a, "inv-1", 1000);
        IngestionResult pay = payment(a, "pay-1", "inv-1", 1000);
        PaymentReceived real = outbox.paymentReceivedFor(a, pay.ingestId()).orElseThrow();
        PaymentReceived crossTenant = PaymentReceived.of(b, real.recordId(), real.recordHash(), real.payment(),
                real.transportEventId(), real.invoice(), real.recordedAt());
        String g = group();
        Delivery first = delivery(crossTenant);
        Limits limits = new Limits(3, 2, 10);
        // Infrastructure failures of the same offset (the lookup's privilege revoked): recorded, counted apart.
        asOwner("REVOKE SELECT ON payment_ingest FROM ledgerflow_runtime");
        try {
            for (int i = 0; i < 4; i++) {
                assertThatThrownBy(() -> processor(g, limits, ReconciliationFaults.NONE).process(again(first)))
                        .hasMessageContaining("permission denied");
            }
        } finally {
            asOwner("GRANT SELECT ON payment_ingest TO ledgerflow_runtime");
        }
        // The consumer's in-memory count now says 5+; only the durable not-found count decides.
        Delivery inflated = new Delivery(first.topic(), first.topicId(), first.partition(), first.offset(), first.key(),
                first.value(), 50);
        for (int i = 0; i < 2; i++) {
            assertThatThrownBy(() -> processor(g, limits, ReconciliationFaults.NONE).process(inflated))
                    .isInstanceOf(NotificationProcessor.RecordNotVisibleException.class);
        }
        assertThat(processor(g, limits, ReconciliationFaults.NONE).process(inflated))
                .isEqualTo(new Quarantined(Reason.RECORD_NOT_FOUND, true));
        assertThat(attempts(g, first)).extracting(Attempt::category).containsExactly(FailureCategory.INFRASTRUCTURE,
                FailureCategory.INFRASTRUCTURE, FailureCategory.INFRASTRUCTURE, FailureCategory.INFRASTRUCTURE,
                FailureCategory.RECORD_NOT_FOUND, FailureCategory.RECORD_NOT_FOUND, FailureCategory.RECORD_NOT_FOUND);
        assertThat(new QuarantineRepository(JDBC).findByGroup(g)).singleElement()
                .satisfies(q -> assertThat(q.detail()).endsWith("after 3 attempts"));
    }

    // ---- database guards (V9) ---------------------------------------------------------------------------------

    @Test
    void theDatabaseEnforcesNumberingTimeCategoriesAndImmutability() {
        TenantId t = newTenant();
        invoice(t, "inv-1", 1000);
        IngestionResult pay = payment(t, "pay-1", "inv-1", 400);
        String g = group();
        Delivery d = stored(t, pay.ingestId());
        assertThatThrownBy(() -> processor(g, new Limits(3, 2, 10, 10, 5),
                failing(pay.paymentId(), new IllegalStateException("x"))).process(again(d)));
        UUID id = failedRecord(g, d).id();

        assertViolation(() -> JDBC.sql("""
                INSERT INTO consumer_retry_attempts (failed_record_id, attempt_no, category, detail, delivery_attempt)
                VALUES (:id, 3, 'PROCESSING_FAILED', 'x', 1)""").param("id", id).update(), CHECK_VIOLATION,
                "consumer_retry_attempts_contiguous");
        assertViolation(() -> JDBC.sql("""
                INSERT INTO consumer_retry_attempts (failed_record_id, attempt_no, category, detail, delivery_attempt,
                                                     failed_at)
                VALUES (:id, 2, 'PROCESSING_FAILED', 'x', 1, now() - interval '1 day')""").param("id", id).update(),
                CHECK_VIOLATION, "consumer_retry_attempts_database_time");
        assertViolation(() -> JDBC.sql("""
                INSERT INTO consumer_retry_attempts (failed_record_id, attempt_no, category, detail, delivery_attempt)
                VALUES (:id, 2, 'CORRUPTED', 'x', 1)""").param("id", id).update(), CHECK_VIOLATION,
                "consumer_retry_attempts_category_valid");
        assertViolation(() -> JDBC.sql("""
                INSERT INTO consumer_retry_attempts (failed_record_id, attempt_no, category, detail, delivery_attempt)
                VALUES (:id, 2, 'PROCESSING_FAILED', E'bad\\x01detail', 1)""").param("id", id).update(),
                CHECK_VIOLATION, "consumer_retry_attempts_detail_printable");

        // Parking must agree with the stored attempts and never name what it is not.
        assertViolation(() -> JDBC.sql("""
                INSERT INTO consumer_parked_notifications (failed_record_id, category, attempts, detail)
                VALUES (:id, 'PROCESSING_FAILED', 2, 'x')""").param("id", id).update(), CHECK_VIOLATION,
                "consumer_parked_notifications_matches_attempts");
        assertViolation(() -> JDBC.sql("""
                INSERT INTO consumer_parked_notifications (failed_record_id, category, attempts, detail)
                VALUES (:id, 'WAKE_INCOMPLETE', 1, 'x')""").param("id", id).update(), CHECK_VIOLATION,
                "consumer_parked_notifications_matches_attempts");
        // Only a verified identity is parked.
        assertViolation(() -> JDBC.sql("""
                INSERT INTO consumer_parked_notifications (failed_record_id, category, attempts, detail)
                VALUES (:id, 'PROCESSING_FAILED', 1, 'x')""").param("id", id).update(), CHECK_VIOLATION,
                "consumer_parked_notifications_matches_attempts");
        assertThatThrownBy(() -> failures.park(id, FailureCategory.PROCESSING_FAILED, null, "x"))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("verified");
        // Infrastructure and unverified failures are never parked, even when every attempt was one (a genuine,
        // verified identity, so that only the category is refused).
        LedgerEvent claimed = EventCodec.parse(EventType.PAYMENT_RECEIVED, d.key(), d.value());
        for (FailureCategory never : List.of(FailureCategory.INFRASTRUCTURE, FailureCategory.VERIFICATION_FAILED)) {
            UUID other = failures.recordFailure(g, d.topic(), UUID.randomUUID(), d.partition(), d.offset(), d.key(),
                    d.value(), claimed);
            failures.recordAttempt(other, never, null, never + ": x", 1);
            assertViolation(() -> JDBC.sql("""
                    INSERT INTO consumer_parked_notifications (failed_record_id, category, attempts, verified_event_id,
                                                               detail)
                    VALUES (:id, :category, 1, :event, 'x')""").param("id", other).param("category", never.name())
                    .param("event", claimed.eventId()).update(), CHECK_VIOLATION,
                    "consumer_parked_notifications_category_valid");
            assertThatThrownBy(() -> failures.park(other, never, claimed.eventId(), "x"))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertViolation(() -> JDBC.sql("""
                INSERT INTO consumer_parked_notifications (failed_record_id, category, attempts, verified_event_id, detail)
                VALUES (:id, 'PROCESSING_FAILED', 1, :other, 'x')""").param("id", id)
                .param("other", UUID.randomUUID()).update(), CHECK_VIOLATION,
                "consumer_parked_notifications_matches_attempts");
        assertViolation(() -> JDBC.sql("""
                INSERT INTO consumer_parked_notifications (failed_record_id, category, attempts, detail, parked_at)
                VALUES (:id, 'PROCESSING_FAILED', 1, 'x', now() - interval '1 hour')""").param("id", id).update(),
                CHECK_VIOLATION, "consumer_parked_notifications_matches_attempts");

        // Failed records: a real incarnation, a complete claim, database time.
        assertViolation(() -> JDBC.sql("""
                INSERT INTO consumer_failed_records (consumer_group, topic, topic_id, kafka_partition, kafka_offset)
                VALUES (:g, 'ledger.payment.v1', '00000000-0000-0000-0000-000000000000', 0, 1)""").param("g", g).update(),
                CHECK_VIOLATION, "consumer_failed_records_topic_id_assignable");
        assertViolation(() -> JDBC.sql("""
                INSERT INTO consumer_failed_records (consumer_group, topic, topic_id, kafka_partition, kafka_offset,
                                                     claimed_event_id)
                VALUES (:g, 'ledger.payment.v1', gen_random_uuid(), 0, 1, gen_random_uuid())""").param("g", g).update(),
                CHECK_VIOLATION, "consumer_failed_records_claim_complete");
        assertViolation(() -> JDBC.sql("""
                INSERT INTO consumer_failed_records (consumer_group, topic, topic_id, kafka_partition, kafka_offset,
                                                     first_failed_at)
                VALUES (:g, 'ledger.payment.v1', gen_random_uuid(), 0, 1, now() - interval '1 day')""").param("g", g)
                .update(), CHECK_VIOLATION, "consumer_failed_records_database_time");

        // Append-only for the runtime role (no privilege) and for the owner (triggers).
        for (String table : List.of("consumer_failed_records", "consumer_retry_attempts")) {
            String column = table.equals("consumer_failed_records") ? "kafka_offset" : "delivery_attempt";
            assertDeniedToRuntimeAndRefusedForOwner("UPDATE " + table + " SET " + column + " = " + column, "immutable");
            assertDeniedToRuntimeAndRefusedForOwner("DELETE FROM " + table, "immutable");
            assertDeniedToRuntimeAndRefusedForOwner("TRUNCATE " + table + " CASCADE", "immutable");
        }
        assertThat(processor(g, new Limits(3, 2, 10, 10, 2), failing(pay.paymentId(), new IllegalStateException("x")))
                .process(again(d))).isInstanceOf(Parked.class);
        assertDeniedToRuntimeAndRefusedForOwner("UPDATE consumer_parked_notifications SET attempts = attempts",
                "immutable");
        assertDeniedToRuntimeAndRefusedForOwner("DELETE FROM consumer_parked_notifications", "immutable");
        // CASCADE since V10: consumer_recovery_state references the parked rows, and a plain TRUNCATE would stop at
        // that foreign key before any trigger; with CASCADE the immutability triggers refuse it (ADR-0020).
        assertDeniedToRuntimeAndRefusedForOwner("TRUNCATE consumer_parked_notifications CASCADE", "immutable");
        auditsClean(t);
    }
}
