package dev.ledgerflow.worker.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceSubmission;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.events.EventCodec;
import dev.ledgerflow.events.EventType;
import dev.ledgerflow.events.InvoiceClaim;
import dev.ledgerflow.events.KafkaClientConfigs;
import dev.ledgerflow.events.LedgerTopics;
import dev.ledgerflow.events.PaymentReceived;
import dev.ledgerflow.events.SourceRef;
import dev.ledgerflow.persistence.BusinessPostingAudit;
import dev.ledgerflow.persistence.IngestionResult;
import dev.ledgerflow.persistence.InvoiceIssuanceService;
import dev.ledgerflow.persistence.LedgerAudit;
import dev.ledgerflow.persistence.NotificationMode;
import dev.ledgerflow.persistence.NotificationProcessor;
import dev.ledgerflow.persistence.OutboxRepository;
import dev.ledgerflow.persistence.PaymentIngestionService;
import dev.ledgerflow.persistence.ProcessedEventRepository;
import dev.ledgerflow.persistence.QuarantineRepository;
import dev.ledgerflow.worker.outbox.DatabaseSettings;
import dev.ledgerflow.worker.outbox.OutboxPublisher;
import dev.ledgerflow.worker.outbox.PublisherSettings;
import dev.ledgerflow.worker.outbox.WorkerTestSupport;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/**
 * Stage 2C.0 (ADR-0015) end to end on disposable PostgreSQL and Kafka: the reconciliation worker consumes the
 * notification topics in its group, reconciles through the existing services, commits offsets only after its
 * database work committed, and quarantines permanently invalid records durably before acknowledging them.
 *
 * <p>Each test uses its own database and its own consumer group, positioned at the topics' current end before the
 * worker starts, so it reads only the records the test produces.
 */
class ReconciliationWorkerIT extends WorkerTestSupport {

    private static final Clock CLOCK = Clock.systemUTC();
    private static final KafkaProducer<byte[], byte[]> PRODUCER = new KafkaProducer<>(
            KafkaClientConfigs.producer(KAFKA.getBootstrapServers(), "it-reconciliation-producer"));
    private static final Admin KAFKA_ADMIN = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()));

    @AfterAll
    static void closeClients() {
        PRODUCER.close(Duration.ofSeconds(5));
        KAFKA_ADMIN.close(Duration.ofSeconds(5));
    }

    // ---- harness ----------------------------------------------------------------------------------------------

    private static String newGroup() {
        return "it-reconciliation-" + hex(4);
    }

    private static ConsumerSettings settings(String group, int concurrency) {
        return new ConsumerSettings(group, concurrency, 50, Duration.ofMillis(100), Duration.ofMillis(50),
                Duration.ofMillis(500), Duration.ofSeconds(5), new NotificationProcessor.Limits(3, 2, 10));
    }

    private static ReconciliationWorker.Config config(Database db, ConsumerSettings settings) {
        return new ReconciliationWorker.Config(jdbcUrl(db.name), "ledgerflow_runtime", RUNTIME_PASSWORD,
                KAFKA.getBootstrapServers(), "it-" + hex(3), settings, DatabaseSettings.defaults());
    }

    /** Starts a worker for a new group that reads only what is produced from now on. */
    private static ReconciliationWorker startWorker(Database db, String group, int concurrency) throws Exception {
        positionAtEnd(group);
        return ReconciliationWorker.start(config(db, settings(group, concurrency)));
    }

    private static List<TopicPartition> partitions() {
        List<TopicPartition> out = new ArrayList<>();
        for (EventType type : EventType.values()) {
            for (int p = 0; p < LedgerTopics.PARTITIONS; p++) {
                out.add(new TopicPartition(type.topic(), p));
            }
        }
        return out;
    }

    private static Map<TopicPartition, Long> endOffsets() throws Exception {
        Map<TopicPartition, OffsetSpec> spec = new HashMap<>();
        partitions().forEach(tp -> spec.put(tp, OffsetSpec.latest()));
        Map<TopicPartition, Long> out = new HashMap<>();
        KAFKA_ADMIN.listOffsets(spec).all().get(30, TimeUnit.SECONDS).forEach((tp, info) -> out.put(tp, info.offset()));
        return out;
    }

    /** Commits the group's offsets at the current end of every partition (the group has no members yet). */
    private static void positionAtEnd(String group) throws Exception {
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        endOffsets().forEach((tp, end) -> offsets.put(tp, new OffsetAndMetadata(end)));
        KAFKA_ADMIN.alterConsumerGroupOffsets(group, offsets).all().get(30, TimeUnit.SECONDS);
    }

    private static Map<TopicPartition, Long> committed(String group) {
        try {
            Map<TopicPartition, Long> out = new HashMap<>();
            KAFKA_ADMIN.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS)
                    .forEach((tp, om) -> out.put(tp, om == null ? -1 : om.offset()));
            return out;
        } catch (InterruptedException | ExecutionException | TimeoutException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Waits until the group has acknowledged every record produced so far, on every partition. */
    private static void awaitCaughtUp(String group, Duration max) throws Exception {
        Map<TopicPartition, Long> end = endOffsets();
        awaitCondition("group " + group + " caught up to " + end, max, () -> {
            Map<TopicPartition, Long> c = committed(group);
            return end.entrySet().stream().allMatch(e -> c.getOrDefault(e.getKey(), -1L) >= e.getValue());
        });
    }

    private static RecordMetadata produce(String topic, byte[] key, byte[] value) {
        try {
            return PRODUCER.send(new ProducerRecord<>(topic, key, value)).get(30, TimeUnit.SECONDS);
        } catch (InterruptedException | ExecutionException | TimeoutException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Sends the outbox row's exact key and bytes, as the relay would. */
    private static RecordMetadata publish(OutboxRepository.Entry e) {
        return produce(e.topic(), e.partitionKey().getBytes(StandardCharsets.UTF_8), e.payload());
    }

    private static OutboxRepository.Entry entry(Database db, TenantId t, UUID recordId) {
        return db.outbox.findByTenant(t).stream().filter(e -> e.recordId().equals(recordId)).findFirst().orElseThrow();
    }

    private static PaymentIngestionService ingestOnly(Database db) {
        return new PaymentIngestionService(db.txm, db.jdbc, CLOCK, NotificationMode.OUTBOX);
    }

    private static IngestionResult payment(Database db, TenantId t, String ref, InvoiceReference invoice, long amount) {
        return ingestOnly(db).ingest(PaymentSubmission.v1(t, "ledgersim", "evt-" + ref, ref, invoice, usd(amount), T0));
    }

    private static InvoiceIssuanceService.Result invoice(Database db, TenantId t, String ref, long amount) {
        return db.issuing.issue(new InvoiceSubmission(t, "billing", ref, usd(amount), T0, null));
    }

    /** Superuser connection to the test's own database (to revoke and restore privileges). */
    private static JdbcClient admin(Database db) {
        return JdbcClient.create(new DriverManagerDataSource(jdbcUrl(db.name), POSTGRES.getUsername(),
                POSTGRES.getPassword()));
    }

    private static void restoreGrants(Database db) {
        admin(db).sql("SELECT ledgerflow_apply_runtime_grants()").query(Object.class).single();
    }

    private static String state(Database db, TenantId t, UUID paymentId) {
        return db.jdbc.sql("SELECT reconciliation_state FROM payments WHERE tenant_id = :t AND id = :id")
                .param("t", t.value()).param("id", paymentId).query(String.class).single();
    }

    private static long applied(Database db, TenantId t, UUID paymentId) {
        return db.jdbc.sql("SELECT amount_minor - unapplied_minor FROM payments WHERE tenant_id = :t AND id = :id")
                .param("t", t.value()).param("id", paymentId).query(Long.class).single();
    }

    private static long allocated(Database db, TenantId t, String invoiceRef) {
        return db.jdbc.sql("SELECT allocated_minor FROM invoices WHERE tenant_id = :t AND external_ref = :r")
                .param("t", t.value()).param("r", invoiceRef).query(Long.class).single();
    }

    private static long count(Database db, String sql) {
        return db.jdbc.sql(sql).query(Long.class).single();
    }

    private static List<ProcessedEventRepository.Marker> markers(Database db, String group, TenantId t) {
        return new ProcessedEventRepository(db.jdbc).findByTenant(group, t);
    }

    private static void auditsClean(Database db) {
        assertThat(new LedgerAudit(db.jdbc).run().nonZero()).as("ledger audit").isEmpty();
        assertThat(new BusinessPostingAudit(db.jdbc).run().nonZero()).as("business posting audit").isEmpty();
    }

    // ---- tests ------------------------------------------------------------------------------------------------

    @Test
    void endToEndTheRelayPublishesAndTheWorkerReconcilesInTheDefaultGroup() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            invoice(db, t, "inv-1", 1000);
            invoice(db, t, "inv-2", 1000);
            IngestionResult exact = payment(db, t, "pay-1", InvoiceReference.qualified("billing", "inv-1"), 1000);
            IngestionResult partial = payment(db, t, "pay-2", InvoiceReference.qualified("billing", "inv-2"), 300);
            IngestionResult orphan = payment(db, t, "pay-3", InvoiceReference.qualified("billing", "inv-404"), 50);
            IngestionResult unqualified = payment(db, t, "pay-4", InvoiceReference.unqualified("inv-1"), 70);
            int notifications = db.outbox.findByTenant(t).size();
            assertThat(notifications).isEqualTo(6);

            String group = ConsumerSettings.DEFAULT_GROUP;
            PublisherSettings ps = new PublisherSettings(50, Duration.ofSeconds(60), Duration.ofSeconds(10),
                    Duration.ofSeconds(20), Duration.ofMillis(20), Duration.ofMillis(100), Duration.ofSeconds(1),
                    Duration.ofSeconds(5));
            try (ReconciliationWorker worker = startWorker(db, group, 2);
                 OutboxPublisher relay = new OutboxPublisher("it-relay", db.outbox, new KafkaProducer<>(
                         ps.producerConfig(KAFKA.getBootstrapServers(), "it-relay-" + hex(3))), ps)) {
                relay.start();
                awaitCondition("every notification processed", Duration.ofSeconds(60),
                        () -> markers(db, group, t).size() == notifications);
                awaitCaughtUp(group, Duration.ofSeconds(30));
                assertThat(worker.isRunning()).isTrue();
                assertThat(worker.stats().snapshot().quarantined()).isZero();
            }
            assertThat(state(db, t, exact.paymentId())).isEqualTo("RECONCILED");
            assertThat(state(db, t, partial.paymentId())).isEqualTo("RECONCILED");
            assertThat(state(db, t, orphan.paymentId())).isEqualTo("AWAITING_INVOICE");
            assertThat(state(db, t, unqualified.paymentId())).isEqualTo("NEEDS_REVIEW");
            assertThat(allocated(db, t, "inv-1")).isEqualTo(1000);
            assertThat(allocated(db, t, "inv-2")).isEqualTo(300);
            assertThat(markers(db, group, t)).extracting(ProcessedEventRepository.Marker::outcome)
                    .containsExactlyInAnyOrder("WAKE_COMPLETE", "WAKE_COMPLETE", "MATCHED", "MATCHED",
                            "AWAITING_INVOICE", "NEEDS_REVIEW");
            auditsClean(db);
        }
    }

    @Test
    void anInvoiceNotificationWakesWaitingPaymentsAndIsNotAcknowledgedWhileTheWakeUpFails() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            String group = newGroup();
            List<IngestionResult> pays = List.of(
                    payment(db, t, "pay-1", InvoiceReference.qualified("billing", "inv-1"), 300),
                    payment(db, t, "pay-2", InvoiceReference.qualified("billing", "inv-1"), 300),
                    payment(db, t, "pay-3", InvoiceReference.qualified("billing", "inv-1"), 400));
            try (ReconciliationWorker worker = startWorker(db, group, 1)) {
                pays.forEach(p -> publish(entry(db, t, p.ingestId())));
                awaitCondition("payments wait", Duration.ofSeconds(30), () -> markers(db, group, t).size() == 3);
                assertThat(pays).allSatisfy(p -> assertThat(state(db, t, p.paymentId())).isEqualTo("AWAITING_INVOICE"));

                // The synchronous wake-up and the worker both fail while payments cannot be updated.
                admin(db).sql("REVOKE UPDATE ON payments FROM ledgerflow_runtime").update();
                InvoiceIssuanceService.Result issued = invoice(db, t, "inv-1", 1000);
                assertThat(issued.outcome()).isEqualTo(InvoiceIssuanceService.Outcome.CREATED);
                assertThat(issued.woken().failures()).hasSize(3);
                RecordMetadata note = publish(entry(db, t, issued.invoice().id()));
                long failuresBefore = worker.stats().failures();
                awaitCondition("the worker retried the invoice notification", Duration.ofSeconds(30),
                        () -> worker.stats().failures() >= failuresBefore + 2);
                TopicPartition tp = new TopicPartition(note.topic(), note.partition());
                assertThat(committed(group).get(tp)).as("not acknowledged").isEqualTo(note.offset());
                assertThat(markers(db, group, t)).hasSize(3);
                assertThat(pays).allSatisfy(p -> assertThat(state(db, t, p.paymentId())).isEqualTo("AWAITING_INVOICE"));

                restoreGrants(db);
                awaitCaughtUp(group, Duration.ofSeconds(30));
                assertThat(committed(group).get(tp)).isEqualTo(note.offset() + 1);
            }
            assertThat(markers(db, group, t)).extracting(ProcessedEventRepository.Marker::outcome)
                    .containsExactlyInAnyOrder("AWAITING_INVOICE", "AWAITING_INVOICE", "AWAITING_INVOICE",
                            "WAKE_COMPLETE");
            assertThat(pays).allSatisfy(p -> assertThat(state(db, t, p.paymentId())).isEqualTo("RECONCILED"));
            assertThat(allocated(db, t, "inv-1")).isEqualTo(1000);
            auditsClean(db);
        }
    }

    @Test
    void aFailedMarkerWriteRollsBackTheReconciliationAndPreventsAcknowledgment() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            String group = newGroup();
            invoice(db, t, "inv-1", 1000);
            IngestionResult pay = payment(db, t, "pay-1", InvoiceReference.qualified("billing", "inv-1"), 1000);
            admin(db).sql("REVOKE INSERT ON consumer_processed_events FROM ledgerflow_runtime").update();
            try (ReconciliationWorker worker = startWorker(db, group, 1)) {
                RecordMetadata m = publish(entry(db, t, pay.ingestId()));
                awaitCondition("retried", Duration.ofSeconds(30), () -> worker.stats().failures() >= 2);
                assertThat(committed(group).get(new TopicPartition(m.topic(), m.partition()))).isEqualTo(m.offset());
                assertThat(state(db, t, pay.paymentId())).as("the reconciliation rolled back with the marker")
                        .isEqualTo("PENDING_EVALUATION");
                assertThat(count(db, "SELECT count(*) FROM allocations")).isZero();

                restoreGrants(db);
                awaitCaughtUp(group, Duration.ofSeconds(30));
            }
            assertThat(state(db, t, pay.paymentId())).isEqualTo("RECONCILED");
            assertThat(count(db, "SELECT count(*) FROM allocations")).isEqualTo(1);
            assertThat(markers(db, group, t)).singleElement().satisfies(mk -> assertThat(mk.outcome()).isEqualTo("MATCHED"));
            auditsClean(db);
        }
    }

    @Test
    void aFailedQuarantineWritePreventsAcknowledgmentAndLosesNothing() throws Exception {
        try (Database db = new Database()) {
            String group = newGroup();
            admin(db).sql("REVOKE INSERT ON consumer_quarantine FROM ledgerflow_runtime").update();
            try (ReconciliationWorker worker = startWorker(db, group, 1)) {
                byte[] garbage = "{not json".getBytes(StandardCharsets.UTF_8);
                RecordMetadata m = produce(EventType.INVOICE_CREATED.topic(), "x/y/z".getBytes(StandardCharsets.UTF_8),
                        garbage);
                awaitCondition("retried", Duration.ofSeconds(30), () -> worker.stats().failures() >= 2);
                TopicPartition tp = new TopicPartition(m.topic(), m.partition());
                assertThat(committed(group).get(tp)).isEqualTo(m.offset());
                assertThat(count(db, "SELECT count(*) FROM consumer_quarantine")).isZero();

                restoreGrants(db);
                awaitCaughtUp(group, Duration.ofSeconds(30));
                List<QuarantineRepository.Entry> q = new QuarantineRepository(db.jdbc).findByGroup(group);
                assertThat(q).singleElement().satisfies(e -> {
                    assertThat(e.reason()).isEqualTo(QuarantineRepository.Reason.MALFORMED_JSON);
                    assertThat(e.value()).isEqualTo(garbage);
                    assertThat(e.partition()).isEqualTo(m.partition());
                    assertThat(e.offset()).isEqualTo(m.offset());
                });
            }
        }
    }

    @Test
    void aDifferentRecordAtAlreadyQuarantinedCoordinatesIsNeverAcknowledged() throws Exception {
        try (Database db = new Database()) {
            String group = newGroup();
            TopicPartition tp = new TopicPartition(EventType.PAYMENT_RECEIVED.topic(), 3);
            positionAtEnd(group);
            long next = endOffsets().get(tp);
            // As if the topic had been recreated: an earlier incarnation's record is quarantined at the offset the
            // next record will take.
            QuarantineRepository store = new QuarantineRepository(db.jdbc);
            assertThat(store.record(group, tp.topic(), tp.partition(), next, null,
                    "{earlier incarnation".getBytes(StandardCharsets.UTF_8), QuarantineRepository.Reason.MALFORMED_JSON,
                    "earlier", null, null)).isTrue();
            try (ReconciliationWorker worker = ReconciliationWorker.start(config(db, settings(group, 1)))) {
                byte[] garbage = "{this incarnation".getBytes(StandardCharsets.UTF_8);
                RecordMetadata m;
                try {
                    m = PRODUCER.send(new ProducerRecord<>(tp.topic(), tp.partition(), null, garbage)).get(30, TimeUnit.SECONDS);
                } catch (ExecutionException e) {
                    throw new IllegalStateException(e);
                }
                assertThat(m.offset()).isEqualTo(next);
                awaitCondition("collision retried", Duration.ofSeconds(30), () -> worker.stats().failures() >= 2);
                assertThat(committed(group).get(tp)).as("fail closed: not acknowledged").isEqualTo(next);
                assertThat(worker.stats().snapshot().quarantined()).as("not counted as already quarantined").isZero();
                assertThat(store.findByGroup(group)).singleElement()
                        .satisfies(q -> assertThat(q.detail()).isEqualTo("earlier"));
                assertThat(worker.isHealthy()).as("a stalled partition, not a dead thread").isTrue();
            }
        }
    }

    @Test
    void invalidForgedCrossTenantAndConflictingNotificationsAreQuarantinedAndCannotMoveMoney() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            TenantId other = db.tenant();
            String group = newGroup();
            invoice(db, t, "inv-1", 1000);
            IngestionResult pay = payment(db, t, "pay-1", InvoiceReference.qualified("billing", "inv-1"), 400);
            IngestionResult conflict = ingestOnly(db).ingest(PaymentSubmission.v1(t, "ledgersim", "evt-conflict", "pay-1",
                    InvoiceReference.qualified("billing", "inv-1"), usd(999), T0));
            assertThat(conflict.outcome()).isEqualTo(IngestionResult.Outcome.PAYMENT_CONFLICT);
            PaymentReceived real = db.outbox.paymentReceivedFor(t, pay.ingestId()).orElseThrow();
            PayloadHash conflictHash = db.jdbc.sql("SELECT payload_hash FROM payment_ingest WHERE id = :id")
                    .param("id", conflict.ingestId()).query((rs, n) -> PayloadHash.of(rs.getBytes(1))).single();
            Instant conflictAt = db.jdbc.sql("SELECT received_at FROM payment_ingest WHERE id = :id")
                    .param("id", conflict.ingestId()).query((rs, n) -> rs.getTimestamp(1).toInstant()).single();

            List<PaymentReceived> forged = List.of(
                    // another hash
                    PaymentReceived.of(t, real.recordId(), conflictHash, real.payment(), real.transportEventId(),
                            real.invoice(), real.recordedAt()),
                    // another invoice
                    PaymentReceived.of(t, real.recordId(), real.recordHash(), real.payment(), real.transportEventId(),
                            new InvoiceClaim("billing", "inv-2"), real.recordedAt()),
                    // another tenant naming this tenant's record
                    PaymentReceived.of(other, real.recordId(), real.recordHash(), real.payment(), real.transportEventId(),
                            real.invoice(), real.recordedAt()),
                    // the conflicting delivery, exactly as a genuine notification of it would look
                    PaymentReceived.of(t, conflict.ingestId(), conflictHash, new SourceRef("ledgersim", "pay-1"),
                            "evt-conflict", new InvoiceClaim("billing", "inv-1"), conflictAt));
            try (ReconciliationWorker worker = startWorker(db, group, 2)) {
                List<RecordMetadata> bad = new ArrayList<>();
                bad.add(produce(EventType.PAYMENT_RECEIVED.topic(), null, EventCodec.serialize(real)));        // no key
                bad.add(produce(EventType.PAYMENT_RECEIVED.topic(), EventCodec.keyBytes(real),
                        "[1,2,3]".getBytes(StandardCharsets.UTF_8)));                                         // not an object
                for (PaymentReceived f : forged) {
                    bad.add(produce(f.type().topic(), EventCodec.keyBytes(f), EventCodec.serialize(f)));
                }
                awaitCaughtUp(group, Duration.ofSeconds(60));
                assertThat(worker.stats().snapshot().quarantined()).isEqualTo(6);
                assertThat(state(db, t, pay.paymentId())).as("nothing invalid reconciled pay-1")
                        .isEqualTo("PENDING_EVALUATION");
                assertThat(count(db, "SELECT count(*) FROM allocations")).isZero();

                List<QuarantineRepository.Entry> q = new QuarantineRepository(db.jdbc).findByGroup(group);
                assertThat(q).extracting(QuarantineRepository.Entry::reason).containsExactlyInAnyOrder(
                        QuarantineRepository.Reason.KEY_MISMATCH, QuarantineRepository.Reason.MALFORMED_JSON,
                        QuarantineRepository.Reason.RECORD_MISMATCH, QuarantineRepository.Reason.RECORD_MISMATCH,
                        QuarantineRepository.Reason.RECORD_NOT_FOUND, QuarantineRepository.Reason.RECORD_NOT_ELIGIBLE);
                for (RecordMetadata m : bad) {
                    assertThat(q).anySatisfy(e -> {
                        assertThat(e.topic()).isEqualTo(m.topic());
                        assertThat(e.partition()).isEqualTo(m.partition());
                        assertThat(e.offset()).isEqualTo(m.offset());
                    });
                }

                // The genuine notification, delivered after all of that, is processed normally.
                publish(entry(db, t, pay.ingestId()));
                awaitCaughtUp(group, Duration.ofSeconds(30));
            }
            assertThat(state(db, t, pay.paymentId())).isEqualTo("RECONCILED");
            assertThat(allocated(db, t, "inv-1")).isEqualTo(400);
            assertThat(count(db, "SELECT count(*) FROM allocations WHERE tenant_id = '" + other.value() + "'")).isZero();
            auditsClean(db);
        }
    }

    /**
     * Duplicates and arbitrary order, with records created while the worker runs. The interleaving decides which
     * over-subscribed payment gets the residual, so those are checked by invariant (multiset of applied amounts,
     * totals); everything order-independent is checked exactly. Two tenants use the same references.
     */
    @Test
    void duplicatedAndReorderedNotificationsGiveValidOrderIndependentResults() throws Exception {
        for (long seed : new long[] {20261219L, 42L}) {
            runScenario(seed);
        }
    }

    private void runScenario(long seed) throws Exception {
        Random random = new Random(seed);
        try (Database db = new Database()) {
            List<TenantId> tenants = List.of(db.tenant(), db.tenant());
            String group = newGroup();
            Map<TenantId, Map<String, IngestionResult>> payments = new HashMap<>();
            try (ReconciliationWorker worker = startWorker(db, group, 2)) {
                // The operations of both tenants, shuffled: invoices and payments in any order.
                List<Runnable> ops = new ArrayList<>();
                for (TenantId t : tenants) {
                    Map<String, IngestionResult> byRef = Collections.synchronizedMap(new HashMap<>());
                    payments.put(t, byRef);
                    for (String inv : List.of("inv-0", "inv-1", "inv-2", "inv-3")) {
                        ops.add(() -> invoice(db, t, inv, 1000));
                    }
                    addPayment(ops, db, t, byRef, "p0", "inv-0", 1000);
                    addPayment(ops, db, t, byRef, "p1a", "inv-1", 400);
                    addPayment(ops, db, t, byRef, "p1b", "inv-1", 300);
                    addPayment(ops, db, t, byRef, "p2a", "inv-2", 600);
                    addPayment(ops, db, t, byRef, "p2b", "inv-2", 600);
                    addPayment(ops, db, t, byRef, "p2c", "inv-2", 600);
                    addPayment(ops, db, t, byRef, "p9", "inv-9", 250);
                    ops.add(() -> byRef.put("pu", payment(db, t, "pu", InvoiceReference.unqualified("inv-0"), 70)));
                    ops.add(() -> byRef.put("pn", payment(db, t, "pn", null, 80)));
                }
                Collections.shuffle(ops, random);
                List<OutboxRepository.Entry> published = new ArrayList<>();
                for (Runnable op : ops) {
                    op.run();
                    // Publish whatever is new, sometimes twice, and sometimes an old one again.
                    for (TenantId t : tenants) {
                        for (OutboxRepository.Entry e : db.outbox.findByTenant(t)) {
                            if (published.stream().noneMatch(x -> x.eventId().equals(e.eventId()))) {
                                published.add(e);
                                publish(e);
                                if (random.nextInt(3) == 0) {
                                    publish(e);
                                }
                            }
                        }
                    }
                    if (!published.isEmpty() && random.nextInt(2) == 0) {
                        publish(published.get(random.nextInt(published.size())));
                    }
                }
                // A duplicate business payment (new transport id) for each tenant, announced too.
                for (TenantId t : tenants) {
                    IngestionResult dup = ingestOnly(db).ingest(PaymentSubmission.v1(t, "ledgersim", "evt-p0-again",
                            "p0", InvoiceReference.qualified("billing", "inv-0"), usd(1000), T0));
                    assertThat(dup.outcome()).isEqualTo(IngestionResult.Outcome.DUPLICATE_PAYMENT);
                    publish(entry(db, t, dup.ingestId()));
                }
                int expectedMarkers = tenants.stream().mapToInt(t -> db.outbox.findByTenant(t).size()).sum();
                awaitCondition("seed " + seed + ": every notification processed", Duration.ofSeconds(90),
                        () -> tenants.stream().mapToInt(t -> markers(db, group, t).size()).sum() == expectedMarkers);
                awaitCaughtUp(group, Duration.ofSeconds(30));
                assertThat(worker.stats().snapshot().quarantined()).as("seed %d", seed).isZero();
                assertThat(worker.stats().snapshot().alreadyComplete()).as("duplicates seen").isPositive();
            }

            for (TenantId t : tenants) {
                Map<String, IngestionResult> p = payments.get(t);
                String as = "seed " + seed + ", tenant " + t;
                // Exact, order-independent outcomes.
                assertThat(allocated(db, t, "inv-0")).as(as).isEqualTo(1000);
                assertThat(allocated(db, t, "inv-1")).as(as).isEqualTo(700);
                assertThat(allocated(db, t, "inv-2")).as(as).isEqualTo(1000);
                assertThat(allocated(db, t, "inv-3")).as(as).isZero();
                for (String ref : List.of("p0", "p1a", "p1b")) {
                    assertThat(state(db, t, p.get(ref).paymentId())).as(as + " " + ref).isEqualTo("RECONCILED");
                }
                assertThat(state(db, t, p.get("p9").paymentId())).as(as).isEqualTo("AWAITING_INVOICE");
                assertThat(state(db, t, p.get("pu").paymentId())).as(as).isEqualTo("NEEDS_REVIEW");
                assertThat(state(db, t, p.get("pn").paymentId())).as(as).isEqualTo("NEEDS_REVIEW");
                // Order-dependent: which inv-2 payment is first. Invariants: applied amounts are {600, 400, 0} in some
                // order, exactly one is fully applied, the others go to review.
                List<Long> inv2 = List.of("p2a", "p2b", "p2c").stream().map(r -> applied(db, t, p.get(r).paymentId()))
                        .toList();
                assertThat(inv2).as(as).containsExactlyInAnyOrder(600L, 400L, 0L);
                assertThat(List.of("p2a", "p2b", "p2c").stream().map(r -> state(db, t, p.get(r).paymentId())).toList())
                        .as(as).containsExactlyInAnyOrder("RECONCILED", "NEEDS_REVIEW", "NEEDS_REVIEW");
                assertThat(db.jdbc.sql("SELECT count(*) FROM allocations WHERE tenant_id = :t").param("t", t.value())
                        .query(Long.class).single()).as(as).isEqualTo(5);
                assertThat(db.jdbc.sql("""
                                SELECT count(*) FROM allocations a JOIN payments p ON p.id = a.payment_id
                                  JOIN invoices i ON i.id = a.invoice_id
                                 WHERE a.tenant_id = :t AND (p.tenant_id <> :t OR i.tenant_id <> :t)""")
                        .param("t", t.value()).query(Long.class).single()).as("cross-tenant links").isZero();
            }
            auditsClean(db);
        }
    }

    private static void addPayment(List<Runnable> ops, Database db, TenantId t, Map<String, IngestionResult> byRef,
                                   String ref, String invoice, long amount) {
        ops.add(() -> byRef.put(ref, payment(db, t, ref, InvoiceReference.qualified("billing", invoice), amount)));
    }

    /** Stands for any Error (StackOverflowError, OutOfMemoryError, LinkageError) escaping a consumer thread. */
    private static final class InjectedConsumerError extends Error {
        private static final long serialVersionUID = 1L;

        InjectedConsumerError() {
            super("injected by the test");
        }
    }

    private static long aliveThreads(ReconciliationWorker.Config config) {
        String prefix = "reconciler-" + config.name() + "-";
        return Thread.getAllStackTraces().keySet().stream()
                .filter(th -> th.getName().startsWith(prefix) && th.isAlive()).count();
    }

    @Test
    void aConsumerThreadThatEndsUnexpectedlyMakesTheWorkerUnhealthyAndItsSupervisorStopsItNonZero() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            String group = newGroup();
            invoice(db, t, "inv-1", 1000);
            IngestionResult pay = payment(db, t, "pay-1", InvoiceReference.qualified("billing", "inv-1"), 1000);
            positionAtEnd(group);
            ReconciliationWorker.Config config = config(db, settings(group, 2));
            // Deterministic: whichever consumer sees the first record dies there, outside the per-record handling.
            AtomicReference<String> victim = new AtomicReference<>();
            ReconciliationWorker worker = ReconciliationWorker.start(config, (consumer, r) -> {
                if (victim.compareAndSet(null, consumer)) {
                    throw new InjectedConsumerError();
                }
            });
            try {
                assertThat(worker.isHealthy()).isTrue();
                assertThat(worker.failure()).isEmpty();
                RecordMetadata m = publish(entry(db, t, pay.ingestId()));

                assertThat(worker.awaitFailureOrClose(Duration.ofSeconds(30))).as("failure reported").isTrue();
                ReconciliationWorker.Failure f = worker.failure().orElseThrow();
                assertThat(f.consumer()).isEqualTo(victim.get());
                assertThat(f.cause()).contains("InjectedConsumerError");
                assertThat(worker.isHealthy()).isFalse();
                assertThat(worker.stats().snapshot().crashes()).isEqualTo(1);
                // Without supervision the worker would go on with one consumer: the other thread is still alive.
                awaitCondition("only the victim's thread ended", Duration.ofSeconds(10), () -> aliveThreads(config) == 1);

                long start = System.nanoTime();
                assertThat(ReconciliationWorkerMain.supervise(worker)).isEqualTo(ReconciliationWorkerMain.EXIT_UNHEALTHY);
                assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(8));
                assertThat(aliveThreads(config)).as("coordinated cleanup stopped every thread").isZero();
                awaitCondition("pool closed", Duration.ofSeconds(10), () -> count(db,
                        "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'ledgerflow-reconciliation-worker-"
                                + config.name() + "'") == 0);
                assertThat(worker.failure()).as("kept after close").contains(f);

                assertThat(committed(group).get(new TopicPartition(m.topic(), m.partition())))
                        .as("the record the thread died on is not acknowledged").isEqualTo(m.offset());
                assertThat(state(db, t, pay.paymentId())).isEqualTo("PENDING_EVALUATION");
                assertThat(markers(db, group, t)).isEmpty();
            } finally {
                worker.close();                                  // idempotent, as the shutdown hook calls it
            }
            try (ReconciliationWorker restarted = ReconciliationWorker.start(config(db, settings(group, 1)))) {
                awaitCaughtUp(group, Duration.ofSeconds(30));
                assertThat(restarted.isHealthy()).isTrue();
            }
            assertThat(state(db, t, pay.paymentId())).isEqualTo("RECONCILED");
            assertThat(markers(db, group, t)).singleElement().satisfies(mk -> assertThat(mk.outcome()).isEqualTo("MATCHED"));
            auditsClean(db);
        }
    }

    @Test
    void theWorkerRefusesADatabaseWithoutV7AndStopsWithinItsBound() throws Exception {
        try (Database v6 = new Database("6")) {
            assertThatThrownBy(() -> ReconciliationWorker.start(config(v6, settings(newGroup(), 1))))
                    .hasMessageContaining("V7");
        }
        try (Database db = new Database()) {
            ReconciliationWorker worker = startWorker(db, newGroup(), 3);
            awaitCondition("polling", Duration.ofSeconds(30), () -> worker.stats().snapshot().polls() > 3);
            long start = System.nanoTime();
            worker.close();
            assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(8));
            assertThat(worker.isRunning()).isFalse();
            assertThat(worker.stats().snapshot().crashes()).isZero();
            assertThat(worker.failure()).as("a requested stop is not a failure").isEmpty();
            assertThat(ReconciliationWorkerMain.supervise(worker)).as("status after a requested stop").isZero();
        }
    }
}
