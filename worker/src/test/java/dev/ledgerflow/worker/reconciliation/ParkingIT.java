package dev.ledgerflow.worker.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.events.EventType;
import dev.ledgerflow.persistence.ConsumerFailureRepository;
import dev.ledgerflow.persistence.FailureCategory;
import dev.ledgerflow.persistence.IngestionResult;
import dev.ledgerflow.persistence.NotificationProcessor;
import dev.ledgerflow.persistence.OutboxRepository;
import dev.ledgerflow.persistence.ReconciliationService;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

/**
 * Stage 2E.0 (ADR-0019) on disposable PostgreSQL and Kafka. A notification whose financial processing keeps failing
 * (a test-only trigger makes PostgreSQL refuse that one payment's update, a business refusal, not the environment) is
 * retried, parked after its durable budget and acknowledged only after the parking row commits, and the records after
 * it on the same partition are reconciled. The durable attempt count survives a worker restart and a rebalance. A
 * parking write that fails blocks the partition until it succeeds. A redelivery of a parked notification is
 * recognised and adds nothing. Parking writes no marker; the recovery sweep reconciles the payment once the cause is
 * gone. Every test ends with both ledger audits and exactly one financial effect per payment.
 */
class ParkingIT extends ReconciliationTestSupport {

    private static final String TOPIC = EventType.PAYMENT_RECEIVED.topic();

    private static ConsumerSettings settings(String group, Duration backoff, int processingAttempts) {
        return new ConsumerSettings(group, 1, 50, Duration.ofMillis(100), backoff, backoff.multipliedBy(2),
                Duration.ofSeconds(5), new NotificationProcessor.Limits(3, 2, 10, 10, processingAttempts));
    }

    private static List<IngestionResult> payments(Database db, TenantId t, int n) {
        List<IngestionResult> out = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            invoice(db, t, "inv-" + i, 100 + i);
            out.add(payment(db, t, "pay-" + i, InvoiceReference.qualified("billing", "inv-" + i), 100 + i));
        }
        return out;
    }

    private static RecordMetadata send(Database db, TenantId t, IngestionResult p, TopicPartition tp) {
        OutboxRepository.Entry e = entry(db, t, p.ingestId());
        return produceTo(tp, e.partitionKey().getBytes(StandardCharsets.UTF_8), e.payload());
    }

    /** PostgreSQL refuses every update of this one payment (check_violation): a business failure of its own. */
    private static void poison(Database db, UUID paymentId) {
        admin(db).sql("""
                CREATE OR REPLACE FUNCTION it_refuse_payment() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    RAISE EXCEPTION 'injected business refusal' USING ERRCODE = 'check_violation';
                END $$""").update();
        admin(db).sql("CREATE TRIGGER it_refuse_payment BEFORE UPDATE ON payments FOR EACH ROW WHEN (OLD.id = '"
                + paymentId + "') EXECUTE FUNCTION it_refuse_payment()").update();
    }

    private static void cure(Database db) {
        admin(db).sql("DROP TRIGGER it_refuse_payment ON payments").update();
    }

    private static long committedAt(String group, TopicPartition tp) {
        return committed(group).getOrDefault(tp, -1L);
    }

    private static ConsumerFailureRepository failures(Database db) {
        return new ConsumerFailureRepository(db.jdbc);
    }

    private static List<ConsumerFailureRepository.Attempt> attempts(Database db, String group, RecordMetadata m) {
        UUID topicId;
        try {
            topicId = topicId(m.topic());
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        return failures(db).findRecord(group, m.topic(), topicId, m.partition(), m.offset())
                .map(r -> failures(db).attempts(r.id())).orElse(List.of());
    }

    private static void oneEffectEachAndAudited(Database db, String group, TenantId t, List<IngestionResult> reconciled) {
        assertThat(reconciled).allSatisfy(p -> assertThat(state(db, t, p.paymentId())).isEqualTo("RECONCILED"));
        assertThat(count(db, "SELECT count(*) FROM allocations")).as("one financial effect each")
                .isEqualTo(reconciled.size());
        assertThat(count(db, "SELECT count(*) FROM allocations GROUP BY payment_id ORDER BY 1 DESC LIMIT 1"))
                .as("never two for one payment").isEqualTo(1);
        auditsClean(db);
    }

    @Test
    void aFailingNotificationIsParkedAndTheRecordsBehindItAreReconciledThenItsRedeliveryAddsNothing() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            String group = newGroup();
            List<IngestionResult> pays = payments(db, t, 3);
            poison(db, pays.get(0).paymentId());
            TopicPartition tp = new TopicPartition(TOPIC, 5);
            positionAtEnd(group);
            RecordMetadata poisoned;
            RecordMetadata last;
            try (ReconciliationWorker worker = ReconciliationWorker.start(config(db, settings(group,
                    Duration.ofMillis(50), 3)))) {
                poisoned = send(db, t, pays.get(0), tp);
                send(db, t, pays.get(1), tp);
                last = send(db, t, pays.get(2), tp);
                awaitCondition("everything acknowledged past the parked record", Duration.ofSeconds(60),
                        () -> committedAt(group, tp) > last.offset());
                WorkerStats.Snapshot s = worker.stats().snapshot();
                assertThat(s.parked()).isEqualTo(1);
                assertThat(s.failures()).as("two failed attempts before the third parked it").isEqualTo(2);
                assertThat(s.completed()).isEqualTo(2);
            }
            ConsumerFailureRepository.Parked parked = failures(db).findParkedByGroup(group).getFirst();
            assertThat(parked.category()).isEqualTo(FailureCategory.PROCESSING_FAILED);
            assertThat(parked.attempts()).isEqualTo(3);
            assertThat(parked.record().topicId()).isEqualTo(topicId(TOPIC));
            assertThat(parked.record().partition()).isEqualTo(tp.partition());
            assertThat(parked.record().offset()).isEqualTo(poisoned.offset());
            assertThat(parked.record().value()).isEqualTo(entry(db, t, pays.get(0).ingestId()).payload());
            assertThat(attempts(db, group, poisoned)).extracting(ConsumerFailureRepository.Attempt::sqlState)
                    .containsOnly("23514");
            assertThat(state(db, t, pays.get(0).paymentId())).as("parked is not reconciled")
                    .isEqualTo("PENDING_EVALUATION");
            assertThat(markers(db, group, t)).as("no marker for the parked notification").hasSize(2);
            oneEffectEachAndAudited(db, group, t, pays.subList(1, 3));

            // Every record of the partition delivered again (a stamped rewind to the parked offset).
            KAFKA_ADMIN.alterConsumerGroupOffsets(group, Map.of(tp, new OffsetAndMetadata(poisoned.offset(),
                    ReconciliationConsumer.metadata(topicId(TOPIC))))).all().get(30, TimeUnit.SECONDS);
            try (ReconciliationWorker again = ReconciliationWorker.start(config(db, settings(group,
                    Duration.ofMillis(50), 3)))) {
                awaitCondition("redelivered and acknowledged", Duration.ofSeconds(60),
                        () -> again.stats().snapshot().parked() == 1 && again.stats().snapshot().alreadyComplete() == 2);
                assertThat(again.stats().snapshot().failures()).as("the parked one is recognised, not retried").isZero();
            }
            assertThat(attempts(db, group, poisoned)).hasSize(3);
            assertThat(failures(db).findParkedByGroup(group)).hasSize(1);
            oneEffectEachAndAudited(db, group, t, pays.subList(1, 3));

            // Recovery reads PostgreSQL, not the parking table: once the cause is gone the sweep reconciles it.
            cure(db);
            assertThat(new ReconciliationService(db.txm, db.jdbc, CLOCK).sweep(t, 10).failures()).isEmpty();
            assertThat(markers(db, group, t)).as("the sweep writes no marker").hasSize(2);
            oneEffectEachAndAudited(db, group, t, pays);
        }
    }

    @Test
    void theAttemptCountSurvivesAWorkerRestart() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            String group = newGroup();
            List<IngestionResult> pays = payments(db, t, 2);
            poison(db, pays.get(0).paymentId());
            TopicPartition tp = new TopicPartition(TOPIC, 6);
            positionAtEnd(group);
            RecordMetadata poisoned;
            RecordMetadata behind;
            // A long backoff: the first worker makes one attempt and is stopped before its second.
            try (ReconciliationWorker first = ReconciliationWorker.start(config(db, settings(group,
                    Duration.ofSeconds(10), 3)))) {
                poisoned = send(db, t, pays.get(0), tp);
                behind = send(db, t, pays.get(1), tp);
                awaitCondition("one attempt recorded", Duration.ofSeconds(60),
                        () -> attempts(db, group, poisoned).size() == 1);
                assertThat(first.stats().snapshot().failures()).isEqualTo(1);
            }
            assertThat(committedAt(group, tp)).as("not acknowledged").isLessThanOrEqualTo(poisoned.offset());
            try (ReconciliationWorker second = ReconciliationWorker.start(config(db, settings(group,
                    Duration.ofMillis(50), 3)))) {
                awaitCondition("parked by the second worker", Duration.ofSeconds(60),
                        () -> committedAt(group, tp) > behind.offset());
                assertThat(second.stats().snapshot().failures()).as("two more attempts, not three").isEqualTo(1);
            }
            List<ConsumerFailureRepository.Attempt> attempts = attempts(db, group, poisoned);
            assertThat(attempts).extracting(ConsumerFailureRepository.Attempt::attemptNo).containsExactly(1, 2, 3);
            assertThat(attempts).extracting(ConsumerFailureRepository.Attempt::deliveryAttempt)
                    .as("the in-memory count restarted with the process; the durable one did not")
                    .containsExactly(1, 1, 2);
            assertThat(failures(db).findParkedByGroup(group)).singleElement()
                    .satisfies(p -> assertThat(p.attempts()).isEqualTo(3));
            oneEffectEachAndAudited(db, group, t, pays.subList(1, 2));
        }
    }

    @Test
    void theAttemptCountSurvivesARebalance() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            String group = newGroup();
            List<IngestionResult> pays = payments(db, t, 2);
            poison(db, pays.get(0).paymentId());
            TopicPartition tp = new TopicPartition(TOPIC, 7);
            positionAtEnd(group);
            try (ReconciliationWorker a = ReconciliationWorker.start(config(db, settings(group, Duration.ofSeconds(2), 3)))) {
                RecordMetadata poisoned = send(db, t, pays.get(0), tp);
                RecordMetadata behind = send(db, t, pays.get(1), tp);
                awaitCondition("one attempt recorded", Duration.ofSeconds(60),
                        () -> !attempts(db, group, poisoned).isEmpty());
                // A second member joins: every partition is revoked and reassigned (eager protocol); whoever owns tp
                // now starts a new ownership whose in-memory attempt count starts again at 1.
                try (ReconciliationWorker b = ReconciliationWorker.start(config(db, settings(group,
                        Duration.ofSeconds(2), 3)))) {
                    awaitCondition("rebalanced", Duration.ofSeconds(60), () -> a.stats().snapshot().revoked() > 0);
                    awaitCondition("parked and acknowledged", Duration.ofSeconds(90),
                            () -> committedAt(group, tp) > behind.offset());
                    assertThat(a.stats().snapshot().parked() + b.stats().snapshot().parked()).isEqualTo(1);
                }
                List<ConsumerFailureRepository.Attempt> attempts = attempts(db, group, poisoned);
                assertThat(attempts).extracting(ConsumerFailureRepository.Attempt::attemptNo).containsExactly(1, 2, 3);
                assertThat(attempts).as("an attempt after the rebalance started its in-memory count again")
                        .anySatisfy(x -> {
                            assertThat(x.attemptNo()).isGreaterThan(1);
                            assertThat(x.deliveryAttempt()).isEqualTo(1);
                        });
            }
            assertThat(failures(db).findParkedByGroup(group)).singleElement()
                    .satisfies(p -> assertThat(p.attempts()).isEqualTo(3));
            assertThat(state(db, t, pays.get(0).paymentId())).isEqualTo("PENDING_EVALUATION");
            oneEffectEachAndAudited(db, group, t, pays.subList(1, 2));
        }
    }

    @Test
    void aParkingWriteThatFailsBlocksThePartitionUntilItSucceeds() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            String group = newGroup();
            List<IngestionResult> pays = payments(db, t, 2);
            poison(db, pays.get(0).paymentId());
            TopicPartition tp = new TopicPartition(TOPIC, 4);
            positionAtEnd(group);
            admin(db).sql("REVOKE INSERT ON consumer_parked_notifications FROM ledgerflow_runtime").update();
            try (ReconciliationWorker worker = ReconciliationWorker.start(config(db, settings(group,
                    Duration.ofMillis(50), 2)))) {
                RecordMetadata poisoned = send(db, t, pays.get(0), tp);
                RecordMetadata behind = send(db, t, pays.get(1), tp);
                awaitCondition("the budget reached and parking refused, more than once", Duration.ofSeconds(60),
                        () -> attempts(db, group, poisoned).size() >= 4);
                assertThat(failures(db).findParkedByGroup(group)).isEmpty();
                assertThat(committedAt(group, tp)).as("nothing acknowledged").isLessThanOrEqualTo(poisoned.offset());
                assertThat(state(db, t, pays.get(1).paymentId())).as("the record behind it waits")
                        .isEqualTo("PENDING_EVALUATION");
                assertThat(worker.stats().snapshot().parked()).isZero();

                restoreGrants(db);
                awaitCondition("parked, then the rest", Duration.ofSeconds(60),
                        () -> committedAt(group, tp) > behind.offset());
                assertThat(worker.stats().snapshot().parked()).isEqualTo(1);
            }
            assertThat(failures(db).findParkedByGroup(group)).singleElement()
                    .satisfies(p -> assertThat(p.attempts()).isGreaterThanOrEqualTo(5));
            oneEffectEachAndAudited(db, group, t, pays.subList(1, 2));
        }
    }

    @Test
    void theWorkerRefusesADatabaseWithoutV9() {
        try (Database db = new Database("8")) {
            assertThatThrownBy(() -> ReconciliationWorker.start(config(db, settings(newGroup(), Duration.ofMillis(50), 3))))
                    .hasMessageContaining("apply migration V9");
        }
    }
}
