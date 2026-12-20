package dev.ledgerflow.worker.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.events.EventType;
import dev.ledgerflow.events.KafkaClientConfigs;
import dev.ledgerflow.persistence.IngestionResult;
import dev.ledgerflow.persistence.NotificationProcessor;
import dev.ledgerflow.persistence.OutboxRepository;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;

/**
 * Stage 2D.0 (ADR-0017) on disposable PostgreSQL and Kafka: offsets are committed only for the contiguous prefix of
 * records whose database work committed, failed commits are retried without new traffic, offset gaps do not hold
 * progress back, and a partition's state never outlives its ownership. Every test checks that redeliveries caused
 * no second financial effect and ends with the ledger audits.
 */
class OffsetTrackingIT extends ReconciliationTestSupport {

    private static byte[] key(OutboxRepository.Entry e) {
        return e.partitionKey().getBytes(StandardCharsets.UTF_8);
    }

    private static long endOffsetOf(TopicPartition tp) {
        try {
            return endOffsets().get(tp);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static long committedAt(String group, TopicPartition tp) {
        return committed(group).getOrDefault(tp, -1L);
    }

    @Test
    void aFailedOffsetCommitIsRetriedWithoutAnotherIncomingRecord() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            String group = newGroup();
            invoice(db, t, "inv-1", 1000);
            IngestionResult pay = payment(db, t, "pay-1", InvoiceReference.qualified("billing", "inv-1"), 1000);
            AtomicInteger failCommits = new AtomicInteger(3);
            ReconciliationConsumer.Faults faults = new ReconciliationConsumer.Faults() {
                @Override
                public void beforeRecord(String consumer, ConsumerRecord<byte[], byte[]> record) {
                }

                @Override
                public void beforeCommit(String consumer, Map<TopicPartition, OffsetAndMetadata> offsets) {
                    if (failCommits.getAndDecrement() > 0) {
                        throw new TimeoutException("injected commit failure");
                    }
                }
            };
            positionAtEnd(group);
            try (ReconciliationWorker worker = ReconciliationWorker.start(config(db, settings(group, 1)), faults)) {
                RecordMetadata m = publish(entry(db, t, pay.ingestId()));
                TopicPartition tp = new TopicPartition(m.topic(), m.partition());
                awaitCondition("processed", Duration.ofSeconds(30), () -> markers(db, group, t).size() == 1);
                awaitCondition("committed after the injected failures", Duration.ofSeconds(30),
                        () -> committedAt(group, tp) == m.offset() + 1);
                WorkerStats.Snapshot s = worker.stats().snapshot();
                assertThat(s.commitFailures()).isEqualTo(3);
                assertThat(s.completed()).isEqualTo(1);
                assertThat(s.alreadyComplete()).as("no redelivery was needed").isZero();
                assertThat(endOffsets().get(tp)).as("no other record arrived on the partition").isEqualTo(m.offset() + 1);
                assertThat(KAFKA_ADMIN.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                        .get(30, TimeUnit.SECONDS).get(tp).metadata())
                        .isEqualTo(ReconciliationConsumer.metadata(topicId(tp.topic())));
            }
            assertThat(state(db, t, pay.paymentId())).isEqualTo("RECONCILED");
            assertThat(count(db, "SELECT count(*) FROM allocations")).isEqualTo(1);
            auditsClean(db);
        }
    }

    @Test
    void aFailedEarlierRecordPreventsLaterOffsetsFromBeingCommitted() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            String group = newGroup();
            List<IngestionResult> pays = new ArrayList<>();
            for (int i = 1; i <= 3; i++) {
                invoice(db, t, "inv-" + i, 500);
                pays.add(payment(db, t, "pay-" + i, InvoiceReference.qualified("billing", "inv-" + i), 500));
            }
            TopicPartition tp = new TopicPartition(EventType.PAYMENT_RECEIVED.topic(), 5);
            AtomicBoolean failing = new AtomicBoolean(true);
            AtomicLong failAt = new AtomicLong(-1);
            ReconciliationConsumer.Faults faults = new ReconciliationConsumer.Faults() {
                @Override
                public void beforeRecord(String consumer, ConsumerRecord<byte[], byte[]> record) {
                }

                @Override
                public void duringRecord(String consumer, ConsumerRecord<byte[], byte[]> r) {
                    if (failing.get() && r.partition() == tp.partition() && r.offset() == failAt.get()
                            && r.topic().equals(tp.topic())) {
                        throw new IllegalStateException("injected processing failure");
                    }
                }
            };
            positionAtEnd(group);
            failAt.set(endOffsets().get(tp) + 1);                // the second of the three records
            try (ReconciliationWorker worker = ReconciliationWorker.start(config(db, settings(group, 1)), faults)) {
                // All three on one partition, in order, with their genuine keys and bytes.
                List<RecordMetadata> sent = new ArrayList<>();
                for (IngestionResult p : pays) {
                    OutboxRepository.Entry e = entry(db, t, p.ingestId());
                    sent.add(produceTo(tp, key(e), e.payload()));
                }
                assertThat(sent.get(1).offset()).isEqualTo(failAt.get());
                awaitCondition("the second record failed repeatedly", Duration.ofSeconds(30),
                        () -> worker.stats().failures() >= 3);
                assertThat(committedAt(group, tp)).as("acknowledged up to, not including, the failed record")
                        .isEqualTo(sent.get(1).offset());
                assertThat(state(db, t, pays.get(0).paymentId())).isEqualTo("RECONCILED");
                assertThat(state(db, t, pays.get(1).paymentId())).isEqualTo("PENDING_EVALUATION");
                assertThat(state(db, t, pays.get(2).paymentId())).as("nothing after it was processed")
                        .isEqualTo("PENDING_EVALUATION");

                failing.set(false);
                awaitCondition("all acknowledged", Duration.ofSeconds(30),
                        () -> committedAt(group, tp) == sent.get(2).offset() + 1);
            }
            assertThat(pays).allSatisfy(p -> assertThat(state(db, t, p.paymentId())).isEqualTo("RECONCILED"));
            assertThat(markers(db, group, t)).hasSize(3);
            assertThat(count(db, "SELECT count(*) FROM allocations")).isEqualTo(3);
            auditsClean(db);
        }
    }

    /**
     * Transactional producers leave commit markers in the log: offsets that are not records. The last record of a
     * partition is then followed by a marker, so "last record + 1" would never reach the end offset.
     */
    @Test
    void offsetGapsLeftByTransactionMarkersDoNotHoldProgressBack() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            String group = newGroup();
            List<IngestionResult> pays = new ArrayList<>();
            for (int i = 1; i <= 2; i++) {
                invoice(db, t, "inv-" + i, 500);
                pays.add(payment(db, t, "pay-" + i, InvoiceReference.qualified("billing", "inv-" + i), 500));
            }
            TopicPartition tp = new TopicPartition(EventType.PAYMENT_RECEIVED.topic(), 6);
            Map<String, Object> pc = KafkaClientConfigs.producer(KAFKA.getBootstrapServers(), "it-tx-" + hex(3));
            pc.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "it-tx-" + hex(4));
            try (ReconciliationWorker worker = startWorker(db, group, 1);
                 KafkaProducer<byte[], byte[]> tx = new KafkaProducer<>(pc)) {
                tx.initTransactions();
                long first = endOffsets().get(tp);
                for (IngestionResult p : pays) {
                    OutboxRepository.Entry e = entry(db, t, p.ingestId());
                    tx.beginTransaction();
                    tx.send(new ProducerRecord<>(tp.topic(), tp.partition(), key(e), e.payload()));
                    tx.commitTransaction();
                }
                // commitTransaction() can return before the coordinator has written the last marker: wait for it.
                awaitCondition("two records and two commit markers", Duration.ofSeconds(30),
                        () -> endOffsetOf(tp) - first == 4);
                long end = endOffsets().get(tp);
                awaitCondition("acknowledged to the end offset, past the trailing marker", Duration.ofSeconds(30),
                        () -> committedAt(group, tp) == end);
                assertThat(worker.stats().snapshot().quarantined()).isZero();
                assertThat(worker.stats().snapshot().completed()).isEqualTo(2);
            }
            assertThat(markers(db, group, t)).hasSize(2);
            assertThat(pays).allSatisfy(p -> assertThat(state(db, t, p.paymentId())).isEqualTo("RECONCILED"));
            auditsClean(db);
        }
    }

    /**
     * The member stops polling for longer than {@code max.poll.interval.ms} after its database work committed and
     * before its offset commit: the group drops it, the commit fails, and the next poll reports the partitions as
     * lost. The lost state is discarded uncommitted; the rejoined member is a new owner that receives the record
     * again and finds it complete.
     */
    @Test
    void aLostPartitionIsNeverCommittedByItsOldStateAndItsRedeliveryHasNoSecondEffect() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            String group = newGroup();
            invoice(db, t, "inv-1", 1000);
            IngestionResult pay = payment(db, t, "pay-1", InvoiceReference.qualified("billing", "inv-1"), 1000);
            positionAtEnd(group);
            ConsumerSettings settings = settings(group, 1);
            Map<String, Object> cc = settings.consumerConfig(KAFKA.getBootstrapServers(), "it-lost-" + hex(3));
            cc.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 3_000);
            cc.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 500);
            AtomicBoolean stalled = new AtomicBoolean();
            ReconciliationConsumer.Faults faults = new ReconciliationConsumer.Faults() {
                @Override
                public void beforeRecord(String consumer, ConsumerRecord<byte[], byte[]> record) {
                }

                @Override
                public void beforeCommit(String consumer, Map<TopicPartition, OffsetAndMetadata> offsets) {
                    if (stalled.compareAndSet(false, true)) {
                        try {
                            Thread.sleep(8_000);                  // past max.poll.interval.ms: the group drops us
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                }
            };
            WorkerStats stats = new WorkerStats();
            NotificationProcessor processor = new NotificationProcessor(group, db.txm, db.jdbc, CLOCK, settings.limits());
            ReconciliationConsumer consumer = new ReconciliationConsumer("it-lost", new KafkaConsumer<>(cc),
                    processor::process, TopicIdentity.of(KAFKA_ADMIN, Duration.ofSeconds(10)), settings, stats,
                    (c, e) -> { }, faults);
            Thread thread = Thread.ofPlatform().name("it-lost").start(consumer);
            try {
                RecordMetadata m = publish(entry(db, t, pay.ingestId()));
                TopicPartition tp = new TopicPartition(m.topic(), m.partition());
                awaitCondition("lost, rejoined and committed by the new owner", Duration.ofSeconds(60),
                        () -> committedAt(group, tp) == m.offset() + 1);
                WorkerStats.Snapshot s = stats.snapshot();
                assertThat(s.lost()).as("partitions reported lost").isPositive();
                assertThat(s.commitFailures()).as("the stalled commit failed").isPositive();
                assertThat(s.completed()).isEqualTo(1);
                assertThat(s.alreadyComplete()).as("the new owner received the record again").isEqualTo(1);
            } finally {
                consumer.stop();
                thread.join(Duration.ofSeconds(15));
                assertThat(thread.isAlive()).isFalse();
            }
            assertThat(markers(db, group, t)).hasSize(1);
            assertThat(count(db, "SELECT count(*) FROM allocations")).isEqualTo(1);
            assertThat(state(db, t, pay.paymentId())).isEqualTo("RECONCILED");
            auditsClean(db);
        }
    }

    /**
     * Worker A handles records but none of its commits succeed. Worker B joins: A's partitions are revoked (A's one
     * attempt inside the callback fails too), its state is discarded, and B, the new owner, receives A's records
     * again, finds them complete and commits. Then A stops and B owns everything.
     */
    @Test
    void revokedPartitionsAreHandedOverWithoutTheOldOwnersStateAndWithoutSecondEffects() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            String group = newGroup();
            List<IngestionResult> pays = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                invoice(db, t, "inv-" + i, 100);
                pays.add(payment(db, t, "pay-" + i, InvoiceReference.qualified("billing", "inv-" + i), 100));
            }
            ReconciliationConsumer.Faults neverCommits = new ReconciliationConsumer.Faults() {
                @Override
                public void beforeRecord(String consumer, ConsumerRecord<byte[], byte[]> record) {
                }

                @Override
                public void beforeCommit(String consumer, Map<TopicPartition, OffsetAndMetadata> offsets) {
                    throw new TimeoutException("injected: this worker's commits never succeed");
                }
            };
            positionAtEnd(group);
            ReconciliationWorker a = ReconciliationWorker.start(config(db, settings(group, 1)), neverCommits);
            try {
                pays.forEach(p -> publish(entry(db, t, p.ingestId())));
                awaitCondition("A handled everything", Duration.ofSeconds(30), () -> markers(db, group, t).size() == 8);
                assertThat(a.stats().snapshot().commits()).isZero();
                try (ReconciliationWorker b = ReconciliationWorker.start(config(db, settings(group, 1)))) {
                    awaitCondition("A's partitions revoked", Duration.ofSeconds(30),
                            () -> a.stats().snapshot().revoked() > 0);
                    a.close();
                    awaitCaughtUp(group, Duration.ofSeconds(60));
                    assertThat(b.stats().snapshot().alreadyComplete()).as("B received A's records again")
                            .isGreaterThanOrEqualTo(8);
                    assertThat(b.stats().snapshot().completed()).isZero();
                }
                assertThat(a.stats().snapshot().commits()).as("nothing A handled was committed by A").isZero();
            } finally {
                a.close();
            }
            assertThat(markers(db, group, t)).hasSize(8);
            assertThat(count(db, "SELECT count(*) FROM allocations")).isEqualTo(8);
            assertThat(pays).allSatisfy(p -> assertThat(state(db, t, p.paymentId())).isEqualTo("RECONCILED"));
            auditsClean(db);
        }
    }
}
