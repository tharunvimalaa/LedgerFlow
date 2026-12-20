package dev.ledgerflow.worker.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.events.EventType;
import dev.ledgerflow.events.KafkaClientConfigs;
import dev.ledgerflow.events.TopicProvisioner;
import dev.ledgerflow.persistence.NotificationProcessor;
import dev.ledgerflow.persistence.QuarantineRepository;
import dev.ledgerflow.worker.outbox.DatabaseSettings;
import dev.ledgerflow.worker.outbox.WorkerTestSupport;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Stage 2D.0 review corrections (ADR-0017 sections 2, 3 and 7) on disposable PostgreSQL and Kafka: where an ownership
 * starts, and what a committed offset that cannot be trusted does. Runs on a broker of its own: these tests replay
 * partitions from their earliest retained offset, which on the shared broker would include other classes' records.
 * Each test positions its group at the end of every partition (stamped, as a worker would have committed) and then
 * sets the offsets of the partitions it is about. Every record is invalid JSON, so a record that is handled leaves a
 * quarantine row with its exact coordinates, and one that is not leaves none.
 */
class OffsetStartIT extends WorkerTestSupport {

    private static final String TOPIC = EventType.PAYMENT_RECEIVED.topic();
    private static final KafkaContainer BROKER = kafkaContainer();
    private static Admin admin;
    private static KafkaProducer<byte[], byte[]> producer;

    @BeforeAll
    static void broker() {
        BROKER.start();
        admin = Admin.create(Map.of("bootstrap.servers", BROKER.getBootstrapServers()));
        producer = new KafkaProducer<>(KafkaClientConfigs.producer(BROKER.getBootstrapServers(), "it-start-producer"));
        for (EventType type : EventType.values()) {
            TopicProvisioner.ensure(admin, type.topic());
        }
    }

    @AfterAll
    static void close() {
        producer.close();
        admin.close();
        BROKER.stop();
    }

    private static ReconciliationWorker start(Database db, String group) {
        ConsumerSettings settings = new ConsumerSettings(group, 1, 50, Duration.ofMillis(100), Duration.ofMillis(50),
                Duration.ofMillis(500), Duration.ofSeconds(5), NotificationProcessor.Limits.defaults());
        return ReconciliationWorker.start(new ReconciliationWorker.Config(jdbcUrl(db.name), "ledgerflow_runtime",
                RUNTIME_PASSWORD, BROKER.getBootstrapServers(), "it-" + hex(3), settings, DatabaseSettings.defaults()));
    }

    private static UUID topicId() throws Exception {
        return TopicIdentity.toUuid(admin.describeTopics(List.of(TOPIC)).allTopicNames().get(30, TimeUnit.SECONDS)
                .get(TOPIC).topicId());
    }

    private static Map<TopicPartition, Long> offsets(OffsetSpec spec) throws Exception {
        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        for (EventType type : EventType.values()) {
            admin.describeTopics(List.of(type.topic())).allTopicNames().get(30, TimeUnit.SECONDS).get(type.topic())
                    .partitions().forEach(p -> request.put(new TopicPartition(type.topic(), p.partition()), spec));
        }
        Map<TopicPartition, Long> out = new HashMap<>();
        admin.listOffsets(request).all().get(30, TimeUnit.SECONDS).forEach((tp, i) -> out.put(tp, i.offset()));
        return out;
    }

    private static long end(TopicPartition tp) throws Exception {
        return offsets(OffsetSpec.latest()).get(tp);
    }

    /** The group at the end of every partition, stamped with each topic's incarnation (no member is active). */
    private static void positionAtEnd(String group) throws Exception {
        Map<String, String> stamps = new HashMap<>();
        for (EventType type : EventType.values()) {
            stamps.put(type.topic(), ReconciliationConsumer.metadata(TopicIdentity.toUuid(admin.describeTopics(
                    List.of(type.topic())).allTopicNames().get(30, TimeUnit.SECONDS).get(type.topic()).topicId())));
        }
        Map<TopicPartition, OffsetAndMetadata> at = new HashMap<>();
        offsets(OffsetSpec.latest()).forEach((tp, o) -> at.put(tp, new OffsetAndMetadata(o, stamps.get(tp.topic()))));
        set(group, at);
    }

    private static void set(String group, Map<TopicPartition, OffsetAndMetadata> offsets) throws Exception {
        admin.alterConsumerGroupOffsets(group, offsets).all().get(30, TimeUnit.SECONDS);
    }

    private static OffsetAndMetadata committed(String group, TopicPartition tp) {
        try {
            return admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS)
                    .get(tp);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static void awaitCommitted(String group, TopicPartition tp, long offset, String metadata) {
        awaitCondition(tp + " committed at " + offset, Duration.ofSeconds(60), () -> {
            OffsetAndMetadata om = committed(group, tp);
            return om != null && om.offset() == offset && metadata.equals(om.metadata());
        });
    }

    private static long produce(TopicPartition tp, String value) throws Exception {
        return producer.send(new ProducerRecord<>(tp.topic(), tp.partition(), null,
                value.getBytes(StandardCharsets.UTF_8))).get(30, TimeUnit.SECONDS).offset();
    }

    private static List<Long> quarantined(Database db, String group, TopicPartition tp) {
        return new QuarantineRepository(db.jdbc).findByGroup(group).stream()
                .filter(q -> q.topic().equals(tp.topic()) && q.partition() == tp.partition())
                .map(QuarantineRepository.Entry::offset).sorted().toList();
    }

    /**
     * Review correction 1. An earlier owner handled the record of a transaction and committed the offset after it;
     * all that is left for this ownership is the transaction's commit marker, which is never delivered. Before the
     * correction, the ownership took its start from the position after that marker and never committed it: the
     * partition stayed one behind for ever.
     */
    @Test
    void anOwnershipWhoseOnlyOffsetIsATransactionMarkerReachesZeroLag() throws Exception {
        TopicPartition tp = new TopicPartition(TOPIC, 0);
        try (Database db = new Database()) {
            String group = "it-start-gap-" + hex(4);
            Map<String, Object> pc = KafkaClientConfigs.producer(BROKER.getBootstrapServers(), "it-tx-" + hex(3));
            pc.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "it-tx-" + hex(4));
            long record;
            try (KafkaProducer<byte[], byte[]> tx = new KafkaProducer<>(pc)) {
                tx.initTransactions();
                tx.beginTransaction();
                record = tx.send(new ProducerRecord<>(TOPIC, tp.partition(), null,
                        "{handled by an earlier owner".getBytes(StandardCharsets.UTF_8))).get(30, TimeUnit.SECONDS)
                        .offset();
                tx.commitTransaction();
            }
            awaitCondition("the commit marker written (asynchronously, by the coordinator)", Duration.ofSeconds(30),
                    () -> {
                        try {
                            return end(tp) == record + 2;
                        } catch (Exception e) {
                            throw new IllegalStateException(e);
                        }
                    });
            long end = record + 2;
            String stamp = ReconciliationConsumer.metadata(topicId());
            positionAtEnd(group);
            set(group, Map.of(tp, new OffsetAndMetadata(record + 1, stamp)));   // the earlier owner's commit

            try (ReconciliationWorker worker = start(db, group)) {
                awaitCommitted(group, tp, end, stamp);
                assertThat(worker.stats().snapshot().quarantined()).as("nothing was delivered").isZero();
            }
            assertThat(quarantined(db, group, tp)).as("the record before the start was not handled again").isEmpty();
            ReconciliationTestSupport.auditsClean(db);
        }
    }

    /** Review correction 2: an unstamped and a stale-stamped committed offset both replay from the earliest offset. */
    @Test
    void unstampedAndStaleIncarnationOffsetsAreNotTrustedAndTheirPartitionsAreReplayed() throws Exception {
        TopicPartition legacy = new TopicPartition(TOPIC, 1);
        TopicPartition stale = new TopicPartition(TOPIC, 2);
        try (Database db = new Database()) {
            String group = "it-start-trust-" + hex(4);
            for (int i = 0; i < 3; i++) {
                produce(legacy, "{legacy " + i);
                produce(stale, "{stale " + i);
            }
            long earliestLegacy = offsets(OffsetSpec.earliest()).get(legacy);
            long earliestStale = offsets(OffsetSpec.earliest()).get(stale);
            positionAtEnd(group);
            set(group, Map.of(
                    legacy, new OffsetAndMetadata(end(legacy)),                 // as committed before 2D.0, or by hand
                    stale, new OffsetAndMetadata(end(stale), ReconciliationConsumer.metadata(UUID.randomUUID()))));

            String stamp = ReconciliationConsumer.metadata(topicId());
            try (ReconciliationWorker worker = start(db, group)) {
                awaitCommitted(group, legacy, end(legacy), stamp);
                awaitCommitted(group, stale, end(stale), stamp);
                WorkerStats.Snapshot s = worker.stats().snapshot();
                assertThat(s.unstampedOffsets()).isEqualTo(1);
                assertThat(s.identityChanges()).isEqualTo(1);
                assertThat(s.halted()).isZero();
            }
            assertThat(quarantined(db, group, legacy)).as("replayed from the earliest retained offset")
                    .hasSize((int) (end(legacy) - earliestLegacy)).first().isEqualTo(earliestLegacy);
            assertThat(quarantined(db, group, stale)).hasSize((int) (end(stale) - earliestStale))
                    .first().isEqualTo(earliestStale);
            ReconciliationTestSupport.auditsClean(db);
        }
    }

    /**
     * Review correction 3. A committed offset of the current incarnation beyond the end of the log means the log went
     * backwards (an unclean leader election truncates it; here the committed offset is set beyond the end, which is
     * what a consumer then observes). The partition halts and stays halted across a restart even after the log grows
     * past the offset again, until an operator resets the group's offset; the reset replays it from the earliest.
     */
    @Test
    void aRegressedPartitionHaltsAcrossRestartsUntilAnOperatorResetsItsOffset() throws Exception {
        TopicPartition tp = new TopicPartition(TOPIC, 3);
        try (Database db = new Database()) {
            String group = "it-start-halt-" + hex(4);
            produce(tp, "{before 0");
            produce(tp, "{before 1");
            long beyond = end(tp) + 8;
            UUID id = topicId();
            positionAtEnd(group);
            set(group, Map.of(tp, new OffsetAndMetadata(beyond, ReconciliationConsumer.metadata(id))));

            try (ReconciliationWorker worker = start(db, group)) {
                awaitCommitted(group, tp, beyond, ReconciliationConsumer.haltedMetadata(id));
                assertThat(worker.stats().snapshot().halted()).isEqualTo(1);
            }
            for (int i = 0; i < 12; i++) {
                produce(tp, "{after " + i);                     // records at offsets the group already passed
            }
            assertThat(end(tp)).isGreaterThan(beyond);
            try (ReconciliationWorker worker = start(db, group)) {
                awaitCondition("halted again", Duration.ofSeconds(60), () -> worker.stats().snapshot().halted() == 1);
                Thread.sleep(2_000);                            // a window in which a skip would show
                assertThat(worker.stats().snapshot().quarantined()).isZero();
            }
            assertThat(committed(group, tp)).as("unchanged, still halted")
                    .isEqualTo(new OffsetAndMetadata(beyond, ReconciliationConsumer.haltedMetadata(id)));
            assertThat(quarantined(db, group, tp)).isEmpty();

            // Operator recovery (runbook): workers stopped, the group's offset reset to the earliest (unstamped, as
            // kafka-consumer-groups.sh --reset-offsets --to-earliest writes it). Everything is replayed.
            long earliest = offsets(OffsetSpec.earliest()).get(tp);
            set(group, Map.of(tp, new OffsetAndMetadata(earliest)));
            try (ReconciliationWorker worker = start(db, group)) {
                awaitCommitted(group, tp, end(tp), ReconciliationConsumer.metadata(id));
                assertThat(worker.stats().snapshot().halted()).isZero();
            }
            assertThat(quarantined(db, group, tp)).hasSize((int) (end(tp) - earliest));
            ReconciliationTestSupport.auditsClean(db);
        }
    }
}
