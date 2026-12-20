package dev.ledgerflow.worker.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.events.EventType;
import dev.ledgerflow.events.KafkaClientConfigs;
import dev.ledgerflow.events.TopicProvisioner;
import dev.ledgerflow.persistence.QuarantineRepository;
import dev.ledgerflow.worker.outbox.DatabaseSettings;
import dev.ledgerflow.worker.outbox.WorkerTestSupport;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Stage 2D.0 (ADR-0017): a deleted and recreated topic is a new incarnation (a new Kafka topic id, offsets from 0).
 * Runs on its own disposable broker, because it deletes a production topic name; PostgreSQL is the shared
 * disposable container with a database of its own.
 */
class TopicRecreationIT extends WorkerTestSupport {

    private static final String TOPIC = EventType.INVOICE_CREATED.topic();
    private static final TopicPartition TP = new TopicPartition(TOPIC, 2);

    private static UUID topicId(Admin admin) throws Exception {
        return TopicIdentity.toUuid(admin.describeTopics(List.of(TOPIC)).allTopicNames().get(30, TimeUnit.SECONDS)
                .get(TOPIC).topicId());
    }

    private static OffsetAndMetadata committed(Admin admin, String group) throws Exception {
        return admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS).get(TP);
    }

    private static void awaitCommitted(Admin admin, String group, long offset) {
        awaitCondition("committed " + offset, Duration.ofSeconds(60), () -> {
            try {
                OffsetAndMetadata om = committed(admin, group);
                return om != null && om.offset() == offset;
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
    }

    private static void deleteAndRecreate(Admin admin) throws Exception {
        admin.deleteTopics(List.of(TOPIC)).all().get(30, TimeUnit.SECONDS);
        awaitCondition("topic gone", Duration.ofSeconds(30), () -> {
            try {
                admin.describeTopics(List.of(TOPIC)).allTopicNames().get(10, TimeUnit.SECONDS);
                return false;
            } catch (ExecutionException e) {
                return e.getCause() instanceof UnknownTopicOrPartitionException;
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (true) {                                          // deletion completes asynchronously on the broker
            try {
                TopicProvisioner.ensure(admin, TOPIC);
                return;
            } catch (IllegalStateException e) {
                if (System.nanoTime() > deadline) {
                    throw e;
                }
                Thread.sleep(200);
            }
        }
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void aRecreatedTopicsInvalidRecordsGetTheirOwnQuarantineEvidenceAndAStaleOffsetIsNotTrusted() throws Exception {
        try (KafkaContainer kafka = kafkaContainer(); Database db = new Database()) {
            kafka.start();
            String bootstrap = kafka.getBootstrapServers();
            String group = "it-recreation-" + hex(4);
            ConsumerSettings settings = new ConsumerSettings(group, 1, 50, Duration.ofMillis(100),
                    Duration.ofMillis(50), Duration.ofMillis(500), Duration.ofSeconds(5),
                    dev.ledgerflow.persistence.NotificationProcessor.Limits.defaults());
            ReconciliationWorker.Config config = new ReconciliationWorker.Config(jdbcUrl(db.name), "ledgerflow_runtime",
                    RUNTIME_PASSWORD, bootstrap, "it-" + hex(3), settings, DatabaseSettings.defaults());
            try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap));
                 KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(
                         KafkaClientConfigs.producer(bootstrap, "it-recreation-producer"))) {
                for (EventType type : EventType.values()) {
                    TopicProvisioner.ensure(admin, type.topic());
                }
                QuarantineRepository store = new QuarantineRepository(db.jdbc);

                // Incarnation A: one invalid record at offset 0, quarantined and acknowledged.
                UUID a = topicId(admin);
                byte[] first = bytes("{incarnation A, offset 0");
                producer.send(new ProducerRecord<>(TOPIC, TP.partition(), null, first)).get(30, TimeUnit.SECONDS);
                try (ReconciliationWorker worker = ReconciliationWorker.start(config)) {
                    awaitCommitted(admin, group, 1);
                    assertThat(worker.stats().snapshot().quarantined()).isEqualTo(1);
                }
                assertThat(committed(admin, group).metadata()).isEqualTo(ReconciliationConsumer.metadata(a));

                // Incarnation B: same name, new id, offsets from 0 again.
                deleteAndRecreate(admin);
                UUID b = topicId(admin);
                assertThat(b).isNotEqualTo(a);
                byte[] different = bytes("{incarnation B, offset 0: a different record");
                producer.send(new ProducerRecord<>(TOPIC, TP.partition(), null, different)).get(30, TimeUnit.SECONDS);
                // The same bytes as A's offset 0, now at offset 1 of B: still a record of its own.
                producer.send(new ProducerRecord<>(TOPIC, TP.partition(), null, first)).get(30, TimeUnit.SECONDS);
                for (int i = 2; i < 7; i++) {
                    producer.send(new ProducerRecord<>(TOPIC, TP.partition(), null, bytes("{B " + i)))
                            .get(30, TimeUnit.SECONDS);
                }
                // A late commit from an old-incarnation consumer lands on the new topic: offset 5 exists in B, so a
                // consumer trusting it would skip B's offsets 0 to 4 without ever seeing them.
                admin.alterConsumerGroupOffsets(group, Map.of(TP,
                        new OffsetAndMetadata(5, ReconciliationConsumer.metadata(a)))).all().get(30, TimeUnit.SECONDS);

                try (ReconciliationWorker worker = ReconciliationWorker.start(config)) {
                    awaitCommitted(admin, group, 7);
                    WorkerStats.Snapshot s = worker.stats().snapshot();
                    assertThat(s.identityChanges()).as("the stale offset was recognised").isEqualTo(1);
                    assertThat(s.quarantined()).as("all of B, from its beginning").isEqualTo(7);
                    assertThat(s.failures()).as("no collision with A's evidence").isZero();
                }
                assertThat(committed(admin, group).metadata()).isEqualTo(ReconciliationConsumer.metadata(b));

                List<QuarantineRepository.Entry> rows = store.findByGroup(group);
                assertThat(rows).hasSize(8).allSatisfy(q -> {
                    assertThat(q.topic()).isEqualTo(TOPIC);
                    assertThat(q.partition()).isEqualTo(TP.partition());
                });
                assertThat(rows).filteredOn(q -> q.offset() == 0).as("offset 0 of each incarnation").hasSize(2)
                        .anySatisfy(q -> {
                            assertThat(q.topicId()).isEqualTo(a);
                            assertThat(q.value()).isEqualTo(first);
                        })
                        .anySatisfy(q -> {
                            assertThat(q.topicId()).isEqualTo(b);
                            assertThat(q.value()).isEqualTo(different);
                        });
                assertThat(rows).filteredOn(q -> b.equals(q.topicId())).extracting(QuarantineRepository.Entry::offset)
                        .containsExactlyInAnyOrder(0L, 1L, 2L, 3L, 4L, 5L, 6L);
                assertThat(rows).filteredOn(q -> q.offset() == 1).singleElement().satisfies(q -> {
                    assertThat(q.topicId()).isEqualTo(b);
                    assertThat(q.value()).as("identical bytes, other incarnation: its own evidence").isEqualTo(first);
                });
                Map<UUID, Long> perIncarnation = new HashMap<>();
                rows.forEach(q -> perIncarnation.merge(q.topicId(), 1L, Long::sum));
                assertThat(perIncarnation).containsOnly(Map.entry(a, 1L), Map.entry(b, 7L));
            }
        }
    }
}
