package dev.ledgerflow.worker.ops;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.worker.outbox.WorkerTestSupport;
import dev.ledgerflow.worker.reconciliation.CommitStamps;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;

/** The lag monitor against a real broker (Stage 2H.0): it reads, and never changes, a group's offsets. */
class ConsumerLagMonitorIT extends WorkerTestSupport {

    @Test
    void itReportsCommittedOffsetsAndLogEndsAndChangesNothing() throws Exception {
        String group = "ledgerflow.bench.lagit-" + UUID.randomUUID().toString().substring(0, 8);
        TopicPartition p0 = new TopicPartition("ledger.invoice.v1", 0);
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()));
             KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(Map.of("bootstrap.servers",
                     KAFKA.getBootstrapServers()), new ByteArraySerializer(), new ByteArraySerializer())) {
            ConsumerLagMonitor.Config config = new ConsumerLagMonitor.Config(KAFKA.getBootstrapServers(), group,
                    Duration.ofMillis(500), Duration.ofSeconds(10));
            List<ConsumerLagMonitor.PartitionLag> before = ConsumerLagMonitor.sample(admin, config);
            assertThat(before).hasSize(16);
            long end0 = before.stream().filter(p -> p.topic().equals(p0.topic()) && p.partition() == 0)
                    .findFirst().orElseThrow().end();
            for (int i = 0; i < 3; i++) {
                producer.send(new ProducerRecord<>(p0.topic(), 0, null, ("x" + i).getBytes(StandardCharsets.UTF_8))).get();
            }
            admin.alterConsumerGroupOffsets(group, Map.of(p0, new OffsetAndMetadata(end0 + 1))).all().get();

            List<ConsumerLagMonitor.PartitionLag> after = ConsumerLagMonitor.sample(admin, config);
            ConsumerLagMonitor.PartitionLag row = after.stream()
                    .filter(p -> p.topic().equals(p0.topic()) && p.partition() == 0).findFirst().orElseThrow();
            assertThat(row.end()).isEqualTo(end0 + 3);
            assertThat(row.committed()).isEqualTo(end0 + 1);
            assertThat(row.lag()).isEqualTo(2);
            assertThat(after.stream().filter(p -> p.committed() == null).count()).isEqualTo(15);
            String line = ConsumerLagMonitor.sampleLine(admin, config);
            assertThat(line).contains("\"group\":\"" + group + "\"").contains("\"partitions_without_commit\":15")
                    .doesNotContain("\"error\"");

            // Read-only: the group's offsets are exactly what this test set, and the monitor never joined it.
            assertThat(admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get())
                    .containsOnlyKeys(p0).containsEntry(p0, new OffsetAndMetadata(end0 + 1));
            assertThat(admin.describeConsumerGroups(List.of(group)).all().get().get(group).members()).isEmpty();
        }
    }

    @Test
    void itReportsTheCurrentTopicIdAndClassifiesEachCommittedStamp() throws Exception {
        String group = "ledgerflow.bench.stampit-" + UUID.randomUUID().toString().substring(0, 8);
        String topic = "ledger.payment.v1";
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()));
             KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(Map.of("bootstrap.servers",
                     KAFKA.getBootstrapServers()), new ByteArraySerializer(), new ByteArraySerializer())) {
            UUID id = UUID.fromString(CommitStamps.topicId(
                    admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic).topicId()));
            for (int p = 0; p < 3; p++) {
                producer.send(new ProducerRecord<>(topic, p, null, "x".getBytes(StandardCharsets.UTF_8))).get();
            }
            ConsumerLagMonitor.Config config = new ConsumerLagMonitor.Config(KAFKA.getBootstrapServers(), group,
                    Duration.ofMillis(500), Duration.ofSeconds(10));
            Map<Integer, Long> ends = new java.util.HashMap<>();
            ConsumerLagMonitor.sample(admin, config).stream().filter(r -> r.topic().equals(topic))
                    .forEach(r -> ends.put(r.partition(), r.end()));
            admin.alterConsumerGroupOffsets(group, Map.of(
                    new TopicPartition(topic, 0), new OffsetAndMetadata(ends.get(0), CommitStamps.working(id)),
                    new TopicPartition(topic, 1), new OffsetAndMetadata(ends.get(1), CommitStamps.working(UUID.randomUUID())),
                    new TopicPartition(topic, 2), new OffsetAndMetadata(ends.get(2), CommitStamps.halted(id)))).all().get();

            Map<Integer, ConsumerLagMonitor.PartitionLag> rows = new java.util.HashMap<>();
            ConsumerLagMonitor.sample(admin, config).stream().filter(r -> r.topic().equals(topic))
                    .forEach(r -> rows.put(r.partition(), r));
            assertThat(rows.values()).allSatisfy(r -> assertThat(r.topicId()).isEqualTo(id.toString()));
            assertThat(rows.get(0).stamp()).isEqualTo("current");
            assertThat(rows.get(0).halted()).isFalse();
            assertThat(rows.get(0).lag()).isZero();
            assertThat(rows.get(1).stamp()).isEqualTo("other-incarnation");
            assertThat(rows.get(2).stamp()).isEqualTo("current");
            assertThat(rows.get(2).halted()).isTrue();
            assertThat(rows.get(3).committed()).isNull();
            assertThat(rows.get(3).stamp()).isNull();
            assertThat(ConsumerLagMonitor.sampleLine(admin, config)).contains("\"stamps_not_current\":1")
                    .contains("\"halted_partitions\":1").contains("\"" + topic + "\":\"" + id + "\"");
        }
    }

    @Test
    void anUnreachableBrokerGivesAnErrorLineNotAnException() {
        ConsumerLagMonitor.Config config = new ConsumerLagMonitor.Config("127.0.0.1:1", "ledgerflow.bench.none",
                Duration.ofMillis(500), Duration.ofMillis(500));
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", "127.0.0.1:1", "request.timeout.ms", 500,
                "default.api.timeout.ms", 500))) {
            assertThat(ConsumerLagMonitor.sampleLine(admin, config)).contains("\"error\":");
        }
    }
}
