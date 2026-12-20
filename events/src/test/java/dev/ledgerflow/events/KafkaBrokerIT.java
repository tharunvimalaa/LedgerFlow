package dev.ledgerflow.events;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** Broker readiness and explicit topic configuration, on a disposable single-node KRaft broker. */
class KafkaBrokerIT {

    private static Admin admin;
    private static String bootstrap;

    @BeforeAll
    static void connect() {
        bootstrap = KafkaHarness.shared().getBootstrapServers();
        admin = KafkaHarness.admin(bootstrap);
    }

    @AfterAll
    static void close() {
        admin.close();
    }

    @Test
    void brokerIsReadyAsASingleNodeKRaftCluster() throws Exception {
        var cluster = admin.describeCluster();
        assertThat(cluster.clusterId().get(30, TimeUnit.SECONDS)).isNotBlank();
        assertThat(cluster.nodes().get(30, TimeUnit.SECONDS)).hasSize(1);   // one broker: not highly available

        var broker = new ConfigResource(ConfigResource.Type.BROKER, Integer.toString(cluster.controller().get().id()));
        var config = admin.describeConfigs(List.of(broker)).all().get(30, TimeUnit.SECONDS).get(broker);
        assertThat(config.get("process.roles").value()).contains("broker").contains("controller");   // KRaft, no ZooKeeper
        assertThat(config.get("auto.create.topics.enable").value()).isEqualTo("false");
    }

    @Test
    void contractTopicsAreCreatedExplicitlyAndIdempotently() throws Exception {
        String topic = KafkaHarness.newTopic(admin, "spec");
        TopicProvisioner.ensure(admin, topic);          // second call: already exists, still verified
        TopicProvisioner.verify(admin, topic);

        var description = admin.describeTopics(List.of(topic)).allTopicNames().get(30, TimeUnit.SECONDS).get(topic);
        assertThat(description.partitions()).hasSize(LedgerTopics.PARTITIONS);
        assertThat(description.partitions()).allSatisfy(p -> assertThat(p.replicas()).hasSize(LedgerTopics.REPLICATION_FACTOR));
    }

    @Test
    void verificationDetectsADriftedTopic() throws Exception {
        String topic = "it.drift." + System.nanoTime();
        admin.createTopics(List.of(new NewTopic(topic, 3, (short) 1))).all().get(30, TimeUnit.SECONDS);
        assertThatThrownBy(() -> TopicProvisioner.verify(admin, topic))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("3 partitions");

        String wrongConfig = "it.drift2." + System.nanoTime();
        admin.createTopics(List.of(new NewTopic(wrongConfig, LedgerTopics.PARTITIONS, (short) 1)
                .configs(Map.of("retention.ms", "1000")))).all().get(30, TimeUnit.SECONDS);
        assertThatThrownBy(() -> TopicProvisioner.verify(admin, wrongConfig))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("contract says");
    }

    @Test
    void producingToAnUnknownTopicFailsInsteadOfCreatingIt() throws Exception {
        var config = KafkaClientConfigs.producer(bootstrap, "it-unknown-topic");
        config.put("max.block.ms", 3000);
        try (var producer = new org.apache.kafka.clients.producer.KafkaProducer<byte[], byte[]>(config)) {
            assertThatThrownBy(() -> producer.send(new ProducerRecord<>("it.never-created", new byte[] {1}, new byte[] {1}))
                    .get(20, TimeUnit.SECONDS)).hasRootCauseInstanceOf(org.apache.kafka.common.errors.UnknownTopicOrPartitionException.class);
        }
        assertThat(admin.listTopics().names().get(30, TimeUnit.SECONDS)).doesNotContain("it.never-created");
    }

    @Test
    void theBrokerEnforcesTheTopicMessageSizeBound() throws Exception {
        String topic = KafkaHarness.newTopic(admin, "size");
        try (var producer = KafkaHarness.producer(bootstrap)) {
            byte[] tooBig = new byte[LedgerTopics.MAX_MESSAGE_BYTES + 1024];
            assertThatThrownBy(() -> producer.send(new ProducerRecord<>(topic, new byte[] {1}, tooBig)).get(30, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(RecordTooLargeException.class);
        }
    }
}
