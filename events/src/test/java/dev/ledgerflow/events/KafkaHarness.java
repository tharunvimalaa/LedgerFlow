package dev.ledgerflow.events;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Disposable Kafka for the integration tests. Nothing here touches PostgreSQL or any financial service: these
 * tests exercise the transport and the contract only (Stage 2A).
 */
final class KafkaHarness {

    private static KafkaContainer shared;

    private KafkaHarness() {
    }

    static DockerImageName image() {
        String image = System.getProperty("ledgerflow.kafka.image");
        if (image == null || image.isBlank()) {
            throw new IllegalStateException("ledgerflow.kafka.image is set by the build (pom.xml); run through Maven");
        }
        return DockerImageName.parse(image);
    }

    /** A broker configured like infra/compose.yaml: topics are never auto-created; bounded memory. */
    static KafkaContainer newBroker() {
        return new KafkaContainer(image())
                .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
                .withEnv("KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS", "8")
                .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
                .withEnv("KAFKA_HEAP_OPTS", "-Xms128m -Xmx384m")
                .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withMemory(768L * 1024 * 1024))
                .waitingFor(Wait.forLogMessage(".*Kafka Server started.*", 1))
                .withStartupTimeout(Duration.ofMinutes(3));
    }

    /** One broker for every IT that does not restart it. Removed by Testcontainers' reaper when the JVM exits. */
    static synchronized KafkaContainer shared() {
        if (shared == null) {
            shared = newBroker();
            shared.start();
        }
        return shared;
    }

    static Admin admin(String bootstrap) {
        return Admin.create(Map.of("bootstrap.servers", bootstrap, "client.id", "it-admin"));
    }

    static KafkaProducer<byte[], byte[]> producer(String bootstrap) {
        return new KafkaProducer<>(KafkaClientConfigs.producer(bootstrap, "it-producer-" + UUID.randomUUID()));
    }

    static KafkaConsumer<byte[], byte[]> consumer(String bootstrap, String group) {
        return new KafkaConsumer<>(KafkaClientConfigs.consumer(bootstrap, group, "it-consumer-" + UUID.randomUUID()));
    }

    /** A unique topic with the production specification, so tests never see each other's messages. */
    static String newTopic(Admin admin, String label) {
        String name = "it." + label + "." + UUID.randomUUID().toString().substring(0, 8);
        TopicProvisioner.ensure(admin, name);
        return name;
    }

    static RecordMetadata send(KafkaProducer<byte[], byte[]> producer, String topic, LedgerEvent e) throws Exception {
        return producer.send(new ProducerRecord<>(topic, EventCodec.keyBytes(e), EventCodec.serialize(e)))
                .get(30, TimeUnit.SECONDS);
    }

    /** Polls until {@code want} records arrived or the deadline passes. Does not commit. */
    static List<ConsumerRecord<byte[], byte[]>> drain(KafkaConsumer<byte[], byte[]> c, int want, Duration max) {
        List<ConsumerRecord<byte[], byte[]>> out = new ArrayList<>();
        long deadline = System.nanoTime() + max.toNanos();
        while (out.size() < want && System.nanoTime() < deadline) {
            c.poll(Duration.ofMillis(500)).forEach(out::add);
        }
        return out;
    }

    /** Polls for a fixed time and returns whatever arrived (used to prove that nothing is redelivered). */
    static List<ConsumerRecord<byte[], byte[]>> drainFor(KafkaConsumer<byte[], byte[]> c, Duration window) {
        List<ConsumerRecord<byte[], byte[]>> out = new ArrayList<>();
        long deadline = System.nanoTime() + window.toNanos();
        while (System.nanoTime() < deadline) {
            c.poll(Duration.ofMillis(500)).forEach(out::add);
        }
        return out;
    }
}
