package dev.ledgerflow.events;

import static dev.ledgerflow.events.EventCodecTest.AT;
import static dev.ledgerflow.events.EventCodecTest.HASH;
import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Messages, topic configuration and group offsets survive a broker stop/start. The container's filesystem is kept
 * across the restart and the host port is fixed, so the advertised address stays valid. This proves persistence of
 * a single broker's log, not availability: while it is down, nothing can be published or consumed.
 */
class BrokerRestartIT {

    private static int freeLoopbackPort() throws Exception {
        try (ServerSocket s = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            return s.getLocalPort();
        }
    }

    @Test
    void messagesTopicConfigurationAndCommittedOffsetsSurviveABrokerRestart() throws Exception {
        int port = freeLoopbackPort();
        try (KafkaContainer broker = KafkaHarness.newBroker().withCreateContainerCmdModifier(cmd -> {
            long memory = cmd.getHostConfig().getMemory();
            cmd.getHostConfig().withMemory(memory).withPortBindings(
                    new PortBinding(Ports.Binding.bindIpAndPort("127.0.0.1", port), new ExposedPort(9092)));
        })) {
            broker.start();
            String bootstrap = broker.getBootstrapServers();
            String group = "g-" + UUID.randomUUID();
            String topic;
            List<InvoiceCreated> events = new ArrayList<>();
            try (Admin admin = KafkaHarness.admin(bootstrap)) {
                topic = KafkaHarness.newTopic(admin, "restart");
            }
            var producer = KafkaHarness.producer(bootstrap);       // kept open across the restart on purpose
            for (int i = 0; i < 20; i++) {
                InvoiceCreated e = InvoiceCreated.of(TenantId.of("demo-tenant"),
                        UUID.fromString(String.format("0198a000-0000-7000-8000-%012d", i)), HASH, new SourceRef("ledgersim", "inv-same-key"), AT);
                events.add(e);
                KafkaHarness.send(producer, topic, e);
            }
            TopicPartition tp;
            try (var c = KafkaHarness.consumer(bootstrap, group)) {
                c.subscribe(List.of(topic));
                List<ConsumerRecord<byte[], byte[]>> got = KafkaHarness.drain(c, 20, Duration.ofSeconds(30));
                assertThat(got).hasSize(20);
                tp = new TopicPartition(topic, got.get(0).partition());
                c.commitSync(Map.of(tp, new OffsetAndMetadata(got.get(11).offset() + 1)));   // acknowledge 12 of 20
            }

            // ---- restart: stop, then start the same container ----
            var docker = broker.getDockerClient();
            String startedBefore = docker.inspectContainerCmd(broker.getContainerId()).exec().getState().getStartedAt();
            docker.stopContainerCmd(broker.getContainerId()).withTimeout(30).exec();
            assertThat(docker.inspectContainerCmd(broker.getContainerId()).exec().getState().getRunning()).isFalse();
            docker.startContainerCmd(broker.getContainerId()).exec();
            waitUntilReady(bootstrap);
            assertThat(docker.inspectContainerCmd(broker.getContainerId()).exec().getState().getStartedAt())
                    .as("the broker process really restarted").isNotEqualTo(startedBefore);

            try (Admin admin = KafkaHarness.admin(bootstrap)) {
                TopicProvisioner.verify(admin, topic);          // partitions and configuration persisted
            }
            // The same group resumes after the 12 acknowledged messages (offsets are stored in the broker).
            try (var c = KafkaHarness.consumer(bootstrap, group)) {
                c.subscribe(List.of(topic));
                var rest = KafkaHarness.drain(c, 8, Duration.ofSeconds(60));
                assertThat(rest.stream().map(r -> EventCodec.parse(EventType.INVOICE_CREATED, r.key(), r.value()).eventId()).toList())
                        .containsExactlyElementsOf(events.subList(12, 20).stream().map(InvoiceCreated::eventId).toList());
            }
            // A new group reads all 20 from the retained log.
            try (var c = KafkaHarness.consumer(bootstrap, "fresh-" + UUID.randomUUID())) {
                c.subscribe(List.of(topic));
                assertThat(KafkaHarness.drain(c, 20, Duration.ofSeconds(60))).hasSize(20);
            }
            // The producer that was open across the restart can publish again, and the contract still validates.
            InvoiceCreated after = InvoiceCreated.of(TenantId.of("demo-tenant"), UUID.fromString("0198a000-0000-7000-8000-0000000000aa"),
                    HASH, new SourceRef("ledgersim", "inv-same-key"), AT);
            KafkaHarness.send(producer, topic, after);
            producer.close();
            try (var c = KafkaHarness.consumer(bootstrap, "fresh2-" + UUID.randomUUID())) {
                c.subscribe(List.of(topic));
                var all = KafkaHarness.drain(c, 21, Duration.ofSeconds(60));
                assertThat(all).hasSize(21);
                assertThat(EventCodec.parse(EventType.INVOICE_CREATED, all.get(20).key(), all.get(20).value())).isEqualTo(after);
            }
        }
    }

    private static void waitUntilReady(String bootstrap) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        Exception last = null;
        while (System.nanoTime() < deadline) {
            try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap, "request.timeout.ms", "5000", "default.api.timeout.ms", "5000"))) {
                if (admin.describeCluster().nodes().get(5, TimeUnit.SECONDS).size() == 1) {
                    return;
                }
            } catch (Exception e) {
                last = e;
                Thread.sleep(500);
            }
        }
        throw new AssertionError("broker did not come back within 90 s", last);
    }
}
