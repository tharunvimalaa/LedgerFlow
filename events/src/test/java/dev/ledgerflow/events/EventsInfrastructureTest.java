package dev.ledgerflow.events;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/** Fails when infra/compose.yaml and the Java contract (topics, image) drift apart. No Docker needed. */
class EventsInfrastructureTest {

    private static String compose() throws IOException {
        return Files.readString(Path.of("..", "infra", "compose.yaml"));
    }

    private static String serviceBlock(String compose, String service) {
        Matcher m = Pattern.compile("(?m)^  " + service + ":\\n((?:(?:    .*|\\s*)\\n)*)").matcher(compose);
        assertThat(m.find()).as("service " + service).isTrue();
        return m.group(1);
    }

    @Test
    void composeKafkaImageEqualsTheTestcontainersImage() throws IOException {
        String image = System.getProperty("ledgerflow.kafka.image");
        assertThat(image).as("set by the build").isNotBlank();
        for (String service : new String[] {"kafka", "kafka-init"}) {
            assertThat(serviceBlock(compose(), service)).contains("image: " + image + "\n");
        }
    }

    @Test
    void kafkaServicesAreInTheDistributedProfileOnlyAndBoundToLoopback() throws IOException {
        String c = compose();
        for (String service : new String[] {"kafka", "kafka-init"}) {
            assertThat(serviceBlock(c, service)).contains("profiles: [\"distributed\"]");
        }
        assertThat(serviceBlock(c, "postgres")).doesNotContain("profiles:");
        String kafka = serviceBlock(c, "kafka");
        assertThat(kafka).contains("\"127.0.0.1:${LEDGERFLOW_KAFKA_PORT:-19092}:9094\"")
                .contains("EXTERNAL://127.0.0.1:${LEDGERFLOW_KAFKA_PORT:-19092}")
                .contains("KAFKA_PROCESS_ROLES: broker,controller")
                .contains("KAFKA_AUTO_CREATE_TOPICS_ENABLE: \"false\"")
                .contains("cpus:").contains("memory: 1g");
        assertThat(kafka).doesNotContainIgnoringCase("zookeeper");
        // every published port in the file is loopback-only
        Matcher ports = Pattern.compile("(?m)^\\s+- \"([^\"]+:\\d+:\\d+)\"").matcher(c);
        while (ports.find()) {
            assertThat(ports.group(1)).startsWith("127.0.0.1:");
        }
    }

    @Test
    void composeTopicCreationRepeatsTheJavaTopicSpecification() throws IOException {
        String init = serviceBlock(compose(), "kafka-init");
        assertThat(init).contains("--partitions " + LedgerTopics.PARTITIONS)
                .contains("--replication-factor " + LedgerTopics.REPLICATION_FACTOR)
                .contains("ledger.invoice.v1").contains("ledger.payment.v1");
        for (var e : LedgerTopics.config().entrySet()) {
            assertThat(init).contains("--config " + e.getKey() + "=" + e.getValue());
        }
        assertThat(EventType.INVOICE_CREATED.topic()).isEqualTo("ledger.invoice.v1");
        assertThat(EventType.PAYMENT_RECEIVED.topic()).isEqualTo("ledger.payment.v1");
    }

    /** Every fenced block tagged {@code valid-<type>} in docs/data-contracts.md must parse with the real codec. */
    @Test
    void documentedExamplesParseWithTheRealCodec() throws IOException {
        String doc = Files.readString(Path.of("..", "docs", "data-contracts.md"));
        Matcher m = Pattern.compile("(?s)```json valid-([a-z-]+)\\n(.*?)\\n```\\s*\\nKafka key: `([^`]+)`").matcher(doc);
        int found = 0;
        while (m.find()) {
            EventType type = m.group(1).startsWith("invoice") ? EventType.INVOICE_CREATED : EventType.PAYMENT_RECEIVED;
            LedgerEvent e = EventCodec.parse(type, m.group(3).getBytes(java.nio.charset.StandardCharsets.UTF_8),
                    m.group(2).getBytes(java.nio.charset.StandardCharsets.UTF_8));
            assertThat(e.type()).isEqualTo(type);
            assertThat(EventCodec.serialize(e)).as("documented bytes equal the codec's output")
                    .isEqualTo(m.group(2).getBytes(java.nio.charset.StandardCharsets.UTF_8));
            found++;
        }
        assertThat(found).isEqualTo(4);
    }
}
