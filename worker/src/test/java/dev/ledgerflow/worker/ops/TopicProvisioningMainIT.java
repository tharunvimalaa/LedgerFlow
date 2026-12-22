package dev.ledgerflow.worker.ops;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.events.LedgerTopics;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.ConfigResource;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

/**
 * The deployment's topic provisioning (Stage 3A review) against disposable brokers, one per case, configured like
 * compose (no auto-creation): it creates and verifies the contract topics, is idempotent, and REFUSES an existing
 * topic whose partition count or settings differ, leaving that topic exactly as it was.
 */
class TopicProvisioningMainIT {

    private static KafkaContainer broker() {
        String image = System.getProperty("ledgerflow.kafka.image");
        assertThat(image).as("set by the build (pom.xml)").isNotBlank();
        KafkaContainer kafka = new KafkaContainer(DockerImageName.parse(image))
                .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
                .withEnv("KAFKA_HEAP_OPTS", "-Xms128m -Xmx384m")
                .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withMemory(768L * 1024 * 1024))
                .waitingFor(Wait.forLogMessage(".*Kafka Server started.*", 1))
                .withStartupTimeout(Duration.ofMinutes(3));
        kafka.start();
        return kafka;
    }

    private static Admin admin(KafkaContainer kafka) {
        return Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
    }

    @Test
    void itCreatesAndVerifiesTheContractTopicsAndIsIdempotent() throws Exception {
        try (KafkaContainer kafka = broker(); Admin admin = admin(kafka)) {
            TopicProvisioningMain.provision(admin);
            TopicProvisioningMain.provision(admin);          // second run: both exist, both verified, nothing changed
            assertThat(admin.listTopics().names().get(30, TimeUnit.SECONDS))
                    .containsAll(Set.of("ledger.invoice.v1", "ledger.payment.v1"));
            for (String t : List.of("ledger.invoice.v1", "ledger.payment.v1")) {
                assertThat(partitions(admin, t)).isEqualTo(LedgerTopics.PARTITIONS);
            }
        }
    }

    @Test
    void anExistingTopicWithTheWrongPartitionCountIsRefusedAndLeftUnchanged() throws Exception {
        try (KafkaContainer kafka = broker(); Admin admin = admin(kafka)) {
            admin.createTopics(List.of(new NewTopic("ledger.invoice.v1", 4, (short) 1)
                    .configs(LedgerTopics.config()))).all().get(30, TimeUnit.SECONDS);

            assertThatThrownBy(() -> TopicProvisioningMain.provision(admin))
                    .hasMessageContaining("ledger.invoice.v1 has 4 partitions, contract says " + LedgerTopics.PARTITIONS);
            assertThat(partitions(admin, "ledger.invoice.v1")).isEqualTo(4);   // never altered
        }
    }

    @Test
    void anExistingTopicWithAWrongSettingIsRefusedAndLeftUnchanged() throws Exception {
        try (KafkaContainer kafka = broker(); Admin admin = admin(kafka)) {
            Map<String, String> wrong = new HashMap<>(LedgerTopics.config());
            wrong.put("retention.ms", "1000");
            admin.createTopics(List.of(new NewTopic("ledger.payment.v1", LedgerTopics.PARTITIONS, (short) 1)
                    .configs(wrong))).all().get(30, TimeUnit.SECONDS);

            assertThatThrownBy(() -> TopicProvisioningMain.provision(admin))
                    .hasMessageContaining("ledger.payment.v1 retention.ms=1000, contract says "
                            + LedgerTopics.config().get("retention.ms"));
            var resource = new ConfigResource(ConfigResource.Type.TOPIC, "ledger.payment.v1");
            assertThat(admin.describeConfigs(List.of(resource)).all().get(30, TimeUnit.SECONDS).get(resource)
                    .get("retention.ms").value()).isEqualTo("1000");             // never altered
        }
    }

    @Test
    void itRequiresAnExplicitBootstrap() {
        assertThatThrownBy(() -> TopicProvisioningMain.bootstrap(Map.of()))
                .hasMessageContaining("LEDGERFLOW_KAFKA_BOOTSTRAP is required");
        assertThat(TopicProvisioningMain.bootstrap(Map.of("LEDGERFLOW_KAFKA_BOOTSTRAP", " kafka:9092 ")))
                .isEqualTo("kafka:9092");
    }

    private static int partitions(Admin admin, String topic) throws Exception {
        return admin.describeTopics(List.of(topic)).allTopicNames().get(30, TimeUnit.SECONDS).get(topic)
                .partitions().size();
    }
}
