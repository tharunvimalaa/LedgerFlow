package dev.ledgerflow.worker.ops;

import dev.ledgerflow.events.EventType;
import dev.ledgerflow.events.LedgerTopics;
import dev.ledgerflow.events.TopicProvisioner;
import dev.ledgerflow.worker.outbox.LogSafety;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.bridge.SLF4JBridgeHandler;

/**
 * One-shot topic provisioning for the containerised deployment (Stage 3A, ADR-0024): for every contract topic,
 * {@link TopicProvisioner#ensure} creates it if absent and then verifies, whether it was just created or already
 * existed, that the partition count, the replica count of every partition and every {@link LedgerTopics#config()}
 * value equal the contract. Any difference exits 1, and compose then starts none of the services that need the
 * topics. It never alters, deletes or recreates an existing topic: a wrong topic needs an operator decision (a new
 * topic incarnation, ADR-0017).
 * <pre>
 * LEDGERFLOW_KAFKA_BOOTSTRAP=kafka:9092 java -cp ledgerflow-worker.jar \
 *      -Dloader.main=dev.ledgerflow.worker.ops.TopicProvisioningMain org.springframework.boot.loader.launch.PropertiesLauncher
 * </pre>
 */
public final class TopicProvisioningMain {

    private static final Logger LOG = LoggerFactory.getLogger(TopicProvisioningMain.class);

    private TopicProvisioningMain() {
    }

    /** {@code LEDGERFLOW_KAFKA_BOOTSTRAP} is required: no default broker. */
    static String bootstrap(Map<String, String> env) {
        String bootstrap = env.get("LEDGERFLOW_KAFKA_BOOTSTRAP");
        if (bootstrap == null || bootstrap.isBlank()) {
            throw new IllegalArgumentException("LEDGERFLOW_KAFKA_BOOTSTRAP is required (no default broker)");
        }
        return bootstrap.strip();
    }

    /** The contract topics, in a stable order. */
    static Set<String> topics() {
        Set<String> topics = new LinkedHashSet<>();
        for (EventType type : EventType.values()) {
            topics.add(type.topic());
        }
        return topics;
    }

    /** Ensures and verifies every contract topic; throws on the first difference. */
    public static void provision(Admin admin) {
        for (String topic : topics()) {
            TopicProvisioner.ensure(admin, topic);
            LOG.info("topic {} verified: {} partitions, replication factor {}, {}", topic, LedgerTopics.PARTITIONS,
                    LedgerTopics.REPLICATION_FACTOR, LedgerTopics.config());
        }
    }

    public static void main(String[] args) {
        SLF4JBridgeHandler.removeHandlersForRootLogger();
        SLF4JBridgeHandler.install();
        try (Admin admin = Admin.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap(System.getenv()),
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 15000,
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 30000))) {
            provision(admin);
            LOG.info("topics provisioned and verified: {}", topics());
        } catch (RuntimeException e) {
            LOG.error("topic provisioning refused: {}", LogSafety.describe(e));
            System.exit(1);
        }
    }
}
