package dev.ledgerflow.events;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/**
 * Fails when the portable deployment (deploy/, Stage 3A, ADR-0024) drifts from the Java contract and the build's
 * pinned images, or publishes anything but loopback ports. No Docker needed; the stack itself is tested by
 * deploy/test/stacktest.py.
 */
class PortableDeploymentFilesTest {

    private static String read(String... path) throws IOException {
        return Files.readString(Path.of("..", path));
    }

    private static String serviceBlock(String compose, String service) {
        Matcher m = Pattern.compile("(?m)^  " + service + ":\\n((?:(?:    .*|\\s*)\\n)*)").matcher(compose);
        assertThat(m.find()).as("service " + service).isTrue();
        return m.group(1);
    }

    private static List<String> publishedPorts(String compose) {
        List<String> ports = new ArrayList<>();
        Matcher m = Pattern.compile("(?m)^\\s+- \"([^\"]*:\\d+)\"\\s*$").matcher(compose);
        while (m.find()) {
            ports.add(m.group(1));
        }
        return ports;
    }

    @Test
    void imagesEqualTheBuildsPinnedImages() throws IOException {
        String kafka = System.getProperty("ledgerflow.kafka.image");
        String postgres = System.getProperty("ledgerflow.postgres.image");
        assertThat(kafka).as("set by the build").isNotBlank();
        assertThat(postgres).as("set by the build").isNotBlank();
        assertThat(serviceBlock(read("deploy", "compose.distributed.yaml"), "kafka")).contains("image: " + kafka + "\n");
        assertThat(read("deploy", "postgres", "Dockerfile")).contains("ARG POSTGRES_IMAGE=" + postgres + "\n");
    }

    /**
     * Topics are provisioned by the Java provisioner (TopicProvisioningMain: create if absent, then verify against
     * LedgerTopics either way), not by a shell copy of the specification that could drift or skip verification.
     */
    @Test
    void topicsAreProvisionedAndVerifiedByTheJavaProvisioner() throws IOException {
        String init = serviceBlock(read("deploy", "compose.distributed.yaml"), "kafka-init");
        assertThat(init).contains("image: ledgerflow-app:0.1.0-local").contains("command: [\"provision-topics\"]")
                .contains("LEDGERFLOW_KAFKA_BOOTSTRAP: kafka:9092").doesNotContain("kafka-topics.sh");
        assertThat(read("deploy", "app", "ledgerflow-entrypoint.sh"))
                .contains("provision-topics)\n    worker dev.ledgerflow.worker.ops.TopicProvisioningMain ;;");
    }

    @Test
    void onlyTheNamespaceHolderPublishesAPortAndOnlyOnLoopback() throws IOException {
        String base = read("deploy", "compose.yaml");
        assertThat(publishedPorts(base)).containsExactly("127.0.0.1:${LEDGERFLOW_HTTP_PORT:-18080}:8080");
        assertThat(serviceBlock(base, "netns")).contains("ports:").contains("entrypoint: [\"sleep\", \"infinity\"]");
        for (String service : new String[] {"postgres", "migrate", "gateway", "api"}) {
            assertThat(serviceBlock(base, service)).doesNotContain("ports:");
        }
        for (String service : new String[] {"gateway", "api"}) {
            assertThat(serviceBlock(base, service)).contains("network_mode: \"service:netns\"")
                    .contains("netns: { condition: service_started, restart: true }");
        }
        assertThat(serviceBlock(base, "api"))
                .contains("SERVER_ADDRESS: 127.0.0.1").contains("SPRING_FLYWAY_ENABLED: \"false\"")
                .doesNotContain("LEDGERFLOW_MIGRATION_PASSWORD");
        // The data tier has no route out of Docker.
        assertThat(base).containsPattern("(?m)^  backend:\\n    internal: true$");

        String distributed = read("deploy", "compose.distributed.yaml");
        assertThat(publishedPorts(distributed)).isEmpty();
        assertThat(distributed).doesNotContain("ports:").doesNotContain("EXTERNAL");

        // The opt-in debug overlay: loopback only.
        assertThat(publishedPorts(read("deploy", "compose.debug-ports.yaml")))
                .containsExactly("127.0.0.1:${LEDGERFLOW_DEMO_DB_PORT:-15433}:5432");
    }

    /** Compose passes a host variable into a container only when listed: every Java service must list it. */
    @Test
    void everyJavaServiceReceivesTheJavaOptions() throws IOException {
        String javaAnchor = "x-java: &java\n  LEDGERFLOW_JAVA_OPTS: "
                + "${LEDGERFLOW_JAVA_OPTS:--XX:MaxRAMPercentage=60 -XX:+ExitOnOutOfMemoryError}\n";
        String base = read("deploy", "compose.yaml");
        String distributed = read("deploy", "compose.distributed.yaml");
        assertThat(base).contains(javaAnchor);
        assertThat(distributed).contains(javaAnchor);
        assertThat(serviceBlock(base, "migrate")).contains("<<: *java");
        assertThat(serviceBlock(base, "api")).contains("<<: [*runtime-db, *java]");
        assertThat(serviceBlock(distributed, "kafka-init")).contains("<<: *java");
        for (String service : new String[] {"outbox-relay", "reconciliation-worker", "recovery-sweeper", "recovery-worker"}) {
            assertThat(serviceBlock(distributed, service)).as(service).contains("<<: [*runtime-db, *java]");
        }
    }

    @Test
    void theGatewayRefusesForeignHostsAndCrossOriginRequests() throws IOException {
        String nginx = read("deploy", "gateway", "nginx.conf");
        assertThat(nginx).contains("\"~^(127\\.0\\.0\\.1|localhost|\\[::1\\])(:[0-9]{1,5})?$\" 1;")
                .contains("if ($ledgerflow_host_ok = 0)").contains("if ($ledgerflow_origin_ok = 0)")
                .contains("if ($ledgerflow_site_ok = 0)").contains("server 127.0.0.1:8081;")
                .doesNotContain("/actuator/prometheus {");
    }

    @Test
    void dependentsWaitForMigrationAndTopicsToCompleteSuccessfully() throws IOException {
        String base = read("deploy", "compose.yaml");
        assertThat(serviceBlock(base, "api")).contains("migrate: { condition: service_completed_successfully }");
        assertThat(serviceBlock(base, "migrate")).contains("postgres: { condition: service_healthy }");
        String distributed = read("deploy", "compose.distributed.yaml");
        assertThat(distributed).contains("""
                x-needs-schema-and-topics: &needs-schema-and-topics
                  migrate: { condition: service_completed_successfully }
                  kafka-init: { condition: service_completed_successfully }""");
        for (String service : new String[] {"outbox-relay", "reconciliation-worker"}) {
            assertThat(serviceBlock(distributed, service)).contains("depends_on: *needs-schema-and-topics");
        }
        for (String service : new String[] {"recovery-sweeper", "recovery-worker"}) {
            assertThat(serviceBlock(distributed, service)).contains("migrate: { condition: service_completed_successfully }");
        }
    }

    @Test
    void volumesAreProjectScopedSoTestProjectsNeverShareTheDemoData() throws IOException {
        // A fixed `name:` on a volume would make `-p <test project>` reuse the demo's data.
        for (String file : new String[] {"compose.yaml", "compose.distributed.yaml"}) {
            String c = read("deploy", file);
            Matcher volumes = Pattern.compile("(?ms)^volumes:\\n(.*)\\z").matcher(c);
            assertThat(volumes.find()).as(file).isTrue();
            assertThat(volumes.group(1)).as(file).doesNotContain("name:");
            String code = c.replaceAll("(?m)^\\s*#.*$", "");          // comments may name what is NOT used
            assertThat(code).as(file).doesNotContain("container_name:").doesNotContain("ledgerflow-pgdata")
                    .doesNotContain("ledgerflow-kafkadata");
        }
    }
}
