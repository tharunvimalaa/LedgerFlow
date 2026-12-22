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
            assertThat(serviceBlock(distributed, service)).as(service).contains("<<: [*runtime-db, *java, *ops]");
        }
        assertThat(serviceBlock(distributed, "kafka-lag-monitor")).contains("<<: [*java, *ops]");
    }

    /**
     * Stage 3D.0 (ADR-0027): every worker exposes its operations endpoint on the internal network only, and its container
     * healthcheck is LIVENESS (never readiness): a dependency outage must not mark a worker unhealthy.
     */
    @Test
    void workersExposeOperationsOnlyOnTheInternalNetworkAndCheckLivenessNotReadiness() throws IOException {
        String distributed = read("deploy", "compose.distributed.yaml");
        assertThat(distributed).contains("x-ops: &ops\n  LEDGERFLOW_OPS_PORT: \"9400\"\n  LEDGERFLOW_OPS_BIND: 0.0.0.0\n")
                .contains("test: [\"CMD\", \"/usr/local/bin/ledgerflow\", \"health\", \"http://127.0.0.1:9400/health/live\"]")
                .doesNotContain("9400/health/ready");
        for (String service : new String[] {"outbox-relay", "reconciliation-worker", "recovery-sweeper", "recovery-worker",
                "kafka-lag-monitor"}) {
            String block = serviceBlock(distributed, service);
            assertThat(block).as(service).contains("healthcheck: *ops-health").contains("networks: [backend]")
                    .doesNotContain("ports:").doesNotContain("network_mode");
        }
    }

    @Test
    void theGatewayRefusesForeignHostsAndCrossOriginRequests() throws IOException {
        String nginx = read("deploy", "gateway", "nginx.conf");
        assertThat(nginx).contains("\"~^(127\\.0\\.0\\.1|localhost|\\[::1\\])(:[0-9]{1,5})?$\" 1;")
                .contains("if ($ledgerflow_host_ok = 0)").contains("if ($ledgerflow_origin_ok = 0)")
                .contains("if ($ledgerflow_site_ok = 0)").contains("server 127.0.0.1:8081;");
        // Stage 3D.0: the PUBLIC listener (everything before the internal one) still never forwards the metrics path.
        int internal = nginx.indexOf("listen 9091;");
        assertThat(internal).isPositive();
        String publicServer = nginx.substring(0, internal);
        assertThat(publicServer).contains("listen 8080;").doesNotContain("/actuator/prometheus {")
                .doesNotContain("location = /actuator/prometheus");
        // The internal listener allows private ranges only and forwards exactly one read-only path.
        String internalServer = nginx.substring(internal);
        assertThat(internalServer).contains("allow 127.0.0.0/8;").contains("allow 10.0.0.0/8;")
                .contains("allow 172.16.0.0/12;").contains("allow 192.168.0.0/16;").contains("deny all;")
                .contains("location = /actuator/prometheus {").contains("limit_except GET { deny all; }")
                .doesNotContain("/v1/").doesNotContain("proxy_pass http://ledgerflow_api;\n        }\n\n        location /v1");
        assertThat(internalServer.split("proxy_pass", -1).length - 1).as("exactly one proxied path").isEqualTo(1);
    }

    @Test
    void theInternalScrapeListenerIsNeverPublishedToTheHost() throws IOException {
        String base = read("deploy", "compose.yaml");
        assertThat(base).doesNotContain("9091").contains("\"127.0.0.1:${LEDGERFLOW_HTTP_PORT:-18080}:8080\"");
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

    @Test
    void monitoringIsAnOptionalOverlayThatPublishesOnlyGrafanaOnLoopbackAndPinsItsImages() throws IOException {
        // Stage 3D.1 (ADR-0028): the base files know nothing of monitoring; the overlay adds exactly two services.
        for (String file : new String[] {"compose.yaml", "compose.distributed.yaml"}) {
            String code = read("deploy", file).replaceAll("(?m)^\\s*#.*$", "").replace("/actuator/prometheus", "");
            assertThat(code).as(file).doesNotContainIgnoringCase("grafana").doesNotContainIgnoringCase("prometheus");
        }
        String overlay = read("deploy", "compose.monitoring.yaml").replaceAll("(?m)^\\s*#.*$", "");
        assertThat(overlay).contains("image: prom/prometheus:v").contains("image: grafana/grafana:");
        assertThat(overlay).doesNotContain(":latest");
        assertThat(publishedPorts(overlay)).containsExactly("127.0.0.1:${LEDGERFLOW_GRAFANA_PORT:-13000}:3000");
        assertThat(serviceBlock(overlay, "prometheus")).doesNotContain("ports:").contains("networks: [backend]");
        assertThat(overlay).doesNotContain("container_name:").doesNotContain("admin-api").doesNotContain("web.enable-lifecycle");
        Matcher volumes = Pattern.compile("(?ms)^volumes:\\n(.*)\\z").matcher(overlay);
        assertThat(volumes.find()).isTrue();
        assertThat(volumes.group(1)).doesNotContain("name:");
        // Dashboards, data source and rules are read-only mounts.
        assertThat(overlay).contains("/etc/grafana/provisioning:ro").contains("/var/lib/grafana/dashboards:ro")
                .contains("/etc/prometheus/rules:ro");
        assertThat(overlay).contains("GF_AUTH_ANONYMOUS_ENABLED: \"false\"");
    }

    @Test
    void theDemoSeederIsAnOptInProfileThatSharesTheGatewayNamespaceAndPublishesNothing() throws IOException {
        // Stage 3E (ADR-0029): the base and distributed files know nothing of the demo; the default start stays empty.
        for (String file : new String[] {"compose.yaml", "compose.distributed.yaml", "compose.monitoring.yaml",
                "compose.monitoring-distributed.yaml"}) {
            String code = read("deploy", file).replaceAll("(?m)^\\s*#.*$", "");
            assertThat(code).as(file).doesNotContain("demo-seed").doesNotContain("deploy/demo");
        }
        String overlay = read("deploy", "compose.demo.yaml").replaceAll("(?m)^\\s*#.*$", "");
        String seed = serviceBlock(overlay, "demo-seed");
        // `up` must never start it (a half-finished seed must not hide behind `up --wait`).
        assertThat(seed).contains("profiles: [\"demo\"]").contains("restart: \"no\"");
        // Reaches only this project's own gateway: same namespace, no ports, no network of its own.
        assertThat(seed).contains("network_mode: \"service:netns\"").doesNotContain("ports:").doesNotContain("networks:");
        assertThat(publishedPorts(overlay)).isEmpty();
        // Pinned by digest, unprivileged, read-only, no Docker socket, no database volume, only read-only mounts.
        assertThat(seed).containsPattern("image: python:\\d+\\.\\d+\\.\\d+-slim@sha256:[0-9a-f]{64}");
        assertThat(seed).contains("user: \"65534:65534\"").contains("read_only: true").contains("cap_drop: [ALL]")
                .contains("no-new-privileges:true");
        assertThat(overlay).doesNotContain("docker.sock").doesNotContain("privileged").doesNotContain(":latest");
        Matcher mounts = Pattern.compile("(?m)^\\s+- (\\S+:\\S+)\\s*$").matcher(seed);
        int found = 0;
        while (mounts.find()) {
            assertThat(mounts.group(1)).as("mount").endsWith(":ro");
            found++;
        }
        assertThat(found).isEqualTo(2);
        // The refusal rule is in the seeder itself, and the committed dataset is not under an ignored directory.
        assertThat(read("deploy", "demo", "demo.py")).contains("OWNED_PROJECT").contains("ledgerflow-(demo|st-")
                .contains("Refused");
        assertThat(Files.exists(Path.of("..", "deploy", "demo", "dataset", "manifest.json"))).isTrue();
    }
}
