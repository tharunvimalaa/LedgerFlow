package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.events.EventType;
import dev.ledgerflow.events.TopicProvisioner;
import dev.ledgerflow.persistence.BusinessPostingAudit;
import dev.ledgerflow.persistence.LedgerAudit;
import dev.ledgerflow.persistence.TenantRepository;
import java.io.IOException;
import java.math.BigInteger;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.JsonNode;

/**
 * Stage 2C.1 (ADR-0016) end to end: the real HTTP API in asynchronous processing, the outbox relay, the Kafka
 * reconciliation worker and the recovery sweeper as separate processes from the packaged worker jar, a disposable
 * PostgreSQL (this JVM's) and a disposable Kafka broker (started by this class, only once acceptance without it has
 * been shown). Workload: a LedgerSim dataset, checked against LedgerSim's independent oracle (`verify --check async`)
 * and against {@link FinancialValidation#validateFinalOrderIndependent}, whose per-invoice expectation is computed
 * from the raw deliveries.
 *
 * <p>Ingestion outcomes are exact (the replay compares every response); financial state is exact where it does not
 * depend on reconciliation order, and checked by exact sums and sound bounds where it does (see docs/testing.md).
 *
 * <p>Drained means, for this test's tenants: every outbox row PUBLISHED, exactly one processed-event marker per outbox
 * row for the worker's group (unless the notification was deliberately lost), no PENDING_EVALUATION payment, and no
 * AWAITING_INVOICE payment whose invoice exists. Final validation runs only then. One marker is not one delivery:
 * Kafka delivers at least once (the worker is killed with uncommitted offsets), and a redelivery adds nothing.
 */
@TestPropertySource(properties = {"ledgerflow.notifications.mode=outbox", "ledgerflow.processing.mode=asynchronous"})
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class AsynchronousPipelineIT extends ApiTestSupport {

    private static final String GROUP = "ledgerflow.reconciliation.v1";
    private static final Path LEDGERSIM = Path.of(System.getProperty("user.dir")).resolve("../ledgersim").normalize();
    private static final Duration DRAIN = Duration.ofMinutes(3);

    /** Started by the first test only after acceptance without any broker has been shown. */
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse(kafkaImage()))
            .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
            .withEnv("KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS", "8")
            .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
            .withEnv("KAFKA_HEAP_OPTS", "-Xms128m -Xmx384m")
            .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withMemory(768L * 1024 * 1024))
            .waitingFor(Wait.forLogMessage(".*Kafka Server started.*", 1))
            .withStartupTimeout(Duration.ofMinutes(3));

    @TempDir
    Path temp;

    private final List<ServiceProcess> processes = new ArrayList<>();

    private static String kafkaImage() {
        String image = System.getProperty("ledgerflow.kafka.image");
        if (image == null || image.isBlank()) {
            throw new IllegalStateException("ledgerflow.kafka.image is set by the build (pom.xml); run through Maven");
        }
        return image;
    }

    private static synchronized void kafkaUp() {
        if (!KAFKA.isRunning()) {
            KAFKA.start();
            try (Admin admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
                for (EventType type : EventType.values()) {
                    TopicProvisioner.ensure(admin, type.topic());
                }
            }
        }
    }

    @AfterEach
    void stopProcesses() {
        for (ServiceProcess p : processes) {
            p.close();
        }
    }

    // ---- processes ------------------------------------------------------------------------------

    private Map<String, String> database() {
        Map<String, String> env = new HashMap<>();
        env.put("LEDGERFLOW_DB_URL", POSTGRES.getJdbcUrl());
        env.put("LEDGERFLOW_DB_USER", "ledgerflow_runtime");
        env.put("LEDGERFLOW_DB_PASSWORD", RUNTIME_PASSWORD);
        return env;
    }

    private ServiceProcess relay(String name, String bootstrap) throws IOException {
        Map<String, String> env = database();
        env.putAll(Map.of("LEDGERFLOW_KAFKA_BOOTSTRAP", bootstrap, "LEDGERFLOW_RELAY_NAME", name,
                "LEDGERFLOW_OUTBOX_BATCH_SIZE", "5", "LEDGERFLOW_OUTBOX_LEASE_MS", "10000",
                "LEDGERFLOW_OUTBOX_MAX_BLOCK_MS", "2000", "LEDGERFLOW_OUTBOX_DELIVERY_TIMEOUT_MS", "4000",
                "LEDGERFLOW_OUTBOX_IDLE_MS", "100", "LEDGERFLOW_OUTBOX_BACKOFF_BASE_MS", "100",
                "LEDGERFLOW_OUTBOX_BACKOFF_MAX_MS", "1000"));
        return track(ServiceProcess.start(name, ServiceProcess.RELAY, env, temp));
    }

    private ServiceProcess worker(String name) throws IOException {
        Map<String, String> env = database();
        env.putAll(Map.of("LEDGERFLOW_KAFKA_BOOTSTRAP", KAFKA.getBootstrapServers(), "LEDGERFLOW_WORKER_NAME", name,
                "LEDGERFLOW_RECON_CONCURRENCY", "2", "LEDGERFLOW_RECON_POLL_MS", "200"));
        return track(ServiceProcess.start(name, ServiceProcess.WORKER, env, temp));
    }

    /** No Kafka setting at all: the sweeper needs only PostgreSQL. */
    private ServiceProcess sweeper(String name, int intervalMs) throws IOException {
        Map<String, String> env = database();
        env.putAll(Map.of("LEDGERFLOW_SWEEPER_NAME", name, "LEDGERFLOW_SWEEP_INTERVAL_MS", Integer.toString(intervalMs),
                "LEDGERFLOW_SWEEP_BACKLOG_DELAY_MS", "50", "LEDGERFLOW_SWEEP_BACKOFF_BASE_MS", "100",
                "LEDGERFLOW_SWEEP_BACKOFF_MAX_MS", "1000", "LEDGERFLOW_SWEEP_PAGE_SIZE", "5",
                "LEDGERFLOW_SWEEP_TENANT_BATCH", "10", "LEDGERFLOW_DB_STATEMENT_TIMEOUT_MS", "1000",
                "LEDGERFLOW_DB_LOCK_TIMEOUT_MS", "500"));
        return track(ServiceProcess.start(name, ServiceProcess.SWEEPER, env, temp));
    }

    /**
     * SIGTERM: the process stops through its shutdown hook (bounded close) and the JVM reports the signal, 143;
     * 0 if it had already returned from main. Anything else, or no orderly stop in its log, is a failure.
     */
    private static void stopCleanly(ServiceProcess p, int seconds) throws InterruptedException {
        int code = p.stop(Duration.ofSeconds(seconds));
        assertThat(code).as("%s exit code after SIGTERM%n%s", p.name(), p.tail()).isIn(0, 143);
        assertThat(p.output()).as("%s stopped in order%n%s", p.name(), p.tail()).contains(" stopped");
        assertThat(p.output()).as("%s did not stop cleanly", p.name()).doesNotContain("did not stop cleanly");
    }

    /** One line of evidence on standard output (the failsafe report keeps it), for the progress log. */
    private static void evidence(String format, Object... args) {
        System.out.println("[2C.1 evidence] " + String.format(format, args));
    }

    private ServiceProcess track(ServiceProcess p) {
        processes.add(p);
        return p;
    }

    private String logs() {
        return processes.stream().map(ServiceProcess::tail).collect(Collectors.joining("\n"));
    }

    private void await(String what, Duration max, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + max.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out after " + max + " waiting for " + what + "\n" + logs());
            }
            Thread.sleep(100);
        }
    }

    private void healthy(ServiceProcess... ps) {
        for (ServiceProcess p : ps) {
            assertThat(p.isAlive()).as("%s is running%n%s", p.name(), p.tail()).isTrue();
        }
    }

    private static int closedPort() throws IOException {
        try (ServerSocket s = new ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress())) {
            return s.getLocalPort();
        }
    }

    // ---- database probes, scoped to the given tenants ---------------------------------------------

    private static String in(List<TenantId> tenants) {
        return tenants.stream().map(t -> "'" + t.value().replace("'", "''") + "'").collect(Collectors.joining(",", "(", ")"));
    }

    private static long scalar(String sql) {
        return RUNTIME.sql(sql).query(Long.class).single();
    }

    private static long outboxRows(List<TenantId> ts) {
        return scalar("SELECT count(*) FROM outbox WHERE tenant_id IN " + in(ts));
    }

    private static long outboxPublished(List<TenantId> ts) {
        return scalar("SELECT count(*) FROM outbox WHERE status = 'PUBLISHED' AND tenant_id IN " + in(ts));
    }

    private static long markers(List<TenantId> ts) {
        return scalar("SELECT count(*) FROM consumer_processed_events WHERE consumer_group = '" + GROUP
                + "' AND tenant_id IN " + in(ts));
    }

    private static long pending(List<TenantId> ts) {
        return scalar("SELECT count(*) FROM payments WHERE reconciliation_state = 'PENDING_EVALUATION' AND tenant_id IN "
                + in(ts));
    }

    private static long awaitingWithInvoice(List<TenantId> ts) {
        return scalar("""
                SELECT count(*) FROM payments p WHERE p.reconciliation_state = 'AWAITING_INVOICE' AND p.tenant_id IN %s
                   AND EXISTS (SELECT 1 FROM invoices i WHERE i.tenant_id = p.tenant_id
                                AND i.source = p.invoice_source AND i.external_ref = p.invoice_ref)""".formatted(in(ts)));
    }

    private static long allocations(List<TenantId> ts) {
        return scalar("SELECT count(*) FROM allocations WHERE tenant_id IN " + in(ts));
    }

    private boolean financiallySettled(List<TenantId> ts) {
        return pending(ts) == 0 && awaitingWithInvoice(ts) == 0;
    }

    /** Drained: published, one processed-event marker per row (not one delivery), settled. */
    private void awaitDrained(List<TenantId> ts) throws InterruptedException {
        await("outbox published, every notification processed, payments settled", DRAIN, () -> {
            long rows = outboxRows(ts);
            return outboxPublished(ts) == rows && markers(ts) == rows && financiallySettled(ts);
        });
    }

    private static String state(TenantId t, String paymentId) {
        return RUNTIME.sql("SELECT reconciliation_state FROM payments WHERE tenant_id = :t AND id = :id::uuid")
                .param("t", t.value()).param("id", paymentId).query(String.class).single();
    }

    private static List<String> snapshot(List<TenantId> tenants) {
        return inSnapshot(jdbc -> new FinancialValidation(jdbc).snapshot(tenants));
    }

    private static void auditsClean(List<TenantId> ts) {
        for (TenantId t : ts) {
            assertThat(new BusinessPostingAudit(RUNTIME).run(t).nonZero()).as("business audit of %s", t).isEmpty();
        }
        assertThat(new LedgerAudit(RUNTIME).run().nonZero()).as("structural ledger audit").isEmpty();
    }

    private static List<String> outboxRowsAsJson(TenantId t) {
        return RUNTIME.sql("SELECT row_to_json(o)::text FROM outbox o WHERE tenant_id = :t ORDER BY event_id")
                .param("t", t.value()).query(String.class).list();
    }

    // ---- LedgerSim --------------------------------------------------------------------------------

    private BoundedProcess.Result ledgersim(Duration max, String... args) throws IOException, InterruptedException {
        List<String> c = new ArrayList<>(List.of("python3", "-m", "ledgersim"));
        c.addAll(List.of(args));
        assertThat(Files.isDirectory(LEDGERSIM)).as("ledgersim directory %s", LEDGERSIM).isTrue();
        BoundedProcess.Result r;
        try {
            r = BoundedProcess.run(LEDGERSIM, c, max, Files.createTempFile(temp, "ledgersim-", ".log"));
        } catch (IOException e) {
            throw new AssertionError("python3 is required and was not found; this test never skips", e);
        }
        assertThat(r.timedOut()).as("killed after %s: %s%n%s", max, c, r.output()).isFalse();
        return r;
    }

    // ---- 1. acceptance without Kafka, publisher and worker crashes, LedgerSim convergence --------

    @Test
    @Order(1)
    void acceptanceWithoutKafkaThenPublisherAndWorkerCrashesConvergeExactlyOnceToTheOracle() throws Exception {
        assertThat(KAFKA.isRunning()).as("no broker exists yet").isFalse();

        // A LedgerSim dataset: out-of-order invoices and payments, duplicates, replays and conflicts.
        Path dataset = temp.resolve("dataset");
        String prefix = "ap" + hex(3);
        BoundedProcess.Result gen = ledgersim(Duration.ofMinutes(5), "generate", "--events", "1500", "--seed", "20261219",
                "--tenants", "3", "--tenant-prefix", prefix, "--distribution", "uniform", "--out", dataset.toString());
        assertThat(gen.exitCode()).as(gen.output()).isZero();
        JsonNode manifest = JSON.readTree(Files.readString(dataset.resolve("manifest.json")));
        JsonNode truth = JSON.readTree(Files.readString(dataset.resolve("truth.json")));
        List<TenantId> tenants = new ArrayList<>();
        for (JsonNode t : manifest.get("tenants")) {
            tenants.add(TenantId.of(t.asString()));
            new TenantRepository(RUNTIME).ensureExists(TenantId.of(t.asString()));
        }
        long woken = 0;
        for (TenantId t : tenants) {
            woken += truth.get("tenants").get(t.value()).get("payments_matched_on_invoice_arrival").asLong();
        }
        assertThat(woken).as("the dataset has payments that arrive before their invoice").isPositive();

        // Without a broker the relay refuses to start; the API accepts regardless.
        ServiceProcess refused = relay("relay-no-kafka", "127.0.0.1:" + closedPort());
        assertThat(refused.awaitExit(Duration.ofMinutes(3))).as("relay without Kafka exits\n%s", refused.tail()).isTrue();
        assertThat(refused.exitCode()).as(refused.tail()).isEqualTo(1);

        Path report = temp.resolve("replay.json");
        BoundedProcess.Result replay = ledgersim(Duration.ofMinutes(10), "replay", dataset.toString(), "--base-url",
                "http://127.0.0.1:" + port, "--execute", "--target-is-disposable-database", "--processing",
                "asynchronous", "--report", report.toString());
        JsonNode r = JSON.readTree(Files.readString(report));
        assertThat(replay.exitCode()).as(replay.output()).isZero();
        assertThat(r.get("complete").asBoolean()).isTrue();
        assertThat(r.get("processing").asString()).isEqualTo("asynchronous");
        assertThat(r.get("sent").asInt()).isEqualTo(1500);
        assertThat(r.get("classes").get("mismatch").asInt()).as("ingestion exact, reconciliation DEFERRED").isZero();
        assertThat(r.get("classes").get("unexpected_failure").asInt()).isZero();
        assertThat(r.get("classes").get("expected_conflict").asInt()).as("conflicting deliveries").isPositive();
        assertThat(r.get("by_operation").toString()).contains("invoice", "payment");

        // Acceptance returned before reconciliation: nothing anywhere has reconciled, nothing has been published.
        long accepted = scalar("SELECT count(*) FROM payments WHERE tenant_id IN " + in(tenants));
        assertThat(accepted).isPositive();
        assertThat(pending(tenants)).as("every accepted payment is still unevaluated").isEqualTo(accepted);
        assertThat(allocations(tenants)).isZero();
        long rows = outboxRows(tenants);
        assertThat(rows).isPositive();
        assertThat(outboxPublished(tenants)).isZero();
        assertThat(KAFKA.isRunning()).isFalse();

        // Kafka arrives. The first relay is killed mid-run (leases left behind); a second one takes over.
        kafkaUp();
        ServiceProcess relay1 = relay("relay-1", KAFKA.getBootstrapServers());
        await("the first relay publishes something", Duration.ofMinutes(2), () -> outboxPublished(tenants) > 0);
        relay1.kill();
        long publishedAtKill = outboxPublished(tenants);
        ServiceProcess relay2 = relay("relay-2", KAFKA.getBootstrapServers());

        // The worker is killed mid-run too (no commit, no leave); its successor takes the partitions after the
        // session timeout and reprocesses whatever was uncommitted, without a second financial effect.
        ServiceProcess worker1 = worker("worker-1");
        await("the first worker processes something", Duration.ofMinutes(2), () -> markers(tenants) > 0);
        worker1.kill();
        long markersAtKill = markers(tenants);
        ServiceProcess worker2 = worker("worker-2");
        awaitDrained(tenants);
        healthy(relay2, worker2);
        assertThat(publishedAtKill).as("relay killed mid-run (%d of %d published)", publishedAtKill, rows)
                .isLessThanOrEqualTo(rows);
        assertThat(markersAtKill).as("worker killed mid-run (%d of %d processed)", markersAtKill, rows)
                .isLessThanOrEqualTo(rows);
        evidence("pipeline: payments=%d outbox_rows=%d published_when_relay_killed=%d markers_when_worker_killed=%d "
                + "allocations=%d", accepted, rows, publishedAtKill, markersAtKill, allocations(tenants));
        assertThat(outboxRows(tenants)).as("no notification was written twice").isEqualTo(rows);
        assertThat(scalar("SELECT count(*) FROM consumer_quarantine")).as("nothing quarantined").isZero();

        // Final validation: LedgerSim's oracle (async check) and the Java oracle, both audits.
        BoundedProcess.Result verify = ledgersim(Duration.ofMinutes(5), "verify", dataset.toString(), "--base-url",
                "http://127.0.0.1:" + port, "--check", "async");
        assertThat(verify.exitCode()).as(verify.output()).isZero();
        assertThat(JSON.readTree(verify.output()).get("differences").asInt()).isZero();
        Map<String, FinancialValidation.Expected> expected = FinancialValidation.fromDataset(dataset, truth, JSON);
        Map<String, Map<String, BigInteger>> perInvoice = FinancialValidation.expectedAllocatedByInvoice(dataset, JSON);
        for (TenantId t : tenants) {
            List<String> problems = inSnapshot(jdbc -> new FinancialValidation(jdbc).validateFinalOrderIndependent(t,
                    expected.get(t.value()), perInvoice.getOrDefault(t.value(), Map.of())));
            assertThat(problems).as("order-independent validation of %s", t).isEmpty();
        }
        auditsClean(tenants);

        // Replaying the whole dataset again changes nothing: replays and repeated conflicts have no effect, and no
        // new notification is written. (The first-pass expectations no longer apply, so the CLI reports mismatches.)
        List<String> before = snapshot(tenants);
        Path again = temp.resolve("again.json");
        ledgersim(Duration.ofMinutes(10), "replay", dataset.toString(), "--base-url", "http://127.0.0.1:" + port,
                "--execute", "--target-is-disposable-database", "--processing", "asynchronous",
                "--allow-nonempty-tenants", "--max-problems", "100000", "--report", again.toString());
        assertThat(JSON.readTree(Files.readString(again)).get("classes").get("unexpected_failure").asInt()).isZero();
        assertThat(outboxRows(tenants)).isEqualTo(rows);
        awaitDrained(tenants);
        assertThat(snapshot(tenants)).as("row counts, balances and counters after a second full replay").isEqualTo(before);
        auditsClean(tenants);

        stopCleanly(relay2, 30);
        stopCleanly(worker2, 60);
    }

    // ---- 2. lost notifications, sweeper/worker races, failed sweeps ------------------------------

    private String invoiceJson(String ref, long amount) {
        return invoice(ref, amount);
    }

    private String pay(TenantId t, String ref, String invoiceRef, long amount) {
        Response r = post("/v1/payment-events", t, payment("evt-" + ref, ref, invoiceRef, amount));
        assertThat(r.status()).as(r.body()).isEqualTo(202);
        assertThat(r.json().get("reconciliation").get("status").asString()).isEqualTo("DEFERRED");
        return r.json().get("ingestion").get("payment_id").asString();
    }

    private void issue(TenantId t, String ref, long amount) {
        Response r = post("/v1/invoices", t, invoiceJson(ref, amount));
        assertThat(r.status()).as(r.body()).isEqualTo(201);
        assertThat(r.json().get("wake_up").get("status").asString()).isEqualTo("DEFERRED");
    }

    private static long allocated(TenantId t, String invoiceRef) {
        return RUNTIME.sql("SELECT allocated_minor FROM invoices WHERE tenant_id = :t AND external_ref = :r")
                .param("t", t.value()).param("r", invoiceRef).query(Long.class).single();
    }

    /** Deletes every record of the contract topics: notifications that were acknowledged, then lost. */
    private static void loseEverythingInKafka() throws Exception {
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            Map<TopicPartition, OffsetSpec> latest = new LinkedHashMap<>();
            for (EventType type : EventType.values()) {
                admin.describeTopics(List.of(type.topic())).allTopicNames().get().get(type.topic()).partitions()
                        .forEach(p -> latest.put(new TopicPartition(type.topic(), p.partition()), OffsetSpec.latest()));
            }
            Map<TopicPartition, RecordsToDelete> delete = new LinkedHashMap<>();
            admin.listOffsets(latest).all().get().forEach((tp, info) ->
                    delete.put(tp, RecordsToDelete.beforeOffset(info.offset())));
            admin.deleteRecords(delete).all().get();
        }
    }

    @Test
    @Order(2)
    void lostNotificationsRacesAndFailedSweepsAreRecoveredByTheSweeperWithoutExtraEffects() throws Exception {
        kafkaUp();
        TenantId lost = tenant();
        TenantId canary = tenant();
        ServiceProcess relay = relay("relay-3", KAFKA.getBootstrapServers());

        // -- Notifications published, acknowledged, then lost in Kafka before any worker read them.
        issue(lost, "inv-L", 1_000);
        String l1 = pay(lost, "pay-L1", "inv-L", 400);
        String l2 = pay(lost, "pay-L2", "inv-L", 700);                 // 300 residual: an OVERPAYMENT review
        pay(lost, "pay-L3", "inv-none", 50);                          // legitimately AWAITING_INVOICE forever
        await("published", Duration.ofMinutes(1), () -> outboxPublished(List.of(lost)) == outboxRows(List.of(lost)));
        loseEverythingInKafka();
        List<String> outboxBefore = outboxRowsAsJson(lost);

        ServiceProcess worker = worker("worker-3");
        issue(canary, "inv-C", 10);
        pay(canary, "pay-C", "inv-C", 10);
        await("the worker is live past the lost range (the canary is processed)", Duration.ofMinutes(2),
                () -> markers(List.of(canary)) == outboxRows(List.of(canary)) && financiallySettled(List.of(canary)));
        assertThat(markers(List.of(lost))).as("the lost notifications never reached the worker").isZero();
        assertThat(pending(List.of(lost))).as("and their payments wait").isEqualTo(3);

        ServiceProcess sweeper = sweeper("sweeper-1", 200);
        await("the sweeper recovers the lost work", DRAIN, () -> financiallySettled(List.of(lost)));
        assertThat(state(lost, l1)).isIn("RECONCILED", "NEEDS_REVIEW");
        assertThat(state(lost, l2)).isIn("RECONCILED", "NEEDS_REVIEW");
        assertThat(allocated(lost, "inv-L")).as("min(1000, 400 + 700)").isEqualTo(1_000);
        assertThat(scalar("SELECT count(*) FROM payments WHERE tenant_id = '" + lost.value()
                + "' AND reconciliation_state = 'AWAITING_INVOICE'")).as("no invoice: legitimately resting").isEqualTo(1);
        assertThat(outboxRowsAsJson(lost)).as("published rows are never reset or rewritten").isEqualTo(outboxBefore);
        assertThat(markers(List.of(lost))).as("the sweeper writes no consumer markers").isZero();
        assertThat(sweeper.output()).contains("sweep pass=").doesNotContain(RUNTIME_PASSWORD).doesNotContainIgnoringCase("kafka");

        // -- The sweeper first, the worker second: the relay is stopped while work arrives, so the sweeper settles
        //    it; when the relay resumes, the worker sees notifications whose work is already done.
        stopCleanly(relay, 30);
        TenantId race = tenant();
        for (int i = 0; i < 8; i++) {
            pay(race, "pay-R" + i, "inv-R" + (i % 2), 300);           // before their invoices: out of order
        }
        issue(race, "inv-R0", 1_000);
        issue(race, "inv-R1", 500);
        await("the sweeper settles the race tenant", DRAIN, () -> financiallySettled(List.of(race)));
        long allocationsBefore = allocations(List.of(race));
        ServiceProcess relay2 = relay("relay-4", KAFKA.getBootstrapServers());
        await("the worker processes the late notifications", DRAIN,
                () -> markers(List.of(race)) == outboxRows(List.of(race)));
        assertThat(scalar("SELECT count(*) FROM consumer_processed_events WHERE tenant_id = '" + race.value()
                + "' AND outcome = 'UNCHANGED'")).as("the worker found the sweeper's work already done").isPositive();
        assertThat(allocations(List.of(race))).as("no second effect").isEqualTo(allocationsBefore);
        evidence("race: unchanged_markers=%d allocations=%d", scalar("SELECT count(*) FROM consumer_processed_events "
                + "WHERE tenant_id = '" + race.value() + "' AND outcome = 'UNCHANGED'"), allocationsBefore);
        assertThat(allocated(race, "inv-R0")).isEqualTo(1_000);
        assertThat(allocated(race, "inv-R1")).isEqualTo(500);

        // -- Both at once: worker and sweeper race on the same new work.
        TenantId both = tenant();
        for (int i = 0; i < 12; i++) {
            pay(both, "pay-B" + i, "inv-B" + (i % 3), 250);
        }
        for (int i = 0; i < 3; i++) {
            issue(both, "inv-B" + i, 900);
        }
        awaitDrained(List.of(both));
        for (int i = 0; i < 3; i++) {
            assertThat(allocated(both, "inv-B" + i)).as("min(900, 4 x 250)").isEqualTo(900);
        }
        assertThat(scalar("SELECT count(*) FROM (SELECT payment_id FROM allocations WHERE tenant_id = '" + both.value()
                + "' GROUP BY payment_id HAVING count(*) > 1) d")).isZero();

        // -- A payment that cannot be reconciled (its row is locked) fails its sweeps without starving the rest.
        stopCleanly(worker, 60);
        TenantId stuck = tenant();
        issue(stuck, "inv-S", 10_000);
        String blocked;
        try (Connection holder = DriverManager.getConnection(POSTGRES.getJdbcUrl(), "ledgerflow_runtime",
                RUNTIME_PASSWORD)) {
            holder.setAutoCommit(false);
            blocked = pay(stuck, "pay-S0", "inv-S", 100);
            try (PreparedStatement s = holder.prepareStatement("SELECT 1 FROM payments WHERE id = ?::uuid FOR UPDATE")) {
                s.setString(1, blocked);
                try (ResultSet rs = s.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                }
            }
            List<String> others = new ArrayList<>();
            for (int i = 1; i <= 9; i++) {
                others.add(pay(stuck, "pay-S" + i, "inv-S", 100));
            }
            await("the other payments are reconciled while one is locked", DRAIN,
                    () -> others.stream().allMatch(id -> state(stuck, id).equals("RECONCILED")));
            await("the locked payment's failure is reported", Duration.ofMinutes(1),
                    () -> sweeper.output().contains("payment=" + blocked));
            assertThat(state(stuck, blocked)).isEqualTo("PENDING_EVALUATION");
            holder.rollback();
        }
        await("the locked payment is recovered on a later cycle", DRAIN, () -> financiallySettled(List.of(stuck)));
        assertThat(allocated(stuck, "inv-S")).isEqualTo(1_000);
        assertThat(sweeper.output()).contains("sweep failure pass=", "sql_state=57014");
        evidence("starvation: reported_failures_of_locked_payment=%d",
                sweeper.output().lines().filter(l -> l.contains("payment=" + blocked)).count());
        healthy(sweeper, relay2);

        auditsClean(List.of(lost, canary, race, both, stuck));
        stopCleanly(sweeper, 30);
        stopCleanly(relay2, 30);
    }
}
