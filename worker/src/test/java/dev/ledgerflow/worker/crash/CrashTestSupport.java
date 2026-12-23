package dev.ledgerflow.worker.crash;

import static org.assertj.core.api.Assertions.assertThat;

import com.github.dockerjava.api.model.ExposedPort;
import com.github.dockerjava.api.model.PortBinding;
import com.github.dockerjava.api.model.Ports;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.events.EventCodec;
import dev.ledgerflow.events.EventType;
import dev.ledgerflow.events.LedgerTopics;
import dev.ledgerflow.events.TopicProvisioner;
import dev.ledgerflow.persistence.BusinessPostingAudit;
import dev.ledgerflow.persistence.InvoiceIssuanceService;
import dev.ledgerflow.persistence.LedgerAudit;
import dev.ledgerflow.persistence.NotificationMode;
import dev.ledgerflow.persistence.PaymentIntake;
import dev.ledgerflow.persistence.ProcessingMode;
import dev.ledgerflow.worker.outbox.WorkerTestSupport;
import dev.ledgerflow.worker.reconciliation.OffsetStamps;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.kafka.KafkaContainer;

/**
 * The disposable infrastructure and probes of the Stage 2F crash experiments (ADR-0021).
 *
 * <p>PostgreSQL: the worker tests' disposable container, one fresh, migrated database per experiment. Kafka: a broker
 * of this class's own (configured like infra/compose.yaml), with its host port fixed on 127.0.0.1 so that it can be
 * restarted with its storage kept and stay reachable at the same advertised address. Every experiment uses a new
 * consumer group whose offsets start at the current end of every partition, stamped with the topic incarnation as a
 * worker would commit them, so records of earlier experiments are never read.
 *
 * <p>Every child process is tracked and killed after each test; the broker is removed after the class.
 */
abstract class CrashTestSupport extends WorkerTestSupport {

    static final Duration DRAIN = Duration.ofMinutes(3);
    /**
     * The broker is per test class (started before the class, removed after it), so that several experiment classes in
     * one test JVM never share, or stop, each other's broker (Stage 2G added a second class).
     */
    static int BROKER_PORT;
    static KafkaContainer BROKER;
    static Admin BROKER_ADMIN;

    @BeforeAll
    static void startBroker() {
        int port = freeLoopbackPort();
        BROKER_PORT = port;
        BROKER = kafkaContainer().withCreateContainerCmdModifier(cmd -> {
            long memory = cmd.getHostConfig().getMemory();
            cmd.getHostConfig().withMemory(memory).withPortBindings(
                    new PortBinding(Ports.Binding.bindIpAndPort("127.0.0.1", port), new ExposedPort(9092)));
        });
        BROKER.start();
        BROKER_ADMIN = Admin.create(Map.of("bootstrap.servers", BROKER.getBootstrapServers(),
                "client.id", "crash-it-admin", "request.timeout.ms", "10000", "default.api.timeout.ms", "30000"));
        for (EventType type : EventType.values()) {
            TopicProvisioner.ensure(BROKER_ADMIN, type.topic());
        }
    }

    @TempDir
    Path dir;

    private final List<ChildProcess> children = new ArrayList<>();

    private static int freeLoopbackPort() {
        try (ServerSocket s = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
            return s.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    @AfterEach
    void killEveryChild() {
        for (ChildProcess p : children) {
            p.close();
        }
        for (ChildProcess p : children) {
            assertThat(p.isAlive()).as("child %s (pid %d) cleaned up", p.name(), p.pid()).isFalse();
        }
    }

    @AfterAll
    static void removeBroker() {
        BROKER_ADMIN.close(Duration.ofSeconds(10));
        String id = BROKER.getContainerId();
        BROKER.stop();
        assertThat(BROKER.getDockerClient().listContainersCmd().withShowAll(true).withIdFilter(List.of(id)).exec())
                .as("the experiments' broker container is removed").isEmpty();
    }

    static void evidence(String format, Object... args) {
        System.out.println("[2F evidence] " + String.format(format, args));
    }

    // ---- processes ------------------------------------------------------------------------------------------------

    ChildProcess start(String name, String main, List<String> args, Map<String, String> env) throws IOException {
        ChildProcess p = ChildProcess.start(name, main, args, env, dir);
        children.add(p);
        return p;
    }

    static Map<String, String> database(String url) {
        Map<String, String> env = new HashMap<>();
        env.put("LEDGERFLOW_DB_URL", url);
        env.put("LEDGERFLOW_DB_USER", "ledgerflow_runtime");
        env.put("LEDGERFLOW_DB_PASSWORD", RUNTIME_PASSWORD);
        return env;
    }

    /** A lease short enough to expire within the test (8 s), longer than a send by its margin (ADR-0014). */
    static Map<String, String> relayEnv(String url, String name, int batch) {
        Map<String, String> env = database(url);
        env.putAll(Map.of("LEDGERFLOW_KAFKA_BOOTSTRAP", BROKER.getBootstrapServers(), "LEDGERFLOW_RELAY_NAME", name,
                "LEDGERFLOW_OUTBOX_BATCH_SIZE", Integer.toString(batch), "LEDGERFLOW_OUTBOX_LEASE_MS", "8000",
                "LEDGERFLOW_OUTBOX_MAX_BLOCK_MS", "2000", "LEDGERFLOW_OUTBOX_DELIVERY_TIMEOUT_MS", "4000",
                "LEDGERFLOW_OUTBOX_IDLE_MS", "100", "LEDGERFLOW_OUTBOX_BACKOFF_BASE_MS", "100",
                "LEDGERFLOW_OUTBOX_BACKOFF_MAX_MS", "1000"));
        return env;
    }

    /** One consumer (it owns every partition), short backoffs; the session timeout is the production one (30 s). */
    static Map<String, String> workerEnv(String url, String name, String group) {
        Map<String, String> env = database(url);
        env.putAll(Map.of("LEDGERFLOW_KAFKA_BOOTSTRAP", BROKER.getBootstrapServers(), "LEDGERFLOW_WORKER_NAME", name,
                "LEDGERFLOW_RECON_GROUP", group, "LEDGERFLOW_RECON_CONCURRENCY", "1", "LEDGERFLOW_RECON_POLL_MS", "200",
                "LEDGERFLOW_RECON_BACKOFF_BASE_MS", "100", "LEDGERFLOW_RECON_BACKOFF_MAX_MS", "1000"));
        return env;
    }

    static Map<String, String> recoveryEnv(String url, String name, String group) {
        Map<String, String> env = database(url);
        env.putAll(Map.of("LEDGERFLOW_RECOVERY_NAME", name, "LEDGERFLOW_RECOVERY_GROUP", group,
                "LEDGERFLOW_RECOVERY_INTERVAL_MS", "200", "LEDGERFLOW_RECOVERY_BACKLOG_DELAY_MS", "50",
                "LEDGERFLOW_RECOVERY_LEASE_MS", "6000", "LEDGERFLOW_RECOVERY_SHUTDOWN_MS", "3000",
                "LEDGERFLOW_RECOVERY_RETRY_BASE_MS", "100", "LEDGERFLOW_RECOVERY_RETRY_MAX_MS", "1000",
                "LEDGERFLOW_RECOVERY_BACKOFF_BASE_MS", "100", "LEDGERFLOW_RECOVERY_BACKOFF_MAX_MS", "1000"));
        return env;
    }

    /** SIGTERM: an orderly stop (exit 0 or 143) with its " stopped" line and no failed close. Returns the output. */
    static String stopCleanly(ChildProcess p) throws InterruptedException {
        int code = p.stop(Duration.ofSeconds(60));
        String out = p.output();
        assertThat(code).as("%s exit status after SIGTERM%n%s", p.name(), p.tail()).isIn(0, 143);
        assertThat(out).as("%s stopped in order%n%s", p.name(), p.tail()).contains(" stopped");
        assertThat(out).as("%s stopped cleanly", p.name()).doesNotContain("did not stop cleanly");
        return out;
    }

    /** A counter from the worker's final {@code stopped: Snapshot[...]} line. */
    static long stat(String output, String name) {
        Matcher m = Pattern.compile("stopped: Snapshot\\[.*?\\b" + name + "=(\\d+)").matcher(output);
        long last = -1;
        while (m.find()) {
            last = Long.parseLong(m.group(1));
        }
        assertThat(last).as("counter %s in the worker's final stats", name).isNotNegative();
        return last;
    }

    String logs() {
        StringBuilder s = new StringBuilder();
        children.forEach(p -> s.append(p.tail()).append('\n'));
        return s.toString();
    }

    /** Waits for a condition with a hard deadline (polled every 100 ms); fails with every child's last lines. */
    long await(String what, Duration max, BooleanSupplier condition) throws InterruptedException {
        long start = System.nanoTime();
        long deadline = start + max.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out after " + max + " waiting for " + what + "\n" + logs());
            }
            Thread.sleep(100);
        }
        return (System.nanoTime() - start) / 1_000_000;
    }

    /** Waits for the child to reach its crash barrier; fails at once if it ended instead. */
    Map<String, String> awaitBarrier(ChildProcess p, Path barrier, Duration max) throws Exception {
        await(p.name() + " to reach its crash barrier", max, () -> {
            assertThat(p.isAlive()).as("%s ended before its barrier%n%s", p.name(), p.tail()).isTrue();
            return Files.exists(barrier);
        });
        Map<String, String> ev = CrashBarrier.parse(Files.readString(barrier, StandardCharsets.UTF_8));
        assertThat(p.output()).contains("CRASH BARRIER reached");
        assertThat(p.isAlive()).as("parked at the barrier, still alive").isTrue();
        return ev;
    }

    // ---- database --------------------------------------------------------------------------------------------------

    static InvoiceIssuanceService issuing(Database db) {
        return new InvoiceIssuanceService(db.txm, db.jdbc, Clock.systemUTC(), NotificationMode.OUTBOX,
                ProcessingMode.ASYNCHRONOUS);
    }

    static PaymentIntake paying(Database db) {
        return new PaymentIntake(db.txm, db.jdbc, Clock.systemUTC(), NotificationMode.OUTBOX, ProcessingMode.ASYNCHRONOUS);
    }

    /** The database owner, for test-only triggers. */
    static JdbcClient owner(Database db) {
        return JdbcClient.create(new DriverManagerDataSource(jdbcUrl(db.name), POSTGRES.getUsername(),
                POSTGRES.getPassword()));
    }

    static long count(Database db, String sql) {
        return db.jdbc.sql(sql).query(Long.class).single();
    }

    static long outboxRows(Database db) {
        return count(db, "SELECT count(*) FROM outbox");
    }

    static long published(Database db) {
        return count(db, "SELECT count(*) FROM outbox WHERE status = 'PUBLISHED'");
    }

    static long markers(Database db, String group) {
        return db.jdbc.sql("SELECT count(*) FROM consumer_processed_events WHERE consumer_group = :g").param("g", group)
                .query(Long.class).single();
    }

    static long pending(Database db) {
        return count(db, "SELECT count(*) FROM payments WHERE reconciliation_state = 'PENDING_EVALUATION'");
    }

    static long awaitingWithInvoice(Database db) {
        return count(db, """
                SELECT count(*) FROM payments p WHERE p.reconciliation_state = 'AWAITING_INVOICE'
                   AND EXISTS (SELECT 1 FROM invoices i WHERE i.tenant_id = p.tenant_id
                                AND i.source = p.invoice_source AND i.external_ref = p.invoice_ref)""");
    }

    /** Published, one processed-event marker per outbox row in the group (not one delivery), payments settled. */
    static boolean drained(Database db, String group) {
        long rows = outboxRows(db);
        return rows > 0 && published(db) == rows && markers(db, group) == rows && pending(db) == 0
                && awaitingWithInvoice(db) == 0;
    }

    /** Nothing parked, quarantined or recorded as failed: the experiment's faults were not misclassified. */
    static void nothingParkedOrQuarantined(Database db) {
        assertThat(count(db, "SELECT count(*) FROM consumer_quarantine")).as("quarantined").isZero();
        assertThat(count(db, "SELECT count(*) FROM consumer_parked_notifications")).as("parked").isZero();
    }

    static void auditsClean(Database db, TenantId t) {
        assertThat(new BusinessPostingAudit(db.jdbc).run(t).nonZero()).as("business posting audit").isEmpty();
        assertThat(new LedgerAudit(db.jdbc).run().nonZero()).as("structural ledger audit").isEmpty();
    }

    static void validateFinal(Database db, TenantId t, CrashWorkload w) {
        assertThat(new LedgerValidation(db.jdbc).validateFinal(t, w)).as("order-independent final validation").isEmpty();
        auditsClean(db, t);
    }

    /** {@code (topic, partition, offset)} of every processed-event marker of the group. */
    static Set<String> markerCoordinates(Database db, String group) {
        return new HashSet<>(db.jdbc.sql("""
                SELECT topic || ':' || kafka_partition || ':' || kafka_offset FROM consumer_processed_events
                 WHERE consumer_group = :g""").param("g", group).query(String.class).list());
    }

    static Set<String> markerEventIds(Database db, String group) {
        return new HashSet<>(db.jdbc.sql("SELECT event_id::text FROM consumer_processed_events WHERE consumer_group = :g")
                .param("g", group).query(String.class).list());
    }

    // ---- Kafka -----------------------------------------------------------------------------------------------------

    static List<TopicPartition> partitions() {
        List<TopicPartition> out = new ArrayList<>();
        for (EventType type : EventType.values()) {
            for (int p = 0; p < LedgerTopics.PARTITIONS; p++) {
                out.add(new TopicPartition(type.topic(), p));
            }
        }
        return out;
    }

    static Map<String, UUID> topicIds() throws Exception {
        Map<String, UUID> out = new LinkedHashMap<>();
        List<String> topics = List.of(EventType.values()).stream().map(EventType::topic).toList();
        BROKER_ADMIN.describeTopics(topics).allTopicNames().get(30, TimeUnit.SECONDS)
                .forEach((name, d) -> out.put(name, OffsetStamps.toUuid(d.topicId())));
        return out;
    }

    static Map<TopicPartition, Long> endOffsets() throws Exception {
        Map<TopicPartition, OffsetSpec> spec = new HashMap<>();
        partitions().forEach(tp -> spec.put(tp, OffsetSpec.latest()));
        Map<TopicPartition, Long> out = new HashMap<>();
        BROKER_ADMIN.listOffsets(spec).all().get(30, TimeUnit.SECONDS).forEach((tp, i) -> out.put(tp, i.offset()));
        return out;
    }

    /** The group's committed offsets as the broker stores them (absent: never committed). */
    static Map<TopicPartition, OffsetAndMetadata> committed(String group) throws Exception {
        Map<TopicPartition, OffsetAndMetadata> out = new HashMap<>();
        BROKER_ADMIN.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(30, TimeUnit.SECONDS)
                .forEach((tp, om) -> {
                    if (om != null) {
                        out.put(tp, om);
                    }
                });
        return out;
    }

    /** Positions a new group at the current end of every partition, stamped like a worker's commit; returns it. */
    static Map<TopicPartition, Long> positionAtEnd(String group) throws Exception {
        Map<String, UUID> ids = topicIds();
        Map<TopicPartition, Long> end = endOffsets();
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        end.forEach((tp, o) -> offsets.put(tp, new OffsetAndMetadata(o, OffsetStamps.metadata(ids.get(tp.topic())))));
        BROKER_ADMIN.alterConsumerGroupOffsets(group, offsets).all().get(30, TimeUnit.SECONDS);
        return end;
    }

    /** One record of the experiment's tenant: where it is and which notification it carries. */
    record Rec(String topic, int partition, long offset, String eventId, byte[] value) {
        String coordinates() {
            return topic + ":" + partition + ":" + offset;
        }
    }

    /** Every record of {@code tenant} from {@code from} to the current end offsets, read directly from the broker. */
    static List<Rec> records(TenantId tenant, Map<TopicPartition, Long> from) throws Exception {
        Map<String, Object> config = Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BROKER.getBootstrapServers(),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        Map<TopicPartition, Long> end = endOffsets();
        String prefix = tenant.value() + "/";
        List<Rec> out = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> c = new KafkaConsumer<>(config)) {
            List<TopicPartition> tps = partitions();
            c.assign(tps);
            tps.forEach(tp -> c.seek(tp, from.get(tp)));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            while (tps.stream().anyMatch(tp -> c.position(tp) < end.get(tp))) {
                assertThat(System.nanoTime() - deadline).as("reading to the end offsets").isNegative();
                for (ConsumerRecord<byte[], byte[]> r : c.poll(Duration.ofMillis(200))) {
                    if (r.key() != null && r.offset() < end.get(new TopicPartition(r.topic(), r.partition()))
                            && new String(r.key(), StandardCharsets.UTF_8).startsWith(prefix)) {
                        EventType type = List.of(EventType.values()).stream().filter(t -> t.topic().equals(r.topic()))
                                .findFirst().orElseThrow();
                        String id = EventCodec.parse(type, r.key(), r.value()).eventId().toString();
                        out.add(new Rec(r.topic(), r.partition(), r.offset(), id, r.value()));
                    }
                }
            }
        }
        return out;
    }

    /** How many copies of each notification the broker holds (at-least-once delivery shows as copies > 1). */
    static Map<String, Long> copies(List<Rec> records) {
        Map<String, Long> out = new HashMap<>();
        records.forEach(r -> out.merge(r.eventId(), 1L, Long::sum));
        return out;
    }

    /**
     * Offsets after the experiment, with every worker stopped: each partition's committed offset carries the stamp of
     * the topic's (unchanged) incarnation, never decreased below where the group started, reaches the end of the log,
     * and every record of the tenant below it has a processed-event marker in the group, so no acknowledged offset
     * covers work that did not commit. Returns the number of partitions whose offset moved.
     */
    static int offsetsSound(Database db, TenantId tenant, String group, Map<TopicPartition, Long> start)
            throws Exception {
        Map<String, UUID> ids = topicIds();
        Map<TopicPartition, OffsetAndMetadata> committed = committed(group);
        Map<TopicPartition, Long> end = endOffsets();
        int moved = 0;
        for (TopicPartition tp : partitions()) {
            OffsetAndMetadata om = committed.get(tp);
            assertThat(om).as("committed offset of %s", tp).isNotNull();
            assertThat(om.metadata()).as("stamp of %s", tp).isEqualTo(OffsetStamps.metadata(ids.get(tp.topic())));
            assertThat(om.offset()).as("%s never below the group's start", tp).isGreaterThanOrEqualTo(start.get(tp));
            assertThat(om.offset()).as("%s acknowledged to the end of the log", tp).isEqualTo(end.get(tp));
            if (om.offset() > start.get(tp)) {
                moved++;
            }
        }
        Set<String> marked = markerEventIds(db, group);
        for (Rec r : records(tenant, start)) {
            assertThat(marked).as("record %s below the committed offset has a marker", r.coordinates())
                    .contains(r.eventId());
        }
        return moved;
    }
}
