package dev.ledgerflow.worker.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceSubmission;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.events.EventType;
import dev.ledgerflow.events.TopicProvisioner;
import dev.ledgerflow.persistence.InvoiceIssuanceService;
import dev.ledgerflow.persistence.NotificationMode;
import dev.ledgerflow.persistence.OutboxRepository;
import dev.ledgerflow.persistence.PaymentIntake;
import dev.ledgerflow.persistence.TenantRepository;
import dev.ledgerflow.testsupport.DisposableDatabases;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import javax.sql.DataSource;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.flywaydb.core.Flyway;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/**
 * Disposable PostgreSQL and Kafka for the relay tests, one of each per test JVM (removed by Ryuk). PostgreSQL is
 * bootstrapped and migrated exactly as production is (ADR-0008); every test gets its own database, because a
 * claim sees every tenant's rows, and talks to it as the restricted runtime role. Kafka is configured like
 * infra/compose.yaml (no auto-creation) and carries the production topics.
 */
public abstract class WorkerTestSupport {

    public static final String MIGRATOR_PASSWORD = "worker-it-migrator-" + hex(6);
    public static final String RUNTIME_PASSWORD = "worker-it-runtime-" + hex(6);
    public static final Instant T0 = Instant.parse("2026-01-01T10:00:00.123456Z");

    public static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(DockerImageName.parse(
            System.getProperty("ledgerflow.postgres.image", "postgres:18.7-trixie")).asCompatibleSubstituteFor("postgres"))
            .withCopyFileToContainer(MountableFile.forClasspathResource("db/bootstrap/bootstrap.sql"),
                    "/ledgerflow/bootstrap.sql");

    public static final KafkaContainer KAFKA = kafkaContainer();

    /**
     * A disposable broker configured like infra/compose.yaml (no auto-creation). {@link #KAFKA} is the shared one; a
     * test that deletes and recreates topics starts its own, so it cannot disturb the others.
     */
    public static KafkaContainer kafkaContainer() {
        return new KafkaContainer(DockerImageName.parse(kafkaImage()))
                .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
                .withEnv("KAFKA_OFFSETS_TOPIC_NUM_PARTITIONS", "8")
                .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
                .withEnv("KAFKA_HEAP_OPTS", "-Xms128m -Xmx384m")
                .withCreateContainerCmdModifier(cmd -> cmd.getHostConfig().withMemory(768L * 1024 * 1024))
                .waitingFor(Wait.forLogMessage(".*Kafka Server started.*", 1))
                .withStartupTimeout(Duration.ofMinutes(3));
    }

    public static final JdbcClient ADMIN;
    private static final AtomicInteger SEQ = new AtomicInteger();

    static {
        POSTGRES.start();
        DisposableDatabases.register(POSTGRES, 5432);
        KAFKA.start();
        ADMIN = JdbcClient.create(new DriverManagerDataSource(DisposableDatabases.requireDisposable("worker test",
                POSTGRES.getJdbcUrl()), POSTGRES.getUsername(),
                POSTGRES.getPassword()));
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            for (EventType type : EventType.values()) {
                TopicProvisioner.ensure(admin, type.topic());
            }
        }
    }

    private static String kafkaImage() {
        String image = System.getProperty("ledgerflow.kafka.image");
        if (image == null || image.isBlank()) {
            throw new IllegalStateException("ledgerflow.kafka.image is set by the build (pom.xml); run through Maven");
        }
        return image;
    }

    public static String jdbcUrl(String database) {
        return DisposableDatabases.requireDisposable("worker test",
                "jdbc:postgresql://" + POSTGRES.getHost() + ":" + POSTGRES.getMappedPort(5432) + "/" + database);
    }

    /** A fresh, bootstrapped, fully migrated database; the services and repository act as the runtime role. */
    public static final class Database implements AutoCloseable {
        public final String name;
        public final DataSource runtime;
        public final JdbcClient jdbc;
        public final DataSourceTransactionManager txm;
        public final OutboxRepository outbox;
        public final InvoiceIssuanceService issuing;
        public final PaymentIntake paying;

        public Database() {
            this(null);
        }

        /** @param target the Flyway version to stop at, or null for every migration */
        public Database(String target) {
            name = "relay_" + ProcessHandle.current().pid() + "_" + SEQ.incrementAndGet();
            ADMIN.sql("CREATE DATABASE " + name).update();
            try {
                ExecResult result = POSTGRES.execInContainer("psql", "-X", "-q", "-v", "ON_ERROR_STOP=1",
                        "-v", "migrator_password=" + MIGRATOR_PASSWORD, "-v", "runtime_password=" + RUNTIME_PASSWORD,
                        "-U", POSTGRES.getUsername(), "-d", name, "-f", "/ledgerflow/bootstrap.sql");
                if (result.getExitCode() != 0) {
                    throw new IllegalStateException("bootstrap failed: " + result.getStderr());
                }
                var flyway = Flyway.configure().dataSource(new DriverManagerDataSource(jdbcUrl(name),
                        "ledgerflow_migrator", MIGRATOR_PASSWORD));
                (target == null ? flyway : flyway.target(target)).load().migrate();
            } catch (Exception e) {
                close();
                throw new IllegalStateException(e);
            }
            runtime = new DriverManagerDataSource(jdbcUrl(name), "ledgerflow_runtime", RUNTIME_PASSWORD);
            jdbc = JdbcClient.create(runtime);
            txm = new DataSourceTransactionManager(runtime);
            outbox = new OutboxRepository(jdbc);
            issuing = new InvoiceIssuanceService(txm, jdbc, Clock.systemUTC(), NotificationMode.OUTBOX);
            paying = new PaymentIntake(txm, jdbc, Clock.systemUTC(), NotificationMode.OUTBOX);
        }

        public TenantId tenant() {
            TenantId t = TenantId.of("t-" + hex(6));
            new TenantRepository(jdbc).ensureExists(t);
            return t;
        }

        /** {@code invoices} invoices and one payment for each, with notifications; returns the event ids. */
        List<UUID> notifications(TenantId t, int invoices) {
            for (int i = 0; i < invoices; i++) {
                issuing.issue(new InvoiceSubmission(t, "billing", "inv-" + i, usd(1000), T0, null));
                paying.receive(PaymentSubmission.v1(t, "ledgersim", "evt-" + i, "pay-" + i,
                        InvoiceReference.qualified("billing", "inv-" + i), usd(1000), T0));
            }
            return outbox.findByTenant(t).stream().map(OutboxRepository.Entry::eventId).toList();
        }

        OutboxRepository.Entry row(UUID id) {
            return outbox.find(id).orElseThrow();
        }

        /** Waits, bounded, for the database clock to pass {@code instant}. A condition, not a fixed sleep. */
        void awaitDatabaseTimePast(Instant instant) {
            awaitCondition("database time past " + instant, Duration.ofSeconds(30), () -> jdbc.sql("SELECT now() > :t")
                    .param("t", OffsetDateTime.ofInstant(instant, ZoneOffset.UTC)).query(Boolean.class).single());
        }

        @Override
        public void close() {
            ADMIN.sql("DROP DATABASE IF EXISTS " + name + " WITH (FORCE)").update();
        }
    }

    public static Money usd(long minor) {
        return Money.ofMinor(minor, CurrencyCode.USD);
    }

    public static void awaitCondition(String what, Duration max, BooleanSupplier condition) {
        long deadline = System.nanoTime() + max.toNanos();
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime() - deadline).as("timed out waiting for " + what).isNegative();
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
    }

    /** Short, test-sized bounds (the production defaults are in {@link PublisherSettings#defaults()}). */
    static PublisherSettings settings(int batch, Duration lease, Duration maxBlock, Duration delivery) {
        return new PublisherSettings(batch, lease, maxBlock, delivery, Duration.ofMillis(20), Duration.ofMillis(100),
                Duration.ofSeconds(1), Duration.ofSeconds(5));
    }

    static PublisherSettings healthy(int batch) {
        return settings(batch, Duration.ofSeconds(60), Duration.ofSeconds(10), Duration.ofSeconds(20));
    }

    /** A producer with this publisher's settings whose topic metadata is already loaded. */
    static KafkaProducer<byte[], byte[]> producer(PublisherSettings settings, String bootstrap) {
        KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(settings.producerConfig(bootstrap,
                "it-relay-" + UUID.randomUUID()));
        if (bootstrap.equals(KAFKA.getBootstrapServers())) {
            for (EventType type : EventType.values()) {
                producer.partitionsFor(type.topic());
            }
        }
        return producer;
    }

    static OutboxPublisher publisher(String name, Database db, PublisherSettings settings) {
        return new OutboxPublisher(name, db.outbox, producer(settings, KAFKA.getBootstrapServers()), settings);
    }

    static OutboxPublisher publisher(String name, Database db, PublisherSettings settings, PublisherFaults faults) {
        return new OutboxPublisher(name, db.outbox, producer(settings, KAFKA.getBootstrapServers()), settings, faults);
    }

    /**
     * Every record of {@code type}'s topic up to the current end offsets whose key belongs to {@code tenant}.
     * Deterministic: it reads to the end offsets, it does not wait for a quiet period.
     */
    public static List<ConsumerRecord<byte[], byte[]>> published(EventType type, TenantId tenant) {
        Map<String, Object> config = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_uncommitted");
        String prefix = tenant.value() + "/";
        List<ConsumerRecord<byte[], byte[]>> out = new ArrayList<>();
        try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(config)) {
            List<TopicPartition> partitions = consumer.partitionsFor(type.topic()).stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (partitions.stream().anyMatch(p -> consumer.position(p) < end.get(p))) {
                assertThat(System.nanoTime() - deadline).as("reading to the end offsets").isNegative();
                for (ConsumerRecord<byte[], byte[]> r : consumer.poll(Duration.ofMillis(200))) {
                    // Other ITs share this broker and write records without a key (offset and topic-recreation tests);
                    // such a record belongs to no tenant, so it is not ours. Which test ran first must not matter.
                    if (r.offset() < end.get(new TopicPartition(r.topic(), r.partition()))
                            && r.key() != null
                            && new String(r.key(), java.nio.charset.StandardCharsets.UTF_8).startsWith(prefix)) {
                        out.add(r);
                    }
                }
            }
        }
        return out;
    }

    public static String hex(int bytes) {
        byte[] b = new byte[bytes];
        ThreadLocalRandom.current().nextBytes(b);
        return HexFormat.of().formatHex(b);
    }
}
