package dev.ledgerflow.worker.reconciliation;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import dev.ledgerflow.events.EventType;
import dev.ledgerflow.events.TopicProvisioner;
import dev.ledgerflow.persistence.NotificationProcessor;
import dev.ledgerflow.worker.outbox.DatabaseSettings;
import dev.ledgerflow.worker.ops.OpsGrace;
import dev.ledgerflow.worker.ops.OpsHealth;
import dev.ledgerflow.worker.ops.OpsRuntime;
import dev.ledgerflow.worker.outbox.LogSafety;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

/**
 * A running Kafka reconciliation worker (Stage 2C.0, ADR-0015; scheduler: 2D.1, ADR-0018): {@code concurrency}
 * consumers in the reconciliation group, each a poll thread plus {@code processingThreads} database threads, one
 * connection pool of {@code concurrency × processingThreads} (as the runtime role), and the existing financial services, reached
 * only through {@link NotificationProcessor}. Scale by running more workers with the same group: Kafka gives each
 * partition one owner at a time. The worker never migrates the database and never creates topics; it refuses to
 * start if V7, V8, V9 or a topic is missing.
 *
 * <p>Every database call is bounded ({@link DatabaseSettings}); {@link #close()} stops every thread, aborts the
 * pool's connections if a thread is still blocked in the database after its bounded wait, and throws rather than
 * report a clean shutdown while a thread still runs.
 *
 * <p><b>Health.</b> A consumer thread that ends without being asked to (an unexpected exception or an
 * {@link Error}) makes the worker unhealthy: {@link #failure()} names it and {@link #awaitFailureOrClose()} returns.
 * The worker does not restart the thread and does not keep running with fewer consumers; its supervisor
 * ({@link ReconciliationWorkerMain}) closes it, which stops the remaining threads, and exits non-zero.
 */
public final class ReconciliationWorker implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(ReconciliationWorker.class);

    /** Why the worker is unhealthy: the first consumer thread that ended unexpectedly, and a one-line cause. */
    public record Failure(String consumer, String cause) {
    }

    /** Health shared with the consumer threads. */
    private static final class Health {
        private final String worker;
        private final AtomicReference<Failure> failure = new AtomicReference<>();
        private final CountDownLatch attention = new CountDownLatch(1);
        private volatile boolean closing;

        Health(String worker) {
            this.worker = worker;
        }

        void unexpectedExit(String consumer, Throwable cause) {
            if (closing) {
                return;                                   // stopping anyway; close() reports what it finds
            }
            Failure f = new Failure(consumer, cause == null ? "consumer loop ended without a stop request"
                    : LogSafety.describe(cause));
            if (failure.compareAndSet(null, f)) {
                LOG.error("reconciliation worker {} is UNHEALTHY: consumer {} ended unexpectedly: {}", worker,
                        consumer, f.cause());
            }
            attention.countDown();
        }

        void closing() {
            closing = true;
            attention.countDown();
        }
    }

    /** Local defaults match infra/compose.yaml and api/application.yaml (disposable demo credentials). */
    public record Config(String jdbcUrl, String dbUser, String dbPassword, String kafkaBootstrap, String name,
                         ConsumerSettings settings, DatabaseSettings database) {

        public Config {
            Objects.requireNonNull(jdbcUrl, "jdbcUrl");
            Objects.requireNonNull(dbUser, "dbUser");
            Objects.requireNonNull(dbPassword, "dbPassword");
            Objects.requireNonNull(kafkaBootstrap, "kafkaBootstrap");
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(settings, "settings");
            Objects.requireNonNull(database, "database");
        }

        public static Config fromEnvironment(Map<String, String> env) {
            ConsumerSettings d = ConsumerSettings.defaults();
            NotificationProcessor.Limits l = d.limits();
            ConsumerSettings settings = new ConsumerSettings(
                    env.getOrDefault("LEDGERFLOW_RECON_GROUP", d.groupId()),
                    intValue(env, "LEDGERFLOW_RECON_CONCURRENCY", d.concurrency()),
                    intValue(env, "LEDGERFLOW_RECON_MAX_POLL_RECORDS", d.maxPollRecords()),
                    millis(env, "LEDGERFLOW_RECON_POLL_MS", d.pollTimeout()),
                    millis(env, "LEDGERFLOW_RECON_BACKOFF_BASE_MS", d.backoffBase()),
                    millis(env, "LEDGERFLOW_RECON_BACKOFF_MAX_MS", d.backoffMax()),
                    millis(env, "LEDGERFLOW_RECON_SHUTDOWN_MS", d.shutdownTimeout()),
                    new NotificationProcessor.Limits(
                            intValue(env, "LEDGERFLOW_RECON_NOT_FOUND_ATTEMPTS", l.notFoundAttempts()),
                            intValue(env, "LEDGERFLOW_RECON_WAKE_BATCH", l.wakeBatch()),
                            intValue(env, "LEDGERFLOW_RECON_WAKE_ROUNDS", l.maxWakeRounds()),
                            intValue(env, "LEDGERFLOW_RECON_WAKE_ATTEMPTS", l.wakeAttempts()),
                            intValue(env, "LEDGERFLOW_RECON_PROCESSING_ATTEMPTS", l.processingAttempts())),
                    intValue(env, "LEDGERFLOW_RECON_PROCESSING_THREADS", d.processingThreads()),
                    intValue(env, "LEDGERFLOW_RECON_MAX_BUFFERED_RECORDS", d.maxBufferedRecords()),
                    millis(env, "LEDGERFLOW_RECON_REQUEST_TIMEOUT_MS", d.requestTimeout()));
            DatabaseSettings db = DatabaseSettings.defaults();
            DatabaseSettings database = new DatabaseSettings(
                    millis(env, "LEDGERFLOW_DB_CONNECT_TIMEOUT_MS", db.connectTimeout()),
                    millis(env, "LEDGERFLOW_DB_SOCKET_TIMEOUT_MS", db.socketTimeout()),
                    millis(env, "LEDGERFLOW_DB_STATEMENT_TIMEOUT_MS", db.statementTimeout()),
                    millis(env, "LEDGERFLOW_DB_LOCK_TIMEOUT_MS", db.lockTimeout()),
                    millis(env, "LEDGERFLOW_DB_IDLE_IN_TRANSACTION_TIMEOUT_MS", db.idleInTransactionTimeout()),
                    millis(env, "LEDGERFLOW_DB_POOL_TIMEOUT_MS", db.poolTimeout()));
            return new Config(
                    env.getOrDefault("LEDGERFLOW_DB_URL", "jdbc:postgresql://127.0.0.1:15432/ledgerflow"),
                    env.getOrDefault("LEDGERFLOW_DB_USER", "ledgerflow_runtime"),
                    env.getOrDefault("LEDGERFLOW_DB_PASSWORD", "ledgerflow-runtime-local-only"),
                    env.getOrDefault("LEDGERFLOW_KAFKA_BOOTSTRAP", "127.0.0.1:19092"),
                    env.getOrDefault("LEDGERFLOW_WORKER_NAME", "reconciler-" + ProcessHandle.current().pid()),
                    settings, database);
        }

        @Override
        public String toString() {           // never print the password, nor one embedded in the URL
            return "Config[jdbcUrl=" + LogSafety.safe(jdbcUrl) + ", dbUser=" + dbUser + ", kafkaBootstrap="
                    + kafkaBootstrap + ", name=" + name + ", settings=" + settings + ", database=" + database + "]";
        }

        private static int intValue(Map<String, String> env, String key, int fallback) {
            String v = env.get(key);
            if (v == null || v.isBlank()) {
                return fallback;
            }
            try {
                return Integer.parseInt(v.strip());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException(key + " must be an integer, was " + v);
            }
        }

        private static Duration millis(Map<String, String> env, String key, Duration fallback) {
            String v = env.get(key);
            return v == null || v.isBlank() ? fallback : Duration.ofMillis(intValue(env, key, 0));
        }
    }

    private final Config config;
    private final HikariDataSource dataSource;
    private final Admin admin;
    private final List<ReconciliationConsumer> consumers;
    private final List<Thread> threads;
    private final WorkerStats stats;
    private final Health health;
    private boolean closed;                                  // guarded by this

    private ReconciliationWorker(Config config, HikariDataSource dataSource, Admin admin,
                                 List<ReconciliationConsumer> consumers, List<Thread> threads, WorkerStats stats,
                                 Health health) {
        this.config = config;
        this.dataSource = dataSource;
        this.admin = admin;
        this.consumers = consumers;
        this.threads = threads;
        this.stats = stats;
        this.health = health;
    }

    /**
     * The worker's pool: one connection per database executor thread of every consumer
     * ({@link ConsumerSettings#poolSize()}; poll threads never use the database), as the configured (runtime) role,
     * every limit of {@link DatabaseSettings} applied to every connection. Package-private for tests.
     */
    static HikariDataSource dataSource(Config config) {
        DatabaseSettings db = config.database();
        HikariConfig pool = new HikariConfig();
        pool.setJdbcUrl(config.jdbcUrl());
        pool.setUsername(config.dbUser());
        pool.setPassword(config.dbPassword());
        pool.setMaximumPoolSize(config.settings().poolSize());
        pool.setMinimumIdle(1);
        pool.setConnectionTimeout(db.poolTimeout().toMillis());
        pool.setValidationTimeout(Math.max(250, db.poolTimeout().toMillis() / 2));
        pool.setPoolName("reconciliation-worker-" + config.name());
        // Strings only: the driver reads java.util.Properties.getProperty, which ignores any non-String value.
        pool.addDataSourceProperty("connectTimeout", Long.toString(db.connectTimeout().toSeconds()));
        pool.addDataSourceProperty("loginTimeout", Long.toString(db.connectTimeout().toSeconds()));
        pool.addDataSourceProperty("socketTimeout", Long.toString(db.socketTimeout().toSeconds()));
        pool.addDataSourceProperty("cancelSignalTimeout", Long.toString(db.connectTimeout().toSeconds()));
        pool.addDataSourceProperty("tcpKeepAlive", "true");
        pool.addDataSourceProperty("options", db.serverOptions());
        pool.addDataSourceProperty("ApplicationName", "ledgerflow-reconciliation-worker-" + config.name());
        return new HikariDataSource(pool);
    }

    public static ReconciliationWorker start(Config config) {
        return start(config, ReconciliationConsumer.Faults.NONE);
    }

    /** {@link #start(Config)} with a fault hook in every consumer thread (tests). */
    static ReconciliationWorker start(Config config, ReconciliationConsumer.Faults faults) {
        return start(config, faults, Map.of());
    }

    /** {@link #start(Config, ReconciliationConsumer.Faults)} with Kafka consumer properties overridden (tests). */
    static ReconciliationWorker start(Config config, ReconciliationConsumer.Faults faults,
                                      Map<String, Object> consumerOverrides) {
        HikariDataSource ds = dataSource(config);
        List<ReconciliationConsumer> consumers = new ArrayList<>();
        Admin admin = null;
        try {
            JdbcClient jdbc = JdbcClient.create(ds);
            Boolean ready = jdbc.sql("""
                    SELECT to_regclass('public.consumer_processed_events') IS NOT NULL
                       AND to_regclass('public.consumer_quarantine') IS NOT NULL""").query(Boolean.class).single();
            if (!ready) {
                throw new IllegalStateException("tables consumer_processed_events / consumer_quarantine do not exist: "
                        + "apply migrations V7 and V8 first (the worker never migrates the database)");
            }
            Boolean incarnationAware = jdbc.sql("""
                    SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = 'public'
                                     AND table_name = 'consumer_quarantine' AND column_name = 'topic_id')""")
                    .query(Boolean.class).single();
            if (!incarnationAware) {
                throw new IllegalStateException("consumer_quarantine has no topic_id column: apply migration V8 first "
                        + "(the worker never migrates the database)");
            }
            Boolean parking = jdbc.sql("""
                    SELECT to_regclass('public.consumer_failed_records') IS NOT NULL
                       AND to_regclass('public.consumer_retry_attempts') IS NOT NULL
                       AND to_regclass('public.consumer_parked_notifications') IS NOT NULL""").query(Boolean.class).single();
            if (!parking) {
                throw new IllegalStateException("tables consumer_failed_records / consumer_retry_attempts / "
                        + "consumer_parked_notifications do not exist: apply migration V9 first (the worker never "
                        + "migrates the database)");
            }
            // One Admin client for the worker's lifetime: topic verification now, topic identity (ADR-0017) later.
            admin = Admin.create(Map.of("bootstrap.servers", config.kafkaBootstrap(),
                    "client.id", "reconciliation-admin-" + config.name()));
            for (EventType type : EventType.values()) {
                TopicProvisioner.verify(admin, type.topic());
            }
            ConsumerSettings settings = config.settings();
            TopicIdentity identity = TopicIdentity.of(admin, settings.requestTimeout());
            NotificationProcessor processor = new NotificationProcessor(settings.groupId(),
                    new DataSourceTransactionManager(ds), jdbc, Clock.systemUTC(), settings.limits());
            WorkerStats stats = new WorkerStats();
            Health health = new Health(config.name());
            for (int i = 0; i < settings.concurrency(); i++) {
                String clientId = "reconciler-" + config.name() + "-" + i;
                Map<String, Object> consumerConfig = settings.consumerConfig(config.kafkaBootstrap(), clientId);
                consumerConfig.putAll(consumerOverrides);
                consumers.add(new ReconciliationConsumer(clientId, new KafkaConsumer<>(consumerConfig),
                        processor::process, identity, settings, stats, health::unexpectedExit, faults));
            }
            List<Thread> threads = new ArrayList<>();
            for (int i = 0; i < consumers.size(); i++) {
                threads.add(Thread.ofPlatform().name("reconciler-" + config.name() + "-" + i).start(consumers.get(i)));
            }
            LOG.info("reconciliation worker {} started: {}", config.name(), config);
            return new ReconciliationWorker(config, ds, admin, List.copyOf(consumers), List.copyOf(threads), stats,
                    health);
        } catch (RuntimeException e) {
            consumers.forEach(ReconciliationConsumer::closeUnstarted);   // no thread was started yet
            if (admin != null) {
                admin.close(config.settings().shutdownTimeout());
            }
            ds.close();
            throw e;
        }
    }

    public WorkerStats stats() {
        return stats;
    }

    /**
     * Exposes this replica's metrics and health (Stage 3D.0, ADR-0027). Call once, after {@link #start}. Every replica
     * exports its own series; the scraper's {@code instance} label tells them apart, and cluster totals are sums.
     *
     * <p>Semantics. {@code notifications_total{result}} counts handler returns: {@code completed} (work done, marker
     * committed), {@code already_complete} (a redelivery found its marker), {@code quarantined} (permanently invalid,
     * evidence committed), {@code parked} (retries used up, parking committed, no financial effect). A notification
     * counted here is NOT proof of an allocation: see {@code financial_effects_committed_total}. {@code
     * notification_failures_total} counts handler calls that threw; each is retried and none is acknowledged.
     * The processing timer spans the handler call including its commit; it excludes time buffered before dispatch and
     * excludes the API's own work, so it is not end-to-end latency.
     */
    public void bindMetrics(OpsRuntime ops) {
        io.micrometer.core.instrument.MeterRegistry r = ops.registry();
        ConsumerSettings s = config.settings();
        Duration silence = s.pollTimeout().plus(s.requestTimeout().multipliedBy(3)).plus(OpsGrace.get());
        for (int i = 0; i < consumers.size(); i++) {
            OpsHealth.Loop loop = ops.loop("consumer-" + i, silence);
            consumers.get(i).heartbeat(loop::beat);
            Thread thread = threads.get(i);
            ops.health().thread("consumer-" + i, thread::isAlive);
        }
        java.util.Map<String, io.micrometer.core.instrument.Timer> timers = new java.util.HashMap<>();
        for (String result : new String[]{"completed", "already_complete", "quarantined", "parked", "failed"}) {
            timers.put(result, ops.timer("ledgerflow.notification.processing.seconds",
                    io.micrometer.core.instrument.Tags.of("result", result),
                    "Duration of one notification handler call, including its database commit"));
        }
        stats.observe((result, nanos) -> timers.get(result).record(nanos, TimeUnit.NANOSECONDS));
        counter(r, "ledgerflow.notifications", "Notification handler outcomes", "result", "completed", stats.completed);
        counter(r, "ledgerflow.notifications", "Notification handler outcomes", "result", "already_complete", stats.alreadyComplete);
        counter(r, "ledgerflow.notifications", "Notification handler outcomes", "result", "quarantined", stats.quarantined);
        counter(r, "ledgerflow.notifications", "Notification handler outcomes", "result", "parked", stats.parked);
        counter(r, "ledgerflow.notification.failures", "Handler calls that threw (retried, never acknowledged)", null, null, stats.failures);
        counter(r, "ledgerflow.consumer.polls", "Kafka polls made (idle polls included)", null, null, stats.polls);
        counter(r, "ledgerflow.consumer.paused.polls", "Polls made with every assigned partition paused (backpressure)", null, null, stats.pausedPolls);
        counter(r, "ledgerflow.consumer.dispatched", "Records handed to a database executor", null, null, stats.dispatched);
        counter(r, "ledgerflow.consumer.commits", "Offset commits", "result", "success", stats.commits);
        counter(r, "ledgerflow.consumer.commits", "Offset commits", "result", "failure", stats.commitFailures);
        counter(r, "ledgerflow.consumer.stale.completions", "Completions discarded because ownership had ended", null, null, stats.staleCompletions);
        counter(r, "ledgerflow.consumer.abandoned", "Records left in flight when ownership ended", null, null, stats.abandoned);
        counter(r, "ledgerflow.consumer.refetched", "Fetched records not retained (memory bound), fetched again later", null, null, stats.refetched);
        counter(r, "ledgerflow.consumer.crashes", "Consumer loops that ended unexpectedly", null, null, stats.crashes);
        counter(r, "ledgerflow.consumer.partitions.ended", "Partition ownerships ended", "kind", "revoked", stats.revoked);
        counter(r, "ledgerflow.consumer.partitions.ended", "Partition ownerships ended", "kind", "lost", stats.lost);
        counter(r, "ledgerflow.consumer.topic.identity", "Topic-incarnation events (ADR-0017)", "condition", "unavailable", stats.identityUnavailable);
        counter(r, "ledgerflow.consumer.topic.identity", "Topic-incarnation events (ADR-0017)", "condition", "changed", stats.identityChanges);
        counter(r, "ledgerflow.consumer.topic.identity", "Topic-incarnation events (ADR-0017)", "condition", "unstamped_offset", stats.unstampedOffsets);
        counter(r, "ledgerflow.consumer.topic.identity", "Topic-incarnation events (ADR-0017)", "condition", "halted", stats.halted);
        io.micrometer.core.instrument.Gauge.builder("ledgerflow.consumer.partitions.assigned", consumers,
                cs -> cs.stream().mapToInt(ReconciliationConsumer::ownedPartitions).sum())
                .description("Partitions this replica currently owns (0 on a replica beyond the partition count is normal)").register(r);
        io.micrometer.core.instrument.Gauge.builder("ledgerflow.consumer.records.held.max", stats.maxBuffered, AtomicLong::get)
                .description("High-water mark since start: records held in memory (buffered plus in flight)").register(r);
        io.micrometer.core.instrument.Gauge.builder("ledgerflow.consumer.records.in.flight.max", stats.maxInFlight, AtomicLong::get)
                .description("High-water mark since start: records being processed at once").register(r);
        ops.bindPool(dataSource);
        ops.probeDatabase(config.jdbcUrl(), config.dbUser(), config.dbPassword(), Duration.ofSeconds(10));
        ops.probeKafka(config.kafkaBootstrap(), Duration.ofSeconds(15));
    }

    private static void counter(io.micrometer.core.instrument.MeterRegistry r, String name, String help, String tag,
                                String value, AtomicLong source) {
        io.micrometer.core.instrument.FunctionCounter.Builder<AtomicLong> b =
                io.micrometer.core.instrument.FunctionCounter.builder(name, source, AtomicLong::get).description(help);
        if (tag != null) {
            b.tag(tag, value);
        }
        b.register(r);
    }

    /** True while every consumer thread is alive. */
    public boolean isRunning() {
        return threads.stream().allMatch(Thread::isAlive);
    }

    /** True once no consumer thread and no database executor thread of this worker is alive. */
    public boolean isTerminated() {
        return threads.stream().noneMatch(Thread::isAlive)
                && consumers.stream().allMatch(ReconciliationConsumer::executorTerminated);
    }

    /** The first consumer thread that ended unexpectedly; empty while healthy. Kept after {@link #close()}. */
    public Optional<Failure> failure() {
        return Optional.ofNullable(health.failure.get());
    }

    /** Every consumer thread alive, none ended unexpectedly, not closing. */
    public boolean isHealthy() {
        return failure().isEmpty() && !health.closing && isRunning();
    }

    /** Blocks until a consumer thread ends unexpectedly or {@link #close()} starts. */
    public void awaitFailureOrClose() throws InterruptedException {
        health.attention.await();
    }

    /** Bounded {@link #awaitFailureOrClose()}; false if neither happened within {@code max}. */
    public boolean awaitFailureOrClose(Duration max) throws InterruptedException {
        return health.attention.await(max.toNanos(), TimeUnit.NANOSECONDS);
    }

    /**
     * Stops every consumer (ADR-0018 section 5): each stops dispatching, waits up to {@code shutdownTimeout} for
     * its records in flight, commits only handled prefixes, closes its client and its executor. If a consumer is
     * still not finished after {@link ConsumerSettings#stopBound()} (a task blocked in the database), the pool's
     * connections are aborted, which ends those tasks (their transactions roll back; nothing of them was
     * acknowledged), and the worker waits once more. Then the pool is closed. Nothing unprocessed is acknowledged.
     * Idempotent: a second call (the shutdown hook after the supervisor) waits for the first and returns.
     *
     * @throws IllegalStateException if a consumer thread or a database executor thread is still alive at the end
     */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        health.closing();
        Duration wait = config.settings().stopBound();
        try {
            consumers.forEach(ReconciliationConsumer::stop);
            if (!awaitAll(wait)) {
                LOG.warn("{}: a consumer is still waiting for database work after its stop bound ({}); aborting the "
                        + "pool's connections", config.name(), wait);
                dataSource.close();                 // HikariCP aborts connections still in use
                if (!awaitAll(wait)) {
                    throw new IllegalStateException("reconciliation worker " + config.name()
                            + " did not stop: a consumer or database executor thread is still running");
                }
            }
            LOG.info("reconciliation worker {} stopped: {}", config.name(), stats);
        } finally {
            try {
                admin.close(wait);
            } catch (RuntimeException e) {
                LOG.warn("{}: admin client close failed: {}", config.name(), LogSafety.describe(e));
            }
            dataSource.close();
        }
    }

    /** Waits until every consumer thread has ended and every executor has terminated, at most {@code wait}. */
    private boolean awaitAll(Duration wait) {
        long deadline = System.nanoTime() + wait.toNanos();
        for (Thread t : threads) {
            long left = deadline - System.nanoTime();
            try {
                if (left > 0) {
                    t.join(Duration.ofNanos(left));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return isTerminated();
    }
}
