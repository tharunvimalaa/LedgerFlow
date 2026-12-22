package dev.ledgerflow.worker.recovery;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import dev.ledgerflow.persistence.NotificationProcessor;
import dev.ledgerflow.persistence.ParkedRecovery;
import dev.ledgerflow.worker.ops.OpsGrace;
import dev.ledgerflow.worker.ops.OpsHealth;
import dev.ledgerflow.worker.ops.OpsRuntime;
import dev.ledgerflow.worker.outbox.DatabaseSettings;
import dev.ledgerflow.worker.outbox.LogSafety;
import java.time.Clock;
import java.time.Duration;
import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

/**
 * The parked-notification recovery worker (Stage 2E.1, ADR-0020): one thread that runs {@link ParkedRecovery} passes
 * against PostgreSQL on a schedule, independently of the Kafka reconciliation worker and of the periodic sweeper. It
 * has no Kafka configuration: it recovers parked notifications from the bytes PostgreSQL stored for them.
 *
 * <p><b>Several instances</b> may run, in one group or across hosts: claims use {@code FOR UPDATE SKIP LOCKED} and
 * leases with unique tokens and database-time expiry, so no two workers attempt the same notification while a lease
 * is valid, and a worker whose lease was taken over cannot change the recovery any more.
 *
 * <p><b>No busy loop.</b> After a pass with nothing more due it waits {@code interval}; after a pass that reached a
 * bound, {@code backlogDelay} (never zero); after a pass that failed as a whole, a doubling backoff.
 *
 * <p><b>Shutdown</b> follows the sweeper (ADR-0016): {@link #close()} asks the thread to stop through a latch, never
 * an interrupt (a running pass claims nothing more and gives back a claim it has not started), waits
 * {@code shutdownTimeout}, aborts the pool's connections if it is still blocked in the database, waits again and
 * throws if the thread still runs. A notification interrupted mid-flight keeps its lease until it expires; its next
 * claim finds it complete if its work committed. The thread ending in any other way (an Error, a bug, an interrupt
 * nobody requested) is recorded as a {@link Failure}: unhealthy, and a non-zero exit for {@link RecoveryWorkerMain}.
 */
public final class RecoveryWorker implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(RecoveryWorker.class);

    /** Why the worker is unhealthy. */
    public record Failure(String cause) {
    }

    /** Local defaults match infra/compose.yaml (disposable demo credentials). */
    public record Config(String jdbcUrl, String dbUser, String dbPassword, String name, RecoverySettings settings,
                         DatabaseSettings database) {

        public Config {
            Objects.requireNonNull(jdbcUrl, "jdbcUrl");
            Objects.requireNonNull(dbUser, "dbUser");
            Objects.requireNonNull(dbPassword, "dbPassword");
            Objects.requireNonNull(settings, "settings");
            Objects.requireNonNull(database, "database");
            if (name == null || !name.matches("[a-z0-9][a-z0-9._-]{0,62}")) {
                throw new IllegalArgumentException("name must match [a-z0-9][a-z0-9._-]{0,62}");
            }
        }

        /** The lease owner and history actor of this worker. */
        public String owner() {
            return "recovery:" + name;
        }

        public static Config fromEnvironment(Map<String, String> env) {
            RecoverySettings d = RecoverySettings.defaults();
            ParkedRecovery.Limits r = d.recovery();
            NotificationProcessor.Limits p = d.processing();
            RecoverySettings settings = new RecoverySettings(
                    env.getOrDefault("LEDGERFLOW_RECOVERY_GROUP", d.group()),
                    millis(env, "LEDGERFLOW_RECOVERY_INTERVAL_MS", d.interval()),
                    millis(env, "LEDGERFLOW_RECOVERY_BACKLOG_DELAY_MS", d.backlogDelay()),
                    millis(env, "LEDGERFLOW_RECOVERY_BACKOFF_BASE_MS", d.backoffBase()),
                    millis(env, "LEDGERFLOW_RECOVERY_BACKOFF_MAX_MS", d.backoffMax()),
                    millis(env, "LEDGERFLOW_RECOVERY_SHUTDOWN_MS", d.shutdownTimeout()),
                    new ParkedRecovery.Limits(
                            intValue(env, "LEDGERFLOW_RECOVERY_ENROLL_BATCH", r.enrollBatch()),
                            intValue(env, "LEDGERFLOW_RECOVERY_CLAIM_BATCH", r.claimBatch()),
                            millis(env, "LEDGERFLOW_RECOVERY_LEASE_MS", r.lease()),
                            intValue(env, "LEDGERFLOW_RECOVERY_BUSINESS_ATTEMPTS", r.businessAttempts()),
                            millis(env, "LEDGERFLOW_RECOVERY_RETRY_BASE_MS", r.retryBase()),
                            millis(env, "LEDGERFLOW_RECOVERY_RETRY_MAX_MS", r.retryMax())),
                    new NotificationProcessor.Limits(p.notFoundAttempts(),
                            intValue(env, "LEDGERFLOW_RECON_WAKE_BATCH", p.wakeBatch()),
                            intValue(env, "LEDGERFLOW_RECON_WAKE_ROUNDS", p.maxWakeRounds()),
                            p.wakeAttempts(), p.processingAttempts()));
            return new Config(
                    env.getOrDefault("LEDGERFLOW_DB_URL", "jdbc:postgresql://127.0.0.1:15432/ledgerflow"),
                    env.getOrDefault("LEDGERFLOW_DB_USER", "ledgerflow_runtime"),
                    env.getOrDefault("LEDGERFLOW_DB_PASSWORD", "ledgerflow-runtime-local-only"),
                    env.getOrDefault("LEDGERFLOW_RECOVERY_NAME", "recovery-" + ProcessHandle.current().pid()),
                    settings, databaseFromEnvironment(env));
        }

        @Override
        public String toString() {           // never print the password, nor one embedded in the URL
            return "Config[jdbcUrl=" + LogSafety.safe(jdbcUrl) + ", dbUser=" + dbUser + ", name=" + name
                    + ", settings=" + settings + ", database=" + database + "]";
        }
    }

    static DatabaseSettings databaseFromEnvironment(Map<String, String> env) {
        DatabaseSettings db = DatabaseSettings.defaults();
        return new DatabaseSettings(
                millis(env, "LEDGERFLOW_DB_CONNECT_TIMEOUT_MS", db.connectTimeout()),
                millis(env, "LEDGERFLOW_DB_SOCKET_TIMEOUT_MS", db.socketTimeout()),
                millis(env, "LEDGERFLOW_DB_STATEMENT_TIMEOUT_MS", db.statementTimeout()),
                millis(env, "LEDGERFLOW_DB_LOCK_TIMEOUT_MS", db.lockTimeout()),
                millis(env, "LEDGERFLOW_DB_IDLE_IN_TRANSACTION_TIMEOUT_MS", db.idleInTransactionTimeout()),
                millis(env, "LEDGERFLOW_DB_POOL_TIMEOUT_MS", db.poolTimeout()));
    }

    static int intValue(Map<String, String> env, String key, int fallback) {
        String v = env.get(key);
        if (v == null || v.isBlank()) {
            return fallback;
        }
        try {
            return Integer.parseInt(v.strip());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(key + " must be an integer, was " + LogSafety.safe(v));
        }
    }

    static Duration millis(Map<String, String> env, String key, Duration fallback) {
        String v = env.get(key);
        return v == null || v.isBlank() ? fallback : Duration.ofMillis(intValue(env, key, 0));
    }

    /** One loop iteration's result, for the schedule. */
    enum PassOutcome { RAN_IDLE, RAN_MORE_WORK, FAILED }

    private final Config config;
    private final HikariDataSource dataSource;
    private final ParkedRecovery recovery;
    private final Map<ParkedRecovery.ItemOutcome, AtomicLong> totals = new EnumMap<>(ParkedRecovery.ItemOutcome.class);
    private final AtomicLong passes = new AtomicLong();
    private final AtomicLong failedPasses = new AtomicLong();
    private final CountDownLatch stopRequested = new CountDownLatch(1);
    private final CountDownLatch attention = new CountDownLatch(1);
    private final AtomicReference<Failure> failure = new AtomicReference<>();
    private final AtomicInteger consecutiveFailures = new AtomicInteger();
    private volatile Thread thread;
    private boolean closed;                                  // guarded by this
    private final AtomicLong enrolled = new AtomicLong();
    private volatile Runnable beat = () -> {
    };
    private volatile java.util.function.BiConsumer<PassOutcome, Long> passObserver = (outcome, nanos) -> {
    };

    private static void safely(Runnable hook) {
        try {
            hook.run();
        } catch (RuntimeException ignored) {
            // observing must not affect recovery
        }
    }

    /**
     * Exposes this recovery worker's metrics and health (Stage 3D.0, ADR-0027). Call once, after {@link #start}.
     *
     * <p>Semantics. {@code recovery_items_total{outcome}} counts parked notifications this worker handled, by what
     * happened: {@code recovered} (completed; the financial effect, if any, committed), {@code retry_scheduled}
     * (business failure, tried again later), {@code infrastructure_retry} (database or similar trouble: tried again,
     * no retry budget used), {@code exhausted} and {@code rejected} (moved to MANUAL REVIEW: an operator must look),
     * {@code released} (not attempted, given back). {@code enrolled_total} counts parked notifications newly
     * given a recovery schedule. Unresolved recovery work is what to alert on; these counters are history.
     */
    public void bindMetrics(OpsRuntime ops) {
        io.micrometer.core.instrument.MeterRegistry r = ops.registry();
        RecoverySettings s = config.settings();
        Duration silence = (s.interval().compareTo(s.backoffMax()) > 0 ? s.interval() : s.backoffMax()).plus(OpsGrace.get());
        OpsHealth.Loop loop = ops.loop("recovery", silence);
        beat = loop::beat;
        ops.health().thread("recovery", () -> thread != null && thread.isAlive() && failure.get() == null);
        java.util.Map<PassOutcome, io.micrometer.core.instrument.Timer> timers = new java.util.EnumMap<>(PassOutcome.class);
        for (PassOutcome o : PassOutcome.values()) {
            timers.put(o, ops.timer("ledgerflow.recovery.pass.seconds",
                    io.micrometer.core.instrument.Tags.of("outcome", o.name().toLowerCase(java.util.Locale.ROOT)),
                    "Duration of one recovery pass"));
        }
        passObserver = (outcome, nanos) -> timers.get(outcome).record(nanos, java.util.concurrent.TimeUnit.NANOSECONDS);
        totals.forEach((outcome, count) -> io.micrometer.core.instrument.FunctionCounter
                .builder("ledgerflow.recovery.items", count, AtomicLong::get)
                .tag("outcome", outcome.name().toLowerCase(java.util.Locale.ROOT))
                .description("Parked notifications handled by this worker, by outcome").register(r));
        io.micrometer.core.instrument.FunctionCounter.builder("ledgerflow.recovery.enrolled", enrolled, AtomicLong::get)
                .description("Parked notifications newly given a recovery schedule").register(r);
        io.micrometer.core.instrument.FunctionCounter.builder("ledgerflow.recovery.passes", passes, AtomicLong::get)
                .tag("outcome", "ran").description("Recovery passes by outcome").register(r);
        io.micrometer.core.instrument.FunctionCounter.builder("ledgerflow.recovery.passes", failedPasses, AtomicLong::get)
                .tag("outcome", "failed").description("Recovery passes by outcome").register(r);
        ops.bindPool(dataSource);
        ops.probeDatabase(config.jdbcUrl(), config.dbUser(), config.dbPassword(), Duration.ofSeconds(10));
    }

    private RecoveryWorker(Config config, HikariDataSource dataSource, ParkedRecovery recovery) {
        this.config = config;
        this.dataSource = dataSource;
        this.recovery = recovery;
        for (ParkedRecovery.ItemOutcome o : ParkedRecovery.ItemOutcome.values()) {
            totals.put(o, new AtomicLong());
        }
    }

    /**
     * Two connections at most, as the configured (runtime) role: the processor uses one at a time, and the second
     * covers a statement issued while a connection is being returned. Every session carries the server-side
     * statement, lock and idle-in-transaction timeouts of {@link DatabaseSettings}.
     */
    static HikariDataSource dataSource(Config config) {
        DatabaseSettings db = config.database();
        HikariConfig pool = new HikariConfig();
        pool.setJdbcUrl(config.jdbcUrl());
        pool.setUsername(config.dbUser());
        pool.setPassword(config.dbPassword());
        pool.setMaximumPoolSize(2);
        pool.setMinimumIdle(0);
        pool.setConnectionTimeout(db.poolTimeout().toMillis());
        pool.setValidationTimeout(Math.max(250, db.poolTimeout().toMillis() / 2));
        pool.setPoolName("recovery-worker-" + config.name());
        pool.addDataSourceProperty("connectTimeout", Long.toString(db.connectTimeout().toSeconds()));
        pool.addDataSourceProperty("loginTimeout", Long.toString(db.connectTimeout().toSeconds()));
        pool.addDataSourceProperty("socketTimeout", Long.toString(db.socketTimeout().toSeconds()));
        pool.addDataSourceProperty("cancelSignalTimeout", Long.toString(db.connectTimeout().toSeconds()));
        pool.addDataSourceProperty("tcpKeepAlive", "true");
        pool.addDataSourceProperty("options", db.serverOptions());
        pool.addDataSourceProperty("ApplicationName", "ledgerflow-recovery-worker-" + config.name());
        return new HikariDataSource(pool);
    }

    /** Checks the database (V10 present), then starts the worker thread. Never migrates; never touches Kafka. */
    public static RecoveryWorker start(Config config) {
        return start(config, true);
    }

    /** @param run false: do not start the thread (tests drive {@link #runOnce()} themselves) */
    static RecoveryWorker start(Config config, boolean run) {
        return start(config, run, ParkedRecovery::new);
    }

    /**
     * Builds the {@link ParkedRecovery} a worker runs. Production uses the public constructor; a test-only entry point
     * (Stage 2F crash experiments) passes one built with fault hooks. There is no environment switch for it.
     */
    @FunctionalInterface
    interface RecoveryFactory {
        ParkedRecovery create(NotificationProcessor processor, JdbcClient jdbc, ParkedRecovery.Limits limits);
    }

    /** {@link #start(Config, boolean)} with the recovery built by {@code factory} (tests). */
    static RecoveryWorker start(Config config, boolean run, RecoveryFactory factory) {
        Objects.requireNonNull(factory, "factory");
        HikariDataSource ds = dataSource(config);
        try {
            JdbcClient jdbc = JdbcClient.create(ds);
            Boolean ready = jdbc.sql("""
                    SELECT to_regclass('public.consumer_recovery_state') IS NOT NULL
                       AND to_regclass('public.consumer_recovery_events') IS NOT NULL
                       AND to_regclass('public.consumer_parked_notifications') IS NOT NULL""")
                    .query(Boolean.class).single();
            if (!ready) {
                throw new IllegalStateException("tables consumer_recovery_state / consumer_recovery_events do not "
                        + "exist: apply migration V10 first (the recovery worker never migrates the database)");
            }
            DataSourceTransactionManager txm = new DataSourceTransactionManager(ds);
            NotificationProcessor processor = new NotificationProcessor(config.settings().group(), txm, jdbc,
                    Clock.systemUTC(), config.settings().processing());
            ParkedRecovery recovery = factory.create(processor, jdbc, config.settings().recovery());
            RecoveryWorker worker = new RecoveryWorker(config, ds, recovery);
            if (run) {
                worker.thread = Thread.ofPlatform().name("recovery-worker-" + config.name()).start(worker::loop);
            }
            LOG.info("recovery worker {} started: {}", config.name(), config);
            return worker;
        } catch (RuntimeException e) {
            ds.close();
            throw e;
        }
    }

    public Optional<Failure> failure() {
        return Optional.ofNullable(failure.get());
    }

    /** The thread is alive, has not failed, and no stop was requested. */
    public boolean isHealthy() {
        Thread t = thread;
        return failure.get() == null && stopRequested.getCount() > 0 && t != null && t.isAlive();
    }

    public long total(ParkedRecovery.ItemOutcome outcome) {
        return totals.get(outcome).get();
    }

    public long passes() {
        return passes.get();
    }

    public long failedPasses() {
        return failedPasses.get();
    }

    public void awaitFailureOrClose() throws InterruptedException {
        attention.await();
    }

    public boolean awaitFailureOrClose(Duration max) throws InterruptedException {
        return attention.await(max.toNanos(), TimeUnit.NANOSECONDS);
    }

    private boolean stopping() {
        return stopRequested.getCount() == 0;
    }

    private void loop() {
        try {
            while (!stopping()) {
                safely(() -> beat.run());                    // an idle round counts: idle is not hung
                long started = System.nanoTime();
                PassOutcome outcome = runOnce();
                long took = System.nanoTime() - started;
                safely(() -> passObserver.accept(outcome, took));
                Duration delay = switch (outcome) {
                    case RAN_MORE_WORK -> config.settings().backlogDelay();
                    case RAN_IDLE -> config.settings().interval();
                    case FAILED -> config.settings().backoff(consecutiveFailures.get());
                };
                if (stopRequested.await(delay.toNanos(), TimeUnit.NANOSECONDS)) {
                    break;
                }
            }
            if (!stopping()) {                               // cannot happen: the loop only ends on a stop
                unexpected("its loop ended without a stop request");
            }
        } catch (InterruptedException e) {
            // close() never interrupts this thread: it counts the stop latch down. An interrupt without a stop request
            // ends the thread all the same, so it is a failure, never a normal exit.
            Thread.currentThread().interrupt();
            if (!stopping()) {
                unexpected("interrupted without a stop request");
            }
        } catch (Throwable t) {                              // an Error, or a bug: unhealthy, never silent
            if (!stopping()) {
                unexpected(LogSafety.describe(t));
            }
        } finally {
            attention.countDown();
        }
    }

    private void unexpected(String cause) {
        Failure f = new Failure(cause);
        failure.compareAndSet(null, f);
        LOG.error("recovery worker {} is UNHEALTHY: its thread ended unexpectedly: {}", config.name(), f.cause());
    }

    /** For tests: the worker thread (null if it was not started). */
    Thread thread() {
        return thread;
    }

    /** One pass; a pass that fails as a whole is logged and counted, never thrown. Package-private for tests. */
    PassOutcome runOnce() {
        ParkedRecovery.PassReport report;
        try {
            report = recovery.runPass(config.owner(), () -> !stopping());
        } catch (RuntimeException e) {
            int n = consecutiveFailures.incrementAndGet();
            failedPasses.incrementAndGet();
            LOG.warn("recovery pass failed as a whole (consecutive failures={}; next attempt in {} ms): {}", n,
                    config.settings().backoff(n).toMillis(), LogSafety.describe(e));
            return PassOutcome.FAILED;
        }
        consecutiveFailures.set(0);
        passes.incrementAndGet();
        enrolled.addAndGet(report.enrolled());
        report.outcomes().forEach((o, c) -> totals.get(o).addAndGet(c));
        log(report);
        return report.moreWork() ? PassOutcome.RAN_MORE_WORK : PassOutcome.RAN_IDLE;
    }

    private void log(ParkedRecovery.PassReport r) {
        if (r.claimed() == 0 && r.enrolled() == 0) {
            LOG.debug("recovery {}", r.toLogFields());
            return;
        }
        LOG.info("recovery {}", r.toLogFields());
        for (ParkedRecovery.ItemReport item : r.items()) {
            switch (item.outcome()) {
                case RECOVERED, RELEASED -> LOG.info("recovery item pass={} {}", r.pass(), LogSafety.safe(item.toLogFields()));
                case EXHAUSTED, REJECTED -> LOG.warn("recovery item pass={} {} -> MANUAL_REVIEW (operator action needed)",
                        r.pass(), LogSafety.safe(item.toLogFields()));
                default -> LOG.warn("recovery item pass={} {}", r.pass(), LogSafety.safe(item.toLogFields()));
            }
        }
    }

    /** Counts by outcome, for logs. */
    String stats() {
        StringBuilder out = new StringBuilder("passes=" + passes + " failed_passes=" + failedPasses);
        totals.forEach((o, c) -> out.append(' ').append(o.name().toLowerCase(java.util.Locale.ROOT)).append('=').append(c));
        return out.toString();
    }

    /**
     * Stops the thread (bounded), aborting the pool's connections if it is still blocked in the database, then closes
     * the pool. Idempotent.
     *
     * @throws IllegalStateException if the thread is still running at the end
     */
    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        stopRequested.countDown();
        attention.countDown();
        Duration wait = config.settings().shutdownTimeout();
        try {
            Thread t = thread;
            if (t != null && !join(t, wait)) {
                LOG.warn("{}: the recovery thread is still busy after its shutdown wait; aborting its database "
                        + "connections", config.name());
                dataSource.close();                          // HikariCP aborts connections still in use
                if (!join(t, wait)) {
                    throw new IllegalStateException("recovery worker " + config.name()
                            + " did not stop: its thread is still running");
                }
            }
            LOG.info("recovery worker {} stopped: {}", config.name(), stats());
        } finally {
            dataSource.close();
        }
    }

    private static boolean join(Thread t, Duration wait) {
        try {
            return t.join(wait);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return !t.isAlive();
        }
    }
}
