package dev.ledgerflow.worker.sweeper;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import dev.ledgerflow.persistence.RecoverySweep;
import dev.ledgerflow.worker.ops.OpsGrace;
import dev.ledgerflow.worker.ops.OpsHealth;
import dev.ledgerflow.worker.ops.OpsRuntime;
import dev.ledgerflow.worker.outbox.DatabaseSettings;
import dev.ledgerflow.worker.outbox.LogSafety;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

/**
 * The periodic recovery sweeper (Stage 2C.1, ADR-0016): one thread that runs {@link RecoverySweep} passes against
 * PostgreSQL on a schedule. It needs no Kafka broker and has no Kafka configuration: it finds every payment with
 * pending work directly in the authoritative tables, so it recovers what the notification path missed (a lost
 * Kafka message, a worker that is down, a notification still waiting in the outbox), and it is the only recovery
 * path while Kafka is unavailable.
 *
 * <p><b>No busy loop.</b> After a pass with no remaining listed work, or one skipped because another sweeper holds
 * the lock, it waits {@code interval}; after a pass that stopped at its bound with work left, {@code backlogDelay}
 * (never zero); after a pass that failed as a whole, a doubling backoff up to {@code backoffMax}. A failed
 * <em>payment</em> is not a failed pass: it is reported and passed over (see {@link RecoverySweep}).
 *
 * <p><b>No uncontrolled overlap.</b> Passes of one sweeper never overlap (one thread). Passes of different sweeper
 * processes are serialised by a PostgreSQL session advisory lock held on a dedicated connection for the duration of
 * a pass ({@code pg_try_advisory_lock}); a sweeper that does not get it skips that pass. The lock is a scheduling
 * aid, not a correctness mechanism: overlapping passes (or a pass racing the Kafka worker) are financially safe
 * because every payment is reconciled under Stage 1's row locks and unique keys. If the lock connection is lost, its
 * session ends and the lock is released with it; a connection whose unlock could not be confirmed is evicted from
 * the pool, never reused while possibly holding the lock.
 *
 * <p><b>Health and shutdown</b> follow the reconciliation worker (ADR-0015): an unexpected end of the thread (an
 * {@link Error}) makes it unhealthy and releases {@link #awaitFailureOrClose()}; {@link #close()} asks the thread to
 * stop (a running pass stops before its next page), waits {@code shutdownTimeout}, aborts the pool's connections if
 * it is still blocked in the database, waits again, and throws if the thread still runs.
 */
public final class RecoverySweeper implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(RecoverySweeper.class);

    /** Two-key advisory lock {@code (LOCK_CLASS, LOCK_ID)}: "LFSW", 1. A separate key space from the reference locks. */
    static final int LOCK_CLASS = 0x4C465357;
    static final int LOCK_ID = 1;

    /** Why the sweeper is unhealthy. */
    public record Failure(String cause) {
    }

    /** Local defaults match infra/compose.yaml and api/application.yaml (disposable demo credentials). */
    public record Config(String jdbcUrl, String dbUser, String dbPassword, String name, SweeperSettings settings,
                         DatabaseSettings database) {

        public Config {
            Objects.requireNonNull(jdbcUrl, "jdbcUrl");
            Objects.requireNonNull(dbUser, "dbUser");
            Objects.requireNonNull(dbPassword, "dbPassword");
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(settings, "settings");
            Objects.requireNonNull(database, "database");
        }

        public static Config fromEnvironment(Map<String, String> env) {
            SweeperSettings d = SweeperSettings.defaults();
            RecoverySweep.Limits l = d.limits();
            SweeperSettings settings = new SweeperSettings(
                    millis(env, "LEDGERFLOW_SWEEP_INTERVAL_MS", d.interval()),
                    millis(env, "LEDGERFLOW_SWEEP_BACKLOG_DELAY_MS", d.backlogDelay()),
                    millis(env, "LEDGERFLOW_SWEEP_BACKOFF_BASE_MS", d.backoffBase()),
                    millis(env, "LEDGERFLOW_SWEEP_BACKOFF_MAX_MS", d.backoffMax()),
                    millis(env, "LEDGERFLOW_SWEEP_SHUTDOWN_MS", d.shutdownTimeout()),
                    new RecoverySweep.Limits(
                            intValue(env, "LEDGERFLOW_SWEEP_TENANT_BATCH", l.tenantBatch()),
                            intValue(env, "LEDGERFLOW_SWEEP_PAGE_SIZE", l.pageSize()),
                            intValue(env, "LEDGERFLOW_SWEEP_MAX_ROUNDS", l.maxRounds()),
                            intValue(env, "LEDGERFLOW_SWEEP_FAILURE_REPORT_LIMIT", l.failureReportLimit())));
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
                    env.getOrDefault("LEDGERFLOW_SWEEPER_NAME", "sweeper-" + ProcessHandle.current().pid()),
                    settings, database);
        }

        @Override
        public String toString() {           // never print the password, nor one embedded in the URL
            return "Config[jdbcUrl=" + LogSafety.safe(jdbcUrl) + ", dbUser=" + dbUser + ", name=" + name
                    + ", settings=" + settings + ", database=" + database + "]";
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

    /** One loop iteration's result, for the schedule. */
    enum PassOutcome { RAN_IDLE, RAN_MORE_WORK, SKIPPED_LOCKED, FAILED }

    /** Test hook, called at the start of every pass attempt on the sweeper thread. */
    @FunctionalInterface
    interface Faults {
        Faults NONE = pass -> {
        };

        void beforePass(long attempt);
    }

    private final Config config;
    private final HikariDataSource dataSource;
    private final RecoverySweep sweep;
    private final SweeperStats stats = new SweeperStats();
    private final Faults faults;
    private final CountDownLatch stopRequested = new CountDownLatch(1);
    private final CountDownLatch attention = new CountDownLatch(1);
    private final AtomicReference<Failure> failure = new AtomicReference<>();
    private final AtomicInteger consecutiveFailures = new AtomicInteger();
    private volatile Thread thread;
    private boolean closed;                                  // guarded by this
    private volatile Runnable beat = () -> {
    };
    private volatile java.util.function.BiConsumer<PassOutcome, Long> passObserver = (outcome, nanos) -> {
    };

    private static void safely(Runnable hook) {
        try {
            hook.run();
        } catch (RuntimeException ignored) {
            // observing must not affect the sweep
        }
    }

    /**
     * Exposes this sweeper's metrics and health (Stage 3D.0, ADR-0027). Call once, after {@link #start}.
     *
     * <p>Semantics. A <em>pass</em> is one attempt to take the sweep lock and evaluate pending payments. {@code
     * passes_total{outcome}}: {@code ran} (held the lock), {@code skipped_locked} (another sweeper held it: normal when
     * sweepers are replicated), {@code failed} (the pass failed as a whole). {@code payments_total{result}}:
     * {@code examined} payments looked at, {@code evaluated} whose evaluation committed (any outcome, including
     * "unchanged"), {@code failed} individual payment failures. {@code last_pass_more_work} is 1 when the last pass
     * stopped at its limits with work remaining: a bounded observation of backlog, not a count of it.
     */
    public void bindMetrics(OpsRuntime ops) {
        io.micrometer.core.instrument.MeterRegistry r = ops.registry();
        SweeperSettings s = config.settings();
        Duration silence = (s.interval().compareTo(s.backoffMax()) > 0 ? s.interval() : s.backoffMax()).plus(OpsGrace.get());
        OpsHealth.Loop loop = ops.loop("sweeper", silence);
        beat = loop::beat;
        ops.health().thread("sweeper", () -> thread != null && thread.isAlive() && failure.get() == null);
        java.util.Map<PassOutcome, io.micrometer.core.instrument.Timer> timers = new java.util.EnumMap<>(PassOutcome.class);
        for (PassOutcome o : PassOutcome.values()) {
            timers.put(o, ops.timer("ledgerflow.sweeper.pass.seconds",
                    io.micrometer.core.instrument.Tags.of("outcome", o.name().toLowerCase(java.util.Locale.ROOT)),
                    "Duration of one sweep attempt, including taking the lock and every payment's transaction"));
        }
        passObserver = (outcome, nanos) -> timers.get(outcome).record(nanos, java.util.concurrent.TimeUnit.NANOSECONDS);
        pass(r, "ran", stats.passes);
        pass(r, "skipped_locked", stats.skippedPasses);
        pass(r, "failed", stats.failedPasses);
        payments(r, "examined", stats.examined);
        payments(r, "evaluated", stats.evaluated);
        payments(r, "failed", stats.paymentFailures);
        io.micrometer.core.instrument.Gauge.builder("ledgerflow.sweeper.last.pass.examined", stats,
                st -> st.lastPass() == null ? Double.NaN : st.lastPass().examined())
                .description("Payments examined by the last pass that ran; NaN before the first").register(r);
        io.micrometer.core.instrument.Gauge.builder("ledgerflow.sweeper.last.pass.more.work", stats,
                st -> st.lastPass() == null ? Double.NaN : st.lastPass().moreWork() ? 1 : 0)
                .description("1 if the last pass stopped at its limits with pending work remaining").register(r);
        io.micrometer.core.instrument.Gauge.builder("ledgerflow.sweeper.last.pass.seconds", stats,
                st -> st.lastPass() == null ? Double.NaN : st.lastPass().elapsed().toMillis() / 1000.0)
                .description("Duration of the last pass that ran; NaN before the first").register(r);
        ops.bindPool(dataSource);
        ops.probeDatabase(config.jdbcUrl(), config.dbUser(), config.dbPassword(), Duration.ofSeconds(10));
    }

    private void pass(io.micrometer.core.instrument.MeterRegistry r, String outcome, java.util.concurrent.atomic.AtomicLong v) {
        io.micrometer.core.instrument.FunctionCounter.builder("ledgerflow.sweeper.passes", v, java.util.concurrent.atomic.AtomicLong::get)
                .tag("outcome", outcome).description("Sweep attempts by outcome").register(r);
    }

    private void payments(io.micrometer.core.instrument.MeterRegistry r, String result, java.util.concurrent.atomic.AtomicLong v) {
        io.micrometer.core.instrument.FunctionCounter.builder("ledgerflow.sweeper.payments", v, java.util.concurrent.atomic.AtomicLong::get)
                .tag("result", result).description("Payments handled by sweep passes").register(r);
    }

    private RecoverySweeper(Config config, HikariDataSource dataSource, RecoverySweep sweep, Faults faults) {
        this.config = config;
        this.dataSource = dataSource;
        this.sweep = sweep;
        this.faults = faults;
    }

    /** Two connections, as the configured (runtime) role: one holds the sweep lock, one does the work. */
    static HikariDataSource dataSource(Config config) {
        DatabaseSettings db = config.database();
        HikariConfig pool = new HikariConfig();
        pool.setJdbcUrl(config.jdbcUrl());
        pool.setUsername(config.dbUser());
        pool.setPassword(config.dbPassword());
        pool.setMaximumPoolSize(2);
        pool.setMinimumIdle(1);
        pool.setConnectionTimeout(db.poolTimeout().toMillis());
        pool.setValidationTimeout(Math.max(250, db.poolTimeout().toMillis() / 2));
        pool.setPoolName("recovery-sweeper-" + config.name());
        // Strings only: the driver reads java.util.Properties.getProperty, which ignores any non-String value.
        pool.addDataSourceProperty("connectTimeout", Long.toString(db.connectTimeout().toSeconds()));
        pool.addDataSourceProperty("loginTimeout", Long.toString(db.connectTimeout().toSeconds()));
        pool.addDataSourceProperty("socketTimeout", Long.toString(db.socketTimeout().toSeconds()));
        pool.addDataSourceProperty("cancelSignalTimeout", Long.toString(db.connectTimeout().toSeconds()));
        pool.addDataSourceProperty("tcpKeepAlive", "true");
        pool.addDataSourceProperty("options", db.serverOptions());
        pool.addDataSourceProperty("ApplicationName", "ledgerflow-recovery-sweeper-" + config.name());
        return new HikariDataSource(pool);
    }

    /** Checks the database, then starts the sweeper thread. Never migrates; never touches Kafka. */
    public static RecoverySweeper start(Config config) {
        return start(config, Faults.NONE, true);
    }

    /** @param run false: do not start the thread (tests drive {@link #runOnce()} themselves) */
    static RecoverySweeper start(Config config, Faults faults, boolean run) {
        HikariDataSource ds = dataSource(config);
        try {
            JdbcClient jdbc = JdbcClient.create(ds);
            Boolean ready = jdbc.sql("""
                    SELECT to_regclass('public.payments') IS NOT NULL AND to_regclass('public.invoices') IS NOT NULL
                       AND to_regclass('public.tenants') IS NOT NULL""").query(Boolean.class).single();
            if (!ready) {
                throw new IllegalStateException("tables payments / invoices / tenants do not exist: apply the "
                        + "migrations first (the sweeper never migrates the database)");
            }
            RecoverySweep sweep = new RecoverySweep(new DataSourceTransactionManager(ds), jdbc, Clock.systemUTC(),
                    config.settings().limits());
            RecoverySweeper sweeper = new RecoverySweeper(config, ds, sweep, faults);
            if (run) {
                sweeper.thread = Thread.ofPlatform().name("recovery-sweeper-" + config.name()).start(sweeper::loop);
            }
            LOG.info("recovery sweeper {} started: {}", config.name(), config);
            return sweeper;
        } catch (RuntimeException e) {
            ds.close();
            throw e;
        }
    }

    public SweeperStats stats() {
        return stats;
    }

    public Optional<Failure> failure() {
        return Optional.ofNullable(failure.get());
    }

    /** The thread is alive, has not failed, and no stop was requested. */
    public boolean isHealthy() {
        Thread t = thread;
        return failure.get() == null && stopRequested.getCount() > 0 && t != null && t.isAlive();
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
            long attempt = 0;
            while (!stopping()) {
                faults.beforePass(++attempt);
                safely(() -> beat.run());                    // an idle round counts: idle is not hung
                long started = System.nanoTime();
                PassOutcome outcome = runOnce();
                long took = System.nanoTime() - started;
                safely(() -> passObserver.accept(outcome, took));
                Duration delay = switch (outcome) {
                    case RAN_MORE_WORK -> config.settings().backlogDelay();
                    case RAN_IDLE, SKIPPED_LOCKED -> config.settings().interval();
                    case FAILED -> config.settings().backoff(consecutiveFailures.get());
                };
                if (stopRequested.await(delay.toNanos(), TimeUnit.NANOSECONDS)) {
                    break;
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Throwable t) {                              // an Error, or a bug: unhealthy, never silent
            if (!stopping()) {
                Failure f = new Failure(LogSafety.describe(t));
                failure.compareAndSet(null, f);
                LOG.error("recovery sweeper {} is UNHEALTHY: its thread ended unexpectedly: {}", config.name(),
                        f.cause());
            }
        } finally {
            attention.countDown();
        }
    }

    /**
     * One guarded pass: take the sweep lock (or skip), run the pass, release the lock, log the structured report.
     * A pass that fails as a whole is logged and counted, never thrown. Package-private for tests.
     */
    PassOutcome runOnce() {
        Connection lock;
        try {
            lock = dataSource.getConnection();
        } catch (SQLException | RuntimeException e) {
            return failed(e);
        }
        boolean release = false;                             // true: the connection may go back to the pool
        try {
            if (!tryLock(lock)) {
                release = true;
                stats.skippedPasses.incrementAndGet();
                LOG.debug("sweep skipped: another sweeper holds the sweep lock");
                return PassOutcome.SKIPPED_LOCKED;
            }
            RecoverySweep.PassReport report;
            try {
                report = sweep.runPass(() -> !stopping());
            } finally {
                release = unlock(lock);
            }
            consecutiveFailures.set(0);
            stats.record(report);
            log(report);
            return report.moreWork() ? PassOutcome.RAN_MORE_WORK : PassOutcome.RAN_IDLE;
        } catch (SQLException | RuntimeException e) {
            return failed(e);
        } finally {
            if (release) {
                close(lock);
            } else {
                dataSource.evictConnection(lock);             // never reuse a session that may still hold the lock
            }
        }
    }

    private PassOutcome failed(Exception e) {
        int n = consecutiveFailures.incrementAndGet();
        stats.failedPasses.incrementAndGet();
        LOG.warn("sweep failed as a whole (consecutive failures={}; next attempt in {} ms): {}", n,
                config.settings().backoff(n).toMillis(), LogSafety.describe(e));
        return PassOutcome.FAILED;
    }

    private static boolean tryLock(Connection c) throws SQLException {
        try (PreparedStatement s = c.prepareStatement("SELECT pg_try_advisory_lock(?, ?)")) {
            s.setInt(1, LOCK_CLASS);
            s.setInt(2, LOCK_ID);
            try (ResultSet rs = s.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        }
    }

    /** True if the server confirmed the release; anything else means the connection must be evicted. */
    private static boolean unlock(Connection c) {
        try (PreparedStatement s = c.prepareStatement("SELECT pg_advisory_unlock(?, ?)")) {
            s.setInt(1, LOCK_CLASS);
            s.setInt(2, LOCK_ID);
            try (ResultSet rs = s.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        } catch (SQLException | RuntimeException e) {
            LOG.warn("sweep lock release not confirmed; evicting the connection: {}", LogSafety.describe(e));
            return false;
        }
    }

    private static void close(Connection c) {
        try {
            c.close();
        } catch (SQLException e) {
            LOG.debug("closing the sweep lock connection failed: {}", LogSafety.describe(e));
        }
    }

    private void log(RecoverySweep.PassReport r) {
        if (r.examined() == 0) {
            LOG.debug("sweep {}", r.toLogFields());
            return;
        }
        if (r.failures() == 0) {
            LOG.info("sweep {}", r.toLogFields());
            return;
        }
        LOG.warn("sweep {}", r.toLogFields());
        for (RecoverySweep.FailureReport f : r.failureSample()) {
            LOG.warn("sweep failure pass={} {}", r.pass(), f.toLogFields());
        }
        if (r.failures() > r.failureSample().size()) {
            LOG.warn("sweep failure pass={} omitted={} (failure report limit {})", r.pass(),
                    r.failures() - r.failureSample().size(), config.settings().limits().failureReportLimit());
        }
    }

    /**
     * Stops the thread (bounded), aborting the pool's connections if it is still blocked in the database, then
     * closes the pool. Idempotent.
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
                LOG.warn("{}: the sweeper thread is still busy after its shutdown wait; aborting its database "
                        + "connections", config.name());
                dataSource.close();                          // HikariCP aborts connections still in use
                if (!join(t, wait)) {
                    throw new IllegalStateException("recovery sweeper " + config.name()
                            + " did not stop: its thread is still running");
                }
            }
            LOG.info("recovery sweeper {} stopped: {}", config.name(), stats);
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
