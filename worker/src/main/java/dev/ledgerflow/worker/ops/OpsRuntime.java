package dev.ledgerflow.worker.ops;

import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;
import dev.ledgerflow.persistence.CommittedEffects;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics;
import io.micrometer.core.instrument.binder.system.FileDescriptorMetrics;
import io.micrometer.core.instrument.binder.system.ProcessorMetrics;
import io.micrometer.core.instrument.binder.system.UptimeMetrics;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.EnumMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The observability of one worker process (Stage 3D.0, ADR-0027): a Micrometer Prometheus registry, the health model
 * and, when configured, the operations endpoint. Every worker's {@code main} creates one, hands it to the component it
 * starts, and closes it last. A component works the same with none (tests construct components without one).
 *
 * <p>Cardinality is bounded by construction. The only tags are the component (one value per process), fixed
 * vocabularies (outcome, effect, state, dependency, loop) and nothing derived from data: never a tenant, payment or
 * invoice identifier, a reference, a replica or pool name (the scraper's {@code instance} label separates replicas) or
 * an exception message. Every duration is a fixed-bucket histogram. Counters are per process and restart at zero when
 * the process does, which Prometheus' {@code rate()} and {@code increase()} handle; they are operational signals, never
 * a source for money: PostgreSQL is the only authoritative record.
 *
 * <p>Failure isolation: registration and scrape code never run inside financial processing; a counter increment is a
 * non-blocking atomic add, and every probe runs on its own daemon thread with its own timeouts.
 */
public final class OpsRuntime implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(OpsRuntime.class);

    /** Duration buckets used by every timer: fixed, so the series count is fixed. */
    static final Duration[] BUCKETS = {Duration.ofMillis(5), Duration.ofMillis(10), Duration.ofMillis(25),
            Duration.ofMillis(50), Duration.ofMillis(100), Duration.ofMillis(250), Duration.ofMillis(500),
            Duration.ofSeconds(1), Duration.ofMillis(2500), Duration.ofSeconds(5), Duration.ofSeconds(10),
            Duration.ofSeconds(30)};

    private final String component;
    private final PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    private final OpsHealth health = new OpsHealth();
    private final ScheduledExecutorService probes = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "ops-probe");
        t.setDaemon(true);
        return t;
    });
    private final JvmGcMetrics gc = new JvmGcMetrics();
    private final java.util.List<AutoCloseable> closeables = new java.util.concurrent.CopyOnWriteArrayList<>();
    private volatile OpsServer server;

    private OpsRuntime(String component) {
        this.component = component;
        registry.config().commonTags("component", component);
        new JvmMemoryMetrics().bindTo(registry);
        new JvmThreadMetrics().bindTo(registry);
        new ProcessorMetrics().bindTo(registry);
        new UptimeMetrics().bindTo(registry);
        new FileDescriptorMetrics().bindTo(registry);
        gc.bindTo(registry);
        Gauge.builder("ledgerflow.health.live", () -> health.live().ok() ? 1 : 0)
                .description("1 while every work loop of this process is progressing (restart signal)").register(registry);
        Gauge.builder("ledgerflow.health.ready", () -> health.ready().ok() ? 1 : 0)
                .description("1 while this process can do useful work (no dependency currently failing)").register(registry);
    }

    /** A runtime with a registry and a health model and no HTTP endpoint (tests; or when no port is configured). */
    public static OpsRuntime create(String component) {
        return new OpsRuntime(component);
    }

    /**
     * Reads {@code LEDGERFLOW_OPS_PORT} (unset, blank or 0: no endpoint) and {@code LEDGERFLOW_OPS_BIND} (default
     * 127.0.0.1) and starts the endpoint if a port is configured.
     *
     * <p>Never throws: observability must not prevent financial processing. An invalid port or a port that cannot be
     * bound is logged as one warning and the process runs without an endpoint (its container healthcheck then fails,
     * which is how an operator notices); metrics and health are still tracked in memory.
     */
    public static OpsRuntime fromEnvironment(String component, Map<String, String> env) {
        OpsRuntime runtime = new OpsRuntime(component);
        String raw = env.get("LEDGERFLOW_OPS_PORT");
        if (raw == null || raw.isBlank() || raw.strip().equals("0")) {
            return runtime;
        }
        try {
            int port = Integer.parseInt(raw.strip());
            if (port < 1 || port > 65535) {
                throw new NumberFormatException("out of range");
            }
            runtime.serve(env.getOrDefault("LEDGERFLOW_OPS_BIND", "127.0.0.1"), port);
        } catch (NumberFormatException e) {
            LOG.warn("{}: LEDGERFLOW_OPS_PORT must be a port number from 1 to 65535; running without the operations endpoint",
                    component);
        } catch (IOException | RuntimeException e) {
            LOG.warn("{}: cannot start the operations endpoint ({}); running without it", component,
                    e.getClass().getSimpleName());
        }
        return runtime;
    }

    /** Starts the endpoint. {@code port} 0 picks a free port (tests); see {@link #port()}. */
    public void serve(String bind, int port) throws IOException {
        server = new OpsServer(bind, port, registry::scrape, health);
    }

    /** The endpoint's port; -1 if none is running. */
    public int port() {
        OpsServer s = server;
        return s == null ? -1 : s.port();
    }

    public PrometheusMeterRegistry registry() {
        return registry;
    }

    public OpsHealth health() {
        return health;
    }

    public String component() {
        return component;
    }

    /** Prometheus text exposition of everything registered. */
    public String scrape() {
        return registry.scrape();
    }

    /** A work loop with its heartbeat exposed as {@code ledgerflow_loop_heartbeat_age_seconds{loop}}. */
    public OpsHealth.Loop loop(String name, Duration maxSilence) {
        OpsHealth.Loop loop = health.loop(name, maxSilence);
        Gauge.builder("ledgerflow.loop.heartbeat.age.seconds", () -> loop.silence().toMillis() / 1000.0)
                .tag("loop", name)
                .description("Seconds since this loop last went round (idle rounds count). Not a latency.")
                .register(registry);
        return loop;
    }

    /**
     * Counts what this process commits ({@link CommittedEffects}) as
     * {@code ledgerflow_financial_effects_committed_total{effect}}. All three series exist from the start at zero:
     * a worker that has committed nothing is distinguishable from a worker that is not exporting.
     */
    public void bindCommittedEffects() {
        Map<CommittedEffects.Effect, Counter> counters = new EnumMap<>(CommittedEffects.Effect.class);
        for (CommittedEffects.Effect e : CommittedEffects.Effect.values()) {
            counters.put(e, Counter.builder("ledgerflow.financial.effects.committed").tag("effect", e.name().toLowerCase(java.util.Locale.ROOT))
                    .description("Financial effects whose transaction COMMITTED in this process (journal posted). "
                            + "Counts only; amounts are never derived from metrics.").register(registry));
        }
        CommittedEffects.install(effect -> counters.get(effect).increment());
    }

    /** The connection pool's utilisation, from HikariCP's own MXBean (no extra query). One pool per process. */
    public void bindPool(HikariDataSource pool) {
        for (String state : new String[]{"active", "idle", "total", "max", "waiting"}) {
            Gauge.builder("ledgerflow.db.pool.connections", () -> {
                HikariPoolMXBean bean = pool.getHikariPoolMXBean();
                if (bean == null) {
                    return Double.NaN;                       // not started or closed: unknown, not zero
                }
                return switch (state) {
                    case "active" -> bean.getActiveConnections();
                    case "idle" -> bean.getIdleConnections();
                    case "total" -> bean.getTotalConnections();
                    case "waiting" -> bean.getThreadsAwaitingConnection();
                    default -> pool.getMaximumPoolSize();
                };
            }).tag("state", state)
                    .description("Database pool connections; 'waiting' is threads blocked for a connection").register(registry);
        }
        Gauge.builder("ledgerflow.db.pool.utilization.ratio", () -> {
            HikariPoolMXBean bean = pool.getHikariPoolMXBean();
            return bean == null || pool.getMaximumPoolSize() == 0 ? Double.NaN
                    : (double) bean.getActiveConnections() / pool.getMaximumPoolSize();
        }).description("Connections in use divided by the pool maximum (0 to 1)").register(registry);
    }

    /** One run of a probe: succeeds or throws. */
    @FunctionalInterface
    public interface Check {
        void run() throws Exception;
    }

    /**
     * Probes a dependency now and then every {@code interval}, off the work threads. The outcome feeds readiness
     * ({@link OpsHealth.Dependency}) and {@code ledgerflow_dependency_up{dependency}} (1, 0, or NaN while never observed or
     * stale) and {@code ledgerflow_dependency_last_success_age_seconds{dependency}}. A probe is a tiny bounded
     * call (one {@code SELECT 1} on its own connection; one cluster description): never a scan, never a write.
     */
    public OpsHealth.Dependency probe(String dependency, Duration interval, Check check) {
        // Fresh for a few probe intervals plus a probe's own worst case (its timeouts are 3 s), so one slow probe does not
        // flap readiness but a hung or stopped probe does not leave the process ready.
        OpsHealth.Dependency dep = health.dependency(dependency, interval.multipliedBy(3).plusSeconds(10));
        Gauge.builder("ledgerflow.dependency.up", () -> switch (dep.effective()) {
            case UP -> 1.0;
            case DOWN -> 0.0;
            case UNKNOWN, STALE -> Double.NaN;
        }).tag("dependency", dependency)
                .description("1 if the latest probe succeeded, 0 if it failed, NaN before the first probe").register(registry);
        Gauge.builder("ledgerflow.dependency.last.success.age.seconds", dep::lastSuccessAgeSeconds)
                .tag("dependency", dependency)
                .description("Seconds since the last successful probe; NaN if there never was one").register(registry);
        Timer ok = timer("ledgerflow.dependency.probe.seconds", Tags.of("dependency", dependency, "outcome", "success"),
                "Duration of one dependency probe");
        Timer failed = timer("ledgerflow.dependency.probe.seconds", Tags.of("dependency", dependency, "outcome", "failure"),
                "Duration of one dependency probe");
        probes.scheduleWithFixedDelay(() -> {
            long start = System.nanoTime();
            try {
                check.run();
                ok.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
                dep.up();
            } catch (Throwable t) {
                failed.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
                String category = classify(t);
                if (dep.state() != OpsHealth.State.DOWN) {
                    LOG.warn("{}: dependency {} is not reachable ({})", component, dependency, category);
                }
                dep.down(category);
            }
        }, 0, interval.toMillis(), TimeUnit.MILLISECONDS);
        return dep;
    }

    /** Probes PostgreSQL with {@code SELECT 1} on a short-lived connection of its own (not the work pool). */
    public OpsHealth.Dependency probeDatabase(String jdbcUrl, String user, String password, Duration interval) {
        return probe("postgres", interval, () -> {
            Properties p = new Properties();
            p.setProperty("user", user);
            p.setProperty("password", password);
            p.setProperty("connectTimeout", "3");
            p.setProperty("loginTimeout", "3");
            p.setProperty("socketTimeout", "3");
            p.setProperty("ApplicationName", "ledgerflow-ops-probe");
            try (Connection c = DriverManager.getConnection(jdbcUrl, p); Statement s = c.createStatement()) {
                s.setQueryTimeout(3);
                s.execute("SELECT 1");
            }
        });
    }

    /** Probes Kafka by describing the cluster (one metadata round trip) with an admin client of its own. */
    public OpsHealth.Dependency probeKafka(String bootstrap, Duration interval) {
        KafkaCheck check = new KafkaCheck(bootstrap);
        closeables.add(check);
        return probe("kafka", interval, check);
    }

    private static final class KafkaCheck implements Check, AutoCloseable {
        private final String bootstrap;
        private Admin admin;

        KafkaCheck(String bootstrap) {
            this.bootstrap = bootstrap;
        }

        @Override
        public synchronized void run() throws Exception {
            try {
                if (admin == null) {
                    admin = Admin.create(Map.of("bootstrap.servers", bootstrap, "client.id", "ledgerflow-ops-probe",
                            "request.timeout.ms", "3000", "default.api.timeout.ms", "3000",
                            "socket.connection.setup.timeout.ms", "3000"));
                }
                admin.describeCluster().nodes().get(3, TimeUnit.SECONDS);
            } catch (Exception e) {
                closeAdmin();                               // the next round builds a fresh client
                throw e;
            }
        }

        private void closeAdmin() {
            if (admin != null) {
                try {
                    admin.close(Duration.ofSeconds(1));
                } catch (RuntimeException ignored) {
                    // the probe is already reporting a failure
                }
                admin = null;
            }
        }

        @Override
        public synchronized void close() {
            closeAdmin();
        }
    }

    /** A fixed vocabulary for a failed probe; the exception text (which may carry a host name or SQL state) is dropped. */
    public static String classify(Throwable t) {
        for (Throwable c = t; c != null; c = c.getCause()) {
            if (c instanceof TimeoutException || c instanceof java.net.SocketTimeoutException
                    || c instanceof java.util.concurrent.TimeoutException) {
                return "timeout";
            }
            if (c instanceof java.net.ConnectException) {
                return "refused";
            }
            if (c instanceof java.net.UnknownHostException) {
                return "unresolvable";
            }
            if (c instanceof SQLException sql && sql.getSQLState() != null) {
                String st = sql.getSQLState();
                if (st.startsWith("28")) {
                    return "authentication";
                }
                if (st.startsWith("08")) {
                    return "connection";
                }
            }
        }
        return "unavailable";
    }

    /** A timer with the shared fixed buckets (so its series count never grows with data). */
    public Timer timer(String name, Tags tags, String description) {
        return Timer.builder(name).tags(tags).description(description).serviceLevelObjectives(BUCKETS)
                .register(registry);
    }

    @Override
    public void close() {
        health.stopping();
        probes.shutdownNow();
        OpsServer s = server;
        if (s != null) {
            s.close();
        }
        for (AutoCloseable c : closeables) {
            try {
                c.close();
            } catch (Exception ignored) {
                // closing a probe client must not mask the real shutdown
            }
        }
        gc.close();
        CommittedEffects.install(null);
        registry.close();
    }
}
