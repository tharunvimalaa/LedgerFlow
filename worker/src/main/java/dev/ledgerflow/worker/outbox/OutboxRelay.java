package dev.ledgerflow.worker.outbox;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import dev.ledgerflow.events.EventType;
import dev.ledgerflow.events.TopicProvisioner;
import dev.ledgerflow.persistence.OutboxRepository;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * A running outbox relay: one connection pool (at most two connections, as the runtime role), one producer and
 * one {@link OutboxPublisher}. Scale by running more relays: they share the table through leases. The relay
 * never migrates the database and never creates topics; it refuses to start if either is missing.
 *
 * <p>Every database operation is bounded ({@link DatabaseSettings}). {@link #close()} stops the publisher; if
 * its thread is still blocked in the database after the publisher's own bounded wait, the relay aborts the
 * pool's connections (which fails the blocked call) and waits again. It throws rather than report a clean
 * shutdown while the thread is still running.
 */
public final class OutboxRelay implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(OutboxRelay.class);

    /** Local defaults match infra/compose.yaml and api/application.yaml (disposable demo credentials). */
    public record Config(String jdbcUrl, String dbUser, String dbPassword, String kafkaBootstrap, String name,
                         PublisherSettings settings, DatabaseSettings database) {

        public Config(String jdbcUrl, String dbUser, String dbPassword, String kafkaBootstrap, String name,
                      PublisherSettings settings) {
            this(jdbcUrl, dbUser, dbPassword, kafkaBootstrap, name, settings, DatabaseSettings.defaults());
        }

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
            PublisherSettings d = PublisherSettings.defaults();
            PublisherSettings settings = new PublisherSettings(
                    intValue(env, "LEDGERFLOW_OUTBOX_BATCH_SIZE", d.batchSize()),
                    millis(env, "LEDGERFLOW_OUTBOX_LEASE_MS", d.lease()),
                    millis(env, "LEDGERFLOW_OUTBOX_MAX_BLOCK_MS", d.maxBlock()),
                    millis(env, "LEDGERFLOW_OUTBOX_DELIVERY_TIMEOUT_MS", d.deliveryTimeout()),
                    millis(env, "LEDGERFLOW_OUTBOX_IDLE_MS", d.idleDelay()),
                    millis(env, "LEDGERFLOW_OUTBOX_BACKOFF_BASE_MS", d.backoffBase()),
                    millis(env, "LEDGERFLOW_OUTBOX_BACKOFF_MAX_MS", d.backoffMax()),
                    millis(env, "LEDGERFLOW_OUTBOX_SHUTDOWN_MS", d.shutdownTimeout()));
            DatabaseSettings db = DatabaseSettings.defaults();
            DatabaseSettings database = new DatabaseSettings(
                    millis(env, "LEDGERFLOW_DB_CONNECT_TIMEOUT_MS", db.connectTimeout()),
                    millis(env, "LEDGERFLOW_DB_SOCKET_TIMEOUT_MS", db.socketTimeout()),
                    millis(env, "LEDGERFLOW_DB_STATEMENT_TIMEOUT_MS", db.statementTimeout()),
                    millis(env, "LEDGERFLOW_DB_LOCK_TIMEOUT_MS", db.lockTimeout()),
                    millis(env, "LEDGERFLOW_DB_IDLE_IN_TRANSACTION_TIMEOUT_MS", db.idleInTransactionTimeout()),
                    millis(env, "LEDGERFLOW_DB_POOL_TIMEOUT_MS", db.poolTimeout()));
            return new Config(
                    env.getOrDefault("LEDGERFLOW_DB_URL", "jdbc:postgresql://127.0.0.1:55432/ledgerflow"),
                    env.getOrDefault("LEDGERFLOW_DB_USER", "ledgerflow_runtime"),
                    env.getOrDefault("LEDGERFLOW_DB_PASSWORD", "ledgerflow-runtime-local-only"),
                    env.getOrDefault("LEDGERFLOW_KAFKA_BOOTSTRAP", "127.0.0.1:59092"),
                    env.getOrDefault("LEDGERFLOW_RELAY_NAME", "relay-" + ProcessHandle.current().pid()),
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
    private final OutboxPublisher publisher;
    private final OutboxRepository outbox;

    private OutboxRelay(Config config, HikariDataSource dataSource, OutboxRepository outbox, OutboxPublisher publisher) {
        this.config = config;
        this.dataSource = dataSource;
        this.outbox = outbox;
        this.publisher = publisher;
    }

    /**
     * The relay's pool: at most two connections, as the configured (runtime) role, every limit of
     * {@link DatabaseSettings} applied to every connection. Package-private for tests.
     */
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
        pool.setPoolName("outbox-relay-" + config.name());
        // Strings only: the driver reads java.util.Properties.getProperty, which ignores any non-String value.
        pool.addDataSourceProperty("connectTimeout", Long.toString(db.connectTimeout().toSeconds()));
        pool.addDataSourceProperty("loginTimeout", Long.toString(db.connectTimeout().toSeconds()));
        pool.addDataSourceProperty("socketTimeout", Long.toString(db.socketTimeout().toSeconds()));
        pool.addDataSourceProperty("cancelSignalTimeout", Long.toString(db.connectTimeout().toSeconds()));
        pool.addDataSourceProperty("tcpKeepAlive", "true");
        pool.addDataSourceProperty("options", db.serverOptions());
        pool.addDataSourceProperty("ApplicationName", applicationName(config));
        return new HikariDataSource(pool);
    }

    /** {@code application_name} of the relay's sessions, as seen in {@code pg_stat_activity}. */
    static String applicationName(Config config) {
        return "ledgerflow-outbox-relay-" + config.name();
    }

    public static OutboxRelay start(Config config) {
        return start(config, PublisherFaults.NONE);
    }

    static OutboxRelay start(Config config, PublisherFaults faults) {
        HikariDataSource ds = dataSource(config);
        try {
            JdbcClient jdbc = JdbcClient.create(ds);
            Boolean hasOutbox = jdbc.sql("SELECT to_regclass('public.outbox') IS NOT NULL").query(Boolean.class).single();
            if (!hasOutbox) {
                throw new IllegalStateException("table outbox does not exist: apply migration V6 first "
                        + "(the relay never migrates the database)");
            }
            try (Admin admin = Admin.create(Map.of("bootstrap.servers", config.kafkaBootstrap(),
                    "client.id", "outbox-relay-admin-" + config.name()))) {
                for (EventType type : EventType.values()) {
                    TopicProvisioner.verify(admin, type.topic());
                }
            }
            OutboxRepository outbox = new OutboxRepository(jdbc);
            OutboxPublisher publisher = new OutboxPublisher(config.name(), outbox, new KafkaProducer<>(
                    config.settings().producerConfig(config.kafkaBootstrap(), "outbox-relay-" + config.name())),
                    config.settings(), faults);
            publisher.start();
            LOG.info("outbox relay {} started: {}", config.name(), config);
            return new OutboxRelay(config, ds, outbox, publisher);
        } catch (RuntimeException e) {
            ds.close();
            throw e;
        }
    }

    public OutboxPublisher.Stats stats() {
        return publisher.stats();
    }

    public OutboxRepository.Summary summary() {
        return outbox.summary();
    }

    /** True while the publishing thread is alive. */
    public boolean isRunning() {
        return publisher.isRunning();
    }

    /**
     * Stops the publisher (bounded), aborting the pool's connections if its thread is still blocked in the
     * database, then closes the producer and the pool.
     *
     * @throws IllegalStateException if the publishing thread is still running at the end
     */
    @Override
    public void close() {
        try {
            if (!publisher.stop()) {
                LOG.warn("{}: publisher still blocked after its shutdown wait; aborting its database connections",
                        config.name());
                dataSource.close();                 // HikariCP aborts connections still in use
                publisher.awaitTermination(config.settings().shutdownTimeout());
            }
            publisher.close();                      // closes the producer; throws if the thread still runs
            LOG.info("outbox relay {} stopped: {}", config.name(), publisher.stats());
        } finally {
            dataSource.close();
        }
    }
}
