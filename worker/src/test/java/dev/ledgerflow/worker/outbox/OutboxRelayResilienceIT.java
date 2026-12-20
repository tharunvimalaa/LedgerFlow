package dev.ledgerflow.worker.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.zaxxer.hikari.HikariDataSource;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceSubmission;
import dev.ledgerflow.events.EventType;
import dev.ledgerflow.persistence.OutboxRepository;
import dev.ledgerflow.persistence.OutboxRepository.Entry;
import dev.ledgerflow.persistence.OutboxRepository.Status;
import dev.ledgerflow.testsupport.DisposableDatabases;
import dev.ledgerflow.worker.outbox.OutboxPublisher.BatchReport;
import dev.ledgerflow.worker.outbox.PublisherFaults.Point;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Stage 2B, the relay's database bounds and shutdown (ADR-0014): every database call is bounded by a server or
 * driver timeout, shutdown terminates the publishing thread even while it is blocked in the database or the
 * database has stopped answering, a lost connection is replaced without losing a notification, and a shutdown is
 * never reported as successful while the thread is still running. Database faults come from a row lock held by
 * the test or from {@link TcpProxy}; no container is paused or stopped.
 */
class OutboxRelayResilienceIT extends WorkerTestSupport {

    Database db;
    TenantId tenant;
    final List<Connection> lockHolders = new ArrayList<>();

    @BeforeEach
    void setUp() {
        db = new Database();
        tenant = db.tenant();
    }

    @AfterEach
    void tearDown() throws SQLException {
        for (Connection c : lockHolders) {
            c.close();
        }
        db.close();
    }

    static OutboxRelay.Config config(String jdbcUrl, String name, PublisherSettings settings, DatabaseSettings database) {
        return new OutboxRelay.Config(jdbcUrl, "ledgerflow_runtime", RUNTIME_PASSWORD, KAFKA.getBootstrapServers(),
                name, settings, database);
    }

    /** One row per batch, a lease that expires within the test, and a 1 s shutdown wait per phase. */
    static PublisherSettings quick(int batch) {
        return new PublisherSettings(batch, Duration.ofSeconds(4), Duration.ofSeconds(1), Duration.ofSeconds(1),
                Duration.ofMillis(20), Duration.ofMillis(100), Duration.ofSeconds(1), Duration.ofSeconds(1));
    }

    /** Locks {@code eventId}'s row in a transaction of the test's own (superuser) session, left open. */
    void lockRow(UUID eventId) {
        try {
            Connection c = DriverManager.getConnection(jdbcUrl(db.name), POSTGRES.getUsername(), POSTGRES.getPassword());
            lockHolders.add(c);
            c.setAutoCommit(false);
            try (PreparedStatement st = c.prepareStatement("SELECT 1 FROM outbox WHERE event_id = ? FOR UPDATE")) {
                st.setObject(1, eventId);
                try (ResultSet rs = st.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                }
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    void releaseLocks() throws SQLException {
        for (Connection c : lockHolders) {
            c.rollback();
        }
    }

    static long sessionsWaitingOnALock(String applicationName) {
        return ADMIN.sql("SELECT count(*) FROM pg_stat_activity WHERE application_name = :a AND wait_event_type = 'Lock'")
                .param("a", applicationName).query(Long.class).single();
    }

    static Duration since(long startNanos) {
        return Duration.ofNanos(System.nanoTime() - startNanos);
    }

    /** Waits for the latch, ignoring interrupts (a thread that will not stop when asked). */
    static void awaitIgnoringInterrupts(CountDownLatch latch) {
        boolean interrupted = false;
        while (true) {
            try {
                if (latch.await(120, TimeUnit.SECONDS)) {
                    break;
                }
                throw new IllegalStateException("never released");
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    // ---- bounds ---------------------------------------------------------------------------------------------

    @Test
    void everyRelaySessionCarriesTheConfiguredServerAndDriverTimeouts() throws SQLException {
        DatabaseSettings bounds = new DatabaseSettings(Duration.ofSeconds(3), Duration.ofSeconds(7),
                Duration.ofSeconds(4), Duration.ofMillis(1500), Duration.ofSeconds(6), Duration.ofSeconds(2));
        OutboxRelay.Config c = config(jdbcUrl(db.name), "bounds", quick(10), bounds);
        try (HikariDataSource ds = OutboxRelay.dataSource(c)) {
            JdbcClient jdbc = JdbcClient.create(ds);
            assertThat(jdbc.sql("""
                    SELECT name || '=' || setting FROM pg_settings
                     WHERE name IN ('statement_timeout', 'lock_timeout', 'idle_in_transaction_session_timeout',
                                    'application_name', 'client_connection_check_interval')
                     ORDER BY name""").query(String.class).list())
                    .containsExactly("application_name=" + OutboxRelay.applicationName(c),
                            "client_connection_check_interval=1000",
                            "idle_in_transaction_session_timeout=6000", "lock_timeout=1500", "statement_timeout=4000");
            assertThat(jdbc.sql("SELECT current_user").query(String.class).single()).isEqualTo("ledgerflow_runtime");
            try (Connection conn = ds.getConnection()) {
                assertThat(conn.getNetworkTimeout()).as("driver socket timeout, ms").isEqualTo(7000);
            }
            assertThat(ds.getConnectionTimeout()).isEqualTo(2000);
            assertThat(ds.getMaximumPoolSize()).isEqualTo(2);
            // The server enforces them: a statement that would run longer is cancelled at statement_timeout.
            long started = System.nanoTime();
            assertThatThrownBy(() -> jdbc.sql("SELECT pg_sleep(30)").query(String.class).single())
                    .hasMessageContaining("statement timeout");
            assertThat(since(started)).isLessThan(Duration.ofSeconds(8));
        }
    }

    @Test
    void aLockWaitEndsAtLockTimeoutAndTheNotificationIsPublishedLater() throws SQLException {
        UUID first = db.notifications(tenant, 1).getFirst();
        DatabaseSettings bounds = new DatabaseSettings(Duration.ofSeconds(5), Duration.ofSeconds(30),
                Duration.ofSeconds(10), Duration.ofMillis(500), Duration.ofSeconds(15), Duration.ofSeconds(5));
        PublisherFaults lockBeforeMark = (point, claim) -> {
            if (point == Point.ACKNOWLEDGED) {
                lockRow(claim.eventId());
            }
        };
        try (HikariDataSource ds = OutboxRelay.dataSource(config(jdbcUrl(db.name), "locked", quick(1), bounds));
             OutboxPublisher p = new OutboxPublisher("locked", new OutboxRepository(JdbcClient.create(ds)),
                     producer(quick(1), KAFKA.getBootstrapServers()), quick(1), lockBeforeMark)) {
            long started = System.nanoTime();
            assertThat(p.publishBatch()).isEqualTo(new BatchReport(1, 0, 0, 0, 1));
            assertThat(since(started)).as("bounded by lock_timeout, not by the lock holder").isLessThan(Duration.ofSeconds(5));
        }
        releaseLocks();
        Entry leased = db.row(first);
        assertThat(leased.status()).isEqualTo(Status.PENDING);
        assertThat(leased.leaseToken()).as("never marked: left to its lease").isNotNull();
        db.awaitDatabaseTimePast(leased.leaseExpiresAt());
        try (OutboxPublisher p = publisher("after", db, healthy(10))) {
            assertThat(p.publishBatch().published()).isEqualTo(2);
        }
        assertThat(published(EventType.INVOICE_CREATED, tenant)).as("acknowledged twice: at least once").hasSize(2);
        assertThat(db.outbox.summary().pending()).isZero();
    }

    // ---- shutdown -------------------------------------------------------------------------------------------

    @Test
    void shutdownAbortsADatabaseCallThatWouldOtherwiseBlockForAMinute() throws Exception {
        db.notifications(tenant, 1);
        DatabaseSettings patient = new DatabaseSettings(Duration.ofSeconds(5), Duration.ofSeconds(120),
                Duration.ofSeconds(90), Duration.ofSeconds(60), Duration.ofSeconds(100), Duration.ofSeconds(5));
        OutboxRelay.Config c = config(jdbcUrl(db.name), "patient", quick(1), patient);
        AtomicBoolean once = new AtomicBoolean();
        PublisherFaults lockBeforeMark = (point, claim) -> {
            if (point == Point.ACKNOWLEDGED && once.compareAndSet(false, true)) {
                lockRow(claim.eventId());
            }
        };
        OutboxRelay relay = OutboxRelay.start(c, lockBeforeMark);
        awaitCondition("the publisher waits on the row lock", Duration.ofSeconds(30),
                () -> sessionsWaitingOnALock(OutboxRelay.applicationName(c)) == 1);

        Logger relayLog = (Logger) LoggerFactory.getLogger(OutboxRelay.class);
        ListAppender<ILoggingEvent> captured = new ListAppender<>();
        captured.start();
        relayLog.addAppender(captured);
        long started = System.nanoTime();
        try {
            relay.close();                               // must not throw: the thread did terminate
        } finally {
            relayLog.detachAppender(captured);
        }
        Duration took = since(started);
        assertThat(captured.list).as("the publisher's own wait was not enough: the relay aborted its connections")
                .anyMatch(e -> e.getFormattedMessage().contains("aborting its database connections"));
        assertThat(relay.isRunning()).isFalse();
        // 1 s wait + interrupt + 1 s wait, abort, 1 s wait, producer close: far below the 60 s lock_timeout.
        assertThat(took).isLessThan(Duration.ofSeconds(12));
        // The server notices the aborted client (client_connection_check_interval) and cancels its lock wait,
        // so the abandoned UPDATE never runs later.
        awaitCondition("server cancelled the abandoned lock wait", Duration.ofSeconds(15),
                () -> sessionsWaitingOnALock(OutboxRelay.applicationName(c)) == 0);
        releaseLocks();
        assertThat(db.outbox.summary().pending()).as("nothing lost: unmarked rows stay PENDING").isEqualTo(2);
    }

    @Test
    void aDatabaseThatStopsAnsweringIsBoundedBySocketTimeoutAndShutdownStillTerminates() throws IOException {
        db.notifications(tenant, 1);
        DatabaseSettings fast = new DatabaseSettings(Duration.ofSeconds(1), Duration.ofSeconds(2), Duration.ofSeconds(1),
                Duration.ofMillis(500), Duration.ofSeconds(5), Duration.ofMillis(1500));
        try (TcpProxy proxy = new TcpProxy(POSTGRES.getHost(), POSTGRES.getMappedPort(5432))) {
            OutboxRelay.Config c = config(proxyUrl(proxy, db.name), "frozen",
                    quick(10), fast);
            OutboxRelay relay = OutboxRelay.start(c);
            awaitCondition("drained", Duration.ofSeconds(30), () -> db.outbox.summary().pending() == 0);

            proxy.freeze();
            awaitCondition("a relay call waits for an answer", Duration.ofSeconds(10), () -> proxy.heldWhileFrozen() > 0);
            long failed = relay.stats().failedBatches();
            awaitCondition("the socket timeout ended the call", Duration.ofSeconds(15),
                    () -> relay.stats().failedBatches() > failed);
            assertThat(relay.isRunning()).as("a failed batch does not stop the loop").isTrue();

            long started = System.nanoTime();
            relay.close();
            assertThat(relay.isRunning()).isFalse();
            assertThat(since(started)).isLessThan(Duration.ofSeconds(20));
            proxy.thaw();
        }
    }

    @Test
    void aLostConnectionIsReplacedAndEveryNotificationStillGoesOut() throws IOException {
        List<UUID> before = db.notifications(tenant, 2);
        DatabaseSettings fast = new DatabaseSettings(Duration.ofSeconds(1), Duration.ofSeconds(2), Duration.ofSeconds(1),
                Duration.ofMillis(500), Duration.ofSeconds(5), Duration.ofMillis(1500));
        try (TcpProxy proxy = new TcpProxy(POSTGRES.getHost(), POSTGRES.getMappedPort(5432));
             OutboxRelay relay = OutboxRelay.start(config(proxyUrl(proxy, db.name),
                     "cut", quick(10), fast))) {
            awaitCondition("first rows published", Duration.ofSeconds(30), () -> db.outbox.summary().pending() == 0);
            long connectionsBefore = proxy.accepted();
            assertThat(proxy.cut()).as("open connections closed").isPositive();
            for (int i = 0; i < 3; i++) {
                db.issuing.issue(new InvoiceSubmission(tenant, "billing", "inv-after-cut-" + i, usd(10), T0, null));
            }
            awaitCondition("rows written after the cut published", Duration.ofSeconds(60),
                    () -> db.outbox.summary().pending() == 0);
            assertThat(proxy.accepted()).as("the pool opened new connections").isGreaterThan(connectionsBefore);
            assertThat(relay.isRunning()).isTrue();
        }
        List<Entry> rows = db.outbox.findByTenant(tenant);
        assertThat(rows).hasSize(before.size() + 3).allSatisfy(r -> assertThat(r.status()).isEqualTo(Status.PUBLISHED));
    }

    @Test
    void closeNeverReportsSuccessWhileThePublisherThreadIsStillRunning() {
        db.notifications(tenant, 1);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        PublisherFaults stuck = (point, claim) -> {
            if (point == Point.CLAIMED) {
                entered.countDown();
                awaitIgnoringInterrupts(release);
            }
        };
        OutboxPublisher p = publisher("stuck", db, quick(10), stuck);
        p.start();
        try {
            assertThat(entered.await(30, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(p::close).isInstanceOf(IllegalStateException.class).hasMessageContaining("still running");
            assertThat(p.isRunning()).isTrue();
            assertThatThrownBy(p::close).as("a second close re-checks").isInstanceOf(IllegalStateException.class);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        } finally {
            release.countDown();
        }
        awaitCondition("thread ended once released", Duration.ofSeconds(30), () -> !p.isRunning());
        p.close();                                       // now it really has stopped
        assertThat(db.outbox.summary().pending()).as("nothing lost").isEqualTo(2);
    }

    @Test
    void theRelayTooRefusesToReportACleanShutdownWhileItsThreadRuns() {
        db.notifications(tenant, 1);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean once = new AtomicBoolean();
        PublisherFaults stuck = (point, claim) -> {
            if (point == Point.CLAIMED && once.compareAndSet(false, true)) {
                entered.countDown();
                awaitIgnoringInterrupts(release);
            }
        };
        OutboxRelay relay = OutboxRelay.start(config(jdbcUrl(db.name), "stuck-relay", quick(10),
                DatabaseSettings.defaults()), stuck);
        try {
            assertThat(entered.await(30, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(relay::close).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("still running");
            assertThat(relay.isRunning()).isTrue();
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        } finally {
            release.countDown();
        }
        awaitCondition("thread ended once released", Duration.ofSeconds(30), () -> !relay.isRunning());
        assertThat(db.outbox.summary().pending()).as("nothing lost").isEqualTo(2);
    }

    // ---- logs -----------------------------------------------------------------------------------------------

    @Test
    void retryAndFailureLogsCarryNeitherCredentialsNorPayloads() throws Exception {
        List<UUID> ids = db.notifications(tenant, 2);
        List<String> payloads = ids.stream().map(db::row).map(Entry::payload)
                .flatMap(b -> java.util.stream.Stream.of(new String(b, StandardCharsets.UTF_8), HexFormat.of().formatHex(b)))
                .toList();
        Logger root = (Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
        ListAppender<ILoggingEvent> captured = new ListAppender<>();
        captured.start();
        root.addAppender(captured);
        try {
            // 1. Kafka unreachable: every row is retried with a logged reason.
            String nowhere;
            try (ServerSocket s = new ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress())) {
                nowhere = "127.0.0.1:" + s.getLocalPort();
            }
            PublisherSettings down = settings(50, Duration.ofSeconds(5), Duration.ofMillis(500), Duration.ofSeconds(1));
            try (OutboxPublisher p = new OutboxPublisher("down", db.outbox, producer(down, nowhere), down)) {
                assertThat(p.publishBatch().retried()).isEqualTo(4);
            }
            // 2. A relay with credentials, whose marks fail on a lock timeout: database failures are logged.
            db.awaitDatabaseTimePast(ids.stream().map(db::row).map(Entry::nextAttemptAt)
                    .max(java.util.Comparator.naturalOrder()).orElseThrow());
            DatabaseSettings bounds = new DatabaseSettings(Duration.ofSeconds(5), Duration.ofSeconds(30),
                    Duration.ofSeconds(10), Duration.ofMillis(300), Duration.ofSeconds(15), Duration.ofSeconds(5));
            AtomicBoolean once = new AtomicBoolean();
            OutboxRelay relay = OutboxRelay.start(config(jdbcUrl(db.name), "logs", quick(1), bounds), (point, claim) -> {
                if (point == Point.ACKNOWLEDGED && once.compareAndSet(false, true)) {
                    lockRow(claim.eventId());
                }
            });
            awaitCondition("a mark failed", Duration.ofSeconds(30), () -> relay.stats().unrecorded() > 0);
            relay.close();
            releaseLocks();
        } finally {
            root.detachAppender(captured);
        }

        List<String> lines = new ArrayList<>();
        for (ILoggingEvent e : captured.list) {
            lines.add(e.getLoggerName() + " " + e.getFormattedMessage());
            for (var t = e.getThrowableProxy(); t != null; t = t.getCause()) {
                lines.add(t.getClassName() + ": " + t.getMessage());
            }
        }
        assertThat(lines).as("the scenarios were logged").anyMatch(l -> l.contains("not published (attempt 1)"))
                .anyMatch(l -> l.contains("cannot mark published") && l.contains("lock timeout"))
                .anyMatch(l -> l.contains("outbox relay logs started"));
        assertThat(lines).noneMatch(l -> l.contains(RUNTIME_PASSWORD))
                .noneMatch(l -> l.contains(MIGRATOR_PASSWORD))
                .noneMatch(l -> l.contains("payload_sha256"))
                .noneMatch(l -> l.contains("Detail:"))
                .noneMatch(l -> payloads.stream().anyMatch(l::contains));
        // The same holds for what is stored as the reason.
        for (UUID id : ids) {
            String error = db.row(id).lastError();
            if (error != null) {
                assertThat(error).doesNotContain("payload_sha256").doesNotContain(RUNTIME_PASSWORD)
                        .hasSizeLessThanOrEqualTo(LogSafety.MAX_LENGTH);
            }
        }
    }

    /** A fault-injecting proxy's URL, registered with and checked by the isolation guard (it forwards to POSTGRES). */
    private static String proxyUrl(TcpProxy proxy, String database) {
        DisposableDatabases.registerForwarder(proxy.port(), POSTGRES.getMappedPort(5432));
        return DisposableDatabases.requireDisposable("relay via proxy",
                "jdbc:postgresql://127.0.0.1:" + proxy.port() + "/" + database);
    }
}
