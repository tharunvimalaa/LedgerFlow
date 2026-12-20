package dev.ledgerflow.worker.sweeper;

import static dev.ledgerflow.worker.outbox.WorkerTestSupport.POSTGRES;
import static dev.ledgerflow.worker.outbox.WorkerTestSupport.RUNTIME_PASSWORD;
import static dev.ledgerflow.worker.outbox.WorkerTestSupport.T0;
import static dev.ledgerflow.worker.outbox.WorkerTestSupport.awaitCondition;
import static dev.ledgerflow.worker.outbox.WorkerTestSupport.jdbcUrl;
import static dev.ledgerflow.worker.outbox.WorkerTestSupport.usd;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceSubmission;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.persistence.BusinessPostingAudit;
import dev.ledgerflow.persistence.InvoiceIssuanceService;
import dev.ledgerflow.persistence.LedgerAudit;
import dev.ledgerflow.persistence.NotificationMode;
import dev.ledgerflow.persistence.PaymentIntake;
import dev.ledgerflow.persistence.ProcessingMode;
import dev.ledgerflow.persistence.RecoverySweep;
import dev.ledgerflow.worker.outbox.DatabaseSettings;
import dev.ledgerflow.worker.outbox.WorkerTestSupport;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/**
 * Stage 2C.1 (ADR-0016): the scheduled recovery sweeper against PostgreSQL. It has no Kafka configuration at all;
 * the shared Kafka container of the worker test JVM is never used here.
 */
class RecoverySweeperIT extends WorkerTestSupport {

    private static RecoverySweeper.Config config(Database db, SweeperSettings settings, DatabaseSettings database) {
        return new RecoverySweeper.Config(jdbcUrl(db.name), "ledgerflow_runtime", RUNTIME_PASSWORD,
                "it-" + db.name, settings, database);
    }

    private static SweeperSettings fast(Duration interval) {
        return new SweeperSettings(interval, Duration.ofMillis(20), Duration.ofMillis(100), Duration.ofMillis(400),
                Duration.ofSeconds(2), new RecoverySweep.Limits(10, 10, 2, 5));
    }

    private static JdbcClient admin(Database db) {
        return JdbcClient.create(new DriverManagerDataSource(jdbcUrl(db.name), POSTGRES.getUsername(),
                POSTGRES.getPassword()));
    }

    /** Asynchronously accepted payments with their invoice: PENDING_EVALUATION, notifications never published. */
    private static List<UUID> accepted(Database db, TenantId t, int n) {
        Clock clock = Clock.systemUTC();
        InvoiceIssuanceService issuing = new InvoiceIssuanceService(db.txm, db.jdbc, clock, NotificationMode.OUTBOX,
                ProcessingMode.ASYNCHRONOUS);
        PaymentIntake paying = new PaymentIntake(db.txm, db.jdbc, clock, NotificationMode.OUTBOX,
                ProcessingMode.ASYNCHRONOUS);
        List<UUID> ids = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            issuing.issue(new InvoiceSubmission(t, "billing", "inv-" + i, usd(1_000), T0, null));
            ids.add(paying.accept(PaymentSubmission.v1(t, "ledgersim", "evt-" + i, "pay-" + i,
                    InvoiceReference.qualified("billing", "inv-" + i), usd(1_000), T0.plusSeconds(i)))
                    .ingestion().paymentId());
        }
        return ids;
    }

    private static long pending(Database db) {
        return db.jdbc.sql("SELECT count(*) FROM payments WHERE reconciliation_state IN ('PENDING_EVALUATION', "
                + "'AWAITING_INVOICE')").query(Long.class).single();
    }

    private static String state(Database db, UUID paymentId) {
        return db.jdbc.sql("SELECT reconciliation_state FROM payments WHERE id = :id").param("id", paymentId)
                .query(String.class).single();
    }

    private static void auditsClean(Database db, TenantId t) {
        assertThat(new LedgerAudit(db.jdbc).run().nonZero()).isEmpty();
        assertThat(new BusinessPostingAudit(db.jdbc).run(t).nonZero()).isEmpty();
    }

    private static long advisoryLocksHeld(Database db) {
        return admin(db).sql("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND classid = :c AND objid = :o "
                        + "AND objsubid = 2 AND database = (SELECT oid FROM pg_database WHERE datname = :d)")
                .param("c", RecoverySweeper.LOCK_CLASS).param("o", RecoverySweeper.LOCK_ID).param("d", db.name)
                .query(Long.class).single();
    }

    @Test
    void theScheduledSweeperRecoversAcceptedWorkFromPostgresqlAloneWithoutABusyLoop() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            List<UUID> ids = accepted(db, t, 25);
            assertThat(db.outbox.summary().pending()).as("nothing was ever published").isEqualTo(50);
            Logger log = (Logger) LoggerFactory.getLogger(RecoverySweeper.class);
            ListAppender<ILoggingEvent> captured = new ListAppender<>();
            captured.start();
            log.addAppender(captured);
            try (RecoverySweeper sweeper = RecoverySweeper.start(config(db, fast(Duration.ofMillis(250)),
                    DatabaseSettings.defaults()))) {
                awaitCondition("the sweeper drains the backlog", Duration.ofSeconds(30), () -> pending(db) == 0);
                for (UUID id : ids) {
                    assertThat(state(db, id)).isEqualTo("RECONCILED");
                }
                long passesAfterDrain = sweeper.stats().passes();
                Thread.sleep(1_500);                                   // idle: one pass per interval, not a spin
                long idlePasses = sweeper.stats().passes() - passesAfterDrain;
                assertThat(idlePasses).as("idle passes in 1.5 s at a 250 ms interval").isBetween(2L, 8L);
                assertThat(sweeper.isHealthy()).isTrue();
                assertThat(sweeper.stats().evaluated()).isEqualTo(25);
                assertThat(sweeper.stats().paymentFailures()).isZero();
            } finally {
                log.detachAppender(captured);
            }
            assertThat(advisoryLocksHeld(db)).as("the sweep lock is released on close").isZero();
            assertThat(db.outbox.summary().pending()).as("the outbox is never touched").isEqualTo(50);
            List<String> lines = captured.list.stream().map(ILoggingEvent::getFormattedMessage).toList();
            assertThat(lines).anySatisfy(l -> assertThat(l).startsWith("sweep pass=").contains("examined=",
                    "outcomes={MATCHED=", "failures=0", "more_work="));
            assertThat(lines).noneMatch(l -> l.contains(RUNTIME_PASSWORD));
            auditsClean(db, t);
        }
    }

    @Test
    void aSweeperSkipsItsPassWhileAnotherHoldsTheSweepLock() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            accepted(db, t, 3);
            try (RecoverySweeper sweeper = RecoverySweeper.start(config(db, fast(Duration.ofSeconds(1)),
                    DatabaseSettings.defaults()), RecoverySweeper.Faults.NONE, false);
                 Connection other = DriverManager.getConnection(jdbcUrl(db.name), "ledgerflow_runtime",
                         RUNTIME_PASSWORD)) {
                try (PreparedStatement s = other.prepareStatement("SELECT pg_advisory_lock(?, ?)")) {
                    s.setInt(1, RecoverySweeper.LOCK_CLASS);
                    s.setInt(2, RecoverySweeper.LOCK_ID);
                    s.executeQuery().close();
                }
                assertThat(sweeper.runOnce()).isEqualTo(RecoverySweeper.PassOutcome.SKIPPED_LOCKED);
                assertThat(sweeper.runOnce()).isEqualTo(RecoverySweeper.PassOutcome.SKIPPED_LOCKED);
                assertThat(sweeper.stats().skippedPasses()).isEqualTo(2);
                assertThat(pending(db)).as("no overlapping pass ran").isEqualTo(3);
                try (Statement s = other.createStatement()) {
                    s.execute("SELECT pg_advisory_unlock_all()");
                }
                assertThat(sweeper.runOnce()).isEqualTo(RecoverySweeper.PassOutcome.RAN_IDLE);
                assertThat(pending(db)).isZero();
                assertThat(advisoryLocksHeld(db)).as("released after the pass").isZero();
            }
            auditsClean(db, t);
        }
    }

    @Test
    void aPassThatFailsAsAWholeBacksOffAndRecoversWhenTheDatabaseDoes() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            accepted(db, t, 5);
            admin(db).sql("REVOKE SELECT ON tenants FROM ledgerflow_runtime").update();
            try (RecoverySweeper sweeper = RecoverySweeper.start(config(db, fast(Duration.ofMillis(100)),
                    DatabaseSettings.defaults()))) {
                Thread.sleep(2_000);
                long failed = sweeper.stats().failedPasses();
                // 100, 200, 400, 400, ... ms: about six attempts in two seconds; a busy loop would make hundreds.
                assertThat(failed).as("failed passes in 2 s with backoff 100 ms .. 400 ms").isBetween(2L, 10L);
                assertThat(sweeper.stats().passes()).isZero();
                assertThat(pending(db)).isEqualTo(5);
                assertThat(sweeper.isHealthy()).as("a failed pass is not a dead sweeper").isTrue();
                admin(db).sql("GRANT SELECT ON tenants TO ledgerflow_runtime").update();
                awaitCondition("recovered after the database recovered", Duration.ofSeconds(10),
                        () -> pending(db) == 0);
            }
            auditsClean(db, t);
        }
    }

    @Test
    void aPaymentThatCannotBeReconciledIsReportedAndDoesNotBlockTheOthers() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            List<UUID> ids = accepted(db, t, 6);
            UUID blocked = ids.getFirst();                            // the oldest: first in every page
            DatabaseSettings shortStatements = new DatabaseSettings(Duration.ofSeconds(5), Duration.ofSeconds(30),
                    Duration.ofMillis(800), Duration.ofMillis(800), Duration.ofSeconds(15), Duration.ofSeconds(5));
            Logger log = (Logger) LoggerFactory.getLogger(RecoverySweeper.class);
            ListAppender<ILoggingEvent> captured = new ListAppender<>();
            captured.start();
            log.addAppender(captured);
            try (Connection holder = DriverManager.getConnection(jdbcUrl(db.name), "ledgerflow_runtime",
                    RUNTIME_PASSWORD)) {
                holder.setAutoCommit(false);
                try (PreparedStatement s = holder.prepareStatement("SELECT 1 FROM payments WHERE id = ? FOR UPDATE")) {
                    s.setObject(1, blocked);
                    try (ResultSet rs = s.executeQuery()) {
                        assertThat(rs.next()).isTrue();
                    }
                }
                try (RecoverySweeper sweeper = RecoverySweeper.start(config(db, fast(Duration.ofMillis(300)),
                        shortStatements))) {
                    awaitCondition("the five others are reconciled", Duration.ofSeconds(30),
                            () -> ids.stream().skip(1).allMatch(id -> state(db, id).equals("RECONCILED")));
                    awaitCondition("the blocked payment is reported", Duration.ofSeconds(10),
                            () -> sweeper.stats().paymentFailures() >= 1);
                    assertThat(state(db, blocked)).isEqualTo("PENDING_EVALUATION");
                    holder.rollback();                                 // the lock goes away
                    awaitCondition("retried on a later cycle", Duration.ofSeconds(30),
                            () -> state(db, blocked).equals("RECONCILED"));
                    assertThat(sweeper.isHealthy()).isTrue();
                }
            } finally {
                log.detachAppender(captured);
            }
            List<String> lines = captured.list.stream().map(ILoggingEvent::getFormattedMessage).toList();
            assertThat(lines).anySatisfy(l -> assertThat(l).startsWith("sweep failure pass=")
                    .contains("tenant=" + t.value(), "payment=" + blocked, "retryable=", "sql_state=57014"));
            auditsClean(db, t);
        }
    }

    @Test
    void closeIsBoundedWhileAPassIsBlockedInTheDatabase() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            List<UUID> ids = accepted(db, t, 2);
            SweeperSettings settings = new SweeperSettings(Duration.ofMillis(100), Duration.ofMillis(20),
                    Duration.ofMillis(100), Duration.ofMillis(400), Duration.ofMillis(500),
                    new RecoverySweep.Limits(10, 10, 2, 5));
            try (Connection holder = DriverManager.getConnection(jdbcUrl(db.name), "ledgerflow_runtime",
                    RUNTIME_PASSWORD)) {
                holder.setAutoCommit(false);
                try (PreparedStatement s = holder.prepareStatement("SELECT 1 FROM payments WHERE id = ? FOR UPDATE")) {
                    s.setObject(1, ids.getFirst());
                    s.executeQuery().close();
                }
                RecoverySweeper sweeper = RecoverySweeper.start(config(db, settings, DatabaseSettings.defaults()));
                awaitCondition("the sweeper waits on the row lock", Duration.ofSeconds(10),
                        () -> admin(db).sql("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' "
                                + "AND application_name LIKE 'ledgerflow-recovery-sweeper-%'")
                                .query(Long.class).single() == 1);
                long started = System.nanoTime();
                sweeper.close();
                Duration took = Duration.ofNanos(System.nanoTime() - started);
                assertThat(took).as("close while blocked on a 5 s lock wait").isLessThan(Duration.ofSeconds(4));
                assertThat(sweeper.isHealthy()).isFalse();
                assertThat(sweeper.failure()).as("a requested stop is not a failure").isEmpty();
                sweeper.close();                                            // idempotent
                holder.rollback();
            }
            auditsClean(db, t);
        }
    }

    @Test
    void anUnexpectedErrorMakesTheSweeperUnhealthyAndSuperviseReturnsTwo() throws Exception {
        try (Database db = new Database()) {
            RecoverySweeper sweeper = RecoverySweeper.start(config(db, fast(Duration.ofMillis(100)),
                    DatabaseSettings.defaults()), attempt -> {
                if (attempt == 2) {
                    throw new AssertionError("injected error on the sweeper thread");
                }
            }, true);
            assertThat(sweeper.awaitFailureOrClose(Duration.ofSeconds(10))).isTrue();
            assertThat(sweeper.failure()).isPresent();
            assertThat(sweeper.failure().get().cause()).contains("injected error");
            assertThat(sweeper.isHealthy()).isFalse();
            assertThat(RecoverySweeperMain.supervise(sweeper)).isEqualTo(RecoverySweeperMain.EXIT_UNHEALTHY);

            RecoverySweeper stopped = RecoverySweeper.start(config(db, fast(Duration.ofMillis(100)),
                    DatabaseSettings.defaults()));
            stopped.close();
            assertThat(RecoverySweeperMain.supervise(stopped)).as("a requested close").isZero();
        }
    }

    @Test
    void itRefusesToStartWithoutTheSchemaAndNeverMigrates() {
        String name = "sweeper_empty_" + ProcessHandle.current().pid();
        ADMIN.sql("CREATE DATABASE " + name).update();
        try {
            RecoverySweeper.Config c = new RecoverySweeper.Config(jdbcUrl(name), POSTGRES.getUsername(),
                    POSTGRES.getPassword(), "empty", SweeperSettings.defaults(), DatabaseSettings.defaults());
            assertThatThrownBy(() -> RecoverySweeper.start(c)).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("never migrates");
            assertThat(JdbcClient.create(new DriverManagerDataSource(jdbcUrl(name), POSTGRES.getUsername(),
                    POSTGRES.getPassword())).sql("SELECT count(*) FROM pg_tables WHERE schemaname = 'public'")
                    .query(Long.class).single()).isZero();
        } finally {
            ADMIN.sql("DROP DATABASE IF EXISTS " + name + " WITH (FORCE)").update();
        }
    }
}
