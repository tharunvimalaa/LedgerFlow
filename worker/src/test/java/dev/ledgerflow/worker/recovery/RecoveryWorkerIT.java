package dev.ledgerflow.worker.recovery;

import static dev.ledgerflow.worker.outbox.WorkerTestSupport.POSTGRES;
import static dev.ledgerflow.worker.outbox.WorkerTestSupport.RUNTIME_PASSWORD;
import static dev.ledgerflow.worker.outbox.WorkerTestSupport.T0;
import static dev.ledgerflow.worker.outbox.WorkerTestSupport.awaitCondition;
import static dev.ledgerflow.worker.outbox.WorkerTestSupport.jdbcUrl;
import static dev.ledgerflow.worker.outbox.WorkerTestSupport.usd;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceSubmission;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.persistence.BusinessPostingAudit;
import dev.ledgerflow.persistence.LedgerAudit;
import dev.ledgerflow.persistence.NotificationProcessor;
import dev.ledgerflow.persistence.OutboxRepository;
import dev.ledgerflow.persistence.ParkedRecovery;
import dev.ledgerflow.persistence.RecoveryRepository;
import dev.ledgerflow.persistence.RecoveryRepository.Status;
import dev.ledgerflow.worker.outbox.DatabaseSettings;
import dev.ledgerflow.worker.outbox.WorkerTestSupport;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/**
 * Stage 2E.1 (ADR-0020): the recovery worker as a process component against PostgreSQL, with no Kafka setting at all
 * (the shared Kafka container of the worker test JVM is never used here), and the local operator command.
 */
class RecoveryWorkerIT extends WorkerTestSupport {

    private static final String GROUP = "ledgerflow.reconciliation.v1";

    private static RecoverySettings settings(int budget, Duration lease) {
        return new RecoverySettings(GROUP, Duration.ofMillis(100), Duration.ofMillis(20), Duration.ofMillis(50),
                Duration.ofMillis(200), Duration.ofMillis(500),
                new ParkedRecovery.Limits(100, 5, lease, budget, Duration.ofMillis(10), Duration.ofMillis(20)),
                NotificationProcessor.Limits.defaults());
    }

    private static RecoveryWorker.Config config(Database db, String name, RecoverySettings settings) {
        return config(db, name, settings, DatabaseSettings.defaults());
    }

    private static RecoveryWorker.Config config(Database db, String name, RecoverySettings settings,
                                                DatabaseSettings database) {
        return new RecoveryWorker.Config(jdbcUrl(db.name), "ledgerflow_runtime", RUNTIME_PASSWORD, name, settings,
                database);
    }

    private static JdbcClient admin(Database db) {
        return JdbcClient.create(new DriverManagerDataSource(jdbcUrl(db.name), POSTGRES.getUsername(),
                POSTGRES.getPassword()));
    }

    /** PostgreSQL refuses every update of the tenant's payments (check_violation): a business failure. */
    private static void refusePayments(Database db, TenantId t) {
        admin(db).sql("""
                CREATE OR REPLACE FUNCTION it_refuse_payment() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    RAISE EXCEPTION 'injected refusal' USING ERRCODE = 'check_violation';
                END $$""").update();
        admin(db).sql("CREATE TRIGGER it_refuse_payment BEFORE UPDATE ON payments FOR EACH ROW WHEN (OLD.tenant_id = '"
                + t.value() + "') EXECUTE FUNCTION it_refuse_payment()").update();
    }

    private static void acceptPayments(Database db) {
        admin(db).sql("DROP TRIGGER IF EXISTS it_refuse_payment ON payments").update();
    }

    /** Parks the notification of every PENDING_EVALUATION payment of the tenant (one attempt each). */
    private static int parkPending(Database db, TenantId t) {
        NotificationProcessor kafkaPath = new NotificationProcessor(GROUP, db.txm, db.jdbc, Clock.systemUTC(),
                new NotificationProcessor.Limits(3, 2, 10, 10, 1));
        int parked = 0;
        long offset = 0;
        for (OutboxRepository.Entry e : db.outbox.findByTenant(t)) {
            if (e.type() != dev.ledgerflow.events.EventType.PAYMENT_RECEIVED) {
                continue;
            }
            NotificationProcessor.Result r = kafkaPath.process(new NotificationProcessor.Delivery(e.topic(),
                    UUID.randomUUID(), 0, offset++, e.partitionKey().getBytes(StandardCharsets.UTF_8), e.payload(), 1));
            if (r instanceof NotificationProcessor.Parked) {
                parked++;
            }
        }
        return parked;
    }

    /** Payments accepted without inline reconciliation, their notifications parked by a refusal. */
    private static int parkedPayments(Database db, TenantId t, int n) {
        refusePayments(db, t);
        for (int i = 0; i < n; i++) {
            db.issuing.issue(new InvoiceSubmission(t, "billing", "inv-" + i, usd(1000), T0, null));
            try {
                db.paying.receive(PaymentSubmission.v1(t, "ledgersim", "evt-" + i, "pay-" + i,
                        InvoiceReference.qualified("billing", "inv-" + i), usd(1000), T0));
            } catch (RuntimeException inlineReconciliationRefused) {
                // The delivery and its notification committed first; only the inline reconciliation was refused.
            }
        }
        return parkPending(db, t);
    }

    private static long allocations(Database db, TenantId t) {
        return db.jdbc.sql("SELECT count(*) FROM allocations WHERE tenant_id = :t").param("t", t.value())
                .query(Long.class).single();
    }

    private static List<RecoveryRepository.State> recoveries(Database db) {
        return new RecoveryRepository(db.jdbc).list(GROUP, null, 1000);
    }

    private static void auditsClean(Database db, TenantId t) {
        assertThat(new LedgerAudit(db.jdbc).run().nonZero()).isEmpty();
        assertThat(new BusinessPostingAudit(db.jdbc).run(t).nonZero()).isEmpty();
    }

    @Test
    void theWorkerRecoversParkedNotificationsOnItsOwnAndStopsCleanly() {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            assertThat(parkedPayments(db, t, 3)).isEqualTo(3);
            acceptPayments(db);
            try (RecoveryWorker worker = RecoveryWorker.start(config(db, "it-a", settings(3, Duration.ofSeconds(5))))) {
                awaitCondition("every parked notification recovered", Duration.ofSeconds(30), () ->
                        recoveries(db).size() == 3 && recoveries(db).stream().allMatch(s -> s.status() == Status.RECOVERED));
                assertThat(worker.isHealthy()).isTrue();
                // The rows are committed per item but the totals are added when the pass ends, a moment later.
                awaitCondition("the pass has reported its three recoveries", Duration.ofSeconds(10),
                        () -> worker.total(ParkedRecovery.ItemOutcome.RECOVERED) == 3);
                assertThat(worker.total(ParkedRecovery.ItemOutcome.RECOVERED)).isEqualTo(3);
            }
            assertThat(allocations(db, t)).isEqualTo(3);
            auditsClean(db, t);
        }
    }

    @Test
    void twoWorkersShareTheWorkWithoutAttemptingAnythingTwice() {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            assertThat(parkedPayments(db, t, 12)).isEqualTo(12);
            acceptPayments(db);
            try (RecoveryWorker a = RecoveryWorker.start(config(db, "it-a", settings(3, Duration.ofSeconds(30))));
                 RecoveryWorker b = RecoveryWorker.start(config(db, "it-b", settings(3, Duration.ofSeconds(30))))) {
                awaitCondition("every parked notification recovered", Duration.ofSeconds(60), () ->
                        recoveries(db).size() == 12
                                && recoveries(db).stream().allMatch(s -> s.status() == Status.RECOVERED));
                assertThat(a.total(ParkedRecovery.ItemOutcome.RECOVERED) + b.total(ParkedRecovery.ItemOutcome.RECOVERED))
                        .isEqualTo(12);
                assertThat(a.total(ParkedRecovery.ItemOutcome.LEASE_LOST) + b.total(ParkedRecovery.ItemOutcome.LEASE_LOST))
                        .isZero();
            }
            RecoveryRepository repo = new RecoveryRepository(db.jdbc);
            for (RecoveryRepository.State s : recoveries(db)) {
                assertThat(repo.history(s.failedRecordId())).extracting(RecoveryRepository.Event::event)
                        .as("claimed once, recovered once").containsExactly("ENROLLED", "CLAIMED", "RECOVERED");
            }
            assertThat(allocations(db, t)).isEqualTo(12);
            auditsClean(db, t);
        }
    }

    @Test
    void aPersistentFailureEndsInManualReviewAndTheOperatorCommandRedrivesIt() {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            assertThat(parkedPayments(db, t, 1)).isEqualTo(1);
            try (RecoveryWorker worker = RecoveryWorker.start(config(db, "it-a", settings(2, Duration.ofSeconds(5))))) {
                awaitCondition("manual review", Duration.ofSeconds(30), () -> recoveries(db).stream()
                        .anyMatch(s -> s.status() == Status.MANUAL_REVIEW));
                long passes = worker.passes();
                awaitCondition("more passes", Duration.ofSeconds(10), () -> worker.passes() > passes + 3);
                assertThat(worker.total(ParkedRecovery.ItemOutcome.EXHAUSTED)).as("not retried any more").isEqualTo(1);
            }
            UUID id = recoveries(db).getFirst().failedRecordId();

            Map<String, String> env = new HashMap<>();
            env.put("LEDGERFLOW_DB_URL", jdbcUrl(db.name));
            env.put("LEDGERFLOW_DB_PASSWORD", RUNTIME_PASSWORD);
            Output list = admin(env, "list", "--status", "MANUAL_REVIEW");
            assertThat(list.status()).isZero();
            assertThat(list.out()).contains(id.toString()).contains("MANUAL_REVIEW").contains("EXHAUSTED")
                    .doesNotContain(RUNTIME_PASSWORD);
            Output show = admin(env, "show", id.toString());
            assertThat(show.status()).isZero();
            assertThat(show.out()).contains("delivery attempt 1").contains("recovery 1").contains("EXHAUSTED")
                    .as("never the record bytes").doesNotContain("\"payload_sha256\"");

            acceptPayments(db);
            Output noRound = admin(env, "redrive", id.toString(), "--operator", "alice", "--reason", "refusal removed");
            assertThat(noRound.status()).as("the round is required").isEqualTo(RecoveryAdmin.USAGE);
            Output redrive = admin(env, "redrive", id.toString(), "--round", "1", "--operator", "alice", "--reason",
                    "refusal removed");
            assertThat(redrive.status()).isZero();
            assertThat(redrive.out()).startsWith("redrive requested");
            Output again = admin(env, "redrive", id.toString(), "--round", "1", "--operator", "alice", "--reason",
                    "twice");
            assertThat(again.status()).isEqualTo(RecoveryAdmin.REFUSED);
            assertThat(again.err()).startsWith("refused: stale request for round 1").contains("now in round 2");

            try (RecoveryWorker worker = RecoveryWorker.start(config(db, "it-b", settings(2, Duration.ofSeconds(5))))) {
                awaitCondition("recovered after the redrive", Duration.ofSeconds(30), () ->
                        recoveries(db).getFirst().status() == Status.RECOVERED);
                assertThat(worker.total(ParkedRecovery.ItemOutcome.RECOVERED)).isEqualTo(1);
            }
            RecoveryRepository.State s = recoveries(db).getFirst();
            assertThat(s.budgetRound()).isEqualTo(2);
            assertThat(new RecoveryRepository(db.jdbc).history(id)).extracting(RecoveryRepository.Event::actor)
                    .contains("operator:alice");
            Output recovered = admin(env, "redrive", id.toString(), "--round", "2", "--operator", "alice", "--reason",
                    "late");
            assertThat(recovered.status()).isEqualTo(RecoveryAdmin.REFUSED);
            assertThat(allocations(db, t)).isEqualTo(1);
            auditsClean(db, t);
        }
    }

    @Test
    void theOperatorCommandRefusesARemoteDatabaseAndBadArguments() {
        Map<String, String> env = Map.of("LEDGERFLOW_DB_URL", "jdbc:postgresql://10.0.0.5:5432/ledgerflow");
        assertThat(admin(env, "list").status()).isEqualTo(RecoveryAdmin.REFUSED);
        Map<String, String> local = Map.of("LEDGERFLOW_DB_URL", "jdbc:postgresql://127.0.0.1:1/none");
        assertThat(admin(local).status()).isEqualTo(RecoveryAdmin.USAGE);
        assertThat(admin(local, "redrive", UUID.randomUUID().toString(), "--operator", "x").status())
                .isEqualTo(RecoveryAdmin.USAGE);
        assertThat(admin(local, "redrive", "not-a-uuid", "--round", "1", "--operator", "x", "--reason", "y").status())
                .isEqualTo(RecoveryAdmin.USAGE);
        assertThat(admin(local, "delete", UUID.randomUUID().toString()).status()).isEqualTo(RecoveryAdmin.USAGE);
        Map<String, String> unreachable = Map.of("LEDGERFLOW_DB_URL", "jdbc:postgresql://127.0.0.1:1/none",
                "LEDGERFLOW_DB_PASSWORD", "s3cret-value", "LEDGERFLOW_DB_POOL_TIMEOUT_MS", "1000",
                "LEDGERFLOW_DB_CONNECT_TIMEOUT_MS", "1000");
        Output down = admin(unreachable, "list");
        assertThat(down.status()).isEqualTo(RecoveryAdmin.FAILED);
        assertThat(down.err()).doesNotContain("s3cret-value");
    }

    @Test
    void aWorkerStoppedMidFlightLeavesALeaseThatAnotherWorkerTakesOverAfterExpiry() throws Exception {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            assertThat(parkedPayments(db, t, 1)).isEqualTo(1);
            acceptPayments(db);
            UUID paymentId = db.jdbc.sql("SELECT id FROM payments WHERE tenant_id = :t").param("t", t.value())
                    .query(UUID.class).single();
            // Hold the payment row so the redrive blocks inside the database (long lock timeout).
            DatabaseSettings patient = new DatabaseSettings(Duration.ofSeconds(5), Duration.ofSeconds(60),
                    Duration.ofSeconds(50), Duration.ofSeconds(50), Duration.ofSeconds(55), Duration.ofSeconds(5));
            try (Connection holder = DriverManager.getConnection(jdbcUrl(db.name), POSTGRES.getUsername(),
                    POSTGRES.getPassword())) {
                holder.setAutoCommit(false);
                try (Statement s = holder.createStatement()) {
                    s.execute("SELECT 1 FROM payments WHERE id = '" + paymentId + "' FOR UPDATE");
                }
                RecoveryWorker blocked = RecoveryWorker.start(config(db, "it-a", settings(3, Duration.ofSeconds(2)),
                        patient));
                // Wait until the redrive itself is blocked on the held row, not merely claimed: a stop between the
                // claim and the redrive hands the claim back unattempted (RELEASED), which is a different case.
                awaitCondition("claimed and blocked on the payment lock", Duration.ofSeconds(30), () ->
                        recoveries(db).stream().anyMatch(s -> s.status() == Status.LEASED)
                                && admin(db).sql("""
                                        SELECT count(*) FROM pg_stat_activity
                                        WHERE datname = current_database() AND wait_event_type = 'Lock'
                                          AND application_name = 'ledgerflow-recovery-worker-it-a'""")
                                .query(Long.class).single() > 0);
                long started = System.nanoTime();
                blocked.close();                                     // aborts its connections after the shutdown wait
                assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(10));
                assertThat(blocked.isHealthy()).isFalse();
                holder.rollback();
            }
            assertThat(recoveries(db).getFirst().status()).as("its lease is left to expire").isEqualTo(Status.LEASED);
            try (RecoveryWorker successor = RecoveryWorker.start(config(db, "it-b", settings(3, Duration.ofSeconds(2))))) {
                awaitCondition("taken over after expiry", Duration.ofSeconds(30), () ->
                        recoveries(db).getFirst().status() == Status.RECOVERED);
                assertThat(successor.isHealthy()).isTrue();
            }
            assertThat(new RecoveryRepository(db.jdbc).history(recoveries(db).getFirst().failedRecordId()))
                    .extracting(RecoveryRepository.Event::detail).anyMatch(d -> d.contains("recovery:it-a expired"));
            assertThat(allocations(db, t)).isEqualTo(1);
            auditsClean(db, t);
        }
    }

    @Test
    void aPassThatFailsAsAWholeBacksOffAndRecoversWithoutLosingWork() {
        try (Database db = new Database()) {
            TenantId t = db.tenant();
            assertThat(parkedPayments(db, t, 1)).isEqualTo(1);
            acceptPayments(db);
            admin(db).sql("REVOKE SELECT ON consumer_recovery_state FROM ledgerflow_runtime").update();
            try (RecoveryWorker worker = RecoveryWorker.start(config(db, "it-a", settings(3, Duration.ofSeconds(5))))) {
                awaitCondition("failing passes", Duration.ofSeconds(30), () -> worker.failedPasses() >= 2);
                assertThat(worker.isHealthy()).as("a failed pass is not a dead worker").isTrue();
                admin(db).sql("GRANT SELECT ON consumer_recovery_state TO ledgerflow_runtime").update();
                awaitCondition("recovered", Duration.ofSeconds(30), () -> !recoveries(db).isEmpty()
                        && recoveries(db).getFirst().status() == Status.RECOVERED);
            } finally {
                admin(db).sql("GRANT SELECT ON consumer_recovery_state TO ledgerflow_runtime").update();
            }
            assertThat(allocations(db, t)).isEqualTo(1);
            auditsClean(db, t);
        }
    }

    @Test
    void anUnsolicitedInterruptIsAnUnexpectedTerminationAndTheSupervisorExitsNonZero() throws Exception {
        try (Database db = new Database()) {
            RecoveryWorker worker = RecoveryWorker.start(config(db, "it-a", settings(3, Duration.ofSeconds(5))));
            try {
                awaitCondition("a pass ran", Duration.ofSeconds(30), () -> worker.passes() > 0);
                worker.thread().interrupt();                  // nobody asked it to stop
                ExecutorService supervisor = Executors.newSingleThreadExecutor();
                try {
                    Future<Integer> status = supervisor.submit(() -> RecoveryWorkerMain.supervise(worker));
                    assertThat(status.get(30, TimeUnit.SECONDS)).isEqualTo(RecoveryWorkerMain.EXIT_UNHEALTHY);
                } finally {
                    supervisor.shutdownNow();
                }
                assertThat(worker.failure()).hasValueSatisfying(f ->
                        assertThat(f.cause()).isEqualTo("interrupted without a stop request"));
                assertThat(worker.isHealthy()).isFalse();
            } finally {
                worker.close();
            }
        }
    }

    @Test
    void aRequestedStopIsANormalExitForTheSupervisor() throws Exception {
        try (Database db = new Database()) {
            RecoveryWorker worker = RecoveryWorker.start(config(db, "it-a", settings(3, Duration.ofSeconds(5))));
            awaitCondition("a pass ran", Duration.ofSeconds(30), () -> worker.passes() > 0);
            worker.close();
            assertThat(RecoveryWorkerMain.supervise(worker)).isZero();
            assertThat(worker.failure()).isEmpty();
        }
    }

    @Test
    void theWorkerRefusesADatabaseWithoutV10() {
        try (Database db = new Database("9")) {
            assertThatThrownBy(() -> RecoveryWorker.start(config(db, "it-a", settings(3, Duration.ofSeconds(5)))))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("apply migration V10");
        }
    }

    private record Output(int status, String out, String err) {
    }

    private static Output admin(Map<String, String> env, String... args) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ByteArrayOutputStream err = new ByteArrayOutputStream();
        int status = RecoveryAdmin.run(args, env, new PrintStream(out, true, StandardCharsets.UTF_8),
                new PrintStream(err, true, StandardCharsets.UTF_8));
        return new Output(status, out.toString(StandardCharsets.UTF_8), err.toString(StandardCharsets.UTF_8));
    }
}
