package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.testsupport.DisposableDatabases;
import java.util.UUID;
import java.util.function.Consumer;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.FlywayException;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/**
 * Upgrade paths, each in its own disposable container. The V3, V4 and V5 safeguards must refuse
 * data the earlier schema accepted but the new one can neither validate nor allow, and must leave
 * the schema unchanged at the earlier version when they refuse. V5 additionally needs the
 * bootstrap (ADR-0008); the tests apply it the way an existing local volume is upgraded.
 */
class MigrationUpgradeIT {

    private static final DockerImageName IMAGE = DockerImageName.parse(
            System.getProperty("ledgerflow.postgres.image", "postgres:18.7-trixie"))
            .asCompatibleSubstituteFor("postgres");

    private static final String MIGRATOR_PASSWORD = "upgrade-it-migrator";
    private static final String RUNTIME_PASSWORD = "upgrade-it-runtime";

    /** A database built, like every pre-ADR-0008 database, by the container superuser. */
    private record Db(PostgreSQLContainer pg, DataSource ds, JdbcClient jdbc, TransactionTemplate tx) {
        Flyway flyway(String target) {
            var config = Flyway.configure().dataSource(ds);
            return (target == null ? config : config.target(target)).load();
        }

        String currentVersion() {
            return flyway(null).info().current().getVersion().getVersion();
        }

        /** Runs the production bootstrap script as the administrator, as documented in ADR-0008. */
        void bootstrap() {
            try {
                var result = pg.execInContainer("psql", "-X", "-q", "-v", "ON_ERROR_STOP=1",
                        "-v", "migrator_password=" + MIGRATOR_PASSWORD, "-v", "runtime_password=" + RUNTIME_PASSWORD,
                        "-U", pg.getUsername(), "-d", pg.getDatabaseName(), "-f", "/ledgerflow/bootstrap.sql");
                assertThat(result.getExitCode()).as(result.getStderr()).isZero();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }

        DataSource as(String user, String password) {
            return new DriverManagerDataSource(DisposableDatabases.requireDisposable("upgrade test", pg.getJdbcUrl()),
                    user, password);
        }

        /** Flyway as the migration role: how V5 and later are applied. */
        Flyway migratorFlyway() {
            return Flyway.configure().dataSource(as("ledgerflow_migrator", MIGRATOR_PASSWORD)).load();
        }
    }

    /** Starts a fresh container at schema V2, applies {@code seedV2}, then hands over for the upgrade. */
    private static void withV2Database(Consumer<Db> seedV2, Consumer<Db> upgrade) {
        withDatabaseAt("2", seedV2, upgrade);
    }

    /** Starts a fresh container at schema {@code version}, applies {@code seed}, then hands over. */
    private static void withDatabaseAt(String version, Consumer<Db> seed, Consumer<Db> upgrade) {
        try (PostgreSQLContainer pg = new PostgreSQLContainer(IMAGE).withCopyFileToContainer(
                MountableFile.forClasspathResource("db/bootstrap/bootstrap.sql"), "/ledgerflow/bootstrap.sql")) {
            pg.start();
            DisposableDatabases.register(pg, 5432);
            DataSource ds = new DriverManagerDataSource(DisposableDatabases.requireDisposable("upgrade test",
                    pg.getJdbcUrl()), pg.getUsername(), pg.getPassword());
            Db db = new Db(pg, ds, JdbcClient.create(ds), new TransactionTemplate(new DataSourceTransactionManager(ds)));
            db.flyway(version).migrate();
            assertThat(db.currentVersion()).isEqualTo(version);
            seed.accept(db);
            upgrade.accept(db);
        }
    }

    private static void tenant(Db db) {
        db.jdbc().sql("INSERT INTO tenants (id) VALUES ('t1')").update();
    }

    /** A raw-SQL invoice with its canonical v1 hash (1D audits it), as written before V4. */
    private static UUID invoice(Db db, String ref, long amount) {
        return db.jdbc().sql("""
                INSERT INTO invoices (id, tenant_id, source, external_ref, amount_minor, currency, issued_at, due_at,
                                      status, payload_hash)
                SELECT v.id, v.tenant_id, v.source, v.external_ref, v.amount_minor, v.currency, v.issued_at, v.due_at,
                       'OPEN', %s
                  FROM (SELECT gen_random_uuid() AS id, 't1'::text AS tenant_id, 'billing'::text AS source,
                               CAST(:ref AS text) AS external_ref, CAST(:a AS bigint) AS amount_minor,
                               'USD'::text AS currency, TIMESTAMPTZ '2026-01-01 10:00:00Z' AS issued_at,
                               CAST(NULL AS timestamptz) AS due_at) v
                RETURNING id""".formatted(BusinessPostingAudit.invoiceHashV1("v")))
                .param("ref", ref).param("a", amount).query(UUID.class).single();
    }

    private static UUID payment(Db db, String ref, long amount) {
        return db.jdbc().sql("""
                INSERT INTO payments (id, tenant_id, source, payment_ref, amount_minor, currency, unapplied_minor, status,
                                      reconciliation_state, occurred_at, payload_hash)
                VALUES (gen_random_uuid(), 't1', 'ledgersim', :ref, :a, 'USD', :a, 'UNAPPLIED', 'PENDING_EVALUATION', now(),
                        sha256('x'::bytea)) RETURNING id""")
                .param("ref", ref).param("a", amount).query(UUID.class).single();
    }

    /** A V2-valid allocation: row plus both counters in one transaction (V2 deferred triggers check this). */
    private static void allocate(Db db, UUID pay, UUID inv, long amount, String key) {
        db.tx().executeWithoutResult(s -> {
            db.jdbc().sql("""
                    INSERT INTO allocations (id, tenant_id, payment_id, invoice_id, amount_minor, currency, operation_key)
                    VALUES (gen_random_uuid(), 't1', :p, :i, :a, 'USD', :k)""")
                    .param("p", pay).param("i", inv).param("a", amount).param("k", key).update();
            db.jdbc().sql("""
                    UPDATE invoices SET allocated_minor = allocated_minor + :a,
                           status = CASE WHEN allocated_minor + :a = amount_minor THEN 'PAID' ELSE 'PARTIALLY_PAID' END
                     WHERE id = :i""").param("a", amount).param("i", inv).update();
            db.jdbc().sql("""
                    UPDATE payments SET unapplied_minor = unapplied_minor - :a,
                           status = CASE WHEN unapplied_minor - :a = 0 THEN 'APPLIED' ELSE 'PARTIALLY_APPLIED' END
                     WHERE id = :p""").param("a", amount).param("p", pay).update();
        });
    }

    @Test
    void upgradeToV3SucceedsWhenV2DataIsCompatible() {
        withV2Database(db -> {
            tenant(db);
            UUID inv = invoice(db, "inv-1", 100);
            allocate(db, payment(db, "pay-1", 60), inv, 60, "alloc-1");
            allocate(db, payment(db, "pay-2", 40), inv, 40, "alloc-2");
        }, db -> {
            // Target V3: V4 refuses these payments (no ingestion history); see the V4 tests below.
            db.flyway("3").migrate();
            assertThat(db.currentVersion()).isEqualTo("3");
            assertThat(db.jdbc().sql("SELECT count(*) FROM allocations").query(Long.class).single())
                    .as("existing data preserved").isEqualTo(2);
        });
    }

    @Test
    void upgradeRefusesUnsealedV2JournalsAndLeavesSchemaAtV2() {
        withV2Database(db -> {
            tenant(db);
            // Valid under V2 (no sealing existed), and even unbalanced: exactly what V3 cannot vouch for.
            UUID j = db.jdbc().sql("""
                    INSERT INTO journal_transactions (id, tenant_id, operation_key, kind, currency)
                    VALUES (gen_random_uuid(), 't1', 'op-1', 'INVOICE_ISSUED', 'USD') RETURNING id""")
                    .query(UUID.class).single();
            db.jdbc().sql("INSERT INTO journal_lines (tenant_id, journal_id, line_no, account_code, debit_minor) VALUES ('t1', :j, 1, 'CASH', 10)")
                    .param("j", j).update();
        }, db -> {
            assertThatThrownBy(() -> db.flyway(null).migrate())
                    .isInstanceOf(FlywayException.class)
                    .hasStackTraceContaining("V3 upgrade refused: 1 journal(s) and 1 journal line(s) were written under V2");
            assertThat(db.currentVersion()).as("transactional DDL rolled back").isEqualTo("2");
            assertThat(db.jdbc().sql("""
                    SELECT count(*) FROM information_schema.columns
                     WHERE table_name = 'journal_transactions' AND column_name = 'sealed_at'""")
                    .query(Long.class).single()).as("no partial V3 schema").isZero();
            assertThat(db.jdbc().sql("SELECT count(*) FROM journal_transactions").query(Long.class).single())
                    .as("V2 data untouched").isOne();
        });
    }

    @Test
    void upgradeRefusesDuplicatePaymentInvoicePairs() {
        withV2Database(db -> {
            tenant(db);
            UUID inv = invoice(db, "inv-1", 100);
            UUID pay = payment(db, "pay-1", 100);
            // V2 allowed two allocations for one pair under different operation keys.
            allocate(db, pay, inv, 50, "alloc-1");
            allocate(db, pay, inv, 50, "alloc-2");
        }, db -> {
            assertThatThrownBy(() -> db.flyway(null).migrate())
                    .isInstanceOf(FlywayException.class)
                    .hasStackTraceContaining("1 (payment, invoice) pair(s) have more than one allocation");
            assertThat(db.currentVersion()).isEqualTo("2");
        });
    }

    @Test
    void upgradeOfEmptyV2DatabaseSucceeds() {
        withV2Database(db -> {
        }, db -> {
            db.flyway("4").migrate();
            db.bootstrap();
            db.migratorFlyway().migrate();
            assertThat(db.flyway(null).info().pending()).isEmpty();
        });
    }

    // ---- V3 -> V4 (Stage 1C) ------------------------------------------------------------------

    @Test
    void v4RefusesIngestRowsWrittenBeforeCanonicalHashingAndLeavesSchemaAtV3() {
        withDatabaseAt("3", db -> {
            tenant(db);
            db.jdbc().sql("""
                    INSERT INTO payment_ingest (id, tenant_id, source, event_id, payment_ref, amount_minor, currency,
                                                occurred_at, payload_hash, status)
                    VALUES (gen_random_uuid(), 't1', 'ledgersim', 'evt-1', 'pay-1', 100, 'USD', now(), sha256('x'::bytea),
                            'RECEIVED')""").update();
        }, db -> {
            assertThatThrownBy(() -> db.flyway(null).migrate())
                    .isInstanceOf(FlywayException.class)
                    .hasStackTraceContaining("V4 upgrade refused: 1 payment_ingest row(s)");
            assertThat(db.currentVersion()).as("transactional DDL rolled back").isEqualTo("3");
            assertThat(db.jdbc().sql("""
                    SELECT count(*) FROM information_schema.tables WHERE table_name = 'payment_ingest_conflicts'""")
                    .query(Long.class).single()).as("no partial V4 schema").isZero();
        });
    }

    @Test
    void v4RefusesPaymentsWithoutIngestionHistory() {
        withDatabaseAt("3", db -> {
            tenant(db);
            payment(db, "pay-1", 100);
        }, db -> {
            assertThatThrownBy(() -> db.flyway(null).migrate())
                    .isInstanceOf(FlywayException.class)
                    .hasStackTraceContaining("V4 upgrade refused: 1 payment(s) and 0 payment receipt journal(s)");
            assertThat(db.currentVersion()).isEqualTo("3");
            assertThat(db.jdbc().sql("SELECT count(*) FROM payments").query(Long.class).single())
                    .as("V3 data untouched").isOne();
        });
    }

    @Test
    void v4RefusesPaymentReceiptJournalsWithoutIngestionHistory() {
        withDatabaseAt("3", db -> {
            tenant(db);
            // A valid, sealed V3 receipt journal, balanced on the right accounts, but no payment and no delivery.
            sealedJournal(db, "payment-received/ledgersim/pay-1", "PAYMENT_RECEIVED", "CASH", "UNAPPLIED_RECEIPTS");
        }, db -> {
            assertThatThrownBy(() -> db.flyway(null).migrate())
                    .isInstanceOf(FlywayException.class)
                    .hasStackTraceContaining("V4 upgrade refused: 0 payment(s) and 1 payment receipt journal(s)");
            assertThat(db.currentVersion()).isEqualTo("3");
        });
    }

    @Test
    void v4RefusesReceiptJournalsHiddenUnderAnotherKind() {
        withDatabaseAt("3", db -> {
            tenant(db);
            sealedJournal(db, "payment-received/ledgersim/pay-1", "INVOICE_ISSUED", "ACCOUNTS_RECEIVABLE", "REVENUE");
        }, db -> assertThatThrownBy(() -> db.flyway(null).migrate())
                .isInstanceOf(FlywayException.class)
                .hasStackTraceContaining("1 payment receipt journal(s)"));
    }

    @Test
    void v4UpgradesV3InvoicesAndTheirJournals() {
        withDatabaseAt("3", db -> {
            tenant(db);
            invoice(db, "inv-1", 100);
            sealedJournal(db, "invoice-issued/billing/inv-1", "INVOICE_ISSUED", "ACCOUNTS_RECEIVABLE", "REVENUE");
        }, db -> {
            db.flyway("4").migrate();
            assertThat(db.currentVersion()).isEqualTo("4");
            assertThat(db.jdbc().sql("SELECT count(*) FROM journal_transactions").query(Long.class).single()).isOne();
            assertThat(new LedgerAudit(db.jdbc()).run().nonZero()).isEmpty();
            assertThat(new BusinessPostingAudit(db.jdbc()).run().nonZero()).isEmpty();
        });
    }

    // ---- V4 -> V5 (Stage 1E.0) -----------------------------------------------------------------

    /** Asserts V5 was refused with {@code message} and left the schema, privileges and data at V4. */
    private static void assertV5Refused(Db db, String message) {
        assertThatThrownBy(() -> db.migratorFlyway().migrate())
                .isInstanceOf(FlywayException.class)
                .hasStackTraceContaining(message);
        assertThat(db.currentVersion()).as("transactional DDL rolled back").isEqualTo("4");
        assertThat(db.jdbc().sql("SELECT count(*) FROM pg_trigger WHERE tgname = 'invoices_require_issuance_journal'")
                .query(Long.class).single()).as("no partial V5 schema").isZero();
        assertThat(db.jdbc().sql("SELECT has_table_privilege('ledgerflow_runtime', 'invoices', 'INSERT')")
                .query(Boolean.class).single()).as("no V5 grants").isFalse();
    }

    @Test
    void v5RefusesToRunBeforeTheRuntimeRoleIsBootstrapped() {
        withDatabaseAt("4", db -> {
        }, db -> {
            assertThatThrownBy(() -> db.flyway(null).migrate())
                    .isInstanceOf(FlywayException.class)
                    .hasStackTraceContaining("V5 upgrade refused: role ledgerflow_runtime does not exist");
            assertThat(db.currentVersion()).isEqualTo("4");
        });
    }

    @Test
    void v5RefusesAnInvoiceWithoutItsIssuanceJournal() {
        withDatabaseAt("4", db -> {
            tenant(db);
            invoice(db, "inv-1", 100); // V4 accepted invoices with no journal at all
        }, db -> {
            db.bootstrap();
            assertV5Refused(db, "V5 upgrade refused: 1 invoice(s) without their exact issuance journal, 0 allocation(s)");
            assertThat(db.jdbc().sql("SELECT count(*) FROM invoices").query(Long.class).single())
                    .as("V4 data untouched").isOne();
        });
    }

    @Test
    void v5RefusesAnIssuanceJournalForTheWrongAmount() {
        withDatabaseAt("4", db -> {
            tenant(db);
            invoice(db, "inv-1", 90);
            sealedJournal(db, "invoice-issued/billing/inv-1", "INVOICE_ISSUED", "ACCOUNTS_RECEIVABLE", "REVENUE"); // 100
        }, db -> {
            db.bootstrap();
            assertV5Refused(db, "1 invoice(s) without their exact issuance journal, 0 allocation(s) without exact matching or journal, 1 orphaned or incorrect business journal(s)");
        });
    }

    @Test
    void v5RefusesAnOrphanedIssuanceJournal() {
        withDatabaseAt("4", db -> {
            tenant(db);
            sealedJournal(db, "invoice-issued/billing/inv-ghost", "INVOICE_ISSUED", "ACCOUNTS_RECEIVABLE", "REVENUE");
        }, db -> {
            db.bootstrap();
            assertV5Refused(db, "0 invoice(s) without their exact issuance journal, 0 allocation(s) without exact matching or journal, 1 orphaned or incorrect business journal(s)");
        });
    }

    @Test
    void v5RefusesAnAllocationAgainstAnInvoiceThePaymentNeverReferenced() {
        withDatabaseAt("4", db -> {
            tenant(db);
            UUID inv = invoice(db, "inv-1", 100);
            sealedJournal(db, "invoice-issued/billing/inv-1", "INVOICE_ISSUED", "ACCOUNTS_RECEIVABLE", "REVENUE");
            UUID pay = payment(db, "pay-1", 100); // no invoice reference at all
            allocate(db, pay, inv, 100, "allocation/" + pay + "/" + inv);
        }, db -> {
            db.bootstrap();
            assertV5Refused(db, "0 invoice(s) without their exact issuance journal, 1 allocation(s) without exact matching or journal");
        });
    }

    @Test
    void v5UpgradesCompatibleV4DataAndHandsTablesToTheMigrationRole() {
        withDatabaseAt("4", db -> {
            tenant(db);
            invoice(db, "inv-1", 100);
            sealedJournal(db, "invoice-issued/billing/inv-1", "INVOICE_ISSUED", "ACCOUNTS_RECEIVABLE", "REVENUE");
        }, db -> {
            db.bootstrap();
            db.migratorFlyway().migrate();
            assertThat(db.flyway(null).info().pending()).isEmpty();
            assertThat(db.jdbc().sql("""
                    SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tableowner <> 'ledgerflow_migrator'""")
                    .query(Long.class).single()).as("every table, flyway_schema_history included, owned by the migrator")
                    .isZero();
            assertThat(db.jdbc().sql("SELECT count(*) FROM invoices").query(Long.class).single()).isOne();
            assertThat(new BusinessPostingAudit(db.jdbc()).run().nonZero()).isEmpty();
            JdbcClient runtime = JdbcClient.create(db.as("ledgerflow_runtime", RUNTIME_PASSWORD));
            assertThat(runtime.sql("SELECT count(*) FROM journal_transactions").query(Long.class).single()).isOne();
            assertThatThrownBy(() -> runtime.sql("SELECT count(*) FROM flyway_schema_history").query(Long.class).single())
                    .hasMessageContaining("permission denied");
        });
    }

    @Test
    void existingV1VolumeIsBootstrappedAndMigratedWithoutLosingData() {
        // The local ledgerflow-pgdata volume before 1E.0: V1 applied by the superuser, one tenant row.
        withDatabaseAt("1", db -> tenant(db), db -> {
            db.bootstrap();
            db.bootstrap(); // idempotent: a second run changes nothing and does not fail
            db.migratorFlyway().migrate();
            assertThat(db.flyway(null).info().pending()).isEmpty();
            assertThat(db.jdbc().sql("SELECT id FROM tenants").query(String.class).list()).containsExactly("t1");
            assertThat(db.jdbc().sql("""
                    SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tableowner <> 'ledgerflow_migrator'""")
                    .query(Long.class).single()).isZero();
        });
    }

    // ---- V5 -> V6 (Stage 2B) -------------------------------------------------------------------

    @Test
    void v6UpgradesSynchronousRecordsWithoutFabricatingNotifications() {
        try (PostgreSQLContainer pg = new PostgreSQLContainer(IMAGE).withCopyFileToContainer(
                MountableFile.forClasspathResource("db/bootstrap/bootstrap.sql"), "/ledgerflow/bootstrap.sql")) {
            pg.start();
            DisposableDatabases.register(pg, 5432);
            DataSource ds = new DriverManagerDataSource(DisposableDatabases.requireDisposable("upgrade test",
                    pg.getJdbcUrl()), pg.getUsername(), pg.getPassword());
            Db db = new Db(pg, ds, JdbcClient.create(ds), new TransactionTemplate(new DataSourceTransactionManager(ds)));
            db.bootstrap();
            Flyway.configure().dataSource(db.as("ledgerflow_migrator", MIGRATOR_PASSWORD)).target("5").load().migrate();
            assertThat(db.currentVersion()).isEqualTo("5");

            // Records written by the Stage 1 synchronous path, as the runtime role, at V5.
            DataSource runtimeDs = db.as("ledgerflow_runtime", RUNTIME_PASSWORD);
            JdbcClient runtime = JdbcClient.create(runtimeDs);
            DataSourceTransactionManager txm = new DataSourceTransactionManager(runtimeDs);
            java.time.Clock clock = java.time.Clock.systemUTC();
            dev.ledgerflow.domain.common.TenantId t = dev.ledgerflow.domain.common.TenantId.of("t1");
            new TenantRepository(runtime).ensureExists(t);
            var inv1 = new dev.ledgerflow.domain.invoice.InvoiceSubmission(t, "billing", "inv-1", usd(1000), T0, null);
            var pay1 = dev.ledgerflow.domain.payment.PaymentSubmission.v1(t, "ledgersim", "evt-1", "pay-1",
                    dev.ledgerflow.domain.invoice.InvoiceReference.qualified("billing", "inv-1"), usd(400), T0);
            var pay2 = dev.ledgerflow.domain.payment.PaymentSubmission.v1(t, "ledgersim", "evt-2", "pay-2", null,
                    usd(5), T0);
            new InvoiceIssuanceService(txm, runtime, clock).issue(inv1);
            new PaymentIntake(txm, runtime, clock).receive(pay1);
            new PaymentIntake(txm, runtime, clock).receive(pay2);
            // Opting in before V6 exists fails and commits nothing (the notification is part of the transaction).
            var inv2 = new dev.ledgerflow.domain.invoice.InvoiceSubmission(t, "billing", "inv-2", usd(7), T0, null);
            assertThatThrownBy(() -> new InvoiceIssuanceService(txm, runtime, clock, NotificationMode.OUTBOX).issue(inv2))
                    .hasStackTraceContaining("outbox");
            String before = snapshot(db.jdbc());

            Flyway.configure().dataSource(db.as("ledgerflow_migrator", MIGRATOR_PASSWORD)).target("6").load().migrate();
            assertThat(db.currentVersion()).isEqualTo("6");
            assertThat(db.flyway("6").info().pending()).isEmpty();
            assertThat(snapshot(db.jdbc())).as("existing records untouched").isEqualTo(before);
            assertThat(db.jdbc().sql("SELECT count(*) FROM outbox").query(Long.class).single())
                    .as("no notification is invented for history").isZero();
            assertThat(new LedgerAudit(db.jdbc()).run().nonZero()).isEmpty();
            assertThat(new BusinessPostingAudit(db.jdbc()).run().nonZero()).isEmpty();
            assertThat(runtime.sql("SELECT has_table_privilege('outbox', 'INSERT')").query(Boolean.class).single())
                    .isTrue();

            // Replays of pre-V6 records stay replays and still announce nothing.
            var issuing = new InvoiceIssuanceService(txm, runtime, clock, NotificationMode.OUTBOX);
            var paying = new PaymentIntake(txm, runtime, clock, NotificationMode.OUTBOX);
            assertThat(issuing.issue(inv1).outcome()).isEqualTo(InvoiceIssuanceService.Outcome.REPLAYED);
            assertThat(paying.receive(pay1).ingestion().replayed()).isTrue();
            assertThat(db.jdbc().sql("SELECT count(*) FROM outbox").query(Long.class).single()).isZero();
            // New records are announced: a new invoice and a new (duplicate) delivery of an old payment.
            issuing.issue(inv2);
            assertThat(paying.receive(dev.ledgerflow.domain.payment.PaymentSubmission.v1(t, "ledgersim", "evt-1b",
                    "pay-1", dev.ledgerflow.domain.invoice.InvoiceReference.qualified("billing", "inv-1"), usd(400), T0))
                    .ingestion().outcome()).isEqualTo(IngestionResult.Outcome.DUPLICATE_PAYMENT);
            assertThat(db.jdbc().sql("SELECT event_type FROM outbox ORDER BY created_at").query(String.class).list())
                    .containsExactly("invoice.created", "payment.received");
            assertThat(new BusinessPostingAudit(db.jdbc()).run().nonZero()).isEmpty();
        }
    }

    @Test
    void v7UpgradesAV6DatabaseWithoutFabricatingProcessingState() {
        try (PostgreSQLContainer pg = new PostgreSQLContainer(IMAGE).withCopyFileToContainer(
                MountableFile.forClasspathResource("db/bootstrap/bootstrap.sql"), "/ledgerflow/bootstrap.sql")) {
            pg.start();
            DisposableDatabases.register(pg, 5432);
            DataSource ds = new DriverManagerDataSource(DisposableDatabases.requireDisposable("upgrade test",
                    pg.getJdbcUrl()), pg.getUsername(), pg.getPassword());
            Db db = new Db(pg, ds, JdbcClient.create(ds), new TransactionTemplate(new DataSourceTransactionManager(ds)));
            db.bootstrap();
            Flyway.configure().dataSource(db.as("ledgerflow_migrator", MIGRATOR_PASSWORD)).target("6").load().migrate();
            assertThat(db.currentVersion()).isEqualTo("6");

            // Records with notifications, written at V6 by the 2B services; one payment left unreconciled.
            DataSource runtimeDs = db.as("ledgerflow_runtime", RUNTIME_PASSWORD);
            JdbcClient runtime = JdbcClient.create(runtimeDs);
            DataSourceTransactionManager txm = new DataSourceTransactionManager(runtimeDs);
            java.time.Clock clock = java.time.Clock.systemUTC();
            dev.ledgerflow.domain.common.TenantId t = dev.ledgerflow.domain.common.TenantId.of("t1");
            new TenantRepository(runtime).ensureExists(t);
            new InvoiceIssuanceService(txm, runtime, clock, NotificationMode.OUTBOX).issue(
                    new dev.ledgerflow.domain.invoice.InvoiceSubmission(t, "billing", "inv-1", usd(1000), T0, null));
            IngestionResult pending = new PaymentIngestionService(txm, runtime, clock, NotificationMode.OUTBOX).ingest(
                    dev.ledgerflow.domain.payment.PaymentSubmission.v1(t, "ledgersim", "evt-1", "pay-1",
                            dev.ledgerflow.domain.invoice.InvoiceReference.qualified("billing", "inv-1"), usd(400), T0));
            String before = snapshot(db.jdbc());
            String outboxBefore = db.jdbc().sql("SELECT string_agg(o::text, '|' ORDER BY event_id) FROM outbox o")
                    .query(String.class).single();

            Flyway.configure().dataSource(db.as("ledgerflow_migrator", MIGRATOR_PASSWORD)).target("7").load().migrate();
            assertThat(db.currentVersion()).isEqualTo("7");
            assertThat(snapshot(db.jdbc())).as("existing records untouched").isEqualTo(before);
            assertThat(db.jdbc().sql("SELECT string_agg(o::text, '|' ORDER BY event_id) FROM outbox o")
                    .query(String.class).single()).isEqualTo(outboxBefore);
            assertThat(db.jdbc().sql("SELECT (SELECT count(*) FROM consumer_processed_events) + "
                    + "(SELECT count(*) FROM consumer_quarantine)").query(Long.class).single())
                    .as("no processing history is invented").isZero();
            assertThat(new LedgerAudit(db.jdbc()).run().nonZero()).isEmpty();
            assertThat(new BusinessPostingAudit(db.jdbc()).run().nonZero()).isEmpty();
            assertThat(runtime.sql("""
                    SELECT has_table_privilege('consumer_processed_events', 'INSERT')
                       AND has_table_privilege('consumer_quarantine', 'INSERT')
                       AND NOT has_table_privilege('consumer_processed_events', 'UPDATE')
                       AND NOT has_table_privilege('consumer_quarantine', 'DELETE')""").query(Boolean.class).single())
                    .isTrue();

            // A notification written before V7 is processed normally after the upgrade (since 2E.0 the processor
            // also needs V9's retry tables, as the worker checks at startup).
            db.migratorFlyway().migrate();
            OutboxRepository.Entry note = new OutboxRepository(runtime).findByTenant(t).stream()
                    .filter(e -> e.recordId().equals(pending.ingestId())).findFirst().orElseThrow();
            NotificationProcessor.Result r = new NotificationProcessor("upgrade-it", txm, runtime, clock,
                    NotificationProcessor.Limits.defaults()).process(new NotificationProcessor.Delivery(note.topic(), UUID.randomUUID(), 0, 0,
                    note.partitionKey().getBytes(java.nio.charset.StandardCharsets.UTF_8), note.payload(), 1));
            assertThat(r).isInstanceOf(NotificationProcessor.Completed.class);
            assertThat(new BusinessPostingAudit(db.jdbc()).run().nonZero()).isEmpty();
        }
    }

    @Test
    void v8UpgradesAV7DatabaseKeepingQuarantineEvidenceAndInventingNoTopicIdentity() {
        try (PostgreSQLContainer pg = new PostgreSQLContainer(IMAGE).withCopyFileToContainer(
                MountableFile.forClasspathResource("db/bootstrap/bootstrap.sql"), "/ledgerflow/bootstrap.sql")) {
            pg.start();
            DisposableDatabases.register(pg, 5432);
            DataSource ds = new DriverManagerDataSource(DisposableDatabases.requireDisposable("upgrade test",
                    pg.getJdbcUrl()), pg.getUsername(), pg.getPassword());
            Db db = new Db(pg, ds, JdbcClient.create(ds), new TransactionTemplate(new DataSourceTransactionManager(ds)));
            db.bootstrap();
            Flyway.configure().dataSource(db.as("ledgerflow_migrator", MIGRATOR_PASSWORD)).target("7").load().migrate();
            assertThat(db.currentVersion()).isEqualTo("7");

            // Evidence written at V7 by the runtime role, the way the 2C consumer wrote it (no topic id exists).
            JdbcClient runtime = JdbcClient.create(db.as("ledgerflow_runtime", RUNTIME_PASSWORD));
            for (Object[] row : new Object[][] {
                    {3, 42L, null, new byte[] {0, 1, (byte) 0xff}},
                    {3, 43L, "k".getBytes(java.nio.charset.StandardCharsets.UTF_8), new byte[0]},
                    {5, 0L, new byte[0], null}}) {
                runtime.sql("""
                        INSERT INTO consumer_quarantine (consumer_group, topic, kafka_partition, kafka_offset, record_key,
                                                         record_value, reason, detail)
                        VALUES ('ledgerflow.reconciliation.v1', 'ledger.payment.v1', :p, :o, :k, :v, 'MALFORMED_JSON',
                                'event contract violation MALFORMED_JSON')""")
                        .param("p", row[0]).param("o", row[1]).param("k", row[2]).param("v", row[3]).update();
            }
            String v7Columns = """
                    SELECT string_agg(concat_ws(',', id, consumer_group, topic, kafka_partition, kafka_offset,
                                                encode(record_key, 'hex'), record_key IS NULL, encode(record_value, 'hex'),
                                                record_value IS NULL, reason, detail, claimed_event_id, claimed_tenant_id,
                                                quarantined_at), '|' ORDER BY id) FROM consumer_quarantine""";
            String before = db.jdbc().sql(v7Columns).query(String.class).single();
            String financialBefore = snapshot(db.jdbc());

            Flyway.configure().dataSource(db.as("ledgerflow_migrator", MIGRATOR_PASSWORD)).target("8").load().migrate();
            assertThat(db.currentVersion()).isEqualTo("8");
            assertThat(db.jdbc().sql(v7Columns).query(String.class).single()).as("V7 evidence unchanged").isEqualTo(before);
            assertThat(db.jdbc().sql("SELECT count(*) FROM consumer_quarantine WHERE topic_id IS NOT NULL")
                    .query(Long.class).single()).as("no historical topic id is invented").isZero();
            assertThat(snapshot(db.jdbc())).isEqualTo(financialBefore);
            assertThat(db.jdbc().sql("""
                    SELECT convalidated FROM pg_constraint WHERE conname = 'consumer_quarantine_topic_id_required'""")
                    .query(Boolean.class).single()).as("enforced for new rows, never validated against V7 rows").isFalse();

            // A V7 record redelivered after the upgrade is stored again under its now-known incarnation.
            QuarantineRepository store = new QuarantineRepository(runtime);
            UUID incarnation = UUID.randomUUID();
            assertThat(store.record("ledgerflow.reconciliation.v1", "ledger.payment.v1", incarnation, 3, 42, null,
                    new byte[] {0, 1, (byte) 0xff}, QuarantineRepository.Reason.MALFORMED_JSON, "again", null, null))
                    .isTrue();
            assertThat(store.findByGroup("ledgerflow.reconciliation.v1")).hasSize(4)
                    .filteredOn(q -> q.partition() == 3 && q.offset() == 42)
                    .extracting(QuarantineRepository.Entry::topicId).containsExactlyInAnyOrder(null, incarnation);
            // Nothing may write a row without an incarnation any more, nor give a V7 row one.
            assertThatThrownBy(() -> runtime.sql("""
                    INSERT INTO consumer_quarantine (consumer_group, topic, kafka_partition, kafka_offset, reason, detail)
                    VALUES ('ledgerflow.reconciliation.v1', 'ledger.payment.v1', 3, 44, 'MALFORMED_JSON', 'x')""").update())
                    .hasMessageContaining("consumer_quarantine_topic_id_required");
            assertThatThrownBy(() -> db.jdbc().sql("UPDATE consumer_quarantine SET topic_id = gen_random_uuid() "
                    + "WHERE topic_id IS NULL").update()).hasMessageContaining("immutable");
            assertThat(runtime.sql("""
                    SELECT has_table_privilege('consumer_quarantine', 'INSERT')
                       AND NOT has_table_privilege('consumer_quarantine', 'UPDATE')
                       AND NOT has_table_privilege('consumer_quarantine', 'DELETE')""").query(Boolean.class).single())
                    .isTrue();
            assertThat(new LedgerAudit(db.jdbc()).run().nonZero()).isEmpty();
            assertThat(new BusinessPostingAudit(db.jdbc()).run().nonZero()).isEmpty();
        }
    }

    @Test
    void v9UpgradesAV8DatabaseChangingNoEvidenceAndInventingNoRetryHistory() {
        try (PostgreSQLContainer pg = new PostgreSQLContainer(IMAGE).withCopyFileToContainer(
                MountableFile.forClasspathResource("db/bootstrap/bootstrap.sql"), "/ledgerflow/bootstrap.sql")) {
            pg.start();
            DisposableDatabases.register(pg, 5432);
            DataSource ds = new DriverManagerDataSource(DisposableDatabases.requireDisposable("upgrade test",
                    pg.getJdbcUrl()), pg.getUsername(), pg.getPassword());
            Db db = new Db(pg, ds, JdbcClient.create(ds), new TransactionTemplate(new DataSourceTransactionManager(ds)));
            db.bootstrap();
            Flyway.configure().dataSource(db.as("ledgerflow_migrator", MIGRATOR_PASSWORD)).target("8").load().migrate();
            assertThat(db.currentVersion()).isEqualTo("8");

            // State written at V8 by the runtime role: records, notifications, quarantine evidence of an incarnation.
            DataSource runtimeDs = db.as("ledgerflow_runtime", RUNTIME_PASSWORD);
            JdbcClient runtime = JdbcClient.create(runtimeDs);
            DataSourceTransactionManager txm = new DataSourceTransactionManager(runtimeDs);
            java.time.Clock clock = java.time.Clock.systemUTC();
            dev.ledgerflow.domain.common.TenantId t = dev.ledgerflow.domain.common.TenantId.of("upgrade-v9");
            runtime.sql("INSERT INTO tenants (id) VALUES (:t)").param("t", t.value()).update();
            new InvoiceIssuanceService(txm, runtime, clock, NotificationMode.OUTBOX).issue(
                    new dev.ledgerflow.domain.invoice.InvoiceSubmission(t, "billing", "inv-1", usd(1000), T0, null));
            IngestionResult pending = new PaymentIngestionService(txm, runtime, clock, NotificationMode.OUTBOX).ingest(
                    dev.ledgerflow.domain.payment.PaymentSubmission.v1(t, "ledgersim", "evt-1", "pay-1",
                            dev.ledgerflow.domain.invoice.InvoiceReference.qualified("billing", "inv-1"), usd(400), T0));
            new QuarantineRepository(runtime).record("ledgerflow.reconciliation.v1", "ledger.payment.v1",
                    UUID.randomUUID(), 2, 7, null, new byte[] {0, (byte) 0xff}, QuarantineRepository.Reason.MALFORMED_JSON,
                    "event contract violation MALFORMED_JSON", null, null);
            String evidence = """
                    SELECT (SELECT coalesce(string_agg(q::text, '|' ORDER BY q.id), '') FROM consumer_quarantine q) || '#'
                        || (SELECT coalesce(string_agg(m::text, '|' ORDER BY m.event_id), '') FROM consumer_processed_events m)
                        || '#' || (SELECT string_agg(o::text, '|' ORDER BY event_id) FROM outbox o)""";
            String evidenceBefore = db.jdbc().sql(evidence).query(String.class).single();
            String financialBefore = snapshot(db.jdbc());

            Flyway.configure().dataSource(db.as("ledgerflow_migrator", MIGRATOR_PASSWORD)).target("9").load().migrate();
            assertThat(db.currentVersion()).isEqualTo("9");
            assertThat(snapshot(db.jdbc())).as("financial rows untouched").isEqualTo(financialBefore);
            assertThat(db.jdbc().sql(evidence).query(String.class).single()).as("V7/V8 evidence untouched")
                    .isEqualTo(evidenceBefore);
            assertThat(db.jdbc().sql("""
                    SELECT (SELECT count(*) FROM consumer_failed_records) + (SELECT count(*) FROM consumer_retry_attempts)
                         + (SELECT count(*) FROM consumer_parked_notifications)""").query(Long.class).single())
                    .as("no retry or parking history is invented").isZero();
            for (String table : java.util.List.of("consumer_failed_records", "consumer_retry_attempts",
                    "consumer_parked_notifications")) {
                assertThat(runtime.sql("SELECT has_table_privilege(:t, 'SELECT') AND has_table_privilege(:t, 'INSERT')"
                        + " AND NOT has_table_privilege(:t, 'UPDATE') AND NOT has_table_privilege(:t, 'DELETE')"
                        + " AND NOT has_table_privilege(:t, 'TRUNCATE')").param("t", table).query(Boolean.class).single())
                        .as("runtime role on %s: SELECT and INSERT only", table).isTrue();
            }
            assertThat(new LedgerAudit(db.jdbc()).run().nonZero()).isEmpty();
            assertThat(new BusinessPostingAudit(db.jdbc()).run().nonZero()).isEmpty();

            // A notification written before V9 is processed normally after it.
            OutboxRepository.Entry note = new OutboxRepository(runtime).findByTenant(t).stream()
                    .filter(e -> e.recordId().equals(pending.ingestId())).findFirst().orElseThrow();
            NotificationProcessor.Result r = new NotificationProcessor("upgrade-it", txm, runtime, clock,
                    NotificationProcessor.Limits.defaults()).process(new NotificationProcessor.Delivery(note.topic(),
                    UUID.randomUUID(), 0, 0, note.partitionKey().getBytes(java.nio.charset.StandardCharsets.UTF_8),
                    note.payload(), 1));
            assertThat(r).isInstanceOf(NotificationProcessor.Completed.class);
            assertThat(new BusinessPostingAudit(db.jdbc()).run().nonZero()).isEmpty();
        }
    }

    @Test
    void v10UpgradesAV9DatabaseKeepingParkingEvidenceAndInventingNoRecoveryState() {
        try (PostgreSQLContainer pg = new PostgreSQLContainer(IMAGE).withCopyFileToContainer(
                MountableFile.forClasspathResource("db/bootstrap/bootstrap.sql"), "/ledgerflow/bootstrap.sql")) {
            pg.start();
            DisposableDatabases.register(pg, 5432);
            DataSource ds = new DriverManagerDataSource(DisposableDatabases.requireDisposable("upgrade test",
                    pg.getJdbcUrl()), pg.getUsername(), pg.getPassword());
            Db db = new Db(pg, ds, JdbcClient.create(ds), new TransactionTemplate(new DataSourceTransactionManager(ds)));
            db.bootstrap();
            Flyway.configure().dataSource(db.as("ledgerflow_migrator", MIGRATOR_PASSWORD)).target("9").load().migrate();
            assertThat(db.currentVersion()).isEqualTo("9");

            // At V9: a notification parked by the runtime role, with its failed record and attempt.
            DataSource runtimeDs = db.as("ledgerflow_runtime", RUNTIME_PASSWORD);
            JdbcClient runtime = JdbcClient.create(runtimeDs);
            DataSourceTransactionManager txm = new DataSourceTransactionManager(runtimeDs);
            java.time.Clock clock = java.time.Clock.systemUTC();
            dev.ledgerflow.domain.common.TenantId t = dev.ledgerflow.domain.common.TenantId.of("upgrade-v10");
            runtime.sql("INSERT INTO tenants (id) VALUES (:t)").param("t", t.value()).update();
            new InvoiceIssuanceService(txm, runtime, clock, NotificationMode.OUTBOX).issue(
                    new dev.ledgerflow.domain.invoice.InvoiceSubmission(t, "billing", "inv-1", usd(1000), T0, null));
            IngestionResult pending = new PaymentIngestionService(txm, runtime, clock, NotificationMode.OUTBOX).ingest(
                    dev.ledgerflow.domain.payment.PaymentSubmission.v1(t, "ledgersim", "evt-1", "pay-1",
                            dev.ledgerflow.domain.invoice.InvoiceReference.qualified("billing", "inv-1"), usd(400), T0));
            OutboxRepository.Entry note = new OutboxRepository(runtime).findByTenant(t).stream()
                    .filter(e -> e.recordId().equals(pending.ingestId())).findFirst().orElseThrow();
            String group = "ledgerflow.reconciliation.v1";
            ReconciliationFaults broken = new ReconciliationFaults() {
                @Override
                public void at(Point point) {
                }

                @Override
                public void at(Point point, UUID payment) {
                    if (point == Point.LOCKS_HELD) {
                        throw new IllegalStateException("injected");
                    }
                }
            };
            NotificationProcessor.Result parked = new NotificationProcessor(group, txm, runtime,
                    new NotificationProcessor.Limits(3, 2, 10, 10, 1),
                    new ReconciliationService(txm, runtime, clock, broken)).process(new NotificationProcessor.Delivery(
                    note.topic(), UUID.randomUUID(), 0, 0, note.partitionKey().getBytes(
                    java.nio.charset.StandardCharsets.UTF_8), note.payload(), 1));
            assertThat(parked).isInstanceOf(NotificationProcessor.Parked.class);
            String evidence = """
                    SELECT (SELECT coalesce(string_agg(f::text, '|' ORDER BY f.id), '') FROM consumer_failed_records f)
                        || '#' || (SELECT coalesce(string_agg(a::text, '|' ORDER BY a.failed_record_id, a.attempt_no), '')
                                     FROM consumer_retry_attempts a)
                        || '#' || (SELECT coalesce(string_agg(p::text, '|' ORDER BY p.failed_record_id), '')
                                     FROM consumer_parked_notifications p)
                        || '#' || (SELECT coalesce(string_agg(m::text, '|' ORDER BY m.event_id), '')
                                     FROM consumer_processed_events m)
                        || '#' || (SELECT string_agg(o::text, '|' ORDER BY event_id) FROM outbox o)""";
            String evidenceBefore = db.jdbc().sql(evidence).query(String.class).single();
            String v9Only = """
                    SELECT (SELECT coalesce(string_agg(f::text, '|' ORDER BY f.id), '') FROM consumer_failed_records f)
                        || '#' || (SELECT coalesce(string_agg(a::text, '|' ORDER BY a.failed_record_id, a.attempt_no), '')
                                     FROM consumer_retry_attempts a)
                        || '#' || (SELECT coalesce(string_agg(p::text, '|' ORDER BY p.failed_record_id), '')
                                     FROM consumer_parked_notifications p)""";
            String v9Before = db.jdbc().sql(v9Only).query(String.class).single();
            String financialBefore = snapshot(db.jdbc());

            db.migratorFlyway().migrate();
            assertThat(db.currentVersion()).isEqualTo("10");
            assertThat(snapshot(db.jdbc())).as("financial rows untouched").isEqualTo(financialBefore);
            assertThat(db.jdbc().sql(evidence).query(String.class).single()).as("V7-V9 evidence untouched")
                    .isEqualTo(evidenceBefore);
            assertThat(db.jdbc().sql("""
                    SELECT (SELECT count(*) FROM consumer_recovery_state) + (SELECT count(*) FROM consumer_recovery_events)""")
                    .query(Long.class).single()).as("no recovery state or history is invented").isZero();
            assertThat(runtime.sql("""
                    SELECT has_table_privilege('consumer_recovery_state', 'SELECT')
                       AND has_table_privilege('consumer_recovery_state', 'INSERT')
                       AND NOT has_table_privilege('consumer_recovery_state', 'UPDATE')
                       AND has_column_privilege('consumer_recovery_state', 'status', 'UPDATE')
                       AND NOT has_column_privilege('consumer_recovery_state', 'failed_record_id', 'UPDATE')
                       AND NOT has_table_privilege('consumer_recovery_state', 'DELETE')
                       AND NOT has_table_privilege('consumer_recovery_state', 'TRUNCATE')
                       AND has_table_privilege('consumer_recovery_events', 'SELECT')
                       AND NOT has_table_privilege('consumer_recovery_events', 'UPDATE')
                       AND NOT has_table_privilege('consumer_recovery_events', 'DELETE')
                       AND NOT has_table_privilege('consumer_recovery_events', 'TRUNCATE')""")
                    .query(Boolean.class).single()).as("runtime grants on the V10 tables").isTrue();
            for (String v9 : java.util.List.of("consumer_failed_records", "consumer_retry_attempts",
                    "consumer_parked_notifications")) {
                assertThat(runtime.sql("SELECT has_table_privilege(:t, 'UPDATE') OR has_table_privilege(:t, 'DELETE')"
                        + " OR has_table_privilege(:t, 'TRUNCATE')").param("t", v9).query(Boolean.class).single())
                        .as("V9 %s stays append-only for the runtime role", v9).isFalse();
            }

            // A notification parked before V10 is enrolled and recovered after it, once the cause is gone.
            ParkedRecovery recovery = new ParkedRecovery(new NotificationProcessor(group, txm, runtime, clock,
                    NotificationProcessor.Limits.defaults()), runtime, ParkedRecovery.Limits.defaults());
            ParkedRecovery.PassReport report = recovery.runPass("recovery:upgrade-it", () -> true);
            assertThat(report.enrolled()).isEqualTo(1);
            assertThat(report.count(ParkedRecovery.ItemOutcome.RECOVERED)).isEqualTo(1);
            assertThat(db.jdbc().sql(v9Only).query(String.class).single()).as("V9 evidence untouched by recovery")
                    .isEqualTo(v9Before);
            assertThat(new LedgerAudit(db.jdbc()).run().nonZero()).isEmpty();
            assertThat(new BusinessPostingAudit(db.jdbc()).run().nonZero()).isEmpty();
        }
    }

    private static final java.time.Instant T0 = java.time.Instant.parse("2026-01-01T10:00:00.123456Z");

    private static dev.ledgerflow.domain.money.Money usd(long minor) {
        return dev.ledgerflow.domain.money.Money.ofMinor(minor, dev.ledgerflow.domain.money.CurrencyCode.USD);
    }

    /** Every row of every financial table, as text, in a fixed order. */
    private static String snapshot(JdbcClient jdbc) {
        StringBuilder out = new StringBuilder();
        for (String table : java.util.List.of("tenants", "invoices", "payments", "payment_ingest",
                "payment_ingest_conflicts", "allocations", "journal_transactions", "journal_lines",
                "reconciliation_exceptions")) {
            out.append(table).append(':').append(jdbc.sql("SELECT coalesce(string_agg(t::text, '|' ORDER BY t::text), '') FROM "
                    + table + " t").query(String.class).single()).append('\n');
        }
        return out.toString();
    }

    /** A sealed two-line journal written with raw SQL through the V3 lifecycle. */
    private static void sealedJournal(Db db, String key, String kind, String debitAccount, String creditAccount) {
        db.tx().executeWithoutResult(s -> {
            UUID j = db.jdbc().sql("""
                    INSERT INTO journal_transactions (id, tenant_id, operation_key, kind, currency)
                    VALUES (gen_random_uuid(), 't1', :k, :kind, 'USD') RETURNING id""")
                    .param("k", key).param("kind", kind).query(UUID.class).single();
            db.jdbc().sql("""
                    INSERT INTO journal_lines (tenant_id, journal_id, line_no, account_code, debit_minor, credit_minor)
                    VALUES ('t1', :j, 1, :d, 100, 0), ('t1', :j, 2, :c, 0, 100)""")
                    .param("j", j).param("d", debitAccount).param("c", creditAccount).update();
            db.jdbc().sql("UPDATE journal_transactions SET sealed_at = now() WHERE id = :j").param("j", j).update();
        });
    }
}
