package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

/**
 * Upgrade paths, each in its own disposable container. The V3 and V4 safeguards must refuse data
 * the earlier schema accepted but the new one can neither validate nor allow, and must leave the
 * schema unchanged at the earlier version when they refuse.
 */
class MigrationUpgradeIT {

    private static final DockerImageName IMAGE = DockerImageName.parse(
            System.getProperty("ledgerflow.postgres.image", "postgres:18.7-trixie"))
            .asCompatibleSubstituteFor("postgres");

    private record Db(DataSource ds, JdbcClient jdbc, TransactionTemplate tx) {
        Flyway flyway(String target) {
            var config = Flyway.configure().dataSource(ds);
            return (target == null ? config : config.target(target)).load();
        }

        String currentVersion() {
            return flyway(null).info().current().getVersion().getVersion();
        }
    }

    /** Starts a fresh container at schema V2, applies {@code seedV2}, then hands over for the upgrade. */
    private static void withV2Database(Consumer<Db> seedV2, Consumer<Db> upgrade) {
        withDatabaseAt("2", seedV2, upgrade);
    }

    /** Starts a fresh container at schema {@code version}, applies {@code seed}, then hands over. */
    private static void withDatabaseAt(String version, Consumer<Db> seed, Consumer<Db> upgrade) {
        try (PostgreSQLContainer pg = new PostgreSQLContainer(IMAGE)) {
            pg.start();
            DataSource ds = new DriverManagerDataSource(pg.getJdbcUrl(), pg.getUsername(), pg.getPassword());
            Db db = new Db(ds, JdbcClient.create(ds), new TransactionTemplate(new DataSourceTransactionManager(ds)));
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
            db.flyway(null).migrate();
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
            db.flyway(null).migrate();
            assertThat(db.flyway(null).info().pending()).isEmpty();
            assertThat(db.jdbc().sql("SELECT count(*) FROM journal_transactions").query(Long.class).single()).isOne();
            assertThat(new LedgerAudit(db.jdbc()).run().nonZero()).isEmpty();
            assertThat(new BusinessPostingAudit(db.jdbc()).run().nonZero()).isEmpty();
        });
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
