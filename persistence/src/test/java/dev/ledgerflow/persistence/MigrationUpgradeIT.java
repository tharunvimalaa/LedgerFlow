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
 * Upgrade paths from V2 to the latest schema, each in its own disposable container. The V3
 * safeguards must refuse to upgrade data that V2 accepted but V3 can neither validate nor allow,
 * and must leave the schema unchanged at V2 when they refuse.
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
        try (PostgreSQLContainer pg = new PostgreSQLContainer(IMAGE)) {
            pg.start();
            DataSource ds = new DriverManagerDataSource(pg.getJdbcUrl(), pg.getUsername(), pg.getPassword());
            Db db = new Db(ds, JdbcClient.create(ds), new TransactionTemplate(new DataSourceTransactionManager(ds)));
            db.flyway("2").migrate();
            assertThat(db.currentVersion()).isEqualTo("2");
            seedV2.accept(db);
            upgrade.accept(db);
        }
    }

    private static void tenant(Db db) {
        db.jdbc().sql("INSERT INTO tenants (id) VALUES ('t1')").update();
    }

    private static UUID invoice(Db db, String ref, long amount) {
        return db.jdbc().sql("""
                INSERT INTO invoices (id, tenant_id, source, external_ref, amount_minor, currency, issued_at, status, payload_hash)
                VALUES (gen_random_uuid(), 't1', 'billing', :ref, :a, 'USD', now(), 'OPEN', sha256('x'::bytea)) RETURNING id""")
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
    void upgradeSucceedsWhenV2DataIsCompatible() {
        withV2Database(db -> {
            tenant(db);
            UUID inv = invoice(db, "inv-1", 100);
            allocate(db, payment(db, "pay-1", 60), inv, 60, "alloc-1");
            allocate(db, payment(db, "pay-2", 40), inv, 40, "alloc-2");
        }, db -> {
            db.flyway(null).migrate();
            assertThat(db.flyway(null).info().pending()).isEmpty();
            assertThat(Integer.parseInt(db.currentVersion())).isGreaterThanOrEqualTo(3);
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
}
