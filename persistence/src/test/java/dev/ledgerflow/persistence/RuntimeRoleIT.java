package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceSubmission;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.domain.payment.ReconciliationState;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.FlywayException;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.testcontainers.containers.Container.ExecResult;

/**
 * ADR-0008: the application runs as {@code ledgerflow_runtime}, which is not a superuser, owns
 * nothing, and holds exactly the privileges V5, V6, V7, V9 and V10 grant. Everything else is refused by PostgreSQL
 * itself: DDL, disabling triggers, TRUNCATE, DELETE, edits of immutable columns, migration
 * history and migrations. The bootstrap script restores that state from any overprivileged one.
 */
class RuntimeRoleIT extends PostgresTestSupport {

    private static final Instant T0 = Instant.parse("2026-01-01T10:00:00Z");

    /** Every ledger table V1-V10 creates. */
    private static final List<String> LEDGER_TABLES = List.of("tenants", "invoices", "payments", "payment_ingest",
            "payment_ingest_conflicts", "allocations", "journal_transactions", "journal_lines", "reconciliation_exceptions",
            "outbox", "consumer_processed_events", "consumer_quarantine", "consumer_failed_records",
            "consumer_retry_attempts", "consumer_parked_notifications", "consumer_recovery_state",
            "consumer_recovery_events");

    /** The only columns the runtime role may update, per table (V5). */
    private static final Map<String, Set<String>> UPDATABLE = Map.of(
            "invoices", Set.of("allocated_minor", "status", "version"),
            "payments", Set.of("unapplied_minor", "status", "reconciliation_state", "version"),
            "payment_ingest", Set.of("status", "payment_id", "journal_id", "result_code"),
            "journal_transactions", Set.of("sealed_at"),
            // V6 (ADR-0014): publication state only; identity, record reference and payload are not updatable.
            "outbox", Set.of("status", "attempts", "next_attempt_at", "lease_token", "lease_expires_at", "last_error",
                    "published_at", "published_partition", "published_offset"),
            // V10 (ADR-0020): the recovery lifecycle only; never its identity, group or creation time.
            "consumer_recovery_state", Set.of("status", "budget_round", "business_attempts", "infrastructure_attempts",
                    "total_attempts", "next_attempt_at", "lease_token", "lease_owner", "lease_expires_at", "completion",
                    "completed_at", "last_event", "last_category", "last_sql_state", "last_detail", "last_actor",
                    "version", "updated_at"));

    /** Runs {@code sql} as the runtime role in a transaction that is rolled back whatever happens. */
    private static Throwable attempt(String sql) {
        return catchThrowable(() -> TX.executeWithoutResult(s -> {
            s.setRollbackOnly();
            JDBC.sql(sql).update();
        }));
    }

    /** PostgreSQL refuses {@code sql} to the runtime role with insufficient_privilege (42501). */
    private static void assertDenied(String sql) {
        ServerError error = serverError(attempt(sql));
        assertThat(error.sqlState()).as("%s -> %s", sql, error.message()).isEqualTo(INSUFFICIENT_PRIVILEGE);
    }

    private static boolean query(JdbcClient jdbc, String sql) {
        return jdbc.sql(sql).query(Boolean.class).single();
    }

    // ---- who the runtime role is ---------------------------------------------------------------

    @Nested
    class Identity {

        @Test
        void applicationConnectionsAreTheRestrictedRuntimeRole() {
            Map<String, Object> me = JDBC.sql("""
                    SELECT current_user AS cu, session_user AS su, r.rolsuper, r.rolcreatedb, r.rolcreaterole,
                           r.rolreplication, r.rolbypassrls, r.rolinherit
                      FROM pg_roles r WHERE r.rolname = current_user""").query().singleRow();
            assertThat(me).containsEntry("cu", RUNTIME).containsEntry("su", RUNTIME)
                    .containsEntry("rolsuper", false).containsEntry("rolcreatedb", false)
                    .containsEntry("rolcreaterole", false).containsEntry("rolreplication", false)
                    .containsEntry("rolbypassrls", false).containsEntry("rolinherit", false);
            assertThat(JDBC.sql("""
                    SELECT count(*) FROM pg_auth_members a JOIN pg_roles m ON m.oid = a.member
                     WHERE m.rolname = current_user""").query(Long.class).single())
                    .as("member of no other role").isZero();
        }

        @Test
        void runtimeRoleOwnsNothing() {
            assertThat(ADMIN.sql("""
                    SELECT (SELECT count(*) FROM pg_class c JOIN pg_roles r ON r.oid = c.relowner WHERE r.rolname = :r)
                         + (SELECT count(*) FROM pg_proc p JOIN pg_roles r ON r.oid = p.proowner WHERE r.rolname = :r)
                         + (SELECT count(*) FROM pg_namespace n JOIN pg_roles r ON r.oid = n.nspowner WHERE r.rolname = :r)
                         + (SELECT count(*) FROM pg_database d JOIN pg_roles r ON r.oid = d.datdba WHERE r.rolname = :r)""")
                    .param("r", RUNTIME).query(Long.class).single()).isZero();
            assertThat(ADMIN.sql("""
                    SELECT DISTINCT tableowner FROM pg_tables WHERE schemaname = 'public'""").query(String.class).list())
                    .containsExactly(MIGRATOR);
        }

        @Test
        void privilegesAreExactlyTheMigrationGrantList() {
            for (String table : LEDGER_TABLES) {
                for (String privilege : List.of("SELECT", "INSERT")) {
                    assertThat(query(JDBC, "SELECT has_table_privilege('" + table + "', '" + privilege + "')"))
                            .as("%s %s", privilege, table).isTrue();
                }
                for (String privilege : List.of("UPDATE", "DELETE", "TRUNCATE", "REFERENCES", "TRIGGER", "MAINTAIN")) {
                    assertThat(query(JDBC, "SELECT has_table_privilege('" + table + "', '" + privilege + "')"))
                            .as("%s %s", privilege, table).isFalse();
                }
                List<String> updatable = JDBC.sql("""
                        SELECT column_name FROM information_schema.column_privileges
                         WHERE grantee = current_user AND table_name = :t AND privilege_type = 'UPDATE'""")
                        .param("t", table).query(String.class).list();
                assertThat(updatable).as("updatable columns of %s", table)
                        .containsExactlyInAnyOrderElementsOf(UPDATABLE.getOrDefault(table, Set.of()));
            }
            assertThat(query(JDBC, """
                    SELECT has_table_privilege('flyway_schema_history', 'SELECT')
                        OR has_table_privilege('flyway_schema_history', 'INSERT')
                        OR has_table_privilege('flyway_schema_history', 'UPDATE')
                        OR has_table_privilege('flyway_schema_history', 'DELETE')""")).as("migration history").isFalse();
            assertThat(query(JDBC, "SELECT has_schema_privilege('public', 'CREATE')")).isFalse();
            assertThat(query(JDBC, "SELECT has_database_privilege(current_database(), 'CREATE')")).isFalse();
            assertThat(query(JDBC, "SELECT has_database_privilege(current_database(), 'TEMPORARY')")).isFalse();
            assertThat(query(JDBC, "SELECT has_parameter_privilege('session_replication_role', 'SET')")).isFalse();
        }

        @Test
        void tenantScopedForeignKeysAreStillInPlace() {
            // V5's matching trigger reports first, but the V2 tenant-scoped FKs remain as a backstop.
            assertThat(OWNER.sql("""
                    SELECT conname FROM pg_constraint
                     WHERE conrelid = 'allocations'::regclass AND contype = 'f' AND convalidated""")
                    .query(String.class).list()).contains("allocations_payment_fk", "allocations_invoice_fk");
        }
    }

    // ---- what the runtime role cannot do ---------------------------------------------------------

    @Nested
    class Refusals {

        @Test
        void noDdl() {
            assertDenied("ALTER TABLE invoices ADD COLUMN backdoor int");
            assertDenied("ALTER TABLE invoices DROP CONSTRAINT invoices_allocation_bounds");
            assertDenied("ALTER TABLE allocations RENAME TO allocations_old");
            assertDenied("DROP TABLE allocations");
            assertDenied("CREATE TABLE shadow (id int)");
            assertDenied("CREATE TEMP TABLE scratch (id int)");
            assertDenied("CREATE INDEX invoices_backdoor_idx ON invoices (status)");
            assertDenied("CREATE FUNCTION public.backdoor() RETURNS int LANGUAGE sql AS 'SELECT 1'");
            assertDenied("CREATE OR REPLACE FUNCTION ledger_journal_seal() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'");
            assertDenied("DROP FUNCTION ledger_invoice_issuance_problem(text, uuid)");
            assertDenied("CREATE TRIGGER backdoor BEFORE INSERT ON invoices FOR EACH ROW EXECUTE FUNCTION ledger_reject_mutation()");
            assertDenied("CREATE SCHEMA shadow");
        }

        @Test
        void noTriggerDisabling() {
            assertDenied("ALTER TABLE allocations DISABLE TRIGGER allocations_require_journal");
            assertDenied("ALTER TABLE invoices DISABLE TRIGGER invoices_require_issuance_journal");
            assertDenied("ALTER TABLE journal_transactions DISABLE TRIGGER ALL");
            assertDenied("ALTER TABLE journal_lines DISABLE TRIGGER USER");
            assertDenied("DROP TRIGGER allocations_match_payment_reference ON allocations");
            assertDenied("SET session_replication_role = replica");
            assertDenied("SET LOCAL session_replication_role = replica");
        }

        @Test
        void noTruncateOrDelete() {
            for (String table : LEDGER_TABLES) {
                assertDenied("TRUNCATE " + table + " CASCADE");
                assertDenied("DELETE FROM " + table);
            }
        }

        @Test
        void noMutationOfImmutableColumns() {
            assertDenied("UPDATE invoices SET amount_minor = 1");
            assertDenied("UPDATE invoices SET external_ref = 'x'");
            assertDenied("UPDATE payments SET amount_minor = 1");
            assertDenied("UPDATE payments SET invoice_ref = 'x'");
            assertDenied("UPDATE allocations SET amount_minor = 1");
            assertDenied("UPDATE journal_lines SET debit_minor = 1");
            assertDenied("UPDATE journal_transactions SET operation_key = 'x'");
            assertDenied("UPDATE payment_ingest SET amount_minor = 1");
            assertDenied("UPDATE payment_ingest_conflicts SET amount_minor = 1");
            assertDenied("UPDATE reconciliation_exceptions SET reason_code = 'MISSING_REFERENCE'");
            assertDenied("UPDATE tenants SET id = 'x'");
            assertDenied("UPDATE outbox SET payload = '\\x00'");
            assertDenied("UPDATE outbox SET event_id = gen_random_uuid()");
            assertDenied("UPDATE outbox SET partition_key = 'x'");
        }

        @Test
        void grantedColumnsStillHitTheImmutabilityTriggers() {
            // A sealed journal's sealed_at is updatable by grant, but the V3 trigger refuses any edit.
            TenantId t = newTenant();
            UUID j = TX.execute(s -> RawLedger.sealedJournal(JDBC, t, "op-1", "PAYMENT_RECEIVED", "CASH",
                    "UNAPPLIED_RECEIPTS", 10));
            assertThat(attempt("UPDATE journal_transactions SET sealed_at = now() WHERE id = '" + j + "'"))
                    .hasMessageContaining("is sealed and immutable");
        }

        @Test
        void noMigrationHistoryAndNoMigrations() {
            assertDenied("SELECT * FROM flyway_schema_history");
            assertDenied("INSERT INTO flyway_schema_history (installed_rank, description, type, script, installed_by, execution_time, success)"
                    + " VALUES (999, 'x', 'SQL', 'x', 'x', 0, true)");
            assertDenied("DELETE FROM flyway_schema_history");
            assertThatThrownBy(() -> Flyway.configure().dataSource(DATA_SOURCE).load().migrate())
                    .isInstanceOf(FlywayException.class);
            assertDenied("SELECT ledgerflow_apply_runtime_grants()");
        }

        @Test
        void noPrivilegeEscalation() {
            assertDenied("SET ROLE ledgerflow_migrator");
            assertDenied("SET SESSION AUTHORIZATION ledgerflow_migrator");
            assertDenied("ALTER ROLE ledgerflow_runtime SUPERUSER");
            assertDenied("ALTER ROLE ledgerflow_runtime BYPASSRLS");
            assertDenied("CREATE ROLE backdoor");
            assertDenied("GRANT ledgerflow_migrator TO ledgerflow_runtime");
            assertDenied("ALTER TABLE invoices OWNER TO ledgerflow_runtime");
            // GRANT by a non-owner is a no-op with a warning in PostgreSQL: prove nothing was granted.
            Boolean granted = TX.execute(s -> {
                s.setRollbackOnly();
                JDBC.sql("GRANT DELETE, TRUNCATE ON invoices TO ledgerflow_runtime").update();
                return query(JDBC, "SELECT has_table_privilege('invoices', 'DELETE') OR has_table_privilege('invoices', 'TRUNCATE')");
            });
            assertThat(granted).isFalse();
        }
    }

    // ---- what it can do: a complete business flow -------------------------------------------------

    @Test
    void validBusinessTransactionsCommitAsTheRuntimeRole() {
        DataSourceTransactionManager txm = new DataSourceTransactionManager(DATA_SOURCE);
        InvoiceIssuanceService issuance = new InvoiceIssuanceService(txm, JDBC, Clock.systemUTC());
        PaymentIntake intake = new PaymentIntake(txm, JDBC, Clock.systemUTC());
        TenantId t = newTenant();
        Money hundred = Money.ofMinor(100, CurrencyCode.USD);

        assertThat(issuance.issue(new InvoiceSubmission(t, "billing", "inv-1", hundred, T0, null)).outcome())
                .isEqualTo(InvoiceIssuanceService.Outcome.CREATED);
        PaymentIntake.Result paid = intake.receive(PaymentSubmission.v1(t, "ledgersim", "evt-1", "pay-1",
                InvoiceReference.qualified("billing", "inv-1"), hundred, T0));
        assertThat(paid.ingestion().outcome()).isEqualTo(IngestionResult.Outcome.ACCEPTED);

        assertThat(new PaymentRepository(JDBC).findById(t, paid.ingestion().paymentId()).orElseThrow()
                .reconciliationState()).isEqualTo(ReconciliationState.RECONCILED);
        assertThat(JDBC.sql("SELECT kind FROM journal_transactions WHERE tenant_id = :t ORDER BY kind")
                .param("t", t.value()).query(String.class).list())
                .containsExactly("ALLOCATION", "INVOICE_ISSUED", "PAYMENT_RECEIVED");
        assertThat(new BusinessPostingAudit(JDBC).run(t).nonZero()).isEmpty();
    }

    // ---- the bootstrap script ---------------------------------------------------------------------

    @Nested
    class Bootstrap {

        /**
         * Everything that defines what the runtime role can do in the connected database: role
         * attributes, memberships, settings, parameter grants, database, schema, default, table,
         * column and sequence privileges (its own and PUBLIC's), and ownership.
         */
        private static String privilegeSnapshot(JdbcClient admin) {
            return admin.sql("""
                    WITH rt AS (SELECT oid FROM pg_roles WHERE rolname = 'ledgerflow_runtime'),
                    grantees AS (SELECT oid FROM rt UNION ALL SELECT 0::oid)
                    SELECT coalesce(string_agg(x, E'\\n' ORDER BY x), '') FROM (
                      SELECT format('attributes super=%s createdb=%s createrole=%s repl=%s bypassrls=%s inherit=%s login=%s',
                                    rolsuper, rolcreatedb, rolcreaterole, rolreplication, rolbypassrls, rolinherit, rolcanlogin) AS x
                        FROM pg_roles WHERE rolname = 'ledgerflow_runtime'
                      UNION ALL
                      SELECT 'member of ' || g.rolname FROM pg_auth_members a JOIN pg_roles g ON g.oid = a.roleid
                       WHERE a.member IN (SELECT oid FROM rt)
                      UNION ALL
                      SELECT 'setting ' || array_to_string(s.setconfig, ',') FROM pg_db_role_setting s
                       WHERE s.setrole IN (SELECT oid FROM rt)
                      UNION ALL
                      SELECT 'parameter ' || p.parname || ' ' || a.privilege_type
                        FROM pg_parameter_acl p, aclexplode(p.paracl) a WHERE a.grantee IN (SELECT oid FROM rt)
                      UNION ALL
                      SELECT 'database ' || a.grantee::text || ' ' || a.privilege_type
                        FROM pg_database d, aclexplode(d.datacl) a
                       WHERE d.datname = current_database() AND a.grantee IN (SELECT oid FROM grantees)
                      UNION ALL
                      SELECT 'schema ' || n.nspname || ' ' || a.grantee::text || ' ' || a.privilege_type
                        FROM pg_namespace n, aclexplode(n.nspacl) a
                       WHERE n.nspname = 'public' AND a.grantee IN (SELECT oid FROM grantees)
                      UNION ALL
                      SELECT 'default ' || d.defaclobjtype::text || ' ' || a.privilege_type
                        FROM pg_default_acl d, aclexplode(d.defaclacl) a WHERE a.grantee IN (SELECT oid FROM rt)
                      UNION ALL
                      SELECT 'relation ' || c.relname || ' ' || a.grantee::text || ' ' || a.privilege_type
                        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace, aclexplode(c.relacl) a
                       WHERE n.nspname = 'public' AND a.grantee IN (SELECT oid FROM grantees)
                      UNION ALL
                      SELECT 'column ' || c.relname || '.' || at.attname || ' ' || a.grantee::text || ' ' || a.privilege_type
                        FROM pg_attribute at JOIN pg_class c ON c.oid = at.attrelid
                        JOIN pg_namespace n ON n.oid = c.relnamespace, aclexplode(at.attacl) a
                       WHERE n.nspname = 'public' AND a.grantee IN (SELECT oid FROM grantees)
                      UNION ALL
                      SELECT 'owns ' || c.relname FROM pg_class c WHERE c.relowner IN (SELECT oid FROM rt)
                      UNION ALL
                      SELECT 'owns database' FROM pg_database d
                       WHERE d.datname = current_database() AND d.datdba IN (SELECT oid FROM rt)
                    ) s""").query(String.class).single();
        }

        @Test
        void repairsAPreviouslyOverprivilegedRuntimeRoleToExactlyTheGrantedState() {
            try (ScratchDatabase db = new ScratchDatabase("roles")) {
                String expected = privilegeSnapshot(db.admin);
                assertThat(expected).contains("relation invoices").doesNotContain("member of");

                // Everything an operator, an earlier script or an attacker with admin access might leave behind.
                for (String sql : List.of(
                        "ALTER ROLE ledgerflow_runtime SUPERUSER CREATEDB CREATEROLE REPLICATION BYPASSRLS INHERIT",
                        "GRANT ledgerflow_migrator TO ledgerflow_runtime",
                        "GRANT pg_write_all_data TO ledgerflow_runtime",
                        "GRANT pg_read_all_data TO ledgerflow_runtime GRANTED BY ledgerflow_migrator",
                        "ALTER ROLE ledgerflow_runtime SET work_mem = '8MB'",
                        "ALTER ROLE ledgerflow_runtime IN DATABASE " + db.name + " SET work_mem = '16MB'",
                        "GRANT SET ON PARAMETER session_replication_role TO ledgerflow_runtime",
                        "GRANT ALL ON DATABASE " + db.name + " TO ledgerflow_runtime",
                        "GRANT ALL ON SCHEMA public TO ledgerflow_runtime",
                        "GRANT ALL ON ALL TABLES IN SCHEMA public TO ledgerflow_runtime",
                        "GRANT SELECT ON flyway_schema_history TO PUBLIC",
                        "GRANT DELETE ON allocations TO PUBLIC",
                        "ALTER DEFAULT PRIVILEGES FOR ROLE ledgerflow_migrator GRANT ALL ON TABLES TO ledgerflow_runtime",
                        "ALTER DEFAULT PRIVILEGES FOR ROLE ledgerflow_migrator IN SCHEMA public GRANT ALL ON TABLES TO ledgerflow_runtime",
                        "CREATE TABLE public.runtime_owned (id int)",
                        "ALTER TABLE public.runtime_owned OWNER TO ledgerflow_runtime")) {
                    if (sql.contains("GRANTED BY ledgerflow_migrator")) {
                        // A grant recorded under another grantor: the migrator needs ADMIN to make it.
                        db.admin.sql("GRANT pg_read_all_data TO ledgerflow_migrator WITH ADMIN OPTION").update();
                    }
                    db.admin.sql(sql).update();
                }
                String overprivileged = privilegeSnapshot(db.admin);
                assertThat(overprivileged).isNotEqualTo(expected)
                        .contains("attributes super=t createdb=t", "member of ledgerflow_migrator", "member of pg_write_all_data",
                                "member of pg_read_all_data", "setting work_mem", "parameter session_replication_role",
                                "relation flyway_schema_history", "default r", "owns runtime_owned");

                PostgresTestSupport.bootstrap(db.name);

                assertThat(privilegeSnapshot(db.admin)).as("exactly the freshly bootstrapped and migrated state")
                        .isEqualTo(expected);
                assertThat(db.admin.sql("SELECT tableowner FROM pg_tables WHERE tablename = 'runtime_owned'")
                        .query(String.class).single()).as("kept, not dropped, and handed to the migrator").isEqualTo(MIGRATOR);
                assertThat(db.admin.sql("""
                        SELECT count(*) FROM pg_auth_members a JOIN pg_roles m ON m.oid = a.member
                         WHERE m.rolname = 'ledgerflow_migrator'""").query(Long.class).single())
                        .as("the migrator's memberships are removed too").isZero();
                // And the repaired role is restricted again in practice.
                assertThatThrownBy(() -> db.jdbc.sql("TRUNCATE allocations").update()).hasMessageContaining("permission denied");
                assertThatThrownBy(() -> db.jdbc.sql("SELECT count(*) FROM flyway_schema_history").query(Long.class).single())
                        .hasMessageContaining("permission denied");
                assertThatThrownBy(() -> db.jdbc.sql("SET session_replication_role = replica").update())
                        .hasMessageContaining("permission denied");
                assertThat(db.jdbc.sql("SELECT count(*) FROM invoices").query(Long.class).single()).isZero();

                PostgresTestSupport.bootstrap(db.name);
                assertThat(privilegeSnapshot(db.admin)).as("a further run changes nothing").isEqualTo(expected);
            } finally {
                // Roles are cluster-wide: whatever happened above, put the shared database back
                // (the bootstrap itself revokes the memberships, with CASCADE).
                PostgresTestSupport.bootstrap(POSTGRES.getDatabaseName());
            }
            assertThat(query(JDBC, "SELECT has_table_privilege('invoices', 'DELETE')")).isFalse();
        }

        @Test
        void refusesToRunAsAnythingButTheSuperuser() {
            ExecResult result = runBootstrap(POSTGRES.getDatabaseName(), MIGRATOR_PASSWORD, RUNTIME_PASSWORD, MIGRATOR);
            assertThat(result.getExitCode()).isNotZero();
            assertThat(result.getStderr()).contains("bootstrap refused: ledgerflow_migrator is not a superuser");
        }

        @Test
        void refusesToRunWithoutPasswords() throws Exception {
            ExecResult result = POSTGRES.execInContainer("psql", "-X", "-q", "-v", "ON_ERROR_STOP=1",
                    "-U", POSTGRES.getUsername(), "-d", POSTGRES.getDatabaseName(), "-f", "/ledgerflow/bootstrap.sql");
            assertThat(result.getExitCode()).isEqualTo(3);
            assertThat(result.getStdout() + result.getStderr()).contains("bootstrap refused: pass -v migrator_password");
        }
    }
}
