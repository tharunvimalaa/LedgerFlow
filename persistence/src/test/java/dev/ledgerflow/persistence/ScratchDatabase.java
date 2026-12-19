package dev.ledgerflow.persistence;

import java.time.Clock;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * A brand-new, fully migrated database in the test container, dropped on {@link #close()}. Used
 * where a test must audit or sweep the whole database, or introduce defects that must never reach
 * the shared test database.
 */
final class ScratchDatabase implements AutoCloseable {

    private static final AtomicInteger SEQ = new AtomicInteger();

    final String name;
    final JdbcClient jdbc;
    final DataSourceTransactionManager txm;
    final TransactionTemplate tx;
    final InvoiceIssuanceService issuance;
    final PaymentIntake intake;
    final PaymentIngestionService ingestion;
    final ReconciliationService reconciliation;
    final PostingService posting;
    final BusinessPostingAudit audit;
    final LedgerAudit ledgerAudit;

    /** The table owner (migration role) of this database: not a superuser. */
    final JdbcClient owner;
    private final DataSource ownerDs;

    /** Every V5 trigger, as "table trigger". */
    static final List<String> V5_TRIGGERS = List.of(
            "invoices invoices_require_issuance_journal",
            "allocations allocations_match_payment_reference",
            "allocations allocations_require_journal",
            "journal_transactions journal_transactions_business_kind",
            "journal_transactions journal_transactions_require_owner");
    /** The bootstrap administrator (superuser) connected to this database. */
    final JdbcClient admin;

    /** Bootstraps and migrates exactly as production does; {@link #jdbc} is the runtime role. */
    ScratchDatabase(String prefix) {
        this.name = prefix + "_" + ProcessHandle.current().pid() + "_" + SEQ.incrementAndGet();
        PostgresTestSupport.ADMIN.sql("CREATE DATABASE " + name).update();
        try {
            PostgresTestSupport.bootstrap(name);
            this.ownerDs = PostgresTestSupport.migratorDataSource(name);
            Flyway.configure().dataSource(ownerDs).load().migrate();
        } catch (RuntimeException | Error e) {
            close();                // a constructor that fails has no owner to close it: never leak the database
            throw e;
        }
        this.owner = JdbcClient.create(ownerDs);
        this.admin = JdbcClient.create(PostgresTestSupport.adminDataSource(name));
        DataSource ds = PostgresTestSupport.runtimeDataSource(name);
        this.jdbc = JdbcClient.create(ds);
        this.txm = new DataSourceTransactionManager(ds);
        this.tx = new TransactionTemplate(txm);
        Clock clock = Clock.systemUTC();
        this.issuance = new InvoiceIssuanceService(txm, jdbc, clock);
        this.intake = new PaymentIntake(txm, jdbc, clock);
        this.ingestion = new PaymentIngestionService(txm, jdbc, clock);
        this.reconciliation = new ReconciliationService(txm, jdbc, clock);
        this.posting = new PostingService(jdbc, clock);
        this.audit = new BusinessPostingAudit(jdbc);
        this.ledgerAudit = new LedgerAudit(jdbc);
    }

    /**
     * Runs {@code sql} as the superuser with every trigger (and so every V2-V5 guard) disabled:
     * tampering the runtime role cannot do (see RuntimeRoleIT). CHECK, unique and FK constraints
     * still apply.
     */
    void tamper(String sql) {
        DataSource ds = PostgresTestSupport.adminDataSource(name);
        new TransactionTemplate(new DataSourceTransactionManager(ds)).executeWithoutResult(s -> {
            JdbcClient superuser = JdbcClient.create(ds);
            superuser.sql("SET LOCAL session_replication_role = replica").update();
            superuser.sql(sql).update();
        });
    }

    /**
     * Commits {@code work} as the table owner with only the V5 triggers disabled, so a defect V5
     * refuses can still be staged for the audit while every V2-V4 guard stays active. The
     * runtime role cannot do this (see RuntimeRoleIT). The triggers are re-enabled afterwards.
     */
    void withV5ChecksDisabled(Consumer<JdbcClient> work) {
        try {
            new TransactionTemplate(new DataSourceTransactionManager(ownerDs)).executeWithoutResult(s -> {
                for (String trigger : V5_TRIGGERS) {
                    String[] parts = trigger.split(" ");
                    owner.sql("ALTER TABLE " + parts[0] + " DISABLE TRIGGER " + parts[1]).update();
                }
                work.accept(owner);
            });
        } finally {
            for (String trigger : V5_TRIGGERS) {
                String[] parts = trigger.split(" ");
                owner.sql("ALTER TABLE " + parts[0] + " ENABLE TRIGGER " + parts[1]).update();
            }
        }
    }

    @Override
    public void close() {
        PostgresTestSupport.ADMIN.sql("DROP DATABASE IF EXISTS " + name + " WITH (FORCE)").update();
    }
}
