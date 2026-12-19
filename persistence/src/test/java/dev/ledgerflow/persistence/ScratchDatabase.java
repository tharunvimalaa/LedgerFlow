package dev.ledgerflow.persistence;

import java.time.Clock;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;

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

    private final JdbcClient admin;

    ScratchDatabase(PostgreSQLContainer postgres, JdbcClient admin, String prefix) {
        this.admin = admin;
        this.name = prefix + "_" + ProcessHandle.current().pid() + "_" + SEQ.incrementAndGet();
        admin.sql("CREATE DATABASE " + name).update();
        DataSource ds = new DriverManagerDataSource("jdbc:postgresql://" + postgres.getHost() + ":"
                + postgres.getMappedPort(5432) + "/" + name, postgres.getUsername(), postgres.getPassword());
        Flyway.configure().dataSource(ds).load().migrate();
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

    /** Runs {@code sql} with every trigger (and so every V2-V4 guard) disabled: superuser tampering. */
    void tamper(String sql) {
        tx.executeWithoutResult(s -> {
            jdbc.sql("SET LOCAL session_replication_role = replica").update();
            jdbc.sql(sql).update();
        });
    }

    @Override
    public void close() {
        admin.sql("DROP DATABASE IF EXISTS " + name + " WITH (FORCE)").update();
    }
}
