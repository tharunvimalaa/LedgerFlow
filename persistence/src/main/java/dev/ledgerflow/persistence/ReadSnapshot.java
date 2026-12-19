package dev.ledgerflow.persistence;

import static dev.ledgerflow.persistence.JdbcMapping.instant;

import java.time.Instant;
import java.util.Objects;
import java.util.function.Supplier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Read-only queries that must see one consistent database state (Stage 1E.1).
 *
 * <p>Each call is one {@code REPEATABLE READ, READ ONLY} transaction. In PostgreSQL the snapshot
 * is taken by the first statement, so every query in the call sees exactly the rows committed
 * before that statement, and nothing committed afterwards. The first statement reads
 * {@code statement_timestamp()}, which is reported as the snapshot's {@code asOf}. Nothing is
 * written; the transaction holds no row locks and blocks no writer.
 */
public final class ReadSnapshot {

    private final TransactionTemplate tx;
    private final JdbcClient jdbc;

    public ReadSnapshot(PlatformTransactionManager transactions, JdbcClient jdbc) {
        this.tx = new TransactionTemplate(Objects.requireNonNull(transactions));
        this.tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.tx.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        this.tx.setReadOnly(true);
        this.jdbc = Objects.requireNonNull(jdbc);
    }

    /** A value read from one snapshot, with the time that snapshot was taken. */
    public record Snapshot<T>(Instant asOf, T value) {
        public Snapshot {
            Objects.requireNonNull(asOf, "asOf");
        }
    }

    public <T> Snapshot<T> read(Supplier<T> queries) {
        Objects.requireNonNull(queries, "queries");
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("ReadSnapshot owns its transaction; do not call it inside another");
        }
        return tx.execute(status -> {
            // The first statement fixes the snapshot; its timestamp is the snapshot's as-of time.
            Instant asOf = jdbc.sql("SELECT statement_timestamp() AS as_of")
                    .query((rs, row) -> instant(rs, "as_of")).single();
            return new Snapshot<>(asOf, queries.get());
        });
    }
}
