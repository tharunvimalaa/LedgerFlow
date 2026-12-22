package dev.ledgerflow.worker.ops;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.worker.outbox.WorkerTestSupport;
import java.util.List;
import java.util.Map;
import org.flywaydb.core.api.output.MigrateResult;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/**
 * The deployment's one-shot migrator (Stage 3A, ADR-0024) against disposable databases: it reaches the same history,
 * with identical checksums, as the plain Flyway path the other tests use, is a no-op when the schema is current, and
 * refuses a checksum mismatch without changing anything.
 */
class DatabaseMigrationMainIT extends WorkerTestSupport {

    private static final String HISTORY = "SELECT version, description, type, script, checksum, success"
            + " FROM flyway_schema_history ORDER BY installed_rank";

    @Test
    void itMigratesToTheSameHistoryAsTheReferencePathAndIsIdempotent() {
        try (Database reference = new Database(); Database partial = new Database("1")) {
            DatabaseMigrationMain.Config config = new DatabaseMigrationMain.Config(
                    jdbcUrl(partial.name), "ledgerflow_migrator", MIGRATOR_PASSWORD);

            MigrateResult first = DatabaseMigrationMain.migrate(config);
            assertThat(first.migrationsExecuted).isPositive();
            assertThat(DatabaseMigrationMain.migrate(config).migrationsExecuted).isZero();

            List<Map<String, Object>> expected = history(reference.name);
            assertThat(expected).hasSizeGreaterThanOrEqualTo(10);
            assertThat(history(partial.name)).isEqualTo(expected);
        }
    }

    @Test
    void itRefusesAChecksumMismatchAndChangesNothing() {
        try (Database db = new Database()) {
            // An edited, already applied migration: the recorded checksum no longer matches the file.
            owner(db.name).sql("UPDATE flyway_schema_history SET checksum = checksum + 1 WHERE version = '3'").update();
            List<Map<String, Object>> before = history(db.name);
            DatabaseMigrationMain.Config config = new DatabaseMigrationMain.Config(
                    jdbcUrl(db.name), "ledgerflow_migrator", MIGRATOR_PASSWORD);

            assertThatThrownBy(() -> DatabaseMigrationMain.migrate(config)).hasMessageContaining("checksum");
            assertThat(history(db.name)).isEqualTo(before);
        }
    }

    private static List<Map<String, Object>> history(String database) {
        return owner(database).sql(HISTORY).query().listOfRows();
    }

    /** The container's administrator on one disposable database (the runtime role cannot read the history). */
    private static JdbcClient owner(String database) {
        return JdbcClient.create(new DriverManagerDataSource(jdbcUrl(database), POSTGRES.getUsername(),
                POSTGRES.getPassword()));
    }
}
