package dev.ledgerflow.worker.ops;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import org.junit.jupiter.api.Test;

class DatabaseMigrationMainTest {

    /** Regression (Stage 3A review): no default database, and no silent fallback to the runtime URL. */
    @Test
    void itRequiresAnExplicitMigrationUrl() {
        for (Map<String, String> env : java.util.List.of(
                Map.<String, String>of(),
                Map.of("LEDGERFLOW_DB_URL", "jdbc:postgresql://127.0.0.1:15432/ledgerflow"),
                Map.of("LEDGERFLOW_MIGRATION_URL", "  "),
                Map.of("LEDGERFLOW_MIGRATION_USER", "ledgerflow_migrator", "LEDGERFLOW_MIGRATION_PASSWORD", "x"))) {
            assertThatThrownBy(() -> DatabaseMigrationMain.Config.fromEnvironment(env)).as(env.toString())
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("LEDGERFLOW_MIGRATION_URL is required");
        }
    }

    @Test
    void itReadsTheExplicitSettingsAndRedactsSecrets() {
        DatabaseMigrationMain.Config d = DatabaseMigrationMain.Config.fromEnvironment(Map.of(
                "LEDGERFLOW_MIGRATION_URL", "jdbc:postgresql://postgres:5432/ledgerflow"));
        assertThat(d.jdbcUrl()).isEqualTo("jdbc:postgresql://postgres:5432/ledgerflow");
        assertThat(d.user()).isEqualTo("ledgerflow_migrator");

        DatabaseMigrationMain.Config c = DatabaseMigrationMain.Config.fromEnvironment(Map.of(
                "LEDGERFLOW_DB_URL", "jdbc:postgresql://ignored:5432/x",
                "LEDGERFLOW_MIGRATION_URL", "jdbc:postgresql://postgres:5432/ledgerflow?password=hunter2",
                "LEDGERFLOW_MIGRATION_USER", "m", "LEDGERFLOW_MIGRATION_PASSWORD", "s3cret"));
        assertThat(c.jdbcUrl()).startsWith("jdbc:postgresql://postgres:5432/");
        assertThat(c.user()).isEqualTo("m");
        assertThat(c.toString()).doesNotContain("hunter2").doesNotContain("s3cret");
    }

    @Test
    void itRefusesAnythingButAPostgresqlUrl() {
        assertThatThrownBy(() -> DatabaseMigrationMain.Config.fromEnvironment(Map.of(
                "LEDGERFLOW_MIGRATION_URL", "jdbc:h2:mem:x"))).hasMessageContaining("jdbc:postgresql://");
    }
}
