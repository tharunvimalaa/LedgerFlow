package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.output.MigrateResult;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/** Runs the real Flyway migrations against the pinned PostgreSQL image. */
@Testcontainers
class BaselineMigrationIT {

    static final DockerImageName IMAGE = DockerImageName.parse(
            System.getProperty("ledgerflow.postgres.image", "postgres:18.7-trixie"))
            .asCompatibleSubstituteFor("postgres");

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(IMAGE);

    static MigrateResult migrateResult;

    @BeforeAll
    static void migrate() {
        migrateResult = Flyway.configure()
                .dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
                .load()
                .migrate();
    }

    private static Connection connect() throws SQLException {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    @Test
    void migrationsApplyCleanly() {
        assertThat(migrateResult.success).isTrue();
        assertThat(migrateResult.targetSchemaVersion).isEqualTo("1");
    }

    @Test
    void runsOnPostgresMajorVersion18() throws SQLException {
        try (Connection c = connect(); Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SHOW server_version_num")) {
            rs.next();
            assertThat(Integer.parseInt(rs.getString(1)) / 10000).isEqualTo(18);
        }
    }

    @Test
    void tenantIdFormatIsEnforcedByTheDatabase() throws SQLException {
        try (Connection c = connect(); Statement s = c.createStatement()) {
            s.executeUpdate("INSERT INTO tenants(id) VALUES ('demo-tenant')");
            assertThatThrownBy(() -> s.executeUpdate("INSERT INTO tenants(id) VALUES ('Bad Tenant!')"))
                    .isInstanceOf(SQLException.class)
                    .hasMessageContaining("tenants_id_format");
        }
    }

    @Test
    void reRunningMigrationsIsANoOp() {
        MigrateResult again = Flyway.configure()
                .dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
                .load()
                .migrate();
        assertThat(again.migrationsExecuted).isZero();
    }
}
