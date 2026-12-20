package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.testsupport.DisposableDatabases;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/**
 * Boots the full API against a real PostgreSQL container set up as ADR-0008 prescribes: the
 * container superuser runs the bootstrap script, Flyway migrates as {@code ledgerflow_migrator},
 * and the application pool connects as the restricted {@code ledgerflow_runtime}.
 */
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ApiHealthIT {

    private static final String MIGRATOR_PASSWORD = "api-it-migrator";
    private static final String RUNTIME_PASSWORD = "api-it-runtime";

    @Container
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(DockerImageName.parse(
            System.getProperty("ledgerflow.postgres.image", "postgres:18.7-trixie"))
            .asCompatibleSubstituteFor("postgres"))
            .withCopyFileToContainer(MountableFile.forClasspathResource("db/bootstrap/bootstrap.sql"),
                    "/ledgerflow/bootstrap.sql");

    /** Runs the bootstrap (before the context, so before Flyway) and wires the two connections. */
    @DynamicPropertySource
    static void databaseRoles(DynamicPropertyRegistry registry) throws Exception {
        DisposableDatabases.register(POSTGRES, 5432);
        ExecResult result = POSTGRES.execInContainer("psql", "-X", "-q", "-v", "ON_ERROR_STOP=1",
                "-v", "migrator_password=" + MIGRATOR_PASSWORD, "-v", "runtime_password=" + RUNTIME_PASSWORD,
                "-U", POSTGRES.getUsername(), "-d", POSTGRES.getDatabaseName(), "-f", "/ledgerflow/bootstrap.sql");
        if (result.getExitCode() != 0) {
            throw new IllegalStateException("bootstrap failed: " + result.getStderr());
        }
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", () -> "ledgerflow_runtime");
        registry.add("spring.datasource.password", () -> RUNTIME_PASSWORD);
        registry.add("spring.flyway.url", POSTGRES::getJdbcUrl);
        registry.add("spring.flyway.user", () -> "ledgerflow_migrator");
        registry.add("spring.flyway.password", () -> MIGRATOR_PASSWORD);
    }

    @LocalServerPort
    int port;

    @Autowired
    JdbcClient jdbc;

    private HttpResponse<String> get(String path) throws Exception {
        try (HttpClient client = HttpClient.newHttpClient()) {
            return client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
        }
    }

    @Test
    void healthIsUpIncludingDatabase() throws Exception {
        HttpResponse<String> response = get("/actuator/health");
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("\"status\":\"UP\"").contains("\"db\"");
    }

    @Test
    void prometheusEndpointExposesJvmMetrics() throws Exception {
        HttpResponse<String> response = get("/actuator/prometheus");
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("jvm_memory_used_bytes");
    }

    @Autowired
    Flyway flyway;

    @Test
    void flywayAppliedEveryMigrationOnStartupAsTheMigrationRole() {
        // Version-independent: holds as new migrations are added.
        assertThat(flyway.info().pending()).isEmpty();
        assertThat(flyway.info().current()).isNotNull();
        // The history table is the migrator's; the runtime role cannot read it.
        JdbcClient migrator = JdbcClient.create(new DriverManagerDataSource(POSTGRES.getJdbcUrl(),
                "ledgerflow_migrator", MIGRATOR_PASSWORD));
        Integer failed = migrator.sql("SELECT count(*) FROM flyway_schema_history WHERE NOT success")
                .query(Integer.class).single();
        assertThat(failed).isZero();
        Integer applied = migrator.sql("SELECT count(*) FROM flyway_schema_history WHERE success AND version IS NOT NULL")
                .query(Integer.class).single();
        assertThat(applied).isEqualTo(flyway.info().all().length);
        assertThat(migrator.sql("SELECT DISTINCT installed_by FROM flyway_schema_history").query(String.class).list())
                .containsExactly("ledgerflow_migrator");
    }

    @Test
    void applicationPoolIsTheRestrictedRuntimeRole() {
        assertThat(jdbc.sql("SELECT current_user").query(String.class).single()).isEqualTo("ledgerflow_runtime");
        assertThat(jdbc.sql("SELECT rolsuper FROM pg_roles WHERE rolname = current_user").query(Boolean.class).single())
                .isFalse();
        assertThatThrownBy(() -> jdbc.sql("SELECT count(*) FROM flyway_schema_history").query(Integer.class).single())
                .hasMessageContaining("permission denied");
        assertThatThrownBy(() -> jdbc.sql("ALTER TABLE invoices ADD COLUMN backdoor int").update())
                .hasMessageContaining("must be owner");
    }
}
