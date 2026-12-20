package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.testsupport.DisposableDatabases;
import java.io.IOException;
import java.sql.SQLException;
import java.util.HexFormat;
import java.util.concurrent.ThreadLocalRandom;
import javax.sql.DataSource;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.flywaydb.core.Flyway;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

/**
 * One PostgreSQL container per test JVM, set up exactly as production is (ADR-0008): the
 * container superuser is only the bootstrap administrator, it runs the real bootstrap script,
 * Flyway migrates as {@code ledgerflow_migrator}, and every test talks to the database as the
 * restricted {@code ledgerflow_runtime} role through {@link #JDBC} and {@link #TX}.
 *
 * <p>{@link #OWNER} (table owner, not a superuser) and {@link #ADMIN} (superuser) exist for tests
 * that must prove a guard holds even against a more privileged session, or that stage defects
 * the runtime role is not allowed to create. Tests isolate themselves with a fresh tenant each,
 * which also exercises tenant scoping. Ryuk removes the container when the JVM exits.
 */
public abstract class PostgresTestSupport {

    static final String MIGRATOR = "ledgerflow_migrator";
    static final String RUNTIME = "ledgerflow_runtime";
    /** Per-JVM throwaway passwords: never real credentials. */
    static final String MIGRATOR_PASSWORD = "it-migrator-" + randomHex(8);
    static final String RUNTIME_PASSWORD = "it-runtime-" + randomHex(8);
    private static final String BOOTSTRAP_IN_CONTAINER = "/ledgerflow/bootstrap.sql";

    protected static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(DockerImageName.parse(
            System.getProperty("ledgerflow.postgres.image", "postgres:18.7-trixie"))
            .asCompatibleSubstituteFor("postgres"))
            .withCopyFileToContainer(MountableFile.forClasspathResource("db/bootstrap/bootstrap.sql"),
                    BOOTSTRAP_IN_CONTAINER);

    /** Superuser: the bootstrap administrator. Creates databases, stages tampering. */
    protected static final JdbcClient ADMIN;
    /** The migration role: owns the tables, is not a superuser. */
    protected static final DataSource OWNER_DATA_SOURCE;
    protected static final JdbcClient OWNER;
    protected static final TransactionTemplate OWNER_TX;
    /** The application runtime role: what every service and test uses. */
    protected static final DataSource DATA_SOURCE;
    protected static final JdbcClient JDBC;
    protected static final TransactionTemplate TX;

    static {
        POSTGRES.start();
        DisposableDatabases.register(POSTGRES, 5432);
        String db = POSTGRES.getDatabaseName();
        ADMIN = JdbcClient.create(adminDataSource(db));
        bootstrap(db);
        OWNER_DATA_SOURCE = migratorDataSource(db);
        Flyway.configure().dataSource(OWNER_DATA_SOURCE).load().migrate();
        OWNER = JdbcClient.create(OWNER_DATA_SOURCE);
        OWNER_TX = new TransactionTemplate(new DataSourceTransactionManager(OWNER_DATA_SOURCE));
        DATA_SOURCE = runtimeDataSource(db);
        JDBC = JdbcClient.create(DATA_SOURCE);
        TX = new TransactionTemplate(new DataSourceTransactionManager(DATA_SOURCE));
    }

    static String jdbcUrl(String database) {
        return DisposableDatabases.requireDisposable("persistence test",
                "jdbc:postgresql://" + POSTGRES.getHost() + ":" + POSTGRES.getMappedPort(5432) + "/" + database);
    }

    static DataSource adminDataSource(String database) {
        return new DriverManagerDataSource(jdbcUrl(database), POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    static DataSource migratorDataSource(String database) {
        return new DriverManagerDataSource(jdbcUrl(database), MIGRATOR, MIGRATOR_PASSWORD);
    }

    static DataSource runtimeDataSource(String database) {
        return new DriverManagerDataSource(jdbcUrl(database), RUNTIME, RUNTIME_PASSWORD);
    }

    /** Runs the production bootstrap script against {@code database} as the administrator. */
    static void bootstrap(String database) {
        ExecResult result = runBootstrap(database, MIGRATOR_PASSWORD, RUNTIME_PASSWORD, POSTGRES.getUsername());
        if (result.getExitCode() != 0) {
            throw new IllegalStateException("bootstrap of " + database + " failed: " + result.getStderr());
        }
    }

    /** Runs the bootstrap script as {@code user} and returns the result without judging it. */
    static ExecResult runBootstrap(String database, String migratorPassword, String runtimePassword, String user) {
        try {
            return POSTGRES.execInContainer("psql", "-X", "-q", "-v", "ON_ERROR_STOP=1",
                    "-v", "migrator_password=" + migratorPassword, "-v", "runtime_password=" + runtimePassword,
                    "-U", user, "-d", database, "-f", BOOTSTRAP_IN_CONTAINER);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    /** Creates and returns a new, unique tenant. */
    protected static TenantId newTenant() {
        TenantId tenant = TenantId.of("t-" + randomHex(6));
        new TenantRepository(JDBC).ensureExists(tenant);
        return tenant;
    }

    /**
     * Two layers stop {@code sql}: the runtime role lacks the privilege, and the table owner,
     * who has it, still hits the database guard reporting {@code ownerMessage}.
     */
    protected static void assertDeniedToRuntimeAndRefusedForOwner(String sql, String ownerMessage) {
        assertThatThrownBy(() -> JDBC.sql(sql).update()).as("runtime: %s", sql)
                .hasMessageContaining("permission denied");
        assertThatThrownBy(() -> OWNER.sql(sql).update()).as("owner: %s", sql)
                .hasMessageContaining(ownerMessage);
    }

    /**
     * Runs {@code sql} in the shared database as the superuser with every trigger disabled. Only
     * for statements a test expects to fail on a constraint that triggers cannot switch off
     * (CHECK, unique): nothing invalid may commit to the shared database.
     */
    protected static void tamperExpectingFailure(String sql) {
        DataSource ds = adminDataSource(POSTGRES.getDatabaseName());
        new TransactionTemplate(new DataSourceTransactionManager(ds)).executeWithoutResult(s -> {
            JdbcClient superuser = JdbcClient.create(ds);
            superuser.sql("SET LOCAL session_replication_role = replica").update();
            superuser.sql(sql).update();
            throw new IllegalStateException("tampering unexpectedly succeeded and was rolled back: " + sql);
        });
    }

    static final String CHECK_VIOLATION = "23514";
    static final String UNIQUE_VIOLATION = "23505";
    static final String INSUFFICIENT_PRIVILEGE = "42501";

    /** A server-reported error: SQLState and the constraint field of the error report. */
    record ServerError(String sqlState, String constraint, String message) {
    }

    /**
     * The PostgreSQL server error in {@code thrown}'s cause chain, read from the driver's
     * structured error fields (the driver is runtime-scoped, hence the reflection).
     */
    static ServerError serverError(Throwable thrown) {
        for (Throwable t = thrown; t != null; t = t.getCause()) {
            if (t instanceof SQLException e && e.getSQLState() != null) {
                try {
                    Object report = e.getClass().getMethod("getServerErrorMessage").invoke(e);
                    String constraint = report == null ? null
                            : (String) report.getClass().getMethod("getConstraint").invoke(report);
                    return new ServerError(e.getSQLState(), constraint, e.getMessage());
                } catch (ReflectiveOperationException notPostgres) {
                    return new ServerError(e.getSQLState(), null, e.getMessage());
                }
            }
        }
        throw new AssertionError("no SQLException in the cause chain", thrown);
    }

    /**
     * Runs {@code call}, which must fail with the server-reported {@code sqlState} and constraint
     * name (the structured error fields, not the message text). Returns the failure for further checks.
     */
    protected static Throwable assertViolation(ThrowingCallable call, String sqlState, String constraint) {
        Throwable thrown = catchThrowable(call);
        assertThat(thrown).as("expected %s on %s", sqlState, constraint).isNotNull();
        ServerError error = serverError(thrown);
        assertThat(error.sqlState()).as("SQLState of: %s", error.message()).isEqualTo(sqlState);
        assertThat(error.constraint()).as("constraint of: %s", error.message()).isEqualTo(constraint);
        return thrown;
    }

    /** Flyway for the shared database, as the migration role. */
    protected static Flyway flyway() {
        return Flyway.configure().dataSource(OWNER_DATA_SOURCE).load();
    }

    private static String randomHex(int bytes) {
        byte[] b = new byte[bytes];
        ThreadLocalRandom.current().nextBytes(b);
        return HexFormat.of().formatHex(b);
    }
}
