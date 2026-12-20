package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import dev.ledgerflow.persistence.NotificationMode;
import dev.ledgerflow.persistence.ProcessingMode;
import dev.ledgerflow.testsupport.DisposableDatabases;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.Container.ExecResult;

/**
 * Stage 2C.1 (ADR-0016): an incompatible or unknown processing configuration refuses to start the API, and it does
 * so before the context refreshes ({@link ProcessingModeInitializer}): no DataSource, no Flyway migration, no port.
 *
 * <p>Two kinds of runs. Most use {@link DisposableDatabases#UNREACHABLE_URL} with Flyway disabled (no database at
 * all; the isolation guard refuses the sentinel with Flyway on). One uses a fresh, bootstrapped, disposable database
 * of this JVM's container with Flyway <em>enabled</em>, and shows that a rejected configuration leaves it untouched
 * while a valid one migrates it. Settings are command-line arguments, which outrank application.yaml (default
 * properties would not), and every context is also checked by {@link DatabaseIsolationInitializer}.
 */
class ProcessingModeStartupIT {

    private static List<String> common() {
        return new ArrayList<>(List.of("--server.address=127.0.0.1", "--server.port=0", "--spring.main.banner-mode=off"));
    }

    private static List<String> argsFor(String processing, String notifications) {
        List<String> args = common();
        args.addAll(List.of(
                "--spring.datasource.url=" + DisposableDatabases.UNREACHABLE_URL,
                "--spring.datasource.username=nobody",
                "--spring.datasource.password=none",
                "--spring.flyway.enabled=false",
                "--spring.flyway.url=" + DisposableDatabases.UNREACHABLE_URL,
                "--spring.flyway.user=nobody",
                "--spring.flyway.password=none"));
        modes(args, processing, notifications);
        return args;
    }

    private static void modes(List<String> args, String processing, String notifications) {
        if (processing != null) {
            args.add("--ledgerflow.processing.mode=" + processing);
        }
        if (notifications != null) {
            args.add("--ledgerflow.notifications.mode=" + notifications);
        }
    }

    private static Throwable refused(List<String> args) {
        Throwable thrown = catchThrowable(() -> {
            ConfigurableApplicationContext started = new SpringApplicationBuilder(LedgerFlowApiApplication.class)
                    .run(args.toArray(String[]::new));
            started.close();
            throw new AssertionError("the API started with " + args);
        });
        assertThat(thrown).isNotNull().isNotInstanceOf(AssertionError.class);
        return thrown;
    }

    private static String start(String processing, String notifications) {
        return causes(refused(argsFor(processing, notifications)));
    }

    static String causes(Throwable t) {
        StringBuilder s = new StringBuilder();
        for (Throwable c = t; c != null; c = c.getCause()) {
            s.append(c.getClass().getSimpleName()).append(": ").append(c.getMessage()).append('\n');
        }
        return s.toString();
    }

    /** The control: with the same unreachable database, a valid combination does start. */
    @Test
    void validCombinationsStartWithTheSameUnreachableDatabase() {
        for (String[] valid : new String[][] {{"asynchronous", "outbox"}, {"synchronous", "outbox"},
                {"synchronous", "none"}}) {
            ConfigurableApplicationContext started = new SpringApplicationBuilder(LedgerFlowApiApplication.class)
                    .run(argsFor(valid[0], valid[1]).toArray(String[]::new));
            try {
                assertThat(started.getBean(ProcessingMode.class).name()).isEqualToIgnoringCase(valid[0]);
                assertThat(started.getBean(NotificationMode.class).name()).isEqualToIgnoringCase(valid[1]);
            } finally {
                started.close();
            }
        }
    }

    @Test
    void asynchronousProcessingWithoutTheOutboxIsRefused() {
        assertThat(start("asynchronous", "none")).contains("asynchronous processing requires transactional outbox "
                + "notifications").doesNotContain("Connection to 127.0.0.1:1 refused");
        assertThat(start("asynchronous", null)).as("notifications default to none")
                .contains("requires transactional outbox");
    }

    @Test
    void unknownValuesAreRefused() {
        assertThat(start("async", "outbox")).contains("must be synchronous or asynchronous, was async");
        assertThat(start("synchronous", "kafka")).contains("must be none or outbox, was kafka");
    }

    // ---- with a real, disposable database and Flyway enabled ------------------------------------------------

    private static final JdbcClient ADMIN = JdbcClient.create(new DriverManagerDataSource(
            DisposableDatabases.requireDisposable("startup test admin", ApiTestSupport.POSTGRES.getJdbcUrl()),
            ApiTestSupport.POSTGRES.getUsername(), ApiTestSupport.POSTGRES.getPassword()));

    /** A fresh database in this JVM's container, bootstrapped as production is, with no schema yet. */
    private static String freshDatabase() throws Exception {
        String name = "startup_" + ApiTestSupport.hex(4);
        ADMIN.sql("CREATE DATABASE " + name).update();
        ExecResult r = ApiTestSupport.POSTGRES.execInContainer("psql", "-X", "-q", "-v", "ON_ERROR_STOP=1",
                "-v", "migrator_password=" + ApiTestSupport.MIGRATOR_PASSWORD,
                "-v", "runtime_password=" + ApiTestSupport.RUNTIME_PASSWORD,
                "-U", ApiTestSupport.POSTGRES.getUsername(), "-d", name, "-f", "/ledgerflow/bootstrap.sql");
        assertThat(r.getExitCode()).as(r.getStderr()).isZero();
        return name;
    }

    private static String url(String database) {
        return DisposableDatabases.requireDisposable("startup test", "jdbc:postgresql://"
                + ApiTestSupport.POSTGRES.getHost() + ":" + ApiTestSupport.POSTGRES.getMappedPort(5432) + "/" + database);
    }

    private static List<String> realDatabase(String database, String processing, String notifications) {
        List<String> args = common();
        args.addAll(List.of(
                "--spring.datasource.url=" + url(database),
                "--spring.datasource.username=ledgerflow_runtime",
                "--spring.datasource.password=" + ApiTestSupport.RUNTIME_PASSWORD,
                "--spring.flyway.enabled=true",
                "--spring.flyway.url=" + url(database),
                "--spring.flyway.user=ledgerflow_migrator",
                "--spring.flyway.password=" + ApiTestSupport.MIGRATOR_PASSWORD));
        modes(args, processing, notifications);
        return args;
    }

    private static long publicTables(String database) {
        return JdbcClient.create(new DriverManagerDataSource(url(database), ApiTestSupport.POSTGRES.getUsername(),
                ApiTestSupport.POSTGRES.getPassword())).sql("SELECT count(*) FROM pg_tables WHERE schemaname = 'public'")
                .query(Long.class).single();
    }

    @Test
    void aRejectedConfigurationNeverMigratesARealDatabaseWithFlywayEnabled() throws Exception {
        String rejected = freshDatabase();
        String control = freshDatabase();
        try {
            for (String[] bad : new String[][] {{"asynchronous", "none"}, {"asynchronous", null}, {"async", "outbox"},
                    {"synchronous", "kafka"}}) {
                String chain = causes(refused(realDatabase(rejected, bad[0], bad[1])));
                assertThat(chain).as("%s + %s", bad[0], bad[1]).containsAnyOf("requires transactional outbox",
                        "must be synchronous or asynchronous", "must be none or outbox");
                assertThat(publicTables(rejected)).as("no table, not even flyway_schema_history, after %s + %s",
                        bad[0], bad[1]).isZero();
            }
            // The control: the same database settings with a valid configuration migrate it to the latest version (V10).
            ConfigurableApplicationContext started = new SpringApplicationBuilder(LedgerFlowApiApplication.class)
                    .run(realDatabase(control, "asynchronous", "outbox").toArray(String[]::new));
            started.close();
            assertThat(publicTables(control)).isPositive();
            assertThat(JdbcClient.create(new DriverManagerDataSource(url(control), ApiTestSupport.POSTGRES.getUsername(),
                    ApiTestSupport.POSTGRES.getPassword())).sql("SELECT max(version::int) FROM flyway_schema_history")
                    .query(Integer.class).single()).isEqualTo(10);
        } finally {
            ADMIN.sql("DROP DATABASE IF EXISTS " + rejected + " WITH (FORCE)").update();
            ADMIN.sql("DROP DATABASE IF EXISTS " + control + " WITH (FORCE)").update();
        }
    }
}
