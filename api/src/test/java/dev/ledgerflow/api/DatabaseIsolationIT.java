package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import dev.ledgerflow.testsupport.DisposableDatabases;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;

/**
 * The database isolation guard against real Spring startups (Stage 2C.1 review correction): the <em>effective</em>
 * URLs are checked, after every property source, before any DataSource or Flyway bean exists.
 *
 * <p>Safety of the test itself: every target the guard must refuse is an unregistered loopback port that nothing
 * listens on, so even a broken guard could not reach a real database. The local compose database is never named
 * here; that it is refused is a unit test of the guard ({@code DisposableDatabasesTest}).
 */
class DatabaseIsolationIT {

    private static final String DISPOSABLE = ApiTestSupport.POSTGRES.getJdbcUrl();   // registered by ApiTestSupport

    private static String closedPort() throws IOException {
        try (ServerSocket s = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            return "jdbc:postgresql://127.0.0.1:" + s.getLocalPort() + "/elsewhere";
        }
    }

    private static List<String> base() {
        return new ArrayList<>(List.of("--server.address=127.0.0.1", "--server.port=0", "--spring.main.banner-mode=off",
                "--spring.datasource.username=ledgerflow_runtime",
                "--spring.datasource.password=" + ApiTestSupport.RUNTIME_PASSWORD,
                "--spring.flyway.user=ledgerflow_migrator",
                "--spring.flyway.password=" + ApiTestSupport.MIGRATOR_PASSWORD));
    }

    /** Runs the API with {@code defaults} as default properties and {@code args} as command-line arguments. */
    private static String refused(Map<String, Object> defaults, List<String> args) {
        Throwable thrown = catchThrowable(() -> {
            ConfigurableApplicationContext started = new SpringApplicationBuilder(LedgerFlowApiApplication.class)
                    .properties(defaults).run(args.toArray(String[]::new));
            started.close();
            throw new AssertionError("the API started with " + args);
        });
        assertThat(thrown).isNotNull().isNotInstanceOf(AssertionError.class);
        String chain = ProcessingModeStartupIT.causes(thrown);
        assertThat(chain).contains("database isolation guard")
                .as("refused before any connection was attempted").doesNotContain("Connection to", "refused. Check");
        return chain;
    }

    @Test
    void anOverrideOfTheIntendedDisposableDatabaseIsRefused() throws IOException {
        // The 2C.1 incident in its general form: the test meant one database, a higher-priority source named another.
        String elsewhere = closedPort();
        List<String> args = base();
        args.add("--spring.datasource.url=" + elsewhere);
        args.add("--spring.flyway.url=" + elsewhere);
        String chain = refused(Map.of("spring.datasource.url", DISPOSABLE, "spring.flyway.url", DISPOSABLE), args);
        assertThat(chain).contains("spring.datasource.url").contains("not a registered disposable");
    }

    @Test
    void anOverriddenFlywayUrlIsRefusedEvenWhenTheRuntimeUrlIsDisposable() throws IOException {
        List<String> args = base();
        args.add("--spring.datasource.url=" + DISPOSABLE);
        args.add("--spring.flyway.url=" + closedPort());
        assertThat(refused(Map.of(), args)).contains("spring.flyway.url");
    }

    @Test
    void aMissingRuntimeUrlIsRefused() {
        List<String> args = base();
        args.add("--spring.datasource.url=");
        args.add("--spring.flyway.url=" + DISPOSABLE);
        assertThat(refused(Map.of(), args)).contains("spring.datasource.url").contains("missing");
    }

    @Test
    void theUnreachableSentinelIsRefusedWithFlywayEnabled() {
        List<String> args = base();
        args.add("--spring.datasource.url=" + DisposableDatabases.UNREACHABLE_URL);
        args.add("--spring.flyway.url=" + DisposableDatabases.UNREACHABLE_URL);
        args.add("--spring.flyway.enabled=true");
        assertThat(refused(Map.of(), args)).contains("unreachable sentinel");
    }
}
