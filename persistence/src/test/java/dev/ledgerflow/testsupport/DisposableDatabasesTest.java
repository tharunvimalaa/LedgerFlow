package dev.ledgerflow.testsupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/** The isolation guard's rules, without Docker. Port 41_001 stands in for a registered container. */
class DisposableDatabasesTest {

    private static final String OK = "jdbc:postgresql://localhost:41001/test?loggerLevel=OFF";

    @BeforeAll
    static void register() {
        DisposableDatabases.registerPort(41_001, "test stand-in");
    }

    @Test
    void aRegisteredLoopbackDatabaseIsAccepted() {
        assertThat(DisposableDatabases.requireDisposable("t", OK)).isEqualTo(OK);
        assertThat(DisposableDatabases.requireDisposable("t", "jdbc:postgresql://127.0.0.1:41001/other")).isNotNull();
        DisposableDatabases.requireDisposableConfiguration(OK, null, true);
        DisposableDatabases.requireDisposableConfiguration(OK, OK, true);
    }

    @Test
    void theLocalComposeDatabaseAndEveryOtherUnregisteredTargetIsRefused() {
        for (String url : new String[] {
                "jdbc:postgresql://127.0.0.1:15432/ledgerflow",          // the live compose database (Stage 3A on)
                "jdbc:postgresql://localhost:15432/ledgerflow",          // the same, by name
                "jdbc:postgresql://127.0.0.1:55432/ledgerflow",          // its port before Stage 3A
                "jdbc:postgresql://localhost:5432/ledgerflow",           // a default PostgreSQL port
                "jdbc:postgresql://localhost:41002/test",                // an unregistered port
                "jdbc:postgresql://localhost/test",                      // no explicit port
                "jdbc:postgresql://localhost:41001,localhost:55432/test",// several hosts
                "jdbc:postgresql://db.example.test:41001/test",         // not loopback
                "jdbc:postgresql://user@localhost:41001/test",           // credentials in the authority
                "jdbc:postgresql://localhost:x/test",
                "jdbc:mysql://localhost:41001/test",
                "postgresql://localhost:41001/test"}) {
            assertThatThrownBy(() -> DisposableDatabases.requireDisposable("t", url)).as(url)
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("database isolation guard");
        }
    }

    @Test
    void missingSettingsAreRefused() {
        assertThatThrownBy(() -> DisposableDatabases.requireDisposable("t", null)).hasMessageContaining("missing");
        assertThatThrownBy(() -> DisposableDatabases.requireDisposable("t", " ")).hasMessageContaining("missing");
        assertThatThrownBy(() -> DisposableDatabases.requireDisposableConfiguration(null, OK, true))
                .hasMessageContaining("spring.datasource.url").hasMessageContaining("missing");
        assertThatThrownBy(() -> DisposableDatabases.requireDisposableConfiguration("", OK, false))
                .hasMessageContaining("missing");
    }

    @Test
    void anOverriddenFlywayUrlIsCheckedOnItsOwn() {
        assertThatThrownBy(() -> DisposableDatabases.requireDisposableConfiguration(OK,
                "jdbc:postgresql://127.0.0.1:55432/ledgerflow", true)).hasMessageContaining("spring.flyway.url");
        assertThatThrownBy(() -> DisposableDatabases.requireDisposableConfiguration(OK,
                "jdbc:postgresql://127.0.0.1:55432/ledgerflow", false)).hasMessageContaining("spring.flyway.url");
    }

    @Test
    void theUnreachableSentinelRequiresFlywayDisabled() {
        String none = DisposableDatabases.UNREACHABLE_URL;
        DisposableDatabases.requireDisposableConfiguration(none, none, false);
        DisposableDatabases.requireDisposableConfiguration(none, null, false);
        assertThatThrownBy(() -> DisposableDatabases.requireDisposableConfiguration(none, none, true))
                .hasMessageContaining("unreachable sentinel");
        assertThatThrownBy(() -> DisposableDatabases.requireDisposableConfiguration(none, OK, true))
                .hasMessageContaining("spring.datasource.url");
        assertThatThrownBy(() -> DisposableDatabases.requireDisposable("subprocess", none))
                .as("never for a process that will connect").hasMessageContaining("unreachable sentinel");
    }

    @Test
    void forwardersMustTargetARegisteredDatabaseAndPasswordsAreNeverEchoed() {
        DisposableDatabases.registerForwarder(41_003, 41_001);
        DisposableDatabases.requireDisposable("t", "jdbc:postgresql://127.0.0.1:41003/test");
        assertThatThrownBy(() -> DisposableDatabases.registerForwarder(41_004, 55_432))
                .hasMessageContaining("registered disposable database");
        assertThatThrownBy(() -> DisposableDatabases.requireDisposable("t",
                "jdbc:postgresql://127.0.0.1:55432/ledgerflow?password=secret"))
                .hasMessageNotContaining("secret");
    }
}
