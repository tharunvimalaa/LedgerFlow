package dev.ledgerflow.worker.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** What may reach logs and {@code last_error}, and the relay's database bounds. No Docker. */
class LogSafetyTest {

    static final String PAYLOAD = "{\"schema_version\":1,\"type\":\"invoice.created\",\"event_id\":\"174eb5dd-a758-843a-"
            + "ac02-c29e307b70dd\",\"tenant_id\":\"demo-tenant\",\"recorded_at\":\"2026-01-01T10:00:00.123456Z\"}";

    @Test
    void aDriverMessageKeepsItsFirstLineOnlySoTheFailingRowAndItsPayloadNeverAppear() {
        // The shape of a PgJDBC message for a CHECK violation: the server's Detail line is the whole row.
        RuntimeException e = new RuntimeException("ERROR: new row for relation \"outbox\" violates check constraint "
                + "\"outbox_payload_size\"\n  Detail: Failing row contains (174eb5dd, demo-tenant, \\x" + hex(PAYLOAD)
                + ", " + PAYLOAD + ").\n  Where: SQL statement");
        String described = LogSafety.describe(e);
        assertThat(described).isEqualTo("RuntimeException: ERROR: new row for relation \"outbox\" violates check "
                + "constraint \"outbox_payload_size\"");
        assertThat(described).doesNotContain("Detail").doesNotContain("schema_version").doesNotContain(hex(PAYLOAD));
    }

    @Test
    void aPayloadOnTheFirstLineIsCutFarBelowItsLength() {
        String described = LogSafety.describe(new IllegalStateException("cannot send " + PAYLOAD + PAYLOAD));
        assertThat(described).hasSizeLessThanOrEqualTo(LogSafety.MAX_LENGTH).endsWith("...");
        assertThat(LogSafety.MAX_LENGTH).isLessThan(400);         // the smallest v1 payload is longer than that
    }

    @Test
    void credentialsAreRedacted() {
        assertThat(LogSafety.safe("jdbc:postgresql://u:s3cret@127.0.0.1:55432/ledgerflow?user=u&password=s3cret"))
                .isEqualTo("jdbc:postgresql://***@127.0.0.1:55432/ledgerflow?user=u&password=***")
                .doesNotContain("s3cret");
        assertThat(LogSafety.safe("FATAL: password authentication failed for user \"x\" (password: 'hunter2')"))
                .doesNotContain("hunter2");
        assertThat(LogSafety.safe("sasl.jaas.config=org.apache.kafka...PlainLoginModule required password=\"p\";"))
                .doesNotContain("PlainLoginModule").doesNotContain("\"p\"");
        assertThat(LogSafety.safe("token: abc123 secret=xyz")).isEqualTo("token: *** secret=***");
        assertThat(LogSafety.describe(new IllegalStateException("PreparedStatementCallback; SQL [UPDATE outbox\n SET x]",
                new java.sql.SQLException("ERROR: canceling statement due to lock timeout\n  Where: while updating"))))
                .isEqualTo("IllegalStateException (SQLException): ERROR: canceling statement due to lock timeout");
        assertThat(LogSafety.describe(null)).isEqualTo("unknown failure");
        assertThat(LogSafety.describe(new RuntimeException())).isEqualTo("RuntimeException");
    }

    @Test
    void theConfigurationNeverPrintsThePasswordEvenInsideTheUrl() {
        OutboxRelay.Config c = OutboxRelay.Config.fromEnvironment(Map.of(
                "LEDGERFLOW_DB_URL", "jdbc:postgresql://127.0.0.1:55432/ledgerflow?password=in-url",
                "LEDGERFLOW_DB_PASSWORD", "from-env"));
        assertThat(c.toString()).doesNotContain("in-url").doesNotContain("from-env");
    }

    @Test
    void databaseBoundsAreReadFromTheEnvironmentAndValidated() {
        OutboxRelay.Config c = OutboxRelay.Config.fromEnvironment(Map.of(
                "LEDGERFLOW_DB_CONNECT_TIMEOUT_MS", "2000", "LEDGERFLOW_DB_SOCKET_TIMEOUT_MS", "9000",
                "LEDGERFLOW_DB_STATEMENT_TIMEOUT_MS", "4000", "LEDGERFLOW_DB_LOCK_TIMEOUT_MS", "1500",
                "LEDGERFLOW_DB_IDLE_IN_TRANSACTION_TIMEOUT_MS", "6000", "LEDGERFLOW_DB_POOL_TIMEOUT_MS", "3000"));
        assertThat(c.database()).isEqualTo(new DatabaseSettings(Duration.ofSeconds(2), Duration.ofSeconds(9),
                Duration.ofSeconds(4), Duration.ofMillis(1500), Duration.ofSeconds(6), Duration.ofSeconds(3)));
        assertThat(c.database().serverOptions()).isEqualTo(
                "-c statement_timeout=4000 -c lock_timeout=1500 -c idle_in_transaction_session_timeout=6000"
                        + " -c client_connection_check_interval=1000");
        assertThat(OutboxRelay.Config.fromEnvironment(Map.of()).database()).isEqualTo(DatabaseSettings.defaults());

        DatabaseSettings d = DatabaseSettings.defaults();
        assertThatThrownBy(() -> new DatabaseSettings(Duration.ofMillis(1500), d.socketTimeout(), d.statementTimeout(),
                d.lockTimeout(), d.idleInTransactionTimeout(), d.poolTimeout())).hasMessageContaining("whole seconds");
        assertThatThrownBy(() -> new DatabaseSettings(d.connectTimeout(), Duration.ofSeconds(10), Duration.ofSeconds(10),
                d.lockTimeout(), d.idleInTransactionTimeout(), d.poolTimeout())).hasMessageContaining("shorter than socketTimeout");
        assertThatThrownBy(() -> new DatabaseSettings(d.connectTimeout(), d.socketTimeout(), Duration.ofSeconds(1),
                Duration.ofSeconds(2), d.idleInTransactionTimeout(), d.poolTimeout())).hasMessageContaining("lockTimeout");
        assertThatThrownBy(() -> new DatabaseSettings(d.connectTimeout(), d.socketTimeout(), d.statementTimeout(),
                d.lockTimeout(), Duration.ZERO, d.poolTimeout())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DatabaseSettings(d.connectTimeout(), d.socketTimeout(), d.statementTimeout(),
                d.lockTimeout(), d.idleInTransactionTimeout(), Duration.ofMillis(10))).hasMessageContaining("poolTimeout");
    }

    static String hex(String s) {
        return java.util.HexFormat.of().formatHex(s.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }
}
