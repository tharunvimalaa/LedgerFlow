package dev.ledgerflow.worker.sweeper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.persistence.RecoverySweep;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Stage 2C.1: the sweeper's bounds and environment configuration. */
class SweeperSettingsTest {

    private static final RecoverySweep.Limits LIMITS = RecoverySweep.Limits.defaults();

    @Test
    void defaultsAreBoundedAndBackoffDoublesUpToItsMaximum() {
        SweeperSettings d = SweeperSettings.defaults();
        assertThat(d.interval()).isEqualTo(Duration.ofSeconds(5));
        assertThat(d.backlogDelay()).isPositive().isLessThanOrEqualTo(d.interval());
        assertThat(d.backoff(0)).isZero();
        assertThat(d.backoff(1)).isEqualTo(Duration.ofSeconds(1));
        assertThat(d.backoff(2)).isEqualTo(Duration.ofSeconds(2));
        assertThat(d.backoff(7)).isEqualTo(Duration.ofSeconds(60));
        assertThat(d.backoff(Integer.MAX_VALUE)).isEqualTo(Duration.ofSeconds(60));
    }

    @Test
    void outOfRangeValuesAreRefused() {
        Duration s = Duration.ofSeconds(1);
        assertThatThrownBy(() -> new SweeperSettings(Duration.ofMillis(99), Duration.ofMillis(10), s, s, s, LIMITS))
                .hasMessageContaining("interval");
        assertThatThrownBy(() -> new SweeperSettings(s, Duration.ZERO, s, s, s, LIMITS))
                .as("a zero delay would be a busy loop").hasMessageContaining("backlogDelay");
        assertThatThrownBy(() -> new SweeperSettings(s, Duration.ofSeconds(2), s, s, s, LIMITS))
                .as("backlog delay above the interval").hasMessageContaining("backlogDelay");
        assertThatThrownBy(() -> new SweeperSettings(s, Duration.ofMillis(10), Duration.ofSeconds(2), s, s, LIMITS))
                .hasMessageContaining("backoffMax");
        assertThatThrownBy(() -> new SweeperSettings(s, Duration.ofMillis(10), s, s, Duration.ZERO, LIMITS))
                .hasMessageContaining("shutdownTimeout");
        assertThatThrownBy(() -> new SweeperSettings(s, Duration.ofMillis(10), s, s, s, null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void theEnvironmentConfiguresEverythingAndThePasswordIsNeverPrinted() {
        RecoverySweeper.Config c = RecoverySweeper.Config.fromEnvironment(Map.ofEntries(
                Map.entry("LEDGERFLOW_DB_URL", "jdbc:postgresql://127.0.0.1:1/x?password=url-secret"),
                Map.entry("LEDGERFLOW_DB_PASSWORD", "env-secret"),
                Map.entry("LEDGERFLOW_SWEEPER_NAME", "s1"),
                Map.entry("LEDGERFLOW_SWEEP_INTERVAL_MS", "750"),
                Map.entry("LEDGERFLOW_SWEEP_BACKLOG_DELAY_MS", "50"),
                Map.entry("LEDGERFLOW_SWEEP_BACKOFF_BASE_MS", "100"),
                Map.entry("LEDGERFLOW_SWEEP_BACKOFF_MAX_MS", "800"),
                Map.entry("LEDGERFLOW_SWEEP_SHUTDOWN_MS", "3000"),
                Map.entry("LEDGERFLOW_SWEEP_TENANT_BATCH", "7"),
                Map.entry("LEDGERFLOW_SWEEP_PAGE_SIZE", "9"),
                Map.entry("LEDGERFLOW_SWEEP_MAX_ROUNDS", "3"),
                Map.entry("LEDGERFLOW_SWEEP_FAILURE_REPORT_LIMIT", "4"),
                Map.entry("LEDGERFLOW_DB_STATEMENT_TIMEOUT_MS", "6000")));
        assertThat(c.name()).isEqualTo("s1");
        assertThat(c.settings().interval()).isEqualTo(Duration.ofMillis(750));
        assertThat(c.settings().backlogDelay()).isEqualTo(Duration.ofMillis(50));
        assertThat(c.settings().backoff(10)).isEqualTo(Duration.ofMillis(800));
        assertThat(c.settings().shutdownTimeout()).isEqualTo(Duration.ofSeconds(3));
        assertThat(c.settings().limits()).isEqualTo(new RecoverySweep.Limits(7, 9, 3, 4));
        assertThat(c.database().statementTimeout()).isEqualTo(Duration.ofSeconds(6));
        assertThat(c.toString()).doesNotContain("env-secret", "url-secret").doesNotContainIgnoringCase("kafka");
        assertThatThrownBy(() -> RecoverySweeper.Config.fromEnvironment(Map.of("LEDGERFLOW_SWEEP_PAGE_SIZE", "lots")))
                .hasMessageContaining("LEDGERFLOW_SWEEP_PAGE_SIZE must be an integer");
        assertThatThrownBy(() -> RecoverySweeper.Config.fromEnvironment(Map.of("LEDGERFLOW_SWEEP_PAGE_SIZE", "0")))
                .hasMessageContaining("pageSize");
        assertThat(RecoverySweeper.Config.fromEnvironment(Map.of()).settings()).isEqualTo(SweeperSettings.defaults());
    }
}
