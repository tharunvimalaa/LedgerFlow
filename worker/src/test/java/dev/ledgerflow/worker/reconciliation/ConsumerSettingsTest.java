package dev.ledgerflow.worker.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.persistence.NotificationProcessor;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ConsumerSettingsTest {

    private static final NotificationProcessor.Limits LIMITS = NotificationProcessor.Limits.defaults();

    @Test
    void defaultsUseTheReconciliationGroupAndManualAcknowledgment() {
        ConsumerSettings d = ConsumerSettings.defaults();
        assertThat(d.groupId()).isEqualTo("ledgerflow.reconciliation.v1");
        Map<String, Object> c = d.consumerConfig("127.0.0.1:1", "client");
        assertThat(c).containsEntry("enable.auto.commit", false)
                .containsEntry("group.id", "ledgerflow.reconciliation.v1")
                .containsEntry("auto.offset.reset", "earliest")
                .containsEntry("group.protocol", "classic")
                .containsEntry("max.poll.records", 100);
        assertThat(ReconciliationConsumer.TOPICS).containsExactlyInAnyOrder("ledger.invoice.v1", "ledger.payment.v1");
    }

    @Test
    void everyBoundIsValidated() {
        Duration ms = Duration.ofMillis(100);
        assertThatThrownBy(() -> new ConsumerSettings("Bad Group", 1, 10, ms, ms, ms, ms, LIMITS))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ConsumerSettings("g", 0, 10, ms, ms, ms, ms, LIMITS))
                .hasMessageContaining("concurrency");
        assertThatThrownBy(() -> new ConsumerSettings("g", 9, 10, ms, ms, ms, ms, LIMITS))
                .hasMessageContaining("concurrency");
        assertThatThrownBy(() -> new ConsumerSettings("g", 1, 0, ms, ms, ms, ms, LIMITS))
                .hasMessageContaining("maxPollRecords");
        assertThatThrownBy(() -> new ConsumerSettings("g", 1, 501, ms, ms, ms, ms, LIMITS))
                .hasMessageContaining("maxPollRecords");
        assertThatThrownBy(() -> new ConsumerSettings("g", 1, 10, Duration.ofSeconds(6), ms, ms, ms, LIMITS))
                .hasMessageContaining("pollTimeout");
        assertThatThrownBy(() -> new ConsumerSettings("g", 1, 10, ms, ms, Duration.ofMillis(50), ms, LIMITS))
                .hasMessageContaining("backoffMax");
        assertThatThrownBy(() -> new ConsumerSettings("g", 1, 10, ms, ms, Duration.ofMinutes(2), ms, LIMITS))
                .hasMessageContaining("backoffMax");
        assertThatThrownBy(() -> new ConsumerSettings("g", 1, 10, ms, ms, ms, Duration.ZERO, LIMITS))
                .hasMessageContaining("shutdownTimeout");
        assertThatThrownBy(() -> new NotificationProcessor.Limits(0, 1, 1)).hasMessageContaining("notFoundAttempts");
        assertThatThrownBy(() -> new NotificationProcessor.Limits(1, 1001, 1)).hasMessageContaining("wakeBatch");
        assertThatThrownBy(() -> new NotificationProcessor.Limits(1, 1, 0)).hasMessageContaining("maxWakeRounds");
    }

    @Test
    void backoffDoublesAndIsCapped() {
        ConsumerSettings s = new ConsumerSettings("g", 1, 10, Duration.ofMillis(100), Duration.ofMillis(50),
                Duration.ofMillis(300), Duration.ofSeconds(1), LIMITS);
        assertThat(s.backoff(0)).isZero();
        assertThat(s.backoff(1)).isEqualTo(Duration.ofMillis(50));
        assertThat(s.backoff(2)).isEqualTo(Duration.ofMillis(100));
        assertThat(s.backoff(3)).isEqualTo(Duration.ofMillis(200));
        assertThat(s.backoff(4)).isEqualTo(Duration.ofMillis(300));
        assertThat(s.backoff(Integer.MAX_VALUE)).isEqualTo(Duration.ofMillis(300));
    }

    @Test
    void configurationFromTheEnvironmentNeverPrintsThePassword() {
        ReconciliationWorker.Config c = ReconciliationWorker.Config.fromEnvironment(Map.of(
                "LEDGERFLOW_DB_URL", "jdbc:postgresql://u:secret1@127.0.0.1:1/x?password=secret2",
                "LEDGERFLOW_DB_PASSWORD", "secret3",
                "LEDGERFLOW_RECON_CONCURRENCY", "4",
                "LEDGERFLOW_RECON_WAKE_BATCH", "7",
                "LEDGERFLOW_WORKER_NAME", "w1"));
        assertThat(c.settings().concurrency()).isEqualTo(4);
        assertThat(c.settings().limits().wakeBatch()).isEqualTo(7);
        assertThat(c.settings().groupId()).isEqualTo(ConsumerSettings.DEFAULT_GROUP);
        assertThat(c.name()).isEqualTo("w1");
        assertThat(c.toString()).doesNotContain("secret1", "secret2", "secret3");
        assertThatThrownBy(() -> ReconciliationWorker.Config.fromEnvironment(Map.of("LEDGERFLOW_RECON_CONCURRENCY", "x")))
                .hasMessageContaining("LEDGERFLOW_RECON_CONCURRENCY");
    }
}
