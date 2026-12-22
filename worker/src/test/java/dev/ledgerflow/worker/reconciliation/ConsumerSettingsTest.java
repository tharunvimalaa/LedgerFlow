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

    @Test
    void schedulerBoundsAreValidatedAndKeepThePollThreadWellInsideTheMaxPollInterval() {
        ConsumerSettings d = ConsumerSettings.defaults();
        assertThat(d.processingThreads()).isEqualTo(4);
        assertThat(d.maxBufferedRecords()).isEqualTo(500);
        assertThat(d.requestTimeout()).isEqualTo(Duration.ofSeconds(5));
        assertThat(d.poolSize()).isEqualTo(4);
        assertThat(d.withScheduling(3, 500, Duration.ofSeconds(1)).withScheduling(3, 500, Duration.ofSeconds(1))
                .poolSize()).isEqualTo(3);
        assertThat(d.longestPollGap()).isEqualTo(Duration.ofMillis(500).plusSeconds(30));
        assertThat(d.stopBound()).isEqualTo(Duration.ofSeconds(25));
        Duration ms = Duration.ofMillis(100);
        assertThatThrownBy(() -> new ConsumerSettings("g", 1, 10, ms, ms, ms, ms, LIMITS, 0, 10, ms))
                .hasMessageContaining("processingThreads");
        assertThatThrownBy(() -> new ConsumerSettings("g", 1, 10, ms, ms, ms, ms, LIMITS, 17, 10, ms))
                .hasMessageContaining("processingThreads");
        assertThatThrownBy(() -> new ConsumerSettings("g", 1, 10, ms, ms, ms, ms, LIMITS, 1, 9, ms))
                .as("a poll must fit").hasMessageContaining("maxBufferedRecords");
        assertThatThrownBy(() -> new ConsumerSettings("g", 1, 10, ms, ms, ms, ms, LIMITS, 1, 10_001, ms))
                .hasMessageContaining("maxBufferedRecords");
        assertThatThrownBy(() -> new ConsumerSettings("g", 1, 10, ms, ms, ms, ms, LIMITS, 1, 10, Duration.ofMillis(99)))
                .hasMessageContaining("requestTimeout");
        assertThatThrownBy(() -> new ConsumerSettings("g", 1, 10, ms, ms, ms, ms, LIMITS, 1, 10, Duration.ofSeconds(21)))
                .hasMessageContaining("requestTimeout");
        // The largest allowed values still leave more than half of max.poll.interval.ms (300 s) unused.
        ConsumerSettings max = new ConsumerSettings("g", 8, 500, Duration.ofSeconds(5), ms, Duration.ofSeconds(60),
                Duration.ofMinutes(2), LIMITS, 16, 10_000, Duration.ofSeconds(20));
        assertThat(max.longestPollGap()).isLessThanOrEqualTo(Duration.ofSeconds(150));
        assertThat(max.poolSize()).isEqualTo(128);
        // The 2C.0 arity keeps working, with requests bounded by its shutdown timeout.
        assertThat(new ConsumerSettings("g", 1, 10, ms, ms, ms, Duration.ofSeconds(1), LIMITS).requestTimeout())
                .isEqualTo(Duration.ofSeconds(1));
    }

    @Test
    void schedulerBoundsComeFromTheEnvironment() {
        ReconciliationWorker.Config c = ReconciliationWorker.Config.fromEnvironment(Map.of(
                "LEDGERFLOW_RECON_PROCESSING_THREADS", "6",
                "LEDGERFLOW_RECON_MAX_BUFFERED_RECORDS", "900",
                "LEDGERFLOW_RECON_REQUEST_TIMEOUT_MS", "2500"));
        assertThat(c.settings().processingThreads()).isEqualTo(6);
        assertThat(c.settings().maxBufferedRecords()).isEqualTo(900);
        assertThat(c.settings().requestTimeout()).isEqualTo(Duration.ofMillis(2500));
        assertThatThrownBy(() -> ReconciliationWorker.Config.fromEnvironment(Map.of(
                "LEDGERFLOW_RECON_MAX_BUFFERED_RECORDS", "50"))).hasMessageContaining("maxBufferedRecords");
    }

    @Test
    void theStatusEndpointsDefaultGroupIsTheWorkersDefaultGroup() {
        // The API reports processed markers for one consumer group. If the two defaults drifted apart, the status
        // would read zeros for a deployment that is working. (Both can be overridden together by configuration.)
        assertThat(dev.ledgerflow.persistence.ProcessingStatusQuery.DEFAULT_CONSUMER_GROUP)
                .isEqualTo(ConsumerSettings.DEFAULT_GROUP);
    }
}
