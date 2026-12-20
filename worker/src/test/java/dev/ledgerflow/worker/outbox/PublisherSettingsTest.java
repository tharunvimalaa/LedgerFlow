package dev.ledgerflow.worker.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.Map;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Test;

class PublisherSettingsTest {

    static PublisherSettings with(int batch, long leaseMs, long maxBlockMs, long deliveryMs, long baseMs, long maxMs) {
        return new PublisherSettings(batch, Duration.ofMillis(leaseMs), Duration.ofMillis(maxBlockMs),
                Duration.ofMillis(deliveryMs), Duration.ofMillis(500), Duration.ofMillis(baseMs),
                Duration.ofMillis(maxMs), Duration.ofSeconds(10));
    }

    @Test
    void defaultsAreValidAndBounded() {
        PublisherSettings d = PublisherSettings.defaults();
        assertThat(d.batchSize()).isEqualTo(100);
        assertThat(d.lease()).isEqualTo(Duration.ofSeconds(60));
        assertThat(d.leaseMargin()).isEqualTo(Duration.ofSeconds(10));
        assertThat(d.maxBlock().plus(d.deliveryTimeout())).isLessThan(d.lease().minus(d.leaseMargin()));
    }

    @Test
    void theLeaseMustOutlastAWholeSendWithItsMargin() {
        // 60 s lease, 10 s margin: 50 s usable.
        assertThatThrownBy(() -> with(10, 60_000, 20_000, 30_000, 1000, 60_000))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("must exceed");
        with(10, 60_000, 19_000, 30_000, 1000, 60_000);
        // 3 s lease, 600 ms margin: 2.4 s usable.
        with(1, 3_000, 1_000, 1_000, 100, 1000);
        assertThatThrownBy(() -> with(1, 3_000, 1_400, 1_000, 100, 1000)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void everyBoundIsChecked() {
        assertThatThrownBy(() -> with(0, 60_000, 1000, 1000, 10, 100)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> with(1001, 60_000, 1000, 1000, 10, 100)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> with(1, 3_600_001, 1000, 1000, 10, 100)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> with(1, 60_000, 1000, 1000, 10, 3_600_001)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> with(1, 60_000, 1000, 1000, 200, 100)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> with(1, 60_000, 1000, 999, 10, 100)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> with(1, 60_000, 0, 1000, 10, 100)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void backoffDoublesFromTheBaseAndIsCappedWithoutOverflow() {
        PublisherSettings s = with(1, 60_000, 1000, 1000, 1000, 60_000);
        assertThat(s.backoff(0)).isEqualTo(Duration.ofSeconds(1));
        assertThat(s.backoff(1)).isEqualTo(Duration.ofSeconds(1));
        assertThat(s.backoff(2)).isEqualTo(Duration.ofSeconds(2));
        assertThat(s.backoff(6)).isEqualTo(Duration.ofSeconds(32));
        assertThat(s.backoff(7)).isEqualTo(Duration.ofSeconds(60));
        assertThat(s.backoff(Integer.MAX_VALUE)).isEqualTo(Duration.ofSeconds(60));
    }

    @Test
    void producerKeepsTheContractSettingsWithThePublishersTimeAndMemoryBounds() {
        Map<String, Object> c = with(1, 60_000, 7_000, 25_000, 10, 100).producerConfig("127.0.0.1:1", "x");
        assertThat(c.get(ProducerConfig.ACKS_CONFIG)).isEqualTo("all");
        assertThat(c.get(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG)).isEqualTo(true);
        assertThat(c.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG)).isEqualTo(25_000);
        assertThat(c.get(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG)).isEqualTo(24_995);
        assertThat(c.get(ProducerConfig.MAX_BLOCK_MS_CONFIG)).isEqualTo(7_000L);
        assertThat(c.get(ProducerConfig.BUFFER_MEMORY_CONFIG)).isEqualTo(PublisherSettings.PRODUCER_BUFFER_BYTES);
        Map<String, Object> d = PublisherSettings.defaults().producerConfig("127.0.0.1:1", "x");
        assertThat(d.get(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG)).isEqualTo(29_995);
    }

    @Test
    void relayConfigurationComesFromTheEnvironmentWithLocalDefaults() {
        OutboxRelay.Config d = OutboxRelay.Config.fromEnvironment(Map.of());
        assertThat(d.jdbcUrl()).isEqualTo("jdbc:postgresql://127.0.0.1:55432/ledgerflow");
        assertThat(d.dbUser()).isEqualTo("ledgerflow_runtime");
        assertThat(d.kafkaBootstrap()).isEqualTo("127.0.0.1:59092");
        assertThat(d.settings()).isEqualTo(PublisherSettings.defaults());
        assertThat(d.toString()).doesNotContain(d.dbPassword());
        OutboxRelay.Config c = OutboxRelay.Config.fromEnvironment(Map.of("LEDGERFLOW_OUTBOX_BATCH_SIZE", "7",
                "LEDGERFLOW_OUTBOX_LEASE_MS", "90000"));
        assertThat(c.settings().batchSize()).isEqualTo(7);
        assertThat(c.settings().lease()).isEqualTo(Duration.ofSeconds(90));
        assertThatThrownBy(() -> OutboxRelay.Config.fromEnvironment(Map.of("LEDGERFLOW_OUTBOX_BATCH_SIZE", "many")))
                .hasMessageContaining("must be an integer");
        assertThatThrownBy(() -> OutboxRelay.Config.fromEnvironment(Map.of("LEDGERFLOW_OUTBOX_LEASE_MS", "1000")))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
