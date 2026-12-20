package dev.ledgerflow.events;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.junit.jupiter.api.Test;

class KafkaClientConfigsTest {

    @Test
    void producerIsDurableAndIdempotent() {
        Map<String, Object> c = KafkaClientConfigs.producer("127.0.0.1:1", "p");
        assertThat(c).containsEntry("acks", "all").containsEntry("enable.idempotence", true)
                .containsEntry("max.in.flight.requests.per.connection", 5)
                .containsEntry("retries", Integer.MAX_VALUE).containsEntry("delivery.timeout.ms", 120_000);
        assertThat((int) c.get("request.timeout.ms")).isLessThan((int) c.get("delivery.timeout.ms"));
    }

    @Test
    void consumerAcknowledgesManuallyAndReplaysFromTheStart() {
        Map<String, Object> c = KafkaClientConfigs.consumer("127.0.0.1:1", "g", "c");
        assertThat(c).containsEntry("enable.auto.commit", false).containsEntry("auto.offset.reset", "earliest")
                .containsEntry("group.id", "g").containsEntry("group.protocol", "classic");
        assertThat((int) c.get("max.poll.records")).isBetween(1, 500);
    }

    @Test
    void topicSpecificationIsExplicitAndBounded() {
        assertThat(LedgerTopics.config()).containsEntry("cleanup.policy", "delete")
                .containsKeys("retention.ms", "retention.bytes", "segment.bytes", "max.message.bytes", "min.insync.replicas");
        assertThat(LedgerTopics.PARTITIONS).isEqualTo(8);
        assertThat(LedgerTopics.REPLICATION_FACTOR).isEqualTo((short) 1);
        long worstCaseBytes = 2L * LedgerTopics.PARTITIONS * LedgerTopics.RETENTION_BYTES;
        assertThat(worstCaseBytes).isLessThanOrEqualTo(1L << 30);
    }
}
