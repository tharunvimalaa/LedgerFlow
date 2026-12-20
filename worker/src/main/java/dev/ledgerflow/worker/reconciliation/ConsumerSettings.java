package dev.ledgerflow.worker.reconciliation;

import dev.ledgerflow.events.KafkaClientConfigs;
import dev.ledgerflow.events.LedgerTopics;
import dev.ledgerflow.persistence.NotificationProcessor;
import dev.ledgerflow.persistence.ProcessedEventRepository;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import org.apache.kafka.clients.consumer.ConsumerConfig;

/**
 * Bounds of the reconciliation worker (Stage 2C.0, ADR-0015). Every value is validated; nothing is unbounded.
 *
 * @param groupId        Kafka consumer group and the scope of processed-event markers
 * @param concurrency    consumer threads (one {@code KafkaConsumer} each), 1 to the 8 partitions of a topic
 * @param maxPollRecords records per poll (Kafka {@code max.poll.records}), 1 to 500
 * @param pollTimeout    longest wait inside one {@code poll}
 * @param backoffBase    first wait after a failed record; doubles per consecutive failure of that partition
 * @param backoffMax     longest wait; far below {@code max.poll.interval.ms} (300 s) so the group keeps the member
 * @param shutdownTimeout bound for each step of {@code close} (stop, abort, consumer close)
 * @param limits         per-notification bounds: not-yet-visible attempts, wake-up batch and rounds
 */
public record ConsumerSettings(String groupId, int concurrency, int maxPollRecords, Duration pollTimeout,
                               Duration backoffBase, Duration backoffMax, Duration shutdownTimeout,
                               NotificationProcessor.Limits limits) {

    /** The reconciliation group of ADR-0013: both topics, replicas share it. */
    public static final String DEFAULT_GROUP = "ledgerflow.reconciliation.v1";

    public ConsumerSettings {
        ProcessedEventRepository.requireGroup(groupId);
        if (concurrency < 1 || concurrency > LedgerTopics.PARTITIONS) {
            throw new IllegalArgumentException("concurrency must be between 1 and " + LedgerTopics.PARTITIONS);
        }
        if (maxPollRecords < 1 || maxPollRecords > 500) {
            throw new IllegalArgumentException("maxPollRecords must be between 1 and 500");
        }
        between("pollTimeout", pollTimeout, Duration.ofMillis(10), Duration.ofSeconds(5));
        between("backoffBase", backoffBase, Duration.ofMillis(1), Duration.ofSeconds(10));
        between("backoffMax", backoffMax, backoffBase, Duration.ofSeconds(60));
        between("shutdownTimeout", shutdownTimeout, Duration.ofMillis(100), Duration.ofMinutes(2));
        Objects.requireNonNull(limits, "limits");
    }

    public static ConsumerSettings defaults() {
        return new ConsumerSettings(DEFAULT_GROUP, 1, 100, Duration.ofMillis(500), Duration.ofMillis(200),
                Duration.ofSeconds(30), Duration.ofSeconds(10), NotificationProcessor.Limits.defaults());
    }

    /** ADR-0013's consumer settings (manual commits, earliest, classic protocol) with this worker's poll size. */
    Map<String, Object> consumerConfig(String bootstrap, String clientId) {
        Map<String, Object> c = KafkaClientConfigs.consumer(bootstrap, groupId, clientId);
        c.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPollRecords);
        if (!Boolean.FALSE.equals(c.get(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG))) {
            throw new IllegalStateException("automatic offset commits must be disabled");
        }
        return c;
    }

    /** Wait after the {@code failures}-th consecutive failure: {@code min(base x 2^(failures-1), max)}. */
    Duration backoff(int failures) {
        if (failures < 1) {
            return Duration.ZERO;
        }
        long base = backoffBase.toMillis();
        int shift = Math.min(failures - 1, 30);
        long millis = base > (Long.MAX_VALUE >> shift) ? Long.MAX_VALUE : base << shift;
        return Duration.ofMillis(Math.min(millis, backoffMax.toMillis()));
    }

    private static void between(String name, Duration d, Duration min, Duration max) {
        Objects.requireNonNull(d, name);
        if (d.compareTo(min) < 0 || d.compareTo(max) > 0) {
            throw new IllegalArgumentException(name + " must be between " + min + " and " + max);
        }
    }
}
