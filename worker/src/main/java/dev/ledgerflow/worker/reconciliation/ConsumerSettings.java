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
 * Bounds of the reconciliation worker (Stage 2C.0, ADR-0015; scheduler bounds Stage 2D.1, ADR-0018). Every value is
 * validated; nothing is unbounded.
 *
 * @param groupId           Kafka consumer group and the scope of processed-event markers
 * @param concurrency       consumer threads (one {@code KafkaConsumer} each), 1 to the 8 partitions of a topic
 * @param maxPollRecords    records per poll (Kafka {@code max.poll.records}), 1 to 500; also the most records
 *                          buffered for one partition before it is paused
 * @param pollTimeout       longest wait inside one {@code poll}
 * @param backoffBase       first wait after a failed record; doubles per consecutive failure of that partition
 * @param backoffMax        longest wait
 * @param shutdownTimeout   how long a stopping consumer waits for records in flight; bound for each step of the
 *                          worker's {@code close}
 * @param limits            per-notification bounds: not-yet-visible attempts, wake-up batch and rounds
 * @param processingThreads database executor threads of one consumer, 1 to 16 (the partitions one consumer can own):
 *                          the most records in flight per consumer, and its share of the connection pool
 * @param maxBufferedRecords records held in memory by one consumer (buffered plus in flight), at least
 *                          {@code maxPollRecords}; a poll is made with every partition paused if the next one could
 *                          exceed it
 * @param requestTimeout    bound of each blocking Kafka request made by the poll thread (offset commit, committed,
 *                          earliest and end offsets, topic-id lookup) and of the wait for in-flight records on
 *                          revocation; 100 ms to 20 s, so that the poll thread's longest stretch without polling
 *                          ({@link #longestPollGap()}) stays far below {@code max.poll.interval.ms}
 */
public record ConsumerSettings(String groupId, int concurrency, int maxPollRecords, Duration pollTimeout,
                               Duration backoffBase, Duration backoffMax, Duration shutdownTimeout,
                               NotificationProcessor.Limits limits, int processingThreads, int maxBufferedRecords,
                               Duration requestTimeout) {

    /** The reconciliation group of ADR-0013: both topics, replicas share it. */
    public static final String DEFAULT_GROUP = "ledgerflow.reconciliation.v1";

    /** ADR-0013's {@code max.poll.interval.ms} (KafkaClientConfigs). */
    static final Duration MAX_POLL_INTERVAL = Duration.ofMinutes(5);

    /** The default number of database executor threads per consumer. */
    public static final int DEFAULT_PROCESSING_THREADS = 4;

    /** The default bound of records held in memory per consumer. */
    public static final int DEFAULT_MAX_BUFFERED_RECORDS = 500;

    /** The default bound of one blocking Kafka request of the poll thread. */
    public static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(5);

    /** 2C.0/2D.0 arity: the scheduler bounds take their defaults ({@code requestTimeout} at most the shutdown timeout). */
    public ConsumerSettings(String groupId, int concurrency, int maxPollRecords, Duration pollTimeout,
                            Duration backoffBase, Duration backoffMax, Duration shutdownTimeout,
                            NotificationProcessor.Limits limits) {
        this(groupId, concurrency, maxPollRecords, pollTimeout, backoffBase, backoffMax, shutdownTimeout, limits,
                DEFAULT_PROCESSING_THREADS, DEFAULT_MAX_BUFFERED_RECORDS,
                shutdownTimeout == null || shutdownTimeout.compareTo(DEFAULT_REQUEST_TIMEOUT) > 0
                        ? DEFAULT_REQUEST_TIMEOUT : shutdownTimeout);
    }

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
        if (processingThreads < 1 || processingThreads > 2 * LedgerTopics.PARTITIONS) {
            throw new IllegalArgumentException("processingThreads must be between 1 and " + 2 * LedgerTopics.PARTITIONS);
        }
        if (maxBufferedRecords < maxPollRecords || maxBufferedRecords > 10_000) {
            throw new IllegalArgumentException("maxBufferedRecords must be between maxPollRecords (" + maxPollRecords
                    + ") and 10000");
        }
        between("requestTimeout", requestTimeout, Duration.ofMillis(100), Duration.ofSeconds(20));
        Duration gap = longestPollGap(pollTimeout, requestTimeout);   // fields are not assigned yet
        if (gap.compareTo(MAX_POLL_INTERVAL.dividedBy(2)) > 0) {
            throw new IllegalArgumentException("the poll thread could go " + gap + " without polling, more than half "
                    + "of max.poll.interval.ms (" + MAX_POLL_INTERVAL + ")");
        }
    }

    public static ConsumerSettings defaults() {
        return new ConsumerSettings(DEFAULT_GROUP, 1, 100, Duration.ofMillis(500), Duration.ofMillis(200),
                Duration.ofSeconds(30), Duration.ofSeconds(10), NotificationProcessor.Limits.defaults(),
                DEFAULT_PROCESSING_THREADS, DEFAULT_MAX_BUFFERED_RECORDS, DEFAULT_REQUEST_TIMEOUT);
    }

    /** A copy with other scheduler bounds. */
    public ConsumerSettings withScheduling(int processingThreads, int maxBufferedRecords, Duration requestTimeout) {
        return new ConsumerSettings(groupId, concurrency, maxPollRecords, pollTimeout, backoffBase, backoffMax,
                shutdownTimeout, limits, processingThreads, maxBufferedRecords, requestTimeout);
    }

    /** Database connections the worker's pool may open: one per executor thread of every consumer. */
    public int poolSize() {
        return Math.multiplyExact(concurrency, processingThreads);
    }

    /** Budget per loop iteration for topic-id lookups and offset reads (assignment, re-verification). */
    Duration metadataBudget() {
        return requestTimeout.multipliedBy(2);
    }

    /**
     * The longest the poll thread can go between two {@code poll} calls (ADR-0018 section 4): the wait inside a
     * poll, the metadata budget plus one request that started inside it, one offset commit and its retry after a
     * stray wake-up, and, inside a rebalance callback, the wait for in-flight records and one commit on revocation.
     * Database work never runs on the poll thread, so it does not appear here.
     */
    Duration longestPollGap() {
        return longestPollGap(pollTimeout, requestTimeout);
    }

    private static Duration longestPollGap(Duration pollTimeout, Duration requestTimeout) {
        // poll + metadata budget (2) and one request begun inside it (1) + commit (1) + revocation wait and commit (2)
        return pollTimeout.plus(requestTimeout.multipliedBy(2 + 1 + 1 + 2));
    }

    /**
     * How long the worker waits for one consumer to stop before it aborts the pool's connections: the wait for
     * records in flight, the final commit (with a retry) and closing the client.
     */
    Duration stopBound() {
        return shutdownTimeout.plus(requestTimeout.multipliedBy(3));
    }

    /** ADR-0013's consumer settings (manual commits, earliest, classic protocol) with this worker's poll size. */
    Map<String, Object> consumerConfig(String bootstrap, String clientId) {
        Map<String, Object> c = KafkaClientConfigs.consumer(bootstrap, groupId, clientId);
        c.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, maxPollRecords);
        if (!Boolean.FALSE.equals(c.get(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG))) {
            throw new IllegalStateException("automatic offset commits must be disabled");
        }
        if (!Integer.valueOf((int) MAX_POLL_INTERVAL.toMillis()).equals(c.get(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG))) {
            throw new IllegalStateException("max.poll.interval.ms differs from the bound the scheduler was checked against");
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
