package dev.ledgerflow.worker.outbox;

import dev.ledgerflow.events.KafkaClientConfigs;
import dev.ledgerflow.persistence.OutboxRepository;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import org.apache.kafka.clients.producer.ProducerConfig;

/**
 * Bounds of one outbox publisher (ADR-0014). Every resource is bounded: rows in flight ({@code batchSize}, each at
 * most 4 KiB), producer memory ({@link #PRODUCER_BUFFER_BYTES}), the time a send may take ({@code maxBlock} +
 * {@code deliveryTimeout}), the retry delay ({@code backoffMax}) and shutdown ({@code shutdownTimeout}).
 *
 * <p>The lease must outlast a whole send, with a margin ({@link #leaseMargin()}), so a healthy publisher always
 * finishes or gives back its rows before another publisher may take them over. If it does not, nothing breaks:
 * the row is published again (at-least-once) and the stale publisher's update is refused by the lease token.
 *
 * @param batchSize       rows claimed per batch, 1 to 1000
 * @param lease           lease per claim, at most one hour (database-enforced)
 * @param maxBlock        how long {@code send} may block for metadata or buffer space
 * @param deliveryTimeout producer {@code delivery.timeout.ms}: the bound on one record's acknowledgment
 * @param idleDelay       pause after a batch that found fewer rows than {@code batchSize}
 * @param backoffBase     first retry delay after a failed send; doubles per attempt
 * @param backoffMax      the longest retry delay, at most one hour
 * @param shutdownTimeout how long {@code close} waits for the current batch, and then for the producer
 */
public record PublisherSettings(int batchSize, Duration lease, Duration maxBlock, Duration deliveryTimeout,
                                Duration idleDelay, Duration backoffBase, Duration backoffMax,
                                Duration shutdownTimeout) {

    public static final long PRODUCER_BUFFER_BYTES = 8L * 1024 * 1024;
    static final int LINGER_MS = 5;

    public PublisherSettings {
        if (batchSize < 1 || batchSize > 1000) {
            throw new IllegalArgumentException("batchSize must be between 1 and 1000");
        }
        positive("lease", lease);
        positive("maxBlock", maxBlock);
        positive("deliveryTimeout", deliveryTimeout);
        positive("idleDelay", idleDelay);
        positive("backoffBase", backoffBase);
        positive("backoffMax", backoffMax);
        positive("shutdownTimeout", shutdownTimeout);
        if (lease.compareTo(OutboxRepository.MAX_LEASE) > 0 || backoffMax.compareTo(OutboxRepository.MAX_LEASE) > 0) {
            throw new IllegalArgumentException("lease and backoffMax must be at most " + OutboxRepository.MAX_LEASE);
        }
        if (backoffBase.compareTo(backoffMax) > 0) {
            throw new IllegalArgumentException("backoffBase must not exceed backoffMax");
        }
        if (deliveryTimeout.toMillis() < 1000) {
            throw new IllegalArgumentException("deliveryTimeout must be at least 1 s");
        }
        if (maxBlock.plus(deliveryTimeout).compareTo(lease.minus(leaseMargin(lease))) >= 0) {
            throw new IllegalArgumentException("lease " + lease + " must exceed maxBlock + deliveryTimeout ("
                    + maxBlock.plus(deliveryTimeout) + ") by its margin " + leaseMargin(lease));
        }
    }

    /** Production defaults: 100 rows, 60 s lease, at most 40 s per send, retries from 1 s up to 60 s. */
    public static PublisherSettings defaults() {
        return new PublisherSettings(100, Duration.ofSeconds(60), Duration.ofSeconds(10), Duration.ofSeconds(30),
                Duration.ofMillis(500), Duration.ofSeconds(1), Duration.ofSeconds(60), Duration.ofSeconds(10));
    }

    /** The part of the lease a publisher never uses, so it stops before another may take over: a fifth, at most 10 s. */
    public Duration leaseMargin() {
        return leaseMargin(lease);
    }

    private static Duration leaseMargin(Duration lease) {
        Duration fifth = lease.dividedBy(5);
        return fifth.compareTo(Duration.ofSeconds(10)) < 0 ? fifth : Duration.ofSeconds(10);
    }

    /** Retry delay after the {@code attempts}-th failed attempt: base, 2 x base, 4 x base, ... capped at max. */
    public Duration backoff(int attempts) {
        int doublings = Math.min(Math.max(attempts - 1, 0), 40);
        long base = backoffBase.toMillis();
        long max = backoffMax.toMillis();
        long delay = base > (max >> doublings) ? max : base << doublings;
        return Duration.ofMillis(Math.min(delay, max));
    }

    /** The ADR-0013 producer settings with this publisher's time and memory bounds. */
    public Map<String, Object> producerConfig(String bootstrapServers, String clientId) {
        Map<String, Object> c = KafkaClientConfigs.producer(bootstrapServers, clientId);
        long delivery = deliveryTimeout.toMillis();
        c.put(ProducerConfig.LINGER_MS_CONFIG, LINGER_MS);
        c.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, Math.toIntExact(delivery));
        // delivery.timeout.ms must be at least linger.ms + request.timeout.ms.
        c.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, Math.toIntExact(Math.min(30_000, delivery - LINGER_MS)));
        c.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, maxBlock.toMillis());
        c.put(ProducerConfig.BUFFER_MEMORY_CONFIG, PRODUCER_BUFFER_BYTES);
        return c;
    }

    private static void positive(String name, Duration d) {
        Objects.requireNonNull(d, name);
        if (d.isNegative() || d.isZero()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
    }
}
