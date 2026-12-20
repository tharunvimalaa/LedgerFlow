package dev.ledgerflow.worker.reconciliation;

import dev.ledgerflow.events.EventType;
import dev.ledgerflow.persistence.NotificationProcessor;
import dev.ledgerflow.persistence.NotificationProcessor.Delivery;
import dev.ledgerflow.persistence.QuarantineRepository;
import dev.ledgerflow.worker.outbox.LogSafety;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One consumer thread of the reconciliation worker (Stage 2C.0, ADR-0015): one {@code KafkaConsumer} in the
 * reconciliation group, subscribed to both notification topics, with manual acknowledgment.
 *
 * <p>Per poll, per partition, in offset order: process the record ({@link NotificationProcessor}); its database
 * work (or its quarantine) is committed when that returns. Then the next record. At the end of the partition's
 * records, commit offset <i>last processed + 1</i> with {@code commitSync}. A record that fails stops its
 * partition for this poll: nothing at or after it is acknowledged, the consumer seeks back to it, and after a
 * bounded backoff it is polled again. So the committed offset is always a contiguous prefix of records whose
 * work committed. A failed offset commit is harmless (the next owner re-processes, idempotently).
 *
 * <p>Deliberately simple (2D hardens it): one thread processes its partitions sequentially, a failing record
 * delays its thread's other partitions by the backoff, and a record whose processing never succeeds blocks its
 * partition (visible in logs and {@link WorkerStats#failures()}), never skipped silently.
 */
final class ReconciliationConsumer implements Runnable {

    private static final Logger LOG = LoggerFactory.getLogger(ReconciliationConsumer.class);

    /** The topics of the reconciliation group (ADR-0013). */
    static final Collection<String> TOPICS = Arrays.stream(EventType.values()).map(EventType::topic).toList();

    private record Retry(long offset, int failures) {
    }

    /** Told once when the loop ends without {@link #stop()} having been called (a crash or an Error). */
    @FunctionalInterface
    interface ExitListener {
        /** @param cause what ended the loop, or null if it ended without an exception (an interrupt) */
        void onUnexpectedExit(String consumer, Throwable cause);
    }

    /** Test hook, run before each record outside the per-record error handling, so it can end the thread. */
    @FunctionalInterface
    interface Faults {
        Faults NONE = (consumer, record) -> { };

        void beforeRecord(String consumer, ConsumerRecord<byte[], byte[]> record);
    }

    private final String name;
    private final Consumer<byte[], byte[]> consumer;
    private final NotificationProcessor processor;
    private final ConsumerSettings settings;
    private final WorkerStats stats;
    private final ExitListener exitListener;
    private final Faults faults;
    private final Map<TopicPartition, Retry> retries = new HashMap<>();
    private final CountDownLatch stopSignal = new CountDownLatch(1);
    private volatile boolean running = true;
    private volatile boolean stopRequested;

    /** Takes ownership of {@code consumer}: it is closed when {@link #run()} ends. */
    ReconciliationConsumer(String name, Consumer<byte[], byte[]> consumer, NotificationProcessor processor,
                           ConsumerSettings settings, WorkerStats stats, ExitListener exitListener, Faults faults) {
        this.name = Objects.requireNonNull(name);
        this.consumer = Objects.requireNonNull(consumer);
        this.processor = Objects.requireNonNull(processor);
        this.settings = Objects.requireNonNull(settings);
        this.stats = Objects.requireNonNull(stats);
        this.exitListener = Objects.requireNonNull(exitListener);
        this.faults = Objects.requireNonNull(faults);
    }

    /** Asks the loop to stop: it finishes (or abandons, unacknowledged) the current record and closes the consumer. */
    void stop() {
        stopRequested = true;
        running = false;
        stopSignal.countDown();
        consumer.wakeup();
    }

    /** Closes the client of a consumer whose thread was never started. */
    void closeUnstarted() {
        stopRequested = true;
        running = false;
        consumer.close(CloseOptions.timeout(settings.shutdownTimeout()));
    }

    @Override
    public void run() {
        Throwable cause = null;
        try {
            consumer.subscribe(TOPICS, new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    // Every processed record is already acknowledged (commits happen before the next poll).
                    partitions.forEach(retries::remove);
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    LOG.info("{}: assigned {}", name, partitions);
                }

                @Override
                public void onPartitionsLost(Collection<TopicPartition> partitions) {
                    partitions.forEach(retries::remove);
                }
            });
            while (running) {
                ConsumerRecords<byte[], byte[]> records;
                try {
                    records = consumer.poll(settings.pollTimeout());
                } catch (WakeupException e) {
                    continue;                                   // stop() was called; the loop condition decides
                }
                stats.polls.incrementAndGet();
                int worstFailures = 0;
                for (TopicPartition tp : records.partitions()) {
                    if (!running) {
                        break;
                    }
                    worstFailures = Math.max(worstFailures, processPartition(tp, records));
                }
                if (worstFailures > 0 && running) {
                    pause(settings.backoff(worstFailures));
                }
            }
        } catch (Throwable e) {          // Errors too: the worker must learn that this thread is gone
            cause = e;
            stats.crashes.incrementAndGet();
            LOG.error("{}: consumer loop ended by an unexpected failure: {}", name, LogSafety.describe(e));
        } finally {
            try {
                consumer.close(CloseOptions.timeout(settings.shutdownTimeout()));
            } catch (RuntimeException e) {
                LOG.warn("{}: consumer close failed: {}", name, LogSafety.describe(e));
            }
            LOG.info("{}: stopped", name);
            if (!stopRequested) {
                exitListener.onUnexpectedExit(name, cause);
            }
        }
    }

    /** Processes the partition's records in order; returns the failure count of a failed record, else 0. */
    private int processPartition(TopicPartition tp, ConsumerRecords<byte[], byte[]> records) {
        long next = -1;
        int failed = 0;
        for (ConsumerRecord<byte[], byte[]> r : records.records(tp)) {
            if (!running) {
                break;                                          // not processed: stays unacknowledged
            }
            faults.beforeRecord(name, r);
            Retry previous = retries.get(tp);
            int attempt = previous != null && previous.offset() == r.offset() ? previous.failures() + 1 : 1;
            try {
                NotificationProcessor.Result result = processor.process(new Delivery(r.topic(), r.partition(),
                        r.offset(), r.key(), r.value(), attempt));
                stats.record(result);
                if (result instanceof NotificationProcessor.Quarantined q) {
                    LOG.warn("{}: quarantined {}-{}@{}: {}{}", name, r.topic(), r.partition(), r.offset(), q.reason(),
                            q.newlyRecorded() ? "" : " (already recorded)");
                }
                retries.remove(tp);
                next = r.offset() + 1;
            } catch (RuntimeException e) {
                stats.failures.incrementAndGet();
                retries.put(tp, new Retry(r.offset(), attempt));
                if (e instanceof QuarantineRepository.CollisionException) {
                    LOG.error("{}: {}-{}@{} {}; retrying in {} ms", name, r.topic(), r.partition(), r.offset(),
                            LogSafety.describe(e), settings.backoff(attempt).toMillis());
                } else {
                    LOG.warn("{}: {}-{}@{} not processed (attempt {}); not acknowledged, retrying in {} ms: {}", name,
                            r.topic(), r.partition(), r.offset(), attempt, settings.backoff(attempt).toMillis(),
                            LogSafety.describe(e));
                }
                consumer.seek(tp, r.offset());                  // redeliver from the failed record
                failed = attempt;
                break;
            }
        }
        if (next >= 0) {
            commit(tp, next);
        }
        return failed;
    }

    /** {@code commitSync} of one partition's contiguous prefix. A wakeup (shutdown) does not cancel it. */
    private void commit(TopicPartition tp, long nextOffset) {
        Map<TopicPartition, OffsetAndMetadata> offsets = Map.of(tp, new OffsetAndMetadata(nextOffset));
        for (int tries = 1; ; tries++) {
            try {
                consumer.commitSync(offsets, settings.shutdownTimeout());
                stats.commits.incrementAndGet();
                return;
            } catch (WakeupException e) {
                if (tries >= 2) {
                    stats.commitFailures.incrementAndGet();
                    return;
                }
                // stop() raced with the commit; the wakeup is consumed, commit once more.
            } catch (KafkaException e) {
                // Rebalance, timeout or broker failure: the work is committed in PostgreSQL; the next owner of the
                // partition re-delivers from the last committed offset and finds it complete.
                stats.commitFailures.incrementAndGet();
                LOG.warn("{}: offset commit {}={} failed (harmless, will be redelivered): {}", name, tp, nextOffset,
                        LogSafety.describe(e));
                return;
            }
        }
    }

    private void pause(Duration d) {
        try {
            stopSignal.await(d.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            running = false;
        }
    }
}
