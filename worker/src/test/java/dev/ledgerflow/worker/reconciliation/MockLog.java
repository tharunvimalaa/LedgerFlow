package dev.ledgerflow.worker.reconciliation;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;

/**
 * A {@link MockConsumer} with a durable log (the real one forgets records once polled): each poll returns, for every
 * assigned partition that is not paused, the log's records from the partition's position on (at most
 * {@link #maxPollRecords} in all), and moves the position past them, as a broker fetch does. Commits can be made to
 * fail. Rebalances and seeks scheduled with {@code schedulePollTask} run inside the poll, on the consumer's thread.
 *
 * <p>By default a poll returns at once (after 1 ms). With {@link #honourTimeout} an empty poll waits for its timeout,
 * ended early by {@link #append} or {@link #wakeup()}, as a real fetch does, so the number of polls shows how the
 * consumer chooses its timeouts. {@link #ignorePauses} makes the "client" return records of paused partitions too,
 * which a real client never does: it exercises the consumer's own defence against exceeding its buffer bound.
 */
final class MockLog extends MockConsumer<byte[], byte[]> {

    final Map<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> log = new ConcurrentHashMap<>();
    final List<Map<TopicPartition, OffsetAndMetadata>> commits = new CopyOnWriteArrayList<>();
    final AtomicInteger commitAttempts = new AtomicInteger();
    final AtomicInteger failCommits = new AtomicInteger();
    final AtomicInteger polls = new AtomicInteger();
    final Map<TopicPartition, Long> ends = new ConcurrentHashMap<>();
    volatile int maxPollRecords = Integer.MAX_VALUE;
    /** The most records any single poll returned. */
    final AtomicInteger largestPoll = new AtomicInteger();
    volatile boolean honourTimeout;
    volatile boolean ignorePauses;

    MockLog() {
        super("earliest");
    }

    void append(TopicPartition tp, long... offsets) {
        for (long o : offsets) {
            log.computeIfAbsent(tp, k -> new CopyOnWriteArrayList<>())
                    .add(new ConsumerRecord<>(tp.topic(), tp.partition(), o, null, new byte[] {(byte) o}));
            end(tp, o + 1);
        }
        synchronized (this) {
            notifyAll();                         // a waiting poll fetches it now
        }
    }

    @Override
    public void wakeup() {
        super.wakeup();
        synchronized (this) {
            notifyAll();
        }
    }

    /** Moves the end of the log (e.g. past trailing transaction markers, which are not records). */
    void end(TopicPartition tp, long end) {
        updateEndOffsets(Map.of(tp, ends.merge(tp, end, Math::max)));
    }

    @Override
    public synchronized ConsumerRecords<byte[], byte[]> poll(Duration timeout) {
        super.poll(timeout);                     // scheduled tasks, rebalances, wake-ups; it holds no records
        polls.incrementAndGet();
        Map<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> out = fetch();
        if (out.isEmpty() && honourTimeout && timeout.toMillis() > 0) {
            try {
                wait(timeout.toMillis());        // releases the monitor; ended by append() or wakeup()
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            out = fetch();                       // a wakeup() during the wait throws at the next poll, as in Kafka
        }
        try {
            Thread.sleep(1);                     // a real poll waits; keep the loop from spinning
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return new ConsumerRecords<>(out, Map.of());
    }

    private Map<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> fetch() {
        Map<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> out = new HashMap<>();
        int left = maxPollRecords;
        Set<TopicPartition> paused = paused();
        List<TopicPartition> rotation = new ArrayList<>(assignment());
        rotation.sort(java.util.Comparator.comparing(TopicPartition::toString));
        java.util.Collections.rotate(rotation, -(rotation.isEmpty() ? 0 : polls.get() % rotation.size()));
        for (TopicPartition tp : rotation) {         // like a broker fetch: no partition always first
            if ((paused.contains(tp) && !ignorePauses) || left <= 0) {
                continue;
            }
            long position = position(tp);
            List<ConsumerRecord<byte[], byte[]>> take = new ArrayList<>();
            for (ConsumerRecord<byte[], byte[]> r : log.getOrDefault(tp, List.of())) {
                if (r.offset() >= position && left > 0) {
                    take.add(r);
                    left--;
                }
            }
            if (!take.isEmpty()) {
                out.put(tp, take);
                seek(tp, take.getLast().offset() + 1);
            }
        }
        largestPoll.accumulateAndGet(maxPollRecords == Integer.MAX_VALUE ? 0 : maxPollRecords - left, Math::max);
        return out;
    }

    @Override
    public void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets, Duration timeout) {
        commitAttempts.incrementAndGet();
        if (failCommits.get() > 0) {
            failCommits.decrementAndGet();
            throw new TimeoutException("injected commit failure");
        }
        commits.add(Map.copyOf(offsets));
        super.commitSync(offsets);
    }

    /** Every successfully committed offset of {@code tp}, in order. */
    List<Long> committedOffsets(TopicPartition tp) {
        return commits.stream().filter(c -> c.containsKey(tp)).map(c -> c.get(tp).offset()).toList();
    }

    Optional<OffsetAndMetadata> committedNow(TopicPartition tp) {
        return Optional.ofNullable(committed(Set.of(tp)).get(tp));
    }

    long committedOffset(TopicPartition tp) {
        return committedNow(tp).map(OffsetAndMetadata::offset).orElse(-1L);
    }
}
