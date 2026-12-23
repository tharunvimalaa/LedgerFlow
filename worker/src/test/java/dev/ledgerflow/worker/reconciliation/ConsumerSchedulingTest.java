package dev.ledgerflow.worker.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.events.EventType;
import dev.ledgerflow.persistence.NotificationProcessor;
import dev.ledgerflow.persistence.NotificationProcessor.Delivery;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Stage 2D.1 (ADR-0018): the bounded partition scheduler of one consumer, through Kafka's {@code MockConsumer}
 * ({@link MockLog}). Database work is a scripted handler that can be held at a gate (a latch the test opens), so every
 * "slow", "blocked" or "late" record is a deterministic barrier, not a sleep. The real-Kafka and PostgreSQL versions are
 * {@code SchedulerIT}.
 */
class ConsumerSchedulingTest {

    private static final String TOPIC = EventType.PAYMENT_RECEIVED.topic();
    private static final TopicPartition P0 = new TopicPartition(TOPIC, 0);
    private static final TopicPartition P1 = new TopicPartition(TOPIC, 1);
    private static final TopicPartition P2 = new TopicPartition(TOPIC, 2);
    private static final TopicPartition P3 = new TopicPartition(TOPIC, 3);
    private static final UUID INCARNATION = UUID.randomUUID();
    private static final NotificationProcessor.Result COMPLETED =
            new NotificationProcessor.Completed(EventType.PAYMENT_RECEIVED, UUID.randomUUID(), "MATCHED");

    /** A handler gate: the record waits at it (bounded) until the test opens it. */
    private static final class Gate {
        final CountDownLatch reached = new CountDownLatch(1);
        final CountDownLatch open = new CountDownLatch(1);
        final boolean once;
        volatile boolean used;

        Gate(boolean once) {
            this.once = once;
        }

        void pass() {
            if (once && used) {
                return;
            }
            used = true;
            reached.countDown();
            // Uninterruptible, like a JDBC call blocked on its socket: an executor's shutdownNow() does not end it.
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            boolean interrupted = false;
            while (open.getCount() > 0) {
                if (System.nanoTime() - deadline > 0) {
                    throw new IllegalStateException("gate never opened");
                }
                try {
                    open.await(100, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }

        void awaitReached() throws InterruptedException {
            assertThat(reached.await(10, TimeUnit.SECONDS)).as("gate reached").isTrue();
        }
    }

    private final MockLog mock = new MockLog();
    private final List<Delivery> deliveries = new CopyOnWriteArrayList<>();
    private final Map<String, Gate> gates = new ConcurrentHashMap<>();
    private final Map<String, RuntimeException> failures = new ConcurrentHashMap<>();
    private final Map<String, Error> errors = new ConcurrentHashMap<>();
    private final Map<String, NotificationProcessor.Result> results = new ConcurrentHashMap<>();
    private final WorkerStats stats = new WorkerStats();
    private final AtomicReference<Throwable> unexpectedExit = new AtomicReference<>();
    private ReconciliationConsumer consumer;
    private Thread thread;
    private boolean crashExpected;

    private static String key(TopicPartition tp, long offset) {
        return tp.partition() + "@" + offset;
    }

    private Gate gate(TopicPartition tp, long offset, boolean once) {
        Gate g = new Gate(once);
        gates.put(key(tp, offset), g);
        return g;
    }

    private static ConsumerSettings settings(int maxPollRecords, int threads, int maxBuffered, Duration backoffBase,
                                             Duration backoffMax, Duration shutdown, Duration request) {
        return new ConsumerSettings("unit-group", 1, maxPollRecords, Duration.ofMillis(10), backoffBase, backoffMax,
                shutdown, NotificationProcessor.Limits.defaults(), threads, maxBuffered, request);
    }

    private static ConsumerSettings quick(int threads) {
        return settings(100, threads, 500, Duration.ofMillis(1), Duration.ofMillis(20), Duration.ofSeconds(1),
                Duration.ofMillis(100));
    }

    private void start(ConsumerSettings settings, TopicPartition... partitions) {
        Map<TopicPartition, Long> zero = new HashMap<>();
        for (TopicPartition tp : partitions) {
            zero.put(tp, 0L);
            mock.end(tp, 0);
        }
        mock.updateBeginningOffsets(zero);
        consumer = new ReconciliationConsumer("unit", mock, d -> {
            deliveries.add(d);
            String k = d.partition() + "@" + d.offset();
            Gate g = gates.get(k);
            if (g != null) {
                g.pass();
            }
            RuntimeException f = failures.get(k);
            if (f != null) {
                throw f;
            }
            Error e = errors.get(k);
            if (e != null) {
                throw e;
            }
            return results.getOrDefault(k, COMPLETED);
        }, topic -> Optional.of(INCARNATION), settings, stats, (c, e) -> unexpectedExit.set(e == null ? new Error() : e),
                ReconciliationConsumer.Faults.NONE);
        thread = Thread.ofPlatform().name("unit-scheduler").start(consumer);
        onConsumerThread(() -> mock.rebalance(List.of(partitions)));
    }

    private void onConsumerThread(Runnable r) {
        mock.schedulePollTask(r);
    }

    private static void await(String what, Duration max, BooleanSupplier condition) {
        long deadline = System.nanoTime() + max.toNanos();
        while (!condition.getAsBoolean()) {
            assertThat(System.nanoTime() - deadline).as("timed out waiting for " + what).isNegative();
            try {
                Thread.sleep(2);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
    }

    private static void await(String what, BooleanSupplier condition) {
        await(what, Duration.ofSeconds(10), condition);
    }

    private void polls(int n) {
        long target = stats.snapshot().polls() + n;
        await(n + " polls", () -> stats.snapshot().polls() >= target);
    }

    private long deliveriesOf(TopicPartition tp, long offset) {
        return deliveries.stream().filter(d -> d.partition() == tp.partition() && d.offset() == offset).count();
    }

    @AfterEach
    void stopAndCheck() throws InterruptedException {
        gates.values().forEach(g -> g.open.countDown());
        if (consumer != null) {
            consumer.stop();
            thread.join(Duration.ofSeconds(10));
            assertThat(thread.isAlive()).isFalse();
            await("executor terminated", () -> consumer.executorTerminated());
        }
        for (TopicPartition tp : List.of(P0, P1, P2, P3)) {
            List<Long> committed = mock.committedOffsets(tp);
            for (int i = 1; i < committed.size(); i++) {
                assertThat(committed.get(i)).as("committed offsets of %s never go down: %s", tp, committed)
                        .isGreaterThanOrEqualTo(committed.get(i - 1));
            }
        }
        if (!crashExpected) {
            assertThat(stats.snapshot().crashes()).isZero();
            assertThat(unexpectedExit.get()).isNull();
        }
    }

    // ---- independence ------------------------------------------------------------------------------------------

    @Test
    void aBlockedPartitionDoesNotHoldBackTheOthersAndPollingContinues() throws InterruptedException {
        mock.append(P0, 0, 1, 2);
        mock.append(P1, 0, 1, 2, 3, 4);
        Gate blocked = gate(P0, 1, false);
        start(quick(2), P0, P1);
        blocked.awaitReached();
        await("P1 fully committed while P0 is blocked", () -> mock.committedOffset(P1) == 5);
        long polls = stats.snapshot().polls();
        polls(50);
        assertThat(stats.snapshot().polls()).as("the poll thread keeps polling").isGreaterThanOrEqualTo(polls + 50);
        assertThat(deliveriesOf(P0, 2)).as("nothing after the blocked record is dispatched").isZero();
        await("the handled prefix of P0 committed while its next record is in flight",
                () -> mock.committedOffset(P0) == 1);
        assertThat(stats.snapshot().lost() + stats.snapshot().revoked()).isZero();

        blocked.open.countDown();
        await("P0 committed", () -> mock.committedOffset(P0) == 3);
        assertThat(deliveries).filteredOn(d -> d.partition() == 0).extracting(Delivery::offset)
                .as("in order, once each").containsExactly(0L, 1L, 2L);
    }

    @Test
    void aFailingRecordBacksOffOnlyItsOwnPartition() {
        failures.put(key(P0, 0), new IllegalStateException("injected processing failure"));
        mock.append(P0, 0, 1);
        // A long backoff: under 2D.0's thread-wide backoff P1 would wait for it too.
        start(settings(100, 2, 500, Duration.ofSeconds(5), Duration.ofSeconds(5), Duration.ofSeconds(1),
                Duration.ofMillis(100)), P0, P1);
        await("P0@0 failed once", () -> stats.snapshot().failures() == 1);
        long t0 = System.nanoTime();
        mock.append(P1, 0, 1, 2, 3);
        await("P1 handled and committed during P0's backoff", Duration.ofSeconds(3), () -> mock.committedOffset(P1) == 4);
        assertThat(Duration.ofNanos(System.nanoTime() - t0)).isLessThan(Duration.ofSeconds(3));
        assertThat(deliveriesOf(P0, 0)).as("P0 waits for its own backoff").isEqualTo(1);
        assertThat(deliveriesOf(P0, 1)).as("nothing after the failed record").isZero();
        assertThat(mock.committedNow(P0)).isEmpty();
    }

    // ---- acknowledgment ----------------------------------------------------------------------------------------

    @Test
    void bufferedAndInFlightRecordsAreNeverAcknowledged() throws InterruptedException {
        mock.append(P0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
        mock.end(P0, 12);                                       // 10 and 11: trailing transaction markers
        Gate blocked = gate(P0, 3, false);
        start(quick(2), P0);
        blocked.awaitReached();
        await("every record fetched", () -> consumer.progress(P0).map(PartitionProgress::buffered).orElse(0) == 6);
        onConsumerThread(() -> mock.seek(P0, 12));            // a fetch of only the markers: position past them
        await("the prefix before the in-flight record committed", () -> mock.committedOffset(P0) == 3);
        polls(100);
        PartitionProgress p = consumer.progress(P0).orElseThrow();
        assertThat(p.inFlight()).isEqualTo(3);
        assertThat(p.handled()).as("the watermark stops at the in-flight record").isEqualTo(3);
        assertThat(mock.committedOffsets(P0)).as("never past the in-flight record, although the position is 12")
                .allSatisfy(o -> assertThat(o).isLessThanOrEqualTo(3L));

        blocked.open.countDown();
        await("everything, the trailing gap included", () -> mock.committedOffset(P0) == 12);
        assertThat(deliveries).extracting(Delivery::offset).containsExactly(0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L);
    }

    @Test
    void backpressureKeepsMemoryAndTasksBoundedAndTheConsumerPollsWithEveryPartitionPaused()
            throws InterruptedException {
        // Deterministic set-up: one record per target partition first, so both threads are certainly blocked (one on
        // P0, one on P1) before the rest of the workload exists. Supplying 60 records for P0 up front let two
        // consecutive five-record fetches of P0 fill the twelve-record bound before P1 received its first record,
        // depending on which partition the mock's rotating fetch started with (see
        // aPartitionThatFillsTheBufferWithConsecutiveFetchesDelaysOthersOnlyUntilItsRecordCompletes).
        mock.append(P0, 0);
        mock.append(P1, 0);
        mock.maxPollRecords = 5;
        Gate g0 = gate(P0, 0, false);
        Gate g1 = gate(P1, 0, false);
        // 2 threads, at most 5 records per poll and per partition, at most 12 held in memory.
        start(settings(5, 2, 12, Duration.ofMillis(1), Duration.ofMillis(20), Duration.ofSeconds(1),
                Duration.ofMillis(100)), P0, P1, P2, P3);
        g0.awaitReached();
        g1.awaitReached();                                      // both threads are now blocked
        for (TopicPartition tp : List.of(P0, P1)) {
            for (long o = 1; o < 60; o++) {
                mock.append(tp, o);
            }
        }
        for (TopicPartition tp : List.of(P2, P3)) {
            for (long o = 0; o < 60; o++) {
                mock.append(tp, o);
            }
        }
        long pausedBefore = stats.snapshot().pausedPolls();
        long dispatchedBefore = stats.snapshot().dispatched();
        polls(200);
        WorkerStats.Snapshot s = stats.snapshot();
        assertThat(s.maxInFlight()).as("tasks bounded by the executor").isLessThanOrEqualTo(2);
        assertThat(s.maxBuffered()).as("records held bounded by maxBufferedRecords").isLessThanOrEqualTo(12);
        assertThat(s.dispatched()).as("both threads blocked: nothing more dispatched").isEqualTo(dispatchedBefore);
        assertThat(s.pausedPolls() - pausedBefore).as("polling continues with every partition paused")
                .isGreaterThanOrEqualTo(150);
        assertThat(mock.largestPoll.get()).isLessThanOrEqualTo(5);
        assertThat(s.lost() + s.revoked()).isZero();

        g0.open.countDown();
        g1.open.countDown();
        for (TopicPartition tp : List.of(P0, P1, P2, P3)) {
            await(tp + " drained", Duration.ofSeconds(30), () -> mock.committedOffset(tp) == 60);
        }
        s = stats.snapshot();
        assertThat(s.completed()).isEqualTo(240);
        assertThat(s.maxInFlight()).isLessThanOrEqualTo(2);
        assertThat(s.maxBuffered()).isLessThanOrEqualTo(12);
        for (TopicPartition tp : List.of(P0, P1, P2, P3)) {
            assertThat(deliveries).filteredOn(d -> d.partition() == tp.partition()).extracting(Delivery::offset)
                    .as("sequential within %s", tp).isSorted().doesNotHaveDuplicates().hasSize(60);
        }
    }

    /**
     * The scenario behind a CI flake, made deterministic: only P0 has records at first, so it is fetched twice in a row.
     * Its dispatched head leaves the buffer, so P0 (4 buffered, 1 in flight) is not yet at maxPollRecords and is
     * fetched again: 9 buffered + 1 in flight = 10, and 10 + maxPollRecords (5) > maxBufferedRecords (12) pauses every
     * partition. A partition that receives its first record only now cannot be fetched while P0's record is blocked.
     * That is a fairness limit of the global bound, not a loss: nothing is dropped or reordered, memory stays bounded,
     * and when the blocked record completes the consumer resumes and drains every partition in order.
     */
    @Test
    void aPartitionThatFillsTheBufferWithConsecutiveFetchesDelaysOthersOnlyUntilItsRecordCompletes()
            throws InterruptedException {
        for (long o = 0; o < 60; o++) {
            mock.append(P0, o);
        }
        mock.maxPollRecords = 5;
        Gate g0 = gate(P0, 0, false);
        start(settings(5, 2, 12, Duration.ofMillis(1), Duration.ofMillis(20), Duration.ofSeconds(1),
                Duration.ofMillis(100)), P0, P1);
        g0.awaitReached();
        await("P0 has been fetched twice in a row and every partition is paused", Duration.ofSeconds(10),
                () -> consumer.progress(P0).orElseThrow().buffered() == 9 && mock.paused().containsAll(List.of(P0, P1)));

        mock.append(P1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9);          // P1's first records arrive after the bound is full
        long dispatchedBefore = stats.snapshot().dispatched();
        long pausedBefore = stats.snapshot().pausedPolls();
        polls(100);
        WorkerStats.Snapshot s = stats.snapshot();
        assertThat(s.dispatched()).as("P1 is delayed while P0's record is blocked").isEqualTo(dispatchedBefore);
        assertThat(deliveriesOf(P1, 0)).isZero();
        assertThat(s.pausedPolls() - pausedBefore).as("it keeps polling, with every partition paused")
                .isGreaterThanOrEqualTo(90);
        assertThat(s.maxBuffered()).as("memory stays bounded").isLessThanOrEqualTo(12);
        assertThat(mock.committedOffset(P1)).isLessThanOrEqualTo(0);

        g0.open.countDown();                                    // the blocked record completes
        await("both partitions drained", Duration.ofSeconds(30),
                () -> mock.committedOffset(P0) == 60 && mock.committedOffset(P1) == 10);
        s = stats.snapshot();
        assertThat(s.completed()).isEqualTo(70);
        assertThat(s.maxBuffered()).isLessThanOrEqualTo(12);
        assertThat(s.lost() + s.revoked()).isZero();
        assertThat(deliveries).filteredOn(d -> d.partition() == 0).extracting(Delivery::offset)
                .isSorted().doesNotHaveDuplicates().hasSize(60);
        assertThat(deliveries).filteredOn(d -> d.partition() == 1).extracting(Delivery::offset)
                .isSorted().doesNotHaveDuplicates().hasSize(10);
    }

    @Test
    void oneBlockedPartitionBuffersAtMostAboutOnePollAheadNotTheWholeBound() throws InterruptedException {
        for (long o = 0; o < 100; o++) {
            mock.append(P0, o);
        }
        mock.append(P1, 0, 1, 2);
        mock.maxPollRecords = 5;
        Gate g = gate(P0, 0, false);
        start(settings(5, 2, 500, Duration.ofMillis(1), Duration.ofMillis(20), Duration.ofSeconds(1),
                Duration.ofMillis(100)), P0, P1);
        g.awaitReached();
        polls(100);
        assertThat(consumer.progress(P0).orElseThrow().buffered()).as("paused at maxPollRecords, so the memory bound "
                + "stays available to the other partitions").isLessThanOrEqualTo(2 * 5 - 1);
        assertThat(stats.snapshot().maxBuffered()).isLessThanOrEqualTo(2 * 5 - 1 + 1 + 3);
        await("P1 unaffected", () -> mock.committedOffset(P1) == 3);
        g.open.countDown();
        await("P0 drained", Duration.ofSeconds(30), () -> mock.committedOffset(P0) == 100);
    }

    @Test
    void partitionsAssignedInsideAPollAtTheBufferBoundAreNotFetchedUntilThereIsRoom() throws InterruptedException {
        for (long o = 0; o < 40; o++) {
            mock.append(P0, o);
        }
        mock.maxPollRecords = 5;
        Gate g = gate(P0, 0, false);
        // 1 thread, 5 records per poll, at most 10 held: P0 fills the bound behind its blocked first record.
        start(settings(5, 1, 10, Duration.ofMillis(1), Duration.ofMillis(20), Duration.ofSeconds(1),
                Duration.ofMillis(100)), P0);
        g.awaitReached();
        await("P0 at the bound (1 in flight + 9 buffered)",
                () -> consumer.progress(P0).map(PartitionProgress::buffered).orElse(0) == 9);
        polls(20);

        // P1 is assigned inside a poll (incrementally: P0 keeps its buffer), and the client would fetch it in that
        // same poll: the capacity check made before the poll did not know it.
        mock.updateBeginningOffsets(Map.of(P1, 0L));
        for (long o = 0; o < 20; o++) {
            mock.append(P1, o);
        }
        onConsumerThread(() -> mock.rebalance(List.of(P0, P1)));
        await("P1 assigned", () -> consumer.progress(P1).map(PartitionProgress::identityEstablished).orElse(false));
        polls(50);
        WorkerStats.Snapshot s = stats.snapshot();
        assertThat(consumer.progress(P1).orElseThrow().buffered()).as("P1 not fetched at the bound").isZero();
        assertThat(s.maxBuffered()).as("records held never above maxBufferedRecords").isLessThanOrEqualTo(10);
        assertThat(s.refetched()).as("held back by the assignment's own pauses, not by the last-resort guard")
                .isZero();
        assertThat(mock.committedNow(P1)).isEmpty();

        g.open.countDown();
        await("P0 drained", Duration.ofSeconds(30), () -> mock.committedOffset(P0) == 40);
        await("P1 drained", Duration.ofSeconds(30), () -> mock.committedOffset(P1) == 20);
        s = stats.snapshot();
        assertThat(s.maxBuffered()).isLessThanOrEqualTo(10);
        assertThat(s.completed()).isEqualTo(60);
        for (TopicPartition tp : List.of(P0, P1)) {
            assertThat(deliveries).filteredOn(d -> d.partition() == tp.partition()).extracting(Delivery::offset)
                    .as("every record of %s once, in order", tp).isSorted().doesNotHaveDuplicates()
                    .hasSize(tp.equals(P0) ? 40 : 20);
        }
    }

    @Test
    void recordsFetchedBeyondTheBufferBoundAreNeitherKeptNorAcknowledgedNorLost() throws InterruptedException {
        for (long o = 0; o < 40; o++) {
            mock.append(P0, o);
        }
        for (long o = 0; o < 20; o++) {
            mock.append(P1, o);
        }
        mock.maxPollRecords = 5;
        mock.ignorePauses = true;                               // a client that fetched despite the pauses
        Gate g = gate(P0, 0, false);
        start(settings(5, 1, 10, Duration.ofMillis(1), Duration.ofMillis(20), Duration.ofSeconds(1),
                Duration.ofMillis(100)), P0, P1);
        g.awaitReached();
        polls(50);
        WorkerStats.Snapshot s = stats.snapshot();
        assertThat(s.maxBuffered()).as("the guard keeps the bound").isLessThanOrEqualTo(10);
        assertThat(s.refetched()).as("records over the bound were refused").isPositive();
        assertThat(mock.committedNow(P0)).as("nothing acknowledged").isEmpty();
        assertThat(mock.committedNow(P1)).as("nothing acknowledged").isEmpty();

        g.open.countDown();
        await("P0 drained", Duration.ofSeconds(30), () -> mock.committedOffset(P0) == 40);
        await("P1 drained", Duration.ofSeconds(30), () -> mock.committedOffset(P1) == 20);
        assertThat(stats.snapshot().maxBuffered()).isLessThanOrEqualTo(10);
        for (TopicPartition tp : List.of(P0, P1)) {
            assertThat(deliveries).filteredOn(d -> d.partition() == tp.partition()).extracting(Delivery::offset)
                    .as("refused records fetched again: every record of %s once, in order", tp).isSorted()
                    .doesNotHaveDuplicates().hasSize(tp.equals(P0) ? 40 : 20);
        }
    }

    // ---- parking (2E.0) ----------------------------------------------------------------------------------------

    @Test
    void aParkedRecordIsAcknowledgedLikeAnyResultAndTheRecordsAfterItProceed() {
        mock.append(P0, 0, 1, 2, 3);
        results.put(key(P0, 1), new NotificationProcessor.Parked(dev.ledgerflow.persistence.FailureCategory
                .PROCESSING_FAILED, 3, true));
        start(quick(2), P0);
        await("past the parked record", () -> mock.committedOffset(P0) == 4);
        assertThat(deliveries).extracting(Delivery::offset).containsExactly(0L, 1L, 2L, 3L);
        WorkerStats.Snapshot s = stats.snapshot();
        assertThat(s.parked()).isEqualTo(1);
        assertThat(s.completed()).isEqualTo(3);
        assertThat(s.failures()).isZero();
    }

    // ---- commits -----------------------------------------------------------------------------------------------

    @Test
    void aDueCommitRetryThatCannotBeMadeYetDoesNotSpinThePollLoop() throws InterruptedException {
        mock.honourTimeout = true;                              // an empty poll waits for its timeout, as in Kafka
        mock.append(P0, 0);
        mock.failCommits.set(1);
        Gate g = gate(P0, 1, false);
        // Poll 200 ms; a failed commit is retried after 600 ms.
        start(new ConsumerSettings("unit-group", 1, 100, Duration.ofMillis(200), Duration.ofMillis(600),
                Duration.ofMillis(600), Duration.ofSeconds(1), NotificationProcessor.Limits.defaults(), 2, 500,
                Duration.ofMillis(100)), P0);
        await("the commit of offset 1 failed", () -> mock.commitAttempts.get() == 1);
        mock.append(P0, 1);                                     // then record 1 arrives and stays in flight
        g.awaitReached();
        long polls = stats.snapshot().polls();
        // The retry falls due at +600 ms but P0 is busy, so it waits for the commit interval (+1 s): the loop must
        // not poll with a zero timeout in between. And it is retried without any new record.
        await("the failed commit retried while 1 is in flight", Duration.ofSeconds(5),
                () -> mock.committedOffset(P0) == 1);
        long during = stats.snapshot().polls() - polls;
        assertThat(during).as("polls while the due retry could not be made (about 5 expected; a zero-timeout loop "
                + "makes hundreds)").isLessThan(25);
        assertThat(mock.commitAttempts.get()).isEqualTo(2);
        assertThat(stats.snapshot().commitFailures()).isEqualTo(1);

        g.open.countDown();
        await("committed after the record", () -> mock.committedOffset(P0) == 2);
    }

    // ---- ownership ---------------------------------------------------------------------------------------------

    @Test
    void aCompletionFromARevokedOwnershipNeverAdvancesTheNextOwnership() throws InterruptedException {
        mock.append(P0, 0, 1, 2, 3);
        Gate late = gate(P0, 1, true);                          // the first delivery of 1 completes late
        start(quick(2), P0);
        late.awaitReached();
        long epoch = consumer.progress(P0).orElseThrow().epoch();

        onConsumerThread(() -> mock.rebalance(List.of()));      // revoked while 1 is in flight
        await("revoked", () -> stats.snapshot().revoked() == 1);
        assertThat(stats.snapshot().abandoned()).isEqualTo(1);
        assertThat(mock.committedOffsets(P0)).as("only the handled prefix, on revocation").containsExactly(1L);

        onConsumerThread(() -> mock.rebalance(List.of(P0)));    // reassigned: a new ownership from offset 1
        await("reassigned", () -> consumer.progress(P0).map(p -> p.epoch() > epoch && p.buffered() == 3).orElse(false));
        polls(50);
        assertThat(deliveriesOf(P0, 1)).as("one in flight per partition: the new owner waits for the old task")
                .isEqualTo(1);
        assertThat(mock.committedOffsets(P0)).containsExactly(1L);

        late.open.countDown();                                  // the old ownership's completion arrives now
        await("committed by the new ownership", () -> mock.committedOffset(P0) == 4);
        assertThat(stats.snapshot().staleCompletions()).as("the late completion was discarded").isEqualTo(1);
        assertThat(mock.committedOffsets(P0)).as("nothing committed from the stale completion").containsExactly(1L, 4L);
        assertThat(deliveries).extracting(Delivery::offset, Delivery::attempt).containsExactly(
                org.assertj.core.groups.Tuple.tuple(0L, 1), org.assertj.core.groups.Tuple.tuple(1L, 1),
                org.assertj.core.groups.Tuple.tuple(1L, 1), org.assertj.core.groups.Tuple.tuple(2L, 1),
                org.assertj.core.groups.Tuple.tuple(3L, 1));
    }

    @Test
    void aCompletionArrivingAfterThePartitionWasLostIsDiscardedAndNothingIsCommittedForIt()
            throws InterruptedException {
        mock.append(P0, 0, 1, 2);
        mock.failCommits.set(Integer.MAX_VALUE);                // so the old ownership has an uncommitted prefix
        Gate late = gate(P0, 1, true);
        start(quick(2), P0);
        late.awaitReached();
        java.util.concurrent.atomic.AtomicInteger attemptsAtLoss = new java.util.concurrent.atomic.AtomicInteger();
        onConsumerThread(() -> {
            attemptsAtLoss.set(mock.commitAttempts.get());
            mock.losePartitions(List.of(P0));
        });
        await("lost", () -> stats.snapshot().lost() == 1);
        mock.failCommits.set(0);
        late.open.countDown();
        await("the stale completion discarded", () -> stats.snapshot().staleCompletions() == 1);
        polls(30);
        assertThat(mock.commits).as("nothing committed for the lost ownership").isEmpty();
        assertThat(mock.commitAttempts.get()).as("no commit attempt in or after the loss").isEqualTo(attemptsAtLoss.get());

        onConsumerThread(() -> mock.rebalance(List.of(P0)));
        await("committed by the next ownership", () -> mock.committedOffset(P0) == 3);
        assertThat(mock.committedOffsets(P0)).containsExactly(3L);
        assertThat(deliveriesOf(P0, 1)).as("redelivered to the next owner").isEqualTo(2);
    }

    // ---- stop --------------------------------------------------------------------------------------------------

    @Test
    void stopDuringBlockedProcessingIsBoundedAndCommitsOnlyTheHandledPrefix() throws InterruptedException {
        mock.append(P0, 0, 1, 2, 3, 4, 5);
        Gate stuck = gate(P0, 3, false);
        // shutdown 300 ms, requests 100 ms: the consumer gives the executor 2 x (300 + 3 x 100) ms after closing.
        start(settings(100, 2, 500, Duration.ofMillis(1), Duration.ofMillis(20), Duration.ofMillis(300),
                Duration.ofMillis(100)), P0);
        stuck.awaitReached();
        long t0 = System.nanoTime();
        consumer.stop();
        thread.join(Duration.ofSeconds(10));
        Duration took = Duration.ofNanos(System.nanoTime() - t0);
        assertThat(thread.isAlive()).isFalse();
        assertThat(took).as("bounded").isLessThan(Duration.ofSeconds(4));
        assertThat(consumer.executorTerminated()).as("the blocked task is still alive: not reported as stopped")
                .isFalse();
        assertThat(mock.committedOffsets(P0)).as("only the handled prefix").containsExactly(3L);
        assertThat(stats.snapshot().abandoned()).isEqualTo(1);
        assertThat(deliveriesOf(P0, 4)).isZero();

        List<Map<TopicPartition, OffsetAndMetadata>> commits = new ArrayList<>(mock.commits);
        stuck.open.countDown();
        await("executor terminated once the task ends", () -> consumer.executorTerminated());
        assertThat(mock.commits).as("a completion after the stop commits nothing").isEqualTo(commits);
    }

    @Test
    void anErrorInADatabaseTaskEndsTheLoopAndIsReported() {
        crashExpected = true;
        errors.put(key(P0, 1), new AssertionError("injected task error"));
        mock.append(P0, 0, 1, 2);
        start(quick(2), P0);
        await("reported", () -> unexpectedExit.get() != null);
        assertThat(unexpectedExit.get()).hasMessageContaining("injected task error");
        assertThat(stats.snapshot().crashes()).isEqualTo(1);
        assertThat(mock.committedOffsets(P0)).allSatisfy(o -> assertThat(o).isLessThanOrEqualTo(1L));
    }
}
