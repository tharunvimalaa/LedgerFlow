package dev.ledgerflow.worker.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.events.EventType;
import dev.ledgerflow.persistence.NotificationProcessor;
import dev.ledgerflow.persistence.NotificationProcessor.Delivery;
import dev.ledgerflow.persistence.QuarantineRepository;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Stage 2D.0 (ADR-0017): offset tracking, assignment ownership and topic identity of one consumer thread, driven
 * through Kafka's {@link MockConsumer} with a scripted record handler, so every interleaving is deterministic. The
 * real-Kafka and PostgreSQL versions of these properties are {@code OffsetTrackingIT} and {@code TopicRecreationIT}.
 */
class ReconciliationConsumerTest {

    private static final String TOPIC = EventType.PAYMENT_RECEIVED.topic();
    private static final TopicPartition P0 = new TopicPartition(TOPIC, 0);
    private static final UUID INCARNATION_A = UUID.randomUUID();
    private static final UUID INCARNATION_B = UUID.randomUUID();

    /** A MockConsumer that keeps its log (the real one forgets records once polled), and can fail commits. */
    private static final class Log extends MockConsumer<byte[], byte[]> {
        final Map<TopicPartition, List<ConsumerRecord<byte[], byte[]>>> log = new ConcurrentHashMap<>();
        final List<Map<TopicPartition, OffsetAndMetadata>> commits = new CopyOnWriteArrayList<>();
        final AtomicInteger commitAttempts = new AtomicInteger();
        final AtomicInteger failCommits = new AtomicInteger();
        final Map<TopicPartition, Long> ends = new ConcurrentHashMap<>();

        Log() {
            super("earliest");
        }

        void append(TopicPartition tp, long... offsets) {
            for (long o : offsets) {
                log.computeIfAbsent(tp, k -> new CopyOnWriteArrayList<>())
                        .add(new ConsumerRecord<>(tp.topic(), tp.partition(), o, null, new byte[] {(byte) o}));
                end(tp, o + 1);
            }
        }

        /** Moves the end of the log (e.g. past trailing transaction markers, which are not records). */
        void end(TopicPartition tp, long end) {
            updateEndOffsets(Map.of(tp, ends.merge(tp, end, Math::max)));
        }

        @Override
        public synchronized ConsumerRecords<byte[], byte[]> poll(Duration timeout) {
            for (TopicPartition tp : assignment()) {
                log.getOrDefault(tp, List.of()).forEach(this::addRecord);
            }
            ConsumerRecords<byte[], byte[]> out = super.poll(timeout);
            try {
                Thread.sleep(1);                                 // a real poll waits; keep the loop from spinning
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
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
            return Optional.ofNullable(committed(java.util.Set.of(tp)).get(tp));
        }
    }

    private final Log mock = new Log();
    private final Map<String, UUID> ids = new ConcurrentHashMap<>(Map.of(TOPIC, INCARNATION_A));
    private final List<Delivery> deliveries = new CopyOnWriteArrayList<>();
    /** Scripted outcomes by offset; absent: completed. */
    private final Map<Long, Function<Delivery, NotificationProcessor.Result>> script = new ConcurrentHashMap<>();
    private final WorkerStats stats = new WorkerStats();
    private ReconciliationConsumer consumer;
    private Thread thread;

    private static final NotificationProcessor.Result COMPLETED =
            new NotificationProcessor.Completed(EventType.PAYMENT_RECEIVED, UUID.randomUUID(), "MATCHED");
    private static final NotificationProcessor.Result QUARANTINED =
            new NotificationProcessor.Quarantined(QuarantineRepository.Reason.MALFORMED_JSON, true);

    private static Function<Delivery, NotificationProcessor.Result> failing() {
        return d -> {
            throw new IllegalStateException("injected processing failure");
        };
    }

    private void start() {
        start(() -> { });
    }

    /** Starts the loop; {@code beforeAssignment} runs on its thread after it subscribed, before P0 is assigned. */
    private void start(Runnable beforeAssignment) {
        mock.updateBeginningOffsets(Map.of(P0, 0L));
        mock.end(P0, 0);
        ConsumerSettings settings = new ConsumerSettings("unit-group", 1, 100, Duration.ofMillis(10),
                Duration.ofMillis(1), Duration.ofMillis(20), Duration.ofSeconds(1),
                NotificationProcessor.Limits.defaults());
        consumer = new ReconciliationConsumer("unit", mock, d -> {
            deliveries.add(d);
            return script.getOrDefault(d.offset(), x -> COMPLETED).apply(d);
        }, topic -> Optional.ofNullable(ids.get(topic)), settings, stats, (c, e) -> { }, ReconciliationConsumer.Faults.NONE);
        thread = Thread.ofPlatform().name("unit-consumer").start(consumer);
        onConsumerThread(() -> {
            beforeAssignment.run();
            mock.rebalance(List.of(P0));
        });
    }

    /** Runs {@code r} inside the next poll, on the consumer's thread (where rebalances happen in Kafka too). */
    private void onConsumerThread(Runnable r) {
        mock.schedulePollTask(r);
    }

    private void await(String what, BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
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

    /** Lets the loop run for {@code polls} more polls. */
    private void idle(int polls) {
        long target = stats.snapshot().polls() + polls;
        await(polls + " polls", () -> stats.snapshot().polls() >= target);
    }

    /** The group's committed offset before this consumer is assigned P0 (another member's, earlier). */
    private void preCommit(OffsetAndMetadata om) {
        mock.commitSync(Map.of(P0, om), Duration.ofSeconds(1));
        mock.commits.clear();
        mock.commitAttempts.set(0);
    }

    private long deliveriesOf(long offset) {
        return deliveries.stream().filter(d -> d.offset() == offset).count();
    }

    @AfterEach
    void stopAndCheckMonotonic() throws InterruptedException {
        if (consumer != null) {
            consumer.stop();
            thread.join(Duration.ofSeconds(5));
            assertThat(thread.isAlive()).isFalse();
        }
        List<Long> committed = mock.committedOffsets(P0);
        for (int i = 1; i < committed.size(); i++) {
            assertThat(committed.get(i)).as("committed offsets never go down: %s", committed)
                    .isGreaterThanOrEqualTo(committed.get(i - 1));      // equal only for a halt stamp
        }
        assertThat(stats.snapshot().crashes()).isZero();
    }

    // ---- offsets ----------------------------------------------------------------------------------------------

    @Test
    void aFailedCommitStaysPendingAndIsRetriedOnEmptyPollsWithoutAnotherRecord() {
        mock.append(P0, 0, 1);
        mock.failCommits.set(3);
        start();
        await("committed after the failures", () -> mock.committedNow(P0).map(OffsetAndMetadata::offset).orElse(-1L) == 2);
        assertThat(mock.commitAttempts.get()).isEqualTo(4);
        assertThat(stats.snapshot().commitFailures()).isEqualTo(3);
        assertThat(deliveries).as("no redelivery was needed").extracting(Delivery::offset).containsExactly(0L, 1L);
        assertThat(mock.committedNow(P0).orElseThrow().metadata()).isEqualTo(ReconciliationConsumer.metadata(INCARNATION_A));
        idle(20);
        assertThat(mock.committedOffsets(P0)).as("committed once, not again").containsExactly(2L);
    }

    @Test
    void aFailedEarlierRecordPreventsCommittingAnyLaterOffset() {
        mock.append(P0, 0, 1, 2);
        AtomicInteger failuresLeft = new AtomicInteger(4);
        script.put(1L, d -> {
            if (failuresLeft.getAndDecrement() > 0) {
                throw new IllegalStateException("injected");
            }
            return COMPLETED;
        });
        start();
        await("record 1 failed four times", () -> deliveriesOf(1) >= 4);
        assertThat(deliveriesOf(2)).as("nothing after the failed record is processed").isZero();
        assertThat(mock.committedOffsets(P0)).as("only the prefix before the failed record").containsExactly(1L);
        await("all committed", () -> mock.committedNow(P0).map(OffsetAndMetadata::offset).orElse(-1L) == 3);
        assertThat(deliveries).extracting(Delivery::attempt).containsExactly(1, 1, 2, 3, 4, 5, 1);
        assertThat(mock.committedOffsets(P0)).containsExactly(1L, 3L);
    }

    @Test
    void offsetGapsDoNotBlockProgressButNeverPassAFailedRecord() {
        mock.append(P0, 0, 2, 5);                                // 1, 3 and 4 are not records (markers, compaction)
        start();
        await("past the gaps", () -> mock.committedNow(P0).map(OffsetAndMetadata::offset).orElse(-1L) == 6);
        // A fetch that held only control records moves the position without delivering anything.
        onConsumerThread(() -> mock.seek(P0, 9));
        await("trailing gap committed", () -> mock.committedNow(P0).map(OffsetAndMetadata::offset).orElse(-1L) == 9);
        assertThat(deliveries).extracting(Delivery::offset).containsExactly(0L, 2L, 5L);

        // A gap before a record that keeps failing is committed up to that record, never beyond it.
        script.put(12L, failing());
        mock.append(P0, 12, 13);
        await("record 12 failed", () -> deliveriesOf(12) >= 3);
        await("gap before it committed", () -> mock.committedNow(P0).map(OffsetAndMetadata::offset).orElse(-1L) == 12);
        idle(20);
        assertThat(mock.committedNow(P0).orElseThrow().offset()).isEqualTo(12);
        assertThat(deliveriesOf(13)).isZero();
    }

    @Test
    void aPartitionOfOnlySkippedOffsetsReachesZeroLagFromItsVerifiedStart() {
        // Offsets 0-2 are transaction markers: nothing is ever delivered, the fetch only moves the position.
        mock.end(P0, 3);
        start();
        idle(5);
        assertThat(mock.committedNow(P0)).as("the start alone is not progress").isEmpty();
        onConsumerThread(() -> mock.seek(P0, 3));
        await("lag zero", () -> mock.committedNow(P0).map(OffsetAndMetadata::offset).orElse(-1L) == 3);
        assertThat(deliveries).isEmpty();
        assertThat(consumer.progress(P0).orElseThrow().start()).as("the earliest retained offset").isZero();

        // Gaps after a record that keeps failing: a position beyond it never moves the watermark past it.
        script.put(3L, failing());                               // scripted before it can be delivered
        mock.append(P0, 3);
        await("record 3 failing", () -> deliveriesOf(3) >= 3);
        onConsumerThread(() -> mock.seek(P0, 6));               // a position past it must not pass it
        idle(20);
        assertThat(mock.committedNow(P0).orElseThrow().offset()).as("never past the failed record").isEqualTo(3);
    }

    @Test
    void aLogThatGoesBackwardsWithTheSameIdentityHaltsThePartitionAcrossRestarts() {
        mock.append(P0, 0, 1, 2, 3, 4);
        start();
        await("first pass", () -> mock.committedNow(P0).map(OffsetAndMetadata::offset).orElse(-1L) == 5);
        onConsumerThread(() -> mock.seek(P0, 1));               // truncation and an offset reset to earliest
        await("halted", () -> stats.snapshot().halted() == 1
                && ReconciliationConsumer.haltedMetadata(INCARNATION_A)
                        .equals(mock.committedNow(P0).orElseThrow().metadata()));
        mock.append(P0, 5);                                     // a new record at an offset this group passed
        idle(20);
        assertThat(deliveries).as("nothing re-handled, nothing new handled").extracting(Delivery::offset)
                .containsExactly(0L, 1L, 2L, 3L, 4L);
        assertThat(mock.committedOffsets(P0)).as("the group's offset kept, only re-stamped").containsExactly(5L, 5L);
        assertThat(stats.snapshot().identityChanges()).isZero();

        // A later owner (a restart, another member) reads the stamp and stays halted, though the log grew past 5.
        mock.append(P0, 6, 7);
        onConsumerThread(() -> mock.rebalance(List.of()));
        await("revoked", () -> stats.snapshot().revoked() == 1);
        onConsumerThread(() -> mock.rebalance(List.of(P0)));
        await("halted again", () -> stats.snapshot().halted() == 2);
        idle(20);
        assertThat(deliveries).hasSize(5);
        assertThat(mock.committedOffsets(P0)).containsExactly(5L, 5L);
    }

    @Test
    void aStampedCommittedOffsetBeyondTheEndOfTheLogHaltsAtAssignment() {
        mock.append(P0, 0, 1, 2, 3);
        start(() -> preCommit(new OffsetAndMetadata(10, ReconciliationConsumer.metadata(INCARNATION_A))));
        await("halted and stamped", () -> stats.snapshot().halted() == 1 && !mock.commits.isEmpty());
        idle(20);
        assertThat(deliveries).isEmpty();
        assertThat(mock.committedNow(P0).orElseThrow())
                .isEqualTo(new OffsetAndMetadata(10, ReconciliationConsumer.haltedMetadata(INCARNATION_A)));
    }

    // ---- ownership --------------------------------------------------------------------------------------------

    @Test
    void stateOfARevokedPartitionCannotAdvanceItsNextAssignment() {
        mock.append(P0, 0, 1, 2);
        AtomicInteger failuresOfOne = new AtomicInteger(2);
        script.put(1L, d -> {
            if (failuresOfOne.getAndDecrement() > 0) {
                throw new IllegalStateException("injected");
            }
            return COMPLETED;
        });
        mock.failCommits.set(Integer.MAX_VALUE);                 // nothing this ownership handles gets committed
        start();
        await("handled, commit failing", () -> deliveriesOf(2) == 1 && stats.snapshot().commitFailures() >= 2);
        long epoch = consumer.progress(P0).orElseThrow().epoch();
        AtomicInteger attemptsBefore = new AtomicInteger();
        onConsumerThread(() -> {
            attemptsBefore.set(mock.commitAttempts.get());
            mock.rebalance(List.of());                          // revoked: one attempt inside the callback
        });
        await("revoked", () -> stats.snapshot().revoked() == 1);
        idle(20);
        assertThat(mock.commitAttempts.get()).as("one attempt on revocation, none after").isEqualTo(attemptsBefore.get() + 1);

        // Reassigned: the new ownership starts from the group's committed offset (none: the beginning) with fresh
        // state. Its first record now fails, so it has handled nothing: the old pending offset 3 must not appear.
        mock.failCommits.set(0);
        script.put(0L, failing());
        int before = deliveries.size();
        onConsumerThread(() -> mock.rebalance(List.of(P0)));
        await("redelivered and failing", () -> deliveries.size() >= before + 3);
        idle(20);
        assertThat(mock.committedNow(P0)).as("the revoked ownership's watermark is gone").isEmpty();
        assertThat(consumer.progress(P0).orElseThrow().epoch()).isGreaterThan(epoch);

        script.remove(0L);
        await("committed by the new ownership", () -> mock.committedNow(P0).map(OffsetAndMetadata::offset).orElse(-1L) == 3);
        assertThat(deliveries.subList(before, deliveries.size())).filteredOn(d -> d.offset() == 1)
                .as("retry counts did not carry over").extracting(Delivery::attempt).containsExactly(1);
    }

    @Test
    void aLostPartitionIsForgottenWithoutAnyCommit() {
        mock.append(P0, 0, 1);
        mock.failCommits.set(Integer.MAX_VALUE);
        start();
        await("handled, commit failing", () -> deliveriesOf(1) == 1 && stats.snapshot().commitFailures() >= 1);
        AtomicInteger attemptsAtLoss = new AtomicInteger();
        onConsumerThread(() -> {
            attemptsAtLoss.set(mock.commitAttempts.get());
            mock.losePartitions(List.of(P0));
        });
        await("lost", () -> stats.snapshot().lost() == 1);
        idle(20);
        assertThat(mock.commitAttempts.get()).as("no commit for a lost partition, in or after the callback")
                .isEqualTo(attemptsAtLoss.get());
        assertThat(consumer.progress(P0)).isEmpty();

        mock.failCommits.set(0);
        script.put(0L, failing());
        onConsumerThread(() -> mock.rebalance(List.of(P0)));
        await("redelivered", () -> deliveriesOf(0) >= 3);
        assertThat(mock.committedNow(P0)).isEmpty();
        script.remove(0L);
        await("committed by the new ownership", () -> mock.committedNow(P0).map(OffsetAndMetadata::offset).orElse(-1L) == 2);
    }

    // ---- topic identity ---------------------------------------------------------------------------------------

    @Test
    void withoutAnEstablishedTopicIdentityNothingIsProcessedOrCommitted() {
        ids.remove(TOPIC);
        mock.append(P0, 0, 1);
        start();
        await("tried", () -> stats.snapshot().identityUnavailable() >= 3);
        idle(10);
        assertThat(deliveries).isEmpty();
        assertThat(mock.commitAttempts.get()).isZero();

        ids.put(TOPIC, INCARNATION_A);
        await("processed", () -> mock.committedNow(P0).map(OffsetAndMetadata::offset).orElse(-1L) == 2);
        assertThat(deliveries).extracting(Delivery::topicId).containsOnly(INCARNATION_A);
    }

    @Test
    void aTopicRecreatedDuringTheAssignmentDiscardsItsStateAndIsReReadUnderTheNewIdentity() {
        mock.append(P0, 0, 1);
        script.put(1L, d -> {
            if (d.topicId().equals(INCARNATION_A)) {
                ids.put(TOPIC, INCARNATION_B);                  // the recreation becomes visible now
            }
            return QUARANTINED;
        });
        start();
        await("re-read", () -> deliveries.size() == 4);
        await("committed", () -> mock.committedNow(P0).map(OffsetAndMetadata::offset).orElse(-1L) == 2);
        assertThat(deliveries).extracting(Delivery::offset, Delivery::topicId).containsExactly(
                org.assertj.core.groups.Tuple.tuple(0L, INCARNATION_A), org.assertj.core.groups.Tuple.tuple(1L, INCARNATION_A),
                org.assertj.core.groups.Tuple.tuple(0L, INCARNATION_B), org.assertj.core.groups.Tuple.tuple(1L, INCARNATION_B));
        assertThat(mock.commits).as("nothing committed under the old identity").hasSize(1)
                .allSatisfy(c -> assertThat(c.get(P0).metadata()).isEqualTo(ReconciliationConsumer.metadata(INCARNATION_B)));
        assertThat(stats.snapshot().identityChanges()).isEqualTo(1);
    }

    @Test
    void anOffsetCommittedForAnotherIncarnationIsNotTrustedAndTheTopicIsReadFromItsBeginning() {
        ids.put(TOPIC, INCARNATION_B);
        mock.append(P0, 0, 1, 2, 3);
        start(() -> preCommit(new OffsetAndMetadata(2, ReconciliationConsumer.metadata(INCARNATION_A))));
        await("committed", () -> mock.committedNow(P0).map(OffsetAndMetadata::offset).orElse(-1L) == 4);
        assertThat(deliveries).extracting(Delivery::offset).as("nothing of the new incarnation skipped")
                .containsExactly(0L, 1L, 2L, 3L);
        assertThat(stats.snapshot().identityChanges()).isEqualTo(1);
    }

    @Test
    void anOffsetStampedWithTheCurrentIncarnationIsTrusted() {
        mock.append(P0, 0, 1, 2, 3);
        start(() -> preCommit(new OffsetAndMetadata(2, ReconciliationConsumer.metadata(INCARNATION_A))));
        await("committed", () -> mock.committedNow(P0).map(OffsetAndMetadata::offset).orElse(-1L) == 4);
        assertThat(deliveries).extracting(Delivery::offset).containsExactly(2L, 3L);
        assertThat(stats.snapshot().identityChanges()).isZero();
        assertThat(stats.snapshot().unstampedOffsets()).isZero();
        assertThat(new ArrayList<>(mock.committedOffsets(P0))).containsExactly(4L);
    }

    @Test
    void anUnstampedCommittedOffsetIsNotTrustedAndTheTopicIsReplayedFromItsEarliestRetainedOffset() {
        mock.append(P0, 1, 2, 3);
        start(() -> {
            mock.updateBeginningOffsets(Map.of(P0, 1L));          // offset 0 is past retention
            preCommit(new OffsetAndMetadata(3, ""));              // committed before 2D.0, or by hand
        });
        await("committed", () -> mock.committedNow(P0).map(OffsetAndMetadata::offset).orElse(-1L) == 4);
        assertThat(deliveries).extracting(Delivery::offset).as("replayed, nothing skipped").containsExactly(1L, 2L, 3L);
        assertThat(stats.snapshot().unstampedOffsets()).isEqualTo(1);
        assertThat(stats.snapshot().identityChanges()).isZero();
        assertThat(mock.committedNow(P0).orElseThrow().metadata()).isEqualTo(ReconciliationConsumer.metadata(INCARNATION_A));
    }
}
