package dev.ledgerflow.worker.reconciliation;

import dev.ledgerflow.events.EventType;
import dev.ledgerflow.persistence.NotificationProcessor;
import dev.ledgerflow.persistence.NotificationProcessor.Delivery;
import dev.ledgerflow.persistence.QuarantineRepository;
import dev.ledgerflow.worker.outbox.LogSafety;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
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
 * One consumer thread of the reconciliation worker (Stage 2C.0, ADR-0015; offset tracking, ownership and topic
 * identity hardened in Stage 2D.0, ADR-0017): one {@code KafkaConsumer} in the reconciliation group, subscribed to
 * both notification topics, with manual acknowledgment.
 *
 * <p><b>Execution model (unchanged from 2C.0).</b> Per poll, per partition, in offset order: process the record
 * ({@link NotificationProcessor}); its database work (or its quarantine) is committed when that returns. A record
 * that fails stops its partition for this poll: the consumer seeks back to it and, after a bounded backoff of the
 * whole thread, polls it again. One thread processes its partitions sequentially (the bounded partition scheduler and
 * per-partition backoff are Stage 2D.1).
 *
 * <p><b>Offsets (2D.0).</b> Each assigned partition has a {@link PartitionProgress} for the current ownership
 * period: the watermark of the contiguous handled prefix, the last offset this ownership committed and the retry
 * state. After every poll, empty ones included:
 * <ol>
 *   <li>the watermark skips offset gaps (transaction markers, compacted or aborted offsets) by moving to the
 *       consumer's position, which is only consulted when every delivered record below it was handled: whenever a
 *       partition stops early the consumer seeks back to its first unhandled record, so the position never runs
 *       ahead of unhandled work;</li>
 *   <li>every partition whose watermark is beyond what it committed is committed in one {@code commitSync}, with the
 *       topic id in the commit metadata. A failed commit stays pending and is retried after
 *       {@code min(base x 2^(n-1), max)}, also when no further record ever arrives; each attempt is bounded by the
 *       shutdown timeout. Offsets only go up.</li>
 * </ol>
 *
 * <p><b>Ownership.</b> All state belongs to one assignment. On revocation the consumer, still the owner inside the
 * callback, makes one bounded attempt to commit what it handled and then discards the state; on loss it discards it
 * without committing anything (another member may already own the partition). A new assignment starts from fresh
 * state at the group's committed offset; work that committed in PostgreSQL before a rebalance is simply redelivered
 * and found complete (markers, quarantine rows and unique keys make the replay harmless).
 *
 * <p><b>Topic identity and start.</b> Records do not carry the topic id, so on assignment the consumer asks the
 * cluster ({@link TopicIdentity}) and reads the group's committed offset, the earliest retained and the end offset.
 * The ownership starts at the committed offset only if its metadata names the current incarnation; an offset stamped
 * with another incarnation, an unstamped one (committed before 2D.0, or by hand) and none at all all start at the
 * earliest retained offset (replay is harmless, skipping is not). The consumer seeks to that start explicitly. Until
 * the identity and start are established, nothing of the partition is processed or committed (fail closed, retried
 * with backoff). After a quarantine, a quarantine collision or an offset that goes backwards, the identity is
 * verified again before anything further is trusted or committed; if it changed, the ownership's state is discarded
 * and the new incarnation is read from its beginning.
 *
 * <p><b>Regression halt.</b> A log that goes backwards within the <i>same</i> incarnation (a stamped committed offset
 * beyond the end of the log, or a record or position below this ownership's start or watermark) means the group's
 * committed offset may already lie beyond records that were never handled. The partition is halted: paused, nothing
 * processed or committed, and the group's offset re-committed unchanged with a {@code halted} stamp so that a restart
 * or another member stays halted too, even after the log grows past it again. Only an operator resets it (runbook).
 */
final class ReconciliationConsumer implements Runnable {

    private static final Logger LOG = LoggerFactory.getLogger(ReconciliationConsumer.class);

    /** The topics of the reconciliation group (ADR-0013). */
    static final Collection<String> TOPICS = Arrays.stream(EventType.values()).map(EventType::topic).toList();

    /** Commit metadata written with every offset: names the topic incarnation the offset belongs to. */
    static final String METADATA_PREFIX = "ledgerflow.v1 topic_id=";

    /** Appended to the stamp of a partition halted by an offset regression (ADR-0017 section 7). */
    static final String HALTED_SUFFIX = " halted=offset-regression";

    /** A parsed commit stamp. */
    record Stamp(String topicId, boolean halted) {
    }

    /** Processes one record; returns normally only when its database work (or its quarantine) has committed. */
    @FunctionalInterface
    interface RecordHandler {
        NotificationProcessor.Result process(Delivery delivery);
    }

    /** Told once when the loop ends without {@link #stop()} having been called (a crash or an Error). */
    @FunctionalInterface
    interface ExitListener {
        /** @param cause what ended the loop, or null if it ended without an exception (an interrupt) */
        void onUnexpectedExit(String consumer, Throwable cause);
    }

    /** Test hooks. */
    @FunctionalInterface
    interface Faults {
        Faults NONE = (consumer, record) -> { };

        /** Before each record, outside the per-record error handling, so it can end the thread. */
        void beforeRecord(String consumer, ConsumerRecord<byte[], byte[]> record);

        /** Inside the per-record handling, before the processor: an exception here is a failure of that record. */
        default void duringRecord(String consumer, ConsumerRecord<byte[], byte[]> record) {
        }

        /** Before each {@code commitSync}: a {@link KafkaException} here is a failed commit. */
        default void beforeCommit(String consumer, Map<TopicPartition, OffsetAndMetadata> offsets) {
        }
    }

    private enum Readiness { READY, UNAVAILABLE, REPOSITIONED, HALTED }

    private final String name;
    private final Consumer<byte[], byte[]> consumer;
    private final RecordHandler handler;
    private final TopicIdentity identity;
    private final ConsumerSettings settings;
    private final WorkerStats stats;
    private final ExitListener exitListener;
    private final Faults faults;
    /** Written only by this consumer's thread; concurrent only so that tests may read it while the loop runs. */
    private final Map<TopicPartition, PartitionProgress> owned = new ConcurrentHashMap<>();
    private final CountDownLatch stopSignal = new CountDownLatch(1);
    private long epochs;
    private volatile boolean running = true;
    private volatile boolean stopRequested;

    /** Takes ownership of {@code consumer}: it is closed when {@link #run()} ends. */
    ReconciliationConsumer(String name, Consumer<byte[], byte[]> consumer, RecordHandler handler,
                           TopicIdentity identity, ConsumerSettings settings, WorkerStats stats,
                           ExitListener exitListener, Faults faults) {
        this.name = Objects.requireNonNull(name);
        this.consumer = Objects.requireNonNull(consumer);
        this.handler = Objects.requireNonNull(handler);
        this.identity = Objects.requireNonNull(identity);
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

    /** The current ownership state of a partition (tests). */
    Optional<PartitionProgress> progress(TopicPartition tp) {
        return Optional.ofNullable(owned.get(tp));
    }

    @Override
    public void run() {
        Throwable cause = null;
        try {
            consumer.subscribe(TOPICS, new Listener());
            while (running) {
                ConsumerRecords<byte[], byte[]> records;
                try {
                    records = consumer.poll(settings.pollTimeout());
                } catch (WakeupException e) {
                    continue;                                   // stop() was called; the loop condition decides
                }
                stats.polls.incrementAndGet();
                int worstFailures = 0;
                boolean everyPartitionVisited = true;
                for (TopicPartition tp : records.partitions()) {
                    if (!running) {
                        everyPartitionVisited = false;          // records left unvisited: positions are ahead
                        break;
                    }
                    worstFailures = Math.max(worstFailures, processPartition(tp, records.records(tp)));
                }
                if (everyPartitionVisited && running) {
                    advanceOverGaps();
                }
                commitPending(false);
                if (worstFailures > 0 && running) {
                    pause(settings.backoff(worstFailures));
                }
            }
            commitPending(true);                                // what is handled, once, before leaving the group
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
            owned.clear();
            LOG.info("{}: stopped", name);
            if (!stopRequested) {
                exitListener.onUnexpectedExit(name, cause);
            }
        }
    }

    // ---- ownership --------------------------------------------------------------------------------------------

    /** Rebalance callbacks: run on this thread, inside {@code poll} (or {@code close}). */
    private final class Listener implements ConsumerRebalanceListener {
        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            // Still the owner inside this callback: one bounded attempt to commit what was handled, then forget.
            Map<TopicPartition, PartitionProgress> leaving = new LinkedHashMap<>();
            for (TopicPartition tp : partitions) {
                PartitionProgress p = owned.get(tp);
                if (p != null) {
                    leaving.put(tp, p);
                }
            }
            Map<TopicPartition, OffsetAndMetadata> due = new LinkedHashMap<>();
            leaving.values().forEach(p -> commitOffset(p).ifPresent(om -> due.put(p.partition(), om)));
            if (!due.isEmpty()) {
                commit(due, leaving, "on revocation");
            }
            leaving.keySet().forEach(owned::remove);
            stats.revoked.addAndGet(leaving.size());
            if (!leaving.isEmpty()) {
                LOG.info("{}: revoked {}", name, leaving.keySet());
            }
        }

        @Override
        public void onPartitionsLost(Collection<TopicPartition> partitions) {
            // Another member may already own them: commit nothing, forget everything. Work that committed in
            // PostgreSQL is redelivered to the next owner and found complete.
            int n = 0;
            for (TopicPartition tp : partitions) {
                PartitionProgress p = owned.remove(tp);
                if (p != null) {
                    n++;
                    p.pendingCommit().ifPresent(o -> LOG.warn("{}: lost {} with offset {} handled but not committed; "
                            + "not committing (the next owner redelivers it)", name, tp, o));
                }
            }
            stats.lost.addAndGet(n);
            LOG.warn("{}: partitions lost {}", name, partitions);
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            List<PartitionProgress> fresh = new ArrayList<>();
            for (TopicPartition tp : partitions) {
                PartitionProgress p = new PartitionProgress(tp, ++epochs);
                owned.put(tp, p);
                fresh.add(p);
            }
            if (!fresh.isEmpty()) {
                establish(fresh);                               // what fails is retried before the first record
            }
            LOG.info("{}: assigned {}", name, partitions);
        }
    }

    /**
     * Establishes the partitions' topic incarnation and the offset each ownership starts from: one cluster lookup per
     * topic, then one read each of the committed, earliest retained and end offsets. The committed offset is trusted
     * only if its stamp names the current incarnation; otherwise (another incarnation, no stamp, none committed) the
     * start is the earliest retained offset. The consumer seeks to the start. A stamped offset beyond the end of the
     * log, or one already stamped halted, halts the partition. Anything not readable leaves the partition
     * unestablished (nothing processed or committed; retried).
     */
    private Map<TopicPartition, Readiness> establish(Collection<PartitionProgress> states) {
        return establish(states, false);
    }

    /** {@code recreated}: the caller already found and counted a new incarnation; an old stamp is expected. */
    private Map<TopicPartition, Readiness> establish(Collection<PartitionProgress> states, boolean recreated) {
        Map<TopicPartition, Readiness> out = new LinkedHashMap<>();
        Map<String, Optional<UUID>> ids = new HashMap<>();
        for (PartitionProgress p : states) {
            ids.computeIfAbsent(p.partition().topic(), identity::current);
        }
        Set<TopicPartition> known = new HashSet<>();
        for (PartitionProgress p : states) {
            if (ids.get(p.partition().topic()).isPresent()) {
                known.add(p.partition());
            } else {
                out.put(p.partition(), Readiness.UNAVAILABLE);
            }
        }
        Map<TopicPartition, OffsetAndMetadata> committed = Map.of();
        Map<TopicPartition, Long> earliest = Map.of();
        Map<TopicPartition, Long> end = Map.of();
        if (!known.isEmpty()) {
            try {
                committed = consumer.committed(known, settings.shutdownTimeout());
                earliest = consumer.beginningOffsets(known, settings.shutdownTimeout());
                end = consumer.endOffsets(known, settings.shutdownTimeout());
            } catch (KafkaException e) {
                LOG.warn("{}: offsets of {} not readable; identity and start not established: {}", name, known,
                        LogSafety.describe(e));
                known.forEach(tp -> out.put(tp, Readiness.UNAVAILABLE));
                known.clear();
            }
        }
        for (PartitionProgress p : states) {
            TopicPartition tp = p.partition();
            Long first = earliest.get(tp);
            Long last = end.get(tp);
            if (!known.contains(tp) || first == null || last == null) {
                out.put(tp, Readiness.UNAVAILABLE);
                stats.identityUnavailable.incrementAndGet();
                continue;
            }
            UUID id = ids.get(tp.topic()).orElseThrow();
            p.identityVerified(id);
            OffsetAndMetadata c = committed == null ? null : committed.get(tp);
            Optional<Stamp> stamp = c == null ? Optional.empty() : stamp(c.metadata());
            boolean ours = stamp.isPresent() && stamp.get().topicId().equals(id.toString());
            if (ours && stamp.get().halted()) {
                p.started(c.offset());
                p.haltStampedAlready();
                halted(p, "its committed offset " + c.offset() + " is stamped halted (an offset regression was "
                        + "found earlier); an operator must reset the group's offset");
                out.put(tp, Readiness.HALTED);
            } else if (ours && c.offset() > last) {
                p.started(c.offset());
                p.halt();
                halted(p, "its committed offset " + c.offset() + " of topic id " + id + " is beyond the end of the "
                        + "log (" + last + "): the log went backwards; records at the committed offset or below it may "
                        + "never have been handled");
                out.put(tp, Readiness.HALTED);
            } else if (ours) {
                p.started(c.offset());
                consumer.seek(tp, c.offset());
                out.put(tp, Readiness.READY);
            } else {
                if (stamp.isPresent() && !recreated) {
                    stats.identityChanges.incrementAndGet();
                    LOG.error("{}: committed offset {} of {} belongs to topic id {}, the topic is now {}: not trusted; "
                            + "reading this incarnation from its earliest retained offset {}", name, c.offset(), tp,
                            LogSafety.safe(stamp.get().topicId()), id, first);
                } else if (c != null) {
                    stats.unstampedOffsets.incrementAndGet();
                    LOG.warn("{}: committed offset {} of {} carries no topic-incarnation stamp (committed before 2D.0, "
                            + "or by hand): not trusted; replaying from the earliest retained offset {} (handled records "
                            + "are found complete)", name, c.offset(), tp, first);
                }
                p.started(first);
                consumer.seek(tp, first);
                out.put(tp, Readiness.READY);
            }
        }
        return out;
    }

    /**
     * Verifies an established identity again. Changed: the ownership's state belonged to another incarnation; it is
     * replaced by a fresh one, established again (from the new incarnation's beginning). Same, after an offset
     * regression: the partition is halted. Same otherwise: ready.
     */
    private Readiness recheck(PartitionProgress p) {
        TopicPartition tp = p.partition();
        Optional<UUID> id = identity.current(tp.topic());
        if (id.isEmpty()) {
            stats.identityUnavailable.incrementAndGet();
            return Readiness.UNAVAILABLE;
        }
        if (id.get().equals(p.topicId())) {
            p.identityVerified(id.get());
            if (p.regressedTo() >= 0) {
                p.halt();
                halted(p, "offset " + p.regressedTo() + " was delivered below this ownership's start " + p.start()
                        + " / watermark " + p.handled() + " with the same topic id " + id.get() + ": the log went "
                        + "backwards; the group's committed offset may lie beyond records never handled");
                return Readiness.HALTED;
            }
            return Readiness.READY;
        }
        stats.identityChanges.incrementAndGet();
        LOG.error("{}: topic {} was recreated during this assignment (topic id {} -> {}): discarding {} uncommitted; "
                + "reading the new incarnation from its beginning", name, tp.topic(), p.topicId(), id.get(), p);
        PartitionProgress fresh = new PartitionProgress(tp, ++epochs);
        owned.put(tp, fresh);
        Readiness r = establish(List.of(fresh), true).get(tp);
        return r == Readiness.READY ? Readiness.REPOSITIONED : r;
    }

    private Readiness ready(PartitionProgress p) {
        if (p.halted()) {
            return Readiness.HALTED;
        }
        if (p.topicId() == null || p.start() < 0) {
            Readiness r = establish(List.of(p)).get(p.partition());
            return r == Readiness.READY ? Readiness.REPOSITIONED : r;    // these records predate the seek to start
        }
        return p.needsIdentityCheck() ? recheck(p) : Readiness.READY;
    }

    /** Pauses a halted partition (nothing more is fetched for this ownership) and says why, once. */
    private void halted(PartitionProgress p, String why) {
        stats.halted.incrementAndGet();
        consumer.pause(List.of(p.partition()));
        LOG.error("{}: {} HALTED: {}. Nothing of it is processed or committed until an operator resets the group's "
                + "offset (runbook: offset regression)", name, p.partition(), why);
    }

    /** The stamp of a committed offset's metadata, if it is one of ours. */
    static Optional<Stamp> stamp(String metadata) {
        if (metadata == null || !metadata.startsWith(METADATA_PREFIX)) {
            return Optional.empty();
        }
        String rest = metadata.substring(METADATA_PREFIX.length());
        boolean halted = rest.endsWith(HALTED_SUFFIX);
        return Optional.of(new Stamp(halted ? rest.substring(0, rest.length() - HALTED_SUFFIX.length()) : rest,
                halted));
    }

    static String metadata(UUID topicId) {
        return METADATA_PREFIX + topicId;
    }

    static String haltedMetadata(UUID topicId) {
        return metadata(topicId) + HALTED_SUFFIX;
    }

    // ---- records ----------------------------------------------------------------------------------------------

    /**
     * Processes the partition's records in order; returns the failure count to back off by, else 0. Whenever it
     * stops before the end it seeks back to the first record it did not handle, so the consumer's position never
     * runs ahead of unhandled work.
     */
    private int processPartition(TopicPartition tp, List<ConsumerRecord<byte[], byte[]>> records) {
        PartitionProgress p = owned.get(tp);
        if (p == null || records.isEmpty()) {
            return 0;                                           // not owned (cannot happen with subscribe): ignored
        }
        long first = records.getFirst().offset();
        switch (ready(p)) {
            case UNAVAILABLE -> {
                consumer.seek(tp, first);
                int n = p.identityUnavailable();
                LOG.warn("{}: identity of {} not established (attempt {}); nothing processed or committed, retrying "
                        + "in {} ms", name, tp, n, settings.backoff(n).toMillis());
                return n;
            }
            case REPOSITIONED -> {
                return 0;                                       // these records are dropped; re-read from the start
            }
            case HALTED -> {
                consumer.seek(tp, first);                       // not processed; the partition is paused
                return 0;
            }
            case READY -> {
            }
        }
        p = owned.get(tp);
        for (ConsumerRecord<byte[], byte[]> r : records) {
            if (!running) {
                consumer.seek(tp, r.offset());                  // not processed: stays unacknowledged
                return 0;
            }
            if (p.isRegression(r.offset())) {
                // The log restarted below this ownership: an undetected recreation (start over) or, with the same
                // topic id, truncation (halt). Nothing more is trusted or committed until the identity is verified.
                LOG.warn("{}: {}@{} is below start {} / watermark {}; verifying the topic's identity before going on",
                        name, tp, r.offset(), p.start(), p.handled());
                p.regressed(r.offset());
                consumer.seek(tp, r.offset());
                return 0;
            }
            faults.beforeRecord(name, r);
            int attempt = p.attempt(r.offset());
            try {
                faults.duringRecord(name, r);
                NotificationProcessor.Result result = handler.process(new Delivery(r.topic(), p.topicId(),
                        r.partition(), r.offset(), r.key(), r.value(), attempt));
                stats.record(result);
                if (result instanceof NotificationProcessor.Quarantined q) {
                    LOG.warn("{}: quarantined {}-{}@{} (topic id {}): {}{}", name, r.topic(), r.partition(), r.offset(),
                            p.topicId(), q.reason(), q.newlyRecorded() ? "" : " (already recorded)");
                    p.requestIdentityCheck();                   // confirm the incarnation before committing past it
                }
                p.handled(r.offset());
            } catch (RuntimeException e) {
                stats.failures.incrementAndGet();
                p.failed(r.offset());
                if (e instanceof QuarantineRepository.CollisionException) {
                    p.requestIdentityCheck();                   // a recreated topic shows up here: verify first
                    LOG.error("{}: {}-{}@{} {}; retrying in {} ms", name, r.topic(), r.partition(), r.offset(),
                            LogSafety.describe(e), settings.backoff(attempt).toMillis());
                } else {
                    LOG.warn("{}: {}-{}@{} not processed (attempt {}); not acknowledged, retrying in {} ms: {}", name,
                            r.topic(), r.partition(), r.offset(), attempt, settings.backoff(attempt).toMillis(),
                            LogSafety.describe(e));
                }
                consumer.seek(tp, r.offset());                  // redeliver from the failed record
                return attempt;
            }
        }
        return 0;
    }

    /**
     * Moves each owned partition's watermark over offset gaps to the consumer's position. Called only when every
     * partition of the last poll was visited, so every position is either past handled records or at the first
     * unhandled one (a seek back), and capped at a failed record.
     */
    private void advanceOverGaps() {
        for (PartitionProgress p : owned.values()) {
            if (!p.identityEstablished()) {
                continue;
            }
            try {
                long position = consumer.position(p.partition(), Duration.ZERO);
                if (p.isRegression(position)) {
                    p.regressed(position);                      // e.g. an offset reset after truncation
                } else {
                    p.advanceTo(position);
                }
            } catch (KafkaException | IllegalStateException e) {
                // The position is not known yet (no fetch since the assignment or a reset): nothing to advance.
            }
        }
    }

    // ---- commits ----------------------------------------------------------------------------------------------

    private Optional<OffsetAndMetadata> commitOffset(PartitionProgress p) {
        if (p.halted()) {
            OptionalLong at = p.haltStampPending();
            return at.isEmpty() ? Optional.empty()
                    : Optional.of(new OffsetAndMetadata(at.getAsLong(), Optional.empty(), haltedMetadata(p.topicId())));
        }
        OptionalLong next = p.pendingCommit();
        if (next.isEmpty() || !p.identityEstablished()) {
            return Optional.empty();
        }
        return Optional.of(new OffsetAndMetadata(next.getAsLong(), Optional.empty(), metadata(p.topicId())));
    }

    /**
     * Commits every owned partition whose watermark is beyond what it committed and whose retry time has come. A
     * partition that must verify its identity first does so here; one that cannot is left pending. {@code last}:
     * the loop is ending, one attempt for everything pending, no identity checks.
     */
    private void commitPending(boolean last) {
        long now = System.nanoTime();
        if (!last) {
            // A regression seen without records (a position below the watermark) is resolved here, not only on a poll.
            for (PartitionProgress p : List.copyOf(owned.values())) {
                if (p.regressedTo() >= 0 && p.needsIdentityCheck() && !p.halted()) {
                    recheck(p);
                }
            }
        }
        List<PartitionProgress> candidates = new ArrayList<>();
        for (PartitionProgress p : owned.values()) {
            boolean pending = p.halted() ? p.haltStampPending().isPresent() : p.pendingCommit().isPresent();
            if (pending && (last || p.commitDue(now))) {
                candidates.add(p);
            }
        }
        Map<TopicPartition, OffsetAndMetadata> due = new LinkedHashMap<>();
        Map<TopicPartition, PartitionProgress> states = new LinkedHashMap<>();
        for (PartitionProgress p : candidates) {
            if (!p.halted() && p.needsIdentityCheck() && (last || recheck(p) != Readiness.READY)) {
                continue;                                       // not trusted yet: stays pending (or was discarded)
            }
            commitOffset(p).ifPresent(om -> {
                due.put(p.partition(), om);
                states.put(p.partition(), p);
            });
        }
        if (!due.isEmpty()) {
            commit(due, states, last ? "at shutdown" : "");
        }
    }

    /**
     * One {@code commitSync} of {@code due}, bounded by the shutdown timeout. Success records the offsets in the
     * states that are still the owners; failure leaves them pending with a backoff. A wakeup (shutdown) does not
     * cancel it: it is retried once.
     */
    private void commit(Map<TopicPartition, OffsetAndMetadata> due, Map<TopicPartition, PartitionProgress> states,
                        String when) {
        for (int tries = 1; ; tries++) {
            try {
                faults.beforeCommit(name, due);
                consumer.commitSync(due, settings.shutdownTimeout());
                stats.commits.incrementAndGet();
                due.forEach((tp, om) -> {
                    PartitionProgress p = states.get(tp);
                    if (p == owned.get(tp)) {
                        if (p.halted()) {
                            p.haltStampCommitted();
                        } else {
                            p.committed(om.offset());
                        }
                    }
                });
                return;
            } catch (WakeupException e) {
                if (tries < 2) {
                    continue;                                   // stop() raced with the commit; the wakeup is consumed
                }
                failed(due, states, when, e);
                return;
            } catch (KafkaException e) {
                // Rebalance, timeout or broker failure: the work is committed in PostgreSQL. The offsets stay pending
                // for this ownership; if it ends first, the next owner redelivers and finds the work complete.
                failed(due, states, when, e);
                return;
            }
        }
    }

    private void failed(Map<TopicPartition, OffsetAndMetadata> due, Map<TopicPartition, PartitionProgress> states,
                        String when, RuntimeException e) {
        stats.commitFailures.incrementAndGet();
        long now = System.nanoTime();
        for (Map.Entry<TopicPartition, OffsetAndMetadata> d : due.entrySet()) {
            PartitionProgress p = states.get(d.getKey());
            p.commitFailed(now, settings::backoff);
            if (when.isEmpty()) {
                LOG.warn("{}: offset commit {}={} failed (attempt {}); kept pending, retrying in {} ms while the "
                                + "partition is owned: {}", name, d.getKey(), d.getValue().offset(), p.commitFailures(),
                        settings.backoff(p.commitFailures()).toMillis(), LogSafety.describe(e));
            } else {
                LOG.warn("{}: offset commit {}={} failed {}; ownership ends, not retried (the next owner redelivers "
                        + "from the last committed offset): {}", name, d.getKey(), d.getValue().offset(), when,
                        LogSafety.describe(e));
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
