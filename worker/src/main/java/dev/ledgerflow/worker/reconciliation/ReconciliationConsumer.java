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
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One consumer of the reconciliation worker (Stage 2C.0, ADR-0015; offsets, ownership and topic identity Stage 2D.0,
 * ADR-0017; bounded partition scheduler Stage 2D.1, ADR-0018): one {@code KafkaConsumer} in the reconciliation group,
 * subscribed to both notification topics, with manual acknowledgment, and a bounded executor for the database work.
 *
 * <p><b>Threads (2D.1).</b> The <i>poll thread</i> ({@link #run()}) is the only thread that touches the
 * {@code KafkaConsumer}; the one exception is {@link Consumer#wakeup()}, which is thread-safe. It fetches, buffers,
 * schedules, commits and handles rebalances, and it never runs database work. Records are processed by the consumer's
 * own executor of {@link ConsumerSettings#processingThreads()} threads, each holding at most one pooled connection. A
 * slow transaction or a long invoice wake-up therefore delays only its own partition; the poll thread keeps polling
 * (well inside {@code max.poll.interval.ms}, see {@link ConsumerSettings#longestPollGap()}).
 *
 * <p><b>Scheduling.</b> Per partition, in offset order, at most <b>one record in flight</b> (also across ownership
 * periods: a partition whose earlier owner's task is still running waits for it). Fetched records wait in the
 * ownership's buffer. A record that fails goes back to the head of its buffer and is retried after its partition's own
 * backoff; other partitions carry on. Nothing is unbounded: at most {@code processingThreads} tasks per consumer, at
 * most {@code maxPollRecords} records buffered per partition, at most {@code maxBufferedRecords} records held per
 * consumer (buffered plus in flight). A partition that is backing off, halted, full, or awaiting an identity check after
 * a regression is paused; when the consumer as a whole could exceed its bound with one more poll, every partition is
 * paused, and the consumer still polls (it stays in the group). Executor threads report completions on a queue and
 * wake the poll thread; the poll never busy-loops (its timeout is the poll timeout or the next backoff deadline).
 *
 * <p><b>Completions and ownership.</b> Every task carries its partition's ownership epoch. A completion is applied only
 * if the partition is still owned by that same {@link PartitionProgress} and has exactly that record in flight;
 * otherwise it is <i>stale</i>: counted and discarded, it never moves an offset. On revocation the consumer waits up to
 * {@code requestTimeout} for in-flight records of the revoked partitions, commits the handled prefix once, and
 * discards the ownership (buffer included); records still in flight are abandoned to the next owner, who redelivers
 * them. On loss nothing is waited for or committed. A late database commit of an abandoned record is harmless: the
 * processor's markers, quarantine rows and the Stage 1 unique keys make the next owner find it complete.
 *
 * <p><b>Offsets (2D.0, unchanged).</b> The watermark of an ownership is the end of its contiguous handled prefix. It
 * moves when a completion is applied, and over offset gaps (transaction markers, compacted or aborted offsets) only
 * when nothing is buffered or in flight: then every record fetched below the consumer's position has been handled.
 * It never passes a buffered, in-flight or failed record. Offsets are committed synchronously, with the topic-id stamp,
 * once per loop for every partition that is quiescent (nothing in flight, and nothing buffered or backing off) or has
 * had an offset pending for {@link #COMMIT_INTERVAL}; a failed commit stays pending and is retried after its backoff,
 * also when no further record arrives. Topic identity, start, re-verification and the regression halt are those of
 * ADR-0017; identity lookups and offset reads share a per-iteration budget ({@link ConsumerSettings#metadataBudget()})
 * and each request is bounded by {@code requestTimeout}.
 *
 * <p><b>Stop.</b> {@link #stop()} ends the loop: no new task is dispatched, buffered records are dropped
 * (unacknowledged), the consumer waits up to {@code shutdownTimeout} for records in flight, commits only handled
 * prefixes, closes the client and then shuts the executor down, waiting for its threads. A record still in flight is
 * never acknowledged; if its transaction commits later, the next owner finds it complete.
 */
final class ReconciliationConsumer implements Runnable {

    private static final Logger LOG = LoggerFactory.getLogger(ReconciliationConsumer.class);

    /** The topics of the reconciliation group (ADR-0013). */
    static final Collection<String> TOPICS = Arrays.stream(EventType.values()).map(EventType::topic).toList();

    /** Commit metadata written with every offset: names the topic incarnation the offset belongs to. */
    static final String METADATA_PREFIX = "ledgerflow.v1 topic_id=";

    /** Appended to the stamp of a partition halted by an offset regression (ADR-0017 section 7). */
    static final String HALTED_SUFFIX = " halted=offset-regression";

    /** A partition that keeps working commits its handled prefix at least this often. */
    static final Duration COMMIT_INTERVAL = Duration.ofSeconds(1);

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

        /** On the poll thread before a record is dispatched, outside any error handling, so it can end the loop. */
        void beforeRecord(String consumer, ConsumerRecord<byte[], byte[]> record);

        /** On an executor thread, before the processor: an exception here is a failure of that record. */
        default void duringRecord(String consumer, ConsumerRecord<byte[], byte[]> record) {
        }

        /**
         * On an executor thread after the processor returned (its work is committed), before the completion is
         * reported. Blocking here holds the completion back (a late completion); an exception is a failure.
         */
        default void afterRecord(String consumer, ConsumerRecord<byte[], byte[]> record,
                                 NotificationProcessor.Result result) {
        }

        /** On the poll thread before each {@code commitSync}: a {@link KafkaException} here is a failed commit. */
        default void beforeCommit(String consumer, Map<TopicPartition, OffsetAndMetadata> offsets) {
        }
    }

    private enum Readiness { READY, UNAVAILABLE, REPOSITIONED, HALTED, DEFERRED }

    /** One record handed to the executor, tagged with the ownership (epoch) that dispatched it. */
    private record Task(TopicPartition partition, long epoch, ConsumerRecord<byte[], byte[]> record,
                        Delivery delivery) {
    }

    /** What a task reports: exactly one of {@code result}, {@code failure}, {@code fatal}. */
    private record Completion(Task task, NotificationProcessor.Result result, RuntimeException failure,
                              Throwable fatal) {
    }

    private final String name;
    private final Consumer<byte[], byte[]> consumer;
    private final RecordHandler handler;
    private final TopicIdentity identity;
    private final ConsumerSettings settings;
    private final WorkerStats stats;
    private final ExitListener exitListener;
    private final Faults faults;
    /** Written only by the poll thread; concurrent only so that tests may read it while the loop runs. */
    private final Map<TopicPartition, PartitionProgress> owned = new ConcurrentHashMap<>();
    /** Poll thread only: the dispatch rotation (fairness among partitions). */
    private final List<TopicPartition> order = new ArrayList<>();
    /** Poll thread only: the task running for each partition, of whichever ownership dispatched it. */
    private final Map<TopicPartition, Task> busy = new HashMap<>();
    /** Executor threads add, the poll thread takes. Holds at most {@code processingThreads} entries. */
    private final LinkedBlockingQueue<Completion> completions = new LinkedBlockingQueue<>();
    /** Poll thread only: topic-id lookups of the current loop iteration. */
    private final Map<String, Optional<UUID>> lookups = new HashMap<>();
    /** True while the poll thread is (or is about to be) blocked in {@code poll}: only then is it woken. */
    private volatile boolean pollingNow;
    /** Liveness marker (Stage 3D.0): called each time the poll loop goes round, idle or not. */
    private volatile Runnable heartbeat = () -> {
    };
    private volatile boolean running = true;
    private volatile boolean stopRequested;
    private volatile ThreadPoolExecutor executor;
    private boolean closing;
    private long metadataSpent;                               // nanoseconds of metadata requests this iteration
    private Throwable fatal;                                  // an Error reported by a task: ends the loop
    private long epochs;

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

    /**
     * Asks the loop to stop (any thread): nothing more is dispatched, records in flight are waited for (bounded),
     * handled prefixes are committed, the client and the executor are closed.
     */
    void stop() {
        stopRequested = true;
        running = false;
        if (pollingNow) {
            consumer.wakeup();                                // thread-safe; a stray wake-up is tolerated
        }
    }

    /** Closes the client of a consumer whose thread was never started. */
    void closeUnstarted() {
        stopRequested = true;
        running = false;
        consumer.close(CloseOptions.timeout(settings.requestTimeout()));
    }

    /** True once the executor has no live thread (or was never started). */
    boolean executorTerminated() {
        ThreadPoolExecutor e = executor;
        return e == null || e.isTerminated();
    }

    /** Installs the liveness heartbeat; it must be cheap and must not throw. */
    void heartbeat(Runnable beat) {
        this.heartbeat = Objects.requireNonNull(beat);
    }

    /** Partitions this consumer currently owns. */
    int ownedPartitions() {
        return owned.size();
    }

    /** The current ownership state of a partition (tests). */
    Optional<PartitionProgress> progress(TopicPartition tp) {
        return Optional.ofNullable(owned.get(tp));
    }

    @Override
    public void run() {
        Throwable cause = null;
        try {
            executor = newExecutor();
            consumer.subscribe(TOPICS, new Listener());
            while (true) {
                heartbeat.run();                              // an idle round counts: idle is not hung
                metadataSpent = 0;
                lookups.clear();
                applyCompletions();
                dispatch();
                boolean allPaused = adjustPauses();
                Duration timeout = pollTimeout();
                pollingNow = true;                            // then check: a completion added before is seen here
                if (!running) {
                    pollingNow = false;
                    break;
                }
                if (!completions.isEmpty()) {
                    timeout = Duration.ZERO;
                }
                ConsumerRecords<byte[], byte[]> records;
                try {
                    records = consumer.poll(timeout);
                } catch (WakeupException e) {
                    records = ConsumerRecords.empty();        // a completion or stop(): handled below
                } finally {
                    pollingNow = false;
                }
                stats.polls.incrementAndGet();
                if (allPaused) {
                    stats.pausedPolls.incrementAndGet();
                }
                metadataSpent = 0;
                lookups.clear();                              // identity checks below see the cluster after this fetch
                throwIfFatal();
                buffer(records);
                applyCompletions();
                dispatch();
                advanceOverGaps();
                commitPending(false);
                throwIfFatal();
            }
        } catch (Throwable e) {          // Errors too: the worker must learn that this thread is gone
            cause = e;
            stats.crashes.incrementAndGet();
            LOG.error("{}: consumer loop ended by an unexpected failure: {}", name, LogSafety.describe(e));
        } finally {
            shutdown(cause == null && stopRequested);
            LOG.info("{}: stopped", name);
            if (!stopRequested) {
                exitListener.onUnexpectedExit(name, cause);
            }
        }
    }

    // ---- executor ---------------------------------------------------------------------------------------------

    private ThreadPoolExecutor newExecutor() {
        int n = settings.processingThreads();
        AtomicInteger seq = new AtomicInteger();
        // The queue can never fill: at most n tasks are outstanding (busy), so AbortPolicy would only signal a bug.
        return new ThreadPoolExecutor(n, n, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(n),
                r -> Thread.ofPlatform().name(name + "-db-" + seq.getAndIncrement()).unstarted(r),
                new ThreadPoolExecutor.AbortPolicy());
    }

    /** On an executor thread: process the record, report the completion, wake the poll thread. */
    private void runTask(Task t) {
        Completion c;
        long started = System.nanoTime();
        try {
            faults.duringRecord(name, t.record());
            NotificationProcessor.Result result = handler.process(t.delivery());
            stats.processed(result, System.nanoTime() - started);      // after the call returned, i.e. after its commit
            faults.afterRecord(name, t.record(), result);
            c = new Completion(t, result, null, null);
        } catch (RuntimeException e) {
            stats.report("failed", System.nanoTime() - started);
            c = new Completion(t, null, e, null);
        } catch (Throwable e) {
            c = new Completion(t, null, null, e);
        }
        completions.add(c);
        if (pollingNow) {
            consumer.wakeup();                                // the only consumer call made off the poll thread
        }
    }

    private void throwIfFatal() {
        Throwable f = fatal;
        if (f instanceof Error e) {
            throw e;
        }
        if (f != null) {
            throw new IllegalStateException("a processing task ended abnormally", f);
        }
    }

    private void applyCompletions() {
        Completion c;
        while ((c = completions.poll()) != null) {
            apply(c);
        }
    }

    /** Applies one completion if its ownership is still current, else discards it (stale). Poll thread only. */
    private void apply(Completion c) {
        Task t = c.task();
        if (busy.get(t.partition()) == t) {
            busy.remove(t.partition());
        }
        ConsumerRecord<byte[], byte[]> r = t.record();
        if (c.fatal() != null) {
            if (fatal == null) {
                fatal = c.fatal();
            }
            return;
        }
        if (c.result() != null) {
            stats.record(c.result());                         // the database work happened, current or not
        }
        PartitionProgress p = owned.get(t.partition());
        if (p == null || p.epoch() != t.epoch() || p.inFlight() != r.offset()) {
            stats.staleCompletions.incrementAndGet();
            LOG.info("{}: discarded the {} of {}-{}@{} from ownership epoch {}, which has ended; it moves no offset "
                    + "(the current owner handles the record itself and finds committed work complete)", name,
                    c.result() != null ? "completion" : "failure", r.topic(), r.partition(), r.offset(), t.epoch());
            return;
        }
        long now = System.nanoTime();
        if (c.result() != null) {
            if (c.result() instanceof NotificationProcessor.Quarantined q) {
                LOG.warn("{}: quarantined {}-{}@{} (topic id {}): {}{}", name, r.topic(), r.partition(), r.offset(),
                        p.topicId(), q.reason(), q.newlyRecorded() ? "" : " (already recorded)");
                p.requestIdentityCheck();                     // confirm the incarnation before committing past it
            } else if (c.result() instanceof NotificationProcessor.Parked k) {
                // Durably parked (ADR-0019): acknowledged now so later records proceed. Not processed: no marker.
                LOG.warn("{}: parked {}-{}@{} (topic id {}) after {} attempts ({}){}; acknowledged, NOT reconciled", name,
                        r.topic(), r.partition(), r.offset(), p.topicId(), k.attempts(), k.category(),
                        k.newlyParked() ? "" : " (parked already)");
                // Acknowledged without its work, like a quarantine: confirm the incarnation before committing past
                // it (ADR-0017). This detects a recreation; it does not make online recreation supported.
                p.requestIdentityCheck();
            }
            p.completed(r.offset());
            p.notePending(now);
            return;
        }
        RuntimeException e = c.failure();
        stats.failures.incrementAndGet();
        int attempt = p.failedInFlight(r, now, settings::backoff);
        if (e instanceof QuarantineRepository.CollisionException) {
            p.requestIdentityCheck();                         // a recreated topic shows up here: verify first
            LOG.error("{}: {}-{}@{} {}; retrying in {} ms", name, r.topic(), r.partition(), r.offset(),
                    LogSafety.describe(e), settings.backoff(attempt).toMillis());
        } else {
            LOG.warn("{}: {}-{}@{} not processed (attempt {}); not acknowledged, retrying this partition in {} ms: {}",
                    name, r.topic(), r.partition(), r.offset(), attempt, settings.backoff(attempt).toMillis(),
                    LogSafety.describe(e));
        }
    }

    /** Records held in memory: buffered by any ownership, plus in flight. */
    private int heldRecords() {
        int n = busy.size();
        for (PartitionProgress p : owned.values()) {
            n += p.buffered();
        }
        return n;
    }

    // ---- scheduling -------------------------------------------------------------------------------------------

    /**
     * Hands the head record of each eligible partition to the executor, in rotation, while threads are free. A
     * partition is eligible when it has a buffered record, nothing in flight (of any ownership), no backoff running,
     * and a verified identity; a pending identity check is made first (it may replace or halt the ownership).
     */
    private void dispatch() {
        if (!running) {
            return;
        }
        for (TopicPartition tp : List.copyOf(order)) {
            if (busy.size() >= settings.processingThreads()) {
                return;
            }
            PartitionProgress p = owned.get(tp);
            long now = System.nanoTime();
            if (p == null || busy.containsKey(tp) || !p.dispatchable(now)) {
                continue;
            }
            if (p.needsIdentityCheck()) {
                Readiness r = recheck(p);
                if (r == Readiness.UNAVAILABLE) {
                    int n = p.identityUnavailable();
                    p.backOffUntil(now + settings.backoff(n).toNanos());
                }
                if (r != Readiness.READY) {
                    continue;
                }
            }
            if (!p.identityEstablished()) {
                continue;
            }
            ConsumerRecord<byte[], byte[]> r = p.head();
            faults.beforeRecord(name, r);                     // may end the loop (tests)
            Delivery d = new Delivery(r.topic(), p.topicId(), r.partition(), r.offset(), r.key(), r.value(),
                    p.attempt(r.offset()));
            p.dispatch();
            Task t = new Task(tp, p.epoch(), r, d);
            busy.put(tp, t);
            stats.dispatched.incrementAndGet();
            executor.execute(() -> runTask(t));
            order.remove(tp);                                 // to the back of the rotation
            order.add(tp);
            stats.highWater(heldRecords(), busy.size());
        }
    }

    /**
     * Pauses every partition that must not fetch now and resumes the others: backing off, halted, awaiting the
     * identity check of a regression, its buffer at {@code maxPollRecords}, or every partition when one more poll
     * could take the consumer past {@code maxBufferedRecords}. Returns whether every assigned partition is paused.
     */
    private boolean adjustPauses() {
        Set<TopicPartition> assigned = consumer.assignment();
        if (assigned.isEmpty()) {
            return false;
        }
        long now = System.nanoTime();
        boolean full = heldRecords() + settings.maxPollRecords() > settings.maxBufferedRecords();
        Set<TopicPartition> paused = consumer.paused();
        Set<TopicPartition> pause = new HashSet<>();
        Set<TopicPartition> resume = new HashSet<>();
        int pausedAfter = 0;
        for (TopicPartition tp : assigned) {
            PartitionProgress p = owned.get(tp);
            boolean hold = full || p == null || p.halted() || p.waiting(now)
                    || p.buffered() >= settings.maxPollRecords() || (p.regressedTo() >= 0 && p.needsIdentityCheck());
            if (hold) {
                pausedAfter++;
                if (!paused.contains(tp)) {
                    pause.add(tp);
                }
            } else if (paused.contains(tp)) {
                resume.add(tp);
            }
        }
        if (!pause.isEmpty()) {
            consumer.pause(pause);
        }
        if (!resume.isEmpty()) {
            consumer.resume(resume);
        }
        return pausedAfter == assigned.size();
    }

    /**
     * The poll timeout: the configured one, shortened to the next backoff deadline or to the time a pending commit
     * becomes eligible ({@link #nextCommitAt}). Only deadlines still ahead count: one already passed was evaluated by the
     * commit step just before (which runs again after this poll), so a commit that is due but cannot be made (work in
     * flight, an identity check outstanding) never turns the loop into zero-timeout polls.
     */
    private Duration pollTimeout() {
        long now = System.nanoTime();
        long wait = settings.pollTimeout().toNanos();
        for (PartitionProgress p : owned.values()) {
            if (p.buffered() > 0 && p.waiting(now)) {
                wait = Math.min(wait, p.notBefore() - now);
            }
            OptionalLong at = nextCommitAt(p, now);
            if (at.isPresent() && at.getAsLong() - now > 0) {
                wait = Math.min(wait, at.getAsLong() - now);
            }
        }
        return Duration.ofNanos(Math.max(0, wait));
    }

    /**
     * When {@link #commitEligible} next becomes true by the passage of time alone: the commit-retry time and, unless the
     * partition is quiescent, the end of {@link #COMMIT_INTERVAL}. Empty when nothing is pending or only an event can
     * make it eligible (a completion, an identity check): those wake or follow the loop themselves.
     */
    private OptionalLong nextCommitAt(PartitionProgress p, long now) {
        if (p.halted()) {
            return p.haltStampPending().isPresent() && p.commitFailures() > 0
                    ? OptionalLong.of(p.commitRetryAt()) : OptionalLong.empty();
        }
        if (p.pendingCommit().isEmpty() || !p.identityEstablished()
                || (p.needsIdentityCheck() && busy.containsKey(p.partition()))) {
            return OptionalLong.empty();
        }
        long at = p.commitFailures() > 0 ? p.commitRetryAt() : now;
        boolean quiescent = p.inFlight() < 0 && (p.buffered() == 0 || p.waiting(now));
        if (!quiescent) {
            OptionalLong interval = p.pendingDeadline(COMMIT_INTERVAL);
            if (interval.isEmpty()) {
                return OptionalLong.empty();
            }
            at = Math.max(at, interval.getAsLong());
        }
        return OptionalLong.of(at);
    }

    /**
     * Appends fetched records to their ownership's buffer. A partition whose identity or start is not established is
     * established first (its records predate the seek to the start and are dropped); a halted partition's records are
     * dropped. A record below what the ownership started from, handled or fetched is an offset regression: the buffer
     * is dropped, the consumer seeks to it and the identity is verified before anything else (ADR-0017 section 7).
     */
    private void buffer(ConsumerRecords<byte[], byte[]> records) {
        long now = System.nanoTime();
        for (TopicPartition tp : records.partitions()) {
            List<ConsumerRecord<byte[], byte[]>> list = records.records(tp);
            PartitionProgress p = owned.get(tp);
            if (p == null || list.isEmpty()) {
                continue;                                     // not owned (cannot happen with subscribe): ignored
            }
            long first = list.getFirst().offset();
            switch (ready(p)) {
                case UNAVAILABLE -> {
                    consumer.seek(tp, first);
                    int n = p.identityUnavailable();
                    p.backOffUntil(now + settings.backoff(n).toNanos());
                    LOG.warn("{}: identity of {} not established (attempt {}); nothing processed or committed, "
                            + "retrying in {} ms", name, tp, n, settings.backoff(n).toMillis());
                    continue;
                }
                case DEFERRED, HALTED -> {
                    consumer.seek(tp, first);                 // not buffered: fetched again later (or never: halted)
                    continue;
                }
                case REPOSITIONED -> {
                    continue;                                 // dropped; re-read from the verified start
                }
                case READY -> {
                }
            }
            p = owned.get(tp);
            for (int i = 0; i < list.size(); i++) {
                ConsumerRecord<byte[], byte[]> r = list.get(i);
                if (heldRecords() >= settings.maxBufferedRecords()) {
                    // Defence in depth: the pauses should have prevented this fetch. Nothing beyond the bound is kept;
                    // the rest is neither acknowledged nor lost: seek back to it, fetch it again once there is room.
                    // (What was kept ends below r, so the refetch is not mistaken for a regression.)
                    consumer.seek(tp, r.offset());
                    consumer.pause(Set.of(tp));
                    stats.refetched.addAndGet(list.size() - i);
                    LOG.warn("{}: {} record(s) of {} from offset {} fetched beyond maxBufferedRecords ({}); not kept, "
                            + "fetched again later", name, list.size() - i, tp, r.offset(), settings.maxBufferedRecords());
                    break;
                }
                if (p.isFetchRegression(r.offset())) {
                    // The log restarted below this ownership: an undetected recreation (start over) or, with the same
                    // topic id, truncation (halt). Nothing more is trusted or committed until the identity is verified.
                    LOG.warn("{}: {}@{} is below start {} / watermark {} or a record already fetched; verifying the "
                            + "topic's identity before going on", name, tp, r.offset(), p.start(), p.handled());
                    p.regressed(r.offset());
                    p.discardBuffer(r.offset());
                    consumer.seek(tp, r.offset());
                    break;
                }
                if (p.idle()) {
                    p.advanceTo(r.offset());                  // between the last handled record and this one: gaps
                }
                p.buffer(r);
            }
            p.notePending(now);
        }
        stats.highWater(heldRecords(), busy.size());
    }

    /**
     * Moves the watermark of each idle ownership (nothing buffered or in flight) over offset gaps to the consumer's
     * position: every record fetched below it has been handled, and it is never past a failed record (which would
     * still be buffered). A position below the start or watermark is a regression.
     */
    private void advanceOverGaps() {
        long now = System.nanoTime();
        for (PartitionProgress p : owned.values()) {
            if (!p.identityEstablished() || !p.idle()) {
                continue;
            }
            try {
                long position = consumer.position(p.partition(), Duration.ZERO);
                if (p.isRegression(position)) {
                    p.regressed(position);                    // e.g. an offset reset after truncation
                } else {
                    p.advanceTo(position);
                    p.notePending(now);
                }
            } catch (KafkaException | IllegalStateException e) {
                // The position is not known yet (no fetch since the assignment or a reset): nothing to advance.
            }
        }
    }

    // ---- ownership --------------------------------------------------------------------------------------------

    /** Rebalance callbacks: run on the poll thread, inside {@code poll} (or {@code close}). */
    private final class Listener implements ConsumerRebalanceListener {
        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            boolean wasPolling = holdWakeups();
            try {
                // Still the owner: wait (bounded) for records in flight, commit what was handled, then forget.
                if (!closing) {
                    awaitInFlight(partitions, settings.requestTimeout());
                }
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
                leaving.values().forEach(p -> abandon(p, "revoked"));
                leaving.keySet().forEach(tp -> {
                    owned.remove(tp);
                    order.remove(tp);
                });
                stats.revoked.addAndGet(leaving.size());
                if (!leaving.isEmpty()) {
                    LOG.info("{}: revoked {}", name, leaving.keySet());
                }
            } finally {
                releaseWakeups(wasPolling);
            }
        }

        @Override
        public void onPartitionsLost(Collection<TopicPartition> partitions) {
            boolean wasPolling = holdWakeups();
            try {
                // Another member may already own them: wait for nothing, commit nothing, forget everything. Work
                // that committed in PostgreSQL is redelivered to the next owner and found complete.
                int n = 0;
                for (TopicPartition tp : partitions) {
                    PartitionProgress p = owned.remove(tp);
                    order.remove(tp);
                    if (p != null) {
                        n++;
                        p.pendingCommit().ifPresent(o -> LOG.warn("{}: lost {} with offset {} handled but not "
                                + "committed; not committing (the next owner redelivers it)", name, tp, o));
                        abandon(p, "lost");
                    }
                }
                stats.lost.addAndGet(n);
                LOG.warn("{}: partitions lost {}", name, partitions);
            } finally {
                releaseWakeups(wasPolling);
            }
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            boolean wasPolling = holdWakeups();
            try {
                List<PartitionProgress> fresh = new ArrayList<>();
                for (TopicPartition tp : partitions) {
                    PartitionProgress p = new PartitionProgress(tp, ++epochs);
                    owned.put(tp, p);
                    if (!order.contains(tp)) {
                        order.add(tp);
                    }
                    fresh.add(p);
                }
                if (!fresh.isEmpty()) {
                    establish(fresh);                         // what fails is retried before the first record
                }
                // The capacity check before the poll did not know these partitions, and the client fetches for them
                // in this same poll unless they are paused now (ADR-0018 section 3).
                adjustPauses();
                LOG.info("{}: assigned {}", name, partitions);
            } finally {
                releaseWakeups(wasPolling);
            }
        }
    }

    /**
     * Inside a callback the poll thread makes blocking requests, so executor threads must not wake it there; a
     * completion that arrives meanwhile is noticed when the callback returns.
     */
    private boolean holdWakeups() {
        boolean was = pollingNow;
        pollingNow = false;
        return was;
    }

    private void releaseWakeups(boolean wasPolling) {
        pollingNow = wasPolling;
        if (wasPolling && (!running || !completions.isEmpty())) {
            consumer.wakeup();                                // on the poll thread: ends the poll promptly
        }
    }

    /** Waits up to {@code max} for the in-flight records of these partitions' current ownerships, applying completions. */
    private void awaitInFlight(Collection<TopicPartition> partitions, Duration max) {
        long deadline = System.nanoTime() + max.toNanos();
        while (true) {
            boolean waiting = false;
            for (TopicPartition tp : partitions) {
                PartitionProgress p = owned.get(tp);
                if (p != null && p.inFlight() >= 0) {
                    waiting = true;
                    break;
                }
            }
            long left = deadline - System.nanoTime();
            if (!waiting || left <= 0) {
                return;
            }
            try {
                Completion c = completions.poll(left, TimeUnit.NANOSECONDS);
                if (c != null) {
                    apply(c);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /** An ownership ends with a record still in flight: its completion will be stale. */
    private void abandon(PartitionProgress p, String how) {
        if (p.inFlight() >= 0) {
            stats.abandoned.incrementAndGet();
            LOG.warn("{}: {} {} with offset {} still in flight; its completion will be discarded and the record "
                    + "redelivered to the next owner (a late database commit is found complete)", name, how,
                    p.partition(), p.inFlight());
        }
    }

    /** Topic-id lookup of the current iteration (one per topic), within the metadata budget; null: deferred. */
    private Optional<UUID> lookup(String topic) {
        Optional<UUID> known = lookups.get(topic);
        if (known != null) {
            return known;
        }
        if (metadataSpent >= settings.metadataBudget().toNanos()) {
            return null;
        }
        long t0 = System.nanoTime();
        Optional<UUID> id = identity.current(topic);
        metadataSpent += System.nanoTime() - t0;
        lookups.put(topic, id);
        return id;
    }

    /**
     * One blocking consumer request (poll thread), bounded by {@code min(requestTimeout, what is left of budget)}.
     * A stray wake-up (meant for a poll that has already returned) is consumed and the request retried within the
     * same bound.
     */
    private <T> T request(Function<Duration, T> call, long budgetNanos) {
        long deadline = System.nanoTime() + Math.min(settings.requestTimeout().toNanos(), budgetNanos);
        while (true) {
            long left = deadline - System.nanoTime();
            if (left <= 0) {
                throw new TimeoutException("request not completed within its bound");
            }
            try {
                return call.apply(Duration.ofNanos(left));
            } catch (WakeupException e) {
                // not for us: retried
            }
        }
    }

    /** A metadata request (offset reads) charged to the iteration's budget. */
    private <T> T metadata(Function<Duration, T> call) {
        long left = settings.metadataBudget().toNanos() - metadataSpent;
        if (left <= 0) {
            throw new TimeoutException("metadata budget of this iteration spent");
        }
        long t0 = System.nanoTime();
        try {
            return request(call, left);
        } finally {
            metadataSpent += System.nanoTime() - t0;
        }
    }

    /**
     * Establishes the partitions' topic incarnation and the offset each ownership starts from: one cluster lookup per
     * topic, then one read each of the committed, earliest retained and end offsets. The committed offset is trusted
     * only if its stamp names the current incarnation; otherwise (another incarnation, no stamp, none committed) the
     * start is the earliest retained offset. The consumer seeks to the start. A stamped offset beyond the end of the
     * log, or one already stamped halted, halts the partition. Anything not readable leaves the partition
     * unestablished (nothing processed or committed; retried); a spent metadata budget defers it to a later iteration.
     */
    private Map<TopicPartition, Readiness> establish(Collection<PartitionProgress> states) {
        return establish(states, false);
    }

    /** {@code recreated}: the caller already found and counted a new incarnation; an old stamp is expected. */
    private Map<TopicPartition, Readiness> establish(Collection<PartitionProgress> states, boolean recreated) {
        Map<TopicPartition, Readiness> out = new LinkedHashMap<>();
        Map<String, Optional<UUID>> ids = new HashMap<>();
        Set<TopicPartition> known = new HashSet<>();
        for (PartitionProgress p : states) {
            String topic = p.partition().topic();
            if (!ids.containsKey(topic)) {
                ids.put(topic, lookup(topic));
            }
            Optional<UUID> id = ids.get(topic);
            if (id == null) {
                out.put(p.partition(), Readiness.DEFERRED);
            } else if (id.isPresent()) {
                known.add(p.partition());
            } else {
                out.put(p.partition(), Readiness.UNAVAILABLE);
                stats.identityUnavailable.incrementAndGet();
            }
        }
        Map<TopicPartition, OffsetAndMetadata> committed = Map.of();
        Map<TopicPartition, Long> earliest = Map.of();
        Map<TopicPartition, Long> end = Map.of();
        if (!known.isEmpty()) {
            try {
                committed = metadata(t -> consumer.committed(known, t));
                earliest = metadata(t -> consumer.beginningOffsets(known, t));
                end = metadata(t -> consumer.endOffsets(known, t));
            } catch (KafkaException e) {
                LOG.warn("{}: offsets of {} not readable; identity and start not established: {}", name, known,
                        LogSafety.describe(e));
                known.forEach(tp -> {
                    out.put(tp, Readiness.UNAVAILABLE);
                    stats.identityUnavailable.incrementAndGet();
                });
                known.clear();
            }
        }
        for (PartitionProgress p : states) {
            TopicPartition tp = p.partition();
            if (!known.contains(tp)) {
                continue;
            }
            Long first = earliest.get(tp);
            Long last = end.get(tp);
            if (first == null || last == null) {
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
                p.discardBuffer(c.offset());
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
                p.discardBuffer(first);
                out.put(tp, Readiness.READY);
            }
        }
        return out;
    }

    /**
     * Verifies an established identity again; the caller guarantees nothing of the partition is in flight. Changed:
     * the ownership's state belonged to another incarnation; it is replaced by a fresh one, established again (from
     * the new incarnation's beginning). Same, after an offset regression: the partition is halted. Same otherwise:
     * ready.
     */
    private Readiness recheck(PartitionProgress p) {
        TopicPartition tp = p.partition();
        Optional<UUID> id = lookup(tp.topic());
        if (id == null) {
            return Readiness.DEFERRED;
        }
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
        return Readiness.READY;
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
     * A partition commits when its retry time has come and it is quiescent (nothing in flight, and nothing buffered or
     * a backoff running) or its offset has been pending for {@link #COMMIT_INTERVAL}: one commit per batch rather
     * than one per record, and a stuck record never holds back the prefix before it.
     */
    private boolean commitEligible(PartitionProgress p, long now) {
        if (!p.commitDue(now)) {
            return false;
        }
        if (p.halted()) {
            return true;
        }
        boolean quiescent = p.inFlight() < 0 && (p.buffered() == 0 || p.waiting(now));
        return quiescent || p.pendingFor(now, COMMIT_INTERVAL);
    }

    /**
     * Commits every eligible owned partition whose watermark is beyond what it committed, in one {@code commitSync}.
     * A partition that must verify its identity first does so here (if nothing of it is in flight); one that cannot is
     * left pending. {@code last}: the loop is ending, one attempt for everything pending, no identity checks.
     */
    private void commitPending(boolean last) {
        long now = System.nanoTime();
        if (!last) {
            // A regression seen without records (a position below the watermark) is resolved here, not only on a poll.
            for (PartitionProgress p : List.copyOf(owned.values())) {
                if (p.regressedTo() >= 0 && p.needsIdentityCheck() && !p.halted() && !busy.containsKey(p.partition())) {
                    recheck(p);
                }
            }
        }
        List<PartitionProgress> candidates = new ArrayList<>();
        for (PartitionProgress p : owned.values()) {
            boolean pending = p.halted() ? p.haltStampPending().isPresent() : p.pendingCommit().isPresent();
            if (pending && (last || commitEligible(p, now))) {
                candidates.add(p);
            }
        }
        Map<TopicPartition, OffsetAndMetadata> due = new LinkedHashMap<>();
        Map<TopicPartition, PartitionProgress> states = new LinkedHashMap<>();
        for (PartitionProgress p : candidates) {
            if (!p.halted() && p.needsIdentityCheck()
                    && (last || busy.containsKey(p.partition()) || recheck(p) != Readiness.READY)) {
                continue;                                     // not trusted yet: stays pending (or was discarded)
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
     * One {@code commitSync} of {@code due}, bounded by {@code requestTimeout}. Success records the offsets in the
     * states that are still the owners; failure leaves them pending with a backoff.
     */
    private void commit(Map<TopicPartition, OffsetAndMetadata> due, Map<TopicPartition, PartitionProgress> states,
                        String when) {
        try {
            faults.beforeCommit(name, due);
            request(t -> {
                consumer.commitSync(due, t);
                return null;
            }, Long.MAX_VALUE);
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
        } catch (KafkaException e) {
            // Rebalance, timeout or broker failure: the work is committed in PostgreSQL. The offsets stay pending for
            // this ownership; if it ends first, the next owner redelivers and finds the work complete.
            failed(due, states, when, e);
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

    // ---- stop -------------------------------------------------------------------------------------------------

    /**
     * Ends the consumer: drops buffered records; after a requested stop, waits up to {@code shutdownTimeout} for
     * records in flight and commits handled prefixes once; closes the client (bounded); shuts the executor down and
     * waits for its threads (bounded: the worker aborts blocked database connections meanwhile).
     */
    private void shutdown(boolean requested) {
        running = false;
        pollingNow = false;
        try {
            if (requested) {
                long deadline = System.nanoTime() + settings.shutdownTimeout().toNanos();
                applyCompletions();
                while (!busy.isEmpty() && fatal == null) {
                    long left = deadline - System.nanoTime();
                    if (left <= 0) {
                        break;
                    }
                    Completion c = completions.poll(left, TimeUnit.NANOSECONDS);
                    if (c != null) {
                        apply(c);
                    }
                }
                if (fatal == null) {
                    commitPending(true);                      // only handled prefixes, once, before leaving the group
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException e) {
            LOG.warn("{}: final commit failed: {}", name, LogSafety.describe(e));
        }
        closing = true;
        try {
            consumer.close(CloseOptions.timeout(settings.requestTimeout()));   // revocation commits nothing new
        } catch (RuntimeException e) {
            LOG.warn("{}: consumer close failed: {}", name, LogSafety.describe(e));
        }
        owned.values().forEach(p -> abandon(p, "stopped"));
        owned.clear();
        order.clear();
        ThreadPoolExecutor e = executor;
        if (e != null) {
            e.shutdown();
            try {
                if (!e.awaitTermination(settings.stopBound().multipliedBy(2).toNanos(), TimeUnit.NANOSECONDS)) {
                    e.shutdownNow();
                    LOG.error("{}: {} database task(s) still running after the stop bound; reported to the worker",
                            name, e.getActiveCount());
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
        }
        busy.clear();
    }
}
