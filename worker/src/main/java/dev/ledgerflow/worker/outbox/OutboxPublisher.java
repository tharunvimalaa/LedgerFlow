package dev.ledgerflow.worker.outbox;

import dev.ledgerflow.persistence.OutboxRepository;
import dev.ledgerflow.persistence.OutboxRepository.Claim;
import dev.ledgerflow.worker.outbox.PublisherFaults.Point;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import dev.ledgerflow.events.LedgerTopics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Publishes outbox rows to Kafka (Stage 2B, ADR-0014). At least once, never at most once.
 *
 * <p>One batch: (1) claim up to {@code batchSize} due rows in one short statement (SKIP LOCKED, a fresh token per
 * row, database-time expiry); (2) send them with no database transaction open; (3) for each row, once Kafka has
 * acknowledged it ({@code acks=all}), mark it published <i>if its token still matches</i>; if the send failed,
 * timed out or its outcome is unknown, give the row back with a bounded backoff. A row is never dropped.
 *
 * <p>Crash windows. After the claim and before the send: the row stays leased until expiry, then any publisher
 * takes it. After the acknowledgment and before the mark: the row is published again after expiry, with the same
 * {@code event_id} and the same bytes (the payload is stored, not rebuilt); consumers de-duplicate. A publisher
 * whose lease was taken over can neither mark nor release the row (the token differs).
 *
 * <p>Concurrency: one thread per publisher ({@link #start()}); several publishers, in one process or many, share
 * the table safely. A Kafka acknowledgment from one broker is not durable storage: see ADR-0014.
 *
 * <p>Logs and {@code last_error} carry event ids, attempt counts and a one-line, redacted reason
 * ({@link LogSafety}); never a payload and never credentials.
 */
public final class OutboxPublisher implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(OutboxPublisher.class);

    /** What one batch did. {@code lost}: the lease had been taken over, so this publisher changed nothing. */
    public record BatchReport(int claimed, int published, int retried, int lost, int unrecorded) {
        public static final BatchReport EMPTY = new BatchReport(0, 0, 0, 0, 0);
    }

    /** Totals since construction. */
    public record Stats(long batches, long published, long retried, long lost, long unrecorded, long failedBatches) {
    }

    /**
     * Observation hooks (Stage 3D.0, ADR-0027). Called from the publishing thread, never with a lock held; a hook that
     * throws is ignored, so observing can never stop or slow publishing beyond its own (non-blocking) work.
     */
    public interface Observer {
        /** The loop went round once (also when idle). */
        void beat();

        /**
         * One round finished. {@code outcome}: {@code empty} (nothing was due), {@code worked} (claimed rows) or
         * {@code failed} (the claim itself failed). {@code nanos} is the wall time of the round, ending when its last
         * row's database bookkeeping returned: it is publish latency, not end-to-end delivery latency.
         */
        void round(String outcome, long nanos);
    }

    private static final Observer NO_OBSERVER = new Observer() {
        @Override
        public void beat() {
        }

        @Override
        public void round(String outcome, long nanos) {
        }
    };

    private volatile Observer observer = NO_OBSERVER;

    /** Installs the observation hooks; {@code null} removes them. */
    public void observe(Observer next) {
        this.observer = next == null ? NO_OBSERVER : next;
    }

    private void safely(Runnable hook) {
        try {
            hook.run();
        } catch (RuntimeException ignored) {
            // observing must not affect publishing
        }
    }

    private final OutboxRepository outbox;
    private final Producer<byte[], byte[]> producer;
    private final PublisherSettings settings;
    private final PublisherFaults faults;
    private final String name;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition wake = lock.newCondition();
    private volatile boolean running;
    private Thread thread;
    private boolean closed;

    private final AtomicLong batches = new AtomicLong();
    private final AtomicLong published = new AtomicLong();
    private final AtomicLong retried = new AtomicLong();
    private final AtomicLong lost = new AtomicLong();
    private final AtomicLong unrecorded = new AtomicLong();
    private final AtomicLong failedBatches = new AtomicLong();

    /** Takes ownership of {@code producer}: {@link #close()} closes it. */
    public OutboxPublisher(String name, OutboxRepository outbox, Producer<byte[], byte[]> producer,
                           PublisherSettings settings) {
        this(name, outbox, producer, settings, PublisherFaults.NONE);
    }

    OutboxPublisher(String name, OutboxRepository outbox, Producer<byte[], byte[]> producer,
                    PublisherSettings settings, PublisherFaults faults) {
        this.name = Objects.requireNonNull(name);
        this.outbox = Objects.requireNonNull(outbox);
        this.producer = Objects.requireNonNull(producer);
        this.settings = Objects.requireNonNull(settings);
        this.faults = Objects.requireNonNull(faults);
    }

    private record InFlight(Claim claim, Future<RecordMetadata> ack, Throwable sendFailure) {
    }

    /**
     * Claims, publishes and records one batch, synchronously. Database or broker failures of single rows are
     * handled here (retry later); only a failed claim, or a simulated crash in tests, throws.
     */
    public BatchReport publishBatch() {
        List<Claim> claims = outbox.claim(settings.batchSize(), settings.lease());
        if (claims.isEmpty()) {
            batches.incrementAndGet();
            return BatchReport.EMPTY;
        }
        // Local deadline, conservative: the database set the expiry before this line ran.
        long deadline = System.nanoTime() + settings.lease().minus(settings.leaseMargin()).toNanos();
        faults.at(Point.CLAIMED, claims.getFirst());

        List<InFlight> inFlight = new ArrayList<>(claims.size());
        for (Claim claim : claims) {
            if (System.nanoTime() - deadline >= 0) {
                inFlight.add(new InFlight(claim, null, new TimeoutException("lease deadline reached before sending")));
                continue;
            }
            try {
                inFlight.add(new InFlight(claim, producer.send(new ProducerRecord<>(claim.topic(), null,
                        claim.partitionKey().getBytes(StandardCharsets.UTF_8), claim.payload())), null));
            } catch (RuntimeException e) {          // metadata or buffer wait exceeded max.block.ms, interrupt, closed
                inFlight.add(new InFlight(claim, null, e));
            }
        }

        int ok = 0;
        int retry = 0;
        int gone = 0;
        int unknown = 0;
        for (InFlight f : inFlight) {
            RecordMetadata ack = null;
            Throwable failure = f.sendFailure();
            if (failure == null) {
                try {
                    ack = f.ack().get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                    if (!ack.hasOffset()) {
                        failure = new IllegalStateException("acknowledgment without an offset");
                    } else if (ack.partition() < 0 || ack.partition() >= LedgerTopics.PARTITIONS) {
                        failure = new IllegalStateException("acknowledged on partition " + ack.partition()
                                + ", not one of the " + LedgerTopics.PARTITIONS + " v1 partitions");
                    }
                } catch (ExecutionException e) {
                    failure = e.getCause();
                } catch (TimeoutException e) {
                    failure = new TimeoutException("no acknowledgment before the lease deadline (outcome unknown)");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    failure = e;
                }
            }
            Claim c = f.claim();
            if (failure == null) {
                RecordMetadata acked = ack;
                faults.at(Point.ACKNOWLEDGED, c);
                switch (record(() -> outbox.markPublished(c.eventId(), c.leaseToken(), acked.partition(), acked.offset()),
                        c, "mark published")) {
                    case DONE -> ok++;
                    case LEASE_LOST -> gone++;
                    case DB_FAILED -> unknown++;
                }
            } else {
                Duration delay = settings.backoff(c.attempts());
                String reason = describe(failure);
                switch (record(() -> outbox.release(c.eventId(), c.leaseToken(), delay, reason), c, "release")) {
                    case DONE -> retry++;
                    case LEASE_LOST -> gone++;
                    case DB_FAILED -> unknown++;
                }
                LOG.warn("{}: {} not published (attempt {}), retry in {}: {}", name, c.eventId(), c.attempts(), delay,
                        reason);
            }
        }
        batches.incrementAndGet();
        published.addAndGet(ok);
        retried.addAndGet(retry);
        lost.addAndGet(gone);
        unrecorded.addAndGet(unknown);
        return new BatchReport(claims.size(), ok, retry, gone, unknown);
    }

    private enum Recorded { DONE, LEASE_LOST, DB_FAILED }

    /** A database failure here leaves the row leased: it expires and is published again later. */
    private Recorded record(java.util.function.BooleanSupplier update, Claim c, String what) {
        try {
            if (update.getAsBoolean()) {
                return Recorded.DONE;
            }
            LOG.warn("{}: lease on {} was taken over; {} refused", name, c.eventId(), what);
            return Recorded.LEASE_LOST;
        } catch (RuntimeException e) {
            LOG.warn("{}: cannot {} {}; the lease will expire and the row be retried: {}", name, what, c.eventId(),
                    describe(e));
            return Recorded.DB_FAILED;
        }
    }

    static String describe(Throwable t) {
        return LogSafety.describe(t);
    }

    // ---- background loop -----------------------------------------------------------------------------------

    /** Starts one publishing thread. A publisher can be started once. */
    public void start() {
        lock.lock();
        try {
            if (closed || thread != null) {
                throw new IllegalStateException("publisher " + name + " was already started or closed");
            }
            running = true;
            thread = Thread.ofPlatform().name("outbox-publisher-" + name).start(this::loop);
        } finally {
            lock.unlock();
        }
    }

    private void loop() {
        int consecutiveFailures = 0;
        while (running) {
            safely(observer::beat);
            long started = System.nanoTime();
            try {
                BatchReport report = publishBatch();
                consecutiveFailures = 0;
                String outcome = report.claimed() == 0 ? "empty" : "worked";
                long took = System.nanoTime() - started;
                safely(() -> observer.round(outcome, took));
                if (report.claimed() < settings.batchSize()) {
                    pause(settings.idleDelay());
                }
            } catch (RuntimeException e) {
                long took = System.nanoTime() - started;
                safely(() -> observer.round("failed", took));
                failedBatches.incrementAndGet();
                consecutiveFailures++;
                Duration delay = settings.backoff(consecutiveFailures);
                LOG.warn("{}: batch failed, next try in {}: {}", name, delay, describe(e));
                pause(delay);
            }
        }
    }

    private void pause(Duration d) {
        long remaining = d.toNanos();
        lock.lock();
        try {
            while (running && remaining > 0) {
                remaining = wake.awaitNanos(remaining);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            running = false;
        } finally {
            lock.unlock();
        }
    }

    public Stats stats() {
        return new Stats(batches.get(), published.get(), retried.get(), lost.get(), unrecorded.get(),
                failedBatches.get());
    }

    /** True while the publishing thread exists and has not terminated. */
    public boolean isRunning() {
        Thread t = thread();
        return t != null && t.isAlive();
    }

    private Thread thread() {
        lock.lock();
        try {
            return thread;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Asks the thread to stop, waits up to {@code shutdownTimeout}, then interrupts it and waits once more.
     * Returns whether the thread has terminated. JDBC calls are not interruptible: a thread blocked in the
     * database ends when the operation's own timeout fires or its connection is aborted ({@link OutboxRelay}).
     * Does not close the producer.
     */
    boolean stop() {
        Thread t;
        lock.lock();
        try {
            running = false;
            wake.signalAll();
            t = thread;
        } finally {
            lock.unlock();
        }
        if (t == null) {
            return true;
        }
        try {
            if (!t.join(settings.shutdownTimeout())) {
                LOG.warn("{}: batch still running after {}; interrupting", name, settings.shutdownTimeout());
                t.interrupt();
                t.join(settings.shutdownTimeout());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return !t.isAlive();
    }

    /** Waits up to {@code max} for the thread to terminate; true if it has (or never started). */
    boolean awaitTermination(Duration max) {
        Thread t = thread();
        if (t == null) {
            return true;
        }
        try {
            return t.join(max);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return !t.isAlive();
        }
    }

    /**
     * Stops within a bounded time ({@link #stop()}), then closes the producer, waiting at most
     * {@code shutdownTimeout} for in-flight acknowledgments. Rows are never lost by stopping: unpublished rows
     * stay PENDING, given back or leased until expiry.
     *
     * @throws IllegalStateException if the publishing thread is still running afterwards: a shutdown is never
     *         reported as successful while the thread lives (calling close again re-checks)
     */
    @Override
    public void close() {
        boolean first;
        lock.lock();
        try {
            first = !closed;
            closed = true;
        } finally {
            lock.unlock();
        }
        boolean stopped = first ? stop() : awaitTermination(settings.shutdownTimeout());
        if (first) {
            producer.close(settings.shutdownTimeout());
        }
        if (!stopped && isRunning()) {
            throw new IllegalStateException("outbox publisher " + name + " did not stop: its thread is still running");
        }
    }
}
