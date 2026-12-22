package dev.ledgerflow.worker.reconciliation;

import dev.ledgerflow.persistence.NotificationProcessor;
import java.util.concurrent.atomic.AtomicLong;

/** Counters of one worker, shared by its consumer threads. */
public final class WorkerStats {

    /**
     * A consistent-enough copy for logs and tests. {@code commits} counts successful {@code commitSync} calls,
     * {@code commitFailures} failed ones (their offsets stay pending and are retried); {@code revoked} and
     * {@code lost} count partitions whose ownership ended, {@code identityUnavailable} attempts that could not
     * establish a topic's incarnation, {@code identityChanges} partitions found to be a new incarnation (or to carry
     * a committed offset of another one) and restarted from its beginning, {@code unstampedOffsets} committed
     * offsets without a stamp that were not trusted (replayed from the earliest retained offset), {@code halted}
     * partitions halted by an offset regression (ADR-0017). Scheduler (ADR-0018): {@code dispatched} records handed
     * to a database executor, {@code staleCompletions} completions that arrived for an ownership that had already
     * ended (discarded: they never move an offset), {@code abandoned} records left in flight when an ownership ended
     * or the consumer stopped, {@code pausedPolls} polls made with every assigned partition paused, and the high-water
     * marks of records held in memory ({@code maxBuffered}: buffered plus in flight) and of records in flight
     * ({@code maxInFlight}) of any one consumer; {@code refetched}: fetched records not retained because they would
     * have exceeded {@code maxBufferedRecords} (sought back, fetched again later; never acknowledged, never lost).
     * {@code parked}: results that were parked notifications (ADR-0019), newly or on redelivery; acknowledged, not
     * reconciled.
     */
    public record Snapshot(long polls, long completed, long alreadyComplete, long quarantined, long failures,
                           long commits, long commitFailures, long crashes, long revoked, long lost,
                           long identityUnavailable, long identityChanges, long unstampedOffsets, long halted,
                           long dispatched, long staleCompletions, long abandoned, long pausedPolls,
                           long maxBuffered, long maxInFlight, long refetched, long parked) {
    }

    /**
     * Observation hook (Stage 3D.0, ADR-0027): one call per notification handled by a database executor thread.
     * {@code result} is {@code completed}, {@code already_complete}, {@code quarantined}, {@code parked} or {@code
     * failed} (the handler threw: the record is retried, never acknowledged). {@code nanos} spans the whole call,
     * including the database transaction and its commit: when the call returned normally, the effect had committed.
     * It does not include time spent buffered before dispatch. A hook that throws is ignored.
     */
    public interface ProcessingObserver {
        void processed(String result, long nanos);
    }

    private volatile ProcessingObserver observer = (result, nanos) -> {
    };

    public void observe(ProcessingObserver next) {
        this.observer = next == null ? (result, nanos) -> {
        } : next;
    }

    void processed(NotificationProcessor.Result result, long nanos) {
        report(switch (result) {
            case NotificationProcessor.Completed _ -> "completed";
            case NotificationProcessor.AlreadyComplete _ -> "already_complete";
            case NotificationProcessor.Quarantined _ -> "quarantined";
            case NotificationProcessor.Parked _ -> "parked";
        }, nanos);
    }

    void report(String result, long nanos) {
        try {
            observer.processed(result, nanos);
        } catch (RuntimeException ignored) {
            // observing must not affect processing
        }
    }

    final AtomicLong polls = new AtomicLong();
    final AtomicLong completed = new AtomicLong();
    final AtomicLong alreadyComplete = new AtomicLong();
    final AtomicLong quarantined = new AtomicLong();
    final AtomicLong failures = new AtomicLong();
    final AtomicLong commits = new AtomicLong();
    final AtomicLong commitFailures = new AtomicLong();
    final AtomicLong crashes = new AtomicLong();
    final AtomicLong revoked = new AtomicLong();
    final AtomicLong lost = new AtomicLong();
    final AtomicLong identityUnavailable = new AtomicLong();
    final AtomicLong identityChanges = new AtomicLong();
    final AtomicLong unstampedOffsets = new AtomicLong();
    final AtomicLong halted = new AtomicLong();
    final AtomicLong dispatched = new AtomicLong();
    final AtomicLong staleCompletions = new AtomicLong();
    final AtomicLong abandoned = new AtomicLong();
    final AtomicLong pausedPolls = new AtomicLong();
    final AtomicLong maxBuffered = new AtomicLong();
    final AtomicLong maxInFlight = new AtomicLong();
    final AtomicLong refetched = new AtomicLong();
    final AtomicLong parked = new AtomicLong();

    void highWater(long buffered, long inFlight) {
        maxBuffered.accumulateAndGet(buffered, Math::max);
        maxInFlight.accumulateAndGet(inFlight, Math::max);
    }

    void record(NotificationProcessor.Result result) {
        switch (result) {
            case NotificationProcessor.Completed _ -> completed.incrementAndGet();
            case NotificationProcessor.AlreadyComplete _ -> alreadyComplete.incrementAndGet();
            case NotificationProcessor.Quarantined _ -> quarantined.incrementAndGet();
            case NotificationProcessor.Parked _ -> parked.incrementAndGet();
        }
    }

    public long failures() {
        return failures.get();
    }

    public Snapshot snapshot() {
        return new Snapshot(polls.get(), completed.get(), alreadyComplete.get(), quarantined.get(), failures.get(),
                commits.get(), commitFailures.get(), crashes.get(), revoked.get(), lost.get(),
                identityUnavailable.get(), identityChanges.get(), unstampedOffsets.get(), halted.get(),
                dispatched.get(), staleCompletions.get(), abandoned.get(), pausedPolls.get(), maxBuffered.get(),
                maxInFlight.get(), refetched.get(), parked.get());
    }

    @Override
    public String toString() {
        return snapshot().toString();
    }
}
