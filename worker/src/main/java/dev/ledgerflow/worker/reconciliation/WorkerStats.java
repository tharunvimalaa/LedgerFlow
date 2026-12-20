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
     * partitions halted by an offset regression (ADR-0017).
     */
    public record Snapshot(long polls, long completed, long alreadyComplete, long quarantined, long failures,
                           long commits, long commitFailures, long crashes, long revoked, long lost,
                           long identityUnavailable, long identityChanges, long unstampedOffsets, long halted) {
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

    void record(NotificationProcessor.Result result) {
        switch (result) {
            case NotificationProcessor.Completed _ -> completed.incrementAndGet();
            case NotificationProcessor.AlreadyComplete _ -> alreadyComplete.incrementAndGet();
            case NotificationProcessor.Quarantined _ -> quarantined.incrementAndGet();
        }
    }

    public long failures() {
        return failures.get();
    }

    public Snapshot snapshot() {
        return new Snapshot(polls.get(), completed.get(), alreadyComplete.get(), quarantined.get(), failures.get(),
                commits.get(), commitFailures.get(), crashes.get(), revoked.get(), lost.get(),
                identityUnavailable.get(), identityChanges.get(), unstampedOffsets.get(), halted.get());
    }

    @Override
    public String toString() {
        return snapshot().toString();
    }
}
