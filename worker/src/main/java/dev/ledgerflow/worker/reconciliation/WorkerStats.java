package dev.ledgerflow.worker.reconciliation;

import dev.ledgerflow.persistence.NotificationProcessor;
import java.util.concurrent.atomic.AtomicLong;

/** Counters of one worker, shared by its consumer threads. */
public final class WorkerStats {

    /** A consistent-enough copy for logs and tests. */
    public record Snapshot(long polls, long completed, long alreadyComplete, long quarantined, long failures,
                           long commits, long commitFailures, long crashes) {
    }

    final AtomicLong polls = new AtomicLong();
    final AtomicLong completed = new AtomicLong();
    final AtomicLong alreadyComplete = new AtomicLong();
    final AtomicLong quarantined = new AtomicLong();
    final AtomicLong failures = new AtomicLong();
    final AtomicLong commits = new AtomicLong();
    final AtomicLong commitFailures = new AtomicLong();
    final AtomicLong crashes = new AtomicLong();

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
                commits.get(), commitFailures.get(), crashes.get());
    }

    @Override
    public String toString() {
        return snapshot().toString();
    }
}
