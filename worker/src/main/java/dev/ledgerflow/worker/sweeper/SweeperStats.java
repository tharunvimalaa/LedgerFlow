package dev.ledgerflow.worker.sweeper;

import dev.ledgerflow.persistence.RecoverySweep;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/** Counters of one sweeper process since it started (Stage 2C.1). Thread-safe; read at any time. */
public final class SweeperStats {

    final AtomicLong passes = new AtomicLong();
    final AtomicLong skippedPasses = new AtomicLong();
    final AtomicLong failedPasses = new AtomicLong();
    final AtomicLong examined = new AtomicLong();
    final AtomicLong evaluated = new AtomicLong();
    final AtomicLong paymentFailures = new AtomicLong();
    final AtomicReference<RecoverySweep.PassReport> last = new AtomicReference<>();

    /** Passes that ran (held the lock), whatever they found. */
    public long passes() {
        return passes.get();
    }

    /** Passes not run because another sweeper held the sweep lock. */
    public long skippedPasses() {
        return skippedPasses.get();
    }

    /** Passes that failed as a whole (for example the database was unreachable). */
    public long failedPasses() {
        return failedPasses.get();
    }

    public long examined() {
        return examined.get();
    }

    /** Payments whose evaluation committed. */
    public long evaluated() {
        return evaluated.get();
    }

    /** Individual payment failures (each payment counted once per pass that tried it). */
    public long paymentFailures() {
        return paymentFailures.get();
    }

    /** The most recent pass that ran; null before the first. */
    public RecoverySweep.PassReport lastPass() {
        return last.get();
    }

    void record(RecoverySweep.PassReport r) {
        passes.incrementAndGet();
        examined.addAndGet(r.examined());
        evaluated.addAndGet(r.evaluated());
        paymentFailures.addAndGet(r.failures());
        last.set(r);
    }

    @Override
    public String toString() {
        return "passes=" + passes() + " skipped=" + skippedPasses() + " failed_passes=" + failedPasses()
                + " examined=" + examined() + " evaluated=" + evaluated() + " payment_failures=" + paymentFailures();
    }
}
