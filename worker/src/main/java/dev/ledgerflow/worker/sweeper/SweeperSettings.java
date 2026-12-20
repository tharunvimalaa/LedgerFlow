package dev.ledgerflow.worker.sweeper;

import dev.ledgerflow.persistence.RecoverySweep;
import java.time.Duration;
import java.util.Objects;

/**
 * Bounds of the recovery sweeper (Stage 2C.1, ADR-0016). Every value is validated; nothing is unbounded.
 *
 * @param interval        wait after a pass that left no listed work (or after a pass skipped because another sweeper
 *                        holds the lock): the normal cadence, and how often failed payments are retried
 * @param backlogDelay    wait after a pass that stopped at a bound with work remaining; at most {@code interval}.
 *                        Never zero, so even a large backlog is not a busy loop
 * @param backoffBase     first wait after a pass that failed as a whole (database unreachable, ...); doubles per
 *                        consecutive failed pass
 * @param backoffMax      longest such wait
 * @param shutdownTimeout bound for each step of {@code close} (stop request, then aborting database connections)
 * @param limits          one pass: tenants per pass, payments per tenant per round, rounds, reported failures
 */
public record SweeperSettings(Duration interval, Duration backlogDelay, Duration backoffBase, Duration backoffMax,
                              Duration shutdownTimeout, RecoverySweep.Limits limits) {

    public SweeperSettings {
        between("interval", interval, Duration.ofMillis(100), Duration.ofHours(1));
        between("backlogDelay", backlogDelay, Duration.ofMillis(10), interval);
        between("backoffBase", backoffBase, Duration.ofMillis(10), Duration.ofMinutes(1));
        between("backoffMax", backoffMax, backoffBase, Duration.ofHours(1));
        between("shutdownTimeout", shutdownTimeout, Duration.ofMillis(100), Duration.ofMinutes(2));
        Objects.requireNonNull(limits, "limits");
    }

    public static SweeperSettings defaults() {
        return new SweeperSettings(Duration.ofSeconds(5), Duration.ofMillis(200), Duration.ofSeconds(1),
                Duration.ofSeconds(60), Duration.ofSeconds(10), RecoverySweep.Limits.defaults());
    }

    /** Wait after the {@code failures}-th consecutive failed pass: {@code min(base x 2^(failures-1), max)}. */
    Duration backoff(int failures) {
        if (failures < 1) {
            return Duration.ZERO;
        }
        long base = backoffBase.toMillis();
        int shift = Math.min(failures - 1, 30);
        long millis = base > (Long.MAX_VALUE >> shift) ? Long.MAX_VALUE : base << shift;
        return Duration.ofMillis(Math.min(millis, backoffMax.toMillis()));
    }

    private static void between(String name, Duration d, Duration min, Duration max) {
        Objects.requireNonNull(d, name);
        if (d.compareTo(min) < 0 || d.compareTo(max) > 0) {
            throw new IllegalArgumentException(name + " must be between " + min + " and " + max);
        }
    }
}
