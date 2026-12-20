package dev.ledgerflow.worker.recovery;

import dev.ledgerflow.persistence.NotificationProcessor;
import dev.ledgerflow.persistence.ParkedRecovery;
import dev.ledgerflow.persistence.ProcessedEventRepository;
import dev.ledgerflow.worker.reconciliation.ConsumerSettings;
import java.time.Duration;
import java.util.Objects;

/**
 * Bounds of the parked-notification recovery worker (Stage 2E.1, ADR-0020). Every value is validated.
 *
 * @param group           the consumer group whose parked notifications are recovered; markers are written in it
 * @param interval        wait after a pass that left nothing due
 * @param backlogDelay    wait after a pass that reached a bound (more may be due); never zero, at most interval
 * @param backoffBase     first wait after a pass that failed as a whole (database unreachable); doubles
 * @param backoffMax      longest such wait
 * @param shutdownTimeout bound for each step of {@code close}
 * @param recovery        one pass's batches, the lease, the business budget and the per-notification retry backoff
 * @param processing      wake-up bounds of a redriven invoice notification (its budgets are not used by recovery)
 */
public record RecoverySettings(String group, Duration interval, Duration backlogDelay, Duration backoffBase,
                               Duration backoffMax, Duration shutdownTimeout, ParkedRecovery.Limits recovery,
                               NotificationProcessor.Limits processing) {

    public RecoverySettings {
        ProcessedEventRepository.requireGroup(group);
        between("interval", interval, Duration.ofMillis(100), Duration.ofHours(1));
        between("backlogDelay", backlogDelay, Duration.ofMillis(10), interval);
        between("backoffBase", backoffBase, Duration.ofMillis(10), Duration.ofMinutes(1));
        between("backoffMax", backoffMax, backoffBase, Duration.ofHours(1));
        between("shutdownTimeout", shutdownTimeout, Duration.ofMillis(100), Duration.ofMinutes(2));
        Objects.requireNonNull(recovery, "recovery");
        Objects.requireNonNull(processing, "processing");
        if (recovery.lease().compareTo(shutdownTimeout) <= 0) {
            throw new IllegalArgumentException("the lease must outlast the shutdown timeout, or a stopping worker's "
                    + "last notification could be claimed by another while it still runs");
        }
    }

    public static RecoverySettings defaults() {
        return new RecoverySettings(ConsumerSettings.DEFAULT_GROUP, Duration.ofSeconds(5), Duration.ofMillis(200),
                Duration.ofSeconds(1), Duration.ofSeconds(60), Duration.ofSeconds(10), ParkedRecovery.Limits.defaults(),
                NotificationProcessor.Limits.defaults());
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
