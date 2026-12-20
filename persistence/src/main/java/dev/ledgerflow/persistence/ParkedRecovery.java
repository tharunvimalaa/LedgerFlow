package dev.ledgerflow.persistence;

import dev.ledgerflow.persistence.NotificationProcessor.Completed;
import dev.ledgerflow.persistence.NotificationProcessor.RedriveFailed;
import dev.ledgerflow.persistence.NotificationProcessor.RedriveOutcome;
import dev.ledgerflow.persistence.NotificationProcessor.RedriveRejected;
import dev.ledgerflow.persistence.NotificationProcessor.Redriven;
import dev.ledgerflow.persistence.RecoveryRepository.Claim;
import dev.ledgerflow.persistence.RecoveryRepository.Completion;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * One bounded pass of parked-notification recovery (Stage 2E.1, ADR-0020), Kafka-free:
 * <ol>
 *   <li>enrol parked notifications of the group that have no recovery yet (bounded);</li>
 *   <li>claim due recoveries and expired leases (bounded, {@code SKIP LOCKED}, a new token each); the claim
 *       commits;</li>
 *   <li>for each claim, with <b>no transaction open</b>: {@link NotificationProcessor#redrive} from the bytes stored
 *       in PostgreSQL (the same verification and financial code as a Kafka delivery);</li>
 *   <li>record the outcome under the lease token: RECOVERED only for a completed notification (V10 also requires its
 *       processed-event marker), a rejection to MANUAL_REVIEW, a business failure counted against the round's
 *       budget (then MANUAL_REVIEW), an infrastructure failure counted apart and never exhausting anything.</li>
 * </ol>
 *
 * <p>Nothing is published to Kafka, no offset is touched, no V9 row is written or removed. Any number of passes may
 * run at once, in any number of processes: claims never overlap while a lease is valid, and a stale worker's
 * conditional updates change nothing ({@code LEASE_LOST}). If the pass dies, or the outcome cannot be recorded
 * ({@code UNCERTAIN}), the lease simply expires and the next claim redrives again; a notification whose work had
 * committed is then found complete through its marker ({@link Completion#ALREADY_COMPLETE}), so a retry never
 * creates a second financial effect.
 */
public class ParkedRecovery {

    /**
     * Bounds of a pass and the retry policy.
     *
     * @param enrollBatch      parked notifications enrolled per pass
     * @param claimBatch       recoveries leased and processed per pass
     * @param lease            how long a claim is exclusive; must exceed the longest processing of one notification
     * @param businessAttempts business attempts per round before MANUAL_REVIEW (infrastructure attempts never count)
     * @param retryBase        delay after the first failure of a kind; doubles per further failure of that kind
     * @param retryMax         longest delay
     */
    public record Limits(int enrollBatch, int claimBatch, Duration lease, int businessAttempts, Duration retryBase,
                         Duration retryMax) {
        public Limits {
            between("enrollBatch", enrollBatch, 1, 1000);
            between("claimBatch", claimBatch, 1, 100);
            between("businessAttempts", businessAttempts, 1, 100);
            Objects.requireNonNull(lease, "lease");
            Objects.requireNonNull(retryBase, "retryBase");
            Objects.requireNonNull(retryMax, "retryMax");
            if (lease.compareTo(Duration.ofSeconds(1)) < 0 || lease.compareTo(RecoveryRepository.MAX_LEASE) > 0) {
                throw new IllegalArgumentException("lease must be between 1 s and " + RecoveryRepository.MAX_LEASE);
            }
            if (retryBase.compareTo(Duration.ofMillis(10)) < 0 || retryBase.compareTo(Duration.ofHours(1)) > 0) {
                throw new IllegalArgumentException("retryBase must be between 10 ms and 1 h");
            }
            if (retryMax.compareTo(retryBase) < 0 || retryMax.compareTo(RecoveryRepository.MAX_DELAY) > 0) {
                throw new IllegalArgumentException("retryMax must be between retryBase and "
                        + RecoveryRepository.MAX_DELAY);
            }
        }

        public static Limits defaults() {
            return new Limits(100, 10, Duration.ofMinutes(2), 5, Duration.ofSeconds(5), Duration.ofMinutes(30));
        }

        /** Delay after the {@code n}-th failure of one kind in a round: {@code min(base x 2^(n-1), max)}. */
        public Duration retryDelay(int n) {
            if (n < 1) {
                return retryBase;
            }
            long base = retryBase.toMillis();
            int shift = Math.min(n - 1, 30);
            long ms = base > (Long.MAX_VALUE >> shift) ? Long.MAX_VALUE : base << shift;
            return Duration.ofMillis(Math.min(ms, retryMax.toMillis()));
        }

        private static void between(String name, int v, int min, int max) {
            if (v < min || v > max) {
                throw new IllegalArgumentException(name + " must be between " + min + " and " + max);
            }
        }
    }

    /** What happened to one claimed recovery in a pass. */
    public enum ItemOutcome {
        /** Complete, and recorded RECOVERED. */
        RECOVERED,
        /** A business failure within the budget: scheduled again with backoff. */
        RETRY_SCHEDULED,
        /** An infrastructure failure: scheduled again with backoff; no budget used. */
        INFRASTRUCTURE_RETRY,
        /** The business budget of the round is used up: MANUAL_REVIEW. */
        EXHAUSTED,
        /** The stored notification no longer verifies: MANUAL_REVIEW. */
        REJECTED,
        /** Not attempted (the pass was asked to stop): given back. */
        RELEASED,
        /** Another worker holds the recovery now: this worker changed nothing. */
        LEASE_LOST,
        /** The outcome could not be recorded: the lease expires and the recovery is claimed again. */
        UNCERTAIN
    }

    /** One claimed recovery's result; {@code detail} is a fixed template (never payloads or driver text). */
    public record ItemReport(UUID failedRecordId, ItemOutcome outcome, String category, String detail) {
        public String toLogFields() {
            return "recovery=" + failedRecordId + " outcome=" + outcome + (category == null ? "" : " category=" + category)
                    + " detail=\"" + detail + "\"";
        }
    }

    /** One pass. {@code moreWork}: a bound was reached, so more may be due now. */
    public record PassReport(long pass, int enrolled, int claimed, Map<ItemOutcome, Integer> outcomes,
                             List<ItemReport> items, boolean moreWork, long elapsedMillis) {
        public int count(ItemOutcome outcome) {
            return outcomes.getOrDefault(outcome, 0);
        }

        public String toLogFields() {
            return "pass=" + pass + " enrolled=" + enrolled + " claimed=" + claimed + " outcomes=" + outcomes
                    + " more_work=" + moreWork + " elapsed_ms=" + elapsedMillis;
        }
    }

    /** Test hooks: an exception thrown here ends the pass like a crash at that point (the lease stays). */
    interface Faults {
        Faults NONE = new Faults() {
        };

        /** The claim committed; nothing processed yet. */
        default void afterClaim(Claim claim) {
        }

        /** The redrive returned (its financial work, if any, committed); the outcome is not recorded yet. */
        default void afterProcessing(Claim claim, RedriveOutcome outcome) {
        }
    }

    private final NotificationProcessor processor;
    private final RecoveryRepository recoveries;
    private final Limits limits;
    private final Faults faults;
    private final AtomicLong passes = new AtomicLong();

    public ParkedRecovery(NotificationProcessor processor, JdbcClient jdbc, Limits limits) {
        this(processor, jdbc, limits, Faults.NONE);
    }

    ParkedRecovery(NotificationProcessor processor, JdbcClient jdbc, Limits limits, Faults faults) {
        this.processor = Objects.requireNonNull(processor, "processor");
        this.recoveries = new RecoveryRepository(Objects.requireNonNull(jdbc, "jdbc"));
        this.limits = Objects.requireNonNull(limits, "limits");
        this.faults = Objects.requireNonNull(faults, "faults");
    }

    public String group() {
        return processor.group();
    }

    public Limits limits() {
        return limits;
    }

    /**
     * One pass as {@code owner} (the lease owner and actor in the history): enrols, then claims and processes at most
     * {@code claimBatch} recoveries <b>one at a time</b>. Each recovery is claimed just before it is processed, so no
     * lease waits in a queue behind slow work: a lease that expired before its holder reached it could otherwise be
     * taken over by another worker and then still be processed by this one. Before processing starts, the lease is
     * checked again against the database clock; one that expired or was replaced in that short window is not
     * attempted ({@link ItemOutcome#LEASE_LOST}). A lease that expires <i>during</i> processing can still lead to
     * overlapping attempts by two workers; the financial effect stays exactly once (Stage 1 keys and locks, the
     * processed-event marker), and the slower worker's result write is fenced out by its token.
     *
     * <p>{@code keepGoing} is checked before each claim, and again after it: a stop requested between the claim and
     * the processing gives the claim back unattempted ({@link ItemOutcome#RELEASED}). A failure to enrol or claim (the
     * database is unavailable) is thrown: this pass holds no lease it has not reported.
     */
    public PassReport runPass(String owner, BooleanSupplier keepGoing) {
        RecoveryRepository.actor(owner);
        Objects.requireNonNull(keepGoing, "keepGoing");
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("a recovery pass owns its transactions; do not call it inside another");
        }
        long started = System.nanoTime();
        long pass = passes.incrementAndGet();
        int enrolled = recoveries.enroll(group(), limits.enrollBatch());
        List<ItemReport> items = new ArrayList<>();
        int claimed = 0;
        while (claimed < limits.claimBatch() && keepGoing.getAsBoolean()) {
            List<Claim> next = recoveries.claim(group(), 1, limits.lease(), owner);
            if (next.isEmpty()) {
                break;
            }
            claimed++;
            Claim claim = next.getFirst();
            faults.afterClaim(claim);
            if (!keepGoing.getAsBoolean()) {
                items.add(release(claim, owner));
                break;
            }
            if (!recoveries.holds(claim.id(), claim.token())) {
                items.add(new ItemReport(claim.id(), ItemOutcome.LEASE_LOST, null,
                        "the lease expired or was taken over before processing started; not attempted"));
                continue;
            }
            RedriveOutcome outcome = processor.redrive(claim.parked());
            faults.afterProcessing(claim, outcome);
            items.add(record(claim, outcome, owner));
        }
        Map<ItemOutcome, Integer> counts = new TreeMap<>();
        items.forEach(i -> counts.merge(i.outcome(), 1, Integer::sum));
        boolean more = claimed == limits.claimBatch() || enrolled == limits.enrollBatch();
        return new PassReport(pass, enrolled, claimed, counts, List.copyOf(items), more,
                (System.nanoTime() - started) / 1_000_000);
    }

    private ItemReport release(Claim claim, String owner) {
        try {
            boolean ok = recoveries.release(claim.id(), claim.token(), owner);
            return new ItemReport(claim.id(), ok ? ItemOutcome.RELEASED : ItemOutcome.LEASE_LOST, null,
                    ok ? "released unattempted" : "the lease was taken over");
        } catch (RuntimeException e) {
            return new ItemReport(claim.id(), ItemOutcome.UNCERTAIN, null, "release not recorded: " + describe(e));
        }
    }

    /** Records the outcome under the claim's token. Never thrown: a failed write is UNCERTAIN (the lease expires). */
    private ItemReport record(Claim claim, RedriveOutcome outcome, String owner) {
        RecoveryRepository.State s = claim.state();
        try {
            return switch (outcome) {
                case Redriven r -> {
                    Completion completion = r.result() instanceof Completed ? Completion.PROCESSED
                            : Completion.ALREADY_COMPLETE;
                    String detail = r.result() instanceof Completed c ? "recovered by redrive: " + c.outcome()
                            : "already complete: a processed-event marker exists in the group";
                    yield written(claim, recoveries.complete(claim.id(), claim.token(), completion, owner, detail),
                            ItemOutcome.RECOVERED, null, detail);
                }
                case RedriveRejected r -> {
                    String detail = "rejected " + r.reason() + ": " + r.detail();
                    yield written(claim, recoveries.reject(claim.id(), claim.token(), detail, owner),
                            ItemOutcome.REJECTED, "REJECTED", detail);
                }
                case RedriveFailed f when f.category() == FailureCategory.INFRASTRUCTURE -> {
                    Duration delay = limits.retryDelay(s.infrastructureAttempts() + 1);
                    yield written(claim, recoveries.fail(claim.id(), claim.token(), f.category(), f.sqlState(),
                            f.detail(), delay, owner), ItemOutcome.INFRASTRUCTURE_RETRY, f.category().name(), f.detail());
                }
                case RedriveFailed f -> {
                    int n = s.businessAttempts() + 1;
                    if (n >= limits.businessAttempts()) {
                        String detail = "budget of " + limits.businessAttempts() + " used in round " + s.budgetRound()
                                + "; last: " + f.detail();
                        yield written(claim, recoveries.exhaust(claim.id(), claim.token(), f.category(), f.sqlState(),
                                detail, owner), ItemOutcome.EXHAUSTED, f.category().name(), detail);
                    }
                    yield written(claim, recoveries.fail(claim.id(), claim.token(), f.category(), f.sqlState(),
                            f.detail(), limits.retryDelay(n), owner), ItemOutcome.RETRY_SCHEDULED, f.category().name(),
                            f.detail());
                }
            };
        } catch (RuntimeException e) {
            return new ItemReport(claim.id(), ItemOutcome.UNCERTAIN, category(outcome),
                    "outcome not recorded (the lease will expire): " + describe(e));
        }
    }

    private static ItemReport written(Claim claim, boolean ok, ItemOutcome outcome, String category, String detail) {
        return ok ? new ItemReport(claim.id(), outcome, category, detail)
                : new ItemReport(claim.id(), ItemOutcome.LEASE_LOST, category, "the lease was taken over; "
                        + "nothing recorded by this worker");
    }

    private static String category(RedriveOutcome outcome) {
        return outcome instanceof RedriveFailed f ? f.category().name()
                : outcome instanceof RedriveRejected ? "REJECTED" : null;
    }

    /** The exception's type and SQLSTATE only: never its message (driver text can carry row data). */
    static String describe(RuntimeException e) {
        String state = TransientFailures.sqlState(e);
        return e.getClass().getSimpleName() + (state == null ? "" : ", sqlState " + state);
    }
}
