package dev.ledgerflow.persistence;

import java.util.Objects;

/**
 * A notification, after the fact, that a financial effect COMMITTED in this process (Stage 3D.0, ADR-0027). It exists
 * only so that an observer (a metrics counter) can count what this process committed. It is not part of any
 * financial decision:
 * <ul>
 *   <li>it is called after the transaction that produced the effect has returned (committed), never inside it, so a
 *       listener can neither delay a commit nor see an uncommitted effect;</li>
 *   <li>a listener that throws is ignored: observability must never fail or retry financial processing;</li>
 *   <li>a replay, a duplicate or an unchanged re-evaluation commits nothing and is not reported.</li>
 * </ul>
 * The listener is process-wide and installed once at start-up ({@link #install}); the default does nothing.
 *
 * <p><b>Best effort, by design.</b> The call is made after the commit, so it is not atomic with it: a process that
 * crashes (or is killed) after committing and before this call, or before Prometheus scrapes the counter, loses that
 * count for ever, and a counter also restarts from zero with its process. The counters are operational telemetry of what
 * this process saw commit, never a ledger. PostgreSQL is the only authoritative financial record; a metric total may
 * be lower than the database (never higher: nothing is counted before commit) and must never be used to compute,
 * check or correct money, balances or allocations.
 */
public final class CommittedEffects {

    /** A financial effect that commits its journal in the same transaction. */
    public enum Effect {
        /** An invoice issued, with its issuance journal. */
        INVOICE_ISSUED,
        /** A new payment accepted, with its receipt journal. */
        PAYMENT_RECEIVED,
        /** Money allocated to an invoice, with its allocation journal (reconciliation outcome Matched). */
        ALLOCATION
    }

    @FunctionalInterface
    public interface Listener {
        void committed(Effect effect);
    }

    private static volatile Listener listener = effect -> {
    };

    private CommittedEffects() {
    }

    /** Replaces the process-wide listener; pass {@code null} to restore the default (tests). */
    public static void install(Listener next) {
        listener = next == null ? effect -> {
        } : next;
    }

    /** Reports a committed effect. Never throws. */
    static void committed(Effect effect) {
        Objects.requireNonNull(effect, "effect");
        try {
            listener.committed(effect);
        } catch (RuntimeException ignored) {
            // observability must not affect financial processing
        }
    }
}
