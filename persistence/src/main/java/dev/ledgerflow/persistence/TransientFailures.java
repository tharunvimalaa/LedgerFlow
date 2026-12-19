package dev.ledgerflow.persistence;

import java.sql.SQLException;
import java.util.Set;
import org.springframework.dao.ConcurrencyFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;

/**
 * Which failures a whole-transaction retry may fix (ADR-0007). Decided by PostgreSQL SQLState, not
 * only by Spring's exception type: Spring's default translation leaves {@code 55P03} (lock
 * timeout) as an {@code UncategorizedSQLException}.
 *
 * <p>{@link #classify} and {@link #sqlState} are public so that the HTTP API maps failures with
 * the same rules as the sweep (Stage 1E.1).
 */
public final class TransientFailures {

    /** lock_not_available (lock_timeout), deadlock_detected, serialization_failure. */
    private static final Set<String> RETRYABLE_SQL_STATES = Set.of("55P03", "40P01", "40001");

    private TransientFailures() {
    }

    static boolean isRetryable(Throwable failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t instanceof ConcurrencyFailureException) {
                return true;
            }
            if (t instanceof SQLException sql && sql.getSQLState() != null
                    && RETRYABLE_SQL_STATES.contains(sql.getSQLState())) {
                return true;
            }
            if (t.getCause() == t) {
                break;
            }
        }
        return false;
    }

    /** The first PostgreSQL SQLState in the cause chain, or null. */
    public static String sqlState(Throwable failure) {
        for (Throwable t = failure; t != null && t.getCause() != t; t = t.getCause()) {
            if (t instanceof SQLException sql && sql.getSQLState() != null) {
                return sql.getSQLState();
            }
        }
        return null;
    }

    /**
     * Classifies a failure that has already gone through the bounded retries: a still-retryable
     * one therefore means the retries were exhausted.
     */
    public static ReconciliationService.FailureKind classify(Throwable failure) {
        String state = sqlState(failure);
        if (isRetryable(failure)) {
            return ReconciliationService.FailureKind.RETRIES_EXHAUSTED;
        }
        if (failure instanceof TransientDataAccessException || failure instanceof RecoverableDataAccessException
                || (state != null && (state.startsWith("08") || state.startsWith("57P")))) {
            return ReconciliationService.FailureKind.TRANSIENT_DATABASE_ERROR;
        }
        if (failure instanceof DataIntegrityViolationException || (state != null && state.startsWith("23"))) {
            return ReconciliationService.FailureKind.INTEGRITY_VIOLATION;
        }
        if (failure instanceof IllegalStateException || failure instanceof IllegalArgumentException) {
            return ReconciliationService.FailureKind.INVARIANT_VIOLATION;
        }
        return ReconciliationService.FailureKind.UNEXPECTED;
    }

    static void backoff(int attempt) {
        try {
            Thread.sleep(10L * attempt);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while retrying", e);
        }
    }
}
