package dev.ledgerflow.persistence;

import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.util.Set;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionSystemException;

/**
 * Why one processing attempt of a notification failed (Stage 2E.0, ADR-0019). Contract violations and records that
 * do not match PostgreSQL are not failures: they are quarantined at once (ADR-0015) and never retried.
 *
 * <ul>
 *   <li>{@link #INFRASTRUCTURE}: the environment, not the record: connections, timeouts, lock, deadlock and
 *       serialisation failures (after the service's own bounded retries), privileges, resources, operator
 *       intervention, an unknown commit outcome. Retried in place for as long as it lasts; <b>never parked</b>
 *       (parking everything during an outage would be wrong, and is impossible while PostgreSQL is down).</li>
 *   <li>{@link #RECORD_NOT_FOUND}: the record the notification names is not in its tenant. Retried up to a durable
 *       budget, then quarantined {@code RECORD_NOT_FOUND} (ADR-0015: a published notification's record is
 *       committed before it, so a missing one is a forgery, another tenant's record, or another database).</li>
 *   <li>{@link #VERIFICATION_FAILED}: a failure, not environmental, before the notification was verified against
 *       PostgreSQL: while reading the record it names, comparing it, or writing its quarantine. Nothing about the
 *       notification is established (its event id is only a claim), so it is <b>never parked</b> and never taken as
 *       complete: retried in place, not acknowledged, like {@link #INFRASTRUCTURE}.</li>
 *   <li>{@link #WAKE_INCOMPLETE}: an invoice's wake-up did not finish: more payments wait than one attempt covers,
 *       or a waiting payment failed for a reason of its own. What was woken is committed. Parked after its budget;
 *       the rest stays AWAITING_INVOICE for the recovery sweeper (ADR-0016).</li>
 *   <li>{@link #PROCESSING_FAILED}: the record is genuine (verified) but its financial processing fails for a
 *       reason that retrying alone does not fix: an integrity or invariant violation, an unexpected error. This is
 *       legitimate but unsuccessful work, not corrupted data: it is parked, never quarantined, and the payment keeps
 *       its pending state in PostgreSQL.</li>
 * </ul>
 */
public enum FailureCategory {
    INFRASTRUCTURE(false),
    RECORD_NOT_FOUND(false),
    VERIFICATION_FAILED(false),
    WAKE_INCOMPLETE(true),
    PROCESSING_FAILED(true);

    /**
     * SQLSTATE classes and codes that describe the environment: connection exception (08), transaction rollback
     * (40: serialisation failure, deadlock, statement completion unknown), insufficient resources (53), operator
     * intervention (57: statement timeout, shutdown), system error (58).
     */
    private static final Set<String> ENVIRONMENT_CLASSES = Set.of("08", "40", "53", "57", "58");
    /** lock_not_available, insufficient_privilege, invalid_catalog_name, invalid_schema_name. */
    private static final Set<String> ENVIRONMENT_CODES = Set.of("55P03", "42501", "3D000", "3F000");

    private final boolean parkable;

    FailureCategory(boolean parkable) {
        this.parkable = parkable;
    }

    /** True if exhausting this category's budget parks the notification. */
    public boolean parkable() {
        return parkable;
    }

    /**
     * The category of a failure thrown by one processing attempt.
     *
     * @param verified whether the attempt had verified the notification against PostgreSQL before it failed: only
     *                 then can a failure be a business failure ({@link #WAKE_INCOMPLETE}, {@link #PROCESSING_FAILED})
     */
    static FailureCategory of(RuntimeException failure, boolean verified) {
        if (failure instanceof NotificationProcessor.RecordNotVisibleException) {
            return RECORD_NOT_FOUND;
        }
        if (failure instanceof NotificationProcessor.WakeIncompleteException wake && wake.environmental()) {
            return INFRASTRUCTURE;
        }
        if (environmental(failure)) {
            return INFRASTRUCTURE;
        }
        if (!verified) {
            return VERIFICATION_FAILED;
        }
        return failure instanceof NotificationProcessor.WakeIncompleteException ? WAKE_INCOMPLETE : PROCESSING_FAILED;
    }

    /** True if the failure is about the environment rather than the record (see {@link #INFRASTRUCTURE}). */
    static boolean environmental(Throwable failure) {
        if (TransientFailures.isRetryable(failure)) {
            return true;
        }
        for (Throwable t = failure; t != null; t = t.getCause()) {
            if (t instanceof TransientDataAccessException || t instanceof RecoverableDataAccessException
                    || t instanceof DataAccessResourceFailureException || t instanceof QueryTimeoutException
                    || t instanceof CannotCreateTransactionException || t instanceof TransactionSystemException
                    || t instanceof SQLTransientException || t instanceof SQLRecoverableException) {
                return true;
            }
            if (t instanceof SQLException sql && environmentalSqlState(sql.getSQLState())) {
                return true;
            }
            if (t.getCause() == t) {
                break;
            }
        }
        return false;
    }

    /** True for an SQLSTATE that describes the environment (null: no). */
    static boolean environmentalSqlState(String sqlState) {
        return sqlState != null && sqlState.length() == 5
                && (ENVIRONMENT_CLASSES.contains(sqlState.substring(0, 2)) || ENVIRONMENT_CODES.contains(sqlState));
    }
}
