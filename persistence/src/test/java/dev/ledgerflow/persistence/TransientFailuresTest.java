package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.SQLException;
import org.junit.jupiter.api.Test;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.UncategorizedSQLException;

class TransientFailuresTest {

    private static RuntimeException wrapped(String sqlState) {
        return new UncategorizedSQLException("task", "SELECT 1", new SQLException("boom", sqlState));
    }

    @Test
    void lockTimeoutDeadlockAndSerialisationFailuresAreRetryable() {
        assertThat(TransientFailures.isRetryable(wrapped("55P03"))).as("lock_timeout").isTrue();
        assertThat(TransientFailures.isRetryable(wrapped("40P01"))).as("deadlock").isTrue();
        assertThat(TransientFailures.isRetryable(wrapped("40001"))).as("serialization").isTrue();
        assertThat(TransientFailures.isRetryable(new CannotAcquireLockException("lock"))).isTrue();
    }

    @Test
    void integrityViolationsAndOtherErrorsAreNot() {
        assertThat(TransientFailures.isRetryable(wrapped("23505"))).as("unique violation").isFalse();
        assertThat(TransientFailures.isRetryable(wrapped("23514"))).as("check violation").isFalse();
        assertThat(TransientFailures.isRetryable(wrapped(null))).isFalse();
        assertThat(TransientFailures.isRetryable(new DataIntegrityViolationException("dup"))).isFalse();
        assertThat(TransientFailures.isRetryable(new IllegalStateException("bug"))).isFalse();
    }

    @Test
    void failuresAreClassifiedForTheBatchReport() {
        assertThat(TransientFailures.classify(wrapped("55P03"))).isEqualTo(ReconciliationService.FailureKind.RETRIES_EXHAUSTED);
        assertThat(TransientFailures.classify(wrapped("08006"))).isEqualTo(ReconciliationService.FailureKind.TRANSIENT_DATABASE_ERROR);
        assertThat(TransientFailures.classify(wrapped("23505"))).isEqualTo(ReconciliationService.FailureKind.INTEGRITY_VIOLATION);
        assertThat(TransientFailures.classify(new DataIntegrityViolationException("dup")))
                .isEqualTo(ReconciliationService.FailureKind.INTEGRITY_VIOLATION);
        assertThat(TransientFailures.classify(new IllegalStateException("bad state")))
                .isEqualTo(ReconciliationService.FailureKind.INVARIANT_VIOLATION);
        assertThat(TransientFailures.classify(new UnsupportedOperationException("?")))
                .isEqualTo(ReconciliationService.FailureKind.UNEXPECTED);
        assertThat(TransientFailures.sqlState(wrapped("55P03"))).isEqualTo("55P03");
        assertThat(TransientFailures.sqlState(new IllegalStateException("x"))).isNull();
    }

    @Test
    void retryabilityFollowsTheKind() {
        assertThat(ReconciliationService.FailureKind.RETRIES_EXHAUSTED.retryable()).isTrue();
        assertThat(ReconciliationService.FailureKind.TRANSIENT_DATABASE_ERROR.retryable()).isTrue();
        assertThat(ReconciliationService.FailureKind.INTEGRITY_VIOLATION.retryable()).isFalse();
        assertThat(ReconciliationService.FailureKind.INVARIANT_VIOLATION.retryable()).isFalse();
        assertThat(ReconciliationService.FailureKind.UNEXPECTED.retryable()).isFalse();
    }

    @Test
    void onlyLegitimateDeliveriesMayStartReconciliation() {
        assertThat(PaymentIntake.mayReconcile(IngestionResult.Outcome.ACCEPTED)).isTrue();
        assertThat(PaymentIntake.mayReconcile(IngestionResult.Outcome.DUPLICATE_PAYMENT)).isTrue();
        assertThat(PaymentIntake.mayReconcile(IngestionResult.Outcome.PAYMENT_CONFLICT)).isFalse();
        assertThat(PaymentIntake.mayReconcile(IngestionResult.Outcome.EVENT_CONFLICT)).isFalse();
    }
}
