package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import org.junit.jupiter.api.Test;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.jdbc.BadSqlGrammarException;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.jdbc.UncategorizedSQLException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionSystemException;

/** Stage 2E.0 (ADR-0019): which failures are about the environment, the record, or its processing. */
class FailureCategoryTest {

    private static RuntimeException sql(String sqlState) {
        return new UncategorizedSQLException("task", "SQL", new SQLException("reason", sqlState));
    }

    @Test
    void theEnvironmentIsInfrastructureAndNeverParkable() {
        for (RuntimeException e : new RuntimeException[] {
                sql("08006"), sql("08001"),                     // connection failure
                sql("57014"), sql("57P01"),                     // statement timeout, admin shutdown
                sql("53300"), sql("58030"),                     // too many connections, I/O error
                sql("40001"), sql("40P01"), sql("40003"),       // serialisation, deadlock, completion unknown
                sql("55P03"), sql("42501"),                     // lock timeout, insufficient privilege
                sql("3D000"), sql("3F000"),
                new CannotAcquireLockException("lock"),
                new CannotGetJdbcConnectionException("pool", new SQLTransientConnectionException("timeout")),
                new QueryTimeoutException("timeout"),
                new CannotCreateTransactionException("no connection"),
                new TransactionSystemException("commit outcome unknown"),
                new IllegalStateException("wrapped", new SQLTransientConnectionException("x"))}) {
            assertThat(FailureCategory.of(e, true)).as("%s", e).isEqualTo(FailureCategory.INFRASTRUCTURE);
            assertThat(FailureCategory.of(e, false)).as("%s before verification", e)
                    .isEqualTo(FailureCategory.INFRASTRUCTURE);
        }
        assertThat(FailureCategory.INFRASTRUCTURE.parkable()).isFalse();
    }

    @Test
    void legitimateButUnsuccessfulProcessingIsAProcessingFailureNotCorruption() {
        for (RuntimeException e : new RuntimeException[] {
                sql("23505"), sql("23514"), sql("P0001"), sql("42P01"), sql("22003"),
                new DataIntegrityViolationException("refused"),
                new BadSqlGrammarException("task", "SQL", new SQLException("syntax", "42601")),
                new IllegalStateException("invariant"), new IllegalArgumentException("invalid"),
                new UnsupportedOperationException("unexpected")}) {
            assertThat(FailureCategory.of(e, true)).as("%s", e).isEqualTo(FailureCategory.PROCESSING_FAILED);
        }
        assertThat(FailureCategory.PROCESSING_FAILED.parkable()).isTrue();
    }

    @Test
    void aFailureBeforeVerificationIsNeverABusinessFailure() {
        // Reading or comparing the stored record, or writing the quarantine of a forged message, failed: nothing about
        // the notification is established, so it is neither parkable nor taken as complete.
        for (RuntimeException e : new RuntimeException[] {
                sql("23514"), sql("P0001"), new DataIntegrityViolationException("quarantine refused"),
                new IllegalStateException("unexpected"),
                new NotificationProcessor.WakeIncompleteException("cannot happen unverified", false)}) {
            assertThat(FailureCategory.of(e, false)).as("%s", e).isEqualTo(FailureCategory.VERIFICATION_FAILED);
        }
        assertThat(FailureCategory.VERIFICATION_FAILED.parkable()).isFalse();
        assertThatThrownBy(() -> NotificationProcessor.Limits.defaults().budget(FailureCategory.VERIFICATION_FAILED))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void missingRecordsAndIncompleteWakeUpsHaveTheirOwnCategories() {
        assertThat(FailureCategory.of(new NotificationProcessor.RecordNotVisibleException("no record"), false))
                .isEqualTo(FailureCategory.RECORD_NOT_FOUND);
        assertThat(FailureCategory.RECORD_NOT_FOUND.parkable()).as("quarantined, never parked").isFalse();
        assertThat(FailureCategory.of(new NotificationProcessor.WakeIncompleteException("one failed", false), true))
                .isEqualTo(FailureCategory.WAKE_INCOMPLETE);
        assertThat(FailureCategory.of(new NotificationProcessor.WakeIncompleteException("locked", true), true))
                .as("a wake-up blocked only by the environment").isEqualTo(FailureCategory.INFRASTRUCTURE);
        assertThat(FailureCategory.WAKE_INCOMPLETE.parkable()).isTrue();
    }

    @Test
    void budgetsAreBoundedAndInfrastructureHasNone() {
        NotificationProcessor.Limits l = new NotificationProcessor.Limits(5, 100, 10);
        assertThat(l.wakeAttempts()).isEqualTo(NotificationProcessor.Limits.DEFAULT_WAKE_ATTEMPTS);
        assertThat(l.processingAttempts()).isEqualTo(NotificationProcessor.Limits.DEFAULT_PROCESSING_ATTEMPTS);
        assertThat(l.budget(FailureCategory.RECORD_NOT_FOUND)).isEqualTo(5);
        assertThatThrownBy(() -> l.budget(FailureCategory.INFRASTRUCTURE)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new NotificationProcessor.Limits(5, 100, 10, 0, 5)).hasMessageContaining("wakeAttempts");
        assertThatThrownBy(() -> new NotificationProcessor.Limits(5, 100, 10, 5, 101))
                .hasMessageContaining("processingAttempts");
    }
}
