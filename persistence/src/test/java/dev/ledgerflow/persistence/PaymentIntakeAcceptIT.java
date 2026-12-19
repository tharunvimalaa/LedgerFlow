package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.payment.Payment;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.domain.payment.ReconciliationState;
import dev.ledgerflow.domain.reconciliation.ReconciliationOutcome;
import dev.ledgerflow.persistence.IngestionResult.Outcome;
import dev.ledgerflow.persistence.ReconciliationFaults.Point;
import dev.ledgerflow.persistence.ReconciliationService.FailureKind;
import java.time.Clock;
import org.junit.jupiter.api.Test;

/**
 * {@link PaymentIntake#accept}: the API's entry point. Unlike {@code receive}, a reconciliation
 * failure after the ingestion commit is returned as data next to the durable ingestion result,
 * never thrown, so a caller cannot mistake it for a rolled-back ingestion.
 */
class PaymentIntakeAcceptIT extends ReconciliationTestSupport {

    @Test
    void aReconciliationFailureIsReturnedWithTheCommittedIngestion() {
        TenantId t = tenant();
        issue(t, "inv-1", 10_000);
        PaymentIntake failing = new PaymentIntake(TXM, JDBC, Clock.systemUTC(), crashAt(Point.LOCKS_HELD));
        PaymentSubmission sub = paymentSub(t, "pay-1", INV, 10_000);

        PaymentIntake.Acceptance accepted = failing.accept(sub);

        assertThat(accepted.ingestion().outcome()).isEqualTo(Outcome.ACCEPTED);
        assertThat(accepted.reconciliationAttempted()).isTrue();
        assertThat(accepted.reconciliation()).isNull();
        assertThat(accepted.reconciliationFailure()).isNotNull();
        assertThat(accepted.reconciliationFailure().kind()).isEqualTo(FailureKind.UNEXPECTED);
        assertThat(accepted.reconciliationFailure().paymentId()).isEqualTo(accepted.ingestion().paymentId());
        // Ingestion is durable; reconciliation left nothing behind.
        Payment payment = payments.findById(t, accepted.ingestion().paymentId()).orElseThrow();
        assertThat(payment.reconciliationState()).isEqualTo(ReconciliationState.PENDING_EVALUATION);
        assertThat(journals(t, "PAYMENT_RECEIVED")).isEqualTo(1);
        assertThat(count("allocations", t)).isZero();

        // The same submission through a healthy intake replays the ingestion and reconciles once.
        PaymentIntake.Acceptance replay = intake.accept(sub);
        assertThat(replay.ingestion().replayed()).isTrue();
        assertThat(replay.reconciliationFailure()).isNull();
        assertThat(replay.reconciliation()).isInstanceOf(ReconciliationOutcome.Matched.class);
        assertThat(journals(t, "PAYMENT_RECEIVED")).isEqualTo(1);
        assertThat(count("allocations", t)).isEqualTo(1);
    }

    @Test
    void conflictsAreNeverReconciled() {
        TenantId t = tenant();
        issue(t, "inv-1", 10_000);
        PaymentSubmission original = paymentSub(t, "pay-1", INV, 10_000);
        intake.accept(original);

        PaymentIntake.Acceptance otherAmount = intake.accept(paymentSub(t, "pay-1", INV, 9_999).withEventId("evt-other"));
        assertThat(otherAmount.ingestion().outcome()).isEqualTo(Outcome.PAYMENT_CONFLICT);
        assertThat(otherAmount.reconciliationAttempted()).isFalse();
        assertThat(otherAmount.reconciliation()).isNull();
        assertThat(otherAmount.reconciliationFailure()).isNull();

        PaymentIntake.Acceptance reusedEvent = intake.accept(paymentSub(t, "pay-2", INV, 1).withEventId(original.eventId()));
        assertThat(reusedEvent.ingestion().outcome()).isEqualTo(Outcome.EVENT_CONFLICT);
        assertThat(reusedEvent.reconciliationAttempted()).isFalse();
    }

    @Test
    void aFailedIngestionStillThrowsBecauseNothingWasAccepted() {
        TenantId missing = TenantId.of("no-such-tenant-" + System.nanoTime());
        assertThatThrownBy(() -> intake.accept(paymentSub(missing, "pay-1", INV, 100)))
                .isInstanceOf(RuntimeException.class);
    }

    @Test
    void theAcceptanceShapeIsValidated() {
        TenantId t = tenant();
        PaymentIntake.Acceptance ok = intake.accept(paymentSub(t, "pay-1", INV, 100));
        assertThatThrownBy(() -> new PaymentIntake.Acceptance(ok.ingestion(), ok.reconciliation(),
                ReconciliationService.Failure.of(t, ok.ingestion().paymentId(), new IllegalStateException("x"))))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
