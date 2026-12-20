package dev.ledgerflow.persistence;

import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.domain.reconciliation.ReconciliationOutcome;
import dev.ledgerflow.persistence.ReconciliationFaults.Point;
import java.time.Clock;
import java.util.Objects;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Ingests a payment event, then reconciles the payment, in two transactions (ADR-0007). The
 * approved 1C ingestion transaction is unchanged; matching never joins it. Between the two, the
 * payment is durably PENDING_EVALUATION. A crash there loses nothing: a redelivery of the event
 * (replayed or duplicate) reconciles it again, and so does {@link ReconciliationService#sweep}.
 * Conflicting deliveries never start reconciliation ({@link #mayReconcile}).
 */
public class PaymentIntake {

    private final PaymentIngestionService ingestion;
    private final ReconciliationService reconciliation;
    private final ReconciliationFaults faults;

    public PaymentIntake(PlatformTransactionManager transactions, JdbcClient jdbc, Clock clock) {
        this(transactions, jdbc, clock, NotificationMode.NONE);
    }

    /** With {@link NotificationMode#OUTBOX}, ingestion also writes its notification (reconciliation is unchanged). */
    public PaymentIntake(PlatformTransactionManager transactions, JdbcClient jdbc, Clock clock,
                         NotificationMode notifications) {
        this(transactions, jdbc, clock, ReconciliationFaults.NONE, notifications);
    }

    PaymentIntake(PlatformTransactionManager transactions, JdbcClient jdbc, Clock clock, ReconciliationFaults faults) {
        this(transactions, jdbc, clock, faults, NotificationMode.NONE);
    }

    PaymentIntake(PlatformTransactionManager transactions, JdbcClient jdbc, Clock clock, ReconciliationFaults faults,
                  NotificationMode notifications) {
        this.ingestion = new PaymentIngestionService(transactions, jdbc, clock, notifications);
        this.reconciliation = new ReconciliationService(transactions, jdbc, clock, faults);
        this.faults = Objects.requireNonNull(faults);
    }

    /** @param reconciliation outcome for the payment; null when the delivery may not reconcile it */
    public record Result(IngestionResult ingestion, ReconciliationOutcome reconciliation) {
        public Result {
            Objects.requireNonNull(ingestion, "ingestion");
        }
    }

    public Result receive(PaymentSubmission submission) {
        IngestionResult ingested = ingestion.ingest(submission);
        faults.at(Point.PAYMENT_INGESTED);
        if (!mayReconcile(ingested.outcome())) {
            return new Result(ingested, null);
        }
        // Idempotent: an already evaluated payment comes back Unchanged.
        return new Result(ingested, reconciliation.reconcile(submission.tenantId(), ingested.paymentId()));
    }

    /**
     * What happened to one delivery, with the two transactions reported separately (Stage 1E.1).
     * The ingestion result is durable and immutable once returned. Reconciliation either produced
     * an outcome, failed after the ingestion had already committed, or was not attempted.
     *
     * @param reconciliation        the outcome; null if not attempted or failed
     * @param reconciliationFailure why reconciliation failed; null unless it did. The payment keeps
     *                              its durable pending state, so a redelivery or the sweep recovers it.
     */
    public record Acceptance(IngestionResult ingestion, ReconciliationOutcome reconciliation,
                             ReconciliationService.Failure reconciliationFailure) {
        public Acceptance {
            Objects.requireNonNull(ingestion, "ingestion");
            if (reconciliation != null && reconciliationFailure != null) {
                throw new IllegalArgumentException("reconciliation either has an outcome or a failure");
            }
            if (!mayReconcile(ingestion.outcome()) && (reconciliation != null || reconciliationFailure != null)) {
                throw new IllegalArgumentException(ingestion.outcome() + " never starts reconciliation");
            }
        }

        public boolean reconciliationAttempted() {
            return mayReconcile(ingestion.outcome());
        }
    }

    /**
     * Like {@link #receive}, for callers that must report a committed ingestion truthfully even
     * when the reconciliation that follows it fails (the HTTP API). An exception from the
     * ingestion transaction still propagates: nothing of it was committed. An exception from the
     * reconciliation transaction does not: the ingestion is already durable, so it is returned
     * with the failure, classified exactly as the sweep classifies it.
     */
    public Acceptance accept(PaymentSubmission submission) {
        IngestionResult ingested = ingestion.ingest(submission);
        faults.at(Point.PAYMENT_INGESTED);
        if (!mayReconcile(ingested.outcome())) {
            return new Acceptance(ingested, null, null);
        }
        try {
            return new Acceptance(ingested, reconciliation.reconcile(submission.tenantId(), ingested.paymentId()), null);
        } catch (RuntimeException e) {
            return new Acceptance(ingested, null,
                    ReconciliationService.Failure.of(submission.tenantId(), ingested.paymentId(), e));
        }
    }

    /**
     * Only a delivery that legitimately represents the payment may trigger its reconciliation: the
     * accepted delivery (new or replayed) and a duplicate with identical business fields. A
     * conflicting delivery never does, even though it names an existing payment: its content was
     * rejected. The original payment is still recovered by its own redelivery or by the sweep.
     */
    static boolean mayReconcile(IngestionResult.Outcome outcome) {
        return switch (outcome) {
            case ACCEPTED, DUPLICATE_PAYMENT -> true;
            case PAYMENT_CONFLICT, EVENT_CONFLICT -> false;
        };
    }
}
