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
 *
 * <p>With {@link ProcessingMode#ASYNCHRONOUS} (Stage 2C.1, ADR-0016) only the ingestion transaction runs: the
 * delivery, its receipt journal and its outbox notification commit together, and reconciliation is
 * <em>deferred</em> to the Kafka reconciliation worker and the recovery sweeper. The payment stays durably
 * PENDING_EVALUATION until one of them evaluates it; nothing in the request depends on Kafka.
 */
public class PaymentIntake {

    private final PaymentIngestionService ingestion;
    private final ReconciliationService reconciliation;
    private final ReconciliationFaults faults;
    private final ProcessingMode processing;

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
        this(transactions, jdbc, clock, faults, notifications, ProcessingMode.SYNCHRONOUS);
    }

    /**
     * Explicit processing mode (Stage 2C.1).
     *
     * @throws IllegalStateException for {@link ProcessingMode#ASYNCHRONOUS} without {@link NotificationMode#OUTBOX}
     */
    public PaymentIntake(PlatformTransactionManager transactions, JdbcClient jdbc, Clock clock,
                         NotificationMode notifications, ProcessingMode processing) {
        this(transactions, jdbc, clock, ReconciliationFaults.NONE, notifications, processing);
    }

    PaymentIntake(PlatformTransactionManager transactions, JdbcClient jdbc, Clock clock, ReconciliationFaults faults,
                  NotificationMode notifications, ProcessingMode processing) {
        ProcessingMode.requireCompatible(processing, notifications);
        this.ingestion = new PaymentIngestionService(transactions, jdbc, clock, notifications);
        this.reconciliation = new ReconciliationService(transactions, jdbc, clock, faults);
        this.faults = Objects.requireNonNull(faults);
        this.processing = processing;
    }

    public ProcessingMode processing() {
        return processing;
    }

    /**
     * @param reconciliation outcome for the payment; null when the delivery may not reconcile it, or when
     *                       reconciliation was deferred ({@code deferred})
     * @param deferred       asynchronous processing: this call did not reconcile; the worker or sweeper will
     */
    public record Result(IngestionResult ingestion, ReconciliationOutcome reconciliation, boolean deferred) {
        public Result {
            Objects.requireNonNull(ingestion, "ingestion");
            if (deferred && (reconciliation != null || !mayReconcile(ingestion.outcome()))) {
                throw new IllegalArgumentException("only an eligible delivery without an outcome can be deferred");
            }
        }

        public Result(IngestionResult ingestion, ReconciliationOutcome reconciliation) {
            this(ingestion, reconciliation, false);
        }
    }

    public Result receive(PaymentSubmission submission) {
        IngestionResult ingested = ingestion.ingest(submission);
        faults.at(Point.PAYMENT_INGESTED);
        if (!mayReconcile(ingested.outcome())) {
            return new Result(ingested, null);
        }
        if (processing == ProcessingMode.ASYNCHRONOUS) {
            return new Result(ingested, null, true);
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
     * @param deferred              asynchronous processing (Stage 2C.1): this call did not reconcile, and says
     *                              nothing about the payment's state; the worker or the sweeper evaluates it
     */
    public record Acceptance(IngestionResult ingestion, ReconciliationOutcome reconciliation,
                             ReconciliationService.Failure reconciliationFailure, boolean deferred) {
        public Acceptance {
            Objects.requireNonNull(ingestion, "ingestion");
            if (reconciliation != null && reconciliationFailure != null) {
                throw new IllegalArgumentException("reconciliation either has an outcome or a failure");
            }
            if (!mayReconcile(ingestion.outcome()) && (reconciliation != null || reconciliationFailure != null)) {
                throw new IllegalArgumentException(ingestion.outcome() + " never starts reconciliation");
            }
            if (deferred && (!mayReconcile(ingestion.outcome()) || reconciliation != null
                    || reconciliationFailure != null)) {
                throw new IllegalArgumentException("only an eligible delivery without an outcome or failure is deferred");
            }
            if (mayReconcile(ingestion.outcome()) && !deferred && reconciliation == null
                    && reconciliationFailure == null) {
                throw new IllegalArgumentException("an attempted reconciliation has an outcome or a failure");
            }
        }

        public Acceptance(IngestionResult ingestion, ReconciliationOutcome reconciliation,
                          ReconciliationService.Failure reconciliationFailure) {
            this(ingestion, reconciliation, reconciliationFailure, false);
        }

        /** True if this call ran a reconciliation transaction (with an outcome or a failure). */
        public boolean reconciliationAttempted() {
            return mayReconcile(ingestion.outcome()) && !deferred;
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
        if (processing == ProcessingMode.ASYNCHRONOUS) {
            return new Acceptance(ingested, null, null, true);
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
