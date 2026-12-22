package dev.ledgerflow.persistence;

import dev.ledgerflow.domain.common.Ids;
import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.invoice.Invoice;
import dev.ledgerflow.domain.invoice.InvoiceCanonicalForm;
import dev.ledgerflow.domain.invoice.InvoiceSubmission;
import dev.ledgerflow.persistence.ReconciliationFaults.Point;
import java.time.Clock;
import java.util.Objects;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Transactional, idempotent invoice issuance (Stage 1D, ADR-0007).
 *
 * <p>One READ COMMITTED transaction, owned by this service, takes the reference lock on the
 * invoice identity (tenant, source, externalRef), claims the identity with
 * {@code INSERT ... ON CONFLICT DO NOTHING}, and posts the ACCOUNTS_RECEIVABLE / REVENUE issuance
 * journal. Invoice and journal commit together or not at all. If the identity is already taken,
 * the stored invoice is compared field by field and by canonical hash:
 * <ul>
 *   <li>identical: {@code REPLAYED}, the original invoice, nothing written;</li>
 *   <li>different: {@code CONFLICT}, the original stays unchanged, nothing written.</li>
 * </ul>
 *
 * <p>After the invoice transaction commits (both CREATED and REPLAYED), payments that were waiting
 * for this reference are woken, up to {@code wakeLimit}, each in its own reconciliation transaction.
 * A crash between the two leaves them AWAITING_INVOICE with an existing invoice, which
 * {@link ReconciliationService#sweep} finds. A retry of the same issuance wakes them again.
 *
 * <p>With {@link NotificationMode#OUTBOX} (Stage 2B, ADR-0014), a CREATED issuance also writes one
 * {@code invoice.created} notification to the outbox inside the same transaction, built from the stored row.
 * If that write fails, invoice and journal roll back with it. REPLAYED and CONFLICT write nothing, so a
 * retry or a concurrent duplicate never adds a second notification. {@link NotificationMode#NONE}, the
 * default, is the unchanged Stage 1 path.
 *
 * <p>With {@link ProcessingMode#ASYNCHRONOUS} (Stage 2C.1, ADR-0016) the wake-up is not run: invoice, issuance
 * journal and notification commit together and the result reports the wake-up as deferred. The Kafka
 * reconciliation worker wakes the waiting payments when it receives the notification, and the recovery sweeper
 * finds any it missed (AWAITING_INVOICE whose invoice exists), directly from PostgreSQL.
 */
public class InvoiceIssuanceService {

    /** Payments woken per issuance call; more stay durable and are found by the sweep. */
    public static final int DEFAULT_WAKE_LIMIT = 100;

    private final TransactionTemplate tx;
    private final JdbcClient jdbc;
    private final Clock clock;
    private final ReconciliationFaults faults;
    private final InvoiceRepository invoices;
    private final PostingService posting;
    private final ReconciliationService reconciliation;
    /** Null unless notifications are enabled. */
    private final OutboxRepository outbox;
    private final ProcessingMode processing;

    public InvoiceIssuanceService(PlatformTransactionManager transactions, JdbcClient jdbc, Clock clock) {
        this(transactions, jdbc, clock, NotificationMode.NONE);
    }

    public InvoiceIssuanceService(PlatformTransactionManager transactions, JdbcClient jdbc, Clock clock,
                                  NotificationMode notifications) {
        this(transactions, jdbc, clock, ReconciliationFaults.NONE,
                Objects.requireNonNull(notifications, "notifications") == NotificationMode.OUTBOX
                        ? new OutboxRepository(jdbc) : null);
    }

    /**
     * Explicit processing mode (Stage 2C.1).
     *
     * @throws IllegalStateException for {@link ProcessingMode#ASYNCHRONOUS} without {@link NotificationMode#OUTBOX}
     */
    public InvoiceIssuanceService(PlatformTransactionManager transactions, JdbcClient jdbc, Clock clock,
                                  NotificationMode notifications, ProcessingMode processing) {
        this(transactions, jdbc, clock, ReconciliationFaults.NONE, outboxFor(jdbc, notifications, processing),
                processing);
    }

    InvoiceIssuanceService(PlatformTransactionManager transactions, JdbcClient jdbc, Clock clock,
                           ReconciliationFaults faults) {
        this(transactions, jdbc, clock, faults, null);
    }

    /** @param outbox null for {@link NotificationMode#NONE} */
    InvoiceIssuanceService(PlatformTransactionManager transactions, JdbcClient jdbc, Clock clock,
                           ReconciliationFaults faults, OutboxRepository outbox) {
        this(transactions, jdbc, clock, faults, outbox, ProcessingMode.SYNCHRONOUS);
    }

    /** @param outbox null for {@link NotificationMode#NONE}; required for {@link ProcessingMode#ASYNCHRONOUS} */
    InvoiceIssuanceService(PlatformTransactionManager transactions, JdbcClient jdbc, Clock clock,
                           ReconciliationFaults faults, OutboxRepository outbox, ProcessingMode processing) {
        ProcessingMode.requireCompatible(processing, outbox == null ? NotificationMode.NONE : NotificationMode.OUTBOX);
        this.processing = processing;
        this.tx = new TransactionTemplate(Objects.requireNonNull(transactions));
        this.tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.tx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        this.jdbc = Objects.requireNonNull(jdbc);
        this.clock = Objects.requireNonNull(clock);
        this.faults = Objects.requireNonNull(faults);
        this.invoices = new InvoiceRepository(jdbc);
        this.posting = new PostingService(jdbc, clock);
        this.reconciliation = new ReconciliationService(transactions, jdbc, clock, faults);
        this.outbox = outbox;
    }

    private static OutboxRepository outboxFor(JdbcClient jdbc, NotificationMode notifications,
                                              ProcessingMode processing) {
        ProcessingMode.requireCompatible(processing, notifications);
        return notifications == NotificationMode.OUTBOX ? new OutboxRepository(jdbc) : null;
    }

    public ProcessingMode processing() {
        return processing;
    }

    public enum Outcome {
        /** New invoice: invoice and issuance journal committed together. */
        CREATED,
        /** Identical retry: the original invoice, nothing new written. */
        REPLAYED,
        /** Same identity, different content: the original is kept unchanged, nothing written. */
        CONFLICT
    }

    /**
     * @param invoice       the stored invoice (for CONFLICT: the original, unchanged)
     * @param submittedHash canonical hash of this submission; differs from the invoice's only for CONFLICT
     * @param journalId     the issuance journal; only for CREATED
     * @param woken         reconciliation of waiting payments; null for CONFLICT, and null if the
     *                      wake-up itself failed ({@code wakeFailure})
     * @param wakeFailure   the wake-up could not even list the waiting payments; the invoice is
     *                      committed regardless, and the waiting payments stay AWAITING_INVOICE for
     *                      a retry of this issuance or the sweep. Null otherwise.
     * @param wakeDeferred  asynchronous processing (Stage 2C.1): this call did not wake anything; whether any
     *                      payment waits, and what happens to it, is not known from this call
     */
    public record Result(Outcome outcome, Invoice invoice, PayloadHash submittedHash, UUID journalId,
                         ReconciliationService.BatchReport woken, WakeFailure wakeFailure, boolean wakeDeferred) {
        public Result {
            Objects.requireNonNull(outcome, "outcome");
            Objects.requireNonNull(invoice, "invoice");
            Objects.requireNonNull(submittedHash, "submittedHash");
            if ((outcome == Outcome.CREATED) != (journalId != null)) {
                throw new IllegalArgumentException("a journal is reported exactly for CREATED");
            }
            if (woken != null && wakeFailure != null) {
                throw new IllegalArgumentException("a wake-up either reports its batch or its failure");
            }
            if (outcome == Outcome.CONFLICT && (woken != null || wakeFailure != null || wakeDeferred)) {
                throw new IllegalArgumentException("a conflict wakes nothing");
            }
            if (wakeDeferred && (woken != null || wakeFailure != null)) {
                throw new IllegalArgumentException("a deferred wake-up has neither a batch nor a failure");
            }
        }

        public Result(Outcome outcome, Invoice invoice, PayloadHash submittedHash, UUID journalId,
                      ReconciliationService.BatchReport woken, WakeFailure wakeFailure) {
            this(outcome, invoice, submittedHash, journalId, woken, wakeFailure, false);
        }

        public Result(Outcome outcome, Invoice invoice, PayloadHash submittedHash, UUID journalId,
                      ReconciliationService.BatchReport woken) {
            this(outcome, invoice, submittedHash, journalId, woken, null);
        }
    }

    /**
     * The post-commit wake-up failed as a whole (for example the database became unreachable
     * while listing the waiting payments). Classified like a sweep failure; no message is kept,
     * because callers may show this to clients.
     */
    public record WakeFailure(ReconciliationService.FailureKind kind, boolean retryable, String sqlState) {
        public WakeFailure {
            Objects.requireNonNull(kind, "kind");
            if (retryable != kind.retryable()) {
                throw new IllegalArgumentException("retryable must follow the failure kind");
            }
        }

        static WakeFailure of(RuntimeException e) {
            ReconciliationService.FailureKind kind = TransientFailures.classify(e);
            return new WakeFailure(kind, kind.retryable(), TransientFailures.sqlState(e));
        }
    }

    public Result issue(InvoiceSubmission submission) {
        return issue(submission, DEFAULT_WAKE_LIMIT);
    }

    public Result issue(InvoiceSubmission submission, int wakeLimit) {
        Objects.requireNonNull(submission, "submission");
        if (wakeLimit <= 0) {
            throw new IllegalArgumentException("wakeLimit must be positive");
        }
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("InvoiceIssuanceService owns its transactions; do not call it inside another");
        }
        Result result = issueWithRetry(submission);
        if (result.outcome() == Outcome.CONFLICT) {
            return result;
        }
        faults.at(Point.INVOICE_COMMITTED);
        if (processing == ProcessingMode.ASYNCHRONOUS) {
            return new Result(result.outcome(), result.invoice(), result.submittedHash(), result.journalId(), null,
                    null, true);
        }
        // The invoice is committed. A failure from here on must not look like a failed issuance:
        // it is reported with the committed result. Each payment's own failure is already in the batch.
        try {
            ReconciliationService.BatchReport woken =
                    reconciliation.reconcileAwaiting(submission.tenantId(), submission.reference(), wakeLimit);
            return new Result(result.outcome(), result.invoice(), result.submittedHash(), result.journalId(), woken);
        } catch (RuntimeException e) {
            return new Result(result.outcome(), result.invoice(), result.submittedHash(), result.journalId(), null,
                    WakeFailure.of(e));
        }
    }

    private Result issueWithRetry(InvoiceSubmission submission) {
        for (int attempt = 1; ; attempt++) {
            try {
                Result committed = tx.execute(status -> issueInTransaction(submission));
                if (committed.outcome() == Outcome.CREATED) {
                    CommittedEffects.committed(CommittedEffects.Effect.INVOICE_ISSUED);   // after the commit
                }
                return committed;
            } catch (RuntimeException e) {
                if (attempt >= ReconciliationService.MAX_ATTEMPTS || !TransientFailures.isRetryable(e)) {
                    throw e;
                }
                TransientFailures.backoff(attempt);
            }
        }
    }

    private Result issueInTransaction(InvoiceSubmission submission) {
        ReconciliationService.setLockTimeout(jdbc, ReconciliationService.DEFAULT_LOCK_TIMEOUT);
        ReferenceLocks.lock(jdbc, submission.tenantId(), submission.reference());
        PayloadHash hash = InvoiceCanonicalForm.hash(InvoiceCanonicalForm.CURRENT_VERSION, submission);
        Invoice fresh = Invoice.issue(Ids.newId(clock), submission.tenantId(), submission.source(),
                submission.externalRef(), submission.amount(), submission.issuedAt(), submission.dueAt(), hash);
        if (invoices.insertIfAbsent(fresh)) {
            faults.at(Point.INVOICE_INSERTED);
            PostingResult posted = posting.postInvoiceIssued(fresh);
            if (!(posted instanceof PostingResult.Posted)) {
                throw new IllegalStateException("issuance journal " + posted.journal().operationKey()
                        + " already exists for a new invoice: orphaned journal, refusing to link it");
            }
            if (outbox != null) {
                outbox.recordInvoiceCreated(fresh.tenantId(), fresh.id());
                faults.at(Point.INVOICE_NOTIFICATION_RECORDED);
            }
            return new Result(Outcome.CREATED, fresh, hash, posted.journal().id(), null);
        }

        Invoice existing = invoices.findByIdentity(submission.tenantId(), submission.source(), submission.externalRef())
                .orElseThrow(() -> new IllegalStateException("invoice " + submission.externalRef()
                        + " conflicted on insert but is not visible"));
        PayloadHash existingHash = InvoiceCanonicalForm.hash(InvoiceCanonicalForm.CURRENT_VERSION, existing);
        if (!existingHash.equals(existing.payloadHash())) {
            throw new IllegalStateException("invoice " + existing.id() + " stored hash does not match its fields");
        }
        boolean sameFields = existing.amount().equals(submission.amount())
                && existing.issuedAt().equals(submission.issuedAt())
                && Objects.equals(existing.dueAt(), submission.dueAt());
        if (sameFields != existingHash.equals(hash)) {
            throw new IllegalStateException("canonical hash and field comparison disagree for invoice " + existing.id());
        }
        return new Result(sameFields ? Outcome.REPLAYED : Outcome.CONFLICT, existing, hash, null, null);
    }
}
