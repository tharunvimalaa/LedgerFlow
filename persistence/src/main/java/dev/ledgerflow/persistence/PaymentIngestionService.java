package dev.ledgerflow.persistence;

import dev.ledgerflow.domain.common.Ids;
import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.ledger.OperationKeys;
import dev.ledgerflow.domain.payment.Payment;
import dev.ledgerflow.domain.payment.PaymentCanonicalForm;
import dev.ledgerflow.domain.payment.PaymentEvent;
import dev.ledgerflow.domain.payment.PaymentEventStatus;
import dev.ledgerflow.domain.payment.PaymentIngestConflict;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.persistence.IngestionFaults.Point;
import dev.ledgerflow.persistence.IngestionResult.Outcome;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Synchronous, idempotent ingestion of {@code payment.received} events (Stage 1C, ADR-0006).
 *
 * <p>Each call is one READ COMMITTED transaction that this service owns. It refuses to run inside a
 * caller's transaction, so a caller's later rollback can never discard conflict evidence. Steps:
 * <ol>
 *   <li>Claim the transport identity: insert the event as RECEIVED, {@code ON CONFLICT DO NOTHING}.
 *       If it already exists: identical event hash → return the original result (no write);
 *       different → record EVENT_ID_REUSED evidence and a review item, leave the original untouched.</li>
 *   <li>Claim the business identity: insert the payment, {@code ON CONFLICT DO NOTHING}.
 *       New → post the payment receipt journal and resolve the event PROCESSED.
 *       Existing with identical business fields → resolve DUPLICATE_PAYMENT (no journal).
 *       Existing with different fields → resolve CONFLICT, record PAYMENT_REF_REUSED evidence and a review item.</li>
 * </ol>
 * Duplicates are decided by the unique keys: a concurrent insert of the same key blocks until the
 * other transaction ends, then sees its committed row. Keys are always taken in the same order
 * (event, then payment), and a transaction waiting on a key holds no key another needs, so
 * concurrent deliveries cannot deadlock.
 *
 * <p>Expected conflicts return a result and commit their evidence. Any unexpected failure
 * (a database error, an orphaned receipt journal, an injected fault) throws, and every write of the
 * call rolls back: event, payment, journal, outcome and evidence. A retry then starts from scratch.
 *
 * <p>Accepted payments stay UNAPPLIED and PENDING_EVALUATION. Matching and allocation are 1D.
 *
 * <p>With {@link NotificationMode#OUTBOX} (Stage 2B, ADR-0014), a new PROCESSED or DUPLICATE_PAYMENT delivery
 * also writes one {@code payment.received} notification in the same transaction, built from the stored
 * {@code payment_ingest} row; a failure of that write rolls the delivery back like any other. Conflicting
 * deliveries (PAYMENT_CONFLICT, EVENT_CONFLICT) and identical replays write none.
 * {@link NotificationMode#NONE}, the default, is the unchanged Stage 1 path.
 */
public class PaymentIngestionService {

    private final TransactionTemplate tx;
    private final Clock clock;
    private final IngestionFaults faults;
    private final PaymentEventRepository events;
    private final PaymentRepository payments;
    private final PaymentIngestConflictRepository conflicts;
    private final ReconciliationIssueRepository issues;
    private final PostingService posting;
    /** Null unless notifications are enabled. */
    private final OutboxRepository outbox;

    public PaymentIngestionService(PlatformTransactionManager transactions, JdbcClient jdbc, Clock clock) {
        this(transactions, jdbc, clock, NotificationMode.NONE);
    }

    public PaymentIngestionService(PlatformTransactionManager transactions, JdbcClient jdbc, Clock clock,
                                   NotificationMode notifications) {
        this(transactions, jdbc, clock, IngestionFaults.NONE,
                Objects.requireNonNull(notifications, "notifications") == NotificationMode.OUTBOX
                        ? new OutboxRepository(jdbc) : null);
    }

    PaymentIngestionService(PlatformTransactionManager transactions, JdbcClient jdbc, Clock clock,
                            IngestionFaults faults) {
        this(transactions, jdbc, clock, faults, null);
    }

    /** @param outbox null for {@link NotificationMode#NONE} */
    PaymentIngestionService(PlatformTransactionManager transactions, JdbcClient jdbc, Clock clock,
                            IngestionFaults faults, OutboxRepository outbox) {
        this.tx = new TransactionTemplate(Objects.requireNonNull(transactions));
        this.tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.tx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        this.clock = Objects.requireNonNull(clock);
        this.faults = Objects.requireNonNull(faults);
        this.events = new PaymentEventRepository(jdbc);
        this.payments = new PaymentRepository(jdbc);
        this.conflicts = new PaymentIngestConflictRepository(jdbc);
        this.issues = new ReconciliationIssueRepository(jdbc);
        this.posting = new PostingService(jdbc, clock);
        this.outbox = outbox;
    }

    public IngestionResult ingest(PaymentSubmission submission) {
        Objects.requireNonNull(submission, "submission");
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("PaymentIngestionService owns its transaction; do not call it inside another");
        }
        IngestionResult result = tx.execute(status -> ingestInTransaction(submission));
        if (result.outcome() == Outcome.ACCEPTED && !result.replayed()) {
            CommittedEffects.committed(CommittedEffects.Effect.PAYMENT_RECEIVED);   // after the commit, never inside it
        }
        return result;
    }

    private IngestionResult ingestInTransaction(PaymentSubmission submission) {
        Instant now = now();
        PaymentEvent candidate = PaymentEvent.received(Ids.newId(clock), submission, now);
        if (!events.insertIfAbsent(candidate)) {
            return onExistingEvent(candidate, now);
        }
        faults.at(Point.EVENT_CLAIMED);

        Payment fresh = Payment.receive(Ids.newId(clock), submission.tenantId(), submission.source(),
                submission.paymentRef(), submission.invoiceRef(), submission.amount(), submission.occurredAt(),
                candidate.businessHash());
        if (payments.insertIfAbsent(fresh)) {
            faults.at(Point.PAYMENT_INSERTED);
            PostingResult posted = posting.postPaymentReceived(fresh);
            if (!(posted instanceof PostingResult.Posted)) {
                // The journal key is derived from the payment identity, which this call just created.
                throw new IllegalStateException("receipt journal " + posted.journal().operationKey()
                        + " already exists for a new payment: orphaned journal, refusing to link it");
            }
            faults.at(Point.JOURNAL_POSTED);
            resolve(candidate.resolved(PaymentEventStatus.PROCESSED, fresh.id(), posted.journal().id()));
            announce(candidate);
            faults.at(Point.OUTCOME_RECORDED);
            return new IngestionResult(Outcome.ACCEPTED, false, candidate.id(), fresh.id(), posted.journal().id(), null);
        }

        Payment existing = payments.findByIdentity(submission.tenantId(), submission.source(), submission.paymentRef())
                .orElseThrow(() -> new IllegalStateException("payment " + submission.paymentRef()
                        + " conflicted on insert but is not visible"));
        PayloadHash existingBusiness = PaymentCanonicalForm.businessHash(candidate.hashVersion(), existing);
        if (!existingBusiness.equals(existing.payloadHash())) {
            throw new IllegalStateException("payment " + existing.id() + " stored hash does not match its fields");
        }
        if (existingBusiness.equals(candidate.businessHash())) {
            resolve(candidate.resolved(PaymentEventStatus.DUPLICATE_PAYMENT, existing.id(), null));
            announce(candidate);
            faults.at(Point.OUTCOME_RECORDED);
            return new IngestionResult(Outcome.DUPLICATE_PAYMENT, false, candidate.id(), existing.id(), null, null);
        }

        PaymentEvent conflicted = candidate.resolved(PaymentEventStatus.CONFLICT, existing.id(), null);
        resolve(conflicted);
        PaymentIngestConflictRepository.Recorded evidence = recordConflict(new PaymentIngestConflict(Ids.newId(clock),
                PaymentIngestConflict.Kind.PAYMENT_REF_REUSED, conflicted, existingBusiness, null, conflicted.id(),
                existing.id(), now), now);
        return new IngestionResult(Outcome.PAYMENT_CONFLICT, false, conflicted.id(), existing.id(), null,
                evidence.conflict().id());
    }

    /** The event id is taken (and committed). Identical payload → original result; otherwise a conflict. */
    private IngestionResult onExistingEvent(PaymentEvent candidate, Instant now) {
        PaymentEvent original = events.findByEventKey(candidate.tenantId(), candidate.source(), candidate.eventId())
                .orElseThrow(() -> new IllegalStateException("event " + candidate.eventId()
                        + " conflicted on insert but is not visible"));
        PayloadHash originalUnderCurrent = PaymentCanonicalForm.eventHash(candidate.hashVersion(), original.submission());
        if (originalUnderCurrent.equals(candidate.eventHash())) {
            return originalResult(original);
        }
        // The conflict row reuses the candidate's id: the attempted delivery never gets an event row of its own.
        PaymentIngestConflictRepository.Recorded recorded = recordConflict(new PaymentIngestConflict(
                candidate.id(), PaymentIngestConflict.Kind.EVENT_ID_REUSED, candidate, original.eventHash(),
                original.id(), null, original.paymentId(), now), now);
        return new IngestionResult(Outcome.EVENT_CONFLICT, !recorded.inserted(), original.id(), original.paymentId(),
                null, recorded.conflict().id());
    }

    private IngestionResult originalResult(PaymentEvent original) {
        return switch (original.status()) {
            case PROCESSED -> new IngestionResult(Outcome.ACCEPTED, true, original.id(), original.paymentId(),
                    original.journalId(), null);
            case DUPLICATE_PAYMENT -> new IngestionResult(Outcome.DUPLICATE_PAYMENT, true, original.id(),
                    original.paymentId(), null, null);
            case CONFLICT -> new IngestionResult(Outcome.PAYMENT_CONFLICT, true, original.id(), original.paymentId(),
                    null, conflicts.findByConflictingIngest(original.tenantId(), original.id())
                    .orElseThrow(() -> new IllegalStateException("CONFLICT event " + original.id()
                            + " has no conflict evidence"))
                    .id());
            case RECEIVED -> throw new IllegalStateException("event " + original.id()
                    + " is committed unresolved; the synchronous path never leaves events RECEIVED");
        };
    }

    /** Evidence row (once per attempted delivery) plus its review item, in this transaction. */
    private PaymentIngestConflictRepository.Recorded recordConflict(PaymentIngestConflict conflict, Instant now) {
        PaymentIngestConflictRepository.Recorded recorded = conflicts.recordIfAbsent(conflict);
        openReview(recorded.conflict(), now);
        faults.at(Point.CONFLICT_RECORDED);
        return recorded;
    }

    private void openReview(PaymentIngestConflict conflict, Instant now) {
        issues.openForIngestConflict(conflict.attempted().tenantId(), Ids.newId(clock), conflict.id(),
                conflict.kind().reviewReason(), OperationKeys.ingestConflict(conflict.id()), now);
    }

    /** The delivery is resolved PROCESSED or DUPLICATE_PAYMENT: write its notification, if enabled. */
    private void announce(PaymentEvent delivery) {
        if (outbox != null) {
            outbox.recordPaymentReceived(delivery.tenantId(), delivery.id());
            faults.at(Point.NOTIFICATION_RECORDED);
        }
    }

    private void resolve(PaymentEvent resolved) {
        if (!events.markResolved(resolved)) {
            throw new IllegalStateException("event " + resolved.id() + " was not RECEIVED when resolving it");
        }
    }

    private Instant now() {
        return clock.instant().truncatedTo(ChronoUnit.MICROS);
    }
}
