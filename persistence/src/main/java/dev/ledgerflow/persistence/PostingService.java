package dev.ledgerflow.persistence;

import dev.ledgerflow.domain.common.Ids;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.Invoice;
import dev.ledgerflow.domain.ledger.Allocation;
import dev.ledgerflow.domain.ledger.JournalConflictException;
import dev.ledgerflow.domain.ledger.JournalTransaction;
import dev.ledgerflow.domain.ledger.Postings;
import dev.ledgerflow.domain.payment.Payment;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.UUID;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Transactional double-entry posting. The only writer of journals.
 *
 * <p>Transaction contract (equivalent to {@code Propagation.MANDATORY}): every method must run
 * inside the caller's Spring-managed transaction and refuses to run without one. The journal
 * header, lines and seal are written in that transaction, so a posting commits or rolls back
 * together with the caller's other writes (invoice, payment, allocation rows). Expected isolation
 * is READ COMMITTED, which the idempotent insert relies on to see a concurrently committed duplicate.
 *
 * <p>Idempotency: posting an operation key that already exists returns
 * {@link PostingResult.AlreadyPosted} when the content is identical, and throws
 * {@link JournalConflictException} when it differs. Uniqueness is enforced by the database, so
 * concurrent duplicates are safe.
 */
public class PostingService {

    private final JournalRepository journals;
    private final Clock clock;

    public PostingService(JdbcClient jdbc, Clock clock) {
        this.journals = new JournalRepository(Objects.requireNonNull(jdbc));
        this.clock = Objects.requireNonNull(clock);
    }

    public PostingResult postInvoiceIssued(Invoice invoice) {
        return post(Postings.invoiceIssued(Ids.newId(clock), invoice, now()));
    }

    public PostingResult postPaymentReceived(Payment payment) {
        return post(Postings.paymentReceived(Ids.newId(clock), payment, now()));
    }

    public PostingResult postAllocation(Allocation allocation) {
        return post(Postings.allocation(Ids.newId(clock), allocation, now()));
    }

    /**
     * Posts the exact inverse of a sealed journal in the same tenant. Internal: package-private on
     * purpose. No business flow (refund, allocation reversal) may use it until its effect on invoice
     * and payment balances is defined (see ADR-0005).
     */
    PostingResult compensate(TenantId tenant, UUID originalJournalId) {
        requireTransaction();
        JournalTransaction original = journals.findById(tenant, originalJournalId)
                .orElseThrow(() -> new IllegalArgumentException(
                        "journal " + originalJournalId + " not found in tenant " + tenant));
        JournalTransaction compensation = Postings.compensationOf(Ids.newId(clock), original, now());
        try {
            return post(compensation);
        } catch (DuplicateKeyException e) {
            // Unique (tenant, reverses_journal_id): compensated before under a different operation key.
            throw new JournalConflictException(tenant, compensation.operationKey(),
                    "journal " + originalJournalId + " is already compensated");
        }
    }

    /** Posts a journal built by {@link Postings}. Package-private so callers cannot hand-craft journals. */
    PostingResult post(JournalTransaction journal) {
        requireTransaction();
        if (!journals.insertHeaderIfAbsent(journal)) {
            JournalTransaction existing = journals.findByOperationKey(journal.tenantId(), journal.operationKey())
                    .orElseThrow(() -> new IllegalStateException(
                            "operation key " + journal.operationKey() + " conflicted but no journal is visible"));
            if (!existing.sameContentAs(journal)) {
                throw new JournalConflictException(journal.tenantId(), journal.operationKey(),
                        "existing " + existing.kind() + " total " + existing.total().amountMinor()
                                + ", requested " + journal.kind() + " total " + journal.total().amountMinor());
            }
            return new PostingResult.AlreadyPosted(existing);
        }
        journals.insertLines(journal);
        if (!journals.seal(journal.tenantId(), journal.id())) {
            throw new IllegalStateException("journal " + journal.id() + " could not be sealed");
        }
        return new PostingResult.Posted(journal);
    }

    private Instant now() {
        return clock.instant().truncatedTo(ChronoUnit.MICROS);
    }

    private static void requireTransaction() {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("PostingService must run inside the caller's transaction");
        }
    }
}
