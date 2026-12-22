package dev.ledgerflow.persistence;

import dev.ledgerflow.domain.common.Ids;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.Invoice;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.ledger.Allocation;
import dev.ledgerflow.domain.ledger.OperationKeys;
import dev.ledgerflow.domain.money.Money;
import dev.ledgerflow.domain.payment.Payment;
import dev.ledgerflow.domain.payment.ReconciliationState;
import dev.ledgerflow.domain.reconciliation.ExactMatching;
import dev.ledgerflow.domain.reconciliation.ExceptionReason;
import dev.ledgerflow.domain.reconciliation.ReconciliationIssue;
import dev.ledgerflow.domain.reconciliation.ReconciliationOutcome;
import dev.ledgerflow.persistence.ReconciliationFaults.Point;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Deterministic exact-reference reconciliation of one payment at a time (Stage 1D, ADR-0007).
 *
 * <p>Each attempt is one READ COMMITTED transaction owned by this service. It writes the
 * allocation row, invoice counters, payment counters and state, the allocation journal and any
 * review item together, or nothing at all. Locks are always taken in the same order:
 * <ol>
 *   <li>the reference lock on the invoice identity the payment names ({@link ReferenceLocks}),
 *       which serialises with invoice creation and closes the missing-invoice race;</li>
 *   <li>the invoice row ({@code FOR UPDATE}), if it exists;</li>
 *   <li>the payment row ({@code FOR UPDATE}).</li>
 * </ol>
 * Then {@link ExactMatching} decides on the locked, current rows.
 *
 * <p>Idempotent: only PENDING_EVALUATION and AWAITING_INVOICE payments are evaluated. A
 * repeated attempt on an evaluated payment returns {@code Unchanged} and writes nothing. V3's
 * unique (payment, invoice) pair and the allocation operation key stop a second allocation even
 * if this check were bypassed.
 *
 * <p>Bounded retries: each transaction sets {@code lock_timeout}. A lock timeout, deadlock or
 * serialisation failure ({@link TransientFailures}) is retried up to
 * {@value #MAX_ATTEMPTS} times with a short linear backoff, then rethrown. The payment keeps
 * its durable pending state, so {@link #sweep} picks it up later. No ordering of events is
 * assumed: the totals do not depend on arrival order, and candidate lists use a deterministic
 * order (occurred_at, id).
 */
public class ReconciliationService {

    static final int MAX_ATTEMPTS = 3;
    static final Duration DEFAULT_LOCK_TIMEOUT = Duration.ofSeconds(5);

    private final TransactionTemplate tx;
    private final JdbcClient jdbc;
    private final Clock clock;
    private final ReconciliationFaults faults;
    private final Duration lockTimeout;
    private final PaymentRepository payments;
    private final InvoiceRepository invoices;
    private final AllocationRepository allocations;
    private final ReconciliationIssueRepository issues;
    private final PostingService posting;

    public ReconciliationService(PlatformTransactionManager transactions, JdbcClient jdbc, Clock clock) {
        this(transactions, jdbc, clock, ReconciliationFaults.NONE);
    }

    ReconciliationService(PlatformTransactionManager transactions, JdbcClient jdbc, Clock clock,
                          ReconciliationFaults faults) {
        this(transactions, jdbc, clock, faults, DEFAULT_LOCK_TIMEOUT);
    }

    ReconciliationService(PlatformTransactionManager transactions, JdbcClient jdbc, Clock clock,
                          ReconciliationFaults faults, Duration lockTimeout) {
        this.lockTimeout = requireTimeout(lockTimeout);
        this.tx = new TransactionTemplate(Objects.requireNonNull(transactions));
        this.tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.tx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        this.jdbc = Objects.requireNonNull(jdbc);
        this.clock = Objects.requireNonNull(clock);
        this.faults = Objects.requireNonNull(faults);
        this.payments = new PaymentRepository(jdbc);
        this.invoices = new InvoiceRepository(jdbc);
        this.allocations = new AllocationRepository(jdbc);
        this.issues = new ReconciliationIssueRepository(jdbc);
        this.posting = new PostingService(jdbc, clock);
    }

    /** Reconciles one payment of {@code tenant}. Throws if it does not exist in that tenant. */
    public ReconciliationOutcome reconcile(TenantId tenant, UUID paymentId) {
        return reconcile(tenant, paymentId, BeforeCommit.NONE);
    }

    /**
     * Work that must commit atomically with a reconciliation attempt (Stage 2C.0, ADR-0015): the Kafka
     * consumer's processed-event marker. It runs inside the reconciliation transaction, on every path
     * (also when the payment was already evaluated), after the decision and every financial write and
     * after every lock the attempt takes (reference, invoice, payment), so the lock order is unchanged.
     * It must use a {@link JdbcClient} on the same {@code DataSource} as this service to join the
     * transaction. If it throws, the whole attempt rolls back; a retryable failure is retried with it.
     */
    @FunctionalInterface
    public interface BeforeCommit {
        BeforeCommit NONE = outcome -> {
        };

        void run(ReconciliationOutcome outcome);
    }

    /**
     * Like {@link #reconcile(TenantId, UUID)}, plus {@code beforeCommit} in the same transaction. Each bounded
     * retry runs it again, in the new attempt's transaction.
     */
    public ReconciliationOutcome reconcile(TenantId tenant, UUID paymentId, BeforeCommit beforeCommit) {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(paymentId, "paymentId");
        Objects.requireNonNull(beforeCommit, "beforeCommit");
        requireNoTransaction();
        for (int attempt = 1; ; attempt++) {
            try {
                ReconciliationOutcome committed = tx.execute(status -> {
                    ReconciliationOutcome outcome = reconcileInTransaction(tenant, paymentId);
                    beforeCommit.run(outcome);
                    faults.at(Point.HOOK_RAN, paymentId);
                    return outcome;
                });
                if (committed instanceof ReconciliationOutcome.Matched) {
                    CommittedEffects.committed(CommittedEffects.Effect.ALLOCATION);   // after the commit
                }
                return committed;
            } catch (RuntimeException e) {
                if (attempt >= MAX_ATTEMPTS || !TransientFailures.isRetryable(e)) {
                    throw e;
                }
                TransientFailures.backoff(attempt);
            }
        }
    }

    /**
     * Position in the sweep's fixed order (occurred_at, tenant_id, id). A page continues strictly
     * after it, so one pass visits every eligible payment at most once, even when some keep failing.
     */
    public record SweepCursor(Instant occurredAt, TenantId tenantId, UUID paymentId) {
        public SweepCursor {
            Objects.requireNonNull(occurredAt, "occurredAt");
            Objects.requireNonNull(tenantId, "tenantId");
            Objects.requireNonNull(paymentId, "paymentId");
        }
    }

    /** Why a payment could not be reconciled in this batch. */
    public enum FailureKind {
        /** Lock timeout, deadlock or serialisation failure on every one of the bounded attempts. */
        RETRIES_EXHAUSTED(true),
        /** Connection loss or another transient database condition. */
        TRANSIENT_DATABASE_ERROR(true),
        /** The database refused the writes (unique, check or trigger constraint). */
        INTEGRITY_VIOLATION(false),
        /** The stored data violates a domain invariant, or the request was invalid. */
        INVARIANT_VIOLATION(false),
        /** Anything else. */
        UNEXPECTED(false);

        private final boolean retryable;

        FailureKind(boolean retryable) {
            this.retryable = retryable;
        }

        /** True if a later attempt may succeed without anyone changing data or code. */
        public boolean retryable() {
            return retryable;
        }
    }

    /**
     * One payment that failed. It keeps its durable pending state and stays eligible for later
     * passes; nothing it attempted was committed.
     *
     * @param sqlState PostgreSQL SQLState, if the cause was a database error; else null
     */
    public record Failure(TenantId tenantId, UUID paymentId, FailureKind kind, boolean retryable, String sqlState,
                          String exceptionType, String message) {
        public Failure {
            Objects.requireNonNull(tenantId, "tenantId");
            Objects.requireNonNull(paymentId, "paymentId");
            Objects.requireNonNull(kind, "kind");
            Objects.requireNonNull(exceptionType, "exceptionType");
            if (retryable != kind.retryable()) {
                throw new IllegalArgumentException("retryable must follow the failure kind");
            }
        }

        static Failure of(TenantId tenant, UUID paymentId, RuntimeException e) {
            FailureKind kind = TransientFailures.classify(e);
            String message = String.valueOf(e.getMessage());
            return new Failure(tenant, paymentId, kind, kind.retryable(), TransientFailures.sqlState(e),
                    e.getClass().getName(), message.length() > 500 ? message.substring(0, 500) : message);
        }
    }

    /**
     * Result of reconciling a bounded batch of payments. Failures are reported, never hidden.
     *
     * @param next where the next page continues; null when this page reached the end of the pass
     */
    public record BatchReport(List<ReconciliationOutcome> outcomes, List<Failure> failures, SweepCursor next) {
        public BatchReport {
            outcomes = List.copyOf(outcomes);
            failures = List.copyOf(failures);
        }

        /** True if more eligible payments may follow {@link #next()}. */
        public boolean limitReached() {
            return next != null;
        }

        public List<UUID> failedPaymentIds() {
            return failures.stream().map(Failure::paymentId).toList();
        }
    }

    /**
     * Wakes up to {@code limit} payments waiting for this invoice, oldest first, each in its own
     * transaction. Called after an invoice is created. Payments beyond the limit stay
     * AWAITING_INVOICE and are found by {@link #sweep}.
     */
    public BatchReport reconcileAwaiting(TenantId tenant, InvoiceReference reference, int limit) {
        List<PaymentRepository.PendingPayment> work =
                payments.findAwaitingInvoice(tenant, reference, requirePositive(limit));
        return reconcileAll(work, limit);
    }

    /** The first page of a recovery pass. */
    public BatchReport sweep(TenantId tenant, int limit) {
        return sweep(tenant, limit, null);
    }

    /**
     * Bounded, explicitly called recovery sweep: one page of a pass over payments that still have
     * pending work, in the fixed order (occurred_at, tenant_id, id). Eligible payments are:
     * <ul>
     *   <li>PENDING_EVALUATION, never matched (for example after a crash between ingestion and
     *       matching);</li>
     *   <li>AWAITING_INVOICE whose invoice now exists (for example a missed wake-up).</li>
     * </ul>
     * It reconciles up to {@code limit} payments strictly after {@code after}, and returns the
     * cursor to continue from. A payment that fails is reported in {@link BatchReport#failures()},
     * keeps its pending state and is passed over: later payments are never starved by it, and it
     * is not retried again until the caller starts a new pass ({@code after} = null). Never polls
     * and never loops.
     *
     * @param tenant one tenant, or null for every tenant
     * @param after  continue after this position; null starts a new pass
     */
    public BatchReport sweep(TenantId tenant, int limit, SweepCursor after) {
        requireNoTransaction();
        List<PaymentRepository.PendingPayment> work = payments.findPendingWork(tenant, after, requirePositive(limit));
        return reconcileAll(work, limit);
    }

    private BatchReport reconcileAll(List<PaymentRepository.PendingPayment> work, int limit) {
        List<ReconciliationOutcome> outcomes = new ArrayList<>();
        List<Failure> failures = new ArrayList<>();
        for (PaymentRepository.PendingPayment p : work) {
            try {
                outcomes.add(reconcile(p.tenantId(), p.paymentId()));
            } catch (RuntimeException e) {
                // One failing payment must not block the others. It keeps its durable pending state.
                failures.add(Failure.of(p.tenantId(), p.paymentId(), e));
            }
        }
        SweepCursor next = null;
        if (work.size() == limit) {
            PaymentRepository.PendingPayment last = work.getLast();
            next = new SweepCursor(last.occurredAt(), last.tenantId(), last.paymentId());
        }
        return new BatchReport(outcomes, failures, next);
    }

    /** {@code SET LOCAL lock_timeout} for the current transaction. */
    static void setLockTimeout(JdbcClient jdbc, Duration timeout) {
        jdbc.sql("SET LOCAL lock_timeout = '" + requireTimeout(timeout).toMillis() + "ms'").update();
    }

    private static Duration requireTimeout(Duration timeout) {
        if (timeout == null || timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("lock timeout must be positive");
        }
        return timeout;
    }

    private ReconciliationOutcome reconcileInTransaction(TenantId tenant, UUID paymentId) {
        faults.at(Point.ATTEMPT_STARTED, paymentId);
        setLockTimeout(jdbc, lockTimeout);
        Payment snapshot = payments.findById(tenant, paymentId)
                .orElseThrow(() -> new IllegalArgumentException("payment " + paymentId + " not found in tenant " + tenant));
        if (isEvaluated(snapshot.reconciliationState())) {
            return new ReconciliationOutcome.Unchanged(paymentId, snapshot.reconciliationState());
        }

        // Lock order: reference, invoice, payment. The reference never changes (V2 identity trigger).
        InvoiceReference ref = snapshot.invoiceRef();
        Invoice invoice = null;
        if (ref != null && ref.isQualified()) {
            ReferenceLocks.lock(jdbc, tenant, ref);
            invoice = invoices.lockByReference(tenant, ref).orElse(null);
        }
        Payment payment = payments.lockById(tenant, paymentId).orElseThrow();
        faults.at(Point.LOCKS_HELD, paymentId);
        Instant now = now();

        ExactMatching.Decision decision = ExactMatching.decide(payment, invoice);
        ReconciliationOutcome outcome = switch (decision) {
            case ExactMatching.NoChange n -> new ReconciliationOutcome.Unchanged(paymentId, n.state());
            case ExactMatching.Review r -> {
                updatePayment(payment.withReconciliationState(ReconciliationState.NEEDS_REVIEW), payment);
                openReview(payment, r.reason(), ref, EvidenceJson.object()
                        .put("payment_ref", payment.paymentRef())
                        .put("invoice_ref", ref == null ? null : ref.externalRef())
                        .put("amount_minor", payment.amount().amountMinor()), now);
                yield new ReconciliationOutcome.NeedsReview(paymentId, r.reason());
            }
            case ExactMatching.Await a -> {
                if (payment.reconciliationState() != ReconciliationState.AWAITING_INVOICE) {
                    updatePayment(payment.withReconciliationState(ReconciliationState.AWAITING_INVOICE), payment);
                }
                yield new ReconciliationOutcome.AwaitingInvoice(paymentId, a.reference());
            }
            case ExactMatching.InvoiceAlreadySettled settled -> {
                updatePayment(payment.withReconciliationState(ReconciliationState.NEEDS_REVIEW), payment);
                openReview(payment, ExceptionReason.OVERPAYMENT, ref, overpaymentEvidence(payment, invoice,
                        Money.zero(payment.amount().currency()), settled.residual()), now);
                yield new ReconciliationOutcome.NeedsReview(paymentId, ExceptionReason.OVERPAYMENT);
            }
            case ExactMatching.Allocate alloc -> allocate(payment, invoice, alloc, now);
        };
        faults.at(Point.BEFORE_COMMIT, paymentId);
        return outcome;
    }

    private ReconciliationOutcome allocate(Payment payment, Invoice invoice, ExactMatching.Allocate alloc, Instant now) {
        Allocation allocation = new Allocation(Ids.newId(clock), payment.tenantId(), payment.id(), invoice.id(),
                alloc.amount(), OperationKeys.allocation(payment.id(), invoice.id()), now);
        allocations.insert(allocation);
        faults.at(Point.ALLOCATION_INSERTED, payment.id());

        Invoice nextInvoice = invoice.withAllocation(alloc.amount());
        if (!invoices.updateAllocation(nextInvoice, invoice.version())) {
            throw new IllegalStateException("invoice " + invoice.id() + " changed while locked");
        }
        Payment nextPayment = payment.withApplication(alloc.amount());
        if (alloc.residual().isPositive()) {
            nextPayment = nextPayment.withReconciliationState(ReconciliationState.NEEDS_REVIEW);
        }
        updatePayment(nextPayment, payment);
        faults.at(Point.COUNTERS_UPDATED, payment.id());

        PostingResult posted = posting.postAllocation(allocation);
        if (!(posted instanceof PostingResult.Posted)) {
            throw new IllegalStateException("allocation journal " + allocation.operationKey()
                    + " already exists for a new allocation: orphaned journal, refusing");
        }
        faults.at(Point.JOURNAL_POSTED, payment.id());

        if (alloc.residual().isPositive()) {
            openReview(payment, ExceptionReason.OVERPAYMENT, payment.invoiceRef(),
                    overpaymentEvidence(payment, invoice, alloc.amount(), alloc.residual()), now);
        }
        return new ReconciliationOutcome.Matched(payment.id(), invoice.id(), alloc.amount(), alloc.residual(),
                nextInvoice.status());
    }

    private static EvidenceJson overpaymentEvidence(Payment payment, Invoice invoice, Money applied, Money residual) {
        return EvidenceJson.object()
                .put("payment_ref", payment.paymentRef())
                .put("invoice_id", invoice.id())
                .put("invoice_amount_minor", invoice.amount().amountMinor())
                .put("invoice_outstanding_before_minor", invoice.outstanding().amountMinor())
                .put("payment_amount_minor", payment.amount().amountMinor())
                .put("applied_minor", applied.amountMinor())
                .put("residual_minor", residual.amountMinor());
    }

    private void openReview(Payment payment, ExceptionReason reason, InvoiceReference ref, EvidenceJson evidence,
                            Instant now) {
        issues.openIfAbsent(ReconciliationIssue.open(Ids.newId(clock), payment.tenantId(), payment.id(), ref, reason,
                evidence.build(), OperationKeys.review(payment.id(), reason), now));
    }

    private void updatePayment(Payment next, Payment locked) {
        if (!payments.update(next, locked.version())) {
            throw new IllegalStateException("payment " + locked.id() + " changed while locked");
        }
    }

    private static boolean isEvaluated(ReconciliationState state) {
        return state == ReconciliationState.RECONCILED || state == ReconciliationState.NEEDS_REVIEW;
    }

    private static int requirePositive(int limit) {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        return limit;
    }

    private static void requireNoTransaction() {
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("ReconciliationService owns its transactions; do not call it inside another");
        }
    }

    private Instant now() {
        return clock.instant().truncatedTo(ChronoUnit.MICROS);
    }
}
