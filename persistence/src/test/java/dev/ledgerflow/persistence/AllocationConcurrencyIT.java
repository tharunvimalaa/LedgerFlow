package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.Ids;
import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.Invoice;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceStatus;
import dev.ledgerflow.domain.ledger.Allocation;
import dev.ledgerflow.domain.ledger.OperationKeys;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import dev.ledgerflow.domain.payment.Payment;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;
import org.springframework.transaction.TransactionException;

/**
 * Many payments racing to allocate against one invoice, written directly against the repositories.
 * The point is what the database guarantees under contention, including for naive code that takes
 * no locks at all. The Stage 1D service itself ({@link ReconciliationService}) is raced in
 * {@code ReconciliationConcurrencyIT}.
 */
class AllocationConcurrencyIT extends PostgresTestSupport {

    private static final Instant T0 = Instant.parse("2026-01-01T10:00:00Z");
    private static final PayloadHash HASH = PayloadHash.sha256("canonical");
    private static final int PAYMENTS = 20;
    private static final long INVOICE_AMOUNT = 10_000;
    private static final long PAYMENT_AMOUNT = 1_000;

    private final InvoiceRepository invoices = new InvoiceRepository(JDBC);
    private final PaymentRepository payments = new PaymentRepository(JDBC);
    private final AllocationRepository allocations = new AllocationRepository(JDBC);
    private final PostingService posting = new PostingService(JDBC, Clock.systemUTC());

    private static Money usd(long minor) {
        return Money.ofMinor(minor, CurrencyCode.USD);
    }

    private record Fixture(TenantId tenant, Invoice invoice, List<Payment> payments) {
    }

    private Fixture fixture() {
        TenantId t = newTenant();
        Invoice inv = Invoice.issue(Ids.newId(), t, "billing", "inv-1", usd(INVOICE_AMOUNT), T0, null, HASH);
        List<Payment> pays = new ArrayList<>();
        TX.executeWithoutResult(s -> {
            invoices.insert(inv);
            posting.postInvoiceIssued(inv);
            for (int i = 0; i < PAYMENTS; i++) {
                Payment p = Payment.receive(Ids.newId(), t, "ledgersim", "pay-" + i,
                        InvoiceReference.qualified("billing", "inv-1"), usd(PAYMENT_AMOUNT), T0, HASH);
                payments.insert(p);
                posting.postPaymentReceived(p);
                pays.add(p);
            }
        });
        return new Fixture(t, inv, pays);
    }

    /** Correct pattern: lock invoice, then payment (fixed order), apply min(outstanding, unapplied). */
    private boolean allocateWithLocks(TenantId t, UUID invoiceId, UUID paymentId) {
        Boolean applied = TX.execute(s -> {
            Invoice inv = invoices.lockById(t, invoiceId).orElseThrow();
            Payment pay = payments.lockById(t, paymentId).orElseThrow();
            Money amount = Money.min(inv.outstanding(), pay.unapplied());
            if (!amount.isPositive()) {
                return false;
            }
            Allocation a = new Allocation(Ids.newId(), t, pay.id(), inv.id(), amount,
                    OperationKeys.allocation(pay.id(), inv.id()), Instant.now().truncatedTo(ChronoUnit.MICROS));
            allocations.insert(a);
            assertThat(invoices.updateAllocation(inv.withAllocation(amount), inv.version())).isTrue();
            assertThat(payments.update(pay.withApplication(amount), pay.version())).isTrue();
            posting.postAllocation(a);
            return true;
        });
        return Boolean.TRUE.equals(applied);
    }

    /**
     * Naive pattern: no locks, reads a possibly stale snapshot and relies only on optimistic versions.
     * Losers roll back; nothing is retried here, to expose the raw guarantee.
     */
    private boolean allocateOptimistically(TenantId t, UUID invoiceId, UUID paymentId) {
        try {
            Boolean applied = TX.execute(s -> {
                Invoice inv = invoices.findById(t, invoiceId).orElseThrow();
                Payment pay = payments.findById(t, paymentId).orElseThrow();
                Money amount = Money.min(inv.outstanding(), pay.unapplied());
                if (!amount.isPositive()) {
                    return false;
                }
                Allocation a = new Allocation(Ids.newId(), t, pay.id(), inv.id(), amount,
                        OperationKeys.allocation(pay.id(), inv.id()), Instant.now().truncatedTo(ChronoUnit.MICROS));
                allocations.insert(a);
                if (!invoices.updateAllocation(inv.withAllocation(amount), inv.version())
                        || !payments.update(pay.withApplication(amount), pay.version())) {
                    s.setRollbackOnly();
                    return false;
                }
                posting.postAllocation(a);
                return true;
            });
            return Boolean.TRUE.equals(applied);
        } catch (DataAccessException | TransactionException e) {
            return false;
        }
    }

    /**
     * Hostile pattern: blind SQL increments with no reads, no locks and no Java checks, run as
     * the restricted runtime role. Only the database constraints stand between this and
     * over-allocation.
     */
    private boolean allocateBlindly(TenantId t, UUID invoiceId, UUID paymentId) {
        try {
            TX.executeWithoutResult(s -> {
                JDBC.sql("""
                        INSERT INTO allocations (id, tenant_id, payment_id, invoice_id, amount_minor, currency, operation_key)
                        VALUES (gen_random_uuid(), :t, :p, :i, :a, 'USD', :k)""")
                        .param("t", t.value()).param("p", paymentId).param("i", invoiceId).param("a", PAYMENT_AMOUNT)
                        .param("k", OperationKeys.allocation(paymentId, invoiceId)).update();
                JDBC.sql("""
                        UPDATE invoices SET allocated_minor = allocated_minor + :a,
                               status = CASE WHEN allocated_minor + :a = amount_minor THEN 'PAID' ELSE 'PARTIALLY_PAID' END,
                               version = version + 1
                         WHERE id = :i""").param("a", PAYMENT_AMOUNT).param("i", invoiceId).update();
                JDBC.sql("""
                        UPDATE payments SET unapplied_minor = 0, status = 'APPLIED', reconciliation_state = 'RECONCILED',
                               version = version + 1
                         WHERE id = :p""").param("p", paymentId).update();
                // Since V5 an allocation commits only with its exact journal; the blind writer posts it raw.
                RawLedger.allocationJournal(JDBC, t, paymentId, invoiceId, PAYMENT_AMOUNT);
            });
            return true;
        } catch (DataAccessException | TransactionException e) {
            return false;
        }
    }

    private interface Allocator {
        boolean allocate(TenantId t, UUID invoiceId, UUID paymentId);
    }

    private int race(Fixture f, Allocator allocator) throws Exception {
        CyclicBarrier start = new CyclicBarrier(PAYMENTS);
        ExecutorService pool = Executors.newFixedThreadPool(PAYMENTS);
        int successes = 0;
        try {
            List<Future<Boolean>> futures = new ArrayList<>();
            for (Payment p : f.payments()) {
                futures.add(pool.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    return allocator.allocate(f.tenant(), f.invoice().id(), p.id());
                }));
            }
            for (Future<Boolean> fut : futures) {
                if (fut.get(60, TimeUnit.SECONDS)) {
                    successes++;
                }
            }
        } finally {
            pool.shutdownNow();
        }
        return successes;
    }

    private long allocatedRowsTotal(Fixture f) {
        return JDBC.sql("SELECT coalesce(sum(amount_minor), 0) FROM allocations WHERE tenant_id = :t AND invoice_id = :i")
                .param("t", f.tenant().value()).param("i", f.invoice().id()).query(Long.class).single();
    }

    private long receivableBalance(Fixture f) {
        return JDBC.sql("""
                SELECT coalesce(sum(debit_minor) - sum(credit_minor), 0) FROM journal_lines
                 WHERE tenant_id = :t AND account_code = 'ACCOUNTS_RECEIVABLE'""")
                .param("t", f.tenant().value()).query(Long.class).single();
    }

    @AfterEach
    void ledgerStaysClean() {
        assertThat(new LedgerAudit(JDBC).run().nonZero()).as("independent SQL audit").isEmpty();
    }

    @Test
    void lockedAllocationFillsInvoiceExactlyAndNeverOver() throws Exception {
        Fixture f = fixture();
        int successes = race(f, this::allocateWithLocks);

        Invoice inv = invoices.findById(f.tenant(), f.invoice().id()).orElseThrow();
        assertThat(successes).isEqualTo((int) (INVOICE_AMOUNT / PAYMENT_AMOUNT));   // exactly 10 fit
        assertThat(inv.allocated()).isEqualTo(usd(INVOICE_AMOUNT));
        assertThat(inv.status()).isEqualTo(InvoiceStatus.PAID);
        assertThat(allocatedRowsTotal(f)).isEqualTo(INVOICE_AMOUNT);
        assertThat(receivableBalance(f)).as("AR fully settled by allocation journals").isZero();
    }

    @Test
    void optimisticAllocationWithoutLocksNeverOverAllocatesOrDrifts() throws Exception {
        Fixture f = fixture();
        int successes = race(f, this::allocateOptimistically);

        Invoice inv = invoices.findById(f.tenant(), f.invoice().id()).orElseThrow();
        assertThat(successes).isBetween(1, (int) (INVOICE_AMOUNT / PAYMENT_AMOUNT));
        assertThat(inv.allocated().amountMinor()).isEqualTo(successes * PAYMENT_AMOUNT).isLessThanOrEqualTo(INVOICE_AMOUNT);
        assertThat(allocatedRowsTotal(f)).isEqualTo(inv.allocated().amountMinor());
        assertThat(receivableBalance(f)).isEqualTo(INVOICE_AMOUNT - inv.allocated().amountMinor());
    }

    @Test
    void blindSqlIncrementsAreStoppedByTheDatabase() throws Exception {
        Fixture f = fixture();
        int successes = race(f, this::allocateBlindly);

        Invoice inv = invoices.findById(f.tenant(), f.invoice().id()).orElseThrow();
        assertThat(successes).as("CHECK bounds admit at most 10 of 20").isEqualTo((int) (INVOICE_AMOUNT / PAYMENT_AMOUNT));
        assertThat(inv.allocated()).isEqualTo(usd(INVOICE_AMOUNT));
        assertThat(allocatedRowsTotal(f)).as("no drift between rows and counter").isEqualTo(INVOICE_AMOUNT);
    }

    @Test
    void sequentialRetryOfSameAllocationHasNoSecondEffect() {
        Fixture f = fixture();
        Payment p = f.payments().getFirst();
        assertThat(allocateWithLocks(f.tenant(), f.invoice().id(), p.id())).isTrue();
        assertThat(allocateWithLocks(f.tenant(), f.invoice().id(), p.id())).as("payment already fully applied").isFalse();
        assertThat(allocatedRowsTotal(f)).isEqualTo(PAYMENT_AMOUNT);
    }
}
