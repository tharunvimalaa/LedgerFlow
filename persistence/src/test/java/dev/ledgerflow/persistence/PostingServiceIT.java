package dev.ledgerflow.persistence;

import static dev.ledgerflow.domain.ledger.AccountCode.ACCOUNTS_RECEIVABLE;
import static dev.ledgerflow.domain.ledger.AccountCode.CASH;
import static dev.ledgerflow.domain.ledger.AccountCode.REVENUE;
import static dev.ledgerflow.domain.ledger.AccountCode.UNAPPLIED_RECEIPTS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.Ids;
import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.Invoice;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.ledger.Allocation;
import dev.ledgerflow.domain.ledger.JournalConflictException;
import dev.ledgerflow.domain.ledger.JournalKind;
import dev.ledgerflow.domain.ledger.JournalLine;
import dev.ledgerflow.domain.ledger.JournalTransaction;
import dev.ledgerflow.domain.ledger.OperationKeys;
import dev.ledgerflow.domain.ledger.Postings;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import dev.ledgerflow.domain.payment.Payment;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class PostingServiceIT extends PostgresTestSupport {

    private static final Instant T0 = Instant.parse("2026-01-01T10:00:00Z");
    private static final PayloadHash HASH = PayloadHash.sha256("canonical");

    private final PostingService posting = new PostingService(JDBC, Clock.systemUTC());
    private final JournalRepository journals = new JournalRepository(JDBC);

    private static Money usd(long minor) {
        return Money.ofMinor(minor, CurrencyCode.USD);
    }

    private static Invoice invoice(TenantId t, String ref, long amount) {
        return Invoice.issue(Ids.newId(), t, "billing", ref, usd(amount), T0, null, HASH);
    }

    private static Payment payment(TenantId t, String ref, long amount) {
        return Payment.receive(Ids.newId(), t, "ledgersim", ref, InvoiceReference.qualified("billing", "inv-1"),
                usd(amount), T0, HASH);
    }

    private long journalCount(TenantId t) {
        return JDBC.sql("SELECT count(*) FROM journal_transactions WHERE tenant_id = :t").param("t", t.value())
                .query(Long.class).single();
    }

    private long accountBalance(TenantId t, String account) {
        return JDBC.sql("""
                SELECT coalesce(sum(debit_minor) - sum(credit_minor), 0) FROM journal_lines
                 WHERE tenant_id = :t AND account_code = :a""")
                .param("t", t.value()).param("a", account).query(Long.class).single();
    }

    @AfterEach
    void ledgerStaysClean() {
        LedgerAudit.Report report = new LedgerAudit(JDBC).run();
        assertThat(report.nonZero()).as("independent SQL audit").isEmpty();
    }

    // ---- business operations ----------------------------------------------------------------

    @Test
    void invoiceIssuancePostsReceivableAgainstRevenue() {
        TenantId t = newTenant();
        Invoice inv = invoice(t, "inv-1", 125_000);
        PostingResult result = TX.execute(s -> posting.postInvoiceIssued(inv));

        assertThat(result).isInstanceOf(PostingResult.Posted.class);
        JournalTransaction stored = journals.findByOperationKey(t, "invoice-issued/billing/inv-1").orElseThrow();
        assertThat(stored.kind()).isEqualTo(JournalKind.INVOICE_ISSUED);
        assertThat(stored.lines()).containsExactly(
                JournalLine.debit(1, ACCOUNTS_RECEIVABLE, usd(125_000)),
                JournalLine.credit(2, REVENUE, usd(125_000)));
        JournalRepository.SealInfo seal = journals.sealInfo(t, stored.id()).orElseThrow();
        assertThat(seal.sealed()).isTrue();
        assertThat(seal.lineCount()).isEqualTo(2);
        assertThat(seal.totalMinor()).isEqualTo(125_000L);
    }

    @Test
    void paymentReceiptPostsCashAgainstUnappliedReceipts() {
        TenantId t = newTenant();
        Payment pay = payment(t, "pay-1", 80_000);
        TX.execute(s -> posting.postPaymentReceived(pay));
        assertThat(journals.findByOperationKey(t, "payment-received/ledgersim/pay-1").orElseThrow().lines()).containsExactly(
                JournalLine.debit(1, CASH, usd(80_000)),
                JournalLine.credit(2, UNAPPLIED_RECEIPTS, usd(80_000)));
    }

    @Test
    void allocationPostsUnappliedReceiptsAgainstReceivable() {
        TenantId t = newTenant();
        Allocation alloc = new Allocation(Ids.newId(), t, Ids.newId(), Ids.newId(), usd(50_000), "alloc-x", T0);
        TX.execute(s -> posting.postAllocation(alloc));
        assertThat(journals.findByOperationKey(t, OperationKeys.allocation(alloc.paymentId(), alloc.invoiceId()))
                .orElseThrow().lines()).containsExactly(
                JournalLine.debit(1, UNAPPLIED_RECEIPTS, usd(50_000)),
                JournalLine.credit(2, ACCOUNTS_RECEIVABLE, usd(50_000)));
    }

    @Test
    void fullCycleLeavesExpectedAccountBalances() {
        TenantId t = newTenant();
        Invoice inv = invoice(t, "inv-1", 100_000);
        Payment pay = payment(t, "pay-1", 60_000);
        Allocation alloc = new Allocation(Ids.newId(), t, pay.id(), inv.id(), usd(60_000),
                OperationKeys.allocation(pay.id(), inv.id()), T0);
        TX.executeWithoutResult(s -> {
            posting.postInvoiceIssued(inv);
            posting.postPaymentReceived(pay);
            posting.postAllocation(alloc);
        });
        assertThat(accountBalance(t, "ACCOUNTS_RECEIVABLE")).isEqualTo(40_000);   // 100k owed - 60k applied
        assertThat(accountBalance(t, "REVENUE")).isEqualTo(-100_000);             // credit balance
        assertThat(accountBalance(t, "CASH")).isEqualTo(60_000);
        assertThat(accountBalance(t, "UNAPPLIED_RECEIPTS")).isZero();             // fully applied
    }

    // ---- transaction participation ----------------------------------------------------------

    @Test
    void refusesToRunOutsideATransaction() {
        TenantId t = newTenant();
        assertThatThrownBy(() -> posting.postInvoiceIssued(invoice(t, "inv-1", 100)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("inside the caller's transaction");
        assertThat(journalCount(t)).isZero();
    }

    @Test
    void callerRollbackDiscardsThePosting() {
        TenantId t = newTenant();
        TX.executeWithoutResult(s -> {
            posting.postInvoiceIssued(invoice(t, "inv-1", 100));
            s.setRollbackOnly();
        });
        assertThat(journalCount(t)).isZero();
    }

    @Test
    void failureAfterPartialPostingRollsBackEverything() {
        TenantId t = newTenant();
        Invoice inv = invoice(t, "inv-1", 100);
        assertThatThrownBy(() -> TX.executeWithoutResult(s -> {
            posting.postInvoiceIssued(inv);                        // journal 1 posted and sealed
            posting.postPaymentReceived(payment(t, "pay-1", 50));  // journal 2 posted and sealed
            // Same operation key as journal 1, different amount: conflict aborts the transaction.
            posting.postInvoiceIssued(Invoice.issue(Ids.newId(), t, "billing", "inv-1", usd(999), T0, null, HASH));
        })).isInstanceOf(JournalConflictException.class);
        assertThat(journalCount(t)).as("all three postings rolled back together").isZero();
    }

    @Test
    void failureBetweenHeaderAndLinesLeavesNothing() {
        TenantId t = newTenant();
        JournalTransaction j = Postings.invoiceIssued(Ids.newId(), invoice(t, "inv-1", 100), T0);
        assertThatThrownBy(() -> TX.executeWithoutResult(s -> {
            new JournalRepository(JDBC).insertHeaderIfAbsent(j);
            throw new IllegalStateException("simulated crash before lines");
        })).isInstanceOf(IllegalStateException.class);
        assertThat(journalCount(t)).isZero();
    }

    // ---- idempotency ------------------------------------------------------------------------

    @Test
    void identicalRepostReturnsOriginalWithoutSecondEffect() {
        TenantId t = newTenant();
        Invoice inv = invoice(t, "inv-1", 100);
        PostingResult first = TX.execute(s -> posting.postInvoiceIssued(inv));
        PostingResult again = TX.execute(s -> posting.postInvoiceIssued(inv));

        assertThat(again).isInstanceOf(PostingResult.AlreadyPosted.class);
        assertThat(again.journal().id()).isEqualTo(first.journal().id());
        assertThat(journalCount(t)).isOne();
        assertThat(accountBalance(t, "ACCOUNTS_RECEIVABLE")).isEqualTo(100);
    }

    @Test
    void conflictingRepostIsRejected() {
        TenantId t = newTenant();
        TX.execute(s -> posting.postInvoiceIssued(invoice(t, "inv-1", 100)));
        assertThatThrownBy(() -> TX.execute(s -> posting.postInvoiceIssued(invoice(t, "inv-1", 101))))
                .isInstanceOf(JournalConflictException.class)
                .hasMessageContaining("invoice-issued/billing/inv-1");
        assertThat(accountBalance(t, "ACCOUNTS_RECEIVABLE")).isEqualTo(100);
    }

    @Test
    void sameOperationKeyInAnotherTenantIsIndependent() {
        TenantId a = newTenant();
        TenantId b = newTenant();
        TX.execute(s -> posting.postInvoiceIssued(invoice(a, "inv-1", 100)));
        PostingResult other = TX.execute(s -> posting.postInvoiceIssued(invoice(b, "inv-1", 200)));
        assertThat(other).isInstanceOf(PostingResult.Posted.class);
    }

    @Test
    void concurrentDuplicateOperationKeysPostExactlyOnce() throws Exception {
        TenantId t = newTenant();
        Invoice inv = invoice(t, "inv-1", 1_000);
        int threads = 8;
        CyclicBarrier start = new CyclicBarrier(threads);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<PostingResult>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit((Callable<PostingResult>) () -> {
                    start.await(10, TimeUnit.SECONDS);
                    return TX.execute(s -> posting.postInvoiceIssued(inv));
                }));
            }
            List<PostingResult> results = new ArrayList<>();
            for (Future<PostingResult> f : futures) {
                results.add(f.get(30, TimeUnit.SECONDS));
            }
            assertThat(results).filteredOn(r -> r instanceof PostingResult.Posted).hasSize(1);
            assertThat(results).filteredOn(r -> r instanceof PostingResult.AlreadyPosted).hasSize(threads - 1);
            assertThat(results).extracting(r -> r.journal().operationKey()).containsOnly("invoice-issued/billing/inv-1");
        } finally {
            pool.shutdownNow();
        }
        assertThat(journalCount(t)).isOne();
        assertThat(accountBalance(t, "ACCOUNTS_RECEIVABLE")).isEqualTo(1_000);
    }

    @Test
    void concurrentConflictingOperationKeysKeepExactlyOneVersion() throws Exception {
        TenantId t = newTenant();
        int threads = 6;
        CyclicBarrier start = new CyclicBarrier(threads);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        int posted = 0;
        int conflicts = 0;
        try {
            List<Future<Boolean>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                long amount = 100 + i; // same key, different content per thread
                futures.add(pool.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    try {
                        TX.execute(s -> posting.postInvoiceIssued(invoice(t, "inv-1", amount)));
                        return true;
                    } catch (JournalConflictException e) {
                        return false;
                    }
                }));
            }
            for (Future<Boolean> f : futures) {
                if (f.get(30, TimeUnit.SECONDS)) {
                    posted++;
                } else {
                    conflicts++;
                }
            }
        } finally {
            pool.shutdownNow();
        }
        assertThat(posted).isOne();
        assertThat(conflicts).isEqualTo(threads - 1);
        assertThat(journalCount(t)).isOne();
    }

    // ---- compensation (internal) -------------------------------------------------------------

    @Test
    void compensationIsExactInverseAndNetsToZero() {
        TenantId t = newTenant();
        PostingResult original = TX.execute(s -> posting.postInvoiceIssued(invoice(t, "inv-1", 7_500)));
        PostingResult comp = TX.execute(s -> posting.compensate(t, original.journal().id()));

        assertThat(comp).isInstanceOf(PostingResult.Posted.class);
        JournalTransaction stored = journals.findCompensationOf(t, original.journal().id()).orElseThrow();
        assertThat(stored.kind()).isEqualTo(JournalKind.COMPENSATION);
        assertThat(stored.reversesJournalId()).isEqualTo(original.journal().id());
        assertThat(stored.lines()).containsExactly(
                JournalLine.credit(1, ACCOUNTS_RECEIVABLE, usd(7_500)),
                JournalLine.debit(2, REVENUE, usd(7_500)));
        assertThat(accountBalance(t, "ACCOUNTS_RECEIVABLE")).isZero();
        assertThat(accountBalance(t, "REVENUE")).isZero();
        assertThat(journalCount(t)).as("original is kept, never edited").isEqualTo(2);
    }

    @Test
    void repeatedCompensationIsIdempotentNotDouble() {
        TenantId t = newTenant();
        PostingResult original = TX.execute(s -> posting.postInvoiceIssued(invoice(t, "inv-1", 100)));
        TX.execute(s -> posting.compensate(t, original.journal().id()));
        PostingResult again = TX.execute(s -> posting.compensate(t, original.journal().id()));
        assertThat(again).isInstanceOf(PostingResult.AlreadyPosted.class);
        assertThat(journalCount(t)).isEqualTo(2);
    }

    @Test
    void compensatingACompensationIsRejected() {
        TenantId t = newTenant();
        PostingResult original = TX.execute(s -> posting.postInvoiceIssued(invoice(t, "inv-1", 100)));
        PostingResult comp = TX.execute(s -> posting.compensate(t, original.journal().id()));
        assertThatThrownBy(() -> TX.execute(s -> posting.compensate(t, comp.journal().id())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cannot itself be compensated");
    }

    @Test
    void crossTenantCompensationIsRejected() {
        TenantId owner = newTenant();
        TenantId attacker = newTenant();
        PostingResult original = TX.execute(s -> posting.postInvoiceIssued(invoice(owner, "inv-1", 100)));
        assertThatThrownBy(() -> TX.execute(s -> posting.compensate(attacker, original.journal().id())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("not found in tenant");
        assertThat(journalCount(attacker)).isZero();
        assertThat(journals.findCompensationOf(owner, original.journal().id())).isEmpty();
    }

    @Test
    void duplicateCompensationUnderDifferentKeyIsAConflict() {
        TenantId t = newTenant();
        PostingResult original = TX.execute(s -> posting.postInvoiceIssued(invoice(t, "inv-1", 100)));
        TX.execute(s -> posting.compensate(t, original.journal().id()));
        // Bypass OperationKeys: hand-build the same inverse under another key.
        JournalTransaction rogue = new JournalTransaction(Ids.newId(), t, "rogue-compensation",
                JournalKind.COMPENSATION, CurrencyCode.USD, original.journal().id(), T0,
                Postings.compensationOf(Ids.newId(), original.journal(), T0).lines());
        assertThatThrownBy(() -> TX.execute(s -> posting.post(rogue)))
                .hasStackTraceContaining("journal_transactions_single_reversal");
        assertThat(journalCount(t)).isEqualTo(2);
    }
}
