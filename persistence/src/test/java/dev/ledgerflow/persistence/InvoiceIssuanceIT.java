package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.Invoice;
import dev.ledgerflow.domain.invoice.InvoiceCanonicalForm;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceStatus;
import dev.ledgerflow.domain.invoice.InvoiceSubmission;
import dev.ledgerflow.domain.ledger.AccountCode;
import dev.ledgerflow.domain.ledger.JournalLine;
import dev.ledgerflow.domain.ledger.JournalTransaction;
import dev.ledgerflow.domain.ledger.OperationKeys;
import dev.ledgerflow.domain.payment.ReconciliationState;
import dev.ledgerflow.persistence.InvoiceIssuanceService.Outcome;
import dev.ledgerflow.persistence.ReconciliationFaults.Point;
import java.math.BigInteger;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** Transactional, idempotent invoice issuance (Stage 1D). */
class InvoiceIssuanceIT extends ReconciliationTestSupport {

    private final JournalRepository journalRepo = new JournalRepository(JDBC);

    @Test
    void createsTheInvoiceAndItsIssuanceJournalTogether() {
        TenantId t = tenant();
        InvoiceSubmission s = new InvoiceSubmission(t, "billing", "inv-1", usd(12_500), T0, T0.plusSeconds(86_400));
        InvoiceIssuanceService.Result r = issuance.issue(s);

        assertThat(r.outcome()).isEqualTo(Outcome.CREATED);
        Invoice stored = invoice(t, "inv-1");
        assertThat(stored).isEqualTo(r.invoice());
        assertThat(stored.status()).isEqualTo(InvoiceStatus.OPEN);
        assertThat(stored.payloadHash()).isEqualTo(InvoiceCanonicalForm.hash(1, s)).isEqualTo(r.submittedHash());

        JournalTransaction j = journalRepo.findByOperationKey(t, OperationKeys.invoiceIssued("billing", "inv-1")).orElseThrow();
        assertThat(j.id()).isEqualTo(r.journalId());
        assertThat(j.lines()).containsExactly(JournalLine.debit(1, AccountCode.ACCOUNTS_RECEIVABLE, usd(12_500)),
                JournalLine.credit(2, AccountCode.REVENUE, usd(12_500)));
        assertThat(balance(t, "ACCOUNTS_RECEIVABLE")).isEqualTo(BigInteger.valueOf(12_500));
    }

    @Test
    void anIdenticalRetryReturnsTheOriginal() {
        TenantId t = tenant();
        InvoiceIssuanceService.Result first = issue(t, "inv-1", 10_000);
        List<Long> before = footprint(t);
        for (int i = 0; i < 3; i++) {
            InvoiceIssuanceService.Result again = issue(t, "inv-1", 10_000);
            assertThat(again.outcome()).isEqualTo(Outcome.REPLAYED);
            assertThat(again.invoice()).isEqualTo(first.invoice());
            assertThat(again.journalId()).isNull();
        }
        assertThat(footprint(t)).isEqualTo(before);
    }

    @Test
    void anIdenticalRetryOfAPartlyPaidInvoiceIsStillAReplay() {
        TenantId t = tenant();
        issue(t, "inv-1", 10_000);
        pay(t, "pay-1", INV, 4_000);
        InvoiceIssuanceService.Result again = issue(t, "inv-1", 10_000);
        assertThat(again.outcome()).isEqualTo(Outcome.REPLAYED);
        assertThat(again.invoice().allocated()).isEqualTo(usd(4_000));
    }

    static Stream<InvoiceSubmission> conflictingVersions() {
        TenantId t = TenantId.of("placeholder");
        return Stream.of(
                new InvoiceSubmission(t, "billing", "inv-1", usd(10_001), T0, null),
                new InvoiceSubmission(t, "billing", "inv-1", usd(10_000), T0.plusSeconds(1), null),
                new InvoiceSubmission(t, "billing", "inv-1", usd(10_000), T0, T0.plusSeconds(3_600)));
    }

    @ParameterizedTest
    @MethodSource("conflictingVersions")
    void aConflictingRetryKeepsTheOriginalAndWritesNothing(InvoiceSubmission template) {
        TenantId t = tenant();
        InvoiceIssuanceService.Result first = issuance.issue(new InvoiceSubmission(t, "billing", "inv-1", usd(10_000), T0, null));
        List<Long> before = footprint(t);

        InvoiceSubmission conflicting = new InvoiceSubmission(t, template.source(), template.externalRef(),
                template.amount(), template.issuedAt(), template.dueAt());
        InvoiceIssuanceService.Result r = issuance.issue(conflicting);
        assertThat(r.outcome()).isEqualTo(Outcome.CONFLICT);
        assertThat(r.invoice()).as("the original, unchanged").isEqualTo(first.invoice());
        assertThat(r.submittedHash()).isEqualTo(InvoiceCanonicalForm.hash(1, conflicting)).isNotEqualTo(r.invoice().payloadHash());
        assertThat(r.woken()).isNull();
        assertThat(footprint(t)).isEqualTo(before);
        assertThat(invoice(t, "inv-1")).isEqualTo(first.invoice());
    }

    @Test
    void theSameReferenceInAnotherTenantOrSourceIsAnotherInvoice() {
        TenantId a = tenant();
        TenantId b = tenant();
        assertThat(issue(a, "inv-1", 100).outcome()).isEqualTo(Outcome.CREATED);
        assertThat(issue(b, "inv-1", 999).outcome()).isEqualTo(Outcome.CREATED);
        assertThat(issuance.issue(invoiceSub(a, InvoiceReference.qualified("erp", "inv-1"), 555)).outcome())
                .isEqualTo(Outcome.CREATED);
        assertThat(invoice(a, "inv-1").amount()).isEqualTo(usd(100));
        assertThat(invoice(b, "inv-1").amount()).isEqualTo(usd(999));
    }

    @Test
    void aCrashBeforeTheJournalRollsTheInvoiceBack() {
        TenantId t = tenant();
        InvoiceIssuanceService faulty = new InvoiceIssuanceService(TXM, JDBC, Clock.systemUTC(),
                crashAt(Point.INVOICE_INSERTED));
        assertThatThrownBy(() -> faulty.issue(invoiceSub(t, "inv-1", 100))).isInstanceOf(SimulatedCrash.class);
        assertThat(count("invoices", t)).isZero();
        assertThat(count("journal_transactions", t)).isZero();
        assertThat(issue(t, "inv-1", 100).outcome()).isEqualTo(Outcome.CREATED);
    }

    @Test
    void concurrentIdenticalSubmissionsCreateExactlyOneInvoice() throws Exception {
        TenantId t = tenant();
        List<InvoiceIssuanceService.Result> results = race(16, i -> issuance.issue(invoiceSub(t, "inv-1", 10_000)));
        assertThat(results).filteredOn(r -> r.outcome() == Outcome.CREATED).hasSize(1);
        assertThat(results).filteredOn(r -> r.outcome() == Outcome.REPLAYED).hasSize(15);
        assertThat(results).extracting(r -> r.invoice().id()).containsOnly(invoice(t, "inv-1").id());
        assertThat(count("invoices", t)).isOne();
        assertThat(journals(t, "INVOICE_ISSUED")).isOne();
    }

    @Test
    void concurrentConflictingSubmissionsKeepOneVersion() throws Exception {
        TenantId t = tenant();
        List<InvoiceIssuanceService.Result> results =
                race(12, i -> issuance.issue(invoiceSub(t, "inv-1", 1_000 + (i % 3))));
        Invoice winner = invoice(t, "inv-1");
        assertThat(results).filteredOn(r -> r.outcome() == Outcome.CREATED).hasSize(1);
        for (InvoiceIssuanceService.Result r : results) {
            assertThat(r.invoice()).isEqualTo(winner);
            boolean same = r.submittedHash().equals(winner.payloadHash());
            assertThat(r.outcome()).isIn(same ? List.of(Outcome.CREATED, Outcome.REPLAYED) : List.of(Outcome.CONFLICT));
        }
        assertThat(results).filteredOn(r -> r.outcome() == Outcome.CONFLICT).hasSize(8);
        assertThat(journals(t, "INVOICE_ISSUED")).isOne();
    }

    @Test
    void wakeUpIsBoundedAndTheSweepFinishesTheRest() {
        TenantId t = tenant();
        List<UUID> waiting = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            waiting.add(intake.receive(paymentSub(t, "pay-" + i, INV, 1_000, T0.plusSeconds(i))).ingestion().paymentId());
        }
        InvoiceIssuanceService.Result created = issuance.issue(invoiceSub(t, "inv-1", 10_000), 2);
        assertThat(created.woken().outcomes()).extracting(o -> o.paymentId()).containsExactly(waiting.get(0), waiting.get(1));
        assertThat(created.woken().limitReached()).isTrue();
        assertThat(payment(t, waiting.get(2)).reconciliationState()).isEqualTo(ReconciliationState.AWAITING_INVOICE);

        ReconciliationService.BatchReport swept = reconciliation.sweep(t, 10);
        assertThat(swept.outcomes()).extracting(o -> o.paymentId()).containsExactlyElementsOf(waiting.subList(2, 5));
        assertThat(swept.limitReached()).isFalse();
        assertThat(invoice(t, "inv-1").allocated()).isEqualTo(usd(5_000));
    }

    @Test
    void conflictsDoNotWakeWaitingPayments() {
        TenantId t = tenant();
        issue(t, "inv-1", 10_000);
        assertThat(issue(t, "inv-1", 9_999).woken()).isNull();
    }

    private interface Call {
        InvoiceIssuanceService.Result run(int i) throws Exception;
    }

    private static List<InvoiceIssuanceService.Result> race(int n, Call call) throws Exception {
        CyclicBarrier start = new CyclicBarrier(n);
        ExecutorService pool = Executors.newFixedThreadPool(n);
        try {
            List<Future<InvoiceIssuanceService.Result>> futures = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                int k = i;
                futures.add(pool.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    return call.run(k);
                }));
            }
            List<InvoiceIssuanceService.Result> results = new ArrayList<>();
            for (Future<InvoiceIssuanceService.Result> f : futures) {
                results.add(f.get(60, TimeUnit.SECONDS));
            }
            return results;
        } finally {
            pool.shutdownNow();
        }
    }
}
