package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.Ids;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.Invoice;
import dev.ledgerflow.domain.invoice.InvoiceCanonicalForm;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceSubmission;
import dev.ledgerflow.domain.ledger.AccountCode;
import dev.ledgerflow.domain.ledger.Allocation;
import dev.ledgerflow.domain.ledger.JournalKind;
import dev.ledgerflow.domain.ledger.JournalLine;
import dev.ledgerflow.domain.ledger.JournalTransaction;
import dev.ledgerflow.domain.ledger.OperationKeys;
import dev.ledgerflow.domain.ledger.Postings;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import dev.ledgerflow.domain.payment.Payment;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DuplicateKeyException;

/**
 * Proves the 1D checks of {@link BusinessPostingAudit} detect deliberately introduced defects in
 * invoices, allocations, counters, reconciliation states and tenant balances. Each test runs in a
 * brand-new database that is dropped afterwards, and the audit runs over the whole database.
 *
 * <p>Some defects a buggy writer could commit despite the schema (missing or orphaned journals, a
 * guessed match). Others the schema refuses, so they are introduced with triggers off
 * ({@code session_replication_role = replica}); the audit must catch them anyway.
 */
class ReconciliationAuditIT extends PostgresTestSupport {

    private static final Instant T0 = Instant.parse("2026-01-01T10:00:00.250000Z");
    private static final TenantId T = TenantId.of("recon-audit");

    private ScratchDatabase db;
    private UUID pay1;
    private UUID pay2;
    private UUID pay3;
    private UUID pay9;

    private static Money usd(long minor) {
        return Money.ofMinor(minor, CurrencyCode.USD);
    }

    private static InvoiceReference ref(String r) {
        return InvoiceReference.qualified("billing", r);
    }

    private UUID pay(String paymentRef, InvoiceReference invoiceRef, long amount) {
        return db.intake.receive(PaymentSubmission.v1(T, "ledgersim", "evt-" + paymentRef, paymentRef, invoiceRef,
                usd(amount), T0)).ingestion().paymentId();
    }

    private void issue(String r, long amount) {
        db.issuance.issue(new InvoiceSubmission(T, "billing", r, usd(amount), T0, null));
    }

    private Invoice invoice(String r) {
        return new InvoiceRepository(db.jdbc).findByIdentity(T, "billing", r).orElseThrow();
    }

    private Payment payment(UUID id) {
        return new PaymentRepository(db.jdbc).findById(T, id).orElseThrow();
    }

    private Map<String, Long> violations() {
        return db.audit.run().nonZero();
    }

    @BeforeEach
    void cleanBaseline() {
        db = new ScratchDatabase(POSTGRES, JDBC, "recon");
        new TenantRepository(db.jdbc).ensureExists(T);
        // A clean baseline exercising every 1D outcome.
        issue("inv-1", 10_000);
        pay1 = pay("pay-1", ref("inv-1"), 4_000);            // partial
        pay2 = pay("pay-2", ref("inv-1"), 9_000);            // overpayment: 6,000 applied, 3,000 residual
        pay3 = pay("pay-3", null, 1_000);                    // missing reference
        pay("pay-4", InvoiceReference.unqualified("inv-1"), 1_000); // unqualified reference
        issue("inv-2", 5_000);
        pay("pay-5", ref("inv-2"), 5_000);                   // exact
        pay("pay-6", ref("inv-9"), 700);                     // awaiting an invoice never issued
        pay("pay-7", ref("inv-2"), 2_000);                   // invoice already paid
        issue("inv-3", 2_000);
        issue("inv-4", 1_000);
        pay9 = db.ingestion.ingest(PaymentSubmission.v1(T, "ledgersim", "evt-pay-9", "pay-9", ref("inv-3"), usd(1_000),
                T0)).paymentId();                            // ingested only: PENDING_EVALUATION
        assertThat(violations()).as("clean baseline").isEmpty();
        assertThat(db.ledgerAudit.run().nonZero()).isEmpty();
    }

    @AfterEach
    void dropDatabase() {
        db.close();
    }

    // ---- invoices and their issuance journals --------------------------------------------------

    private Invoice unjournaledInvoice(String r, long amount) {
        InvoiceSubmission s = new InvoiceSubmission(T, "billing", r, usd(amount), T0, null);
        Invoice inv = Invoice.issue(Ids.newId(), T, "billing", r, usd(amount), T0, null, InvoiceCanonicalForm.hash(1, s));
        new InvoiceRepository(db.jdbc).insert(inv);
        return inv;
    }

    @Test
    void detectsAnInvoiceWithoutIssuanceJournal() {
        unjournaledInvoice("inv-x", 300); // buggy writer: invoice row only
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "invoices_missing_issuance_journal", 1L,
                "accounts_receivable_balance_off", 1L,
                "revenue_balance_off", 1L));
    }

    @Test
    void detectsAnIssuanceJournalOnTheWrongAccounts() {
        // Balanced, sealed, right kind, key and amount; but it debits CASH instead of ACCOUNTS_RECEIVABLE.
        db.tx.executeWithoutResult(s -> {
            unjournaledInvoice("inv-x", 300);
            db.posting.post(new JournalTransaction(Ids.newId(), T, OperationKeys.invoiceIssued("billing", "inv-x"),
                    JournalKind.INVOICE_ISSUED, CurrencyCode.USD, null, T0, java.util.List.of(
                    JournalLine.debit(1, AccountCode.CASH, usd(300)), JournalLine.credit(2, AccountCode.REVENUE, usd(300)))));
        });
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "invoice_issuance_journals_incorrect", 1L,
                "accounts_receivable_balance_off", 1L,
                "cash_balance_off", 1L));
    }

    @Test
    void detectsAnIssuanceJournalWithTheWrongAmount() {
        db.tamper("""
                UPDATE journal_lines SET debit_minor = CASE WHEN debit_minor > 0 THEN 9999 ELSE 0 END,
                       credit_minor = CASE WHEN credit_minor > 0 THEN 9999 ELSE 0 END
                 WHERE journal_id = (SELECT id FROM journal_transactions WHERE operation_key = 'invoice-issued/billing/inv-1')""");
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "invoice_issuance_journals_incorrect", 1L,
                "accounts_receivable_balance_off", 1L,
                "revenue_balance_off", 1L));
    }

    @Test
    void detectsAnOrphanedIssuanceJournal() {
        Invoice ghost = Invoice.issue(Ids.newId(), T, "billing", "inv-ghost", usd(250), T0, null,
                InvoiceCanonicalForm.hash(1, new InvoiceSubmission(T, "billing", "inv-ghost", usd(250), T0, null)));
        db.tx.executeWithoutResult(s -> db.posting.postInvoiceIssued(ghost)); // never stored
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "orphaned_invoice_issuance_journals", 1L,
                "accounts_receivable_balance_off", 1L,
                "revenue_balance_off", 1L));
    }

    @Test
    void detectsASecondIssuanceJournalForOneInvoice() {
        JournalTransaction again = Postings.invoiceIssued(Ids.newId(), invoice("inv-2"), T0);
        db.tx.executeWithoutResult(s -> db.posting.post(new JournalTransaction(again.id(), T,
                "invoice-issued/billing/inv-2/retry", again.kind(), again.currency(), null, T0, again.lines())));
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "orphaned_invoice_issuance_journals", 1L,
                "accounts_receivable_balance_off", 1L,
                "revenue_balance_off", 1L));
    }

    @Test
    void detectsATamperedInvoiceDueDate() {
        db.tamper("UPDATE invoices SET due_at = issued_at + interval '30 days' WHERE external_ref = 'inv-2'");
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of("invoice_hash_mismatch", 1L));
    }

    @Test
    void detectsATamperedInvoiceAmount() {
        db.tamper("UPDATE invoices SET amount_minor = 10001, status = 'PARTIALLY_PAID' WHERE external_ref = 'inv-1'");
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "invoice_hash_mismatch", 1L,
                "invoice_issuance_journals_incorrect", 1L,
                "accounts_receivable_balance_off", 1L,
                "revenue_balance_off", 1L));
    }

    // ---- allocations and their journals --------------------------------------------------------

    /** A buggy writer: allocation row and counters (the schema insists on those), but no journal. */
    @Test
    void detectsAnAllocationWithoutJournal() {
        Invoice inv = invoice("inv-3");
        Payment p = payment(pay9);
        db.tx.executeWithoutResult(s -> {
            new AllocationRepository(db.jdbc).insert(new Allocation(Ids.newId(), T, p.id(), inv.id(), usd(1_000),
                    OperationKeys.allocation(p.id(), inv.id()), T0));
            new InvoiceRepository(db.jdbc).updateAllocation(inv.withAllocation(usd(1_000)), inv.version());
            new PaymentRepository(db.jdbc).update(p.withApplication(usd(1_000)), p.version());
        });
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "allocations_missing_journal", 1L,
                "accounts_receivable_balance_off", 1L,
                "unapplied_receipts_balance_off", 1L));
    }

    @Test
    void detectsAnAllocationJournalWithTheWrongAmount() {
        db.tamper("UPDATE journal_lines SET debit_minor = CASE WHEN debit_minor > 0 THEN 3999 ELSE 0 END,"
                + " credit_minor = CASE WHEN credit_minor > 0 THEN 3999 ELSE 0 END"
                + " WHERE journal_id = (SELECT id FROM journal_transactions WHERE operation_key = 'allocation/" + pay1
                + "/" + invoice("inv-1").id() + "')");
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "allocation_journals_incorrect", 1L,
                "accounts_receivable_balance_off", 1L,
                "unapplied_receipts_balance_off", 1L));
    }

    @Test
    void detectsAnOrphanedAllocationJournal() {
        Invoice inv = invoice("inv-4");
        Allocation ghost = new Allocation(Ids.newId(), T, pay1, inv.id(), usd(100), OperationKeys.allocation(pay1, inv.id()), T0);
        db.tx.executeWithoutResult(s -> db.posting.postAllocation(ghost)); // the allocation itself was never stored
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "orphaned_allocation_journals", 1L,
                "accounts_receivable_balance_off", 1L,
                "unapplied_receipts_balance_off", 1L));
    }

    @Test
    void aSecondAllocationForTheSamePairIsRefusedByTheSchema() {
        // V3's unique (tenant, payment, invoice) holds even with triggers off.
        Invoice inv = invoice("inv-1");
        assertThatThrownBy(() -> db.tamper("INSERT INTO allocations (id, tenant_id, payment_id, invoice_id, amount_minor,"
                + " currency, operation_key) VALUES (gen_random_uuid(), '" + T.value() + "', '" + pay1 + "', '" + inv.id()
                + "', 1, 'USD', 'allocation/again')"))
                .isInstanceOf(DuplicateKeyException.class);
        assertThat(violations()).isEmpty();
    }

    @Test
    void detectsAGuessedMatchToAnInvoiceThePaymentDoesNotName() {
        // A fuzzy matcher allocates pay-9 (which names inv-3) to inv-4, fully and consistently journaled.
        Invoice wrong = invoice("inv-4");
        Payment p = payment(pay9);
        Allocation guessed = new Allocation(Ids.newId(), T, p.id(), wrong.id(), usd(1_000),
                OperationKeys.allocation(p.id(), wrong.id()), T0);
        db.tx.executeWithoutResult(s -> {
            new AllocationRepository(db.jdbc).insert(guessed);
            new InvoiceRepository(db.jdbc).updateAllocation(wrong.withAllocation(usd(1_000)), wrong.version());
            new PaymentRepository(db.jdbc).update(p.withApplication(usd(1_000)), p.version());
            db.posting.postAllocation(guessed);
        });
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of("allocations_not_matching_reference", 1L));
    }

    @Test
    void detectsACrossTenantAllocation() {
        TenantId other = TenantId.of("recon-audit-other");
        new TenantRepository(db.jdbc).ensureExists(other);
        db.issuance.issue(new InvoiceSubmission(other, "billing", "inv-3", usd(2_000), T0, null));
        UUID foreignInvoice = new InvoiceRepository(db.jdbc).findByIdentity(other, "billing", "inv-3").orElseThrow().id();
        // Tenant-scoped foreign keys refuse this; with triggers off it goes in.
        db.tamper("INSERT INTO allocations (id, tenant_id, payment_id, invoice_id, amount_minor, currency, operation_key)"
                + " VALUES (gen_random_uuid(), '" + T.value() + "', '" + pay9 + "', '" + foreignInvoice + "', 100, 'USD',"
                + " 'allocation/" + pay9 + "/" + foreignInvoice + "')");
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "cross_tenant_allocations", 1L,
                "allocations_missing_journal", 1L,
                "payment_counters_inconsistent", 1L,
                "residuals_without_review", 1L,
                "accounts_receivable_balance_off", 1L));
    }

    // ---- counters, states and review items -----------------------------------------------------

    @Test
    void detectsInvoiceCounterDrift() {
        db.tamper("UPDATE invoices SET allocated_minor = 9000, status = 'PARTIALLY_PAID' WHERE external_ref = 'inv-1'");
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of("invoice_counters_inconsistent", 1L));
    }

    @Test
    void detectsAnInvoiceStatusThatDisagreesWithItsAllocations() {
        // Counter right, status wrong: an OPEN invoice that has been partly paid. The V2 CHECK refuses
        // this pair only together with the counter, so drop the counter too and compare with the rows.
        db.tamper("UPDATE invoices SET allocated_minor = 0, status = 'OPEN' WHERE external_ref = 'inv-1'");
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of("invoice_counters_inconsistent", 1L));
    }

    @Test
    void detectsPaymentCounterDrift() {
        db.tamper("UPDATE payments SET unapplied_minor = 2500 WHERE id = '" + pay2 + "'");
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "payment_counters_inconsistent", 1L,
                "unapplied_receipts_balance_off", 1L));
    }

    @Test
    void detectsADiscardedResidual() {
        // The 3,000 overpayment residual is silently written off.
        db.tamper("UPDATE payments SET unapplied_minor = 0, status = 'APPLIED', reconciliation_state = 'RECONCILED'"
                + " WHERE id = '" + pay2 + "'");
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "payment_counters_inconsistent", 1L,
                "unapplied_receipts_balance_off", 1L,
                "review_items_inconsistent", 1L));
    }

    @Test
    void detectsAResidualWithoutItsReviewItem() {
        db.tamper("DELETE FROM reconciliation_exceptions WHERE payment_id = '" + pay2 + "'");
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "reconciliation_states_inconsistent", 1L,
                "residuals_without_review", 1L));
    }

    @Test
    void detectsAReconciledPaymentResetToPending() {
        db.tamper("UPDATE payments SET reconciliation_state = 'PENDING_EVALUATION' WHERE id = '" + pay1 + "'");
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of("reconciliation_states_inconsistent", 1L));
    }

    @Test
    void detectsAReviewItemWithTheWrongReason() {
        db.tamper("UPDATE reconciliation_exceptions SET reason_code = 'UNQUALIFIED_REFERENCE' WHERE payment_id = '"
                + pay3 + "'");
        assertThat(violations()).containsExactlyInAnyOrderEntriesOf(Map.of(
                "reconciliation_states_inconsistent", 1L,
                "review_items_inconsistent", 1L));
    }

    // ---- overflow-safe aggregation -------------------------------------------------------------

    @Test
    void balancesBeyondTheRangeOfLongAreAuditedExactly() {
        TenantId big = TenantId.of("recon-audit-big");
        new TenantRepository(db.jdbc).ensureExists(big);
        long amount = 4_000_000_000_000_000_000L; // three of these exceed Long.MAX_VALUE (about 9.22e18)
        for (int i = 0; i < 3; i++) {
            db.issuance.issue(new InvoiceSubmission(big, "billing", "big-" + i, usd(amount), T0, null));
            db.intake.receive(PaymentSubmission.v1(big, "ledgersim", "evt-big-" + i, "pay-big-" + i, ref("big-" + i),
                    usd(amount - 1), T0));
        }
        assertThat(db.audit.run(big).nonZero()).as("12e18 receivable and cash audit clean").isEmpty();
        assertThat(db.ledgerAudit.run().nonZero()).isEmpty();
        assertThat(db.jdbc.sql("SELECT sum(amount_minor)::text FROM invoices WHERE tenant_id = :t")
                .param("t", big.value()).query(String.class).single()).isEqualTo("12000000000000000000");

        // An off-by-one minor unit at that scale is still found.
        db.tamper("UPDATE journal_lines SET debit_minor = debit_minor + 1 WHERE tenant_id = '" + big.value()
                + "' AND account_code = 'ACCOUNTS_RECEIVABLE' AND debit_minor > 0 AND line_no = 1"
                + " AND journal_id = (SELECT id FROM journal_transactions WHERE operation_key = 'invoice-issued/billing/big-0')");
        assertThat(db.audit.run(big).nonZero()).containsEntry("accounts_receivable_balance_off", 1L)
                .containsEntry("invoice_issuance_journals_incorrect", 1L);
    }
}
