package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceSubmission;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import java.time.Clock;
import java.time.Instant;
import java.util.UUID;
import java.util.function.Consumer;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.TransactionSystemException;

/**
 * V5 enforcement, attacked with raw SQL as the restricted runtime role, bypassing every Java
 * service: an invoice or allocation commits only with its one exact business journal, a business
 * journal only with its invoice or allocation, and an allocation only against the invoice the
 * payment's own source-qualified reference names. Order inside a transaction is free; what is
 * checked is the committed state. Every refusal is asserted on PostgreSQL's structured error
 * fields (SQLState and constraint name), and every refused transaction must leave nothing behind.
 */
class BusinessJournalEnforcementIT extends PostgresTestSupport {

    private static final String SOURCE = "billing";
    private static final Instant T0 = Instant.parse("2026-01-01T10:00:00Z");

    // V5 constraint names, as reported in the error's constraint field.
    private static final String INVOICE_JOURNAL = "invoice_has_exact_issuance_journal";
    private static final String ALLOCATION_JOURNAL = "allocation_has_exact_journal";
    private static final String JOURNAL_OWNER = "business_journal_has_owner";
    private static final String MATCHING = "allocations_match_payment_reference";
    private static final String KEY_MATCHES_KIND = "journal_business_key_matches_kind";
    private static final String NO_BUSINESS_COMPENSATION = "journal_no_business_compensation";

    private static long count(String sql, TenantId t) {
        return JDBC.sql(sql).param("t", t.value()).query(Long.class).single();
    }

    /** Nothing at all was committed for tenant {@code t}. */
    private static void assertNothingCommitted(TenantId t) {
        for (String table : new String[]{"invoices", "payments", "allocations", "journal_transactions", "journal_lines"}) {
            assertThat(count("SELECT count(*) FROM " + table + " WHERE tenant_id = :t", t)).as(table).isZero();
        }
    }

    /**
     * {@code work} is rolled back at COMMIT by the deferred V5 constraint {@code constraint};
     * the error message names the specific defect, {@code detail}.
     */
    private static void assertRolledBackAtCommit(TenantId t, Consumer<TenantId> work, String constraint, String detail) {
        Throwable thrown = assertViolation(() -> TX.executeWithoutResult(s -> work.accept(t)), CHECK_VIOLATION, constraint);
        assertThat(thrown).isInstanceOf(TransactionSystemException.class).hasStackTraceContaining(detail);
    }

    /** {@code work} is refused at the offending statement (BEFORE INSERT) by {@code constraint}. */
    private static void assertRefusedImmediately(Consumer<TenantId> work, TenantId t, String constraint, String detail) {
        Throwable thrown = assertViolation(() -> TX.executeWithoutResult(s -> work.accept(t)), CHECK_VIOLATION, constraint);
        assertThat(thrown).isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining(detail);
    }

    /** A committed invoice with its exact issuance journal (raw SQL, placeholder hash). */
    private static UUID issued(TenantId t, String ref, long amount) {
        return TX.execute(s -> {
            UUID id = RawLedger.invoiceRow(JDBC, t, SOURCE, ref, amount);
            RawLedger.issuanceJournal(JDBC, t, SOURCE, ref, amount);
            return id;
        });
    }

    /** A committed payment of {@code amount} referencing {@code invoiceSource/invoiceRef} (raw SQL). */
    private static UUID paid(TenantId t, String ref, long amount, String invoiceSource, String invoiceRef) {
        return TX.execute(s -> RawLedger.paymentRow(JDBC, t, ref, amount, invoiceSource, invoiceRef));
    }

    @Nested
    class Issuance {

        @Test
        void invoiceWithItsExactJournalCommitsInEitherOrder() {
            TenantId t = newTenant();
            TX.executeWithoutResult(s -> {
                RawLedger.invoiceRow(JDBC, t, SOURCE, "inv-1", 100);
                RawLedger.issuanceJournal(JDBC, t, SOURCE, "inv-1", 100);
            });
            // Journal first, invoice second: the intermediate orphan is fine; only the commit is checked.
            TX.executeWithoutResult(s -> {
                RawLedger.issuanceJournal(JDBC, t, SOURCE, "inv-2", 250);
                RawLedger.invoiceRow(JDBC, t, SOURCE, "inv-2", 250);
            });
            assertThat(count("SELECT count(*) FROM invoices WHERE tenant_id = :t", t)).isEqualTo(2);
            assertThat(count("SELECT count(*) FROM journal_transactions WHERE tenant_id = :t", t)).isEqualTo(2);
        }

        @Test
        void invoiceWithoutJournalIsRolledBack() {
            TenantId t = newTenant();
            assertRolledBackAtCommit(t, x -> RawLedger.invoiceRow(JDBC, x, SOURCE, "inv-1", 100),
                    INVOICE_JOURNAL, "no INVOICE_ISSUED journal invoice-issued/billing/inv-1");
            // Autocommit is a transaction too: the statement's own commit is refused.
            assertViolation(() -> RawLedger.invoiceRow(JDBC, t, SOURCE, "inv-1", 100), CHECK_VIOLATION, INVOICE_JOURNAL);
            assertNothingCommitted(t);
        }

        @Test
        void journalForTheWrongAmountIsRolledBack() {
            TenantId t = newTenant();
            assertRolledBackAtCommit(t, x -> {
                RawLedger.invoiceRow(JDBC, x, SOURCE, "inv-1", 100);
                RawLedger.issuanceJournal(JDBC, x, SOURCE, "inv-1", 99);
            }, INVOICE_JOURNAL, "must be exactly line 1 ACCOUNTS_RECEIVABLE debit 100 and line 2 REVENUE credit 100");
            assertNothingCommitted(t);
        }

        @Test
        void journalOnTheWrongAccountsIsRolledBack() {
            TenantId t = newTenant();
            assertRolledBackAtCommit(t, x -> {
                RawLedger.invoiceRow(JDBC, x, SOURCE, "inv-1", 100);
                RawLedger.sealedJournal(JDBC, x, RawLedger.issuanceKey(SOURCE, "inv-1"), "INVOICE_ISSUED",
                        "CASH", "REVENUE", 100);
            }, INVOICE_JOURNAL, "must be exactly line 1 ACCOUNTS_RECEIVABLE debit 100");
            assertNothingCommitted(t);
        }

        @Test
        void journalWithSwappedSidesIsRolledBack() {
            TenantId t = newTenant();
            // Balanced and on the right two accounts, but REVENUE debited and AR credited.
            assertRolledBackAtCommit(t, x -> {
                RawLedger.invoiceRow(JDBC, x, SOURCE, "inv-1", 100);
                RawLedger.sealedJournal(JDBC, x, RawLedger.issuanceKey(SOURCE, "inv-1"), "INVOICE_ISSUED",
                        "REVENUE", "ACCOUNTS_RECEIVABLE", 100);
            }, INVOICE_JOURNAL, "must be exactly line 1 ACCOUNTS_RECEIVABLE debit 100");
            assertNothingCommitted(t);
        }

        @Test
        void journalSplitIntoMoreLinesIsRolledBack() {
            TenantId t = newTenant();
            // Same accounts, sides and total, but three lines: not the one exact posting.
            assertRolledBackAtCommit(t, x -> {
                RawLedger.invoiceRow(JDBC, x, SOURCE, "inv-1", 100);
                UUID j = JDBC.sql("""
                        INSERT INTO journal_transactions (id, tenant_id, operation_key, kind, currency)
                        VALUES (gen_random_uuid(), :t, 'invoice-issued/billing/inv-1', 'INVOICE_ISSUED', 'USD') RETURNING id""")
                        .param("t", x.value()).query(UUID.class).single();
                JDBC.sql("""
                        INSERT INTO journal_lines (tenant_id, journal_id, line_no, account_code, debit_minor, credit_minor)
                        VALUES (:t, :j, 1, 'ACCOUNTS_RECEIVABLE', 100, 0), (:t, :j, 2, 'REVENUE', 0, 60),
                               (:t, :j, 3, 'REVENUE', 0, 40)""").param("t", x.value()).param("j", j).update();
                JDBC.sql("UPDATE journal_transactions SET sealed_at = now() WHERE id = :j").param("j", j).update();
            }, INVOICE_JOURNAL, "must be exactly line 1 ACCOUNTS_RECEIVABLE debit 100");
            assertNothingCommitted(t);
        }

        @Test
        void issuanceKeyUnderAnotherKindIsRefusedImmediately() {
            TenantId t = newTenant();
            assertRefusedImmediately(x -> {
                RawLedger.invoiceRow(JDBC, x, SOURCE, "inv-1", 100);
                RawLedger.sealedJournal(JDBC, x, RawLedger.issuanceKey(SOURCE, "inv-1"), "PAYMENT_RECEIVED",
                        "ACCOUNTS_RECEIVABLE", "REVENUE", 100);
            }, t, KEY_MATCHES_KIND, "kind PAYMENT_RECEIVED does not match operation key invoice-issued/billing/inv-1");
            assertNothingCommitted(t);
        }

        @Test
        void issuanceKindUnderAnotherKeyIsRefusedImmediately() {
            TenantId t = newTenant();
            assertRefusedImmediately(x -> RawLedger.sealedJournal(JDBC, x, "op-1",
                    "INVOICE_ISSUED", "ACCOUNTS_RECEIVABLE", "REVENUE", 100),
                    t, KEY_MATCHES_KIND, "kind INVOICE_ISSUED does not match operation key op-1");
            assertNothingCommitted(t);
        }

        @Test
        void orphanedIssuanceJournalIsRolledBack() {
            TenantId t = newTenant();
            assertRolledBackAtCommit(t, x -> RawLedger.issuanceJournal(JDBC, x, SOURCE, "inv-ghost", 100),
                    JOURNAL_OWNER, "orphaned issuance journal invoice-issued/billing/inv-ghost");
            assertNothingCommitted(t);
        }

        @Test
        void issuanceJournalCannotBelongToAnotherTenantsInvoice() {
            TenantId owner = newTenant();
            issued(owner, "inv-1", 100);
            TenantId other = newTenant();
            assertRolledBackAtCommit(other, x -> RawLedger.issuanceJournal(JDBC, x, SOURCE, "inv-1", 100),
                    JOURNAL_OWNER, "no such invoice in tenant " + other.value());
            assertNothingCommitted(other);
        }

        @Test
        void secondIssuanceJournalUnderAnotherKeyIsRolledBack() {
            TenantId t = newTenant();
            issued(t, "inv-1", 100);
            assertRolledBackAtCommit(t, x -> RawLedger.sealedJournal(JDBC, x, "invoice-issued/billing/inv-1/retry",
                    "INVOICE_ISSUED", "ACCOUNTS_RECEIVABLE", "REVENUE", 100),
                    JOURNAL_OWNER, "misuses the invoice-issued key space");
            // ... and under the same key, the operation-key constraint holds as before.
            assertViolation(() -> TX.executeWithoutResult(s -> RawLedger.issuanceJournal(JDBC, t, SOURCE, "inv-1", 100)),
                    UNIQUE_VIOLATION, "journal_transactions_operation_key");
            assertThat(count("SELECT count(*) FROM journal_transactions WHERE tenant_id = :t", t)).isOne();
        }

        @Test
        void issuanceJournalCannotBeCompensated() {
            TenantId t = newTenant();
            issued(t, "inv-1", 100);
            UUID original = JDBC.sql("SELECT id FROM journal_transactions WHERE tenant_id = :t")
                    .param("t", t.value()).query(UUID.class).single();
            assertRefusedImmediately(x -> compensationHeader(x, original), t, NO_BUSINESS_COMPENSATION,
                    "business journal " + original + " (issuance, allocation or payment receipt) cannot be compensated");
            assertThat(count("SELECT count(*) FROM journal_transactions WHERE tenant_id = :t", t)).isOne();
        }
    }

    /** Inserts a compensation header reversing {@code original}: the step V5 refuses for business journals. */
    private static void compensationHeader(TenantId t, UUID original) {
        JDBC.sql("""
                INSERT INTO journal_transactions (id, tenant_id, operation_key, kind, currency, reverses_journal_id)
                VALUES (gen_random_uuid(), :t, :k, 'COMPENSATION', 'USD', :o)""")
                .param("t", t.value()).param("k", "compensation/" + original).param("o", original).update();
    }

    @Nested
    class Receipts {

        private final PaymentIngestionService ingestion =
                new PaymentIngestionService(new DataSourceTransactionManager(DATA_SOURCE), JDBC, Clock.systemUTC());

        @Test
        void ingestedPaymentReceiptCannotBeCompensated() {
            TenantId t = newTenant();
            IngestionResult r = ingestion.ingest(PaymentSubmission.v1(t, "ledgersim", "evt-1", "pay-1",
                    InvoiceReference.qualified(SOURCE, "inv-1"), Money.ofMinor(100, CurrencyCode.USD), T0));
            assertThat(r.outcome()).isEqualTo(IngestionResult.Outcome.ACCEPTED);
            assertRefusedImmediately(x -> compensationHeader(x, r.journalId()), t, NO_BUSINESS_COMPENSATION,
                    "cannot be compensated");
            assertThat(count("SELECT count(*) FROM journal_transactions WHERE tenant_id = :t", t)).isOne();
        }

        @Test
        void journalInThePaymentReceiptKeySpaceCannotBeCompensatedEvenBeforeItIsLinked() {
            TenantId t = newTenant();
            // A receipt journal no delivery links to yet: it is still a real receipt by its key.
            UUID receipt = TX.execute(s -> RawLedger.sealedJournal(JDBC, t, "payment-received/ledgersim/pay-1",
                    "PAYMENT_RECEIVED", "CASH", "UNAPPLIED_RECEIPTS", 100));
            assertRefusedImmediately(x -> compensationHeader(x, receipt), t, NO_BUSINESS_COMPENSATION,
                    "cannot be compensated");
        }

        @Test
        void genericJournalOutsideTheBusinessKeySpacesRemainsCompensable() {
            // The isolated V3 compensation mechanics (JournalIntegrityIT) still work.
            TenantId t = newTenant();
            UUID generic = TX.execute(s -> RawLedger.sealedJournal(JDBC, t, "op-1", "PAYMENT_RECEIVED",
                    "CASH", "UNAPPLIED_RECEIPTS", 100));
            assertThatCode(() -> TX.executeWithoutResult(s -> {
                UUID c = JDBC.sql("""
                        INSERT INTO journal_transactions (id, tenant_id, operation_key, kind, currency, reverses_journal_id)
                        VALUES (gen_random_uuid(), :t, 'comp-1', 'COMPENSATION', 'USD', :o) RETURNING id""")
                        .param("t", t.value()).param("o", generic).query(UUID.class).single();
                JDBC.sql("""
                        INSERT INTO journal_lines (tenant_id, journal_id, line_no, account_code, debit_minor, credit_minor)
                        VALUES (:t, :j, 1, 'CASH', 0, 100), (:t, :j, 2, 'UNAPPLIED_RECEIPTS', 100, 0)""")
                        .param("t", t.value()).param("j", c).update();
                JDBC.sql("UPDATE journal_transactions SET sealed_at = now() WHERE id = :j").param("j", c).update();
            })).doesNotThrowAnyException();
        }
    }

    @Nested
    class Allocations {

        private final DataSourceTransactionManager txm = new DataSourceTransactionManager(DATA_SOURCE);
        private final InvoiceIssuanceService issuance = new InvoiceIssuanceService(txm, JDBC, Clock.systemUTC());
        private final PaymentIngestionService ingestion = new PaymentIngestionService(txm, JDBC, Clock.systemUTC());

        /** A legitimately ingested payment (canonical hashes, accepted delivery, receipt journal). */
        private UUID ingested(TenantId t, String paymentRef, long amount) {
            IngestionResult r = ingestion.ingest(PaymentSubmission.v1(t, "ledgersim", "evt-" + paymentRef, paymentRef,
                    InvoiceReference.qualified(SOURCE, "inv-1"), Money.ofMinor(amount, CurrencyCode.USD), T0));
            assertThat(r.outcome()).isEqualTo(IngestionResult.Outcome.ACCEPTED);
            return r.paymentId();
        }

        /** Marks a fully applied payment RECONCILED, as reconciliation would. */
        private static void reconciled(UUID paymentId) {
            JDBC.sql("UPDATE payments SET reconciliation_state = 'RECONCILED' WHERE id = :p").param("p", paymentId).update();
        }

        @Test
        void allocationWithItsExactJournalCommitsInEitherOrderAndPassesTheAudit() {
            TenantId t = newTenant();
            UUID inv = issuance.issue(new InvoiceSubmission(t, SOURCE, "inv-1", Money.ofMinor(100, CurrencyCode.USD), T0, null))
                    .invoice().id();
            UUID p1 = ingested(t, "pay-1", 60);
            UUID p2 = ingested(t, "pay-2", 40);
            // Row, counters, state, journal: the natural order.
            TX.executeWithoutResult(s -> {
                RawLedger.allocate(JDBC, t, p1, inv, 60);
                reconciled(p1);
            });
            // Journal first, then counters and state, row last: only the committed state is checked.
            TX.executeWithoutResult(s -> {
                RawLedger.allocationJournal(JDBC, t, p2, inv, 40);
                RawLedger.applyCounters(JDBC, p2, inv, 40);
                reconciled(p2);
                RawLedger.allocationRow(JDBC, t, p2, inv, 40, RawLedger.allocationKey(p2, inv));
            });
            assertThat(JDBC.sql("SELECT status FROM invoices WHERE id = :i").param("i", inv).query(String.class).single())
                    .isEqualTo("PAID");
            assertThat(new BusinessPostingAudit(JDBC).run(t).nonZero()).as("business audit").isEmpty();
            assertThat(new LedgerAudit(JDBC).run().nonZero()).as("ledger audit").isEmpty();
        }

        @Test
        void allocationWithoutJournalIsRolledBack() {
            TenantId t = newTenant();
            UUID inv = issued(t, "inv-1", 100);
            UUID pay = paid(t, "pay-1", 100, SOURCE, "inv-1");
            assertRolledBackAtCommit(t, x -> {
                RawLedger.allocationRow(JDBC, x, pay, inv, 100, RawLedger.allocationKey(pay, inv));
                RawLedger.applyCounters(JDBC, pay, inv, 100);
            }, ALLOCATION_JOURNAL, "no ALLOCATION journal allocation/" + pay + "/" + inv);
            assertThat(count("SELECT count(*) FROM allocations WHERE tenant_id = :t", t)).isZero();
            assertThat(count("SELECT allocated_minor FROM invoices WHERE tenant_id = :t", t)).as("counters rolled back").isZero();
        }

        @Test
        void journalForTheWrongAmountIsRolledBack() {
            TenantId t = newTenant();
            UUID inv = issued(t, "inv-1", 100);
            UUID pay = paid(t, "pay-1", 100, SOURCE, "inv-1");
            assertRolledBackAtCommit(t, x -> {
                RawLedger.allocationRow(JDBC, x, pay, inv, 100, RawLedger.allocationKey(pay, inv));
                RawLedger.applyCounters(JDBC, pay, inv, 100);
                RawLedger.allocationJournal(JDBC, x, pay, inv, 90);
            }, ALLOCATION_JOURNAL, "must be exactly line 1 UNAPPLIED_RECEIPTS debit 100 and line 2 ACCOUNTS_RECEIVABLE credit 100");
            assertThat(count("SELECT count(*) FROM allocations WHERE tenant_id = :t", t)).isZero();
        }

        @Test
        void journalOnTheWrongAccountsIsRolledBack() {
            TenantId t = newTenant();
            UUID inv = issued(t, "inv-1", 100);
            UUID pay = paid(t, "pay-1", 100, SOURCE, "inv-1");
            // Debits CASH instead of UNAPPLIED_RECEIPTS: balanced, sealed, right kind and key.
            assertRolledBackAtCommit(t, x -> {
                RawLedger.allocationRow(JDBC, x, pay, inv, 100, RawLedger.allocationKey(pay, inv));
                RawLedger.applyCounters(JDBC, pay, inv, 100);
                RawLedger.sealedJournal(JDBC, x, RawLedger.allocationKey(pay, inv), "ALLOCATION",
                        "CASH", "ACCOUNTS_RECEIVABLE", 100);
            }, ALLOCATION_JOURNAL, "must be exactly line 1 UNAPPLIED_RECEIPTS debit 100");
            assertThat(count("SELECT count(*) FROM allocations WHERE tenant_id = :t", t)).isZero();
        }

        @Test
        void orphanedAllocationJournalIsRolledBack() {
            TenantId t = newTenant();
            UUID inv = issued(t, "inv-1", 100);
            UUID pay = paid(t, "pay-1", 100, SOURCE, "inv-1");
            assertRolledBackAtCommit(t, x -> RawLedger.allocationJournal(JDBC, x, pay, inv, 100),
                    JOURNAL_OWNER, "orphaned allocation journal allocation/" + pay + "/" + inv);
            assertThat(count("SELECT count(*) FROM journal_transactions WHERE tenant_id = :t AND kind = 'ALLOCATION'", t))
                    .isZero();
        }

        @Test
        void allocationKindUnderAMalformedKeyIsRejected() {
            TenantId t = newTenant();
            assertRolledBackAtCommit(t, x -> RawLedger.sealedJournal(JDBC, x, "allocation/not-a-uuid/x", "ALLOCATION",
                    "UNAPPLIED_RECEIPTS", "ACCOUNTS_RECEIVABLE", 100),
                    JOURNAL_OWNER, "misuses the allocation key space");
            assertRefusedImmediately(x -> RawLedger.sealedJournal(JDBC, x, "alloc-1", "ALLOCATION",
                    "UNAPPLIED_RECEIPTS", "ACCOUNTS_RECEIVABLE", 100),
                    t, KEY_MATCHES_KIND, "kind ALLOCATION does not match operation key alloc-1");
            assertNothingCommitted(t);
        }

        @Test
        void operationKeyMustBeTheDeterministicPairKey() {
            TenantId t = newTenant();
            UUID inv = issued(t, "inv-1", 100);
            UUID pay = paid(t, "pay-1", 100, SOURCE, "inv-1");
            assertRefusedImmediately(x -> RawLedger.allocationRow(JDBC, x, pay, inv, 100, "alloc/ledgersim/pay-1/1"),
                    t, MATCHING, "must be allocation/" + pay + "/" + inv);
            assertThat(count("SELECT count(*) FROM allocations WHERE tenant_id = :t", t)).isZero();
        }

        @Test
        void allocationJournalCannotBeCompensated() {
            TenantId t = newTenant();
            UUID inv = issued(t, "inv-1", 100);
            UUID pay = paid(t, "pay-1", 100, SOURCE, "inv-1");
            TX.executeWithoutResult(s -> RawLedger.allocate(JDBC, t, pay, inv, 100));
            UUID journal = JDBC.sql("SELECT id FROM journal_transactions WHERE tenant_id = :t AND kind = 'ALLOCATION'")
                    .param("t", t.value()).query(UUID.class).single();
            assertRefusedImmediately(x -> compensationHeader(x, journal), t, NO_BUSINESS_COMPENSATION,
                    "cannot be compensated");
        }
    }

    @Nested
    class Matching {

        /** The full, otherwise correct allocation transaction, against {@code inv}. */
        private static void allocate(TenantId t, UUID pay, UUID inv, long amount) {
            TX.executeWithoutResult(s -> RawLedger.allocate(JDBC, t, pay, inv, amount));
        }

        private static void assertRefused(TenantId t, UUID pay, UUID inv, String detail) {
            assertRefusedImmediately(x -> RawLedger.allocate(JDBC, x, pay, inv, 10), t, MATCHING, detail);
            assertThat(count("SELECT count(*) FROM allocations WHERE tenant_id = :t", t)).isZero();
            assertThat(count("SELECT coalesce(sum(allocated_minor), 0) FROM invoices WHERE tenant_id = :t", t)).isZero();
        }

        @Test
        void paymentAllocatesOnlyToTheInvoiceItReferences() {
            TenantId t = newTenant();
            UUID named = issued(t, "inv-1", 100);
            UUID other = issued(t, "inv-2", 100);
            UUID pay = paid(t, "pay-1", 50, SOURCE, "inv-1");
            assertRefused(t, pay, other, "references billing/inv-1, not invoice " + other);
            assertThatCode(() -> allocate(t, pay, named, 50)).doesNotThrowAnyException();
        }

        @Test
        void sameReferenceFromAnotherSourceDoesNotMatch() {
            TenantId t = newTenant();
            UUID inv = issued(t, "inv-1", 100);
            UUID pay = paid(t, "pay-1", 50, "legacy", "inv-1");
            assertRefused(t, pay, inv, "references legacy/inv-1, not invoice " + inv);
        }

        @Test
        void unqualifiedReferenceNeverMatches() {
            TenantId t = newTenant();
            UUID inv = issued(t, "inv-1", 100);
            UUID pay = paid(t, "pay-1", 50, null, "inv-1");
            assertRefused(t, pay, inv, "has no source-qualified invoice reference");
        }

        @Test
        void paymentWithoutReferenceNeverMatches() {
            TenantId t = newTenant();
            UUID inv = issued(t, "inv-1", 100);
            UUID pay = paid(t, "pay-1", 50, null, null);
            assertRefused(t, pay, inv, "has no source-qualified invoice reference");
        }

        @Test
        void sameReferenceInAnotherTenantNeverMatches() {
            TenantId a = newTenant();
            TenantId b = newTenant();
            UUID invoiceB = issued(b, "inv-1", 100);
            UUID paymentA = paid(a, "pay-1", 50, SOURCE, "inv-1");
            assertRefused(a, paymentA, invoiceB, "invoice " + invoiceB + " not found in tenant " + a.value());
            assertThat(count("SELECT allocated_minor FROM invoices WHERE tenant_id = :t", b)).isZero();
        }
    }
}
