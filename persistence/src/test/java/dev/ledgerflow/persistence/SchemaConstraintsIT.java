package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.TenantId;
import java.util.UUID;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.transaction.TransactionSystemException;

/**
 * Database-boundary enforcement, tested with raw SQL that bypasses the Java domain on purpose:
 * even buggy or hostile application code must not be able to commit these states.
 */
class SchemaConstraintsIT extends PostgresTestSupport {

    // ---- raw helpers -------------------------------------------------------------------------

    private static UUID invoice(TenantId t, String ref, long amount) {
        return JDBC.sql("""
                INSERT INTO invoices (id, tenant_id, source, external_ref, amount_minor, currency, issued_at,
                                      allocated_minor, status, payload_hash)
                VALUES (gen_random_uuid(), :t, 'billing', :ref, :amount, 'USD', now(), 0, 'OPEN', sha256('x'::bytea))
                RETURNING id""")
                .param("t", t.value()).param("ref", ref).param("amount", amount)
                .query(UUID.class).single();
    }

    private static UUID payment(TenantId t, String ref, long amount) {
        return JDBC.sql("""
                INSERT INTO payments (id, tenant_id, source, payment_ref, invoice_ref, amount_minor, currency,
                                      unapplied_minor, status, reconciliation_state, occurred_at, payload_hash)
                VALUES (gen_random_uuid(), :t, 'ledgersim', :ref, 'inv-1', :amount, 'USD',
                        :amount, 'UNAPPLIED', 'PENDING_EVALUATION', now(), sha256('x'::bytea))
                RETURNING id""")
                .param("t", t.value()).param("ref", ref).param("amount", amount)
                .query(UUID.class).single();
    }

    private static void allocate(TenantId t, UUID paymentId, UUID invoiceId, long amount, String key) {
        JDBC.sql("""
                INSERT INTO allocations (id, tenant_id, payment_id, invoice_id, amount_minor, currency, operation_key)
                VALUES (gen_random_uuid(), :t, :p, :i, :a, 'USD', :k)""")
                .param("t", t.value()).param("p", paymentId).param("i", invoiceId).param("a", amount).param("k", key)
                .update();
    }

    /** Applies an allocation the correct way: row + both counters, in one transaction. */
    private static void allocateConsistently(TenantId t, UUID paymentId, UUID invoiceId, long amount, String key) {
        TX.executeWithoutResult(s -> {
            allocate(t, paymentId, invoiceId, amount, key);
            JDBC.sql("""
                    UPDATE invoices SET allocated_minor = allocated_minor + :a,
                           status = CASE WHEN allocated_minor + :a = amount_minor THEN 'PAID' ELSE 'PARTIALLY_PAID' END
                     WHERE id = :i""").param("a", amount).param("i", invoiceId).update();
            JDBC.sql("""
                    UPDATE payments SET unapplied_minor = unapplied_minor - :a,
                           status = CASE WHEN unapplied_minor - :a = 0 THEN 'APPLIED' ELSE 'PARTIALLY_APPLIED' END
                     WHERE id = :p""").param("a", amount).param("p", paymentId).update();
        });
    }

    // ---- tests -------------------------------------------------------------------------------

    @Nested
    class Amounts {

        @Test
        void invoiceAmountMustBePositive() {
            TenantId t = newTenant();
            assertThatThrownBy(() -> invoice(t, "inv-0", 0))
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("invoices_amount_positive");
            // -1 also violates allocation bounds (0 <= allocated <= amount); either CHECK may report first.
            assertThatThrownBy(() -> invoice(t, "inv-neg", -1))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageMatching("(?s).*(invoices_amount_positive|invoices_allocation_bounds).*");
        }

        @Test
        void paymentAmountMustBePositive() {
            TenantId t = newTenant();
            assertThatThrownBy(() -> payment(t, "pay-0", 0))
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("payments_amount_positive");
        }

        @Test
        void currencyMustBeUsd() {
            TenantId t = newTenant();
            UUID id = invoice(t, "inv-1", 100);
            assertThatThrownBy(() -> JDBC.sql("""
                    INSERT INTO invoices (id, tenant_id, source, external_ref, amount_minor, currency, issued_at,
                                          status, payload_hash)
                    VALUES (gen_random_uuid(), :t, 'billing', 'inv-eur', 100, 'EUR', now(), 'OPEN', sha256('x'::bytea))""")
                    .param("t", t.value()).update())
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("invoices_currency_usd");
            assertThat(id).isNotNull();
        }

        @Test
        void bigintRangeIsTheHardLimit() {
            TenantId t = newTenant();
            assertThatCode(() -> invoice(t, "inv-max", Long.MAX_VALUE)).doesNotThrowAnyException();
            assertThatThrownBy(() -> JDBC.sql("SELECT CAST(:v AS bigint) + 1").param("v", Long.MAX_VALUE)
                    .query(Long.class).single())
                    .isInstanceOf(DataAccessException.class).hasMessageContaining("out of range");
        }
    }

    @Nested
    class Identity {

        @Test
        void invoiceIdentityIsUniquePerTenantAndSource() {
            TenantId t = newTenant();
            invoice(t, "inv-1", 100);
            assertThatThrownBy(() -> invoice(t, "inv-1", 100))
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("invoices_identity_key");
        }

        @Test
        void sameReferenceInAnotherTenantIsIndependent() {
            invoice(newTenant(), "inv-1", 100);
            assertThatCode(() -> invoice(newTenant(), "inv-1", 100)).doesNotThrowAnyException();
        }

        @Test
        void paymentBusinessIdentityIsUnique() {
            TenantId t = newTenant();
            payment(t, "pay-1", 100);
            assertThatThrownBy(() -> payment(t, "pay-1", 100))
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("payments_identity_key");
        }

        @Test
        void transportEventIdIsUnique() {
            TenantId t = newTenant();
            String sql = """
                    INSERT INTO payment_ingest (id, tenant_id, source, event_id, payment_ref, amount_minor, currency,
                                                occurred_at, payload_hash, status)
                    VALUES (gen_random_uuid(), :t, 'ledgersim', 'evt-1', 'pay-1', 100, 'USD', now(), sha256('x'::bytea), 'RECEIVED')""";
            JDBC.sql(sql).param("t", t.value()).update();
            assertThatThrownBy(() -> JDBC.sql(sql).param("t", t.value()).update())
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("payment_ingest_event_key");
        }

        @Test
        void resolvedEventMustReferenceAPayment() {
            TenantId t = newTenant();
            assertThatThrownBy(() -> JDBC.sql("""
                    INSERT INTO payment_ingest (id, tenant_id, source, event_id, payment_ref, amount_minor, currency,
                                                occurred_at, payload_hash, status, result_code)
                    VALUES (gen_random_uuid(), :t, 'ledgersim', 'evt-1', 'pay-1', 100, 'USD', now(), sha256('x'::bytea),
                            'PROCESSED', 'MATCHED')""").param("t", t.value()).update())
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("payment_ingest_resolved_has_payment");
        }

        @Test
        void invoiceSourceRequiresInvoiceRef() {
            TenantId t = newTenant();
            assertThatThrownBy(() -> JDBC.sql("""
                    INSERT INTO payments (id, tenant_id, source, payment_ref, invoice_source, amount_minor, currency,
                                          unapplied_minor, status, reconciliation_state, occurred_at, payload_hash)
                    VALUES (gen_random_uuid(), :t, 'ledgersim', 'pay-1', 'billing', 100, 'USD',
                            100, 'UNAPPLIED', 'PENDING_EVALUATION', now(), sha256('x'::bytea))""").param("t", t.value()).update())
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("payments_invoice_source_needs_ref");
        }

        @Test
        void awaitingInvoiceRequiresQualifiedReference() {
            TenantId t = newTenant();
            // payment() stores an unqualified reference ('inv-1', no source).
            UUID pay = payment(t, "pay-1", 100);
            assertThatThrownBy(() -> JDBC.sql("UPDATE payments SET reconciliation_state = 'AWAITING_INVOICE' WHERE id = :p")
                    .param("p", pay).update())
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("payments_awaiting_has_ref");
        }

        @Test
        void invoiceIdentityAndAmountCannotBeEdited() {
            TenantId t = newTenant();
            UUID id = invoice(t, "inv-1", 100);
            assertThatThrownBy(() -> JDBC.sql("UPDATE invoices SET amount_minor = 50 WHERE id = :id").param("id", id).update())
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("immutable");
            assertThatThrownBy(() -> JDBC.sql("UPDATE invoices SET external_ref = 'inv-2' WHERE id = :id").param("id", id).update())
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("immutable");
        }

        @Test
        void invoicesAndPaymentsCannotBeDeleted() {
            TenantId t = newTenant();
            UUID inv = invoice(t, "inv-1", 100);
            UUID pay = payment(t, "pay-1", 100);
            assertThatThrownBy(() -> JDBC.sql("DELETE FROM invoices WHERE id = :id").param("id", inv).update())
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("immutable");
            assertThatThrownBy(() -> JDBC.sql("DELETE FROM payments WHERE id = :id").param("id", pay).update())
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("immutable");
        }
    }

    @Nested
    class TenantIsolation {

        @Test
        void allocationCannotLinkAnotherTenantsInvoice() {
            TenantId a = newTenant();
            TenantId b = newTenant();
            UUID paymentA = payment(a, "pay-1", 100);
            UUID invoiceB = invoice(b, "inv-1", 100);
            assertThatThrownBy(() -> allocate(a, paymentA, invoiceB, 100, "alloc-1"))
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("allocations_invoice_fk");
        }

        @Test
        void allocationCannotLinkAnotherTenantsPayment() {
            TenantId a = newTenant();
            TenantId b = newTenant();
            UUID paymentB = payment(b, "pay-1", 100);
            UUID invoiceA = invoice(a, "inv-1", 100);
            assertThatThrownBy(() -> allocate(a, paymentB, invoiceA, 100, "alloc-1"))
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("allocations_payment_fk");
        }

        @Test
        void eventCannotPointAtAnotherTenantsPayment() {
            TenantId a = newTenant();
            UUID paymentB = payment(newTenant(), "pay-1", 100);
            assertThatThrownBy(() -> JDBC.sql("""
                    INSERT INTO payment_ingest (id, tenant_id, source, event_id, payment_ref, amount_minor, currency,
                                                occurred_at, payload_hash, status, payment_id, result_code)
                    VALUES (gen_random_uuid(), :t, 'ledgersim', 'evt-1', 'pay-1', 100, 'USD', now(), sha256('x'::bytea),
                            'PROCESSED', :p, 'MATCHED')""").param("t", a.value()).param("p", paymentB).update())
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("payment_ingest_payment_fk");
        }

        @Test
        void journalLineCannotJoinAnotherTenantsJournal() {
            TenantId a = newTenant();
            UUID journalB = JDBC.sql("""
                    INSERT INTO journal_transactions (id, tenant_id, operation_key, kind, currency)
                    VALUES (gen_random_uuid(), :t, 'op-1', 'INVOICE_ISSUED', 'USD') RETURNING id""")
                    .param("t", newTenant().value()).query(UUID.class).single();
            assertThatThrownBy(() -> JDBC.sql("""
                    INSERT INTO journal_lines (tenant_id, journal_id, line_no, account_code, debit_minor)
                    VALUES (:t, :j, 1, 'CASH', 100)""").param("t", a.value()).param("j", journalB).update())
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("journal_lines_journal_fk");
        }
    }

    @Nested
    class AllocationBounds {

        @Test
        void consistentAllocationCommits() {
            TenantId t = newTenant();
            UUID inv = invoice(t, "inv-1", 100);
            UUID pay = payment(t, "pay-1", 100);
            allocateConsistently(t, pay, inv, 60, "alloc-1");
            assertThat(JDBC.sql("SELECT status FROM invoices WHERE id = :i").param("i", inv).query(String.class).single())
                    .isEqualTo("PARTIALLY_PAID");
        }

        @Test
        void allocationRowWithoutCounterUpdatesIsRejectedAtCommit() {
            TenantId t = newTenant();
            UUID inv = invoice(t, "inv-1", 100);
            UUID pay = payment(t, "pay-1", 100);
            assertThatThrownBy(() -> TX.executeWithoutResult(s -> allocate(t, pay, inv, 50, "alloc-1")))
                    // Deferred constraint triggers fire at COMMIT, which Spring reports as TransactionSystemException.
                    .isInstanceOf(TransactionSystemException.class)
                    .hasStackTraceContaining("does not match allocation total");
            assertThat(JDBC.sql("SELECT count(*) FROM allocations WHERE tenant_id = :t").param("t", t.value())
                    .query(Long.class).single()).isZero();
        }

        @Test
        void counterChangeWithoutAllocationRowIsRejectedAtCommit() {
            TenantId t = newTenant();
            UUID inv = invoice(t, "inv-1", 100);
            assertThatThrownBy(() -> TX.executeWithoutResult(s -> JDBC.sql(
                    "UPDATE invoices SET allocated_minor = 100, status = 'PAID' WHERE id = :i").param("i", inv).update()))
                    // Deferred constraint triggers fire at COMMIT, which Spring reports as TransactionSystemException.
                    .isInstanceOf(TransactionSystemException.class)
                    .hasStackTraceContaining("does not match allocation total");
        }

        @Test
        void overAllocationOfInvoiceIsRejected() {
            TenantId t = newTenant();
            UUID inv = invoice(t, "inv-1", 100);
            UUID p1 = payment(t, "pay-1", 80);
            UUID p2 = payment(t, "pay-2", 80);
            allocateConsistently(t, p1, inv, 80, "alloc-1");
            assertThatThrownBy(() -> allocateConsistently(t, p2, inv, 30, "alloc-2"))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("invoices_allocation_bounds");
        }

        @Test
        void overApplicationOfPaymentIsRejected() {
            TenantId t = newTenant();
            UUID i1 = invoice(t, "inv-1", 100);
            UUID i2 = invoice(t, "inv-2", 100);
            UUID pay = payment(t, "pay-1", 100);
            allocateConsistently(t, pay, i1, 70, "alloc-1");
            // unapplied would become -10: rejected by the bounds CHECK (or the status CHECK, which
            // PostgreSQL may evaluate first; both forbid the state).
            assertThatThrownBy(() -> allocateConsistently(t, pay, i2, 40, "alloc-2"))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageMatching("(?s).*(payments_unapplied_bounds|payments_status_consistent).*");
        }

        @Test
        void statusMustMatchCounters() {
            TenantId t = newTenant();
            UUID inv = invoice(t, "inv-1", 100);
            assertThatThrownBy(() -> JDBC.sql("UPDATE invoices SET status = 'PAID' WHERE id = :i").param("i", inv).update())
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("invoices_status_consistent");
        }

        @Test
        void allocationOperationKeyIsUniquePerTenant() {
            TenantId t = newTenant();
            UUID inv = invoice(t, "inv-1", 100);
            UUID pay = payment(t, "pay-1", 100);
            allocateConsistently(t, pay, inv, 10, "alloc-1");
            assertThatThrownBy(() -> allocateConsistently(t, pay, inv, 10, "alloc-1"))
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("allocations_operation_key");
        }

        @Test
        void allocationsAreImmutable() {
            TenantId t = newTenant();
            UUID inv = invoice(t, "inv-1", 100);
            UUID pay = payment(t, "pay-1", 100);
            allocateConsistently(t, pay, inv, 10, "alloc-1");
            assertThatThrownBy(() -> JDBC.sql("UPDATE allocations SET amount_minor = 5 WHERE tenant_id = :t")
                    .param("t", t.value()).update())
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("immutable");
            assertThatThrownBy(() -> JDBC.sql("DELETE FROM allocations WHERE tenant_id = :t").param("t", t.value()).update())
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("immutable");
            assertThatThrownBy(() -> JDBC.sql("TRUNCATE allocations CASCADE").update())
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("immutable");
        }
    }

    @Nested
    class JournalStructure {

        private UUID journal(TenantId t, String key) {
            return JDBC.sql("""
                    INSERT INTO journal_transactions (id, tenant_id, operation_key, kind, currency)
                    VALUES (gen_random_uuid(), :t, :k, 'INVOICE_ISSUED', 'USD') RETURNING id""")
                    .param("t", t.value()).param("k", key).query(UUID.class).single();
        }

        @Test
        void lineMustHaveExactlyOnePositiveSide() {
            TenantId t = newTenant();
            UUID j = journal(t, "op-1");
            String sql = "INSERT INTO journal_lines (tenant_id, journal_id, line_no, account_code, debit_minor, credit_minor) "
                    + "VALUES (:t, :j, :n, 'CASH', :d, :c)";
            assertThatThrownBy(() -> JDBC.sql(sql).param("t", t.value()).param("j", j).param("n", 1).param("d", 10).param("c", 10).update())
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("journal_lines_exactly_one_side");
            assertThatThrownBy(() -> JDBC.sql(sql).param("t", t.value()).param("j", j).param("n", 2).param("d", 0).param("c", 0).update())
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("journal_lines_exactly_one_side");
            assertThatThrownBy(() -> JDBC.sql(sql).param("t", t.value()).param("j", j).param("n", 3).param("d", -5).param("c", 0).update())
                    .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("journal_lines_amounts_nonnegative");
        }

        @Test
        void operationKeyIsUniquePerTenantOnly() {
            TenantId t = newTenant();
            journal(t, "op-1");
            assertThatThrownBy(() -> journal(t, "op-1"))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("journal_transactions_operation_key");
            assertThatCode(() -> journal(newTenant(), "op-1")).doesNotThrowAnyException();
        }

        @Test
        void compensationMustReferenceOriginalExactlyOnce() {
            TenantId t = newTenant();
            UUID original = journal(t, "op-1");
            String sql = """
                    INSERT INTO journal_transactions (id, tenant_id, operation_key, kind, currency, reverses_journal_id)
                    VALUES (gen_random_uuid(), :t, :k, 'COMPENSATION', 'USD', :r)""";
            assertThatThrownBy(() -> JDBC.sql(sql).param("t", t.value()).param("k", "comp-0").param("r", null).update())
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("journal_transactions_compensation_links");
            JDBC.sql(sql).param("t", t.value()).param("k", "comp-1").param("r", original).update();
            assertThatThrownBy(() -> JDBC.sql(sql).param("t", t.value()).param("k", "comp-2").param("r", original).update())
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("journal_transactions_single_reversal");
        }
    }

    @Nested
    class Exceptions {

        @Test
        void evidenceMustBeJsonObjectAndOneOpenIssuePerPaymentAndReason() {
            TenantId t = newTenant();
            UUID pay = payment(t, "pay-1", 100);
            String sql = """
                    INSERT INTO reconciliation_exceptions (id, tenant_id, payment_id, reason_code, evidence_json, operation_key)
                    VALUES (gen_random_uuid(), :t, :p, 'MISSING_REFERENCE', CAST(:e AS jsonb), :k)""";
            assertThatThrownBy(() -> JDBC.sql(sql).param("t", t.value()).param("p", pay).param("e", "[1]").param("k", "k0").update())
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("reconciliation_exceptions_evidence_object");
            JDBC.sql(sql).param("t", t.value()).param("p", pay).param("e", "{}").param("k", "k1").update();
            assertThatThrownBy(() -> JDBC.sql(sql).param("t", t.value()).param("p", pay).param("e", "{}").param("k", "k2").update())
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("reconciliation_exceptions_open_unique");
        }

        @Test
        void unknownReasonIsRejected() {
            TenantId t = newTenant();
            assertThatThrownBy(() -> JDBC.sql("""
                    INSERT INTO reconciliation_exceptions (id, tenant_id, reason_code, evidence_json, operation_key)
                    VALUES (gen_random_uuid(), :t, 'FUZZY_GUESS', '{}', 'k1')""").param("t", t.value()).update())
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("reconciliation_exceptions_reason_valid");
        }
    }
}
