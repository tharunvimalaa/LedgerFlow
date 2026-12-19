package dev.ledgerflow.persistence;

import dev.ledgerflow.domain.common.TenantId;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Raw-SQL writers that bypass the Java services on purpose, for database-boundary tests. Since V5
 * an invoice or allocation commits only together with its exact business journal, so these write
 * the journal too: they must run inside the caller's transaction.
 */
final class RawLedger {

    private RawLedger() {
    }

    static String issuanceKey(String source, String ref) {
        return "invoice-issued/" + source + "/" + ref;
    }

    static String allocationKey(UUID paymentId, UUID invoiceId) {
        return "allocation/" + paymentId + "/" + invoiceId;
    }

    /** Header, two lines (debit then credit) and seal, through the V3 lifecycle. Returns the journal id. */
    static UUID sealedJournal(JdbcClient jdbc, TenantId t, String key, String kind,
                              String debitAccount, String creditAccount, long amount) {
        UUID id = jdbc.sql("""
                INSERT INTO journal_transactions (id, tenant_id, operation_key, kind, currency)
                VALUES (gen_random_uuid(), :t, :k, :kind, 'USD') RETURNING id""")
                .param("t", t.value()).param("k", key).param("kind", kind).query(UUID.class).single();
        jdbc.sql("""
                INSERT INTO journal_lines (tenant_id, journal_id, line_no, account_code, debit_minor, credit_minor)
                VALUES (:t, :j, 1, :d, :a, 0), (:t, :j, 2, :c, 0, :a)""")
                .param("t", t.value()).param("j", id).param("d", debitAccount).param("c", creditAccount)
                .param("a", amount).update();
        jdbc.sql("UPDATE journal_transactions SET sealed_at = now() WHERE tenant_id = :t AND id = :j")
                .param("t", t.value()).param("j", id).update();
        return id;
    }

    /** The exact issuance journal V5 requires for invoice {@code source/ref} of {@code amount}. */
    static UUID issuanceJournal(JdbcClient jdbc, TenantId t, String source, String ref, long amount) {
        return sealedJournal(jdbc, t, issuanceKey(source, ref), "INVOICE_ISSUED", "ACCOUNTS_RECEIVABLE", "REVENUE", amount);
    }

    /** The exact allocation journal V5 requires for the allocation of {@code amount}. */
    static UUID allocationJournal(JdbcClient jdbc, TenantId t, UUID paymentId, UUID invoiceId, long amount) {
        return sealedJournal(jdbc, t, allocationKey(paymentId, invoiceId), "ALLOCATION",
                "UNAPPLIED_RECEIPTS", "ACCOUNTS_RECEIVABLE", amount);
    }

    /** A raw invoice row only (status OPEN, nothing allocated, placeholder hash). */
    static UUID invoiceRow(JdbcClient jdbc, TenantId t, String source, String ref, long amount) {
        return jdbc.sql("""
                INSERT INTO invoices (id, tenant_id, source, external_ref, amount_minor, currency, issued_at,
                                      allocated_minor, status, payload_hash)
                VALUES (gen_random_uuid(), :t, :s, :ref, :amount, 'USD', now(), 0, 'OPEN', sha256('x'::bytea))
                RETURNING id""")
                .param("t", t.value()).param("s", source).param("ref", ref).param("amount", amount)
                .query(UUID.class).single();
    }

    /** A raw payment row referencing {@code invoiceSource/invoiceRef} (either may be null). */
    static UUID paymentRow(JdbcClient jdbc, TenantId t, String ref, long amount, String invoiceSource, String invoiceRef) {
        return jdbc.sql("""
                INSERT INTO payments (id, tenant_id, source, payment_ref, invoice_source, invoice_ref, amount_minor,
                                      currency, unapplied_minor, status, reconciliation_state, occurred_at, payload_hash)
                VALUES (gen_random_uuid(), :t, 'ledgersim', :ref, :is, :ir, :amount, 'USD',
                        :amount, 'UNAPPLIED', 'PENDING_EVALUATION', now(), sha256('x'::bytea))
                RETURNING id""")
                .param("t", t.value()).param("ref", ref).param("is", invoiceSource).param("ir", invoiceRef)
                .param("amount", amount).query(UUID.class).single();
    }

    /** A raw allocation row only, under the given operation key. */
    static void allocationRow(JdbcClient jdbc, TenantId t, UUID paymentId, UUID invoiceId, long amount, String key) {
        jdbc.sql("""
                INSERT INTO allocations (id, tenant_id, payment_id, invoice_id, amount_minor, currency, operation_key)
                VALUES (gen_random_uuid(), :t, :p, :i, :a, 'USD', :k)""")
                .param("t", t.value()).param("p", paymentId).param("i", invoiceId).param("a", amount).param("k", key)
                .update();
    }

    /** Moves both counters (and statuses) by {@code amount}, as an allocation must. */
    static void applyCounters(JdbcClient jdbc, UUID paymentId, UUID invoiceId, long amount) {
        jdbc.sql("""
                UPDATE invoices SET allocated_minor = allocated_minor + :a,
                       status = CASE WHEN allocated_minor + :a = amount_minor THEN 'PAID' ELSE 'PARTIALLY_PAID' END
                 WHERE id = :i""").param("a", amount).param("i", invoiceId).update();
        jdbc.sql("""
                UPDATE payments SET unapplied_minor = unapplied_minor - :a,
                       status = CASE WHEN unapplied_minor - :a = 0 THEN 'APPLIED' ELSE 'PARTIALLY_APPLIED' END
                 WHERE id = :p""").param("a", amount).param("p", paymentId).update();
    }

    /** A complete, correct allocation: row, both counters and the exact journal. */
    static void allocate(JdbcClient jdbc, TenantId t, UUID paymentId, UUID invoiceId, long amount) {
        allocationRow(jdbc, t, paymentId, invoiceId, amount, allocationKey(paymentId, invoiceId));
        applyCounters(jdbc, paymentId, invoiceId, amount);
        allocationJournal(jdbc, t, paymentId, invoiceId, amount);
    }
}
