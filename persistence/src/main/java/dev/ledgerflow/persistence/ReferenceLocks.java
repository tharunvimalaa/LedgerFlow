package dev.ledgerflow.persistence;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Transaction-scoped lock on one invoice identity (tenant, source, externalRef), whether or not the
 * invoice exists yet. It closes the missing-invoice race (ADR-0007): invoice creation and the
 * matching of a payment that names the invoice both take it first, so one of them always sees the
 * other's committed result.
 *
 * <p>Implemented with {@code pg_advisory_xact_lock} on a 64-bit hash of the identity. It is
 * released at commit or rollback, so no lock can leak. A hash collision only makes two unrelated
 * references serialise, which is safe. A transaction holds at most one reference lock, and always
 * takes it before any row lock (order: reference, invoice, payment).
 */
final class ReferenceLocks {

    private ReferenceLocks() {
    }

    static void lock(JdbcClient jdbc, TenantId tenant, InvoiceReference reference) {
        if (!reference.isQualified()) {
            throw new IllegalArgumentException("only a source-qualified reference identifies an invoice: " + reference);
        }
        jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))")
                .param("key", "invoice-ref/" + tenant.value() + "/" + reference.source() + "/" + reference.externalRef())
                .query((rs, row) -> null)
                .list();
    }
}
