package dev.ledgerflow.persistence;

import static dev.ledgerflow.persistence.JdbcMapping.instant;
import static dev.ledgerflow.persistence.JdbcMapping.money;
import static dev.ledgerflow.persistence.JdbcMapping.toDb;
import static dev.ledgerflow.persistence.JdbcMapping.uuid;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.ledger.Allocation;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Allocations are insert-only. The insert must happen in the same transaction as the matching
 * invoice and payment counter updates; the database rejects the commit otherwise.
 */
public class AllocationRepository {

    private static final String COLUMNS = "id, tenant_id, payment_id, invoice_id, amount_minor, currency, operation_key, created_at";

    private final JdbcClient jdbc;

    public AllocationRepository(JdbcClient jdbc) {
        this.jdbc = Objects.requireNonNull(jdbc);
    }

    public void insert(Allocation allocation) {
        jdbc.sql("""
                INSERT INTO allocations (id, tenant_id, payment_id, invoice_id, amount_minor, currency, operation_key, created_at)
                VALUES (:id, :tenant, :payment, :invoice, :amount, :currency, :key, :created)""")
                .param("id", allocation.id())
                .param("tenant", allocation.tenantId().value())
                .param("payment", allocation.paymentId())
                .param("invoice", allocation.invoiceId())
                .param("amount", allocation.amount().amountMinor())
                .param("currency", allocation.amount().currency().name())
                .param("key", allocation.operationKey())
                .param("created", toDb(allocation.createdAt()))
                .update();
    }

    public Optional<Allocation> findByOperationKey(TenantId tenant, String operationKey) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM allocations WHERE tenant_id = :tenant AND operation_key = :key")
                .param("tenant", tenant.value())
                .param("key", operationKey)
                .query(AllocationRepository::map)
                .optional();
    }

    public List<Allocation> findByInvoice(TenantId tenant, UUID invoiceId) {
        return jdbc.sql("SELECT " + COLUMNS
                        + " FROM allocations WHERE tenant_id = :tenant AND invoice_id = :invoice ORDER BY created_at, id")
                .param("tenant", tenant.value())
                .param("invoice", invoiceId)
                .query(AllocationRepository::map)
                .list();
    }

    public List<Allocation> findByPayment(TenantId tenant, UUID paymentId) {
        return jdbc.sql("SELECT " + COLUMNS
                        + " FROM allocations WHERE tenant_id = :tenant AND payment_id = :payment ORDER BY created_at, id")
                .param("tenant", tenant.value())
                .param("payment", paymentId)
                .query(AllocationRepository::map)
                .list();
    }

    static Allocation map(ResultSet rs, int row) throws SQLException {
        return new Allocation(
                uuid(rs, "id"),
                TenantId.of(rs.getString("tenant_id")),
                uuid(rs, "payment_id"),
                uuid(rs, "invoice_id"),
                money(rs, "amount_minor", "currency"),
                rs.getString("operation_key"),
                instant(rs, "created_at"));
    }
}
