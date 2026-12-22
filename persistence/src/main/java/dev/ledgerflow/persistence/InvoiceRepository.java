package dev.ledgerflow.persistence;

import static dev.ledgerflow.persistence.JdbcMapping.hash;
import static dev.ledgerflow.persistence.JdbcMapping.instant;
import static dev.ledgerflow.persistence.JdbcMapping.money;
import static dev.ledgerflow.persistence.JdbcMapping.toDb;
import static dev.ledgerflow.persistence.JdbcMapping.uuid;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.Invoice;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceStatus;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Every query is tenant-scoped: an id from another tenant simply does not exist here. */
public class InvoiceRepository {

    private static final String COLUMNS = """
            id, tenant_id, source, external_ref, amount_minor, currency, issued_at, due_at,
            allocated_minor, status, version, payload_hash""";

    private final JdbcClient jdbc;

    public InvoiceRepository(JdbcClient jdbc) {
        this.jdbc = Objects.requireNonNull(jdbc);
    }

    private static final String INSERT = """
            INSERT INTO invoices (id, tenant_id, source, external_ref, amount_minor, currency, issued_at, due_at,
                                  allocated_minor, status, version, payload_hash)
            VALUES (:id, :tenant, :source, :ref, :amount, :currency, :issued, :due,
                    :allocated, :status, :version, :hash)""";

    public void insert(Invoice invoice) {
        bind(jdbc.sql(INSERT), invoice).update();
    }

    /**
     * Claims the invoice identity (tenant, source, externalRef). Blocks on a concurrent uncommitted
     * insert of the same identity until it ends. Enforced by the unique key, not a prior lookup.
     *
     * @return true if this call inserted the invoice
     */
    boolean insertIfAbsent(Invoice invoice) {
        return bind(jdbc.sql(INSERT + " ON CONFLICT (tenant_id, source, external_ref) DO NOTHING"), invoice)
                .update() == 1;
    }

    private static JdbcClient.StatementSpec bind(JdbcClient.StatementSpec spec, Invoice invoice) {
        return spec
                .param("id", invoice.id())
                .param("tenant", invoice.tenantId().value())
                .param("source", invoice.source())
                .param("ref", invoice.externalRef())
                .param("amount", invoice.amount().amountMinor())
                .param("currency", invoice.amount().currency().name())
                .param("issued", toDb(invoice.issuedAt()))
                .param("due", toDb(invoice.dueAt()))
                .param("allocated", invoice.allocated().amountMinor())
                .param("status", invoice.status().name())
                .param("version", invoice.version())
                .param("hash", invoice.payloadHash().bytes());
    }

    /** Reads and row-locks the invoice a qualified reference names, if it exists in this tenant. */
    public Optional<Invoice> lockByReference(TenantId tenant, InvoiceReference reference) {
        if (!reference.isQualified()) {
            throw new IllegalArgumentException("unqualified invoice references are never matched: " + reference);
        }
        return jdbc.sql("SELECT " + COLUMNS + """
                         FROM invoices WHERE tenant_id = :tenant AND source = :source AND external_ref = :ref
                        FOR UPDATE""")
                .param("tenant", tenant.value())
                .param("source", reference.source())
                .param("ref", reference.externalRef())
                .query(InvoiceRepository::map)
                .optional();
    }

    public Optional<Invoice> findById(TenantId tenant, UUID id) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM invoices WHERE tenant_id = :tenant AND id = :id")
                .param("tenant", tenant.value())
                .param("id", id)
                .query(InvoiceRepository::map)
                .optional();
    }

    /**
     * Reads and row-locks the invoice (SELECT ... FOR UPDATE) until the caller's transaction ends.
     * Allocation must lock the invoice before the payment (fixed order) to avoid deadlocks.
     */
    public Optional<Invoice> lockById(TenantId tenant, UUID id) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM invoices WHERE tenant_id = :tenant AND id = :id FOR UPDATE")
                .param("tenant", tenant.value())
                .param("id", id)
                .query(InvoiceRepository::map)
                .optional();
    }

    public Optional<Invoice> findByIdentity(TenantId tenant, String source, String externalRef) {
        return jdbc.sql("SELECT " + COLUMNS
                        + " FROM invoices WHERE tenant_id = :tenant AND source = :source AND external_ref = :ref")
                .param("tenant", tenant.value())
                .param("source", source)
                .param("ref", externalRef)
                .query(InvoiceRepository::map)
                .optional();
    }

    /**
     * Resolves a payment's invoice reference. Only a source-qualified reference can match; there is
     * deliberately no lookup by bare reference, so nothing can match across sources.
     */
    public Optional<Invoice> findByReference(TenantId tenant, InvoiceReference reference) {
        if (!reference.isQualified()) {
            throw new IllegalArgumentException("unqualified invoice references are never matched: " + reference);
        }
        return findByIdentity(tenant, reference.source(), reference.externalRef());
    }

    /**
     * One page of a tenant's invoices in id order (UUIDv7, so roughly creation order), strictly
     * after {@code afterId} when given, optionally of one status, at most {@code limit} rows.
     * Keyset pagination: deterministic, and rows inserted between pages are neither repeated nor
     * shift later pages. Served by {@code invoices_tenant_status_idx (tenant_id, status, id)} with
     * a status, and by {@code invoices_tenant_id_key (tenant_id, id)} without.
     */
    public List<Invoice> page(TenantId tenant, InvoiceStatus status, UUID afterId, int limit) {
        return page(tenant, status, null, null, afterId, limit);
    }

    /**
     * Invoices in id order, optionally of one status, source and/or external reference (exact match). Served by
     * {@code (tenant_id, id)} or, with a status, {@code (tenant_id, status, id)}.
     */
    public List<Invoice> page(TenantId tenant, InvoiceStatus status, String source, String externalRef, UUID afterId,
                              int limit) {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        // Only fixed fragments are concatenated; every value is a bind parameter.
        String sql = "SELECT " + COLUMNS + " FROM invoices WHERE tenant_id = :tenant"
                + (status == null ? "" : " AND status = :status")
                + (source == null ? "" : " AND source = :source")
                + (externalRef == null ? "" : " AND external_ref = :externalRef")
                + (afterId == null ? "" : " AND id > :after")
                + " ORDER BY id LIMIT :limit";
        JdbcClient.StatementSpec spec = jdbc.sql(sql).param("tenant", tenant.value()).param("limit", limit);
        if (status != null) {
            spec = spec.param("status", status.name());
        }
        if (source != null) {
            spec = spec.param("source", source);
        }
        if (externalRef != null) {
            spec = spec.param("externalRef", externalRef);
        }
        if (afterId != null) {
            spec = spec.param("after", afterId);
        }
        return spec.query(InvoiceRepository::map).list();
    }

    /**
     * Persists a new allocated total if the stored version is still {@code expectedVersion}.
     * Returns false when another transaction changed the invoice first (caller retries or fails).
     */
    public boolean updateAllocation(Invoice next, long expectedVersion) {
        return jdbc.sql("""
                UPDATE invoices
                   SET allocated_minor = :allocated, status = :status, version = :version
                 WHERE tenant_id = :tenant AND id = :id AND version = :expected""")
                .param("allocated", next.allocated().amountMinor())
                .param("status", next.status().name())
                .param("version", next.version())
                .param("tenant", next.tenantId().value())
                .param("id", next.id())
                .param("expected", expectedVersion)
                .update() == 1;
    }

    static Invoice map(ResultSet rs, int row) throws SQLException {
        return new Invoice(
                uuid(rs, "id"),
                TenantId.of(rs.getString("tenant_id")),
                rs.getString("source"),
                rs.getString("external_ref"),
                money(rs, "amount_minor", "currency"),
                instant(rs, "issued_at"),
                instant(rs, "due_at"),
                money(rs, "allocated_minor", "currency"),
                InvoiceStatus.valueOf(rs.getString("status")),
                rs.getLong("version"),
                hash(rs, "payload_hash"));
    }
}
