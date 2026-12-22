package dev.ledgerflow.persistence;

import static dev.ledgerflow.persistence.JdbcMapping.hash;
import static dev.ledgerflow.persistence.JdbcMapping.instant;
import static dev.ledgerflow.persistence.JdbcMapping.invoiceExternalRef;
import static dev.ledgerflow.persistence.JdbcMapping.invoiceRef;
import static dev.ledgerflow.persistence.JdbcMapping.invoiceSource;
import static dev.ledgerflow.persistence.JdbcMapping.money;
import static dev.ledgerflow.persistence.JdbcMapping.toDb;
import static dev.ledgerflow.persistence.JdbcMapping.uuid;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.payment.Payment;
import dev.ledgerflow.domain.payment.PaymentStatus;
import dev.ledgerflow.domain.payment.ReconciliationState;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

public class PaymentRepository {

    private static final String COLUMNS = """
            id, tenant_id, source, payment_ref, invoice_source, invoice_ref, amount_minor, currency, unapplied_minor, status,
            reconciliation_state, occurred_at, payload_hash, version""";

    private final JdbcClient jdbc;

    public PaymentRepository(JdbcClient jdbc) {
        this.jdbc = Objects.requireNonNull(jdbc);
    }

    private static final String INSERT = """
            INSERT INTO payments (id, tenant_id, source, payment_ref, invoice_source, invoice_ref, amount_minor,
                                  currency, unapplied_minor, status, reconciliation_state, occurred_at,
                                  payload_hash, version)
            VALUES (:id, :tenant, :source, :ref, :invoiceSource, :invoiceRef, :amount, :currency,
                    :unapplied, :status, :state, :occurred, :hash, :version)""";

    public void insert(Payment payment) {
        bind(jdbc.sql(INSERT), payment).update();
    }

    /**
     * Claims the business payment identity (tenant, source, paymentRef). Blocks on a concurrent
     * uncommitted insert of the same identity until it ends. Enforced by the unique key, not by a
     * prior lookup.
     *
     * @return true if this call inserted the payment
     */
    boolean insertIfAbsent(Payment payment) {
        return bind(jdbc.sql(INSERT + " ON CONFLICT (tenant_id, source, payment_ref) DO NOTHING"), payment).update() == 1;
    }

    private static JdbcClient.StatementSpec bind(JdbcClient.StatementSpec spec, Payment payment) {
        return spec
                .param("id", payment.id())
                .param("tenant", payment.tenantId().value())
                .param("source", payment.source())
                .param("ref", payment.paymentRef())
                .param("invoiceSource", invoiceSource(payment.invoiceRef()))
                .param("invoiceRef", invoiceExternalRef(payment.invoiceRef()))
                .param("amount", payment.amount().amountMinor())
                .param("currency", payment.amount().currency().name())
                .param("unapplied", payment.unapplied().amountMinor())
                .param("status", payment.status().name())
                .param("state", payment.reconciliationState().name())
                .param("occurred", toDb(payment.occurredAt()))
                .param("hash", payment.payloadHash().bytes())
                .param("version", payment.version());
    }

    public Optional<Payment> findById(TenantId tenant, UUID id) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM payments WHERE tenant_id = :tenant AND id = :id")
                .param("tenant", tenant.value())
                .param("id", id)
                .query(PaymentRepository::map)
                .optional();
    }

    /**
     * Optional filters of {@link #page}. Every non-null member must match exactly; {@code occurredFrom} is inclusive
     * and {@code occurredTo} exclusive, so adjacent ranges never overlap or leave a gap.
     */
    public record Filter(PaymentStatus status, ReconciliationState state, String source, String paymentRef,
                         String invoiceSource, String invoiceRef, Instant occurredFrom, Instant occurredTo) {
        public static final Filter NONE = new Filter(null, null, null, null, null, null, null, null);
    }

    /**
     * One page of a tenant's payments in id order (ids are UUIDv7: creation order), ascending or descending, strictly
     * after {@code afterId} in that order if given, at most {@code limit}. Ordered by the primary-key index
     * {@code (tenant_id, id)}, so a page costs the same however many payments the tenant has; filters are applied to
     * the rows that scan visits. Every value is a bind parameter; only fixed fragments are concatenated.
     */
    public List<Payment> page(TenantId tenant, Filter filter, UUID afterId, boolean descending, int limit) {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(filter, "filter");
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        StringBuilder sql = new StringBuilder("SELECT " + COLUMNS + " FROM payments WHERE tenant_id = :tenant");
        if (filter.status() != null) {
            sql.append(" AND status = :status");
        }
        if (filter.state() != null) {
            sql.append(" AND reconciliation_state = :state");
        }
        if (filter.source() != null) {
            sql.append(" AND source = :source");
        }
        if (filter.paymentRef() != null) {
            sql.append(" AND payment_ref = :ref");
        }
        if (filter.invoiceSource() != null) {
            sql.append(" AND invoice_source = :invoiceSource");
        }
        if (filter.invoiceRef() != null) {
            sql.append(" AND invoice_ref = :invoiceRef");
        }
        if (filter.occurredFrom() != null) {
            sql.append(" AND occurred_at >= :from");
        }
        if (filter.occurredTo() != null) {
            sql.append(" AND occurred_at < :to");
        }
        if (afterId != null) {
            sql.append(descending ? " AND id < :after" : " AND id > :after");
        }
        sql.append(descending ? " ORDER BY id DESC" : " ORDER BY id").append(" LIMIT :limit");
        JdbcClient.StatementSpec spec = jdbc.sql(sql.toString()).param("tenant", tenant.value()).param("limit", limit);
        if (filter.status() != null) {
            spec = spec.param("status", filter.status().name());
        }
        if (filter.state() != null) {
            spec = spec.param("state", filter.state().name());
        }
        if (filter.source() != null) {
            spec = spec.param("source", filter.source());
        }
        if (filter.paymentRef() != null) {
            spec = spec.param("ref", filter.paymentRef());
        }
        if (filter.invoiceSource() != null) {
            spec = spec.param("invoiceSource", filter.invoiceSource());
        }
        if (filter.invoiceRef() != null) {
            spec = spec.param("invoiceRef", filter.invoiceRef());
        }
        if (filter.occurredFrom() != null) {
            spec = spec.param("from", toDb(filter.occurredFrom()));
        }
        if (filter.occurredTo() != null) {
            spec = spec.param("to", toDb(filter.occurredTo()));
        }
        if (afterId != null) {
            spec = spec.param("after", afterId);
        }
        return spec.query(PaymentRepository::map).list();
    }

    /** Reads and row-locks the payment until the caller's transaction ends. Lock after the invoice. */
    public Optional<Payment> lockById(TenantId tenant, UUID id) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM payments WHERE tenant_id = :tenant AND id = :id FOR UPDATE")
                .param("tenant", tenant.value())
                .param("id", id)
                .query(PaymentRepository::map)
                .optional();
    }

    public Optional<Payment> findByIdentity(TenantId tenant, String source, String paymentRef) {
        return jdbc.sql("SELECT " + COLUMNS
                        + " FROM payments WHERE tenant_id = :tenant AND source = :source AND payment_ref = :ref")
                .param("tenant", tenant.value())
                .param("source", source)
                .param("ref", paymentRef)
                .query(PaymentRepository::map)
                .optional();
    }

    /** Payments waiting for exactly this (source-qualified) invoice, oldest first (deterministic). */
    public List<Payment> findAwaitingInvoice(TenantId tenant, String invoiceSource, String invoiceRef) {
        return jdbc.sql("SELECT " + COLUMNS + """
                         FROM payments
                        WHERE tenant_id = :tenant AND invoice_source = :source AND invoice_ref = :ref
                          AND reconciliation_state = 'AWAITING_INVOICE'
                        ORDER BY occurred_at, id""")
                .param("tenant", tenant.value())
                .param("source", invoiceSource)
                .param("ref", invoiceRef)
                .query(PaymentRepository::map)
                .list();
    }

    /** A payment with reconciliation work, at its position in the fixed order (occurred_at, tenant_id, id). */
    public record PendingPayment(TenantId tenantId, UUID paymentId, Instant occurredAt) {
    }

    private static PendingPayment pending(ResultSet rs, int row) throws SQLException {
        return new PendingPayment(TenantId.of(rs.getString("tenant_id")), uuid(rs, "id"), instant(rs, "occurred_at"));
    }

    /** Payments waiting for this qualified invoice reference, in deterministic order, at most {@code limit}. */
    public List<PendingPayment> findAwaitingInvoice(TenantId tenant, InvoiceReference reference, int limit) {
        return jdbc.sql("""
                        SELECT tenant_id, id, occurred_at FROM payments
                         WHERE tenant_id = :tenant AND invoice_source = :source AND invoice_ref = :ref
                           AND reconciliation_state = 'AWAITING_INVOICE'
                         ORDER BY occurred_at, id
                         LIMIT :limit""")
                .param("tenant", tenant.value())
                .param("source", reference.source())
                .param("ref", reference.externalRef())
                .param("limit", limit)
                .query(PaymentRepository::pending)
                .list();
    }

    /**
     * Payments with pending reconciliation work: never evaluated (PENDING_EVALUATION, e.g. after a
     * crash between ingestion and matching), or AWAITING_INVOICE although their invoice now exists
     * (e.g. a crash after invoice creation, before its wake-up). Ordered by (occurred_at,
     * tenant_id, id), strictly after {@code after} if given, at most {@code limit};
     * {@code tenant} null means every tenant.
     */
    public List<PendingPayment> findPendingWork(TenantId tenant, ReconciliationService.SweepCursor after, int limit) {
        return jdbc.sql("""
                        SELECT p.tenant_id, p.id, p.occurred_at FROM payments p
                         WHERE (CAST(:all AS boolean) OR p.tenant_id = :tenant)
                           AND (CAST(:first AS boolean)
                                OR (p.occurred_at, p.tenant_id, p.id) > (CAST(:afterAt AS timestamptz), :afterTenant, CAST(:afterId AS uuid)))
                           AND (p.reconciliation_state = 'PENDING_EVALUATION'
                                OR (p.reconciliation_state = 'AWAITING_INVOICE'
                                    AND EXISTS (SELECT 1 FROM invoices i
                                                 WHERE i.tenant_id = p.tenant_id AND i.source = p.invoice_source
                                                   AND i.external_ref = p.invoice_ref)))
                         ORDER BY p.occurred_at, p.tenant_id, p.id
                         LIMIT :limit""")
                .param("all", tenant == null)
                .param("tenant", tenant == null ? "" : tenant.value())
                .param("first", after == null)
                .param("afterAt", after == null ? null : toDb(after.occurredAt()))
                .param("afterTenant", after == null ? "" : after.tenantId().value())
                .param("afterId", after == null ? null : after.paymentId())
                .param("limit", limit)
                .query(PaymentRepository::pending)
                .list();
    }

    /**
     * Tenants that have at least one payment {@link #findPendingWork} would return, in tenant id order, strictly
     * after {@code after} if given, at most {@code limit} (Stage 2C.1: the recovery sweeper's fair traversal). One
     * bounded query over {@code tenants}; each tenant's check is a tenant-scoped lookup.
     */
    public List<TenantId> findTenantsWithPendingWork(TenantId after, int limit) {
        return jdbc.sql("""
                        SELECT t.id FROM tenants t
                         WHERE (CAST(:first AS boolean) OR t.id > :after)
                           AND EXISTS (SELECT 1 FROM payments p
                                        WHERE p.tenant_id = t.id
                                          AND (p.reconciliation_state = 'PENDING_EVALUATION'
                                               OR (p.reconciliation_state = 'AWAITING_INVOICE'
                                                   AND EXISTS (SELECT 1 FROM invoices i
                                                                WHERE i.tenant_id = p.tenant_id
                                                                  AND i.source = p.invoice_source
                                                                  AND i.external_ref = p.invoice_ref))))
                         ORDER BY t.id
                         LIMIT :limit""")
                .param("first", after == null)
                .param("after", after == null ? "" : after.value())
                .param("limit", limit)
                .query((rs, n) -> TenantId.of(rs.getString(1)))
                .list();
    }

    /** Optimistic update of the mutable fields. Returns false if the version moved on. */
    public boolean update(Payment next, long expectedVersion) {
        return jdbc.sql("""
                UPDATE payments
                   SET unapplied_minor = :unapplied, status = :status, reconciliation_state = :state, version = :version
                 WHERE tenant_id = :tenant AND id = :id AND version = :expected""")
                .param("unapplied", next.unapplied().amountMinor())
                .param("status", next.status().name())
                .param("state", next.reconciliationState().name())
                .param("version", next.version())
                .param("tenant", next.tenantId().value())
                .param("id", next.id())
                .param("expected", expectedVersion)
                .update() == 1;
    }

    static Payment map(ResultSet rs, int row) throws SQLException {
        return new Payment(
                uuid(rs, "id"),
                TenantId.of(rs.getString("tenant_id")),
                rs.getString("source"),
                rs.getString("payment_ref"),
                invoiceRef(rs),
                money(rs, "amount_minor", "currency"),
                money(rs, "unapplied_minor", "currency"),
                PaymentStatus.valueOf(rs.getString("status")),
                ReconciliationState.valueOf(rs.getString("reconciliation_state")),
                instant(rs, "occurred_at"),
                hash(rs, "payload_hash"),
                rs.getLong("version"));
    }
}
