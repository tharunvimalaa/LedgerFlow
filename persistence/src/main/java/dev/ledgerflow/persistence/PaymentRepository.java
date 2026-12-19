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
