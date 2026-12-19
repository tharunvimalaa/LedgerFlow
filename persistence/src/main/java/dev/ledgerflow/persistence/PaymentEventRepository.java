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
import dev.ledgerflow.domain.payment.PaymentEvent;
import dev.ledgerflow.domain.payment.PaymentEventStatus;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Transport events as received ({@code payment_ingest}). */
public class PaymentEventRepository {

    private static final String COLUMNS = """
            id, tenant_id, source, event_id, payment_ref, invoice_source, invoice_ref, amount_minor, currency, occurred_at,
            received_at, payload_hash, status, payment_id, result_code""";

    private final JdbcClient jdbc;

    public PaymentEventRepository(JdbcClient jdbc) {
        this.jdbc = Objects.requireNonNull(jdbc);
    }

    public void insert(PaymentEvent event) {
        jdbc.sql("""
                INSERT INTO payment_ingest (id, tenant_id, source, event_id, payment_ref, invoice_source, invoice_ref,
                                            amount_minor, currency, occurred_at, received_at, payload_hash, status,
                                            payment_id, result_code)
                VALUES (:id, :tenant, :source, :eventId, :paymentRef, :invoiceSource, :invoiceRef, :amount,
                        :currency, :occurred, :received, :hash, :status, :paymentId, :result)""")
                .param("id", event.id())
                .param("tenant", event.tenantId().value())
                .param("source", event.source())
                .param("eventId", event.eventId())
                .param("paymentRef", event.paymentRef())
                .param("invoiceSource", invoiceSource(event.invoiceRef()))
                .param("invoiceRef", invoiceExternalRef(event.invoiceRef()))
                .param("amount", event.amount().amountMinor())
                .param("currency", event.amount().currency().name())
                .param("occurred", toDb(event.occurredAt()))
                .param("received", toDb(event.receivedAt()))
                .param("hash", event.payloadHash().bytes())
                .param("status", event.status().name())
                .param("paymentId", event.paymentId())
                .param("result", event.resultCode())
                .update();
    }

    public Optional<PaymentEvent> findById(TenantId tenant, UUID id) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM payment_ingest WHERE tenant_id = :tenant AND id = :id")
                .param("tenant", tenant.value())
                .param("id", id)
                .query(PaymentEventRepository::map)
                .optional();
    }

    public Optional<PaymentEvent> findByEventKey(TenantId tenant, String source, String eventId) {
        return jdbc.sql("SELECT " + COLUMNS
                        + " FROM payment_ingest WHERE tenant_id = :tenant AND source = :source AND event_id = :eventId")
                .param("tenant", tenant.value())
                .param("source", source)
                .param("eventId", eventId)
                .query(PaymentEventRepository::map)
                .optional();
    }

    /** Records the evaluation result. Only a RECEIVED event can be resolved, exactly once. */
    public boolean markResolved(PaymentEvent resolved) {
        return jdbc.sql("""
                UPDATE payment_ingest SET status = :status, payment_id = :paymentId, result_code = :result
                 WHERE tenant_id = :tenant AND id = :id AND status = 'RECEIVED'""")
                .param("status", resolved.status().name())
                .param("paymentId", resolved.paymentId())
                .param("result", resolved.resultCode())
                .param("tenant", resolved.tenantId().value())
                .param("id", resolved.id())
                .update() == 1;
    }

    static PaymentEvent map(ResultSet rs, int row) throws SQLException {
        return new PaymentEvent(
                uuid(rs, "id"),
                TenantId.of(rs.getString("tenant_id")),
                rs.getString("source"),
                rs.getString("event_id"),
                rs.getString("payment_ref"),
                invoiceRef(rs),
                money(rs, "amount_minor", "currency"),
                instant(rs, "occurred_at"),
                instant(rs, "received_at"),
                hash(rs, "payload_hash"),
                PaymentEventStatus.valueOf(rs.getString("status")),
                uuid(rs, "payment_id"),
                rs.getString("result_code"));
    }
}
