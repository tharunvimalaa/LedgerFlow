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
import dev.ledgerflow.domain.payment.PaymentSubmission;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Transport events as received ({@code payment_ingest}). V4 lifecycle: insert RECEIVED, resolve
 * once, then immutable. Loading an event recomputes and verifies its hashes ({@link PaymentEvent}).
 */
public class PaymentEventRepository {

    private static final String COLUMNS = """
            id, tenant_id, source, event_id, schema_version, payment_ref, invoice_source, invoice_ref, amount_minor,
            currency, occurred_at, received_at, hash_version, payload_hash, business_hash, status, payment_id,
            journal_id""";

    private static final String INSERT = """
            INSERT INTO payment_ingest (id, tenant_id, source, event_id, schema_version, payment_ref, invoice_source,
                                        invoice_ref, amount_minor, currency, occurred_at, received_at, hash_version,
                                        payload_hash, business_hash, status)
            VALUES (:id, :tenant, :source, :eventId, :schemaVersion, :paymentRef, :invoiceSource, :invoiceRef, :amount,
                    :currency, :occurred, :received, :hashVersion, :eventHash, :businessHash, :status)""";

    private final JdbcClient jdbc;

    public PaymentEventRepository(JdbcClient jdbc) {
        this.jdbc = Objects.requireNonNull(jdbc);
    }

    /** Strict insert of a RECEIVED event; a duplicate event key throws. */
    public void insert(PaymentEvent event) {
        bind(jdbc.sql(INSERT), event).update();
    }

    /**
     * Claims the transport event identity. With a concurrent uncommitted insert of the same key,
     * PostgreSQL blocks until that transaction ends, then inserts (it rolled back) or does nothing
     * (it committed). Uniqueness is the database's, never an application-level existence check.
     *
     * @return true if this call inserted the event
     */
    boolean insertIfAbsent(PaymentEvent event) {
        return bind(jdbc.sql(INSERT + " ON CONFLICT (tenant_id, source, event_id) DO NOTHING"), event).update() == 1;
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

    /** Every delivery resolved against one business payment, oldest receipt first. */
    public List<PaymentEvent> findByPayment(TenantId tenant, UUID paymentId) {
        return jdbc.sql("SELECT " + COLUMNS + """
                         FROM payment_ingest WHERE tenant_id = :tenant AND payment_id = :payment
                        ORDER BY received_at, id""")
                .param("tenant", tenant.value())
                .param("payment", paymentId)
                .query(PaymentEventRepository::map)
                .list();
    }

    /** Records the terminal outcome. Only a RECEIVED event can be resolved, exactly once (V4 trigger). */
    public boolean markResolved(PaymentEvent resolved) {
        return jdbc.sql("""
                UPDATE payment_ingest
                   SET status = :status, payment_id = :paymentId, journal_id = :journalId, result_code = :result
                 WHERE tenant_id = :tenant AND id = :id AND status = 'RECEIVED'""")
                .param("status", resolved.status().name())
                .param("paymentId", resolved.paymentId())
                .param("journalId", resolved.journalId())
                .param("result", resolved.resultCode())
                .param("tenant", resolved.tenantId().value())
                .param("id", resolved.id())
                .update() == 1;
    }

    private static JdbcClient.StatementSpec bind(JdbcClient.StatementSpec spec, PaymentEvent event) {
        PaymentSubmission s = event.submission();
        return spec
                .param("id", event.id())
                .param("tenant", s.tenantId().value())
                .param("source", s.source())
                .param("eventId", s.eventId())
                .param("schemaVersion", (short) s.schemaVersion())
                .param("paymentRef", s.paymentRef())
                .param("invoiceSource", invoiceSource(s.invoiceRef()))
                .param("invoiceRef", invoiceExternalRef(s.invoiceRef()))
                .param("amount", s.amount().amountMinor())
                .param("currency", s.amount().currency().name())
                .param("occurred", toDb(s.occurredAt()))
                .param("received", toDb(event.receivedAt()))
                .param("hashVersion", (short) event.hashVersion())
                .param("eventHash", event.eventHash().bytes())
                .param("businessHash", event.businessHash().bytes())
                .param("status", event.status().name());
    }

    static PaymentEvent map(ResultSet rs, int row) throws SQLException {
        PaymentSubmission submission = new PaymentSubmission(
                TenantId.of(rs.getString("tenant_id")),
                rs.getString("source"),
                rs.getString("event_id"),
                rs.getInt("schema_version"),
                rs.getString("payment_ref"),
                invoiceRef(rs),
                money(rs, "amount_minor", "currency"),
                instant(rs, "occurred_at"));
        return new PaymentEvent(
                uuid(rs, "id"),
                submission,
                instant(rs, "received_at"),
                rs.getInt("hash_version"),
                hash(rs, "payload_hash"),
                hash(rs, "business_hash"),
                PaymentEventStatus.valueOf(rs.getString("status")),
                uuid(rs, "payment_id"),
                uuid(rs, "journal_id"));
    }
}
