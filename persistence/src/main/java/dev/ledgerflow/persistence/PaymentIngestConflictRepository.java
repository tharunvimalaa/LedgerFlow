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
import dev.ledgerflow.domain.payment.PaymentIngestConflict;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Insert-only evidence of conflicting identity reuse ({@code payment_ingest_conflicts}). */
public class PaymentIngestConflictRepository {

    private static final String COLUMNS = """
            id, tenant_id, kind, source, event_id, schema_version, payment_ref, invoice_source, invoice_ref,
            amount_minor, currency, occurred_at, received_at, hash_version, event_hash, business_hash, expected_hash,
            existing_ingest_id, conflicting_ingest_id, payment_id, created_at""";

    private final JdbcClient jdbc;

    public PaymentIngestConflictRepository(JdbcClient jdbc) {
        this.jdbc = Objects.requireNonNull(jdbc);
    }

    /** The stored evidence row, and whether this call inserted it. */
    record Recorded(PaymentIngestConflict conflict, boolean inserted) {
    }

    /**
     * Records the conflict once per attempted delivery (tenant, source, eventId, eventHash): an
     * identical retry of the same conflicting delivery returns the row recorded first.
     */
    Recorded recordIfAbsent(PaymentIngestConflict conflict) {
        PaymentEvent a = conflict.attempted();
        PaymentSubmission s = a.submission();
        boolean inserted = jdbc.sql("""
                INSERT INTO payment_ingest_conflicts (id, tenant_id, kind, source, event_id, schema_version, payment_ref,
                                                      invoice_source, invoice_ref, amount_minor, currency, occurred_at,
                                                      received_at, hash_version, event_hash, business_hash,
                                                      expected_hash, existing_ingest_id, conflicting_ingest_id,
                                                      payment_id, created_at)
                VALUES (:id, :tenant, :kind, :source, :eventId, :schemaVersion, :paymentRef, :invoiceSource,
                        :invoiceRef, :amount, :currency, :occurred, :received, :hashVersion, :eventHash,
                        :businessHash, :expectedHash, :existingIngest, :conflictingIngest, :payment, :created)
                ON CONFLICT (tenant_id, source, event_id, event_hash) DO NOTHING""")
                .param("id", conflict.id())
                .param("tenant", s.tenantId().value())
                .param("kind", conflict.kind().name())
                .param("source", s.source())
                .param("eventId", s.eventId())
                .param("schemaVersion", (short) s.schemaVersion())
                .param("paymentRef", s.paymentRef())
                .param("invoiceSource", invoiceSource(s.invoiceRef()))
                .param("invoiceRef", invoiceExternalRef(s.invoiceRef()))
                .param("amount", s.amount().amountMinor())
                .param("currency", s.amount().currency().name())
                .param("occurred", toDb(s.occurredAt()))
                .param("received", toDb(a.receivedAt()))
                .param("hashVersion", (short) a.hashVersion())
                .param("eventHash", a.eventHash().bytes())
                .param("businessHash", a.businessHash().bytes())
                .param("expectedHash", conflict.expectedHash().bytes())
                .param("existingIngest", conflict.existingIngestId())
                .param("conflictingIngest", conflict.conflictingIngestId())
                .param("payment", conflict.paymentId())
                .param("created", toDb(conflict.createdAt()))
                .update() == 1;
        PaymentIngestConflict stored = findByAttempt(s.tenantId(), s.source(), s.eventId(), a)
                .orElseThrow(() -> new IllegalStateException("conflict for event " + s.eventId()
                        + " was neither inserted nor visible"));
        return new Recorded(stored, inserted);
    }

    public Optional<PaymentIngestConflict> findById(TenantId tenant, UUID id) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM payment_ingest_conflicts WHERE tenant_id = :tenant AND id = :id")
                .param("tenant", tenant.value())
                .param("id", id)
                .query(PaymentIngestConflictRepository::map)
                .optional();
    }

    /** The evidence recorded for a stored CONFLICT delivery. */
    public Optional<PaymentIngestConflict> findByConflictingIngest(TenantId tenant, UUID ingestId) {
        return jdbc.sql("SELECT " + COLUMNS
                        + " FROM payment_ingest_conflicts WHERE tenant_id = :tenant AND conflicting_ingest_id = :ingest")
                .param("tenant", tenant.value())
                .param("ingest", ingestId)
                .query(PaymentIngestConflictRepository::map)
                .optional();
    }

    /** All conflicts recorded against one business payment, oldest first. */
    public List<PaymentIngestConflict> findByPayment(TenantId tenant, UUID paymentId) {
        return jdbc.sql("SELECT " + COLUMNS + """
                         FROM payment_ingest_conflicts WHERE tenant_id = :tenant AND payment_id = :payment
                        ORDER BY created_at, id""")
                .param("tenant", tenant.value())
                .param("payment", paymentId)
                .query(PaymentIngestConflictRepository::map)
                .list();
    }

    private Optional<PaymentIngestConflict> findByAttempt(TenantId tenant, String source, String eventId,
                                                          PaymentEvent attempted) {
        return jdbc.sql("SELECT " + COLUMNS + """
                         FROM payment_ingest_conflicts
                        WHERE tenant_id = :tenant AND source = :source AND event_id = :eventId AND event_hash = :hash""")
                .param("tenant", tenant.value())
                .param("source", source)
                .param("eventId", eventId)
                .param("hash", attempted.eventHash().bytes())
                .query(PaymentIngestConflictRepository::map)
                .optional();
    }

    static PaymentIngestConflict map(ResultSet rs, int row) throws SQLException {
        PaymentSubmission submission = new PaymentSubmission(
                TenantId.of(rs.getString("tenant_id")),
                rs.getString("source"),
                rs.getString("event_id"),
                rs.getInt("schema_version"),
                rs.getString("payment_ref"),
                invoiceRef(rs),
                money(rs, "amount_minor", "currency"),
                instant(rs, "occurred_at"));
        // The attempted delivery as it was received; it never became a stored event in its own right.
        PaymentEvent attempted = new PaymentEvent(uuid(rs, "id"), submission, instant(rs, "received_at"),
                rs.getInt("hash_version"), hash(rs, "event_hash"), hash(rs, "business_hash"),
                PaymentEventStatus.RECEIVED, null, null);
        return new PaymentIngestConflict(
                uuid(rs, "id"),
                PaymentIngestConflict.Kind.valueOf(rs.getString("kind")),
                attempted,
                hash(rs, "expected_hash"),
                uuid(rs, "existing_ingest_id"),
                uuid(rs, "conflicting_ingest_id"),
                uuid(rs, "payment_id"),
                instant(rs, "created_at"));
    }
}
