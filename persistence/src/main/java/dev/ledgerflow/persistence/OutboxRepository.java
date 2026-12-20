package dev.ledgerflow.persistence;

import static dev.ledgerflow.persistence.JdbcMapping.hash;
import static dev.ledgerflow.persistence.JdbcMapping.instant;
import static dev.ledgerflow.persistence.JdbcMapping.toDb;
import static dev.ledgerflow.persistence.JdbcMapping.uuid;

import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.events.EventCodec;
import dev.ledgerflow.events.EventType;
import dev.ledgerflow.events.LedgerTopics;
import dev.ledgerflow.events.InvoiceClaim;
import dev.ledgerflow.events.InvoiceCreated;
import dev.ledgerflow.events.LedgerEvent;
import dev.ledgerflow.events.PaymentReceived;
import dev.ledgerflow.events.SourceRef;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.UnaryOperator;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * The transactional outbox (V6, ADR-0014).
 *
 * <p><b>Writing</b> ({@link #recordInvoiceCreated}, {@link #recordPaymentReceived}) runs inside the caller's
 * financial transaction. The notification is built from the authoritative row as it is stored, including its
 * persisted timestamp, never from the request, so rebuilding it later yields identical bytes. A strict insert:
 * a second notification for the same record is a bug and fails the transaction.
 *
 * <p><b>Publishing</b> ({@link #claim}, {@link #markPublished}, {@link #release}) uses one short statement per
 * step, each its own transaction. A claim takes due rows with {@code FOR UPDATE SKIP LOCKED} and gives each a
 * fresh database-generated lease token and a database-time expiry. Only the current token can release or
 * publish a row, so a publisher whose lease was taken over cannot change anything. V6 triggers enforce the
 * lifecycle independently of this class.
 *
 * <p><b>Fencing, not authorization.</b> The token check lives in this class's conditional {@code UPDATE}s. The
 * database enforces <i>which transitions</i> exist, not <i>who</i> may make them: any session of the shared
 * runtime role can claim, release or publish a row with SQL of its own. A separate publisher role is a later
 * improvement (ADR-0014).
 */
public class OutboxRepository {

    /** The longest lease and retry delay V6 accepts. */
    public static final Duration MAX_LEASE = Duration.ofHours(1);
    public static final int MAX_ERROR_LENGTH = 500;

    private static final String ENTRY_COLUMNS = """
            event_id, tenant_id, event_type, invoice_id, payment_ingest_id, record_hash, recorded_at, topic,
            partition_key, payload, created_at, status, attempts, next_attempt_at, lease_token, lease_expires_at,
            last_error, published_at, published_partition, published_offset""";

    /** What one insert writes. Package-private so tests can stage a defective row. */
    record Row(UUID eventId, TenantId tenantId, EventType type, UUID invoiceId, UUID paymentIngestId,
               PayloadHash recordHash, Instant recordedAt, String topic, String partitionKey, byte[] payload) {
    }

    public enum Status { PENDING, PUBLISHED }

    /** A stored notification and its publication state. */
    public record Entry(UUID eventId, TenantId tenantId, EventType type, UUID recordId, PayloadHash recordHash,
                        Instant recordedAt, String topic, String partitionKey, byte[] payload, Instant createdAt,
                        Status status, int attempts, Instant nextAttemptAt, UUID leaseToken, Instant leaseExpiresAt,
                        String lastError, Instant publishedAt, Integer publishedPartition, Long publishedOffset) {
    }

    /** A row this caller now holds a lease on. Valid until {@code leaseExpiresAt} (database time). */
    public record Claim(UUID eventId, TenantId tenantId, EventType type, String topic, String partitionKey,
                        byte[] payload, int attempts, UUID leaseToken, Instant leaseExpiresAt, Instant nextAttemptAt,
                        Instant createdAt) {
    }

    /** Operational counts, read in one statement. */
    public record Summary(long pending, long leased, long published, long retrying, Instant oldestPendingCreatedAt,
                          int maxPendingAttempts) {
    }

    private final JdbcClient jdbc;
    private final UnaryOperator<Row> beforeInsert;

    public OutboxRepository(JdbcClient jdbc) {
        this(jdbc, UnaryOperator.identity());
    }

    /** Test-only: {@code beforeInsert} may alter the row to prove the database refuses it. */
    OutboxRepository(JdbcClient jdbc, UnaryOperator<Row> beforeInsert) {
        this.jdbc = Objects.requireNonNull(jdbc);
        this.beforeInsert = Objects.requireNonNull(beforeInsert);
    }

    // ---- building notifications from authoritative rows ----------------------------------------------------

    /** The invoice.created notification for a stored invoice, rebuilt from its row. */
    public Optional<InvoiceCreated> invoiceCreatedFor(TenantId tenant, UUID invoiceId) {
        return jdbc.sql("""
                        SELECT id, tenant_id, source, external_ref, payload_hash, created_at
                          FROM invoices WHERE tenant_id = :tenant AND id = :id""")
                .param("tenant", tenant.value())
                .param("id", invoiceId)
                .query((rs, n) -> InvoiceCreated.of(TenantId.of(rs.getString("tenant_id")), uuid(rs, "id"),
                        hash(rs, "payload_hash"), new SourceRef(rs.getString("source"), rs.getString("external_ref")),
                        instant(rs, "created_at")))
                .optional();
    }

    /**
     * The payment.received notification for a stored delivery, rebuilt from its row. Empty if the delivery does
     * not exist or is not announced (only PROCESSED and DUPLICATE_PAYMENT deliveries are; ADR-0014).
     */
    public Optional<PaymentReceived> paymentReceivedFor(TenantId tenant, UUID ingestId) {
        return jdbc.sql("""
                        SELECT id, tenant_id, source, event_id, payment_ref, invoice_source, invoice_ref, payload_hash,
                               received_at
                          FROM payment_ingest
                         WHERE tenant_id = :tenant AND id = :id AND status IN ('PROCESSED', 'DUPLICATE_PAYMENT')""")
                .param("tenant", tenant.value())
                .param("id", ingestId)
                .query((rs, n) -> {
                    String invoiceRef = rs.getString("invoice_ref");
                    InvoiceClaim claim = invoiceRef == null ? null
                            : new InvoiceClaim(rs.getString("invoice_source"), invoiceRef);
                    return PaymentReceived.of(TenantId.of(rs.getString("tenant_id")), uuid(rs, "id"),
                            hash(rs, "payload_hash"), new SourceRef(rs.getString("source"), rs.getString("payment_ref")),
                            rs.getString("event_id"), claim, instant(rs, "received_at"));
                })
                .optional();
    }

    // ---- writing, inside the financial transaction ----------------------------------------------------------

    /** Writes the notification of a just-inserted invoice in the caller's transaction. */
    InvoiceCreated recordInvoiceCreated(TenantId tenant, UUID invoiceId) {
        InvoiceCreated event = invoiceCreatedFor(tenant, invoiceId).orElseThrow(() -> new IllegalStateException(
                "invoice " + invoiceId + " is not visible to its own transaction"));
        insert(row(event, invoiceId, null));
        return event;
    }

    /** Writes the notification of a just-resolved accepted or duplicate delivery in the caller's transaction. */
    PaymentReceived recordPaymentReceived(TenantId tenant, UUID ingestId) {
        PaymentReceived event = paymentReceivedFor(tenant, ingestId).orElseThrow(() -> new IllegalStateException(
                "delivery " + ingestId + " is not an accepted or duplicate delivery of this transaction"));
        insert(row(event, null, ingestId));
        return event;
    }

    private static Row row(LedgerEvent event, UUID invoiceId, UUID ingestId) {
        return new Row(event.eventId(), event.tenantId(), event.type(), invoiceId, ingestId, event.recordHash(),
                event.recordedAt(), event.type().topic(), event.partitionKey(), EventCodec.serialize(event));
    }

    private void insert(Row original) {
        Row row = beforeInsert.apply(original);
        jdbc.sql("""
                        INSERT INTO outbox (event_id, tenant_id, event_type, schema_version, invoice_id, payment_ingest_id,
                                            record_hash, recorded_at, topic, partition_key, payload)
                        VALUES (:eventId, :tenant, :type, :schemaVersion, :invoiceId, :ingestId, :recordHash, :recordedAt,
                                :topic, :key, :payload)""")
                .param("eventId", row.eventId())
                .param("tenant", row.tenantId().value())
                .param("type", row.type().wireName())
                .param("schemaVersion", (short) LedgerEvent.SCHEMA_VERSION)
                .param("invoiceId", row.invoiceId())
                .param("ingestId", row.paymentIngestId())
                .param("recordHash", row.recordHash().bytes())
                .param("recordedAt", toDb(row.recordedAt()))
                .param("topic", row.topic())
                .param("key", row.partitionKey())
                .param("payload", row.payload())
                .update();
    }

    // ---- publishing: one short statement per step ----------------------------------------------------------

    /**
     * Leases up to {@code limit} due rows, oldest first, skipping rows another claimer has locked. Each claimed
     * row gets its own new token, one more attempt and an expiry of database {@code now() + lease}.
     */
    public List<Claim> claim(int limit, Duration lease) {
        if (limit < 1 || limit > 1000) {
            throw new IllegalArgumentException("limit must be between 1 and 1000");
        }
        long leaseMillis = boundedMillis("lease", lease);
        if (leaseMillis < 1) {
            throw new IllegalArgumentException("a lease must last at least one millisecond");
        }
        return jdbc.sql("""
                        WITH due AS (
                            SELECT event_id FROM outbox
                             WHERE status = 'PENDING' AND next_attempt_at <= now()
                               AND (lease_expires_at IS NULL OR lease_expires_at <= now())
                             ORDER BY next_attempt_at, created_at, event_id
                             LIMIT :limit
                               FOR UPDATE SKIP LOCKED)
                        UPDATE outbox o
                           SET lease_token = gen_random_uuid(),
                               lease_expires_at = now() + :leaseMillis * interval '1 millisecond',
                               attempts = o.attempts + 1
                          FROM due
                         WHERE o.event_id = due.event_id
                        RETURNING o.event_id, o.tenant_id, o.event_type, o.topic, o.partition_key, o.payload,
                                  o.attempts, o.lease_token, o.lease_expires_at, o.next_attempt_at, o.created_at""")
                .param("limit", limit)
                .param("leaseMillis", leaseMillis)
                .query((rs, n) -> new Claim(uuid(rs, "event_id"), TenantId.of(rs.getString("tenant_id")),
                        type(rs), rs.getString("topic"), rs.getString("partition_key"), rs.getBytes("payload"),
                        rs.getInt("attempts"), uuid(rs, "lease_token"), instant(rs, "lease_expires_at"),
                        instant(rs, "next_attempt_at"), instant(rs, "created_at")))
                .list()
                .stream()
                .sorted(Comparator.comparing(Claim::nextAttemptAt).thenComparing(Claim::createdAt)
                        .thenComparing(Claim::eventId))
                .toList();
    }

    /**
     * Records a confirmed broker acknowledgment. Only the holder of {@code leaseToken} can do this; a publisher
     * whose lease was taken over gets {@code false} and changes nothing.
     */
    public boolean markPublished(UUID eventId, UUID leaseToken, int partition, long offset) {
        if (partition < 0 || partition >= LedgerTopics.PARTITIONS || offset < 0) {
            throw new IllegalArgumentException("a published record has a partition of the v1 topics (0 to "
                    + (LedgerTopics.PARTITIONS - 1) + ") and an offset >= 0, got " + partition + "/" + offset);
        }
        return jdbc.sql("""
                        UPDATE outbox
                           SET status = 'PUBLISHED', lease_token = NULL, lease_expires_at = NULL, published_at = now(),
                               published_partition = :partition, published_offset = :offset
                         WHERE event_id = :eventId AND lease_token = :token AND status = 'PENDING'""")
                .param("partition", partition)
                .param("offset", offset)
                .param("eventId", Objects.requireNonNull(eventId))
                .param("token", Objects.requireNonNull(leaseToken))
                .update() == 1;
    }

    /**
     * Gives a failed attempt back: the row becomes due again at database {@code now() + retryAfter}. Only the
     * holder of {@code leaseToken} can do this. The row is never dropped, however many attempts fail.
     */
    public boolean release(UUID eventId, UUID leaseToken, Duration retryAfter, String error) {
        long retryMillis = boundedMillis("retryAfter", retryAfter);
        return jdbc.sql("""
                        UPDATE outbox
                           SET lease_token = NULL, lease_expires_at = NULL, last_error = :error,
                               next_attempt_at = now() + :retryMillis * interval '1 millisecond'
                         WHERE event_id = :eventId AND lease_token = :token AND status = 'PENDING'""")
                .param("error", boundedError(error))
                .param("retryMillis", retryMillis)
                .param("eventId", Objects.requireNonNull(eventId))
                .param("token", Objects.requireNonNull(leaseToken))
                .update() == 1;
    }

    // ---- reading -------------------------------------------------------------------------------------------

    public Optional<Entry> find(UUID eventId) {
        return jdbc.sql("SELECT " + ENTRY_COLUMNS + " FROM outbox WHERE event_id = :id")
                .param("id", eventId)
                .query(OutboxRepository::entry)
                .optional();
    }

    /** Every notification of one tenant, oldest first. For tests and operators; unbounded by design. */
    public List<Entry> findByTenant(TenantId tenant) {
        return jdbc.sql("SELECT " + ENTRY_COLUMNS + " FROM outbox WHERE tenant_id = :tenant ORDER BY created_at, event_id")
                .param("tenant", tenant.value())
                .query(OutboxRepository::entry)
                .list();
    }

    public Summary summary() {
        return jdbc.sql("""
                        SELECT count(*) FILTER (WHERE status = 'PENDING')                                 AS pending,
                               count(*) FILTER (WHERE status = 'PENDING' AND lease_expires_at > now())    AS leased,
                               count(*) FILTER (WHERE status = 'PUBLISHED')                               AS published,
                               count(*) FILTER (WHERE status = 'PENDING' AND last_error IS NOT NULL)      AS retrying,
                               min(created_at) FILTER (WHERE status = 'PENDING')                          AS oldest,
                               coalesce(max(attempts) FILTER (WHERE status = 'PENDING'), 0)               AS max_attempts
                          FROM outbox""")
                .query((rs, n) -> new Summary(rs.getLong("pending"), rs.getLong("leased"), rs.getLong("published"),
                        rs.getLong("retrying"), instant(rs, "oldest"), rs.getInt("max_attempts")))
                .single();
    }

    private static Entry entry(ResultSet rs, int n) throws SQLException {
        EventType type = type(rs);
        UUID recordId = type == EventType.INVOICE_CREATED ? uuid(rs, "invoice_id") : uuid(rs, "payment_ingest_id");
        int partition = rs.getInt("published_partition");
        Integer publishedPartition = rs.wasNull() ? null : partition;
        long offset = rs.getLong("published_offset");
        Long publishedOffset = rs.wasNull() ? null : offset;
        return new Entry(uuid(rs, "event_id"), TenantId.of(rs.getString("tenant_id")), type, recordId,
                hash(rs, "record_hash"), instant(rs, "recorded_at"), rs.getString("topic"),
                rs.getString("partition_key"), rs.getBytes("payload"), instant(rs, "created_at"),
                Status.valueOf(rs.getString("status")), rs.getInt("attempts"), instant(rs, "next_attempt_at"),
                uuid(rs, "lease_token"), instant(rs, "lease_expires_at"), rs.getString("last_error"),
                instant(rs, "published_at"), publishedPartition, publishedOffset);
    }

    private static EventType type(ResultSet rs) throws SQLException {
        String wire = rs.getString("event_type");
        return EventType.fromWireName(wire).orElseThrow(() -> new IllegalStateException("unknown event type " + wire));
    }

    private static long boundedMillis(String name, Duration d) {
        Objects.requireNonNull(d, name);
        if (d.isNegative() || d.compareTo(MAX_LEASE) > 0) {
            throw new IllegalArgumentException(name + " must be between 0 and " + MAX_LEASE);
        }
        return d.toMillis();
    }

    /** A non-blank reason of at most {@value #MAX_ERROR_LENGTH} characters (V6 CHECK). */
    static String boundedError(String error) {
        String e = error == null || error.isBlank() ? "unknown failure" : error.strip();
        return e.length() <= MAX_ERROR_LENGTH ? e : e.substring(0, MAX_ERROR_LENGTH);
    }
}
