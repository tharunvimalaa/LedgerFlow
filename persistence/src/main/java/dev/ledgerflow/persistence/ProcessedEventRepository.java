package dev.ledgerflow.persistence;

import static dev.ledgerflow.persistence.JdbcMapping.hash;
import static dev.ledgerflow.persistence.JdbcMapping.instant;
import static dev.ledgerflow.persistence.JdbcMapping.uuid;

import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.events.EventType;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Consumer processed-event markers (V7, ADR-0015): "the work of this notification is complete for this consumer
 * group". Append-only. V7 refuses a marker that does not name the genuine notification of an existing record in
 * its tenant, a payment marker before the payment was evaluated, and an invoice marker while payments still wait
 * for the invoice.
 *
 * <p>{@link #insertIfAbsent} runs in the caller's transaction (for payments: the reconciliation transaction), so
 * the marker commits exactly when the work does.
 */
public class ProcessedEventRepository {

    /** The consumer group name format V7 accepts (Kafka allows more; this is the project's own subset). */
    public static final Pattern GROUP_FORMAT = Pattern.compile("^[a-z0-9][a-z0-9._-]{0,127}$");

    /** What the consumer recorded. {@code outcome} is one of V7's outcome codes. */
    public record Marker(String consumerGroup, UUID eventId, TenantId tenantId, EventType type, UUID recordId,
                         PayloadHash recordHash, PayloadHash messageSha256, String outcome, String topic, int partition,
                         long offset, Instant processedAt) {
        public Marker {
            requireGroup(consumerGroup);
            Objects.requireNonNull(eventId, "eventId");
            Objects.requireNonNull(tenantId, "tenantId");
            Objects.requireNonNull(type, "type");
            Objects.requireNonNull(recordId, "recordId");
            Objects.requireNonNull(recordHash, "recordHash");
            Objects.requireNonNull(messageSha256, "messageSha256");
            Objects.requireNonNull(outcome, "outcome");
            Objects.requireNonNull(topic, "topic");
        }

        Marker withOutcome(String newOutcome) {
            return new Marker(consumerGroup, eventId, tenantId, type, recordId, recordHash, messageSha256, newOutcome,
                    topic, partition, offset, processedAt);
        }
    }

    private static final String COLUMNS = """
            consumer_group, event_id, tenant_id, event_type, invoice_id, payment_ingest_id, record_hash, message_sha256,
            outcome, topic, kafka_partition, kafka_offset, processed_at""";

    private final JdbcClient jdbc;

    public ProcessedEventRepository(JdbcClient jdbc) {
        this.jdbc = Objects.requireNonNull(jdbc);
    }

    public static String requireGroup(String group) {
        if (group == null || !GROUP_FORMAT.matcher(group).matches()) {
            throw new IllegalArgumentException("consumer group must match " + GROUP_FORMAT.pattern());
        }
        return group;
    }

    public Optional<Marker> find(String group, UUID eventId) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM consumer_processed_events WHERE consumer_group = :g AND event_id = :e")
                .param("g", requireGroup(group))
                .param("e", eventId)
                .query(ProcessedEventRepository::map)
                .optional();
    }

    public List<Marker> findByTenant(String group, TenantId tenant) {
        return jdbc.sql("SELECT " + COLUMNS + """
                         FROM consumer_processed_events WHERE consumer_group = :g AND tenant_id = :t
                        ORDER BY processed_at, event_id""")
                .param("g", requireGroup(group))
                .param("t", tenant.value())
                .query(ProcessedEventRepository::map)
                .list();
    }

    /**
     * Inserts the marker in the caller's transaction. A marker that already exists (a concurrent or earlier
     * completion of the same notification in this group) is left as it is: returns false.
     */
    boolean insertIfAbsent(Marker m) {
        return jdbc.sql("""
                        INSERT INTO consumer_processed_events (consumer_group, event_id, tenant_id, event_type, invoice_id,
                                                               payment_ingest_id, record_hash, message_sha256, outcome,
                                                               topic, kafka_partition, kafka_offset)
                        VALUES (:g, :e, :t, :type, :invoice, :ingest, :hash, :message, :outcome, :topic, :p, :o)
                        ON CONFLICT DO NOTHING""")
                .param("g", m.consumerGroup())
                .param("e", m.eventId())
                .param("t", m.tenantId().value())
                .param("type", m.type().wireName())
                .param("invoice", m.type() == EventType.INVOICE_CREATED ? m.recordId() : null)
                .param("ingest", m.type() == EventType.PAYMENT_RECEIVED ? m.recordId() : null)
                .param("hash", m.recordHash().bytes())
                .param("message", m.messageSha256().bytes())
                .param("outcome", m.outcome())
                .param("topic", m.topic())
                .param("p", m.partition())
                .param("o", m.offset())
                .update() == 1;
    }

    private static Marker map(ResultSet rs, int row) throws SQLException {
        EventType type = EventType.fromWireName(rs.getString("event_type")).orElseThrow();
        UUID record = type == EventType.INVOICE_CREATED ? uuid(rs, "invoice_id") : uuid(rs, "payment_ingest_id");
        return new Marker(rs.getString("consumer_group"), uuid(rs, "event_id"), TenantId.of(rs.getString("tenant_id")),
                type, record, hash(rs, "record_hash"), hash(rs, "message_sha256"), rs.getString("outcome"),
                rs.getString("topic"), rs.getInt("kafka_partition"), rs.getLong("kafka_offset"),
                instant(rs, "processed_at"));
    }
}
