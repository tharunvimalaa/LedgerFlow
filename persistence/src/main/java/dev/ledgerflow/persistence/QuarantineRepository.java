package dev.ledgerflow.persistence;

import static dev.ledgerflow.persistence.JdbcMapping.instant;
import static dev.ledgerflow.persistence.JdbcMapping.uuid;

import dev.ledgerflow.events.EventContractException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Durable quarantine of permanently invalid Kafka records (V7, ADR-0015; incarnation-aware since V8, ADR-0017).
 * Append-only. {@link #record} is one statement, so it is its own short transaction: when it returns, the evidence
 * is committed and the consumer may acknowledge the offset. If it throws, nothing was stored and the offset must
 * not be acknowledged.
 *
 * <p>A record is identified by (group, topic, <b>topic id</b>, partition, offset): the topic id is the Kafka id of
 * the topic incarnation that delivered it, so a deleted and recreated topic, whose offsets restart at 0, gets its
 * own rows. Rows written under V7 have no topic id ({@link Entry#topicId()} null); none is invented for them.
 */
public class QuarantineRepository {

    /** Why a record was quarantined: the eleven contract reasons and the four PostgreSQL verification reasons. */
    public enum Reason {
        TOO_LARGE, MALFORMED_JSON, MISSING_FIELD, INVALID_FIELD, UNKNOWN_FIELD, UNSUPPORTED_VERSION, UNKNOWN_TYPE,
        WRONG_TOPIC_TYPE, IDENTITY_MISMATCH, KEY_MISMATCH, INTEGRITY_MISMATCH,
        /** The record named by the notification does not exist in its tenant (after bounded retries). */
        RECORD_NOT_FOUND,
        /** The record exists in the tenant but its hash, references or recorded_at differ from the message. */
        RECORD_MISMATCH,
        /** The record matches but may not be processed (a conflicting or unresolved delivery). */
        RECORD_NOT_ELIGIBLE,
        /** The record arrived on a topic this consumer does not read. */
        UNEXPECTED_TOPIC;

        public static Reason of(EventContractException.Reason contract) {
            return valueOf(contract.name());
        }
    }

    public static final int MAX_DETAIL_LENGTH = 500;

    /**
     * One quarantined record as stored. {@code topicId} is the incarnation (null only for a row written under V7);
     * {@code claimed*} are what the message said, never verified.
     */
    public record Entry(UUID id, String consumerGroup, String topic, UUID topicId, int partition, long offset, byte[] key,
                        byte[] value, Reason reason, String detail, UUID claimedEventId, String claimedTenantId,
                        Instant quarantinedAt) {
    }

    private static final String COLUMNS = """
            id, consumer_group, topic, topic_id, kafka_partition, kafka_offset, record_key, record_value, reason, detail,
            claimed_event_id, claimed_tenant_id, quarantined_at""";

    private final JdbcClient jdbc;

    public QuarantineRepository(JdbcClient jdbc) {
        this.jdbc = Objects.requireNonNull(jdbc);
    }

    /** Kafka's reserved topic ids (no id; the cluster metadata topic): never a user topic's incarnation. */
    private static final UUID ZERO_TOPIC_ID = new UUID(0, 0);
    private static final UUID METADATA_TOPIC_ID = new UUID(0, 1);

    /**
     * A different record is already quarantined at these coordinates <i>of the same topic incarnation</i> for this
     * group. Within one incarnation an offset names one record, so this means the delivery was attributed to the
     * wrong incarnation (a recreation the consumer did not detect in time, ADR-0017) or something else wrote to the
     * store. The new record is <b>not</b> quarantined and must not be acknowledged: counting it as "already
     * recorded" would skip it with no evidence (fail closed, ADR-0015). The message names the coordinates and which
     * part differs, never bytes.
     */
    public static final class CollisionException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        CollisionException(String message) {
            super(message);
        }
    }

    /**
     * Stores the record's evidence, committed when this returns. If a record is already quarantined at the same
     * coordinates of the same topic incarnation for this group with exactly the same key and value bytes, nullness
     * included (a redelivery after a crash before the acknowledgment), it is kept and this returns false. A record at
     * the same coordinates of <i>another</i> incarnation is a different record: it gets its own row. The detail is reduced to bounded
     * printable ASCII ({@link #safeDetail}); callers pass fixed templates, never parser or exception text.
     *
     * @param topicId the Kafka topic id the consumer verified for the assignment that delivered the record
     * @throws CollisionException if the record stored at these coordinates of this incarnation has a different key
     *                            or value
     */
    public boolean record(String group, String topic, UUID topicId, int partition, long offset, byte[] key,
                          byte[] value, Reason reason, String detail, UUID claimedEventId, String claimedTenantId) {
        Objects.requireNonNull(reason, "reason");
        requireTopicId(topicId);
        return jdbc.sql("""
                        INSERT INTO consumer_quarantine (consumer_group, topic, topic_id, kafka_partition, kafka_offset,
                                                         record_key, record_value, reason, detail, claimed_event_id,
                                                         claimed_tenant_id)
                        VALUES (:g, :topic, :topicId, :p, :o, :k, :v, :reason, :detail, :event, :tenant)
                        ON CONFLICT (consumer_group, topic, topic_id, kafka_partition, kafka_offset) DO NOTHING""")
                .param("g", ProcessedEventRepository.requireGroup(group))
                .param("topic", Objects.requireNonNull(topic, "topic"))
                .param("topicId", topicId)
                .param("p", partition)
                .param("o", offset)
                .param("k", key)
                .param("v", value)
                .param("reason", reason.name())
                .param("detail", safeDetail(detail))
                .param("event", claimedEventId)
                .param("tenant", claimedTenantId)
                .update() == 1
                || identicalRecordStored(group, topic, topicId, partition, offset, key, value);
    }

    /**
     * A topic id that can name a user topic's incarnation: not null and not one of Kafka's reserved ids. Fail closed:
     * without a known incarnation a record is not quarantined (and so not acknowledged).
     */
    public static UUID requireTopicId(UUID topicId) {
        if (topicId == null || topicId.equals(ZERO_TOPIC_ID) || topicId.equals(METADATA_TOPIC_ID)) {
            throw new IllegalArgumentException("a quarantined record needs the verified Kafka topic id of its topic "
                    + "incarnation, was " + topicId);
        }
        return topicId;
    }

    /**
     * After a coordinate conflict: returns false (nothing new) when the stored key and value equal the delivery's,
     * throws {@link CollisionException} otherwise. Rows are immutable and the conflicting insert has committed
     * (READ COMMITTED waits for it before DO NOTHING), so this read is stable.
     */
    private boolean identicalRecordStored(String group, String topic, UUID topicId, int partition, long offset,
                                          byte[] key, byte[] value) {
        Entry stored = jdbc.sql("SELECT " + COLUMNS + " FROM consumer_quarantine WHERE consumer_group = :g"
                        + " AND topic = :topic AND topic_id = :topicId AND kafka_partition = :p AND kafka_offset = :o")
                .param("g", group)
                .param("topic", topic)
                .param("topicId", topicId)
                .param("p", partition)
                .param("o", offset)
                .query(QuarantineRepository::map)
                .single();
        List<String> differs = new ArrayList<>();
        if (!Arrays.equals(stored.key(), key)) {
            differs.add("key" + nullness(stored.key(), key));
        }
        if (!Arrays.equals(stored.value(), value)) {
            differs.add("value" + nullness(stored.value(), value));
        }
        if (!differs.isEmpty()) {
            throw new CollisionException("quarantine collision at " + topic + "-" + partition + "@" + offset
                    + " (topic id " + topicId + ") for group " + group + ": a different record ("
                    + String.join(", ", differs) + ") is already quarantined at these coordinates of this topic "
                    + "incarnation (undetected recreation?); not acknowledged");
        }
        return false;
    }

    private static String nullness(byte[] stored, byte[] delivered) {
        if ((stored == null) == (delivered == null)) {
            return " differs";
        }
        return stored == null ? " stored null, delivered non-null" : " stored non-null, delivered null";
    }

    public List<Entry> findByGroup(String group) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM consumer_quarantine WHERE consumer_group = :g ORDER BY quarantined_at, id")
                .param("g", ProcessedEventRepository.requireGroup(group))
                .query(QuarantineRepository::map)
                .list();
    }

    /**
     * Printable ASCII only (every other code point, NUL and control characters included, becomes {@code ?}),
     * stripped, at most {@link #MAX_DETAIL_LENGTH} characters, never empty. A safety net under the callers' fixed
     * templates, matching V7's {@code consumer_quarantine_detail_printable}: the store must never be the reason a
     * record cannot be quarantined.
     */
    static String safeDetail(String detail) {
        if (detail == null) {
            return "(no detail)";
        }
        StringBuilder out = new StringBuilder();
        detail.codePoints().limit(MAX_DETAIL_LENGTH).forEach(c -> out.append(c >= 0x20 && c <= 0x7E ? (char) c : '?'));
        String d = out.toString().strip();
        return d.isEmpty() ? "(no detail)" : d;
    }

    private static Entry map(ResultSet rs, int row) throws SQLException {
        return new Entry(uuid(rs, "id"), rs.getString("consumer_group"), rs.getString("topic"), uuid(rs, "topic_id"),
                rs.getInt("kafka_partition"), rs.getLong("kafka_offset"), rs.getBytes("record_key"),
                rs.getBytes("record_value"), Reason.valueOf(rs.getString("reason")), rs.getString("detail"),
                uuid(rs, "claimed_event_id"), rs.getString("claimed_tenant_id"), instant(rs, "quarantined_at"));
    }
}
