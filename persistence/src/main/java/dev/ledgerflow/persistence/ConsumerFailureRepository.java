package dev.ledgerflow.persistence;

import static dev.ledgerflow.persistence.JdbcMapping.instant;
import static dev.ledgerflow.persistence.JdbcMapping.uuid;

import dev.ledgerflow.events.LedgerEvent;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Durable retry evidence and parking of notifications (V9, Stage 2E.0, ADR-0019). Append-only. Every method is one
 * statement and so its own short transaction (callers hold no transaction): when it returns, what it wrote is
 * committed. When {@link #park} returns, the parking row is committed and the consumer may acknowledge the offset.
 *
 * <p>A record is identified like a quarantined one: (group, topic, topic id, partition, offset). A different record
 * at stored coordinates of the same incarnation is a collision: {@link QuarantineRepository.CollisionException}
 * (nothing stored, the offset must not be acknowledged), detected by exact byte comparison, nullness included.
 */
public class ConsumerFailureRepository {

    /** One failed record: where it was read, its raw bytes and what it claimed to be. */
    public record FailedRecord(UUID id, String consumerGroup, String topic, UUID topicId, int partition, long offset,
                               byte[] key, byte[] value, UUID claimedEventId, String claimedTenantId,
                               String claimedEventType, UUID claimedRecordId, Instant firstFailedAt) {
    }

    /** One stored failed attempt. */
    public record Attempt(UUID failedRecordId, int attemptNo, FailureCategory category, String sqlState, String detail,
                          int deliveryAttempt, Instant failedAt) {
    }

    /** Attempts stored for a record after one more was added: all of them, and those of the new one's category. */
    public record Counts(int attemptNo, int total, int inCategory) {
    }

    /** A parked notification with its record. */
    public record Parked(FailedRecord record, FailureCategory category, int attempts, UUID verifiedEventId,
                         String detail, Instant parkedAt) {
    }

    /** Concurrent writers can meet at the same attempt number; each retry counts again. */
    private static final int MAX_NUMBERING_RACES = 10;

    private static final String RECORD_COLUMNS = """
            f.id, f.consumer_group, f.topic, f.topic_id, f.kafka_partition, f.kafka_offset, f.record_key, f.record_value,
            f.claimed_event_id, f.claimed_tenant_id, f.claimed_event_type, f.claimed_record_id, f.first_failed_at""";

    private final JdbcClient jdbc;

    public ConsumerFailureRepository(JdbcClient jdbc) {
        this.jdbc = Objects.requireNonNull(jdbc);
    }

    /** The failure history stored at some coordinates: the failed record, and its parking if it was parked. */
    public record Evidence(FailedRecord record, Optional<Parked> parked) {
    }

    /**
     * The failure evidence at these coordinates, if any, in one indexed lookup. Stored evidence with other bytes
     * (exact comparison, nullness included) is a collision, whether the record was parked or only failed.
     *
     * @throws QuarantineRepository.CollisionException if a different record has a failure history here
     */
    public Optional<Evidence> findEvidence(String group, String topic, UUID topicId, int partition, long offset,
                                           byte[] key, byte[] value) {
        Optional<Evidence> evidence = jdbc.sql("SELECT " + RECORD_COLUMNS + """
                        , p.failed_record_id AS parked_id, p.category, p.attempts, p.verified_event_id, p.detail,
                          p.parked_at
                          FROM consumer_failed_records f
                          LEFT JOIN consumer_parked_notifications p ON p.failed_record_id = f.id
                         WHERE f.consumer_group = :g AND f.topic = :topic AND f.topic_id = :topicId
                           AND f.kafka_partition = :p AND f.kafka_offset = :o""")
                .param("g", group).param("topic", topic).param("topicId", topicId).param("p", partition).param("o", offset)
                .query((rs, n) -> {
                    FailedRecord record = mapRecord(rs);
                    Optional<Parked> parked = uuid(rs, "parked_id") == null ? Optional.empty()
                            : Optional.of(new Parked(record, FailureCategory.valueOf(rs.getString("category")),
                                    rs.getInt("attempts"), uuid(rs, "verified_event_id"), rs.getString("detail"),
                                    instant(rs, "parked_at")));
                    return new Evidence(record, parked);
                })
                .optional();
        evidence.ifPresent(e -> requireSameBytes(e.record(), key, value, e.parked().isPresent() ? "parked" : "failed"));
        return evidence;
    }

    /**
     * The id of the failed-record row for this delivery, inserting it on the first failure.
     *
     * @param claimed the parsed message, or null if it did not parse that far
     * @throws QuarantineRepository.CollisionException if a different record is stored at these coordinates
     */
    public UUID recordFailure(String group, String topic, UUID topicId, int partition, long offset, byte[] key,
                              byte[] value, LedgerEvent claimed) {
        QuarantineRepository.requireTopicId(topicId);
        Optional<UUID> inserted = jdbc.sql("""
                        INSERT INTO consumer_failed_records (consumer_group, topic, topic_id, kafka_partition, kafka_offset,
                                                             record_key, record_value, claimed_event_id, claimed_tenant_id,
                                                             claimed_event_type, claimed_record_id)
                        VALUES (:g, :topic, :topicId, :p, :o, :k, :v, :event, :tenant, :type, :record)
                        ON CONFLICT (consumer_group, topic, topic_id, kafka_partition, kafka_offset) DO NOTHING
                        RETURNING id""")
                .param("g", ProcessedEventRepository.requireGroup(group))
                .param("topic", Objects.requireNonNull(topic, "topic"))
                .param("topicId", topicId)
                .param("p", partition)
                .param("o", offset)
                .param("k", key)
                .param("v", value)
                .param("event", claimed == null ? null : claimed.eventId())
                .param("tenant", claimed == null ? null : claimed.tenantId().value())
                .param("type", claimed == null ? null : claimed.type().wireName())
                .param("record", claimed == null ? null : claimed.recordId())
                .query(UUID.class)
                .optional();
        if (inserted.isPresent()) {
            return inserted.get();
        }
        // A conflict: the stored row has committed (READ COMMITTED waits for it before DO NOTHING) and is immutable.
        FailedRecord stored = findRecord(group, topic, topicId, partition, offset).orElseThrow();
        requireSameBytes(stored, key, value, "failed");
        return stored.id();
    }

    /** Adds the next attempt (contiguous numbering, V9) and returns the counts that include it. */
    public Counts recordAttempt(UUID failedRecordId, FailureCategory category, String sqlState, String detail,
                                int deliveryAttempt) {
        Objects.requireNonNull(category, "category");
        for (int race = 0; race < MAX_NUMBERING_RACES; race++) {
            Optional<Integer> no = jdbc.sql("""
                            INSERT INTO consumer_retry_attempts (failed_record_id, attempt_no, category, sql_state, detail,
                                                                 delivery_attempt)
                            SELECT :id, coalesce(max(attempt_no), 0) + 1, :category, :state, :detail, :delivery
                              FROM consumer_retry_attempts WHERE failed_record_id = :id
                            ON CONFLICT (failed_record_id, attempt_no) DO NOTHING
                            RETURNING attempt_no""")
                    .param("id", failedRecordId)
                    .param("category", category.name())
                    .param("state", sqlState != null && sqlState.matches("[0-9A-Z]{5}") ? sqlState : null)
                    .param("detail", QuarantineRepository.safeDetail(detail))
                    .param("delivery", Math.max(1, deliveryAttempt))
                    .query(Integer.class)
                    .optional();
            if (no.isPresent()) {
                return jdbc.sql("""
                                SELECT :no AS attempt_no, count(*) AS total,
                                       count(*) FILTER (WHERE category = :category) AS in_category
                                  FROM consumer_retry_attempts WHERE failed_record_id = :id AND attempt_no <= :no""")
                        .param("no", no.get())
                        .param("category", category.name())
                        .param("id", failedRecordId)
                        .query((rs, n) -> new Counts(rs.getInt("attempt_no"), rs.getInt("total"),
                                rs.getInt("in_category")))
                        .single();
            }
        }
        throw new IllegalStateException("could not number an attempt of failed record " + failedRecordId + " after "
                + MAX_NUMBERING_RACES + " concurrent writers");
    }

    /**
     * Parks the failed record: committed when this returns. The attempt count is the number stored (V9 checks it,
     * and that the category is the last attempt's, and refuses a notification that is already complete).
     *
     * @param verifiedEventId the event id, verified against PostgreSQL (required: only a verified notification is
     *                        parked; V9 checks it names the stored record)
     * @return the parked entry, and whether this call inserted it (false: it was parked already)
     */
    public ParkResult park(UUID failedRecordId, FailureCategory category, UUID verifiedEventId, String detail) {
        if (!Objects.requireNonNull(category, "category").parkable()) {
            throw new IllegalArgumentException(category + " is never parked");
        }
        Objects.requireNonNull(verifiedEventId, "verifiedEventId: only a verified notification is parked");
        int inserted = jdbc.sql("""
                        INSERT INTO consumer_parked_notifications (failed_record_id, category, attempts, verified_event_id,
                                                                   detail)
                        SELECT :id, :category, count(*), :verified, :detail
                          FROM consumer_retry_attempts WHERE failed_record_id = :id
                        ON CONFLICT (failed_record_id) DO NOTHING""")
                .param("id", failedRecordId)
                .param("category", category.name())
                .param("verified", verifiedEventId)
                .param("detail", QuarantineRepository.safeDetail(detail))
                .update();
        Parked stored = findParkedById(failedRecordId).orElseThrow();
        return new ParkResult(stored, inserted == 1);
    }

    /** {@link #park}'s result. */
    public record ParkResult(Parked parked, boolean newlyParked) {
    }

    public Optional<FailedRecord> findRecord(String group, String topic, UUID topicId, int partition, long offset) {
        return jdbc.sql("SELECT " + RECORD_COLUMNS + """
                          FROM consumer_failed_records f
                         WHERE f.consumer_group = :g AND f.topic = :topic AND f.topic_id = :topicId
                           AND f.kafka_partition = :p AND f.kafka_offset = :o""")
                .param("g", group).param("topic", topic).param("topicId", topicId).param("p", partition).param("o", offset)
                .query((rs, n) -> mapRecord(rs))
                .optional();
    }

    public List<Attempt> attempts(UUID failedRecordId) {
        return jdbc.sql("""
                        SELECT failed_record_id, attempt_no, category, sql_state, detail, delivery_attempt, failed_at
                          FROM consumer_retry_attempts WHERE failed_record_id = :id ORDER BY attempt_no""")
                .param("id", failedRecordId)
                .query((rs, n) -> new Attempt(uuid(rs, "failed_record_id"), rs.getInt("attempt_no"),
                        FailureCategory.valueOf(rs.getString("category")), rs.getString("sql_state"),
                        rs.getString("detail"), rs.getInt("delivery_attempt"), instant(rs, "failed_at")))
                .list();
    }

    public List<Parked> findParkedByGroup(String group) {
        return jdbc.sql("SELECT " + RECORD_COLUMNS + """
                        , p.category, p.attempts, p.verified_event_id, p.detail, p.parked_at
                          FROM consumer_failed_records f JOIN consumer_parked_notifications p ON p.failed_record_id = f.id
                         WHERE f.consumer_group = :g ORDER BY p.parked_at, f.id""")
                .param("g", ProcessedEventRepository.requireGroup(group))
                .query((rs, n) -> new Parked(mapRecord(rs), FailureCategory.valueOf(rs.getString("category")),
                        rs.getInt("attempts"), uuid(rs, "verified_event_id"), rs.getString("detail"),
                        instant(rs, "parked_at")))
                .list();
    }

    /** One parked notification, with its stored record bytes (read-only). */
    public Optional<Parked> findParked(UUID failedRecordId) {
        return findParkedById(failedRecordId);
    }

    private Optional<Parked> findParkedById(UUID failedRecordId) {
        return jdbc.sql("SELECT " + RECORD_COLUMNS + """
                        , p.category, p.attempts, p.verified_event_id, p.detail, p.parked_at
                          FROM consumer_failed_records f JOIN consumer_parked_notifications p ON p.failed_record_id = f.id
                         WHERE f.id = :id""")
                .param("id", failedRecordId)
                .query((rs, n) -> new Parked(mapRecord(rs), FailureCategory.valueOf(rs.getString("category")),
                        rs.getInt("attempts"), uuid(rs, "verified_event_id"), rs.getString("detail"),
                        instant(rs, "parked_at")))
                .optional();
    }

    /** Exact byte comparison, nullness included; a difference is a collision (fail closed). */
    private static void requireSameBytes(FailedRecord stored, byte[] key, byte[] value, String what) {
        List<String> differs = new ArrayList<>();
        if (!Arrays.equals(stored.key(), key)) {
            differs.add("key" + nullness(stored.key(), key));
        }
        if (!Arrays.equals(stored.value(), value)) {
            differs.add("value" + nullness(stored.value(), value));
        }
        if (!differs.isEmpty()) {
            throw new QuarantineRepository.CollisionException(what + "-record collision at " + stored.topic() + "-"
                    + stored.partition() + "@" + stored.offset() + " (topic id " + stored.topicId() + ") for group "
                    + stored.consumerGroup() + ": a different record (" + String.join(", ", differs)
                    + ") is already stored at these coordinates of this topic incarnation; not acknowledged");
        }
    }

    private static String nullness(byte[] stored, byte[] delivered) {
        if ((stored == null) == (delivered == null)) {
            return " differs";
        }
        return stored == null ? " stored null, delivered non-null" : " stored non-null, delivered null";
    }

    private static FailedRecord mapRecord(ResultSet rs) throws SQLException {
        return new FailedRecord(uuid(rs, "id"), rs.getString("consumer_group"), rs.getString("topic"),
                uuid(rs, "topic_id"), rs.getInt("kafka_partition"), rs.getLong("kafka_offset"), rs.getBytes("record_key"),
                rs.getBytes("record_value"), uuid(rs, "claimed_event_id"), rs.getString("claimed_tenant_id"),
                rs.getString("claimed_event_type"), uuid(rs, "claimed_record_id"), instant(rs, "first_failed_at"));
    }
}
