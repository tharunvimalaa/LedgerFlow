package dev.ledgerflow.persistence;

import static dev.ledgerflow.persistence.JdbcMapping.instant;
import static dev.ledgerflow.persistence.JdbcMapping.uuid;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Recovery state and history of parked notifications (V10, Stage 2E.1, ADR-0020). Every method is one statement and
 * so its own short transaction (callers hold none): when it returns, what it changed is committed, with its history
 * row (written by V10's trigger in the same statement).
 *
 * <p><b>Leases.</b> {@link #claim} takes due rows with {@code FOR UPDATE SKIP LOCKED}, gives each a fresh
 * database-generated token and a database-time expiry, and returns the stored record bytes. Every later transition of
 * a leased row ({@link #complete}, {@link #fail}, {@link #exhaust}, {@link #reject}, {@link #release}) is a
 * conditional update on that token: a worker whose lease was taken over changes nothing and gets {@code false}. V10
 * independently refuses to claim an unexpired lease, to complete without a processed-event marker, and every
 * transition its state machine does not define.
 *
 * <p>V9's evidence is only read, never written.
 */
public class RecoveryRepository {

    /** Lease owner and actor names (V10 {@code consumer_recovery_state_actor_format}). */
    public static final Pattern ACTOR_FORMAT = Pattern.compile("^[A-Za-z0-9][A-Za-z0-9:._@-]{0,127}$");
    /** Operator names: the part after {@code operator:}. */
    public static final Pattern OPERATOR_FORMAT = Pattern.compile("^[a-z0-9][a-z0-9._-]{0,63}$");
    /** The longest lease or retry delay this class asks for (V10 accepts a lease of one hour, a delay of one day). */
    public static final Duration MAX_LEASE = Duration.ofHours(1);
    public static final Duration MAX_DELAY = Duration.ofDays(1);

    public enum Status { SCHEDULED, LEASED, RECOVERED, MANUAL_REVIEW }

    /** How a recovered notification was found complete. */
    public enum Completion {
        /** The redrive processed it now; its marker committed with the work. */
        PROCESSED,
        /** A valid processed-event marker for its verified event id already existed. */
        ALREADY_COMPLETE
    }

    /** One recovery, as stored. */
    public record State(UUID failedRecordId, String consumerGroup, Status status, int budgetRound, int businessAttempts,
                        int infrastructureAttempts, int totalAttempts, Instant nextAttemptAt, UUID leaseToken,
                        String leaseOwner, Instant leaseExpiresAt, Completion completion, Instant completedAt,
                        String lastEvent, String lastCategory, String lastSqlState, String lastDetail, String lastActor,
                        int version, Instant createdAt, Instant updatedAt) {
    }

    /** A recovery this caller now holds a lease on, with the parked notification and its stored bytes. */
    public record Claim(State state, ConsumerFailureRepository.Parked parked) {
        public UUID id() {
            return state.failedRecordId();
        }

        public UUID token() {
            return state.leaseToken();
        }
    }

    /** One history row. */
    public record Event(UUID failedRecordId, int seq, String event, Status fromStatus, Status toStatus, int budgetRound,
                        int businessAttempts, int infrastructureAttempts, int totalAttempts, String category,
                        String sqlState, String detail, String actor, UUID leaseToken, Instant leaseExpiresAt,
                        Instant nextAttemptAt, Completion completion, Instant recordedAt) {
    }

    /** What an operator's redrive request did. */
    public enum RedriveOutcome {
        /** It was in MANUAL_REVIEW in the expected round and is now SCHEDULED in the next one. */
        REQUESTED,
        /**
         * The request names a round that is no longer the current one: another request (or a delayed duplicate of
         * this one) already opened a later round, whatever has happened to that round since. Unchanged; no history.
         */
        STALE,
        /** The expected round is the current one, but it is still running (SCHEDULED or LEASED): unchanged. */
        NOT_IN_MANUAL_REVIEW,
        /** It is recovered: final, unchanged. */
        ALREADY_RECOVERED,
        /** No recovery with this id. */
        NOT_FOUND
    }

    public record RedriveResult(RedriveOutcome outcome, Optional<State> state) {
    }

    private static final String STATE_COLUMNS = """
            failed_record_id, consumer_group, status, budget_round, business_attempts, infrastructure_attempts,
            total_attempts, next_attempt_at, lease_token, lease_owner, lease_expires_at, completion, completed_at,
            last_event, last_category, last_sql_state, last_detail, last_actor, version, created_at, updated_at""";

    /** Assignments every lease-ending transition shares. */
    private static final String END_LEASE = """
            lease_token = NULL, lease_owner = NULL, lease_expires_at = NULL, version = version + 1, updated_at = now(),
            last_actor = :actor""";

    private final JdbcClient jdbc;
    private final ConsumerFailureRepository failures;

    public RecoveryRepository(JdbcClient jdbc) {
        this.jdbc = Objects.requireNonNull(jdbc);
        this.failures = new ConsumerFailureRepository(jdbc);
    }

    /**
     * Enrols up to {@code limit} parked notifications of {@code group} that have no recovery yet, oldest parked first,
     * due now. Concurrent enrolment is harmless ({@code ON CONFLICT DO NOTHING}).
     *
     * @return how many were enrolled by this call
     */
    public int enroll(String group, int limit) {
        bounded("limit", limit, 1, 10_000);
        return jdbc.sql("""
                        INSERT INTO consumer_recovery_state (failed_record_id, consumer_group, status, budget_round,
                                                             business_attempts, infrastructure_attempts, total_attempts,
                                                             next_attempt_at, last_event, last_detail, last_actor, version)
                        SELECT p.failed_record_id, f.consumer_group, 'SCHEDULED', 1, 0, 0, 0, now(), 'ENROLLED',
                               'parked ' || p.category || ' after ' || p.attempts || ' attempts', 'enrolment', 1
                          FROM consumer_parked_notifications p
                          JOIN consumer_failed_records f ON f.id = p.failed_record_id
                         WHERE f.consumer_group = :g
                           AND NOT EXISTS (SELECT 1 FROM consumer_recovery_state s
                                            WHERE s.failed_record_id = p.failed_record_id)
                         ORDER BY p.parked_at, p.failed_record_id
                         LIMIT :limit
                        ON CONFLICT (failed_record_id) DO NOTHING""")
                .param("g", ProcessedEventRepository.requireGroup(group))
                .param("limit", limit)
                .update();
    }

    /**
     * Leases up to {@code limit} recoveries of {@code group} that are due (SCHEDULED and {@code next_attempt_at} has
     * passed) or whose lease has expired, skipping rows another claimer has locked. Each gets a new token and an
     * expiry of database {@code now() + lease}. The claim commits before this returns: no transaction stays open.
     */
    public List<Claim> claim(String group, int limit, Duration lease, String owner) {
        bounded("limit", limit, 1, 1000);
        long leaseMillis = millis("lease", lease, Duration.ofMillis(1), MAX_LEASE);
        List<State> claimed = jdbc.sql("""
                        WITH due AS (
                            SELECT failed_record_id FROM consumer_recovery_state
                             WHERE consumer_group = :g
                               AND ((status = 'SCHEDULED' AND next_attempt_at <= now())
                                    OR (status = 'LEASED' AND lease_expires_at <= now()))
                             ORDER BY CASE WHEN status = 'LEASED' THEN lease_expires_at ELSE next_attempt_at END,
                                      failed_record_id
                             LIMIT :limit
                               FOR UPDATE SKIP LOCKED)
                        UPDATE consumer_recovery_state s
                           SET status = 'LEASED', lease_token = gen_random_uuid(), lease_owner = :owner,
                               lease_expires_at = now() + :leaseMillis * interval '1 millisecond',
                               last_event = 'CLAIMED', last_category = NULL, last_sql_state = NULL,
                               last_detail = CASE WHEN s.status = 'LEASED'
                                                  THEN 'claimed after the lease of ' || s.lease_owner || ' expired'
                                                  ELSE 'claimed' END,
                               last_actor = :owner, version = s.version + 1, updated_at = now()
                          FROM due
                         WHERE s.failed_record_id = due.failed_record_id
                        RETURNING s.failed_record_id, s.consumer_group, s.status, s.budget_round, s.business_attempts,
                                  s.infrastructure_attempts, s.total_attempts, s.next_attempt_at, s.lease_token,
                                  s.lease_owner, s.lease_expires_at, s.completion, s.completed_at, s.last_event,
                                  s.last_category, s.last_sql_state, s.last_detail, s.last_actor, s.version,
                                  s.created_at, s.updated_at""")
                .param("g", ProcessedEventRepository.requireGroup(group))
                .param("limit", limit)
                .param("owner", actor(owner))
                .param("leaseMillis", leaseMillis)
                .query(RecoveryRepository::state)
                .list();
        return claimed.stream()
                .sorted(Comparator.comparing(State::nextAttemptAt).thenComparing(State::failedRecordId))
                .map(s -> new Claim(s, failures.findParked(s.failedRecordId()).orElseThrow(() ->
                        new IllegalStateException("recovery " + s.failedRecordId() + " has no parked notification"))))
                .toList();
    }

    /**
     * Whether {@code token} is still the current, unexpired lease of the recovery, by the database clock. Checked
     * just before processing starts; the result writes stay fenced by the token whatever this returned.
     */
    public boolean holds(UUID id, UUID token) {
        return jdbc.sql("""
                        SELECT EXISTS (SELECT 1 FROM consumer_recovery_state
                                        WHERE failed_record_id = :id AND status = 'LEASED' AND lease_token = :token
                                          AND lease_expires_at > now())""")
                .param("id", Objects.requireNonNull(id))
                .param("token", Objects.requireNonNull(token))
                .query(Boolean.class)
                .single();
    }

    /**
     * Records the notification as recovered. V10 refuses it unless a processed-event marker for the parked
     * notification's verified event id exists in its group.
     *
     * @return false if this lease is no longer the current one (nothing changed)
     */
    public boolean complete(UUID id, UUID token, Completion completion, String actor, String detail) {
        return jdbc.sql("UPDATE consumer_recovery_state SET " + END_LEASE + """
                        , status = 'RECOVERED', completion = :completion, completed_at = now(),
                          total_attempts = total_attempts + 1, last_event = 'RECOVERED', last_category = NULL,
                          last_sql_state = NULL, last_detail = :detail
                         WHERE failed_record_id = :id AND status = 'LEASED' AND lease_token = :token""")
                .param("completion", Objects.requireNonNull(completion, "completion").name())
                .param("detail", QuarantineRepository.safeDetail(detail))
                .param("actor", actor(actor))
                .param("id", Objects.requireNonNull(id))
                .param("token", Objects.requireNonNull(token))
                .update() == 1;
    }

    /**
     * Records a failed attempt and schedules the next one at database {@code now() + retryAfter}. An {@link
     * FailureCategory#INFRASTRUCTURE} failure counts towards the infrastructure counter only, any other towards the
     * business budget of the round.
     *
     * @return false if this lease is no longer the current one (nothing changed)
     */
    public boolean fail(UUID id, UUID token, FailureCategory category, String sqlState, String detail,
                        Duration retryAfter, String actor) {
        boolean infrastructure = requireRetryable(category) == FailureCategory.INFRASTRUCTURE;
        return jdbc.sql("UPDATE consumer_recovery_state SET " + END_LEASE + """
                        , status = 'SCHEDULED', business_attempts = business_attempts + :business,
                          infrastructure_attempts = infrastructure_attempts + :infrastructure,
                          total_attempts = total_attempts + 1,
                          next_attempt_at = now() + :retryMillis * interval '1 millisecond',
                          last_event = 'ATTEMPT_FAILED', last_category = :category, last_sql_state = :state,
                          last_detail = :detail
                         WHERE failed_record_id = :id AND status = 'LEASED' AND lease_token = :token""")
                .param("business", infrastructure ? 0 : 1)
                .param("infrastructure", infrastructure ? 1 : 0)
                .param("retryMillis", millis("retryAfter", retryAfter, Duration.ZERO, MAX_DELAY))
                .param("category", category.name())
                .param("state", sqlState(sqlState))
                .param("detail", QuarantineRepository.safeDetail(detail))
                .param("actor", actor(actor))
                .param("id", Objects.requireNonNull(id))
                .param("token", Objects.requireNonNull(token))
                .update() == 1;
    }

    /**
     * Records the last business attempt of the round and moves the recovery to MANUAL_REVIEW.
     *
     * @return false if this lease is no longer the current one (nothing changed)
     */
    public boolean exhaust(UUID id, UUID token, FailureCategory category, String sqlState, String detail, String actor) {
        if (requireRetryable(category) == FailureCategory.INFRASTRUCTURE) {
            throw new IllegalArgumentException("an infrastructure failure never exhausts a budget");
        }
        return toManualReview(id, token, "EXHAUSTED", category.name(), sqlState, detail, actor);
    }

    /**
     * The stored notification no longer verifies: MANUAL_REVIEW at once (retrying cannot change immutable records).
     *
     * @return false if this lease is no longer the current one (nothing changed)
     */
    public boolean reject(UUID id, UUID token, String detail, String actor) {
        return toManualReview(id, token, "REJECTED", "REJECTED", null, detail, actor);
    }

    private boolean toManualReview(UUID id, UUID token, String event, String category, String sqlState, String detail,
                                   String actor) {
        return jdbc.sql("UPDATE consumer_recovery_state SET " + END_LEASE + """
                        , status = 'MANUAL_REVIEW', business_attempts = business_attempts + 1,
                          total_attempts = total_attempts + 1, last_event = :event, last_category = :category,
                          last_sql_state = :state, last_detail = :detail
                         WHERE failed_record_id = :id AND status = 'LEASED' AND lease_token = :token""")
                .param("event", event)
                .param("category", category)
                .param("state", sqlState(sqlState))
                .param("detail", QuarantineRepository.safeDetail(detail))
                .param("actor", actor(actor))
                .param("id", Objects.requireNonNull(id))
                .param("token", Objects.requireNonNull(token))
                .update() == 1;
    }

    /**
     * Gives an unattempted lease back (shutdown): SCHEDULED, due now, no counter changes.
     *
     * @return false if this lease is no longer the current one (nothing changed)
     */
    public boolean release(UUID id, UUID token, String actor) {
        return jdbc.sql("UPDATE consumer_recovery_state SET " + END_LEASE + """
                        , status = 'SCHEDULED', next_attempt_at = now(), last_event = 'RELEASED', last_category = NULL,
                          last_sql_state = NULL, last_detail = 'released unattempted'
                         WHERE failed_record_id = :id AND status = 'LEASED' AND lease_token = :token""")
                .param("actor", actor(actor))
                .param("id", Objects.requireNonNull(id))
                .param("token", Objects.requireNonNull(token))
                .update() == 1;
    }

    /**
     * An operator asks to retry a recovery that is in MANUAL_REVIEW in round {@code expectedRound} (the round the
     * operator inspected): a new round, its counters at 0, due now. The update is conditional on both the status and
     * the round, so a request is applied at most once: a repeat, a concurrent duplicate or a delayed one arriving after
     * the next round has itself ended in MANUAL_REVIEW finds a later round and is {@link RedriveOutcome#STALE}, and
     * writes nothing. The history of every earlier round stays; a recovered notification is final.
     */
    public RedriveResult requestRedrive(UUID id, int expectedRound, String operator, String reason) {
        if (operator == null || !OPERATOR_FORMAT.matcher(operator).matches()) {
            throw new IllegalArgumentException("operator must match " + OPERATOR_FORMAT.pattern());
        }
        if (reason == null || reason.isBlank() || reason.length() > 300 || !reason.matches("[ -~]+")) {
            throw new IllegalArgumentException("reason must be 1 to 300 printable ASCII characters");
        }
        if (expectedRound < 1) {
            throw new IllegalArgumentException("expectedRound must be at least 1");
        }
        Optional<State> updated = jdbc.sql("""
                        UPDATE consumer_recovery_state
                           SET status = 'SCHEDULED', budget_round = budget_round + 1, business_attempts = 0,
                               infrastructure_attempts = 0, next_attempt_at = now(), last_event = 'REDRIVE_REQUESTED',
                               last_category = NULL, last_sql_state = NULL, last_detail = :reason,
                               last_actor = :actor, version = version + 1, updated_at = now()
                         WHERE failed_record_id = :id AND status = 'MANUAL_REVIEW' AND budget_round = :round
                        RETURNING""" + " " + STATE_COLUMNS)
                .param("reason", "redrive requested: " + reason.strip())
                .param("actor", "operator:" + operator)
                .param("id", Objects.requireNonNull(id))
                .param("round", expectedRound)
                .query(RecoveryRepository::state)
                .optional();
        if (updated.isPresent()) {
            return new RedriveResult(RedriveOutcome.REQUESTED, updated);
        }
        Optional<State> current = find(id);
        if (current.isEmpty()) {
            return new RedriveResult(RedriveOutcome.NOT_FOUND, current);
        }
        State s = current.get();
        RedriveOutcome outcome = s.status() == Status.RECOVERED ? RedriveOutcome.ALREADY_RECOVERED
                : s.budgetRound() != expectedRound ? RedriveOutcome.STALE
                : RedriveOutcome.NOT_IN_MANUAL_REVIEW;
        return new RedriveResult(outcome, current);
    }

    // ---- reading -------------------------------------------------------------------------------------------

    public Optional<State> find(UUID id) {
        return jdbc.sql("SELECT " + STATE_COLUMNS + " FROM consumer_recovery_state WHERE failed_record_id = :id")
                .param("id", id)
                .query(RecoveryRepository::state)
                .optional();
    }

    /** At most {@code limit} recoveries, most recently changed first; {@code group} and {@code status} optional. */
    public List<State> list(String group, Status status, int limit) {
        bounded("limit", limit, 1, 1000);
        return jdbc.sql("SELECT " + STATE_COLUMNS + """
                         FROM consumer_recovery_state
                        WHERE (CAST(:g AS text) IS NULL OR consumer_group = :g)
                          AND (CAST(:status AS text) IS NULL OR status = :status)
                        ORDER BY updated_at DESC, failed_record_id
                        LIMIT :limit""")
                .param("g", group == null ? null : ProcessedEventRepository.requireGroup(group))
                .param("status", status == null ? null : status.name())
                .param("limit", limit)
                .query(RecoveryRepository::state)
                .list();
    }

    /** The whole history of one recovery, in order. */
    public List<Event> history(UUID id) {
        return jdbc.sql("""
                        SELECT failed_record_id, seq, event, from_status, to_status, budget_round, business_attempts,
                               infrastructure_attempts, total_attempts, category, sql_state, detail, actor, lease_token,
                               lease_expires_at, next_attempt_at, completion, recorded_at
                          FROM consumer_recovery_events WHERE failed_record_id = :id ORDER BY seq""")
                .param("id", id)
                .query((rs, n) -> new Event(uuid(rs, "failed_record_id"), rs.getInt("seq"), rs.getString("event"),
                        status(rs.getString("from_status")), status(rs.getString("to_status")), rs.getInt("budget_round"),
                        rs.getInt("business_attempts"), rs.getInt("infrastructure_attempts"),
                        rs.getInt("total_attempts"), rs.getString("category"), rs.getString("sql_state"),
                        rs.getString("detail"), rs.getString("actor"), uuid(rs, "lease_token"),
                        instant(rs, "lease_expires_at"), instant(rs, "next_attempt_at"),
                        completion(rs.getString("completion")), instant(rs, "recorded_at")))
                .list();
    }

    // ---- helpers -------------------------------------------------------------------------------------------

    private static State state(ResultSet rs, int n) throws SQLException {
        return new State(uuid(rs, "failed_record_id"), rs.getString("consumer_group"), status(rs.getString("status")),
                rs.getInt("budget_round"), rs.getInt("business_attempts"), rs.getInt("infrastructure_attempts"),
                rs.getInt("total_attempts"), instant(rs, "next_attempt_at"), uuid(rs, "lease_token"),
                rs.getString("lease_owner"), instant(rs, "lease_expires_at"), completion(rs.getString("completion")),
                instant(rs, "completed_at"), rs.getString("last_event"), rs.getString("last_category"),
                rs.getString("last_sql_state"), rs.getString("last_detail"), rs.getString("last_actor"),
                rs.getInt("version"), instant(rs, "created_at"), instant(rs, "updated_at"));
    }

    private static Status status(String s) {
        return s == null ? null : Status.valueOf(s);
    }

    private static Completion completion(String s) {
        return s == null ? null : Completion.valueOf(s);
    }

    private static FailureCategory requireRetryable(FailureCategory category) {
        Objects.requireNonNull(category, "category");
        if (category == FailureCategory.RECORD_NOT_FOUND) {
            throw new IllegalArgumentException("a missing record is a rejection, not a failed attempt");
        }
        return category;
    }

    static String actor(String actor) {
        if (actor == null || !ACTOR_FORMAT.matcher(actor).matches()) {
            throw new IllegalArgumentException("actor must match " + ACTOR_FORMAT.pattern());
        }
        return actor;
    }

    private static String sqlState(String s) {
        return s != null && s.matches("[0-9A-Z]{5}") ? s : null;
    }

    private static void bounded(String name, int value, int min, int max) {
        if (value < min || value > max) {
            throw new IllegalArgumentException(name + " must be between " + min + " and " + max);
        }
    }

    private static long millis(String name, Duration d, Duration min, Duration max) {
        Objects.requireNonNull(d, name);
        if (d.compareTo(min) < 0 || d.compareTo(max) > 0) {
            throw new IllegalArgumentException(name + " must be between " + min + " and " + max);
        }
        return d.toMillis();
    }
}
