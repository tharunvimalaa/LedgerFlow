package dev.ledgerflow.persistence;

import java.time.Instant;
import java.util.Objects;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Process-wide pipeline state for metrics (Stage 3D.0, ADR-0027): a few figures about the transactional outbox and the
 * parked-notification recovery. It is meant to be sampled on a schedule by one process, never once per scrape or per
 * request.
 *
 * <p>What it deliberately does <em>not</em> report: the number of payments waiting to be reconciled, or any total over
 * {@code payments}, {@code journal_*} or {@code outbox} history. Those need a scan (the payment backlog has no index
 * across tenants and this stage adds no migration), and the answers are available elsewhere: the outbox backlog here,
 * the consumer offset distance from Kafka, the sweeper's last pass, and the per-tenant counts of
 * {@link ProcessingStatusQuery}. A figure that is not measured is absent, never zero.
 *
 * <p><b>Bounds.</b> One read-only repeatable-read transaction with {@code statement_timeout} 2 s. Every count stops at
 * {@code cap} rows (default {@value #CAP}): the work of a count is limited by the cap, not by the table, and a figure
 * that reached it carries an explicit {@code *Capped} indicator (the true number is then at least the cap). The "oldest
 * due" figure reads one row in {@code outbox_pending_idx} order. These queries are written to be index-friendly and
 * capped; no plan has been inspected or timed under a large backlog, so this class makes no claim of an index-only
 * scan, a constant cost, or zero overhead on financial processing. The sampler records its own duration
 * ({@code ledgerflow_pipeline_observation_seconds}) so the cost can be seen, not assumed.
 *
 * <p><b>Time.</b> "Overdue" is measured from the row's {@code next_attempt_at}, which the writing transaction set to its
 * own {@code now()}, i.e. the START of that transaction, not its commit. A row becomes visible to the relay only at
 * commit, so the figure over-states the age by the writer's transaction time: it is a conservative measure of how long
 * the relay has had work due, and must not be read as publication or commit latency.
 */
public final class OperationalState {

    /** Default cap of every count. */
    public static final int CAP = 10_000;
    private static final int STATEMENT_TIMEOUT_MILLIS = 2_000;

    /**
     * @param outboxPending            pending rows, at most the cap
     * @param outboxPendingCapped      true if there are more than the cap
     * @param outboxDueSeconds         seconds since the earliest pending row became due, 0 if none is due (or none pending)
     * @param recoveryScheduled        parked notifications waiting for their next recovery attempt (at most the cap)
     * @param recoveryScheduledCapped  true if there are more
     * @param recoveryLeased           parked notifications a recovery worker holds right now (at most the cap)
     * @param recoveryLeasedCapped     true if there are more
     * @param recoveryManualReview     parked notifications that need an operator (at most the cap)
     * @param recoveryManualReviewCapped true if there are more
     * @param asOf                     the database time of the snapshot
     */
    public record Observation(long outboxPending, boolean outboxPendingCapped, double outboxDueSeconds,
                              long recoveryScheduled, boolean recoveryScheduledCapped,
                              long recoveryLeased, boolean recoveryLeasedCapped,
                              long recoveryManualReview, boolean recoveryManualReviewCapped, Instant asOf) {
    }

    private final ReadSnapshot snapshot;
    private final JdbcClient jdbc;
    private final String consumerGroup;
    private final int cap;

    public OperationalState(PlatformTransactionManager transactions, JdbcClient jdbc, String consumerGroup) {
        this(transactions, jdbc, consumerGroup, CAP);
    }

    public OperationalState(PlatformTransactionManager transactions, JdbcClient jdbc, String consumerGroup, int cap) {
        if (cap < 1 || cap > 1_000_000) {
            throw new IllegalArgumentException("cap must be between 1 and 1000000");
        }
        this.snapshot = new ReadSnapshot(transactions, jdbc);
        this.jdbc = Objects.requireNonNull(jdbc);
        this.consumerGroup = Objects.requireNonNull(consumerGroup);
        this.cap = cap;
    }

    private record Counted(long value, boolean capped) {
    }

    private Counted recovery(String status) {
        long n = jdbc.sql("SELECT count(*) FROM (SELECT 1 FROM consumer_recovery_state WHERE consumer_group = :group"
                        + " AND status = :status LIMIT " + (cap + 1) + ") s")
                .param("group", consumerGroup).param("status", status).query(Long.class).single();
        return new Counted(Math.min(n, cap), n > cap);
    }

    public Observation observe() {
        ReadSnapshot.Snapshot<Observation> read = snapshot.read(() -> {
            jdbc.sql("SET LOCAL statement_timeout = " + STATEMENT_TIMEOUT_MILLIS).update();   // a constant, not input
            long pending = jdbc.sql("SELECT count(*) FROM (SELECT 1 FROM outbox WHERE status = 'PENDING' LIMIT "
                    + (cap + 1) + ") s").query(Long.class).single();
            double due = jdbc.sql("""
                            SELECT coalesce(greatest(0, extract(epoch FROM (statement_timestamp() - first_due))), 0)
                              FROM (SELECT min(next_attempt_at) AS first_due
                                      FROM (SELECT next_attempt_at FROM outbox WHERE status = 'PENDING'
                                             ORDER BY next_attempt_at, created_at, event_id LIMIT 1) one) first""")
                    .query(Double.class).single();
            Counted scheduled = recovery("SCHEDULED");
            Counted leased = recovery("LEASED");
            Counted manual = recovery("MANUAL_REVIEW");
            return new Observation(Math.min(pending, cap), pending > cap, due, scheduled.value(), scheduled.capped(),
                    leased.value(), leased.capped(), manual.value(), manual.capped(), Instant.EPOCH);
        });
        Observation o = read.value();
        return new Observation(o.outboxPending(), o.outboxPendingCapped(), o.outboxDueSeconds(),
                o.recoveryScheduled(), o.recoveryScheduledCapped(), o.recoveryLeased(), o.recoveryLeasedCapped(),
                o.recoveryManualReview(), o.recoveryManualReviewCapped(), read.asOf());
    }
}
