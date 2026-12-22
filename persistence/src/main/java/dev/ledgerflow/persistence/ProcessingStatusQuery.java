package dev.ledgerflow.persistence;

import static dev.ledgerflow.persistence.JdbcMapping.instant;

import dev.ledgerflow.domain.common.TenantId;
import java.time.Instant;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * What the processing pipeline has recorded for one tenant (Stage 3B, ADR-0025), every figure from one
 * {@link ReadSnapshot}. It reads only what PostgreSQL holds: the payments and invoices (the reconciliation backlog),
 * the transactional outbox, the consumer's processed markers and its parked notifications with their recovery state.
 * It never contacts Kafka and never measures time over an interval, so it cannot report consumer lag, throughput,
 * worker liveness or any history. A caller must not present those as known.
 *
 * <p>Scoping. Every query filters on the tenant. Parked notifications carry the tenant only as a claim of the Kafka
 * message; the V9 insert guard parks a notification only after verifying that claim against PostgreSQL, so a parked
 * row is attributed to {@code claimed_tenant_id}. Quarantined records, which could not be verified, belong to no
 * tenant and are not reported here.
 *
 * <p>Cost. All figures are aggregates over the tenant's own rows, reached through tenant-prefixed indexes, like the
 * dashboard summary: their cost grows with the tenant's data, their result size does not.
 */
public final class ProcessingStatusQuery {

    /** The consumer group of the reconciliation workers (the worker's {@code ConsumerSettings.DEFAULT_GROUP}). */
    public static final String DEFAULT_CONSUMER_GROUP = "ledgerflow.reconciliation.v1";

    /** Where a parked notification stands in recovery; NOT_ENROLLED has no recovery row yet. */
    public enum Recovery {
        NOT_ENROLLED, SCHEDULED, LEASED, RECOVERED, MANUAL_REVIEW
    }

    /**
     * Payments that still need a reconciliation attempt, and payments that legitimately wait.
     *
     * @param pendingEvaluation        recorded, never evaluated
     * @param awaitingResolvableInvoice waiting although the invoice they name now exists (a wake-up was missed)
     * @param waitingForInvoice        waiting for an invoice that does not exist yet: a business state, not a backlog
     * @param oldestBacklogSince       when the oldest backlog payment was recorded; null if the backlog is empty
     */
    public record Backlog(long pendingEvaluation, long awaitingResolvableInvoice, long waitingForInvoice,
                          Instant oldestBacklogSince) {
        public long total() {
            return Math.addExact(pendingEvaluation, awaitingResolvableInvoice);
        }
    }

    /**
     * @param pending            written, not yet published to Kafka
     * @param leased             of those, under a live lease: a publisher holds them now (an initial attempt or a retry)
     * @param retrying           of those, whose previous attempt failed and was released with a recorded error
     *                           ({@code last_error}, the predicate of {@code OutboxRepository.summary}). A first
     *                           attempt in progress is leased but not retrying: the claim itself counts an attempt
     * @param published          published (acknowledged by the broker)
     * @param oldestPendingSince when the oldest pending notification was written; null if none is pending
     * @param lastPublishedAt    null if none was ever published
     */
    public record Outbox(long pending, long leased, long retrying, long published, Instant oldestPendingSince,
                         Instant lastPublishedAt) {
        public long total() {
            return Math.addExact(pending, published);
        }
    }

    /**
     * @param processedInvoices        invoice notifications with a processed marker in the group
     * @param processedPayments        payment notifications with a processed marker in the group
     * @param publishedNotProcessed    published notifications without that marker; includes the parked ones
     * @param lastProcessedAt          null if nothing was processed
     */
    public record Consumption(String group, long processedInvoices, long processedPayments,
                              long publishedNotProcessed, Instant lastProcessedAt) {
        public long processed() {
            return Math.addExact(processedInvoices, processedPayments);
        }
    }

    /** @param byRecovery every {@link Recovery} present, zero if none; sums to {@code total} */
    public record Parked(long total, Map<Recovery, Long> byRecovery) {
        public Parked {
            byRecovery = Collections.unmodifiableMap(new EnumMap<>(byRecovery));
        }
    }

    public record Status(Backlog backlog, Outbox outbox, Consumption consumption, Parked parked) {
    }

    private final ReadSnapshot snapshot;
    private final JdbcClient jdbc;

    public ProcessingStatusQuery(PlatformTransactionManager transactions, JdbcClient jdbc) {
        this.snapshot = new ReadSnapshot(transactions, jdbc);
        this.jdbc = Objects.requireNonNull(jdbc);
    }

    public ReadSnapshot.Snapshot<Status> status(TenantId tenant, String consumerGroup) {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(consumerGroup, "consumerGroup");
        return snapshot.read(() -> new Status(backlog(tenant), outbox(tenant), consumption(tenant, consumerGroup),
                parked(tenant, consumerGroup)));
    }

    private Backlog backlog(TenantId tenant) {
        // The same predicate as PaymentRepository.findPendingWork, which the recovery sweeper uses.
        return jdbc.sql("""
                        SELECT count(*) FILTER (WHERE p.reconciliation_state = 'PENDING_EVALUATION') AS pending_evaluation,
                               count(*) FILTER (WHERE p.reconciliation_state = 'AWAITING_INVOICE' AND i.id IS NOT NULL)
                                   AS resolvable,
                               count(*) FILTER (WHERE p.reconciliation_state = 'AWAITING_INVOICE' AND i.id IS NULL)
                                   AS waiting,
                               min(p.created_at) FILTER (WHERE p.reconciliation_state = 'PENDING_EVALUATION'
                                                          OR (p.reconciliation_state = 'AWAITING_INVOICE'
                                                              AND i.id IS NOT NULL)) AS oldest
                          FROM payments p
                          LEFT JOIN invoices i ON i.tenant_id = p.tenant_id AND i.source = p.invoice_source
                                              AND i.external_ref = p.invoice_ref
                         WHERE p.tenant_id = :tenant
                           AND p.reconciliation_state IN ('PENDING_EVALUATION', 'AWAITING_INVOICE')""")
                .param("tenant", tenant.value())
                .query((rs, row) -> new Backlog(rs.getLong("pending_evaluation"), rs.getLong("resolvable"),
                        rs.getLong("waiting"), instant(rs, "oldest")))
                .single();
    }

    private Outbox outbox(TenantId tenant) {
        return jdbc.sql("""
                        SELECT count(*) FILTER (WHERE status = 'PENDING') AS pending,
                               count(*) FILTER (WHERE status = 'PENDING' AND lease_expires_at > now()) AS leased,
                               count(*) FILTER (WHERE status = 'PENDING' AND last_error IS NOT NULL) AS retrying,
                               count(*) FILTER (WHERE status = 'PUBLISHED') AS published,
                               min(created_at) FILTER (WHERE status = 'PENDING') AS oldest_pending,
                               max(published_at) AS last_published
                          FROM outbox WHERE tenant_id = :tenant""")
                .param("tenant", tenant.value())
                .query((rs, row) -> new Outbox(rs.getLong("pending"), rs.getLong("leased"), rs.getLong("retrying"), rs.getLong("published"),
                        instant(rs, "oldest_pending"), instant(rs, "last_published")))
                .single();
    }

    private record Marked(long invoices, long payments, Instant last) {
    }

    private record Bucket(String name, long count) {
    }

    private Consumption consumption(TenantId tenant, String group) {
        Marked marked = jdbc.sql("""
                        SELECT count(*) FILTER (WHERE event_type = 'invoice.created') AS invoices,
                               count(*) FILTER (WHERE event_type = 'payment.received') AS payments,
                               max(processed_at) AS last_processed
                          FROM consumer_processed_events
                         WHERE consumer_group = :group AND tenant_id = :tenant""")
                .param("group", group)
                .param("tenant", tenant.value())
                .query((rs, row) -> new Marked(rs.getLong("invoices"), rs.getLong("payments"),
                        instant(rs, "last_processed")))
                .single();
        long unprocessed = jdbc.sql("""
                        SELECT count(*) FROM outbox o
                         WHERE o.tenant_id = :tenant AND o.status = 'PUBLISHED'
                           AND NOT EXISTS (SELECT 1 FROM consumer_processed_events c
                                            WHERE c.consumer_group = :group AND c.event_id = o.event_id)""")
                .param("group", group)
                .param("tenant", tenant.value())
                .query(Long.class)
                .single();
        return new Consumption(group, marked.invoices(), marked.payments(), unprocessed, marked.last());
    }

    private Parked parked(TenantId tenant, String group) {
        Map<Recovery, Long> by = new EnumMap<>(Recovery.class);
        for (Recovery r : Recovery.values()) {
            by.put(r, 0L);
        }
        List<Bucket> buckets = jdbc.sql("""
                        SELECT coalesce(rs.status, 'NOT_ENROLLED') AS bucket, count(*) AS n
                          FROM consumer_parked_notifications pn
                          JOIN consumer_failed_records f ON f.id = pn.failed_record_id
                          LEFT JOIN consumer_recovery_state rs ON rs.failed_record_id = pn.failed_record_id
                         WHERE f.consumer_group = :group AND f.claimed_tenant_id = :tenant
                         GROUP BY 1""")
                .param("group", group)
                .param("tenant", tenant.value())
                .query((rs, row) -> new Bucket(rs.getString("bucket"), rs.getLong("n")))
                .list();
        buckets.forEach(b -> by.put(Recovery.valueOf(b.name()), b.count()));
        long total = by.values().stream().mapToLong(Long::longValue).reduce(0, Math::addExact);
        return new Parked(total, by);
    }
}
