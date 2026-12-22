package dev.ledgerflow.persistence;

import static dev.ledgerflow.persistence.JdbcMapping.instant;
import static dev.ledgerflow.persistence.JdbcMapping.toDb;
import static dev.ledgerflow.persistence.JdbcMapping.uuid;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.payment.Payment;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * The recorded history of one payment (Stage 3B), the counterpart of {@link InvoiceTimelineQuery}: read from the
 * authoritative tables only, inside the payment's tenant, in one snapshot together with the payment's current state
 * and exact counts of what is recorded about it.
 *
 * <p>Entries:
 * <ul>
 *   <li>{@code PAYMENT_DELIVERY}: every stored delivery that resolved to this payment (the accepted one, identical
 *       duplicates under new event ids, and deliveries that reused the payment reference with different content),
 *       with its immutable ingestion status; the accepted delivery carries the receipt journal</li>
 *   <li>{@code EVENT_ID_REUSE_REJECTED}: a delivery that reused an event id of this payment with a different payload;
 *       only its conflict evidence exists</li>
 *   <li>{@code ALLOCATION}: money applied to an invoice, with the invoice and the allocation journal</li>
 *   <li>{@code REVIEW_ITEM_OPENED}: review items opened for this payment</li>
 * </ul>
 * Order is (recorded_at, kind rank, entry id): deterministic and stable across pages. Times are when LedgerFlow
 * recorded the entry, not business times.
 */
public final class PaymentTimelineQuery {

    public enum Kind {
        PAYMENT_DELIVERY, EVENT_ID_REUSE_REJECTED, ALLOCATION, REVIEW_ITEM_OPENED
    }

    public record PageKey(Instant recordedAt, int rank, UUID entryId) {
        public PageKey {
            Objects.requireNonNull(recordedAt, "recordedAt");
            Objects.requireNonNull(entryId, "entryId");
        }
    }

    /**
     * One entry; members that do not apply to its kind are null.
     *
     * @param entryId   the delivery, conflict evidence, allocation or review item id
     * @param detail    delivery status, conflict kind or review reason
     * @param amount    delivery (as submitted) or allocation amount in minor units
     * @param journalId the receipt journal (accepted delivery) or the allocation journal
     */
    public record Entry(Instant recordedAt, Kind kind, UUID entryId, String eventSource, String eventId, String detail,
                        Long amount, String currency, UUID journalId, UUID invoiceId, String invoiceSource,
                        String invoiceRef) {
        public PageKey key() {
            return new PageKey(recordedAt, kind.ordinal(), entryId);
        }
    }

    /**
     * Exact counts of what is recorded about the payment, from the same snapshot as its state.
     *
     * @param deliveries          stored deliveries that resolved to it
     * @param eventIdReuses       rejected event-id reuses with evidence
     * @param allocations         allocations of its money to invoices
     * @param reviewItems         review items opened for it, of any status
     * @param openReviewItems     of which still open
     */
    public record Counts(long deliveries, long eventIdReuses, long allocations, long reviewItems,
                         long openReviewItems) {
    }

    public record Detail(Payment payment, Counts counts) {
    }

    public record Page(Payment payment, List<Entry> entries) {
        public Page {
            entries = List.copyOf(entries);
        }
    }

    private static final String ENTRIES = """
            WITH entries AS (
                SELECT d.received_at AS recorded_at, 0 AS rank, d.id AS entry_id, 'PAYMENT_DELIVERY' AS kind,
                       d.source AS event_source, d.event_id, d.status AS detail, d.amount_minor, d.currency,
                       d.journal_id, NULL::uuid AS invoice_id, NULL::text AS invoice_source, NULL::text AS invoice_ref
                  FROM payment_ingest d
                 WHERE d.tenant_id = :tenant AND d.payment_id = :payment
                UNION ALL
                SELECT c.created_at, 1, c.id, 'EVENT_ID_REUSE_REJECTED', c.source, c.event_id, c.kind, c.amount_minor,
                       c.currency, NULL, NULL, NULL, NULL
                  FROM payment_ingest_conflicts c
                 WHERE c.tenant_id = :tenant AND c.payment_id = :payment AND c.kind = 'EVENT_ID_REUSED'
                UNION ALL
                SELECT a.created_at, 2, a.id, 'ALLOCATION', NULL, NULL, NULL, a.amount_minor, a.currency, j.id,
                       a.invoice_id, i.source, i.external_ref
                  FROM allocations a
                  JOIN invoices i ON i.tenant_id = a.tenant_id AND i.id = a.invoice_id
                  LEFT JOIN journal_transactions j ON j.tenant_id = a.tenant_id AND j.operation_key = a.operation_key
                 WHERE a.tenant_id = :tenant AND a.payment_id = :payment
                UNION ALL
                SELECT e.created_at, 3, e.id, 'REVIEW_ITEM_OPENED', NULL, NULL, e.reason_code, NULL, NULL, NULL,
                       NULL, NULL, NULL
                  FROM reconciliation_exceptions e
                 WHERE e.tenant_id = :tenant AND e.payment_id = :payment
            )
            SELECT * FROM entries""";

    private static final String COUNTS = """
            SELECT (SELECT count(*) FROM payment_ingest WHERE tenant_id = :tenant AND payment_id = :payment) AS deliveries,
                   (SELECT count(*) FROM payment_ingest_conflicts
                     WHERE tenant_id = :tenant AND payment_id = :payment AND kind = 'EVENT_ID_REUSED') AS event_id_reuses,
                   (SELECT count(*) FROM allocations WHERE tenant_id = :tenant AND payment_id = :payment) AS allocations,
                   (SELECT count(*) FROM reconciliation_exceptions
                     WHERE tenant_id = :tenant AND payment_id = :payment) AS review_items,
                   (SELECT count(*) FROM reconciliation_exceptions
                     WHERE tenant_id = :tenant AND payment_id = :payment AND status = 'OPEN') AS open_review_items""";

    private final ReadSnapshot snapshot;
    private final JdbcClient jdbc;
    private final PaymentRepository payments;

    public PaymentTimelineQuery(PlatformTransactionManager transactions, JdbcClient jdbc) {
        this.snapshot = new ReadSnapshot(transactions, jdbc);
        this.jdbc = Objects.requireNonNull(jdbc);
        this.payments = new PaymentRepository(jdbc);
    }

    /** The payment and its record counts from one snapshot; empty if it does not exist in {@code tenant}. */
    public Optional<ReadSnapshot.Snapshot<Detail>> detail(TenantId tenant, UUID paymentId) {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(paymentId, "paymentId");
        ReadSnapshot.Snapshot<Detail> read = snapshot.read(() -> payments.findById(tenant, paymentId)
                .map(payment -> new Detail(payment, counts(tenant, paymentId)))
                .orElse(null));
        return read.value() == null ? Optional.empty() : Optional.of(read);
    }

    /** The payment's current state and one page of its timeline, from one snapshot; empty if it does not exist. */
    public Optional<ReadSnapshot.Snapshot<Page>> page(TenantId tenant, UUID paymentId, PageKey after, int limit) {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(paymentId, "paymentId");
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        ReadSnapshot.Snapshot<Page> read = snapshot.read(() -> payments.findById(tenant, paymentId)
                .map(payment -> new Page(payment, entries(tenant, paymentId, after, limit)))
                .orElse(null));
        return read.value() == null ? Optional.empty() : Optional.of(read);
    }

    private Counts counts(TenantId tenant, UUID paymentId) {
        return jdbc.sql(COUNTS).param("tenant", tenant.value()).param("payment", paymentId)
                .query((rs, row) -> new Counts(rs.getLong("deliveries"), rs.getLong("event_id_reuses"),
                        rs.getLong("allocations"), rs.getLong("review_items"), rs.getLong("open_review_items")))
                .single();
    }

    private List<Entry> entries(TenantId tenant, UUID paymentId, PageKey after, int limit) {
        String sql = ENTRIES
                + (after == null ? "" : " WHERE (recorded_at, rank, entry_id) > (:afterAt, :afterRank, :afterId)")
                + " ORDER BY recorded_at, rank, entry_id LIMIT :limit";
        JdbcClient.StatementSpec spec = jdbc.sql(sql)
                .param("tenant", tenant.value())
                .param("payment", paymentId)
                .param("limit", limit);
        if (after != null) {
            spec = spec.param("afterAt", toDb(after.recordedAt()))
                    .param("afterRank", after.rank())
                    .param("afterId", after.entryId());
        }
        return spec.query(PaymentTimelineQuery::map).list();
    }

    private static Entry map(ResultSet rs, int row) throws SQLException {
        long amount = rs.getLong("amount_minor");
        Long amountMinor = rs.wasNull() ? null : amount;
        Kind kind = Kind.valueOf(rs.getString("kind"));
        if (kind.ordinal() != rs.getInt("rank")) {
            throw new IllegalStateException("timeline rank does not match kind " + kind);
        }
        return new Entry(instant(rs, "recorded_at"), kind, uuid(rs, "entry_id"), rs.getString("event_source"),
                rs.getString("event_id"), rs.getString("detail"), amountMinor, rs.getString("currency"),
                uuid(rs, "journal_id"), uuid(rs, "invoice_id"), rs.getString("invoice_source"),
                rs.getString("invoice_ref"));
    }
}
