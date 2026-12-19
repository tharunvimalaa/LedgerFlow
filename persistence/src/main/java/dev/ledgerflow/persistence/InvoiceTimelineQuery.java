package dev.ledgerflow.persistence;

import static dev.ledgerflow.persistence.JdbcMapping.instant;
import static dev.ledgerflow.persistence.JdbcMapping.toDb;
import static dev.ledgerflow.persistence.JdbcMapping.uuid;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.Invoice;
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
 * The recorded history of one invoice (Stage 1E.1), read from the authoritative tables only.
 *
 * <p>Entries, all inside the invoice's tenant:
 * <ul>
 *   <li>{@code INVOICE_ISSUED}: the invoice's issuance journal</li>
 *   <li>{@code PAYMENT_DELIVERY}: every stored delivery of a payment whose source-qualified
 *       reference names this invoice, with its immutable ingestion status</li>
 *   <li>{@code EVENT_ID_REUSE_REJECTED}: a delivery that reused such a payment's event id with a
 *       different payload; only its conflict evidence exists</li>
 *   <li>{@code ALLOCATION}: money applied to this invoice</li>
 *   <li>{@code REVIEW_ITEM_OPENED}: review items of those payments</li>
 * </ul>
 * Order is (recorded_at, kind rank, entry id): deterministic, and stable across pages. Times are
 * when LedgerFlow recorded the entry, not business times.
 */
public final class InvoiceTimelineQuery {

    public enum Kind {
        INVOICE_ISSUED, PAYMENT_DELIVERY, EVENT_ID_REUSE_REJECTED, ALLOCATION, REVIEW_ITEM_OPENED
    }

    /** Position in the timeline order. */
    public record PageKey(Instant recordedAt, int rank, UUID entryId) {
        public PageKey {
            Objects.requireNonNull(recordedAt, "recordedAt");
            Objects.requireNonNull(entryId, "entryId");
        }
    }

    /**
     * One timeline entry. Fields that do not apply to its kind are null.
     *
     * @param entryId     the journal, delivery, conflict evidence, allocation or review item id
     * @param detail      delivery status, conflict kind or review reason
     * @param amountMinor invoice, delivery (as submitted) or allocation amount
     */
    public record Entry(Instant recordedAt, Kind kind, UUID entryId, UUID paymentId, String paymentRef,
                        String eventSource, String eventId, String detail, Long amountMinor, String currency,
                        UUID journalId) {
        public PageKey key() {
            return new PageKey(recordedAt, kind.ordinal(), entryId);
        }
    }

    public record Page(Invoice invoice, List<Entry> entries) {
        public Page {
            entries = List.copyOf(entries);
        }
    }

    private static final String ENTRIES = """
            WITH inv AS (
                SELECT id, tenant_id, source, external_ref, amount_minor, currency
                  FROM invoices WHERE tenant_id = :tenant AND id = :invoice
            ), pays AS (
                SELECT p.id, p.payment_ref
                  FROM payments p JOIN inv ON p.tenant_id = inv.tenant_id
                                          AND p.invoice_source = inv.source AND p.invoice_ref = inv.external_ref
            ), entries AS (
                SELECT j.created_at AS recorded_at, 0 AS rank, j.id AS entry_id, 'INVOICE_ISSUED' AS kind,
                       NULL::uuid AS payment_id, NULL::text AS payment_ref, NULL::text AS event_source,
                       NULL::text AS event_id, NULL::text AS detail, inv.amount_minor, inv.currency, j.id AS journal_id
                  FROM journal_transactions j JOIN inv
                    ON j.tenant_id = inv.tenant_id
                   AND j.operation_key = 'invoice-issued/' || inv.source || '/' || inv.external_ref
                UNION ALL
                SELECT d.received_at, 1, d.id, 'PAYMENT_DELIVERY', d.payment_id, d.payment_ref, d.source, d.event_id,
                       d.status, d.amount_minor, d.currency, d.journal_id
                  FROM payment_ingest d JOIN pays ON d.payment_id = pays.id
                 WHERE d.tenant_id = :tenant
                UNION ALL
                SELECT c.created_at, 2, c.id, 'EVENT_ID_REUSE_REJECTED', c.payment_id, c.payment_ref, c.source,
                       c.event_id, c.kind, c.amount_minor, c.currency, NULL::uuid
                  FROM payment_ingest_conflicts c JOIN pays ON c.payment_id = pays.id
                 WHERE c.tenant_id = :tenant AND c.kind = 'EVENT_ID_REUSED'
                UNION ALL
                SELECT a.created_at, 3, a.id, 'ALLOCATION', a.payment_id, pays.payment_ref, NULL, NULL, NULL,
                       a.amount_minor, a.currency, j.id
                  FROM allocations a
                  JOIN pays ON a.payment_id = pays.id
                  LEFT JOIN journal_transactions j ON j.tenant_id = a.tenant_id AND j.operation_key = a.operation_key
                 WHERE a.tenant_id = :tenant AND a.invoice_id = :invoice
                UNION ALL
                SELECT e.created_at, 4, e.id, 'REVIEW_ITEM_OPENED', e.payment_id, pays.payment_ref, NULL, NULL,
                       e.reason_code, NULL, NULL, NULL
                  FROM reconciliation_exceptions e JOIN pays ON e.payment_id = pays.id
                 WHERE e.tenant_id = :tenant
            )
            SELECT * FROM entries""";

    private final ReadSnapshot snapshot;
    private final JdbcClient jdbc;
    private final InvoiceRepository invoices;

    public InvoiceTimelineQuery(PlatformTransactionManager transactions, JdbcClient jdbc) {
        this.snapshot = new ReadSnapshot(transactions, jdbc);
        this.jdbc = Objects.requireNonNull(jdbc);
        this.invoices = new InvoiceRepository(jdbc);
    }

    /**
     * The invoice's current state and one page of its timeline, from one snapshot. Empty if the
     * invoice does not exist in {@code tenant}.
     */
    public Optional<ReadSnapshot.Snapshot<Page>> page(TenantId tenant, UUID invoiceId, PageKey after, int limit) {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(invoiceId, "invoiceId");
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        ReadSnapshot.Snapshot<Page> read = snapshot.read(() -> invoices.findById(tenant, invoiceId)
                .map(invoice -> new Page(invoice, entries(tenant, invoiceId, after, limit)))
                .orElse(null));
        return read.value() == null ? Optional.empty() : Optional.of(read);
    }

    private List<Entry> entries(TenantId tenant, UUID invoiceId, PageKey after, int limit) {
        String sql = ENTRIES
                + (after == null ? "" : " WHERE (recorded_at, rank, entry_id) > (:afterAt, :afterRank, :afterId)")
                + " ORDER BY recorded_at, rank, entry_id LIMIT :limit";
        JdbcClient.StatementSpec spec = jdbc.sql(sql)
                .param("tenant", tenant.value())
                .param("invoice", invoiceId)
                .param("limit", limit);
        if (after != null) {
            spec = spec.param("afterAt", toDb(after.recordedAt()))
                    .param("afterRank", after.rank())
                    .param("afterId", after.entryId());
        }
        return spec.query(InvoiceTimelineQuery::map).list();
    }

    private static Entry map(ResultSet rs, int row) throws SQLException {
        long amount = rs.getLong("amount_minor");
        Long amountMinor = rs.wasNull() ? null : amount;
        Kind kind = Kind.valueOf(rs.getString("kind"));
        if (kind.ordinal() != rs.getInt("rank")) {
            throw new IllegalStateException("timeline rank does not match kind " + kind);
        }
        return new Entry(instant(rs, "recorded_at"), kind, uuid(rs, "entry_id"), uuid(rs, "payment_id"),
                rs.getString("payment_ref"), rs.getString("event_source"), rs.getString("event_id"),
                rs.getString("detail"), amountMinor, rs.getString("currency"), uuid(rs, "journal_id"));
    }
}
