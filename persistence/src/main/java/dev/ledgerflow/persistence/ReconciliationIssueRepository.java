package dev.ledgerflow.persistence;

import static dev.ledgerflow.persistence.JdbcMapping.instant;
import static dev.ledgerflow.persistence.JdbcMapping.invoiceExternalRef;
import static dev.ledgerflow.persistence.JdbcMapping.invoiceRef;
import static dev.ledgerflow.persistence.JdbcMapping.invoiceSource;
import static dev.ledgerflow.persistence.JdbcMapping.toDb;
import static dev.ledgerflow.persistence.JdbcMapping.uuid;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.reconciliation.ExceptionReason;
import dev.ledgerflow.domain.reconciliation.IssueStatus;
import dev.ledgerflow.domain.reconciliation.ReconciliationIssue;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Review queue ({@code reconciliation_exceptions}). */
public class ReconciliationIssueRepository {

    private static final String COLUMNS = """
            id, tenant_id, payment_id, invoice_source, invoice_ref, reason_code, evidence_json::text AS evidence_json, status,
            operation_key, created_at, resolved_at""";

    private final JdbcClient jdbc;

    public ReconciliationIssueRepository(JdbcClient jdbc) {
        this.jdbc = Objects.requireNonNull(jdbc);
    }

    public void insert(ReconciliationIssue issue) {
        jdbc.sql("""
                INSERT INTO reconciliation_exceptions (id, tenant_id, payment_id, invoice_source, invoice_ref, reason_code,
                                                       evidence_json, status, operation_key, created_at, resolved_at)
                VALUES (:id, :tenant, :payment, :invoiceSource, :invoiceRef, :reason, CAST(:evidence AS jsonb),
                        :status, :key, :created, :resolved)""")
                .param("id", issue.id())
                .param("tenant", issue.tenantId().value())
                .param("payment", issue.paymentId())
                .param("invoiceSource", invoiceSource(issue.invoiceRef()))
                .param("invoiceRef", invoiceExternalRef(issue.invoiceRef()))
                .param("reason", issue.reason().name())
                .param("evidence", issue.evidenceJson())
                .param("status", issue.status().name())
                .param("key", issue.operationKey())
                .param("created", toDb(issue.createdAt()))
                .param("resolved", toDb(issue.resolvedAt()))
                .update();
    }

    /**
     * Inserts the review item unless its operation key (or an open item for the same payment and
     * reason) already exists. Returns true if this call inserted it.
     */
    boolean openIfAbsent(ReconciliationIssue issue) {
        return jdbc.sql("""
                INSERT INTO reconciliation_exceptions (id, tenant_id, payment_id, invoice_source, invoice_ref, reason_code,
                                                       evidence_json, status, operation_key, created_at, resolved_at)
                VALUES (:id, :tenant, :payment, :invoiceSource, :invoiceRef, :reason, CAST(:evidence AS jsonb),
                        :status, :key, :created, :resolved)
                ON CONFLICT DO NOTHING""")
                .param("id", issue.id())
                .param("tenant", issue.tenantId().value())
                .param("payment", issue.paymentId())
                .param("invoiceSource", invoiceSource(issue.invoiceRef()))
                .param("invoiceRef", invoiceExternalRef(issue.invoiceRef()))
                .param("reason", issue.reason().name())
                .param("evidence", issue.evidenceJson())
                .param("status", issue.status().name())
                .param("key", issue.operationKey())
                .param("created", toDb(issue.createdAt()))
                .param("resolved", toDb(issue.resolvedAt()))
                .update() == 1;
    }

    /**
     * Opens the review item for a recorded ingestion conflict, unless one already exists: either
     * for this conflict (same operation key), or an open item for the same payment and reason (the
     * V2 one-open-per-payment-and-reason index). Every conflict row stays individually visible in
     * {@code payment_ingest_conflicts}. The evidence JSON is built by the database from the stored
     * conflict row, so it always matches the durable evidence.
     *
     * @return true if this call opened a new review item
     */
    boolean openForIngestConflict(TenantId tenant, UUID issueId, UUID conflictId, ExceptionReason reason,
                                  String operationKey, Instant createdAt) {
        return jdbc.sql("""
                INSERT INTO reconciliation_exceptions (id, tenant_id, payment_id, reason_code, evidence_json, status,
                                                       operation_key, created_at)
                SELECT :id, c.tenant_id, c.payment_id, :reason,
                       jsonb_build_object(
                           'conflict_id', c.id,
                           'kind', c.kind,
                           'source', c.source,
                           'event_id', c.event_id,
                           'payment_ref', c.payment_ref,
                           'attempted_amount_minor', c.amount_minor,
                           'attempted_currency', c.currency,
                           'attempted_occurred_at', c.occurred_at,
                           'hash_version', c.hash_version,
                           'attempted_event_hash', encode(c.event_hash, 'hex'),
                           'attempted_business_hash', encode(c.business_hash, 'hex'),
                           'expected_hash', encode(c.expected_hash, 'hex'),
                           'existing_ingest_id', c.existing_ingest_id,
                           'conflicting_ingest_id', c.conflicting_ingest_id),
                       'OPEN', :key, :created
                  FROM payment_ingest_conflicts c
                 WHERE c.tenant_id = :tenant AND c.id = :conflict
                ON CONFLICT DO NOTHING""")
                .param("id", issueId)
                .param("reason", reason.name())
                .param("key", operationKey)
                .param("created", toDb(createdAt))
                .param("tenant", tenant.value())
                .param("conflict", conflictId)
                .update() == 1;
    }

    public Optional<ReconciliationIssue> findById(TenantId tenant, UUID id) {
        return jdbc.sql("SELECT " + COLUMNS + " FROM reconciliation_exceptions WHERE tenant_id = :tenant AND id = :id")
                .param("tenant", tenant.value())
                .param("id", id)
                .query(ReconciliationIssueRepository::map)
                .optional();
    }

    public Optional<ReconciliationIssue> findByOperationKey(TenantId tenant, String operationKey) {
        return jdbc.sql("SELECT " + COLUMNS
                        + " FROM reconciliation_exceptions WHERE tenant_id = :tenant AND operation_key = :key")
                .param("tenant", tenant.value())
                .param("key", operationKey)
                .query(ReconciliationIssueRepository::map)
                .optional();
    }

    public List<ReconciliationIssue> findOpenByPayment(TenantId tenant, UUID paymentId) {
        return jdbc.sql("SELECT " + COLUMNS + """
                         FROM reconciliation_exceptions
                        WHERE tenant_id = :tenant AND payment_id = :payment AND status = 'OPEN'
                        ORDER BY created_at, id""")
                .param("tenant", tenant.value())
                .param("payment", paymentId)
                .query(ReconciliationIssueRepository::map)
                .list();
    }

    /** Position in the review queue's fixed order (created_at, id). */
    public record PageKey(Instant createdAt, UUID id) {
        public PageKey {
            Objects.requireNonNull(createdAt, "createdAt");
            Objects.requireNonNull(id, "id");
        }
    }

    /**
     * One page of a tenant's review items in the fixed order (created_at, id), strictly after
     * {@code after} when given, optionally of one reason and one status, at most {@code limit}.
     * Keyset pagination, so it is deterministic and never repeats a row. With a reason it is
     * served by {@code reconciliation_exceptions_listing_idx (tenant_id, reason_code, created_at, id)}.
     */
    public List<ReconciliationIssue> page(TenantId tenant, ExceptionReason reason, IssueStatus status, PageKey after,
                                          int limit) {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        // Only fixed fragments are concatenated; every value is a bind parameter.
        String sql = "SELECT " + COLUMNS + " FROM reconciliation_exceptions WHERE tenant_id = :tenant"
                + (reason == null ? "" : " AND reason_code = :reason")
                + (status == null ? "" : " AND status = :status")
                + (after == null ? "" : " AND (created_at, id) > (:afterAt, :afterId)")
                + " ORDER BY created_at, id LIMIT :limit";
        JdbcClient.StatementSpec spec = jdbc.sql(sql).param("tenant", tenant.value()).param("limit", limit);
        if (reason != null) {
            spec = spec.param("reason", reason.name());
        }
        if (status != null) {
            spec = spec.param("status", status.name());
        }
        if (after != null) {
            spec = spec.param("afterAt", toDb(after.createdAt())).param("afterId", after.id());
        }
        return spec.query(ReconciliationIssueRepository::map).list();
    }

    static ReconciliationIssue map(ResultSet rs, int row) throws SQLException {
        return new ReconciliationIssue(
                uuid(rs, "id"),
                TenantId.of(rs.getString("tenant_id")),
                uuid(rs, "payment_id"),
                invoiceRef(rs),
                ExceptionReason.valueOf(rs.getString("reason_code")),
                rs.getString("evidence_json"),
                IssueStatus.valueOf(rs.getString("status")),
                rs.getString("operation_key"),
                instant(rs, "created_at"),
                instant(rs, "resolved_at"));
    }
}
