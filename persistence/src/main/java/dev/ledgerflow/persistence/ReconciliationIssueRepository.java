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
