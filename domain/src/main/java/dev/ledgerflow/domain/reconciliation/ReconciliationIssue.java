package dev.ledgerflow.domain.reconciliation;

import dev.ledgerflow.domain.common.Identifiers;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.common.Timestamps;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * An item in the review queue (table {@code reconciliation_exceptions}). Named "issue" to avoid
 * confusion with Java exceptions. It is operational state, never part of the ledger.
 *
 * @param evidenceJson JSON object with the facts behind the decision (amounts, refs, candidate ids)
 * @param operationKey idempotency key: retrying the same decision never creates a second issue
 */
public record ReconciliationIssue(
        UUID id,
        TenantId tenantId,
        UUID paymentId,
        InvoiceReference invoiceRef,
        ExceptionReason reason,
        String evidenceJson,
        IssueStatus status,
        String operationKey,
        Instant createdAt,
        Instant resolvedAt) {

    public ReconciliationIssue {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(tenantId, "tenantId");
        Objects.requireNonNull(reason, "reason");
        Objects.requireNonNull(evidenceJson, "evidenceJson");
        Objects.requireNonNull(status, "status");
        Identifiers.requireOperationKey(operationKey);
        Timestamps.requireMicros("createdAt", createdAt);
        Timestamps.optionalMicros("resolvedAt", resolvedAt);
        String trimmed = evidenceJson.strip();
        if (!trimmed.startsWith("{") || !trimmed.endsWith("}")) {
            throw new IllegalArgumentException("evidenceJson must be a JSON object");
        }
        if ((status == IssueStatus.RESOLVED) != (resolvedAt != null)) {
            throw new IllegalArgumentException("resolvedAt must be set exactly when status is RESOLVED");
        }
    }

    public static ReconciliationIssue open(UUID id, TenantId tenantId, UUID paymentId, InvoiceReference invoiceRef,
                                           ExceptionReason reason, String evidenceJson, String operationKey,
                                           Instant createdAt) {
        return new ReconciliationIssue(id, tenantId, paymentId, invoiceRef, reason, evidenceJson, IssueStatus.OPEN,
                operationKey, createdAt, null);
    }
}
