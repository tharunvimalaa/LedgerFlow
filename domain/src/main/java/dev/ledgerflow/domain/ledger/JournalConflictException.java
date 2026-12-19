package dev.ledgerflow.domain.ledger;

import dev.ledgerflow.domain.common.TenantId;

/**
 * An operation key was reused with different journal content. Never resolved silently: the
 * original posting stands, and the caller must treat the request as a conflict.
 */
public class JournalConflictException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final transient TenantId tenantId;
    private final String operationKey;

    public JournalConflictException(TenantId tenantId, String operationKey, String detail) {
        super("operation key " + operationKey + " in tenant " + tenantId + " already posted with different content: " + detail);
        this.tenantId = tenantId;
        this.operationKey = operationKey;
    }

    public TenantId tenantId() {
        return tenantId;
    }

    public String operationKey() {
        return operationKey;
    }
}
