package dev.ledgerflow.domain.ledger;

import dev.ledgerflow.domain.common.Identifiers;
import dev.ledgerflow.domain.reconciliation.ExceptionReason;
import java.util.UUID;

/**
 * Deterministic idempotency keys, one per business operation. The same operation always yields
 * the same key, so a retry can never post twice: the database enforces uniqueness per tenant.
 * Every key fits {@link Identifiers#OPERATION_KEY} (at most 256 characters) for all valid inputs.
 */
public final class OperationKeys {

    private OperationKeys() {
    }

    /** One revenue recognition per invoice identity. Max length 15 + 63 + 1 + 128 = 207. */
    public static String invoiceIssued(String invoiceSource, String externalRef) {
        return Identifiers.requireOperationKey("invoice-issued/" + Identifiers.requireSource(invoiceSource) + "/"
                + Identifiers.requireReference("externalRef", externalRef));
    }

    /** One cash receipt per business payment identity. Max length 17 + 63 + 1 + 128 = 209. */
    public static String paymentReceived(String paymentSource, String paymentRef) {
        return Identifiers.requireOperationKey("payment-received/" + Identifiers.requireSource(paymentSource) + "/"
                + Identifiers.requireReference("paymentRef", paymentRef));
    }

    /**
     * One application per (payment, invoice) pair: in the MVP a payment names a single invoice.
     * Used for both the allocation row and its journal (different tables, each unique per tenant).
     */
    public static String allocation(UUID paymentId, UUID invoiceId) {
        return "allocation/" + paymentId + "/" + invoiceId;
    }

    /** One review item per recorded ingestion conflict (identity reuse with different content). */
    public static String ingestConflict(UUID conflictId) {
        return "ingest-conflict/" + conflictId;
    }

    /** One review item per payment and reason: a payment is evaluated into review at most once. */
    public static String review(UUID paymentId, ExceptionReason reason) {
        return "review/" + paymentId + "/" + reason.name();
    }

    /** A journal is compensated at most once. */
    public static String compensation(UUID originalJournalId) {
        return "compensation/" + originalJournalId;
    }
}
