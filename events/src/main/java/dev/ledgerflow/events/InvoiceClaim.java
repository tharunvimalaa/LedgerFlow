package dev.ledgerflow.events;

import dev.ledgerflow.domain.common.Identifiers;

/**
 * The invoice a payment claims to settle, exactly as stored in {@code payment_ingest} (invoice_source, invoice_ref).
 * The source is optional: a reference without a source is "unqualified" and is preserved as is. No source is ever
 * guessed (for example from the payment's own source), because that could link the payment to another tenant
 * system's invoice.
 */
public record InvoiceClaim(String source, String ref) {

    public InvoiceClaim {
        Identifiers.requireReference("ref", ref);
        if (source != null) {
            Identifiers.requireSource(source);
        }
    }

    public static InvoiceClaim qualified(SourceRef invoice) {
        return new InvoiceClaim(invoice.source(), invoice.ref());
    }

    public static InvoiceClaim unqualified(String ref) {
        return new InvoiceClaim(null, ref);
    }

    public boolean isQualified() {
        return source != null;
    }
}
