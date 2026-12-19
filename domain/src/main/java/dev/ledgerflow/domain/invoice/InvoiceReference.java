package dev.ledgerflow.domain.invoice;

import dev.ledgerflow.domain.common.Identifiers;
import java.util.Objects;

/**
 * A payment's pointer to an invoice. Invoices are identified by (tenant, source, externalRef), so
 * only a <em>qualified</em> reference (source present) can identify one. An unqualified reference
 * (source absent) is kept as received for review, but never matched automatically, so the same
 * reference string in two source systems can never be confused.
 *
 * @param source      invoice source system; {@code null} means the producer did not say
 * @param externalRef the invoice's external reference within that source
 */
public record InvoiceReference(String source, String externalRef) {

    public InvoiceReference {
        if (source != null) {
            Identifiers.requireSource(source);
        }
        Identifiers.requireReference("invoiceRef", externalRef);
    }

    public static InvoiceReference qualified(String source, String externalRef) {
        return new InvoiceReference(Objects.requireNonNull(source, "invoiceSource"), externalRef);
    }

    public static InvoiceReference unqualified(String externalRef) {
        return new InvoiceReference(null, externalRef);
    }

    /** Builds a reference from nullable storage/input columns; both null means "no reference". */
    public static InvoiceReference ofNullable(String source, String externalRef) {
        if (externalRef == null) {
            if (source != null) {
                throw new IllegalArgumentException("invoiceSource given without invoiceRef");
            }
            return null;
        }
        return new InvoiceReference(source, externalRef);
    }

    public boolean isQualified() {
        return source != null;
    }

    @Override
    public String toString() {
        return (source == null ? "?" : source) + "/" + externalRef;
    }
}
