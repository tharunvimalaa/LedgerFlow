package dev.ledgerflow.domain.invoice;

import dev.ledgerflow.domain.money.Money;

/** Payment status of an invoice; always derived from allocated vs. invoice amount, never set freely. */
public enum InvoiceStatus {
    OPEN,
    PARTIALLY_PAID,
    PAID;

    public static InvoiceStatus derive(Money allocated, Money amount) {
        if (allocated.isZero()) {
            return OPEN;
        }
        return allocated.compareTo(amount) < 0 ? PARTIALLY_PAID : PAID;
    }
}
