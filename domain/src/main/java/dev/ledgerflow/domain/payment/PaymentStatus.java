package dev.ledgerflow.domain.payment;

import dev.ledgerflow.domain.money.Money;

/** How much of a payment has been applied to invoices; derived from unapplied vs. amount. */
public enum PaymentStatus {
    UNAPPLIED,
    PARTIALLY_APPLIED,
    APPLIED;

    public static PaymentStatus derive(Money unapplied, Money amount) {
        if (unapplied.isZero()) {
            return APPLIED;
        }
        return unapplied.compareTo(amount) < 0 ? PARTIALLY_APPLIED : UNAPPLIED;
    }
}
