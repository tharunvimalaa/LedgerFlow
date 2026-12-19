package dev.ledgerflow.domain.money;

import java.util.Objects;

/**
 * An exact monetary amount in signed 64-bit minor units (cents for USD).
 *
 * <p>Invariants (ADR-0002):
 * <ul>
 *   <li>No binary floating point anywhere: amounts are {@code long} minor units.</li>
 *   <li>Arithmetic never wraps or truncates silently: overflow throws {@link ArithmeticException}.</li>
 *   <li>Operations across different currencies are rejected.</li>
 * </ul>
 *
 * <p>Negative values are allowed so that differences and balances can be expressed;
 * boundary inputs (invoice and payment amounts) must use {@link #positive(long, CurrencyCode)}.
 */
public record Money(long amountMinor, CurrencyCode currency) implements Comparable<Money> {

    public Money {
        Objects.requireNonNull(currency, "currency");
    }

    public static Money ofMinor(long amountMinor, CurrencyCode currency) {
        return new Money(amountMinor, currency);
    }

    public static Money zero(CurrencyCode currency) {
        return new Money(0L, currency);
    }

    /** Validates an external input amount: must be strictly positive. */
    public static Money positive(long amountMinor, CurrencyCode currency) {
        if (amountMinor <= 0) {
            throw new IllegalArgumentException("amount must be positive, got " + amountMinor);
        }
        return new Money(amountMinor, currency);
    }

    public Money plus(Money other) {
        requireSameCurrency(currency, other.currency);
        return new Money(Math.addExact(amountMinor, other.amountMinor), currency);
    }

    public Money minus(Money other) {
        requireSameCurrency(currency, other.currency);
        return new Money(Math.subtractExact(amountMinor, other.amountMinor), currency);
    }

    public Money negate() {
        return new Money(Math.negateExact(amountMinor), currency);
    }

    public static Money min(Money a, Money b) {
        return a.compareTo(b) <= 0 ? a : b;
    }

    public boolean isZero() {
        return amountMinor == 0;
    }

    public boolean isPositive() {
        return amountMinor > 0;
    }

    public boolean isNegative() {
        return amountMinor < 0;
    }

    @Override
    public int compareTo(Money other) {
        requireSameCurrency(currency, other.currency);
        return Long.compare(amountMinor, other.amountMinor);
    }

    static void requireSameCurrency(CurrencyCode left, CurrencyCode right) {
        Objects.requireNonNull(left, "currency");
        Objects.requireNonNull(right, "currency");
        if (left != right) {
            throw new IllegalArgumentException("currency mismatch: " + left + " vs " + right);
        }
    }

    @Override
    public String toString() {
        return amountMinor + " " + currency + " (minor units)";
    }
}
