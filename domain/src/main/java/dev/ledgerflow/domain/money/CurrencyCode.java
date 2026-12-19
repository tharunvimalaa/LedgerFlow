package dev.ledgerflow.domain.money;

/**
 * Supported ISO 4217 currencies. The MVP is USD only (see blueprint section 1).
 * Adding a currency requires an ADR: minor-unit exponent, rounding and matching rules.
 */
public enum CurrencyCode {
    /** US dollar; minor unit is the cent (exponent 2). */
    USD
}
