package dev.ledgerflow.persistence;

import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;

/** Exact conversions between domain values and JDBC types. No floating point, no implicit rounding. */
final class JdbcMapping {

    private JdbcMapping() {
    }

    static OffsetDateTime toDb(Instant instant) {
        return instant == null ? null : instant.atOffset(ZoneOffset.UTC);
    }

    static Instant instant(ResultSet rs, String column) throws SQLException {
        OffsetDateTime value = rs.getObject(column, OffsetDateTime.class);
        return value == null ? null : value.toInstant();
    }

    static Money money(ResultSet rs, String amountColumn, String currencyColumn) throws SQLException {
        long amount = rs.getLong(amountColumn);
        if (rs.wasNull()) {
            throw new SQLException(amountColumn + " is null");
        }
        return Money.ofMinor(amount, CurrencyCode.valueOf(rs.getString(currencyColumn)));
    }

    static Money money(ResultSet rs, String amountColumn, CurrencyCode currency) throws SQLException {
        long amount = rs.getLong(amountColumn);
        if (rs.wasNull()) {
            throw new SQLException(amountColumn + " is null");
        }
        return Money.ofMinor(amount, currency);
    }

    static UUID uuid(ResultSet rs, String column) throws SQLException {
        return rs.getObject(column, UUID.class);
    }

    static InvoiceReference invoiceRef(ResultSet rs) throws SQLException {
        return InvoiceReference.ofNullable(rs.getString("invoice_source"), rs.getString("invoice_ref"));
    }

    static String invoiceSource(InvoiceReference ref) {
        return ref == null ? null : ref.source();
    }

    static String invoiceExternalRef(InvoiceReference ref) {
        return ref == null ? null : ref.externalRef();
    }

    static PayloadHash hash(ResultSet rs, String column) throws SQLException {
        return PayloadHash.of(rs.getBytes(column));
    }
}
