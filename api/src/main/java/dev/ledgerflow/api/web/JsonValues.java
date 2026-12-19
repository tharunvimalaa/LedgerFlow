package dev.ledgerflow.api.web;

import java.math.BigInteger;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;

/**
 * How values appear in API JSON (ADR-0009).
 *
 * <ul>
 *   <li><b>Money</b> in responses is always a JSON string of a signed decimal integer in minor
 *       units ({@code "125000"} is 1,250.00 USD), never a JSON number, so no JavaScript client loses
 *       precision above 2^53 - 1 and totals above the 64-bit range stay exact.</li>
 *   <li><b>Timestamps</b> are RFC 3339 strings. Responses are in UTC ({@code Z}). Requests must
 *       carry an explicit offset and at most microsecond precision; finer input is rejected, never
 *       truncated, because PostgreSQL stores microseconds.</li>
 * </ul>
 */
public final class JsonValues {

    private JsonValues() {
    }

    public static String money(long minorUnits) {
        return Long.toString(minorUnits);
    }

    public static String money(Long minorUnits) {
        return minorUnits == null ? null : Long.toString(minorUnits);
    }

    public static String money(BigInteger minorUnits) {
        return minorUnits.toString();
    }

    public static String timestamp(Instant instant) {
        return instant == null ? null : instant.toString();
    }

    /** Parses an RFC 3339 timestamp with an explicit offset. */
    public static Instant parseTimestamp(String text) {
        try {
            return OffsetDateTime.parse(text, DateTimeFormatter.ISO_OFFSET_DATE_TIME).toInstant();
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("must be an RFC 3339 timestamp with an offset, e.g. 2026-01-01T10:00:00Z");
        }
    }
}
