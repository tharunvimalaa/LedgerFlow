package dev.ledgerflow.domain.common;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/**
 * Builder for the canonical text forms that LedgerFlow hashes (ADR-0006, ADR-0007).
 *
 * <pre>
 *   &lt;domain&gt;\n
 *   v=&lt;version&gt;\n
 *   &lt;name&gt;=&lt;field&gt;\n        one line per field, in a fixed order chosen by the caller
 * </pre>
 * A field is {@code ~} when null, otherwise {@code <UTF-8 byte length>:<value>}. Timestamps are UTC
 * with exactly six fractional digits, years 1970 to 9999. Changing anything here changes every
 * hash, so the golden vectors of each canonical form pin this class.
 */
public final class CanonicalText {

    /** Canonical timestamps have a four-digit year; PostgreSQL's {@code to_char} agrees on this range. */
    public static final Instant EARLIEST = Instant.parse("1970-01-01T00:00:00Z");
    public static final Instant LATEST = Instant.parse("9999-12-31T23:59:59.999999Z");

    private static final DateTimeFormatter TIMESTAMP =
            DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSSSSS'Z'").withZone(ZoneOffset.UTC);

    private final StringBuilder out = new StringBuilder(256);

    private CanonicalText(String domain, int version) {
        out.append(domain).append('\n').append("v=").append(version).append('\n');
    }

    public static CanonicalText begin(String domain, int version) {
        return new CanonicalText(domain, version);
    }

    public CanonicalText field(String name, String value) {
        out.append(name).append('=');
        if (value == null) {
            out.append('~');
        } else {
            out.append(value.getBytes(StandardCharsets.UTF_8).length).append(':').append(value);
        }
        out.append('\n');
        return this;
    }

    public String build() {
        return out.toString();
    }

    /** Validates that {@code value} has microsecond precision and lies in the canonical range. */
    public static Instant requireCanonicalInstant(String field, Instant value) {
        Timestamps.requireMicros(field, value);
        if (value.isBefore(EARLIEST) || value.isAfter(LATEST)) {
            throw new IllegalArgumentException(field + " must be between " + EARLIEST + " and " + LATEST);
        }
        return value;
    }

    /** UTC, exactly six fractional digits; null stays null. Sub-microsecond values are rejected, never truncated. */
    public static String timestamp(Instant instant) {
        return instant == null ? null : TIMESTAMP.format(requireCanonicalInstant("timestamp", instant));
    }
}
