package dev.ledgerflow.domain.common;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;

/**
 * PostgreSQL {@code timestamptz} stores microseconds. Domain timestamps must already be at
 * microsecond precision, so a round trip through the database never silently changes a value.
 * Input boundaries (API, importers) truncate explicitly before building domain objects.
 */
public final class Timestamps {

    private Timestamps() {
    }

    public static Instant requireMicros(String field, Instant value) {
        Objects.requireNonNull(value, field);
        if (!value.truncatedTo(ChronoUnit.MICROS).equals(value)) {
            throw new IllegalArgumentException(field + " must have at most microsecond precision");
        }
        return value;
    }

    public static Instant optionalMicros(String field, Instant value) {
        return value == null ? null : requireMicros(field, value);
    }
}
