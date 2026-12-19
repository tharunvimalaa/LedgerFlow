package dev.ledgerflow.domain.common;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Validation for external identifiers. Patterns are kept identical to the CHECK constraints in
 * the Flyway migrations, so Java and the database reject exactly the same inputs.
 */
public final class Identifiers {

    /** Producer/source system, e.g. {@code ledgersim}. */
    public static final Pattern SOURCE = Pattern.compile("^[a-z0-9][a-z0-9._-]{0,62}$");
    /** External references: invoice refs, payment refs, transport event ids. */
    public static final Pattern REFERENCE = Pattern.compile("^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$");
    /** Idempotency key of one financial operation (journal, allocation, exception). */
    public static final Pattern OPERATION_KEY = Pattern.compile("^[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}$");

    private Identifiers() {
    }

    public static String requireSource(String value) {
        return require("source", value, SOURCE);
    }

    public static String requireReference(String field, String value) {
        return require(field, value, REFERENCE);
    }

    /** Null is allowed (for example a payment without an invoice reference); otherwise validated. */
    public static String optionalReference(String field, String value) {
        return value == null ? null : require(field, value, REFERENCE);
    }

    public static String requireOperationKey(String value) {
        return require("operationKey", value, OPERATION_KEY);
    }

    private static String require(String field, String value, Pattern pattern) {
        Objects.requireNonNull(value, field);
        if (!pattern.matcher(value).matches()) {
            throw new IllegalArgumentException(field + " has invalid format: " + abbreviate(value));
        }
        return value;
    }

    private static String abbreviate(String value) {
        return value.length() <= 40 ? '"' + value + '"' : '"' + value.substring(0, 40) + "...\"";
    }
}
