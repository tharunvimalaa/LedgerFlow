package dev.ledgerflow.api.web;

import java.util.regex.Pattern;
import tools.jackson.core.JsonParser;
import tools.jackson.core.JsonToken;
import tools.jackson.databind.DeserializationContext;
import tools.jackson.databind.ValueDeserializer;
import tools.jackson.databind.annotation.JsonDeserialize;

/**
 * An amount in integer minor units as it arrives in a JSON request (ADR-0009).
 *
 * <p>Accepted: a JSON integer ({@code 125000}) or a JSON string of decimal digits
 * ({@code "125000"}), with an optional leading minus so that a negative amount is reported as
 * "must be positive" rather than as malformed. Either form must fit a signed 64-bit integer.
 * Rejected, never rounded or truncated: fractions ({@code 1.5}, {@code 100.0}), exponents
 * ({@code 1e3}), leading zeros or plus signs, whitespace, booleans, objects and values outside the
 * 64-bit range. The string form exists because JavaScript numbers are exact only up to 2^53 - 1.
 */
@JsonDeserialize(using = MinorUnits.Deserializer.class)
public record MinorUnits(long value) {

    private static final Pattern DECIMAL = Pattern.compile("-?(0|[1-9][0-9]*)");

    static final String EXPECTED = "must be an integer number of minor units, as a JSON integer or a string of"
            + " decimal digits, within the signed 64-bit range";

    public static final class Deserializer extends ValueDeserializer<MinorUnits> {

        @Override
        public MinorUnits deserialize(JsonParser p, DeserializationContext ctxt) {
            JsonToken token = p.currentToken();
            if (token == JsonToken.VALUE_NUMBER_INT) {
                if (p.getNumberType() != JsonParser.NumberType.INT && p.getNumberType() != JsonParser.NumberType.LONG) {
                    return ctxt.reportInputMismatch(MinorUnits.class, EXPECTED);
                }
                return new MinorUnits(p.getLongValue());
            }
            if (token == JsonToken.VALUE_STRING) {
                String text = p.getString();
                if (!DECIMAL.matcher(text).matches()) {
                    return ctxt.reportInputMismatch(MinorUnits.class, EXPECTED);
                }
                try {
                    return new MinorUnits(Long.parseLong(text));
                } catch (NumberFormatException e) {
                    return ctxt.reportInputMismatch(MinorUnits.class, EXPECTED);
                }
            }
            return ctxt.reportInputMismatch(MinorUnits.class, EXPECTED);
        }
    }
}
