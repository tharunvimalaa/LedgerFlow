package dev.ledgerflow.api.web;

import jakarta.servlet.http.HttpServletRequest;
import java.time.Instant;
import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;

/**
 * Query parameters are strict: an unknown or repeated parameter is an error, so a typo such as
 * {@code ?stauts=PAID} can never silently return an unfiltered list.
 */
public final class QueryParams {

    private QueryParams() {
    }

    public static void allowOnly(HttpServletRequest request, Set<String> allowed) {
        for (Map.Entry<String, String[]> e : request.getParameterMap().entrySet()) {
            if (!allowed.contains(e.getKey())) {
                throw ApiException.invalidParameter(e.getKey(), "is not supported here; allowed: " + new TreeSet<>(allowed));
            }
            if (e.getValue().length > 1) {
                throw ApiException.invalidParameter(e.getKey(), "must be given at most once");
            }
        }
    }

    /** An enum value by exact (upper-case) name; null when absent. */
    public static <E extends Enum<E>> E enumValue(String parameter, String raw, Class<E> type) {
        if (raw == null) {
            return null;
        }
        for (E e : type.getEnumConstants()) {
            if (e.name().equals(raw)) {
                return e;
            }
        }
        throw ApiException.invalidParameter(parameter.toLowerCase(Locale.ROOT),
                "must be one of " + Arrays.toString(type.getEnumConstants()));
    }

    /** A text value that must match {@code regex} entirely (an identifier, source or reference); null when absent. */
    public static String text(String parameter, String raw, String regex) {
        if (raw == null) {
            return null;
        }
        if (!Pattern.matches(regex, raw)) {
            throw ApiException.invalidParameter(parameter, "is not a valid value for this field");
        }
        return raw;
    }

    /**
     * An RFC 3339 timestamp with an explicit offset; null when absent. In a URL, write the offset as {@code Z}, or
     * encode {@code +} as {@code %2B}: a bare {@code +} is decoded as a space and then refused.
     */
    public static Instant timestamp(String parameter, String raw) {
        if (raw == null) {
            return null;
        }
        try {
            return JsonValues.parseTimestamp(raw);
        } catch (IllegalArgumentException e) {
            throw ApiException.invalidParameter(parameter, e.getMessage());
        }
    }
}
