package dev.ledgerflow.api.web;

import jakarta.servlet.http.HttpServletRequest;
import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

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
}
