package dev.ledgerflow.api.web;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Keyset pagination helpers (ADR-0009).
 *
 * <p>A cursor is opaque to clients: base64url text of {@code v1}, a scope and the sort key of the
 * last row returned. The scope names the endpoint, the tenant and the filters, so a cursor is
 * refused ({@link ErrorCode#INVALID_CURSOR}) when reused with another tenant or other filters.
 * Cursors are not secret and not signed: a forged cursor can only start a page elsewhere inside
 * the caller's own tenant and filters, because every query is tenant-scoped anyway.
 */
public final class Paging {

    private static final String VERSION = "v1";
    private static final Pattern LIMIT = Pattern.compile("[1-9][0-9]{0,3}");
    private static final Base64.Encoder ENCODER = Base64.getUrlEncoder().withoutPadding();
    private static final Base64.Decoder DECODER = Base64.getUrlDecoder();
    private static final int MAX_CURSOR_LENGTH = 512;

    private Paging() {
    }

    /** Page size bounds of one endpoint. */
    public record Limits(int defaultLimit, int maxLimit) {
        public Limits {
            if (defaultLimit < 1 || defaultLimit > maxLimit) {
                throw new IllegalArgumentException("default limit must lie between 1 and the maximum");
            }
        }

        /** The requested limit, or the default when absent. Out of range is an error, never clamped. */
        public int parse(String raw) {
            if (raw == null) {
                return defaultLimit;
            }
            if (!LIMIT.matcher(raw).matches() || Integer.parseInt(raw) > maxLimit) {
                throw ApiException.invalidParameter("limit", "must be an integer from 1 to " + maxLimit);
            }
            return Integer.parseInt(raw);
        }
    }

    /**
     * A bounded cursor scope: the endpoint name and a SHA-256 digest of every part, each length-prefixed so no two
     * different part lists can concatenate to the same text. The parts are the tenant, every filter and the order, so
     * a cursor still works only for the request that issued it, however long the filter values are (a cursor would
     * otherwise grow with them and pass the {@value #MAX_CURSOR_LENGTH}-character limit). The cursor is not a secret
     * and is not signed: the digest binds, it does not authenticate (every query is tenant-scoped regardless).
     */
    public static String scope(String endpoint, String... parts) {
        try {
            java.security.MessageDigest digest = java.security.MessageDigest.getInstance("SHA-256");
            for (String part : parts) {
                byte[] bytes = (part == null ? "" : part).getBytes(StandardCharsets.UTF_8);
                digest.update((bytes.length + ":").getBytes(StandardCharsets.US_ASCII));
                digest.update(bytes);
            }
            return endpoint + "/" + java.util.HexFormat.of().formatHex(digest.digest());
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public static String encode(String scope, String... key) {
        String text = VERSION + "\n" + scope + "\n" + String.join("\n", key);
        return ENCODER.encodeToString(text.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Decodes a cursor issued for {@code scope} with {@code parts} key parts; null when absent.
     *
     * @throws ApiException INVALID_CURSOR for anything else
     */
    public static List<String> decode(String scope, String cursor, int parts) {
        Objects.requireNonNull(scope, "scope");
        if (cursor == null) {
            return null;
        }
        String text;
        try {
            if (cursor.isEmpty() || cursor.length() > MAX_CURSOR_LENGTH) {
                throw invalidCursor();
            }
            text = new String(DECODER.decode(cursor), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            throw invalidCursor();
        }
        String[] lines = text.split("\n", -1);
        if (lines.length != 2 + parts || !VERSION.equals(lines[0]) || !scope.equals(lines[1])) {
            throw invalidCursor();
        }
        return Arrays.asList(lines).subList(2, lines.length);
    }

    public static ApiException invalidCursor() {
        return new ApiException(ErrorCode.INVALID_CURSOR,
                "the cursor is malformed, or was issued for another tenant, endpoint or filter;"
                        + " restart from the first page without a cursor");
    }
}
