package dev.ledgerflow.worker.outbox;

import java.util.regex.Pattern;

/**
 * What the relay and the reconciliation worker may write to its logs and to {@code outbox.last_error}: a short, single-line description of a
 * failure, never credentials and never a payload.
 *
 * <p>Why the first line only: PostgreSQL error reports carry a {@code Detail:} line, and for a constraint
 * violation on {@code outbox} that line is the whole failing row, payload included. PgJDBC appends it to the
 * exception message. Credentials are redacted in case a connection string or a driver message carries one.
 */
public final class LogSafety {

    /** Short enough that no v1 payload (at least ~400 bytes) fits, long enough for any driver or client reason. */
    static final int MAX_LENGTH = 240;

    private static final Pattern SECRET = Pattern.compile(
            "(?i)\\b(password|passwd|pwd|secret|token|sasl\\.jaas\\.config)(\\s*[=:]\\s*)(\"[^\"]*\"|'[^']*'|[^\\s&;,)]+)");
    private static final Pattern URL_USER_INFO = Pattern.compile("(?i)(//)[^/@\\s]+@");

    private LogSafety() {
    }

    /**
     * {@code ExceptionClass (RootCauseClass): first line of the root cause's message}, redacted and bounded. The
     * root cause is used because wrappers (Spring's {@code DataAccessException}) put the SQL text first and the
     * driver's reason last.
     */
    public static String describe(Throwable t) {
        if (t == null) {
            return "unknown failure";
        }
        Throwable root = t;
        for (int depth = 0; root.getCause() != null && root.getCause() != root && depth < 16; depth++) {
            root = root.getCause();
        }
        String message = root.getMessage();
        String classes = t.getClass().getSimpleName() + (root == t ? "" : " (" + root.getClass().getSimpleName() + ")");
        return safe(classes + (message == null || message.isBlank() ? "" : ": " + message));
    }

    /** First line, credentials redacted, at most {@link #MAX_LENGTH} characters. */
    public static String safe(String text) {
        if (text == null) {
            return "";
        }
        int end = text.length();
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '\n' || c == '\r') {
                end = i;
                break;
            }
        }
        String line = text.substring(0, end).strip();
        line = URL_USER_INFO.matcher(line).replaceAll("$1***@");
        line = SECRET.matcher(line).replaceAll("$1$2***");
        return line.length() <= MAX_LENGTH ? line : line.substring(0, MAX_LENGTH - 3) + "...";
    }
}
