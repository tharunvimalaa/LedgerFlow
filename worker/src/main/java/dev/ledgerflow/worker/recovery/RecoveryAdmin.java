package dev.ledgerflow.worker.recovery;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import dev.ledgerflow.persistence.ConsumerFailureRepository;
import dev.ledgerflow.persistence.RecoveryRepository;
import dev.ledgerflow.persistence.RecoveryRepository.RedriveResult;
import dev.ledgerflow.persistence.RecoveryRepository.State;
import dev.ledgerflow.persistence.RecoveryRepository.Status;
import dev.ledgerflow.worker.outbox.DatabaseSettings;
import dev.ledgerflow.worker.outbox.LogSafety;
import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * The local operator command for parked-notification recovery (Stage 2E.1, ADR-0020). Not an API: a command line
 * run by an operator on the database host, against a loopback database only.
 *
 * <pre>
 * list    [--group G] [--status SCHEDULED|LEASED|RECOVERED|MANUAL_REVIEW] [--limit N]
 * show    &lt;failed-record-id&gt;
 * redrive &lt;failed-record-id&gt; --round N --operator NAME --reason TEXT
 * </pre>
 *
 * {@code redrive} only moves a recovery that is in MANUAL_REVIEW <i>in round N</i> (the round {@code show} or
 * {@code list} reported) back to SCHEDULED, in round N + 1 with its counters at 0; every earlier attempt and event
 * stays in the history (V9 and V10 are append-only). A repeated or delayed request for a round that is no longer
 * current is refused as stale and writes nothing, even after the later round has itself ended in MANUAL_REVIEW.
 * Output never contains record bytes, passwords or driver messages.
 *
 * <p>The loopback check guards against accidental misconfiguration (a variable pointing at the wrong database); it
 * is not an authorization boundary: the command uses the runtime role's credentials, and the database enforces what
 * a redrive may change.
 *
 * <p>Exit status: {@value #OK} done; {@value #FAILED} the database operation failed; {@value #USAGE} bad
 * arguments; {@value #REFUSED} refused (not a loopback database, unknown id, already recovered, stale or not in
 * manual review).
 */
public final class RecoveryAdmin {

    static final int OK = 0;
    static final int FAILED = 1;
    static final int USAGE = 2;
    static final int REFUSED = 3;

    /**
     * The whole accepted shape: one literal loopback host (lower case), an optional decimal port without leading
     * zeros, a plain database name, and an optional query of allowlisted parameters. No user info, no host list, no
     * percent-encoding, no fragment, no other routing options.
     */
    private static final Pattern URL = Pattern.compile(
            "^jdbc:postgresql://(127\\.0\\.0\\.1|localhost|\\[::1\\])(?::([1-9][0-9]{0,4}))?"
                    + "/([A-Za-z0-9_][A-Za-z0-9_-]{0,62})(?:\\?([^#]*))?$");
    /** The only connection parameters accepted in the URL, with their accepted values. */
    private static final Map<String, Set<String>> PARAMETERS = Map.of(
            "sslmode", Set.of("disable", "allow", "prefer", "require", "verify-ca", "verify-full"),
            "gssEncMode", Set.of("disable", "allow", "prefer", "require"));
    private static final String USAGE_TEXT = """
            usage: list [--group G] [--status SCHEDULED|LEASED|RECOVERED|MANUAL_REVIEW] [--limit N]
                   show <failed-record-id>
                   redrive <failed-record-id> --round N --operator NAME --reason TEXT""";

    private RecoveryAdmin() {
    }

    public static void main(String[] args) {
        System.exit(run(args, System.getenv(), System.out, System.err));
    }

    /**
     * Refuses anything but a well-formed URL naming one loopback host: {@code 127.0.0.1}, {@code localhost} or
     * {@code [::1]}, an optional port, a database name, and only the parameters in {@link #PARAMETERS}, each at most
     * once. Everything else is refused: user info, host lists, percent-encoded or alternative spellings of a host
     * ({@code 127.1}, {@code [0:0:0:0:0:0:0:1]}, {@code LOCALHOST}, {@code localhost.}), host or port overrides and
     * other routing options in the query ({@code PGHOST}, {@code host}, {@code service}, {@code targetServerType},
     * {@code socketFactory}, ...), credentials in the query, whitespace, control characters and fragments.
     *
     * <p>This guards against accidental misconfiguration, not against a determined user: it is not an authorization
     * boundary ({@code localhost} still resolves through the host's resolver configuration).
     */
    static String requireLocal(String jdbcUrl) {
        if (jdbcUrl == null || jdbcUrl.isEmpty() || !jdbcUrl.matches("[!-~]+") || jdbcUrl.contains("%")) {
            throw new IllegalArgumentException("the URL must be plain printable ASCII without spaces or "
                    + "percent-encoding");
        }
        Matcher m = URL.matcher(jdbcUrl);
        if (!m.matches()) {
            throw new IllegalArgumentException("only jdbc:postgresql://HOST[:PORT]/DATABASE with HOST one of "
                    + "127.0.0.1, localhost or [::1] is accepted (one host, no user info)");
        }
        if (m.group(2) != null && Integer.parseInt(m.group(2)) > 65_535) {
            throw new IllegalArgumentException("port out of range");
        }
        String query = m.group(4);
        if (query != null) {
            if (query.isEmpty()) {
                throw new IllegalArgumentException("empty query");
            }
            Set<String> seen = new java.util.HashSet<>();
            for (String pair : query.split("&", -1)) {
                int eq = pair.indexOf('=');
                String key = eq < 0 ? pair : pair.substring(0, eq);
                String value = eq < 0 ? null : pair.substring(eq + 1);
                Set<String> allowed = PARAMETERS.get(key);
                if (allowed == null) {
                    throw new IllegalArgumentException("connection parameter not accepted: "
                            + LogSafety.safe(key.length() > 40 ? key.substring(0, 40) : key)
                            + " (accepted: " + new java.util.TreeSet<>(PARAMETERS.keySet()) + ")");
                }
                if (value == null || !allowed.contains(value)) {
                    throw new IllegalArgumentException(key + " must be one of " + new java.util.TreeSet<>(allowed));
                }
                if (!seen.add(key)) {
                    throw new IllegalArgumentException(key + " given more than once");
                }
            }
        }
        return jdbcUrl;
    }

    static int run(String[] args, Map<String, String> env, PrintStream out, PrintStream err) {
        if (args.length == 0) {
            err.println(USAGE_TEXT);
            return USAGE;
        }
        Command command;
        try {
            command = Command.parse(args);
        } catch (IllegalArgumentException e) {
            err.println("error: " + LogSafety.safe(e.getMessage()));
            err.println(USAGE_TEXT);
            return USAGE;
        }
        String url = env.getOrDefault("LEDGERFLOW_DB_URL", "jdbc:postgresql://127.0.0.1:15432/ledgerflow");
        try {
            requireLocal(url);
        } catch (IllegalArgumentException e) {
            err.println("refused: " + LogSafety.safe(e.getMessage()));
            return REFUSED;
        }
        DatabaseSettings db;
        try {
            db = RecoveryWorker.databaseFromEnvironment(env);
        } catch (IllegalArgumentException e) {
            err.println("error: " + LogSafety.safe(e.getMessage()));
            return USAGE;
        }
        try (HikariDataSource ds = dataSource(url, env.getOrDefault("LEDGERFLOW_DB_USER", "ledgerflow_runtime"),
                env.getOrDefault("LEDGERFLOW_DB_PASSWORD", "ledgerflow-runtime-local-only"), db)) {
            JdbcClient jdbc = JdbcClient.create(ds);
            return command.execute(new RecoveryRepository(jdbc), new ConsumerFailureRepository(jdbc), out, err);
        } catch (RuntimeException e) {
            err.println("failed: " + LogSafety.describe(e));
            return FAILED;
        }
    }

    private static HikariDataSource dataSource(String url, String user, String password, DatabaseSettings db) {
        HikariConfig pool = new HikariConfig();
        pool.setJdbcUrl(url);
        pool.setUsername(user);
        pool.setPassword(password);
        pool.setMaximumPoolSize(1);
        pool.setMinimumIdle(0);
        pool.setConnectionTimeout(db.poolTimeout().toMillis());
        pool.setValidationTimeout(Math.max(250, db.poolTimeout().toMillis() / 2));
        pool.setPoolName("recovery-admin");
        pool.addDataSourceProperty("connectTimeout", Long.toString(db.connectTimeout().toSeconds()));
        pool.addDataSourceProperty("loginTimeout", Long.toString(db.connectTimeout().toSeconds()));
        pool.addDataSourceProperty("socketTimeout", Long.toString(db.socketTimeout().toSeconds()));
        pool.addDataSourceProperty("options", db.serverOptions());
        pool.addDataSourceProperty("ApplicationName", "ledgerflow-recovery-admin");
        return new HikariDataSource(pool);
    }

    /** A parsed command line. */
    record Command(String verb, UUID id, String group, Status status, int limit, int round, String operator,
                   String reason) {

        static Command parse(String[] args) {
            String verb = args[0];
            List<String> positional = new ArrayList<>();
            String group = null;
            Status status = null;
            int limit = 50;
            Integer round = null;
            String operator = null;
            String reason = null;
            for (int i = 1; i < args.length; i++) {
                String a = args[i];
                if (a.startsWith("--")) {
                    if (i + 1 >= args.length) {
                        throw new IllegalArgumentException(a + " needs a value");
                    }
                    String v = args[++i];
                    switch (a) {
                        case "--group" -> group = v;
                        case "--status" -> status = Status.valueOf(v.toUpperCase(Locale.ROOT));
                        case "--limit" -> limit = Integer.parseInt(v);
                        case "--round" -> round = Integer.parseInt(v);
                        case "--operator" -> operator = v;
                        case "--reason" -> reason = v;
                        default -> throw new IllegalArgumentException("unknown option " + a);
                    }
                } else {
                    positional.add(a);
                }
            }
            return switch (verb) {
                case "list" -> {
                    if (!positional.isEmpty() || operator != null || reason != null || round != null) {
                        throw new IllegalArgumentException("list takes only --group, --status and --limit");
                    }
                    if (limit < 1 || limit > 500) {
                        throw new IllegalArgumentException("--limit must be between 1 and 500");
                    }
                    yield new Command(verb, null, group, status, limit, 0, null, null);
                }
                case "show" -> {
                    if (positional.size() != 1 || group != null || status != null || operator != null || reason != null
                            || round != null) {
                        throw new IllegalArgumentException("show takes one failed-record id");
                    }
                    yield new Command(verb, UUID.fromString(positional.getFirst()), null, null, 0, 0, null, null);
                }
                case "redrive" -> {
                    if (positional.size() != 1 || round == null || operator == null || reason == null
                            || group != null || status != null) {
                        throw new IllegalArgumentException("redrive takes one failed-record id, --round (the "
                                + "MANUAL_REVIEW round being redriven, as shown by show or list), --operator and --reason");
                    }
                    if (round < 1) {
                        throw new IllegalArgumentException("--round must be at least 1");
                    }
                    if (!RecoveryRepository.OPERATOR_FORMAT.matcher(operator).matches()) {
                        throw new IllegalArgumentException("--operator must match "
                                + RecoveryRepository.OPERATOR_FORMAT.pattern());
                    }
                    if (reason.isBlank() || reason.length() > 300 || !reason.matches("[ -~]+")) {
                        throw new IllegalArgumentException("--reason must be 1 to 300 printable ASCII characters");
                    }
                    yield new Command(verb, UUID.fromString(positional.getFirst()), null, null, 0, round, operator,
                            reason);
                }
                default -> throw new IllegalArgumentException("unknown command " + verb);
            };
        }

        int execute(RecoveryRepository recoveries, ConsumerFailureRepository failures, PrintStream out,
                    PrintStream err) {
            switch (verb) {
                case "list" -> {
                    List<State> states = recoveries.list(group, status, limit);
                    out.println("failed_record_id group status round business infrastructure total next_attempt_at "
                            + "last_event last_category detail");
                    for (State s : states) {
                        out.println(line(s));
                    }
                    out.println("(" + states.size() + " shown, limit " + limit + ")");
                    return OK;
                }
                case "show" -> {
                    var state = recoveries.find(id);
                    if (state.isEmpty()) {
                        err.println("refused: no recovery " + id);
                        return REFUSED;
                    }
                    out.println(line(state.get()));
                    failures.findParked(id).ifPresent(p -> out.println("parked: " + p.record().topic() + "-"
                            + p.record().partition() + "@" + p.record().offset() + " topic_id=" + p.record().topicId()
                            + " type=" + p.record().claimedEventType() + " tenant=" + p.record().claimedTenantId()
                            + " event=" + p.verifiedEventId() + " category=" + p.category() + " attempts="
                            + p.attempts() + " parked_at=" + p.parkedAt()));
                    for (ConsumerFailureRepository.Attempt a : failures.attempts(id)) {
                        out.println("  delivery attempt " + a.attemptNo() + " " + a.failedAt() + " " + a.category()
                                + " " + LogSafety.safe(a.detail()));
                    }
                    for (RecoveryRepository.Event e : recoveries.history(id)) {
                        out.println("  recovery " + e.seq() + " " + e.recordedAt() + " " + e.event() + " "
                                + (e.fromStatus() == null ? "-" : e.fromStatus()) + "->" + e.toStatus() + " round="
                                + e.budgetRound() + " business=" + e.businessAttempts() + " infrastructure="
                                + e.infrastructureAttempts() + (e.category() == null ? "" : " " + e.category())
                                + " actor=" + e.actor() + " \"" + LogSafety.safe(e.detail()) + "\"");
                    }
                    return OK;
                }
                case "redrive" -> {
                    RedriveResult r = recoveries.requestRedrive(id, round, operator, reason);
                    switch (r.outcome()) {
                        case REQUESTED -> {
                            out.println("redrive requested: " + line(r.state().orElseThrow()));
                            return OK;
                        }
                        case STALE -> {
                            State s = r.state().orElseThrow();
                            err.println("refused: stale request for round " + round + "; " + id + " is now in round "
                                    + s.budgetRound() + " (" + s.status() + "); nothing changed. Inspect it with show "
                                    + "and redrive the current round if it still needs one");
                            return REFUSED;
                        }
                        case NOT_IN_MANUAL_REVIEW -> {
                            State s = r.state().orElseThrow();
                            err.println("refused: round " + round + " of " + id + " is still running (" + s.status()
                                    + "); nothing changed");
                            return REFUSED;
                        }
                        case ALREADY_RECOVERED -> {
                            err.println("refused: " + id + " is recovered (final)");
                            return REFUSED;
                        }
                        case NOT_FOUND -> {
                            err.println("refused: no recovery " + id);
                            return REFUSED;
                        }
                        default -> throw new IllegalStateException(r.outcome().name());
                    }
                }
                default -> throw new IllegalStateException(verb);
            }
        }

        private static String line(State s) {
            return s.failedRecordId() + " " + s.consumerGroup() + " " + s.status() + " " + s.budgetRound() + " "
                    + s.businessAttempts() + " " + s.infrastructureAttempts() + " " + s.totalAttempts() + " "
                    + s.nextAttemptAt() + " " + s.lastEvent() + " " + (s.lastCategory() == null ? "-" : s.lastCategory())
                    + " \"" + LogSafety.safe(s.lastDetail()) + "\"";
        }
    }
}
