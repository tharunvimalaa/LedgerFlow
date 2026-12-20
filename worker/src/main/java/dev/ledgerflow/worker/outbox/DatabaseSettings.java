package dev.ledgerflow.worker.outbox;

import java.time.Duration;
import java.util.Objects;

/**
 * Bounds on every database operation of the relay (ADR-0014). PostgreSQL enforces the statement, lock and
 * idle-in-transaction limits server-side for each session; the driver enforces the connect, login and socket
 * limits client-side, so even a database that stops answering cannot block a publisher thread for longer than
 * {@code socketTimeout}. On shutdown the relay additionally aborts connections still in use.
 *
 * @param connectTimeout          TCP connect and login (PgJDBC {@code connectTimeout}, {@code loginTimeout}); whole seconds
 * @param socketTimeout           longest wait for any server response (PgJDBC {@code socketTimeout}); whole seconds,
 *                                longer than {@code statementTimeout} so the server's own timeout normally wins
 * @param statementTimeout        server {@code statement_timeout}
 * @param lockTimeout             server {@code lock_timeout}; at most {@code statementTimeout}
 * @param idleInTransactionTimeout server {@code idle_in_transaction_session_timeout}; the relay never holds a
 *                                transaction open, this only bounds a bug
 * @param poolTimeout             longest wait for a pooled connection (HikariCP {@code connectionTimeout})
 */
public record DatabaseSettings(Duration connectTimeout, Duration socketTimeout, Duration statementTimeout,
                               Duration lockTimeout, Duration idleInTransactionTimeout, Duration poolTimeout) {

    public DatabaseSettings {
        wholeSeconds("connectTimeout", connectTimeout, 1, 60);
        wholeSeconds("socketTimeout", socketTimeout, 1, 600);
        positive("statementTimeout", statementTimeout);
        positive("lockTimeout", lockTimeout);
        positive("idleInTransactionTimeout", idleInTransactionTimeout);
        Objects.requireNonNull(poolTimeout, "poolTimeout");
        if (poolTimeout.toMillis() < 250 || poolTimeout.compareTo(Duration.ofMinutes(1)) > 0) {
            throw new IllegalArgumentException("poolTimeout must be between 250 ms and 1 min");
        }
        if (statementTimeout.compareTo(socketTimeout) >= 0) {
            throw new IllegalArgumentException("statementTimeout must be shorter than socketTimeout");
        }
        if (lockTimeout.compareTo(statementTimeout) > 0) {
            throw new IllegalArgumentException("lockTimeout must not exceed statementTimeout");
        }
    }

    public static DatabaseSettings defaults() {
        return new DatabaseSettings(Duration.ofSeconds(5), Duration.ofSeconds(30), Duration.ofSeconds(10),
                Duration.ofSeconds(2), Duration.ofSeconds(15), Duration.ofSeconds(5));
    }

    /**
     * How often the server checks, during a running statement or lock wait, that the relay is still connected.
     * A call the relay aborted (shutdown) or lost (network) is then cancelled server-side too, instead of waiting
     * for its lock and running after the client has gone.
     */
    static final Duration CLIENT_CONNECTION_CHECK = Duration.ofSeconds(1);

    /** The PostgreSQL startup {@code options}: the server-side limits for every relay and worker session. */
    public String serverOptions() {
        return "-c statement_timeout=" + statementTimeout.toMillis()
                + " -c lock_timeout=" + lockTimeout.toMillis()
                + " -c idle_in_transaction_session_timeout=" + idleInTransactionTimeout.toMillis()
                + " -c client_connection_check_interval=" + CLIENT_CONNECTION_CHECK.toMillis();
    }

    private static void wholeSeconds(String name, Duration d, long min, long max) {
        Objects.requireNonNull(d, name);
        if (d.toNanos() % 1_000_000_000L != 0 || d.toSeconds() < min || d.toSeconds() > max) {
            throw new IllegalArgumentException(name + " must be whole seconds between " + min + " and " + max);
        }
    }

    private static void positive(String name, Duration d) {
        Objects.requireNonNull(d, name);
        if (d.toMillis() < 1 || d.compareTo(Duration.ofHours(1)) > 0) {
            throw new IllegalArgumentException(name + " must be between 1 ms and 1 h");
        }
    }
}
