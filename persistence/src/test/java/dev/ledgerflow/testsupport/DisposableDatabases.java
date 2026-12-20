package dev.ledgerflow.testsupport;

import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.testcontainers.containers.GenericContainer;

/**
 * The database isolation guard for every test and every test-launched process (Stage 2C.1 review correction).
 *
 * <p><b>Fail closed, by allow-list.</b> A JDBC URL is accepted only if it names a PostgreSQL server that this JVM
 * started itself as a Testcontainers container and {@link #register registered} here: a loopback host and the exact
 * mapped port of a running container. Anything else (the local compose database, any other port, a URL without a
 * port, several hosts, a non-loopback host, a missing or blank URL) is refused <em>before</em> a connection is
 * opened. The guard never needs to know which database is the live one, so it cannot be outdated by a port change.
 *
 * <p>A test that deliberately uses an unreachable database uses {@link #UNREACHABLE_URL} and must disable Flyway:
 * {@link #requireDisposableConfiguration} refuses the sentinel whenever Flyway is enabled.
 *
 * <p>Registrations are per JVM and never removed: a container's mapped port stays unique while the JVM lives.
 */
public final class DisposableDatabases {

    /** Port 1 is never served; a test that wants no database at all names exactly this URL, with Flyway off. */
    public static final String UNREACHABLE_URL = "jdbc:postgresql://127.0.0.1:1/ledgerflow_unreachable";

    private static final String PREFIX = "jdbc:postgresql://";
    private static final Set<String> LOOPBACK = Set.of("localhost", "127.0.0.1", "[::1]", "::1");
    private static final Map<Integer, String> REGISTERED = new ConcurrentHashMap<>();

    private DisposableDatabases() {
    }

    /**
     * Registers a running container's mapped {@code internalPort} as a disposable database server.
     *
     * @throws IllegalStateException if the container is not running or is not reachable on loopback
     */
    public static void register(GenericContainer<?> container, int internalPort) {
        Objects.requireNonNull(container, "container");
        if (!container.isRunning() || container.getContainerId() == null) {
            throw new IllegalStateException("only a running Testcontainers container can be registered");
        }
        String host = container.getHost().toLowerCase(Locale.ROOT);
        if (!LOOPBACK.contains(host)) {
            throw new IllegalStateException("disposable database is not on loopback: " + host);
        }
        registerPort(container.getMappedPort(internalPort), "container " + container.getContainerId());
    }

    /**
     * Registers a local TCP forwarder (a fault-injecting proxy) that only forwards to an already registered server.
     */
    public static void registerForwarder(int localPort, int targetPort) {
        if (!REGISTERED.containsKey(targetPort)) {
            throw new IllegalStateException("a forwarder may only target a registered disposable database, not port "
                    + targetPort);
        }
        registerPort(localPort, "forwarder to " + targetPort);
    }

    /** Package-private: lets the guard's own unit test register a port without Docker. */
    static void registerPort(int port, String what) {
        if (port <= 1 || port > 65_535) {
            throw new IllegalStateException("invalid port " + port);
        }
        REGISTERED.putIfAbsent(port, what);
    }

    /**
     * @return {@code url}, unchanged, if it names a registered disposable database
     * @throws IllegalStateException otherwise; the message names the purpose and the reason, never a password
     */
    public static String requireDisposable(String purpose, String url) {
        Endpoint e = parse(purpose, url);
        if (!REGISTERED.containsKey(e.port())) {
            throw refused(purpose, url, e.port() == 1 ? "it is the unreachable sentinel, which is only allowed for "
                    + "a runtime URL with Flyway disabled" : "port " + e.port() + " is not a registered disposable "
                    + "Testcontainers database of this JVM");
        }
        return url;
    }

    /**
     * Validates an application's <em>effective</em> database configuration, as resolved after every property source.
     *
     * @param runtimeUrl    {@code spring.datasource.url}
     * @param flywayUrl     {@code spring.flyway.url}, or null/blank when Flyway would use the runtime URL
     * @param flywayEnabled {@code spring.flyway.enabled}
     */
    public static void requireDisposableConfiguration(String runtimeUrl, String flywayUrl, boolean flywayEnabled) {
        if (runtimeUrl == null || runtimeUrl.isBlank()) {
            throw refused("spring.datasource.url", runtimeUrl, "it is missing");
        }
        String effectiveFlyway = flywayUrl == null || flywayUrl.isBlank() ? runtimeUrl : flywayUrl;
        if (flywayEnabled) {
            requireDisposable("spring.datasource.url", runtimeUrl);
            requireDisposable("spring.flyway.url", effectiveFlyway);
            return;
        }
        // Flyway off: a disposable database, or deliberately none at all.
        requireDisposableOrUnreachable("spring.datasource.url", runtimeUrl);
        requireDisposableOrUnreachable("spring.flyway.url", effectiveFlyway);
    }

    private static void requireDisposableOrUnreachable(String purpose, String url) {
        if (!UNREACHABLE_URL.equals(url)) {
            requireDisposable(purpose, url);
        }
    }

    private record Endpoint(String host, int port) {
    }

    private static Endpoint parse(String purpose, String url) {
        if (url == null || url.isBlank()) {
            throw refused(purpose, url, "it is missing");
        }
        if (!url.startsWith(PREFIX)) {
            throw refused(purpose, url, "only jdbc:postgresql://host:port/database URLs are accepted");
        }
        String rest = url.substring(PREFIX.length());
        int slash = rest.indexOf('/');
        String authority = slash < 0 ? rest : rest.substring(0, slash);
        if (authority.isEmpty() || authority.contains(",") || authority.contains("@")) {
            throw refused(purpose, url, "exactly one host:port is required");
        }
        int colon = authority.lastIndexOf(':');
        if (colon <= 0 || authority.endsWith("]")) {
            throw refused(purpose, url, "an explicit port is required");
        }
        String host = authority.substring(0, colon).toLowerCase(Locale.ROOT);
        int port;
        try {
            port = Integer.parseInt(authority.substring(colon + 1));
        } catch (NumberFormatException ex) {
            throw refused(purpose, url, "the port is not a number");
        }
        if (!LOOPBACK.contains(host)) {
            throw refused(purpose, url, "the host is not loopback");
        }
        return new Endpoint(host, port);
    }

    private static IllegalStateException refused(String purpose, String url, String reason) {
        return new IllegalStateException("database isolation guard: refusing " + purpose + " = " + redact(url)
                + ": " + reason + ". Tests may only connect to registered disposable Testcontainers databases.");
    }

    /** The URL without its query string (where a password could be). */
    private static String redact(String url) {
        if (url == null) {
            return "<missing>";
        }
        int q = url.indexOf('?');
        return q < 0 ? url : url.substring(0, q) + "?<redacted>";
    }
}
