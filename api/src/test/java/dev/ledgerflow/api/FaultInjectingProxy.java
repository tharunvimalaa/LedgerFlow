package dev.ledgerflow.api;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A loopback HTTP proxy in front of the real API that breaks selected POSTs on purpose, so that LedgerSim's
 * retry handling is tested against the real system, not only against a stand-in.
 *
 * <p>Two faults, chosen per POST by a deterministic policy over the arrival ordinal (one client, one request
 * at a time, so the ordinal is reproducible):
 * <ul>
 *   <li>{@link Fault#LOSE_RESPONSE}: the request is forwarded and fully processed (it may commit), and then the
 *       connection is dropped without a response. This is the uncertain-commit case.</li>
 *   <li>{@link Fault#UNAVAILABLE}: the request is not forwarded; the client gets 503. Nothing is committed.</li>
 * </ul>
 * GETs are never faulted. Bound to 127.0.0.1 only.
 */
final class FaultInjectingProxy implements AutoCloseable {

    enum Fault { NONE, LOSE_RESPONSE, UNAVAILABLE }

    @FunctionalInterface
    interface Policy {
        Fault decide(int postOrdinal);
    }

    private final HttpServer server;
    private final HttpClient upstream = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final int upstreamPort;
    private final Policy policy;
    private final AtomicInteger posts = new AtomicInteger();
    private final AtomicInteger lostAfterAcceptance = new AtomicInteger();
    private final AtomicInteger lostAfterRejection = new AtomicInteger();
    private final AtomicInteger unavailable = new AtomicInteger();

    FaultInjectingProxy(int upstreamPort, Policy policy) throws IOException {
        this.upstreamPort = upstreamPort;
        this.policy = policy;
        // Single-threaded: requests are handled strictly in arrival order, which keeps the ordinals deterministic.
        this.server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        this.server.setExecutor(Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "fault-proxy");
            t.setDaemon(true);
            return t;
        }));
        this.server.createContext("/", this::handle);
        this.server.start();
    }

    int port() {
        return server.getAddress().getPort();
    }

    /** POSTs whose response was dropped after the API accepted them (2xx): they may have committed an effect. */
    int lostAfterAcceptance() {
        return lostAfterAcceptance.get();
    }

    /** POSTs whose response was dropped after the API answered 4xx (for example an expected 409). */
    int lostAfterRejection() {
        return lostAfterRejection.get();
    }

    int unavailable() {
        return unavailable.get();
    }

    int posts() {
        return posts.get();
    }

    private void handle(HttpExchange ex) throws IOException {
        try (ex) {
            byte[] body = ex.getRequestBody().readAllBytes();
            boolean post = "POST".equals(ex.getRequestMethod());
            Fault fault = post ? policy.decide(posts.incrementAndGet()) : Fault.NONE;
            if (fault == Fault.UNAVAILABLE) {
                unavailable.incrementAndGet();
                byte[] out = "{\"code\":\"SERVICE_UNAVAILABLE\"}".getBytes(StandardCharsets.UTF_8);
                ex.getResponseHeaders().add("Content-Type", "application/json");
                ex.sendResponseHeaders(503, out.length);
                try (OutputStream os = ex.getResponseBody()) {
                    os.write(out);
                }
                return;
            }
            HttpRequest.Builder req = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + upstreamPort
                    + ex.getRequestURI())).timeout(Duration.ofSeconds(120));
            String tenant = ex.getRequestHeaders().getFirst("X-LedgerFlow-Tenant");
            if (tenant != null) {
                req.header("X-LedgerFlow-Tenant", tenant);
            }
            if (post) {
                req.header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofByteArray(body));
            } else {
                req.GET();
            }
            HttpResponse<byte[]> answer;
            try {
                answer = upstream.send(req.build(), HttpResponse.BodyHandlers.ofByteArray());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            }
            if (fault == Fault.LOSE_RESPONSE) {
                // Processed by the API, answer discarded: close the connection without sending a status line.
                (answer.statusCode() < 300 ? lostAfterAcceptance : lostAfterRejection).incrementAndGet();
                return;                         // try-with-resources closes the exchange, and with it the socket
            }
            answer.headers().firstValue("Content-Type").ifPresent(v -> ex.getResponseHeaders().add("Content-Type", v));
            ex.sendResponseHeaders(answer.statusCode(), answer.body().length == 0 ? -1 : answer.body().length);
            if (answer.body().length > 0) {
                try (OutputStream os = ex.getResponseBody()) {
                    os.write(answer.body());
                }
            }
        }
    }

    @Override
    public void close() {
        server.stop(0);
        ((java.util.concurrent.ExecutorService) server.getExecutor()).shutdownNow();
    }
}
