package dev.ledgerflow.worker.ops;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The worker's operations endpoint (Stage 3D.0, ADR-0027): exactly three read-only paths on the JDK's built-in HTTP
 * server, no framework, no other route, no request body read.
 *
 * <ul>
 *   <li>{@code GET /metrics}: Prometheus text exposition (no financial payload, no identifier labels).</li>
 *   <li>{@code GET /health/live}: 200 while the process should keep running, else 503.</li>
 *   <li>{@code GET /health/ready}: 200 while it can do useful work, else 503.</li>
 * </ul>
 *
 * Anything else is 404; any method other than GET and HEAD is 405. There is no administration, no shutdown and no
 * configuration route. The server is bound to {@code LEDGERFLOW_OPS_BIND} (default loopback). In the Compose
 * deployment it listens on the container's address inside the internal {@code backend} network, which publishes no
 * port to the host: the only readers are other containers of the project.
 */
public final class OpsServer implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(OpsServer.class);
    private static final int MAX_CONCURRENT = 4;

    private final HttpServer server;
    private final ExecutorService executor;

    OpsServer(String bind, int port, Supplier<String> metrics, OpsHealth health) throws IOException {
        this.server = HttpServer.create(new InetSocketAddress(InetAddress.getByName(bind), port), 16);
        this.executor = Executors.newFixedThreadPool(MAX_CONCURRENT, r -> {
            Thread t = new Thread(r, "ops-http");
            t.setDaemon(true);
            return t;
        });
        server.setExecutor(executor);
        server.createContext("/", exchange -> handle(exchange, metrics, health));
        server.start();
        LOG.info("operations endpoint listening on {}:{} (/metrics, /health/live, /health/ready)", bind, port());
    }

    public int port() {
        return server.getAddress().getPort();
    }

    private static void handle(HttpExchange x, Supplier<String> metrics, OpsHealth health) throws IOException {
        try (x) {
            String method = x.getRequestMethod();
            if (!method.equals("GET") && !method.equals("HEAD")) {
                x.getResponseHeaders().set("Allow", "GET, HEAD");
                send(x, 405, "text/plain; charset=utf-8", "method not allowed\n", method.equals("HEAD"));
                return;
            }
            boolean head = method.equals("HEAD");
            String path = x.getRequestURI().getPath();
            try {
                switch (path) {
                    case "/metrics" -> send(x, 200, "text/plain; version=0.0.4; charset=utf-8", metrics.get(), head);
                    case "/health/live" -> report(x, health.live(), head);
                    case "/health/ready" -> report(x, health.ready(), head);
                    default -> send(x, 404, "text/plain; charset=utf-8", "not found\n", head);
                }
            } catch (RuntimeException e) {               // a broken probe must not look like a healthy process
                LOG.warn("operations endpoint failed on {}: {}", path, e.getClass().getSimpleName());
                send(x, 500, "text/plain; charset=utf-8", "error\n", head);
            }
        }
    }

    private static void report(HttpExchange x, OpsHealth.Report r, boolean head) throws IOException {
        send(x, r.ok() ? 200 : 503, "application/json", r.toJson() + "\n", head);
    }

    private static void send(HttpExchange x, int status, String type, String body, boolean head) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        x.getResponseHeaders().set("Content-Type", type);
        x.getResponseHeaders().set("Cache-Control", "no-store");
        x.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
        if (head) {
            x.getResponseHeaders().set("Content-Length", Integer.toString(bytes.length));
            x.sendResponseHeaders(status, -1);
            return;
        }
        x.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = x.getResponseBody()) {
            out.write(bytes);
        }
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
    }
}
