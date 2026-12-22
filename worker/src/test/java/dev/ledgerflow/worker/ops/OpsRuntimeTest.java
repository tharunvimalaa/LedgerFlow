package dev.ledgerflow.worker.ops;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Health semantics, the endpoint's closed surface, and the metrics hooks (Stage 3D.0, ADR-0027). */
class OpsRuntimeTest {

    private OpsRuntime ops;
    private final HttpClient http = HttpClient.newHttpClient();

    @AfterEach
    void close() {
        if (ops != null) {
            ops.close();
        }
    }

    private OpsRuntime serving(String component) throws IOException {
        ops = OpsRuntime.create(component);
        ops.serve("127.0.0.1", 0 + freePort());
        return ops;
    }

    private static int freePort() throws IOException {
        try (var s = new java.net.ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress())) {
            return s.getLocalPort();
        }
    }

    private HttpResponse<String> call(String method, String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + ops.port() + path))
                .method(method, HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void anIdleWorkerIsLiveAndReady() throws Exception {
        serving("t");
        ops.loop("main", Duration.ofMinutes(5));          // never beaten after registration: it is idle, not hung
        ops.health().thread("main", () -> true);
        ops.health().started();
        assertEquals(200, call("GET", "/health/live").statusCode());
        assertEquals(200, call("GET", "/health/ready").statusCode());
    }

    @Test
    void aLoopThatStoppedBeatingFailsLivenessAndReadiness() throws Exception {
        serving("t");
        ops.loop("main", Duration.ofMillis(30));
        ops.health().started();
        Thread.sleep(120);
        assertEquals(503, call("GET", "/health/live").statusCode());
        assertEquals(503, call("GET", "/health/ready").statusCode());
    }

    @Test
    void aBeatingLoopStaysLive() throws Exception {
        serving("t");
        OpsHealth.Loop loop = ops.loop("main", Duration.ofMillis(200));
        ops.health().started();
        for (int i = 0; i < 6; i++) {
            Thread.sleep(60);
            loop.beat();
        }
        assertEquals(200, call("GET", "/health/live").statusCode());
    }

    @Test
    void aDeadThreadFailsLiveness() throws Exception {
        serving("t");
        AtomicBoolean alive = new AtomicBoolean(true);
        ops.health().thread("worker", alive::get);
        assertEquals(200, call("GET", "/health/live").statusCode());
        alive.set(false);
        assertEquals(503, call("GET", "/health/live").statusCode());
    }

    @Test
    void aDownDependencyFailsReadinessButNeverLiveness() throws Exception {
        serving("t");
        OpsHealth.Dependency db = ops.health().dependency("postgres", Duration.ofSeconds(30));
        ops.health().started();
        db.up();
        assertEquals(200, call("GET", "/health/ready").statusCode());
        db.down("refused");
        assertEquals(200, call("GET", "/health/live").statusCode(), "an outage must not restart the process");
        HttpResponse<String> ready = call("GET", "/health/ready");
        assertEquals(503, ready.statusCode());
        assertTrue(ready.body().contains("refused"), ready.body());
        db.up();
        assertEquals(200, call("GET", "/health/ready").statusCode());
    }

    @Test
    void notReadyBeforeStartAndAfterStoppingButStillLive() throws Exception {
        serving("t");
        assertEquals(503, call("GET", "/health/ready").statusCode());
        assertEquals(200, call("GET", "/health/live").statusCode());
        ops.health().started();
        assertEquals(200, call("GET", "/health/ready").statusCode());
        ops.health().stopping();
        assertEquals(503, call("GET", "/health/ready").statusCode());
        assertEquals(200, call("GET", "/health/live").statusCode());
    }

    @Test
    void theEndpointExposesOnlyItsThreeRoutesAndOnlyReads() throws Exception {
        serving("t");
        assertEquals(200, call("GET", "/metrics").statusCode());
        assertEquals(404, call("GET", "/").statusCode());
        assertEquals(404, call("GET", "/actuator/env").statusCode());
        assertEquals(404, call("GET", "/metrics/../health/live").statusCode());
        assertEquals(404, call("GET", "/health").statusCode());
        assertEquals(405, call("POST", "/metrics").statusCode());
        assertEquals(405, call("DELETE", "/health/live").statusCode());
        HttpResponse<String> m = call("GET", "/metrics");
        assertEquals("no-store", m.headers().firstValue("Cache-Control").orElse(""));
        assertEquals("nosniff", m.headers().firstValue("X-Content-Type-Options").orElse(""));
    }

    @Test
    void metricsCarryTheComponentAndNoSecretsOrIdentifiers() throws Exception {
        serving("outbox-relay");
        ops.bindCommittedEffects();
        String body = call("GET", "/metrics").body();
        assertTrue(body.contains("component=\"outbox-relay\""), body);
        assertTrue(body.contains("ledgerflow_financial_effects_committed_total{component=\"outbox-relay\",effect=\"payment_received\"} 0.0"), body);
        assertTrue(body.contains("ledgerflow_health_live"), body);
        for (String forbidden : new String[]{"password", "tenant", "jdbc:", "secret"}) {
            assertFalse(body.toLowerCase().contains(forbidden), forbidden + " leaked into metrics");
        }
    }

    @Test
    void aProbeFailureIsClassifiedNotQuotedAndRecovers() throws Exception {
        ops = OpsRuntime.create("t");
        AtomicBoolean fail = new AtomicBoolean(true);
        OpsHealth.Dependency dep = ops.probe("postgres", Duration.ofMillis(20), () -> {
            if (fail.get()) {
                throw new java.net.ConnectException("Connection refused to jdbc:postgresql://user:hunter2@db/x");
            }
        });
        waitFor(() -> dep.state() == OpsHealth.State.DOWN);
        String body = ops.scrape();
        assertTrue(body.contains("ledgerflow_dependency_up{component=\"t\",dependency=\"postgres\"} 0.0"), body);
        assertFalse(body.contains("hunter2"));
        assertFalse(ops.health().ready().toJson().contains("hunter2"));
        fail.set(false);
        waitFor(() -> dep.state() == OpsHealth.State.UP);
    }

    @Test
    void anInvalidOrBusyPortNeverStopsTheProcess() throws Exception {
        OpsRuntime bad = OpsRuntime.fromEnvironment("t", Map.of("LEDGERFLOW_OPS_PORT", "not-a-port"));
        assertEquals(-1, bad.port());
        bad.close();
        int port = freePort();
        try (var taken = new java.net.ServerSocket(port, 1, java.net.InetAddress.getLoopbackAddress())) {
            OpsRuntime busy = OpsRuntime.fromEnvironment("t", Map.of("LEDGERFLOW_OPS_PORT", Integer.toString(port)));
            assertEquals(-1, busy.port());
            busy.close();
            assertTrue(taken.isBound());
        }
        OpsRuntime off = OpsRuntime.fromEnvironment("t", Map.of());
        assertEquals(-1, off.port());
        off.close();
    }

    private static void waitFor(java.util.function.BooleanSupplier c) throws InterruptedException {
        long end = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (!c.getAsBoolean()) {
            if (System.nanoTime() > end) {
                throw new AssertionError("condition not reached");
            }
            Thread.sleep(10);
        }
    }
}
