package dev.ledgerflow.worker.outbox;

import dev.ledgerflow.worker.ops.OpsRuntime;
import java.util.concurrent.CountDownLatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.bridge.SLF4JBridgeHandler;

/**
 * {@code java -jar worker/target/ledgerflow-worker-0.1.0-SNAPSHOT.jar}: runs one outbox relay until SIGTERM or
 * Ctrl-C (docs/runbooks/outbox-relay.md). Configuration comes from {@code LEDGERFLOW_*} environment variables
 * ({@link OutboxRelay.Config#fromEnvironment}). Logs go through SLF4J to Logback ({@code logback.xml});
 * {@code java.util.logging} (used by the PostgreSQL driver) is bridged to it.
 */
public final class OutboxRelayMain {

    private static final Logger LOG = LoggerFactory.getLogger(OutboxRelayMain.class);

    private OutboxRelayMain() {
    }

    public static void main(String[] args) throws InterruptedException {
        SLF4JBridgeHandler.removeHandlersForRootLogger();
        SLF4JBridgeHandler.install();
        OutboxRelay.Config config;
        OutboxRelay relay;
        OpsRuntime ops = OpsRuntime.fromEnvironment("outbox-relay", System.getenv());
        try {
            config = OutboxRelay.Config.fromEnvironment(System.getenv());
            LOG.info("starting outbox relay: {}", config);
            relay = OutboxRelay.start(config);
            relay.bindMetrics(ops);
            ops.health().started();
        } catch (RuntimeException e) {               // one redacted line, not a stack trace with driver details
            LOG.error("outbox relay did not start: {}", LogSafety.describe(e));
            System.exit(1);
            return;
        }
        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(Thread.ofPlatform().unstarted(() -> {
            ops.health().stopping();                  // not ready any more, still live until the process exits
            try {
                relay.close();
            } catch (RuntimeException e) {
                LOG.error("outbox relay {} did not stop cleanly: {}", config.name(), LogSafety.describe(e));
            } finally {
                ops.close();
                stopped.countDown();
            }
        }));
        stopped.await();
    }
}
