package dev.ledgerflow.worker.reconciliation;

import dev.ledgerflow.worker.ops.OpsRuntime;
import dev.ledgerflow.worker.outbox.LogSafety;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.bridge.SLF4JBridgeHandler;

/**
 * Runs one reconciliation worker until SIGTERM or Ctrl-C (docs/runbooks/reconciliation-worker.md). The worker jar's
 * default entry point is the outbox relay, so this one is started with Spring Boot's {@code PropertiesLauncher}:
 * <pre>
 * java -cp worker/target/ledgerflow-worker-0.1.0-SNAPSHOT.jar \
 *      -Dloader.main=dev.ledgerflow.worker.reconciliation.ReconciliationWorkerMain \
 *      org.springframework.boot.loader.launch.PropertiesLauncher
 * </pre>
 * Configuration comes from {@code LEDGERFLOW_*} environment variables ({@link ReconciliationWorker.Config#fromEnvironment}).
 *
 * <p>Exit status: 0 after a requested stop; {@value #EXIT_START_FAILED} if the worker could not start;
 * {@value #EXIT_UNHEALTHY} if a consumer thread ended unexpectedly, after the remaining threads were stopped and the
 * pool closed ({@link #supervise}). A process supervisor can restart it; nothing unprocessed was acknowledged.
 */
public final class ReconciliationWorkerMain {

    private static final Logger LOG = LoggerFactory.getLogger(ReconciliationWorkerMain.class);

    static final int EXIT_START_FAILED = 1;
    static final int EXIT_UNHEALTHY = 2;

    private ReconciliationWorkerMain() {
    }

    public static void main(String[] args) throws InterruptedException {
        SLF4JBridgeHandler.removeHandlersForRootLogger();
        SLF4JBridgeHandler.install();
        ReconciliationWorker.Config config;
        ReconciliationWorker worker;
        OpsRuntime ops = OpsRuntime.fromEnvironment("reconciliation-worker", System.getenv());
        try {
            config = ReconciliationWorker.Config.fromEnvironment(System.getenv());
            LOG.info("starting reconciliation worker: {}", config);
            ops.bindCommittedEffects();
            worker = ReconciliationWorker.start(config);
            worker.bindMetrics(ops);
            ops.health().started();
        } catch (RuntimeException e) {               // one redacted line, not a stack trace with driver details
            LOG.error("reconciliation worker did not start: {}", LogSafety.describe(e));
            System.exit(EXIT_START_FAILED);
            return;
        }
        Runtime.getRuntime().addShutdownHook(Thread.ofPlatform().unstarted(() -> {
            ops.health().stopping();                  // not ready any more, still live until the process exits
            try {
                worker.close();                       // idempotent: returns at once after supervise closed it
            } catch (RuntimeException e) {
                LOG.error("reconciliation worker {} did not stop cleanly: {}", config.name(), LogSafety.describe(e));
            } finally {
                ops.close();
            }
        }));
        int status = supervise(worker);
        if (status != 0) {
            System.exit(status);
        }
        // 0: a requested stop (SIGTERM, Ctrl-C); the shutdown hook is closing the worker.
    }

    /**
     * Waits until the worker is closed (status 0) or a consumer thread ends unexpectedly. In the second case it
     * reports the unhealthy state, closes the worker (stopping every other thread, aborting blocked database
     * connections, closing the pool) and returns {@link #EXIT_UNHEALTHY}, also if the close itself fails.
     */
    static int supervise(ReconciliationWorker worker) throws InterruptedException {
        worker.awaitFailureOrClose();
        Optional<ReconciliationWorker.Failure> failure = worker.failure();
        if (failure.isEmpty()) {
            return 0;
        }
        LOG.error("reconciliation worker is unhealthy ({} ended: {}); stopping every consumer and exiting with status {}",
                failure.get().consumer(), failure.get().cause(), EXIT_UNHEALTHY);
        try {
            worker.close();
        } catch (RuntimeException e) {
            LOG.error("reconciliation worker did not stop cleanly: {}", LogSafety.describe(e));
        }
        return EXIT_UNHEALTHY;
    }
}
