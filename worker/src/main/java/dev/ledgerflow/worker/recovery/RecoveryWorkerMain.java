package dev.ledgerflow.worker.recovery;

import dev.ledgerflow.worker.ops.OpsRuntime;
import dev.ledgerflow.worker.outbox.LogSafety;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.bridge.SLF4JBridgeHandler;

/**
 * Runs one parked-notification recovery worker until SIGTERM or Ctrl-C (docs/runbooks/recovery-worker.md):
 * <pre>
 * java -cp worker/target/ledgerflow-worker-0.1.0-SNAPSHOT.jar \
 *      -Dloader.main=dev.ledgerflow.worker.recovery.RecoveryWorkerMain \
 *      org.springframework.boot.loader.launch.PropertiesLauncher
 * </pre>
 * Configuration comes from {@code LEDGERFLOW_*} environment variables ({@link RecoveryWorker.Config#fromEnvironment}).
 * It needs PostgreSQL only.
 *
 * <p>Exit status: 0 after a requested stop; {@value #EXIT_START_FAILED} if it could not start;
 * {@value #EXIT_UNHEALTHY} if the worker thread ended unexpectedly.
 */
public final class RecoveryWorkerMain {

    private static final Logger LOG = LoggerFactory.getLogger(RecoveryWorkerMain.class);

    static final int EXIT_START_FAILED = 1;
    static final int EXIT_UNHEALTHY = 2;

    private RecoveryWorkerMain() {
    }

    public static void main(String[] args) throws InterruptedException {
        SLF4JBridgeHandler.removeHandlersForRootLogger();
        SLF4JBridgeHandler.install();
        RecoveryWorker.Config config;
        RecoveryWorker worker;
        OpsRuntime ops = OpsRuntime.fromEnvironment("recovery-worker", System.getenv());
        try {
            config = RecoveryWorker.Config.fromEnvironment(System.getenv());
            LOG.info("starting recovery worker: {}", config);
            ops.bindCommittedEffects();
            worker = RecoveryWorker.start(config);
            worker.bindMetrics(ops);
            ops.health().started();
        } catch (RuntimeException e) {               // one redacted line, not a stack trace with driver details
            LOG.error("recovery worker did not start: {}", LogSafety.describe(e));
            System.exit(EXIT_START_FAILED);
            return;
        }
        Runtime.getRuntime().addShutdownHook(Thread.ofPlatform().unstarted(() -> {
            ops.health().stopping();                  // not ready any more, still live until the process exits
            try {
                worker.close();
            } catch (RuntimeException e) {
                LOG.error("recovery worker {} did not stop cleanly: {}", config.name(), LogSafety.describe(e));
            } finally {
                ops.close();
            }
        }));
        int status = supervise(worker);
        if (status != 0) {
            System.exit(status);
        }
    }

    /** Waits until the worker is closed (0) or its thread ended unexpectedly ({@link #EXIT_UNHEALTHY}). */
    static int supervise(RecoveryWorker worker) throws InterruptedException {
        worker.awaitFailureOrClose();
        Optional<RecoveryWorker.Failure> failure = worker.failure();
        if (failure.isEmpty()) {
            return 0;
        }
        LOG.error("recovery worker is unhealthy ({}); exiting with status {}", failure.get().cause(), EXIT_UNHEALTHY);
        try {
            worker.close();
        } catch (RuntimeException e) {
            LOG.error("recovery worker did not stop cleanly: {}", LogSafety.describe(e));
        }
        return EXIT_UNHEALTHY;
    }
}
