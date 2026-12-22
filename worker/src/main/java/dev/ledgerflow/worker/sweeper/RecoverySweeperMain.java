package dev.ledgerflow.worker.sweeper;

import dev.ledgerflow.worker.ops.OpsRuntime;
import dev.ledgerflow.worker.outbox.LogSafety;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.bridge.SLF4JBridgeHandler;

/**
 * Runs one recovery sweeper until SIGTERM or Ctrl-C (docs/runbooks/recovery-sweeper.md). Started from the worker
 * jar with Spring Boot's {@code PropertiesLauncher}:
 * <pre>
 * java -cp worker/target/ledgerflow-worker-0.1.0-SNAPSHOT.jar \
 *      -Dloader.main=dev.ledgerflow.worker.sweeper.RecoverySweeperMain \
 *      org.springframework.boot.loader.launch.PropertiesLauncher
 * </pre>
 * Configuration comes from {@code LEDGERFLOW_*} environment variables ({@link RecoverySweeper.Config#fromEnvironment}).
 * It needs PostgreSQL only; there is no Kafka setting.
 *
 * <p>Exit status: 0 after a requested stop; {@value #EXIT_START_FAILED} if it could not start;
 * {@value #EXIT_UNHEALTHY} if the sweeper thread ended unexpectedly.
 */
public final class RecoverySweeperMain {

    private static final Logger LOG = LoggerFactory.getLogger(RecoverySweeperMain.class);

    static final int EXIT_START_FAILED = 1;
    static final int EXIT_UNHEALTHY = 2;

    private RecoverySweeperMain() {
    }

    public static void main(String[] args) throws InterruptedException {
        SLF4JBridgeHandler.removeHandlersForRootLogger();
        SLF4JBridgeHandler.install();
        RecoverySweeper.Config config;
        RecoverySweeper sweeper;
        OpsRuntime ops = OpsRuntime.fromEnvironment("recovery-sweeper", System.getenv());
        try {
            config = RecoverySweeper.Config.fromEnvironment(System.getenv());
            LOG.info("starting recovery sweeper: {}", config);
            ops.bindCommittedEffects();
            sweeper = RecoverySweeper.start(config);
            sweeper.bindMetrics(ops);
            ops.health().started();
        } catch (RuntimeException e) {               // one redacted line, not a stack trace with driver details
            LOG.error("recovery sweeper did not start: {}", LogSafety.describe(e));
            System.exit(EXIT_START_FAILED);
            return;
        }
        Runtime.getRuntime().addShutdownHook(Thread.ofPlatform().unstarted(() -> {
            ops.health().stopping();                  // not ready any more, still live until the process exits
            try {
                sweeper.close();
            } catch (RuntimeException e) {
                LOG.error("recovery sweeper {} did not stop cleanly: {}", config.name(), LogSafety.describe(e));
            } finally {
                ops.close();
            }
        }));
        int status = supervise(sweeper);
        if (status != 0) {
            System.exit(status);
        }
    }

    /** Waits until the sweeper is closed (0) or its thread ended unexpectedly ({@link #EXIT_UNHEALTHY}). */
    static int supervise(RecoverySweeper sweeper) throws InterruptedException {
        sweeper.awaitFailureOrClose();
        Optional<RecoverySweeper.Failure> failure = sweeper.failure();
        if (failure.isEmpty()) {
            return 0;
        }
        LOG.error("recovery sweeper is unhealthy ({}); exiting with status {}", failure.get().cause(), EXIT_UNHEALTHY);
        try {
            sweeper.close();
        } catch (RuntimeException e) {
            LOG.error("recovery sweeper did not stop cleanly: {}", LogSafety.describe(e));
        }
        return EXIT_UNHEALTHY;
    }
}
