package dev.ledgerflow.worker.recovery;

import dev.ledgerflow.persistence.NotificationProcessor;
import dev.ledgerflow.persistence.ParkedRecoveryFaultHooks;
import dev.ledgerflow.worker.crash.CrashBarrier;
import dev.ledgerflow.worker.outbox.LogSafety;
import java.nio.file.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.bridge.SLF4JBridgeHandler;

/**
 * Stage 2F (ADR-0021), test sources only: the production parked-notification recovery worker ({@link
 * RecoveryWorker#start(RecoveryWorker.Config, boolean, RecoveryWorker.RecoveryFactory)}, configured from the same
 * {@code LEDGERFLOW_*} variables as {@link RecoveryWorkerMain} and supervised the same way) run as its own
 * operating-system process, with the existing {@code ParkedRecovery.Faults#afterProcessing} hook stopping it after a
 * successful redrive (its financial work and processed-event marker committed) and before the outcome is recorded
 * under its lease. There it writes its {@link CrashBarrier} and parks; the test then SIGKILLs it. Argument:
 * {@code <barrier-file>}. No production entry point reads any of this.
 */
public final class CrashRecoveryWorkerMain {

    private static final Logger LOG = LoggerFactory.getLogger(CrashRecoveryWorkerMain.class);

    private CrashRecoveryWorkerMain() {
    }

    public static void main(String[] args) throws InterruptedException {
        SLF4JBridgeHandler.removeHandlersForRootLogger();
        SLF4JBridgeHandler.install();
        CrashBarrier barrier = CrashBarrier.at(Path.of(args[0]));
        RecoveryWorker.Config config;
        RecoveryWorker worker;
        try {
            config = RecoveryWorker.Config.fromEnvironment(System.getenv());
            LOG.info("starting crash-test recovery worker (barrier after a successful redrive): {}", config);
            worker = RecoveryWorker.start(config, true, (processor, jdbc, limits) ->
                    ParkedRecoveryFaultHooks.withAfterProcessing(processor, jdbc, limits, (id, token, outcome) -> {
                        if (outcome instanceof NotificationProcessor.Redriven r) {
                            barrier.arrive("point=AFTER_REDRIVE failed_record_id=" + id + " lease_token=" + token
                                    + " result=" + r.result().getClass().getSimpleName());
                        }
                    }));
        } catch (RuntimeException e) {
            LOG.error("crash-test recovery worker did not start: {}", LogSafety.describe(e));
            System.exit(RecoveryWorkerMain.EXIT_START_FAILED);
            return;
        }
        Runtime.getRuntime().addShutdownHook(Thread.ofPlatform().unstarted(() -> {
            try {
                worker.close();
            } catch (RuntimeException e) {
                LOG.error("crash-test recovery worker {} did not stop cleanly: {}", config.name(),
                        LogSafety.describe(e));
            }
        }));
        int status = RecoveryWorkerMain.supervise(worker);
        if (status != 0) {
            System.exit(status);
        }
    }
}
