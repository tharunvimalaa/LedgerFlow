package dev.ledgerflow.worker.outbox;

import dev.ledgerflow.worker.crash.CrashBarrier;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.bridge.SLF4JBridgeHandler;

/**
 * Stage 2F (ADR-0021), test sources only: the production outbox relay ({@link OutboxRelay#start(OutboxRelay.Config,
 * PublisherFaults)}, configured from the same {@code LEDGERFLOW_*} variables as {@link OutboxRelayMain}) run as its own
 * operating-system process, with the existing {@link PublisherFaults} hook stopping it at one crash window:
 * <ul>
 *   <li>{@code CLAIMED}: the claim transaction committed (rows leased), nothing sent;</li>
 *   <li>{@code ACKNOWLEDGED}: Kafka acknowledged a row ({@code acks=all}), the row is not marked published.</li>
 * </ul>
 * There it writes its {@link CrashBarrier} and parks; the test then SIGKILLs it. Arguments: {@code <point>
 * <barrier-file>}. No production entry point reads any of this.
 */
public final class CrashRelayMain {

    private static final Logger LOG = LoggerFactory.getLogger(CrashRelayMain.class);

    private CrashRelayMain() {
    }

    public static void main(String[] args) throws InterruptedException {
        SLF4JBridgeHandler.removeHandlersForRootLogger();
        SLF4JBridgeHandler.install();
        PublisherFaults.Point point = PublisherFaults.Point.valueOf(args[0]);
        CrashBarrier barrier = CrashBarrier.at(Path.of(args[1]));
        OutboxRelay.Config config;
        OutboxRelay relay;
        try {
            config = OutboxRelay.Config.fromEnvironment(System.getenv());
            LOG.info("starting crash-test outbox relay (barrier at {}): {}", point, config);
            relay = OutboxRelay.start(config, (at, claim) -> {
                if (at == point) {
                    barrier.arrive("point=" + at + " event_id=" + claim.eventId() + " attempts=" + claim.attempts()
                            + " lease_token=" + claim.leaseToken() + " topic=" + claim.topic());
                }
            });
        } catch (RuntimeException e) {
            LOG.error("crash-test outbox relay did not start: {}", LogSafety.describe(e));
            System.exit(1);
            return;
        }
        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(Thread.ofPlatform().unstarted(() -> {
            try {
                relay.close();
            } catch (RuntimeException e) {
                LOG.error("crash-test outbox relay {} did not stop cleanly: {}", config.name(), LogSafety.describe(e));
            } finally {
                stopped.countDown();
            }
        }));
        stopped.await();
    }
}
