package dev.ledgerflow.worker.reconciliation;

import dev.ledgerflow.events.EventCodec;
import dev.ledgerflow.events.EventType;
import dev.ledgerflow.persistence.NotificationProcessor;
import dev.ledgerflow.worker.crash.CrashBarrier;
import dev.ledgerflow.worker.crash.DeliveryLog;
import dev.ledgerflow.worker.outbox.LogSafety;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.bridge.SLF4JBridgeHandler;

/**
 * Stage 2F (ADR-0021), test sources only: the production reconciliation worker ({@link ReconciliationWorker#start(
 * ReconciliationWorker.Config, ReconciliationConsumer.Faults)}, configured from the same {@code LEDGERFLOW_*}
 * variables as {@link ReconciliationWorkerMain} and supervised the same way) run as its own operating-system process,
 * with the existing {@link ReconciliationConsumer.Faults} hooks used two ways:
 * <ul>
 *   <li>always, {@code afterRecord}: every handled delivery is appended to a {@link DeliveryLog} (passive: evidence that
 *       a notification was delivered again, and what the processor answered);</li>
 *   <li>with {@code before-commit <barrier-file>}, {@code beforeCommit}: the first offset commit stops at a
 *       {@link CrashBarrier}. Every offset in it belongs to a record whose database transaction and processed-event
 *       marker have committed (the worker only commits a handled prefix), and none of it is committed to Kafka.</li>
 *   <li>with {@code hold <key-suffix> <barrier-file> <release-file>}, {@code duringRecord}: every record whose key
 *       ends with the suffix is held <em>before</em> the processor runs (nothing of it is in PostgreSQL, so it cannot be
 *       acknowledged) until the test creates the release file; the first one writes the barrier evidence. The poll
 *       thread and the other partitions keep running.</li>
 * </ul>
 * Arguments: {@code <delivery-log> [before-commit <barrier-file> | hold <key-suffix> <barrier-file> <release-file>]}.
 * No production entry point reads any of this.
 */
public final class CrashWorkerMain {

    private static final Logger LOG = LoggerFactory.getLogger(CrashWorkerMain.class);

    private CrashWorkerMain() {
    }

    static String describe(Map<TopicPartition, OffsetAndMetadata> offsets) {
        return offsets.entrySet().stream().map(e -> e.getKey().topic() + ":" + e.getKey().partition() + ":"
                + e.getValue().offset()).sorted().collect(Collectors.joining(","));
    }

    public static void main(String[] args) throws InterruptedException {
        SLF4JBridgeHandler.removeHandlersForRootLogger();
        SLF4JBridgeHandler.install();
        DeliveryLog deliveries = new DeliveryLog(Path.of(args[0]));
        CrashBarrier barrier = args.length >= 3 && args[1].equals("before-commit") ? CrashBarrier.at(Path.of(args[2]))
                : null;
        boolean hold = args.length >= 5 && args[1].equals("hold");
        String holdSuffix = hold ? args[2] : null;
        CrashBarrier holdBarrier = hold ? CrashBarrier.at(Path.of(args[3])) : null;
        Path release = hold ? Path.of(args[4]) : null;
        ReconciliationConsumer.Faults faults = new ReconciliationConsumer.Faults() {
            @Override
            public void beforeRecord(String consumer, ConsumerRecord<byte[], byte[]> record) {
            }

            @Override
            public void duringRecord(String consumer, ConsumerRecord<byte[], byte[]> record) {
                if (hold && new String(record.key(), StandardCharsets.UTF_8).endsWith(holdSuffix)) {
                    EventType type = List.of(EventType.values()).stream()
                            .filter(t -> t.topic().equals(record.topic())).findFirst().orElseThrow();
                    holdBarrier.arriveAndAwaitRelease("point=HELD_BEFORE_PROCESSING topic=" + record.topic()
                            + " partition=" + record.partition() + " offset=" + record.offset() + " event_id="
                            + EventCodec.parse(type, record.key(), record.value()).eventId(), release);
                }
            }

            @Override
            public void afterRecord(String consumer, ConsumerRecord<byte[], byte[]> record,
                                    NotificationProcessor.Result result) {
                String eventId = switch (result) {
                    case NotificationProcessor.Completed c -> c.eventId().toString();
                    case NotificationProcessor.AlreadyComplete a -> a.eventId().toString();
                    default -> "-";
                };
                deliveries.append(record.topic(), record.partition(), record.offset(), eventId,
                        result.getClass().getSimpleName());
            }

            @Override
            public void beforeCommit(String consumer, Map<TopicPartition, OffsetAndMetadata> offsets) {
                if (barrier != null && !offsets.isEmpty()) {
                    barrier.arrive("point=BEFORE_OFFSET_COMMIT consumer=" + consumer + " offsets=" + describe(offsets));
                }
            }
        };
        ReconciliationWorker.Config config;
        ReconciliationWorker worker;
        try {
            config = ReconciliationWorker.Config.fromEnvironment(System.getenv());
            LOG.info("starting crash-test reconciliation worker (barrier {}): {}",
                    barrier == null ? "none" : "before the first offset commit", config);
            worker = ReconciliationWorker.start(config, faults);
        } catch (RuntimeException e) {
            LOG.error("crash-test reconciliation worker did not start: {}", LogSafety.describe(e));
            System.exit(ReconciliationWorkerMain.EXIT_START_FAILED);
            return;
        }
        Runtime.getRuntime().addShutdownHook(Thread.ofPlatform().unstarted(() -> {
            try {
                worker.close();
            } catch (RuntimeException e) {
                LOG.error("crash-test reconciliation worker {} did not stop cleanly: {}", config.name(),
                        LogSafety.describe(e));
            }
        }));
        int status = ReconciliationWorkerMain.supervise(worker);
        if (status != 0) {
            System.exit(status);
        }
    }
}
