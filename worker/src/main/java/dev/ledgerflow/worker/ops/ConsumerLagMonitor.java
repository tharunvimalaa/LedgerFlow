package dev.ledgerflow.worker.ops;

import dev.ledgerflow.events.EventType;
import dev.ledgerflow.events.LedgerTopics;
import dev.ledgerflow.worker.outbox.LogSafety;
import dev.ledgerflow.worker.reconciliation.CommitStamps;
import java.io.PrintStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsOptions;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;

/**
 * A read-only observer of one consumer group's progress (Stage 2H.0, ADR-0023), for LedgerBench. Every
 * {@code interval} it reads, with the Kafka admin API, the group's committed offset and the log-end offset of every
 * partition of the two contract topics, and prints one JSON line to standard output:
 *
 * <pre>{"t_epoch_ms":..., "group":"...", "end_total":..., "committed_total":..., "lag_total":...,
 *  "partitions_without_commit":..., "partitions_empty":..., "stamps_not_current":..., "halted_partitions":...,
 *  "topic_ids":{"ledger.invoice.v1":"...", ...},
 *  "partitions":[{"topic":"...","partition":0,"topic_id":"...","start":0,"end":12,"committed":12,"lag":0,
 *                 "empty":false,"stamp":"current","halted":false}, ...]}</pre>
 *
 * <p>{@code topic_id} is the topic's current id ({@code describeTopics}). {@code start} is the log-start offset;
 * a partition is {@code empty} when it has no readable record (start = end), and then needs no committed offset.
 * {@code stamp} describes the committed offset's metadata, parsed by the consumer's own {@link CommitStamps}:
 * {@code current} (names the current topic id), {@code other-incarnation}, {@code unstamped}, or null when nothing is
 * committed. {@code halted} is true when the stamp carries the consumer's halt marker (ADR-0017 section 7).
 *
 * or, if a read failed, {@code {"t_epoch_ms":..., "group":"...", "error":"<one redacted line>"}} and carries on.
 *
 * <p>It never joins the group, never commits, never produces and never creates anything: it uses only
 * {@code describeTopics}, {@code listConsumerGroupOffsets} and {@code listOffsets} (log start, read-committed log end). A partition with no committed
 * offset counts its whole log as lag. Configuration, from the environment:
 * {@code LEDGERFLOW_KAFKA_BOOTSTRAP} and {@code LEDGERFLOW_LAG_GROUP} (both required: there is deliberately no default,
 * so it can only observe what it was pointed at), {@code LEDGERFLOW_LAG_INTERVAL_MS} (default 2000, 200 to 60000),
 * {@code LEDGERFLOW_LAG_TIMEOUT_MS} (default 5000, per admin call). Runs until SIGTERM; exit 1 if the configuration
 * is invalid.
 *
 * <p>Started like the other worker-jar tools:
 * <pre>java -cp ledgerflow-worker.jar -Dloader.main=dev.ledgerflow.worker.ops.ConsumerLagMonitor \
 *      org.springframework.boot.loader.launch.PropertiesLauncher</pre>
 */
public final class ConsumerLagMonitor {

    static final Pattern GROUP = Pattern.compile("^[a-z0-9][a-z0-9._-]{0,127}$");
    static final List<String> TOPICS = List.of(EventType.INVOICE_CREATED.topic(), EventType.PAYMENT_RECEIVED.topic());

    /** Validated configuration. */
    public record Config(String bootstrap, String group, Duration interval, Duration timeout) {
        public Config {
            Objects.requireNonNull(bootstrap, "bootstrap");
            Objects.requireNonNull(group, "group");
            if (bootstrap.isBlank()) {
                throw new IllegalArgumentException("LEDGERFLOW_KAFKA_BOOTSTRAP is required");
            }
            if (!GROUP.matcher(group).matches()) {
                throw new IllegalArgumentException("LEDGERFLOW_LAG_GROUP must match " + GROUP.pattern());
            }
            between("interval", interval, Duration.ofMillis(200), Duration.ofMinutes(1));
            between("timeout", timeout, Duration.ofMillis(200), Duration.ofMinutes(1));
        }

        static Config fromEnvironment(Map<String, String> env) {
            String bootstrap = env.get("LEDGERFLOW_KAFKA_BOOTSTRAP");
            String group = env.get("LEDGERFLOW_LAG_GROUP");
            if (bootstrap == null || group == null) {
                throw new IllegalArgumentException("LEDGERFLOW_KAFKA_BOOTSTRAP and LEDGERFLOW_LAG_GROUP are required");
            }
            return new Config(bootstrap, group, millis(env, "LEDGERFLOW_LAG_INTERVAL_MS", 2000),
                    millis(env, "LEDGERFLOW_LAG_TIMEOUT_MS", 5000));
        }

        private static Duration millis(Map<String, String> env, String name, long fallback) {
            String v = env.get(name);
            try {
                return Duration.ofMillis(v == null ? fallback : Long.parseLong(v.trim()));
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException(name + " must be a whole number of milliseconds");
            }
        }

        private static void between(String name, Duration d, Duration min, Duration max) {
            Objects.requireNonNull(d, name);
            if (d.compareTo(min) < 0 || d.compareTo(max) > 0) {
                throw new IllegalArgumentException(name + " must be between " + min + " and " + max);
            }
        }
    }

    /**
     * One partition's offsets and identity; {@code committed} and {@code stamp} are null when the group has no offset
     * for it.
     */
    record PartitionLag(String topic, int partition, String topicId, long start, long end, Long committed,
                        String stamp, boolean halted) {
        static PartitionLag of(String topic, int partition, String topicId, long start, long end,
                               OffsetAndMetadata committed) {
            if (committed == null) {
                return new PartitionLag(topic, partition, topicId, start, end, null, null, false);
            }
            Optional<CommitStamps.Stamp> st = CommitStamps.parse(committed.metadata());
            String kind = st.isEmpty() ? "unstamped" : st.get().topicId().equals(topicId) ? "current" : "other-incarnation";
            return new PartitionLag(topic, partition, topicId, start, end, committed.offset(), kind,
                    st.map(CommitStamps.Stamp::halted).orElse(false));
        }

        boolean empty() {
            return start >= end;
        }

        long lag() {
            return committed == null ? end - start : Math.max(0, end - committed);
        }
    }

    private ConsumerLagMonitor() {
    }

    public static void main(String[] args) throws InterruptedException {
        Config config;
        try {
            config = Config.fromEnvironment(System.getenv());
        } catch (IllegalArgumentException e) {
            System.err.println("consumer lag monitor did not start: " + e.getMessage());
            System.exit(1);
            return;
        }
        Map<String, Object> props = new HashMap<>();
        props.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, config.bootstrap());
        props.put(CommonClientConfigs.CLIENT_ID_CONFIG, "ledgerflow-lag-monitor");
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) config.timeout().toMillis());
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, (int) config.timeout().toMillis());
        // Exporter mode (Stage 3D.0): with LEDGERFLOW_OPS_PORT the same observations are served as Prometheus metrics
        // and nothing is printed; without it, the original JSON lines (LedgerBench) are unchanged.
        OpsRuntime ops = OpsRuntime.fromEnvironment("kafka-lag-monitor", System.getenv());
        boolean exporter = ops.port() > 0;
        try (Admin admin = Admin.create(props)) {
            Thread main = Thread.currentThread();
            Runtime.getRuntime().addShutdownHook(Thread.ofPlatform().unstarted(() -> {
                main.interrupt();
                try {
                    main.join(config.timeout().toMillis() + 1000);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            }));
            if (exporter) {
                org.slf4j.LoggerFactory.getLogger(ConsumerLagMonitor.class)
                        .info("consumer lag exporter started for group {}", config.group());
                runExporter(admin, config, ops);
                ops.health().stopping();
                org.slf4j.LoggerFactory.getLogger(ConsumerLagMonitor.class).info("consumer lag exporter stopped");
            } else {
                run(admin, config, System.out);
            }
        } finally {
            ops.close();
        }
    }

    /** Observes until interrupted, feeding {@link LagMetrics}. Never throws for a Kafka failure. */
    static void runExporter(Admin admin, Config config, OpsRuntime ops) {
        LagMetrics metrics = new LagMetrics(ops, config.interval(), config.timeout());
        // One observation is four admin calls, each bounded by the timeout: a silence beyond that is a hang.
        OpsHealth.Loop loop = ops.loop("lag-observer", config.interval().plus(config.timeout().multipliedBy(5)).plus(OpsGrace.get()));
        ops.health().started();
        while (!Thread.currentThread().isInterrupted()) {
            loop.beat();
            long started = System.nanoTime();
            try {
                metrics.succeeded(sample(admin, config), System.nanoTime() - started);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                metrics.failed(OpsRuntime.classify(e), System.nanoTime() - started);
            }
            long sleep = config.interval().toNanos() - (System.nanoTime() - started);
            try {
                if (sleep > 0) {
                    TimeUnit.NANOSECONDS.sleep(sleep);
                }
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    /** Samples until interrupted. */
    static void run(Admin admin, Config config, PrintStream out) {
        while (!Thread.currentThread().isInterrupted()) {
            long started = System.nanoTime();
            out.println(sampleLine(admin, config));
            out.flush();
            long sleep = config.interval().toNanos() - (System.nanoTime() - started);
            try {
                if (sleep > 0) {
                    TimeUnit.NANOSECONDS.sleep(sleep);
                }
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    /** One JSON line: the offsets now, or the error. Never throws for a Kafka failure. */
    static String sampleLine(Admin admin, Config config) {
        long now = System.currentTimeMillis();
        try {
            return toJson(now, config.group(), sample(admin, config));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return errorJson(now, config.group(), "interrupted");
        } catch (Exception e) {
            return errorJson(now, config.group(), LogSafety.describe(e));
        }
    }

    static List<PartitionLag> sample(Admin admin, Config config) throws Exception {
        long timeout = config.timeout().toMillis();
        List<TopicPartition> order = new ArrayList<>();
        Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
        Map<TopicPartition, OffsetSpec> earliest = new HashMap<>();
        for (String topic : TOPICS) {
            for (int p = 0; p < LedgerTopics.PARTITIONS; p++) {
                TopicPartition tp = new TopicPartition(topic, p);
                order.add(tp);
                latest.put(tp, OffsetSpec.latest());
                earliest.put(tp, OffsetSpec.earliest());
            }
        }
        Map<String, TopicDescription> topics = admin.describeTopics(TOPICS).allTopicNames()
                .get(timeout, TimeUnit.MILLISECONDS);
        var ends = admin.listOffsets(latest, new ListOffsetsOptions(IsolationLevel.READ_COMMITTED).timeoutMs((int) timeout))
                .all().get(timeout, TimeUnit.MILLISECONDS);
        var starts = admin.listOffsets(earliest, new ListOffsetsOptions(IsolationLevel.READ_COMMITTED).timeoutMs((int) timeout))
                .all().get(timeout, TimeUnit.MILLISECONDS);
        Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(config.group(),
                        new ListConsumerGroupOffsetsOptions().timeoutMs((int) timeout))
                .partitionsToOffsetAndMetadata().get(timeout, TimeUnit.MILLISECONDS);
        List<PartitionLag> out = new ArrayList<>();
        for (TopicPartition tp : order) {
            OffsetAndMetadata c = committed.get(tp);
            out.add(PartitionLag.of(tp.topic(), tp.partition(), CommitStamps.topicId(topics.get(tp.topic()).topicId()),
                    starts.get(tp).offset(), ends.get(tp).offset(), c));
        }
        return out;
    }

    static String toJson(long epochMillis, String group, List<PartitionLag> partitions) {
        long end = 0;
        long done = 0;
        long lag = 0;
        int without = 0;
        int empty = 0;
        int notCurrent = 0;
        int halted = 0;
        Map<String, String> ids = new java.util.LinkedHashMap<>();
        StringBuilder parts = new StringBuilder();
        for (PartitionLag p : partitions) {
            ids.putIfAbsent(p.topic(), p.topicId());
            empty += p.empty() ? 1 : 0;
            notCurrent += p.committed() != null && !"current".equals(p.stamp()) ? 1 : 0;
            halted += p.halted() ? 1 : 0;
            end = Math.addExact(end, p.end());
            lag = Math.addExact(lag, p.lag());
            if (p.committed() == null) {
                without++;
            } else {
                done = Math.addExact(done, p.committed());
            }
            if (!parts.isEmpty()) {
                parts.append(',');
            }
            parts.append("{\"topic\":\"").append(p.topic()).append("\",\"partition\":").append(p.partition())
                    .append(",\"topic_id\":\"").append(p.topicId()).append("\",\"start\":").append(p.start())
                    .append(",\"end\":").append(p.end()).append(",\"committed\":")
                    .append(p.committed() == null ? "null" : p.committed().toString()).append(",\"lag\":")
                    .append(p.lag()).append(",\"empty\":").append(p.empty()).append(",\"stamp\":")
                    .append(p.stamp() == null ? "null" : "\"" + p.stamp() + "\"").append(",\"halted\":")
                    .append(p.halted()).append('}');
        }
        StringBuilder topicIds = new StringBuilder();
        ids.forEach((t, id) -> topicIds.append(topicIds.isEmpty() ? "" : ",").append('"').append(t).append("\":\"")
                .append(id).append('"'));
        return "{\"t_epoch_ms\":" + epochMillis + ",\"group\":\"" + group + "\",\"end_total\":" + end
                + ",\"committed_total\":" + done + ",\"lag_total\":" + lag + ",\"partitions_without_commit\":" + without
                + ",\"partitions_empty\":" + empty + ",\"stamps_not_current\":" + notCurrent
                + ",\"halted_partitions\":" + halted + ",\"topic_ids\":{" + topicIds + "},\"partitions\":[" + parts + "]}";
    }

    static String errorJson(long epochMillis, String group, String error) {
        StringBuilder safe = new StringBuilder();
        for (char ch : error.toCharArray()) {
            safe.append(ch >= ' ' && ch <= '~' && ch != '"' && ch != '\\' ? ch : '?');
        }
        return "{\"t_epoch_ms\":" + epochMillis + ",\"group\":\"" + group + "\",\"error\":\"" + safe + "\"}";
    }
}
