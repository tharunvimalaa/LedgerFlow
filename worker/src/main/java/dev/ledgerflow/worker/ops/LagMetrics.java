package dev.ledgerflow.worker.ops;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Prometheus view of {@link ConsumerLagMonitor}'s read-only observations (Stage 3D.0, ADR-0027). One observation is
 * four bounded admin calls over the two contract topics (16 partitions): it never joins the group, commits or writes.
 *
 * <p><b>Semantics.</b> {@code ledgerflow_kafka_consumer_offset_distance{topic}} is the log-end offset minus the group's
 * committed offset, summed over the topic's partitions. It is a <em>backlog proxy</em>, not a count of unprocessed
 * records: offsets are not records (a transaction marker or an aborted batch occupies offsets, though the log end is
 * read-committed), a record handled but not yet committed still counts, and a partition with no commit counts its
 * whole log. Use it for "is the group keeping up", never for "how many notifications are left"; PostgreSQL decides
 * what is unprocessed.
 *
 * <p><b>Never a healthy zero by accident.</b> The distance of a partition is only meaningful if its committed offset
 * is trustworthy. If any partition of a topic has a committed offset that is beyond the log end (an offset regression:
 * the topic was recreated or truncated), is stamped with another topic incarnation, carries no stamp, or is halted
 * (ADR-0017), the topic's distance is {@code NaN} (unknown), not 0: a clamped 0 there would look like a healthy,
 * caught-up group. {@code partitions_unverified} counts those partitions and {@code partitions_offset_regressed} the
 * regressions.
 *
 * <p><b>Honesty.</b> Values are reported only while the latest attempt succeeded and the observation is fresh
 * (younger than {@code staleAfter}). Once an attempt fails, or none has succeeded, they are {@code NaN}, not zero and
 * not the old number; {@code observation_up} says whether the latest attempt worked and {@code observation_age_seconds}
 * how old the data is.
 */
final class LagMetrics {

    private record Observation(List<ConsumerLagMonitor.PartitionLag> partitions, long atNanos) {
    }

    private final AtomicReference<Observation> last = new AtomicReference<>();
    private volatile double lastAttemptOk = Double.NaN;
    private final Duration staleAfter;
    private final Timer ok;
    private final Timer failed;
    private final OpsHealth.Dependency kafka;

    LagMetrics(OpsRuntime ops, Duration interval, Duration timeout) {
        this.staleAfter = interval.multipliedBy(3).plus(timeout);
        this.kafka = ops.health().dependency("kafka", staleAfter);
        this.ok = ops.timer("ledgerflow.kafka.lag.observation.seconds", io.micrometer.core.instrument.Tags.of("outcome", "success"),
                "Duration of one lag observation (four admin calls)");
        this.failed = ops.timer("ledgerflow.kafka.lag.observation.seconds", io.micrometer.core.instrument.Tags.of("outcome", "failure"),
                "Duration of one lag observation (four admin calls)");
        var r = ops.registry();
        for (String topic : ConsumerLagMonitor.TOPICS) {
            Gauge.builder("ledgerflow.kafka.consumer.offset.distance", () -> fresh(ps -> {
                        var mine = ps.stream().filter(p -> p.topic().equals(topic)).toList();
                        return mine.stream().anyMatch(LagMetrics::unverified) ? Double.NaN
                                : mine.stream().mapToLong(ConsumerLagMonitor.PartitionLag::lag).sum();
                    }))
                    .tag("topic", topic)
                    .description("Backlog PROXY: log-end offset minus committed offset over the topic's partitions (not a record count). "
                            + "NaN when unknown, stale, or any partition's committed offset is untrustworthy")
                    .register(r);
            Gauge.builder("ledgerflow.kafka.log.end.offset", () -> fresh(ps -> ps.stream()
                            .filter(p -> p.topic().equals(topic)).mapToLong(ConsumerLagMonitor.PartitionLag::end).sum()))
                    .tag("topic", topic).description("Sum of the topic's partition log-end offsets (records ever published, read-committed)")
                    .register(r);
        }
        Gauge.builder("ledgerflow.kafka.partitions.without.commit", () -> fresh(ps -> ps.stream().filter(p -> p.committed() == null && !p.empty()).count()))
                .description("Non-empty partitions the group has never committed; NaN when unknown").register(r);
        Gauge.builder("ledgerflow.kafka.partitions.unverified", () -> fresh(ps -> ps.stream().filter(LagMetrics::unverified).count()))
                .description("Partitions whose committed offset cannot be trusted (beyond the log end, other or no stamp, halted); NaN when unknown").register(r);
        Gauge.builder("ledgerflow.kafka.partitions.offset.regressed", () -> fresh(ps -> ps.stream().filter(LagMetrics::regressed).count()))
                .description("Partitions whose committed offset is beyond the log end (topic recreated or truncated); NaN when unknown").register(r);
        Gauge.builder("ledgerflow.kafka.partitions.halted", () -> fresh(ps -> ps.stream().filter(ConsumerLagMonitor.PartitionLag::halted).count()))
                .description("Partitions halted by an offset regression (ADR-0017): needs an operator; NaN when unknown").register(r);
        Gauge.builder("ledgerflow.kafka.partitions.stamp.not.current", () -> fresh(ps -> ps.stream()
                        .filter(p -> p.committed() != null && !"current".equals(p.stamp())).count()))
                .description("Partitions whose committed offset is not stamped with the current topic incarnation; NaN when unknown").register(r);
        Gauge.builder("ledgerflow.kafka.lag.observation.up", () -> lastAttemptOk)
                .description("1 if the latest lag observation succeeded, 0 if it failed, NaN before the first").register(r);
        Gauge.builder("ledgerflow.kafka.lag.observation.age.seconds", () -> {
            Observation o = last.get();
            return o == null ? Double.NaN : Math.max(0, System.nanoTime() - o.atNanos()) / 1e9;
        }).description("Seconds since the last successful observation; NaN if there never was one").register(r);
    }

    /** The committed offset is beyond the log end: the topic is not the one the group committed against. */
    static boolean regressed(ConsumerLagMonitor.PartitionLag p) {
        return p.committed() != null && p.committed() > p.end();
    }

    /** A committed offset exists but cannot be taken at face value. */
    static boolean unverified(ConsumerLagMonitor.PartitionLag p) {
        return p.committed() != null && (regressed(p) || !"current".equals(p.stamp()) || p.halted());
    }

    private double fresh(java.util.function.ToDoubleFunction<List<ConsumerLagMonitor.PartitionLag>> value) {
        Observation o = last.get();
        // Unknown as soon as the latest attempt failed (the old value may no longer be true), and when too old.
        if (lastAttemptOk != 1 || o == null || System.nanoTime() - o.atNanos() > staleAfter.toNanos()) {
            return Double.NaN;
        }
        return value.applyAsDouble(o.partitions());
    }

    void succeeded(List<ConsumerLagMonitor.PartitionLag> partitions, long nanos) {
        ok.record(nanos, TimeUnit.NANOSECONDS);
        last.set(new Observation(List.copyOf(partitions), System.nanoTime()));
        lastAttemptOk = 1;
        kafka.up();
    }

    void failed(String category, long nanos) {
        failed.record(nanos, TimeUnit.NANOSECONDS);
        lastAttemptOk = 0;
        kafka.down(category);
    }
}
