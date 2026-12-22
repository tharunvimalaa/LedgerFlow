package dev.ledgerflow.api.ops;

import dev.ledgerflow.persistence.OperationalState;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Samples {@link OperationalState} on a fixed schedule, from one daemon thread, and publishes the last observation as
 * gauges (Stage 3D.0, ADR-0027). A Prometheus scrape reads memory only, so scraping adds no database work: the database
 * is read by one capped, time-limited transaction every {@code ledgerflow.ops.observe-interval} (default 15 s),
 * however often the endpoint is read. How much that costs under a large backlog has not been measured; the observer's
 * own duration is exported ({@code ledgerflow_pipeline_observation_seconds}) so it can be.
 *
 * <p>Honesty. Values are reported only while the latest attempt succeeded and the observation is younger than three
 * intervals; after a failed attempt, or before the first success, they are {@code NaN} (unknown), never zero and never
 * the stale number.
 * {@code ledgerflow_pipeline_observation_up} is 1 if the latest attempt succeeded and 0 if it failed;
 * {@code ledgerflow_pipeline_observation_age_seconds} is how old the last good observation is. A failure to observe
 * never affects request handling: it is logged once per streak (a fixed category, not the message) and retried.
 *
 * <p>Several API replicas would each sample, which multiplies that cost; the values describe the shared
 * database, so take {@code max}, not {@code sum}, across replicas.
 */
@Component
public class PipelineObserver {

    private static final Logger log = LoggerFactory.getLogger(PipelineObserver.class);

    private record Sample(OperationalState.Observation value, long atNanos) {
    }

    private final OperationalState state;
    private final MeterRegistry registry;
    private final Duration interval;
    private final AtomicReference<Sample> last = new AtomicReference<>();
    private volatile double up = Double.NaN;
    private volatile Thread thread;
    private volatile Timer timer;

    public PipelineObserver(OperationalState state, MeterRegistry registry,
                            @Value("${ledgerflow.ops.observe-interval:15s}") Duration interval) {
        this.state = state;
        this.registry = registry;
        if (interval.compareTo(Duration.ofSeconds(1)) < 0 || interval.compareTo(Duration.ofMinutes(10)) > 0) {
            throw new IllegalArgumentException("ledgerflow.ops.observe-interval must be between 1s and 10m");
        }
        this.interval = interval;
    }

    @PostConstruct
    void start() {
        Gauge.builder("ledgerflow.outbox.pending.rows", () -> fresh(o -> o.outboxPending()))
                .description("Outbox rows waiting to be published, counted up to a cap of 10000 (see the capped gauge); NaN when unknown")
                .register(registry);
        Gauge.builder("ledgerflow.outbox.pending.capped", () -> fresh(o -> o.outboxPendingCapped() ? 1 : 0))
                .description("1 if the pending count stopped at its cap, so the true backlog is at least that; NaN when unknown")
                .register(registry);
        Gauge.builder("ledgerflow.outbox.oldest.due.seconds", () -> fresh(o -> o.outboxDueSeconds()))
                .description("Seconds since the earliest pending outbox row became due, 0 if none is due. Measured from the writing "
                        + "transaction's START time, so it over-states by that transaction's duration: not commit or delivery latency")
                .register(registry);
        for (String status : new String[]{"scheduled", "leased", "manual_review"}) {
            Gauge.builder("ledgerflow.recovery.state.rows", () -> fresh(o -> switch (status) {
                        case "scheduled" -> o.recoveryScheduled();
                        case "leased" -> o.recoveryLeased();
                        default -> o.recoveryManualReview();
                    })).tag("status", status)
                    .description("Parked notifications by unresolved recovery state, counted up to a cap of 10000 (see the capped "
                            + "gauge); manual_review needs an operator; NaN when unknown")
                    .register(registry);
            Gauge.builder("ledgerflow.recovery.state.capped", () -> fresh(o -> (switch (status) {
                        case "scheduled" -> o.recoveryScheduledCapped();
                        case "leased" -> o.recoveryLeasedCapped();
                        default -> o.recoveryManualReviewCapped();
                    }) ? 1 : 0)).tag("status", status)
                    .description("1 if that count stopped at its cap, so the true number is at least the cap; NaN when unknown")
                    .register(registry);
        }
        timer = Timer.builder("ledgerflow.pipeline.observation.seconds")
                .description("Duration of one database observation: measured, so its cost can be seen rather than assumed")
                .serviceLevelObjectives(Duration.ofMillis(5), Duration.ofMillis(25), Duration.ofMillis(100),
                        Duration.ofMillis(500), Duration.ofSeconds(2))
                .register(registry);
        Gauge.builder("ledgerflow.pipeline.observation.up", () -> up)
                .description("1 if the latest database observation succeeded, 0 if it failed, NaN before the first").register(registry);
        Gauge.builder("ledgerflow.pipeline.observation.age.seconds", () -> {
            Sample s = last.get();
            return s == null ? Double.NaN : Math.max(0, System.nanoTime() - s.atNanos()) / 1e9;
        }).description("Seconds since the last successful observation; NaN if there never was one").register(registry);
        thread = Thread.ofPlatform().daemon().name("pipeline-observer").start(this::loop);
    }

    private double fresh(java.util.function.ToDoubleFunction<OperationalState.Observation> f) {
        Sample s = last.get();
        // Unknown as soon as the latest attempt failed (the old value may no longer be true), and when too old.
        if (up != 1 || s == null || System.nanoTime() - s.atNanos() > interval.multipliedBy(3).toNanos()) {
            return Double.NaN;
        }
        return f.applyAsDouble(s.value());
    }

    private void loop() {
        boolean failing = false;
        while (!Thread.currentThread().isInterrupted()) {
            try {
                long started = System.nanoTime();
                OperationalState.Observation observed = state.observe();
                timer.record(System.nanoTime() - started, java.util.concurrent.TimeUnit.NANOSECONDS);
                last.set(new Sample(observed, System.nanoTime()));
                up = 1;
                if (failing) {
                    log.info("pipeline observation recovered");
                    failing = false;
                }
            } catch (RuntimeException e) {
                up = 0;
                if (!failing) {
                    log.warn("pipeline observation failed ({}); retrying every {}", e.getClass().getSimpleName(), interval);
                    failing = true;
                }
            }
            try {
                Thread.sleep(interval.toMillis());
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    @PreDestroy
    void stop() {
        Thread t = thread;
        if (t != null) {
            t.interrupt();
        }
    }
}
