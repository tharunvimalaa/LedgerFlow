package dev.ledgerflow.worker.ops;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.ledgerflow.worker.ops.ConsumerLagMonitor.PartitionLag;
import java.time.Duration;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** The lag gauges are a backlog proxy and are never a healthy zero when the committed offsets cannot be trusted. */
class LagMetricsTest {

    private static final String T1 = "ledger.invoice.v1";
    private static final String T2 = "ledger.payment.v1";
    private OpsRuntime ops;

    @AfterEach
    void close() {
        if (ops != null) {
            ops.close();
        }
    }

    private LagMetrics metrics(Duration interval, Duration timeout) {
        ops = OpsRuntime.create("lag");
        return new LagMetrics(ops, interval, timeout);
    }

    private double value(String name, String topic) {
        String extra = topic == null ? "" : ",topic=\"" + topic + "\"";
        Matcher m = Pattern.compile("(?m)^" + name + "\\{component=\"lag\"" + extra + "\\} (\\S+)$").matcher(ops.scrape());
        assertTrue(m.find(), name + " missing in\n" + ops.scrape());
        return Double.parseDouble(m.group(1));
    }

    private static PartitionLag p(String topic, int n, long end, Long committed, String stamp, boolean halted) {
        return new PartitionLag(topic, n, "id-" + topic, 0, end, committed, stamp, halted);
    }

    @Test
    void aTrustedGroupReportsTheOffsetDistanceAsABacklogProxy() {
        LagMetrics m = metrics(Duration.ofSeconds(15), Duration.ofSeconds(5));
        m.succeeded(List.of(p(T1, 0, 10, 4L, "current", false), p(T1, 1, 5, 5L, "current", false),
                p(T2, 0, 7, null, null, false)), 1);
        assertEquals(6.0, value("ledgerflow_kafka_consumer_offset_distance", T1));
        assertEquals(7.0, value("ledgerflow_kafka_consumer_offset_distance", T2), "no commit: the whole log");
        assertEquals(0.0, value("ledgerflow_kafka_partitions_unverified", null));
        assertFalse(ops.scrape().contains("ledgerflow_kafka_consumer_lag_records"), "the old, misleading name is gone");
    }

    @Test
    void anOffsetRegressionIsUnknownNotAHealthyZero() {
        LagMetrics m = metrics(Duration.ofSeconds(15), Duration.ofSeconds(5));
        // Committed 50 against a log end of 3: the topic was recreated. A clamp would report distance 0.
        m.succeeded(List.of(p(T1, 0, 3, 50L, "current", false), p(T2, 0, 7, 7L, "current", false)), 1);
        assertTrue(Double.isNaN(value("ledgerflow_kafka_consumer_offset_distance", T1)));
        assertEquals(0.0, value("ledgerflow_kafka_consumer_offset_distance", T2), "the other topic is unaffected");
        assertEquals(1.0, value("ledgerflow_kafka_partitions_offset_regressed", null));
        assertEquals(1.0, value("ledgerflow_kafka_partitions_unverified", null));
    }

    @Test
    void anOutdatedUnstampedOrHaltedCommitIsUnknownNotAHealthyZero() {
        for (PartitionLag bad : List.of(p(T1, 0, 9, 9L, "other-incarnation", false), p(T1, 0, 9, 9L, "unstamped", false),
                p(T1, 0, 9, 9L, "current", true))) {
            if (ops != null) {
                ops.close();
            }
            LagMetrics m = metrics(Duration.ofSeconds(15), Duration.ofSeconds(5));
            m.succeeded(List.of(bad), 1);
            assertTrue(Double.isNaN(value("ledgerflow_kafka_consumer_offset_distance", T1)), bad.toString());
            assertEquals(1.0, value("ledgerflow_kafka_partitions_unverified", null), bad.toString());
        }
    }

    @Test
    void aFailedObservationBlanksEveryValueAndASuccessRestoresThem() {
        LagMetrics m = metrics(Duration.ofSeconds(15), Duration.ofSeconds(5));
        List<PartitionLag> ok = List.of(p(T1, 0, 10, 10L, "current", false));
        m.succeeded(ok, 1);
        assertEquals(0.0, value("ledgerflow_kafka_consumer_offset_distance", T1));
        m.failed("timeout", 1);
        assertTrue(Double.isNaN(value("ledgerflow_kafka_consumer_offset_distance", T1)));
        assertEquals(0.0, value("ledgerflow_kafka_lag_observation_up", null));
        m.succeeded(ok, 1);
        assertEquals(0.0, value("ledgerflow_kafka_consumer_offset_distance", T1));
        assertEquals(1.0, value("ledgerflow_kafka_lag_observation_up", null));
    }

    @Test
    void anObservationThatGrewOldBecomesUnknownAndTheProcessUnready() throws Exception {
        LagMetrics m = metrics(Duration.ofMillis(10), Duration.ofMillis(10));       // stale after 40 ms
        m.succeeded(List.of(p(T1, 0, 10, 10L, "current", false)), 1);
        assertEquals(0.0, value("ledgerflow_kafka_consumer_offset_distance", T1));
        assertTrue(ops.health().ready().items().stream().anyMatch(i -> i.name().equals("dependency:kafka")
                && i.state() == OpsHealth.State.UP));
        Thread.sleep(120);
        assertTrue(Double.isNaN(value("ledgerflow_kafka_consumer_offset_distance", T1)));
        assertTrue(ops.health().ready().items().stream().anyMatch(i -> i.name().equals("dependency:kafka")
                && i.state() == OpsHealth.State.STALE));
    }
}
