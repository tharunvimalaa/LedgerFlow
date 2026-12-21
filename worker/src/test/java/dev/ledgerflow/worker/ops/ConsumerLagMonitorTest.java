package dev.ledgerflow.worker.ops;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import dev.ledgerflow.worker.reconciliation.CommitStamps;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.junit.jupiter.api.Test;

class ConsumerLagMonitorTest {

    private static final String INV = "ledger.invoice.v1";
    private static final String PAY = "ledger.payment.v1";
    private static final UUID INV_ID = UUID.fromString("00000000-0000-0000-0000-00000000000a");
    private static final UUID OLD_ID = UUID.fromString("00000000-0000-0000-0000-0000000000ff");

    private static ConsumerLagMonitor.PartitionLag row(String topic, int p, long start, long end, Long committed,
                                                       String metadata) {
        return ConsumerLagMonitor.PartitionLag.of(topic, p, INV_ID.toString(), start, end,
                committed == null ? null : new OffsetAndMetadata(committed, metadata));
    }

    @Test
    void lagIsTheDistanceToTheLogEndAndAPartitionWithoutACommitCountsItsReadableLog() {
        String line = ConsumerLagMonitor.toJson(1000L, "ledgerflow.bench.x", List.of(
                row(INV, 0, 0, 10, 7L, CommitStamps.working(INV_ID)),
                row(INV, 1, 0, 4, null, null),
                row(PAY, 0, 0, 5, 5L, CommitStamps.working(INV_ID))));
        assertThat(line).startsWith("{\"t_epoch_ms\":1000,\"group\":\"ledgerflow.bench.x\",\"end_total\":19,"
                + "\"committed_total\":12,\"lag_total\":7,\"partitions_without_commit\":1,\"partitions_empty\":0,"
                + "\"stamps_not_current\":0,\"halted_partitions\":0,\"topic_ids\":{");
        assertThat(line).contains("{\"topic\":\"ledger.invoice.v1\",\"partition\":1,\"topic_id\":\"" + INV_ID
                + "\",\"start\":0,\"end\":4,\"committed\":null,\"lag\":4,\"empty\":false,\"stamp\":null,\"halted\":false}");
    }

    @Test
    void theCommittedStampIsClassifiedWithTheConsumersOwnParser() {
        assertThat(row(INV, 0, 0, 3, 3L, CommitStamps.working(INV_ID)).stamp()).isEqualTo("current");
        assertThat(row(INV, 0, 0, 3, 3L, CommitStamps.working(OLD_ID)).stamp()).isEqualTo("other-incarnation");
        assertThat(row(INV, 0, 0, 3, 3L, "").stamp()).isEqualTo("unstamped");
        assertThat(row(INV, 0, 0, 3, 3L, null).stamp()).isEqualTo("unstamped");
        ConsumerLagMonitor.PartitionLag halted = row(INV, 0, 0, 3, 3L, CommitStamps.halted(INV_ID));
        assertThat(halted.stamp()).isEqualTo("current");
        assertThat(halted.halted()).isTrue();
        String line = ConsumerLagMonitor.toJson(1L, "g", List.of(halted, row(INV, 1, 0, 3, 3L, CommitStamps.working(OLD_ID))));
        assertThat(line).contains("\"stamps_not_current\":1,\"halted_partitions\":1");
    }

    @Test
    void aKafkaTopicIdIsComparedInTheConsumersStampForm() {
        org.apache.kafka.common.Uuid kafka = new org.apache.kafka.common.Uuid(INV_ID.getMostSignificantBits(),
                INV_ID.getLeastSignificantBits());
        assertThat(CommitStamps.topicId(kafka)).isEqualTo(INV_ID.toString()).isNotEqualTo(kafka.toString());
        assertThat(CommitStamps.parse(CommitStamps.working(INV_ID)).orElseThrow().topicId())
                .isEqualTo(CommitStamps.topicId(kafka));
    }

    @Test
    void anEmptyPartitionHasNoLagWithOrWithoutACommit() {
        ConsumerLagMonitor.PartitionLag never = row(PAY, 3, 0, 0, null, null);
        ConsumerLagMonitor.PartitionLag truncated = row(PAY, 4, 7, 7, null, null);
        assertThat(never.empty()).isTrue();
        assertThat(never.lag()).isZero();
        assertThat(truncated.empty()).isTrue();
        assertThat(truncated.lag()).isZero();
        assertThat(row(PAY, 5, 2, 9, null, null).lag()).isEqualTo(7);
        assertThat(ConsumerLagMonitor.toJson(1L, "g", List.of(never, truncated))).contains("\"partitions_empty\":2");
    }

    @Test
    void anErrorLineIsPrintableAsciiAndCannotBreakTheJson() {
        String line = ConsumerLagMonitor.errorJson(5L, "g", "bad \"quote\" \\ and\nnewline \u0001 é");
        assertThat(line).isEqualTo("{\"t_epoch_ms\":5,\"group\":\"g\",\"error\":\"bad ?quote? ? and?newline ? ?\"}");
    }

    @Test
    void theConfigurationHasNoDefaultTargetAndIsBounded() {
        assertThatThrownBy(() -> ConsumerLagMonitor.Config.fromEnvironment(Map.of("LEDGERFLOW_LAG_GROUP", "g")))
                .hasMessageContaining("required");
        assertThatThrownBy(() -> ConsumerLagMonitor.Config.fromEnvironment(Map.of("LEDGERFLOW_KAFKA_BOOTSTRAP", "x:1")))
                .hasMessageContaining("required");
        assertThatThrownBy(() -> ConsumerLagMonitor.Config.fromEnvironment(Map.of("LEDGERFLOW_KAFKA_BOOTSTRAP", "x:1",
                "LEDGERFLOW_LAG_GROUP", "Bad Group"))).hasMessageContaining("must match");
        assertThatThrownBy(() -> ConsumerLagMonitor.Config.fromEnvironment(Map.of("LEDGERFLOW_KAFKA_BOOTSTRAP", "x:1",
                "LEDGERFLOW_LAG_GROUP", "g", "LEDGERFLOW_LAG_INTERVAL_MS", "10"))).hasMessageContaining("interval");
        ConsumerLagMonitor.Config c = ConsumerLagMonitor.Config.fromEnvironment(Map.of(
                "LEDGERFLOW_KAFKA_BOOTSTRAP", "127.0.0.1:1", "LEDGERFLOW_LAG_GROUP", "ledgerflow.bench.r1"));
        assertThat(c.interval()).isEqualTo(Duration.ofSeconds(2));
        assertThat(c.timeout()).isEqualTo(Duration.ofSeconds(5));
    }
}
