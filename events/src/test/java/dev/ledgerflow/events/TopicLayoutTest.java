package dev.ledgerflow.events;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;
import org.junit.jupiter.api.Test;

/** The replication check is pure, so a layout no single local broker could produce is still testable. */
class TopicLayoutTest {

    private static final Node N1 = new Node(1, "h", 1);
    private static final Node N2 = new Node(2, "h", 2);

    private static TopicDescription topic(int partitions, int oddPartition, List<Node> oddReplicas) {
        List<TopicPartitionInfo> infos = new ArrayList<>();
        for (int p = 0; p < partitions; p++) {
            List<Node> replicas = p == oddPartition ? oddReplicas : List.of(N1);
            infos.add(new TopicPartitionInfo(p, N1, replicas, List.of(N1)));
        }
        return new TopicDescription("t", false, infos);
    }

    @Test
    void acceptsTheContractLayout() {
        assertThatCode(() -> TopicProvisioner.checkLayout(topic(LedgerTopics.PARTITIONS, -1, List.of()))).doesNotThrowAnyException();
    }

    @Test
    void rejectsAReplicationFactorThatDiffersOnAnySinglePartition() {
        for (int odd : new int[] {0, 3, LedgerTopics.PARTITIONS - 1}) {
            assertThatThrownBy(() -> TopicProvisioner.checkLayout(topic(LedgerTopics.PARTITIONS, odd, List.of(N1, N2))))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("partition " + odd).hasMessageContaining("2 replicas");
        }
        assertThatThrownBy(() -> TopicProvisioner.checkLayout(topic(LedgerTopics.PARTITIONS, 5, List.of())))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("0 replicas");
    }

    @Test
    void rejectsAWrongPartitionCount() {
        assertThatThrownBy(() -> TopicProvisioner.checkLayout(topic(3, -1, List.of())))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("3 partitions");
    }
}
