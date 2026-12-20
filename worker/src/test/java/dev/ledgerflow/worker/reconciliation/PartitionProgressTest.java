package dev.ledgerflow.worker.reconciliation;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.OptionalLong;
import java.util.UUID;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

/** The watermark, start and halt rules of one ownership period (ADR-0017), without Kafka. */
class PartitionProgressTest {

    private final PartitionProgress p = new PartitionProgress(new TopicPartition("ledger.payment.v1", 0), 1);
    private final UUID id = UUID.randomUUID();

    private void establish(long start) {
        p.identityVerified(id);
        p.started(start);
    }

    @Test
    void theWatermarkIsTheContiguousHandledPrefixAndSkipsGapsButNeverAFailedRecord() {
        establish(10);
        assertThat(p.pendingCommit()).as("where the ownership starts is not new").isEmpty();
        p.handled(10);
        p.handled(12);                                           // 11 is a gap
        assertThat(p.pendingCommit()).isEqualTo(OptionalLong.of(13));
        assertThat(p.failed(15)).isEqualTo(1);
        assertThat(p.failed(15)).isEqualTo(2);
        p.advanceTo(40);                                         // even if a position ran past the failed record
        assertThat(p.handled()).as("capped at the failed record").isEqualTo(15);
        p.handled(15);
        assertThat(p.retry()).isNull();
        p.advanceTo(40);
        assertThat(p.handled()).isEqualTo(40);
        assertThatThrownBy(() -> p.handled(39)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void anOwnershipOfOnlySkippedOffsetsCommitsFromItsVerifiedStartAndCommittedOffsetsNeverGoDown() {
        p.advanceTo(7);
        assertThat(p.handled()).as("nothing advances before the start is established").isEqualTo(-1);
        assertThat(p.pendingCommit()).isEmpty();
        establish(4);                                            // e.g. the trusted committed offset
        p.advanceTo(7);                                          // 4, 5, 6: markers only, no record delivered
        assertThat(p.pendingCommit()).as("the first position is progress, not the start").isEqualTo(OptionalLong.of(7));
        p.committed(7);
        p.committed(5);
        assertThat(p.lastCommitted()).isEqualTo(7);
        assertThat(p.pendingCommit()).isEmpty();
        assertThatThrownBy(() -> p.started(0)).as("the start is set once").isInstanceOf(IllegalStateException.class);
    }

    @Test
    void aFailedCommitStaysPendingUntilItsBackoffHasPassed() {
        establish(0);
        p.handled(0);
        p.commitFailed(1_000, n -> Duration.ofNanos(100L * n));
        assertThat(p.pendingCommit()).isEqualTo(OptionalLong.of(1));
        assertThat(p.commitDue(1_050)).isFalse();
        assertThat(p.commitDue(1_100)).isTrue();
        p.commitFailed(1_100, n -> Duration.ofNanos(100L * n));
        assertThat(p.commitDue(1_250)).isFalse();
        p.committed(1);
        assertThat(p.commitDue(0)).isTrue();
        assertThat(p.pendingCommit()).isEmpty();
    }

    @Test
    void aRegressionBelowTheStartOrWatermarkHaltsWithTheOffsetTheGroupAlreadyHas() {
        establish(3);
        assertThat(p.isRegression(2)).as("below the start").isTrue();
        for (long o = 3; o < 8; o++) {
            p.handled(o);
        }
        p.committed(6);
        assertThat(p.isRegression(5)).as("below the watermark").isTrue();
        p.regressed(5);
        assertThat(p.identityEstablished()).isFalse();
        p.identityVerified(id);
        p.halt();
        assertThat(p.identityEstablished()).isFalse();
        assertThat(p.pendingCommit()).as("the handled 8 is never committed once halted").isEmpty();
        assertThat(p.haltStampPending()).as("re-stamp what the group has").isEqualTo(OptionalLong.of(6));
        p.advanceTo(100);
        assertThat(p.handled()).isEqualTo(8);
        p.haltStampCommitted();
        assertThat(p.haltStampPending()).isEmpty();
        assertThatThrownBy(() -> p.identityVerified(UUID.randomUUID()))
                .as("another incarnation is a new PartitionProgress").isInstanceOf(IllegalStateException.class);
    }
}
