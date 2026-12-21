package dev.ledgerflow.worker.reconciliation;

import java.util.Optional;
import java.util.UUID;
import org.apache.kafka.common.Uuid;

/**
 * Read-only access to the topic-incarnation stamp the reconciliation consumer writes with every committed offset
 * (ADR-0016, ADR-0017 section 7), for operator tools outside this package (the LedgerBench lag monitor, ADR-0023).
 * Delegates to the consumer's own format and parser, so there is one definition.
 */
public final class CommitStamps {

    /** A parsed stamp: the topic id the offset belongs to, and whether the partition is halted. */
    public record Stamp(String topicId, boolean halted) {
    }

    private CommitStamps() {
    }

    /** The stamp in a committed offset's metadata, or empty if the metadata is not one of ours (or null). */
    public static Optional<Stamp> parse(String metadata) {
        return ReconciliationConsumer.stamp(metadata).map(s -> new Stamp(s.topicId(), s.halted()));
    }

    /**
     * A Kafka topic id in the form the consumer stamps ({@link UUID#toString()}), converted exactly as the consumer
     * converts it. {@link Uuid#toString()} is a different (base64) form and never equals a stamp.
     */
    public static String topicId(Uuid id) {
        return TopicIdentity.toUuid(id).toString();
    }

    /** The metadata the consumer commits for a working partition of {@code topicId}. */
    public static String working(UUID topicId) {
        return ReconciliationConsumer.metadata(topicId);
    }

    /** The metadata the consumer commits for a halted partition of {@code topicId}. */
    public static String halted(UUID topicId) {
        return ReconciliationConsumer.haltedMetadata(topicId);
    }
}
