package dev.ledgerflow.worker.reconciliation;

import java.util.UUID;
import org.apache.kafka.common.Uuid;

/** Test-only access to the worker's offset stamp (ADR-0017) for tests in other packages (Stage 2F). */
public final class OffsetStamps {

    private OffsetStamps() {
    }

    /** The commit metadata a worker writes for an offset of the topic incarnation {@code topicId}. */
    public static String metadata(UUID topicId) {
        return ReconciliationConsumer.metadata(topicId);
    }

    public static UUID toUuid(Uuid id) {
        return TopicIdentity.toUuid(id);
    }
}
