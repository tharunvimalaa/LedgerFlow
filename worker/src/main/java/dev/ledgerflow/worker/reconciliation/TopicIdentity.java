package dev.ledgerflow.worker.reconciliation;

import dev.ledgerflow.worker.outbox.LogSafety;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.Uuid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The current incarnation of a topic: its Kafka topic id (Stage 2D.0, ADR-0017). The broker assigns a new id when a
 * topic is created and never reuses one, so a deleted and recreated topic of the same name has a different id.
 *
 * <p>The consumer API does not carry the topic id on records, so the consumer asks the cluster (through
 * {@link Admin#describeTopics}) when it is assigned a partition and before it trusts a quarantine to that identity.
 * An empty answer means "not established": the caller fails closed (processes and acknowledges nothing).
 */
@FunctionalInterface
interface TopicIdentity {

    /** The topic's current id, or empty if it cannot be established now (unknown topic, timeout, broker error). */
    Optional<UUID> current(String topic);

    static UUID toUuid(Uuid id) {
        return new UUID(id.getMostSignificantBits(), id.getLeastSignificantBits());
    }

    /** Asks the cluster through a shared, thread-safe {@link Admin} client, each call bounded by {@code timeout}. */
    static TopicIdentity of(Admin admin, Duration timeout) {
        Objects.requireNonNull(admin, "admin");
        Objects.requireNonNull(timeout, "timeout");
        Logger log = LoggerFactory.getLogger(TopicIdentity.class);
        return topic -> {
            try {
                TopicDescription d = admin.describeTopics(List.of(topic)).allTopicNames()
                        .get(timeout.toMillis(), TimeUnit.MILLISECONDS).get(topic);
                if (d == null || d.topicId() == null || Uuid.ZERO_UUID.equals(d.topicId())) {
                    log.warn("topic {} has no topic id; its identity cannot be established", topic);
                    return Optional.empty();
                }
                return Optional.of(toUuid(d.topicId()));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return Optional.empty();
            } catch (ExecutionException | TimeoutException | RuntimeException e) {
                log.warn("identity of topic {} not established: {}", topic, LogSafety.describe(e));
                return Optional.empty();
            }
        };
    }
}
