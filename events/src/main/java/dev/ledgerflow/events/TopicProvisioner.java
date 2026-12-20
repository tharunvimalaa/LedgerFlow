package dev.ledgerflow.events;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;

/** Creates topics explicitly and idempotently, then verifies the broker holds the intended configuration. */
public final class TopicProvisioner {

    private TopicProvisioner() {
    }

    /** Creates {@code name} with the contract partition count and configuration if absent; verifies it either way. */
    public static void ensure(Admin admin, String name) {
        try {
            admin.createTopics(List.of(new NewTopic(name, LedgerTopics.PARTITIONS, LedgerTopics.REPLICATION_FACTOR)
                    .configs(LedgerTopics.config()))).all().get(30, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            if (!(e.getCause() instanceof TopicExistsException)) {
                throw new IllegalStateException("cannot create topic " + name, e.getCause());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted creating topic " + name, e);
        } catch (TimeoutException e) {
            throw new IllegalStateException("timed out creating topic " + name, e);
        }
        verify(admin, name);
    }

    /**
     * Metadata for a just-created topic reaches the broker that answers a describe slightly later, so an
     * {@code UnknownTopicOrPartitionException} right after creation is retried for a bounded time (10 s).
     *
     * @throws IllegalStateException when partitions or any contract config differ from {@link LedgerTopics}.
     */
    public static void verify(Admin admin, String name) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (true) {
            try {
                verifyOnce(admin, name);
                return;
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof UnknownTopicOrPartitionException) || System.nanoTime() > deadline) {
                    throw new IllegalStateException("cannot verify topic " + name, e.getCause());
                }
                try {
                    Thread.sleep(200);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("interrupted verifying topic " + name, ie);
                }
            } catch (TimeoutException e) {
                throw new IllegalStateException("timed out verifying topic " + name, e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted verifying topic " + name, e);
            }
        }
    }

    /** Partition count, and the replica count of EVERY partition, must equal the contract. Pure, so it is unit-testable. */
    static void checkLayout(TopicDescription topic) {
        String name = topic.name();
        if (topic.partitions().size() != LedgerTopics.PARTITIONS) {
            throw new IllegalStateException(name + " has " + topic.partitions().size() + " partitions, contract says "
                    + LedgerTopics.PARTITIONS);
        }
        for (TopicPartitionInfo p : topic.partitions()) {
            if (p.replicas().size() != LedgerTopics.REPLICATION_FACTOR) {
                throw new IllegalStateException(name + " partition " + p.partition() + " has " + p.replicas().size()
                        + " replicas, contract says " + LedgerTopics.REPLICATION_FACTOR);
            }
        }
    }

    private static void verifyOnce(Admin admin, String name) throws ExecutionException, InterruptedException, TimeoutException {
        checkLayout(admin.describeTopics(List.of(name)).allTopicNames().get(30, TimeUnit.SECONDS).get(name));
        var resource = new ConfigResource(ConfigResource.Type.TOPIC, name);
        var actual = admin.describeConfigs(List.of(resource)).all().get(30, TimeUnit.SECONDS).get(resource);
        for (Map.Entry<String, String> want : LedgerTopics.config().entrySet()) {
            String have = actual.get(want.getKey()).value();
            if (!want.getValue().equals(have)) {
                throw new IllegalStateException(name + " " + want.getKey() + "=" + have + ", contract says " + want.getValue());
            }
        }
    }
}
