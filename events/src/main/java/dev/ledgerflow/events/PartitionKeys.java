package dev.ledgerflow.events;

import dev.ledgerflow.domain.common.TenantId;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.common.utils.Utils;

/**
 * Kafka record keys and the partition they hash to. The key is {@code tenant/source/ref}. It is unambiguous
 * because none of the three identifier patterns allows a {@code /} (V1, V2 CHECK constraints).
 */
public final class PartitionKeys {

    private PartitionKeys() {
    }

    public static String of(TenantId tenant, SourceRef ref) {
        return tenant.value() + "/" + ref.source() + "/" + ref.ref();
    }

    /**
     * The partition the Java producer's default partitioner picks for a keyed record: {@code murmur2(key)}
     * made positive, modulo the partition count. Used by tests and operators to check routing; production code
     * must leave partitioning to the producer.
     */
    public static int partitionFor(String key, int partitionCount) {
        if (partitionCount < 1) {
            throw new IllegalArgumentException("partitionCount must be positive");
        }
        return Utils.toPositive(Utils.murmur2(key.getBytes(StandardCharsets.UTF_8))) % partitionCount;
    }
}
