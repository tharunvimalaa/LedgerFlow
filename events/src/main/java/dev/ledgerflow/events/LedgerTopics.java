package dev.ledgerflow.events;

import java.util.Map;

/**
 * The explicit topic specification (ADR-0013). Topics are created by the infrastructure, never by a first
 * produce: the broker runs with {@code auto.create.topics.enable=false}. {@code infra/compose.yaml} repeats these
 * values for its init step; {@code EventsInfrastructureTest} fails if the two drift.
 */
public final class LedgerTopics {

    /** 8 supports 1, 2, 4 and 8 worker replicas with every replica busy. Raising it later re-maps keys. */
    public static final int PARTITIONS = 8;
    /** Local single broker. This is NOT highly available (ADR-0013). */
    public static final short REPLICATION_FACTOR = 1;

    public static final long RETENTION_MS = 7L * 24 * 60 * 60 * 1000;
    /**
     * Per partition. A deletion trigger, NOT a disk quota: only closed segments are deleted, on a periodic check, so
     * 2 topics x 8 partitions x 64 MiB (about 1 GiB) is an expected order of magnitude, not a limit.
     */
    public static final long RETENTION_BYTES = 64L * 1024 * 1024;
    public static final long SEGMENT_BYTES = 16L * 1024 * 1024;
    public static final int MAX_MESSAGE_BYTES = EventCodec.MAX_MESSAGE_BYTES;
    public static final int MIN_IN_SYNC_REPLICAS = 1;

    private LedgerTopics() {
    }

    /** Topic-level configuration. Every value is explicit so a changed broker default cannot alter behaviour. */
    public static Map<String, String> config() {
        return Map.of(
                "cleanup.policy", "delete",
                "retention.ms", Long.toString(RETENTION_MS),
                "retention.bytes", Long.toString(RETENTION_BYTES),
                "segment.bytes", Long.toString(SEGMENT_BYTES),
                "max.message.bytes", Integer.toString(MAX_MESSAGE_BYTES),
                "min.insync.replicas", Integer.toString(MIN_IN_SYNC_REPLICAS));
    }
}
