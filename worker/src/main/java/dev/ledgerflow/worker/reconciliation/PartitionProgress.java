package dev.ledgerflow.worker.reconciliation;

import java.time.Duration;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.function.IntFunction;
import org.apache.kafka.common.TopicPartition;

/**
 * What one consumer knows about one partition during <b>one ownership period</b> (Stage 2D.0, ADR-0017): created
 * when the partition is assigned (or when its topic turns out to be a new incarnation), discarded when it is revoked
 * or lost. Nothing in it survives into another assignment, so a stale watermark, retry count or pending commit can
 * never advance a later owner's offsets. Used only by its consumer's thread (readable by tests).
 *
 * <h2>Start</h2>
 * The ownership's start is set once, when its topic identity is verified ({@link #started(long)}): the trusted
 * committed offset the assignment resumes from, or the earliest retained offset it replays from. It is never inferred
 * from the first record or position seen. Nothing below it belongs to this ownership, and nothing is committed or
 * advanced until it is known.
 *
 * <h2>Watermark</h2>
 * {@link #handled()} is the end of the contiguous handled prefix: every record of this ownership below it was
 * delivered and handled (its database work, or its quarantine, committed) or is not a record at all (an offset gap:
 * transaction markers, compacted or aborted offsets that the consumer skips). It advances only
 * <ul>
 *   <li>record by record, in offset order ({@link #handled(long)}), and</li>
 *   <li>over gaps, to the consumer's position ({@link #advanceTo(long)}), which the consumer calls only when every
 *       delivered record below that position has been handled; it never passes a failed record.</li>
 * </ul>
 * {@link #pendingCommit()} is the watermark when it is beyond the start and everything this ownership committed; a
 * failed commit leaves it pending, retried after a backoff ({@link #commitDue(long)}). Within one intact topic
 * incarnation committed offsets never go down.
 *
 * <h2>Halt</h2>
 * A record or position below {@code max(start, watermark)} in the <i>same</i> incarnation means the partition's log
 * went backwards (truncation): offsets this group already committed may now name new records. The partition is then
 * {@link #halt() halted}: nothing is processed, advanced or committed except a halt stamp on the offset the group
 * already has, until an operator resets the group's offset (ADR-0017 section 7).
 */
final class PartitionProgress {

    /** The record that failed last and how many consecutive times. */
    record Retry(long offset, int failures) {
    }

    private final TopicPartition partition;
    private final long epoch;
    private UUID topicId;                  // the verified incarnation; null until established
    private boolean identityCheck;         // re-verify the incarnation before trusting or committing
    private long regressedTo = -1;         // lowest offset seen below max(start, watermark)
    private long start = -1;               // verified start of this ownership; -1 until established
    private long handled = -1;             // end of the contiguous handled prefix
    private long committed = -1;           // highest offset this ownership committed
    private boolean halted;
    private boolean haltStamped;           // the halt stamp is committed in the group
    private Retry retry;
    private int identityFailures;
    private int commitFailures;
    private long commitNotBefore;          // System.nanoTime() value

    PartitionProgress(TopicPartition partition, long epoch) {
        this.partition = Objects.requireNonNull(partition, "partition");
        this.epoch = epoch;
    }

    TopicPartition partition() {
        return partition;
    }

    /** Which ownership period of this consumer this is (strictly increasing per consumer). */
    long epoch() {
        return epoch;
    }

    // ---- identity and start -----------------------------------------------------------------------------------

    UUID topicId() {
        return topicId;
    }

    /** The incarnation is established (or confirmed); clears a pending check and the identity failure count. */
    void identityVerified(UUID id) {
        if (topicId != null && !topicId.equals(id)) {
            throw new IllegalStateException(partition + ": a changed incarnation is a new PartitionProgress");
        }
        topicId = Objects.requireNonNull(id, "id");
        identityCheck = false;
        identityFailures = 0;
    }

    /** Where this ownership starts, from the verified assignment (trusted committed offset or earliest retained). */
    void started(long offset) {
        if (offset < 0) {
            throw new IllegalArgumentException(partition + ": start must be >= 0, was " + offset);
        }
        if (start >= 0 && start != offset) {
            throw new IllegalStateException(partition + ": the start of an ownership is set once");
        }
        start = offset;
    }

    long start() {
        return start;
    }

    /** Identity verified, start known, no check pending, not halted: records may be processed and committed. */
    boolean identityEstablished() {
        return topicId != null && start >= 0 && !identityCheck && !halted;
    }

    /** After a quarantine, a quarantine collision or an offset regression: verify the incarnation again. */
    void requestIdentityCheck() {
        identityCheck = true;
    }

    boolean needsIdentityCheck() {
        return identityCheck;
    }

    /** The count of consecutive attempts that could not establish the incarnation (for the backoff). */
    int identityUnavailable() {
        return ++identityFailures;
    }

    // ---- records ----------------------------------------------------------------------------------------------

    /** Below everything this ownership started from or handled: the partition's log went backwards. */
    boolean isRegression(long offset) {
        return offset < Math.max(start, handled);
    }

    /** Records the regression and asks for an identity check: a new incarnation starts over, the same one halts. */
    void regressed(long offset) {
        regressedTo = regressedTo < 0 ? offset : Math.min(regressedTo, offset);
        identityCheck = true;
    }

    /** The lowest regressed offset seen, or -1. */
    long regressedTo() {
        return regressedTo;
    }

    /** The attempt number of the next delivery of {@code offset}, from 1. */
    int attempt(long offset) {
        return retry != null && retry.offset() == offset ? retry.failures() + 1 : 1;
    }

    /** The record at {@code offset} was handled: its work (or quarantine) is committed in PostgreSQL. */
    void handled(long offset) {
        if (isRegression(offset)) {
            throw new IllegalStateException(partition + "@" + offset + " is below start " + start + " / watermark "
                    + handled);
        }
        handled = offset + 1;
        if (retry != null && retry.offset() <= offset) {
            retry = null;
        }
    }

    /** The record at {@code offset} failed; returns its consecutive failure count. Nothing at or after it counts. */
    int failed(long offset) {
        int attempt = attempt(offset);
        retry = new Retry(offset, attempt);
        return attempt;
    }

    Retry retry() {
        return retry;
    }

    /**
     * Skips offset gaps: {@code position} is the consumer's next fetch offset, and the caller guarantees that every
     * record delivered below it was handled. Never passes the failed record. Does nothing before the start is known
     * or once halted; a position below the start or watermark is a regression for the caller, not an advance.
     */
    void advanceTo(long position) {
        if (start < 0 || halted || position < Math.max(start, handled)) {
            return;
        }
        long cap = retry == null ? position : Math.min(position, retry.offset());
        if (cap > handled) {
            handled = cap;
        }
    }

    long handled() {
        return handled;
    }

    // ---- halt -------------------------------------------------------------------------------------------------

    /** Stops the partition for this ownership: nothing more is processed, advanced or committed (but the stamp). */
    void halt() {
        halted = true;
        identityCheck = false;
        retry = null;
    }

    /** Halted because the group's committed offset already carries the halt stamp. */
    void haltStampedAlready() {
        halt();
        haltStamped = true;
    }

    boolean halted() {
        return halted;
    }

    /** The offset to re-commit with the halt stamp: the one the group already has, never a higher one. */
    OptionalLong haltStampPending() {
        long at = Math.max(committed, start);
        return halted && !haltStamped && at >= 0 ? OptionalLong.of(at) : OptionalLong.empty();
    }

    void haltStampCommitted() {
        haltStamped = true;
        commitFailures = 0;
    }

    // ---- commits ----------------------------------------------------------------------------------------------

    /** The watermark, if it is beyond what this ownership committed and beyond where it started. */
    OptionalLong pendingCommit() {
        if (halted || start < 0) {
            return OptionalLong.empty();
        }
        return handled > Math.max(committed, start) ? OptionalLong.of(handled) : OptionalLong.empty();
    }

    boolean commitDue(long nanoTime) {
        return commitFailures == 0 || nanoTime - commitNotBefore >= 0;
    }

    void committed(long offset) {
        committed = Math.max(committed, offset);
        commitFailures = 0;
    }

    long lastCommitted() {
        return committed;
    }

    /** A commit failed: the offset stays pending and is retried after {@code backoff(failures)}. */
    void commitFailed(long nanoTime, IntFunction<Duration> backoff) {
        commitFailures++;
        commitNotBefore = nanoTime + backoff.apply(commitFailures).toNanos();
    }

    int commitFailures() {
        return commitFailures;
    }

    @Override
    public String toString() {
        return partition + "[epoch " + epoch + ", topic id " + topicId + ", start " + start + ", handled " + handled
                + ", committed " + committed + ", retry " + retry + (halted ? ", HALTED" : "") + "]";
    }
}
