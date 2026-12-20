package dev.ledgerflow.persistence;

import static dev.ledgerflow.persistence.JdbcMapping.hash;
import static dev.ledgerflow.persistence.JdbcMapping.instant;
import static dev.ledgerflow.persistence.JdbcMapping.uuid;

import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.reconciliation.ReconciliationOutcome;
import dev.ledgerflow.events.EventCodec;
import dev.ledgerflow.events.EventContractException;
import dev.ledgerflow.events.EventType;
import dev.ledgerflow.events.InvoiceClaim;
import dev.ledgerflow.events.InvoiceCreated;
import dev.ledgerflow.events.LedgerEvent;
import dev.ledgerflow.events.PaymentReceived;
import dev.ledgerflow.events.SourceRef;
import dev.ledgerflow.persistence.QuarantineRepository.Reason;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Processes one Kafka notification for one consumer group (Stage 2C.0, ADR-0015). Kafka-free: the worker's poll
 * loop hands it the record's coordinates and raw bytes and acknowledges the offset only if this returns normally.
 *
 * <ol>
 *   <li><b>Parse</b> strictly ({@link EventCodec#parse}). A contract violation is permanent: quarantine.</li>
 *   <li><b>Verify against PostgreSQL</b>, inside the message's tenant only: the record exists, and the
 *       notification rebuilt from the stored row equals the message field for field (record hash, references,
 *       transport id, the invoice claim's exact form, {@code recorded_at}; the identity derivation, key and digest
 *       were already checked by the codec). A record not visible yet is retried boundedly (the caller's attempt
 *       counter), then quarantined as {@code RECORD_NOT_FOUND}; there is no cross-tenant lookup, so a record of
 *       another tenant looks exactly like a missing one. A mismatch is {@code RECORD_MISMATCH}. A matching
 *       {@code payment_ingest} row that is not {@code PROCESSED} or {@code DUPLICATE_PAYMENT} (a conflicting
 *       delivery) is {@code RECORD_NOT_ELIGIBLE}: it never triggers reconciliation. No financial value is taken
 *       from the message: only the verified record id is used, and the financial facts are read by the existing
 *       services from PostgreSQL.</li>
 *   <li><b>Already complete?</b> A marker for (group, event id) means the work is done: nothing to do.</li>
 *   <li><b>payment.received</b>: {@link ReconciliationService#reconcile(TenantId, UUID,
 *       ReconciliationService.BeforeCommit)} on the delivery's payment, with the marker written in the same
 *       transaction (atomic with allocation, journals and review items; same lock order, same bounded retries).</li>
 *   <li><b>invoice.created</b>: {@link ReconciliationService#reconcileAwaiting} in bounded rounds until no payment
 *       waits for the invoice, then the marker in its own transaction. Each woken payment commits in its own
 *       transaction (as in Stage 1); the marker is written only when none is left waiting (V7 refuses it
 *       otherwise), so a crash or failure part-way leaves the notification unmarked and unacknowledged, and the
 *       redelivery continues where the durable state stands.</li>
 * </ol>
 *
 * <p>Any exception means: not done, do not acknowledge, retry later. Quarantine is the only way a record is
 * acknowledged without its work, and it is committed before this returns.
 *
 * <p><b>Failures (Stage 2E.0, ADR-0019).</b> A failed attempt of a parsed notification is recorded durably first
 * (V9: the record's raw bytes once, then one numbered attempt with its {@link FailureCategory}), and the decision
 * uses the durable count of the failure's own category, so it survives restarts and rebalances.
 * {@link FailureCategory#INFRASTRUCTURE} and {@link FailureCategory#VERIFICATION_FAILED} (a failure before the
 * notification was verified, including a failed quarantine write) are retried for as long as they last and never
 * parked. {@link FailureCategory#RECORD_NOT_FOUND} is quarantined after {@link Limits#notFoundAttempts()}. {@link FailureCategory#WAKE_INCOMPLETE} and
 * {@link FailureCategory#PROCESSING_FAILED} are <b>parked</b> after their budgets: one committed row, and only then
 * {@link Parked} is returned and the offset may be acknowledged. Parking writes no marker and changes no financial
 * row: the payment or invoice keeps its durable pending state for the recovery sweeper. If the evidence or the parking
 * row cannot be written (PostgreSQL unavailable, privileges), the original failure is thrown: not acknowledged.
 * Failure evidence at the delivery's coordinates is looked up before anything else: a different record there (exact
 * bytes) is a collision, and a parked one delivered again is returned as parked, without another attempt.
 */
public class NotificationProcessor {

    /**
     * Bounds of one notification's processing. {@code notFoundAttempts}, {@code wakeAttempts} and
     * {@code processingAttempts} are durable budgets (attempts stored in V9, whichever process made them) for
     * {@link FailureCategory#RECORD_NOT_FOUND}, {@link FailureCategory#WAKE_INCOMPLETE} and
     * {@link FailureCategory#PROCESSING_FAILED}.
     */
    public record Limits(int notFoundAttempts, int wakeBatch, int maxWakeRounds, int wakeAttempts,
                         int processingAttempts) {

        public static final int DEFAULT_WAKE_ATTEMPTS = 10;
        public static final int DEFAULT_PROCESSING_ATTEMPTS = 5;

        /** The 2C.0 bounds, with the default parking budgets. */
        public Limits(int notFoundAttempts, int wakeBatch, int maxWakeRounds) {
            this(notFoundAttempts, wakeBatch, maxWakeRounds, DEFAULT_WAKE_ATTEMPTS, DEFAULT_PROCESSING_ATTEMPTS);
        }

        public Limits {
            if (notFoundAttempts < 1 || notFoundAttempts > 100) {
                throw new IllegalArgumentException("notFoundAttempts must be between 1 and 100");
            }
            if (wakeBatch < 1 || wakeBatch > 1000) {
                throw new IllegalArgumentException("wakeBatch must be between 1 and 1000");
            }
            if (maxWakeRounds < 1 || maxWakeRounds > 100) {
                throw new IllegalArgumentException("maxWakeRounds must be between 1 and 100");
            }
            if (wakeAttempts < 1 || wakeAttempts > 100) {
                throw new IllegalArgumentException("wakeAttempts must be between 1 and 100");
            }
            if (processingAttempts < 1 || processingAttempts > 100) {
                throw new IllegalArgumentException("processingAttempts must be between 1 and 100");
            }
        }

        /** The durable budget of a parkable category. */
        int budget(FailureCategory category) {
            return switch (category) {
                case WAKE_INCOMPLETE -> wakeAttempts;
                case PROCESSING_FAILED -> processingAttempts;
                case RECORD_NOT_FOUND -> notFoundAttempts;
                case INFRASTRUCTURE, VERIFICATION_FAILED ->
                        throw new IllegalArgumentException(category + " failures have no budget");
            };
        }

        public static Limits defaults() {
            return new Limits(5, InvoiceIssuanceService.DEFAULT_WAKE_LIMIT, 10);
        }
    }

    /**
     * One Kafka record as received. {@code topicId} is the Kafka id of the topic incarnation the consumer verified
     * for the assignment that delivered it (ADR-0017): required, so nothing can be quarantined without a known
     * incarnation. {@code attempt} counts deliveries of this offset to this consumer in this assignment, from 1: kept
     * as evidence, and never trusted alone (the durable count of V9 decides, ADR-0019).
     */
    public record Delivery(String topic, UUID topicId, int partition, long offset, byte[] key, byte[] value,
                           int attempt) {
        public Delivery {
            Objects.requireNonNull(topic, "topic");
            QuarantineRepository.requireTopicId(topicId);
            if (partition < 0 || offset < 0 || attempt < 1) {
                throw new IllegalArgumentException("partition and offset must be >= 0, attempt >= 1");
            }
        }
    }

    /** What happened. Every result may be acknowledged; an exception may not. */
    public sealed interface Result permits Completed, AlreadyComplete, Quarantined, Parked {
    }

    /** The work was done now and its marker committed with it. */
    public record Completed(EventType type, UUID eventId, String outcome) implements Result {
    }

    /** A marker already existed for this notification in this group: nothing was done. */
    public record AlreadyComplete(EventType type, UUID eventId) implements Result {
    }

    /** The record is permanently invalid; its evidence is committed ({@code newlyRecorded} false on redelivery). */
    public record Quarantined(Reason reason, boolean newlyRecorded) implements Result {
    }

    /**
     * The notification failed {@code attempts} times (durably counted) and is parked: its parking row is committed
     * ({@code newlyParked} false when it was parked already, a redelivery). It is <b>not</b> processed: no marker, no
     * financial effect. The offset may be acknowledged.
     */
    public record Parked(FailureCategory category, int attempts, boolean newlyParked) implements Result {
    }

    /** The named record is not visible (yet). Retryable until the attempts are used up. */
    public static final class RecordNotVisibleException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        RecordNotVisibleException(String message) {
            super(message);
        }
    }

    /** An invoice's wake-up did not finish in this attempt; what it did is committed, the rest is retried. */
    public static final class WakeIncompleteException extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private final boolean environmental;

        WakeIncompleteException(String message, boolean environmental) {
            super(message);
            this.environmental = environmental;
        }

        /** True if every waiting payment that failed did so for an environmental reason (infrastructure). */
        public boolean environmental() {
            return environmental;
        }
    }

    private final String group;
    private final Limits limits;
    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final ReconciliationService reconciliation;
    private final ProcessedEventRepository processed;
    private final QuarantineRepository quarantine;
    private final ConsumerFailureRepository failures;

    public NotificationProcessor(String group, PlatformTransactionManager transactions, JdbcClient jdbc, Clock clock,
                                 Limits limits) {
        this(group, transactions, jdbc, limits, new ReconciliationService(transactions, jdbc, clock));
    }

    NotificationProcessor(String group, PlatformTransactionManager transactions, JdbcClient jdbc, Limits limits,
                          ReconciliationService reconciliation) {
        this.group = ProcessedEventRepository.requireGroup(group);
        this.limits = Objects.requireNonNull(limits, "limits");
        this.jdbc = Objects.requireNonNull(jdbc, "jdbc");
        this.tx = new TransactionTemplate(Objects.requireNonNull(transactions, "transactions"));
        this.tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.tx.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        this.reconciliation = Objects.requireNonNull(reconciliation, "reconciliation");
        this.processed = new ProcessedEventRepository(jdbc);
        this.quarantine = new QuarantineRepository(jdbc);
        this.failures = new ConsumerFailureRepository(jdbc);
    }

    public String group() {
        return group;
    }

    public Result process(Delivery d) {
        Objects.requireNonNull(d, "delivery");
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("NotificationProcessor owns its transactions; do not call it inside another");
        }
        // Failure evidence at these coordinates (ADR-0019): checked first, before parsing, processing or quarantine,
        // so a different record (exact bytes, nullness included) at coordinates with a failure history is a
        // collision whether it would succeed, fail or be quarantined. A parked one (a redelivery) is not attempted
        // again.
        Optional<ConsumerFailureRepository.Evidence> evidence = failures.findEvidence(group, d.topic(), d.topicId(),
                d.partition(), d.offset(), d.key(), d.value());
        if (evidence.isPresent() && evidence.get().parked().isPresent()) {
            ConsumerFailureRepository.Parked parked = evidence.get().parked().get();
            return new Parked(parked.category(), parked.attempts(), false);
        }
        Optional<EventType> expected = Arrays.stream(EventType.values()).filter(t -> t.topic().equals(d.topic())).findFirst();
        if (expected.isEmpty()) {
            return quarantine(d, Reason.UNEXPECTED_TOPIC, "the record's topic is not read by this consumer", null);
        }
        LedgerEvent event;
        try {
            event = EventCodec.parse(expected.get(), d.key(), d.value());
        } catch (EventContractException e) {
            // A fixed template: the parser's message can quote attacker-controlled content (field names, snippets,
            // control characters, credential-like text). The evidence is the raw bytes in record_key/record_value.
            return quarantine(d, Reason.of(e.reason()), "event contract violation " + e.reason()
                    + "; parser message not stored, see record_key/record_value", null);
        }
        Verification verification = new Verification();
        try {
            return handle(d, event, verification, Mode.DELIVERY);
        } catch (QuarantineRepository.CollisionException e) {
            throw e;                                      // fail closed (ADR-0015 6.1): never counted, never parked
        } catch (RuntimeException e) {
            return failed(d, event, verification, e);
        }
    }

    private Result handle(Delivery d, LedgerEvent event, Verification verification, Mode mode) {
        return switch (event) {
            case InvoiceCreated invoice -> onInvoice(d, invoice, verification, mode);
            case PaymentReceived payment -> onPayment(d, payment, verification, mode);
        };
    }

    /**
     * How a notification reached the processor. {@link #DELIVERY}: from Kafka, through {@link #process}. {@link
     * #REDRIVE}: from the stored bytes of a parked notification, through {@link #redrive}; there a notification that
     * does not verify is a {@link RedriveRejected rejection} (nothing written), never a quarantine.
     */
    private enum Mode { DELIVERY, REDRIVE }

    // ---- redrive of parked notifications (2E.1) -----------------------------------------------------------------

    /** What one redrive of a parked notification ended in. None of them is a parking; none writes V9 evidence. */
    public sealed interface RedriveOutcome permits Redriven, RedriveRejected, RedriveFailed {
    }

    /**
     * The notification is complete: {@link Completed} (processed now, its marker committed with the work) or {@link
     * AlreadyComplete} (a marker for its verified event id already existed). Never anything else.
     */
    public record Redriven(Result result) implements RedriveOutcome {
        public Redriven {
            if (!(result instanceof Completed) && !(result instanceof AlreadyComplete)) {
                throw new IllegalArgumentException("only a completed notification is redriven: " + result);
            }
        }
    }

    /**
     * The stored notification no longer verifies (contract, tenant, hash, reference, eligibility or the parked
     * verified identity). Nothing was processed and nothing was written; {@code detail} names fields, never values.
     */
    public record RedriveRejected(Reason reason, String detail) implements RedriveOutcome {
    }

    /** The attempt failed: classified as in 2E.0, and not recorded here (recovery keeps its own history). */
    public record RedriveFailed(FailureCategory category, String sqlState, String detail, RuntimeException failure)
            implements RedriveOutcome {
    }

    /** Thrown inside a redrive where a delivery would quarantine. */
    private static final class Rejection extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private final transient Reason reason;

        Rejection(Reason reason, String detail) {
            super(detail, null, false, false);
            this.reason = reason;
        }
    }

    /**
     * Processes a <b>parked</b> notification again from the bytes PostgreSQL stored for it (V9), for this processor's
     * group (Stage 2E.1, ADR-0020). Exactly the delivery path minus one step: the "already parked" short circuit of
     * {@link #process}. Parsing, the topic check, the tenant-scoped lookup, the field-by-field comparison (hash,
     * references, transport id, time), eligibility, the marker check and the financial processing (with its marker in
     * the same transaction) are the same code. In addition the parsed event id must be the parked notification's
     * verified event id.
     *
     * <p>Kafka is not involved: nothing is published, no offset moves. Nothing is quarantined or parked, and no V9
     * row is written: a notification that does not verify is {@link RedriveRejected}; a failure is returned as
     * {@link RedriveFailed} with its 2E.0 category. A financial effect is created only by the existing services under
     * their unique keys, so a redrive racing a Kafka copy, the sweeper or another redrive adds no second effect.
     */
    public RedriveOutcome redrive(ConsumerFailureRepository.Parked parked) {
        Objects.requireNonNull(parked, "parked");
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("NotificationProcessor owns its transactions; do not call it inside another");
        }
        ConsumerFailureRepository.FailedRecord r = parked.record();
        if (!group.equals(r.consumerGroup())) {
            throw new IllegalArgumentException("parked notification " + r.id() + " belongs to another consumer group");
        }
        Delivery d = new Delivery(r.topic(), r.topicId(), r.partition(), r.offset(), r.key(), r.value(), 1);
        Optional<EventType> expected = Arrays.stream(EventType.values()).filter(t -> t.topic().equals(d.topic())).findFirst();
        if (expected.isEmpty()) {
            return new RedriveRejected(Reason.UNEXPECTED_TOPIC, "the record's topic is not read by this consumer");
        }
        LedgerEvent event;
        try {
            event = EventCodec.parse(expected.get(), d.key(), d.value());
        } catch (EventContractException e) {
            return new RedriveRejected(Reason.of(e.reason()), "event contract violation " + e.reason());
        }
        if (!event.eventId().equals(parked.verifiedEventId())) {
            return new RedriveRejected(Reason.RECORD_MISMATCH,
                    "event_id is not the parked notification's verified event id");
        }
        Verification verification = new Verification();
        try {
            return new Redriven(handle(d, event, verification, Mode.REDRIVE));
        } catch (Rejection rejected) {
            return new RedriveRejected(rejected.reason, rejected.getMessage());
        } catch (RuntimeException e) {
            FailureCategory category = FailureCategory.of(e, verification.verified);
            if (category == FailureCategory.RECORD_NOT_FOUND) {
                // The record was verified when the notification was parked, and records are never deleted.
                return new RedriveRejected(Reason.RECORD_NOT_FOUND, "the parked notification's record is not in its "
                        + "tenant any more");
            }
            return new RedriveFailed(category, TransientFailures.sqlState(e), attemptDetail(category, e), e);
        }
    }

    /** Quarantines a delivery; a redrive is rejected instead (nothing written). */
    private Quarantined refuse(Delivery d, Mode mode, Reason reason, String detail, LedgerEvent claimed) {
        if (mode == Mode.REDRIVE) {
            throw new Rejection(reason, detail);
        }
        return quarantine(d, reason, detail, claimed);
    }

    /**
     * Whether this attempt verified the notification against PostgreSQL: the record exists in the tenant, the message
     * matches it and it is eligible. Set only after verification and any quarantine of it have completed, so a
     * failure while reading, comparing or quarantining is never a business failure (never parked).
     */
    private static final class Verification {
        boolean verified;
    }

    // ---- failures (2E.0) --------------------------------------------------------------------------------------

    /**
     * Records the failed attempt durably, then retries (throws {@code failure}), quarantines or parks by the durable
     * count. If the evidence cannot be written, {@code failure} is thrown with the write's failure suppressed.
     */
    private Result failed(Delivery d, LedgerEvent event, Verification verification, RuntimeException failure) {
        FailureCategory category = FailureCategory.of(failure, verification.verified);
        String detail = attemptDetail(category, failure);
        UUID recordId;
        ConsumerFailureRepository.Counts counts;
        try {
            recordId = failures.recordFailure(group, d.topic(), d.topicId(), d.partition(), d.offset(), d.key(),
                    d.value(), event);
            counts = failures.recordAttempt(recordId, category, TransientFailures.sqlState(failure), detail,
                    d.attempt());
        } catch (QuarantineRepository.CollisionException collision) {
            collision.addSuppressed(failure);
            throw collision;
        } catch (RuntimeException evidence) {
            failure.addSuppressed(evidence);
            throw failure;                                // nothing durable: not acknowledged
        }
        switch (category) {
            case INFRASTRUCTURE, VERIFICATION_FAILED -> throw failure;
            case RECORD_NOT_FOUND -> {
                // The durable count of this category only: neither other categories' attempts nor the consumer's
                // in-memory delivery count (which counts every failure of the offset) can use up this budget.
                int attempts = counts.inCategory();
                if (attempts < limits.notFoundAttempts()) {
                    throw failure;
                }
                return quarantine(d, Reason.RECORD_NOT_FOUND, "no " + (event instanceof InvoiceCreated ? "invoice"
                        : "payment delivery") + " " + event.recordId() + " in tenant " + event.tenantId() + " after "
                        + attempts + " attempts", event);
            }
            case WAKE_INCOMPLETE, PROCESSING_FAILED -> {
                if (counts.inCategory() < limits.budget(category)) {
                    throw failure;
                }
                if (!verification.verified) {             // the category requires it; never park a claim
                    throw new IllegalStateException("unverified notification classified " + category, failure);
                }
                // An attempt whose outcome looked failed may have committed (a lost commit acknowledgment): a
                // complete notification is never parked. The event id is verified (it matched the stored record),
                // so the marker found is this notification's own.
                if (processed.find(group, event.eventId()).isPresent()) {
                    return new AlreadyComplete(event.type(), event.eventId());
                }
                ConsumerFailureRepository.ParkResult parked;
                try {
                    parked = failures.park(recordId, category, event.eventId(),
                            "parked after " + counts.total() + " attempts; last: " + detail);
                } catch (RuntimeException parking) {
                    failure.addSuppressed(parking);
                    throw failure;                        // not parked: not acknowledged
                }
                return new Parked(parked.parked().category(), parked.parked().attempts(), parked.newlyParked());
            }
            default -> throw new IllegalStateException("unknown category " + category);
        }
    }

    /** A fixed template over verified tokens: this processor's own messages, or the failure's type and SQLSTATE. */
    private static String attemptDetail(FailureCategory category, RuntimeException failure) {
        if (failure instanceof RecordNotVisibleException || failure instanceof WakeIncompleteException) {
            return category + ": " + failure.getMessage();
        }
        String state = TransientFailures.sqlState(failure);
        return category + ": " + failure.getClass().getSimpleName() + (state == null ? "" : ", sqlState " + state);
    }

    // ---- invoice.created --------------------------------------------------------------------------------------

    private Result onInvoice(Delivery d, InvoiceCreated message, Verification verification, Mode mode) {
        Optional<InvoiceCreated> stored = storedInvoice(message.tenantId(), message.recordId());
        if (stored.isEmpty()) {
            throw notVisible(d, message, "invoice");
        }
        List<String> differences = differences(message, stored.get());
        if (!differences.isEmpty()) {
            return refuse(d, mode, Reason.RECORD_MISMATCH, "invoice " + message.recordId() + " differs from the message: "
                    + String.join(", ", differences), message);
        }
        verification.verified = true;
        if (processed.find(group, message.eventId()).isPresent()) {
            return new AlreadyComplete(message.type(), message.eventId());
        }
        InvoiceReference reference = InvoiceReference.qualified(message.invoice().source(), message.invoice().ref());
        boolean drained = false;
        for (int round = 1; round <= limits.maxWakeRounds() && !drained; round++) {
            ReconciliationService.BatchReport woken =
                    reconciliation.reconcileAwaiting(message.tenantId(), reference, limits.wakeBatch());
            if (!woken.failures().isEmpty()) {
                ReconciliationService.Failure first = woken.failures().getFirst();
                boolean environmental = woken.failures().stream()
                        .allMatch(f -> f.retryable() || FailureCategory.environmentalSqlState(f.sqlState()));
                throw new WakeIncompleteException(woken.failures().size() + " waiting payment(s) failed, first "
                        + first.paymentId() + " (" + first.kind() + ", sqlState " + first.sqlState() + ")", environmental);
            }
            drained = !woken.limitReached();
        }
        if (!drained) {
            throw new WakeIncompleteException("more than " + limits.maxWakeRounds() * limits.wakeBatch()
                    + " waiting payments; continuing on redelivery", false);
        }
        ProcessedEventRepository.Marker marker = marker(d, message, "WAKE_COMPLETE");
        tx.executeWithoutResult(s -> processed.insertIfAbsent(marker));   // V7: refused while any payment waits
        return new Completed(message.type(), message.eventId(), marker.outcome());
    }

    // ---- payment.received -------------------------------------------------------------------------------------

    private Result onPayment(Delivery d, PaymentReceived message, Verification verification, Mode mode) {
        Optional<StoredDelivery> stored = storedDelivery(message.tenantId(), message.recordId());
        if (stored.isEmpty()) {
            throw notVisible(d, message, "payment delivery");
        }
        List<String> differences = differences(message, stored.get().notification());
        if (!differences.isEmpty()) {
            return refuse(d, mode, Reason.RECORD_MISMATCH, "payment delivery " + message.recordId()
                    + " differs from the message: " + String.join(", ", differences), message);
        }
        String status = stored.get().status();
        if (!status.equals("PROCESSED") && !status.equals("DUPLICATE_PAYMENT")) {
            return refuse(d, mode, Reason.RECORD_NOT_ELIGIBLE, "payment delivery " + message.recordId() + " is " + status
                    + "; only accepted or duplicate deliveries may trigger reconciliation", message);
        }
        verification.verified = true;
        if (processed.find(group, message.eventId()).isPresent()) {
            return new AlreadyComplete(message.type(), message.eventId());
        }
        ProcessedEventRepository.Marker pending = marker(d, message, "UNCHANGED");
        String[] outcome = new String[1];
        reconciliation.reconcile(message.tenantId(), stored.get().paymentId(), result -> {
            outcome[0] = outcomeCode(result);
            processed.insertIfAbsent(pending.withOutcome(outcome[0]));
        });
        return new Completed(message.type(), message.eventId(), outcome[0]);
    }

    static String outcomeCode(ReconciliationOutcome outcome) {
        return switch (outcome) {
            case ReconciliationOutcome.Matched _ -> "MATCHED";
            case ReconciliationOutcome.NeedsReview _ -> "NEEDS_REVIEW";
            case ReconciliationOutcome.AwaitingInvoice _ -> "AWAITING_INVOICE";
            case ReconciliationOutcome.Unchanged _ -> "UNCHANGED";
            case ReconciliationOutcome.Duplicate _ -> "UNCHANGED";
        };
    }

    // ---- verification -----------------------------------------------------------------------------------------

    private record StoredDelivery(PaymentReceived notification, String status, UUID paymentId) {
    }

    /** The invoice as stored, as a notification. Tenant-scoped: another tenant's invoice is never found. */
    private Optional<InvoiceCreated> storedInvoice(TenantId tenant, UUID invoiceId) {
        return jdbc.sql("""
                        SELECT id, tenant_id, source, external_ref, payload_hash, created_at
                          FROM invoices WHERE tenant_id = :tenant AND id = :id""")
                .param("tenant", tenant.value())
                .param("id", invoiceId)
                .query((rs, n) -> InvoiceCreated.of(TenantId.of(rs.getString("tenant_id")), uuid(rs, "id"),
                        hash(rs, "payload_hash"), new SourceRef(rs.getString("source"), rs.getString("external_ref")),
                        instant(rs, "created_at")))
                .optional();
    }

    /** The delivery as stored, whatever its status, as a notification plus status and payment. Tenant-scoped. */
    private Optional<StoredDelivery> storedDelivery(TenantId tenant, UUID ingestId) {
        return jdbc.sql("""
                        SELECT id, tenant_id, source, event_id, payment_ref, invoice_source, invoice_ref, payload_hash,
                               received_at, status, payment_id
                          FROM payment_ingest WHERE tenant_id = :tenant AND id = :id""")
                .param("tenant", tenant.value())
                .param("id", ingestId)
                .query((rs, n) -> {
                    String invoiceRef = rs.getString("invoice_ref");
                    InvoiceClaim claim = invoiceRef == null ? null
                            : new InvoiceClaim(rs.getString("invoice_source"), invoiceRef);
                    PaymentReceived notification = PaymentReceived.of(TenantId.of(rs.getString("tenant_id")),
                            uuid(rs, "id"), hash(rs, "payload_hash"),
                            new SourceRef(rs.getString("source"), rs.getString("payment_ref")),
                            rs.getString("event_id"), claim, instant(rs, "received_at"));
                    return new StoredDelivery(notification, rs.getString("status"), uuid(rs, "payment_id"));
                })
                .optional();
    }

    /** Names (never values) of the fields where the message differs from the stored record. */
    static List<String> differences(LedgerEvent message, LedgerEvent stored) {
        List<String> out = new ArrayList<>();
        if (!message.eventId().equals(stored.eventId())) {
            out.add("event_id");
        }
        if (!message.tenantId().equals(stored.tenantId())) {
            out.add("tenant_id");
        }
        if (!message.recordHash().equals(stored.recordHash())) {
            out.add("record.hash");
        }
        if (!message.recordedAt().equals(stored.recordedAt())) {
            out.add("recorded_at");
        }
        switch (message) {
            case InvoiceCreated m when stored instanceof InvoiceCreated s -> {
                if (!m.invoice().equals(s.invoice())) {
                    out.add("invoice");
                }
            }
            case PaymentReceived m when stored instanceof PaymentReceived s -> {
                if (!m.payment().equals(s.payment())) {
                    out.add("payment");
                }
                if (!m.transportEventId().equals(s.transportEventId())) {
                    out.add("payment.transport_event_id");
                }
                if (!Objects.equals(m.invoice(), s.invoice())) {
                    out.add("invoice");
                }
            }
            default -> out.add("type");
        }
        if (out.isEmpty() && !message.equals(stored)) {
            out.add("content");            // defensive: every field is compared above
        }
        return out;
    }

    /** The record is not visible in the message's tenant: a failure the durable not-found budget decides on. */
    private RecordNotVisibleException notVisible(Delivery d, LedgerEvent message, String what) {
        return new RecordNotVisibleException("no " + what + " " + message.recordId() + " in tenant "
                + message.tenantId() + " (delivery attempt " + d.attempt() + ")");
    }

    // ---- writes -------------------------------------------------------------------------------------------------

    private Quarantined quarantine(Delivery d, Reason reason, String detail, LedgerEvent claimed) {
        boolean inserted = quarantine.record(group, d.topic(), d.topicId(), d.partition(), d.offset(), d.key(), d.value(), reason,
                detail, claimed == null ? null : claimed.eventId(), claimed == null ? null : claimed.tenantId().value());
        return new Quarantined(reason, inserted);
    }

    private ProcessedEventRepository.Marker marker(Delivery d, LedgerEvent verified, String outcome) {
        // The digest of the canonical encoding of the verified notification: byte for byte the genuine one (the
        // message may only differ in ways the codec tolerates, and V7 checks this digest against SQL's own bytes).
        return new ProcessedEventRepository.Marker(group, verified.eventId(), verified.tenantId(), verified.type(),
                verified.recordId(), verified.recordHash(), PayloadHash.of(sha256(EventCodec.serialize(verified))),
                outcome, d.topic(), d.partition(), d.offset(), null);
    }

    private static byte[] sha256(byte[] bytes) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(bytes);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
