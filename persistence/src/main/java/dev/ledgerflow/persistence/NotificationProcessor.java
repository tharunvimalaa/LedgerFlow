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
 */
public class NotificationProcessor {

    /** Bounds of one notification's processing. */
    public record Limits(int notFoundAttempts, int wakeBatch, int maxWakeRounds) {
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
        }

        public static Limits defaults() {
            return new Limits(5, InvoiceIssuanceService.DEFAULT_WAKE_LIMIT, 10);
        }
    }

    /**
     * One Kafka record as received. {@code topicId} is the Kafka id of the topic incarnation the consumer verified
     * for the assignment that delivered it (ADR-0017): required, so nothing can be quarantined without a known
     * incarnation. {@code attempt} counts deliveries of this offset to this consumer in this assignment, from 1.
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
    public sealed interface Result permits Completed, AlreadyComplete, Quarantined {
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

        WakeIncompleteException(String message) {
            super(message);
        }
    }

    private final String group;
    private final Limits limits;
    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final ReconciliationService reconciliation;
    private final ProcessedEventRepository processed;
    private final QuarantineRepository quarantine;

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
    }

    public String group() {
        return group;
    }

    public Result process(Delivery d) {
        Objects.requireNonNull(d, "delivery");
        if (TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("NotificationProcessor owns its transactions; do not call it inside another");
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
        return switch (event) {
            case InvoiceCreated invoice -> onInvoice(d, invoice);
            case PaymentReceived payment -> onPayment(d, payment);
        };
    }

    // ---- invoice.created --------------------------------------------------------------------------------------

    private Result onInvoice(Delivery d, InvoiceCreated message) {
        Optional<InvoiceCreated> stored = storedInvoice(message.tenantId(), message.recordId());
        if (stored.isEmpty()) {
            return notVisible(d, message, "invoice");
        }
        List<String> differences = differences(message, stored.get());
        if (!differences.isEmpty()) {
            return quarantine(d, Reason.RECORD_MISMATCH, "invoice " + message.recordId() + " differs from the message: "
                    + String.join(", ", differences), message);
        }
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
                throw new WakeIncompleteException(woken.failures().size() + " waiting payment(s) failed, first "
                        + first.paymentId() + " (" + first.kind() + ", sqlState " + first.sqlState() + ")");
            }
            drained = !woken.limitReached();
        }
        if (!drained) {
            throw new WakeIncompleteException("more than " + limits.maxWakeRounds() * limits.wakeBatch()
                    + " waiting payments; continuing on redelivery");
        }
        ProcessedEventRepository.Marker marker = marker(d, message, "WAKE_COMPLETE");
        tx.executeWithoutResult(s -> processed.insertIfAbsent(marker));   // V7: refused while any payment waits
        return new Completed(message.type(), message.eventId(), marker.outcome());
    }

    // ---- payment.received -------------------------------------------------------------------------------------

    private Result onPayment(Delivery d, PaymentReceived message) {
        Optional<StoredDelivery> stored = storedDelivery(message.tenantId(), message.recordId());
        if (stored.isEmpty()) {
            return notVisible(d, message, "payment delivery");
        }
        List<String> differences = differences(message, stored.get().notification());
        if (!differences.isEmpty()) {
            return quarantine(d, Reason.RECORD_MISMATCH, "payment delivery " + message.recordId()
                    + " differs from the message: " + String.join(", ", differences), message);
        }
        String status = stored.get().status();
        if (!status.equals("PROCESSED") && !status.equals("DUPLICATE_PAYMENT")) {
            return quarantine(d, Reason.RECORD_NOT_ELIGIBLE, "payment delivery " + message.recordId() + " is " + status
                    + "; only accepted or duplicate deliveries may trigger reconciliation", message);
        }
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

    private Result notVisible(Delivery d, LedgerEvent message, String what) {
        String detail = "no " + what + " " + message.recordId() + " in tenant " + message.tenantId();
        if (d.attempt() < limits.notFoundAttempts()) {
            throw new RecordNotVisibleException(detail + " (attempt " + d.attempt() + " of "
                    + limits.notFoundAttempts() + ")");
        }
        return quarantine(d, Reason.RECORD_NOT_FOUND, detail + " after " + d.attempt() + " attempts", message);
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
