package dev.ledgerflow.persistence;

import java.util.Locale;
import java.util.Objects;

/**
 * Who reconciles a newly recorded invoice or payment delivery (Stage 2C.1, ADR-0016).
 *
 * <p>Independent of {@link NotificationMode}, but not every combination is valid:
 * <table>
 *   <caption>Valid combinations</caption>
 *   <tr><th>processing</th><th>notifications</th><th>meaning</th></tr>
 *   <tr><td>SYNCHRONOUS</td><td>NONE</td><td>the Stage 1 path; the default</td></tr>
 *   <tr><td>SYNCHRONOUS</td><td>OUTBOX</td><td>diagnostic: reconciles inline and also announces (2B)</td></tr>
 *   <tr><td>ASYNCHRONOUS</td><td>OUTBOX</td><td>accepts durably, announces, reconciles later (worker, sweeper)</td></tr>
 *   <tr><td>ASYNCHRONOUS</td><td>NONE</td><td><b>refused</b>: nothing would ever tell a worker; only the
 *       sweeper would find the work</td></tr>
 * </table>
 * {@link #requireCompatible} enforces the table; every service that accepts a mode calls it in its constructor, so
 * an incompatible configuration fails at startup and never on a request.
 */
public enum ProcessingMode {
    /**
     * The request reconciles: a payment is matched, or a new invoice wakes its waiting payments, in transactions
     * that follow the committed ingestion or issuance, before the response is written. The default.
     */
    SYNCHRONOUS,
    /**
     * The request only records: invoice and journal, or delivery and receipt, plus their outbox notification, in
     * one transaction. No reconciliation runs in the request; the Kafka reconciliation worker reacts to the
     * notification and the recovery sweeper finds anything it missed, both directly from PostgreSQL. Requires
     * {@link NotificationMode#OUTBOX}.
     */
    ASYNCHRONOUS;

    /** @throws IllegalStateException for {@code ASYNCHRONOUS} without {@link NotificationMode#OUTBOX} */
    public static void requireCompatible(ProcessingMode processing, NotificationMode notifications) {
        Objects.requireNonNull(processing, "processing");
        Objects.requireNonNull(notifications, "notifications");
        if (processing == ASYNCHRONOUS && notifications != NotificationMode.OUTBOX) {
            throw new IllegalStateException("asynchronous processing requires transactional outbox notifications "
                    + "(ledgerflow.notifications.mode=outbox): without them no worker is ever told about new records");
        }
    }

    /** {@code synchronous} or {@code asynchronous}, case and surrounding blanks ignored; anything else is refused. */
    public static ProcessingMode parse(String value) {
        String v = Objects.requireNonNull(value, "processing mode").strip().toLowerCase(Locale.ROOT);
        return switch (v) {
            case "synchronous" -> SYNCHRONOUS;
            case "asynchronous" -> ASYNCHRONOUS;
            default -> throw new IllegalArgumentException(
                    "ledgerflow.processing.mode must be synchronous or asynchronous, was " + value);
        };
    }
}
