package dev.ledgerflow.api.processing;

import dev.ledgerflow.api.web.JsonValues;
import dev.ledgerflow.api.web.QueryParams;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.persistence.NotificationMode;
import dev.ledgerflow.persistence.ProcessingMode;
import dev.ledgerflow.persistence.ProcessingStatusQuery;
import dev.ledgerflow.persistence.ReadSnapshot;
import jakarta.servlet.http.HttpServletRequest;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * {@code GET /v1/processing/status} (Stage 3B, ADR-0025): what the processing pipeline has recorded for the caller's
 * tenant, kept apart from the financial reconciliation state that {@code /v1/dashboard/summary} and the payment
 * endpoints show.
 *
 * <p>Every block says whether it is {@code AVAILABLE} (a measured value, which may be zero),
 * {@code NOT_APPLICABLE} (the thing does not exist in this configuration: its figures are null, never zero) or
 * {@code UNAVAILABLE} (it exists but this API cannot know it). Nothing is estimated: no throughput, no history, no
 * worker liveness and no Kafka figure is ever invented; the API does not talk to Kafka.
 */
@RestController
@RequestMapping("/v1/processing")
public class ProcessingStatusController {

    static final String CONSISTENCY = "SNAPSHOT";
    static final String AVAILABLE = "AVAILABLE";
    static final String NOT_APPLICABLE = "NOT_APPLICABLE";
    static final String UNAVAILABLE = "UNAVAILABLE";

    /**
     * @param processingMode             SYNCHRONOUS or ASYNCHRONOUS, as configured on the API instance that answered
     * @param notificationMode           NONE or OUTBOX, likewise
     * @param reconciliationPerformedBy  REQUEST (the request reconciles before it answers) or WORKERS_AND_SWEEPER
     * @param consumerGroup              the Kafka consumer group whose processed markers are counted
     */
    public record ConfigurationView(String processingMode, String notificationMode, String reconciliationPerformedBy,
                                    String consumerGroup) {
    }

    /**
     * Payments that still need a reconciliation attempt. Derived from payments and invoices, so it applies in both
     * modes. {@code waitingForInvoice} is not a backlog: those payments wait, correctly, for an invoice that does not
     * exist yet.
     */
    public record BacklogView(String availability, String reason, long pendingEvaluation,
                              long awaitingResolvableInvoice, long total, String oldestSince, long waitingForInvoice) {
    }

    /** Transactional outbox rows of this tenant; every figure null unless AVAILABLE. */
    public record OutboxView(String availability, String reason, Long pending, Long leased, Long retrying, Long published,
                             String oldestPendingSince, String lastPublishedAt) {
    }

    public record ProcessedView(long total, long invoiceCreated, long paymentReceived) {
    }

    /**
     * Notifications processed by the consumer group; null figures unless AVAILABLE.
     *
     * @param publishedNotProcessed published notifications with no processed marker in the group. It includes parked
     *                              notifications (parked is not processed) and notifications simply not consumed yet
     */
    public record NotificationProcessingView(String availability, String reason, ProcessedView processed,
                                             Long publishedNotProcessed, String lastProcessedAt) {
    }

    /**
     * Notifications the consumer stopped retrying. {@code parkedEver} is history: every notification ever parked,
     * including those since recovered. {@code unresolved} is the work needing attention now: parked and not
     * RECOVERED (not enrolled, scheduled, leased, or in manual review). {@code recovered} is the rest.
     * {@code unresolved + recovered = parkedEver}. {@code byRecovery} always has every key when AVAILABLE and its
     * values sum to {@code parkedEver}. A dashboard must alert on {@code unresolved}, never on {@code parkedEver}.
     */
    public record ParkedView(String availability, String reason, Long parkedEver, Long unresolved, Long recovered,
                             Map<String, Long> byRecovery) {
    }

    public record MetricView(String availability, String reason) {
    }

    /**
     * @param asOf        when the snapshot was taken; ages are measured against it, by the client
     * @param consistency always SNAPSHOT
     * @param notProvided metrics this endpoint never provides, with the reason
     */
    public record ProcessingStatusView(String asOf, String consistency, ConfigurationView configuration,
                                       BacklogView reconciliationBacklog, OutboxView outbox,
                                       NotificationProcessingView notificationProcessing, ParkedView parkedNotifications,
                                       Map<String, MetricView> notProvided) {
    }

    private static final String NO_NOTIFICATIONS = "this API instance runs with notifications.mode=none and no"
            + " notification was ever written for this tenant: there is no outbox, no Kafka consumer and no parking";
    private static final String EARLIER_NOTIFICATIONS = "this API instance runs with notifications.mode=none, but this"
            + " tenant has notifications written earlier; the figures describe those rows";

    private final ProcessingStatusQuery status;
    private final ProcessingMode processing;
    private final NotificationMode notifications;
    private final String consumerGroup;

    ProcessingStatusController(ProcessingStatusQuery status, ProcessingMode processing, NotificationMode notifications,
                               @Value("${ledgerflow.status.consumer-group:" + ProcessingStatusQuery.DEFAULT_CONSUMER_GROUP
                                       + "}") String consumerGroup) {
        this.status = Objects.requireNonNull(status);
        this.processing = Objects.requireNonNull(processing);
        this.notifications = Objects.requireNonNull(notifications);
        this.consumerGroup = Objects.requireNonNull(consumerGroup);
    }

    @GetMapping("/status")
    ProcessingStatusView status(TenantId tenant, HttpServletRequest request) {
        QueryParams.allowOnly(request, Set.of());
        ReadSnapshot.Snapshot<ProcessingStatusQuery.Status> read = status.status(tenant, consumerGroup);
        ProcessingStatusQuery.Status s = read.value();

        boolean writing = notifications == NotificationMode.OUTBOX;
        boolean applicable = writing || s.outbox().total() > 0;
        String reason = applicable ? (writing ? null : EARLIER_NOTIFICATIONS) : NO_NOTIFICATIONS;
        String availability = applicable ? AVAILABLE : NOT_APPLICABLE;

        ProcessingStatusQuery.Backlog b = s.backlog();
        BacklogView backlog = new BacklogView(AVAILABLE, null, b.pendingEvaluation(), b.awaitingResolvableInvoice(),
                b.total(), JsonValues.timestamp(b.oldestBacklogSince()), b.waitingForInvoice());

        OutboxView outbox;
        NotificationProcessingView processed;
        ParkedView parked;
        if (applicable) {
            ProcessingStatusQuery.Outbox o = s.outbox();
            ProcessingStatusQuery.Consumption c = s.consumption();
            ProcessingStatusQuery.Parked p = s.parked();
            outbox = new OutboxView(availability, reason, o.pending(), o.leased(), o.retrying(), o.published(),
                    JsonValues.timestamp(o.oldestPendingSince()), JsonValues.timestamp(o.lastPublishedAt()));
            processed = new NotificationProcessingView(availability, reason,
                    new ProcessedView(c.processed(), c.processedInvoices(), c.processedPayments()),
                    c.publishedNotProcessed(), JsonValues.timestamp(c.lastProcessedAt()));
            Map<String, Long> by = new LinkedHashMap<>();
            p.byRecovery().forEach((k, v) -> by.put(k.name(), v));
            long recovered = by.get("RECOVERED");
            parked = new ParkedView(availability, reason, p.total(), Math.subtractExact(p.total(), recovered), recovered, by);
        } else {
            outbox = new OutboxView(availability, reason, null, null, null, null, null, null);
            processed = new NotificationProcessingView(availability, reason, null, null, null);
            parked = new ParkedView(availability, reason, null, null, null, null);
        }

        Map<String, MetricView> notProvided = new LinkedHashMap<>();
        notProvided.put("worker_liveness", processing == ProcessingMode.SYNCHRONOUS && !applicable
                ? new MetricView(NOT_APPLICABLE, "requests reconcile in this mode; no worker is required")
                : new MetricView(UNAVAILABLE, "workers record no heartbeat and the API does not contact them;"
                        + " worker health is a later stage"));
        notProvided.put("kafka_consumer_lag", applicable
                ? new MetricView(UNAVAILABLE, "the API does not contact Kafka; published_not_processed is the"
                        + " PostgreSQL-side measure")
                : new MetricView(NOT_APPLICABLE, "no Kafka notifications exist for this tenant"));
        notProvided.put("throughput", new MetricView(UNAVAILABLE, "no rate or history is recorded; none is estimated"));
        notProvided.put("history", new MetricView(UNAVAILABLE, "only current state is stored; no time series exists"));

        return new ProcessingStatusView(JsonValues.timestamp(read.asOf()), CONSISTENCY,
                new ConfigurationView(processing.name(), notifications.name(),
                        processing == ProcessingMode.SYNCHRONOUS ? "REQUEST" : "WORKERS_AND_SWEEPER", consumerGroup),
                backlog, outbox, processed, parked, notProvided);
    }
}
