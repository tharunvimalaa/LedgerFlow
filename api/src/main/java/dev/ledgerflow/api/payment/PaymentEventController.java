package dev.ledgerflow.api.payment;

import dev.ledgerflow.api.payment.PaymentEventDtos.AllocationView;
import dev.ledgerflow.api.payment.PaymentEventDtos.IngestionView;
import dev.ledgerflow.api.payment.PaymentEventDtos.PaymentEventAccepted;
import dev.ledgerflow.api.payment.PaymentEventDtos.PaymentEventRequest;
import dev.ledgerflow.api.payment.PaymentEventDtos.PaymentEventStatusView;
import dev.ledgerflow.api.payment.PaymentEventDtos.PaymentView;
import dev.ledgerflow.api.payment.PaymentEventDtos.ReconciliationView;
import dev.ledgerflow.api.payment.PaymentEventDtos.RecordedIngestionView;
import dev.ledgerflow.api.payment.PaymentEventDtos.ReviewItemSummary;
import dev.ledgerflow.api.payment.PaymentEventDtos.SubmittedView;
import dev.ledgerflow.api.ops.ApiMetrics;
import dev.ledgerflow.api.web.ApiException;
import dev.ledgerflow.api.web.ErrorCode;
import dev.ledgerflow.api.web.JsonValues;
import dev.ledgerflow.api.web.QueryParams;
import dev.ledgerflow.api.web.RequestFields;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import dev.ledgerflow.domain.payment.PaymentEvent;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.domain.reconciliation.ExceptionReason;
import dev.ledgerflow.domain.reconciliation.ReconciliationOutcome;
import dev.ledgerflow.persistence.IngestionResult;
import dev.ledgerflow.persistence.PaymentEventQuery;
import dev.ledgerflow.persistence.PaymentIntake;
import dev.ledgerflow.persistence.PaymentRepository;
import dev.ledgerflow.persistence.ReadSnapshot;
import dev.ledgerflow.persistence.ReconciliationService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import java.net.URI;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Payment-event endpoints. Ingestion and reconciliation are {@link PaymentIntake#accept}: the
 * unchanged 1C ingestion transaction, then the unchanged 1D reconciliation transaction. The two
 * are reported separately, so a reconciliation failure is never presented as a failed ingestion.
 * In asynchronous processing (Stage 2C.1) only the ingestion transaction runs and the reconciliation
 * is reported as DEFERRED; status codes, idempotency outcomes, the status URL and the post-commit
 * read are unchanged.
 */
@RestController
@RequestMapping("/v1/payment-events")
public class PaymentEventController {

    private static final Logger log = LoggerFactory.getLogger(PaymentEventController.class);
    private static final String RECOVERY = "the delivery is durably accepted, but this reconciliation attempt failed;"
            + " the payment's current state is not known from this attempt (see payment, or status_url);"
            + " resubmitting this identical event (a replay) or the recovery sweep evaluates it again";
    static final String DEFERRED = "asynchronous processing: this request recorded the delivery and its notification"
            + " and did not perform reconciliation; the reconciliation worker or the recovery sweeper evaluates the"
            + " payment. DEFERRED says nothing about the payment's current state (see payment, or status_url)";

    private final PaymentIntake intake;
    private final PaymentRepository payments;
    private final PaymentEventQuery events;
    private final ApiMetrics metrics;

    PaymentEventController(PaymentIntake intake, PaymentRepository payments, PaymentEventQuery events,
                           ApiMetrics metrics) {
        this.metrics = Objects.requireNonNull(metrics);
        this.intake = Objects.requireNonNull(intake);
        this.payments = Objects.requireNonNull(payments);
        this.events = Objects.requireNonNull(events);
    }

    /**
     * 202 for an accepted delivery or a legitimate duplicate (identical replay, or the same payment
     * under a new event id). 409 when the event id or the payment ref was already used with
     * different content: the conflict evidence is durable, and the delivery had no financial effect.
     */
    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<PaymentEventAccepted> submit(TenantId tenant, @Valid @RequestBody PaymentEventRequest body,
                                                HttpServletRequest request) {
        QueryParams.allowOnly(request, Set.of());
        PaymentSubmission submission = toSubmission(tenant, body);
        PaymentIntake.Acceptance acceptance = intake.accept(submission);
        IngestionResult ingested = acceptance.ingestion();
        IngestionView ingestion = IngestionView.of(ingested);
        String statusUrl = "/v1/payment-events/" + ingested.ingestId();

        switch (ingested.outcome()) {
            case PAYMENT_CONFLICT -> {
                metrics.acknowledged(ApiMetrics.Kind.PAYMENT_EVENT, ApiMetrics.Outcome.CONFLICT);
                Map<String, Object> members = new LinkedHashMap<>();
                members.put("ingestion", ingestion);
                members.put("status_url", statusUrl);
                throw new ApiException(ErrorCode.PAYMENT_CONFLICT, "payment " + submission.source() + "/"
                        + submission.paymentRef() + " already exists with different business fields; this delivery"
                        + " was recorded with conflict evidence and a review item, and had no financial effect",
                        members);
            }
            case EVENT_CONFLICT -> {
                metrics.acknowledged(ApiMetrics.Kind.PAYMENT_EVENT, ApiMetrics.Outcome.CONFLICT);
                Map<String, Object> members = new LinkedHashMap<>();
                members.put("ingestion", ingestion);
                members.put("original_status_url", statusUrl);
                throw new ApiException(ErrorCode.EVENT_ID_CONFLICT, "event " + submission.source() + "/"
                        + submission.eventId() + " was already received with a different payload; the original"
                        + " delivery stands, and this attempt was recorded only as conflict evidence", members);
            }
            case ACCEPTED, DUPLICATE_PAYMENT -> metrics.acknowledged(ApiMetrics.Kind.PAYMENT_EVENT,
                    ingested.outcome() == IngestionResult.Outcome.ACCEPTED && !ingested.replayed()
                            ? ApiMetrics.Outcome.CREATED : ApiMetrics.Outcome.REPLAYED);
        }
        // Both transactions are done and the delivery is durable. Reading the payment back is enrichment only:
        // if it fails, 202 and the status URL are still returned, and the state is reported as unavailable
        // rather than guessed (a failed reconciliation attempt does not mean the payment is still pending).
        PaymentView payment = readPayment(tenant, ingested.paymentId());
        return ResponseEntity.accepted().location(URI.create(statusUrl))
                .body(new PaymentEventAccepted(ingested.ingestId(), statusUrl, ingestion, reconciliation(acceptance),
                        payment != null ? "CURRENT" : "UNAVAILABLE", payment));
    }

    private PaymentView readPayment(TenantId tenant, UUID paymentId) {
        try {
            return payments.findById(tenant, paymentId).map(PaymentView::of).orElse(null);
        } catch (RuntimeException e) {
            log.warn("post-commit payment read failed for {}; reporting its state as unavailable ({})", paymentId,
                    e.getClass().getSimpleName());
            return null;
        }
    }

    @GetMapping("/{id}")
    PaymentEventStatusView status(TenantId tenant, @PathVariable UUID id, HttpServletRequest request) {
        QueryParams.allowOnly(request, Set.of());
        ReadSnapshot.Snapshot<PaymentEventQuery.Details> read = events.find(tenant, id)
                .orElseThrow(() -> ApiException.notFound("payment event"));
        PaymentEventQuery.Details d = read.value();
        PaymentEvent e = d.event();
        return new PaymentEventStatusView(e.id(), JsonValues.timestamp(read.asOf()), PaymentSubmission.TYPE,
                e.submission().schemaVersion(), e.source(), e.eventId(), JsonValues.timestamp(e.receivedAt()),
                SubmittedView.of(e.submission()), RecordedIngestionView.of(e),
                d.payment() == null ? null : PaymentView.of(d.payment()),
                d.allocations().stream().map(AllocationView::of).toList(),
                d.openIssues().stream().map(ReviewItemSummary::of).toList());
    }

    private static ReconciliationView reconciliation(PaymentIntake.Acceptance acceptance) {
        if (acceptance.deferred()) {
            return new ReconciliationView("DEFERRED", null, null, null, null, null, null, null, DEFERRED);
        }
        if (!acceptance.reconciliationAttempted()) {
            return new ReconciliationView("NOT_ATTEMPTED", null, null, null, null, null, null, null, null);
        }
        ReconciliationService.Failure failure = acceptance.reconciliationFailure();
        if (failure != null) {
            return new ReconciliationView("FAILED", null, null, null, null, null, failure.kind().name(),
                    failure.retryable(), RECOVERY);
        }
        ReconciliationOutcome outcome = acceptance.reconciliation();
        return switch (outcome) {
            case ReconciliationOutcome.Matched m -> new ReconciliationView("COMPLETED", m.code(), m.invoiceId(),
                    JsonValues.money(m.applied().amountMinor()), JsonValues.money(m.residual().amountMinor()),
                    m.residual().isPositive() ? ExceptionReason.OVERPAYMENT : null,
                    null, null, null);
            case ReconciliationOutcome.NeedsReview r -> new ReconciliationView("COMPLETED", r.code(), null, null, null,
                    r.reason(), null, null, null);
            case ReconciliationOutcome.AwaitingInvoice _, ReconciliationOutcome.Unchanged _,
                 ReconciliationOutcome.Duplicate _ -> new ReconciliationView("COMPLETED", outcome.code(), null, null,
                    null, null, null, null, null);
        };
    }

    private static PaymentSubmission toSubmission(TenantId tenant, PaymentEventRequest body) {
        RequestFields fields = new RequestFields();
        if (body.schemaVersion() != PaymentSubmission.SCHEMA_VERSION_1) {
            fields.reject("schema_version", "must be " + PaymentSubmission.SCHEMA_VERSION_1);
        }
        if (!PaymentSubmission.TYPE.equals(body.type())) {
            fields.reject("type", "must be \"" + PaymentSubmission.TYPE + "\"");
        }
        if (body.invoiceSource() != null && body.invoiceRef() == null) {
            fields.reject("invoice_source", "requires invoice_ref");
        }
        CurrencyCode currency = fields.currency("currency", body.currency());
        Money amount = fields.positiveAmount("amount_minor", body.amountMinor(), currency);
        Instant occurredAt = fields.timestamp("occurred_at", body.occurredAt());
        fields.throwIfAny();
        InvoiceReference ref = InvoiceReference.ofNullable(body.invoiceSource(), body.invoiceRef());
        return new PaymentSubmission(tenant, body.source(), body.eventId(), body.schemaVersion(), body.paymentRef(),
                ref, amount, occurredAt);
    }
}
