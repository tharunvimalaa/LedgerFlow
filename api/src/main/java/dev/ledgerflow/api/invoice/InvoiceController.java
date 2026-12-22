package dev.ledgerflow.api.invoice;

import dev.ledgerflow.api.invoice.InvoiceDtos.CreateInvoiceRequest;
import dev.ledgerflow.api.invoice.InvoiceDtos.InvoicePage;
import dev.ledgerflow.api.invoice.InvoiceDtos.InvoiceView;
import dev.ledgerflow.api.invoice.InvoiceDtos.IssueInvoiceResponse;
import dev.ledgerflow.api.invoice.InvoiceDtos.Links;
import dev.ledgerflow.api.invoice.InvoiceDtos.PaymentFailureView;
import dev.ledgerflow.api.invoice.InvoiceDtos.TimelineEntryView;
import dev.ledgerflow.api.invoice.InvoiceDtos.TimelinePage;
import dev.ledgerflow.api.invoice.InvoiceDtos.WakeUpView;
import dev.ledgerflow.api.ops.ApiMetrics;
import dev.ledgerflow.api.web.ApiException;
import dev.ledgerflow.api.web.ApiPatterns;
import dev.ledgerflow.api.web.ErrorCode;
import dev.ledgerflow.api.web.JsonValues;
import dev.ledgerflow.api.web.Paging;
import dev.ledgerflow.api.web.QueryParams;
import dev.ledgerflow.api.web.RequestFields;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.Invoice;
import dev.ledgerflow.domain.invoice.InvoiceStatus;
import dev.ledgerflow.domain.invoice.InvoiceSubmission;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import dev.ledgerflow.persistence.InvoiceIssuanceService;
import dev.ledgerflow.persistence.InvoiceRepository;
import dev.ledgerflow.persistence.InvoiceTimelineQuery;
import dev.ledgerflow.persistence.ReadSnapshot;
import dev.ledgerflow.persistence.ReconciliationService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import java.net.URI;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Invoice endpoints. Issuance is {@link InvoiceIssuanceService}, unchanged: this class translates
 * HTTP to its submission and its result back to HTTP, and decides nothing financial itself.
 */
@RestController
@RequestMapping("/v1/invoices")
public class InvoiceController {

    private static final Logger log = LoggerFactory.getLogger(InvoiceController.class);
    static final Paging.Limits LIST_LIMITS = new Paging.Limits(50, 200);
    static final Paging.Limits TIMELINE_LIMITS = new Paging.Limits(100, 500);
    private static final String RECOVERY = "payments still waiting for this invoice stay AWAITING_INVOICE; repeating"
            + " this request (an identical replay) or the recovery sweep reconciles them";
    static final String DEFERRED = "asynchronous processing: this request recorded the invoice and its notification"
            + " and did not wake waiting payments; the reconciliation worker or the recovery sweeper does. DEFERRED"
            + " says nothing about whether any payment is still waiting";

    private final InvoiceIssuanceService issuance;
    private final InvoiceRepository invoices;
    private final InvoiceTimelineQuery timeline;
    private final ApiMetrics metrics;

    InvoiceController(InvoiceIssuanceService issuance, InvoiceRepository invoices, InvoiceTimelineQuery timeline,
                      ApiMetrics metrics) {
        this.metrics = Objects.requireNonNull(metrics);
        this.issuance = Objects.requireNonNull(issuance);
        this.invoices = Objects.requireNonNull(invoices);
        this.timeline = Objects.requireNonNull(timeline);
    }

    /**
     * 201 for a new invoice, 200 for an identical replay, 409 INVOICE_CONFLICT when the identity
     * (source, external_ref) already holds different content. A conflict writes nothing.
     */
    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    ResponseEntity<IssueInvoiceResponse> create(TenantId tenant, @Valid @RequestBody CreateInvoiceRequest body,
                                                HttpServletRequest request) {
        QueryParams.allowOnly(request, Set.of());
        InvoiceSubmission submission = toSubmission(tenant, body);
        InvoiceIssuanceService.Result result = issuance.issue(submission);
        if (result.outcome() == InvoiceIssuanceService.Outcome.CONFLICT) {
            metrics.acknowledged(ApiMetrics.Kind.INVOICE, ApiMetrics.Outcome.CONFLICT);
            Map<String, Object> members = new LinkedHashMap<>();
            members.put("conflicting_fields", conflictingFields(result.invoice(), submission));
            members.put("existing_invoice", InvoiceView.of(result.invoice()));
            throw new ApiException(ErrorCode.INVOICE_CONFLICT, "invoice " + submission.source() + "/"
                    + submission.externalRef() + " already exists with different content; nothing was changed",
                    members);
        }
        // The outcome is committed and fixed. Re-reading the invoice (to include wake-up allocations) is
        // enrichment only: if it fails or finds nothing, the outcome is still reported, with the snapshot the
        // issuance saw and an explicit marker. Never an error, which would hide a committed result.
        metrics.acknowledged(ApiMetrics.Kind.INVOICE, result.outcome() == InvoiceIssuanceService.Outcome.CREATED
                ? ApiMetrics.Outcome.CREATED : ApiMetrics.Outcome.REPLAYED);
        Invoice current = reread(tenant, result.invoice().id());
        Links links = Links.of(result.invoice().id());
        IssueInvoiceResponse response = new IssueInvoiceResponse(result.outcome().name(), result.journalId(),
                current != null ? "CURRENT" : "AS_OF_ISSUANCE", InvoiceView.of(current != null ? current : result.invoice()),
                wakeUp(result), links);
        if (result.outcome() == InvoiceIssuanceService.Outcome.CREATED) {
            return ResponseEntity.created(URI.create(links.self())).body(response);
        }
        return ResponseEntity.status(HttpStatus.OK).header(HttpHeaders.CONTENT_LOCATION, links.self()).body(response);
    }

    private Invoice reread(TenantId tenant, UUID id) {
        try {
            return invoices.findById(tenant, id).orElse(null);
        } catch (RuntimeException e) {
            log.warn("post-commit invoice read failed for {}; reporting the issuance snapshot ({})", id,
                    e.getClass().getSimpleName());
            return null;
        }
    }

    @GetMapping("/{id}")
    InvoiceView get(TenantId tenant, @PathVariable UUID id, HttpServletRequest request) {
        QueryParams.allowOnly(request, Set.of());
        return invoices.findById(tenant, id).map(InvoiceView::of).orElseThrow(() -> ApiException.notFound("invoice"));
    }

    /**
     * Invoices in id order (creation order), optionally of one status, source and/or external reference (exact
     * matches), so one invoice can be found by the reference its customer knows.
     */
    @GetMapping
    InvoicePage list(TenantId tenant, @RequestParam(required = false) String status,
                     @RequestParam(required = false) String source,
                     @RequestParam(name = "external_ref", required = false) String externalRef,
                     @RequestParam(required = false) String cursor, @RequestParam(required = false) String limit,
                     HttpServletRequest request) {
        QueryParams.allowOnly(request, Set.of("status", "source", "external_ref", "cursor", "limit"));
        InvoiceStatus filter = QueryParams.enumValue("status", status, InvoiceStatus.class);
        String sourceFilter = QueryParams.text("source", source, ApiPatterns.SOURCE);
        String refFilter = QueryParams.text("external_ref", externalRef, ApiPatterns.REFERENCE);
        int size = LIST_LIMITS.parse(limit);
        String scope = Paging.scope("invoices", tenant.value(), filter == null ? "" : filter.name(),
                sourceFilter == null ? "" : sourceFilter, refFilter == null ? "" : refFilter);
        List<String> key = Paging.decode(scope, cursor, 1);
        UUID after = key == null ? null : cursorUuid(key.getFirst());

        List<Invoice> rows = invoices.page(tenant, filter, sourceFilter, refFilter, after, size + 1);
        boolean more = rows.size() > size;
        List<Invoice> page = more ? rows.subList(0, size) : rows;
        String next = more ? Paging.encode(scope, page.getLast().id().toString()) : null;
        return new InvoicePage(page.stream().map(InvoiceView::of).toList(), next, size);
    }

    @GetMapping("/{id}/timeline")
    TimelinePage timeline(TenantId tenant, @PathVariable UUID id, @RequestParam(required = false) String cursor,
                          @RequestParam(required = false) String limit, HttpServletRequest request) {
        QueryParams.allowOnly(request, Set.of("cursor", "limit"));
        int size = TIMELINE_LIMITS.parse(limit);
        String scope = Paging.scope("timeline", tenant.value(), id.toString());
        List<String> key = Paging.decode(scope, cursor, 3);
        InvoiceTimelineQuery.PageKey after = null;
        if (key != null) {
            try {
                after = new InvoiceTimelineQuery.PageKey(Instant.parse(key.get(0)), Integer.parseInt(key.get(1)),
                        UUID.fromString(key.get(2)));
            } catch (IllegalArgumentException | DateTimeParseException e) {
                throw Paging.invalidCursor();
            }
        }
        ReadSnapshot.Snapshot<InvoiceTimelineQuery.Page> read = timeline.page(tenant, id, after, size + 1)
                .orElseThrow(() -> ApiException.notFound("invoice"));
        List<InvoiceTimelineQuery.Entry> rows = read.value().entries();
        boolean more = rows.size() > size;
        List<InvoiceTimelineQuery.Entry> page = more ? rows.subList(0, size) : rows;
        String next = null;
        if (more) {
            InvoiceTimelineQuery.PageKey last = page.getLast().key();
            next = Paging.encode(scope, last.recordedAt().toString(), Integer.toString(last.rank()),
                    last.entryId().toString());
        }
        return new TimelinePage(JsonValues.timestamp(read.asOf()), InvoiceView.of(read.value().invoice()),
                page.stream().map(TimelineEntryView::of).toList(), next, size);
    }

    static UUID cursorUuid(String text) {
        try {
            return UUID.fromString(text);
        } catch (IllegalArgumentException e) {
            throw Paging.invalidCursor();
        }
    }

    private static InvoiceSubmission toSubmission(TenantId tenant, CreateInvoiceRequest body) {
        RequestFields fields = new RequestFields();
        CurrencyCode currency = fields.currency("currency", body.currency());
        Money amount = fields.positiveAmount("amount_minor", body.amountMinor(), currency);
        Instant issuedAt = fields.timestamp("issued_at", body.issuedAt());
        Instant dueAt = fields.timestamp("due_at", body.dueAt());
        if (issuedAt != null && dueAt != null && dueAt.isBefore(issuedAt)) {
            fields.reject("due_at", "must not be before issued_at");
        }
        fields.throwIfAny();
        return new InvoiceSubmission(tenant, body.source(), body.externalRef(), amount, issuedAt, dueAt);
    }

    private static List<String> conflictingFields(Invoice existing, InvoiceSubmission submitted) {
        List<String> fields = new ArrayList<>();
        if (existing.amount().currency() != submitted.amount().currency()) {
            fields.add("currency");
        }
        if (existing.amount().amountMinor() != submitted.amount().amountMinor()) {
            fields.add("amount_minor");
        }
        if (!existing.issuedAt().equals(submitted.issuedAt())) {
            fields.add("issued_at");
        }
        if (!Objects.equals(existing.dueAt(), submitted.dueAt())) {
            fields.add("due_at");
        }
        return fields;
    }

    private static WakeUpView wakeUp(InvoiceIssuanceService.Result result) {
        if (result.wakeDeferred()) {
            return new WakeUpView("DEFERRED", 0, 0, null, List.of(), null, null, DEFERRED);
        }
        if (result.wakeFailure() != null) {
            return new WakeUpView("FAILED", 0, 0, false, List.of(), result.wakeFailure().kind().name(),
                    result.wakeFailure().retryable(), RECOVERY);
        }
        ReconciliationService.BatchReport woken = result.woken();
        List<PaymentFailureView> failures = woken.failures().stream()
                .map(f -> new PaymentFailureView(f.paymentId(), f.kind().name(), f.retryable()))
                .toList();
        return new WakeUpView(failures.isEmpty() ? "COMPLETED" : "COMPLETED_WITH_FAILURES", woken.outcomes().size(),
                failures.size(), woken.limitReached(), failures, null, null, failures.isEmpty() ? null : RECOVERY);
    }
}
