package dev.ledgerflow.api.payment;

import dev.ledgerflow.api.payment.PaymentEventDtos.PaymentView;
import dev.ledgerflow.api.web.ApiException;
import dev.ledgerflow.api.web.ApiPatterns;
import dev.ledgerflow.api.web.JsonValues;
import dev.ledgerflow.api.web.Paging;
import dev.ledgerflow.api.web.QueryParams;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.payment.Payment;
import dev.ledgerflow.domain.payment.PaymentStatus;
import dev.ledgerflow.domain.payment.ReconciliationState;
import dev.ledgerflow.persistence.PaymentRepository;
import dev.ledgerflow.persistence.PaymentTimelineQuery;
import dev.ledgerflow.persistence.ReadSnapshot;
import jakarta.servlet.http.HttpServletRequest;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Payment read endpoints (Stage 3B): the listing, one payment with the counts of what is recorded about it, and its
 * timeline. Read-only: nothing here reconciles, allocates or changes a payment. The business state shown is the
 * reconciliation outcome already stored; whether processing is still pending anywhere is a separate question
 * answered by {@code /v1/processing/status}.
 */
@RestController
@RequestMapping("/v1/payments")
public class PaymentController {

    static final Paging.Limits LIST_LIMITS = new Paging.Limits(50, 200);
    static final Paging.Limits TIMELINE_LIMITS = new Paging.Limits(100, 500);
    private static final Set<String> LIST_PARAMETERS = Set.of("reconciliation_state", "status", "source",
            "payment_ref", "invoice_source", "invoice_ref", "occurred_from", "occurred_to", "order", "cursor", "limit");

    public record PaymentPage(List<PaymentView> items, String nextCursor, int limit) {
    }

    /** Exact counts of what is recorded about a payment, from the same snapshot as its state. */
    public record RecordsView(long deliveries, long eventIdReuses, long allocations, long reviewItems,
                              long openReviewItems) {
    }

    public record Links(String self, String timeline) {
        static Links of(UUID id) {
            return new Links("/v1/payments/" + id, "/v1/payments/" + id + "/timeline");
        }
    }

    /**
     * @param asOf        the snapshot the payment and its counts were read from
     * @param consistency always SNAPSHOT
     */
    public record PaymentDetailView(String asOf, String consistency, PaymentView payment, RecordsView records,
                                    Links links) {
    }

    public record TimelineEntryView(String recordedAt, String kind, UUID entryId, String eventSource, String eventId,
                                    String detail, String amountMinor, String currency, UUID journalId,
                                    UUID invoiceId, String invoiceSource, String invoiceRef) {
        static TimelineEntryView of(PaymentTimelineQuery.Entry e) {
            return new TimelineEntryView(JsonValues.timestamp(e.recordedAt()), e.kind().name(), e.entryId(),
                    e.eventSource(), e.eventId(), e.detail(), JsonValues.money(e.amount()), e.currency(),
                    e.journalId(), e.invoiceId(), e.invoiceSource(), e.invoiceRef());
        }
    }

    public record TimelinePage(String asOf, PaymentView payment, List<TimelineEntryView> entries, String nextCursor,
                               int limit) {
    }

    private final PaymentRepository payments;
    private final PaymentTimelineQuery timeline;

    PaymentController(PaymentRepository payments, PaymentTimelineQuery timeline) {
        this.payments = Objects.requireNonNull(payments);
        this.timeline = Objects.requireNonNull(timeline);
    }

    /**
     * Payments in id order (creation order), ascending by default or newest first with {@code order=desc}, filtered
     * by any combination of the parameters (all exact, except the half-open occurred range).
     */
    @GetMapping
    PaymentPage list(TenantId tenant,
                     @RequestParam(name = "reconciliation_state", required = false) String reconciliationState,
                     @RequestParam(required = false) String status, @RequestParam(required = false) String source,
                     @RequestParam(name = "payment_ref", required = false) String paymentRef,
                     @RequestParam(name = "invoice_source", required = false) String invoiceSource,
                     @RequestParam(name = "invoice_ref", required = false) String invoiceRef,
                     @RequestParam(name = "occurred_from", required = false) String occurredFrom,
                     @RequestParam(name = "occurred_to", required = false) String occurredTo,
                     @RequestParam(required = false) String order, @RequestParam(required = false) String cursor,
                     @RequestParam(required = false) String limit, HttpServletRequest request) {
        QueryParams.allowOnly(request, LIST_PARAMETERS);
        PaymentRepository.Filter filter = new PaymentRepository.Filter(
                QueryParams.enumValue("status", status, PaymentStatus.class),
                QueryParams.enumValue("reconciliation_state", reconciliationState, ReconciliationState.class),
                QueryParams.text("source", source, ApiPatterns.SOURCE),
                QueryParams.text("payment_ref", paymentRef, ApiPatterns.REFERENCE),
                QueryParams.text("invoice_source", invoiceSource, ApiPatterns.SOURCE),
                QueryParams.text("invoice_ref", invoiceRef, ApiPatterns.REFERENCE),
                QueryParams.timestamp("occurred_from", occurredFrom),
                QueryParams.timestamp("occurred_to", occurredTo));
        if (filter.occurredFrom() != null && filter.occurredTo() != null
                && !filter.occurredFrom().isBefore(filter.occurredTo())) {
            throw ApiException.invalidParameter("occurred_to", "must be after occurred_from");
        }
        boolean descending = descending(order);
        int size = LIST_LIMITS.parse(limit);
        // The scope (a bounded digest) binds a cursor to its tenant, every filter and the order, so it cannot be reused.
        String scope = Paging.scope("payments", tenant.value(), orEmpty(status),
                orEmpty(reconciliationState), orEmpty(source), orEmpty(paymentRef), orEmpty(invoiceSource),
                orEmpty(invoiceRef), filter.occurredFrom() == null ? "" : filter.occurredFrom().toString(),
                filter.occurredTo() == null ? "" : filter.occurredTo().toString(), descending ? "desc" : "asc");
        List<String> key = Paging.decode(scope, cursor, 1);
        UUID after = key == null ? null : cursorUuid(key.getFirst());

        List<Payment> rows = payments.page(tenant, filter, after, descending, size + 1);
        boolean more = rows.size() > size;
        List<Payment> page = more ? rows.subList(0, size) : rows;
        String next = more ? Paging.encode(scope, page.getLast().id().toString()) : null;
        return new PaymentPage(page.stream().map(PaymentView::of).toList(), next, size);
    }

    @GetMapping("/{id}")
    PaymentDetailView get(TenantId tenant, @PathVariable UUID id, HttpServletRequest request) {
        QueryParams.allowOnly(request, Set.of());
        ReadSnapshot.Snapshot<PaymentTimelineQuery.Detail> read = timeline.detail(tenant, id)
                .orElseThrow(() -> ApiException.notFound("payment"));
        PaymentTimelineQuery.Counts c = read.value().counts();
        return new PaymentDetailView(JsonValues.timestamp(read.asOf()), "SNAPSHOT", PaymentView.of(read.value().payment()),
                new RecordsView(c.deliveries(), c.eventIdReuses(), c.allocations(), c.reviewItems(),
                        c.openReviewItems()), Links.of(id));
    }

    @GetMapping("/{id}/timeline")
    TimelinePage timeline(TenantId tenant, @PathVariable UUID id, @RequestParam(required = false) String cursor,
                          @RequestParam(required = false) String limit, HttpServletRequest request) {
        QueryParams.allowOnly(request, Set.of("cursor", "limit"));
        int size = TIMELINE_LIMITS.parse(limit);
        String scope = Paging.scope("payment-timeline", tenant.value(), id.toString());
        List<String> key = Paging.decode(scope, cursor, 3);
        PaymentTimelineQuery.PageKey after = null;
        if (key != null) {
            try {
                after = new PaymentTimelineQuery.PageKey(Instant.parse(key.get(0)), Integer.parseInt(key.get(1)),
                        UUID.fromString(key.get(2)));
            } catch (IllegalArgumentException | DateTimeParseException e) {
                throw Paging.invalidCursor();
            }
        }
        ReadSnapshot.Snapshot<PaymentTimelineQuery.Page> read = timeline.page(tenant, id, after, size + 1)
                .orElseThrow(() -> ApiException.notFound("payment"));
        List<PaymentTimelineQuery.Entry> rows = read.value().entries();
        boolean more = rows.size() > size;
        List<PaymentTimelineQuery.Entry> page = more ? rows.subList(0, size) : rows;
        String next = null;
        if (more) {
            PaymentTimelineQuery.PageKey last = page.getLast().key();
            next = Paging.encode(scope, last.recordedAt().toString(), Integer.toString(last.rank()),
                    last.entryId().toString());
        }
        return new TimelinePage(JsonValues.timestamp(read.asOf()), PaymentView.of(read.value().payment()),
                page.stream().map(TimelineEntryView::of).toList(), next, size);
    }

    private static boolean descending(String order) {
        if (order == null || order.equals("asc")) {
            return false;
        }
        if (order.equals("desc")) {
            return true;
        }
        throw ApiException.invalidParameter("order", "must be asc or desc");
    }

    private static String orEmpty(String value) {
        return value == null ? "" : value;
    }

    private static UUID cursorUuid(String text) {
        try {
            return UUID.fromString(text);
        } catch (IllegalArgumentException e) {
            throw Paging.invalidCursor();
        }
    }
}
