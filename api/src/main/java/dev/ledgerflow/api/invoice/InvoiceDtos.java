package dev.ledgerflow.api.invoice;

import dev.ledgerflow.api.web.ApiPatterns;
import dev.ledgerflow.api.web.JsonValues;
import dev.ledgerflow.api.web.MinorUnits;
import dev.ledgerflow.domain.invoice.Invoice;
import dev.ledgerflow.domain.invoice.InvoiceStatus;
import dev.ledgerflow.persistence.InvoiceTimelineQuery;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.UUID;

/** Request and response bodies of the invoice endpoints. JSON names are snake_case. */
public final class InvoiceDtos {

    private InvoiceDtos() {
    }

    /**
     * {@code POST /v1/invoices}. The invoice identity, and so the idempotency key, is
     * (tenant, source, external_ref). The tenant comes from the header, never from the body.
     */
    public record CreateInvoiceRequest(
            @NotNull @Pattern(regexp = ApiPatterns.SOURCE) String source,
            @NotNull @Pattern(regexp = ApiPatterns.REFERENCE) String externalRef,
            @NotNull MinorUnits amountMinor,
            @NotNull @Size(min = 3, max = 3) String currency,
            @NotNull @Size(max = 64) String issuedAt,
            @Size(max = 64) String dueAt) {
    }

    /** An invoice's current state. Amounts are decimal strings of minor units. */
    public record InvoiceView(UUID id, String source, String externalRef, String currency, String amountMinor,
                              String allocatedMinor, String outstandingMinor, InvoiceStatus status, String issuedAt,
                              String dueAt, long version) {
        public static InvoiceView of(Invoice invoice) {
            return new InvoiceView(invoice.id(), invoice.source(), invoice.externalRef(),
                    invoice.amount().currency().name(), JsonValues.money(invoice.amount().amountMinor()),
                    JsonValues.money(invoice.allocated().amountMinor()),
                    JsonValues.money(invoice.outstanding().amountMinor()), invoice.status(),
                    JsonValues.timestamp(invoice.issuedAt()), JsonValues.timestamp(invoice.dueAt()), invoice.version());
        }
    }

    public record Links(String self, String timeline) {
        static Links of(UUID invoiceId) {
            return new Links("/v1/invoices/" + invoiceId, "/v1/invoices/" + invoiceId + "/timeline");
        }
    }

    /** One waiting payment that the post-issuance wake-up could not reconcile. */
    public record PaymentFailureView(UUID paymentId, String kind, boolean retryable) {
    }

    /**
     * What happened to payments that were waiting for this invoice, after the invoice committed.
     *
     * @param status      COMPLETED, COMPLETED_WITH_FAILURES, FAILED (the wake-up could not run;
     *                    the invoice is committed regardless) or DEFERRED (asynchronous processing: this request
     *                    did not wake anything)
     * @param morePending true when more payments may be waiting than one wake-up handles; null when DEFERRED
     *                    (not known: nothing was looked at)
     */
    public record WakeUpView(String status, int reconciled, int failed, Boolean morePending,
                             List<PaymentFailureView> failures, String failureKind, Boolean retryable,
                             String recovery) {
    }

    /**
     * {@code 201} (CREATED) or {@code 200} (REPLAYED) response.
     *
     * @param outcome           immutable: what this request did
     * @param issuanceJournalId only for CREATED
     * @param invoiceState      CURRENT: {@code invoice} was re-read after the request, so it includes
     *                          any wake-up allocations. AS_OF_ISSUANCE: that best-effort re-read failed and
     *                          {@code invoice} is the snapshot the issuance transaction saw; allocations made
     *                          afterwards (by the wake-up or anyone else) are not reflected.
     * @param invoice           the invoice, as described by {@code invoiceState}
     */
    public record IssueInvoiceResponse(String outcome, UUID issuanceJournalId, String invoiceState, InvoiceView invoice,
                                       WakeUpView wakeUp, Links links) {
    }

    public record InvoicePage(List<InvoiceView> items, String nextCursor, int limit) {
    }

    public record TimelineEntryView(String recordedAt, String kind, UUID entryId, UUID paymentId, String paymentRef,
                                    String eventSource, String eventId, String detail, String amountMinor,
                                    String currency, UUID journalId) {
        static TimelineEntryView of(InvoiceTimelineQuery.Entry e) {
            return new TimelineEntryView(JsonValues.timestamp(e.recordedAt()), e.kind().name(), e.entryId(),
                    e.paymentId(), e.paymentRef(), e.eventSource(), e.eventId(), e.detail(),
                    JsonValues.money(e.amountMinor()), e.currency(), e.journalId());
        }
    }

    /**
     * @param asOf    the snapshot the invoice and this page were read from
     * @param invoice current state at {@code asOf}
     */
    public record TimelinePage(String asOf, InvoiceView invoice, List<TimelineEntryView> entries, String nextCursor,
                               int limit) {
    }
}
