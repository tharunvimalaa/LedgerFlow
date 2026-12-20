package dev.ledgerflow.api.payment;

import dev.ledgerflow.api.web.ApiPatterns;
import dev.ledgerflow.api.web.JsonValues;
import dev.ledgerflow.api.web.MinorUnits;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.ledger.Allocation;
import dev.ledgerflow.domain.payment.Payment;
import dev.ledgerflow.domain.payment.PaymentEvent;
import dev.ledgerflow.domain.payment.PaymentEventStatus;
import dev.ledgerflow.domain.payment.PaymentStatus;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.domain.payment.ReconciliationState;
import dev.ledgerflow.domain.reconciliation.ExceptionReason;
import dev.ledgerflow.domain.reconciliation.ReconciliationIssue;
import dev.ledgerflow.persistence.IngestionResult;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.UUID;

/** Request and response bodies of the payment-event endpoints. JSON names are snake_case. */
public final class PaymentEventDtos {

    private PaymentEventDtos() {
    }

    /**
     * {@code POST /v1/payment-events}: one {@code payment.received} delivery, envelope schema 1.
     * Transport identity (tenant, source, event_id); business identity (tenant, source, payment_ref).
     * The tenant comes from the header, never from the body.
     */
    public record PaymentEventRequest(
            @NotNull @Pattern(regexp = ApiPatterns.REFERENCE) String eventId,
            @NotNull Integer schemaVersion,
            @NotNull @Size(max = 64) String type,
            @NotNull @Pattern(regexp = ApiPatterns.SOURCE) String source,
            @NotNull @Pattern(regexp = ApiPatterns.REFERENCE) String paymentRef,
            @Pattern(regexp = ApiPatterns.SOURCE) String invoiceSource,
            @Pattern(regexp = ApiPatterns.REFERENCE) String invoiceRef,
            @NotNull MinorUnits amountMinor,
            @NotNull @Size(min = 3, max = 3) String currency,
            @NotNull @Size(max = 64) String occurredAt) {
    }

    /**
     * The immutable result of this request's ingestion transaction.
     *
     * @param financialEffect RECEIPT_POSTED only when this request created the payment and its
     *                        receipt journal; NONE for replays, duplicates and conflicts
     */
    public record IngestionView(String outcome, boolean replayed, UUID ingestId, UUID paymentId, UUID receiptJournalId,
                                UUID conflictId, String financialEffect) {
        static IngestionView of(IngestionResult r) {
            boolean posted = r.outcome() == IngestionResult.Outcome.ACCEPTED && !r.replayed();
            return new IngestionView(r.outcome().name(), r.replayed(), r.ingestId(), r.paymentId(), r.journalId(),
                    r.conflictId(), posted ? "RECEIPT_POSTED" : "NONE");
        }
    }

    /**
     * The reconciliation transaction that follows a committed ingestion.
     *
     * @param status  COMPLETED, FAILED (the ingestion above is still committed), NOT_ATTEMPTED (a conflicting
     *                delivery never reconciles) or DEFERRED (asynchronous processing: this request did not
     *                reconcile; it does not say the payment is still pending)
     * @param outcome the reconciliation outcome code, for COMPLETED
     */
    public record ReconciliationView(String status, String outcome, UUID invoiceId, String appliedMinor,
                                     String residualMinor, ExceptionReason reviewReason, String failureKind,
                                     Boolean retryable, String recovery) {
    }

    /** A business payment's current state. */
    public record PaymentView(UUID id, String source, String paymentRef, String invoiceSource, String invoiceRef,
                              String currency, String amountMinor, String appliedMinor, String unappliedMinor,
                              PaymentStatus status, ReconciliationState reconciliationState, String occurredAt,
                              long version) {
        static PaymentView of(Payment p) {
            InvoiceReference ref = p.invoiceRef();
            return new PaymentView(p.id(), p.source(), p.paymentRef(), ref == null ? null : ref.source(),
                    ref == null ? null : ref.externalRef(), p.amount().currency().name(),
                    JsonValues.money(p.amount().amountMinor()), JsonValues.money(p.applied().amountMinor()),
                    JsonValues.money(p.unapplied().amountMinor()), p.status(), p.reconciliationState(),
                    JsonValues.timestamp(p.occurredAt()), p.version());
        }
    }

    /**
     * {@code 202} response.
     *
     * @param ingestion      immutable: what this request's ingestion did
     * @param reconciliation what the following reconciliation did, or why it failed
     * @param paymentState   CURRENT: {@code payment} was read after both transactions. UNAVAILABLE: that
     *                       best-effort read failed; {@code payment} is null and its state is unknown here
     *                       (read {@code statusUrl}). The accepted ingestion above is committed either way.
     * @param payment        current state when {@code paymentState} is CURRENT, otherwise null
     */
    public record PaymentEventAccepted(UUID ingestId, String statusUrl, IngestionView ingestion,
                                       ReconciliationView reconciliation, String paymentState, PaymentView payment) {
    }

    public record SubmittedView(String paymentRef, String invoiceSource, String invoiceRef, String amountMinor,
                                String currency, String occurredAt) {
        static SubmittedView of(PaymentSubmission s) {
            InvoiceReference ref = s.invoiceRef();
            return new SubmittedView(s.paymentRef(), ref == null ? null : ref.source(),
                    ref == null ? null : ref.externalRef(), JsonValues.money(s.amount().amountMinor()),
                    s.amount().currency().name(), JsonValues.timestamp(s.occurredAt()));
        }
    }

    /** The stored ingestion record of one delivery: terminal and immutable once resolved. */
    public record RecordedIngestionView(PaymentEventStatus status, String outcome, String resultCode, UUID paymentId,
                                        UUID receiptJournalId, String financialEffect) {
        static RecordedIngestionView of(PaymentEvent e) {
            String outcome = switch (e.status()) {
                case PROCESSED -> IngestionResult.Outcome.ACCEPTED.name();
                case DUPLICATE_PAYMENT -> IngestionResult.Outcome.DUPLICATE_PAYMENT.name();
                case CONFLICT -> IngestionResult.Outcome.PAYMENT_CONFLICT.name();
                case RECEIVED -> null;
            };
            return new RecordedIngestionView(e.status(), outcome, e.resultCode(), e.paymentId(), e.journalId(),
                    e.status() == PaymentEventStatus.PROCESSED ? "RECEIPT_POSTED" : "NONE");
        }
    }

    public record AllocationView(UUID id, UUID invoiceId, String amountMinor, String currency, String createdAt) {
        static AllocationView of(Allocation a) {
            return new AllocationView(a.id(), a.invoiceId(), JsonValues.money(a.amount().amountMinor()),
                    a.amount().currency().name(), JsonValues.timestamp(a.createdAt()));
        }
    }

    public record ReviewItemSummary(UUID id, ExceptionReason reason, String createdAt) {
        static ReviewItemSummary of(ReconciliationIssue i) {
            return new ReviewItemSummary(i.id(), i.reason(), JsonValues.timestamp(i.createdAt()));
        }
    }

    /**
     * {@code GET /v1/payment-events/{id}}. {@code ingestion} and {@code submitted} never change;
     * {@code payment}, {@code allocations} and {@code open_review_items} are the current state as of
     * {@code as_of}, all from one snapshot.
     *
     * @param payment the business payment this delivery resolved to; for a conflicting delivery,
     *                the existing payment it conflicted with (which it did not change)
     */
    public record PaymentEventStatusView(UUID ingestId, String asOf, String type, int schemaVersion, String source,
                                         String eventId, String receivedAt, SubmittedView submitted,
                                         RecordedIngestionView ingestion, PaymentView payment,
                                         List<AllocationView> allocations, List<ReviewItemSummary> openReviewItems) {
    }
}
