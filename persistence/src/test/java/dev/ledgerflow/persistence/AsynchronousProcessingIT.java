package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.domain.payment.ReconciliationState;
import dev.ledgerflow.events.EventType;
import java.time.Clock;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * Stage 2C.1 (ADR-0016): the services in {@link ProcessingMode#ASYNCHRONOUS} record and announce, and never
 * reconcile inside the call. Replays, duplicates and conflicts keep their Stage 1/2B ingestion results exactly; the
 * deferred work is recovered from PostgreSQL alone by the existing sweep.
 */
class AsynchronousProcessingIT extends ReconciliationTestSupport {

    private static final Clock CLOCK = Clock.systemUTC();

    private final InvoiceIssuanceService asyncIssuance =
            new InvoiceIssuanceService(TXM, JDBC, CLOCK, NotificationMode.OUTBOX, ProcessingMode.ASYNCHRONOUS);
    private final PaymentIntake asyncIntake =
            new PaymentIntake(TXM, JDBC, CLOCK, NotificationMode.OUTBOX, ProcessingMode.ASYNCHRONOUS);
    private final OutboxRepository outbox = new OutboxRepository(JDBC);

    private List<EventType> notifications(TenantId t) {
        return outbox.findByTenant(t).stream().map(OutboxRepository.Entry::type).toList();
    }

    private ReconciliationState state(TenantId t, UUID paymentId) {
        return payment(t, paymentId).reconciliationState();
    }

    @Test
    void asynchronousProcessingWithoutTheOutboxIsRefusedAtConstruction() {
        assertThatThrownBy(() -> new PaymentIntake(TXM, JDBC, CLOCK, NotificationMode.NONE, ProcessingMode.ASYNCHRONOUS))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("requires transactional outbox");
        assertThatThrownBy(() -> new InvoiceIssuanceService(TXM, JDBC, CLOCK, NotificationMode.NONE,
                ProcessingMode.ASYNCHRONOUS))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("requires transactional outbox");
        // Both synchronous combinations stay valid (the default and the 2B diagnostic mode).
        assertThat(new PaymentIntake(TXM, JDBC, CLOCK, NotificationMode.NONE, ProcessingMode.SYNCHRONOUS).processing())
                .isEqualTo(ProcessingMode.SYNCHRONOUS);
        assertThat(new InvoiceIssuanceService(TXM, JDBC, CLOCK, NotificationMode.OUTBOX, ProcessingMode.SYNCHRONOUS)
                .processing()).isEqualTo(ProcessingMode.SYNCHRONOUS);
        assertThat(issuance.processing()).isEqualTo(ProcessingMode.SYNCHRONOUS);
    }

    @Test
    void anAcceptedPaymentIsRecordedWithItsReceiptAndNotificationButNotReconciled() {
        TenantId t = tenant();
        asyncIssuance.issue(invoiceSub(t, "inv-1", 1_000));
        PaymentIntake.Acceptance a = asyncIntake.accept(paymentSub(t, "pay-1", INV, 1_000));

        assertThat(a.ingestion().outcome()).isEqualTo(IngestionResult.Outcome.ACCEPTED);
        assertThat(a.ingestion().journalId()).isNotNull();
        assertThat(a.deferred()).isTrue();
        assertThat(a.reconciliationAttempted()).isFalse();
        assertThat(a.reconciliation()).isNull();
        assertThat(a.reconciliationFailure()).isNull();
        // Durable and announced, not reconciled: PENDING_EVALUATION, no allocation, the invoice untouched.
        assertThat(state(t, a.ingestion().paymentId())).isEqualTo(ReconciliationState.PENDING_EVALUATION);
        assertThat(count("allocations", t)).isZero();
        assertThat(invoice(t, "inv-1").allocated().amountMinor()).isZero();
        assertThat(journals(t, "PAYMENT_RECEIVED")).isEqualTo(1);
        assertThat(journals(t, "ALLOCATION")).isZero();
        assertThat(notifications(t)).containsExactly(EventType.INVOICE_CREATED, EventType.PAYMENT_RECEIVED);

        // receive() reports the same deferral.
        PaymentIntake.Result r = asyncIntake.receive(paymentSub(t, "pay-2", INV, 10));
        assertThat(r.deferred()).isTrue();
        assertThat(r.reconciliation()).isNull();
    }

    @Test
    void anInvoiceIsIssuedAndAnnouncedWithoutWakingTheWaitingPayments() {
        TenantId t = tenant();
        UUID waiting = pay(t, "pay-1", INV, 400).ingestion().paymentId();     // synchronously: AWAITING_INVOICE
        assertThat(state(t, waiting)).isEqualTo(ReconciliationState.AWAITING_INVOICE);

        InvoiceIssuanceService.Result created = asyncIssuance.issue(invoiceSub(t, "inv-1", 1_000));
        assertThat(created.outcome()).isEqualTo(InvoiceIssuanceService.Outcome.CREATED);
        assertThat(created.journalId()).isNotNull();
        assertThat(created.wakeDeferred()).isTrue();
        assertThat(created.woken()).isNull();
        assertThat(created.wakeFailure()).isNull();
        assertThat(state(t, waiting)).isEqualTo(ReconciliationState.AWAITING_INVOICE);   // not woken by the request
        assertThat(journals(t, "INVOICE_ISSUED")).isEqualTo(1);
        assertThat(notifications(t)).containsExactly(EventType.INVOICE_CREATED);

        InvoiceIssuanceService.Result replay = asyncIssuance.issue(invoiceSub(t, "inv-1", 1_000));
        assertThat(replay.outcome()).isEqualTo(InvoiceIssuanceService.Outcome.REPLAYED);
        assertThat(replay.wakeDeferred()).isTrue();
        assertThat(state(t, waiting)).isEqualTo(ReconciliationState.AWAITING_INVOICE);
        InvoiceIssuanceService.Result conflict = asyncIssuance.issue(invoiceSub(t, "inv-1", 999));
        assertThat(conflict.outcome()).isEqualTo(InvoiceIssuanceService.Outcome.CONFLICT);
        assertThat(conflict.wakeDeferred()).isFalse();
        assertThat(notifications(t)).as("replays and conflicts announce nothing").hasSize(1);

        // Recovery from PostgreSQL alone: the existing sweep finds the waiting payment whose invoice exists.
        ReconciliationService.BatchReport swept = reconciliation.sweep(t, 10);
        assertThat(swept.failures()).isEmpty();
        assertThat(state(t, waiting)).isEqualTo(ReconciliationState.RECONCILED);
        assertThat(invoice(t, "inv-1").allocated().amountMinor()).isEqualTo(400);
    }

    @Test
    void replaysDuplicatesAndConflictsKeepTheirIngestionResultsAndAddNoEffect() {
        TenantId t = tenant();
        PaymentSubmission first = paymentSub(t, "pay-1", INV, 700);
        PaymentIntake.Acceptance accepted = asyncIntake.accept(first);
        PaymentIntake.Acceptance replay = asyncIntake.accept(first);
        PaymentIntake.Acceptance duplicate = asyncIntake.accept(first.withEventId("evt-dup"));
        PaymentIntake.Acceptance paymentConflict = asyncIntake.accept(PaymentSubmission.v1(t, "ledgersim", "evt-c",
                "pay-1", INV, usd(1), T0));
        PaymentIntake.Acceptance eventConflict = asyncIntake.accept(PaymentSubmission.v1(t, "ledgersim",
                first.eventId(), "pay-other", INV, usd(700), T0));

        assertThat(replay.ingestion().replayed()).isTrue();
        assertThat(replay.ingestion().paymentId()).isEqualTo(accepted.ingestion().paymentId());
        assertThat(replay.deferred()).isTrue();
        assertThat(duplicate.ingestion().outcome()).isEqualTo(IngestionResult.Outcome.DUPLICATE_PAYMENT);
        assertThat(duplicate.deferred()).isTrue();
        for (PaymentIntake.Acceptance conflict : List.of(paymentConflict, eventConflict)) {
            assertThat(conflict.deferred()).as("a conflict is never deferred: it never reconciles").isFalse();
            assertThat(conflict.reconciliationAttempted()).isFalse();
        }
        assertThat(paymentConflict.ingestion().outcome()).isEqualTo(IngestionResult.Outcome.PAYMENT_CONFLICT);
        assertThat(eventConflict.ingestion().outcome()).isEqualTo(IngestionResult.Outcome.EVENT_CONFLICT);
        assertThat(count("payments", t)).isEqualTo(1);
        assertThat(journals(t, "PAYMENT_RECEIVED")).isEqualTo(1);
        assertThat(notifications(t)).as("the accepted delivery and the duplicate; no replay, no conflict")
                .containsExactly(EventType.PAYMENT_RECEIVED, EventType.PAYMENT_RECEIVED);

        // Out of order: the invoice arrives after the payments, asynchronously; the sweep matches once.
        asyncIssuance.issue(invoiceSub(t, "inv-1", 1_000));
        assertThat(reconciliation.sweep(t, 10).failures()).isEmpty();
        assertThat(reconciliation.sweep(t, 10).outcomes()).as("nothing left").isEmpty();
        assertThat(count("allocations", t)).isEqualTo(1);
        assertThat(invoice(t, "inv-1").allocated().amountMinor()).isEqualTo(700);
        assertThat(state(t, accepted.ingestion().paymentId())).isEqualTo(ReconciliationState.RECONCILED);
    }

    @Test
    void theDeferredShapesAreValidated() {
        TenantId t = tenant();
        PaymentIntake.Acceptance ok = asyncIntake.accept(paymentSub(t, "pay-1", INV, 100));
        assertThatThrownBy(() -> new PaymentIntake.Acceptance(ok.ingestion(), null, null, false))
                .as("an attempted reconciliation must report something").isInstanceOf(IllegalArgumentException.class);
        PaymentIntake.Acceptance conflict = asyncIntake.accept(PaymentSubmission.v1(t, "ledgersim", "evt-x", "pay-1",
                INV, usd(5), T0));
        assertThatThrownBy(() -> new PaymentIntake.Acceptance(conflict.ingestion(), null, null, true))
                .as("a conflict cannot be deferred").isInstanceOf(IllegalArgumentException.class);
        InvoiceIssuanceService.Result r = asyncIssuance.issue(invoiceSub(t, "inv-1", 100));
        assertThatThrownBy(() -> new InvoiceIssuanceService.Result(InvoiceIssuanceService.Outcome.CONFLICT, r.invoice(),
                r.submittedHash(), null, null, null, true)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new InvoiceIssuanceService.Result(r.outcome(), r.invoice(), r.submittedHash(),
                r.journalId(), new ReconciliationService.BatchReport(List.of(), List.of(), null), null, true))
                .isInstanceOf(IllegalArgumentException.class);
        reconciliation.sweep(t, 10);
    }
}
