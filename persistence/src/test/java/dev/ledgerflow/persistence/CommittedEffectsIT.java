package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import java.time.Clock;
import java.util.EnumMap;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Stage 3D.0 (ADR-0027): the committed-effect hook fires exactly once per transaction that committed a financial effect,
 * and never for a replay, a duplicate, a conflict or a rolled-back transaction. For a known workload the counts equal
 * the SQL counts, which is what lets a metric built on this hook be trusted.
 */
class CommittedEffectsIT extends ReconciliationTestSupport {

    private final Map<CommittedEffects.Effect, Integer> seen = new EnumMap<>(CommittedEffects.Effect.class);

    @BeforeEach
    void install() {
        CommittedEffects.install(e -> seen.merge(e, 1, Integer::sum));
    }

    @AfterEach
    void reset() {
        CommittedEffects.install(null);
    }

    private int seen(CommittedEffects.Effect e) {
        return seen.getOrDefault(e, 0);
    }

    @Test
    void countsEqualTheSqlCountsForAKnownWorkloadAndIgnoreReplaysDuplicatesAndConflicts() {
        TenantId t = tenant();
        issue(t, "inv-1", 1_000);
        issue(t, "inv-1", 1_000);                                       // identical replay: no second invoice
        assertThat(issue(t, "inv-1", 9_999).outcome()).isEqualTo(InvoiceIssuanceService.Outcome.CONFLICT);
        pay(t, "pay-1", INV, 1_000);                                    // exact: received + allocated
        pay(t, "pay-1", INV, 1_000);                                    // identical replay of the whole delivery
        pay(t, "pay-9", InvoiceReference.qualified("billing", "no-such-invoice"), 50);              // no invoice: received, awaiting
        assertThat(seen(CommittedEffects.Effect.INVOICE_ISSUED)).isEqualTo((int) count("invoices", t));
        assertThat(seen(CommittedEffects.Effect.PAYMENT_RECEIVED)).isEqualTo((int) count("payments", t));
        assertThat(seen(CommittedEffects.Effect.ALLOCATION)).isEqualTo((int) count("allocations", t));
        assertThat(seen(CommittedEffects.Effect.INVOICE_ISSUED)).isEqualTo(1);
        assertThat(seen(CommittedEffects.Effect.PAYMENT_RECEIVED)).isEqualTo(2);
        assertThat(seen(CommittedEffects.Effect.ALLOCATION)).isEqualTo(1);
    }

    @Test
    void aRolledBackReconciliationCountsNothing() {
        TenantId t = tenant();
        issue(t, "inv-1", 1_000);
        UUID paymentId = ingestOnly(t, "pay-1", INV, 1_000);
        int before = seen(CommittedEffects.Effect.ALLOCATION);
        assertThatThrownBy(() -> reconciliation.reconcile(t, paymentId, outcome -> {
            throw new IllegalStateException("boom before commit");
        })).isInstanceOf(RuntimeException.class);
        assertThat(count("allocations", t)).isZero();
        assertThat(seen(CommittedEffects.Effect.ALLOCATION)).isEqualTo(before);
        reconciliation.reconcile(t, paymentId);                          // the retry commits, and is counted once
        assertThat(count("allocations", t)).isEqualTo(1);
        assertThat(seen(CommittedEffects.Effect.ALLOCATION)).isEqualTo(before + 1);
    }

    @Test
    void aListenerThatThrowsDoesNotChangeTheCommittedResult() {
        CommittedEffects.install(e -> {
            throw new IllegalStateException("broken metrics");
        });
        TenantId t = tenant();
        InvoiceIssuanceService.Result r = issue(t, "inv-1", 1_000);
        assertThat(r.outcome()).isEqualTo(InvoiceIssuanceService.Outcome.CREATED);
        PaymentIntake.Result p = pay(t, "pay-1", INV, 1_000);
        assertThat(p.ingestion().outcome()).isEqualTo(IngestionResult.Outcome.ACCEPTED);
        assertThat(count("invoices", t)).isEqualTo(1);
        assertThat(count("allocations", t)).isEqualTo(1);
    }

    /** Asynchronous mode: the request commits the receipt, the worker's reconcile commits the allocation. */
    @Test
    void inAsynchronousModeTheRequestCountsTheReceiptAndTheLaterReconcileCountsTheAllocation() {
        TenantId t = tenant();
        InvoiceIssuanceService asyncIssuance =
                new InvoiceIssuanceService(TXM, JDBC, Clock.systemUTC(), NotificationMode.OUTBOX, ProcessingMode.ASYNCHRONOUS);
        PaymentIntake asyncIntake =
                new PaymentIntake(TXM, JDBC, Clock.systemUTC(), NotificationMode.OUTBOX, ProcessingMode.ASYNCHRONOUS);
        asyncIssuance.issue(invoiceSub(t, "inv-1", 1_000));
        PaymentIntake.Acceptance a = asyncIntake.accept(paymentSub(t, "pay-1", INV, 1_000));
        assertThat(seen(CommittedEffects.Effect.INVOICE_ISSUED)).isEqualTo(1);
        assertThat(seen(CommittedEffects.Effect.PAYMENT_RECEIVED)).isEqualTo(1);
        assertThat(seen(CommittedEffects.Effect.ALLOCATION)).as("the request does not reconcile").isZero();
        reconciliation.reconcile(t, a.ingestion().paymentId());
        assertThat(seen(CommittedEffects.Effect.ALLOCATION)).isEqualTo(1);
        reconciliation.reconcile(t, a.ingestion().paymentId());          // already reconciled: no second effect
        assertThat(seen(CommittedEffects.Effect.ALLOCATION)).isEqualTo(1);
    }
}
