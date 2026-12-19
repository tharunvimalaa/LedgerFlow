package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.Ids;
import dev.ledgerflow.domain.common.PayloadHash;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.Invoice;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceStatus;
import dev.ledgerflow.domain.ledger.Allocation;
import dev.ledgerflow.domain.ledger.OperationKeys;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import dev.ledgerflow.domain.payment.Payment;
import dev.ledgerflow.domain.payment.PaymentCanonicalForm;
import dev.ledgerflow.domain.payment.PaymentEvent;
import dev.ledgerflow.domain.payment.PaymentEventStatus;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.domain.payment.ReconciliationState;
import dev.ledgerflow.domain.reconciliation.ExceptionReason;
import dev.ledgerflow.domain.reconciliation.ReconciliationIssue;
import java.time.Clock;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;

/** Round trips through the JDBC repositories: what goes in comes back equal, tenant-scoped. */
class RepositoriesIT extends PostgresTestSupport {

    private static final Instant T0 = Instant.parse("2026-01-01T10:00:00.123456Z");
    private static final PayloadHash HASH = PayloadHash.sha256("canonical");

    private final InvoiceRepository invoices = new InvoiceRepository(JDBC);
    private final PaymentRepository payments = new PaymentRepository(JDBC);
    private final PaymentEventRepository events = new PaymentEventRepository(JDBC);
    private final AllocationRepository allocations = new AllocationRepository(JDBC);
    private final ReconciliationIssueRepository issues = new ReconciliationIssueRepository(JDBC);
    private final PostingService posting = new PostingService(JDBC, Clock.systemUTC());

    /** Since V5 an invoice commits only with its issuance journal, so the round trips post it too. */
    private void insertIssued(Invoice invoice) {
        TX.executeWithoutResult(s -> {
            invoices.insert(invoice);
            posting.postInvoiceIssued(invoice);
        });
    }

    private static Money usd(long minor) {
        return Money.ofMinor(minor, CurrencyCode.USD);
    }

    private static Invoice newInvoice(TenantId t, String ref, long amount) {
        return Invoice.issue(Ids.newId(), t, "billing", ref, usd(amount), T0, T0.plusSeconds(86_400), HASH);
    }

    private static InvoiceReference billing(String ref) {
        return InvoiceReference.qualified("billing", ref);
    }

    private static Payment newPayment(TenantId t, String ref, InvoiceReference invoiceRef, long amount) {
        return Payment.receive(Ids.newId(), t, "ledgersim", ref, invoiceRef, usd(amount), T0, HASH);
    }

    @Test
    void tenantEnsureExistsIsIdempotent() {
        TenantRepository tenants = new TenantRepository(JDBC);
        TenantId t = TenantId.of("idempotent-" + Long.toHexString(System.nanoTime()));
        assertThat(tenants.ensureExists(t)).isTrue();
        assertThat(tenants.ensureExists(t)).isFalse();
        assertThat(tenants.exists(t)).isTrue();
    }

    @Test
    void invoiceRoundTripAndTenantScopedLookup() {
        TenantId t = newTenant();
        Invoice inv = newInvoice(t, "inv-000001", 125_000);
        insertIssued(inv);

        assertThat(invoices.findById(t, inv.id())).contains(inv);
        assertThat(invoices.findByIdentity(t, "billing", "inv-000001")).contains(inv);
        assertThat(invoices.findById(newTenant(), inv.id())).as("other tenant cannot see it").isEmpty();
    }

    @Test
    void qualifiedReferenceMatchesOnlyItsOwnSource() {
        TenantId t = newTenant();
        Invoice zeta = Invoice.issue(Ids.newId(), t, "zeta", "inv-1", usd(10), T0, null, HASH);
        Invoice alpha = Invoice.issue(Ids.newId(), t, "alpha", "inv-1", usd(20), T0, null, HASH);
        insertIssued(zeta);
        insertIssued(alpha);
        assertThat(invoices.findByReference(t, InvoiceReference.qualified("alpha", "inv-1"))).contains(alpha);
        assertThat(invoices.findByReference(t, InvoiceReference.qualified("zeta", "inv-1"))).contains(zeta);
        assertThat(invoices.findByReference(t, InvoiceReference.qualified("other", "inv-1"))).isEmpty();
    }

    @Test
    void unqualifiedReferenceIsNeverLookedUp() {
        TenantId t = newTenant();
        insertIssued(Invoice.issue(Ids.newId(), t, "billing", "inv-1", usd(10), T0, null, HASH));
        assertThatThrownBy(() -> invoices.findByReference(t, InvoiceReference.unqualified("inv-1")))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void unqualifiedReferenceRoundTripsForReview() {
        TenantId t = newTenant();
        Payment pay = newPayment(t, "pay-1", InvoiceReference.unqualified("inv-1"), 100);
        payments.insert(pay);
        assertThat(payments.findById(t, pay.id()).orElseThrow().invoiceRef()).isEqualTo(InvoiceReference.unqualified("inv-1"));
    }

    @Test
    void optimisticVersionCheckOnInvoiceUpdate() {
        TenantId t = newTenant();
        Invoice inv = newInvoice(t, "inv-1", 100);
        insertIssued(inv);
        Invoice next = inv.withAllocation(usd(40));
        assertThat(invoices.updateAllocation(next, 99)).as("stale version").isFalse();
    }

    @Test
    void paymentAndEventRoundTrip() {
        TenantId t = newTenant();
        PaymentSubmission sub = PaymentSubmission.v1(t, "ledgersim", "evt-1", "pay-1", billing("inv-1"), usd(500), T0);
        Payment pay = Payment.receive(Ids.newId(), t, "ledgersim", "pay-1", billing("inv-1"), usd(500), T0,
                PaymentCanonicalForm.businessHash(PaymentCanonicalForm.V1, sub));
        PaymentEvent evt = PaymentEvent.received(Ids.newId(), sub, T0.plusSeconds(2));
        TX.executeWithoutResult(s -> {
            payments.insert(pay);
            events.insert(evt);
            // A duplicate delivery needs no journal; acceptance (PROCESSED) is covered by PaymentIngestionIT.
            events.markResolved(evt.resolved(PaymentEventStatus.DUPLICATE_PAYMENT, pay.id(), null));
        });

        assertThat(payments.findByIdentity(t, "ledgersim", "pay-1")).contains(pay);
        PaymentEvent stored = events.findByEventKey(t, "ledgersim", "evt-1").orElseThrow();
        assertThat(stored).isEqualTo(evt.resolved(PaymentEventStatus.DUPLICATE_PAYMENT, pay.id(), null));
        assertThat(stored.resultCode()).isEqualTo("DUPLICATE_PAYMENT");
        assertThat(stored.receivedAt()).isEqualTo(T0.plusSeconds(2));
        assertThat(events.findByPayment(t, pay.id())).containsExactly(stored);
        assertThat(events.markResolved(evt.resolved(PaymentEventStatus.CONFLICT, pay.id(), null)))
                .as("an event resolves only once").isFalse();
    }

    @Test
    void awaitingInvoiceLookupUsesPartialIndexPredicate() {
        TenantId t = newTenant();
        Payment waiting = newPayment(t, "pay-1", billing("inv-9"), 100).withReconciliationState(ReconciliationState.AWAITING_INVOICE);
        Payment review = newPayment(t, "pay-2", billing("inv-9"), 100).withReconciliationState(ReconciliationState.NEEDS_REVIEW);
        Payment otherSource = newPayment(t, "pay-3", InvoiceReference.qualified("legacy", "inv-9"), 100)
                .withReconciliationState(ReconciliationState.AWAITING_INVOICE);
        payments.insert(waiting);
        payments.insert(review);
        payments.insert(otherSource);
        assertThat(payments.findAwaitingInvoice(t, "billing", "inv-9")).extracting(Payment::id).containsExactly(waiting.id());
    }

    @Test
    void allocationWithCountersCommitsAndRoundTrips() {
        TenantId t = newTenant();
        Invoice inv = newInvoice(t, "inv-1", 1_000);
        Payment pay = newPayment(t, "pay-1", billing("inv-1"), 600);
        insertIssued(inv);
        payments.insert(pay);

        Allocation alloc = new Allocation(Ids.newId(), t, pay.id(), inv.id(), usd(600),
                OperationKeys.allocation(pay.id(), inv.id()), T0);
        TX.executeWithoutResult(s -> {
            allocations.insert(alloc);
            posting.postAllocation(alloc);
            assertThat(invoices.updateAllocation(inv.withAllocation(usd(600)), inv.version())).isTrue();
            assertThat(payments.update(pay.withApplication(usd(600)), pay.version())).isTrue();
        });

        Invoice storedInv = invoices.findById(t, inv.id()).orElseThrow();
        assertThat(storedInv.status()).isEqualTo(InvoiceStatus.PARTIALLY_PAID);
        assertThat(storedInv.outstanding()).isEqualTo(usd(400));
        assertThat(payments.findById(t, pay.id()).orElseThrow().reconciliationState()).isEqualTo(ReconciliationState.RECONCILED);
        assertThat(allocations.findByOperationKey(t, alloc.operationKey())).contains(alloc);
        assertThat(allocations.findByInvoice(t, inv.id())).containsExactly(alloc);
        assertThat(allocations.findByPayment(t, pay.id())).containsExactly(alloc);
    }

    @Test
    void issueRoundTripWithJsonEvidence() {
        TenantId t = newTenant();
        Payment pay = newPayment(t, "pay-1", null, 100);
        payments.insert(pay);
        ReconciliationIssue issue = ReconciliationIssue.open(Ids.newId(), t, pay.id(), null,
                ExceptionReason.MISSING_REFERENCE, "{\"amount_minor\": 100}", "issue/pay-1/MISSING_REFERENCE", T0);
        issues.insert(issue);

        ReconciliationIssue stored = issues.findById(t, issue.id()).orElseThrow();
        assertThat(stored.reason()).isEqualTo(ExceptionReason.MISSING_REFERENCE);
        assertThat(stored.evidenceJson()).contains("\"amount_minor\": 100");
        assertThat(issues.findOpenByPayment(t, pay.id())).extracting(ReconciliationIssue::id).containsExactly(issue.id());
        assertThat(issues.findByOperationKey(t, "issue/pay-1/MISSING_REFERENCE")).isPresent();
    }
}
