package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.invoice.Invoice;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.invoice.InvoiceSubmission;
import dev.ledgerflow.domain.ledger.Allocation;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import dev.ledgerflow.domain.payment.Payment;
import dev.ledgerflow.domain.payment.PaymentSubmission;
import dev.ledgerflow.domain.reconciliation.ReconciliationIssue;
import dev.ledgerflow.persistence.ReconciliationFaults.Point;
import java.math.BigInteger;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

/**
 * Shared fixtures for the Stage 1D suites. Every tenant a test creates through {@link #tenant()}
 * must pass the independent business audit afterwards, and the structural ledger audit must be
 * clean for the whole database.
 */
abstract class ReconciliationTestSupport extends PostgresTestSupport {

    static final Instant T0 = Instant.parse("2026-01-01T10:00:00.123456Z");
    static final InvoiceReference INV = InvoiceReference.qualified("billing", "inv-1");
    static final DataSourceTransactionManager TXM = new DataSourceTransactionManager(DATA_SOURCE);

    final InvoiceIssuanceService issuance = new InvoiceIssuanceService(TXM, JDBC, Clock.systemUTC());
    final ReconciliationService reconciliation = new ReconciliationService(TXM, JDBC, Clock.systemUTC());
    final PaymentIntake intake = new PaymentIntake(TXM, JDBC, Clock.systemUTC());
    final PaymentIngestionService ingestion = new PaymentIngestionService(TXM, JDBC, Clock.systemUTC());
    final PaymentRepository payments = new PaymentRepository(JDBC);
    final InvoiceRepository invoices = new InvoiceRepository(JDBC);
    final AllocationRepository allocations = new AllocationRepository(JDBC);
    final ReconciliationIssueRepository issues = new ReconciliationIssueRepository(JDBC);

    private final List<TenantId> audited = new ArrayList<>();

    TenantId tenant() {
        TenantId t = newTenant();
        audited.add(t);
        return t;
    }

    static Money usd(long minor) {
        return Money.ofMinor(minor, CurrencyCode.USD);
    }

    static InvoiceSubmission invoiceSub(TenantId t, String ref, long amount) {
        return new InvoiceSubmission(t, "billing", ref, usd(amount), T0, null);
    }

    static InvoiceSubmission invoiceSub(TenantId t, InvoiceReference ref, long amount) {
        return new InvoiceSubmission(t, ref.source(), ref.externalRef(), usd(amount), T0, null);
    }

    static PaymentSubmission paymentSub(TenantId t, String paymentRef, InvoiceReference ref, long amount) {
        return paymentSub(t, paymentRef, ref, amount, T0);
    }

    static PaymentSubmission paymentSub(TenantId t, String paymentRef, InvoiceReference ref, long amount,
                                        Instant occurredAt) {
        return PaymentSubmission.v1(t, "ledgersim", "evt-" + paymentRef, paymentRef, ref, usd(amount), occurredAt);
    }

    InvoiceIssuanceService.Result issue(TenantId t, String ref, long amount) {
        return issuance.issue(invoiceSub(t, ref, amount));
    }

    /** Ingests (1C transaction) and then reconciles (1D transaction) one payment. */
    PaymentIntake.Result pay(TenantId t, String paymentRef, InvoiceReference ref, long amount) {
        return intake.receive(paymentSub(t, paymentRef, ref, amount));
    }

    /** Ingests only: the payment stays PENDING_EVALUATION, as after a crash before matching. */
    UUID ingestOnly(TenantId t, String paymentRef, InvoiceReference ref, long amount) {
        return ingestOnly(paymentSub(t, paymentRef, ref, amount));
    }

    UUID ingestOnly(PaymentSubmission s) {
        IngestionResult r = ingestion.ingest(s);
        assertThat(r.outcome()).isEqualTo(IngestionResult.Outcome.ACCEPTED);
        return r.paymentId();
    }

    Payment payment(TenantId t, UUID id) {
        return payments.findById(t, id).orElseThrow();
    }

    Invoice invoice(TenantId t, String ref) {
        return invoices.findByIdentity(t, "billing", ref).orElseThrow();
    }

    List<Allocation> allocationsOf(TenantId t, UUID paymentId) {
        return allocations.findByPayment(t, paymentId);
    }

    List<ReconciliationIssue> openIssues(TenantId t, UUID paymentId) {
        return issues.findOpenByPayment(t, paymentId);
    }

    static long count(String table, TenantId t) {
        return JDBC.sql("SELECT count(*) FROM " + table + " WHERE tenant_id = :t").param("t", t.value())
                .query(Long.class).single();
    }

    static long journals(TenantId t, String kind) {
        return JDBC.sql("SELECT count(*) FROM journal_transactions WHERE tenant_id = :t AND kind = :k")
                .param("t", t.value()).param("k", kind).query(Long.class).single();
    }

    /** Debit-minus-credit balance of an account, computed over numeric (never overflows). */
    static BigInteger balance(TenantId t, String account) {
        return JDBC.sql("""
                SELECT coalesce(sum(debit_minor::numeric - credit_minor::numeric), 0)::text FROM journal_lines
                 WHERE tenant_id = :t AND account_code = :a""")
                .param("t", t.value()).param("a", account).query((rs, row) -> new BigInteger(rs.getString(1))).single();
    }

    /** Row counts of everything 1D writes, for "nothing else was written" assertions. */
    static List<Long> footprint(TenantId t) {
        return List.of(count("invoices", t), count("payments", t), count("allocations", t),
                count("journal_transactions", t), count("reconciliation_exceptions", t), count("payment_ingest", t),
                JDBC.sql("SELECT coalesce(sum(version), 0) FROM payments WHERE tenant_id = :t")
                        .param("t", t.value()).query(Long.class).single(),
                JDBC.sql("SELECT coalesce(sum(version), 0) FROM invoices WHERE tenant_id = :t")
                        .param("t", t.value()).query(Long.class).single());
    }

    static ReconciliationFaults crashAt(Point failAt) {
        return point -> {
            if (point == failAt) {
                throw new SimulatedCrash(point);
            }
        };
    }

    static final class SimulatedCrash extends RuntimeException {
        private static final long serialVersionUID = 1L;

        SimulatedCrash(Point point) {
            super("simulated crash at " + point);
        }
    }

    @AfterEach
    void auditsStayClean() {
        assertThat(new LedgerAudit(JDBC).run().nonZero()).as("structural audit").isEmpty();
        BusinessPostingAudit audit = new BusinessPostingAudit(JDBC);
        for (TenantId t : audited) {
            assertThat(audit.run(t).nonZero()).as("business audit of " + t).isEmpty();
        }
    }
}
