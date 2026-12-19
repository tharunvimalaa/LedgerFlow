package dev.ledgerflow.domain.ledger;

import static dev.ledgerflow.domain.Fixtures.HASH;
import static dev.ledgerflow.domain.Fixtures.T0;
import static dev.ledgerflow.domain.Fixtures.TENANT;
import static dev.ledgerflow.domain.Fixtures.usd;
import static dev.ledgerflow.domain.ledger.AccountCode.ACCOUNTS_RECEIVABLE;
import static dev.ledgerflow.domain.ledger.AccountCode.CASH;
import static dev.ledgerflow.domain.ledger.AccountCode.REVENUE;
import static dev.ledgerflow.domain.ledger.AccountCode.UNAPPLIED_RECEIPTS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.ledgerflow.domain.common.Ids;
import dev.ledgerflow.domain.invoice.Invoice;
import dev.ledgerflow.domain.invoice.InvoiceReference;
import dev.ledgerflow.domain.payment.Payment;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class PostingsTest {

    private static final Invoice INVOICE = Invoice.issue(Ids.newId(), TENANT, "billing", "inv-000001",
            usd(125_000), T0, null, HASH);
    private static final Payment PAYMENT = Payment.receive(Ids.newId(), TENANT, "ledgersim", "pay-000001",
            InvoiceReference.qualified("billing", "inv-000001"), usd(100_000), T0, HASH);

    @Test
    void invoiceIssuedDebitsReceivableAndCreditsRevenue() {
        JournalTransaction j = Postings.invoiceIssued(Ids.newId(), INVOICE, T0);
        assertThat(j.kind()).isEqualTo(JournalKind.INVOICE_ISSUED);
        assertThat(j.operationKey()).isEqualTo("invoice-issued/billing/inv-000001");
        assertThat(j.lines()).containsExactly(
                JournalLine.debit(1, ACCOUNTS_RECEIVABLE, usd(125_000)),
                JournalLine.credit(2, REVENUE, usd(125_000)));
    }

    @Test
    void paymentReceivedDebitsCashAndCreditsUnappliedReceipts() {
        JournalTransaction j = Postings.paymentReceived(Ids.newId(), PAYMENT, T0);
        assertThat(j.kind()).isEqualTo(JournalKind.PAYMENT_RECEIVED);
        assertThat(j.operationKey()).isEqualTo("payment-received/ledgersim/pay-000001");
        assertThat(j.lines()).containsExactly(
                JournalLine.debit(1, CASH, usd(100_000)),
                JournalLine.credit(2, UNAPPLIED_RECEIPTS, usd(100_000)));
    }

    @Test
    void allocationDebitsUnappliedReceiptsAndCreditsReceivable() {
        Allocation a = new Allocation(Ids.newId(), TENANT, PAYMENT.id(), INVOICE.id(), usd(100_000),
                OperationKeys.allocation(PAYMENT.id(), INVOICE.id()), T0);
        JournalTransaction j = Postings.allocation(Ids.newId(), a, T0);
        assertThat(j.kind()).isEqualTo(JournalKind.ALLOCATION);
        assertThat(j.operationKey()).isEqualTo("allocation/" + PAYMENT.id() + "/" + INVOICE.id());
        assertThat(j.lines()).containsExactly(
                JournalLine.debit(1, UNAPPLIED_RECEIPTS, usd(100_000)),
                JournalLine.credit(2, ACCOUNTS_RECEIVABLE, usd(100_000)));
    }

    @Test
    void compensationIsExactInverseReferencingOriginal() {
        JournalTransaction original = Postings.invoiceIssued(Ids.newId(), INVOICE, T0);
        JournalTransaction comp = Postings.compensationOf(Ids.newId(), original, T0);
        assertThat(comp.kind()).isEqualTo(JournalKind.COMPENSATION);
        assertThat(comp.reversesJournalId()).isEqualTo(original.id());
        assertThat(comp.operationKey()).isEqualTo("compensation/" + original.id());
        assertThat(comp.lines()).containsExactly(
                JournalLine.credit(1, ACCOUNTS_RECEIVABLE, usd(125_000)),
                JournalLine.debit(2, REVENUE, usd(125_000)));
        assertThat(comp.total()).isEqualTo(original.total());
    }

    @Test
    void compensationOfCompensationIsRejected() {
        JournalTransaction original = Postings.invoiceIssued(Ids.newId(), INVOICE, T0);
        JournalTransaction comp = Postings.compensationOf(Ids.newId(), original, T0);
        assertThatThrownBy(() -> Postings.compensationOf(Ids.newId(), comp, T0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void sameContentIgnoresIdAndTimestampOnly() {
        JournalTransaction a = Postings.invoiceIssued(Ids.newId(), INVOICE, T0);
        JournalTransaction b = Postings.invoiceIssued(Ids.newId(), INVOICE, T0.plusSeconds(60));
        assertThat(a.sameContentAs(b)).isTrue();

        Invoice other = Invoice.issue(INVOICE.id(), TENANT, "billing", "inv-000001", usd(1), T0, null, HASH);
        assertThat(a.sameContentAs(Postings.invoiceIssued(Ids.newId(), other, T0))).isFalse();
    }

    @Test
    void operationKeysFitTheFormatAtMaximumInputLengths() {
        String source = "s".repeat(63);
        String ref = "r".repeat(128);
        assertThat(OperationKeys.invoiceIssued(source, ref)).hasSizeLessThanOrEqualTo(256);
        assertThat(OperationKeys.paymentReceived(source, ref)).hasSizeLessThanOrEqualTo(256);
        UUID id = Ids.newId();
        assertThat(OperationKeys.allocation(id, id)).matches(dev.ledgerflow.domain.common.Identifiers.OPERATION_KEY);
        assertThat(OperationKeys.compensation(id)).matches(dev.ledgerflow.domain.common.Identifiers.OPERATION_KEY);
    }

    @Test
    void sameOperationAlwaysYieldsSameKey() {
        assertThat(List.of(OperationKeys.invoiceIssued("billing", "inv-1"), OperationKeys.invoiceIssued("billing", "inv-1")))
                .containsOnly("invoice-issued/billing/inv-1");
        assertThat(OperationKeys.invoiceIssued("billing", "inv-1")).isNotEqualTo(OperationKeys.invoiceIssued("legacy", "inv-1"));
    }
}
