package dev.ledgerflow.domain.ledger;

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
import dev.ledgerflow.domain.money.CurrencyCode;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class JournalTransactionTest {

    private static JournalTransaction journal(JournalKind kind, UUID reverses, List<JournalLine> lines) {
        return new JournalTransaction(Ids.newId(), TENANT, "op-1", kind, CurrencyCode.USD, reverses, T0, lines);
    }

    @Test
    void balancedTwoLineJournal() {
        JournalTransaction j = journal(JournalKind.INVOICE_ISSUED, null, List.of(
                JournalLine.debit(1, ACCOUNTS_RECEIVABLE, usd(125_000)),
                JournalLine.credit(2, REVENUE, usd(125_000))));
        assertThat(j.total()).isEqualTo(usd(125_000));
        assertThat(j.lines()).hasSize(2);
    }

    @Test
    void balancedMultiLineJournal() {
        JournalTransaction j = journal(JournalKind.PAYMENT_RECEIVED, null, List.of(
                JournalLine.debit(1, CASH, usd(70)),
                JournalLine.debit(2, CASH, usd(30)),
                JournalLine.credit(3, UNAPPLIED_RECEIPTS, usd(100))));
        assertThat(j.total()).isEqualTo(usd(100));
    }

    @Test
    void rejectsEmptyJournal() {
        assertThatThrownBy(() -> journal(JournalKind.ALLOCATION, null, List.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("at least two lines");
    }

    @Test
    void rejectsSingleLineJournal() {
        assertThatThrownBy(() -> journal(JournalKind.ALLOCATION, null, List.of(JournalLine.debit(1, CASH, usd(1)))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsUnbalancedJournal() {
        assertThatThrownBy(() -> journal(JournalKind.ALLOCATION, null, List.of(
                JournalLine.debit(1, UNAPPLIED_RECEIPTS, usd(100)),
                JournalLine.credit(2, ACCOUNTS_RECEIVABLE, usd(99)))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("unbalanced");
    }

    @Test
    void rejectsAllDebitJournal() {
        assertThatThrownBy(() -> journal(JournalKind.ALLOCATION, null, List.of(
                JournalLine.debit(1, CASH, usd(100)),
                JournalLine.debit(2, CASH, usd(100)))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("unbalanced");
    }

    @Test
    void rejectsLineNumberGapsAndDisorder() {
        assertThatThrownBy(() -> journal(JournalKind.ALLOCATION, null, List.of(
                JournalLine.debit(1, CASH, usd(1)),
                JournalLine.credit(3, REVENUE, usd(1)))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("line numbers");
    }

    @Test
    void overflowingDebitTotalFailsInsteadOfWrapping() {
        assertThatThrownBy(() -> journal(JournalKind.ALLOCATION, null, List.of(
                JournalLine.debit(1, CASH, usd(Long.MAX_VALUE)),
                JournalLine.debit(2, CASH, usd(1)),
                JournalLine.credit(3, REVENUE, usd(Long.MAX_VALUE)))))
                .isInstanceOf(ArithmeticException.class);
    }

    @Test
    void lineAmountsMustBePositive() {
        assertThatThrownBy(() -> JournalLine.debit(1, CASH, usd(0))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> JournalLine.credit(1, CASH, usd(-5))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void lineMapsToExactlyOneColumn() {
        JournalLine d = JournalLine.debit(1, CASH, usd(42));
        assertThat(d.debitMinor()).isEqualTo(42);
        assertThat(d.creditMinor()).isZero();
    }

    @Test
    void compensationMustReferenceOriginalAndOthersMustNot() {
        List<JournalLine> lines = List.of(JournalLine.debit(1, REVENUE, usd(5)), JournalLine.credit(2, ACCOUNTS_RECEIVABLE, usd(5)));
        assertThatThrownBy(() -> journal(JournalKind.COMPENSATION, null, lines)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> journal(JournalKind.INVOICE_ISSUED, Ids.newId(), lines)).isInstanceOf(IllegalArgumentException.class);
        assertThat(journal(JournalKind.COMPENSATION, Ids.newId(), lines).reversesJournalId()).isNotNull();
    }

    @Test
    void linesAreDefensivelyCopied() {
        List<JournalLine> lines = new ArrayList<>(List.of(
                JournalLine.debit(1, CASH, usd(10)), JournalLine.credit(2, UNAPPLIED_RECEIPTS, usd(10))));
        JournalTransaction j = journal(JournalKind.PAYMENT_RECEIVED, null, lines);
        lines.add(JournalLine.debit(3, CASH, usd(1)));
        assertThat(j.lines()).hasSize(2);
        assertThatThrownBy(() -> j.lines().add(JournalLine.debit(3, CASH, usd(1))))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void allocationAmountMustBePositive() {
        assertThatThrownBy(() -> new Allocation(Ids.newId(), TENANT, Ids.newId(), Ids.newId(), usd(0), "alloc-1", T0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
