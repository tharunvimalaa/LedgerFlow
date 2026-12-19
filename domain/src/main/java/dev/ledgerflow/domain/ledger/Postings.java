package dev.ledgerflow.domain.ledger;

import static dev.ledgerflow.domain.ledger.AccountCode.ACCOUNTS_RECEIVABLE;
import static dev.ledgerflow.domain.ledger.AccountCode.CASH;
import static dev.ledgerflow.domain.ledger.AccountCode.REVENUE;
import static dev.ledgerflow.domain.ledger.AccountCode.UNAPPLIED_RECEIPTS;

import dev.ledgerflow.domain.invoice.Invoice;
import dev.ledgerflow.domain.payment.Payment;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * The only ways to build business journals (blueprint section 4, simplified bookkeeping model).
 * Pure functions: no I/O, no clock, so the same inputs always produce the same journal.
 */
public final class Postings {

    private Postings() {
    }

    /** Invoice issued: debit accounts receivable, credit revenue, for the full invoice amount. */
    public static JournalTransaction invoiceIssued(UUID journalId, Invoice invoice, Instant createdAt) {
        return new JournalTransaction(journalId, invoice.tenantId(),
                OperationKeys.invoiceIssued(invoice.source(), invoice.externalRef()),
                JournalKind.INVOICE_ISSUED, invoice.amount().currency(), null, createdAt, List.of(
                JournalLine.debit(1, ACCOUNTS_RECEIVABLE, invoice.amount()),
                JournalLine.credit(2, REVENUE, invoice.amount())));
    }

    /** Payment received: debit cash, credit unapplied receipts, for the full payment amount. */
    public static JournalTransaction paymentReceived(UUID journalId, Payment payment, Instant createdAt) {
        return new JournalTransaction(journalId, payment.tenantId(),
                OperationKeys.paymentReceived(payment.source(), payment.paymentRef()),
                JournalKind.PAYMENT_RECEIVED, payment.amount().currency(), null, createdAt, List.of(
                JournalLine.debit(1, CASH, payment.amount()),
                JournalLine.credit(2, UNAPPLIED_RECEIPTS, payment.amount())));
    }

    /** Allocation: debit unapplied receipts, credit accounts receivable, for the allocated amount. */
    public static JournalTransaction allocation(UUID journalId, Allocation allocation, Instant createdAt) {
        return new JournalTransaction(journalId, allocation.tenantId(),
                OperationKeys.allocation(allocation.paymentId(), allocation.invoiceId()),
                JournalKind.ALLOCATION, allocation.amount().currency(), null, createdAt, List.of(
                JournalLine.debit(1, UNAPPLIED_RECEIPTS, allocation.amount()),
                JournalLine.credit(2, ACCOUNTS_RECEIVABLE, allocation.amount())));
    }

    /**
     * Exact inverse of {@code original}: same line numbers, accounts and amounts with every side
     * flipped, referencing the original. A compensation cannot itself be compensated: re-posting
     * the original effect would be a new business operation with its own key.
     */
    public static JournalTransaction compensationOf(UUID journalId, JournalTransaction original, Instant createdAt) {
        if (original.kind() == JournalKind.COMPENSATION) {
            throw new IllegalArgumentException("a compensation cannot itself be compensated");
        }
        List<JournalLine> inverse = new ArrayList<>(original.lines().size());
        for (JournalLine line : original.lines()) {
            inverse.add(new JournalLine(line.lineNo(), line.account(), line.side().opposite(), line.amount()));
        }
        return new JournalTransaction(journalId, original.tenantId(), OperationKeys.compensation(original.id()),
                JournalKind.COMPENSATION, original.currency(), original.id(), createdAt, inverse);
    }
}
