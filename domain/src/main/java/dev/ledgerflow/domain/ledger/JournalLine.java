package dev.ledgerflow.domain.ledger;

import dev.ledgerflow.domain.money.Money;
import java.util.Objects;

/**
 * One side of a double-entry posting. Modelled as (side, positive amount) so a line can never carry
 * both a debit and a credit; stored as {@code debit_minor}/{@code credit_minor} with exactly one positive.
 */
public record JournalLine(int lineNo, AccountCode account, EntrySide side, Money amount) {

    public JournalLine {
        Objects.requireNonNull(account, "account");
        Objects.requireNonNull(side, "side");
        Objects.requireNonNull(amount, "amount");
        if (lineNo < 1 || lineNo > Short.MAX_VALUE) {
            throw new IllegalArgumentException("lineNo must be between 1 and " + Short.MAX_VALUE);
        }
        if (!amount.isPositive()) {
            throw new IllegalArgumentException("journal line amount must be positive");
        }
    }

    public static JournalLine debit(int lineNo, AccountCode account, Money amount) {
        return new JournalLine(lineNo, account, EntrySide.DEBIT, amount);
    }

    public static JournalLine credit(int lineNo, AccountCode account, Money amount) {
        return new JournalLine(lineNo, account, EntrySide.CREDIT, amount);
    }

    public long debitMinor() {
        return side == EntrySide.DEBIT ? amount.amountMinor() : 0L;
    }

    public long creditMinor() {
        return side == EntrySide.CREDIT ? amount.amountMinor() : 0L;
    }
}
