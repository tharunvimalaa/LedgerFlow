package dev.ledgerflow.domain.ledger;

import dev.ledgerflow.domain.common.Identifiers;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.common.Timestamps;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * A balanced double-entry journal transaction. It cannot be constructed empty, single-sided,
 * unbalanced, mixed-currency or with gaps in line numbering. Posted journals are immutable;
 * corrections are new {@link JournalKind#COMPENSATION} journals that reference the original.
 *
 * @param operationKey idempotency key: one business operation produces at most one journal per tenant
 */
public record JournalTransaction(
        UUID id,
        TenantId tenantId,
        String operationKey,
        JournalKind kind,
        CurrencyCode currency,
        UUID reversesJournalId,
        Instant createdAt,
        List<JournalLine> lines) {

    public JournalTransaction {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(tenantId, "tenantId");
        Identifiers.requireOperationKey(operationKey);
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(currency, "currency");
        Timestamps.requireMicros("createdAt", createdAt);
        Objects.requireNonNull(lines, "lines");
        lines = List.copyOf(lines);

        if ((kind == JournalKind.COMPENSATION) != (reversesJournalId != null)) {
            throw new IllegalArgumentException("only COMPENSATION journals reference a reversed journal");
        }
        if (id.equals(reversesJournalId)) {
            throw new IllegalArgumentException("a journal cannot reverse itself");
        }
        if (lines.size() < 2) {
            throw new IllegalArgumentException("a journal needs at least two lines, got " + lines.size());
        }
        Money debits = Money.zero(currency);
        Money credits = Money.zero(currency);
        for (int i = 0; i < lines.size(); i++) {
            JournalLine line = lines.get(i);
            if (line.lineNo() != i + 1) {
                throw new IllegalArgumentException("line numbers must be 1..n in order; found " + line.lineNo() + " at " + (i + 1));
            }
            if (line.amount().currency() != currency) {
                throw new IllegalArgumentException("line " + line.lineNo() + " currency differs from journal currency");
            }
            if (line.side() == EntrySide.DEBIT) {
                debits = debits.plus(line.amount());
            } else {
                credits = credits.plus(line.amount());
            }
        }
        if (!debits.equals(credits)) {
            throw new IllegalArgumentException("unbalanced journal: debits " + debits.amountMinor()
                    + " != credits " + credits.amountMinor());
        }
    }

    /**
     * True if {@code other} records the same financial effect: same tenant, operation key, kind,
     * currency, reversal link and lines. Id and creation time are transport details and ignored.
     */
    public boolean sameContentAs(JournalTransaction other) {
        return tenantId.equals(other.tenantId)
                && operationKey.equals(other.operationKey)
                && kind == other.kind
                && currency == other.currency
                && Objects.equals(reversesJournalId, other.reversesJournalId)
                && lines.equals(other.lines);
    }

    /** Sum of debits, which equals the sum of credits. */
    public Money total() {
        Money sum = Money.zero(currency);
        for (JournalLine line : lines) {
            if (line.side() == EntrySide.DEBIT) {
                sum = sum.plus(line.amount());
            }
        }
        return sum;
    }
}
