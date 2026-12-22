package dev.ledgerflow.persistence;

import static dev.ledgerflow.domain.ledger.AccountCode.CASH;
import static dev.ledgerflow.domain.ledger.AccountCode.UNAPPLIED_RECEIPTS;
import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.Ids;
import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.domain.ledger.JournalKind;
import dev.ledgerflow.domain.ledger.JournalLine;
import dev.ledgerflow.domain.ledger.JournalTransaction;
import dev.ledgerflow.domain.money.CurrencyCode;
import dev.ledgerflow.domain.money.Money;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;

/**
 * Stage 3B: the journal drill-down query, including the compensation link that no business flow can create yet
 * (business journals cannot be compensated until a reversal workflow exists, V5), so it is exercised here with a
 * generic journal and the same internal compensation the posting tests use.
 */
class JournalDetailQueryIT extends PostgresTestSupport {

    private final PostingService posting = new PostingService(JDBC, Clock.systemUTC());
    private final JournalDetailQuery query = new JournalDetailQuery(new DataSourceTransactionManager(DATA_SOURCE), JDBC);

    private static JournalTransaction generic(TenantId t, long amount) {
        Money m = Money.ofMinor(amount, CurrencyCode.USD);
        return new JournalTransaction(Ids.newId(), t, "test-journal/1", JournalKind.PAYMENT_RECEIVED, CurrencyCode.USD,
                null, Instant.parse("2026-01-01T10:00:00Z"),
                List.of(JournalLine.debit(1, CASH, m), JournalLine.credit(2, UNAPPLIED_RECEIPTS, m)));
    }

    @Test
    void aJournalShowsItsLinesSealAndTheCompensationThatReversesIt() {
        TenantId t = newTenant();
        UUID original = TX.execute(s -> posting.post(generic(t, 7_500))).journal().id();

        var before = query.find(t, original).orElseThrow();
        assertThat(before.value().journal().lines()).hasSize(2);
        assertThat(before.value().seal().sealed()).isTrue();
        assertThat(before.value().seal().lineCount()).isEqualTo(2);
        assertThat(before.value().seal().totalMinor()).isEqualTo(7_500);
        assertThat(before.value().compensationId()).as("not compensated: null, not a guess").isNull();

        UUID compensation = TX.execute(s -> posting.compensate(t, original)).journal().id();

        var after = query.find(t, original).orElseThrow();
        assertThat(after.value().compensationId()).isEqualTo(compensation);
        var reversal = query.find(t, compensation).orElseThrow().value();
        assertThat(reversal.journal().kind()).isEqualTo(JournalKind.COMPENSATION);
        assertThat(reversal.journal().reversesJournalId()).isEqualTo(original);
        assertThat(reversal.compensationId()).as("a compensation is never itself compensated").isNull();
        assertThat(reversal.journal().lines()).extracting(l -> l.side().name()).containsExactly("CREDIT", "DEBIT");
    }

    @Test
    void anotherTenantsOrUnknownJournalIsNotFound() {
        TenantId owner = newTenant();
        TenantId other = newTenant();
        UUID journal = TX.execute(s -> posting.post(generic(owner, 100))).journal().id();

        assertThat(query.find(other, journal)).isEmpty();
        assertThat(query.find(owner, UUID.randomUUID())).isEmpty();
        assertThat(query.find(owner, journal)).isPresent();
    }
}
