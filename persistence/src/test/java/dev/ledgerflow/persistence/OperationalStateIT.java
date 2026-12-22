package dev.ledgerflow.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import java.time.Clock;
import org.junit.jupiter.api.Test;

/**
 * Stage 3D.0 (ADR-0027): the bounded pipeline observation, run as the restricted runtime role against real PostgreSQL.
 * It must read correctly, write nothing, and report the outbox backlog without scanning history.
 */
class OperationalStateIT extends ReconciliationTestSupport {

    private final OperationalState state =
            new OperationalState(TXM, JDBC, ProcessingStatusQuery.DEFAULT_CONSUMER_GROUP);

    @Test
    void theOutboxBacklogGrowsByExactlyTheRowsAnnounced() {
        OperationalState.Observation before = state.observe();
        TenantId t = tenant();
        InvoiceIssuanceService outbox = new InvoiceIssuanceService(TXM, JDBC, Clock.systemUTC(),
                NotificationMode.OUTBOX, ProcessingMode.ASYNCHRONOUS);
        for (int i = 0; i < 3; i++) {
            outbox.issue(invoiceSub(t, "inv-" + i, 100 + i));
        }
        OperationalState.Observation after = state.observe();
        assertThat(after.outboxPendingCapped()).isFalse();
        assertThat(after.outboxPending()).isEqualTo(before.outboxPending() + 3);
        assertThat(after.outboxDueSeconds()).as("something is now due; its age is not negative").isGreaterThanOrEqualTo(0);
        assertThat(after.asOf()).isAfterOrEqualTo(before.asOf());
        assertThat(after.recoveryScheduled()).isGreaterThanOrEqualTo(0);
        assertThat(after.recoveryLeased()).isGreaterThanOrEqualTo(0);
        assertThat(after.recoveryManualReview()).isGreaterThanOrEqualTo(0);
    }

    @Test
    void everyCountStopsAtItsCapAndSaysSo() {
        TenantId t = tenant();
        InvoiceIssuanceService outbox = new InvoiceIssuanceService(TXM, JDBC, Clock.systemUTC(),
                NotificationMode.OUTBOX, ProcessingMode.ASYNCHRONOUS);
        for (int i = 0; i < 3; i++) {
            outbox.issue(invoiceSub(t, "cap-" + i, 100 + i));
        }
        OperationalState capped = new OperationalState(TXM, JDBC, ProcessingStatusQuery.DEFAULT_CONSUMER_GROUP, 2);
        OperationalState.Observation o = capped.observe();
        assertThat(o.outboxPending()).as("stops at the cap").isEqualTo(2);
        assertThat(o.outboxPendingCapped()).isTrue();
        OperationalState.Observation roomy = new OperationalState(TXM, JDBC,
                ProcessingStatusQuery.DEFAULT_CONSUMER_GROUP, 1_000_000).observe();
        assertThat(roomy.outboxPendingCapped()).isFalse();
        assertThat(roomy.outboxPending()).isGreaterThanOrEqualTo(3);
    }

    @Test
    void invalidCapsAreRefused() {
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> new OperationalState(TXM, JDBC, "g", 0));
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> new OperationalState(TXM, JDBC, "g", 1_000_001));
    }

    @Test
    void observingWritesNothing() {
        TenantId t = tenant();
        long before = JDBC.sql("SELECT (SELECT count(*) FROM outbox) + (SELECT count(*) FROM journal_transactions)"
                + " + (SELECT count(*) FROM payments)").query(Long.class).single();
        state.observe();
        state.observe();
        long after = JDBC.sql("SELECT (SELECT count(*) FROM outbox) + (SELECT count(*) FROM journal_transactions)"
                + " + (SELECT count(*) FROM payments)").query(Long.class).single();
        assertThat(after).isEqualTo(before);
        assertThat(t).isNotNull();
    }
}
