package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import java.math.BigInteger;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/** {@code GET /v1/dashboard/summary}: exact, overflow-safe totals from one snapshot. */
class DashboardApiIT extends ApiTestSupport {

    private JsonNode summary(TenantId t) {
        Response r = get("/v1/dashboard/summary", t);
        assertThat(r.status()).as(r.body()).isEqualTo(200);
        return r.json();
    }

    @Test
    void anEmptyTenantHasEveryKeyAtZero() {
        JsonNode s = summary(tenant());
        assertThat(s.get("consistency").asString()).isEqualTo("SNAPSHOT");
        assertThat(Instant.parse(s.get("as_of").asString())).isBefore(Instant.now().plusSeconds(5));
        assertThat(s.get("invoices").get("count").asLong()).isZero();
        assertThat(s.get("invoices").get("by_status").propertyNames()).containsExactly("OPEN", "PARTIALLY_PAID", "PAID");
        assertThat(s.get("invoices").get("totals").get("USD").get("amount_minor").asString()).isEqualTo("0");
        assertThat(s.get("payments").get("by_reconciliation_state").propertyNames())
                .containsExactly("PENDING_EVALUATION", "AWAITING_INVOICE", "RECONCILED", "NEEDS_REVIEW");
        assertThat(s.get("payment_events").get("by_status").propertyNames())
                .containsExactly("RECEIVED", "PROCESSED", "DUPLICATE_PAYMENT", "CONFLICT");
        assertThat(s.get("review_items").get("open").asLong()).isZero();
    }

    @Test
    void totalsAndCountsMatchTheRecordedActivityExactly() {
        TenantId t = tenant();
        post("/v1/invoices", t, invoice("inv-1", 10_000));
        post("/v1/invoices", t, invoice("inv-2", 5_000));
        post("/v1/invoices", t, invoice("inv-3", 1_000));
        post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 10_000));      // matched in full
        post("/v1/payment-events", t, payment("evt-2", "pay-2", "inv-2", 2_000));       // partial
        post("/v1/payment-events", t, payment("evt-3", "pay-3", null, 700));            // missing reference
        post("/v1/payment-events", t, payment("evt-4", "pay-4", "inv-missing", 300));   // awaiting
        post("/v1/payment-events", t, payment("evt-1b", "pay-1", "inv-1", 10_000));     // duplicate delivery
        post("/v1/payment-events", t, payment("evt-1c", "pay-1", "inv-1", 9));          // payment-ref conflict
        post("/v1/payment-events", t, payment("evt-3", "pay-3", null, 701));            // event-id conflict

        JsonNode s = summary(t);
        JsonNode inv = s.get("invoices");
        assertThat(inv.get("count").asLong()).isEqualTo(3);
        assertThat(inv.get("by_status").get("OPEN").asLong()).isEqualTo(1);
        assertThat(inv.get("by_status").get("PARTIALLY_PAID").asLong()).isEqualTo(1);
        assertThat(inv.get("by_status").get("PAID").asLong()).isEqualTo(1);
        JsonNode invUsd = inv.get("totals").get("USD");
        assertThat(invUsd.get("amount_minor").asString()).isEqualTo("16000");
        assertThat(invUsd.get("allocated_minor").asString()).isEqualTo("12000");
        assertThat(invUsd.get("outstanding_minor").asString()).isEqualTo("4000");

        JsonNode pay = s.get("payments");
        assertThat(pay.get("count").asLong()).isEqualTo(4);
        assertThat(pay.get("by_reconciliation_state").get("RECONCILED").asLong()).isEqualTo(2);
        assertThat(pay.get("by_reconciliation_state").get("NEEDS_REVIEW").asLong()).isEqualTo(1);
        assertThat(pay.get("by_reconciliation_state").get("AWAITING_INVOICE").asLong()).isEqualTo(1);
        assertThat(pay.get("by_reconciliation_state").get("PENDING_EVALUATION").asLong()).isZero();
        JsonNode payUsd = pay.get("totals").get("USD");
        assertThat(payUsd.get("received_minor").asString()).isEqualTo("13000");
        assertThat(payUsd.get("applied_minor").asString()).isEqualTo("12000");
        assertThat(payUsd.get("unapplied_minor").asString()).isEqualTo("1000");

        assertThat(s.get("allocations").get("count").asLong()).isEqualTo(2);
        assertThat(s.get("allocations").get("totals").get("USD").get("amount_minor").asString()).isEqualTo("12000");

        JsonNode events = s.get("payment_events");
        assertThat(events.get("stored").asLong()).isEqualTo(6);
        assertThat(events.get("by_status").get("PROCESSED").asLong()).isEqualTo(4);
        assertThat(events.get("by_status").get("DUPLICATE_PAYMENT").asLong()).isEqualTo(1);
        assertThat(events.get("by_status").get("CONFLICT").asLong()).isEqualTo(1);
        assertThat(events.get("rejected_event_id_reuses").asLong()).isEqualTo(1);

        JsonNode review = s.get("review_items");
        assertThat(review.get("open").asLong()).isEqualTo(3);
        assertThat(review.get("open_by_reason").get("MISSING_REFERENCE").asLong()).isEqualTo(1);
        assertThat(review.get("open_by_reason").get("CONFLICTING_DUPLICATE").asLong()).isEqualTo(1);
        assertThat(review.get("open_by_reason").get("EVENT_ID_CONFLICT").asLong()).isEqualTo(1);
    }

    @Test
    void totalsBeyondTheSixtyFourBitRangeStayExact() {
        TenantId t = tenant();
        String max = Long.toString(Long.MAX_VALUE);
        for (int i = 0; i < 3; i++) {
            assertThat(post("/v1/invoices", t, invoice("inv-" + i, max)).status()).isEqualTo(201);
            assertThat(post("/v1/payment-events", t, payment("evt-" + i, "pay-" + i, "inv-" + i, max)).status())
                    .isEqualTo(202);
        }
        String threeMax = BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.valueOf(3)).toString();
        assertThat(threeMax).isEqualTo("27670116110564327421");

        JsonNode s = summary(t);
        assertThat(s.get("invoices").get("totals").get("USD").get("amount_minor").asString()).isEqualTo(threeMax);
        assertThat(s.get("invoices").get("totals").get("USD").get("allocated_minor").asString()).isEqualTo(threeMax);
        assertThat(s.get("invoices").get("totals").get("USD").get("outstanding_minor").asString()).isEqualTo("0");
        assertThat(s.get("payments").get("totals").get("USD").get("received_minor").asString()).isEqualTo(threeMax);
        assertThat(s.get("payments").get("totals").get("USD").get("applied_minor").asString()).isEqualTo(threeMax);
        assertThat(s.get("allocations").get("totals").get("USD").get("amount_minor").asString()).isEqualTo(threeMax);
    }

    /**
     * Writers reconcile payments while the dashboard is read. Every response must be internally
     * consistent: allocated, applied and allocation totals are three views of the same allocation
     * rows, so they only agree when all were read from one snapshot.
     */
    @Test
    void everyFigureComesFromOneSnapshotWhileWritesContinue() throws Exception {
        TenantId t = tenant();
        post("/v1/invoices", t, invoice("inv-1", 1_000_000));
        int payments = 40;
        AtomicBoolean done = new AtomicBoolean();
        CompletableFuture<Void> writer = CompletableFuture.runAsync(() -> {
            try {
                for (int i = 0; i < payments; i++) {
                    assertThat(post("/v1/payment-events", t, payment("evt-" + i, "pay-" + i, "inv-1", 1_000)).status())
                            .isEqualTo(202);
                }
            } finally {
                done.set(true);
            }
        });
        List<JsonNode> reads = new ArrayList<>();
        while (!done.get() || reads.size() < 5) {
            reads.add(summary(t));
        }
        writer.get(120, TimeUnit.SECONDS);
        reads.add(summary(t));

        for (JsonNode s : reads) {
            String allocated = s.get("invoices").get("totals").get("USD").get("allocated_minor").asString();
            assertThat(s.get("payments").get("totals").get("USD").get("applied_minor").asString()).isEqualTo(allocated);
            assertThat(s.get("allocations").get("totals").get("USD").get("amount_minor").asString()).isEqualTo(allocated);
            long allocations = s.get("allocations").get("count").asLong();
            assertThat(s.get("payments").get("by_reconciliation_state").get("RECONCILED").asLong()).isEqualTo(allocations);
            assertThat(new BigInteger(allocated)).isEqualTo(BigInteger.valueOf(1_000L * allocations));
            assertThat(s.get("payment_events").get("by_status").get("PROCESSED").asLong())
                    .isEqualTo(s.get("payments").get("count").asLong());
        }
        JsonNode last = reads.getLast();
        assertThat(last.get("allocations").get("count").asLong()).isEqualTo(payments);
        assertThat(reads.stream().map(s -> s.get("allocations").get("count").asLong()).distinct().count())
                .as("reads overlapped the writes").isGreaterThan(1);
    }
}
