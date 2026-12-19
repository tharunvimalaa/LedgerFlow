package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.api.web.Paging;
import dev.ledgerflow.domain.common.TenantId;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/** {@code GET /v1/invoices/{id}/timeline}. */
class TimelineApiIT extends ApiTestSupport {

    private List<JsonNode> entries(JsonNode page) {
        List<JsonNode> out = new ArrayList<>();
        page.get("entries").valueStream().forEach(out::add);
        return out;
    }

    @Test
    void theTimelineRecordsEveryDeliveryAllocationAndReviewItemInOrder() {
        TenantId t = tenant();
        // A payment arrives before its invoice, then the invoice, then more deliveries.
        post("/v1/payment-events", t, payment("evt-0", "pay-0", "inv-1", 3_000));
        Response created = post("/v1/invoices", t, invoice("inv-1", 10_000));
        String id = created.json().get("invoice").get("id").asString();
        post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 4_000));
        post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 4_000));      // replay: no new entry
        post("/v1/payment-events", t, payment("evt-1b", "pay-1", "inv-1", 4_000));     // duplicate delivery
        post("/v1/payment-events", t, payment("evt-1c", "pay-1", "inv-1", 4_001));     // payment-ref conflict
        post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 4_002));      // event-id conflict
        post("/v1/payment-events", t, payment("evt-2", "pay-2", "inv-1", 5_000));      // overpays by 2,000
        post("/v1/payment-events", t, payment("evt-x", "pay-x", "inv-other", 1));      // another invoice

        Response r = get("/v1/invoices/" + id + "/timeline", t);
        assertThat(r.status()).isEqualTo(200);
        assertThat(r.json().get("invoice").get("status").asString()).isEqualTo("PAID");
        assertThat(r.json().get("next_cursor").isNull()).isTrue();
        List<JsonNode> all = entries(r.json());
        assertThat(all.stream().map(e -> e.get("kind").asString())).containsExactly(
                "PAYMENT_DELIVERY",          // evt-0, before the invoice existed
                "INVOICE_ISSUED",
                "ALLOCATION",                // pay-0 woken by the issuance
                "PAYMENT_DELIVERY",          // evt-1
                "ALLOCATION",                // pay-1
                "PAYMENT_DELIVERY",          // evt-1b duplicate
                "PAYMENT_DELIVERY",          // evt-1c conflict
                "REVIEW_ITEM_OPENED",        // CONFLICTING_DUPLICATE
                "EVENT_ID_REUSE_REJECTED",   // evt-1 reused
                "REVIEW_ITEM_OPENED",        // EVENT_ID_CONFLICT
                "PAYMENT_DELIVERY",          // evt-2
                "ALLOCATION",                // pay-2, 3,000 of 5,000
                "REVIEW_ITEM_OPENED");       // OVERPAYMENT
        assertThat(all.stream().map(e -> e.get("recorded_at").asString()).map(Instant::parse)).isSorted();

        assertThat(all.get(1).get("amount_minor").asString()).isEqualTo("10000");
        assertThat(all.get(1).get("journal_id").isNull()).isFalse();
        assertThat(all.get(0).get("detail").asString()).isEqualTo("PROCESSED");
        assertThat(all.get(5).get("detail").asString()).isEqualTo("DUPLICATE_PAYMENT");
        assertThat(all.get(6).get("detail").asString()).isEqualTo("CONFLICT");
        assertThat(all.get(6).get("amount_minor").asString()).isEqualTo("4001");
        assertThat(all.get(8).get("event_id").asString()).isEqualTo("evt-1");
        assertThat(all.get(8).get("amount_minor").asString()).isEqualTo("4002");
        assertThat(all.get(12).get("detail").asString()).isEqualTo("OVERPAYMENT");
        assertThat(List.of(all.get(2), all.get(4), all.get(11)).stream().map(e -> e.get("amount_minor").asString()))
                .containsExactly("3000", "4000", "3000");
        assertThat(all.stream().filter(e -> e.get("kind").asString().equals("ALLOCATION"))
                .allMatch(e -> !e.get("journal_id").isNull())).isTrue();
        assertThat(all.stream().map(e -> e.path("payment_ref").asString(""))).doesNotContain("pay-x");
    }

    @Test
    void pagesConcatenateToTheWholeTimeline() {
        TenantId t = tenant();
        String id = post("/v1/invoices", t, invoice("inv-1", 100_000)).json().get("invoice").get("id").asString();
        for (int i = 0; i < 6; i++) {
            post("/v1/payment-events", t, payment("evt-" + i, "pay-" + i, "inv-1", 100));
        }
        List<JsonNode> whole = entries(get("/v1/invoices/" + id + "/timeline", t).json());
        assertThat(whole).hasSize(13);

        List<JsonNode> paged = new ArrayList<>();
        String path = "/v1/invoices/" + id + "/timeline?limit=4";
        while (path != null) {
            JsonNode page = get(path, t).json();
            assertThat(page.get("entries").size()).isLessThanOrEqualTo(4);
            paged.addAll(entries(page));
            path = page.get("next_cursor").isNull() ? null
                    : "/v1/invoices/" + id + "/timeline?limit=4&cursor=" + page.get("next_cursor").asString();
        }
        assertThat(paged).containsExactlyElementsOf(whole);
    }

    @Test
    void anotherTenantsOrAnUnknownInvoiceIs404() {
        TenantId a = tenant();
        TenantId b = tenant();
        String id = post("/v1/invoices", a, invoice("inv-1", 100)).json().get("invoice").get("id").asString();
        assertThat(get("/v1/invoices/" + id + "/timeline", b).status()).isEqualTo(404);
        assertThat(get("/v1/invoices/" + UUID.randomUUID() + "/timeline", a).status()).isEqualTo(404);
        String cursorForA = foreignCursor("timeline/" + a.value() + "/" + id);
        assertThat(get("/v1/invoices/" + id + "/timeline?cursor=" + cursorForA, b).json().get("code").asString())
                .isEqualTo("INVALID_CURSOR");
    }

    /** A well-formed cursor for {@code scope}. */
    private static String foreignCursor(String scope) {
        return Paging.encode(scope, "2026-01-01T00:00:00Z", "0", UUID.randomUUID().toString());
    }
}
