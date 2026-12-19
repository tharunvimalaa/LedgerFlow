package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/** {@code GET /v1/invoices} and {@code GET /v1/exceptions}: keyset pagination, bounds, filters, isolation. */
class ListingApiIT extends ApiTestSupport {

    private List<String> createInvoices(TenantId t, int n) {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            ids.add(post("/v1/invoices", t, invoice("inv-" + i, 1_000 + i)).json().get("invoice").get("id").asString());
        }
        return ids;
    }

    private static List<String> ids(JsonNode page) {
        return page.get("items").valueStream().map(i -> i.get("id").asString()).toList();
    }

    /** Follows next_cursor to the end, asserting every page is within the limit. */
    private List<String> walk(String firstPath, TenantId t, int limit) {
        List<String> all = new ArrayList<>();
        String path = firstPath;
        for (int pages = 0; pages < 100; pages++) {
            Response r = get(path, t);
            assertThat(r.status()).as(r.body()).isEqualTo(200);
            assertThat(r.json().get("limit").asInt()).isEqualTo(limit);
            assertThat(r.json().get("items").size()).isLessThanOrEqualTo(limit);
            all.addAll(ids(r.json()));
            JsonNode next = r.json().get("next_cursor");
            if (next.isNull()) {
                return all;
            }
            path = firstPath + (firstPath.contains("?") ? "&" : "?") + "cursor=" + next.asString();
        }
        throw new AssertionError("pagination did not terminate");
    }

    @Test
    void invoicesPageDeterministicallyInIdOrderWithoutGapsOrRepeats() {
        TenantId t = tenant();
        List<String> created = createInvoices(t, 7);

        Response first = get("/v1/invoices?limit=3", t);
        assertThat(ids(first.json())).hasSize(3);
        assertThat(first.json().get("next_cursor").isString()).isTrue();
        List<String> all = walk("/v1/invoices?limit=3", t, 3);
        assertThat(all).doesNotHaveDuplicates().containsExactlyInAnyOrderElementsOf(created);
        assertThat(all).isSorted();
        // The same request returns the same page.
        assertThat(get("/v1/invoices?limit=3", t).json()).isEqualTo(first.json());

        // Default and exact-fit pages.
        Response all7 = get("/v1/invoices", t);
        assertThat(all7.json().get("limit").asInt()).isEqualTo(50);
        assertThat(ids(all7.json())).containsExactlyElementsOf(all);
        assertThat(all7.json().get("next_cursor").isNull()).isTrue();
        assertThat(get("/v1/invoices?limit=7", t).json().get("next_cursor").isNull()).isTrue();
    }

    @Test
    void rowsInsertedBetweenPagesAreNeitherRepeatedNorShiftLaterPages() {
        TenantId t = tenant();
        createInvoices(t, 4);
        Response page1 = get("/v1/invoices?limit=2", t);
        post("/v1/invoices", t, invoice("inv-late", 5));
        Response page2 = get("/v1/invoices?limit=2&cursor=" + page1.json().get("next_cursor").asString(), t);
        Response page3 = get("/v1/invoices?limit=2&cursor=" + page2.json().get("next_cursor").asString(), t);
        List<String> seen = new ArrayList<>(ids(page1.json()));
        seen.addAll(ids(page2.json()));
        seen.addAll(ids(page3.json()));
        assertThat(seen).hasSize(5).doesNotHaveDuplicates().isSorted();
    }

    @Test
    void theStatusFilterAppliesAcrossPages() {
        TenantId t = tenant();
        createInvoices(t, 5);
        // Pay inv-1 and inv-3 in full, inv-4 in part.
        post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 1_001));
        post("/v1/payment-events", t, payment("evt-3", "pay-3", "inv-3", 1_003));
        post("/v1/payment-events", t, payment("evt-4", "pay-4", "inv-4", 10));

        List<String> paid = walk("/v1/invoices?status=PAID&limit=1", t, 1);
        assertThat(paid).hasSize(2);
        for (String id : paid) {
            assertThat(get("/v1/invoices/" + id, t).json().get("status").asString()).isEqualTo("PAID");
        }
        assertThat(walk("/v1/invoices?status=PARTIALLY_PAID", t, 50)).hasSize(1);
        assertThat(walk("/v1/invoices?status=OPEN&limit=2", t, 2)).hasSize(2);
    }

    @Test
    void cursorsAreBoundToTenantEndpointAndFilters() {
        TenantId t = tenant();
        TenantId other = tenant();
        createInvoices(t, 3);
        createInvoices(other, 3);
        String cursor = get("/v1/invoices?limit=1", t).json().get("next_cursor").asString();

        for (String path : List.of("/v1/invoices?status=OPEN&limit=1&cursor=" + cursor,
                "/v1/exceptions?limit=1&cursor=" + cursor,
                "/v1/invoices?limit=1&cursor=not-a-cursor",
                "/v1/invoices?limit=1&cursor=" + "A".repeat(600),
                "/v1/invoices?limit=1&cursor=djEKaW52b2ljZXMKbm90LWEtdXVpZA")) {
            Response r = get(path, t);
            assertThat(r.status()).as(path).isEqualTo(400);
            assertThat(r.json().get("code").asString()).as(path).isEqualTo("INVALID_CURSOR");
        }
        Response crossTenant = get("/v1/invoices?limit=1&cursor=" + cursor, other);
        assertThat(crossTenant.status()).isEqualTo(400);
        assertThat(crossTenant.json().get("code").asString()).isEqualTo("INVALID_CURSOR");
    }

    @Test
    void pageSizesAndParametersAreBoundedAndStrict() {
        TenantId t = tenant();
        for (String query : List.of("limit=0", "limit=201", "limit=-1", "limit=abc", "limit=1.5", "limit=",
                "status=paid", "status=VOID", "stauts=PAID", "limit=1&limit=2")) {
            Response r = get("/v1/invoices?" + query, t);
            assertThat(r.status()).as(query).isEqualTo(400);
            assertThat(r.json().get("code").asString()).as(query).isEqualTo("INVALID_PARAMETER");
        }
        assertThat(get("/v1/invoices?limit=200", t).status()).isEqualTo(200);
        assertThat(get("/v1/exceptions?limit=201", t).status()).isEqualTo(400);
        assertThat(get("/v1/exceptions?reason=TYPO", t).status()).isEqualTo(400);
        assertThat(get("/v1/invoices/" + java.util.UUID.randomUUID() + "/timeline?limit=501", t).status())
                .isEqualTo(400);
    }

    @Test
    void listsNeverShowAnotherTenantsRows() {
        TenantId a = tenant();
        TenantId b = tenant();
        createInvoices(a, 3);
        post("/v1/payment-events", a, payment("evt-1", "pay-1", null, 10));
        assertThat(ids(get("/v1/invoices", b).json())).isEmpty();
        assertThat(get("/v1/exceptions", b).json().get("items")).isEmpty();
        assertThat(ids(get("/v1/invoices", a).json())).hasSize(3);
        assertThat(get("/v1/exceptions", a).json().get("items")).hasSize(1);
    }

    @Test
    void theReviewQueuePagesInOpeningOrderWithFiltersAndExactEvidenceAmounts() {
        TenantId t = tenant();
        List<String> payments = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            payments.add(post("/v1/payment-events", t, payment("evt-" + i, "pay-" + i, null, 100 + i))
                    .json().get("ingestion").get("payment_id").asString());
        }
        post("/v1/invoices", t, invoice("inv-big", 1));
        String max = Long.toString(Long.MAX_VALUE);
        post("/v1/payment-events", t, payment("evt-big", "pay-big", "inv-big", max));

        List<JsonNode> items = new ArrayList<>();
        String path = "/v1/exceptions?limit=2";
        while (path != null) {
            JsonNode page = get(path, t).json();
            assertThat(page.get("items").size()).isLessThanOrEqualTo(2);
            page.get("items").valueStream().forEach(items::add);
            path = page.get("next_cursor").isNull() ? null : "/v1/exceptions?limit=2&cursor=" + page.get("next_cursor").asString();
        }
        assertThat(items).hasSize(6);
        assertThat(items.stream().map(i -> i.get("id").asString())).doesNotHaveDuplicates();
        assertThat(items.stream().map(i -> i.get("created_at").asString() + "/" + i.get("id").asString())).isSorted();
        assertThat(items.subList(0, 5).stream().map(i -> i.get("payment_id").asString())).containsExactlyElementsOf(payments);

        JsonNode missing = items.getFirst();
        assertThat(missing.get("reason").asString()).isEqualTo("MISSING_REFERENCE");
        assertThat(missing.get("status").asString()).isEqualTo("OPEN");
        assertThat(missing.get("evidence").get("amount_minor").asString()).isEqualTo("100");
        assertThat(missing.get("evidence").get("payment_ref").asString()).isEqualTo("pay-0");

        JsonNode over = items.getLast();
        assertThat(over.get("reason").asString()).isEqualTo("OVERPAYMENT");
        assertThat(over.get("invoice_ref").asString()).isEqualTo("inv-big");
        assertThat(over.get("evidence").get("payment_amount_minor").asString()).isEqualTo(max);
        assertThat(over.get("evidence").get("residual_minor").asString()).isEqualTo(Long.toString(Long.MAX_VALUE - 1));
        assertThat(over.get("evidence").get("applied_minor").asString()).isEqualTo("1");

        assertThat(get("/v1/exceptions?reason=OVERPAYMENT", t).json().get("items")).hasSize(1);
        assertThat(get("/v1/exceptions?reason=MISSING_REFERENCE&status=OPEN&limit=10", t).json().get("items")).hasSize(5);
        assertThat(get("/v1/exceptions?status=RESOLVED", t).json().get("items")).isEmpty();
    }
}
