package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import java.math.BigInteger;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * Stage 3B (ADR-0025): the payment read endpoints and the journal drill-down, over real HTTP and PostgreSQL in the
 * default (synchronous) configuration. Read-only: every financial effect here is produced by the unchanged write
 * endpoints, and the {@code @AfterEach} audits of {@link ApiTestSupport} prove the reads changed nothing.
 */
class PaymentReadApiIT extends ApiTestSupport {

    /** Beyond 2^53: exact only if never handled as a double anywhere. */
    private static final String BIG = "9007199254740993";

    /** A payment event with its own source, occurrence time and optional invoice reference. */
    private static String paymentAt(String eventId, String paymentRef, String invoiceRef, long amount, String occurredAt) {
        String ref = invoiceRef == null ? "" : "\"invoice_source\":\"billing\",\"invoice_ref\":\"" + invoiceRef + "\",";
        return """
                {"event_id":"%s","schema_version":1,"type":"payment.received","source":"ledgersim",
                 "payment_ref":"%s",%s"amount_minor":%d,"currency":"USD","occurred_at":"%s"}"""
                .formatted(eventId, paymentRef, ref, amount, occurredAt);
    }

    private JsonNode ok(Response r) {
        assertThat(r.status()).as(r.body()).isEqualTo(200);
        return r.json();
    }

    private static List<String> refs(JsonNode page) {
        List<String> out = new ArrayList<>();
        page.get("items").forEach(i -> out.add(i.get("payment_ref").asString()));
        return out;
    }

    /** Every page of {@code path} (which must already contain a query string), following {@code next_cursor}. */
    private List<JsonNode> walk(String path, TenantId t) {
        List<JsonNode> items = new ArrayList<>();
        String cursor = null;
        for (int pages = 0; pages < 500; pages++) {
            JsonNode page = ok(get(path + (cursor == null ? "" : "&cursor=" + cursor), t));
            page.get("items").forEach(items::add);
            if (page.get("next_cursor").isNull()) {
                return items;
            }
            cursor = page.get("next_cursor").asString();
        }
        throw new AssertionError("pagination did not terminate");
    }

    @Test
    void anEmptyTenantListsNothingAndEveryIdIsNotFound() {
        TenantId t = tenant();
        JsonNode page = ok(get("/v1/payments", t));
        assertThat(page.get("items")).isEmpty();
        assertThat(page.get("next_cursor").isNull()).isTrue();
        assertThat(page.get("limit").asInt()).isEqualTo(50);

        UUID unknown = UUID.randomUUID();
        for (String path : List.of("/v1/payments/" + unknown, "/v1/payments/" + unknown + "/timeline",
                "/v1/journals/" + unknown)) {
            Response r = get(path, t);
            assertThat(r.status()).as(path).isEqualTo(404);
            assertThat(r.json().get("code").asString()).isEqualTo("NOT_FOUND");
        }
        assertThat(get("/v1/payments/not-a-uuid", t).status()).isEqualTo(400);
    }

    @Test
    void filtersCombineExactlyAndOrderAndPagesAreStable() {
        TenantId t = tenant();
        assertThat(post("/v1/invoices", t, invoice("inv-1", 1_000_000)).status()).isEqualTo(201);
        // three reconcile, one has no reference (review), one waits for an invoice that does not exist yet
        for (int i = 1; i <= 3; i++) {
            assertThat(post("/v1/payment-events", t, paymentAt("e" + i, "pay-" + i, "inv-1", 1_000L * i,
                    "2026-01-0" + i + "T12:00:00Z")).status()).isEqualTo(202);
        }
        assertThat(post("/v1/payment-events", t, paymentAt("e4", "pay-4", null, 400, "2026-01-04T12:00:00Z")).status())
                .isEqualTo(202);
        assertThat(post("/v1/payment-events", t, paymentAt("e5", "pay-5", "inv-later", 500, "2026-01-05T12:00:00Z"))
                .status()).isEqualTo(202);

        assertThat(refs(ok(get("/v1/payments", t)))).containsExactly("pay-1", "pay-2", "pay-3", "pay-4", "pay-5");
        assertThat(refs(ok(get("/v1/payments?order=desc", t)))).containsExactly("pay-5", "pay-4", "pay-3", "pay-2", "pay-1");

        assertThat(refs(ok(get("/v1/payments?reconciliation_state=RECONCILED", t)))).containsExactly("pay-1", "pay-2", "pay-3");
        assertThat(refs(ok(get("/v1/payments?reconciliation_state=AWAITING_INVOICE", t)))).containsExactly("pay-5");
        assertThat(refs(ok(get("/v1/payments?reconciliation_state=NEEDS_REVIEW", t)))).containsExactly("pay-4");
        assertThat(refs(ok(get("/v1/payments?reconciliation_state=PENDING_EVALUATION", t)))).isEmpty();
        assertThat(refs(ok(get("/v1/payments?status=APPLIED", t)))).containsExactly("pay-1", "pay-2", "pay-3");
        assertThat(refs(ok(get("/v1/payments?status=UNAPPLIED", t)))).containsExactly("pay-4", "pay-5");
        assertThat(refs(ok(get("/v1/payments?payment_ref=pay-3", t)))).containsExactly("pay-3");
        assertThat(refs(ok(get("/v1/payments?payment_ref=pay", t)))).as("exact, not a prefix").isEmpty();
        assertThat(refs(ok(get("/v1/payments?invoice_source=billing&invoice_ref=inv-1", t))))
                .containsExactly("pay-1", "pay-2", "pay-3");
        assertThat(refs(ok(get("/v1/payments?source=ledgersim&status=APPLIED&order=desc", t))))
                .containsExactly("pay-3", "pay-2", "pay-1");
        assertThat(refs(ok(get("/v1/payments?source=other", t)))).isEmpty();

        // occurred_from inclusive, occurred_to exclusive
        assertThat(refs(ok(get("/v1/payments?occurred_from=2026-01-02T12:00:00Z&occurred_to=2026-01-04T12:00:00Z", t))))
                .containsExactly("pay-2", "pay-3");
        assertThat(refs(ok(get("/v1/payments?occurred_from=2026-01-04T12:00:00Z", t)))).containsExactly("pay-4", "pay-5");
        assertThat(refs(ok(get("/v1/payments?occurred_to=2026-01-01T12:00:00Z", t)))).isEmpty();
        assertThat(refs(ok(get("/v1/payments?occurred_from=2026-01-04T14:00:00%2B02:00", t))))
                .as("an explicit offset, with + encoded").containsExactly("pay-4", "pay-5");

        // pages: 2 + 2 + 1, no repeat or gap, in both directions
        JsonNode first = ok(get("/v1/payments?limit=2", t));
        assertThat(refs(first)).containsExactly("pay-1", "pay-2");
        assertThat(first.get("next_cursor").isNull()).isFalse();
        assertThat(walk("/v1/payments?limit=2", t)).extracting(n -> n.get("payment_ref").asString())
                .containsExactly("pay-1", "pay-2", "pay-3", "pay-4", "pay-5");
        assertThat(walk("/v1/payments?limit=2&order=desc", t)).extracting(n -> n.get("payment_ref").asString())
                .containsExactly("pay-5", "pay-4", "pay-3", "pay-2", "pay-1");
        assertThat(walk("/v1/payments?limit=2&reconciliation_state=RECONCILED", t)).hasSize(3);
        JsonNode lastPage = ok(get("/v1/payments?limit=5", t));
        assertThat(lastPage.get("next_cursor").isNull()).as("an exactly full last page has no next page").isTrue();
    }

    @Test
    void cursorsAndParametersAreStrict() {
        TenantId t = tenant();
        TenantId other = tenant();
        for (int i = 1; i <= 3; i++) {
            post("/v1/payment-events", t, payment("e" + i, "pay-" + i, null, 100));
            post("/v1/payment-events", other, payment("e" + i, "pay-" + i, null, 100));
        }
        String cursor = ok(get("/v1/payments?limit=1", t)).get("next_cursor").asString();
        assertThat(ok(get("/v1/payments?limit=1&cursor=" + cursor, t)).get("items")).hasSize(1);

        // bound to the tenant, the filters and the order
        for (String path : List.of("/v1/payments?limit=1&cursor=" + cursor + "&order=desc",
                "/v1/payments?limit=1&cursor=" + cursor + "&status=UNAPPLIED",
                "/v1/payments?limit=1&cursor=" + cursor + "&source=ledgersim",
                "/v1/invoices?limit=1&cursor=" + cursor)) {
            Response r = get(path, t);
            assertThat(r.status()).as(path).isEqualTo(400);
            assertThat(r.json().get("code").asString()).isEqualTo("INVALID_CURSOR");
        }
        Response foreign = get("/v1/payments?limit=1&cursor=" + cursor, other);
        assertThat(foreign.status()).isEqualTo(400);
        assertThat(foreign.json().get("code").asString()).isEqualTo("INVALID_CURSOR");
        assertThat(get("/v1/payments?cursor=garbage", t).status()).isEqualTo(400);

        for (String bad : List.of("reconciliation_state=BOGUS", "reconciliation_state=reconciled", "status=NOPE",
                "order=sideways", "order=DESC", "limit=0", "limit=201", "limit=abc", "source=UPPER", "payment_ref=%20x",
                "payment_ref=a/b", "occurred_from=yesterday", "occurred_from=2026-01-02T00:00:00",
                "occurred_from=2026-01-02T00:00:00%2B0200", "occurred_to=2026-01-01T00:00:00Z&occurred_from=2026-01-02T00:00:00Z",
                "occurred_from=2026-01-02T00:00:00Z&occurred_to=2026-01-02T00:00:00Z", "unknown=1", "status=APPLIED&status=UNAPPLIED",
                "tenant=" + t.value())) {
            Response r = get("/v1/payments?" + bad, t);
            assertThat(r.status()).as(bad).isEqualTo(400);
            assertThat(r.json().get("code").asString()).as(bad).isEqualTo("INVALID_PARAMETER");
        }
        assertThat(get("/v1/payments", null).status()).as("the tenant header is required").isEqualTo(400);
        assertThat(get("/v1/payments?limit=200", t).status()).isEqualTo(200);
    }

    @Test
    void cursorsStayBoundedAndWorkWithLongTenantsAndEveryLongFilter() {
        // A tenant id and filters at their maximum lengths: the cursor scope once embedded all of them in the cursor.
        String longRef = "r".repeat(120);
        String longSource = "s".repeat(60);
        TenantId t = TenantId.of("long-tenant-" + "x".repeat(51));
        new dev.ledgerflow.persistence.TenantRepository(RUNTIME).ensureExists(t);
        for (int i = 0; i < 3; i++) {
            String body = """
                    {"event_id":"evt-%d","schema_version":1,"type":"payment.received","source":"%s",
                     "payment_ref":"%s-%d","invoice_source":"%s","invoice_ref":"%s","amount_minor":100,"currency":"USD",
                     "occurred_at":"2026-01-02T00:00:00Z"}""".formatted(i, longSource, longRef, i, longSource, longRef);
            Response r = post("/v1/payment-events", t, body);
            assertThat(r.status()).as(r.body()).isEqualTo(202);
        }
        String filters = "?source=" + longSource + "&invoice_source=" + longSource + "&invoice_ref=" + longRef
                + "&status=UNAPPLIED&reconciliation_state=AWAITING_INVOICE&order=desc"
                + "&occurred_from=2026-01-01T00:00:00.000001Z&occurred_to=2026-01-03T00:00:00.999999Z&limit=1";
        List<String> seen = new ArrayList<>();
        String cursor = null;
        for (int page = 0; page < 5; page++) {
            JsonNode body = ok(get("/v1/payments" + filters + (cursor == null ? "" : "&cursor=" + cursor), t));
            body.get("items").forEach(i -> seen.add(i.get("payment_ref").asString()));
            if (body.get("next_cursor").isNull()) {
                break;
            }
            cursor = body.get("next_cursor").asString();
            assertThat(cursor.length()).as("a bounded cursor").isLessThan(256);
        }
        assertThat(seen).as("all three matches, each once, newest first")
                .containsExactly(longRef + "-2", longRef + "-1", longRef + "-0");

        // The digest still binds the cursor to every part of its scope.
        String first = ok(get("/v1/payments" + filters, t)).get("next_cursor").asString();
        assertThat(get("/v1/payments" + filters.replace("order=desc", "order=asc") + "&cursor=" + first, t).status())
                .isEqualTo(400);
        assertThat(get("/v1/payments" + filters.replace("000001Z", "000002Z") + "&cursor=" + first, t).status())
                .isEqualTo(400);
        assertThat(get("/v1/payments" + filters + "&cursor=" + first, tenant()).status()).isEqualTo(400);
        assertThat(get("/v1/payments" + filters + "&cursor=" + first, t).status()).isEqualTo(200);
    }

    @Test
    void amountsBeyondTwoToTheFiftyThreeStayExactInListDetailAndTimeline() {
        TenantId t = tenant();
        assertThat(post("/v1/payment-events", t, payment("e1", "pay-big", null, "\"" + BIG + "\"")).status()).isEqualTo(202);
        JsonNode item = ok(get("/v1/payments", t)).get("items").get(0);
        assertThat(item.get("amount_minor").asString()).isEqualTo(BIG);
        assertThat(item.get("unapplied_minor").asString()).isEqualTo(BIG);
        assertThat(item.get("applied_minor").asString()).isEqualTo("0");
        String id = item.get("id").asString();
        assertThat(ok(get("/v1/payments/" + id, t)).get("payment").get("amount_minor").asString()).isEqualTo(BIG);
        JsonNode delivery = ok(get("/v1/payments/" + id + "/timeline", t)).get("entries").get(0);
        assertThat(delivery.get("amount_minor").asString()).isEqualTo(BIG);
        JsonNode journal = ok(get("/v1/journals/" + delivery.get("journal_id").asString(), t));
        assertThat(journal.get("total_minor").asString()).isEqualTo(BIG);
        journal.get("lines").forEach(l -> assertThat(l.get("amount_minor").asString()).isEqualTo(BIG));
    }

    @Test
    void anotherTenantNeverSeesFindsOrDrillsIntoThePayment() {
        TenantId a = tenant();
        TenantId b = tenant();
        post("/v1/invoices", a, invoice("inv-1", 5_000));
        post("/v1/payment-events", a, payment("e1", "shared-ref", "inv-1", 5_000));
        post("/v1/payment-events", b, payment("e1", "shared-ref", "inv-1", 1_234));

        JsonNode mine = ok(get("/v1/payments", a)).get("items").get(0);
        JsonNode theirs = ok(get("/v1/payments", b)).get("items").get(0);
        assertThat(ok(get("/v1/payments", a)).get("items")).hasSize(1);
        assertThat(ok(get("/v1/payments", b)).get("items")).hasSize(1);
        assertThat(mine.get("id").asString()).isNotEqualTo(theirs.get("id").asString());
        assertThat(mine.get("amount_minor").asString()).isEqualTo("5000");
        assertThat(theirs.get("amount_minor").asString()).isEqualTo("1234");
        assertThat(theirs.get("reconciliation_state").asString()).as("b has no invoice: nothing matched across tenants")
                .isEqualTo("AWAITING_INVOICE");

        String id = mine.get("id").asString();
        String journal = ok(get("/v1/payments/" + id + "/timeline", a)).get("entries").get(0).get("journal_id").asString();
        for (String path : List.of("/v1/payments/" + id, "/v1/payments/" + id + "/timeline", "/v1/journals/" + journal)) {
            assertThat(get(path, a).status()).as("owner " + path).isEqualTo(200);
            Response cross = get(path, b);
            assertThat(cross.status()).as("other tenant " + path).isEqualTo(404);
            assertThat(cross.body()).as("nothing of the other tenant's payment is disclosed").doesNotContain("5000").doesNotContain("pay-1");
        }
        assertThat(refs(ok(get("/v1/payments?payment_ref=shared-ref&order=desc", b)))).hasSize(1);
        assertThat(refs(ok(get("/v1/payments?invoice_ref=inv-1&reconciliation_state=RECONCILED", b)))).isEmpty();
    }

    @Test
    void detailAndTimelineShowDuplicatesConflictsAllocationsReviewItemsAndTheirJournals() {
        TenantId t = tenant();
        assertThat(post("/v1/invoices", t, invoice("inv-1", 1_000)).status()).isEqualTo(201);
        assertThat(post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 700)).status()).isEqualTo(202);
        assertThat(post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 700)).status())
                .as("an identical replay stores nothing new").isEqualTo(202);
        Response duplicate = post("/v1/payment-events", t, payment("evt-2", "pay-1", "inv-1", 700));
        assertThat(duplicate.json().get("ingestion").get("outcome").asString()).isEqualTo("DUPLICATE_PAYMENT");
        assertThat(post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 900)).status())
                .as("event id reused with another payload").isEqualTo(409);
        assertThat(post("/v1/payment-events", t, payment("evt-3", "pay-1", "inv-1", 800)).status())
                .as("payment reference reused with other content").isEqualTo(409);

        String id = ok(get("/v1/payments?payment_ref=pay-1", t)).get("items").get(0).get("id").asString();
        JsonNode detail = ok(get("/v1/payments/" + id, t));
        assertThat(detail.get("consistency").asString()).isEqualTo("SNAPSHOT");
        assertThat(detail.get("payment").get("reconciliation_state").asString()).isEqualTo("RECONCILED");
        assertThat(detail.get("payment").get("applied_minor").asString()).isEqualTo("700");
        JsonNode records = detail.get("records");
        assertThat(records.get("deliveries").asLong()).as("accepted + duplicate + conflicting").isEqualTo(3);
        assertThat(records.get("event_id_reuses").asLong()).isEqualTo(1);
        assertThat(records.get("allocations").asLong()).isEqualTo(1);
        assertThat(records.get("review_items").asLong()).as("one per conflict: event-id reuse and payment-ref reuse")
                .isEqualTo(2);
        assertThat(records.get("open_review_items").asLong()).isEqualTo(2);
        assertThat(detail.get("links").get("timeline").asString()).isEqualTo("/v1/payments/" + id + "/timeline");

        JsonNode timeline = ok(get("/v1/payments/" + id + "/timeline", t));
        List<JsonNode> entries = new ArrayList<>();
        timeline.get("entries").forEach(entries::add);
        assertThat(entries).hasSize(7);
        assertThat(entries).extracting(e -> e.get("kind").asString()).containsExactlyInAnyOrder("PAYMENT_DELIVERY",
                "PAYMENT_DELIVERY", "PAYMENT_DELIVERY", "EVENT_ID_REUSE_REJECTED", "ALLOCATION", "REVIEW_ITEM_OPENED",
                "REVIEW_ITEM_OPENED");
        assertThat(entries).extracting(e -> Instant.parse(e.get("recorded_at").asString()))
                .as("recorded order").isSorted();
        assertThat(entries.stream().filter(e -> e.get("kind").asString().equals("PAYMENT_DELIVERY"))
                .map(e -> e.get("detail").asString())).containsExactlyInAnyOrder("PROCESSED", "DUPLICATE_PAYMENT", "CONFLICT");
        JsonNode reuse = entries.stream().filter(e -> e.get("kind").asString().equals("EVENT_ID_REUSE_REJECTED")).findFirst().orElseThrow();
        assertThat(reuse.get("amount_minor").asString()).as("the rejected attempt, as submitted").isEqualTo("900");
        assertThat(reuse.get("journal_id").isNull()).as("a rejected delivery has no financial effect").isTrue();
        assertThat(entries.stream().filter(e -> e.get("kind").asString().equals("REVIEW_ITEM_OPENED"))
                .map(e -> e.get("detail").asString())).containsExactlyInAnyOrder("EVENT_ID_CONFLICT", "CONFLICTING_DUPLICATE");

        // paging the timeline yields the same entries
        List<String> paged = new ArrayList<>();
        String cursor = null;
        do {
            JsonNode page = ok(get("/v1/payments/" + id + "/timeline?limit=2" + (cursor == null ? "" : "&cursor=" + cursor), t));
            page.get("entries").forEach(e -> paged.add(e.get("entry_id").asString()));
            cursor = page.get("next_cursor").isNull() ? null : page.get("next_cursor").asString();
        } while (cursor != null);
        assertThat(paged).containsExactlyElementsOf(entries.stream().map(e -> e.get("entry_id").asString()).toList());

        // drill-down: the receipt journal and the allocation journal balance and carry the exact amount
        JsonNode accepted = entries.stream().filter(e -> "PROCESSED".equals(e.get("detail").asString())).findFirst().orElseThrow();
        JsonNode receipt = ok(get("/v1/journals/" + accepted.get("journal_id").asString(), t));
        assertThat(receipt.get("kind").asString()).isEqualTo("PAYMENT_RECEIVED");
        assertBalanced(receipt, "700");
        JsonNode allocation = entries.stream().filter(e -> e.get("kind").asString().equals("ALLOCATION")).findFirst().orElseThrow();
        assertThat(allocation.get("invoice_ref").asString()).isEqualTo("inv-1");
        assertThat(allocation.get("invoice_source").asString()).isEqualTo("billing");
        assertThat(allocation.get("amount_minor").asString()).isEqualTo("700");
        JsonNode allocationJournal = ok(get("/v1/journals/" + allocation.get("journal_id").asString(), t));
        assertThat(allocationJournal.get("kind").asString()).isEqualTo("ALLOCATION");
        assertBalanced(allocationJournal, "700");
        assertThat(allocationJournal.get("compensated_by_journal_id").isNull()).isTrue();
        assertThat(allocationJournal.get("reverses_journal_id").isNull()).isTrue();
        // and the invoice timeline names the same allocation journal
        String invoiceId = allocation.get("invoice_id").asString();
        assertThat(ok(get("/v1/invoices/" + invoiceId + "/timeline", t)).get("entries").toString())
                .contains(allocation.get("journal_id").asString());
    }

    private static void assertBalanced(JsonNode journal, String amount) {
        BigInteger debits = BigInteger.ZERO;
        BigInteger credits = BigInteger.ZERO;
        for (JsonNode line : journal.get("lines")) {
            BigInteger value = new BigInteger(line.get("amount_minor").asString());
            assertThat(value.signum()).as("line amounts are positive").isPositive();
            if (line.get("side").asString().equals("DEBIT")) {
                debits = debits.add(value);
            } else {
                credits = credits.add(value);
            }
        }
        assertThat(debits).isEqualTo(credits).isEqualTo(new BigInteger(amount));
        assertThat(journal.get("total_minor").asString()).isEqualTo(amount);
        assertThat(journal.get("line_count").asInt()).isEqualTo(journal.get("lines").size());
        assertThat(journal.get("sealed_at").isNull()).isFalse();
    }

    @Test
    void anOverpaymentShowsItsAllocationAndItsOpenReviewItem() {
        TenantId t = tenant();
        post("/v1/invoices", t, invoice("inv-1", 300));
        assertThat(post("/v1/payment-events", t, payment("e1", "pay-1", "inv-1", 500)).status()).isEqualTo(202);
        JsonNode p = ok(get("/v1/payments", t)).get("items").get(0);
        assertThat(p.get("reconciliation_state").asString()).isEqualTo("NEEDS_REVIEW");
        assertThat(p.get("applied_minor").asString()).isEqualTo("300");
        assertThat(p.get("unapplied_minor").asString()).isEqualTo("200");
        assertThat(p.get("status").asString()).isEqualTo("PARTIALLY_APPLIED");
        JsonNode records = ok(get("/v1/payments/" + p.get("id").asString(), t)).get("records");
        assertThat(records.get("allocations").asLong()).isEqualTo(1);
        assertThat(records.get("open_review_items").asLong()).isEqualTo(1);
        assertThat(ok(get("/v1/exceptions?reason=OVERPAYMENT", t)).get("items")).hasSize(1);
    }

    @Test
    void invoicesCanBeFoundBySourceAndReference() {
        TenantId t = tenant();
        TenantId other = tenant();
        post("/v1/invoices", t, invoice("inv-1", 100));
        post("/v1/invoices", t, invoice("inv-2", 200));
        post("/v1/invoices", other, invoice("inv-1", 999));
        List<String> found = new ArrayList<>();
        ok(get("/v1/invoices?source=billing&external_ref=inv-2", t)).get("items")
                .forEach(i -> found.add(i.get("amount_minor").asString()));
        assertThat(found).containsExactly("200");
        assertThat(ok(get("/v1/invoices?external_ref=inv-1", t)).get("items")).hasSize(1);
        assertThat(ok(get("/v1/invoices?external_ref=inv-1", other)).get("items").get(0).get("amount_minor").asString())
                .isEqualTo("999");
        assertThat(ok(get("/v1/invoices?source=nobody", t)).get("items")).isEmpty();
        assertThat(ok(get("/v1/invoices?status=OPEN&source=billing", t)).get("items")).hasSize(2);
        assertThat(get("/v1/invoices?source=UPPER", t).json().get("code").asString()).isEqualTo("INVALID_PARAMETER");
        assertThat(get("/v1/invoices?external_ref=%20", t).status()).isEqualTo(400);
        String cursor = ok(get("/v1/invoices?limit=1&source=billing", t)).get("next_cursor").asString();
        assertThat(get("/v1/invoices?limit=1&cursor=" + cursor, t).json().get("code").asString())
                .as("a cursor is bound to its filters").isEqualTo("INVALID_CURSOR");
        assertThat(get("/v1/invoices?limit=1&source=billing&cursor=" + cursor, t).status()).isEqualTo(200);
    }

    @Test
    void pagingNeverRepeatsOrLosesAPaymentWhilePaymentsAreInserted() throws Exception {
        TenantId t = tenant();
        int before = 30;
        Set<String> initial = new LinkedHashSet<>();
        for (int i = 0; i < before; i++) {
            assertThat(post("/v1/payment-events", t, payment("seed-" + i, "seed-" + i, null, 10)).status()).isEqualTo(202);
        }
        walk("/v1/payments?limit=200", t).forEach(n -> initial.add(n.get("id").asString()));
        assertThat(initial).hasSize(before);

        AtomicBoolean done = new AtomicBoolean();
        CompletableFuture<Void> writer = CompletableFuture.runAsync(() -> {
            try {
                for (int i = 0; i < 40; i++) {
                    assertThat(post("/v1/payment-events", t, payment("live-" + i, "live-" + i, null, 10)).status())
                            .isEqualTo(202);
                }
            } finally {
                done.set(true);
            }
        });
        int walks = 0;
        while (!done.get() || walks < 3) {
            List<String> ids = new ArrayList<>();
            walk("/v1/payments?limit=7", t).forEach(n -> ids.add(n.get("id").asString()));
            assertThat(new HashSet<>(ids)).as("no payment appears twice in one walk").hasSize(ids.size());
            assertThat(ids).as("ascending id order throughout").isSortedAccordingTo(Comparator.naturalOrder());
            assertThat(ids).as("every payment that existed before the walk is seen").containsAll(initial);
            walks++;
        }
        writer.get(120, TimeUnit.SECONDS);
        assertThat(walk("/v1/payments?limit=7", t)).hasSize(before + 40);
    }

    @Test
    void aPaymentAndTheCountsAboutItAgreeWhileItIsBeingReconciled() throws Exception {
        TenantId t = tenant();
        post("/v1/invoices", t, invoice("inv-1", 10_000_000));
        AtomicBoolean done = new AtomicBoolean();
        CompletableFuture<Void> writer = CompletableFuture.runAsync(() -> {
            try {
                for (int i = 0; i < 60; i++) {
                    assertThat(post("/v1/payment-events", t, payment("evt-" + i, "pay-" + i, "inv-1", 1_000)).status())
                            .isEqualTo(202);
                }
            } finally {
                done.set(true);
            }
        });
        int checked = 0;
        Set<String> states = new HashSet<>();
        while (!done.get() || checked < 5) {
            JsonNode newest = ok(get("/v1/payments?order=desc&limit=1", t)).get("items");
            if (newest.isEmpty()) {
                continue;
            }
            JsonNode detail = ok(get("/v1/payments/" + newest.get(0).get("id").asString(), t));
            JsonNode payment = detail.get("payment");
            long allocations = detail.get("records").get("allocations").asLong();
            // One snapshot: the payment is reconciled and applied exactly when its allocation is recorded.
            assertThat(payment.get("reconciliation_state").asString().equals("RECONCILED"))
                    .as("state and allocation count agree: %s", detail).isEqualTo(allocations == 1);
            assertThat(payment.get("applied_minor").asString().equals("1000")).isEqualTo(allocations == 1);
            assertThat(payment.get("unapplied_minor").asString()).isEqualTo(allocations == 1 ? "0" : "1000");
            states.add(payment.get("reconciliation_state").asString());
            checked++;
        }
        writer.get(120, TimeUnit.SECONDS);
        assertThat(states).contains("RECONCILED");
    }
}
