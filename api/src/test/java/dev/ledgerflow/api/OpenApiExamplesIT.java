package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.Yaml;
import tools.jackson.databind.JsonNode;

/**
 * Stage 3B (ADR-0025): the response examples in docs/api/openapi.yaml are what a front end will be written against, so
 * each must have exactly the structure (every key, nested, and the null-or-not-null type of every value) of a real
 * response for the same situation. Values differ (ids, times); shapes may not.
 */
class OpenApiExamplesIT extends ApiTestSupport {

    @SuppressWarnings("unchecked")
    static JsonNode example(String path, String name) throws Exception {
        Map<String, Object> doc = new Yaml().load(Files.readString(
                Path.of(System.getProperty("user.dir")).resolve("../docs/api/openapi.yaml").normalize()));
        Map<String, Object> paths = (Map<String, Object>) doc.get("paths");
        Map<String, Object> get = (Map<String, Object>) ((Map<String, Object>) paths.get(path)).get("get");
        Map<String, Object> ok = (Map<String, Object>) ((Map<String, Object>) get.get("responses")).get("200");
        Map<String, Object> json = (Map<String, Object>) ((Map<String, Object>) ok.get("content")).get("application/json");
        Map<String, Object> examples = (Map<String, Object>) json.get("examples");
        Object value = ((Map<String, Object>) examples.get(name)).get("value");
        return JSON.readTree(JSON.writeValueAsString(value));
    }

    /** Every key path with the JSON kind of its value; arrays contribute the shape of their first element. */
    private static void shape(String prefix, JsonNode node, TreeSet<String> out) {
        if (node.isObject()) {
            node.properties().forEach(e -> shape(prefix + "." + e.getKey(), e.getValue(), out));
        } else if (node.isArray()) {
            out.add(prefix + "[]");
            if (!node.isEmpty()) {
                shape(prefix + "[]", node.get(0), out);
            }
        } else {
            out.add(prefix + ":" + (node.isNull() ? "null" : node.isNumber() ? "number" : node.isBoolean() ? "boolean" : "string"));
        }
    }

    private static TreeSet<String> shapeOf(JsonNode node) {
        TreeSet<String> out = new TreeSet<>();
        shape("", node, out);
        return out;
    }

    static void assertSameShape(JsonNode documented, JsonNode actual, String what) {
        TreeSet<String> expected = shapeOf(documented);
        TreeSet<String> real = shapeOf(actual);
        List<String> missing = new ArrayList<>(expected);
        missing.removeAll(real);
        List<String> extra = new ArrayList<>(real);
        extra.removeAll(expected);
        assertThat(missing).as(what + ": documented but not returned").isEmpty();
        assertThat(extra).as(what + ": returned but not documented").isEmpty();
    }

    @Test
    void theSynchronousStatusExampleHasTheShapeOfARealResponse() throws Exception {
        TenantId t = tenant();
        Response r = get("/v1/processing/status", t);
        assertThat(r.status()).isEqualTo(200);
        assertSameShape(example("/v1/processing/status", "synchronous"), r.json(), "synchronous status");
    }

    @Test
    void thePaymentExamplesHaveTheShapeOfRealResponses() throws Exception {
        TenantId t = tenant();
        assertThat(post("/v1/invoices", t, invoice("INV-1001", 125_000)).status()).isEqualTo(201);
        assertThat(post("/v1/payment-events", t, payment("EVT-1001", "PAY-1001", "INV-1001", 125_000)).status()).isEqualTo(202);
        assertThat(post("/v1/payment-events", t, payment("EVT-1001-RETRY", "PAY-1001", "INV-1001", 125_000)).status())
                .isEqualTo(202);
        assertThat(post("/v1/payment-events", t, payment("EVT-1002", "PAY-1002", "INV-2044", 99_900)).status()).isEqualTo(202);

        JsonNode list = get("/v1/payments?limit=1", t).json();
        assertSameShape(example("/v1/payments", "firstPage"), list, "payment list");
        String id = list.get("items").get(0).get("id").asString();
        JsonNode detail = get("/v1/payments/" + id, t).json();
        assertSameShape(example("/v1/payments/{id}", "reconciled"), detail, "payment detail");
        JsonNode timeline = get("/v1/payments/" + id + "/timeline", t).json();
        // The example shows a delivery, an allocation and a duplicate delivery: the same three row kinds.
        JsonNode documented = example("/v1/payments/{id}/timeline", "reconciled");
        assertThat(timeline.get("entries")).hasSize(3);
        assertThat(documented.get("entries")).hasSize(3);
        for (int i = 0; i < 3; i++) {
            assertSameShape(documented.get("entries").get(i), timeline.get("entries").get(i), "timeline entry " + i);
        }
        TreeSet<String> top = shapeOf(documented);
        top.removeIf(k -> k.startsWith(".entries"));
        TreeSet<String> actualTop = shapeOf(timeline);
        actualTop.removeIf(k -> k.startsWith(".entries"));
        assertThat(actualTop).isEqualTo(top);

        String journalId = null;
        for (JsonNode e : timeline.get("entries")) {
            if (e.get("kind").asString().equals("ALLOCATION")) {
                journalId = e.get("journal_id").asString();
            }
        }
        assertThat(journalId).isNotNull();
        assertSameShape(example("/v1/journals/{id}", "allocation"), get("/v1/journals/" + journalId, t).json(), "journal");
    }
}
