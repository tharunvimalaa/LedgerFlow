package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.databind.JsonNode;

/** {@code POST /v1/invoices} and {@code GET /v1/invoices/{id}}: issuance, retries, conflicts, validation. */
class InvoiceApiIT extends ApiTestSupport {

    @Test
    void createsAnInvoiceWith201AndItsIssuanceJournal() {
        TenantId t = tenant();
        Response r = post("/v1/invoices", t, invoice("inv-1", 125_000));

        assertThat(r.status()).isEqualTo(201);
        assertThat(r.contentType()).startsWith("application/json");
        JsonNode inv = r.json().get("invoice");
        assertThat(r.header("Location")).isEqualTo("/v1/invoices/" + inv.get("id").asString());
        assertThat(r.json().get("outcome").asString()).isEqualTo("CREATED");
        assertThat(r.json().get("issuance_journal_id").isNull()).isFalse();
        assertThat(inv.get("source").asString()).isEqualTo("billing");
        assertThat(inv.get("external_ref").asString()).isEqualTo("inv-1");
        // Amounts are JSON strings of minor units, never JSON numbers.
        assertThat(inv.get("amount_minor").isString()).isTrue();
        assertThat(inv.get("amount_minor").asString()).isEqualTo("125000");
        assertThat(inv.get("allocated_minor").asString()).isEqualTo("0");
        assertThat(inv.get("outstanding_minor").asString()).isEqualTo("125000");
        assertThat(inv.get("status").asString()).isEqualTo("OPEN");
        assertThat(inv.get("issued_at").asString()).isEqualTo(T0);
        assertThat(inv.get("due_at").asString()).isEqualTo("2026-02-01T00:00:00Z");
        assertThat(r.json().get("wake_up").get("status").asString()).isEqualTo("COMPLETED");
        assertThat(r.json().get("links").get("timeline").asString()).endsWith("/timeline");

        assertThat(count("invoices", t)).isEqualTo(1);
        assertThat(count("journal_transactions", t)).isEqualTo(1);
        Response fetched = get("/v1/invoices/" + inv.get("id").asString(), t);
        assertThat(fetched.status()).isEqualTo(200);
        assertThat(fetched.json()).isEqualTo(inv);
    }

    @Test
    void anIdenticalReplayIs200WithTheOriginalAndWritesNothing() {
        TenantId t = tenant();
        Response first = post("/v1/invoices", t, invoice("inv-1", 125_000));
        // The same amount as a decimal string, and the same instant at another offset, are the same invoice.
        String sameInvoice = """
                {"source":"billing","external_ref":"inv-1","amount_minor":"125000","currency":"USD",
                 "issued_at":"2026-01-01T12:00:00.123456+02:00","due_at":"2026-02-01T00:00:00.000Z"}""";
        for (String body : List.of(invoice("inv-1", 125_000), sameInvoice, invoice("inv-1", 125_000))) {
            Response replay = post("/v1/invoices", t, body);
            assertThat(replay.status()).isEqualTo(200);
            assertThat(replay.json().get("outcome").asString()).isEqualTo("REPLAYED");
            assertThat(replay.json().get("issuance_journal_id").isNull()).isTrue();
            assertThat(replay.json().get("invoice")).isEqualTo(first.json().get("invoice"));
            assertThat(replay.header("Content-Location")).isEqualTo(first.header("Location"));
        }
        assertThat(count("invoices", t)).isEqualTo(1);
        assertThat(count("journal_transactions", t)).isEqualTo(1);
    }

    static Stream<Arguments> conflictingVariants() {
        return Stream.of(
                Arguments.of(invoice("inv-1", 125_001), List.of("amount_minor")),
                Arguments.of(invoice("inv-1", 125_000).replace(T0, "2026-01-01T10:00:00.123457Z"), List.of("issued_at")),
                Arguments.of(invoice("inv-1", 125_000).replace(",\"due_at\":\"2026-02-01T00:00:00Z\"", ""),
                        List.of("due_at")),
                Arguments.of(invoice("inv-1", 1).replace("2026-02-01", "2026-03-01"), List.of("amount_minor", "due_at")));
    }

    @ParameterizedTest
    @MethodSource("conflictingVariants")
    void aConflictingSubmissionIs409AndChangesNothing(String variant, List<String> fields) {
        TenantId t = tenant();
        Response original = post("/v1/invoices", t, invoice("inv-1", 125_000));

        Response conflict = post("/v1/invoices", t, variant);
        assertThat(conflict.status()).isEqualTo(409);
        assertThat(conflict.contentType()).startsWith("application/problem+json");
        assertThat(conflict.json().get("code").asString()).isEqualTo("INVOICE_CONFLICT");
        assertThat(conflict.json().get("type").asString()).isEqualTo("urn:ledgerflow:problem:invoice-conflict");
        assertThat(conflict.json().get("status").asInt()).isEqualTo(409);
        assertThat(conflict.json().get("conflicting_fields").valueStream().map(JsonNode::asString))
                .containsExactlyElementsOf(fields);
        assertThat(conflict.json().get("existing_invoice")).isEqualTo(original.json().get("invoice"));

        // Retrying the conflict is still a conflict; the original is untouched.
        assertThat(post("/v1/invoices", t, variant).status()).isEqualTo(409);
        assertThat(get("/v1/invoices/" + original.json().get("invoice").get("id").asString(), t).json())
                .isEqualTo(original.json().get("invoice"));
        assertThat(count("invoices", t)).isEqualTo(1);
        assertThat(count("journal_transactions", t)).isEqualTo(1);
    }

    @Test
    void theLargestAmountRoundTripsExactly() {
        TenantId t = tenant();
        String max = Long.toString(Long.MAX_VALUE);
        Response asNumber = post("/v1/invoices", t, invoice("inv-max", max));
        assertThat(asNumber.status()).isEqualTo(201);
        assertThat(asNumber.json().get("invoice").get("amount_minor").asString()).isEqualTo("9223372036854775807");
        // The string form is the same invoice: an identical replay.
        Response asString = post("/v1/invoices", t, invoice("inv-max", "\"" + max + "\""));
        assertThat(asString.status()).isEqualTo(200);
        // Above 2^53 a JavaScript number would have changed the value; the string keeps it exact.
        assertThat(post("/v1/invoices", t, invoice("inv-2p53", "\"9007199254740993\"")).json()
                .get("invoice").get("amount_minor").asString()).isEqualTo("9007199254740993");
        assertThat(RUNTIME.sql("SELECT amount_minor FROM invoices WHERE tenant_id = :t AND external_ref = 'inv-2p53'")
                .param("t", t.value()).query(Long.class).single()).isEqualTo(9_007_199_254_740_993L);
    }

    static Stream<Arguments> invalidBodies() {
        String valid = invoice("inv-1", 100);
        return Stream.of(
                // amounts: never rounded, truncated or coerced
                Arguments.of(invoice("inv-1", "0"), "amount_minor"),
                Arguments.of(invoice("inv-1", "-5"), "amount_minor"),
                Arguments.of(invoice("inv-1", "\"-5\""), "amount_minor"),
                Arguments.of(invoice("inv-1", "1.5"), "amount_minor"),
                Arguments.of(invoice("inv-1", "100.0"), "amount_minor"),
                Arguments.of(invoice("inv-1", "1e3"), "amount_minor"),
                Arguments.of(invoice("inv-1", "\"1.50\""), "amount_minor"),
                Arguments.of(invoice("inv-1", "\"0100\""), "amount_minor"),
                Arguments.of(invoice("inv-1", "\"+100\""), "amount_minor"),
                Arguments.of(invoice("inv-1", "\" 100\""), "amount_minor"),
                Arguments.of(invoice("inv-1", "true"), "amount_minor"),
                Arguments.of(invoice("inv-1", "9223372036854775808"), "amount_minor"),
                Arguments.of(invoice("inv-1", "\"9223372036854775808\""), "amount_minor"),
                Arguments.of(invoice("inv-1", "null"), "amount_minor"),
                Arguments.of(valid.replace("\"USD\"", "\"EUR\""), "currency"),
                Arguments.of(valid.replace("\"USD\"", "\"usd\""), "currency"),
                // identifiers
                Arguments.of(valid.replace("\"billing\"", "\"Billing\""), "source"),
                Arguments.of(valid.replace("\"inv-1\"", "\"inv 1\""), "external_ref"),
                Arguments.of(valid.replace("\"inv-1\"", "\"" + "x".repeat(129) + "\""), "external_ref"),
                Arguments.of(valid.replace("\"billing\"", "42"), "source"),
                // timestamps: explicit offset, at most microseconds, never truncated
                Arguments.of(valid.replace(T0, "2026-01-01T10:00:00.1234567Z"), "issued_at"),
                Arguments.of(valid.replace(T0, "2026-01-01T10:00:00"), "issued_at"),
                Arguments.of(valid.replace(T0, "yesterday"), "issued_at"),
                Arguments.of(valid.replace(T0, "1969-12-31T23:59:59Z"), "issued_at"),
                Arguments.of(valid.replace("2026-02-01T00:00:00Z", "2025-12-31T00:00:00Z"), "due_at"),
                // structure: missing and unknown fields; the tenant never comes from the body
                Arguments.of(valid.replace("\"source\":\"billing\",", ""), "source"),
                Arguments.of(valid.replace("{", "{\"tenant_id\":\"other\","), "tenant_id"),
                Arguments.of(valid.replace("{", "{\"externalRef\":\"x\","), "externalRef"));
    }

    @ParameterizedTest
    @MethodSource("invalidBodies")
    void invalidInputIs400NamingTheFieldAndWritesNothing(String body, String field) {
        TenantId t = tenant();
        Response r = post("/v1/invoices", t, body);
        assertThat(r.status()).as(r.body()).isEqualTo(400);
        assertThat(r.contentType()).startsWith("application/problem+json");
        assertThat(r.json().get("code").asString()).isEqualTo("VALIDATION_FAILED");
        assertThat(r.json().get("errors").valueStream().map(e -> e.get("field").asString())).contains(field);
        assertThat(r.body()).doesNotContainIgnoringCase("exception").doesNotContain("java.").doesNotContain("tools.jackson");
        assertThat(count("invoices", t)).isZero();
    }

    @Test
    void malformedJsonDuplicateKeysAndTrailingContentAre400() {
        TenantId t = tenant();
        for (String body : List.of("{", "not json", "[]", invoice("inv-1", 100) + " {}",
                invoice("inv-1", 100).replace("{", "{\"amount_minor\":1,"), "")) {
            Response r = post("/v1/invoices", t, body);
            assertThat(r.status()).as(body).isEqualTo(400);
            assertThat(r.json().get("code").asString()).as(body).isIn("MALFORMED_REQUEST", "VALIDATION_FAILED");
        }
        assertThat(count("invoices", t)).isZero();
    }

    @Test
    void theTenantComesFromTheHeaderAndMustExist() {
        Response missing = post("/v1/invoices", null, invoice("inv-1", 100));
        assertThat(missing.status()).isEqualTo(400);
        assertThat(missing.json().get("code").asString()).isEqualTo("TENANT_REQUIRED");

        Response malformed = send(request("/v1/invoices", null).header("X-LedgerFlow-Tenant", "Not_Valid")
                .header("Content-Type", "application/json")
                .POST(java.net.http.HttpRequest.BodyPublishers.ofString(invoice("inv-1", 100))).build());
        assertThat(malformed.json().get("code").asString()).isEqualTo("INVALID_TENANT");

        Response unknown = post("/v1/invoices", TenantId.of("never-seeded-" + hex(4)), invoice("inv-1", 100));
        assertThat(unknown.status()).isEqualTo(400);
        assertThat(unknown.json().get("code").asString()).isEqualTo("UNKNOWN_TENANT");
        assertThat(RUNTIME.sql("SELECT count(*) FROM tenants WHERE id LIKE 'never-seeded-%'").query(Long.class).single())
                .as("requests never create tenants").isZero();
    }

    @Test
    void theSameIdentityInTwoTenantsIsTwoIndependentInvoicesAndIdsDoNotCrossTenants() {
        TenantId a = tenant();
        TenantId b = tenant();
        Response inA = post("/v1/invoices", a, invoice("inv-1", 100));
        Response inB = post("/v1/invoices", b, invoice("inv-1", 999));
        assertThat(inA.status()).isEqualTo(201);
        assertThat(inB.status()).as("not a conflict: another tenant").isEqualTo(201);

        String idInA = inA.json().get("invoice").get("id").asString();
        Response crossRead = get("/v1/invoices/" + idInA, b);
        assertThat(crossRead.status()).isEqualTo(404);
        assertThat(crossRead.json().get("code").asString()).isEqualTo("NOT_FOUND");
        assertThat(get("/v1/invoices/" + idInA + "/timeline", b).status()).isEqualTo(404);
        assertThat(get("/v1/invoices/" + idInA, a).json().get("amount_minor").asString()).isEqualTo("100");
    }

    @Test
    void wrongMediaTypeAndBadPathIdsAreStructuredErrors() {
        TenantId t = tenant();
        Response text = send(request("/v1/invoices", t).header("Content-Type", "text/plain")
                .POST(java.net.http.HttpRequest.BodyPublishers.ofString(invoice("inv-1", 100))).build());
        assertThat(text.status()).isEqualTo(415);
        assertThat(text.json().get("code").asString()).isEqualTo("UNSUPPORTED_MEDIA_TYPE");

        Response badId = get("/v1/invoices/not-a-uuid", t);
        assertThat(badId.status()).isEqualTo(400);
        assertThat(badId.json().get("code").asString()).isEqualTo("INVALID_PARAMETER");

        Response unknownQuery = send(request("/v1/invoices?dry_run=true", t).header("Content-Type", "application/json")
                .POST(java.net.http.HttpRequest.BodyPublishers.ofString(invoice("inv-1", 100))).build());
        assertThat(unknownQuery.status()).isEqualTo(400);
        assertThat(count("invoices", t)).isZero();
    }
}
