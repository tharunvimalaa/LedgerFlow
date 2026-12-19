package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.databind.JsonNode;

/** {@code POST /v1/payment-events} and {@code GET /v1/payment-events/{id}}. */
class PaymentEventApiIT extends ApiTestSupport {

    private String invoiceId(TenantId t, String ref, long amount) {
        Response r = post("/v1/invoices", t, invoice(ref, amount));
        assertThat(r.status()).isEqualTo(201);
        return r.json().get("invoice").get("id").asString();
    }

    @Test
    void anAcceptedPaymentIs202AndIsReconciledInItsOwnStep() {
        TenantId t = tenant();
        String invoice = invoiceId(t, "inv-1", 10_000);

        Response r = post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 10_000));
        assertThat(r.status()).isEqualTo(202);
        String ingestId = r.json().get("ingest_id").asString();
        assertThat(r.header("Location")).isEqualTo("/v1/payment-events/" + ingestId);
        assertThat(r.json().get("status_url").asString()).isEqualTo("/v1/payment-events/" + ingestId);

        JsonNode ingestion = r.json().get("ingestion");
        assertThat(ingestion.get("outcome").asString()).isEqualTo("ACCEPTED");
        assertThat(ingestion.get("replayed").asBoolean()).isFalse();
        assertThat(ingestion.get("financial_effect").asString()).isEqualTo("RECEIPT_POSTED");
        assertThat(ingestion.get("receipt_journal_id").isNull()).isFalse();

        JsonNode rec = r.json().get("reconciliation");
        assertThat(rec.get("status").asString()).isEqualTo("COMPLETED");
        assertThat(rec.get("outcome").asString()).isEqualTo("MATCHED");
        assertThat(rec.get("invoice_id").asString()).isEqualTo(invoice);
        assertThat(rec.get("applied_minor").asString()).isEqualTo("10000");
        assertThat(rec.get("residual_minor").asString()).isEqualTo("0");

        JsonNode pay = r.json().get("payment");
        assertThat(pay.get("reconciliation_state").asString()).isEqualTo("RECONCILED");
        assertThat(pay.get("status").asString()).isEqualTo("APPLIED");
        assertThat(pay.get("unapplied_minor").asString()).isEqualTo("0");
        assertThat(get("/v1/invoices/" + invoice, t).json().get("status").asString()).isEqualTo("PAID");

        Response status = get("/v1/payment-events/" + ingestId, t);
        assertThat(status.status()).isEqualTo(200);
        assertThat(status.json().get("ingestion").get("status").asString()).isEqualTo("PROCESSED");
        assertThat(status.json().get("ingestion").get("outcome").asString()).isEqualTo("ACCEPTED");
        assertThat(status.json().get("ingestion").get("result_code").asString()).isEqualTo("PAYMENT_ACCEPTED");
        assertThat(status.json().get("submitted").get("amount_minor").asString()).isEqualTo("10000");
        assertThat(status.json().get("submitted").get("invoice_ref").asString()).isEqualTo("inv-1");
        assertThat(status.json().get("type").asString()).isEqualTo("payment.received");
        assertThat(status.json().get("allocations")).hasSize(1);
        assertThat(status.json().get("allocations").get(0).get("invoice_id").asString()).isEqualTo(invoice);
        assertThat(status.json().get("as_of").isString()).isTrue();
    }

    @Test
    void retriesAndDuplicatesAre202WithNoSecondFinancialEffect() {
        TenantId t = tenant();
        invoiceId(t, "inv-1", 10_000);
        Response first = post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 4_000));

        // The identical event again: the original result, nothing written.
        for (int i = 0; i < 3; i++) {
            Response replay = post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", "\"4000\""));
            assertThat(replay.status()).isEqualTo(202);
            assertThat(replay.json().get("ingest_id")).isEqualTo(first.json().get("ingest_id"));
            assertThat(replay.json().get("ingestion").get("outcome").asString()).isEqualTo("ACCEPTED");
            assertThat(replay.json().get("ingestion").get("replayed").asBoolean()).isTrue();
            assertThat(replay.json().get("ingestion").get("financial_effect").asString()).isEqualTo("NONE");
            // Reconciliation is attempted again and is idempotent: the payment was already evaluated.
            assertThat(replay.json().get("reconciliation").get("outcome").asString()).isEqualTo("UNCHANGED_RECONCILED");
        }
        // The same business payment under a new event id: a legitimate duplicate delivery.
        Response duplicate = post("/v1/payment-events", t, payment("evt-2", "pay-1", "inv-1", 4_000));
        assertThat(duplicate.status()).isEqualTo(202);
        assertThat(duplicate.json().get("ingestion").get("outcome").asString()).isEqualTo("DUPLICATE_PAYMENT");
        assertThat(duplicate.json().get("ingestion").get("financial_effect").asString()).isEqualTo("NONE");
        assertThat(duplicate.json().get("ingestion").get("payment_id"))
                .isEqualTo(first.json().get("ingestion").get("payment_id"));
        assertThat(duplicate.json().get("ingest_id")).isNotEqualTo(first.json().get("ingest_id"));

        assertThat(count("payments", t)).isEqualTo(1);
        assertThat(count("payment_ingest", t)).isEqualTo(2);
        assertThat(count("allocations", t)).isEqualTo(1);
        assertThat(RUNTIME.sql("SELECT count(*) FROM journal_transactions WHERE tenant_id = :t AND kind = 'PAYMENT_RECEIVED'")
                .param("t", t.value()).query(Long.class).single()).isEqualTo(1);
        Response dupStatus = get("/v1/payment-events/" + duplicate.json().get("ingest_id").asString(), t);
        assertThat(dupStatus.json().get("ingestion").get("status").asString()).isEqualTo("DUPLICATE_PAYMENT");
        assertThat(dupStatus.json().get("ingestion").get("receipt_journal_id").isNull()).isTrue();
    }

    @Test
    void aPaymentRefConflictIs409WithDurableEvidenceAndNoEffect() {
        TenantId t = tenant();
        invoiceId(t, "inv-1", 10_000);
        Response original = post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 4_000));

        Response conflict = post("/v1/payment-events", t, payment("evt-2", "pay-1", "inv-1", 4_001));
        assertThat(conflict.status()).isEqualTo(409);
        assertThat(conflict.json().get("code").asString()).isEqualTo("PAYMENT_CONFLICT");
        JsonNode ingestion = conflict.json().get("ingestion");
        assertThat(ingestion.get("outcome").asString()).isEqualTo("PAYMENT_CONFLICT");
        assertThat(ingestion.get("conflict_id").isNull()).isFalse();
        assertThat(ingestion.get("financial_effect").asString()).isEqualTo("NONE");
        assertThat(ingestion.get("payment_id")).isEqualTo(original.json().get("ingestion").get("payment_id"));

        // The conflicting delivery is durable and inspectable, and it changed nothing.
        Response status = get(conflict.json().get("status_url").asString(), t);
        assertThat(status.status()).isEqualTo(200);
        assertThat(status.json().get("ingestion").get("status").asString()).isEqualTo("CONFLICT");
        assertThat(status.json().get("submitted").get("amount_minor").asString()).isEqualTo("4001");
        assertThat(status.json().get("payment").get("amount_minor").asString()).isEqualTo("4000");
        assertThat(status.json().get("open_review_items").valueStream().map(i -> i.get("reason").asString()))
                .contains("CONFLICTING_DUPLICATE");

        // Its retry is the same recorded conflict.
        Response retry = post("/v1/payment-events", t, payment("evt-2", "pay-1", "inv-1", 4_001));
        assertThat(retry.status()).isEqualTo(409);
        assertThat(retry.json().get("ingestion").get("replayed").asBoolean()).isTrue();
        assertThat(retry.json().get("ingestion").get("conflict_id")).isEqualTo(ingestion.get("conflict_id"));
        assertThat(count("payment_ingest_conflicts", t)).isEqualTo(1);
        assertThat(count("allocations", t)).isEqualTo(1);
    }

    @Test
    void anEventIdConflictIs409AndTheOriginalStands() {
        TenantId t = tenant();
        Response original = post("/v1/payment-events", t, payment("evt-1", "pay-1", null, 500));
        assertThat(original.status()).isEqualTo(202);
        assertThat(original.json().get("reconciliation").get("outcome").asString())
                .isEqualTo("NEEDS_REVIEW_MISSING_REFERENCE");

        Response conflict = post("/v1/payment-events", t, payment("evt-1", "pay-other", null, 500));
        assertThat(conflict.status()).isEqualTo(409);
        assertThat(conflict.json().get("code").asString()).isEqualTo("EVENT_ID_CONFLICT");
        assertThat(conflict.json().get("ingestion").get("ingest_id")).isEqualTo(original.json().get("ingest_id"));
        assertThat(conflict.json().get("original_status_url").asString())
                .isEqualTo("/v1/payment-events/" + original.json().get("ingest_id").asString());
        assertThat(count("payments", t)).isEqualTo(1);
        assertThat(count("payment_ingest", t)).isEqualTo(1);
        assertThat(count("payment_ingest_conflicts", t)).isEqualTo(1);
        assertThat(get(conflict.json().get("original_status_url").asString(), t).json().get("submitted")
                .get("payment_ref").asString()).isEqualTo("pay-1");
    }

    @Test
    void theIngestionOutcomeIsImmutableWhileTheReconciliationStateMovesOn() {
        TenantId t = tenant();
        Response early = post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-late", 7_000));
        assertThat(early.status()).isEqualTo(202);
        assertThat(early.json().get("reconciliation").get("outcome").asString()).isEqualTo("AWAITING_INVOICE");
        assertThat(early.json().get("payment").get("reconciliation_state").asString()).isEqualTo("AWAITING_INVOICE");
        String statusUrl = early.json().get("status_url").asString();
        JsonNode before = get(statusUrl, t).json();

        Response created = post("/v1/invoices", t, invoice("inv-late", 10_000));
        assertThat(created.json().get("wake_up").get("reconciled").asInt()).isEqualTo(1);
        assertThat(created.json().get("invoice").get("allocated_minor").asString()).isEqualTo("7000");
        assertThat(created.json().get("invoice").get("status").asString()).isEqualTo("PARTIALLY_PAID");

        JsonNode after = get(statusUrl, t).json();
        assertThat(after.get("ingestion")).isEqualTo(before.get("ingestion"));
        assertThat(after.get("submitted")).isEqualTo(before.get("submitted"));
        assertThat(after.get("received_at")).isEqualTo(before.get("received_at"));
        assertThat(before.get("payment").get("reconciliation_state").asString()).isEqualTo("AWAITING_INVOICE");
        assertThat(after.get("payment").get("reconciliation_state").asString()).isEqualTo("RECONCILED");
        assertThat(after.get("allocations")).hasSize(1);
    }

    @Test
    void anOverpaymentReportsTheResidualAndOpensAReviewItem() {
        TenantId t = tenant();
        invoiceId(t, "inv-1", 1_000);
        Response r = post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 1_500));
        JsonNode rec = r.json().get("reconciliation");
        assertThat(rec.get("outcome").asString()).isEqualTo("MATCHED_WITH_RESIDUAL");
        assertThat(rec.get("applied_minor").asString()).isEqualTo("1000");
        assertThat(rec.get("residual_minor").asString()).isEqualTo("500");
        assertThat(rec.get("review_reason").asString()).isEqualTo("OVERPAYMENT");
        assertThat(r.json().get("payment").get("unapplied_minor").asString()).isEqualTo("500");
        assertThat(r.json().get("payment").get("reconciliation_state").asString()).isEqualTo("NEEDS_REVIEW");
    }

    @Test
    void theLargestAmountsAreIngestedMatchedAndReportedExactly() {
        TenantId t = tenant();
        String max = Long.toString(Long.MAX_VALUE);
        assertThat(post("/v1/invoices", t, invoice("inv-max", max)).status()).isEqualTo(201);
        Response r = post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-max", "\"" + max + "\""));
        assertThat(r.status()).isEqualTo(202);
        assertThat(r.json().get("reconciliation").get("applied_minor").asString()).isEqualTo(max);
        assertThat(r.json().get("payment").get("amount_minor").asString()).isEqualTo(max);
        assertThat(r.json().get("payment").get("applied_minor").asString()).isEqualTo(max);
        assertThat(get(r.json().get("status_url").asString(), t).json().get("allocations").get(0)
                .get("amount_minor").asString()).isEqualTo(max);
        // 2^53 + 1 is not representable as a JavaScript number; as a string it survives unchanged.
        Response odd = post("/v1/payment-events", t, payment("evt-2", "pay-2", null, "\"9007199254740993\""));
        assertThat(odd.json().get("payment").get("amount_minor").asString()).isEqualTo("9007199254740993");
    }

    static Stream<Arguments> invalidEvents() {
        String valid = payment("evt-1", "pay-1", "inv-1", 100);
        return Stream.of(
                Arguments.of(valid.replace("\"schema_version\":1", "\"schema_version\":2"), "schema_version"),
                Arguments.of(valid.replace("\"schema_version\":1", "\"schema_version\":\"1\""), "schema_version"),
                Arguments.of(valid.replace("\"schema_version\":1", "\"schema_version\":1.0"), "schema_version"),
                Arguments.of(valid.replace("payment.received", "payment.refunded"), "type"),
                Arguments.of(valid.replace("\"invoice_ref\":\"inv-1\",", ""), "invoice_source"),
                Arguments.of(payment("evt-1", "pay-1", "inv-1", "0"), "amount_minor"),
                Arguments.of(payment("evt-1", "pay-1", "inv-1", "12.34"), "amount_minor"),
                Arguments.of(payment("evt-1", "pay-1", "inv-1", "-9223372036854775808"), "amount_minor"),
                Arguments.of(valid.replace(T0, "2026-01-01T10:00:00.000000001Z"), "occurred_at"),
                Arguments.of(valid.replace("\"evt-1\"", "\"evt/1\""), "event_id"),
                Arguments.of(valid.replace("\"pay-1\"", "null"), "payment_ref"),
                Arguments.of(valid.replace("{", "{\"tenant_id\":\"someone-else\","), "tenant_id"),
                Arguments.of(valid.replace("{", "{\"trace_id\":\"t-1\","), "trace_id"));
    }

    @ParameterizedTest
    @MethodSource("invalidEvents")
    void invalidEventsAre400AndNothingIsRecorded(String body, String field) {
        TenantId t = tenant();
        Response r = post("/v1/payment-events", t, body);
        assertThat(r.status()).as(r.body()).isEqualTo(400);
        assertThat(r.json().get("code").asString()).isEqualTo("VALIDATION_FAILED");
        assertThat(r.json().get("errors").valueStream().map(e -> e.get("field").asString())).contains(field);
        assertThat(count("payment_ingest", t)).isZero();
        assertThat(count("payment_ingest_conflicts", t)).isZero();
    }

    @Test
    void deliveriesAndPaymentsNeverCrossTenants() {
        TenantId a = tenant();
        TenantId b = tenant();
        invoiceId(a, "inv-1", 1_000);
        // Tenant B pays "billing/inv-1": that invoice exists only in A, so B's payment waits.
        Response inB = post("/v1/payment-events", b, payment("evt-1", "pay-1", "inv-1", 1_000));
        assertThat(inB.json().get("reconciliation").get("outcome").asString()).isEqualTo("AWAITING_INVOICE");
        // The same event and payment identity in A is A's own, not a replay or a conflict.
        Response inA = post("/v1/payment-events", a, payment("evt-1", "pay-1", "inv-1", 1_000));
        assertThat(inA.json().get("ingestion").get("outcome").asString()).isEqualTo("ACCEPTED");
        assertThat(inA.json().get("ingestion").get("replayed").asBoolean()).isFalse();
        assertThat(inA.json().get("reconciliation").get("outcome").asString()).isEqualTo("MATCHED");

        assertThat(get("/v1/payment-events/" + inA.json().get("ingest_id").asString(), b).status()).isEqualTo(404);
        assertThat(get("/v1/payment-events/" + inB.json().get("ingest_id").asString(), a).status()).isEqualTo(404);
        assertThat(count("allocations", b)).isZero();
    }
}
