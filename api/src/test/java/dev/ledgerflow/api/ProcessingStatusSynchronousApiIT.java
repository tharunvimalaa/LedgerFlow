package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import java.util.List;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * Stage 3B (ADR-0025): the processing status in the default configuration, synchronous processing without
 * notifications. There is no outbox, no Kafka consumer and no parking here, so the status must say
 * {@code NOT_APPLICABLE} with null figures. It must never show zeros or any Kafka statistic: a zero would claim
 * something was measured. What does apply (the reconciliation backlog) is real and per tenant.
 */
class ProcessingStatusSynchronousApiIT extends ApiTestSupport {

    private JsonNode status(TenantId t) {
        Response r = get("/v1/processing/status", t);
        assertThat(r.status()).as(r.body()).isEqualTo(200);
        assertThat(r.contentType()).startsWith("application/json");
        return r.json();
    }

    private static void assertNotApplicable(JsonNode block, String... nullFields) {
        assertThat(block.get("availability").asString()).isEqualTo("NOT_APPLICABLE");
        assertThat(block.get("reason").asString()).contains("notifications.mode=none");
        for (String f : nullFields) {
            assertThat(block.get(f).isNull()).as("%s is null, not zero", f).isTrue();
        }
    }

    @Test
    void anEmptyTenantHasARealZeroBacklogAndNoInventedKafkaFigures() {
        JsonNode s = status(tenant());
        assertThat(s.get("consistency").asString()).isEqualTo("SNAPSHOT");
        assertThat(s.get("as_of").asString()).endsWith("Z");
        JsonNode config = s.get("configuration");
        assertThat(config.get("processing_mode").asString()).isEqualTo("SYNCHRONOUS");
        assertThat(config.get("notification_mode").asString()).isEqualTo("NONE");
        assertThat(config.get("reconciliation_performed_by").asString()).isEqualTo("REQUEST");

        JsonNode backlog = s.get("reconciliation_backlog");
        assertThat(backlog.get("availability").asString()).isEqualTo("AVAILABLE");
        assertThat(backlog.get("reason").isNull()).isTrue();
        assertThat(backlog.get("pending_evaluation").asLong()).as("a measured zero").isZero();
        assertThat(backlog.get("awaiting_resolvable_invoice").asLong()).isZero();
        assertThat(backlog.get("total").asLong()).isZero();
        assertThat(backlog.get("waiting_for_invoice").asLong()).isZero();
        assertThat(backlog.get("oldest_since").isNull()).as("no backlog: no oldest").isTrue();

        assertNotApplicable(s.get("outbox"), "pending", "leased", "retrying", "published", "oldest_pending_since",
                "last_published_at");
        assertNotApplicable(s.get("notification_processing"), "processed", "published_not_processed",
                "last_processed_at");
        assertNotApplicable(s.get("parked_notifications"), "parked_ever", "unresolved", "recovered", "by_recovery");

        JsonNode missing = s.get("not_provided");
        assertThat(missing.get("worker_liveness").get("availability").asString()).isEqualTo("NOT_APPLICABLE");
        assertThat(missing.get("kafka_consumer_lag").get("availability").asString()).isEqualTo("NOT_APPLICABLE");
        assertThat(missing.get("throughput").get("availability").asString()).isEqualTo("UNAVAILABLE");
        assertThat(missing.get("history").get("availability").asString()).isEqualTo("UNAVAILABLE");
        assertThat(s.toString()).as("no Kafka statistic of any kind").doesNotContain("\"lag\"").doesNotContain("partition")
                .doesNotContain("offset");
    }

    @Test
    void waitingPaymentsAreABusinessStateNotABacklogAndReconciledOnesLeaveNothing() {
        TenantId t = tenant();
        post("/v1/invoices", t, invoice("inv-1", 1_000));
        assertThat(post("/v1/payment-events", t, payment("e1", "pay-1", "inv-1", 1_000)).status()).isEqualTo(202);
        assertThat(post("/v1/payment-events", t, payment("e2", "pay-2", "inv-2", 50)).status()).isEqualTo(202);
        assertThat(post("/v1/payment-events", t, payment("e3", "pay-3", "inv-3", 60)).status()).isEqualTo(202);
        assertThat(post("/v1/payment-events", t, payment("e4", "pay-4", null, 70)).status()).isEqualTo(202);

        JsonNode backlog = status(t).get("reconciliation_backlog");
        assertThat(backlog.get("pending_evaluation").asLong()).isZero();
        assertThat(backlog.get("awaiting_resolvable_invoice").asLong()).isZero();
        assertThat(backlog.get("total").asLong()).as("nothing needs another attempt").isZero();
        assertThat(backlog.get("waiting_for_invoice").asLong()).as("pay-2 and pay-3 wait for invoices that do not exist")
                .isEqualTo(2);
        assertThat(backlog.get("oldest_since").isNull()).isTrue();

        // The financial state is a different question, answered elsewhere, and agrees.
        JsonNode summary = get("/v1/dashboard/summary", t).json();
        assertThat(summary.get("payments").get("by_reconciliation_state").get("AWAITING_INVOICE").asLong()).isEqualTo(2);
        assertThat(summary.get("payments").get("by_reconciliation_state").get("NEEDS_REVIEW").asLong()).isEqualTo(1);
        // The invoice arrives: the synchronous wake-up reconciles pay-2 in the same request.
        assertThat(post("/v1/invoices", t, invoice("inv-2", 50)).status()).isEqualTo(201);
        assertThat(status(t).get("reconciliation_backlog").get("waiting_for_invoice").asLong()).isEqualTo(1);
    }

    @Test
    void theStatusIsPerTenant() {
        TenantId a = tenant();
        TenantId b = tenant();
        post("/v1/payment-events", a, payment("e1", "pay-1", "inv-1", 10));
        post("/v1/payment-events", a, payment("e2", "pay-2", "inv-1", 10));
        assertThat(status(a).get("reconciliation_backlog").get("waiting_for_invoice").asLong()).isEqualTo(2);
        assertThat(status(b).get("reconciliation_backlog").get("waiting_for_invoice").asLong()).isZero();
    }

    @Test
    void parametersAndTenantAreValidated() {
        TenantId t = tenant();
        for (String query : List.of("?limit=5", "?tenant=" + t.value(), "?verbose=true")) {
            Response r = get("/v1/processing/status" + query, t);
            assertThat(r.status()).as(query).isEqualTo(400);
            assertThat(r.json().get("code").asString()).isEqualTo("INVALID_PARAMETER");
        }
        assertThat(get("/v1/processing/status", null).status()).isEqualTo(400);
        assertThat(send(request("/v1/processing/status", t).DELETE().build()).status()).isEqualTo(405);
    }
}
