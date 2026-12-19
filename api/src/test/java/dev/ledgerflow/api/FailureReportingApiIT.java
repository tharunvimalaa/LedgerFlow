package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;

/**
 * Failures after, and before, a durable commit, caused by real database conditions rather than
 * test hooks:
 * <ul>
 *   <li>A privilege the runtime role needs only for reconciliation is revoked by the schema owner.
 *       Ingestion still commits; reconciliation then fails inside PostgreSQL (42501). The
 *       exact V5 grant list is restored afterwards with {@code ledgerflow_apply_runtime_grants()}.</li>
 *   <li>Another session holds the invoice's reference lock, so issuance times out on every
 *       bounded attempt (55P03).</li>
 * </ul>
 */
class FailureReportingApiIT extends ApiTestSupport {

    private static void restoreRuntimeGrants() {
        MIGRATOR.sql("SELECT ledgerflow_apply_runtime_grants()").query((rs, row) -> null).list();
    }

    @AfterEach
    void grantsAreRestored() {
        restoreRuntimeGrants();
    }

    private static long receipts(TenantId t) {
        return RUNTIME.sql("SELECT count(*) FROM journal_transactions WHERE tenant_id = :t AND kind = 'PAYMENT_RECEIVED'")
                .param("t", t.value()).query(Long.class).single();
    }

    @Test
    void aReconciliationFailureAfterDurableAcceptanceIsReportedAsSuchAndRecoveredByAReplay() {
        TenantId t = tenant();
        assertThat(post("/v1/invoices", t, invoice("inv-1", 10_000)).status()).isEqualTo(201);

        // Ingestion only inserts payments; reconciliation must lock and update them.
        MIGRATOR.sql("REVOKE UPDATE ON payments FROM ledgerflow_runtime").update();
        Response r;
        try {
            r = post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 10_000));
        } finally {
            restoreRuntimeGrants();
        }

        // Not a 5xx: the delivery is committed, and the response says so.
        assertThat(r.status()).as(r.body()).isEqualTo(202);
        JsonNode ingestion = r.json().get("ingestion");
        assertThat(ingestion.get("outcome").asString()).isEqualTo("ACCEPTED");
        assertThat(ingestion.get("financial_effect").asString()).isEqualTo("RECEIPT_POSTED");
        JsonNode rec = r.json().get("reconciliation");
        assertThat(rec.get("status").asString()).isEqualTo("FAILED");
        assertThat(rec.get("outcome").isNull()).isTrue();
        assertThat(rec.get("failure_kind").asString()).isEqualTo("UNEXPECTED");
        assertThat(rec.get("retryable").asBoolean()).isFalse();
        assertThat(rec.get("recovery").asString()).contains("resubmitting this identical event")
                .doesNotContain("stays PENDING_EVALUATION");
        assertThat(r.body()).doesNotContain("permission denied").doesNotContain("SQL").doesNotContain("Exception");
        assertThat(r.json().get("payment").get("reconciliation_state").asString()).isEqualTo("PENDING_EVALUATION");

        // What is durable: the delivery, the payment and its receipt. What is not: any allocation.
        assertThat(count("payment_ingest", t)).isEqualTo(1);
        assertThat(count("payments", t)).isEqualTo(1);
        assertThat(receipts(t)).isEqualTo(1);
        assertThat(count("allocations", t)).isZero();
        JsonNode status = get(r.json().get("status_url").asString(), t).json();
        assertThat(status.get("ingestion").get("status").asString()).isEqualTo("PROCESSED");
        assertThat(status.get("payment").get("reconciliation_state").asString()).isEqualTo("PENDING_EVALUATION");

        // Recovery: the identical event again replays the ingestion and reconciles the payment, once.
        Response replay = post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 10_000));
        assertThat(replay.status()).isEqualTo(202);
        assertThat(replay.json().get("ingestion").get("replayed").asBoolean()).isTrue();
        assertThat(replay.json().get("ingestion").get("financial_effect").asString()).isEqualTo("NONE");
        assertThat(replay.json().get("reconciliation").get("status").asString()).isEqualTo("COMPLETED");
        assertThat(replay.json().get("reconciliation").get("outcome").asString()).isEqualTo("MATCHED");
        assertThat(replay.json().get("payment").get("reconciliation_state").asString()).isEqualTo("RECONCILED");
        assertThat(receipts(t)).isEqualTo(1);
        assertThat(count("allocations", t)).isEqualTo(1);
    }

    @Test
    void aWakeUpFailureAfterTheInvoiceCommitsIsReportedWithThe201() {
        TenantId t = tenant();
        Response waiting = post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 10_000));
        assertThat(waiting.json().get("reconciliation").get("outcome").asString()).isEqualTo("AWAITING_INVOICE");

        // Issuance never reads payments; the wake-up after its commit must.
        MIGRATOR.sql("REVOKE SELECT ON payments FROM ledgerflow_runtime").update();
        Response created;
        try {
            created = post("/v1/invoices", t, invoice("inv-1", 10_000));
        } finally {
            restoreRuntimeGrants();
        }
        assertThat(created.status()).as(created.body()).isEqualTo(201);
        assertThat(created.json().get("outcome").asString()).isEqualTo("CREATED");
        JsonNode wake = created.json().get("wake_up");
        assertThat(wake.get("status").asString()).isEqualTo("FAILED");
        assertThat(wake.get("failure_kind").asString()).isEqualTo("UNEXPECTED");
        assertThat(wake.get("recovery").asString()).contains("AWAITING_INVOICE");
        assertThat(count("invoices", t)).isEqualTo(1);
        assertThat(count("allocations", t)).isZero();

        // Recovery: an identical replay of the issuance finishes the wake-up; nothing is duplicated.
        Response replay = post("/v1/invoices", t, invoice("inv-1", 10_000));
        assertThat(replay.status()).isEqualTo(200);
        assertThat(replay.json().get("wake_up").get("status").asString()).isEqualTo("COMPLETED");
        assertThat(replay.json().get("wake_up").get("reconciled").asInt()).isEqualTo(1);
        assertThat(replay.json().get("invoice").get("status").asString()).isEqualTo("PAID");
        assertThat(count("invoices", t)).isEqualTo(1);
        assertThat(count("journal_transactions", t)).isEqualTo(3); // receipt, issuance, allocation
    }

    @Test
    void anUnexpectedFailureIs500WithoutInternalsAndNothingIsWritten() {
        TenantId t = tenant();
        MIGRATOR.sql("REVOKE INSERT ON invoices FROM ledgerflow_runtime").update();
        Response r;
        try {
            r = post("/v1/invoices", t, invoice("inv-1", 10_000));
        } finally {
            restoreRuntimeGrants();
        }
        assertThat(r.status()).isEqualTo(500);
        assertThat(r.contentType()).startsWith("application/problem+json");
        assertThat(r.json().get("code").asString()).isEqualTo("INTERNAL_ERROR");
        assertThat(r.json().get("error_id").asString()).hasSize(36);
        assertThat(r.body()).doesNotContainIgnoringCase("permission").doesNotContainIgnoringCase("sql")
                .doesNotContain("ledgerflow_runtime").doesNotContain(RUNTIME_PASSWORD).doesNotContain("Exception")
                .doesNotContain("at dev.").doesNotContain("INSERT");
        assertThat(count("invoices", t)).isZero();
        assertThat(count("journal_transactions", t)).isZero();

        assertThat(post("/v1/invoices", t, invoice("inv-1", 10_000)).status()).isEqualTo(201);
    }

    @Test
    void aLockTimeoutOnEveryBoundedAttemptIs503AndSafeToRetry() throws Exception {
        TenantId t = tenant();
        String key = "invoice-ref/" + t.value() + "/billing/inv-1";
        try (Connection holder = DriverManager.getConnection(POSTGRES.getJdbcUrl(), "ledgerflow_runtime",
                RUNTIME_PASSWORD)) {
            holder.setAutoCommit(false);
            try (PreparedStatement lock = holder.prepareStatement("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")) {
                lock.setString(1, key);
                lock.execute();
            }
            Instant start = Instant.now();
            Response r = post("/v1/invoices", t, invoice("inv-1", 10_000));
            Duration waited = Duration.between(start, Instant.now());

            assertThat(r.status()).as(r.body()).isEqualTo(503);
            assertThat(r.json().get("code").asString()).isEqualTo("SERVICE_UNAVAILABLE");
            assertThat(r.header("Retry-After")).isEqualTo("1");
            assertThat(r.body()).doesNotContain("lock").doesNotContain("55P03");
            assertThat(waited).as("three bounded attempts of 5 s each").isGreaterThanOrEqualTo(Duration.ofSeconds(14));
            assertThat(count("invoices", t)).isZero();
            holder.rollback();
        }
        assertThat(post("/v1/invoices", t, invoice("inv-1", 10_000)).status()).isEqualTo(201);
    }
}
