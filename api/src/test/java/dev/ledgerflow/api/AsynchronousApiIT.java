package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.persistence.InvoiceRepository;
import dev.ledgerflow.persistence.NotificationMode;
import dev.ledgerflow.persistence.PaymentRepository;
import dev.ledgerflow.persistence.ProcessingMode;
import dev.ledgerflow.persistence.ReconciliationService;
import java.time.Clock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import tools.jackson.databind.JsonNode;

/**
 * Stage 2C.1 (ADR-0016): the real HTTP API in asynchronous processing. Requests record and announce; nothing in the
 * request reconciles or touches Kafka (none is running for this suite). Status codes, idempotency outcomes, status
 * URLs, exact money, conflict evidence and post-commit lookup handling are those of the synchronous API; only the
 * reconciliation and wake-up parts say DEFERRED.
 */
@TestPropertySource(properties = {"ledgerflow.notifications.mode=outbox", "ledgerflow.processing.mode=asynchronous"})
class AsynchronousApiIT extends ApiTestSupport {

    /** Beyond 2^53: exact only if never handled as a double anywhere. */
    private static final String BIG = "9007199254740993";

    @Autowired
    ProcessingMode processing;

    @Autowired
    NotificationMode notifications;

    @MockitoSpyBean
    PaymentRepository payments;

    @MockitoSpyBean
    InvoiceRepository invoices;

    @AfterEach
    void resetSpies() {
        Mockito.reset(payments, invoices);
    }

    private static long outbox(TenantId t) {
        return RUNTIME.sql("SELECT count(*) FROM outbox WHERE tenant_id = :t").param("t", t.value())
                .query(Long.class).single();
    }

    private static String state(TenantId t) {
        return RUNTIME.sql("SELECT reconciliation_state FROM payments WHERE tenant_id = :t").param("t", t.value())
                .query(String.class).single();
    }

    /** The deferred work is recoverable from PostgreSQL alone (the sweep the recovery sweeper runs). */
    private static ReconciliationService.BatchReport sweep(TenantId t) {
        return new ReconciliationService(new DataSourceTransactionManager(RUNTIME_DATA_SOURCE), RUNTIME,
                Clock.systemUTC()).sweep(t, 100);
    }

    @Test
    void acceptanceRecordsAndAnnouncesWithoutReconcilingAndReportsDeferred() {
        assertThat(processing).isEqualTo(ProcessingMode.ASYNCHRONOUS);
        assertThat(notifications).isEqualTo(NotificationMode.OUTBOX);
        TenantId t = tenant();

        Response inv = post("/v1/invoices", t, invoice("inv-1", "\"" + BIG + "\""));
        assertThat(inv.status()).as(inv.body()).isEqualTo(201);
        assertThat(inv.json().get("outcome").asString()).isEqualTo("CREATED");
        assertThat(inv.json().get("issuance_journal_id").isNull()).isFalse();
        assertThat(inv.header("Location")).isEqualTo(inv.json().get("links").get("self").asString());
        JsonNode wake = inv.json().get("wake_up");
        assertThat(wake.get("status").asString()).isEqualTo("DEFERRED");
        assertThat(wake.get("reconciled").asInt()).isZero();
        assertThat(wake.get("failed").asInt()).isZero();
        assertThat(wake.get("more_pending").isNull()).as("not known: nothing was looked at").isTrue();
        assertThat(wake.get("recovery").asString()).contains("did not wake", "says nothing");
        assertThat(inv.json().get("invoice").get("amount_minor").asString()).isEqualTo(BIG);
        assertThat(inv.json().get("invoice").get("allocated_minor").asString()).isEqualTo("0");

        Response pay = post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", "\"" + BIG + "\""));
        assertThat(pay.status()).as(pay.body()).isEqualTo(202);
        String statusUrl = pay.json().get("status_url").asString();
        assertThat(pay.header("Location")).isEqualTo(statusUrl);
        JsonNode ingestion = pay.json().get("ingestion");
        assertThat(ingestion.get("outcome").asString()).isEqualTo("ACCEPTED");
        assertThat(ingestion.get("replayed").asBoolean()).isFalse();
        assertThat(ingestion.get("financial_effect").asString()).isEqualTo("RECEIPT_POSTED");
        assertThat(ingestion.get("receipt_journal_id").isNull()).isFalse();
        JsonNode rec = pay.json().get("reconciliation");
        assertThat(rec.get("status").asString()).isEqualTo("DEFERRED");
        assertThat(rec.get("outcome").isNull()).isTrue();
        assertThat(rec.get("failure_kind").isNull()).isTrue();
        assertThat(rec.get("recovery").asString()).contains("did not perform reconciliation", "says nothing");
        assertThat(pay.json().get("payment_state").asString()).isEqualTo("CURRENT");
        assertThat(pay.json().get("payment").get("amount_minor").asString()).isEqualTo(BIG);
        // No worker runs in this suite, so the read-back shows the truth: not yet evaluated.
        assertThat(pay.json().get("payment").get("reconciliation_state").asString()).isEqualTo("PENDING_EVALUATION");
        assertThat(count("allocations", t)).isZero();
        assertThat(outbox(t)).isEqualTo(2);

        JsonNode status = get(statusUrl, t).json();
        assertThat(status.get("ingestion").get("outcome").asString()).isEqualTo("ACCEPTED");
        assertThat(status.get("payment").get("reconciliation_state").asString()).isEqualTo("PENDING_EVALUATION");
        assertThat(status.get("allocations")).isEmpty();

        // The deferred work, recovered from PostgreSQL alone; the status URL then shows the allocation exactly.
        assertThat(sweep(t).failures()).isEmpty();
        JsonNode after = get(statusUrl, t).json();
        assertThat(after.get("payment").get("reconciliation_state").asString()).isEqualTo("RECONCILED");
        assertThat(after.get("allocations").get(0).get("amount_minor").asString()).isEqualTo(BIG);
        assertThat(get(inv.json().get("links").get("self").asString(), t).json().get("status").asString())
                .isEqualTo("PAID");
    }

    @Test
    void replaysDuplicatesAndConflictsKeepTheirStatusCodesOutcomesAndEvidence() {
        TenantId t = tenant();
        assertThat(post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 700)).status()).isEqualTo(202);

        Response replay = post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 700));
        assertThat(replay.status()).isEqualTo(202);
        assertThat(replay.json().get("ingestion").get("replayed").asBoolean()).isTrue();
        assertThat(replay.json().get("ingestion").get("financial_effect").asString()).isEqualTo("NONE");
        assertThat(replay.json().get("reconciliation").get("status").asString()).isEqualTo("DEFERRED");

        Response duplicate = post("/v1/payment-events", t, payment("evt-2", "pay-1", "inv-1", 700));
        assertThat(duplicate.status()).isEqualTo(202);
        assertThat(duplicate.json().get("ingestion").get("outcome").asString()).isEqualTo("DUPLICATE_PAYMENT");
        assertThat(duplicate.json().get("ingestion").get("financial_effect").asString()).isEqualTo("NONE");
        assertThat(duplicate.json().get("reconciliation").get("status").asString()).isEqualTo("DEFERRED");

        Response paymentConflict = post("/v1/payment-events", t, payment("evt-3", "pay-1", "inv-1", 7));
        assertThat(paymentConflict.status()).isEqualTo(409);
        assertThat(paymentConflict.json().get("code").asString()).isEqualTo("PAYMENT_CONFLICT");
        assertThat(paymentConflict.json().get("ingestion").get("outcome").asString()).isEqualTo("PAYMENT_CONFLICT");
        assertThat(paymentConflict.json().get("ingestion").get("conflict_id").isNull()).isFalse();
        assertThat(paymentConflict.json().get("ingestion").get("payment_id"))
                .isEqualTo(replay.json().get("ingestion").get("payment_id"));

        Response eventConflict = post("/v1/payment-events", t, payment("evt-1", "pay-9", "inv-1", 700));
        assertThat(eventConflict.status()).isEqualTo(409);
        assertThat(eventConflict.json().get("code").asString()).isEqualTo("EVENT_ID_CONFLICT");
        assertThat(eventConflict.json().get("original_status_url").asString())
                .isEqualTo("/v1/payment-events/" + replay.json().get("ingest_id").asString());

        // Out of order: the invoice after its payment. Created, replayed and conflicting issuance.
        Response created = post("/v1/invoices", t, invoice("inv-1", 1_000));
        assertThat(created.status()).isEqualTo(201);
        assertThat(created.json().get("wake_up").get("status").asString()).isEqualTo("DEFERRED");
        Response again = post("/v1/invoices", t, invoice("inv-1", 1_000));
        assertThat(again.status()).isEqualTo(200);
        assertThat(again.json().get("outcome").asString()).isEqualTo("REPLAYED");
        assertThat(again.header("Content-Location")).isEqualTo(created.json().get("links").get("self").asString());
        assertThat(again.json().get("wake_up").get("status").asString()).isEqualTo("DEFERRED");
        Response conflicting = post("/v1/invoices", t, invoice("inv-1", 999));
        assertThat(conflicting.status()).isEqualTo(409);
        assertThat(conflicting.json().get("code").asString()).isEqualTo("INVOICE_CONFLICT");
        assertThat(conflicting.json().get("conflicting_fields").valueStream().map(JsonNode::asString))
                .contains("amount_minor");

        assertThat(count("payments", t)).isEqualTo(1);
        assertThat(count("payment_ingest", t)).as("accepted, duplicate and payment conflict").isEqualTo(3);
        assertThat(outbox(t)).as("invoice, accepted delivery, duplicate delivery").isEqualTo(3);
        assertThat(state(t)).isEqualTo("PENDING_EVALUATION");
        assertThat(sweep(t).failures()).isEmpty();
        assertThat(state(t)).isEqualTo("RECONCILED");
        assertThat(count("allocations", t)).isEqualTo(1);
    }

    @Test
    void failedPostCommitLookupsKeepTheAcceptedOutcomeAndClaimNoState() {
        TenantId t = tenant();
        doThrow(new QueryTimeoutException("simulated lookup failure")).when(invoices).findById(any(), any());
        Response created = post("/v1/invoices", t, invoice("inv-1", 500));
        assertThat(created.status()).as(created.body()).isEqualTo(201);
        assertThat(created.json().get("invoice_state").asString()).isEqualTo("AS_OF_ISSUANCE");
        assertThat(created.json().get("wake_up").get("status").asString()).isEqualTo("DEFERRED");

        doThrow(new QueryTimeoutException("simulated lookup failure")).when(payments).findById(any(), any());
        Response r = post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 500));
        assertThat(r.status()).as(r.body()).isEqualTo(202);
        assertThat(r.header("Location")).isEqualTo(r.json().get("status_url").asString());
        assertThat(r.json().get("ingestion").get("outcome").asString()).isEqualTo("ACCEPTED");
        assertThat(r.json().get("reconciliation").get("status").asString()).isEqualTo("DEFERRED");
        assertThat(r.json().get("payment_state").asString()).isEqualTo("UNAVAILABLE");
        assertThat(r.json().get("payment").isNull()).isTrue();
        assertThat(r.body()).doesNotContain("simulated", "PENDING_EVALUATION", "RECONCILED");
        Mockito.reset(payments, invoices);
        assertThat(sweep(t).failures()).isEmpty();
    }
}
