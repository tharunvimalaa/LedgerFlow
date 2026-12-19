package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.persistence.InvoiceRepository;
import dev.ledgerflow.persistence.PaymentRepository;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import tools.jackson.databind.JsonNode;

/**
 * Fault injection for the enrichment reads after a confirmed commit (1E.1 review). The lookup of
 * the payment or invoice is made to fail, and the committed outcome must still be reported with
 * its status code and URLs, with the state explicitly marked as unavailable or earlier, never
 * fabricated and never turned into an error.
 */
class PostCommitLookupFailureApiIT extends ApiTestSupport {

    @MockitoSpyBean
    PaymentRepository payments;

    @MockitoSpyBean
    InvoiceRepository invoices;

    private void paymentLookupFails() {
        doThrow(new QueryTimeoutException("simulated lookup failure")).when(payments).findById(any(), any());
    }

    private void invoiceLookupFails() {
        doThrow(new QueryTimeoutException("simulated lookup failure")).when(invoices).findById(any(), any());
    }

    @Test
    void healthyEnrichmentIsMarkedCurrent() {
        TenantId t = tenant();
        Response inv = post("/v1/invoices", t, invoice("inv-1", 10_000));
        assertThat(inv.json().get("invoice_state").asString()).isEqualTo("CURRENT");
        Response pay = post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 10_000));
        assertThat(pay.json().get("payment_state").asString()).isEqualTo("CURRENT");
        assertThat(pay.json().get("payment").get("reconciliation_state").asString()).isEqualTo("RECONCILED");
    }

    @Test
    void aFailedPaymentLookupKeepsTheAcceptedOutcomeAndTheStatusUrl() {
        TenantId t = tenant();
        post("/v1/invoices", t, invoice("inv-1", 10_000));
        paymentLookupFails();

        Response r = post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 10_000));

        assertThat(r.status()).as(r.body()).isEqualTo(202);
        String statusUrl = r.json().get("status_url").asString();
        assertThat(r.header("Location")).isEqualTo(statusUrl);
        assertThat(r.json().get("ingestion").get("outcome").asString()).isEqualTo("ACCEPTED");
        assertThat(r.json().get("ingestion").get("financial_effect").asString()).isEqualTo("RECEIPT_POSTED");
        assertThat(r.json().get("reconciliation").get("status").asString()).isEqualTo("COMPLETED");
        assertThat(r.json().get("reconciliation").get("outcome").asString()).isEqualTo("MATCHED");
        assertThat(r.json().get("payment_state").asString()).isEqualTo("UNAVAILABLE");
        assertThat(r.json().get("payment").isNull()).isTrue();
        assertThat(r.body()).doesNotContain("simulated").doesNotContain("QueryTimeout");

        // The status URL is real, and shows what is actually durable.
        Mockito.reset(payments);
        JsonNode status = get(statusUrl, t).json();
        assertThat(status.get("ingestion").get("outcome").asString()).isEqualTo("ACCEPTED");
        assertThat(status.get("payment").get("reconciliation_state").asString()).isEqualTo("RECONCILED");
        assertThat(count("payments", t)).isEqualTo(1);
        assertThat(count("allocations", t)).isEqualTo(1);
    }

    @Test
    void aFailedReconciliationAndAFailedLookupDoNotClaimAPaymentState() {
        TenantId t = tenant();
        post("/v1/invoices", t, invoice("inv-1", 10_000));
        paymentLookupFails();
        MIGRATOR.sql("REVOKE UPDATE ON payments FROM ledgerflow_runtime").update();
        Response r;
        try {
            r = post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 10_000));
        } finally {
            MIGRATOR.sql("SELECT ledgerflow_apply_runtime_grants()").query((rs, row) -> null).list();
        }

        assertThat(r.status()).as(r.body()).isEqualTo(202);
        assertThat(r.json().get("ingestion").get("outcome").asString()).isEqualTo("ACCEPTED");
        assertThat(r.json().get("reconciliation").get("status").asString()).isEqualTo("FAILED");
        assertThat(r.json().get("payment_state").asString()).isEqualTo("UNAVAILABLE");
        assertThat(r.json().get("payment").isNull()).isTrue();
        assertThat(r.json().get("reconciliation").get("recovery").asString())
                .doesNotContain("stays PENDING_EVALUATION").contains("not known");
        assertThat(r.body()).doesNotContain("PENDING_EVALUATION");

        // Recovery is an idempotent resubmission.
        Mockito.reset(payments);
        Response replay = post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 10_000));
        assertThat(replay.status()).isEqualTo(202);
        assertThat(replay.json().get("ingestion").get("replayed").asBoolean()).isTrue();
        assertThat(replay.json().get("reconciliation").get("outcome").asString()).isEqualTo("MATCHED");
        assertThat(replay.json().get("payment_state").asString()).isEqualTo("CURRENT");
        assertThat(count("payment_ingest", t)).isEqualTo(1);
        assertThat(count("allocations", t)).isEqualTo(1);
    }

    @Test
    void aFailedInvoiceLookupKeepsThe201AndMarksTheEarlierSnapshot() {
        TenantId t = tenant();
        post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 10_000)); // awaits its invoice
        invoiceLookupFails();

        Response created = post("/v1/invoices", t, invoice("inv-1", 10_000));

        assertThat(created.status()).as(created.body()).isEqualTo(201);
        assertThat(created.json().get("outcome").asString()).isEqualTo("CREATED");
        assertThat(created.header("Location")).isEqualTo(created.json().get("links").get("self").asString());
        assertThat(created.json().get("invoice_state").asString()).isEqualTo("AS_OF_ISSUANCE");
        assertThat(created.json().get("wake_up").get("reconciled").asInt()).isEqualTo(1);
        // The snapshot is earlier than the wake-up, and says so rather than claiming PAID.
        assertThat(created.json().get("invoice").get("status").asString()).isEqualTo("OPEN");
        assertThat(created.json().get("invoice").get("allocated_minor").asString()).isEqualTo("0");

        Mockito.reset(invoices);
        String self = created.json().get("links").get("self").asString();
        assertThat(get(self, t).json().get("status").asString()).isEqualTo("PAID");
        assertThat(count("invoices", t)).isEqualTo(1);

        invoiceLookupFails();
        Response replay = post("/v1/invoices", t, invoice("inv-1", 10_000));
        assertThat(replay.status()).isEqualTo(200);
        assertThat(replay.header("Content-Location")).isEqualTo(self);
        assertThat(replay.json().get("invoice_state").asString()).isEqualTo("AS_OF_ISSUANCE");
        Mockito.reset(invoices);
        assertThat(post("/v1/invoices", t, invoice("inv-1", 10_000)).json().get("invoice_state").asString())
                .isEqualTo("CURRENT");
    }
}
