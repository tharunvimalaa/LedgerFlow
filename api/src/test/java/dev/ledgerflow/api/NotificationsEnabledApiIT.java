package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.persistence.NotificationMode;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.TestPropertySource;

/**
 * Stage 2B (ADR-0014): with {@code ledgerflow.notifications.mode=outbox} every new invoice and every new accepted or
 * duplicate delivery is announced once; replays and conflicts are not; responses and synchronous reconciliation
 * are unchanged. (A second Spring context, same database container.)
 */
@TestPropertySource(properties = "ledgerflow.notifications.mode=outbox")
class NotificationsEnabledApiIT extends ApiTestSupport {

    @Autowired
    NotificationMode mode;

    @Test
    void eachNewRecordIsAnnouncedOnceAndResponsesAreUnchanged() {
        assertThat(mode).isEqualTo(NotificationMode.OUTBOX);
        TenantId t = tenant();
        assertThat(post("/v1/invoices", t, invoice("inv-1", 1000)).status()).isEqualTo(201);
        assertThat(post("/v1/invoices", t, invoice("inv-1", 1000)).status()).isEqualTo(200);         // replay
        assertThat(post("/v1/invoices", t, invoice("inv-1", 999)).status()).isEqualTo(409);          // conflict
        Response accepted = post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 1000));
        assertThat(accepted.status()).isEqualTo(202);
        // Reconciliation is still synchronous: the payment is applied by the time the response is written.
        assertThat(accepted.json().get("payment").get("reconciliation_state").asString()).isEqualTo("RECONCILED");
        post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 1000));                     // replay
        post("/v1/payment-events", t, payment("evt-2", "pay-1", "inv-1", 1000));                     // duplicate
        post("/v1/payment-events", t, payment("evt-3", "pay-1", "inv-1", 7));                        // conflict
        assertThat(RUNTIME.sql("SELECT event_type FROM outbox WHERE tenant_id = :t ORDER BY created_at, event_type")
                .param("t", t.value()).query(String.class).list())
                .containsExactly("invoice.created", "payment.received", "payment.received");
    }
}
