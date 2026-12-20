package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.domain.common.TenantId;
import dev.ledgerflow.persistence.NotificationMode;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/** Stage 2B (ADR-0014): without the opt-in, the API is the Stage 1 synchronous path and writes no notification. */
class NotificationsDisabledApiIT extends ApiTestSupport {

    @Autowired
    NotificationMode mode;

    @Test
    void theDefaultWritesNoNotification() {
        assertThat(mode).isEqualTo(NotificationMode.NONE);
        TenantId t = tenant();
        assertThat(post("/v1/invoices", t, invoice("inv-1", 1000)).status()).isEqualTo(201);
        Response accepted = post("/v1/payment-events", t, payment("evt-1", "pay-1", "inv-1", 1000));
        assertThat(accepted.status()).isEqualTo(202);
        assertThat(accepted.json().get("payment").get("reconciliation_state").asString()).isEqualTo("RECONCILED");
        assertThat(count("outbox", t)).isZero();
    }
}
