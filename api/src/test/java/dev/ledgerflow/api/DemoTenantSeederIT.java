package dev.ledgerflow.api;

import static org.assertj.core.api.Assertions.assertThat;

import dev.ledgerflow.api.demo.DemoTenantSeeder;
import dev.ledgerflow.domain.common.TenantId;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.DefaultApplicationArguments;
import org.springframework.test.context.TestPropertySource;

/**
 * Demo tenants are seeded only when asked for, idempotently, and nothing else is created. Runs
 * in its own Spring context (the property differs), against the same database.
 */
@TestPropertySource(properties = "ledgerflow.demo.seed-tenants=seed-demo-a, seed-demo-b")
class DemoTenantSeederIT extends ApiTestSupport {

    @Autowired
    DemoTenantSeeder seeder;

    private static long tenantsNamed(String id) {
        return RUNTIME.sql("SELECT count(*) FROM tenants WHERE id = :id").param("id", id).query(Long.class).single();
    }

    @Test
    void namedTenantsExistAfterStartupWithNoFinancialDataAndAreUsable() {
        assertThat(tenantsNamed("seed-demo-a")).isEqualTo(1);
        assertThat(tenantsNamed("seed-demo-b")).isEqualTo(1);
        for (String table : List.of("invoices", "payments", "payment_ingest", "journal_transactions",
                "allocations", "reconciliation_exceptions")) {
            assertThat(count(table, TenantId.of("seed-demo-a"))).as(table).isZero();
        }
        assertThat(get("/v1/dashboard/summary", TenantId.of("seed-demo-a")).status()).isEqualTo(200);
    }

    @Test
    void seedingAgainChangesNothing() {
        String created = RUNTIME.sql("SELECT created_at::text FROM tenants WHERE id = 'seed-demo-a'")
                .query(String.class).single();
        ApplicationArguments none = new DefaultApplicationArguments();
        seeder.run(none);
        seeder.run(none);
        assertThat(tenantsNamed("seed-demo-a")).isEqualTo(1);
        assertThat(RUNTIME.sql("SELECT created_at::text FROM tenants WHERE id = 'seed-demo-a'")
                .query(String.class).single()).isEqualTo(created);
    }
}
