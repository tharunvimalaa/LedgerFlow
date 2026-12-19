package dev.ledgerflow.persistence;

import dev.ledgerflow.domain.common.TenantId;
import java.util.Objects;
import org.springframework.jdbc.core.simple.JdbcClient;

public class TenantRepository {

    private final JdbcClient jdbc;

    public TenantRepository(JdbcClient jdbc) {
        this.jdbc = Objects.requireNonNull(jdbc);
    }

    /** Idempotent: creating an existing tenant is a no-op. Returns true if a row was inserted. */
    public boolean ensureExists(TenantId tenantId) {
        return jdbc.sql("INSERT INTO tenants (id) VALUES (:id) ON CONFLICT (id) DO NOTHING")
                .param("id", tenantId.value())
                .update() == 1;
    }

    public boolean exists(TenantId tenantId) {
        return jdbc.sql("SELECT EXISTS (SELECT 1 FROM tenants WHERE id = :id)")
                .param("id", tenantId.value())
                .query(Boolean.class)
                .single();
    }
}
