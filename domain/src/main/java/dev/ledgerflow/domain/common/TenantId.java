package dev.ledgerflow.domain.common;

import java.util.Objects;
import java.util.regex.Pattern;

/** Tenant scope. Every financial record belongs to exactly one tenant; nothing crosses tenants. */
public record TenantId(String value) {

    /** Same pattern as the {@code tenants_id_format} CHECK constraint (V1). */
    public static final Pattern FORMAT = Pattern.compile("^[a-z0-9][a-z0-9-]{0,62}$");

    public TenantId {
        Objects.requireNonNull(value, "tenantId");
        if (!FORMAT.matcher(value).matches()) {
            throw new IllegalArgumentException("tenantId has invalid format");
        }
    }

    public static TenantId of(String value) {
        return new TenantId(value);
    }

    @Override
    public String toString() {
        return value;
    }
}
