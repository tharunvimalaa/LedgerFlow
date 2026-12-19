-- Stage 0 baseline. Domain tables (invoices, payments, journals, outbox ...) arrive in Stage 1.
-- Migrations are append-only: never edit an applied migration, add a new version instead.

CREATE TABLE tenants (
    id          text        PRIMARY KEY,
    created_at  timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT tenants_id_format CHECK (id ~ '^[a-z0-9][a-z0-9-]{0,62}$')
);

COMMENT ON TABLE tenants IS 'Tenant scope for every financial record. Synthetic demo tenants only.';
