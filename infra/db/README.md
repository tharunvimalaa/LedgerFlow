# Database roles and bootstrap (ADR-0008)

| Role | Kind | Used by | May |
|---|---|---|---|
| `ledgerflow` (`LEDGERFLOW_DB_ADMIN_USER`) | superuser | the bootstrap script only | everything; never used by the API |
| `ledgerflow_migrator` | login, not superuser | Flyway (`spring.flyway.*`) | own and change the schema |
| `ledgerflow_runtime` | login, not superuser, owns nothing | the API datasource | read and append ledger rows, move only the lifecycle columns V5 grants |

The roles are created by `persistence/src/main/resources/db/bootstrap/bootstrap.sql`, run by the
administrator with psql. It is idempotent and repairing: every run restates the role attributes
and removes any membership, role setting, parameter grant, or database, schema, default or table
privilege the roles picked up. It then re-applies exactly the V5 grant list
(`ledgerflow_apply_runtime_grants()`) and hands objects owned by the administrator or the runtime
role to the migrator. It never drops or rewrites data.

Passwords are psql variables (`-v migrator_password=... -v runtime_password=...`), taken from
`LEDGERFLOW_MIGRATION_PASSWORD` and `LEDGERFLOW_DB_PASSWORD`. The defaults (see `.env.example`)
are local-only demo values for a disposable synthetic database. To override them, export the
variables in the shell that runs `docker compose`, the API and these scripts.

## Fresh volume

`docker compose -f infra/compose.yaml up -d --wait` initialises a new volume, and the postgres
entrypoint runs `initdb/10-ledgerflow-bootstrap.sh` once. Starting the API then migrates as
`ledgerflow_migrator`.

## Existing volume (created before 1E.0)

Init scripts never run on an existing volume, and V5 refuses to migrate until the runtime role
exists. After reviewing the bootstrap script, run it once against the running container:

    infra/db/bootstrap-existing-volume.sh

Then start the API. Recreating the container after the compose changes (`docker compose up -d`)
keeps the volume and its data; the init scripts still do not run against it.

Nothing here resets or deletes a volume. `docker compose down -v` would; do not run it without
deciding to discard the data.
