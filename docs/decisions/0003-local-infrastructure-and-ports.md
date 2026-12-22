# ADR-0003: Local infrastructure, ports and isolation

Date: 2026-12-18 · Status: accepted (Stage 0)

## Context
The development host already runs nine unrelated containers (a Supabase stack, phpMyAdmin, Redis
and others). Ports in use at inspection time: 3001, 3100, 5000, 7000, 8000, 8081, 54321, 54322, 54324.

## Decision
- PostgreSQL publishes on `127.0.0.1:55432` (override with `LEDGERFLOW_DB_PORT`). API on
  `127.0.0.1:8080` (override with `LEDGERFLOW_API_PORT`). Both were free.
- Compose project name `ledgerflow`. Container `ledgerflow-postgres`, volume `ledgerflow-pgdata`:
  unique names so LedgerFlow commands never touch other projects' resources.
- Resource limits: PostgreSQL 2 CPUs / 1 GiB; container logs rotate at 10 MB × 3.
- `--data-checksums` on; fsync and synchronous_commit at defaults (verified `on`).
- The DB credential in Compose is a fixed local-only value for a disposable database.
  Override via environment variables; real secrets never go in the repo.

## Known gap: one shared database account
The Compose bootstrap user (`ledgerflow`, created by the postgres image as the database owner) is
also the account the API uses at runtime, and Flyway migrates as that account on API startup.
So the runtime connection has full DDL rights: it could disable triggers on tables it owns,
drop constraints, or alter migrations' objects. The database-level integrity guarantees
(ADR-0004, ADR-0005) assume an application role that cannot do this.

**Scheduled remedy (prerequisite for 1E, before any business API is exposed):**
- a migration role that owns the schema and is used only by Flyway (a separate step or a
  dedicated datasource)
- a restricted runtime role with only SELECT/INSERT/UPDATE on the tables it needs, no
  ownership, no DDL and no TRUNCATE
- tests proving the runtime role cannot alter or disable triggers, truncate, or delete ledger rows
Until then the API is loopback-only and holds only synthetic data.

## Consequences
- Docker Desktop has 7.75 GiB shared with the other running containers. Kafka (Stage 2) and the
  observability profile need their own limits and a memory check before benchmarks.
- Health details are shown in full because the API is loopback-only. Revisit if authentication
  or any non-local exposure is ever added.

## Amendment (Stage 3A, 2026-12-22; ADR-0024)
The development PostgreSQL moved from `127.0.0.1:55432` to `127.0.0.1:15432`, and the development Kafka listener from
`127.0.0.1:59092` to `127.0.0.1:19092`. The old ports lie inside Docker's ephemeral host-port range, and on 2026-12-20
Docker handed 55432 to Testcontainers' Ryuk (`docs/testing.md`). The container was recreated with its volume; identity,
rows, roles, grants and migration history were verified unchanged (`docs/progress.md`, Stage 3A review corrections).
Both are still overridable (`LEDGERFLOW_DB_PORT`, `LEDGERFLOW_KAFKA_PORT`); the API port is unchanged.
