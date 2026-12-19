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

## Consequences
- Docker Desktop has 7.75 GiB shared with the other running containers. Kafka (Stage 2) and the
  observability profile need their own limits and a memory check before benchmarks.
- Health details are shown in full because the API is loopback-only. Revisit if authentication
  or any non-local exposure is ever added.
