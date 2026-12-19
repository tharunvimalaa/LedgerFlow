# LedgerFlow architecture

Status: Stage 1C (approved). This describes the target shape and what exists today. The blueprint
(`LedgerFlow-Blueprint.md`, sections 3 to 5) is the detailed source.

## Shape: modular monolith first

One repository, Maven modules that share domain and application code. The synchronous baseline
(Stage 1) and the distributed worker (Stage 2) run the **same** domain rules, so benchmark
comparisons between them are fair.

```
domain  <-  persistence  <-  api
   ^             ^
   +-------------+------  worker (Stage 2)
```

- **domain**: immutable value types and invariants. No framework dependencies, fast unit tests.
- **persistence**: PostgreSQL is the single authoritative store. Flyway migrations, explicit SQL
  via `JdbcClient`, transactions owned by the application layer. No ORM in the critical path.
- **api**: Spring MVC. Stage 0 exposes only Actuator health and Prometheus metrics.

## Target flow (Stage 2+)

```mermaid
flowchart TD
  U[CLI / LedgerSim / UI] --> A[API]
  A --> P[(PostgreSQL: authoritative)]
  P --> O[Outbox relay]
  O --> K[Kafka]
  K --> W[Workers]
  W --> P
```

Correctness never depends on the broker: duplicate prevention lives in PostgreSQL unique keys and
atomic writes (outbox + idempotent consumer). Kafka delivery is at-least-once.

## What exists now (Stage 1C)

Additions in 1C (ADR-0006):
- Domain: `PaymentSubmission` (validated incoming event), `PaymentCanonicalForm` (versioned
  canonical event and business hashes), `PaymentEvent` (recomputes and verifies its hashes),
  `PaymentIngestConflict`, and the `EVENT_ID_CONFLICT` review reason.
- Migration V4:
  - ingest lifecycle: inserted as RECEIVED, resolved once, then immutable
  - the resolution trigger compares the payment's business fields (null-safe) and hashes, and
    requires the exact CASH and UNAPPLIED_RECEIPTS receipt lines
  - the upgrade refuses pre-existing ingest rows, payments and receipt journals
  - one accepted delivery per payment
  - insert-only `payment_ingest_conflicts` evidence table
- `PaymentIngestionService`: one owned transaction per event. Duplicates are decided by
  `ON CONFLICT DO NOTHING` on the unique keys. Conflicts are recorded and committed as results.
  Unexpected failures roll back the whole call.
- `BusinessPostingAudit`: 14 independent SQL checks of payment receipts, deliveries and conflict
  evidence, including a SQL re-implementation of the canonical hash.

```
event --claim (tenant,source,event_id)--> new? --no--> same event hash? --yes--> original result
                                           |                            \--no--> EVENT_ID_REUSED evidence + review
                                           yes
                                           v
          claim payment (tenant,source,payment_ref) --new--> post PAYMENT_RECEIVED journal, resolve PROCESSED
                                           |--same business hash--> resolve DUPLICATE_PAYMENT (no journal)
                                           \--different----------> resolve CONFLICT + PAYMENT_REF_REUSED evidence + review
```
Accepted payments stay UNAPPLIED / PENDING_EVALUATION. Matching and allocation come in 1D.

## Stage 1B

Additions in 1B: `Postings` (domain), migration V3 (journal sealing, ADR-0005), `PostingService`
(posts in the caller's transaction, idempotent) and `LedgerAudit` (independent SQL audit).

## Stage 1A baseline

| Piece | State |
|---|---|
| `Money` value type | Exact `long` minor units, overflow-checked arithmetic, currency check. |
| Domain records | Invoice, Payment, PaymentEvent, Allocation, JournalTransaction/Line, ReconciliationIssue, ReconciliationOutcome. Immutable, validated on construction. |
| Migration V1 | `tenants` table with an id-format check constraint. |
| Migration V2 | Core schema with database-enforced integrity (ADR-0004). |
| Repositories | Tenant-scoped JDBC insert/lookup for every table. No services yet. |
| API | Boots, runs Flyway, exposes `/actuator/health` (with DB check) and `/actuator/prometheus`. |
| Local infra | PostgreSQL 18.7 in Compose: loopback port 55432, data checksums on, default durability, 2 CPU / 1 GiB limit. |
| CI | GitHub Actions workflow defined, not yet run (no remote exists). |

## Local deployment rules

- All published ports bind to `127.0.0.1`.
- PostgreSQL durability (fsync, synchronous_commit) stays at defaults; never disabled.
- Compose names everything `ledgerflow-*` so it never collides with other projects' containers.
