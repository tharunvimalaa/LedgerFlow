# LedgerFlow progress log

## Stage 1: LedgerCore synchronous baseline (started 2026-12-18)

Subphases: 1A domain + persistence · 1B posting · 1C idempotency · 1D reconciliation ·
1E APIs · 1F LedgerSim · 1G test suite and audit · 1H baseline benchmark.

### 1A: domain model and persistence (2026-12-18), approved

**Plan as executed**
1. Immutable domain records with constructor-validated invariants.
2. Migration V2 (new; V1 untouched) with tenant-scoped composite FKs, CHECKs, unique identity and
   operation keys, deferred allocation-total triggers, and immutability triggers.
3. Insert/lookup JDBC repositories, all tenant-scoped.
4. Tests: domain unit tests; raw-SQL constraint tests that bypass Java; repository round trips;
   version-independent migration tests.

**Delivered**
- `domain`:
  - `common`: `TenantId`, `Identifiers`, `Ids` (UUIDv7), `PayloadHash`, `Timestamps`
  - `invoice`: `Invoice`, `InvoiceStatus`
  - `payment`: `Payment`, `PaymentEvent`, `PaymentStatus`, `PaymentEventStatus`, `ReconciliationState`
  - `ledger`: `JournalTransaction`, `JournalLine`, `EntrySide`, `JournalKind`, `AccountCode`, `Allocation`
  - `reconciliation`: sealed `ReconciliationOutcome`, `ReconciliationIssue`, `ExceptionReason`, `IssueStatus`
- `persistence`: `V2__ledger_core_schema.sql` and repositories for tenants, invoices, payments,
  payment events, allocations, journals and issues.
- ADR-0004 (core schema and integrity).

**Checks run** (`./mvnw -B clean verify`: BUILD SUCCESS, 19.6 s)
| Suite | Tests | Result |
|---|---|---|
| Domain unit tests | 70 | Pass |
| `MigrationIT`: all applied, none pending, contiguous versions, idempotent re-run, Flyway validate, V1 SHA-256 pinned | 8 | Pass |
| `SchemaConstraintsIT`: raw SQL against amounts, identity, tenant isolation, allocation bounds, immutability, journal structure, review queue | 28 | Pass |
| `RepositoriesIT`: round trips, tenant-scoped lookups, optimistic versions, single event resolution | 10 | Pass |
| `ApiHealthIT` (migration assertion now version-independent) | 3 | Pass |

**Issues found and fixed during 1A**
- My first V2 draft had one PL/pgSQL identity trigger shared by `invoices` and `payments`. It failed
  because PL/pgSQL resolves `NEW.payment_ref` even on invoice rows. I split it into one function per
  table. V2 had not been committed or applied to any persistent database, only to throwaway test containers.
- The old Stage 0 test asserted schema version "1"; replaced by version-independent checks.

**Review correction (conditional approval)**
- Source-qualified invoice references: new `InvoiceReference` (source + ref); `invoice_source`
  column on payments, payment_ingest and reconciliation_exceptions; unqualified references never
  auto-match (`UNQUALIFIED_REFERENCE`); `AMBIGUOUS_REFERENCE` removed; no bare-reference lookup.
  V2 was corrected in place (only ever applied to disposable test containers). V1 is unchanged and
  its SHA-256 is pinned by `MigrationIT`.
- Re-verified: `./mvnw -B clean verify`, 129 tests, 0 failures (domain 76, persistence 50, api 3).

**Known limitations / open points for review**
- Journal balance at commit and journal immutability are not yet enforced in the database; planned
  as V3 in 1B.
- V2 has not been applied to the local Compose database (`ledgerflow-postgres`, still at V1), so the
  schema can still change after review without resetting it.
- The Mockito dynamic-agent warning is still present (scheduled for 1G).

## Stage 0: bootstrap (2026-12-18), approved

### Review
- 2026-12-18: Stage 0 passed architectural review by the project owner.
- Correction applied before commit: ADR-0002 money range fixed to about ±9.22 × 10^18 cents
  (about ±9.22 × 10^16 USD).
- Post-review host check: JDK 23.0.2 (Oracle) and 24.0.1 (Temurin cask) remain installed next to
  JDK 25. No shell configuration files (`~/.zshrc`, `~/.zprofile`, `~/.bashrc`) were changed, and
  there is no `~/.m2/settings.xml` or `~/.mavenrc`. The only global side effects are the user-level
  JDK 25 folder and the Maven download cache in `~/.m2/repository`.

### Done
- Host inspected: Apple M3 arm64, 8 cores, 24 GiB RAM, about 116 GiB free disk. Docker 29.8.0 /
  Compose v5.5.1; Docker Desktop allocation 8 CPUs / 7.75 GiB. Nine unrelated containers running;
  none were stopped, modified or removed.
- Installed Temurin JDK 25.0.5.1+2 (user-level, SHA-256 verified). Maven Wrapper 3.3.4 pinned to
  Maven 3.10.3 with SHA-256.
- `git init` (branch `main`). Nothing committed.
- Scaffolded the Maven modules `domain`, `persistence`, `api`, plus Compose, CI, CLAUDE.md, README, ADRs 0001 to 0003.

### Exit criteria and evidence
| Criterion | Result | Evidence |
|---|---|---|
| Project builds | Pass | `./mvnw -B clean verify`: BUILD SUCCESS, 16.3 s |
| Clean test command | Pass | 21 tests, 0 failures: `MoneyTest` 14, `BaselineMigrationIT` 4, `ApiHealthIT` 3 |
| Local DB healthy | Pass | `ledgerflow-postgres` healthy on 127.0.0.1:55432; PostgreSQL 18.7 aarch64; data_checksums, fsync, synchronous_commit all `on` |
| API runs against local DB | Pass | Packaged jar: Flyway applied V1; `/actuator/health` UP (db UP); readiness 200; bound to 127.0.0.1:8080 only |
| Initial ADR with constraints | Pass | `docs/decisions/0001` (stack), `0002` (money), `0003` (infra/ports) |

### Commands
```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 25)
./mvnw verify
docker compose -f infra/compose.yaml up -d --wait
```

### Known issues and limitations
- CI workflow is written but has **never run**: there is no remote. It runs on the first push to GitHub.
- The api integration tests print a JDK warning about Mockito/Byte Buddy loading an agent
  dynamically. It is harmless today, but future JDKs will block it. Fix in Stage 1 by configuring
  the Mockito agent explicitly in surefire/failsafe.
- `docs/benchmark-results/`, `runbooks/` and `product/` are not created yet (nothing to put in them).
- No LICENSE chosen yet.
- `ledgerflow-postgres` is left running (`restart: unless-stopped`). Stop it with
  `docker compose -f infra/compose.yaml down`.

### Next: Stage 1 (not started)
Domain invariants, migrations for invoices/payments/journals, synchronous APIs, exact matching,
LedgerSim v0, and the duplicate/race/cross-tenant integration test suite.
