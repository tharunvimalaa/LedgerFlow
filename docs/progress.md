# LedgerFlow progress log

## Stage 1: LedgerCore synchronous baseline (started 2026-12-18)

Subphases: 1A domain + persistence · 1B posting · 1C idempotency · 1D reconciliation ·
1E APIs · 1F LedgerSim · 1G test suite and audit · 1H baseline benchmark.

### 1C: transactional, idempotent payment ingestion (2026-12-19), approved with corrections

**Plan as executed**
1. Domain (no Spring):
   - `PaymentSubmission`: the validated incoming event.
   - `PaymentCanonicalForm`: versioned event hash and business hash. Explicit `~` for null,
     length-prefixed fields, UTC timestamps with six fractional digits, years 1970 to 9999.
   - `PaymentEvent`, reworked: it recomputes and verifies its hashes, and enforces the status,
     payment and journal rules.
   - `PaymentIngestConflict`, `ExceptionReason.EVENT_ID_CONFLICT`, `OperationKeys.ingestConflict`.
2. `V4__idempotent_payment_ingestion.sql` (V1 to V3 untouched):
   - upgrade safeguard
   - new `payment_ingest` columns: `schema_version`, `hash_version`, `business_hash`, `journal_id`
   - outcome-consistency CHECK
   - insert-as-RECEIVED trigger and resolve-once trigger, with checks against the payment and its
     receipt journal
   - no delete or truncate of ingest rows
   - one accepted delivery per payment
   - insert-only `payment_ingest_conflicts` table
   - review reason `EVENT_ID_CONFLICT`
3. `PaymentIngestionService`:
   - owns a READ COMMITTED transaction and refuses to run inside the caller's
   - claims the event key, then the payment key, each with `ON CONFLICT DO NOTHING`
   - posts through `PostingService`
   - commits conflicts as results; unexpected failures roll back the whole call
   - package-private fault hooks
   - supporting types: `IngestionResult`, `PaymentIngestConflictRepository`,
     `ReconciliationIssueRepository.openForIngestConflict`
4. `BusinessPostingAudit`: 14 SQL checks, whole database or one tenant, including a SQL
   re-implementation of canonical hash v1. ADR-0006; architecture doc updated.

**Checks run** (`./mvnw -B clean verify`: BUILD SUCCESS, 48.6 s)
| Module / suite | Tests | Covers (requirement no.) |
|---|---|---|
| domain | 102 | incl. new `PaymentCanonicalFormTest` (16): golden vectors computed independently with `shasum`, null handling, length prefixes, every business field, eventId and receipt time excluded, instants from other offsets hash equally, 1 µs changes the hash, nanoseconds rejected, range, versions (6). `PaymentTest` +2 for event and conflict rules |
| `PaymentIngestionIT` | 25 | acceptance (unapplied, pending, receipt journal lines and balances); identical replay of accepted, duplicate and conflicting deliveries (1); duplicate payment under new event ids (2); event-id and payment-ref conflicts, retry recorded once, every field difference, evidence committed (3); tenant and source isolation (5); crash at 4 acceptance points, duplicate and conflict paths, then replay succeeds (7, 8); orphan receipt journal aborts with no partial writes; shuffled mixed workload: 10 payments, 80 deliveries, exactly 10 receipts (9) |
| `PaymentIngestionConcurrencyIT` | 14 | 8 threads behind a barrier: identical, same payment under new ids, conflicting payload for one event id, conflicting fields for one payment ref (each repeated 3×), mixed, parallel distinct payments (4) |
| `IngestionSchemaIT` | 17 | raw SQL: insert only as RECEIVED, terminal rows immutable in every column, payload immutable before resolution, no delete or truncate, resolution must agree with the payment's hash, identity and journal, one accepted delivery per payment, evidence insert-only and must show a difference, new review reason |
| `BusinessPostingAuditIT` | 14 | a fresh database per test, dropped afterwards. Clean baseline with all four outcomes, then 12 deliberate defects. Each must raise exactly the expected checks: missing receipt, wrong accounts, wrong amount, orphaned receipt, extra receipt under a made-up key, tampered payment, delivery and evidence, reclassified duplicate and conflict, deleted review item, unresolved event. Also: a second accepted delivery is refused even with triggers off, and SQL and Java hashes agree on 4 edge cases (10) |
| `MigrationUpgradeIT` | 9 | see review corrections |
| Other persistence suites | 99 | `RepositoriesIT` 10, `SchemaConstraintsIT` 28, `AllocationConcurrencyIT` 4, `MigrationIT` 8 (V1 to V3 SHA-256 unchanged), `PostingServiceIT` 18, `JournalIntegrityIT` 31 |
| api `ApiHealthIT` | 3 | boots and migrates through V4 |
| **Total (before review corrections)** | **275** | **0 failures** |

After every ingestion test, the structural `LedgerAudit` (whole database) and the
`BusinessPostingAudit` (each tenant the test used) must report zero violations.

**Additional verification**
- Mutation checks, run on temporary edits and then restored (SHA-256 verified):
  - A: service treats every payment-ref collision as a duplicate → the V4 trigger rejects it;
    `PaymentIngestionIT` 1 failure and 5 errors.
  - B: as A, with the V4 hash check also removed → `PaymentIngestionIT` 5 failures and 1 error
    (outcome assertions and the audit).
  - C: Java existence check instead of `ON CONFLICT` on the event key → `PaymentIngestionConcurrencyIT`
    7 errors (`DuplicateKeyException`).
- Flakiness: `PaymentIngestionConcurrencyIT` ran 5 extra times; all 5 passed.

**Changes to earlier tests (adapting to V4, not weakening them)**
- `RepositoriesIT.paymentAndEventRoundTrip` now uses the new `PaymentEvent` and resolves as
  DUPLICATE_PAYMENT, because PROCESSED now requires a receipt journal. Acceptance is covered by
  `PaymentIngestionIT`.
- `SchemaConstraintsIT`: raw inserts gain the V4 columns. The two "resolved event" tests insert
  RECEIVED and then resolve by UPDATE, because V4 forbids inserting a resolved event. They now
  assert the V4 trigger's message, which fires before the V2 FK.
- `PaymentTest` event tests are rewritten for the new `PaymentEvent` signature.

**Review corrections (applied before commit; V4 was only ever applied to disposable test containers)**
1. V4 resolution trigger compares the immutable business fields null-safely (`IS NOT DISTINCT FROM`:
   invoice_source, invoice_ref, amount_minor, currency, occurred_at), in addition to the hashes.
   PROCESSED and DUPLICATE_PAYMENT need equal fields and an equal hash; CONFLICT needs both to differ.
2. PROCESSED requires the linked receipt journal to have exactly two lines: one CASH debit and one
   UNAPPLIED_RECEIPTS credit, each for the payment amount. It must also be in the payment's currency,
   sealed, and not a compensation.
3. The V4 upgrade safeguard also refuses pre-existing payments and payment receipt journals
   (kind PAYMENT_RECEIVED or a `payment-received/` key), which cannot have an ingestion history.
   `MigrationUpgradeIT` changes:
   - the V2 compatible-data test now targets V3
   - new tests: payments refused, receipt journal refused, receipt journal under another kind refused
   - V3 invoices and their journals upgrade to V4 with both audits clean
4. Raw SQL tests in `IngestionSchemaIT` (+5):
   - copied business hash with one changed field (amount, 1 µs, invoice_ref null to value and value
     to null, invoice_source value to null) is refused as a duplicate, as a conflict and as an
     accepted delivery
   - equal fields with different hashes are refused as both duplicate and conflict
   - balanced journals on wrong accounts are refused: wrong credit account, wrong debit account,
     swapped sides, split credit, split debit
   - a receipt journal for the wrong amount is refused
   - controls: a faithful copy and the exact journal are accepted

   `BusinessPostingAuditIT`: V4 now refuses the wrong-accounts defect, so the test asserts that
   refusal first, then links the journal with triggers off and checks that the audit still flags it.
5. ADR-0006 accepted. It records the approved decisions, and that Stage 2 revisits the transaction
   boundary and the unresolved-event threshold. V4 SHA-256
   `0f3c1b6c2dc2516cc350f0c17e60d3079cb04bc621f3a5cadbf36afa72202c41` is pinned in `MigrationIT`.
   V1 to V3 are unchanged byte for byte (`git diff` empty; pinned hashes pass).

**Mutation checks of the corrections** (temporary edits, then restored, SHA-256 verified)
- D: field comparison reduced to the hash only → 3 `IngestionSchemaIT` copied-hash tests fail.
- E: receipt line checks removed → 2 `IngestionSchemaIT` tests and
  `BusinessPostingAuditIT.detectsAReceiptJournalOnTheWrongAccounts` fail.

**Final verification** (`./mvnw -B clean verify`: BUILD SUCCESS, 53.3 s)
| Module | Tests | Failures |
|---|---|---|
| domain | 102 | 0 |
| persistence | 178 (RepositoriesIT 10, SchemaConstraintsIT 28, AllocationConcurrencyIT 4, BusinessPostingAuditIT 14, PaymentIngestionConcurrencyIT 14, MigrationUpgradeIT 9, MigrationIT 8, PostingServiceIT 18, IngestionSchemaIT 17, PaymentIngestionIT 25, JournalIntegrityIT 31) | 0 |
| api | 3 | 0 |
| **Total** | **283** | **0** |

**Approved decisions** (ADR-0006): grouped review items (one open per payment and reason),
canonical hash versioning (`payments.payload_hash` = business hash v1), a synchronous
unresolved-event audit, and the service owning its transaction.

**Stage 2 must revisit**
- The transaction boundary: async acceptance, then worker resolution, with the same guarantees.
- The `unresolved_ingest_events` check: change it to an age threshold.

**Known limitations**
- Superusers can still bypass triggers. `BusinessPostingAuditIT` shows that the audit detects such
  tampering, and that the unique indexes still hold.
- Still open from 1B: Mockito agent warning (1G), the local Compose database is still at V1, and
  separate runtime and migration roles are a 1E prerequisite.
- No REST endpoint, Kafka, matching or allocation was added (scope). Next: 1D, not started.

### 1B: double-entry posting engine (2026-12-18), approved with corrections

**Plan as executed**
1. Domain (no Spring): `OperationKeys`, `Postings` (three business journals plus exact-inverse
   compensation), `JournalTransaction.sameContentAs`, `JournalConflictException`.
2. `V3__journal_sealing.sql`: unsealed insert, validated seal, commit-time sealed check,
   insert-only lines, no mutation after sealing, compensation exact-inverse check.
3. `PostingService` (mandatory caller transaction, idempotent through `ON CONFLICT`, package-private
   `post` and `compensate`), `PostingResult`, row-locking `lockById` on invoices and payments, and
   `LedgerAudit` (14 independent SQL checks).
4. `MigrationIT` now also pins the V2 SHA-256 (committed in bcc76f6). ADR-0005.

**Checks run** (`./mvnw -B clean verify`: BUILD SUCCESS, 22.9 s, 184 tests, 0 failures)
| Suite | Tests | Covers |
|---|---|---|
| Domain unit tests | 84 | incl. `PostingsTest` (8): lines of all three operations, exact inverse, no compensating a compensation, key determinism and length limits |
| `JournalIntegrityIT` | 31 | Raw SQL bypass attempts on: sealing metadata, unsealed commit, empty, single-line, unbalanced, gapped and overflowing journals, sealing editing other columns, mutation and append after sealing, delete and truncate, keys and tenants, compensation (wrong amount, sides, account or line count; duplicate; of a compensation; unsealed original; cross-tenant) |
| `PostingServiceIT` | 18 | Correct entries and account balances, no transaction → refused, caller rollback, rollback after partial posting, crash between header and lines, identical repost, conflicting repost, concurrent duplicate keys (8 threads → 1 posted, 7 already posted), concurrent conflicting keys, compensation exact and idempotent, cross-tenant and duplicate compensation |
| `AllocationConcurrencyIT` | 4 | 20 payments racing for a 10,000-cent invoice: with locks, exactly 10 apply and the invoice is PAID; optimistic without locks and blind SQL increments both end with no over-allocation and no drift; retry has no second effect |
| `MigrationIT`, `SchemaConstraintsIT`, `RepositoriesIT` | 8, 26, 10 | as in 1A; 4 journal and 2 repository tests moved to the 1B suites because V3 now requires sealing |
| `ApiHealthIT` | 3 | unchanged |

Every 1B integration test also runs `LedgerAudit` afterwards and requires all 14 checks to be zero.

**Additional verification**
- Mutation check: I disabled the V3 balance check and the commit-time sealed check in a temporary
  copy. `unbalancedJournalIsRejected` and `unsealedJournalCannotCommit` failed as they should, and
  V3 was then restored byte for byte (hash verified).
- Flakiness: `AllocationConcurrencyIT` and `PostingServiceIT` ran 5 extra times; all 5 passed.

**Issues found and fixed during 1B**
- `-Werror` rejected a trailing space inside a SQL text block in `JournalRepository`.
- A partial `mvn install` left a stale `dev/ledgerflow` artifact in `~/.m2`. I removed it and now
  build only through the reactor (`-pl … -am`).

**Review corrections (applied before commit)**
1. `UNIQUE (tenant_id, payment_id, invoice_id)` on allocations in V3
   (`allocations_one_per_payment_invoice`). Raw-SQL test: a second allocation for the same pair
   under a different operation key is rejected; the same pair in another tenant is independent.
   The operation-key test now uses a different invoice so it isolates that one constraint.
2. V3 upgrade safeguard: refuses (schema left at V2) if V2 journals or lines exist, or if
   duplicate (payment, invoice) allocations exist. `MigrationUpgradeIT` runs 4 scenarios, each in
   its own disposable container. V1 and V2 are unchanged.
3. `LedgerAudit` scope documented as structural only (ADR-0005). Business-posting audits added
   to the 1C and 1D acceptance criteria below.
4. Shared database account documented (ADR-0003). Separate migration and runtime roles are
   scheduled as a 1E prerequisite below.
5. Final V3 SHA-256 `c03fa2217a31106bbb258adaeec691afbcca6f5b9ded1ac29f837a721dcfdd1a` pinned in `MigrationIT`.

**Final verification after corrections** (`./mvnw -B clean verify`: BUILD SUCCESS, 31.3 s)
| Module | Tests | Failures |
|---|---|---|
| domain | 84 | 0 |
| persistence | 103 (RepositoriesIT 10, SchemaConstraintsIT 28, AllocationConcurrencyIT 4, MigrationUpgradeIT 4, MigrationIT 8, PostingServiceIT 18, JournalIntegrityIT 31) | 0 |
| api | 3 | 0 |
| **Total** | **190** | **0** |

**Known limitations / open points for review**
- Compensation is internal only. No refund or allocation-reversal flow exists (by design, ADR-0005).
- The allocation logic in `AllocationConcurrencyIT` is a test harness. The production allocation
  service comes in 1D and must use the same lock order (invoice, then payment).
- PostgreSQL superusers can bypass triggers. The guarantees target application code.
- The Mockito dynamic-agent warning is still printed (scheduled for 1G).
- The local Compose database is still at V1. V2 and V3 are applied only in test containers.

### Acceptance criteria carried forward from the 1B review

**1C (idempotent ingestion) must also add, run after every relevant test and benchmark:**
- Missing journals: every payment has exactly one PAYMENT_RECEIVED journal, under key
  `payment-received/{source}/{ref}`.
- Incorrect amounts or accounts: that journal debits CASH and credits UNAPPLIED_RECEIPTS for
  exactly the payment amount.
- Orphaned journals: every PAYMENT_RECEIVED journal belongs to an existing payment.
- Duplicate and conflicting events produce no additional journal.

**1D (reconciliation and allocation) must also add:**
- Missing journals: every invoice has one INVOICE_ISSUED journal (AR debit, revenue credit,
  invoice amount), and every allocation has one ALLOCATION journal (unapplied-receipts debit,
  AR credit, allocation amount).
- Orphaned journals: no INVOICE_ISSUED or ALLOCATION journal without its business record.
- Incorrect invoice allocations: per invoice, allocated_minor = sum of its allocation rows =
  sum of ALLOCATION journal credits to AR for that invoice. AR balance per tenant = sum of invoice
  amounts − sum of allocations. UNAPPLIED_RECEIPTS balance = sum of payments' unapplied_minor.

**1E prerequisite (before exposing business APIs):**
- Separate database roles: a migration owner role and a restricted runtime role (no DDL, no
  TRUNCATE, no ownership). Tests prove the runtime role cannot disable triggers or mutate the ledger.

### 1A: domain model and persistence (2026-12-18), approved (commit bcc76f6)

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
