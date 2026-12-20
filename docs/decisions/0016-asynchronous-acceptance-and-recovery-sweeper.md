# ADR-0016: Asynchronous acceptance and the periodic recovery sweeper

Date: 2026-12-19 · Status: accepted (Stage 2C.1, with the review corrections recorded at the end)

## Context
Through 2C.0 every HTTP request reconciled inside the request (ADR-0007), and the outbox (ADR-0014) and the Kafka
reconciliation worker (ADR-0015) ran next to that synchronous path without replacing it. 2C.1 adds an explicit
asynchronous mode in which the API only records and announces, and the worker reconciles. That makes two questions
unavoidable:

1. What does a response promise when nothing was reconciled yet?
2. What reconciles the payments whose notification never reaches the worker? ADR-0014 accepts that, on one broker,
   an acknowledged message can still be lost (the row is PUBLISHED and is never sent again). A worker can be down for
   a long time. The relay cannot publish at all while Kafka is down, yet acceptance must keep working.

PostgreSQL stays the only authority for money. 2C.1 adds no migration (V1–V7 are unchanged), and it does not begin
2D (retry topics, offset batching, partition scheduling) or benchmark the distributed system.

## Decisions

### 1. Processing mode is explicit and validated at startup
`ledgerflow.processing.mode` (`LEDGERFLOW_PROCESSING_MODE`) is `synchronous` (the default, unchanged) or
`asynchronous`. Together with `ledgerflow.notifications.mode` there are three valid combinations:

| processing   | notifications | behaviour |
|--------------|---------------|-----------|
| synchronous  | none          | Stage 1, the default |
| synchronous  | outbox        | the 2B/2C.0 diagnostic mode: reconcile in the request *and* write notifications |
| asynchronous | outbox        | record, journal and notify in one transaction, no reconciliation in the request |

`asynchronous` + `none` would accept payments that nobody is ever told about. The API refuses to start with it, and
with any unknown value. The check is in `ApiConfiguration`'s constructor, so it runs before any request is served or
port is bound (`ProcessingMode.requireCompatible`). `InvoiceIssuanceService` and `PaymentIntake` repeat the check in
their constructors, so no other wiring can build the combination either.

### 2. What an asynchronous request does
- **Invoice issuance** commits the invoice, its INVOICE_ISSUED journal and its outbox row (unchanged 1E/2B
  transaction), then returns. It does not do the inline wake-up of AWAITING_INVOICE payments.
- **Payment ingestion** commits the delivery, the receipt journal (for a new payment) and the outbox row (unchanged
  1C/2B transaction), then returns. It does not do the inline reconciliation transaction.

Status codes (201/200/202/409), idempotency outcomes, conflict evidence, status URLs, exact money strings and the
post-commit enrichment read (CURRENT / AS_OF_ISSUANCE / UNAVAILABLE) are exactly the synchronous ones. A 409 is not
deferred: a conflicting delivery never reconciles in any mode (NOT_ATTEMPTED). The API never talks to Kafka, so
acceptance cannot depend on it.

### 3. DEFERRED means "this request did not reconcile", nothing more
`reconciliation.status = DEFERRED` (payment events) and `wake_up.status = DEFERRED` (invoices) are new enum values.
They describe the request, not the payment. A DEFERRED response's read-back may show PENDING_EVALUATION, or, if a
worker or sweeper got there first, RECONCILED. The API documents that DEFERRED does not assert a pending state. Every
outcome field is null and `more_pending` is null ("not known": nothing was looked at). The `recovery` text says who
will do the work. In code, `PaymentIntake.Acceptance` / `Result` and `InvoiceIssuanceService.Result` carry an explicit
`deferred` flag. Their constructors only accept it for an outcome that is eligible to reconcile and has no
reconciliation result or failure, so "deferred" and "failed" cannot be confused.

### 4. The recovery sweeper: PostgreSQL alone, bounded, fair
`RecoverySweep` (persistence, Kafka-free) is one bounded pass over the existing cursor-based
`ReconciliationService.sweep(tenant, limit, cursor)`. It finds PENDING_EVALUATION payments, and AWAITING_INVOICE
payments whose invoice now exists. Each payment is reconciled by Stage 1D's code under its row locks and unique keys.
- **Directly from PostgreSQL.** It never reads Kafka and never looks at outbox status. A notification that was
  PUBLISHED and then lost is recovered like one never sent. Published outbox rows are never reset or rewritten, so the
  outbox keeps its ADR-0014 meaning. The sweeper writes no consumer markers and fabricates no operation. If it finds
  nothing to do, it does nothing.
- **Bounded.** Each pass lists at most `tenantBatch` tenants that have pending work (`PaymentRepository.
  findTenantsWithPendingWork`, keyset on tenant id). It gives each one `pageSize` payments per round for at most
  `maxRounds` rounds. A pass touches at most `tenantBatch × pageSize × maxRounds` payments (defaults 50 × 50 × 4).
- **Fair.** Rounds are round-robin across tenants, so a large tenant cannot delay a small one by more than one page
  per round. Tenant listing rotates from the last tenant served. Each tenant's cursor `(occurred_at, tenant_id, id)`
  persists across passes (bounded to 10 000 tenants) until it completes a cycle. So a payment that fails (a locked
  row, an invariant violation) is reported and passed over, and the payments after it are reached in the same or the
  next pass: failures cannot starve later payments. The failed payment is retried on the next cycle.
- **Legitimate resting states stay.** AWAITING_INVOICE without an invoice, NEEDS_REVIEW and RECONCILED are not
  selected, so historical permanently-unmatched payments are not re-evaluated forever.
- **Structured reports.** Each pass returns a `PassReport`: tenants listed, examined, outcomes by code, failures,
  completed cycles, more work, elapsed. Failures carry tenant, payment, kind, retryable, SQLSTATE, exception type and
  the first line of the message, at most 240 printable code points, never the driver's detail lines. Both have a
  single-line `key=value` log form.

### 5. The sweeper process: scheduled, non-overlapping, Kafka-free
`RecoverySweeperMain` runs in the worker jar (PropertiesLauncher, like the reconciliation worker). It has a two-
connection pool as the runtime role, one scheduler thread, and no Kafka configuration at all. It checks that the
schema exists and never migrates.
- **Schedule, never a busy loop.** After a pass with no remaining work, or a skipped pass, it waits `interval`
  (default 5 s). After a pass that stopped at its bound with work left, it waits `backlogDelay` (default 200 ms, never
  zero). After a pass that failed as a whole (database unavailable, permissions), it waits a doubling backoff from
  `backoffBase` to `backoffMax` (1 s → 60 s). All values are validated (`SweeperSettings`).
- **No uncontrolled overlap.** One process never overlaps itself (one thread). Separate sweeper processes are
  serialised by a session advisory lock, `pg_try_advisory_lock(0x4C465357, 1)`, held on a dedicated connection for
  one pass. That is the two-int key space, which cannot collide with the reference locks' single bigint key space. A
  sweeper that does not get the lock skips the pass. If unlocking cannot be confirmed, the connection is evicted from
  the pool rather than reused. The lock is a scheduling aid, not a correctness mechanism: overlapping passes, or a
  pass racing the Kafka worker, are financially safe because of Stage 1D's locks, unique keys and the
  `UNCHANGED_<state>` outcome.
- **Health and shutdown** follow ADR-0015: exit 0 after SIGTERM, 1 if it cannot start, 2 if the thread dies
  unexpectedly. `close()` stops before the next page, waits `shutdownTimeout`, aborts the pool's connections if a pass
  is blocked in the database, and fails loudly if the thread is still alive.

### 6. Verification separates exact ingestion from order-dependent allocation
Under asynchronous processing the dataset no longer fixes the order in which payments are reconciled. Each evaluation
applies `min(payment, outstanding)`, so every order ends with each invoice at `min(amount, Σ matchable payments
naming it)`. Invoice counts, statuses and totals, payment and allocation totals, account balances, AWAITING_INVOICE,
stored deliveries and every review reason except OVERPAYMENT are therefore exact. The order-dependent figures are:

- which payments of an over-paid invoice keep a residual (the RECONCILED/NEEDS_REVIEW split and OVERPAYMENT items);
- how many allocations exist.

These are checked by exact sums and sound bounds: RECONCILED + NEEDS_REVIEW exact, PENDING_EVALUATION = 0, paid
invoices ≤ allocations ≤ settled payments, at most one allocation per payment, no residual left on a payment whose
invoice is still outstanding, and an OVERPAYMENT item for every residual against an invoice. LedgerSim gets
`replay --processing asynchronous` (ingestion exact, DEFERRED required) and `verify --check async`. The Java side
gets `FinancialValidation.validateFinalOrderIndependent`, with a per-invoice expectation computed from the raw
deliveries.

## Verification (disposable Testcontainers PostgreSQL 18.7 and Kafka 4.4.0)
See docs/progress.md (Stage 2C.1) for the commands and the results of the full Java and Python suites. The key tests:
- `ProcessingModeTest`, `ProcessingModeStartupIT`: invalid combinations and unknown values refuse to start (a control
  shows that valid ones start with the same unreachable database).
- `AsynchronousProcessingIT`, `AsynchronousApiIT`: DEFERRED at the service and HTTP level; unchanged codes,
  idempotency, conflicts, status URLs, exact money above 2^53; post-commit lookup failure.
- `RecoverySweepIT` (persistence): tenant fairness, rotation, failure non-starvation, lost-notification recovery that
  leaves the outbox byte-identical, and 4 sweeper threads racing 4 Kafka-path processors over one invoice.
- `RecoverySweeperIT` (worker): the scheduled process without Kafka, idle cadence, lock-based skipping, whole-pass
  backoff, per-payment failure reports, bounded close while blocked, unhealthy exit, refusal without the schema.
- `AsynchronousPipelineIT` (api): the real API plus relay, worker and sweeper processes. It covers acceptance with
  Kafka absent, relay and worker SIGKILLs mid-run, LedgerSim convergence checked by both oracles and both audits, a
  second full replay with no effect, notifications deleted from Kafka after publication and recovered by the sweeper,
  sweeper-then-worker and simultaneous races, and a locked payment that does not starve the others.

## Consequences and limits
- An asynchronous response cannot report the allocation. Clients read the status URL. The time to reconcile depends
  on the worker, or, if a notification is lost, on the sweep interval (default 5 s).
- The sweeper queries (`findTenantsWithPendingWork`, `findPendingWork`) use the existing indexes. No index was added
  (no migration), and their cost on large tables is **unmeasured**: 2C.1 makes no performance claim. Each pass is
  bounded, so a slow query costs time, not memory.
- One tenant whose every pending payment fails is still visited each pass (bounded by `pageSize × maxRounds`). The
  failures are reported, not hidden.
- **Delivery is at least once; the financial effect is exactly once.** Three things must not be confused:
  1. *Kafka delivery* is at least once (ADR-0014, ADR-0015). A notification can be published more than once (a stale
     lease, a crash between the broker's ack and the mark) and delivered more than once (a rebalance or a worker crash
     before its offset commit). Nothing in 2C.1 changes that, and nothing claims exactly-once delivery.
  2. *Processing state*: at most **one processed-event marker per (consumer group, event id)**, enforced by the
     marker's primary key and written in the reconciliation's own transaction. A redelivery finds the marker and
     does nothing.
  3. *Financial effect*: **exactly one per business operation**, enforced by Stage 1's unique keys, row locks and
     atomic writes (ADR-0007), whichever path gets there first: worker, sweeper or a redelivered copy. A second
     evaluation sees `UNCHANGED`.
  Recovery adds one more evaluator (at-least-once *evaluation*), not a delivery guarantee.
- `synchronous` + `outbox` remains a diagnostic mode: the inline path and the worker both reconcile, and the worker
  sees `UNCHANGED`.

## Alternatives considered
- **Re-publishing lost notifications (resetting outbox rows).** Rejected: it erases the outbox's evidence of what was
  sent and can never detect a loss that happened after the ack. Reading the payment state is direct and complete.
- **A sweeper inside the API process.** Rejected: acceptance and recovery must be independently startable, stoppable
  and scalable, and the API must stay free of background financial work in this stage.
- **Timer-based scheduling with a thread pool.** Rejected: a single thread with explicit delays makes overlap
  impossible within a process and keeps the schedule auditable.
- **A database lease table instead of an advisory lock.** Would need a migration. A session advisory lock ends with
  its session, so a crashed sweeper releases it automatically.
- **Comparing asynchronous runs with the sequential expectation.** Rejected: it would either fail on legitimate
  reorderings or need a looser check that also hides real errors. Exact order-independent figures plus sound bounds
  catch money errors without false alarms.

## Review corrections (accepted 2026-12-19)
The asynchronous architecture was approved subject to four corrections, all made before the 2C.1 commit:

1. **Live database verified read-only** after the incident recorded in `docs/progress.md`: the migration history
   matches the approved V1–V7 files (versions, scripts and all seven checksums), and every table holds 0 rows.
   The live database stays at V7.
2. **Fail-closed database isolation guard for tests** (`dev.ledgerflow.testsupport.DisposableDatabases`, shared
   through the persistence test-jar). A JDBC URL is accepted only if it names a running Testcontainers database
   that the test JVM registered (loopback host, its exact mapped port). This is an allow-list, not a blocklist of
   port 55432. Every api application context is checked by `DatabaseIsolationInitializer` (test
   `spring.factories`) on its effective `spring.datasource.url` / `spring.flyway.url`, before any bean exists.
   Subprocesses are checked by `ServiceProcess` before they are launched. A deliberately unreachable database
   (`UNREACHABLE_URL`) is allowed only with Flyway disabled.
3. **Processing-mode validation runs before the context refreshes** (`ProcessingModeInitializer`, main
   `spring.factories`). A rejected configuration therefore creates no DataSource and runs no Flyway migration.
   `ProcessingModeStartupIT` proves this on a fresh disposable database with Flyway enabled: after four rejected
   configurations it has no table at all, while the same settings with a valid configuration migrate it to V7.
   `ApiConfiguration` still parses the same properties for its beans.
4. **Wording**: exactly-once applies to the financial effect and to the processed-event marker, never to Kafka
   delivery (see Consequences).
