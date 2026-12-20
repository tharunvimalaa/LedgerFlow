# ADR-0015: Kafka reconciliation consumer, processed-event markers and durable quarantine

Date: 2026-12-19 · Status: accepted (Stage 2C.0; decisions approved at review, with the three corrections in section 6)

> 2D.0 note: section 6.1's coordinates, and the first, second and fourth requirements of section 7, are refined by
> [ADR-0017](0017-reliable-offsets-ownership-and-topic-incarnations.md) (incarnation-aware quarantine in V8,
> pending offset commits, ownership-scoped state). The wake-up bound and per-partition backoff remain for 2D.1.
>
> 2D.1 note: section 5's execution model (records processed on the polling thread, thread-wide backoff, pool of
> `concurrency + 1`) and the third and fourth requirements of section 7 are superseded by
> [ADR-0018](0018-bounded-partition-scheduler.md): database work runs on a bounded executor per consumer, one record
> in flight per partition, per-partition backoff and pause/resume; the long wake-up no longer runs on the poll thread.

## Context
2A defined the notification contract and the consumer requirements (ADR-0013); 2B made PostgreSQL produce the
notifications through a transactional outbox (ADR-0014). Nothing consumed them. 2C.0 adds the first consumer: a worker
that reads `invoice.created` and `payment.received` in the reconciliation group and drives the **existing**
reconciliation code from them. PostgreSQL stays the only authority for money (CLAUDE.md invariants, ADR-0006/0007).
2C.0 does not change the HTTP API (still synchronous by default), does not add the background sweeper, advanced retry
handling, offset batching or partition scheduling (2D), and makes no performance claim.

## Decisions

### 1. One processor, Kafka-free, reusing the financial services
`NotificationProcessor` (persistence) takes one record's coordinates and raw bytes and returns `Completed`,
`AlreadyComplete` or `Quarantined`; any exception means "not done, do not acknowledge". It has no Kafka dependency,
so its rules are tested directly against PostgreSQL. It never posts, allocates or updates a counter itself:
- `payment.received` → `ReconciliationService.reconcile(tenant, paymentId, beforeCommit)`;
- `invoice.created` → `ReconciliationService.reconcileAwaiting(tenant, reference, batch)`.
The posting engine, `ExactMatching`, lock order, `lock_timeout` and the three bounded retries are exactly Stage 1D's.
The only change to existing financial code is the `BeforeCommit` hook (section 3).

### 2. Verification against PostgreSQL; nothing financial from the message
In this order, all tenant-scoped (there is no query by record id across tenants):
1. **Topic → expected type**; another topic is `UNEXPECTED_TOPIC`.
2. **Strict parse** (`EventCodec.parse`): the eleven contract reasons (malformed, version, unknown/missing fields,
   wrong type for the topic, identity derivation, digest, key) are permanent.
3. **The record exists in the message's tenant**: `invoices` / `payment_ingest` by `(tenant_id, id)`. Not found is
   retried in place up to `notFoundAttempts` (default 5) deliveries of that offset, then `RECORD_NOT_FOUND`. A record
   of *another* tenant is indistinguishable from a missing one and ends the same way: it is never read or matched.
4. **The notification rebuilt from the stored row equals the message**, field by field: `record.hash` =
   `payload_hash`; invoice `(source, ref)`; payment `(source, ref)`, `transport_event_id` = `payment_ingest.event_id`,
   and the invoice claim in its exact form (absent, unqualified, qualified, never converted); `recorded_at` =
   `created_at` / `received_at`. Any difference is `RECORD_MISMATCH`; the stored detail names fields, never values.
5. **Eligibility**: a payment delivery must be `PROCESSED` or `DUPLICATE_PAYMENT`. A matching notification for a
   `CONFLICT` delivery (`PAYMENT_CONFLICT`) is `RECORD_NOT_ELIGIBLE` and never triggers reconciliation, although it
   names a real payment. An `EVENT_CONFLICT` has no `payment_ingest` row of its own, so a notification naming its
   evidence id is `RECORD_NOT_FOUND`.

Only the verified record id is used afterwards; amounts, balances and states are read by the existing services from
PostgreSQL in their own transactions. The digest is not treated as authentication (ADR-0013).

### 3. Durable processing state (V7, append-only; V1 to V6 unchanged)
- **`consumer_processed_events`**: "the work of this notification is complete for this group". Key
  `(consumer_group, event_id)`; one marker per record per group; tenant-scoped foreign keys to the record. Columns:
  record hash, `message_sha256` (SHA-256 of the canonical encoding of the verified notification), outcome
  (`MATCHED`, `NEEDS_REVIEW`, `AWAITING_INVOICE`, `UNCHANGED`, `WAKE_COMPLETE`), the first completed coordinates
  and `processed_at`. The insert trigger refuses a marker unless: the record exists in the tenant; `event_id` is
  `ledger_event_id(type, tenant, record)` (V6); `record_hash` is the stored hash; **`message_sha256` equals SHA-256
  of `ledger_event_payload(record)`**, the wire bytes rebuilt in SQL (V6), so a marker can only name the genuine
  notification; a payment marker only for a `PROCESSED`/`DUPLICATE_PAYMENT` delivery whose payment is no longer
  `PENDING_EVALUATION`; **an invoice marker only when no payment of the tenant is still `AWAITING_INVOICE` for that
  invoice's reference**; `processed_at = now()`. No UPDATE, DELETE or TRUNCATE (triggers, and not granted).
- **`consumer_quarantine`**: coordinates (group, topic, partition, offset; unique), raw key and value bytes, reason
  (the eleven contract reasons plus `RECORD_NOT_FOUND`, `RECORD_MISMATCH`, `RECORD_NOT_ELIGIBLE`,
  `UNEXPECTED_TOPIC`), detail (fixed template, printable ASCII, at most 500 characters: section 6.2), the event id
  and tenant the message *claimed* (unverified, so no foreign key; tenant in `TenantId` format), database time.
  Written in its own one-statement transaction with `ON CONFLICT (coordinates) DO NOTHING`; on a conflict the stored
  bytes must equal the delivery's, otherwise the write fails closed (section 6.1). So a redelivery after a crash
  before the acknowledgment records nothing twice, and nothing else is ever mistaken for it. Append-only like the
  markers.
- **Scope.** Markers and quarantine are per consumer group. Another group (a later projector) has its own and is
  never told this group's work is done. `event_id` is message identity, not business identity: a duplicate business
  payment under a new transport id is a new record with its own marker and causes no second effect (unique keys).
- The runtime role gets `SELECT, INSERT` on both tables (grant function replaced and re-applied, as V6 did).

### 4. Atomicity, completion and lock order
- **payment.received: marker and financial effect in one transaction.** `ReconciliationService.BeforeCommit` runs
  inside the reconciliation transaction on every path (also when the payment was already evaluated), after the
  decision, every financial write and every lock the attempt takes (reference → invoice → payment), and inserts the
  marker (`ON CONFLICT DO NOTHING`). The marker's unique key is the last lock taken, so the lock order is unchanged
  and two concurrent copies serialise on the payment row first. If the marker insert fails, allocation, counters,
  journals and review items roll back with it; a retryable failure retries both together.
- **invoice.created: marker only after the wake-up is complete.** Waiting payments are reconciled in bounded rounds
  (`wakeBatch`, default 100; `maxWakeRounds`, default 10), each payment in its own Stage 1 transaction. Any failed
  payment, or more waiting payments than the rounds cover, throws: no marker, no acknowledgment; the redelivery
  continues from the durable state (already woken payments are evaluated and are not touched again). The marker is
  then written in its own transaction and the database refuses it while a payment still waits. Once the invoice is
  committed no payment can newly start waiting for it (the reference lock serialises with issuance, ADR-0007), so
  the check cannot be invalidated afterwards.
- **Out of order is the normal case.** A payment processed before its invoice exists becomes `AWAITING_INVOICE`
  (marker outcome `AWAITING_INVOICE`), and is later woken by the synchronous issuance or by the invoice notification.
  A payment ingested before the invoice and processed after it matches directly. Totals do not depend on arrival
  order; *which* payment receives an over-subscribed invoice's residual does, as in Stage 1, and is tested by
  invariant rather than exact assignment.

### 5. Consumer safety (`worker/`, package `reconciliation`)
- `ReconciliationWorker`: `concurrency` threads (1 to 8, the partition count), each with its own `KafkaConsumer` in
  group `ledgerflow.reconciliation.v1` (default), subscribed to both topics; one HikariCP pool of `concurrency + 1`
  connections as the runtime role with all `DatabaseSettings` bounds (statement, lock, idle-in-transaction,
  connection-check, connect, socket, pool). It refuses to start without V7 or with a missing or misconfigured topic.
  Started by `ReconciliationWorkerMain` (environment configuration; `PropertiesLauncher` on the worker jar, whose
  default entry point remains the relay).
- **Manual acknowledgment only**: ADR-0013 settings (`enable.auto.commit=false`, `earliest`, classic protocol),
  `max.poll.records` 1 to 500 (default 100). Per poll and partition, records are processed in offset order; after the
  partition's records, `commitSync` of *last processed + 1*. A record that throws stops its partition: the consumer
  seeks back to it, nothing at or after it is committed, and after a backoff `min(base × 2^(n-1), max)` (defaults 200 ms
  to 30 s, far below `max.poll.interval.ms`) it is polled again. The committed offset is therefore always a contiguous
  prefix of records whose database work (or quarantine) has committed.
- **Quarantine before acknowledgment**; if the quarantine write fails, the record is not acknowledged (it is a
  failure like any other). A failed offset commit (rebalance, broker) is logged and harmless: the next owner
  redelivers and finds the marker.
- **Shutdown**: each consumer is asked to stop (`wakeup`), the worker waits `shutdownTimeout`, then aborts the pool's
  connections if a thread is still blocked in the database, waits again, and throws if a thread still runs. The
  record in progress at shutdown is not acknowledged. `close()` is idempotent (supervisor and shutdown hook).
- **Health**: a consumer thread that ends without a stop request makes the worker unhealthy and the standalone
  process exits non-zero after stopping the rest (section 6.3).
- Logs carry coordinates, attempt counts, reasons and `LogSafety` one-line causes; never payloads or credentials.

### 6. Review corrections (before commit)

**6.1 Quarantine coordinate collisions fail closed.** Coordinates `(group, topic, partition, offset)` identify a record
only within one *incarnation* of a topic: deleting and recreating a topic restarts offsets at 0, so a new record can
arrive at coordinates already holding an earlier record's quarantine row. Before the correction `DO NOTHING` reported
"already recorded" and the new record was acknowledged with no evidence of it. Now, after a conflict,
`QuarantineRepository.record` reads the stored row and compares key and value byte for byte, **nullness included**
(null and empty are different). Equal: the existing entry (redelivery), returns false. Different: it throws
`QuarantineRepository.CollisionException` naming the coordinates and which side differs (never bytes); the consumer
logs it at ERROR, does not acknowledge, and retries with backoff, so the partition stalls visibly until an operator
acts (runbook). The stored row is never changed. Topic-incarnation-aware identity is a 2D requirement (section 7).

**6.2 Quarantine details are safe, bounded diagnostics.** The detail is never parser or exception text: the codec's
messages quote attacker-controlled input (Jackson snippets, unknown field names). A field name holding an escaped NUL
would have reached a `text` column, which PostgreSQL rejects, so the quarantine write itself would fail and stall the
partition. Contract violations now store the fixed template `event contract violation <REASON>; parser message not
stored, see record_key/record_value`. Other details are templates over verified tokens only (record UUIDs, validated
tenant ids, field *names*, stored statuses, counts); the topic is not echoed. `QuarantineRepository.safeDetail`
replaces every code point outside printable ASCII with `?`, strips and bounds to 500, and V7 enforces the same with
`consumer_quarantine_detail_printable` (`^[ -~]+$`) and a `TenantId`-format check on `claimed_tenant_id`. The raw
bytes stay byte for byte in `record_key` / `record_value` (bytea: NULs and invalid UTF-8 kept).

**6.3 Unexpected consumer-thread termination.** Each consumer catches `Throwable` at the top of its loop (Errors
included), counts a crash, closes its own client, and, unless `stop()` was called, tells the worker. The first such
report makes `ReconciliationWorker.failure()` non-empty, `isHealthy()` false, and releases `awaitFailureOrClose()`.
The worker does not restart the thread or keep running with fewer consumers. `ReconciliationWorkerMain.supervise`
waits for failure or close; on failure it logs the unhealthy state, closes the worker (stops the remaining threads,
aborts blocked database connections, closes the pool) and the process exits with status **2** (1 remains "could not
start", 0 a requested stop). Nothing unprocessed was acknowledged, so a restarted process continues where the dead
thread stopped.

### 7. Requirements recorded for 2D (not built in 2C.0)
- **Topic-incarnation-aware quarantine identity**: include the topic id (Kafka topic UUID) in the quarantine key, or
  equivalent, so a recreated topic's records get their own rows instead of a fail-closed stall.
- **Retry failed offset commits even when no new records arrive**: today a failed commit is retried only by the next
  successful record on that partition (or redelivery after a rebalance); an idle partition keeps its old committed
  offset, which is safe but causes avoidable redelivery.
- **Bound long invoice wake-ups against `max.poll.interval.ms`**: one invoice notification may run up to
  `maxWakeRounds × wakeBatch` payment transactions (1000 by default, each up to its lock and statement timeouts)
  inside one poll; that can exceed the 300 s poll interval and cause a rebalance mid-wake. Wake-up must be
  time-boxed (yield and continue on redelivery, or move off the polling thread with `pause`/`resume`).
- **Rebalances, per-partition backoff and incarnation identity handled safely**: commit or discard in-flight work on
  revocation deliberately, back off per partition instead of pausing the whole thread, and never carry retry state
  across an incarnation.

## Verification (disposable Testcontainers PostgreSQL 18.7 and Kafka 4.4.0; no live database)
- `ConsumerProcessingIT` (persistence, no Kafka, 16): payment notification reconciles once, marker with it,
  redeliveries `AlreadyComplete`; an injected crash after the marker and before commit rolls back marker and
  allocation together, then one effect; duplicate business payment (out of order) has no second effect; two groups
  have separate markers; an invoice notification is not marked while payments wait (one round of two), V7 refuses a
  premature marker, the redelivery completes; a waiting payment that keeps failing leaves the invoice unmarked until
  it succeeds; nine forgeries (hash, payment ref, transport id, claim qualified→unqualified, other invoice, claim
  dropped, `recorded_at` +1 µs, invoice hash, invoice ref) are `RECORD_MISMATCH` with raw bytes and change no
  financial row; another tenant's record and a nonexistent one are retried then `RECORD_NOT_FOUND` (redelivery of the
  same offset records nothing twice); `PAYMENT_CONFLICT` → `RECORD_NOT_ELIGIBLE` with the payment still pending,
  `EVENT_CONFLICT` → `RECORD_NOT_FOUND`; contract violations with their reasons; 8 concurrent copies of one
  notification: one allocation, one marker; 7 payments over-subscribing one invoice plus its notification, all
  concurrent: allocated exactly the invoice amount; V7 guards (identity, hash, digest, time, unevaluated payment,
  conflict delivery, other tenant, group format, partition range, outcome/type) and immutability for the runtime role
  and the owner; quarantine time, reason set, bounded detail, immutability. After review (18 tests): six coordinate
  collisions (value differs, key differs, null vs non-null on either side, empty vs null) fail closed and change
  nothing, identical bytes are the existing entry; twelve malformed records with raw and escaped NULs, ANSI escapes,
  CR/LF, BEL/BS/DEL, invalid UTF-8 and credential-like strings (password, Bearer token), each with and without a key,
  get exactly the fixed detail and keep their bytes exactly; the database refuses non-printable details and a
  malformed claimed tenant. `QuarantineDetailTest` (unit, 2) covers `safeDetail`.
- `ReconciliationWorkerIT` (worker, PostgreSQL + Kafka, 7): end to end through the real relay in the default group;
  invoice notification wakes three waiting payments and is **not acknowledged** (committed offset unchanged, no
  marker) while the wake-up fails on a revoked privilege, then completes; a revoked marker INSERT rolls back the
  reconciliation and prevents acknowledgment, then completes; a revoked quarantine INSERT prevents acknowledgment and
  stores nothing, then the record is quarantined with its exact bytes and coordinates; keyless, non-object, forged,
  cross-tenant and conflicting notifications are quarantined and acknowledged, move no money, and the genuine one is
  then processed; two seeds of shuffled creation and publication with duplicates over two tenants with the same
  references: exact order-independent results, `{600, 400, 0}` for the over-subscribed invoice, no cross-tenant
  link; the worker refuses a V6 database and stops in under 8 s. After review (9 tests): a different record at
  already-quarantined coordinates is retried, never acknowledged, the stored row unchanged; a consumer thread killed
  by an injected `Error` on its first record makes the worker unhealthy (the other thread still alive), `supervise`
  returns status 2 within 8 s with every thread stopped and no session left in `pg_stat_activity`, the record is not
  acknowledged, and a restarted worker reconciles it; a requested close is not a failure (status 0).
- Every test ends with `LedgerAudit` and `BusinessPostingAudit` clean. `MigrationUpgradeIT` upgrades a V6 database
  with records and notifications to V7 with every row unchanged and no invented markers; `MigrationIT` pins V7;
  `RuntimeRoleIT` covers the two tables.

## Consequences and limits
- At least once end to end; **effectively once in PostgreSQL** for each financial effect (unique keys, atomic
  transactions, markers), not exactly-once delivery.
- A record whose processing keeps failing (for example a non-retryable database error) **blocks its partition** and
  delays its thread's other partitions by the backoff. It is never skipped silently (logs, `WorkerStats.failures`).
  Parking such records, per-partition pausing and pipelining are 2D. A quarantine coordinate collision (6.1) is
  such a record by design.
- The not-found retry counter is in memory: a restart begins again at attempt 1. Bounded per process, not globally.
  (Superseded in 2E.0: attempts are counted in PostgreSQL and survive restarts and rebalances; records that keep
  failing are parked after a bounded budget. See ADR-0019.)
- The supervisor is tested in-process (`supervise`); `main` only adds `System.exit` with its result. A dead
  thread is detected, not prevented or restarted; restarting the process is the operator's or supervisor's job.
- A payment notification that is never delivered (published-but-lost on the single broker, ADR-0014 section 5)
  leaves its payment `PENDING_EVALUATION`; recovery is the PostgreSQL sweep (`ReconciliationService.sweep`), which
  is explicit, not yet scheduled. The background sweeper is a later phase.
- Quarantine is a store, not a workflow: no review UI, no replay command, no `ledger.exception.v1` projection yet.
  Rows are kept forever (append-only).
- Every processed notification adds one marker row and a trigger that rebuilds the payload in SQL (two SHA-256 over a
  few hundred bytes). Not measured; no performance claim.
- Same shared runtime role as API and relay; any session of it could insert a marker, but only a correct one for an
  evaluated record (V7 checks), and never change or delete one.

## Alternatives considered
- **Spring Kafka listener container** (`AckMode.MANUAL`): more machinery to configure into the same semantics; the
  plain client keeps the commit rule visible in thirty lines. Revisit in 2D if its error handlers fit.
- **Deduplicate by `event_id` only, outside the financial transaction**: a crash between the effect and the marker
  would either repeat work (harmless, but the marker would lie about "first") or, worse, mark before the effect.
  Rejected; the marker joins the reconciliation transaction.
- **Mark invoice notifications immediately and rely on the sweep**: the sweep is not scheduled yet, so a failed
  wake-up would wait indefinitely while the marker says "complete". Rejected for 2C.0.
- **Quarantine to a Kafka DLQ topic**: not durable in the same sense on one broker and not atomic with anything;
  PostgreSQL is the store. A DLQ projection can be added from the table later.
- **Cross-tenant diagnostic lookup** (find the record in any tenant to report "wrong tenant"): would be a cross-tenant
  query on the hot path. Rejected; such messages end as `RECORD_NOT_FOUND`.
