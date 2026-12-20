# ADR-0014: Transactional outbox, publisher leases and at-least-once publication

Date: 2026-12-19 · Status: accepted (Stage 2B; architecture and decisions approved at the 2B review, with the
corrections recorded below)

## Context
Stage 2 moves reconciliation to Kafka workers (2C onward). The workers need a notification for every new invoice
and every new payment delivery, and those notifications must never disagree with PostgreSQL, which stays the only
authority for money (CLAUDE.md invariants, ADR-0006/0007/0013). Writing to Kafka inside the financial transaction is
impossible (no shared transaction), and writing after it loses the notification on a crash. 2B adds the
transactional outbox and a relay that publishes it. It adds no consumer, does not change reconciliation (still
synchronous) and does not switch the API to asynchronous processing.

## Decisions

### 1. One outbox table, written in the financial transaction (V6)
- `outbox` stores, per notification: the deterministic `event_id` (primary key), `tenant_id`, `event_type`,
  `schema_version`, the authoritative record (`invoice_id` or `payment_ingest_id`, exactly one, by type),
  `record_hash`, `recorded_at`, `topic`, `partition_key`, the exact Kafka value `payload` (bytes from
  `EventCodec.serialize`), `created_at`, and the publication state: `status` (`PENDING`, `PUBLISHED`), `attempts`,
  `next_attempt_at`, `lease_token`, `lease_expires_at`, `last_error`, `published_at`, `published_partition`,
  `published_offset`.
- **Atomicity.** `InvoiceIssuanceService` and `PaymentIngestionService` insert the row inside their existing
  READ COMMITTED transaction, after the record and its journal. If the insert fails (constraint, trigger,
  privilege, connection), the exception rolls back the whole transaction: invoice, payment, delivery, journals,
  notification. There is no compensating cleanup and no "commit then notify" step.
- **Built from the stored row.** The notification is read back from `invoices` / `payment_ingest` in the same
  transaction, so `recorded_at` is the persisted `created_at` / `received_at` and `record_hash` the stored
  `payload_hash`, never request values. Rebuilding it later from the row gives identical bytes (tested).
- **Exactly one per new record.** Only a *new* record is announced: a CREATED invoice; a new delivery resolved
  `PROCESSED` or `DUPLICATE_PAYMENT`. Replays write nothing (they return before any write, as in Stage 1).
  Conflicting deliveries (`PAYMENT_CONFLICT`, `EVENT_CONFLICT`) write nothing. A duplicate *business* payment
  under a new transport event id is a new `payment_ingest` row and gets its own notification with its own
  `event_id` (ADR-0013: business identity is not message identity; the duplicate causes no financial effect and
  its consumer will find nothing to do). Concurrent identical submissions are decided by the existing unique keys
  before the outbox is reached, so only the winner writes a row.
- **The database checks the row against its record** (`outbox_matches_record`, BEFORE INSERT): the record exists in
  the same tenant; `event_id` equals the contract identity recomputed in SQL (`ledger_event_id`); hash,
  `recorded_at`, topic and partition key equal the record; a payment notification only for a `PROCESSED` or
  `DUPLICATE_PAYMENT` delivery; a new row starts `PENDING`, unleased, never attempted. Tenant-scoped foreign keys
  and unique keys `(tenant_id, invoice_id)`, `(tenant_id, payment_ingest_id)` make a cross-tenant or second
  notification impossible.
- **The payload is the contract's exact bytes, rebuilt independently in SQL** (review correction). V6's
  `ledger_event_payload` builds the canonical text (`CanonicalText` rules: `name=<UTF-8 length>:<value>`, `~` for
  null), its SHA-256 (`payload_sha256`) and the fixed-order, whitespace-free JSON, all from the stored record, with no
  Java involved. The trigger stores the payload only if it **equals those bytes**. Byte equality rejects, in one
  rule, duplicate keys, unknown or missing fields, wrong JSON types (`"1"`, `1.0`, an array), another field order,
  whitespace or escaping, trailing content, invalid UTF-8, and a missing, wrong or self-consistently forged digest
  (a payload describing other content with a digest valid *for that content*). The refusal message names the
  difference (not JSON / no digest / wrong digest / not canonical / different content). The SQL encoder reproduces
  all four golden vectors of `data-contracts.md` byte for byte, in any session time zone (`OutboxPayloadIT`), and
  every row written by Java in the other tests passes the same equality, so Java and SQL agree on every stored
  notification.
- **Opt-in.** `NotificationMode.NONE` (default) is the Stage 1 path: no outbox access at all.
  `NotificationMode.OUTBOX` is selected explicitly: `new InvoiceIssuanceService(..., NotificationMode.OUTBOX)`, or
  `ledgerflow.notifications.mode=outbox` (`LEDGERFLOW_NOTIFICATIONS_MODE`) for the API. In both modes the API still
  reconciles synchronously and returns the same responses.

### 2. Lifecycle enforced by the database
`outbox_lifecycle` (BEFORE UPDATE) allows exactly three transitions; everything else, including any change of
identity, record reference, payload or `created_at`, is refused even for the table owner:
- **claim**: `PENDING`, no lease or an expired one (`lease_expires_at <= now()`), due (`next_attempt_at <= now()`),
  a new token, `attempts + 1`, expiry in `(now(), now() + 1 hour]`;
- **release**: a leased row gives its lease back with a reason and a retry time in `[now(), now() + 1 hour]`;
- **publish**: a leased row becomes `PUBLISHED` with `published_at = now()`, partition and offset. `PUBLISHED` is
  terminal and immutable.

Publication metadata is complete and valid (review correction): a `PUBLISHED` row has explicit non-null
`published_at`, `published_partition` and `published_offset`, no lease, at least one attempt
(`outbox_publication_consistent`; the conditions are spelled `IS NOT NULL` because a NULL inside a CHECK passes it);
the partition is one of the 8 partitions of the v1 topics (`outbox_published_partition_range`, 0 to 7; a different
count is a new topic generation and a new migration, ADR-0013); the offset is `>= 0` (`outbox_published_offset_valid`);
`published_at >= created_at`. A `PENDING` row carries none of them. These are CHECK constraints, so they hold even with
triggers disabled. `OutboxRepository.markPublished` and the publisher refuse out-of-range coordinates before the database
does.
DELETE and TRUNCATE are refused by triggers and not granted: a notification is never discarded. The runtime role
gets `SELECT, INSERT` and `UPDATE` on the nine publication-state columns only.

### 3. Lease ownership
- `OutboxRepository.claim(limit, lease)` is one statement (its own short transaction): `SELECT ... FOR UPDATE SKIP
  LOCKED` over due rows (oldest first, partial index `outbox_pending_idx`), then `UPDATE` with a fresh
  `gen_random_uuid()` **per row** and `lease_expires_at = now() + lease`, both from the database.
- A concurrent claimer skips locked rows instead of waiting; once committed, a live lease excludes the row from every
  other claim, and the trigger refuses a direct attempt. READ COMMITTED re-checks the predicate on the newest row
  version, so a lease committed between snapshot and lock is seen.
- `markPublished` and `release` are `UPDATE ... WHERE event_id = ? AND lease_token = ? AND status = 'PENDING'`. A
  publisher whose lease expired and was taken over matches no row and changes nothing.
- **Fencing, not an authorization boundary.** The token check is enforced by these conditional updates in
  `OutboxRepository`, i.e. by well-behaved publishers. The database enforces *which* transitions exist (section 2),
  not *who* makes them: any session of the shared runtime role (the API's too) can claim, release or publish a row
  with SQL of its own, including publishing a row it never sent. Against arbitrary SQL with that role the lease is
  no protection; the database still guarantees that a row's content cannot change, that it cannot be deleted, and
  that a published row carries complete coordinates and never changes again. A publisher whose lease
  expired but was *not* taken over may still mark its acknowledged send published; that is correct (the message is
  in Kafka) and is the cheapest outcome.
- Database time only. Java uses a local deadline (`lease - margin`, margin = lease / 5, at most 10 s) only to stop
  early; it never decides ownership.

### 4. The publisher (new module `worker`, `OutboxPublisher`, `OutboxRelay`)
- One batch: claim, then send with no database transaction open, then per row: acknowledged (`acks=all`, with an
  offset) → mark published; failed, timed out, interrupted or unknown → release with backoff
  `min(base x 2^(attempts-1), max)`. A database failure while recording leaves the row leased; it is retried after
  expiry. Rows are never dropped; there is no maximum attempt count (`attempts`, `last_error` and
  `OutboxRepository.summary()` make stuck rows visible).
- **Bounds.** `PublisherSettings`: batch 1 to 1000 (default 100), each payload at most 4096 bytes (CHECK), producer
  `buffer.memory` 8 MiB, `max.block.ms` (10 s) + `delivery.timeout.ms` (30 s) required to be less than the lease
  (60 s) minus its margin (10 s), backoff 1 s to 60 s (at most 1 h), one thread per publisher. The relay uses at
  most two database connections.
- **Database bounds** (`DatabaseSettings`, review correction). Every relay session has server-side
  `statement_timeout` (10 s), `lock_timeout` (2 s), `idle_in_transaction_session_timeout` (15 s) and
  `client_connection_check_interval` (1 s, so the server cancels work of a client that has gone), set as startup
  options; and driver-side `connectTimeout`/`loginTimeout` (5 s), `socketTimeout` (30 s, longer than the statement
  timeout so the server's limit normally fires first), `cancelSignalTimeout`, `tcpKeepAlive`; plus a 5 s pool
  acquisition timeout. All configurable (`LEDGERFLOW_DB_*_TIMEOUT_MS`), validated (lock ≤ statement < socket). So no
  database call of the relay can block longer than the socket timeout, even if PostgreSQL stops answering.
- **Shutdown terminates the thread, or says it did not.** `OutboxPublisher.close` asks the thread to stop, waits
  `shutdownTimeout` (10 s), interrupts it, waits again, closes the producer (same bound). JDBC calls do not react to
  interrupts, so `OutboxRelay.close` then, if the thread is still blocked in the database, closes the pool, which
  aborts the connections in use (the blocked call fails at once), and waits once more. If the thread is *still*
  alive, `close` throws `IllegalStateException` ("did not stop: its thread is still running"); a shutdown is never
  reported as successful while the thread runs (a later `close` re-checks). `OutboxRelayMain` logs that as an error.
  An aborted call can have reached the server; with `client_connection_check_interval` the server cancels it. Had it
  run anyway, the result would still be correct (only the token holder's own acknowledged send can be marked).
- **Concurrency.** Any number of publishers (threads or processes) share the table safely through leases. There is no
  leader election and no ordering guarantee between them.
- **Publication order is not guaranteed.** Within one batch rows are sent oldest first and the idempotent producer
  keeps per-partition order, but a retry, a crash or a second publisher can publish a later notification before an
  earlier one with the same key. Consumers must not rely on order (ADR-0013 already forbids relying on cross-topic
  order; this extends it to retries). PostgreSQL decides every outcome.
- `OutboxRelay` / `OutboxRelayMain` run one publisher from `LEDGERFLOW_*` environment variables. It refuses to start if
  the `outbox` table is missing (it never migrates) or a topic is missing or misconfigured (it never creates topics).

### 5. At-least-once delivery and its limits
- **Duplicates are expected.** A crash after the broker acknowledgment and before the mark, a timeout whose send
  actually succeeded, or a stale publisher's late send each put a second copy in Kafka. Every copy has the same
  `event_id` and the same bytes (the payload is stored, not rebuilt). Consumers de-duplicate by effect in PostgreSQL
  (ADR-0013 consumer requirements).
- **A Kafka acknowledgment on this single broker is not permanent delivery.** `acks=all` with replication factor 1
  and `min.insync.replicas=1` is acknowledged by the leader alone, and Kafka does not fsync each message by default.
  A broker crash, OS crash or power loss after the acknowledgment can lose a message the outbox has already marked
  `PUBLISHED`; losing the Kafka volume loses everything not yet consumed; retention (7 days / 64 MiB per partition)
  deletes old messages by design. **The outbox does not recover those**: a `PUBLISHED` row is never sent again.
- **Recovery of published-but-lost notifications is a later requirement** (the reconciliation sweeper, 2C onward):
  it must find records whose processing is incomplete directly from PostgreSQL (pending payments, waiting
  payments whose invoice exists, as the Stage 1D sweep does) and either process them or re-announce them with the
  same deterministic `event_id`. Nothing in 2B does this, and nothing in 2B depends on Kafka for correctness: the
  synchronous path still reconciles every record.

### 6. Upgrade: no fabricated history
V6 creates an empty table and backfills nothing. Invoices and deliveries written before V6 (or later with
`NotificationMode.NONE`) have no notification; replays of them still write none. They were reconciled synchronously;
if any is still pending, the PostgreSQL sweep (1D, later 2C) is the recovery path. Enabling `OUTBOX` against a V5
database fails the financial transaction (the table is missing), so nothing half-written can result.

### 7. Module dependency
`persistence` now depends on `events` (to serialise the exact wire form inside the transaction); `events` still
depends on neither `persistence` nor `api`. This brings `kafka-clients` onto the persistence and API classpath,
unused there. No version changes; everything is managed by the Spring Boot 4.2.1 parent (HikariCP 7.1.0 for the relay).

## Verification (disposable Testcontainers PostgreSQL 18.7 and Kafka 4.4.0; no live database)
- `OutboxPayloadIT` (review correction): the SQL encoder reproduces the four golden vectors byte for byte, also in
  another session time zone; 22 raw-SQL forgeries of an invoice payload (duplicate keys, unknown and missing fields,
  wrong types, digest missing, null or wrong, whitespace, order, escaping, trailing content, array, not JSON, invalid
  UTF-8) are refused for the runtime role and the table owner with the expected reason; self-consistent forgeries
  (valid digest for other content, time or hash) and payment forgeries (swapped claim forms, missing explicit
  `"source":null`, another transport id) are refused; the correct bytes are then accepted.
- `OutboxLeaseIT` publication metadata (review correction): raw `UPDATE`s to `PUBLISHED` without a partition, without
  an offset, without both, with a lease kept, with partition 8 or -1, with offset -1, without or with a chosen
  `published_at` are refused for the runtime role and the owner, with the expected constraint; a `PENDING` row cannot
  carry coordinates; the CHECK holds with triggers disabled; partition 7 / offset 0 is accepted and terminal.
- `OutboxRelayResilienceIT` (review correction, PostgreSQL + Kafka, faults from a held row lock or a loopback TCP
  proxy, no container paused): every relay session carries the configured server and driver timeouts and the server
  cancels a longer statement; a lock wait ends at `lock_timeout` and the row is published after its lease; shutdown
  while the publisher waits on a lock with 60 s timeouts takes the abort path, terminates the thread in seconds and
  the server cancels the abandoned wait; a database that stops answering is cut off by the socket timeout and
  shutdown still terminates the thread; a cut connection is replaced and every notification goes out; `close` throws
  (publisher and relay) while a thread ignores interrupts, and succeeds once it has ended; captured logs and
  `last_error` contain neither passwords, payloads (text or hex), `payload_sha256` nor `Detail:`.
- `OutboxIT` (persistence): one correct row per new invoice and per accepted or duplicate delivery, wire form parsed
  with the stored key, rebuilt bytes identical; none for replays, conflicts or the default mode; all three invoice
  claim forms; SQL identity = Java identity; injected crashes before and after the insert and DB-refused rows
  (wrong hash, wrong `recorded_at`) roll back record, journal and notification; a revoked INSERT privilege makes
  issuance and ingestion fail with nothing committed while the default path still works; 8-way races (same invoice,
  same delivery, duplicate deliveries, conflicting deliveries); direct inserts with a forged identity, a conflicting
  delivery, another tenant's record or another record's payload are refused; content, lifecycle and DELETE refused
  for the table owner; a mixed workload passes `LedgerAudit` and `BusinessPostingAudit` with exactly one row per
  announced record.
- `OutboxLeaseIT`: per-row tokens and database-time expiry; a claimer skips a concurrently locked row and cannot take
  a committed live lease; 8 concurrent claimers get disjoint rows covering all of them; an expired lease is claimed
  again with a new token; a stale token can neither publish nor release; published rows are terminal; backoff and
  25 consecutive failures keep the row; runtime-role DELETE, TRUNCATE and content updates are denied.
- `OutboxPublisherIT` (worker, PostgreSQL + Kafka): records, keys, partitions and offsets match; two concurrent
  publishers each row once; unreachable broker → all rows pending with reason and backoff, then published;
  crash after claim → published after lease expiry; crash after acknowledgment → second copy with identical key,
  bytes and `event_id`; a stale publisher paused after its acknowledgment cannot overwrite the new holder's
  publication; background loop drains and stops in under 5 s; shutdown with an unreachable broker is bounded and
  loses nothing; the relay starts from environment configuration and refuses a database without the outbox.
- Crash points are `PublisherFaults` / `IngestionFaults` / `ReconciliationFaults` hooks; lease expiry is awaited as a
  database-time condition (`now() > lease_expires_at`), never a fixed sleep.
- `MigrationUpgradeIT`: a V5 database with synchronous records upgrades to V6 with every row unchanged, zero
  notifications, clean audits; old replays announce nothing, new records do. `MigrationIT` pins V1 to V6.
  `RuntimeRoleIT`: the grant list now includes the outbox columns exactly.

## Consequences and limits
- Every announced financial write is one INSERT heavier, plus a trigger that does keyed lookups and rebuilds the
  payload with two SHA-256 computations over a few hundred bytes (a JSON parse only when refusing). Not measured; no
  performance claim. Measuring it is Stage 2H / Stage 4 work.
- `PUBLISHED` rows are kept forever (no DELETE by design); see "Later improvements".
- No per-key publication order; consumers must be order-independent.
- One broker: see section 5. No HA claim.
- The relay runs as the same restricted runtime role as the API (see "Later improvements").
- **Logging** (review correction): the worker uses SLF4J with Logback 1.6.8 as its provider and `jul-to-slf4j` for the
  PostgreSQL driver (all managed by the Spring Boot parent; no override). `logback.xml` caps Kafka, HikariCP and driver
  loggers at WARN and folds messages onto one line. The relay logs event ids, attempt counts and a reason built by
  `LogSafety`: the *root cause's first line*, credentials redacted (`password=`, `token:`, URL user info, SASL config),
  at most 240 characters (shorter than any v1 payload). The first line matters: PgJDBC appends the server's `Detail:`
  line, which for a constraint violation on `outbox` is the whole failing row including the payload. The same text is
  what `last_error` stores. `Config.toString` never prints the password, also not one embedded in the URL.

## Later improvements (recorded, not built)
- **Narrower publisher permissions**: a `ledgerflow_publisher` role with only `SELECT` and the publication-state
  `UPDATE` on `outbox`, and no `INSERT` on it, while the API role loses its `UPDATE` on those columns. Then a lease
  would be a boundary against the API role, though still not against a publisher's own SQL. Needs a bootstrap change
  (ADR-0008) and a new migration.
- **Published-row retention**: `PUBLISHED` rows are kept forever (no DELETE, by design). Retention needs its own ADR,
  for example time-partitioning the table and detaching or archiving old partitions as the migration role, after the
  sweeper (section 5) no longer needs them.

## Alternatives considered
- **Publish after commit (no outbox)**: loses notifications on a crash between commit and send. Rejected.
- **Kafka transactions / exactly-once producer**: still no atomicity with PostgreSQL; would only remove some
  duplicates the consumer must handle anyway. Rejected for 2B.
- **Logical decoding / Debezium CDC**: removes the extra write but adds a connector, a replication slot that can pin
  WAL on a laptop, and a second infrastructure dependency. Rejected for the local prototype.
- **`LISTEN/NOTIFY` wake-ups**: an optimisation for latency, not a delivery guarantee; can be added later.
- **Backfilling notifications for existing rows**: would invent events that never happened. Rejected (section 6).
- **One token per batch**: simpler, but a per-row token makes "only the holder can change this row" exact.
