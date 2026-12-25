# LedgerFlow architecture

Status: Stage 3D.1 (optional Prometheus, Grafana, dashboards, alert rules) accepted; Stage 3D.0 (service instrumentation and health) accepted; Stage 3C (operations console) accepted after review corrections; Stage 2 and 3A to 3B accepted. This describes the target shape and what exists today. The accepted decisions in
[`decisions/`](decisions/) and the stage log in [`progress.md`](progress.md) are the detailed source.

## Shape: modular monolith first

One repository, Maven modules that share domain and application code. The synchronous baseline
(Stage 1) and the distributed worker (Stage 2) run the **same** domain rules, so benchmark
comparisons between them are fair.

```
domain  <-  events  <-  persistence  <-  api
                ^             ^
                +-------------+------  worker (2B: outbox relay; 2C.0: reconciliation consumer)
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

## Stage 3D.1: optional monitoring (accepted)

Decision: [ADR-0028](decisions/0028-monitoring-stack.md). Reference: [`monitoring.md`](monitoring.md). An overlay adds
Prometheus (internal network only, no host port) and Grafana (`127.0.0.1` only). Prometheus scrapes the API through the
gateway's internal listener and every worker replica by Docker DNS, evaluates alert rules (no Alertmanager), and Grafana
shows three provisioned, read-only dashboards. Unknown (NaN, absent) is never shown or alerted as zero; counters are read
through `rate()`/`increase()`; capped counts are floors. Nothing in the application changed.

## Stage 3D.0: instrumentation and operational health (accepted)

Decision: [ADR-0027](decisions/0027-service-instrumentation-and-operational-health.md). Contract: [`metrics.md`](metrics.md).
Runbook: [`runbooks/observability.md`](runbooks/observability.md).

```
 API (Spring Actuator + Micrometer)          workers: relay, reconciliation ×N, sweeper, recovery, lag exporter
   /actuator/prometheus  ◄─ gateway :9091        /metrics /health/live /health/ready  on :9400 (backend network only)
   (internal listener, GET only,                 loops beat every round; probes on their own thread
    private ranges; public :8080 → 404)          counters bound from the existing stats; post-commit effect hook
   pipeline observer, every 15 s, capped         Kafka offset distance: read-only admin calls, independent of workers
   index-only reads → gauges (a scrape reads memory)
```

- **Three kinds of "done"**: the API acknowledged (recorded), a worker completed a notification, a financial effect
  committed. Separate metrics, tested against SQL counts for a known workload.
- **Liveness is progress, readiness is ability**: a dependency outage makes workers not ready, never unhealthy and never
  restarted; an idle worker is live and ready.
- **Unknown is `NaN`, not zero**; readiness needs fresh dependency evidence (unknown or stale is not ready); Kafka lag is an offset-distance backlog proxy and `NaN` when a committed offset is untrustworthy; outbox ages are transaction-start based and say so; committed-effect counters are best-effort post-commit telemetry; money never flows through metrics.
- Added no migration, no new infrastructure beyond one read-only exporter container, and nothing published to the host.

## Stage 3C: the operations console (accepted)

Decision record: [ADR-0026](decisions/0026-operations-console.md). The console is a read-only browser client of the
existing `/v1` API. It adds no server module, no endpoint and no table; the only server-side parts are static files and
two small gateway concerns.

```
 browser ── same origin, 127.0.0.1:${LEDGERFLOW_HTTP_PORT} ──▶ gateway (nginx)
                                                               ├─ GET /, /invoices, /payments, /exceptions, /ledger,
                                                               │  /operations (+ sub-paths)  → index.html (CSP nonce filled per request)
                                                               ├─ /assets/*  (hashed, immutable)   /ui-config.json (demo tenants)
                                                               ├─ /v1/*, health                     → api (loopback, unchanged)
                                                               └─ everything else                   → JSON 404 (never the console)
```

**Layers inside `frontend/src`** (each depends only on those above it):

| Layer | Folder | Responsibility |
|---|---|---|
| Pure helpers | `lib/` | exact money (`BigInt` and strings only), time formatting, id and path validation, unsafe-number detection. No React, no network. |
| API | `api/` | `client.ts` (one `fetch` wrapper: tenant header, abort, typed `ApiError`), `types.ts` (wire shapes), `queries.ts` (one hook per endpoint, with its refresh policy). |
| State | `state/` | tenant scope (configured list plus a validated custom id), the live-update switch (pause, idle stop), paging and URL filters. |
| Components | `components/` | table, badge, freshness, error and evidence building blocks. |
| Pages | `pages/` | one file per screen: Overview, Invoices, Payments, Exceptions, Ledger explorer, System operations. |

**Data flow.** A page calls a hook; the hook builds a query key from the tenant, endpoint, filters and cursor, so a
change of tenant or filter is a different cache entry and can never show another tenant's rows. Every response is
validated at the edges that matter (amount strings are checked by `lib/money.ts` when drawn, not trusted).

**Refresh policy (what updates by itself).** Everything automatic is gated by one switch (not paused, not idle for ten
minutes, tab visible): the interval, the refresh on window focus and the refresh on network reconnect.

| View | Automatic refresh | Label shown |
|---|---|---|
| Overview, Operations, an invoice or payment record, the first page of a list | every 10 s; after consecutive failures it doubles to 60 s and returns to 10 s after one success; a payment still `PENDING_EVALUATION` polls every 2 s for 2 minutes | "Live" |
| A deeper list page | none | "Not refreshed automatically", with the reason |
| A journal | none: a posted journal is immutable | "Not refreshed automatically", with the reason |
| A timeline with one page loaded | as the first page of a list | "Live (first page)" |
| A timeline with more pages loaded | none: an infinite query would re-read every loaded page | "N pages loaded, not refreshed automatically" |

Every view has an explicit Refresh control, which works while paused. A timeline's control reads from the first page and
drops the extra pages. Pausing stops the interval, the focus refresh and the reconnect refresh on the current view;
navigating to another view still loads it.

**Honest states.** A value is one of: a number (zero included), unavailable, not applicable, or stale (the last good data
with its age after a failed refresh). The console shows no throughput, trend or worker-health figure, because no
endpoint provides one, and it raises an alert only for unresolved recovery work, never for historical parked counts.

**Exactness.** The API sends every amount as a decimal string. The console formats it with `BigInt` and shows the raw
minor units beside very large figures. Evidence is free-form JSON, so any number the browser may have rounded (integers
from 2^53, fractions) is flagged instead of shown as exact, and the "parsed JSON" view says it is not the original bytes.

**Gateway.** The nginx image is built in two stages (Node builds `dist/`, nginx serves it), so a host needs only
Docker. Static locations take GET and HEAD only. The Host, Origin and Sec-Fetch-Site rules of ADR-0024 apply to them
unchanged. The Content-Security-Policy has no `unsafe-inline` or `unsafe-eval`; the one injected `<style>` (the dialog
scroll lock) carries a per-request nonce that nginx writes into both the page and the header.

**Tests.** Vitest (helpers, hooks, API client), strict TypeScript and lint, Playwright with axe against disposable
synchronous and distributed stacks (`deploy/test/uitest.py`), and gateway serving checks in `deploy/test/stacktest.py`.

## Stage 2C.1: asynchronous acceptance and the recovery sweeper

2C.1 adds an explicit asynchronous processing mode and the process that guarantees recovery without Kafka (ADR-0016).
Synchronous processing stays the default; no migration was added (V1–V7 unchanged).

```
ledgerflow.processing.mode × ledgerflow.notifications.mode   (checked before the context refreshes: no DataSource, no Flyway)
  synchronous  + none    Stage 1: the request reconciles                                   (default)
  synchronous  + outbox  the request reconciles and notifies; the worker sees UNCHANGED   (diagnostic)
  asynchronous + outbox  the request records + journals + notifies in ONE transaction; DEFERRED in the response
  asynchronous + none    refused at startup (nobody would ever be told)

            ┌────────────── API (never talks to Kafka) ──────────────┐
  request ─>│ invoice/delivery + journal + outbox row: one tx, commit │─> 201/200/202/409 + DEFERRED + status URL
            └─────────────────────────────┬───────────────────────────┘
                                          ▼
                                   PostgreSQL (authoritative)
             ┌───────────────────────────┼─────────────────────────────────┐
             ▼                           ▼                                 ▼
     outbox relay ─> Kafka ─> reconciliation worker          recovery sweeper (PostgreSQL only)
      (ADR-0014)               (ADR-0015, markers)            every interval: tenants with pending work,
                                     │                        round-robin pages, persistent cursors,
                                     │                        session advisory lock between sweepers
                                     └──────────┬─────────────────────┘
                                                ▼
                          ReconciliationService (Stage 1D: locks, unique keys, UNCHANGED)
```

DEFERRED describes the request, not the payment: by the time the response is read, a worker or the sweeper may
already have reconciled it. The sweeper finds work only in the authoritative tables (PENDING_EVALUATION, and
AWAITING_INVOICE whose invoice exists), so a notification lost in Kafka after publication, a stopped worker or a relay
that cannot reach Kafka all lead to the same recovery. Published outbox rows are never reset. Each pass is bounded and
fair: a failing payment is reported and passed over, and cannot starve later ones. The four processes (API, relay,
worker, sweeper) start and stop independently: [`runbooks/processing-modes.md`](runbooks/processing-modes.md),
[`runbooks/recovery-sweeper.md`](runbooks/recovery-sweeper.md).

Delivery and effect are separate guarantees. Kafka delivery stays at least once: a notification can be published and
delivered more than once, and the sweeper adds another evaluator. What is exactly once is the **financial effect**
(Stage 1 unique keys, locks and atomic writes) and the **processed-event marker**, one per (consumer group, event id).
A second delivery or evaluation finds the marker or sees `UNCHANGED`.

Verification separates what is exact from what depends on reconciliation order: ingestion outcomes and every
order-independent figure are compared exactly, while the RECONCILED/NEEDS_REVIEW split and the allocation count are
checked by exact sums and bounds (ADR-0016 section 6, `docs/testing.md`). Not yet: retry topics, parking (2E);
no distributed benchmark.

## Stage 2G: several worker processes in one group (accepted)

ADR-0022. No architectural change. Independent worker JVMs share one consumer group; Kafka gives each partition one
owner, and the processed-event markers and the database's unique keys keep the financial effect single when a partition
changes hands. The experiments run 1, 2, 3 and 4 replicas on the same workload, kill one at a crash barrier, and add a
replacement. Limits: 8 consumers can own a partition (two topics of 8, each assigned on its own), 16 records can be in
flight, and one hot invoice is one key and so one lane. Database connections add up as `workers x CONCURRENCY x
PROCESSING_THREADS` plus the other processes' pools. Local processes share one machine; nothing was run across machines.
Reproduction and sizing: [`runbooks/replica-scaling.md`](runbooks/replica-scaling.md). No performance claim (Stage 2H).

## Stage 2F: crash recovery with real processes (accepted)

ADR-0021. No architectural change. The relay, worker and recovery worker are killed as separate JVMs at their crash
windows. Test-only entry points park each one there with the existing fault hooks; it is then sent SIGKILL and its
death confirmed. The broker is also restarted with its storage kept, and the worker loses its database connectivity.
The financial effect, the processed-event marker and `RECOVERED` happen exactly once; Kafka delivery stays at least
once. Failure matrix and limitations: ADR-0021; reproduction: [`runbooks/crash-recovery.md`](runbooks/crash-recovery.md).
The single broker is not highly available.

## Stage 2E.1: recovery of parked notifications (accepted)

ADR-0020. A separate process, `RecoveryWorkerMain`, with no Kafka, retries parked notifications from the bytes V9
stored:

```
pass ─► enrol: INSERT new parked rows of the group into consumer_recovery_state (bounded, ON CONFLICT DO NOTHING)
     ─► up to CLAIM_BATCH times, one item at a time:
        claim one due SCHEDULED or expired LEASED row, FOR UPDATE SKIP LOCKED, new token, lease = now() + LEASE
        lease still current and unexpired (database clock)? no ─► LEASE_LOST, not attempted
        no transaction open: NotificationProcessor.redrive(parked bytes)
            same topic/contract/hash/verified-id/tenant/reference/eligibility checks, same services as Kafka
            skips only the "already parked" short circuit; a verification failure is REJECTED, never quarantined
     ─► record, fenced by WHERE status='LEASED' AND lease_token=:token
            Completed / AlreadyComplete  ─► RECOVERED (the database requires the processed-event marker)
            INFRASTRUCTURE               ─► SCHEDULED, infrastructure counter, capped backoff (never the budget)
            business, under budget       ─► SCHEDULED, business counter, min(base·2^(n-1), max)
            business, at budget          ─► MANUAL_REVIEW (EXHAUSTED)
            (INFRASTRUCTURE has no limit: during an outage an item stays SCHEDULED)
            rejected                     ─► MANUAL_REVIEW (REJECTED)
            write failed or uncertain    ─► nothing; the lease expires and the next claim finds the marker

V10 (append-only; V1-V9 unchanged):
  consumer_recovery_state   one per parked row; status, round, counters, schedule, lease, completion, last event;
                            transitions enforced by trigger; runtime UPDATE only of lifecycle columns; no DELETE
  consumer_recovery_events  immutable history, one row per state version, written by the state trigger
operator: RecoveryAdmin list | show | redrive --round N (MANUAL_REVIEW in round N only, at most once per round;
          strict loopback-only URL); a lease expiring during a redrive can overlap two attempts: one financial effect
```

## Stage 2E.0: durable retry evidence and parking (accepted)

ADR-0019. Every failure of a parsed notification is classified (`FailureCategory`) and recorded in PostgreSQL before
the worker decides anything:

```
delivery ─► failure history at its coordinates? other bytes ─► collision (not acknowledged); parked ─► acknowledged
failure ─► INFRASTRUCTURE (connection, timeout, lock, privilege, serialisation) ─► never parked; not acknowledged
        ─► VERIFICATION_FAILED (before the record was verified, incl. a failed quarantine write) ─► never parked
        ─► RECORD_NOT_FOUND  ─► durable count < NOT_FOUND_ATTEMPTS: retry ─► then quarantined (as before)
        ─► WAKE_INCOMPLETE   ─► durable count < WAKE_ATTEMPTS: retry       ─► then parked
        ─► PROCESSING_FAILED ─► durable count < PROCESSING_ATTEMPTS: retry ─► then parked
contract violations ─► quarantined at once (unchanged)

V9 (append-only, immutable, runtime SELECT/INSERT):
  consumer_failed_records        unique (group, topic, topic_id, partition, offset); raw key/value; claimed identity
  consumer_retry_attempts        (failed_record_id, attempt_no) contiguous; category, SQLSTATE, fixed-template detail
  consumer_parked_notifications  one per failed record; trigger: attempts = stored count, category = last attempt's,
                                 no processed-event marker at that moment, verified event id required and matching
```

A notification is acknowledged as parked only after its parking row commits; a redelivery with identical bytes is
recognised before parsing and writes nothing. Parking writes no marker and changes no financial row: the payment
keeps its durable state, and the periodic recovery sweeper (2C.1, ADR-0016) reconciles it. All of it runs on the
scheduler's database threads; the poll thread treats `Parked` like a quarantine: acknowledged after a topic-identity
recheck. Retrying parked notifications themselves (scheduling, leases, redrive) is Stage 2E.1.

## Stage 2D.1: bounded partition scheduler (accepted)

ADR-0018 separates polling from database work. The offset, identity and halt rules of 2D.0 are kept:

```
consumer i  poll thread (the only thread that calls the KafkaConsumer, except wakeup())
  ├─ poll(timeout = pollTimeout | next backoff or commit retry | 0 if completions wait)
  ├─ buffer records per ownership (PartitionProgress: buffer, in flight, own backoff); regression check
  ├─ apply completions: same epoch and same in-flight offset ─> watermark; otherwise stale, discarded
  ├─ dispatch, round-robin: ≤ 1 in flight per partition (across ownerships), ≤ processingThreads per consumer
  ├─ pause: backing off, halted, regression check pending, ≥ maxPollRecords buffered, or all at maxBufferedRecords
  │         (before each poll and again on assignment, inside the poll; keeps polling while everything is paused;
  │         a fetch beyond the bound anyway is sought back, not kept, fetched again: `refetched`)
  ├─ gaps: watermark := position only when nothing is buffered or in flight
  └─ commitSync, bounded by requestTimeout: quiescent partitions, or pending for 1 s; failures retried with backoff
     (the poll timeout counts only commit deadlines still ahead: no zero-timeout polls while a due commit is blocked)
  executor  <consumer>-db-0..n (processingThreads): NotificationProcessor (one pooled connection) ─> completion queue
                                                                                                 ─> wakeup()
  revoked: wait ≤ requestTimeout for in-flight, commit handled prefix, abandon the rest; lost: abandon, no commit
  stop:    no dispatch; wait ≤ shutdownTimeout; commit handled prefixes; close; executor; the worker aborts blocked
           connections after shutdownTimeout + 3 × requestTimeout and fails loudly if any thread survives
pool = concurrency × processingThreads connections; longest gap between polls = pollTimeout + 6 × requestTimeout
maxBufferedRecords counts records the application retains, not heap or the Kafka client's fetch buffers
```

## Stage 2D.0: reliable offsets, ownership and topic incarnations

ADR-0017 hardens the 2C.0 consumer without changing its execution model (one thread, partitions in turn,
thread-wide backoff; replaced in 2D.1, above):

```
per assigned partition, per ownership period: PartitionProgress(epoch, topic id, start, watermark, committed, retry)
  assigned   ─> topic id from the cluster (Admin describeTopics); committed, earliest and end offsets
             ─> start := committed offset only if stamped with the current id, else the earliest retained offset
                (stale stamp, no stamp, none); seek there. Stamped beyond the end, or stamped halted ─> HALT
             ─> id or offsets unknown ─> process nothing, commit nothing, retry with backoff
  each poll  ─> records in order; a handled record moves the watermark; a failure seeks back and stops the partition
             ─> watermark := position (offset gaps: transaction markers, compaction), never past a failed record
             ─> commitSync(watermark, metadata "ledgerflow.v1 topic_id=<id>") for every partition beyond its last
                commit; a failure stays pending and is retried with backoff, also on empty polls
  quarantine / collision / record or position below start or watermark ─> verify the topic id again;
                changed ─> discard the ownership state, re-read the new incarnation from its beginning;
                unchanged after a regression ─> HALT
  HALT       ─> pause the partition, re-commit the group's offset unchanged with "... halted=offset-regression";
                stays halted for every later owner until an operator resets the offset (runbook)
  revoked    ─> one bounded commit of the handled prefix, then forget
  lost       ─> forget, commit nothing (the next owner redelivers; markers and unique keys make it harmless)

V8 consumer_quarantine.topic_id: unique (group, topic, topic_id, partition, offset); NOT NULL for new rows
   (CHECK ... NOT VALID); V7 rows keep NULL (incarnation unknown, never invented)
```

What cannot be detected: records carry no topic id, so a topic recreated **while** a worker owns it can be handled
under the old id until the next verification. Topics are recreated with the workers stopped (runbook); online
recreation is not claimed to be safe.

## Stage 2C.0: Kafka reconciliation consumer (accepted)

2C.0 consumes the 2B notifications and drives the **existing** reconciliation services from them (ADR-0015). The HTTP
API is unchanged and still reconciles synchronously by default; the worker is a separate, optional process, and the
two can run side by side because every step is idempotent in PostgreSQL.

```
worker/ ReconciliationWorker: N consumer threads (1-8), group ledgerflow.reconciliation.v1, both topics,
        enable.auto.commit=false; one pool (N+1 connections, runtime role, DatabaseSettings bounds)
        [2C.0/2D.0 execution model; since 2D.1 records run on a bounded executor per consumer: see above]
  per partition, in offset order:
    record ─> NotificationProcessor.process ─ returns ─> next record ─ end of partition ─> commitSync(last + 1)
                                            └ throws  ─> seek back, stop this partition, backoff, re-poll (no ack)

persistence/ NotificationProcessor (Kafka-free):
  topic → type; EventCodec.parse ─ contract violation ─────────────────────────────> quarantine (own tx), ack
  read record by (tenant, id) ─ absent: retry ≤ N deliveries, then ─────────────────> quarantine RECORD_NOT_FOUND
  rebuilt notification = message? (hash, refs, claim form, transport id, recorded_at) ─ no ─> RECORD_MISMATCH
  payment delivery PROCESSED / DUPLICATE_PAYMENT? ─ no (CONFLICT) ──────────────────> RECORD_NOT_ELIGIBLE
  marker (group, event_id) exists? ─ yes ─> AlreadyComplete
  payment.received ─> ReconciliationService.reconcile(tenant, payment, beforeCommit = insert marker)
                      one tx: locks reference → invoice → payment, allocation/journal/review, then marker
  invoice.created  ─> reconcileAwaiting in bounded rounds (each payment its own tx) until none waits
                      ─> marker in its own tx (V7 refuses it while any payment still waits)

V7 consumer_processed_events: PK (group, event_id); FK (tenant, record); trigger: event_id derived, record hash,
                              message_sha256 = sha256(ledger_event_payload(record)), payment evaluated, invoice has
                              no waiting payment, database time; append-only
   consumer_quarantine:        unique (group, topic, partition, offset) [V8: per topic incarnation, ADR-0017];
                              raw key/value, reason, bounded detail,
                              claimed (unverified) event id and tenant; database time; append-only
```

Quarantine fails closed when different bytes arrive at already-quarantined coordinates (a recreated topic; since
V8 only within one topic incarnation), and its
`detail` is a fixed printable-ASCII template; the bytes are only in the bytea columns. A consumer thread that dies
makes the worker unhealthy; the standalone process stops the rest and exits with status 2 (ADR-0015 section 6).

Out of order is normal: a payment processed before its invoice waits (`AWAITING_INVOICE`) and is woken by the
issuance or by the invoice notification; the totals never depend on arrival order. Not yet: background sweeper,
parking of records that keep failing, per-partition scheduling, an asynchronous API (2C.1 / 2D onward). Operations:
[`runbooks/reconciliation-worker.md`](runbooks/reconciliation-worker.md).

## Stage 2B: transactional outbox and publisher leases (accepted)

2B makes PostgreSQL produce the 2A notifications reliably (ADR-0014). Opt-in (`NotificationMode.OUTBOX`,
`ledgerflow.notifications.mode=outbox`); the default `NONE` is the unchanged Stage 1 path. Reconciliation remains
synchronous in both modes; nothing consumes the topics yet.

```
POST /v1/invoices ─> InvoiceIssuanceService tx:  invoice + INVOICE_ISSUED journal + outbox(invoice.created)      ─ one commit
POST /v1/payment-events ─> PaymentIngestionService tx: delivery + payment + receipt journal + outbox(payment.received)
                                                   (PROCESSED or DUPLICATE_PAYMENT only; replays and conflicts: none)
        └─ then, unchanged: ReconciliationService tx (synchronous)

V6 outbox: PK event_id (= ledger_event_id(type, tenant, record), recomputed in SQL); FK (tenant, record); one row per record;
           insert trigger: row = record (hash, recorded_at, key, topic) and payload = ledger_event_payload(record), the
           exact canonical bytes and digest rebuilt in SQL; PUBLISHED needs partition 0-7, offset >= 0; lifecycle trigger:
           PENDING ─claim(token, now()+lease, attempts+1)─> leased ─publish─> PUBLISHED (terminal)
                                                             └─release(backoff, reason)─> PENDING
           no DELETE/TRUNCATE; runtime role updates publication columns only

worker/ OutboxRelay (≤ 2 connections, runtime role; statement/lock/socket/connect timeouts) ─ OutboxPublisher (1 thread):
   claim ≤ batch  (one statement: FOR UPDATE SKIP LOCKED, gen_random_uuid() per row, database time)
   send to Kafka  (no DB transaction open; acks=all, idempotent; bounded by max.block + delivery.timeout < lease - margin)
   per row: ack ─> UPDATE ... WHERE lease_token = mine ─> PUBLISHED   | failure/timeout ─> release with backoff
   lease lost (token differs) ─> nothing changes                     | crash ─> lease expires ─> any publisher retries
   close: wait, interrupt, wait, abort DB connections, wait; throws if the thread still runs
```

Lease tokens are fencing between well-behaved publishers (repository conditional updates), not an authorization
boundary against SQL issued with the shared runtime role.

At least once: a crash between the acknowledgment and the mark, or a stale publisher, produces a second copy with the
same `event_id` and bytes. On this single broker an acknowledgment is not permanent; published-but-lost messages are
not re-sent by the outbox (a later sweeper's job). Operations: [`runbooks/outbox-relay.md`](runbooks/outbox-relay.md).

## Stage 2A: Kafka and event contracts (accepted)

2A adds the transport foundation only. No financial service publishes or consumes yet: ingestion and reconciliation
behave exactly as in Stage 1, migrations V1 to V5 and the live database are untouched (ADR-0013).

```
infra/compose.yaml --profile distributed
  kafka       apache/kafka:4.4.0, KRaft combined broker+controller, 127.0.0.1:19092 (59092 before Stage 3A), 1 CPU / 1 GiB, volume ledgerflow-kafkadata
  kafka-init  one-shot: creates ledger.invoice.v1 and ledger.payment.v1 (8 partitions, RF 1, 7 d / 64 MiB per partition)

events/ (new module: domain + kafka-clients + Jackson 3; no persistence, no api)
  LedgerEvent = InvoiceCreated | PaymentReceived      notifications: ids and hashes of PostgreSQL records, no amounts
  EventCodec     strict, deterministic JSON; 11 permanent rejection reasons; version read first
  PartitionKeys  tenant/source/ref; LedgerTopics (explicit spec); KafkaClientConfigs (acks=all, idempotent, manual commit)
  TopicProvisioner  idempotent create + verify
```

```mermaid
flowchart LR
  P[(PostgreSQL: authoritative record)] -- 2B outbox + relay --> K1[ledger.invoice.v1]
  P -- 2B outbox + relay --> K2[ledger.payment.v1]
  K1 --> W[2C.0 workers: group ledgerflow.reconciliation.v1]
  K2 --> W
  W -->|re-read record, idempotent transaction, then commit offset| P
```

Kafka is at-least-once and unordered across topics; correctness stays in PostgreSQL unique keys and atomic
transactions. A single broker is not highly available. Contracts: [`data-contracts.md`](data-contracts.md).

## What exists now (Stage 1F, at review)

1F adds `ledgersim/`, a Python standard-library client of the REST API (ADR-0010). It is not part
of the Java build, and no Java service changed.

```
ledgersim generate ──> events.jsonl      deliveries in delivery order (bounded reorder buffer)
   scenarios ─ oracle ─> expected.jsonl  expected response per delivery (independent of LedgerFlow)
   (seeded)          ─> truth.json       expected totals per tenant, invariants
                     ─> manifest.json    seed, workload, counts, anomaly counts, SHA-256 of the files
ledgersim replay ──HTTP, loopback, explicit flags──> LedgerFlow API ──> disposable PostgreSQL
   compares each response with expected.jsonl; --verify compares dashboards with truth.json
LedgerSimFixtureIT: the same CLI against Testcontainers, then BusinessPostingAudit and LedgerAudit
```

## Stage 1E.1

1E.1 adds the REST API (ADR-0009, `docs/api/`). The API is a thin layer over the 1B–1E.0
services; it holds no financial logic.

```
HTTP (127.0.0.1 only; LoopbackGuard)
  │ RequestSizeLimitFilter (16 KiB) → strict Jackson → TenantArgumentResolver (X-LedgerFlow-Tenant must exist)
  ├─ POST /v1/invoices             → InvoiceIssuanceService.issue   (CREATED 201 / REPLAYED 200 / CONFLICT 409; wake-up reported)
  ├─ POST /v1/payment-events       → PaymentIntake.accept            (ingestion tx, then reconciliation tx; failure of the latter = data)
  ├─ GET  /v1/payment-events/{id}  → PaymentEventQuery               ┐
  ├─ GET  /v1/invoices/{id}/timeline → InvoiceTimelineQuery          ├ one REPEATABLE READ READ ONLY snapshot each (ReadSnapshot)
  ├─ GET  /v1/dashboard/summary    → DashboardQuery (numeric sums)   ┘
  ├─ GET  /v1/invoices[/{id}]      → InvoiceRepository.page / find   (keyset on id)
  └─ GET  /v1/exceptions           → ReconciliationIssueRepository.page (keyset on created_at, id)
errors → ApiErrorHandler → RFC 9457 problem+json (stable code; 500 with error_id; 503 + Retry-After)
```

The persistence layer gained read models (`ReadSnapshot`, `DashboardQuery`, `InvoiceTimelineQuery`,
`PaymentEventQuery`), keyset `page` methods, `PaymentIntake.accept` and
`InvoiceIssuanceService.Result.wakeFailure`. No migration was added; V1–V5 are unchanged.

## Stage 1E.0

Additions in 1E.0 (ADR-0008). No Java service changed: the 1D services already met every rule.
- **V5** moves the business-journal rules from detection (the audit) to prevention (the
  database). Each check runs per row with index lookups only:
  - commit-time: an invoice needs its exact issuance journal, an allocation its exact allocation
    journal, and a business journal its record
  - insert-time: allocation matching, journal kind ⇔ key space, and no compensation of business
    journals
- **Roles**:

```
bootstrap administrator (superuser) ──bootstrap.sql──> creates and repairs the roles, then reapplies grants
ledgerflow_migrator  ──Flyway (own connection)──> owns every table, trigger, function, flyway_schema_history
ledgerflow_runtime   ──API datasource──────────> SELECT/INSERT + lifecycle-column UPDATE only; owns nothing
```

- **Defence in depth.** The runtime role is denied what it must not do: DDL, disabling triggers,
  DELETE, TRUNCATE, immutable columns, migration history. The V2–V5 triggers still stop the table
  owner. `BusinessPostingAudit` remains the independent check behind both.

## Stage 1D

Additions in 1D (ADR-0007). No schema change: V1 to V4 are untouched and there is no V5.
- Domain:
  - `InvoiceSubmission`
  - `InvoiceCanonicalForm` (v1), built on `CanonicalText`, which the payment form now shares unchanged
  - `ExactMatching`: pure matching rules
  - the `Unchanged` reconciliation outcome
  - `OperationKeys.review`
- `InvoiceIssuanceService`: one owned transaction per issuance. The invoice and its
  INVOICE_ISSUED journal commit together. Retries are REPLAYED or CONFLICT, decided by
  `ON CONFLICT` and a field and hash comparison. After commit, it wakes waiting payments, bounded.
- `ReconciliationService`:
  - `reconcile`: one owned transaction per payment. Locks the reference, then the invoice, then
    the payment. In one commit it writes the allocation row, both counters, the payment state, the
    ALLOCATION journal and any review item. Lock timeouts and deadlocks are retried, bounded.
  - `reconcileAwaiting`: the wake-up after an invoice is created.
  - `sweep`: bounded recovery of pending work, one page at a time with a continuation cursor, so
    a payment that keeps failing cannot starve later ones. Failures are reported with a
    classification and a retryable flag.
- `PaymentIntake`: the 1C ingestion transaction, then a separate reconciliation transaction. Only
  accepted and duplicate deliveries reconcile; conflicting deliveries never do.
- `ReferenceLocks`: a transaction-scoped advisory lock on (tenant, source, external_ref). It
  closes the missing-invoice race.
- `BusinessPostingAudit` grows to 33 checks. New: issuance and allocation journals, the invoice
  hash in SQL, counters, reconciliation states, review items, cross-tenant links, and per-tenant
  AR, UNAPPLIED_RECEIPTS, CASH and REVENUE balances, all over `numeric`.

```
invoice ──lock ref──> claim (tenant,source,ref) ─new─> post AR/REVENUE ─commit─> wake AWAITING payments (≤ limit)
                                                  ├─identical──> REPLAYED ─────────────> wake (finishes a crashed wake-up)
                                                  └─different──> CONFLICT (original kept)

payment ──1C ingest (commit: PENDING_EVALUATION)──> reconcile:
   evaluated already? ─yes─> Unchanged
   no ref ─────────────────> NEEDS_REVIEW + MISSING_REFERENCE
   ref without source ─────> NEEDS_REVIEW + UNQUALIFIED_REFERENCE
   lock ref, lock invoice, lock payment
   no invoice ─────────────> AWAITING_INVOICE
   allocate min(unapplied, outstanding) + UNAPPLIED_RECEIPTS/AR journal
       residual > 0 ───────> NEEDS_REVIEW + OVERPAYMENT (residual stays unapplied)
       otherwise ──────────> RECONCILED

sweep(limit, cursor): PENDING_EVALUATION, or AWAITING_INVOICE whose invoice now exists → reconcile;
                     failures are reported and passed over, and the next pass retries them
```

## Stage 1C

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
In 1C, accepted payments stay UNAPPLIED / PENDING_EVALUATION. 1D reconciles them in a separate transaction.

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
| Local infra | PostgreSQL 18.7 in Compose: loopback port 15432 (55432 before Stage 3A, ADR-0024), data checksums on, default durability, 2 CPU / 1 GiB limit. |
| CI | GitHub Actions workflow defined, not yet run (no remote exists). |

## Local deployment rules

- All published ports bind to `127.0.0.1`.
- PostgreSQL durability (fsync, synchronous_commit) stays at defaults; never disabled.
- Compose names everything `ledgerflow-*` so it never collides with other projects' containers.
- The API never connects as a superuser or as the schema owner (ADR-0008; roles and bootstrap in
  `infra/db/README.md`).
