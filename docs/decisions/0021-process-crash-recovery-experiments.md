# ADR-0021: Crash recovery proven with real processes and deterministic crash barriers

Date: 2026-12-20 · Status: accepted (Stage 2F, after the review corrections of 2026-12-20)

## Context
Stages 2B to 2E.1 built the asynchronous pipeline: transactional outbox and leased relay (ADR-0014), the Kafka
reconciliation consumer and its processed-event markers (ADR-0015), asynchronous acceptance and the sweeper
(ADR-0016), offsets, ownership and topic incarnations (ADR-0017), the bounded scheduler (ADR-0018), retry and parking
(ADR-0019) and parked-notification recovery (ADR-0020). Their crash windows were tested **inside one JVM**. A hook
threw an exception or blocked a thread. Or an in-process component was closed. Before 2F, only two tests killed a
real process. `AsynchronousPipelineIT` SIGKILLs the relay and the worker at moments that depend on timing.
`RecoveryWorkerIT` stops a worker politely. The blueprint (§8) asks for kills at the exact windows, with replay
correctness verified, plus a broker restart and a database disconnect.

2F adds no feature. It answers one question: does every intended financial effect happen exactly once when a
real operating-system process dies at each documented crash window, when the broker restarts and when PostgreSQL
becomes unreachable?

## Decision

### 1. Independent processes, existing hooks, test-only entry points
Each experiment runs the relay, the reconciliation worker and the recovery worker as **separate JVMs**
(`ChildProcess`). Each child uses the worker module's class path and the production `logback.xml`. Like the
api module's `ServiceProcess`, a child inherits no `LEDGERFLOW_*` variable, and its database URL must pass the
disposable-database guard before it starts.

Crash windows use the hooks that already existed. Three **test-only** entry points live in `worker/src/test` only;
they are never packaged and read no environment switch:

| Entry point | Wraps | Hook | Window |
|---|---|---|---|
| `CrashRelayMain CLAIMED` | `OutboxRelay.start(config, faults)` | `PublisherFaults.CLAIMED` | claim committed (rows leased), nothing sent |
| `CrashRelayMain ACKNOWLEDGED` | same | `PublisherFaults.ACKNOWLEDGED` | Kafka acknowledged a row (`acks=all`), row not marked |
| `CrashWorkerMain … before-commit` | `ReconciliationWorker.start(config, faults)` | `ReconciliationConsumer.Faults.beforeCommit` | the first offset commit; every record below it committed in PostgreSQL |
| `CrashWorkerMain` (no barrier) | same | `afterRecord` (passive) | none: it logs each handled delivery (`DeliveryLog`) as evidence of redelivery |
| `CrashWorkerMain … hold <key-suffix> …` | same | `ReconciliationConsumer.Faults.duringRecord` | before the processor runs for every record with that key: **releasable**, held until the test creates a release file (S5) |
| `CrashRecoveryWorkerMain` | `RecoveryWorker.start(config, run, factory)` | `ParkedRecovery.Faults.afterProcessing` | redrive committed (marker written), `RECOVERED` not recorded |

Replacements are the **production** mains (`OutboxRelayMain`, `ReconciliationWorkerMain`, `RecoveryWorkerMain`).
There is one exception, where a test needs delivery evidence: the passive `CrashWorkerMain` stands in for the worker.
It runs the production worker with a hook that only appends to a file.

**One production change**, and it is narrow: a package-private overload
`RecoveryWorker.start(Config, boolean, RecoveryFactory)`. The existing `start(Config, boolean)` delegates to it
with `ParkedRecovery::new`, so production behaviour is unchanged. `ParkedRecovery.Faults` stays package-private.
Tests reach it through `ParkedRecoveryFaultHooks`, which lives in the persistence **test-jar**. No crash switch
exists in production code.

### 2. Deterministic barriers, confirmed kills
At its window a hooked child writes one line of evidence to a barrier file (written to a temporary file, then
renamed atomically) and **parks for ever**. S5 uses the releasable variant: the child waits for a release file,
then carries on. Later arrivals park too. The test waits, with a deadline, for that file.
It never sleeps to guess a moment. While the child is parked, the test records the state it left. Then it sends
SIGKILL and **confirms the termination**:
- the process ended within 30 s;
- its exit status is 137 (128 + SIGKILL);
- `ProcessHandle.of(pid)` reports no live process.

Every child is killed and checked after each test. The experiments' broker is stopped after the class, and the test
confirms that Docker no longer lists it. Each experiment's database is dropped. Every wait has a hard deadline.

### 3. Disposable infrastructure
- **PostgreSQL**: the worker tests' disposable Testcontainers server (`postgres:18.7-trixie`), bootstrapped and
  migrated to V10 as in production, with a **new database per experiment**. The processes connect as
  `ledgerflow_runtime`.
- **Kafka**: a broker of the class's own (`apache/kafka:4.4.0`, configured like `infra/compose.yaml`). Its host
  port is fixed on 127.0.0.1, so it can be restarted with its storage kept and stay reachable at the same
  advertised address (the `BrokerRestartIT` technique).
- **Consumer groups**: each experiment uses a new group, positioned at the end of every partition with the worker's
  incarnation stamp. Records left by earlier experiments are never read.
- **Database outage**: the worker connects through a loopback TCP proxy. The proxy gains an `outage()` mode: it
  closes every open connection and refuses new ones until `restore()`. No container is paused or modified.

### 4. Workload and final validation
`CrashWorkload` is seeded. It is applied through the **asynchronous** services, so nothing reconciles inline. It
contains:
- exact, partial and split payments;
- overpayments (each leaves a residual for review);
- over-subscribed invoices;
- payments sent before their invoice;
- a repeated business payment under a new event id;
- one payment naming an invoice that never exists.

The expectation is computed from the workload alone:
- the invoice and payment counts;
- the invoiced and received totals;
- the expected allocation of each invoice: `min(amount, sum of the unique payments naming it)`.

The allocation rule holds in any reconciliation order.

`LedgerValidation.validateFinal` applies the rules of the api module's
`FinancialValidation.validateFinalOrderIndependent`. It recomputes everything from raw rows over `numeric` and
checks:
- journals per record kind, unique operation keys, the trial balance and the four account balances;
- counters against allocation rows, the 0 ≤ allocated ≤ amount bounds and tenant isolation;
- payment states, exactly where the order cannot change them and by bounds where it can;
- at most one allocation per payment, and the residuals and review items.

It runs only when every process has stopped. `LedgerAudit` and `BusinessPostingAudit` run after it. The api
module's class itself cannot be reused here: it needs a LedgerSim dataset and the HTTP API.

Every experiment also checks its offsets once every process has stopped (`offsetsSound`):
- each partition's committed offset carries the **unchanged** incarnation stamp;
- it never went below where the group started, and it reaches the end of the log;
- every record of the tenant below it has a processed-event marker in the group.

### 5. Exactly-once effect, at-least-once delivery
The experiments **show duplicate delivery**:
- a second copy of a notification in Kafka (S2);
- a notification delivered again to a replacement worker (S3);
- a parked item processed a second time by a successor (S4).

What is exactly once, and is asserted:
- the financial effect: one allocation per payment, journals equal to records, exact totals;
- one processed-event marker per (group, event id), which keeps the coordinates of the first delivery;
- one `RECOVERED` per parked item.

Kafka delivery is **not** exactly once, and 2F does not claim it.

## Failure matrix (reproducible: `CrashRecoveryIT`, see the runbook)

| # | Kill or fault | Exact window | Pre-crash evidence asserted | Recovery | Post-recovery evidence asserted |
|---|---|---|---|---|---|
| S1 | relay SIGKILL | `CLAIMED`: claim committed, nothing sent (batch 5, lease 8 s) | 5 rows `PENDING` with tokens, `attempts=1`; 0 published; 0 tenant records in Kafka; leases still unexpired after the kill | production worker and relay; remaining 40 % of the workload accepted meanwhile | the 5 rows published by the successor only after their old lease expired (`published_at ≥ lease_expires_at`), `attempts=2`; each exactly 1 copy in Kafka; every row published; markers = rows; nothing parked or quarantined; offsets sound; final validation; audits |
| S2 | relay SIGKILL | `ACKNOWLEDGED`: Kafka has row X (batch 1), outbox not marked | X in Kafka exactly once; outbox X `PENDING`, `attempts=1`, the barrier's token, no offset; 0 published | worker (passive delivery log) processes the first copy; then production relay | X twice in Kafka, byte-identical; outbox records the second offset, `attempts=2`; delivery log: first copy `Completed`, second `AlreadyComplete`; exactly 1 marker for X, at the first offset; markers = rows; final validation; audits |
| S3 | worker SIGKILL | `beforeCommit` of the first offset commit (database transaction and marker committed) | every tenant record below the offsets to commit has its marker; after the kill the broker still holds the group's **starting** offsets (genuinely uncommitted); every marker lies at or beyond the committed offset | passive replacement worker (takes over after the 30 s session timeout) | every marked-but-unacknowledged record delivered again, all `AlreadyComplete`; markers keep their first coordinates; markers = rows; `alreadyComplete` counter ≥ that number; offsets sound; final validation; audits |
| S4 | recovery worker SIGKILL | `afterProcessing` of a successful redrive (`Completed`) | item `LEASED` to `recovery:crash-recovery` with the barrier's token, no completion; marker written; payment `RECONCILED`; aggregate snapshot **and every column of every financial row** taken; still `LEASED` after the kill | production recovery worker (lease 6 s) | `RECOVERED` with `ALREADY_COMPLETE` by `recovery:recovery-b`; history `ENROLLED → CLAIMED (crashed) → CLAIMED (successor) → RECOVERED`, one `RECOVERED`; the aggregate snapshot and the **row-level comparison** (`LedgerValidation.financialRows`: `row_to_json` of every row of `invoices`, `payments`, `payment_ingest`, `payment_ingest_conflicts`, `allocations`, `journal_transactions`, `journal_lines`, `reconciliation_exceptions` and `consumer_processed_events` of the tenant, sorted) **identical**; markers = rows; offsets sound; final validation; audits |
| S5 | broker stop and start, storage kept | the first third drained; the second third accepted and published while the worker **holds** the notifications of one invoice (releasable `duringRecord` barrier, before any processing); the last third accepted while the broker is down | the held notification is in Kafka at the barrier's coordinates, has **no marker**, and its partition's committed offset is **≤ its offset**; the container is not running; published did not grow while it was down; relay and worker stay alive | the same broker container started again; topic ids compared; offsets snapshotted; **then** the barrier released | the broker process really restarted (new `StartedAt`); topic ids unchanged; the held notification still unmarked and unacknowledged after the restart; offsets compared at **three snapshots** (before the stop, after the restart, at the end): each partition ≥ the previous snapshot with the same incarnation stamp, nothing claimed between snapshots; the held notification processed (`Completed`, from its first copy) and acknowledged; the work accepted during the downtime drained; the worker's final counters show `identityChanges`, `halted`, `unstampedOffsets` and `quarantined` all 0; every notification in Kafka; markers = rows; offsets sound; final validation; audits |
| S6 | PostgreSQL unreachable to the worker (proxy cut and refusal) | the worker owns its partitions; the outage starts before any notification exists; the relay (direct connection) then publishes every one | during the outage: **one and the same record** (coordinates parsed from the worker's `not processed (attempt n); not acknowledged` lines) failed more than its business budget + 1 times (the budgets are 2); refused connections; that record unmarked and its partition's committed offset ≤ its offset; **every committed offset still at its start**; 0 markers, 0 failure rows, 0 parked, 0 quarantined, 0 allocations; every payment `PENDING_EVALUATION`; worker alive | connectivity restored | drained; that record marked and acknowledged; markers = rows; 0 parked, 0 quarantined; any recorded failure category only `INFRASTRUCTURE`; worker counters `parked=0`, `quarantined=0`; offsets sound; final validation; audits |

## Measured recovery observations
S1 to S3 come from the second targeted run of `CrashRecoveryIT` on 2026-12-20. S4 to S6 come from the third targeted
run, the first after the review corrections; that run repeated S1 to S3 with the same results. The machine was an Apple M3 laptop
with Docker 29.8.0 and JDK 25. They are single observations, not benchmarks. They depend on the configured
leases, the session timeout and the machine.

| # | Observation |
|---|---|
| S1 | kill confirmed 6 ms after SIGKILL; leased rows reclaimed and published 7.93 s after the kill (lease 8 s); drained 7.97 s after the kill; 30 outbox rows, 30 markers, max 1 copy per notification |
| S2 | kill confirmed 12 ms; X at `ledger.invoice.v1` partition 5, offsets 0 and 3; drained 7.47 s after the kill |
| S3 | kill confirmed 13 ms; 8 records marked but unacknowledged, 8 redelivered as `AlreadyComplete`; the first redelivery came 28.8 s after the replacement started (the session timeout of the killed member is 30 s); drained 29.0 s after the kill |
| S4 | kill confirmed 3 ms; takeover and completion 5.95 s after the successor started (lease 6 s); 202 rows compared column by column, all identical (allocations 14, markers 26, invoices 10, journal lines 78, journal transactions 39, payment ingest 16, payments 15, reconciliation exceptions 4, ingest conflicts 0) |
| S5 | held notification `ledger.invoice.v1` partition 3 offset 6; when the broker stopped, 25 of 38 rows were published and 23 marked, so **2 published notifications were unfinished** (the held one and one buffered behind it). Committed offset of that partition: 6 before the stop, 6 after the restart, 8 at the end. Broker down 43.3 s (stop, 13 steps accepted without it, start, Admin answering); everything drained 0.81 s after the release; the held notification was delivered once, `Completed`; 0 duplicated notifications, 0 commit failures, 0 identity lookups failed. All 16 partitions had the same committed offsets before the stop and after the restart. The worker runs one record at a time (concurrency 1), so the held record also held back the other partitions' records |
| S6 | `ledger.invoice.v1` partition 5 offset 8 failed 4 times during the outage (budget 2), its partition's committed offset stayed at 8; 44 failed deliveries in all, 2 sockets cut, 13 connections refused, a 24.3 s outage; drained 2.80 s after restore; 0 failure rows (evidence writes need the database too) |

The first targeted run gave the same results for S1 to S3 and S6, within the same ranges. S4 and S5 failed in that
run on two **test** errors; no product defect was involved:
- S4 poisoned the payment that the workload also delivers a second time, so two notifications were parked.
- S5's readiness check expected three contract topics; there are two.

Both were corrected before the second run.

The review then required S4, S5 and S6 to be strengthened (rows above). Before the corrections, S5 had only shown
that work accepted during the downtime drained: in two runs everything published before the stop was already
processed. S6 had counted failures across partitions. S4 had compared aggregates only.

## Test-sensitivity checks
Each check temporarily broke one safeguard in production code, ran the targeted experiments, then restored the
file. Every restore was compared with `cmp` against a copy taken before the change, and `git diff 7f659b5` showed
no change to the file. The checks used only the experiments' disposable infrastructure.

| Mutation | Safeguard removed | Experiments run | Result |
|---|---|---|---|
| M1 | `ReconciliationConsumer`: a failed record is completed (acknowledged) instead of returned to the buffer by `failedInFlight` | S6 | **failed**: no record was retried more than its budget. Each failed record was acknowledged after one attempt, so the per-record wait timed out after 3 min |
| M2 | `NotificationProcessor`: the processed-marker short circuit (`processed.find … AlreadyComplete`) removed for invoices and payments | S2, S3 | **both failed**: S3, 8 redelivered records `Completed` instead of `AlreadyComplete`; S2, the duplicate was never `AlreadyComplete`, so the wait timed out after 1 min |
| M3 | `PartitionProgress.advanceTo`: the in-flight cap removed | S5 | **passed (not detected)**. Both callers of `advanceTo` already skip any partition that is not `idle()` (nothing buffered or in flight), so the cap is a second guard that no end-to-end experiment can isolate. It stays covered by the `PartitionProgress` unit tests |

M2 shows that the experiments detect a missing marker check. The failing assertions stop before the final financial
validation, so these runs do not show whether the database's unique keys would still have prevented a second
financial effect.

## Consequences
- The crash windows of ADR-0014, ADR-0015, ADR-0017 and ADR-0020 are now exercised with real process death, real
  lease expiry and a real group session timeout. Before, they were exercised with in-JVM exceptions.
- No defect was found. The business logic is unchanged, and V1 to V10 are unchanged.
- The worker test JVM starts its own broker for `CrashRecoveryIT`; that adds about 2 to 3 minutes to `verify`.

## Limitations
- **One broker, no replication.** S5 shows that the broker's log, topic ids and group offsets survive a restart with
  its storage kept. It does not show availability: while the broker is down nothing is published or consumed. It
  says nothing about losing the storage. A lost volume loses unconsumed notifications. The sweeper (ADR-0016)
  recovers their payments from PostgreSQL, but nothing here proves Kafka durability. No high-availability claim is
  made.
- **One physical machine.** Processes, containers and the "network" share one laptop, so one failure domain.
- **S5's timing**: a barrier makes one notification published-but-unfinished across the restart. The broker
  is stopped from outside, not at a chosen point inside the client. A consumer killed mid-commit across a broker
  restart is not produced.
- **S6 cuts the worker's connections only.** The relay used a direct connection, so that the notifications existed
  while the worker could not reach the database. A relay database outage is covered in-process by
  `OutboxRelayResilienceIT`. PostgreSQL itself is not restarted or crashed; a proxy is not a server crash.
- **Workload size**: 30 to 38 notifications per experiment. These are correctness experiments, not load tests.
  Recovery times are single observations, dominated by the configured leases (8 s, 6 s) and the 30 s session timeout.
- **One worker replica** (concurrency 1) owns every partition. Multi-replica takeover with real processes is still
  covered only by `AsynchronousPipelineIT`, by in-process ITs and by timing-dependent kills.
- `LedgerValidation` mirrors `FinancialValidation`'s rules in another module. If one changes, the other must follow.
  Accepted for now. **Future task**: move the order-independent rules into one shared test-support module used by
  both, in a later stage, not in 2F.
- S5 holds one invoice's records with one worker running one record at a time, so the hold pauses all processing
  while the broker is down. Several workers processing different partitions concurrently across a restart are not
  produced.
- S6 identifies the repeatedly failed record from the worker's log lines. The infrastructure category is never
  counted durably, so there is no database row to count.
- The sensitivity checks cover three safeguards, not every assertion. One of them (M3) could not be isolated.

## Verification
- `CrashRecoveryIT` (6 tests): passed in the second targeted run (135.9 s). The first run's two failures are
  described above. After the review corrections, it passed in the third targeted run (159.0 s).
- The first full build after the corrections failed on an existing 2E.1 test: `ParkedRecoveryIT` assumed a claim
  order that is decided by a random UUID. Only the test was fixed (see `docs/progress.md`, Stage 2F).
- Full `./mvnw -B clean verify`, LedgerSim and LedgerBench after the corrections: see `docs/progress.md`, Stage 2F.
