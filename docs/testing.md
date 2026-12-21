# Testing

Synthetic data only. Everything here runs locally or in CI; none of it touches the live
`ledgerflow-postgres` volume (integration tests create their own Testcontainers PostgreSQL).

## Suites

| Suite | Runner | Needs | What it proves |
|---|---|---|---|
| `domain` unit tests (`*Test`) | surefire | JDK 25 | invariants of money, identifiers, journals, matching rules |
| `persistence` / `api` unit tests (`*Test`) | surefire | JDK 25 | failure classification, subprocess bounds |
| `*IT` integration tests | failsafe | JDK 25, **Docker** | schema, constraints, posting, ingestion, reconciliation, concurrency, REST API, audits |
| `LedgerSimFixtureIT` and `FinancialValidationIT` | failsafe | Docker, **python3** | dataset replay through the real API, retry recovery, independent validation |
| `events` unit tests (`*Test`) | surefire | JDK 25 | event codec and rejection reasons, golden vectors, partition keys, client settings, Compose/ADR drift, documented examples |
| `events` Kafka integration tests (`*IT`) | failsafe | Docker | disposable Kafka (Testcontainers `apache/kafka`): readiness, topic spec, publish/receive, routing, consumer groups, redelivery, invalid contracts, broker restart. No PostgreSQL |
| `persistence` outbox ITs (`OutboxIT`, `OutboxLeaseIT`, `OutboxPayloadIT`) | failsafe | Docker | Stage 2B: atomic notification creation and rollback, replays/races/conflicts, database guards, leases, stale tokens, publication-metadata constraints, the SQL wire encoder against the golden vectors, raw-SQL payload forgeries, V5→V6 upgrade (in `MigrationUpgradeIT`). No Kafka |
| `worker` unit tests (`PublisherSettingsTest`, `LogSafetyTest`) | surefire | JDK 25 | publisher and database bounds, backoff, producer settings, relay configuration, log redaction |
| `worker` relay ITs (`OutboxPublisherIT`, `OutboxRelayResilienceIT`) | failsafe | Docker | Stage 2B: disposable PostgreSQL **and** Kafka; publication, two publishers, broker unavailable, crash after claim, crash after acknowledgment, stale publisher, bounded shutdown, relay start; database timeouts, lock waits, a database that stops answering, cut connections, shutdown that must terminate or fail loudly, log safety |
| `persistence` consumer ITs (`ConsumerProcessingIT`) | failsafe | Docker | Stage 2C.0: one notification's processing without Kafka: reconciliation with its marker in one transaction (injected crash rolls back both), redeliveries, duplicate business payments, two groups, invoice wake-up completion (incomplete rounds, a failing waiting payment, V7 refusing a premature marker), forged/cross-tenant/missing/conflicting notifications quarantined with raw bytes and no financial change, contract violations, concurrent copies and concurrent over-subscription, V7 guards and immutability, quarantine coordinate collisions failing closed (nullness included), fixed-template details for malformed records with NULs, control characters, invalid UTF-8 and credential-like strings with the raw bytes kept; V6→V7 upgrade (in `MigrationUpgradeIT`). `QuarantineDetailTest` (unit): the detail sanitizer. Stage 2D.0: the same coordinates in three topic incarnations give three rows, null and reserved topic ids refused by `Delivery`, the repository and the database; V7→V8 upgrade keeping V7 evidence byte for byte with no invented topic id (in `MigrationUpgradeIT`) |
| `worker` reconciliation tests (`ConsumerSettingsTest`; `ReconciliationWorkerIT`) | surefire; failsafe | JDK 25; Docker | Stage 2C.0: consumer bounds, manual acknowledgment settings, backoff, configuration redaction; on disposable PostgreSQL **and** Kafka: end to end through the relay, invoice wake-up not acknowledged while it fails, marker or quarantine write failures prevent acknowledgment (committed offsets checked through the Admin API), invalid/forged/cross-tenant/conflicting records quarantined and acknowledged, shuffled duplicated delivery over two tenants with exact order-independent results and invariant checks for the order-dependent residual, refusal of a V6 or V7 database, bounded shutdown, an earlier incarnation's quarantine row at the same coordinates not blocking a new record, a collision at quarantined coordinates of the same incarnation never acknowledged, a consumer thread killed by an injected `Error` reported as unhealthy and the supervisor stopping everything with status 2 |
| Stage 2D.0 offset and identity tests (`ReconciliationConsumerTest`, `PartitionProgressTest`; `OffsetTrackingIT`, `OffsetStartIT`, `TopicRecreationIT`) | surefire; failsafe | JDK 25; Docker | ADR-0017. Unit, through Kafka's `MockConsumer` with a log that survives polls and injectable commit failures: failed commits retried on empty polls, a failing earlier record holding the commit at its offset, offset gaps skipped but never past a failed record, a log reset re-handled without a lower commit, revoked and lost ownership state never reaching the next ownership (no commit for a lost partition, retry counts restarting), no processing or commit without an established topic id, a recreation discovered after a quarantine re-read under the new id, a stale-stamped or unstamped committed offset not trusted (replay from the earliest retained offset), a partition of only skipped offsets reaching zero lag from its verified start, a same-incarnation regression halting the partition across a reassignment; committed offsets checked never to decrease in every test. On disposable PostgreSQL **and** Kafka: injected commit failures retried with no further record, a failing second record pinning the committed offset, transaction markers not holding progress back, a member dropped after `max.poll.interval.ms` (real `CommitFailedException` and `onPartitionsLost`) redelivering with no second effect, a revoked worker's records handed over and found complete, and, on brokers of their own, an ownership whose only offset is a real transaction marker reaching the end offset, unstamped and stale-stamped offsets replayed, a stamped offset beyond the end halting across a restart until an operator reset replays the partition, and a deleted and recreated topic whose invalid records get their own quarantine rows while a late commit stamped with the old incarnation is not trusted |
| Stage 2D.1 scheduler tests (`ConsumerSchedulingTest`, `PartitionProgressTest`, `ConsumerSettingsTest`; `SchedulerIT`) | surefire; failsafe | JDK 25; Docker | ADR-0018. Unit, through `MockLog` (a `MockConsumer` whose poll honours positions, pauses, `max.poll.records` and rotates partitions) with handler gates the test opens (uninterruptible, like a JDBC socket read), no sleeps for ordering: a blocked partition not stopping another while polling continues, a failing partition's backoff not delaying another, buffered and in-flight records never acknowledged although the position ran past them, memory and task high-water marks bounded with polls continuing while every partition is paused, one blocked partition buffering about one poll ahead, a completion from a revoked or lost ownership discarded (never committed, never advancing the next ownership, one in flight per partition across ownerships), a stop while a task is blocked bounded and committing only the handled prefix, an `Error` in a task crashing the loop, a partition assigned inside a poll while the consumer is at its buffer bound not fetched (and, with a client that ignores pauses, records over the bound sought back and fetched again, never kept, acknowledged or lost), a due commit retry that cannot be made yet not turning the loop into zero-timeout polls (the mock honours poll timeouts) and still retried without new records; watermark caps, per-partition backoff and the poll-gap bound of the settings. Each scheduler safeguard was removed once to confirm a test fails (ADR-0018 Verification). On disposable PostgreSQL **and** Kafka: a partition blocked in the database holding back neither others nor its own offset, a database call longer than `max.poll.interval.ms` (frozen TCP proxy) causing no rebalance, a revocation during in-flight work committing no stale offset with the late financial commit found complete by the next owner, and `close()` while blocked in the database bounded, thread-free and replayed exactly once; both ledger audits after each |
| Stage 2E.0 retry and parking tests (`FailureCategoryTest`, `ConsumerSchedulingTest`, `ReconciliationConsumerTest`; `ConsumerRetryParkingIT`, `ParkingIT`, `MigrationUpgradeIT`; LedgerBench `test_infra`) | surefire; failsafe; Python | JDK 25; Docker | ADR-0019. Unit: the failure classification (environment versus record versus processing, cause chains, SQLSTATE classes, verified versus unverified), budgets and their bounds; a `Parked` result acknowledged with the records after it proceeding, and re-verifying the topic incarnation before anything is committed past it. Without Kafka (`ConsumerRetryParkingIT`): retry exhaustion across restarts (a new processor per attempt), redelivery of a parked notification writing nothing, the sweep reconciling a parked payment with no marker and no second effect, a notification completed after failing never parked, infrastructure failures never parked, failed evidence and failed parking writes not acknowledged (then parked on redelivery), not-found counted durably then quarantined (neither infrastructure attempts nor an inflated in-memory count using its budget), a parked wake-up keeping its progress, parked and failed-but-unparked coordinate collisions for a valid replacement and for malformed, null and empty bytes (nothing processed or quarantined) with topic incarnations kept apart, a forged notification naming a processed event whose quarantine write fails staying unacknowledged (`VERIFICATION_FAILED`, never `AlreadyComplete` or parked), concurrent copies numbering contiguously and parking once, every V9 guard and immutability. With Kafka (`ParkingIT`, a test-only trigger refusing one payment): parked and the later records of the same partition reconciled and committed past, a rewind redelivering everything adding nothing, the count surviving a worker restart and a rebalance, a failing parking write blocking the partition until it succeeds, a V8 database refused. V8→V9 upgrade changing no row and inventing no history. LedgerBench: the runtime role's forbidden privileges include every append-only consumer table (V9 included), refused when reported, probe generated only from a checked list. Each review correction reverted once to confirm its test fails (ADR-0019 Verification). Both ledger audits after each IT |
| Stage 2C.1 processing-mode tests (`ProcessingModeTest`; `AsynchronousProcessingIT`, `RecoverySweepIT`) | surefire; failsafe | JDK 25; Docker | strict mode parsing and the refused combination; DEFERRED issuance and intake with unchanged replays, duplicates and conflicts; the Kafka-free sweep core: tenant fairness and rotation, failures that cannot starve later payments, structured and redacted failure reports, notifications marked published but lost recovered with the outbox byte-identical and resting payments untouched, 4 sweeper threads racing 4 Kafka-path processors over one invoice (allocated exactly once) |
| `worker` sweeper tests (`SweeperSettingsTest`; `RecoverySweeperIT`) | surefire; failsafe | JDK 25; Docker | schedule bounds and environment configuration (no Kafka setting, password never printed); the scheduled sweeper with **no Kafka**: draining, idle cadence (no busy loop), skipping while another sweeper holds the advisory lock, whole-pass backoff while a privilege is revoked, a locked payment reported (SQLSTATE 57014) while the others reconcile, bounded close while blocked in the database, unhealthy exit 2, refusal without the schema |
| `api` asynchronous tests (`AsynchronousApiIT`, `ProcessingModeStartupIT`) | failsafe | Docker | DEFERRED over HTTP with unchanged status codes, idempotency outcomes, status URLs, conflict evidence, money above 2^53 and post-commit lookup failure; startup refused for `asynchronous` + `none` and unknown values before the context refreshes: with the unreachable sentinel and Flyway off (a control shows valid combinations start), and on a fresh disposable database with **Flyway enabled**, which still has no table after four refusals while a valid configuration migrates it to V7 |
| Database isolation guard (`DisposableDatabasesTest`; `DatabaseIsolationIT`) | surefire (persistence); failsafe (api) | none; Docker | allow-list rules (unregistered port, the compose port, no port, several hosts, non-loopback, credentials in the authority, wrong scheme, missing URL, the sentinel with Flyway on, forwarders, password redaction); real Spring startups refused before any connection for an overridden runtime URL, an overridden Flyway URL, a missing URL and the sentinel with Flyway on |
| Stage 2E.1 recovery tests (`RecoverySettingsTest`; `ParkedRecoveryIT`, `RecoveryWorkerIT`, `MigrationUpgradeIT`, `RuntimeRoleIT`; LedgerBench `test_infra`) | surefire; failsafe; Python | JDK 25; Docker | ADR-0020. Unit: recovery and worker bounds, item backoff (capped, no overflow), environment configuration without the password, the operator command's strict URL check (loopback spellings, malformed authorities, encoded and routing overrides, a parameter allowlist) and argument validation (a required `--round`). Without Kafka (`ParkedRecoveryIT`): recovery from the stored bytes with V9 evidence byte-identical; a parked wake-up recovered; a persistent business failure retried then `MANUAL_REVIEW`, redriven into a second round and recovered with the full history; infrastructure failures (including a revoked privilege) never using the budget; rejections (flipped bytes, a forged hash, a wrong verified id) writing nothing and quarantining nothing; 8 concurrent claimers each item once; an expired lease reclaimed with the stale token fenced out; a crash after claim, and a crash after the financial commit before completion (then `ALREADY_COMPLETE`, identical financial snapshot); a failed completion write (`UNCERTAIN`, then `ALREADY_COMPLETE`); a slow first item whose lease another worker takes over, with the slow worker starting no processing and never claiming the second item; races of two recovery passes, the sweeper and the Kafka-path processor; Kafka first and sweeper first; every V10 database guard; redrives applied at most once per round (repeated, raced by six operators, and a delayed duplicate after the next round was exhausted, all `STALE` with no history row). As a process (`RecoveryWorkerIT`): recovery on its own, two instances sharing work with no double attempt, manual review and the operator command's list/show/redrive end to end, a worker stopped mid-claim and its lease taken over, a pass failing as a whole then recovering, an unsolicited interrupt making the supervisor exit 2 while a requested stop exits 0, a V9 database refused. V9→V10 upgrade changing no V7-V9 or financial row and inventing no recovery state, then enrolling and recovering an old parked notification. Exact runtime grants. LedgerBench: V10 privileges forbidden and V10 triggers required. Both ledger audits after each IT |
| `AsynchronousPipelineIT` (api) | failsafe | Docker, **python3**, the packaged worker jar | Stage 2C.1 end to end: the real API (asynchronous) plus relay, worker and sweeper as separate processes; a 1500-event LedgerSim replay accepted while no broker exists (and the relay refuses to start); relay and worker SIGKILLed mid-run; convergence checked by `verify --check async`, `validateFinalOrderIndependent` and both audits; a second full replay with no effect; notifications deleted from Kafka after publication recovered by the sweeper; sweeper-then-worker (`UNCHANGED` markers) and simultaneous races; a locked payment that does not starve the others |
| Stage 2F crash-recovery experiments (`CrashRecoveryIT`) | failsafe | Docker | ADR-0021, runbook `crash-recovery.md`. The relay, the reconciliation worker and the recovery worker run as **separate JVMs**. Test-only entry points (`CrashRelayMain`, `CrashWorkerMain`, `CrashRecoveryWorkerMain`, test sources only) use the existing fault hooks to park each one at an exact crash window behind a barrier file, and the test then SIGKILLs it and confirms the death (exit 137, no live pid). Experiments: relay after claim and before send (leases expire, reclaimed, `attempts=2`); relay after the Kafka ack and before the mark (two byte-identical copies, the second `AlreadyComplete`, one marker); worker after the database commit and before the offset commit (offsets still at the group's start after the kill, every marked record redelivered as `AlreadyComplete`); recovery worker after the redrive and before `RECOVERED` (lease takeover, `ALREADY_COMPLETE`, every column of every financial row and marker of the tenant identical); the broker restarted with its storage kept while a releasable barrier holds one published notification unprocessed and unacknowledged (topic ids unchanged, offsets compared at three snapshots, the held notification and the work accepted during the downtime drained, no identity change); PostgreSQL unreachable for the worker through a TCP proxy (one and the same record failing more often than its business budget, unacknowledged, neither parked nor quarantined; every offset at its start; then drained). Test-sensitivity checks (ADR-0021): removing the failure path's acknowledgment safeguard fails S6, removing the processed-marker check fails S2 and S3. Each experiment ends with offset stamps and coverage checked, an order-independent final validation (`LedgerValidation`) and both ledger audits |
| Stage 2G replica experiments (`ReplicaScalingIT`) | failsafe | Docker | ADR-0022, runbook `replica-scaling.md`. 1, 2, 3 and 4 **independent worker JVMs** in one consumer group, each on a fresh disposable database with the same seeded multi-tenant workload (hot invoices, out-of-order payments, repeated business payments, duplicate Kafka deliveries injected into their own and into another partition). The broker's group description, each worker's own `assigned` line, per-replica delivery logs and counters, and PostgreSQL are compared: every replica owns partitions and completes work, every notification is completed once, offsets and markers converge, `LedgerValidation` per tenant and both audits are clean, and the five runs share one order-independent fingerprint. One replica is parked at its first offset commit and killed while work arrives: the survivors own its partitions (about the 30 s session timeout later), its completed work returns as `AlreadyComplete`, a replacement is assigned and completes work. A ninth consumer on two 8-partition topics is idle. Test-sensitivity check M4 (processed-marker short circuit removed) fails `twoReplicas`. Observations only; no throughput or scaling claim (Stage 2H) |
| LedgerSim unit tests | `unittest` | Python 3.14 | generator, oracle, replay client and retry accounting; asynchronous classification and the `async` check, whose order-independence claims are tested against the oracle over every permutation of a delivery set |
| LedgerBench unit tests (`benchmarks/tests`) | `unittest` | Python 3.14 | open-loop scheduling, latency accounting, coordinated omission, shedding, deadlines, worker failure, backlog, guard negatives, verdicts, cleanup safety; 2H.0 (`test_distributed`, ADR-0023): isolation of every child process (live names, ports, groups, inherited variables, each missing variable), the disposable broker and its fail-closed cleanup, leftover-JVM detection, committed-state maths, every distributed verdict rule (parking, quarantine, coverage, lag, sweeper audit, components, steady state, host conditions, sleep), pairing, the drain rule and whole-system resource totals; no Docker |
| Stage 2H.0 lag monitor (`ConsumerLagMonitorTest`; `ConsumerLagMonitorIT`) | surefire; failsafe | JDK 25; Docker | ADR-0023. The read-only consumer-lag observer used by LedgerBench: JSON output and escaping, required configuration (no live default), exact lag against a real broker with the group's committed offsets and membership unchanged, the topic's real id and committed stamps classified with the consumer's own parser (`CommitStamps`: current, other incarnation, unstamped, halted), empty partitions, Kafka's base64 id differing from the stamp form, and an unreachable broker reported as an error line |

```sh
export JAVA_HOME=$(/usr/libexec/java_home -v 25)
python3 -W error::ResourceWarning -m unittest discover -s ledgersim/tests   # 85 tests
python3 -W error::ResourceWarning -m unittest discover -s benchmarks/tests   # 106 tests, benchmark harness
./mvnw -B clean verify                                                      # needs Docker and python3
./mvnw test                                                                 # unit tests only
```

`./mvnw verify` **fails** (it does not skip) when `python3` is missing:
`LedgerSimFixtureIT` is the only test that runs the Python generator, the oracle and the replay client against
the real system, and a skipped check would look like a pass. Pass `-Dledgerflow.python.expected=3.14` to also
require the interpreter version (CI does).

## CI

`.github/workflows/ci.yml`: job `ledgersim-python` (unit tests, fast) and job `maven` (`clean verify`, Docker
available on `ubuntu-latest`). Temurin 25 and Python 3.14 are set in the workflow `env`, and each job checks the
interpreter itself. Surefire/failsafe reports and the Python log are uploaded as artifacts even on failure
(14 days). Test forks are killed after 30 minutes. **Configured but never executed remotely: there is no
remote.** The expected first-run risks are runner details (for example the exact Python 3.14 patch release).

## Test infrastructure

- **Mockito agent.** Mockito's inline mock maker needs a Java agent. The `api` module (the only user) resolves
  the mockito-core jar with `maven-dependency-plugin:properties` and passes `-javaagent:` to surefire and
  failsafe, plus `-Xshare:off` (the JVM otherwise prints a class-data-sharing notice whenever such an agent is
  present). The self-attach and "dynamic loading of agents" warnings are gone from the build log; no flag that
  merely hides them is used.
- **Disposable databases.** One PostgreSQL container per test JVM (removed by Ryuk). Tests isolate with fresh
  tenants. Tests that must tamper or audit the whole database use `ScratchDatabase`, dropped in `@AfterEach` or
  try-with-resources; a constructor that fails part-way now drops its own database. Sensitivity tests in the
  shared database tamper only inside a transaction that is always rolled back.
- **Timeouts.** Every cross-thread wait in the concurrency tests is bounded (`await`/`get` with a limit), the
  Python subprocesses run under `BoundedProcess` (killed with their descendants), and surefire/failsafe kill a
  hung fork after 30 minutes.
- **Determinism review.**
  - Fixed: `aLockTimeoutIsRetriedWithinTheBound` kept a lock for a fixed 7 s and relied on timing. The holder now
    releases when the retry starts (a fault-hook event), so a slow machine cannot change the ordering. Its
    assertions are unchanged and one is added (exactly two attempts).
  - Fixed: the grandchild-kill test slept 500 ms and then looked; it now polls, bounded.
  - Accepted: `assertBlocked` (750 ms) shows that a transaction is waiting for a lock. A pause cannot prove a
    negative, so on a slow machine it can only let a defect pass, never fail a correct implementation. The
    interleavings themselves are made deterministic by fault hooks, not by sleeping.
  - Racing tests use a barrier so threads start together; their assertions are on final state, not on who won.
  - Stage 2B: publisher crashes are `PublisherFaults` hooks (throw = crash at that point, block = pause until the other
    publisher has acted); lease expiry is awaited as a database condition (`now() > lease_expires_at`, polled, bounded),
    never a fixed sleep. Kafka assertions read each partition up to its end offset, so "exactly N copies" needs no quiet
    period. One `OutboxLeaseIT` test stages `next_attempt_at = now()` as the superuser (triggers off) to avoid a
    10-minute wait; everything else goes through the lifecycle trigger.
  - Stage 2C.0: database failures for the worker are real PostgreSQL errors, not mocks: the test's superuser revokes
    one privilege (marker INSERT, quarantine INSERT, payments UPDATE) in the test's own database and restores the grant
    list with `ledgerflow_apply_runtime_grants()`. "Not acknowledged" is read from the group's committed offsets
    (Kafka Admin API), "acknowledged" by waiting until they reach the topics' end offsets. Each worker test uses a new
    consumer group whose offsets are first set to the current end of every partition, so it reads only its own
    records. The shuffled-delivery test uses fixed seeds (20261219, 42) for creation and publication order; thread
    interleaving inside the worker still varies, which is why the order-dependent residual is checked by invariant.
    Thread death is injected through `ReconciliationConsumer.Faults` (a package-private hook run before each record,
    outside the per-record handling): the first consumer to see a record throws an `Error`, whichever it is, so the
    test does not depend on partition assignment.
  - Database faults for the relay come from a row lock held by the test's own session, or from `TcpProxy`, a loopback
    proxy in front of the test PostgreSQL that can *freeze* (stop forwarding, connections stay open) or *cut* (close
    every connection). Waits are conditions (the proxy holds bytes; `pg_stat_activity` shows a lock wait), not sleeps.
    No container is paused or stopped.

## Replay retry accounting

See `ledgersim/README.md` ("Retries and recovery accounting") and ADR-0011. In short: every delivery is
`first_attempt_success`, `expected_conflict`, `recovered_by_idempotent_retry`, `mismatch` or `genuine_failure`;
a recovery is never a second financial effect. Recovered deliveries are labelled `confirmed_replay`,
`success_after_retry` (commit timing not established), `expected_rejection_after_retry`, `mismatch_after_retry` or
`unknown_outcome`; no label claims a first commit.

Tests:
- Python (`RetryAccountingTest`, stand-in server that can lose a response after committing, answer 503s, and
  drop requests): a lost response after acceptance for one payment of every reconciliation outcome and for an
  invoice (`confirmed_replay`); temporary 503s; an expected conflict hit by a fault; retry exhaustion by 503 and by lost responses;
  zero retries; keyed concurrency; and the narrowness of the replay allowance (`classify`).
- Real system (`LedgerSimFixtureIT`, through `FaultInjectingProxy`): a 1,000-event replay with a dropped response
  every 13th POST and a 503 every 13th (offset), then dashboards, both audits and `FinancialValidation` against
  the truth; and a replay whose retries are exhausted after the first attempt really committed: the client reports
  a failure with `unknown_outcome`, yet the ledger equals the truth, and an identical resubmission afterwards is a
  replay that changes nothing.

## Final financial validation

Three independent opinions, none of which trusts the application's own derived data:
1. `LedgerAudit` (structural, whole database) and `BusinessPostingAudit` (per tenant): journals, receipts,
   allocations, counters, balances, tenant links, recomputed from raw rows.
2. LedgerSim's oracle: every response and every dashboard figure compared with `truth.json`.
3. `FinancialValidation` (test code in `api/src/test`): the ledger compared with the dataset, and a second, raw
   SQL recomputation of the invariants.

`FinancialValidation` has two modes.

- **`validateInFlight`**: holds at every committed instant; may run under load, with no dataset. It compares the
  ledger with the business records persisted *right now*: journals per kind equal the current invoices, payments
  and allocations; accepted deliveries equal payments; account balances equal the sums of the current records
  (CASH = payments, REVENUE = invoices, AR = invoices − allocations, UNAPPLIED = payments − allocations); trial
  balance; counters equal allocation rows; no over-allocation; no cross-tenant link; states explainable. It never
  requires final counts, totals or a state distribution. `PENDING_EVALUATION` is allowed (a payment is evaluated
  by a transaction after the one that stores it), and an `AWAITING_INVOICE` payment whose invoice has just
  committed is allowed (its wake-up is a later transaction).
- **`validateFinal`**: the in-flight checks, plus every figure of the dataset, and the strict state rules:
  no `PENDING_EVALUATION`, no `AWAITING_INVOICE` whose invoice exists.

| Requirement | Check | Mode |
|---|---|---|
| No missing or duplicate financial effect | journals per kind = persisted records; no operation key used twice; `BusinessPostingAudit` per-record checks; database unique keys | in-flight |
| | journal counts, stored deliveries by status and payment counts = the dataset | final |
| No cross-tenant allocations | allocations joined to invoices and payments by id only, both directions; journal lines vs their journal; `LedgerAudit` | in-flight |
| No over-allocation or counter drift | counters recomputed from allocation rows; bounds | in-flight |
| Every accepted event accounted for | accepted deliveries = payments (in-flight); new deliveries counted from `expected.jsonl` = stored `payment_ingest` rows by status, payments, receipts, and the oracle's counts; no unresolved row (final) | both |
| Pending payments explainable | `AWAITING_INVOICE`: a reference, nothing allocated, fully unapplied; `NEEDS_REVIEW`: an open review item; `RECONCILED`: fully applied with an allocation | in-flight |
| | `AWAITING_INVOICE`: its invoice does not exist; `PENDING_EVALUATION` = 0; state counts = the dataset | final |
| Aggregate balances exact | balances = sums of persisted records, trial balance (in-flight); balances and sums = the oracle's totals, exact `numeric` (final) | both |
| Replays do not alter totals | per-tenant snapshot (row counts, per-account debit and credit totals, counters) before and after replaying a whole dataset again and after lossy-network recovery | compare two drained snapshots |

"Drained" means: every delivery has been answered or has failed definitively, no post-commit reconciliation or
wake-up is outstanding, and nothing else writes to the tenant. Everything that needs the dataset (every `final`
row) also needs the tenants to have started empty and to have received that dataset only.

`FinancialValidationIT` shows that these checks can fail. A superuser (triggers off, and where the database
itself refuses a defect, the CHECK constraint dropped) introduces each of 12 defects and a cross-tenant link in a
rolled-back transaction: a drifting or over-allocated invoice, a drifting payment counter, a missing allocation, a
missing allocation journal, an unstored accepted event, a balance and a trial balance off by one, a payment stuck
pending, an awaiting payment whose invoice exists, a review state without an open item, and a reconciled payment
with a residual. Each is reported by the final validation, and every defect that is a real integrity problem is also reported in
flight; the two transient states (stuck pending evaluation, an awaiting payment whose invoice exists) are not
defects in flight. `anIncompleteButStructurallyCorrectWorkloadPassesInFlightAndFailsFinalValidation` shows a
correct but incomplete ledger passing in flight and failing final validation, then passing it once the rest of the
dataset arrives.

### Asynchronous processing (Stage 2C.1)

Under asynchronous processing the dataset fixes the delivery order but not the order in which the worker and the
sweeper reconcile payments. **`validateFinalOrderIndependent`** therefore compares everything that every
reconciliation order produces exactly:

- every count, total and balance of the dataset, and the stored deliveries;
- each invoice's allocated amount, `min(amount, Σ new accepted payments naming it)`, computed by
  `expectedAllocatedByInvoice` from the raw deliveries and cross-checked against the oracle's total;
- AWAITING_INVOICE exactly, and no PENDING_EVALUATION.

What legitimately depends on the order (which payment of an over-paid invoice keeps the residual) is checked by its
exact sum (RECONCILED + NEEDS_REVIEW) and by properties every order has:

- paid invoices ≤ allocations ≤ settled payments, and at most one allocation per payment;
- no allocation to an invoice the payment does not name;
- no residual left while the named invoice is outstanding;
- an open OVERPAYMENT item for every residual against an invoice.

`FinancialValidationIT` shows it passes a correct ledger and reports every introduced defect, a wrong per-invoice
expectation and an under-applied payment. LedgerSim's `verify --check async` is the same split for the dashboard. The
Python tests show, with the oracle, that every permutation of a delivery set agrees on what it compares exactly, while
the sequential figures differ. "Drained" additionally requires every outbox row PUBLISHED, exactly one processed-event marker per row for
the worker's group (or the notification deliberately lost), and no AWAITING_INVOICE payment whose invoice exists. That
is one marker and one financial effect per event, not one Kafka delivery: the worker is killed with uncommitted
offsets, so its successor may receive notifications again, and those redeliveries must add nothing.

**Database isolation (Stage 2C.1 review correction).** No test may reach a database it did not create.
`dev.ledgerflow.testsupport.DisposableDatabases` (persistence test-jar, used by persistence, worker and api tests) is
an allow-list. It accepts a JDBC URL only if the URL names a running Testcontainers PostgreSQL that the test JVM
registered: loopback host, exact mapped port, one host, explicit port. Anything else is refused before a connection
is opened, including a missing URL. Where it is enforced:

- every api application context (`DatabaseIsolationInitializer`, test `META-INF/spring.factories`), on the
  *effective* `spring.datasource.url` / `spring.flyway.url` after every property source;
- `ServiceProcess`, before a relay, worker or sweeper subprocess is launched;
- the persistence, worker and migration-upgrade helpers that build JDBC URLs.

A test that wants no database uses `DisposableDatabases.UNREACHABLE_URL`, which is refused unless Flyway is disabled.
`DisposableDatabasesTest` (unit) and `DatabaseIsolationIT` (real Spring startups) are the regression tests: a URL
overridden by a higher-precedence source (the 2C.1 incident), an overridden Flyway URL, a missing URL, and the
sentinel with Flyway on. In every case the context fails before any connection attempt. Removing the initializer
makes all four `DatabaseIsolationIT` tests fail. `BenchmarkVerification` is outside the guard on purpose: it is an operator tool run by hand against the
benchmark database (`docs/benchmarking.md`), not a test, and is not part of `./mvnw verify`.

## Benchmark harness

See `docs/benchmarking.md`. `BenchmarkVerification` (api tests) is the benchmark's Java correctness check; it is not part of `./mvnw verify`.

## Limitations

- **Port collision with the live database (known, deferred).** `ledgerflow-postgres` listens on 127.0.0.1:55432,
  inside Docker's ephemeral host-port range. On 2026-12-20 Docker gave that port to Testcontainers' Ryuk reaper, so
  Ryuk's handshake reached PostgreSQL. All API integration tests then failed at container setup ("Can not connect to
  Ryuk at localhost:55432"). PostgreSQL rejected every such connection before authentication: no session, read or
  write. Re-running the build is enough. The live port stays unchanged until the Stage 3 portable-deployment work
  (configurable host ports, ADR-0023 Limitations).
- The oracle encodes the documented rules; an error in the rules would be shared by truth and system.
- Keyed replay preserves per-scenario order only; arbitrary cross-delivery races are covered by the engine's own
  concurrency tests, not by LedgerSim.
- Only the 1,000 and 10,000 event datasets are replayed through the API; 100K and larger are 1H's benchmark work.
- The lossy-network tests inject faults at the HTTP layer. They do not crash the database or the API process.
- Stage 2C.0 worker tests do not kill the worker process between the database commit and the offset commit, nor
  restart the broker under it; redelivery is exercised through duplicates, rebalances and refused writes. Stage
  2D.0 adds failed offset commits (injected before `commitSync`), a member dropped from its group after its
  database commit (a real poll-interval expiry) and a revoked worker, but still no process kill or broker restart.
  Topic recreation is tested with the workers stopped plus a stale stamped offset; a recreation *during* an
  assignment is covered only by the unit tests (`MockConsumer`), because its timing on a real broker is not
  controllable. A real log truncation is not produced either: the halt is tested with a committed offset set beyond
  the end of the log and, mid-ownership, through `MockConsumer`. Stage 2F (`CrashRecoveryIT`, ADR-0021) adds real
  process kills at each crash window, a broker restart with its storage kept and a database outage for the worker.
  It runs one worker replica and one broker with no replication. A lost broker volume and a PostgreSQL server crash
  are not produced. Stage 2G (`ReplicaScalingIT`, ADR-0022) adds 1 to 4 independent worker processes in one group and
  the takeover of a killed replica's partitions by real processes, at one crash window (the first offset commit); a kill
  during a rebalance, of two replicas at once or of the broker is not produced, and a simultaneous overlap of two
  replicas on one misrouted notification is allowed by the assertions but was not observed.
- CI has not run remotely.
