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
| `persistence` consumer ITs (`ConsumerProcessingIT`) | failsafe | Docker | Stage 2C.0: one notification's processing without Kafka: reconciliation with its marker in one transaction (injected crash rolls back both), redeliveries, duplicate business payments, two groups, invoice wake-up completion (incomplete rounds, a failing waiting payment, V7 refusing a premature marker), forged/cross-tenant/missing/conflicting notifications quarantined with raw bytes and no financial change, contract violations, concurrent copies and concurrent over-subscription, V7 guards and immutability, quarantine coordinate collisions failing closed (nullness included), fixed-template details for malformed records with NULs, control characters, invalid UTF-8 and credential-like strings with the raw bytes kept; V6→V7 upgrade (in `MigrationUpgradeIT`). `QuarantineDetailTest` (unit): the detail sanitizer |
| `worker` reconciliation tests (`ConsumerSettingsTest`; `ReconciliationWorkerIT`) | surefire; failsafe | JDK 25; Docker | Stage 2C.0: consumer bounds, manual acknowledgment settings, backoff, configuration redaction; on disposable PostgreSQL **and** Kafka: end to end through the relay, invoice wake-up not acknowledged while it fails, marker or quarantine write failures prevent acknowledgment (committed offsets checked through the Admin API), invalid/forged/cross-tenant/conflicting records quarantined and acknowledged, shuffled duplicated delivery over two tenants with exact order-independent results and invariant checks for the order-dependent residual, refusal of a V6 database, bounded shutdown, a collision at already-quarantined coordinates never acknowledged, a consumer thread killed by an injected `Error` reported as unhealthy and the supervisor stopping everything with status 2 |
| LedgerSim unit tests | `unittest` | Python 3.14 | generator, oracle, replay client and retry accounting |
| LedgerBench unit tests (`benchmarks/tests`) | `unittest` | Python 3.14 | open-loop scheduling, latency accounting, coordinated omission, shedding, deadlines, worker failure, backlog, guard negatives, verdicts, cleanup safety; no Docker |

```sh
export JAVA_HOME=$(/usr/libexec/java_home -v 25)
python3 -W error::ResourceWarning -m unittest discover -s ledgersim/tests   # 76 tests
python3 -W error::ResourceWarning -m unittest discover -s benchmarks/tests   # 47 tests, benchmark harness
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

## Benchmark harness

See `docs/benchmarking.md`. `BenchmarkVerification` (api tests) is the benchmark's Java correctness check; it is not part of `./mvnw verify`.

## Limitations

- The oracle encodes the documented rules; an error in the rules would be shared by truth and system.
- Keyed replay preserves per-scenario order only; arbitrary cross-delivery races are covered by the engine's own
  concurrency tests, not by LedgerSim.
- Only the 1,000 and 10,000 event datasets are replayed through the API; 100K and larger are 1H's benchmark work.
- The lossy-network tests inject faults at the HTTP layer. They do not crash the database or the API process.
- Stage 2C.0 worker tests do not kill the worker process between the database commit and the offset commit, nor
  restart the broker under it; redelivery is exercised through duplicates, rebalances and refused writes. The
  crash-window and multi-replica tests are Stage 2D/2E work.
- CI has not run remotely.
