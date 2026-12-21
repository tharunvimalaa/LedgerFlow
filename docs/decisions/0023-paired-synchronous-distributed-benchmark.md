# ADR-0023: LedgerBench measures the distributed system as a second system under test, paired with the synchronous one

Date: 2026-12-20, revised 2026-12-21 · Status: accepted (Stage 2H.0, approved at review on 2026-12-21 after the review corrections)

## Context
Stage 1H built LedgerBench, an open-loop, standard-library Python harness with one system under test: the V1
synchronous API (HTTP, then JDBC transactions, then PostgreSQL). 1H.1 measured it at commit `7168d8d` (schema V5):
200 and 250 events/s sustained, with a startup transient (sequential scans in the V2 allocation-total triggers until
the first autoanalyze of `allocations`, 84 to 98 s after the first arrival) inside every measurement window
(`docs/benchmark-report-1h1.md`).

Stage 2 built the distributed variant: the asynchronous API records the business fact and an outbox row and answers
`DEFERRED`. An outbox relay publishes to Kafka (2 topics, 8 partitions each). Reconciliation workers in one consumer
group do the matching and write one processed-event marker per notification. A periodic sweeper and a
parked-notification recovery worker cover the failure paths (ADR-0011 to ADR-0022). 2H compares the two. 2H.0 builds
and verifies the comparison; 2H.1 runs it.

Four things make that comparison hard to do fairly:
1. **Acknowledgement is not completion.** The asynchronous API acknowledges before reconciliation. HTTP throughput and
   latency therefore say nothing about financial completion, and must not be compared with the synchronous figures
   as if they did.
2. **More processes.** The distributed system runs a broker, a relay and N workers. Counting only the API or the
   database would treat them as free.
3. **A sweeper can mask incomplete Kafka processing.** The sweeper reconciles any pending payment it finds, with no
   age threshold. Running it during a trial would race the workers. After a trial, it would repair a backlog the
   workers left, and the financial checks would pass.
4. **Timestamps are transaction start times.** `created_at`, `published_at` and `processed_at` are `now()`. Any
   latency built from them is a proxy, not a commit time.

## Decision

### 1. One harness, two systems
`DistributedSystem` (`benchmarks/ledgerbench/systems.py`) implements the existing `SystemUnderTest` interface next to
the unchanged `SyncSystem`. Both systems share the same generator, scheduled-arrival latency, delivery accounting,
resource sampler, verification, verdict and cleanup. `--system sync` is the default, and the 1H command lines work
unchanged.

Per trial, the distributed system starts:
- a disposable PostgreSQL;
- a disposable single-node KRaft broker (`kafkabroker.py`), with the topic layout of `infra/compose.yaml`
  (`kafka-init`), verified after creation;
- the API in `asynchronous` processing mode with `outbox` notifications;
- the production outbox relay;
- N production reconciliation worker processes (`--replicas`, default 1), in a new consumer group
  `ledgerflow.bench.<run-id>`.

It waits until the group is stable, meaning all 16 partitions are owned, disjointly, by at least `min(N, 8)`
consumers, unchanged for 2 s. Only then does the load start.

Both jars are built from the same working tree in one Maven invocation, and their SHA-256s are recorded. A trial runs
its own private copies of the jars.

### 2. Isolation, fail closed
Every trial resource is new and named for the trial: containers and volumes `ledgerflow-bench-<run-id>[-kafka]`,
labelled `ledgerflow.bench.run=<run-id>`, plus the consumer group and the subprocesses. Before anything is created,
`isolation.py` enforces:
- **Names.** A name must start with `ledgerflow-bench-`, and the live names are refused (`ledgerflow-postgres`,
  `ledgerflow-pgdata`, `ledgerflow-kafka`, `ledgerflow-kafkadata`). An existing resource with the trial's name is
  refused, never reused.
- **Ports.** Only free loopback ports are used. 55432 and 59092 are refused.
- **Environment.** Each JVM's environment is built from scratch: inherited `LEDGERFLOW_*`, `SPRING_*`, `KAFKA_*`,
  `PG*` and `JAVA_TOOL_OPTIONS`-style variables are dropped. Every variable a component would otherwise default to the
  live database, broker or group must be set. `require_disposable_env` checks the exact database URL and broker
  address of this trial and the trial's own group. Any mismatch raises before the process is launched; the API's log
  file is opened only after this check.
- **Cleanup.** The cleanup removes a container or volume only if its label carries this run id. A volume with
  another label is reported as still present, and the result is invalid. Every process is stopped by process group
  (SIGTERM, then SIGKILL) and verified gone. Cleanup failure is a verdict reason, and makes the result invalid and
  unpublishable.
- **Leftovers.** `ledgerbench resources` and `cleanup` also list and stop leftover JVMs, but only those running a
  trial's private jar copy (`benchmarks/out/<run-id>/ledgerflow-{api,worker}.jar`).

### 3. Same revision, same schema; 1H.1 is historical
A headline pair runs both systems from one clean commit, on V10, with one dataset (identical workload hash and file
checksums). `ledgerbench pair` refuses a pair in which anything other than the architecture differs, and refuses a
pair in which any compared field is missing or null in either result (a missing field never counts as a match). It
compares the commit, both jars, the Java, Python and harness versions, the dataset, every generator bound including
max shed, backoff and the load deadline, the drain timeout, the API JVM and pool, the database limits as requested and
as applied, the database image id, Docker's CPUs, memory, version and architecture, the sampling intervals, the
protocol flags and the pair key. Both trials must also be valid `benchmark` runs from a clean tree with verified
cleanup. The
1H.1 results (commit `7168d8d`, V5, 60 s warm-up inside the transient) stay a separate historical reference. They are
never one side of a 2H comparison.

### 4. What is measured, and what each number means
| Measure | Source | Label |
| --- | --- | --- |
| Offered and acknowledged HTTP throughput; p50/p95/p99 from send and from scheduled arrival | the generator, as 1H | acknowledgement, not completion, for `distributed` |
| Unique durable financial effects committed per second (invoices + payments + allocations), and each of the three separately | `progress.py`: one SQL snapshot per second, the same statement for both systems; window counts interpolated, with lower and upper bounds from the bracketing samples | observed committed state, not commit timestamps |
| The observer itself: samples in the window and coverage, gaps, boundary brackets, round trip, database-side time, busy fraction, errors | `progress.observer_summary`; `server_ms` measured inside the snapshot statement (statement start to after the materialized snapshot) | the observer's own latency and cost, the same for both systems |
| Notifications accepted (outbox rows) and completed (markers of the trial's group) per second; end-to-end backlog (outbox − markers), its stability, and Little's-law mean completion delay | the same snapshot | observed committed state; the delay is a mean, not a percentile |
| Outbox backlog (unpublished) and publication delay | snapshot; `published_at − created_at` | the delay is a start-time proxy |
| Kafka consumer lag, its growth over the window, final per-partition state | `ConsumerLagMonitor` (worker module, `ops`): a read-only admin client reading, every 2 s, each topic's current id, each partition's log start and read-committed log end, and the group's committed offsets with their metadata. The stamp is parsed with the consumer's own parser (through `CommitStamps`) as current, other incarnation or unstamped, plus whether it carries the halt marker | exact offsets and stamps at each sample |
| Reconciliation completion latency | `processed_at − created_at` per notification type, for the window's cohort and outside it | start-time proxy, labelled |
| Total time to drain | last arrival until outbox, markers, pending evaluations and the active transactions are all clear, and a lag sample taken after that passes the per-partition rule (section 8) | measured |
| CPU and memory | `ps` for every JVM, `docker stats` for every container; `sut_cpu_cores` / `sut_memory_bytes` total per sample, only when every component was measured | whole system under test |
| Database connections, WAL, block I/O | snapshot (`pg_stat_activity`); engine counters (1H); `docker stats` | as 1H |

The observers (the lag monitor JVM, the `psql` snapshots and the generator) are recorded separately and not charged
to the system.

### 5. Asynchronous correctness
`BenchmarkVerification` gains an asynchronous mode (`-Dledgerflow.bench.processing=asynchronous`). In that mode:
- the order-dependent per-invoice expectations are replaced by `validateFinalOrderIndependent`, in which exact sums
  and bounds replace exact allocation sequences;
- both ledger audits run as in 1H;
- the dashboards are checked with LedgerSim's `async` check;
- a new `distributed` block requires notification coverage: one outbox row per expected notification
  (invoices + processed + duplicate payment deliveries), every row published, exactly one marker of the trial's group
  per row and none without a row, no marker of another group, no pending evaluation and no payment awaiting an
  existing invoice.

Non-ordinary outcomes are kept apart in `distributed.classification`:
- **Intentional duplicates:** duplicate payment deliveries, recorded event-id conflicts, Kafka records beyond one per
  notification, deliveries found already complete, and `UNCHANGED` markers. These are expected under at-least-once
  delivery and create no second effect.
- **Legitimate exceptions:** open review items by reason, and payments awaiting an invoice. The ground truth
  predicts them.
- **Quarantine and parking:** expected 0.
- **Retries:** failed records and retry attempts.

Any parking or quarantine invalidates an ordinary trial. The drain stops as soon as either appears.

### 6. The sweeper and the recovery worker
- **Sweeper, `audit` role** (the default; the only role allowed for `--kind benchmark`). No sweeper runs during the
  load or the drain. After a successful drain, with the relay and workers stopped, the production sweeper runs for
  at least 2 passes (300 ms interval) and must examine nothing. A sweep that finds work means Kafka processing was
  incomplete, and the trial is invalid. An undrained trial skips the audit, so nothing is repaired before verification.
- **Coverage.** Markers are written only by the workers' Kafka path (the sweeper writes none), so marker coverage
  separately proves that every notification was processed through Kafka.
- **`concurrent` role** runs the production composition (sweeper beside the workers) for exploratory trials only,
  and the result is never `sustained`.
- **Recovery worker.** It is not run (`--recovery-worker` is exploratory and refused for `benchmark`), because parking
  invalidates the trial anyway.

### 7. Baseline conditions kept
The following are as in 1H.1:
- PostgreSQL default durability and integrity settings, checked before the load and from the application's session
  after it; the guard negatives still apply;
- database 2 CPUs / 1 GiB;
- API `-Xms512m -Xmx1g`, Hikari 10;
- generator: 16 workers, backlog 2,000, no retries, timeout 30 s;
- dataset generator, seed and distribution.

The broker (1 CPU / 1 GiB, heap 256–512 MiB) is the compose broker's image with the same topic configuration. Each
relay and worker JVM runs with `-Xms128m -Xmx256m`.

The distributed system is therefore given additional resources, not the same total. That is the architecture being
compared, so the whole-system CPU and memory are reported next to every throughput figure. A fixed-total-resources
comparison is a different experiment, and is not run.

### 8. Validity rules added to the verdict
A trial is invalid if any of these happens:
- a component exits;
- the drain is blocked by parking or quarantine;
- there is any coverage finding, parked row or quarantined row;
- the final Kafka state fails the per-partition rule (`kafkacheck.py`; the drain uses the same rule, and the verdict
  recomputes it from the recorded sample):
  - the sample is missing, failed, or does not list each of the 16 partitions exactly once;
  - a topic's id differs from the id recorded when the trial created the topic (`kafka-topics.sh` prints it in
    Kafka's base64 form, which is converted to the UUID form the consumer stamps);
  - a partition with readable records has no committed offset, or one different from its log end, or one whose stamp
    names another incarnation or none, or one that carries the halt marker;
  - a legitimately empty partition (log start = log end) needs no commit, but any commit it has is held to the same
    rules;
- the sweeper audit is not clean, or does not run in the `audit` role;
- (with `--require-steady-state`) the first autoanalyze of `allocations` is not observed before the window;
- the power log shows any `Sleep`, `Wake` or `DarkWake` entry during the trial (always, whatever the kind);
- (for `benchmark`, or with `--require-host-conditions`) at the start or at the end of the trial the host is not on AC
  power, Low Power Mode is on or sleep is not prevented, the end was not checked, or the power log cannot be read. A
  failure at the start refuses the trial before anything starts;
- (for `benchmark`) the committed-state samples are not usable: under 90% of the expected samples in the window, a gap
  in the window over 3 intervals, a window boundary bracketed by samples over 2 intervals apart, over 1% of observer
  queries failed, a truncated buffer, or committed effects unavailable.

A trial stays valid but not `sustained` if there are retries, the end-to-end backlog is not stable, completed
notifications fall below 98% of accepted ones in the window, or the sweeper ran concurrently.

### 9. Harness version
Harness 2.0.0, result schema `ledgerbench.result.v3` (v2 plus `system`, `progress`, `distributed`, `host` and
`protocol`). The 1H fields keep their meaning.

## Review corrections (2026-12-21)
The 2H.0 review asked for seven corrections. All are applied:
1. **Phase D dataset.** The protocol used the calibration dataset (R × 300 events) with the headline schedule, which
   needs R × 450 events, so the harness would have refused every replica trial. Phase D now uses R × 480 events
   (150 s warm-up, 300 s window, 30 s tail), one dataset for every replica count and the synchronous reference.
2. **Host conditions at the start and end; every sleep event.** The end check is now enforced, not only recorded, and
   `Wake` and `DarkWake` invalidate a trial as `Sleep` did. The review also exposed a parser defect: the power-log
   pattern matched `Wake Requests` lines (a scheduled future wake, about 880 of them in this host's log) as `Wake`. The
   pattern now requires the type column to end in its tab, so `Wake Requests`, `WakeDetails` and `WakeTime` are not
   events.
3. **Pairing.** Covers the extra fields listed in section 3, refuses missing or null fields, and requires verified
   cleanup on both sides.
4. **Kafka drain.** The per-partition rule replaces "total lag 0". It checks identity stamps, halted partitions and
   empty partitions explicitly. To read stamps with the consumer's own format, the worker gains
   `reconciliation.CommitStamps`, a public read-only facade over the consumer's existing static parser and its
   topic-id conversion. Kafka's `Uuid.toString()` is base64, not the stamped form, and a naive comparison would have
   classified every stamp as another incarnation. No consumer code changed.
5. **Observer.** Latency, gaps, boundary brackets, database-side time and busy fraction are recorded, usable samples
   are required for `benchmark` results, and invoices, payments and allocations are reported separately.
6. **The live port is unchanged.** One full build failed because Docker gave Testcontainers' Ryuk the ephemeral
   host port 55432 (see Limitations). No infrastructure change is made in 2H.0. Configurable host ports are part of the
   Stage 3 portable-deployment exit gate.
7. **Stage 3 exit gate.** The portable-deployment requirement is added to the blueprint (section 9). Nothing of it is
   implemented in Stage 2.

## Verification (2H.0)
All trials below are disposable smoke trials, `--kind infrastructure-verification`, 1,000 events at 50/s with a 4 s
warm-up and a 12 s window. They verify the harness and are **not** performance evidence.

Host conditions: AC power, but **Low Power Mode 1** and a dirty tree. The `benchmark` kind and the 2H.1 runner refuse
those conditions, as shown.

| Run | System | Fault | Outcome |
| --- | --- | --- | --- |
| `20261220t183535-1ac3` | sync | none | VALID, sustained; 0 dashboard differences, 0 Java findings; cleanup verified |
| `20261220t183625-5c29` | distributed, 1 replica | none | VALID, sustained; 957 outbox rows = 957 markers; final lag 0; sweeper audit clean (10 passes, examined 0) |
| `20261220t183801-e990` | distributed, 2 replicas | none | VALID, sustained; 8 + 8 partitions; broker container and volume removed |
| `20261220t184014-a9d5` | distributed | `stop-workers-before-drain` | INVALID: not drained; 954 of 957 markers; 3 outbox rows without a marker; final lag 3; 10 dashboard differences; 14 Java findings; audit skipped |
| (2 runs) | distributed, sync | `extra-payment` | INVALID in both: dashboard and Java findings; distributed also 958 notifications versus 957 expected |
| `20261220t184352-45b6` | distributed | `leak-volume` | INVALID: cleanup not verified; exit 2; `ledgerbench cleanup --yes` removed only that volume |
| `20261221t021206-d67d` (after the review corrections) | distributed, 2 replicas | none | VALID, not sustained: the generator fell behind on a host on **battery** with Low Power Mode on (recorded as end-of-trial host problems). Kafka check: 16 partitions verified, no problems; topic ids from `kafka-topics.sh` (base64) matched the stamped UUIDs; observer coverage 0.917, usable |
| `20261221t021401-d4cd` (after the review corrections) | distributed | `stop-workers-before-drain` | INVALID: the per-partition rule named the 5 partitions left one record behind (invoice 3, 5, 6; payment 5, 7), matching 5 outbox rows without a marker, plus coverage, dashboards and Java findings (the verdict text quotes the first four problems; the result JSON lists all five) |

Python: 54 LedgerBench tests in `tests/test_distributed.py` (40 at first, 14 added by the review corrections) cover:
- isolation: every child kind, each missing variable, live ports, groups and other trials, and inherited variables;
- broker: disposable container, wrong layout, existing name, destroy fail-closed;
- services and the leftover-JVM filter;
- committed-state maths;
- every new verdict rule, and cleanup across processes and broker;
- host conditions and sleep-log parsing;
- pairing;
- the drain rule (a stale lag sample is not drained);
- the resource totals;
- the asynchronous delivery contract;
- added by the review:
  - the per-partition Kafka rule: every undrained, unstamped, old-incarnation and halted case, empty partitions,
    incomplete samples, topic recreation, base64 id conversion, and the drain refusing a lag-0 sample that fails the
    rule;
  - host checks at the start and end, `Wake` and `DarkWake`, and `Wake Requests` ignored;
  - every pairing field missing, null or different, and unverified cleanup;
  - observer latency, gaps, brackets, overhead, usability, and headline invalidation.

Final results after the corrections: full `./mvnw -B -ntp clean verify` BUILD SUCCESS, 895 tests, 0 failures;
LedgerBench 106 and LedgerSim 85 Python tests OK.

Java: `ConsumerLagMonitorTest` (6 tests) and `ConsumerLagMonitorIT` (3 tests), covering:
- exact lag against a real broker, with the group's offsets unchanged;
- the real topic id, and stamps written in the consumer's format classified as current, another incarnation or
  halted;
- an unreachable broker;
- in the unit tests, stamp classification, empty partitions, and that Kafka's base64 id differs from the stamp form.

## Consequences
- The two systems can be compared on the same revision, with the distributed system's extra processes charged.
- HTTP figures for the distributed system are acknowledgement figures and are labelled so. Completion is compared with
  committed-state counts and Kafka offsets.
- A trial takes longer to set up (broker, topics, group) and costs a few extra `psql` snapshots per second. The observer
  load is the same for both systems.
- The lag monitor is a new operator class in the worker jar. It is read-only and needs no new dependency.
  `CommitStamps` makes the consumer's stamp format readable outside its package; the format, the parser and every
  consumer behaviour are unchanged.
- No production behaviour, SQL, migration (V1 to V10 unchanged) or dependency changed.

## Limitations
- One host runs the generator, both systems and the observers. Kafka on the same disk shares I/O with PostgreSQL.
- The broker has RF 1 and relies on the page cache, as in compose. Its durability is not comparable to a replicated
  cluster.
- Commit times remain unobservable. The committed-state counts have a resolution of one sampling interval (bounds
  stated), and the latency percentiles are start-time proxies.
- The autoanalyze timing is not controlled. The steady-state rule detects a late autoanalyze but does not prevent it.
- `sleep_events` relies on `pmset -g log`, which macOS may trim.
- **Ephemeral-port collision with the live database (observed 2026-12-20, not fixed).** `ledgerflow-postgres` listens
  on 127.0.0.1:55432, inside Docker's ephemeral host-port range. When Docker assigned 55432 to Testcontainers' Ryuk
  reaper, Testcontainers' connection to `localhost:55432` reached PostgreSQL. Every API integration test then failed
  at container setup. PostgreSQL rejected each connection before authentication (`invalid length of startup packet`),
  so nothing logged in, read or wrote; the identical re-run passed. A disposable benchmark container could be given
  55432 the same way, but the harness refuses 55432 and 59092 as its own ports. The live port is deliberately left
  unchanged in 2H.0. If a build fails at container setup with "Can not connect to Ryuk at localhost:55432", re-run
  it. The infrastructure change (configurable host ports outside the ephemeral range) is deferred to the Stage 3
  portable-deployment work.
