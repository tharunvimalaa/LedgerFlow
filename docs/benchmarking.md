# Benchmarking (Stage 1H.0: infrastructure; 1H.1: synchronous baseline; 2H.0: synchronous versus distributed)

Stage 2H.0 adds the distributed system as a second system under test and prepares the paired comparison. See
[ADR-0023](decisions/0023-paired-synchronous-distributed-benchmark.md) for the decisions and
[`benchmark-protocol-2h1.md`](benchmark-protocol-2h1.md) for the protocol of the official series (not yet run). The
section "Synchronous and distributed systems" below summarises them.

The 1H.1 synchronous baseline (the official results, calibration, bottleneck and protocol for Stage 2) is reported in
[`benchmark-report-1h1.md`](benchmark-report-1h1.md); its results are in `docs/benchmark-results/1h1/`.

1H.0 builds and verifies the benchmark *infrastructure*. It produces no headline numbers: the three results kept in
`docs/benchmark-results/1h0/` verify the harness and must not be quoted as LedgerFlow performance. Headline runs
belong to 1H.1 and need the protocol of blueprint section 8 (60 s warm-up or stable, 5 min trials, 3 repeats).

## Tool choice

`k6` is **not installed** on this machine and nothing was installed. The blueprint names k6; the harness is a
standard-library Python program instead (`benchmarks/ledgerbench/`), for four reasons: it reads LedgerSim datasets and
ground truth directly, reuses the replay client, response classifier and retry accounting that 1G verified, needs no new
prerequisite (CLAUDE.md: ask before installs), and exposes the same system interface a Kafka variant can implement. The
cost is that a Python generator is less efficient than k6; the generator measures and reports its own lag, and its CPU
use, so a generator-limited run is detected and flagged rather than hidden. If k6 is wanted as a second, independent
generator for 1H.1 (a good cross-check), that is a one-line `brew install k6` the owner can approve.

## What a run does

```sh
python3 -m ledgerbench run --events 10k --rate 400 --warmup 5 --duration 20 --label rehearsal-10k \
        --kind infrastructure-verification
python3 -m ledgerbench resources            # benchmark containers/volumes that exist (label and prefix only)
python3 -m ledgerbench cleanup --yes        # remove leftovers of an interrupted run (never anything else)
python3 -m ledgerbench publish benchmarks/out/<run-id> docs/benchmark-results/<dir>/<name>.json
```

1. **Isolation.** A fresh container `ledgerflow-bench-<run-id>` (label `ledgerflow.bench.run=<run-id>`, bound to
   127.0.0.1 on a free port, 2 CPUs / 1 GiB like `infra/compose.yaml`, the image pinned in `pom.xml`) and its own
   volume. The production bootstrap script creates the roles; the API starts from a private copy of the packaged jar
   as the restricted `ledgerflow_runtime` role, Flyway migrates as `ledgerflow_migrator`. The live
   `ledgerflow-postgres` container and `ledgerflow-pgdata` volume are never named, inspected or touched, and the
   cleanup code refuses anything without both the prefix and this run's label. Defaults are kept, and the run
   **refuses to start** (status `refused`, exit 2, resources still removed) unless all of this is verified on the
   running database (`environment.database_settings` / `require_guards`; every problem is listed, not just the first):
   - server `fsync`, `synchronous_commit`, `full_page_writes` and `data_checksums` are `on`; no `postgresql.auto.conf`
     override; no role-level or database-level override (`pg_db_role_setting`) of a durability setting,
     `session_replication_role` or `default_transaction_read_only`;
   - five migrations applied and none failed;
   - the 28 integrity triggers are exactly the ones the committed `V1`-`V5` migrations create (parsed from the SQL
     files, not hard-coded): same table, name, function and constraint-trigger kind, each **enabled** (`tgenabled = 'O'`;
     disabled or replica-only counts as missing), and no extra triggers;
   - the runtime role has none of superuser, createrole, createdb, bypassrls, replication, owns no relation (so it cannot
     alter or disable triggers), belongs to no other role and holds none of 15 forbidden privileges (for example `DELETE`
     on journals, `UPDATE` on allocations, `TRIGGER` on payments); the migrator is not a superuser either;
   - **the application's own kind of connection**: a real TCP login as `ledgerflow_runtime` reports `fsync`,
     `synchronous_commit` and `full_page_writes` on, `session_replication_role = origin`, not a superuser, not read-only.
     After the run the Java verifier repeats the session check over the application's JDBC driver and URL, and a run
     whose session settings were not confirmed is invalid. The API is started with no `connection-init-sql` or JDBC URL
     options, so it cannot differ from what was checked.
   The negative cases are unit-tested on the guard function and demonstrated live with `--inject-guard-fault`
   (six faults, such as `role-synchronous-commit-off`, `disable-trigger`, `grant-delete`, `runtime-superuser`,
   `alter-system-synchronous-commit-off`), which weaken the disposable database only.
2. **Dataset.** A deterministic LedgerSim dataset (`benchmarks/out/datasets/`, git-ignored, cached by workload hash and
   re-verified against its checksums every use). The result stores the manifest, workload hash and file checksums, not
   the data.
3. **Constant arrival rate (open loop).** Arrival *i* is scheduled at `start + i / rate`. A request is never delayed
   because an earlier one is slow. Phases by arrival index: warm-up (`rate x warmup` arrivals, not measured), the
   measurement window (`rate x duration`), then a tail (the rest of the dataset, delivered at the same rate and not
   measured), so the whole dataset is always delivered and can be verified. The dataset must hold at least
   `rate x (warmup + duration)` events. Two groups of requests are kept apart everywhere: the **measurement arrival
   cohort** (arrivals whose scheduled index is in the window) and requests **actually sent or completed inside the
   window** (by wall time). They are the same when the system keeps up and different when it lags, which is when it matters.
4. **Deadline and failures.** `--max-run-s` (default: schedule length + 120 s) is a wall-clock bound from the first
   arrival and is enforced while scheduling (sleeps are sliced so it is noticed within 0.2 s), while queues drain and
   during catch-up (there is no unbounded `Queue.join`, and catch-up enqueues with a timeout). When it passes the run is
   aborted: workers stop sending and discard what is queued, only requests already on the wire can finish (bounded by
   the request timeout), and the result records `deadline.exceeded` and the phase; such a run is invalid. A worker that raises
   or cannot create its client records the error, aborts the run and keeps draining its queue, so nothing waits forever;
   the same goes for a failing dataset iterator. Sentinels that stop the workers are enqueued with a bound.
   **Order and concurrency.** One worker owns each scenario (`scenario % workers`), so a scenario's events arrive in
   dataset order and LedgerSim's sequential expectation stays exact (as in keyed replay). `--workers` bounds in-flight
   requests.
5. **Drain.** After the last arrival, wait for in-flight requests and queues, then poll the database until no payment is
   `PENDING_EVALUATION`, no ingest row is `RECEIVED`, and no transaction is active, on three consecutive polls (so the
   drain time has a floor of about 0.75 s). Payments `AWAITING_INVOICE` are a legitimate resting state and are reported,
   not waited for.
6. **Checks, only after the drain** (and after stopping the API): LedgerSim dashboards against `truth.json` (while the API
   still runs), then `BenchmarkVerification` (Java, `api/src/test`, not part of `./mvnw verify`) against the benchmark
   database: `FinancialValidation.validateFinal` per tenant, `BusinessPostingAudit` per tenant, the whole-database
   `LedgerAudit`, and raw row counts against the truth; and every response against `expected.jsonl`.
7. **Verdict.** `valid` only if all of the above are clean, the dataset was completely delivered, there were no
   mismatches, genuine failures or unknown outcomes, and the system drained. An invalid result's numbers must not be quoted.
   `sustained` additionally needs: no shed arrivals, **a stable backlog**, at least 98% of the offered rate completed in
   the window, no generator lag warning and no retries. The 98% test alone is not enough: a system can keep within 2% of
   the offered rate while its backlog grows through the window, and that is not a sustained rate.
   *Backlog* is arrivals enqueued minus requests finished (queued plus in flight), sampled every 0.25 s; shed arrivals
   are counted separately. The result gives the backlog at the window's start and end (the last sample at or before each
   boundary), its maximum and mean in the window, the means of the first and last tenth of the window, the fitted slope
   per second and the whole series. It is **stable** if neither the growth (last tenth minus first tenth) nor slope x
   window exceeds `max(workers, 0.5% of the window's arrivals)`: about one full set of in-flight requests. A flat but high
   backlog is stable by this criterion (a standing queue, not a trend); the latency from the scheduled arrival shows its cost.
   The exit code is 0 only for a valid run.
8. **Cleanup.** In a `finally`: stop the sampler, the API (SIGTERM, then SIGKILL), delete the jar copy, remove the
   container and volume, and verify they are gone. The cleanup record is written into the result **before** it is saved, and
   a failed or unverified cleanup (database not verified gone, API not confirmed stopped, jar copy not removed) turns the
   result **invalid** (`valid=false`, an added invalid reason), sets `cleanup_verified=false` and
   `eligible_for_publication=false`, and makes the exit code 2. `publish` refuses ineligible results unless
   `--allow-ineligible` is given (used only to keep failure evidence).

## Metrics, and what each one is

| Metric | Source | Notes |
|---|---|---|
| Offered rate | configuration; `cohort_arrivals_per_s` counts the arrivals scheduled in the window | |
| Delivery throughput | by wall time: requests **sent** in the window (`sent_in_window_per_s`) and **completed** in the window (`completed_in_window_per_s`, and `completed_as_expected_...`); by cohort: `cohort_completed_per_s` (requests that belong to the window's arrivals, whenever they finished) | **not** financial work; the cohort and wall-clock figures differ when the system lags |
| Financial operations started in the window (**proxy**) | committed journals (invoice issued, payment received, allocation) whose transaction **started** in the window, from the database (`work_started_in_window_proxy`) | `created_at` is `now()`, the transaction's start, not its commit time, which is not recorded; so this is not exact commit throughput. Totals over the drained run are exact; the per-window split is the proxy. Start times are converted with a measured clock offset |
| HTTP latency | p50/p95/p99/max from a fixed-memory log histogram (precision 1%, max exact), for the **window's arrival cohort** (`service_cohort`, `scheduled_cohort`) | two bases below |
| Reconciliation latency (**proxy**) | `payment_after_invoice`: allocation transaction start minus payment transaction start; `invoice_after_payment`: allocation start minus invoice start (the wake-up that matched a waiting payment) (`reconciliation_latency_proxy_ms`) | difference of two transaction **start** times: excludes each transaction's commit time, so it understates the true time to a committed allocation. The second group is the wake-up delay, not the time the payment waited for its invoice |
| Backlog | `backlog`: at the window boundaries, max, mean, slope, growth, stable | queued + in flight, 0.25 s samples; see the verdict rules |
| Unique payments, duplicates, conflicts, allocations | database rows (`business`) and the truth | deliveries are not unique payments |
| Retry recoveries, failures, unknown outcomes | 1G accounting (`delivery_accounting`) | default is no retries, so a transport error is a visible failure |
| CPU, memory | API: CPU seconds delta from `ps` (in cores) and RSS; database container: `docker stats`; generator: `getrusage`; host load average | sampled every 3 s |
| GC | `-Xlog:gc` pauses (whole run and in the window) and Micrometer counters | |
| Database locks | sampled `pg_stat_activity`/`pg_locks`: active backends, lock waiters, ungranted locks; deadlocks counter | a 3 s sampler can miss short waits |
| Disk I/O | `pg_stat_io` deltas (writes, fsyncs, bytes), WAL bytes/records, container block I/O delta | host-level I/O is not available |
| Drain time and outstanding work | generator drain + database drain; `outstanding` at the end | in the synchronous system the two coincide with "all responses received" |

Two latency bases are always reported: **from send** (what a closed-loop tool would print) and **from the scheduled
arrival** (what the arrival experienced, including time queued behind a busy worker). `coordinated_omission` shows both p99
values and their ratio, and the generator's own lag. In the 10k rehearsal the first is 100 ms and the second 3,126 ms
(a factor of 31): that gap is the coordinated omission a closed-loop tool would have hidden.

## Bounds

In-flight requests: `--workers`. Queued arrivals: `--max-backlog`. An arrival that finds its worker queue full is
**shed**: recorded, together with every later arrival of its scenario (order), and delivered in the unmeasured
catch-up phase so the dataset completes; the run is flagged saturated. More than `--max-shed` shed arrivals aborts the run
as overloaded (invalid). Memory: fixed-size histograms, a per-second counter, a capped shed list, at most 5,000 resource
samples, at most 2,000 backlog samples kept in the result (downsampled, the statistics use all), a dataset read as a
stream. The wall-clock bound `--max-run-s` is enforced in every phase (see 4 above).

## Synchronous and distributed systems (2H.0)

A system is a `SystemUnderTest` (`systems.py`): `start`, `outstanding`, `drain`, `metrics`, `stop`. The generator,
metrics, checks and verdicts are shared.
- `--system sync` (default) is the V1 baseline, unchanged.
- `--system distributed` runs, per trial:
  - a disposable database;
  - a disposable KRaft broker (`kafkabroker.py`);
  - the API in `asynchronous` mode;
  - the outbox relay;
  - `--replicas` reconciliation workers in a new consumer group `ledgerflow.bench.<run-id>`;
  - a read-only consumer-lag monitor (an observer).

`isolation.py` refuses any live name, port, group or inherited variable before a process launches.

**Same revision, separate history.** A headline pair runs both systems from one clean commit on V10 with one dataset,
and `python3 -m ledgerbench pair <sync> <distributed>` refuses any other difference. The 1H.1 results (`7168d8d`, V5,
60 s warm-up) remain a separate historical reference for the startup transient, and are never one side of a pair.

**What differs in meaning.**
- For `distributed`, HTTP throughput and latency are acknowledgement figures: the request returns `DEFERRED` before
  reconciliation.
- Completion is compared through committed state instead. `progress.py` takes one SQL snapshot per second, the same
  statement for both systems: effects committed per second with bounds, also invoices, payments and allocations
  separately, notifications accepted and completed, and the end-to-end backlog. Kafka consumer offsets are compared
  as well.
- The observer is measured too: samples in the window, gaps, the brackets around each window boundary, round trip,
  database-side time per snapshot and busy fraction. A `benchmark` result is invalid unless the samples are usable
  (`progress.usability_problems`).
- Latencies built from `created_at`, `published_at` and `processed_at` are start-time proxies, and are labelled so.
- `sut_cpu_cores` and `sut_memory_bytes` add up every process and container of the system, so the broker, relay and
  workers are charged. The observers are not.

**Correctness.** The asynchronous verifier checks:
- order-independent financial validation, both ledger audits and the LedgerSim `async` dashboards;
- notification coverage: one outbox row per expected notification, every one published, exactly one marker of the
  trial's group per row;
- zero parking and quarantine;
- the final Kafka state, partition by partition (`kafkacheck.py`, the same rule as the drain): committed offset =
  log end, stamped with the current topic id and not halted; legitimately empty partitions explicit; topic ids
  unchanged since the trial created them;
- a post-drain sweeper audit (`--sweeper audit`, the only role allowed in `benchmark` runs), which must find nothing.

The sweeper therefore cannot mask incomplete Kafka processing. Intentional duplicates, legitimate exceptions,
retries, quarantine and parking are classified separately in `distributed.classification`.

**Host.** AC power, Low Power Mode off and sleep prevention are checked at the start (refused if not met) and at the
end (invalid if not met) of every `benchmark` trial. Any `Sleep`, `Wake` or `DarkWake` in the power log during a trial
invalidates it.

**Pairs.** `ledgerbench pair` requires every compared field to be present and equal (ADR-0023 section 3), and both
trials to have verified cleanup.

**Self-tests.** `--inject-fault`:
- `extra-payment` (incorrect financial result);
- `stop-workers-before-drain` (undrained work);
- `leak-volume` (incomplete cleanup).

Each must yield an invalid result, and is refused in `benchmark` runs.

## Results of 1H.0 (infrastructure verification, not performance)

Hardware: Apple M3, 8 cores, 24 GiB, macOS 15.6; Docker Desktop 8 CPUs / 7.75 GiB; database container 2 CPUs / 1 GiB;
API JVM Temurin 25.0.5.1, `-Xms512m -Xmx1g`, Hikari pool 10; PostgreSQL 18.7. One machine runs the generator, the
API and the database. All runs were made from a working tree with uncommitted changes on top of commit 505b718
(`software_git.dirty` is true in the files). None of these is a headline number.

### Historical, before the review corrections (schema v1, `docs/benchmark-results/1h0/*.json`, unchanged)

These keep the v1 metric names (`achieved_responses_per_s`, `completed_in_window`, `reconciliation_latency_ms`), which the
review found misleading: the database figures were transaction-start proxies, and "sent in window" was by arrival cohort.
They are kept as evidence of the first infrastructure verification and are not to be quoted for their database figures.

| Run | Result |
|---|---|
| `smoke-1k` | valid, sustained; 100 offered, 99.9 completed/s; p99 16.7 ms from send |
| `rehearsal-10k` (400/s) | valid, not sustained: 358/s completed; p99 100 ms from send, 3,126 ms from schedule |
| `fault-injection-kill-api` | INVALID (exit 1): 21 failures, dashboards and audits differ; resources removed |

### After the corrections (schema v2, `docs/benchmark-results/1h0/v2-after-review/`)

| Run | Result | What it verified |
|---|---|---|
| `smoke-1k`: 1,000 events, 100/s, 2 s warm-up, 8 s window | valid, sustained; backlog 0 at the window start, 1 at the end, stable; cohort, sent and completed rates all about 100/s; p99 18.8 ms from send, 20.8 ms from schedule; 140 journals/s started (proxy); dashboards and Java checks clean; the real guard checks passed | the pipeline, the strengthened guards on a healthy database, cleanup |
| `rehearsal-10k-400`: 10,000 events, 400/s, 5 s warm-up, 20 s window | valid, **not sustained**: 355/s completed in the window against 400 offered; the cohort completed 400/s eventually, but only 356/s were *sent* in the window; backlog 0 to 883, slope 34/s (allowance 40 over the window), not stable; p99 105 ms from send, **3,739 ms from schedule** | not-sustained detection by both the 98% rule and the backlog; cohort vs window rates; coordinated omission |
| `rehearsal-10k-250`: same dataset, 250/s | valid, **not sustained** only because the generator itself stalled once (a single 108 ms scheduler lateness, max; p99 lateness 1.3 ms): backlog flat (0 at start and end, max 114, stable); p99 87 ms from send, 611 ms from schedule | a generator hiccup is detected and keeps a run from being called sustained, even though the system's backlog was stable. It is also a reminder that the Python generator and the host share a laptop |
| `fault-injection-kill-api`: API SIGKILLed 4 s into the load | **INVALID** (exit 1), as before | failure reporting |
| `guard-*` (six runs, `--inject-guard-fault`) | status **refused** (exit 2), resources removed: `role-synchronous-commit-off` (role override and the application session), `alter-system-synchronous-commit-off` (server, auto.conf and session), `disable-trigger` (trigger disabled), `grant-delete` (forbidden privilege), `runtime-superuser`, `runtime-bypassrls` | the guard check refuses real weakened configurations, not only dictionaries in unit tests |

The 400/s rehearsal suggests where the synchronous baseline saturates on this machine for this workload (the database
container's CPU limit, about 1.9 of 2 CPUs), which will help choose 1H.1's rates, but it is a rehearsal: one trial, a 20 s
window, no repetitions, 3 s resource samples.

**Correction from 1H.1:** the 400/s rehearsal ran entirely inside a startup transient of each fresh database. Until the
first autoanalyze of `allocations`, the V2 allocation-total triggers' lookups are sequential scans. So the database CPU
limit it hit is that transient, not the steady-state capacity. See `docs/benchmark-report-1h1.md`, section 5.

## Limitations

- A Python generator on the same machine competes for CPU with the system under test (it used about 0.1 cores here).
  Generator lag is measured; k6 as a cross-check is recommended for 1H.1.
- Latency histogram precision is 1% (upper bucket edge); the maximum is exact.
- Database timestamps are transaction **start** times (`now()`), and commit times are not observable without changing the
  database under test. Per-window financial throughput and reconciliation latency are therefore proxies; they are
  labelled as such and must not be quoted as commit throughput or commit-to-commit latency. The clock offset between the
  host and the database has a round trip of about a millisecond.
- A request already on the wire when the deadline passes can outlive it by up to the request timeout.
- The backlog's stability thresholds (about one set of in-flight requests) are a judgment call, stated here and recorded
  with every result; a standing queue at a fixed size passes.
- Samples every 3 s: short spikes and short lock waits can be missed; only a few samples fall in a short window.
- One trial per run; no confidence intervals. Repeats and a longer warm-up are 1H.1.
- GC is whatever G1 does with `-Xmx1g`; no JVM tuning. Page cache and thermal state of the laptop are not controlled.
- The wake-up (`invoice_after_payment`) latency depends on dataset order as well as on the system.
- The generator's catch-up phase delivers shed arrivals unmeasured; a run with many of them is not a clean measurement.
- The distributed system shares the host with the generator, the database and the observers; its broker uses the same
  disk as PostgreSQL and has replication factor 1. Commit times remain unobservable for both systems.
