# Stage 2H.1 benchmark protocol: synchronous versus distributed

Status: **prepared in 2H.0, not executed.** No trial of this protocol has run. Decision record:
[ADR-0023](decisions/0023-paired-synchronous-distributed-benchmark.md). Harness: LedgerBench 2.0.0, result schema v3.

## 1. Question
On the same code revision, schema (V10), dataset and host, how do the V1 synchronous system and the V2 distributed
system compare? The comparison covers:
- acknowledged HTTP throughput and latency;
- committed financial throughput;
- end-to-end completion and drain;
- whole-system resource cost, for 1 to 4 reconciliation workers.

The 1H.1 baseline (`7168d8d`, V5) is a historical reference only and is never one side of a pair.

## 2. Fixed conditions, every trial
| | Value |
| --- | --- |
| Revision | one clean commit for the whole series (the runner refuses a dirty tree); both jars built from it by the harness |
| Database | disposable PostgreSQL 18.7, 2 CPUs / 1 GiB, default settings (fsync, synchronous_commit, full_page_writes on), guards checked |
| API | `-Xms512m -Xmx1g`, Hikari 10 |
| Generator | 16 workers, backlog 2,000, max shed 100,000 (harness default), no retries, timeout 30 s |
| Distributed only | broker 1 CPU / 1 GiB, 2 × 8 partitions, RF 1; relay and each worker `-Xms128m -Xmx256m`; 1 consumer thread per worker, 4 processing threads; sweeper `audit`; no recovery worker |
| Sampling | resources every 3 s, committed state every 1 s, Kafka lag every 2 s |
| Steady state | `--require-steady-state`: the first autoanalyze of `allocations` must fall before the window, or the trial is invalid |
| Host | AC power, Low Power Mode off (`sudo pmset -a lowpowermode 0`, by the owner), the whole series under `caffeinate -i -s -d`, no other workload. Checked by the runner before each trial, and by the harness at the start (refuses) and at the end of each trial (invalid if not met). Power, thermal state and load recorded per trial. Any `Sleep`, `Wake` or `DarkWake` entry in the power log during the trial invalidates it (`Wake Requests`, `WakeDetails` and `WakeTime` lines are not events) |
| Kind | `--kind benchmark` (refuses fault injection, the concurrent sweeper and the recovery worker; re-checks the host; requires usable committed-state samples) |
| Committed-state samples | every 1 s; a `benchmark` result is invalid unless ≥ 90% of the expected samples fall in the window, no gap in the window exceeds 3 intervals, each window boundary is bracketed by samples ≤ 2 intervals apart, ≤ 1% of observer queries failed and the buffer was not truncated. The observer's round trip, database-side time (`server_ms`) and busy fraction are recorded per trial |

## 3. Datasets
All are LedgerSim, seed `20261219`, 5 tenants, skewed. A trial sends the whole dataset at the offered rate. Events
after the window form a tail that keeps the load constant until the window closes; it is excluded from the window
figures but included in the drain and the correctness checks.

| Use | Events | Schedule at the rates used |
| --- | --- | --- |
| Headline (both rates) | **150,000** | 250/s: 150 s warm-up + 300 s window + 150 s tail = 600 s. 200/s: 150 + 300 + 300 s tail = 750 s |
| Calibration at rate R | R × 300 | 150 s warm-up + 120 s window + 30 s tail |
| Replica series at `R_rep` (Phase D) | **R_rep × 480** | 150 s warm-up + 300 s window + 30 s tail = 480 s |

The headline dataset is generated once by the first trial and re-verified against its checksums by every later
trial. `ledgerbench pair` rejects any pair whose workload hash or file checksums differ.

The 150 s warm-up leaves about 50 s of margin after the 84–98 s autoanalyze seen in 1H.1, and the verdict checks it per
trial.

## 4. Sequence
The whole series is run with `benchmarks/protocols/2h1-run.sh` under `caffeinate -i -s -d`. The runner checks before
every trial that:
- the tree is clean;
- no benchmark container, volume or JVM exists;
- the host is on AC power with Low Power Mode off;
- sleep prevention is held.

Trials run one at a time, 30 s apart.

Common arguments (abbreviated `$H` below):
`--seed 20261219 --tenants 5 --distribution skewed --warmup 150 --duration 300 --max-run-s 1500 --drain-timeout 600 --require-steady-state`.

### Phase A: preflight
`benchmarks/protocols/2h1-run.sh --preflight` must print `ok` for every check. Record `pmset -g batt`, `pmset -g`,
`pmset -g therm`, `docker info` (CPUs, memory) and `uptime`.

### Phase B: calibration (exploratory, finds saturation; not headline)
This phase looks for the highest rate each system sustains with a stable backlog. Rates go upward from 300/s: 300,
400, 500, 650, 800, then a bisection between the last sustained rate and the first unsustained one, to a 50/s
resolution. Each rate runs one sync and one distributed (1 replica) trial back to back, with alternating order, using
`--kind exploratory --events R×300 --warmup 150 --duration 120 --require-steady-state --require-host-conditions`.

For each system, a rate counts as sustained only if the verdict is `VALID, sustained` and the end-to-end backlog is
stable. Phase B stops at the first rate that neither system sustains.

Record per system:
- `R_sync`, the highest sustained rate of the synchronous system;
- `R_dist1`, the highest sustained rate of the distributed system with one replica;
- and the reason each system stopped being sustained: generator backlog, the completion backlog, Kafka lag growth, or
  CPU saturation of a named component.

### Phase C: headline comparison (official)
- Two reference rates, 200/s and 250/s, with three repetitions each.
- The distributed system runs with 1 replica.
- The order is interleaved ABBA, so no system or rate always runs first or last:

| # | Label | System | Rate |
| --- | --- | --- | --- |
| 1 | `h-200-s-1` | sync | 200 |
| 2 | `h-200-d-1` | distributed | 200 |
| 3 | `h-250-d-1` | distributed | 250 |
| 4 | `h-250-s-1` | sync | 250 |
| 5 | `h-200-d-2` | distributed | 200 |
| 6 | `h-200-s-2` | sync | 200 |
| 7 | `h-250-s-2` | sync | 250 |
| 8 | `h-250-d-2` | distributed | 250 |
| 9 | `h-200-s-3` | sync | 200 |
| 10 | `h-200-d-3` | distributed | 200 |
| 11 | `h-250-d-3` | distributed | 250 |
| 12 | `h-250-s-3` | sync | 250 |

Each spec is `"<label> <system> 1 150000 <rate> 150 300 benchmark $H --pair-key <rate>-<rep>"`. The 12 trials take
about 3 hours.

Pairs: (1,2), (5,6), (9,10) at 200/s and (3,4), (7,8), (11,12) at 250/s. Each pair is checked with
`python3 -m ledgerbench pair <sync result> <distributed result>`, which must print `valid pair`.

### Phase D: worker replicas (official where useful)
This phase runs at `R_rep`, the lowest calibrated rate at which the 1-replica distributed system is not sustained. If
`R_dist1` was not found below the database's own limit, `R_rep` is the highest rate the distributed system sustained,
and the series then measures cost, not capacity.

It runs the distributed system with 1, 2, 3 and 4 replicas, one trial each, in the order 1, 3, 2, 4, with
`--kind benchmark` and the headline warm-up and window (`$H`).

The dataset has **`R_rep` × 480 events**: 150 s of warm-up, 300 s of measurement and a 30 s tail. (The calibration
dataset, `R` × 300, is too small for the headline schedule, and the harness refuses a schedule longer than its
dataset.) One dataset serves the whole phase: every replica count and the synchronous reference use the same seed,
size, workload hash and file checksums. It is generated by the first Phase D trial and re-verified by every later one,
and `ledgerbench pair` rejects the synchronous comparison if the checksums differ. Each spec is
`"<label> <system> <replicas> <R_rep×480> <R_rep> 150 300 benchmark $H --pair-key rep-<R_rep>"`.

If the replica count makes a difference larger than the run-to-run spread of Phase C, the two most informative
configurations are repeated twice more, interleaved.

A synchronous trial at `R_rep` is run in the same session as the reference for that rate.

### Phase E: integrity of the series
For every result:
- the verdict is valid;
- `cleanup_verified` is true;
- `host.sleep_events` is empty;
- `progress.first_autoanalyze.allocations.before_window` is true.

- `host.problems_at_end` is empty;
- `progress.observer.usability_problems` is empty.

For every distributed result:
- the sweeper audit is clean;
- `distributed.kafka_final_check.problems` is empty. This is the per-partition rule (`kafkacheck.py`), recomputed by
  the verdict from the final lag-monitor sample. All 16 partitions must be present once. Each topic id must equal the
  id recorded when the trial created the topic. A partition with readable records needs a committed offset equal to
  its log end, stamped with the current topic id and without the halt marker. A partition whose log start equals its
  log end is legitimately empty and needs no commit, but any commit it has is held to the same rules. The drain uses
  the same rule.

For every pair, `ledgerbench pair` prints `valid pair`. It requires the following to be present (not missing, not
null) and equal in both results:
- commit, both jar hashes, the Java, Python and harness versions;
- dataset hash, file checksums and size;
- every generator bound (rate, warm-up, window, workers, backlog, max shed, retries, backoff, timeout, load deadline);
- drain timeout;
- API JVM and pool;
- database limits as requested and as applied, and the database image id;
- Docker CPUs, memory, version and architecture;
- sampling intervals, the steady-state flag and the pair key.

Both trials must be valid `benchmark` runs from a clean tree with verified cleanup.

Any failure is recorded with its reason, and the trial is re-run at the end of the series, never silently replaced.

## 5. What is reported
For each system and rate, as the median and range of the three repetitions:
- **HTTP:** offered and acknowledged throughput, and p50/p95/p99 from send and from scheduled arrival. The
  distributed figures are acknowledgement, not completion.
- **Committed state:**
  - unique durable financial effects committed in the window per second, with bounds;
  - notifications accepted and completed per second;
  - end-to-end backlog: maximum, slope and stability;
  - Little's-law mean completion delay.
- **Kafka:** lag in the window (maximum, mean, growth per second), and the final per-partition check (empty
  partitions listed explicitly).
- **Committed throughput by type:** invoices, payments and allocations committed per second in the window, each with
  bounds, beside their sum.
- **Observer quality and cost:** samples in the window and coverage, largest gap, boundary brackets, round-trip and
  database-side latency, busy fraction, errors.
- **Latency proxies (start times):** publication delay and completion latency per notification type, p50/p95/p99,
  window cohort.
- **Drain:** the time after the last arrival.
- **Resources:**
  - whole-system CPU (mean, maximum) and memory (maximum) in the window;
  - per component;
  - database CPU, connections, WAL bytes and block I/O;
  - effects per second per system core.
- **Classification:** intentional duplicates, legitimate exceptions, retries, parking and quarantine (all expected 0
  except duplicates and exceptions).

Statements are limited to what the trials show. A difference smaller than the run-to-run range is reported as no
difference. A difference that depends on the observers, the shared host or the RF 1 broker is stated with that
condition.

## 6. What this protocol does not do
- It does not change production SQL, schema or settings, or tune either system.
- It does not compare equal total resources.
- It does not test failures: parking and quarantine invalidate the trial.
- It does not run the concurrent sweeper or the recovery worker in an official trial.
- It does not claim commit-time latency.
