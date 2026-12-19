# LedgerFlow synchronous baseline (V1): engineering report, Stage 1H.1

Date: 2026-12-19 · Commit benchmarked: `7168d8dce5ce19814ff85fed1f0f6ae54b70f625` (clean tree, every trial) ·
Harness: LedgerBench 1.1.0, result schema `ledgerbench.result.v2` · Raw results: `docs/benchmark-results/1h1/`

## 1. Summary

| | 200 events/s (operating point) | 250 events/s (near-saturation comparison point) |
|---|---|---|
| Trials (all valid, all audits clean) | 3 of 3 **sustained** | 2 of 3 **sustained**, 1 **generator-limited** (one 149 ms generator stall) |
| Delivery throughput completed in the window | 200.0 /s (all three 200.007) | 250.0 /s (250.017 to 250.093) |
| Financial operations started in the window (proxy) | 286.1 /s | 357.8 /s |
| HTTP p99 from send | 20.1 ms (19.0 to 21.0) | 104.0 ms (101.0 to 109.3) |
| HTTP p99 from scheduled arrival | 23.6 ms (22.0 to 24.1) | **3,970 ms (2,887 to 5,091)** |
| Backlog in the window | max 3 (2 to 4), flat | max 1,139 (844 to 1,405) early in the window, then drained to 0 |
| Database CPU (limit 2 cores), window mean | 0.35 cores | 0.50 cores |
| Drain after the last arrival | 0.82 s (0.81 to 0.84) | 0.81 s (0.79 to 0.82) |

Median (min to max) of three independent trials. Each trial used 92,500 events with a 60 s warm-up and a 300 s window,
on the same dataset and checksum, a fresh disposable database, and AC power.

Three findings matter more than the headline figures:

1. **Each fresh database starts in a slow regime, which ends at the first autoanalyze.** Three V2 commit-time
   constraint triggers sum `allocations` by `invoice_id` or `payment_id` without `tenant_id`. The table's only indexes
   lead with `tenant_id`. Until autovacuum first analyzes `allocations`, PostgreSQL plans these lookups as
   **sequential scans**, so the cost per request grows with the table: 45,964 sequential scans read 160 million tuples
   in the observed run. After the first autoanalyze (about 84 to 98 s after the first arrival in every run where it was seen), the
   planner switches to an index (skip) scan and database CPU falls by a factor of 4 to 6. The 60 s warm-up ends inside
   this regime, so the first ~25 to 30 s of every measurement window are still in it.
2. **What saturates is that transient, not the steady state.** At 250/s the database reaches its 2-CPU limit during
   the transient (1.93 to 2.07 cores in seconds 60 to 85), queues up to 1,405 arrivals and drains within about 30 s.
   That queue is all of the 250/s tail latency. After the transient, 250/s used about 0.35 database cores and 200/s
   about 0.27. **Steady-state throughput is at least 250 events/s under the tested conditions**: 250/s, the highest
   rate tested over the full schedule, was held after the transient in all three official trials. **The maximum
   capacity was not measured.** These results set no capacity ceiling and do not show that any higher rate can be
   sustained.
3. **No financial discrepancy in any valid trial.** 29 trials were run: **28 valid** (6 official, 22 exploratory)
   and **1 invalid**. In all 28 valid trials the LedgerSim dashboards, `FinancialValidation.validateFinal`,
   `BusinessPostingAudit`, `LedgerAudit`, the raw row counts and every response matched the ground truth. The invalid
   trial is the exploratory diagnostic `diag-250-full-observed`, ruined by a 258 s host idle sleep (section 4.3). Its
   benchmark result is excluded from every performance and correctness figure in this report. Only its read-only
   observer output (table scan counters and query plans, section 5.2) is used, as evidence of the plan change. It has no structural ledger
   violation; its 56 findings are rows missing because their requests were rejected.

| Trials | Count | Used for figures |
|---|---|---|
| Official (`--kind benchmark`), AC power | 6, all valid | yes: sections 1 and 6 |
| Exploratory calibration and probes, AC power | 10, all valid | calibration only: section 4.2 |
| Exploratory on battery (Low Power Mode on), including one observer diagnostic | 12, all valid | evidence only: sections 4.1 and 5.2 |
| Exploratory on battery, **invalid** (host idle sleep) | 1 | **no** (its observer's scan counters and plans only: 5.2); section 4.3 |

So the 250/s verdicts are "sustained" under the harness rules (a backlog that shrinks across the window counts as
stable), but with multi-second tail latency from the startup transient. The 250/s figures must not be quoted as
steady-state latency at 250/s.

## 2. System and environment

| Item | Value |
|---|---|
| System under test | V1 synchronous baseline: HTTP -> Spring MVC -> JDBC transactions -> PostgreSQL (`SyncSystem`) |
| Host | Apple M3, 8 cores, 24 GiB, macOS 15.6, **AC power, Low Power Mode off** (official runs and the AC calibration) |
| Docker | Docker Desktop 29.8.0, 8 CPUs / 7.75 GiB VM (unchanged). Ten unrelated containers were running and idle (~0% CPU); none were touched |
| Database | `postgres:18.7-trixie` (image `sha256:3eab16bc...`), PostgreSQL 18.7 aarch64, container limits **2 CPUs, 1 GiB**; `shared_buffers` 128MB, `max_wal_size` 1GB, `checkpoint_timeout` 5min, `wal_sync_method` fdatasync (all defaults) |
| Durability and integrity (verified per trial) | `fsync`, `synchronous_commit`, `full_page_writes`, `data_checksums` on; 5 migrations; the 28 integrity triggers present and enabled; runtime role restricted; application session re-checked over JDBC |
| API | Temurin 25.0.5.1, `-Xms512m -Xmx1g`, default G1, Hikari pool 10 (application default); jar SHA-256 `84d5567fd5d2f965...` (identical in every official trial) |
| Generator | LedgerBench (Python 3.14.6), open loop, 16 keyed workers, max backlog 2,000, no retries, request timeout 30 s |
| Same machine | generator, API and database share one laptop |

## 3. Methodology

**Protocol (official runs).** `python3 -m ledgerbench run --events 92500 --rate {200,250} --warmup 60 --duration 300
--max-run-s 1200 --kind benchmark` (seed 20261219, 5 skewed tenants: the defaults). The runner
`benchmarks/protocols/1h1-run.sh`, wrapped in `caffeinate -i -s`, refuses to start a trial unless the tree is clean, no
benchmark container or volume is left over, and the host is on AC with Low Power Mode off. (During the 1H.1 trials the
runner's leftover check looked only at the `containers:` line of `ledgerbench resources`. After review it was corrected
to check volumes too, query docker directly and fail if inspection fails. Every trial's own cleanup verified its
container and volume gone, and none remained after the runs.) Trials ran sequentially,
with nothing else (no Maven) running, in the order 200, 250, 200, 250, 200, 250, so slow drift of the host affects both
configurations alike. Every trial provisioned and destroyed its own `ledgerflow-bench-<run-id>` database; the live
`ledgerflow-postgres` was never used.

**Dataset sizing.** About 100K events was the target. The calibration (section 4) showed the original rates assumed a
higher capacity, so the dataset was sized to the schedule instead, as agreed with the owner: 250/s x 370 s = **92,500
events**. The same dataset serves both configurations, so the 200/s trials deliver a 102 s unmeasured tail. Workload
SHA-256 `fbda883fd304...`, `events.jsonl` SHA-256 `ac9a5bc0bd25c1a8...`; identical in all six trials.

**`--max-run-s 1200`** replaces the default hang bound (schedule length + 120 s) for both configurations, in case the
transient made the tail slow. It does not affect any measurement or verdict, and no trial came near it (longest 462.5 s).

**Verdict classes** (`trials.json`): *invalid* (harness verdict INVALID); *sustained* (harness "VALID, sustained");
*generator-limited* (valid, and the only not-sustained reason is the generator's own lag: p99 over 10 ms or max over 100 ms,
measured over the whole run); *saturated* (valid, with any other reason: shed arrivals, under 98% completed in the
window, or a growing backlog). The harness criteria were not changed.

**Metrics.** These are as defined in `docs/benchmarking.md`. Delivery throughput is HTTP completions. Financial
operations and reconciliation latency are **transaction-start proxies**. Latency is for the window's arrival cohort,
both from send and from the scheduled arrival. Resources are sampled every 3 s, about 100 samples per window.

## 4. Calibration (exploratory, not headline)

Short trials: 24,000 events, 20 s warm-up, 60 s window. All runs are kept in `docs/benchmark-results/1h1/exploratory/`.

### 4.1 Battery power, Low Power Mode on (first pass)

The host turned out to be on battery, where its power profile enables Low Power Mode (`pmset lowpowermode 1`; 0 on AC).
These runs are a power-limited CPU and are kept only as evidence; they were superseded by 4.2.

| Rate | Trials | Class | Completed in window /s | p99 from schedule (ms) | Backlog max | DB CPU mean (cores) |
|---|---|---|---|---|---|---|
| 100 | 3 | sustained x3 | 100.0 | 34 / 445 / 1,078 | 1 / 47 / 105 | 0.53 to 0.65 |
| 150 | 3 (+1 observed) | sustained x3 | 150.0 | 41 to 45 | 2 | 0.92 to 1.04 |
| 200 | 2 | saturated x2 | 176.1, 177.4 | 9,434 / 10,014 | 1,340 / 1,414 | 1.74 / 1.75 |
| 250 | 1 | saturated | 192.3 | 13,769 | 1,994 | 2.04 |
| 300 | 1 | saturated | 179.6 | 13,498 | 1,998 | 2.05 |
| 150, full schedule (55,500 events, 60 + 300 s) | 1 | sustained | 150.0 | 31 | 5 | 0.42 |
| 250, full schedule, with observer | 1 | **INVALID** (host slept, 4.3) | | | | |

### 4.2 AC power, Low Power Mode off (the basis for the selection)

| Rate | Trials | Class | Completed in window /s | p99 from schedule (ms) | Backlog max | DB CPU mean (cores) | Shed |
|---|---|---|---|---|---|---|---|
| 100 | 1 | sustained | 100.0 | 23 | 1 | 0.32 | 0 |
| **200** | 3 | **sustained x3** | 200.0 | 31 / 340 / 30 | 2 / 50 / 2 | 0.88 to 0.97 | 0 |
| 250 | 3 | saturated x3 | 226.2 / 225.6 / 237.6 | 8,289 / 8,456 / 4,341 | 1,408 / 1,440 / 732 | 1.43 to 1.56 | 94 / 121 / 0 |
| 300 | 1 | saturated | 249.8 | 10,844 | 1,993 | 1.77 | 1,013 |
| 200, full schedule (74,000 events) | 1 | generator-limited (one 100.5 ms generator stall) | 200.0 | 22 | 9 | 0.35 | 0 |
| 250, full schedule (92,500 events) | 1 | saturated (58 shed in the transient) | 250.0 | 6,930 | 1,853 | 0.52 | 58 |

**Highest reproducibly sustainable tested arrival rate:** **200/s** on AC (3 of 3 short trials and 3 of 3 official
trials), and 150/s on battery with Low Power Mode on. Because 250/s saturated in 3 of 3 short trials and shed in the
full-length probe, it was chosen as the near-saturation comparison point.

A short (80 s) trial lies almost entirely inside the startup transient (section 5). So these calibration rates
describe the transient, not the steady state, and a short trial is *more* pessimistic than a full one. That is why
250/s, which saturates in short trials, sheds only a little or not at all over the full schedule.

### 4.3 The invalid run: a host idle sleep

`diag-250-full-observed` (battery) was judged **INVALID**: 6 genuine failures, 1 mismatch, 39 dashboard differences and
56 validation findings. The power log shows `Entering Sleep state due to 'Idle Sleep' ... 258 secs` at 14:41:14 and a
wake at 14:45:32 (local time). The API logged `Connection is not available, request timed out after 256675ms` and
`Thread starvation or clock leap detected (housekeeper delta=4m46s)`. Five requests got HTTP 500, and their effects (and
one dependent wake-up) never happened. `LedgerAudit` reported no violations. Every finding is a count or sum short by
exactly those requests. The harness was right to reject the run. The excerpts are in
`diagnostics/diag-250-full-observed/`. Afterwards every batch ran under `caffeinate -i -s` on AC, and the power log
shows no sleep inside any later trial.

## 5. Bottleneck evidence

### 5.1 Database saturation, not the generator

In every saturated run, the database container ran at its 2-CPU limit (1.93 to 2.18 cores in the saturated phase). The
generator used 0.05 to 0.09 cores, and its scheduler stayed on time: lag p99 of 1.0 to 2.5 ms in every saturated run.
The arrivals that were "sent" late were not late because of the generator. With keyed workers, each worker waits for
its previous response, so a slow system holds arrivals in the queue. The API used 0.15 to 0.32 cores. There were no
lock waiters, no ungranted locks and no deadlocks in any sample; the sampler takes one sample every 3 s and can miss
short waits.

The two **generator-limited** verdicts (`probeac-200-full`, `baseline-250-t1`) are different. Each is a single
scheduler stall (100.5 ms and 149 ms max lateness; p99 2.4 ms and 1.9 ms), with a stable backlog and every other
criterion met. The harness measures generator lag over the whole run, so the stall may have happened outside the
window. These runs say nothing against the system; they show that the Python generator on a shared laptop sometimes
stalls.

### 5.2 Why the database saturates: a sequential scan until the first autoanalyze

A read-only observer (`docker exec ... psql` against the benchmark container) watched two diagnostic runs: the valid
`diag-150-observed` and the invalid `diag-250-full-observed`. From the invalid run, only the observer's counters and
plans are used. The autoanalyze (14:41:09 local time) came before the host slept at 14:41:14. The index-scan plans
and the flat scan counter were observed after the wake at 14:45:32, and match the valid official trials (below).

- `pg_stat_user_tables`: `allocations` had **38,953 sequential scans reading 115.5M tuples while it held 5,939 rows**
  (150/s), and 45,964 scans reading 160.0M tuples (250/s). In both runs every other table was read through indexes.
- Its sequential-scan count **stopped growing at the first autoanalyze** of `allocations` (21:41:09 UTC, about 98 s
  after the first arrival). It then rose by 2 per sample (the observer's own queries), while index scans grew from
  32K to over 960K.
- `EXPLAIN` (without ANALYZE) of the triggers' lookup, `sum(amount_minor) FROM allocations WHERE invoice_id = <id>`
  (and `payment_id`): `Seq Scan on allocations` up to 14:41:04 local time, then `Index Scan using
  allocations_invoice_idx` / `allocations_one_per_payment_invoice` with `Index Cond: (invoice_id = ...)`. That is
  PostgreSQL 18's B-tree skip scan over the leading `tenant_id` column.
- The source is `ledger_verify_invoice_allocation` / `ledger_verify_payment_allocation` in
  `V2__ledger_core_schema.sql`. They are called by the deferred constraint triggers `allocations_verify_totals`,
  `invoices_verify_allocation_totals` and `payments_verify_allocation_totals` at every commit that touches an
  allocation, an invoice counter or a payment counter. Their queries omit `tenant_id`, and `allocations` has no index
  that leads with `invoice_id` or `payment_id`.

Confirmation without an observer, in every official trial:

| | DB CPU, sampler time 60 to 85 s (transient) | Drop | DB CPU, 100 to 360 s (steady) | Backlog above 50 until |
|---|---|---|---|---|
| 200/s x3 | 1.22 to 1.34 cores | at about 87 s | 0.27 cores (max 0.28 to 0.51) | never (max 2 to 4) |
| 250/s x3 | 1.93 to 2.07 cores | at about 90 s | 0.35 to 0.36 cores (max 0.38 to 0.67) | 88 to 89 s (peak at about 86.5 s) |

The drop comes at about the same time (84 to 98 s) whatever the rate (100 to 250/s) and the data volume. That fits
the autovacuum launcher's 60 s cycle on a new database, not a size threshold. After the drop, completions per second
stay within 245 to 254 (at 250/s) and 197 to 203 (at 200/s) for the rest of the run.

This also explains 1H.0: its 400/s rehearsal (a 25 s schedule) ran entirely inside the transient. The "database
container's CPU limit" it pointed to was this sequential scan.

### 5.3 What the transient costs at each operating point

- 200/s: the transient uses up to 1.67 cores but never exceeds capacity; the backlog never goes above 4.
- 250/s: capacity during the transient drops below 250/s (about 192 to 208 completions per second in seconds 70 to 80).
  The backlog grows to 844 to 1,405, the oldest queued arrivals wait up to 7.0 s, and after the drop the system catches
  up at up to ~345/s. The scheduled-arrival p95/p99/max of the 250/s trials measure that event. Latency from send stays
  low (p50 5.7 ms; p99 about 104 ms, because requests queue in the Hikari pool during the transient).

## 6. Official results in full

Median, then (min to max), of three trials each. Per-trial values are in `docs/benchmark-results/1h1/trials.json`
and in the result files.

| Metric | 200/s | 250/s |
|---|---|---|
| Arrivals in the window (cohort) /s | 200.0 | 250.0 |
| Sent in the window /s | 200.003 (all three) | 250.000 (250.000 to 250.057) |
| Completed in the window /s | 200.007 (all three) | 250.017 (250.017 to 250.093) |
| Financial operations started in the window /s (proxy) | 286.13 (286.12 to 286.13) | 357.81 (357.81 to 357.93) |
| HTTP from send, p50 / p95 / p99 / max (ms) | 5.58 / 12.7 / 20.1 / 63.8 (p99 19.0 to 21.0; max 63.1 to 82.6) | 5.69 / 37.7 / 104.0 / 290 (p95 33.1 to 65.8; p99 101.0 to 109.3; max 289 to 345) |
| HTTP from scheduled arrival, p50 / p95 / p99 / max (ms) | 7.16 / 14.6 / 23.6 / 96.7 (p99 22.0 to 24.1; max 64.0 to 107.8) | 6.35 / 1,227 / 3,970 / 5,795 (p95 816 to 2,274; p99 2,887 to 5,091; max 4,794 to 7,028) |
| Reconciliation latency proxy, p99: payment after invoice / wake-up (ms) | 9.7 to 10.6 / 18.4 to 19.5 | 63.9 to 65.5 / 74.5 to 82.2 |
| Generator lag p99 / max (ms) | 2.44 / 28.8 (max 19.9 to 64.8) | 1.91 / 11.1 (max 8.4 to **149.1**) |
| Backlog: window start / end / max / mean | 0 / 0 (0 to 1) / 3 (2 to 4) / 0.28 | 1 (0 to 17) / 0 / 1,139 (844 to 1,405) / 39 (28 to 62) |
| Backlog slope (/s) and growth over the window | about 0 / -0.12 | -0.67 (-1.07 to -0.48) / -391 (-618 to -278) |
| Shed arrivals | 0 | 0 |
| DB CPU, window mean / max (cores; limit 2) | 0.35 (0.35 to 0.36) / 1.66 (1.54 to 1.67) | 0.50 (0.50 to 0.51) / 2.12 (2.11 to 2.18) |
| DB memory max | 240 MiB | 243 to 245 MiB |
| DB active backends, mean / max | 0.95 / 3 to 5 | 1.67 / 8 to 10 |
| Lock waiters / ungranted locks / deadlocks | 0 / 0 / 0 | 0 / 0 / 0 |
| API CPU mean / max (cores) | 0.19 / 0.24 | 0.16 / 0.36 |
| API RSS max | 610 MiB (609 to 625) | 619 MiB (616 to 619) |
| GC pauses in the window: total / max (ms) | 137 to 145 / 13.7 to 14.2 | 90 to 95 / 12.7 to 12.9 |
| Generator CPU (cores) | 0.085 | 0.069 |
| Container block writes in the window | 1,834 MB | 2,269 to 2,274 MB |
| Whole run: commits / WAL / fsyncs (pg_stat_io) | 554.4K / 521 MB / 162.6K | 554.2K / 525 MB / 161.5K |
| Drain after the last arrival (s) | 0.82 (0.81 to 0.84) | 0.81 (0.79 to 0.82) |

Business totals, identical in all six trials and equal to the truth: 92,500 deliveries; 36,549 unique invoices;
51,202 unique accepted payments; 1,060 legitimate duplicate payment deliveries; 504 conflicting payment deliveries;
998 event-id conflicts recorded; 44,697 allocations. At the end, 2,449 payments await an invoice (a legitimate resting
state) and 10,078 review items are open. The delivery accounting was 91,118 first-attempt successes and 1,382 expected
conflicts, with no mismatches, failures or retries.

## 7. Correctness

Every trial ran the full set of harness checks after the drain, with the API stopped: dashboards against `truth.json`,
`FinancialValidation.validateFinal` and `BusinessPostingAudit` per tenant, `LedgerAudit`, raw row counts, every response
against `expected.jsonl`, and the application session's durability settings over JDBC. The official trials had 0
dashboard differences and 0 Java findings, the session settings were confirmed, and cleanup was verified. The same
holds for all 22 valid exploratory trials. The single invalid trial (4.3) failed these checks and is excluded.

## 8. Configurations kept for Stage 2

To compare directly, reuse: commit `7168d8d` as the V1 reference; `--events 92500 --seed 20261219 --tenants 5
--distribution skewed` (workload `fbda883fd304...`); `--rate 200` and `--rate 250`; `--warmup 60 --duration 300
--max-run-s 1200`; workers 16, max backlog 2,000, no retries, timeout 30 s; database 2 CPUs / 1 GiB with default
settings; API `-Xms512m -Xmx1g`, Hikari 10; AC power, Low Power Mode off, `caffeinate`; sequential, interleaved, three
trials; `benchmarks/protocols/1h1-run.sh`. For an asynchronous system, "delivery throughput" is acknowledgement
throughput, so financial completion must be compared using the database figures (`docs/benchmarking.md`).

**Stage 2H requirement: a paired post-autoanalyze comparison.** Stage 2H must benchmark the synchronous V1 and the
distributed variant as a pair, with identical warm-up and resource conditions: the same dataset and checksum, rates,
database limits, JVM and pool settings, host power state and trial count. The warm-up must extend past the first
autoanalyze of `allocations`, so that both systems are measured in the steady state; verify this per trial (for
example, from the database CPU drop or `pg_stat_user_tables.last_autoanalyze`). Run the systems interleaved. The
1H.1 results above (60 s warm-up, which ends inside the transient) stay the reference for the transient.

**The startup transient affects any comparison.** Stage 2 runs on the same V2 triggers, so it will hit the same
pre-autoanalyze regime unless the schema or the procedure changes. Compare like with like, and report whether a
difference comes from the transient or from the architecture.

## 9. Limitations

- **The maximum capacity was not measured.** Steady-state throughput is at least 250 events/s under the tested
  conditions; nothing here bounds it from above or shows that more is sustainable. Measuring it needs a warm-up past
  the first autoanalyze and rates above 250/s; neither was in this stage's protocol (see the Stage 2H requirement in
  section 8).
- **The window includes the transient.** About 25 to 30 s of each 300 s window are before the first autoanalyze. A
  shrinking backlog counts as "stable" under the harness rules, which is why 250/s is "sustained" with p99 from schedule
  of 2.9 to 5.1 s.
- **The autoanalyze timing is not controlled.** It depends on the autovacuum launcher's schedule relative to database
  creation. It was 84 to 98 s in every run observed here, but it could differ on other hosts.
- **One machine** hosts the generator, the API and the database. A Python generator (0.06 to 0.09 cores) shares the
  CPU and occasionally stalls (two stalls over 100 ms in 10 full-schedule runs). There was no k6 cross-check; k6 is not
  installed.
- Ten unrelated containers were running (idle). Host load averaged 2 to 5 before the trials, and one exploratory trial
  (`calac-300-a`) started at a load of 14.5 from other activity. Thermal state and page cache are not controlled. The
  battery was charging (90% to 100%) during the AC calibration and the first official trials.
- The power state is recorded by the runner (`trials.json`), not in the harness result schema.
- Resources are sampled every 3 s: short spikes and short lock waits can be missed.
- Per-window financial throughput and reconciliation latency are transaction-start proxies, not commit figures.
- The dataset is 92,500 events, not 100K, and the 200/s trials deliver an unmeasured 102 s tail.
- The observer-attached diagnostic runs (`diag-*`) add load; they are used only to explain the cause, never for numbers.
- One tenant layout (5, skewed). The skip scan's cost grows with the number of distinct tenants, and that was not
  tested.

## 10. Follow-ups

No production code, migration, harness code or Docker setting was changed. These options are recorded for the owner
to decide on; none is implemented:

- **Stage 4 task (recorded):** tenant-qualify the allocation-total lookups in the V2 trigger functions
  (`ledger_verify_invoice_allocation`, `ledger_verify_payment_allocation`), so that they use the `(tenant_id, ...)`
  indexes from the first commit. This needs a new append-only migration (the existing ones stay unchanged), an ADR, and
  before/after measurements under the same protocol.
- Or change the benchmark procedure so a fresh database is analyzed before measuring (for example `ANALYZE` after
  provisioning, or a warm-up past the first autoanalyze). That is a harness or protocol change, it alters what "a
  fresh database" means, and it needs an explicit decision.
- **Stage 2H requirement (recorded):** the paired post-autoanalyze synchronous-versus-distributed benchmark of section 8.
