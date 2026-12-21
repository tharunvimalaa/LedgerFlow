# LedgerFlow synchronous versus distributed: engineering report, Stage 2H.1

Date: 2026-12-21 · Commit benchmarked: `c801730e4800d6a9151901b2253ad3ed5fd3f0bb` (clean tree, every trial) ·
Harness: LedgerBench 2.0.0, result schema `ledgerbench.result.v3` · Protocol: [`benchmark-protocol-2h1.md`](benchmark-protocol-2h1.md) ·
Decision record: [ADR-0023](decisions/0023-paired-synchronous-distributed-benchmark.md) ·
Raw results: `docs/benchmark-results/2h1/` (26 results, runner logs in `logs/`)

## 1. Summary

26 trials were run: 5 calibration, 12 official headline (6 interleaved pairs) and 9 worker-replica trials. **All 26 were
valid** (every audit clean, cleanup verified, no host sleep, steady-state rule met). None was discarded or replaced.
The measurements do **not** show the distributed architecture to be faster. On this host, for this workload:

| Question | What the trials show |
|---|---|
| **Committed financial throughput** (200 and 250/s) | **Effectively equal at the two offered rates tested.** This is not a statement that the architectures have equal maximum capacity, which was not measured. Both systems committed the whole offered load: 286.5 versus 286.7 effects/s at 200/s, and 358.2 versus 358.2 at 250/s (medians, ranges within 0.4%). |
| **HTTP acknowledgement latency** | At 200/s the distributed API answers faster at the median (p50 from send 3.98 ms versus 5.26 ms; the ranges do not overlap) but not in the tail (p95 and p99 ranges overlap). At 250/s there is no p50 difference, and the distributed p95 and p99 medians are *higher* (21.6 versus 13.5 ms; 63 versus 23 ms), with overlapping ranges. Two of three distributed trials at 250/s had short in-window stalls (queue peaks 287 and 999; scheduled-arrival p99 486 ms and 3,558 ms); none of the six synchronous trials had one. This is acknowledgement, not completion. |
| **Completion** | The synchronous 200 is committed when it is answered. The distributed system completes later: median 316 to 511 ms after acceptance at 200 and 250/s, p99 572 to 5,936 ms (start-time proxies). In steady state about 75 to 110 notifications are in flight (Little's law: 0.33 s at 200/s, 0.65 s at 250/s). |
| **Drain after the last arrival** | 0.8 s (synchronous) versus 3.0 to 3.6 s (distributed). The audit sweeper found nothing to repair in any distributed trial. |
| **Whole-system resources** | The distributed system used about **1.9 to 2.0 times the CPU** (0.48 to 0.90 cores at 200/s; 0.69 to 1.39 at 250/s), **2.4 times the memory** (about 0.9 to 2.2 GiB) and **1.7 times the database block writes**, for the same committed effects. Effects per second per system core: 601 versus 318 at 200/s, 523 versus 257 at 250/s. About three quarters of the extra CPU is in PostgreSQL, not in the workers, relay or broker. |
| **Worker replicas at 300/s** | The database (2 CPUs) is the shared limit. Workers used 0.07 to 0.18 cores each. With 1 replica the end-to-end backlog behaved three different ways in three trials (clean, one large warm-up backlog drained late, diverged). With 2 replicas it stayed bounded in 3 of 3 trials, and with 3 in 1 of 1. With 4 it diverged (1 trial), with the database at 1.95 of 2 cores. More replicas did not raise capacity beyond what the database allows. |

**Validity is not capacity.** All 12 headline trials are *valid* measurements (audits clean, conditions met). Of them 8
were *sustained* and 4 were *not sustained* (synchronous 200/s 3 of 3, distributed 200/s 2 of 3, synchronous 250/s 1 of 3,
distributed 250/s 2 of 3). The 4 not-sustained trials are 3 where the load generator fell behind its schedule and 1 with
59 arrivals shed in the warm-up. "Sustained" is a harness verdict that includes generator health, so it is not a
capacity measure of either system.

The two systems ran from one commit, one dataset and one host, in an ABBA order, so the comparison is paired. The limits
are in section 8. The two most important are that **3 trials per cell is a small sample** and that **the maximum
capacity of either system was not found**: 300/s was the highest rate tried, and the shedding that made 300/s "not
sustained" happened in the warm-up transient for every system.

### Independently verified aggregates
Summed over the 26 result files (and independently re-derived from them): **3,486,000** cumulative event deliveries,
**4,993,468** cumulative durable financial effects (invoices + payments + allocations at the end of each trial),
**53,267** expected conflicts, **0** unexpected failures, **0** mismatches, and **0** financial validation findings
(Java findings, dashboard differences and ledger-audit violations). These totals are across **repeated synthetic
workloads in 26 separate disposable databases**. They are not one database, one dataset or independent samples, and
they are not evidence about real-money data.

## 2. Method as run

Executed from `benchmarks/protocols/2h1-run.sh` under `caffeinate -i -s -d`, one trial at a time, 30 s apart. Before every
trial the runner checked the tree, leftovers, AC power, Low Power Mode and the sleep assertion.

| Item | Value |
|---|---|
| Host | Apple M3, 8 cores, 24 GiB, macOS 15.6, **AC power, Low Power Mode 0** (checked at the start and end of every trial by the harness; no thermal or performance warning recorded) |
| Docker | Desktop 29.8.0, 8 CPUs / 7.75 GiB VM. Unrelated containers (`freellmapi`, `redis`, `phpmyadmin`, the Supabase stack) and the live `ledgerflow-postgres` kept running and were not touched |
| Database | `postgres:18.7-trixie` (`sha256:3eab16bc...`), 2 CPUs / 1 GiB, defaults, guards verified |
| API | `-Xms512m -Xmx1g`, Hikari 10. Jar SHA-256 `9428f381...` (identical in every trial) |
| Distributed | Kafka 4.4.0 (1 CPU / 1 GiB, RF 1, 2 × 8 partitions), relay and workers `-Xms128m -Xmx256m`, 1 consumer thread and 4 processing threads per worker; worker jar `194047ca...`; sweeper `audit` |
| Generator | 16 workers, backlog 2,000, no retries, timeout 30 s; seed 20261219, 5 skewed tenants |
| Datasets | Headline 150,000 events (workload `2114165c2bc9d2ee`); Phase D 144,000 = 300 × 480 (`ef3a3438f970ebb3`). Verified identical across the pair (`ledgerbench pair`) |
| Windows | Headline and Phase D: 150 s warm-up, 300 s window. Calibration: 150 s warm-up, 120 s window |
| Trial order | Phase C ABBA as in the protocol (section 4 of it). Phase D: replicas 1, 3, 2, 4, then the synchronous reference; then the repeat series 2, 1, 1, 2 |

### Deviations and notes (none changes the methodology)
1. **Two launch attempts failed before any trial started.** The first (a detached `nohup` launch) produced no log and no
   process, and I did not determine why. The second failed because my wrapper passed the runner a relative log path
   while the runner changes into `benchmarks/`, so every log redirect failed and `ledgerbench` never ran. Neither
   created a resource (the preflight was `ok` before the third, successful launch). I re-launched with an absolute path.
2. **Calibration gap-fill.** Phase B says to go upward from 300/s and stop at the first rate neither system sustains.
   Neither did at 300/s, which left no sustained lower bound, so `R_sync` and `R_dist1` were unbracketed. I added one
   pair at 250/s and one synchronous trial at 200/s (same exploratory settings), which brackets both rates within the
   protocol's 50/s resolution. No other rate was tried.
3. **`R_rep` = 300.** It is the lowest calibrated rate at which the 1-replica distributed system was not sustained, as
   Phase D defines it, so the dataset is 300 × 480 = 144,000 events.
4. **Phase D repeat rule.** The protocol says to repeat "the two most informative configurations twice more,
   interleaved" if the replica count makes a difference larger than the Phase C spread. It did (effects 413.8 versus
   429.9 /s, a gap far over Phase C's 0.4%). I repeated 1 and 2 replicas, the contrast that decides what `R_rep`
   means, in the order 2, 1, 1, 2. **3 and 4 replicas have one trial each.**
5. **Synchronous reference position.** The protocol requires it in the same session as Phase D but gives no order. I ran
   it last, so it is not interleaved with the replica trials. Its single result is therefore indicative.
6. **"No other workload" was only approximately met.** The user's desktop applications (Terminal, Safari, Mail, the
   ChatGPT app and similar) stayed open and are not mine to close. One was using about 50% of a core at preflight. The
   host 1-minute load average during the windows was 5 to 10 (synchronous 5.1 to 5.7, distributed 5.1 to 10.2), which
   includes the system under test, the generator and the observers.
7. I started one extra `caffeinate -i -s -d -t 50400` for the whole series (in addition to the runner's own), and stopped
   it, by its pid, at the end.

## 3. Calibration (Phase B, exploratory)

**Table D. Calibration trials (150 s warm-up, 120 s window).**

| Trial | System | Rate | Verdict | Run id | Shed | Window effects/s | E2E backlog stable | Notes |
|---|---|---|---|---|---|---|---|---|
| c-300-s | sync | 300 | not sustained: saturated: 4281 arrivals were shed and delivered after the window | `20261221t031000-eaed` | 4281 | 429.7 | – | warm-up peak queue 1997 |
| c-300-d | distributed | 300 | not sustained: saturated: 1311 arrivals were shed and delivered after the window | `20261221t031605-f281` | 1311 | 429.8 | True | warm-up peak queue 1992 |
| c-250-d | distributed | 250 | sustained | `20261221t032323-6132` | 0 | 357.9 | True | warm-up peak queue 752 |
| c-250-s | sync | 250 | not sustained: saturated: 11 arrivals were shed and delivered after the window | `20261221t032942-904a` | 11 | 357.7 | – | warm-up peak queue 1574 |
| c-200-s | sync | 200 | not sustained: the load generator itself fell behind its schedule | `20261221t033621-2e0a` | 0 | 286.6 | – | warm-up peak queue 152 |


- **300/s: neither system sustained it.** Both shed arrivals, and every one of those arrivals was shed in the warm-up
  transient (before about 86 s after the first arrival, the first autoanalyze of `allocations`), never in the window:
  `shed_in_measure_window` is 0 in every trial of this report. Both systems delivered the whole offered load in the
  window (429.7 and 429.8 effects/s).
- **250/s: the distributed system was sustained and the synchronous one was not** (11 arrivals shed at 82 to 86 s).
  In the full-length headline trials, 250/s was sustained by 2 of 3 distributed trials and 1 of 3 synchronous trials
  (section 4.2).
- **200/s: the synchronous trial was "not sustained" because the generator fell behind its schedule**, with no shedding
  and a warm-up peak queue of only 152. In the headline trials the synchronous system was sustained 3 of 3 at 200/s.
  The one-trial calibration verdicts are therefore noisy.
- **Result.** `R_sync` is at least 200/s (3 of 3 headline trials) and below 300/s. `R_dist1` is at least 250/s (1
  calibration, 2 of 3 headline trials) and below 300/s (0 of 4 at 300/s with 1 replica: `c-300-d`, `r-300-d-1`, `-b`,
  `-c`). The reason for being "not sustained" at 300/s was the warm-up transient for both systems. Within the window,
  the 1-replica distributed system additionally let its end-to-end backlog grow in 1 of 4 trials (`r-300-d-1`).

## 4. Headline comparison (Phase C, official)

**Table A. Headline medians (median, then min–max of 3 trials).**

| Measure | 200/s sync | 200/s distributed | 250/s sync | 250/s distributed |
|---|---|---|---|---|
| HTTP offered / sent in window (per s) | 200.0 (200.0–200.0) | 200.0 (200.0–200.0) | 250.0 (250.0–250.0) | 250.0 (250.0–250.0) |
| HTTP completed in window (per s) | 200.0 (200.0–200.0) | 200.0 (200.0–200.0) | 250.0 (250.0–250.0) | 250.0 (250.0–250.0) |
| HTTP p50 from send (ms) | 5.26 (5.21–5.42) | 3.98 (3.57–3.98) | 6.22 (5.10–6.81) | 5.31 (4.62–7.37) |
| HTTP p95 from send (ms) | 9.2 (9.2–9.7) | 7.9 (7.4–13.0) | 13.5 (9.7–15.2) | 21.6 (10.9–43.8) |
| HTTP p99 from send (ms) | 13.7 (13.7–14.9) | 11.7 (10.5–55.6) | 23.4 (14.4–27.1) | 63.2 (20.3–80.3) |
| HTTP p50 from scheduled arrival (ms) | 6.54 (6.16–6.74) | 5.00 (4.95–5.05) | 7.01 (6.29–7.67) | 6.04 (5.75–8.06) |
| HTTP p95 from scheduled arrival (ms) | 10.9 (10.3–11.1) | 8.6 (8.2–14.8) | 15.6 (11.1–17.7) | 42.9 (12.6–74.9) |
| HTTP p99 from scheduled arrival (ms) | 15.6 (14.9–16.7) | 13.3 (12.0–254.7) | 32.5 (16.2–38.8) | 486.3 (26.3–3,558.0) |
| Durable effects committed in window (per s) | 286.5 (286.5–286.5) | 286.7 (286.6–286.7) | 358.2 (358.1–358.2) | 358.2 (358.1–358.3) |
|   invoices (per s) | 79.2 (79.2–79.2) | 79.2 (79.2–79.2) | 99.0 (99.0–99.0) | 99.0 (99.0–99.0) |
|   payments (per s) | 110.6 (110.6–110.7) | 110.6 (110.6–110.7) | 138.3 (138.3–138.3) | 138.3 (138.3–138.3) |
|   allocations (per s) | 96.7 (96.7–96.7) | 96.8 (96.8–96.9) | 120.9 (120.9–120.9) | 120.9 (120.9–121.0) |
| Notifications accepted in window (per s) | – | 192.1 (192.1–192.1) | – | 240.1 (240.1–240.1) |
| Notifications completed in window (per s) | – | 192.1 (192.1–192.2) | – | 240.0 (239.9–240.2) |
| End-to-end backlog, max in window | – | 115 (113–639) | – | 1,061 (163–1,673) |
| End-to-end backlog, at window end | – | 75 (74–79) | – | 102 (82–111) |
| End-to-end backlog slope (per s) | – | -0.006 (-0.186–-0.002) | – | -0.021 (-0.644–0.065) |
| Little's-law mean completion delay (s) | – | 0.33 (0.33–0.40) | – | 0.65 (0.39–0.71) |
| Kafka lag in window, max | – | 112 (111–560) | – | 1,126 (175–1,534) |
| Kafka lag in window, mean | – | 27 (25–40) | – | 103 (42–134) |
| Kafka lag growth in window (per s) | – | 0.000 (0.000–0.000) | – | 0.000 (-0.312–0.000) |
| Drain after last arrival (s) | 0.85 (0.82–0.86) | 3.56 (2.88–3.64) | 0.83 (0.83–1.11) | 3.01 (2.92–3.02) |
| System CPU in window, mean (cores) | 0.48 (0.47–0.52) | 0.90 (0.82–0.98) | 0.69 (0.54–0.78) | 1.39 (1.32–1.71) |
| System CPU in window, max (cores) | 0.52 (0.50–1.06) | 1.71 (1.32–2.54) | 1.47 (0.62–1.69) | 3.12 (2.12–3.24) |
| System memory in window, max (MiB) | 883 (728–904) | 2,138 (1,967–2,173) | 890 (882–897) | 2,198 (2,129–2,207) |
|   API CPU mean (cores) | 0.159 (0.158–0.181) | 0.122 (0.101–0.147) | 0.187 (0.121–0.245) | 0.164 (0.161–0.193) |
|   Database CPU mean (cores of 2) | 0.319 (0.317–0.343) | 0.616 (0.597–0.714) | 0.497 (0.419–0.537) | 1.039 (0.965–1.288) |
|   Database CPU max (cores of 2) | 0.35 (0.34–0.93) | 1.42 (1.11–2.15) | 1.19 (0.48–1.38) | 2.23 (1.69–2.56) |
|   Relay CPU mean | – | 0.013 (0.012–0.013) | – | 0.018 (0.017–0.021) |
|   Kafka CPU mean (of 1) | – | 0.037 (0.035–0.038) | – | 0.052 (0.052–0.065) |
|   Worker CPU mean (all replicas) | 0.000 (0.000–0.000) | 0.091 (0.077–0.092) | 0.000 (0.000–0.000) | 0.124 (0.121–0.141) |
| DB active backends, mean | 0.81 (0.79–0.90) | 1.64 (1.53–1.92) | 1.45 (1.13–1.59) | 3.21 (2.53–4.37) |
| DB block writes in window (MB) | 1,877 (1,858–1,877) | 3,160 (3,150–3,200) | 2,340 (2,340–2,360) | 4,020 (4,020–4,070) |
| DB block reads in window (MB) | 0 (0–0) | 355 (346–355) | 119 (115–127) | 720 (667–789) |
| Kafka block writes in window (MB) | 0 (0–0) | 40 (38–40) | 0 (0–0) | 48 (48–48) |
| Effects per second per system core | 601 (547–603) | 318 (293–348) | 523 (458–664) | 257 (210–272) |
| First autoanalyze of `allocations` (s after first arrival) | 85.3 (84.6–85.4) | 70.5 (68.6–70.9) | 85.4 (85.3–85.4) | 70.4 (70.2–71.2) |


**Table B. Every headline trial, in run order.**

| Trial | Run id | Verdict | HTTP p99 send / sched (ms) | Effects/s (bounds) | Warm-up peak queue | Shed (all in warm-up) | In-window stalls (s after first arrival: peak queue) | E2E backlog max / end | Drain (s) | CPU mean (cores) |
|---|---|---|---|---|---|---|---|---|---|---|
| h-200-s-1 | `20261221t034256-4483` | sustained | 14.9 / 16.7 | 286.5 (286.4–288.3) | 76 | 0 | none | – / – | 0.85 | 0.52 |
| h-200-d-1 | `20261221t035632-7c4d` | not sustained: generator behind schedule | 55.6 / 254.7 | 286.7 (285.7–287.5) | 29 | 0 | 195–196: 230 | 639 / 79 | 2.88 | 0.98 |
| h-250-d-1 | `20261221t041027-d8ff` | sustained | 80.3 / 486.3 | 358.3 (357.6–360.0) | 839 | 0 | 160–162: 287 | 1,061 / 82 | 2.92 | 1.71 |
| h-250-s-1 | `20261221t042149-5ec6` | not sustained: generator behind schedule | 23.4 / 32.5 | 358.1 (357.7–360.1) | 1179 | 0 | none | – / – | 0.83 | 0.69 |
| h-200-d-2 | `20261221t043251-16d3` | sustained | 11.7 / 13.3 | 286.6 (286.3–288.2) | 398 | 0 | none | 113 / 74 | 3.64 | 0.90 |
| h-200-s-2 | `20261221t044645-b7bc` | sustained | 13.7 / 14.9 | 286.5 (286.1–287.9) | 17 | 0 | none | – / – | 0.82 | 0.47 |
| h-250-s-2 | `20261221t050016-c106` | sustained | 14.4 / 16.2 | 358.2 (357.6–359.9) | 1228 | 0 | none | – / – | 0.83 | 0.54 |
| h-250-d-2 | `20261221t051120-980d` | sustained | 20.3 / 26.3 | 358.1 (357.7–360.3) | 581 | 0 | none | 163 / 111 | 3.01 | 1.32 |
| h-200-s-3 | `20261221t052242-b4c4` | sustained | 13.7 / 15.6 | 286.5 (286.0–287.9) | 88 | 0 | none | – / – | 0.86 | 0.48 |
| h-200-d-3 | `20261221t053613-28e2` | sustained | 10.5 / 12.0 | 286.7 (285.4–287.3) | 22 | 0 | none | 115 / 75 | 3.56 | 0.82 |
| h-250-d-3 | `20261221t055007-6ab8` | not sustained: generator behind schedule | 63.2 / 3,558.0 | 358.2 (357.6–360.1) | 952 | 0 | 291–301: 999 | 1,673 / 102 | 3.02 | 1.39 |
| h-250-s-3 | `20261221t060132-457a` | not sustained: saturated: 59 arrivals were shed and delivered after the window | 27.1 / 38.8 | 358.2 (357.8–360.1) | 1797 | 59 | none | – / – | 1.11 | 0.78 |


### 4.1 Reading the headline results
- **Throughput.** The committed rate equals the offered rate in all 12 trials, with bounds under 1% wide. There is no
  throughput difference at 200 or 250/s: neither system was throughput-limited at these rates.
- **HTTP latency.** The distributed median acknowledgement is lower at 200/s (p50 3.98 versus 5.26 ms, ranges 3.57 to
  3.98 versus 5.21 to 5.42) and is not distinguishable at 250/s. In the tail, the distributed system is not better, and
  at 250/s its medians are worse (p99 from send 63.2 versus 23.4 ms; from scheduled arrival 486 versus 32.5 ms). Those
  ranges overlap, so with three trials I cannot call the tail difference established. What is clear is that 2 of 3
  distributed trials at 250/s had a short stall inside the window (`h-250-d-1` at 160 to 162 s, `h-250-d-3` at 291 to
  301 s, peak queue 287 and 999) and so did 1 of 3 at 200/s (`h-200-d-1`, 195 to 196 s, queue 230), whereas none of the 6
  synchronous trials had one. The cause was not measured (no PostgreSQL checkpoint or autovacuum log was captured), so I
  do not attribute it.
- **Warm-up transient.** Both systems queue arrivals before the first autoanalyze of `allocations`, which comes about
  85 s after the first arrival in the synchronous system and about 70 s in the distributed one (ranges 84.6 to 85.4 and
  68.6 to 71.2). At 250/s the peak warm-up queue was 1,179, 1,228 and 1,797 for the synchronous trials and 839, 581 and
  952 for the distributed ones, so in every pair the distributed peak was lower. At 200/s there is no pattern. A
  plausible reason is that the asynchronous API does not run the reconciliation and its allocation-total triggers inside
  the request, which I have not tested.
- **Completion.** The distributed numbers are acknowledgements; completion happens afterwards (Table E, section 7).
  The end-to-end backlog (accepted minus completed) was bounded in all six trials, with a final value of 74 to 111. Its
  maximum is not small: 113 to 639 at 200/s and 163 to 1,673 at 250/s, and the large values are the same stalls as above
  (Kafka lag max 560 and 1,534).
- **Drain.** 3.0 to 3.6 s of pipeline work remained after the last arrival, versus 0.8 s. Both are short because the
  system never fell behind at these rates.
- **Cost.** In the window, the extra CPU of the distributed system (+0.42 cores at 200/s, +0.70 at 250/s) is: database
  +0.30 and +0.54, workers 0.09 and 0.12, Kafka 0.04 and 0.05, relay 0.01 and 0.02, API −0.04 and −0.02 (medians; the
  parts sum to the total). The database does about twice the CPU work and 1.7 times the block writes for the same
  effects. The extra memory (+1.25 GiB at 200/s, +1.3 GiB at 250/s) is the broker, relay and worker JVMs. The
  architecture adds writes (an outbox row and a processed-event marker per notification, and the pending-evaluation
  state). I have not isolated which of them costs how much.
- **Both systems' correctness held.** All audits were clean in all 12 trials (section 6).

### 4.2 Sustained verdicts
| | Sustained | Not sustained (reason) |
|---|---|---|
| 200/s synchronous | 3 of 3 | – |
| 200/s distributed | 2 of 3 | `h-200-d-1`: generator behind schedule (one 202 ms generator lag, with the in-window stall at 195 s) |
| 250/s synchronous | 1 of 3 | `h-250-s-1`: generator behind schedule (288 ms lag during the tail, at 581 s); `h-250-s-3`: 59 arrivals shed at 81 to 86 s |
| 250/s distributed | 2 of 3 | `h-250-d-3`: generator behind schedule (the 291 to 301 s stall) |

"Sustained" is the harness's verdict, including generator health. It is not a statement about the system alone, and
the verdict differences here (1 of 3 versus 2 of 3) are within what three trials can produce by chance.

## 5. Worker replicas (Phase D)

**Table C. Phase D at 300 events/s (144,000-event dataset; 150 s warm-up, 300 s window, 30 s tail).**

| Trial | Replicas | Run id | Effects/s (window) | Allocations/s | Notifications completed/s | E2E backlog stable? | E2E slope (per s) | E2E max / end | Little (s) | Shed | Drain (s) | System CPU (cores) | DB CPU mean (of 2) | DB active | Worker CPU per replica | Effects/s per core | HTTP p99 send / sched (ms) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| r-300-s | sync | `20261221t065203-5117` | 429.9 | 145.1 | – | – | – | – / – | – | 2,964 | 6.6 | 1.00 | 0.76 | 2.5 | – | 429 | 50.3 / 103 |
| r-300-d-1 | 1 | `20261221t061316-76da` | 413.8 | 129.0 | 262.2 | **no** | 27.54 | 10,674 / 7,896 | 25.14 | 1,556 | 26.8 | 2.53 | 2.00 | 8.5 | 0.18 | 163 | 92.3 / 769 |
| r-300-d-1-b | 1 | `20261221t071202-da47` | 461.7 | 176.9 | 343.1 | yes | -65.91 | 17,931 / 117 | 14.91 | 1,883 | 9.0 | 2.13 | 1.68 | 6.0 | 0.18 | 217 | 59.6 / 88 |
| r-300-d-1-c | 1 | `20261221t072136-aa06` | 430.0 | 145.1 | 288.1 | yes | 0.09 | 451 / 117 | 0.46 | 625 | 5.0 | 1.64 | 1.28 | 4.2 | 0.13 | 263 | 45.1 / 53 |
| r-300-d-2 | 2 | `20261221t063242-e394` | 429.9 | 145.1 | 287.9 | yes | 0.10 | 474 / 148 | 0.49 | 2,468 | 11.5 | 1.92 | 1.44 | 5.4 | 0.10/0.10 | 224 | 70.6 / 124 |
| r-300-d-2-b | 2 | `20261221t070223-ff9f` | 429.7 | 145.0 | 287.8 | yes | -0.26 | 1,205 / 201 | 0.82 | 3,114 | 13.0 | 2.19 | 1.64 | 7.2 | 0.11/0.11 | 196 | 91.4 / 537 |
| r-300-d-2-c | 2 | `20261221t073101-0a9e` | 429.9 | 145.1 | 288.0 | yes | 0.25 | 773 / 124 | 0.43 | 3,213 | 13.2 | 1.68 | 1.31 | 5.4 | 0.08/0.08 | 256 | 74.9 / 1,026 |
| r-300-d-3 | 3 | `20261221t062306-a826` | 429.9 | 145.1 | 288.0 | yes | -0.07 | 292 / 183 | 0.45 | 1,897 | 9.0 | 1.88 | 1.38 | 6.0 | 0.08/0.08/0.06 | 229 | 67.8 / 103 |
| r-300-d-4 | 4 | `20261221t064216-e71b` | 414.9 | 131.9 | 261.8 | **no** | 19.51 | 7,422 / 7,422 | 10.29 | 3,244 | 22.9 | 2.61 | 1.95 | 11.0 | 0.07/0.07/0.07/0.07 | 159 | 116.1 / 3,004 |


- **What 300/s does.** All nine trials delivered the full 300/s of HTTP in the window and shed only during the warm-up
  (last shed at 68 to 86 s). In the window the committed rate was 429.7 to 430.0 effects/s (the offered rate) in 6 of 9
  trials. `r-300-d-1` (413.8) and `r-300-d-4` (414.9) fell short with a growing end-to-end backlog (27.5 and 19.5 per s).
  **Where it built up differed.** In `r-300-d-1` it was on the consumer side: Kafka lag reached 10,616 and the
  pending-evaluation count rose from 81 at 150 s to 6,697 at 390 s, while unpublished outbox rows stayed under 1,000. In
  `r-300-d-4` it was upstream of Kafka: unpublished outbox rows grew from 98 to 7,409 (publication p50 10.2 s) while Kafka
  lag never exceeded 199, so the single relay's publication path was the part that fell behind. `r-300-d-1-b` committed 461.7/s because it was draining a 17,931-notification
  backlog that the warm-up transient had built; it was back to 117 at the window's end.
- **1 replica: three different outcomes in three trials.** Clean (`-c`, backlog 451 at most), a very large warm-up
  backlog cleared during the window (`-b`), and a backlog that cleared and then regrew from about 210 s and never
  recovered (`r-300-d-1`). The window numbers are not reproducible at this rate.
- **2 replicas: bounded in 3 of 3** (max 474, 1,205 and 773; slopes 0.10, −0.26 and 0.25 per s). **3 replicas: bounded in 1
  of 1** (max 292). **4 replicas: diverged in 1 of 1**, with the backlog growing from about 210 s to 7,422, in the outbox (see above).
- **Bottleneck evidence.** The database. In the two diverged trials its mean CPU in the window was 2.00 and 1.95
  cores against a limit of 2, with 8.5 and 11.0 active backends on average. In the six non-diverged distributed
  trials it was 1.28 to 1.68 cores with 4.2 to 7.2 active backends. Workers were nearly idle (0.07 to 0.18 cores per
  replica), the broker used 0.05 to 0.08 of its core, and no lock waiter beyond 1 was seen. The synchronous reference
  used 0.76 database cores for the same 430 effects/s, and its window rate was unaffected. Total throughput per system
  core: 429 (synchronous) versus 159 to 263 (distributed).
- **What this does and does not show.** The pattern is consistent with a shared database that the distributed
  system saturates sooner, and with extra replicas adding concurrent writers that do not help once it is saturated.
  1 versus 2 replicas (1 of 3 clean versus 3 of 3 bounded) and 4 replicas are suggestive, not conclusive: the
  1-replica configuration alone produced three outcomes, and the 3- and 4-replica cells have one trial each, so
  run-to-run variation cannot be separated from a replica effect there. I make no claim that 4 replicas are worse
  than 2.
- **Completion at 300/s.** Table E shows median completion of 363 to 560 ms in the bounded trials (`-c`, 2 and 3
  replicas), and 10 to 27 s in the diverged ones (up to 78 s at p99 for `r-300-d-1`; 28 s at p99 for `r-300-d-4`).

## 6. Integrity of the series (Phase E)

I checked the following by script for all 21 headline and replica results. The 5 calibration results were checked for a
valid verdict only (they ran with `--require-steady-state --require-host-conditions`, which invalidates a trial that
breaks either rule): the verdict is valid; `cleanup_verified` is
true; `host.sleep_events` is empty; the first autoanalyze of `allocations` fell before the window (84.6 to 85.4 s for
the synchronous system; 66.4 to 71.2 s for the distributed system); `host.problems_at_end` and the observer's
`usability_problems` are empty. For every distributed result: the sweeper audit was clean (it examined 0), the final
Kafka check listed 16 partitions with no problems, and parking, quarantine and retries were all 0. The intentional
duplicates and legitimate exceptions were as the ground truth predicts (1,661 duplicate payment deliveries in the
150,000-event headline dataset). `ledgerbench pair` printed `valid pair` for all six headline pairs
((`4483`,`7c4d`), (`b7bc`,`16d3`), (`b4c4`,`28e2`) at 200/s; (`5ec6`,`d8ff`), (`c106`,`980d`), (`457a`,`6ab8`) at 250/s;
synchronous first). The `pmset -g log` has no `Sleep`, `Wake` or `DarkWake` entry after 03:06:01 local time (the last, a wake, was 4 minutes before the first trial started). After the last trial
the preflight was `ok` for all four checks, no `ledgerflow-bench-*` container, volume or JVM existed, the tree was
clean, and the live `ledgerflow-postgres` was running throughout.

## 7. Latency proxies


**Table E. Completion latency proxies, distributed, window cohort (ms, p50 / p95 / p99).**

| Trial | publication p50/p95/p99 | invoice completion p50/p95/p99 | payment completion p50/p95/p99 |
|---|---|---|---|
| h-200-d-1 | 300 / 545 / 1,118 | 330 / 571 / 1,828 | 363 / 612 / 3,224 |
| h-200-d-2 | 289 / 524 / 567 | 316 / 534 / 572 | 346 / 550 / 594 |
| h-200-d-3 | 290 / 524 / 567 | 317 / 535 / 579 | 343 / 550 / 594 |
| h-250-d-1 | 377 / 829 / 1,416 | 445 / 1,635 / 3,021 | 511 / 3,380 / 4,932 |
| h-250-d-2 | 325 / 561 / 599 | 372 / 579 / 635 | 416 / 611 / 703 |
| h-250-d-3 | 344 / 715 / 2,010 | 391 / 2,158 / 4,024 | 440 / 4,000 / 5,936 |
| r-300-d-1 | 531 / 6,542 / 8,914 | 19,209 / 28,918 / 32,307 | 27,026 / 62,326 / 78,058 |
| r-300-d-1-b | 374 / 637 / 815 | 705 / 30,999 / 38,722 | 1,245 / 56,243 / 66,421 |
| r-300-d-1-c | 353 / 597 / 692 | 416 / 642 / 968 | 484 / 777 / 1,530 |
| r-300-d-2 | 423 / 870 / 1,511 | 403 / 845 / 1,483 | 457 / 975 / 1,592 |
| r-300-d-2-b | 524 / 2,672 / 3,505 | 498 / 2,605 / 3,457 | 560 / 2,813 / 3,702 |
| r-300-d-2-c | 398 / 1,010 / 1,651 | 378 / 971 / 1,613 | 421 / 1,046 / 1,734 |
| r-300-d-3 | 414 / 655 / 759 | 363 / 635 / 717 | 414 / 674 / 789 |
| r-300-d-4 | 10,202 / 25,329 / 28,229 | 10,075 / 25,222 / 28,083 | 10,208 / 25,397 / 28,216 |


These are differences of transaction start times. They show the shape of completion delay but are not commit times.
Publication is `published_at − created_at` (outbox to broker).

## 8. Limitations
- **One host.** The generator, the API, PostgreSQL, Kafka, the workers and the observers share one laptop and one
  Docker VM with 8 CPUs. The 1-minute load average was 5 to 10. Several user applications were open (section 2, note 6).
  Generator lag events (3 headline trials) are partly this. Kafka's disk shares I/O with PostgreSQL.
- **Three trials per cell** (one or three in Phase D). A difference smaller than the range is reported as none; where
  ranges overlap I say so.
- **The distributed system is given extra resources** (broker 1 CPU / 1 GiB, extra JVMs). That is the architecture
  under test, and they are charged in the whole-system figures. A fixed-total-resources comparison was not run.
- **The database is the shared limit, and it is 2 CPUs.** All throughput and capacity statements are conditional on
  that limit. This benchmark does not show how either architecture would behave with a larger database.
- **The maximum capacity of neither system was found.** The protocol stops calibration at the first rate neither system
  sustains. At 300/s that verdict came from warm-up shedding (before the first autoanalyze), and the headline
  "not sustained" verdicts at 200 and 250/s partly from generator limits, so the 300/s boundary is not a capacity
  boundary of either architecture. Rates above 300/s were not tried. Equal throughput at 200 and 250/s says nothing
  about equal capacity.
- **The warm-up transient dominates "sustained".** The harness shed arrivals before the first autoanalyze of
  `allocations` (a property of the V2 allocation-total triggers found in 1H.1), and calls that not sustained. The
  steady-state windows after it were healthy in most trials.
- **Commit times are unobservable, and completion latency is a proxy.** Distributed completion and publication latencies are
  differences of transaction start times (`now()`), not commit latency, and must not be quoted as measured commit latency.
  Committed-state counts have a one-second resolution (bounds given), and latency
  proxies use start times.
- **RF 1 broker.** Kafka's durability is not comparable to a replicated cluster.
- **Stalls are unexplained.** I saw short in-window stalls (several seconds) in 3 of 6 distributed headline trials and in
  several Phase D trials, none in 6 synchronous ones. No checkpoint, autovacuum or GC attribution was measured.
- **Phase D n.** One trial for 3 and 4 replicas, and the synchronous reference was not interleaved.
- **Calibration verdicts are single-trial and noisy** (the 200/s synchronous trial was "not sustained" only for generator
  lag).
- The 1H.1 report (commit `7168d8d`, V5, 60 s warm-up) is a historical reference only. These figures are not compared
  with it.

## 9. Follow-ups for Stage 4 (optimization)
Recorded, not done in 2H.1 (no production code, SQL or setting was changed):
1. **Tenant-qualified allocation-total trigger queries** (`ledger_verify_invoice_allocation`,
   `ledger_verify_payment_allocation`; V2): new append-only migration and ADR, measured before and after under this
   protocol. Both systems queue in the warm-up before the first autoanalyze of `allocations`.
2. **Profile PostgreSQL write overhead of the distributed path.** It used about twice the database CPU and 1.7 times the
   block writes for the same effects; which writes (outbox, processed-event markers, pending evaluation, reads) cost how
   much is not isolated.
3. **Relay batching and concurrency tuning.** In the 4-replica trial the backlog built up in the outbox, upstream of
   Kafka, so the single relay's publication path fell behind.
4. Also: worker and consumer concurrency and database pool sizing against the 2-CPU database limit, and finding out what
   causes the short in-window stalls seen in the distributed trials (checkpoint, autovacuum or GC attribution).
Each change must be measured under the same contract, with before and after results and no invented numbers.

## 10. Reproduction
```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 25)
caffeinate -i -s -d benchmarks/protocols/2h1-run.sh --preflight
# Phase C (each spec): "<label> <system> 1 150000 <rate> 150 300 benchmark $H --pair-key <rate>-<rep>"
# H="--seed 20261219 --tenants 5 --distribution skewed --warmup 150 --duration 300 --max-run-s 1500 --drain-timeout 600 --require-steady-state"
# Phase D:  "<label> <system> <replicas> 144000 300 150 300 benchmark $H --pair-key rep-300"
# Calibration: "c-<rate>-<s|d> <system> 1 <rate*300> <rate> 150 120 exploratory <H without --warmup/--duration> --require-host-conditions"
python3 -m ledgerbench pair <sync result.json> <distributed result.json>
```
Raw results are in `docs/benchmark-results/2h1/{calibration,headline,replicas}/`, with the runner logs in `logs/`.
