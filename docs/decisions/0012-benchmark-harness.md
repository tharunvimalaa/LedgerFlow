# ADR-0012: Benchmark harness (LedgerBench)

Date: 2026-12-19 · Status: accepted with corrections (Stage 1H.0 review); corrections 9 to 13 below

## Context
1H needs a repeatable way to measure the synchronous baseline and, later, a Kafka-backed variant, with the
correctness checks of 1G and without the usual benchmarking errors (closed-loop load, throughput confusion,
unverified results). k6 is not installed.

## Decisions
1. **A standard-library Python harness, not k6.** It reuses LedgerSim datasets, replay client, response classifier and
   retry accounting, adds no prerequisite, and stays target-agnostic through `SystemUnderTest`. k6 remains an option as an
   independent cross-check generator in 1H.1 (owner to approve the install).
2. **Open loop with a schedule.** Arrival *i* at `start + i/rate`; latency from the scheduled time as well as from the send
   time; the generator's own lateness reported; both p99 values and their ratio shown (coordinated-omission evidence).
3. **Keyed workers.** A scenario's events go to one worker, so the sequential ground truth stays exact under concurrency.
4. **Bounded everything, with shedding rather than dropping.** Overload sheds arrivals into an unmeasured catch-up so the
   dataset still completes and can be verified, flags the run saturated, and aborts as invalid past a cap.
5. **Delivery throughput is not completed work.** HTTP completions per second and committed journals per second come from
   different sources and are reported separately; deliveries, unique payments, duplicates and conflicts likewise.
6. **Correctness decides validity.** Dashboards vs truth, `FinancialValidation.validateFinal`, both audits, row counts and
   every response, only after the drain and with the API stopped. An invalid run's metrics must not be quoted.
   `valid` and `sustained` are separate verdicts.
7. **Disposable and honest environment.** A per-run labelled container and volume on 127.0.0.1; defaults for durability and
   integrity, verified and refused if weakened; only labelled, prefixed resources are ever removed; hardware, versions,
   limits, commit (with a dirty flag), configuration and dataset checksums recorded; datasets stay out of Git.
8. **The Java checks run as an explicit test** (`BenchmarkVerification`), outside `./mvnw verify`, so the benchmark reuses
   the audited validators without duplicating them.

## Corrections after review (applied before commit)
9. **Guards verify facts, not counts.** The run refuses unless data checksums, server and role-level durability settings,
   the exact trigger set (parsed from the committed migrations: table, name, function, kind, **enabled**), the runtime
   role's restrictions (flags, ownership, memberships, 15 forbidden privileges) and a real login as the runtime role
   (what the application's connections are) are all as required; the Java verifier re-checks the session over the
   application's JDBC driver afterwards. Each negative case is a unit test and six are demonstrated live with
   `--inject-guard-fault` on the disposable database.
10. **Database timestamps are transaction starts.** `created_at = now()` is the start of the writing transaction; commit
    time is not recorded and enabling `track_commit_timestamp` would change the system under test. Per-window financial
    throughput and reconciliation latency are therefore reported as **proxies** (renamed `*_proxy`, with the basis
    stated in the result), never as commit throughput. Run totals over a drained workload remain exact.
11. **Cohort versus wall-clock.** Requests belonging to the window's arrival cohort are distinguished from requests actually
    sent or completed in the window; latency percentiles are for the cohort; both throughputs are reported.
12. **The deadline is enforceable everywhere and failures cannot hang the run.** Scheduling, queue drain and catch-up are
    all bounded; worker, client-creation and dataset-iterator exceptions abort the run and are reported, workers keep
    draining, and no `Queue.join` is unbounded. A deadline or generator error makes the run invalid.
13. **Sustained means a stable backlog.** The backlog (queued plus in flight) is sampled at 0.25 s, reported at the window
    boundaries with its trend, and `sustained` requires it to be stable in addition to the 98% test. A failed or unverified
    cleanup makes the result invalid and ineligible for publication; `publish` refuses ineligible results.
Result schema is `ledgerbench.result.v2`. The three 1H.0 results produced before these corrections (v1, with the
older metric names) are kept unchanged as historical infrastructure-verification evidence.

## Consequences
- 1H.0 results are infrastructure verification. Headline numbers need 1H.1 (longer windows, repeats, a stated protocol).
- A single machine hosts generator, API and database; this is stated with every result.
- The harness adds about 25 s of Maven time per run for the Java verification.
