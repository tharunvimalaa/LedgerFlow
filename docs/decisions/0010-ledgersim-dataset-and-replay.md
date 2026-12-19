# ADR-0010: LedgerSim, a deterministic synthetic dataset generator and replay client

Date: 2026-12-19 · Status: accepted (Stage 1F, approved with robustness corrections, applied)

## Context
Through 1E.1 every scenario was written by hand in a test. The blueprint (section 7) asks for a
deterministic generator with a seed, tenant distributions, duplicates, conflicts and out-of-order
delivery, streamed so that millions of rows never sit in memory, with a manifest and ground truth
kept apart from the system under test. 1G (test suite and audit) and 1H (baseline benchmark) need
datasets of 100 to 10M+ events. Dataset size is not throughput, and nothing here measures the
engine's speed.

## Decisions

**1. Python 3 and the standard library; `ledgersim/`.** No dependency, no install, no external
data. **Tested only with Python 3.14.6**; compatibility with other versions is neither claimed nor
verified. It is a client of the REST API (ADR-0009) and shares no code with the Java modules. The
generator has its own version (`GENERATOR_VERSION`, currently 1.0.1), separate from LedgerFlow's.

**2. The workload is a stream of self-contained scenarios.**
- A scenario is one invoice (or none) with its payments and injected anomalies. Every reference
  and event id embeds the scenario index, so scenarios never interact, and a scenario can be
  regenerated alone.
- Nine kinds cover: exact matches, partial payments, several payments per invoice, overpayments
  (also across several payments), missing references, unqualified references (`invoice_ref`
  without `invoice_source`), payments for invoices that do not exist or that name the wrong
  source, and unpaid invoices.
- Six anomaly kinds: duplicate transport event, duplicate business payment under a new event id,
  conflicting event id, conflicting payment reference, duplicate invoice, conflicting invoice.
- Requests are exactly the 1E.1 contract: source-qualified references, `schema_version` 1,
  integer minor units, no tenant in the body. About 0.2% of amounts are between 2^53 and 2^62.
- Tenants: `<prefix>-t0001`..., uniform or skewed (weight 1/rank^skew, integer arithmetic).
- Amounts: the minimum invoice amount must be at least 10 (`MIN_SUPPORTED_AMOUNT`). A partial
  payment needs an invoice of at least 2, four installments with an unpaid remainder need at least
  5, and overpayment extras need headroom. Smaller configurations are refused at validation with a
  message, and the scenario builder fails loudly rather than dividing by zero. The maximum is
  2^62, so every derived amount (extras, +1 conflicts) stays below 2^63.
- Exact event counts: the last scenarios are one-event scenarios, so `--events N` gives exactly N.

**3. Reproducible bytes.**
- Output depends only on the generator version and the workload. There is no timestamp, host
  name or Python version in any file.
- Python's `random` only promises its `random()` stream across releases, so LedgerSim uses its own
  integer SplitMix64 generator (checked against the published reference vectors). Every scenario
  and every reorder jitter has its own stream derived from `(seed, stream, index)`.
- A golden checksum test pins the output of a fixed workload. A change that alters bytes must
  bump `GENERATOR_VERSION` and re-pin.

**4. Bounded memory by construction.**
- Scenarios are produced lazily; the reorder buffer is a heap that holds events only until their
  release position, so it never exceeds `reorder_window + 1` events; the oracle keeps state only
  for scenarios with undelivered events; files are written in 1 MiB chunks with an incremental
  SHA-256; replay reads two files line by line in lockstep.
- Out-of-order delivery displaces an event by at most `reorder_window` positions (default 32). It
  reorders payments among themselves and before their invoice. A scenario's `early` flag also
  makes payments precede the invoice at generation time.
- A duplicate or conflicting variant is never released before its original. Otherwise the
  "conflicting" delivery would become the stored one and the original the conflict, and the
  injected anomaly counts would not describe what happens. This keeps the order-independent
  invariants (decision 6) true for every window.
- The manifest records `peak_buffered_events` and `peak_open_scenarios`: deterministic evidence
  of the bound, independent of the machine.

**5. Four files per dataset.**
`events.jsonl` (the deliveries, in delivery order, with the anomaly label kept apart from the
request body), `expected.jsonl` (line-aligned expected responses), `truth.json` (totals and the
invariants), `manifest.json` (generator, seed, workload and its hash, counts, injected anomaly
counts, streaming bounds, SHA-256 / size / lines of the other three files). The manifest is
written last: its presence means the dataset is complete. Generation refuses to overwrite an
existing dataset without `--force`. The default location `ledgersim/out/` is git-ignored.

**6. Independent ground truth.**
- `oracle.py` re-states the *documented* rules (OpenAPI, ADR-0006, ADR-0007) as a small
  simulator over plain integers. It imports no LedgerFlow code and calls no LedgerFlow endpoint
  while generating. It shares only the written rules with the system, so a bug in the Java
  matching cannot make the truth agree with it by accident.
- The sequential expectation is what the oracle produces by applying every delivery in
  `events.jsonl` order: the per-delivery status, outcome, replay flag, financial effect,
  reconciliation outcome and applied/residual amounts, and the final dashboard-shaped totals per
  tenant.
- Every tenant of the workload has truth, including tenants that never receive a delivery (skewed
  distributions with many tenants): they carry explicit all-zero expectations, and verification
  covers them, so data leaking into an idle tenant is detected. (Generator 1.0.0 omitted them;
  1.0.1 lists them, and a dataset without them is refused.)
- Four counts are kept distinct and reported separately: deliveries, unique business payments
  and invoices, accepted financial effects (journals), and allocations.
- Order-independent invariants are derived a second, separate way, from the scenario templates
  (never from the oracle) and checked against the oracle in the unit tests:
  invoices, invoiced total, unique payments and received total are fixed; allocated per invoice is
  `min(invoice amount, sum of unique payments naming it)`; `unapplied = received - allocated`;
  allocated, applied and allocation totals agree. Allocation counts, which payment carries a
  residual and overpayment review items are order-dependent and are not invariants.
- Concurrent workloads use **keyed** replay: each scenario's events are sent in order by one worker,
  scenarios run concurrently. Scenarios share nothing, so the sequential expectation still holds
  exactly. For any other interleaving only the invariants are claimed (`verify --check invariants`).

**7. Replay is explicit, local and checked.**
- Without `--execute` it prints a plan and sends nothing; `--execute` also requires
  `--target-is-disposable-database`. LedgerSim cannot see which database an API uses, so the
  operator states it. It only accepts `http` on `127.0.0.1`, `localhost` or `::1`.
- One integrity gate, `check_dataset`, runs before `replay` and before standalone `verify`: the
  manifest must be well-formed (format, generator, valid tenant ids, a workload that reproduces
  its own hash, counts that agree) and list exactly `events.jsonl`, `expected.jsonl` and
  `truth.json`; each file must exist and match its checksum, size and line count; event count,
  events lines and expectation lines must be equal; line *n* of both files must carry `seq` *n*; and
  the truth must cover every manifest tenant. Anything else is refused before any request. The
  streaming reader enforces the same alignment again during replay.
- A replay reports success only if every delivery was processed (`complete`), with no mismatch,
  failure or abort, and, with `--verify`, no dashboard difference. An aborted or short run exits 1.
- Every tenant must already exist (there is no API to create one: seed with
  `--ledgerflow.demo.seed-tenants`) and be empty, so replay cannot write into other tenants and the
  truth stays valid.
- Responses are classified as `ok`, `expected_conflict` (expected 409 with the expected code),
  `mismatch` (a well-formed response that differs) or `unexpected_failure` (5xx, other 4xx,
  transport errors, or a 202 whose reconciliation FAILED after durable acceptance). Expected
  conflicts are therefore never confused with failures. Transport errors and 503 are retried up
  to 3 times, which is safe because every call is idempotent.
- The run aborts after `--max-problems` problems and writes a bounded JSON report (counts, per
  operation, per injected anomaly, first 20 examples). `--verify` compares each tenant's dashboard
  with `truth.json` afterwards.

**8. How it is verified.**
- 68 Python unit tests: SplitMix64 reference vectors, config validation, hand-computed oracle
  cases, determinism and checksums, golden pin, exact counts, API-contract shape, anomaly
  presence and placement, tenant isolation, distributions, oracle versus template invariants,
  streaming bounds, replay classification against a stand-in HTTP server (which answers only from the
  expected file and so cannot validate the real API), CLI safety refusals, a subprocess memory
  bound, and the corrections of decision 9 (dataset integrity refusals, replay completeness, amount
  boundaries, idle tenants).
- `LedgerSimFixtureIT` (Maven): a Testcontainers PostgreSQL, the real API, and the real CLI. It replays
  1,000 events sequentially and 10,000 skewed events concurrently, compares every response and
  dashboard with the truth, compares table counts, runs `BusinessPostingAudit` and `LedgerAudit`,
  and submits the 1,000-event dataset a second time to show that nothing more is written. A
  deliberate error in the oracle (mutation) was confirmed to fail it.

**9. Review corrections (1F approved conditionally).**
- Dataset integrity, replay completeness and idle-tenant truth: decisions 2, 6 and 7 above.
- Amount limits: decision 2.
- The fixture test's subprocess helper (`BoundedProcess`) writes output to a file and waits with
  a timeout. The first version read the pipe to its end before waiting, so a hung Python process
  would have blocked the test indefinitely. A hung process and its descendants are now killed when
  the bound expires (`BoundedProcessTest`).
- Generator 1.0.1: the only output change is the additional idle-tenant entries in `truth.json`
  and the version in the manifest. The golden checksums of `events.jsonl` and `truth.json` for the
  pinned workload are unchanged, because every tenant there has activity.

## Follow-up requirements (1G and 1H)
(1G addressed both in ADR-0011: CI runs the Python tests and `LedgerSimFixtureIT` fails without Python; recovery is reported per delivery.)
- **Python tests in CI are mandatory.** The 68 LedgerSim tests must run in CI on every change;
  until a CI exists, `python3 -m unittest discover -s ledgersim/tests` is part of the review
  checklist. `LedgerSimFixtureIT` is skipped when `python3` is missing, and CI must fail rather
  than skip.
- **Idempotent recovery is reported separately.** Replay retries transport errors and 503s, which
  is safe only because the API is idempotent. A delivery whose first attempt had an ambiguous
  outcome and succeeded on a retry (it may already have been committed, so the retry may be a
  replay) must be counted and listed as "recovered by idempotent retry", never as a first-delivery
  success. Today only the aggregate `transport_retries` is reported. 1G and 1H must report it per
  delivery before any benchmark figure is published.

## Consequences
- `--events 10m` (generator 1.0.0) was generated in about 3.7 minutes with a peak resident size of about 38 MiB, the
  same as for 100K events. That measures the generator only.
- The truth is only as good as the written rules. A flaw in the specification would be shared by
  both. The real-system test exists to expose disagreements, not to prove the specification right.
- Truth is per delivery order. Changing `--reorder-window` or the seed changes the dataset, so
  results from different datasets are not comparable.
- Cross-scenario races on one invoice are not generated; the engine's concurrency suites cover them.
- 1H can use these datasets, but dataset size must not be reported as throughput. Throughput
  needs the benchmark protocol of the blueprint (warm-up, repeated trials, hardware, p50/p95/p99).
- PaySim, TabFormer and AML adapters are separate, later work.
