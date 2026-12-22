# LedgerSim

Deterministic **synthetic** invoice and payment-event workloads for LedgerFlow, with independently
computed ground truth and a replay client. The standard library only. **Tested only with Python 3.14.6**; no other Python version has been
tried, so compatibility with any other version is not claimed. No external data, no paid services, nothing to install.

> Synthetic data only. Replaying writes rows through the REST API into whatever database that API
> is attached to, so it only runs when you say so, only against loopback, and only for a database
> you confirm is disposable. See [Safety](#safety).

Design record: [ADR-0010](../docs/decisions/0010-ledgersim-dataset-and-replay.md).

## Quick start

Run everything from this directory (`ledgersim/`), or put it on `PYTHONPATH`.

```sh
cd ledgersim
python3 -m ledgersim generate --events 10k --seed 42 --tenants 5 --distribution skewed --out out/demo
python3 -m ledgersim check out/demo          # re-hash every file against manifest.json
python3 -m ledgersim tenants out/demo        # sim-t0001,sim-t0002,...
```

Replay into a **disposable** local environment: the API must be started with the dataset's tenants
(the API has no endpoint to create tenants), against a database you can throw away:

```sh
# in the repo root, with a disposable database (never the live ledgerflow-pgdata volume):
java -jar api/target/ledgerflow-api-0.1.0-SNAPSHOT.jar \
     --ledgerflow.demo.seed-tenants="$(python3 -m ledgersim tenants ledgersim/out/demo)"

cd ledgersim
python3 -m ledgersim replay out/demo --base-url http://127.0.0.1:8080          # dry run: sends nothing
python3 -m ledgersim replay out/demo --base-url http://127.0.0.1:8080 \
        --execute --target-is-disposable-database --verify                      # sequential, exact order
python3 -m ledgersim replay out/demo --base-url http://127.0.0.1:8080 \
        --execute --target-is-disposable-database --mode keyed --workers 8 --verify
python3 -m ledgersim verify out/demo --base-url http://127.0.0.1:8080 [--check invariants]   # read-only

# Asynchronous API (LEDGERFLOW_PROCESSING_MODE=asynchronous): replay, wait until drained, then verify
python3 -m ledgersim replay out/demo --base-url http://127.0.0.1:8080 \
        --execute --target-is-disposable-database --processing asynchronous
python3 -m ledgersim verify out/demo --base-url http://127.0.0.1:8080 --check async
```

Exit codes: `0` success, `1` a mismatch, unexpected failure or verification difference, `2` refused
(bad options, unsafe target, checksum mismatch, existing output).

## Commands

| command | purpose |
|---|---|
| `generate` | write `events.jsonl`, `expected.jsonl`, `truth.json`, `manifest.json` into `--out` |
| `check` | verify checksums, sizes and line counts against the manifest |
| `tenants` | print tenant ids (comma-separated) for `--ledgerflow.demo.seed-tenants` |
| `replay` | submit the events to a local API and compare every response with `expected.jsonl` |
| `verify` | compare each tenant's `GET /v1/dashboard/summary` with `truth.json` (read-only) |

`generate` options: `--events` (`100`, `1k`, `10k`, `100k`, `1m`, `10m`, ...), `--seed`, `--tenants`,
`--tenant-prefix`, `--distribution uniform|skewed` (`--skew 1..3`), `--start`, `--days`,
`--reorder-window`, `--early-rate`, the anomaly rates (`--duplicate-event-rate`,
`--duplicate-payment-rate`, `--conflict-event-rate`, `--conflict-payment-rate`,
`--duplicate-invoice-rate`, `--conflict-invoice-rate`), `--large-amount-rate`, `--min-amount`,
`--max-amount`, `--weights exact=40,partial=10,...`, `--force`, `--progress N`.
`python3 -m ledgersim generate --help` lists the defaults.

## What is generated

Tenants are `<prefix>-t0001`, ... Uniform or skewed (tenant *r* gets weight 1/r^skew, in integer
arithmetic). The workload is a list of self-contained **scenarios**, each with its own invoice
(identified by `source` + `external_ref`) and payments, so no scenario interacts with another:

| scenario | contents | expected result |
|---|---|---|
| `exact` | invoice, one payment for the full amount | MATCHED, invoice PAID |
| `partial` | one payment below the invoice | MATCHED, invoice PARTIALLY_PAID |
| `multi` | 2 to 4 installments, summing to or below the invoice | MATCHED each |
| `multi_over` | 2 or 3 payments summing above the invoice | the payment that exceeds the outstanding amount carries the residual (order-dependent) |
| `overpay` | one payment above the invoice | MATCHED_WITH_RESIDUAL, review OVERPAYMENT |
| `missing_ref` | payment with no invoice reference | NEEDS_REVIEW MISSING_REFERENCE |
| `unqualified_ref` | `invoice_ref` without `invoice_source`, though the invoice exists | NEEDS_REVIEW UNQUALIFIED_REFERENCE, never matched |
| `no_invoice` | payment for an invoice that does not exist, or names the right reference under the wrong source | AWAITING_INVOICE for good |
| `invoice_only` | invoice nobody paid | OPEN |

Injected anomalies, each recorded in the `injected` field of its `events.jsonl` line and delivered
after its original:

| label | what is sent | expected |
|---|---|---|
| `duplicate_event` | the same event again | 202, replayed, no new effect |
| `duplicate_payment` | same business payment, new `event_id` | 202 DUPLICATE_PAYMENT, no new effect |
| `conflicting_event_id` | same `event_id`, different amount | 409 EVENT_ID_CONFLICT |
| `conflicting_payment_ref` | same `payment_ref`, different amount, new `event_id` | 409 PAYMENT_CONFLICT |
| `duplicate_invoice` | the same invoice again | 200 REPLAYED |
| `conflicting_invoice` | same invoice identity, different amount | 409 INVOICE_CONFLICT |

A configurable share of scenarios deliver their payments **before** their invoice, and a bounded
reorder buffer (`--reorder-window`, default 32) displaces every event by at most that many positions,
which also reorders payments among themselves and before invoices. About 0.2% of amounts (default)
lie between 2^53 and 2^62, beyond JavaScript's safe integers; all amounts are positive integers of
minor units and fit a signed 64-bit `long`. Requests use exactly the API contract
(`docs/api/openapi.yaml`): source-qualified references, `schema_version` 1, `type` `payment.received`,
no tenant in the body (the replay sends it in `X-LedgerFlow-Tenant`).

### Files

| file | contents |
|---|---|
| `events.jsonl` | one delivery per line, **in delivery order**: `{"seq","tenant","scenario","op","injected","body"}`; `body` is the exact request body |
| `expected.jsonl` | line *n* is the expected response to line *n*: `status`, `outcome`/`code`, for payments `replayed`, `effect`, `reconciliation`, and `applied_minor`/`residual_minor` when matched |
| `truth.json` | per tenant: delivery counts, unique business entities, financial effects, and the expected dashboard; plus order-independent invariants |
| `manifest.json` | generator name and version, seed, full workload and its hash, counts, injected anomaly counts, streaming bounds, and SHA-256, size and line count of every file |

Output depends only on the generator version and the workload (it contains no timestamp, host or
Python version), so the same inputs give byte-identical files. The generator uses its own integer
SplitMix64 PRNG instead of Python's `random`, whose algorithms may change between releases. If the
generated bytes ever change, `GENERATOR_VERSION` is bumped (a golden-checksum test enforces this).

## Ground truth

The oracle (`ledgersim/oracle.py`) is a separate, small simulator of the **documented** rules
(`docs/api/openapi.yaml`, ADR-0006, ADR-0007). It imports nothing from LedgerFlow and calls none of
its code; it shares only the written rules. It distinguishes four different counts:

| quantity | meaning |
|---|---|
| deliveries | requests in `events.jsonl`, including duplicates, conflicts and rejected invoice posts |
| unique business payments / invoices | distinct (tenant, source, reference): what is stored |
| accepted financial effects | one issuance journal per invoice, one receipt journal per unique payment, one allocation journal per allocation; duplicates and conflicts add none |
| allocations | applications of payment money to an invoice. Fewer than payments: unmatched, awaiting and fully-overpaid payments have none |

**Every tenant has truth.** Tenants that receive no delivery (common with `--distribution skewed`
and many tenants) are listed in `truth.json` with explicit all-zero expectations, and `verify` /
`replay --verify` check them, so data leaking into an idle tenant is detected.

**Sequential expectation.** Allocation is order-dependent: the invoice's outstanding amount is
consumed by whichever payment is reconciled first. `expected.jsonl` and the dashboard figures in
`truth.json` are the result of applying every delivery in `events.jsonl` order, with these rules
(per payment, evaluated once; an AWAITING payment is re-evaluated):

1. no invoice reference: review MISSING_REFERENCE; reference without source: UNQUALIFIED_REFERENCE;
2. qualified reference, no such invoice yet: AWAITING_INVOICE;
3. otherwise allocate `min(payment, invoice outstanding)`; a remainder, or an already PAID invoice,
   opens an OVERPAYMENT review and leaves the payment NEEDS_REVIEW with the remainder unapplied;
4. creating or replaying an invoice evaluates the AWAITING payments for it, by `occurred_at`
   (distinct within a scenario by construction);
5. a delivery with a known `event_id` and identical body replays the original result; a different body
   is an EVENT_ID_CONFLICT; a new `event_id` for a known `payment_ref` is a duplicate if the business
   fields are equal and a PAYMENT_CONFLICT otherwise; conflicts never reconcile.

**Concurrent workloads.** `replay --mode keyed --workers N` sends each scenario's events in order
on one worker and different scenarios concurrently. Scenarios share nothing, so the same expectation
holds, and `--verify` checks every figure. For any other delivery order or interleaving, only the
**order-independent invariants** in `truth.json` hold (`verify --check invariants`):

- invoices, invoiced total, unique payments and received total are fixed by the workload;
- allocated per invoice = `min(invoice amount, sum of unique payments naming it)`, so allocated
  total, applied total and allocation-journal total agree and `unapplied = received - allocated`;
- journals balance and no tenant sees another's rows (the two financial audits).

Allocation counts, which payment carries a residual, and the review items for overpayment are not
invariants. Both computations (the oracle and the template invariants) are derived separately and
compared in the unit tests.

**Asynchronous processing (Stage 2C.1, ADR-0016).** Against an API with
`LEDGERFLOW_PROCESSING_MODE=asynchronous`, run `replay --processing asynchronous`. Status codes and every ingestion
field (outcome, replayed, financial effect, conflict codes) are compared exactly. The reconciliation and the invoice
wake-up must be `DEFERRED` and carry no outcome: the request did not reconcile, and which allocation a payment later
gets is not decided by the delivery order. `--verify` is refused in this mode because nothing has settled yet. Wait
until the outbox is published and no payment is PENDING_EVALUATION (`docs/runbooks/processing-modes.md`), then run
`verify --check async`. It compares every dashboard figure that is the same in every reconciliation order exactly:
invoice counts, statuses and totals, payment and allocation totals, AWAITING_INVOICE, stored deliveries, and review
reasons other than OVERPAYMENT. The order-dependent ones are checked as the exact RECONCILED + NEEDS_REVIEW sum,
PENDING_EVALUATION = 0, and `paid invoices ≤ allocations ≤ settled payments`, plus conservation. The unit tests run
the oracle over every permutation of a delivery set to show that these figures agree across orders while the
sequential ones differ.

## Scalability and bounded memory

Nothing holds the dataset in memory: scenarios are generated lazily, the reorder buffer is a heap of
at most `window + 1` events, oracle state exists only for scenarios with undelivered events, and
output is written in 1 MiB chunks while the SHA-256 is computed incrementally. Replay reads
`events.jsonl` and `expected.jsonl` line by line in lockstep. The manifest records the observed
`peak_buffered_events` and `peak_open_scenarios`. Measured memory is in
[`docs/progress.md`](../docs/progress.md). Generated datasets live under `ledgersim/out/` (and
`data/`, `datasets/`), which are git-ignored; never commit them.

## Safety

- `replay` without `--execute` is a dry run that prints a plan and sends nothing.
- `--execute` also needs `--target-is-disposable-database`: you state that the API's database is a
  throwaway one. LedgerSim cannot see which database an API uses.
- Only `http://127.0.0.1`, `localhost` and `::1` are accepted.
- Tenants must already exist (the dataset's tenants via `--ledgerflow.demo.seed-tenants`) and be
  empty, otherwise replay refuses, so it cannot write into other tenants or distort the truth
  (`--allow-nonempty-tenants` overrides, and then verification will differ).
- Before any request, `replay` and `verify` both run the same integrity gate: the manifest must be
  well-formed and list exactly `events.jsonl`, `expected.jsonl` and `truth.json`; each file must
  exist and match its checksum, size and line count; the event count, the events file and the
  expectation file must have the same number of lines; line *n* of both must carry `seq` *n*; and
  `truth.json` must cover every tenant of the manifest. Anything less is refused (exit code 2).
- A replay reports success only if every delivery of the manifest was processed (`complete: true`
  in the report) with no mismatch, failure or abort; `--verify` additionally needs zero dashboard differences.
- A run aborts after `--max-problems` (default 50) mismatches or failures.
- Never point it at the live `ledgerflow-postgres` volume without explicit approval.

## Replay results

Every response is classified: `ok` (as expected), `expected_conflict` (an expected 409 with the
expected code), `mismatch` (a well-formed response that differs from the expectation, such as a 202
where a 409 was expected), or `unexpected_failure` (5xx, 400/404, transport errors, or a 202 whose
reconciliation `FAILED` after durable acceptance). The JSON report (`replay-report.json`) counts classes,
HTTP statuses, per operation and per injected anomaly, and the first 20 examples of each problem. `elapsed_seconds` is wall-clock time of that run; it is not a benchmark, and dataset size is
not throughput.

### Retries and recovery accounting

Transport errors (a lost response, a reset connection, a timeout) and 503s are answered with an
**identical resubmission** of the same request, up to `--retries` times (default 3, at most 10, with
`--retry-backoff` seconds times the attempt number). That is safe only because every POST is
idempotent: if the first attempt had in fact committed, the resubmission is a replay and writes nothing.

Every delivery lands in exactly one `accounting` category; the five numbers add up to `sent`:

| category | meaning |
|---|---|
| `first_attempt_success` | the first attempt answered as expected |
| `expected_conflict` | the first attempt answered an expected 409 |
| `recovered_by_idempotent_retry` | an earlier attempt failed ambiguously; a later attempt answered as expected |
| `mismatch` | a definite answer that differs from the expectation (also after retries) |
| `genuine_failure` | 5xx other than a recovered 503, 4xx other than expected, a reconciliation `FAILED`, or retries exhausted |

A recovered delivery is never reported as a first-attempt success and never as a new financial effect.
Its retry may legitimately see the replay of its own first attempt (a payment event: still 202,
`replayed: true`, effect `NONE`, reconciliation `UNCHANGED_<state>` or the expected outcome; an invoice:
200 `REPLAYED`). Nothing else is accepted. The `recovery` block counts, and lists per delivery (seq, attempts,
failed attempts, `result`), exactly what is established, with one label each:

| `result` | established |
|---|---|
| `confirmed_replay` | the retry's own response says it replayed an earlier committed request |
| `success_after_retry` | a correct response after an ambiguous failure; **whether the earlier attempt had committed is not established** (a 503 or a dropped connection says nothing about it) |
| `expected_rejection_after_retry` | the expected 409, after an ambiguous failure |
| `mismatch_after_retry` | a definite answer that differs from the expectation |
| `unknown_outcome` | no definite answer (retries exhausted, or a failure after an ambiguous attempt): the effect may or may not exist |

No label says "first commit". Only the dashboard comparison (`--verify`) and the audits can show that an effect
exists exactly once.

## Tests

```sh
python3 -m unittest discover -s ledgersim/tests                 # 93 tests, about 60 s (also from ledgersim/)
./mvnw -pl api -am verify -Dit.test=LedgerSimFixtureIT          # replay into a disposable PostgreSQL
```

`LedgerSimFixtureIT` (part of `./mvnw verify`) **fails, never skips, if `python3` is missing**. It
generates 1,000 and 10,000 event fixtures, replays them into a Testcontainers database through the real
API, compares every response and dashboard with the ground truth, replays the 1,000-event
dataset a second time to show nothing more is written, and then runs `BusinessPostingAudit`,
`LedgerAudit` and the dataset-derived `FinancialValidation`. Two more tests replay through a proxy that
drops responses after the API accepted a request and answers 503s (recovery), and that exhausts the retries of an
accepted request (unknown outcome, effect still exactly once). See `docs/testing.md`.

## Limitations

- The oracle encodes the documented rules; if the rules themselves were wrong, truth and system
  could agree wrongly. It is validated against the running system, not against an accounting authority.
- USD only. One currency, positive amounts, no refunds, chargebacks, fees or fuzzy matching.
- A scenario has at most 4 payments per invoice, below the wake-up limit (100) that the oracle does not model.
- Event-id conflicts target the original event of a payment; other conflict shapes (for example
  a conflicting delivery arriving before its original) are not generated.
- Keyed concurrency preserves per-scenario order only; no mode exercises arbitrary cross-delivery
  races for the same invoice (the engine's own concurrency tests cover those).
- PaySim, TabFormer and the other public datasets named in the blueprint are not adapted here.
- Python's per-line JSON handling makes generation CPU-bound; no optimisation was attempted.
- `--min-amount` must be at least 10: smaller invoices cannot support partial payments and
  installments, so the generator refuses them instead of producing broken scenarios.
- The `recovery.deliveries` list is capped at 200 entries (`list_truncated` says so); the counts are always complete.

## The curated demo dataset (Stage 3E)

`python3 -m ledgersim generate-demo --out DIR [--force]` writes a hand-authored, deterministic, business-looking dataset in the same four files
(plus `recovery.json`, a small late-payment batch used by the failure walkthrough): two tenants `demo-a` and `demo-b`, 191 deliveries. `check`, `replay`
and `verify` work on it unchanged. The committed copy is `deploy/demo/dataset/`; a unit test fails if it differs from a fresh generation.
See [`docs/demo.md`](../docs/demo.md) and ADR-0029.
