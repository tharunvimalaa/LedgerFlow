# Demonstration walkthrough (Stage 3E)

A reproducible, ten-minute tour of LedgerFlow on realistic **synthetic** data. The only host requirement is Docker.
Everything shown is produced by the real application: the demo dataset is sent through the public REST API, and every
invoice, payment, allocation and journal is created by the application itself. Nothing is inserted into a database by hand.

There is also a [static, captured version](demo-site/index.html) of this walkthrough (a page, not a running backend), and a
[short recruiter version](#the-two-minute-version) below.

## 1. Start it

```sh
# synchronous mode                                           # distributed mode (Kafka, workers, sweeper)
docker compose -f deploy/compose.yaml \                      docker compose -f deploy/compose.yaml -f deploy/compose.distributed.yaml \
  -f deploy/compose.demo.yaml up -d --build --wait             -f deploy/compose.demo.yaml up -d --build --wait
docker compose -f deploy/compose.yaml \                      docker compose -f deploy/compose.yaml -f deploy/compose.distributed.yaml \
  -f deploy/compose.demo.yaml run --rm demo-seed               -f deploy/compose.demo.yaml run --rm demo-seed
```

`up` starts the stack **empty**, exactly as it does without the demo file. `run --rm demo-seed` then replays the committed
dataset (`deploy/demo/dataset/`, 191 deliveries) through the API, waits for processing to finish and verifies the result
against an expectation that was computed independently of the application. Seeding takes a few seconds. The first run
pulls `python:3.14.6-slim` (about 200 MB, pinned by digest), the only extra image: LedgerSim, the dataset tool, is
standard-library Python and runs inside it, so Python is not needed on the host. Optional monitoring: add
`-f deploy/compose.monitoring.yaml` (and `-f deploy/compose.monitoring-distributed.yaml` in distributed mode) to the
`up` command; Grafana is then at `http://127.0.0.1:13000` (login `admin` / `ledgerflow-local-only`).

Open the console at **http://127.0.0.1:18080/** and pick tenant `demo-a` or `demo-b` (there is no login; the selector is a demo
scope, not security).

Safe to repeat: running `demo-seed` again verifies and sends **nothing**. If the demo tenants hold anything else (an
interrupted seed, your own data), it refuses and tells you how to start over; it never deletes. It also refuses to run
unless the Compose project is `ledgerflow-demo` (or an isolated `ledgerflow-st-*` test project). Resetting is deliberately a manual,
destructive step you run yourself: see [Stop, and reset](#stop-and-reset).

It checks identity, not just counts: before it writes (and before `recovery-batch` writes), each demo tenant must be empty or hold
exactly the demo's invoices and payments, matched by source, reference, amount and the invoice each payment names. Another dataset with the
same counts is refused.

## Stop, and reset

Use the same `-f` files you started with (add the monitoring overlays too if you used them). Synchronous:

```sh
F="-f deploy/compose.yaml -f deploy/compose.demo.yaml"
```

Distributed:

```sh
F="-f deploy/compose.yaml -f deploy/compose.distributed.yaml -f deploy/compose.demo.yaml"
```

(zsh and PowerShell do not split `$F`; write the `-f` options out.)

```sh
# Ordinary shutdown: your data is KEPT
docker compose $F stop        # stop the containers; `up -d --wait` brings the same data back
docker compose $F down        # also remove containers and networks; the volumes (database, Kafka) are kept

# DESTRUCTIVE reset: deletes this project's database and Kafka volumes (ledgerflow-demo_pgdata, ledgerflow-demo_kafkadata, and
# the Prometheus and Grafana volumes if the monitoring overlays are in $F). Cannot be undone.
docker compose $F down -v
```

These commands act on the Compose project `ledgerflow-demo` only. The development database (`ledgerflow-postgres`, volume `ledgerflow-pgdata`,
`infra/compose.yaml`) is a different project and is not touched; never run `down -v` against `infra/compose.yaml` unless you mean to erase it.

## 2. The data

Two fictional businesses over one quarter (2026-10-01 to 2026-12-18):

| Tenant | Business | Invoices from | Payments from |
|---|---|---|---|
| `demo-a` | software subscriptions | `billing` (`INV-2026-0001`...) | `bank-feed`, `card-processor` |
| `demo-b` | hardware wholesaler | `legacy-erp` (`ERP-4021x`...), then `billing` from November (numbering restarts, so refs collide with demo-a's, with different amounts) | `bank-feed` (`WIRE-`, `ACH-` refs) |

It contains fully paid, instalment-paid, partly paid, unpaid (some overdue) and overpaid invoices; payments that arrive **before**
their invoice; payments with a missing reference, an unqualified reference (no source), or naming an invoice that does not exist;
duplicate deliveries (same event, a re-sent bank line under a new event id, a retried invoice); conflicting payloads (same event id
with a different amount, same payment ref with a different amount, an edited invoice); and two `demo-b` payments that name
**demo-a's** invoices at exactly demo-a's amounts, which must not match. Expected results are in
`deploy/demo/dataset/truth.json` (an independent oracle, not the application). The dataset is regenerated deterministically with
`python3 -m ledgersim generate-demo --out deploy/demo/dataset --force` (from `ledgersim/`); a unit test fails if the committed files
differ from a fresh generation.

## 3. The tour

| Step | Where | What to look for |
|---|---|---|
| Ingestion and automatic reconciliation | Overview, Invoices, Payments | demo-a: 57 invoices ($88,789.41), 58 payments, 51 allocations; 40 paid, 5 partly paid, 12 open |
| Balanced journals | Ledger explorer, a journal page | every journal has equal debits and credits; one journal per effect |
| Duplicate delivery handling | Overview "Recorded activity" | 63 deliveries stored, 58 processed, 3 duplicate payments, 2 event-id reuses rejected, no extra money |
| Exceptions | Exceptions, "Show evidence" | 12 open items for demo-a: missing reference 3, unqualified reference 2, overpayment 3, conflicting duplicate 2, event-id conflict 2 |
| Payment before its invoice | Payments, open `BNK-20261206-0311` | its timeline: delivered, waiting, then allocated when the invoice arrived |
| Tenant isolation | switch the selector to `demo-b` | same invoice refs, different amounts; demo-b payments naming demo-a's invoices stay *awaiting invoice* |
| Processing status | System operations | mode, backlog, outbox, "what this console does not know" |

CLI equivalents: `docker compose ... run --rm demo-seed status` (per-tenant figures and work in flight) and `... verify`.

## 4. Asynchronous processing, a Kafka backlog, and a controlled failure (distributed mode)

The recovery batch is a small second set of late payments (3 for demo-a, 2 for demo-b), each paying exactly one still-open invoice.

**Account for the sweeper first.** The recovery sweeper (ADR-0016) reads PostgreSQL directly, every 5 seconds, and reconciles anything
pending, with or without Kafka. So stopping only the reconciliation workers does **not** leave a backlog for long: the sweeper
reconciles it. To *see* a backlog both must be down.

```sh
F="-f deploy/compose.yaml -f deploy/compose.distributed.yaml -f deploy/compose.demo.yaml"

# A. workers down, sweeper up: delayed, but not stuck
docker compose $F stop --timeout 0 reconciliation-worker
docker compose $F run --rm demo-seed recovery-batch --tenant demo-a --no-wait
docker compose $F run --rm demo-seed status          # payments pending for a few seconds, then reconciled by the sweeper
docker compose $F up -d --wait reconciliation-worker

# B. workers AND sweeper down: a real backlog
docker compose $F stop --timeout 0 reconciliation-worker recovery-sweeper
docker compose $F run --rm demo-seed recovery-batch --tenant demo-b --no-wait
docker compose $F run --rm demo-seed status          # pending evaluation stays at 2; invoices stay unpaid
#   console: System operations (tenant demo-b): "2 payments waiting", published-not-processed 2
#   Grafana (monitoring overlays): Kafka offset distance 2, WorkerTargetDown pending

# restart: it drains by itself
docker compose $F up -d --wait reconciliation-worker recovery-sweeper
docker compose $F run --rm demo-seed verify          # matches the expected end state
```

Measured in the recorded test run ([`docs/deployment-results/3e-demotest.json`](deployment-results/3e-demotest.json); one laptop, once; not a
benchmark): in A the payments were first seen pending 4.4 s after the delivery command started and were reconciled after 6.5 s
by the sweeper, with no worker having processed them; in B the two payments stayed pending for the whole sampling window (about 30 s, several sweeper intervals), the
two notifications were published but unprocessed, and Prometheus showed an offset distance of 2; after the restart the pipeline
drained in 20.1 s. The end state equalled the expectation, the 14-check ledger audit was clean, no payment was allocated twice, and
re-sending the whole dataset afterwards created no row and no money.

**What this evidence is.** Stored timestamps (accepted, published, processed, allocated), the sweeper's and workers' own log lines
(`sweep pass=... examined=2 outcomes={MATCHED=2}`) and Prometheus metrics. **LedgerFlow has no distributed tracing** (no trace or
correlation ids, no tracing backend); these are correlated by payment reference and timestamps, not traced. After a restart either the
sweeper or a worker may reconcile first; both are safe because the financial effect is protected by database keys.

## 5. Final validation

`python3 -I deploy/test/demotest.py all` (needs Docker, builds nothing new) runs, in isolated `ledgerflow-st-*` projects, the guard and lookalike-data checks,
a synchronous run and a distributed run with the failure walkthrough above: 247 checks, including an SQL derivation of every figure straight
from PostgreSQL (not through the API and not LedgerSim's oracle), the ledger audit, a full re-send, tenant isolation and cleanup.

## The two-minute version

1. `docker compose -f deploy/compose.yaml -f deploy/compose.demo.yaml up -d --build --wait` then `... run --rm demo-seed`.
2. Open http://127.0.0.1:18080/, tenant `demo-a`: totals, the exception queue, one invoice's timeline, one journal.
3. Switch to `demo-b`: same references, different money; nothing leaks between tenants.
4. Run the seeder again: "nothing is sent". The financial effects cannot be duplicated.
5. When done: `docker compose -f deploy/compose.yaml -f deploy/compose.demo.yaml down` (keeps data) or, to erase the demo, `... down -v` ([details](#stop-and-reset)).
