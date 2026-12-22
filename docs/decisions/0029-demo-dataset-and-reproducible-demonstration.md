# ADR-0029: Curated demo dataset and reproducible demonstration

Date: 2026-12-28 · Status: accepted (Stage 3E, conditionally approved 2026-12-28; corrections below applied)

## Context
Stage 3E turns the working system into something a reviewer can run and understand in minutes. The randomly generated LedgerSim
workloads are built for volume and for proving invariants; their references (`INV-000123`) and amounts look nothing like a business.
The constraints are the project's: synthetic data only, every financial effect created by the real application, no new migration, no
financial-logic change, loopback only, never touch the development database or containers not belonging to the project, Docker as the
only host dependency, and no claim the system cannot support (it has no distributed tracing).

## Decision
1. **A hand-authored, deterministic dataset in LedgerSim's own file format** (`ledgersim/ledgersim/demo.py`, command `generate-demo`):
   `events.jsonl`, `expected.jsonl`, `truth.json`, `manifest.json`, so `check`, `replay` and `verify` work unchanged. Two tenants,
   `demo-a` and `demo-b` (the tenants the deployment already creates), 191 deliveries, business-looking references, amounts and dates.
   The storyline is authored; every number is derived from integer SplitMix64 streams keyed by (seed, tenant, position), so the bytes
   depend only on the code. The expected outcomes come from LedgerSim's existing oracle, which restates the documented API rules
   independently of the application. `Workload` gained an optional `tenant_names` field (omitted from the hash while empty, so no
   existing dataset or checksum changes; `GENERATOR_VERSION` stays 1.0.1).
2. **Independent verification.** The demo tests derive every figure again from PostgreSQL with plain SQL (exact `numeric` sums, invoice status
   from allocation rows, ledger totals from journal lines, one journal per effect) and from the raw events with a deliberately naive
   first-delivery-wins model, and run the production ledger audit. Three derivations (oracle, naive model, SQL) must agree.
3. **The dataset is committed** under `deploy/demo/dataset/` (not under `data/` or `datasets/`, which are git-ignored), 100 KB, with a unit
   test that fails if it differs from a fresh generation.
4. **An opt-in Compose overlay, `deploy/compose.demo.yaml`, and an explicit second command.** The overlay adds one one-shot service,
   `demo-seed`, in a Compose *profile*, so `up` never starts it and the default start stays empty. Its own command replays the dataset
   through the real API, waits until the pipeline has drained, and verifies. It joins the `netns` holder's network namespace so its target is the project's own
   gateway at `127.0.0.1:8080`. **That is not network isolation**: the namespace is attached to the `edge` and `backend` networks, so at the network
   level the container could reach whatever that namespace can, including the internet via `edge`. The safeguards are in the seeder and the container:
   it only talks to a loopback target (checked in code), receives no database or Kafka credentials, publishes no port, runs as an unprivileged user with a
   read-only root filesystem, no capabilities and `no-new-privileges`, and has only read-only mounts and no Docker socket. It runs LedgerSim in `python:3.14.6-slim` pinned by digest, so Python is not a host dependency;
   this is the one extra image and is pulled on first use. Two commands rather than one because `up --wait` cannot know when a one-shot has finished
   its work, and a half-finished seed hiding behind a "ready" stack is worse than one more line to type.
5. **Fail closed.** The seeder sends nothing unless: the Compose project is `ledgerflow-demo` or an isolated `ledgerflow-st-*` project (any
   other name needs an explicit `LEDGERFLOW_DEMO_ALLOW_PROJECT`); the target is loopback (LedgerSim's own guard); the dataset's checksums match
   its manifest; both tenants exist; and each tenant is either empty or already holds exactly the demo dataset. "Exactly" means the same counts **and**
   every invoice and payment matching by source, reference, amount and the invoice a payment names (counts alone can be matched by other data: the
   review's lookalike test posts the demo with every amount one cent higher, and `seed` and `recovery-batch` both refuse it before writing). Anything else is refused with the
   reason and, for foreign data, the exact command that removes only that project's volumes. It never deletes. A guard test pins the overlay's shape.
6. **Re-seeding cannot duplicate effects.** An already-seeded stack is verified and nothing is sent. Independently of that, every API write is
   idempotent by database keys, and the tests re-send the *entire* dataset directly (also after a failure and a recovery) and assert that every
   row count and the cash total are unchanged.
7. **A recovery batch** (`recovery.json`, five late payments each paying one still-open invoice, with its own independently computed end state) drives
   the failure demonstration through the same API. The recovery sweeper reconciles from PostgreSQL every 5 s without Kafka, so stopping only the workers
   produces a short delay, not a backlog; a visible backlog needs workers and sweeper down. The demonstration and the tests do both and say so.
8. **Evidence is logs, stored timestamps and metrics, not traces.** There is no tracing in LedgerFlow; the documents say "correlated logs, timelines
   and metrics" and never "tracing".
9. **A static presentation** (`docs/demo-site/`): plain HTML and CSS, no script, no network request, generated by `build.py` from JSON the running
   application returned and from the recorded test evidence, with a banner stating it is a captured demonstration, not a running backend.
   Screenshots come from a disposable stack through the frontend's existing Playwright (a development tool; nothing is added to the product).

## Alternatives considered
- *Insert rows with SQL for speed*: rejected; it would show numbers the application did not produce.
- *Scale up a random LedgerSim workload*: rejected; unreadable references and amounts, no curated cases.
- *A seeder inside the API image*: rejected; it would put demo code in the product image. A separate, optional, pinned image keeps the product clean.
- *Seed automatically on `up`*: rejected for the default (empty must stay the default) and, as an overlay, for the `--wait` race above.

## Consequences
- One extra pinned image (`python:3.14.6-slim`, about 200 MB), pulled only when the demo is used.
- The dataset's tenant names are fixed to the deployment's default tenants; a stack started with `LEDGERFLOW_DEMO_TENANTS` that omits them is refused.
- Demo timestamps are 2026 business dates; row creation times are the wall clock of the run.
- Asynchronous verification uses LedgerSim's existing `async` check (order-dependent fields are checked by sums and bounds, the rest exactly); the SQL
  derivation applies the same split.

## Review corrections (2026-12-28)
- The seeder's network position is not isolation: it joins `netns`, whose namespace is on `edge` and `backend`. Its safeguards are code (loopback-only
  target, identity and project checks), no credentials, no published port, and container hardening. Earlier wording that it "can reach only the
  gateway" was wrong and was removed.
- Reset is manual and destructive and is documented with the real file lists, separated from the ordinary, data-preserving `stop`/`down`.
- Open question recorded for Stage 4, **not** changed here: the relay's Kafka `MESSAGE_TOO_LARGE ... splitting and retrying` warnings during the large
  seed. A plausible but unverified explanation is that producer batching interacts with the 4096-byte topic `max.message.bytes`; the root cause is not
  established and no Kafka or production setting was changed.
