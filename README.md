# LedgerFlow

An open-source, self-hosted financial reconciliation engine prototype. It imports synthetic invoice
and payment events, matches transactions, explains discrepancies and keeps an auditable,
balanced ledger despite duplicates, delays and worker failures.

> **Status: Stages 0 to 3E are complete; nothing has been published.** A synchronous MVP (Stage 1), a distributed variant
> with Kafka, a transactional outbox, replicated workers and a recovery sweeper (Stage 2), a portable Docker deployment, dashboard APIs, an
> operations console, metrics and an optional Prometheus/Grafana overlay (Stage 3A to 3D.1), and a reproducible demo with realistic synthetic data
> (Stage 3E). This is a synthetic-data engineering prototype, not a real-money processor, accounting product or compliance guarantee. The API has no
> authentication and binds to `127.0.0.1` only.

The full plan is in [`LedgerFlow-Blueprint.md`](LedgerFlow-Blueprint.md). Progress and recorded test results are in
[`docs/progress.md`](docs/progress.md).

## What it does

LedgerFlow ingests invoices and payment events over a local REST API, reconciles each payment to its invoice with deterministic rules, posts
**balanced double-entry journals** for every financial effect, and puts what it cannot match (missing or unusable references, overpayments,
conflicting duplicates) in a review queue with its evidence. It stays correct under duplicate deliveries, payments that arrive before their invoice,
delays and worker failures, because each financial effect is protected by database keys rather than by Kafka or a cache. Two processing modes share
one ledger: a synchronous default and an opt-in distributed mode (outbox, Kafka, replicated reconciliation workers, a recovery sweeper).

```mermaid
flowchart LR
  C[Client / LedgerSim] -->|REST| G[Gateway :18080]
  G --> A[API]
  A -->|one transaction: record, journal, outbox| P[(PostgreSQL 18)]
  subgraph distributed mode
    R[Outbox relay] -->|reads| P
    R -->|publish| K[[Kafka]]
    K --> W[Reconciliation workers x N]
    S[Recovery sweeper] -->|reads pending work| P
  end
  W -->|reconcile idempotently| P
  S -->|reconcile idempotently| P
  U[Operations console] -->|read-only| G
  M[Prometheus / Grafana, optional] -.->|scrape metrics| A
```

PostgreSQL is the record of truth. Kafka carries notifications only; the sweeper needs no Kafka. In synchronous mode the API reconciles inside the request.

## Quick start (Docker only)

```sh
docker compose -f deploy/compose.yaml -f deploy/compose.demo.yaml up -d --build --wait   # starts EMPTY, as without the demo file
docker compose -f deploy/compose.yaml -f deploy/compose.demo.yaml run --rm demo-seed     # replays the demo data through the real API
# open http://127.0.0.1:18080/ and pick tenant demo-a or demo-b
docker compose -f deploy/compose.yaml -f deploy/compose.demo.yaml down                   # stop and remove containers; the data volumes are KEPT
```

To **erase** the demo's data (destructive, this project's volumes only) run the same command with `down -v`. Use the same `-f` files you started with, including the
distributed and monitoring overlays if you used them ([details](docs/demo.md#stop-and-reset)).

Add `-f deploy/compose.distributed.yaml` after `compose.yaml` (in both commands) for Kafka, workers and the sweeper, and the monitoring overlays for
Grafana. The seeder refuses anything that is not the disposable demo project and never deletes data; running it twice sends nothing the second time. The
tour, the failure-and-recovery walkthrough and what each step proves are in [`docs/demo.md`](docs/demo.md). A **static, captured** version (not a running
backend) is in [`docs/demo-site/`](docs/demo-site/index.html).

| Overview (demo-a) | Exception queue (mobile) |
|---|---|
| ![Operations console overview for demo-a](docs/demo-site/img/desktop-01-overview-demo-a.jpg) | ![Exception queue on a phone-sized screen](docs/demo-site/img/mobile-06-exception-queue.jpg) |

| Invoice timeline | Journal explorer |
|---|---|
| ![Invoice timeline](docs/demo-site/img/desktop-03-invoice-timeline.jpg) | ![Journal explorer](docs/demo-site/img/desktop-08-journal-explorer.jpg) |

| Backlog while workers and sweeper are down | Grafana during the same failure |
|---|---|
| ![System operations during the backlog](docs/demo-site/img/desktop-operations-backlog.jpg) | ![Grafana overview with pending worker alerts](docs/demo-site/img/desktop-grafana-overview-backlog.jpg) |

All screenshots are real application output on the synthetic demo data, shared with the self-contained [static demonstration](docs/demo-site/index.html) ([`docs/demo-site/img/`](docs/demo-site/img/)); the Stage 3C test screenshots
with deliberately extreme amounts are in [`docs/ui-screenshots/`](docs/ui-screenshots/).

## Guarantees and limitations

**What the design guarantees (and how it is enforced)**
- Money is a `long` of minor units (`Money`); overflow throws; never floating point.
- Every journal balances per tenant and currency; posted journals are immutable; corrections are compensating entries (database triggers and a 14-check ledger audit).
- One financial effect per business operation, by unique keys and atomic writes, not by Kafka. Kafka delivery is at least once; duplicates are absorbed.
- Every query and link is tenant-scoped; there are no cross-tenant matches (demonstrated with colliding references in the demo).
- No over-allocation: an invoice's allocated amount stays between 0 and its amount.

**What it does not do**
- Not a payment processor, no real money, no authentication or authorisation, no TLS (loopback HTTP only), a single Kafka broker, a single PostgreSQL instance.
- USD only. No CSV or bank-file import, no analytics store, no horizontal scaling of the API.
- **No distributed tracing.** Operational evidence is metrics, logs and stored timestamps. The Blueprint's "selected traces" and user discovery conversations have not been done.
- Capacity was **not** measured: the benchmarks below show sustained rates, not maxima.

**Security boundaries.** Every published port binds `127.0.0.1`; the gateway refuses foreign `Host` and cross-origin requests; PostgreSQL and Kafka publish nothing;
the API runs as a restricted database role; containers are unprivileged where the images allow; the tenant selector in the console is a demo scope, not a login. Do not
expose any of it to a network. Default passwords are local-only demo values (see `.env.example`).

**Platform.** Verified on macOS arm64 with Docker Desktop. amd64 was exercised only under emulation; Linux and Windows hosts are intended but unverified. The first
demo run pulls one extra image (`python:3.14.6-slim`, about 200 MB).

## Test evidence

Recorded results (numbers are in the linked files, not restated from memory):
- `./mvnw verify`: unit and Docker-backed integration tests; the last full run is recorded in [`docs/progress.md`](docs/progress.md) (Stage 3D.1).
- LedgerSim: 93 unit tests (`cd ledgersim && python3 -m unittest discover -s tests`).
- Stack tests in isolated disposable projects: `python3 -I deploy/test/stacktest.py all` ([results](docs/deployment-results/)), monitoring `python3 -I deploy/test/monitortest.py all`, browser tests `python3 -I deploy/test/uitest.py all`.
- **Demo validation (Stage 3E):** `python3 -I deploy/test/demotest.py all`: 247 checks across the guard, lookalike-data, synchronous and distributed scenarios, including an SQL derivation of every figure, the ledger audit, a full re-send creating no effect, and the failure-and-recovery run ([evidence](docs/deployment-results/3e-demotest.json)).

Further reading: [architecture](docs/architecture.md), [ADRs](docs/decisions/) (0001 to 0029), [API](docs/api/README.md), [metrics](docs/metrics.md),
[monitoring](docs/monitoring.md), [deployment](docs/deployment.md), [runbooks](docs/runbooks/), [benchmarking method](docs/benchmarking.md),
[synchronous baseline report](docs/benchmark-report-1h1.md), [paired benchmark report](docs/benchmark-report-2h1.md), [release readiness review](docs/release-readiness.md).

## Planned improvements (not done)

Stage 4 performance work named by the benchmark reports (tenant-qualified allocation trigger queries, profiling PostgreSQL write overhead, relay batching); an investigation of the Kafka `MESSAGE_TOO_LARGE ... splitting and retrying` warnings the outbox relay logged during the large demo seed (cause not established); CSV and
bank-file import; a read model for analytics; authentication; real tracing; a hosted demo. None is implemented, and none is implied by the numbers in this README.

## Measured performance: synchronous versus distributed (Stage 2H.1)

Report: [`docs/benchmark-report-2h1.md`](docs/benchmark-report-2h1.md). One Apple M3 laptop (AC power) hosting the generator,
both systems and the observers, PostgreSQL 18.7 limited to 2 CPUs / 1 GiB, one commit, one 150,000-event synthetic
dataset, 12 interleaved headline trials (3 per system and rate) at 200 and 250 events/s. All 26 trials of the series were
valid; the headline split is 8 sustained and 4 not sustained (validity is not capacity). Medians of 3:

| | Synchronous | Distributed (1 worker) |
|---|---|---|
| Committed effects/s at 200 / 250 offered | 286.5 / 358.2 | 286.7 / 358.2 (effectively equal) |
| HTTP p50 from send at 200 / 250 | 5.3 / 6.2 ms | 4.0 / 5.3 ms |
| HTTP p99 from send at 200 / 250 | 13.7 / 23 ms | 11.7 / 63 ms (ranges overlap) |
| Completion after acceptance | the HTTP response | median 316 to 511 ms, p99 up to 5.9 s (start-time proxy) |
| System CPU at 200 / 250 | 0.48 / 0.69 cores | 0.90 / 1.39 cores |
| System memory (max) | about 0.9 GiB | about 2.2 GiB |

- The distributed system did **not** outperform the synchronous one at these rates: committed throughput was effectively
  equal, the median acknowledgement was lower at 200/s only, and it used about twice the CPU, 2.4 times the memory and
  1.7 times the database block writes. Most of the extra CPU is in PostgreSQL.
- At 300/s the 2-CPU database was the shared limit. Two or three worker replicas kept the backlog bounded; one
  replica was inconsistent and four diverged in the one trial run. More replicas did not raise capacity beyond the database.
- Across the 26 trials: 3,486,000 event deliveries and 4,993,468 financial effects (53,267 expected conflicts), with zero
  unexpected failures, mismatches or financial validation findings. These are totals over repeated synthetic workloads in
  26 separate disposable databases.

Limitations: one host and one 2-CPU database; 3 trials per cell; **maximum capacity of neither system was measured**
(the 300/s "not sustained" boundary comes from warm-up shedding and generator limits); completion latency is a
transaction-start proxy, not commit latency; in-window stalls in the distributed trials are unexplained; a single RF 1
broker; no fault injection in these trials. Stage 4 follow-ups: tenant-qualified allocation trigger queries, profiling the
PostgreSQL write overhead, relay batching and concurrency tuning.

## Measured performance (synchronous baseline, Stage 1H.1; historical reference)

On one Apple M3 laptop (AC power) hosting the load generator, the API and PostgreSQL 18.7 (container limited to
2 CPUs / 1 GiB, durability defaults on), with 92,500 synthetic events, a 60 s warm-up, a 300 s window and three trials
each (median, then range):

| Offered rate | Verdict | Completed /s | HTTP p99 from send | p99 from scheduled arrival |
|---|---|---|---|---|
| 200 events/s | sustained, 3 of 3 | 200.0 | 20.1 ms (19.0 to 21.0) | 23.6 ms (22.0 to 24.1) |
| 250 events/s | sustained 2 of 3; 1 generator-limited | 250.0 | 104 ms (101 to 109) | 3,970 ms (2,887 to 5,091) |

Of the 29 trials run in 1H.1, **28 are valid** (these 6 official trials and 22 exploratory ones), and all audits and the
final financial validation passed in each. **One exploratory trial is invalid**: the host idle-slept for 258 s during
it. It is excluded from all figures and kept only as failure evidence.

Rates of 200 events/s (3 of 3 trials) and 250 events/s (2 of 3 trials) were sustained under these conditions. The maximum capacity was
not measured, and these results set no ceiling and promise no other rate. The 250/s tail latency comes from a startup transient:
until a fresh database's first autoanalyze, the allocation-total triggers do sequential scans. Read
[`docs/benchmark-report-1h1.md`](docs/benchmark-report-1h1.md) for the method, the bottleneck evidence and the
limitations before quoting any of these numbers.

## Prerequisites

| Tool | Version | Notes |
|---|---|---|
| JDK | Eclipse Temurin 25 LTS | Enforced by the build (`[25,26)`) |
| Docker | Docker Desktop / Engine with Compose v2+ | Needed for PostgreSQL and integration tests |
| Maven | Not needed | Use the included wrapper (`./mvnw`, pins Maven 3.10.3 with SHA-256) |

## Run the whole system in Docker (Stage 3A)

Only Docker is needed: images build locally, for your machine's architecture, from pinned public base images.

```sh
docker compose -f deploy/compose.yaml up -d --build --wait                                   # synchronous
docker compose -f deploy/compose.yaml -f deploy/compose.distributed.yaml up -d --build --wait # Kafka + workers
curl -s http://127.0.0.1:18080/actuator/health
```

Only the gateway is reachable from the host, on `127.0.0.1:${LEDGERFLOW_HTTP_PORT:-18080}`. It refuses foreign `Host`
headers and cross-origin browser requests. The API listens on loopback inside the gateway's namespace. PostgreSQL and
Kafka publish no port. Verified on macOS arm64; amd64 was exercised only under emulation; Windows and Linux hosts are
intended but not verified. See
[`docs/deployment.md`](docs/deployment.md) for configuration, worker replicas, resources, troubleshooting and the
stack tests, and [ADR-0024](docs/decisions/0024-portable-compose-deployment.md) for the design.

## Quick start (development: host JVM)

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 25)   # macOS; elsewhere point JAVA_HOME at JDK 25

./mvnw verify                                       # unit + Testcontainers integration tests

docker compose -f infra/compose.yaml up -d --wait   # PostgreSQL 18.7 on 127.0.0.1:15432
# volume created before 1E.0 only, once, after review: infra/db/bootstrap-existing-volume.sh
./mvnw -pl api -am package -DskipTests
java -jar api/target/ledgerflow-api-0.1.0-SNAPSHOT.jar
curl http://127.0.0.1:8080/actuator/health

docker compose -f infra/compose.yaml down           # stop (keeps data volume)
```

The API connects as the restricted `ledgerflow_runtime` role and migrates as
`ledgerflow_migrator`; neither is a superuser (ADR-0008, `infra/db/README.md`).

Resetting local data is destructive: `docker compose -f infra/compose.yaml down -v` deletes the
`ledgerflow-pgdata` volume. Only disposable synthetic data should ever be in it.

### Kafka (optional, Stage 2A to 2C.1)

Kafka is in the `distributed` Compose profile and is **not** needed by the API. The `events/` and `worker/` tests use
their own disposable brokers. With `LEDGERFLOW_NOTIFICATIONS_MODE=outbox` the API also writes Kafka notifications to
the PostgreSQL outbox (V6) in the same transaction as each new invoice or payment delivery; the separate relay
publishes them ([runbook](docs/runbooks/outbox-relay.md), [ADR-0014](docs/decisions/0014-transactional-outbox-and-publisher-leases.md)).
The default (`none`) is the unchanged synchronous path. The optional reconciliation worker (Stage 2C.0) consumes the
notifications and reconciles from them, idempotently next to the synchronous API
([runbook](docs/runbooks/reconciliation-worker.md), [ADR-0015](docs/decisions/0015-reconciliation-consumer-and-processing-state.md)).

**Asynchronous processing (Stage 2C.1).** With `LEDGERFLOW_PROCESSING_MODE=asynchronous` (which requires
`LEDGERFLOW_NOTIFICATIONS_MODE=outbox`; other combinations refuse to start) the API records, journals and notifies in
one transaction and answers without reconciling: responses say `DEFERRED` (this request did not reconcile; not a claim
that the payment is pending). The worker reconciles from notifications. The **recovery sweeper** reconciles from
PostgreSQL whatever the notifications missed (lost messages, a stopped worker or relay) and needs no Kafka. Kafka
delivery stays at least once; what is exactly once is the financial effect and the one processed-event marker per
(consumer group, event), not the delivery. API, relay,
worker and sweeper start and stop independently: [processing modes](docs/runbooks/processing-modes.md),
[sweeper runbook](docs/runbooks/recovery-sweeper.md), [ADR-0016](docs/decisions/0016-asynchronous-acceptance-and-recovery-sweeper.md).

```bash
infra/kafka-up.sh        # starts Kafka, then exits non-zero unless the kafka-init step exited 0 (topics created)
docker compose -f infra/compose.yaml --profile distributed stop kafka kafka-init   # stop; the volume keeps messages
```

One Apache Kafka 4.4.0 broker (KRaft, combined controller and broker) on `127.0.0.1:19092`
(`LEDGERFLOW_KAFKA_PORT` overrides), limited to 1 CPU / 1 GiB. **A single broker is not highly available**:
it is a local development setup, PLAINTEXT, no authentication. Topics `ledger.invoice.v1` and
`ledger.payment.v1` have 8 partitions and time/size retention. Retention is **not a disk quota**: Kafka deletes only closed
segments, on a periodic check, so the volume can exceed the configured sizes; the Docker volume has no hard limit. Contracts: [`docs/data-contracts.md`](docs/data-contracts.md);
decision and reliability settings: [ADR-0013](docs/decisions/0013-kafka-and-event-contracts.md).
To discard only Kafka's data, stop Kafka and run `docker volume rm ledgerflow-kafkadata`. Do **not** use
`down -v` for this: it also deletes `ledgerflow-pgdata`.

## Modules

| Module | Purpose |
|---|---|
| `domain/` | Pure Java domain model and invariants (`Money` in exact minor units). No Spring, no JDBC. |
| `persistence/` | Flyway migrations and explicit JDBC code. No ORM. |
| `events/` | Stage 2A: versioned Kafka event contracts, partition keys, topic specification and client reliability settings. Independent of PostgreSQL. |
| `worker/` | Stage 2B: the outbox relay (`OutboxPublisher`, `OutboxRelay`): leases outbox rows, publishes them to Kafka at least once ([runbook](docs/runbooks/outbox-relay.md)). Stage 2C.0: the reconciliation worker (`ReconciliationWorker`): consumes both topics with manual acknowledgment, verifies each notification against PostgreSQL, reconciles through the existing services, quarantines invalid records ([runbook](docs/runbooks/reconciliation-worker.md)). Stage 2C.1: the recovery sweeper (`RecoverySweeper`): scheduled, bounded, fair passes that reconcile pending work straight from PostgreSQL, without Kafka ([runbook](docs/runbooks/recovery-sweeper.md)). Stage 2E.1: the parked-notification recovery worker (`RecoveryWorker`) and its local operator command (`RecoveryAdmin`): leased retries of parked notifications from their stored bytes, one item at a time, bounded per round, ending recovered or in manual review ([runbook](docs/runbooks/recovery-worker.md)). Stage 2F: crash-recovery experiments with real process kills at each crash window, a broker restart and a database outage (test sources only; [runbook](docs/runbooks/crash-recovery.md), ADR-0021). Stage 2G: 1 to 4 independent worker processes in one consumer group, takeover of a killed replica's partitions and a replacement, with capacity limits documented (test sources only; [runbook](docs/runbooks/replica-scaling.md), ADR-0022). |
| `api/` | Spring Boot 4 HTTP service: `/v1` REST API ([OpenAPI](docs/api/openapi.yaml)), `/actuator/health`, `/actuator/prometheus`. |
| `ledgersim/` | Python standard-library dataset generator and replay CLI: deterministic synthetic workloads with independent ground truth ([README](ledgersim/README.md)). |
| `benchmarks/` | LedgerBench: open-loop benchmark harness, the 1H.1 and 2H.1 trial runners ([README](benchmarks/README.md), [method](docs/benchmarking.md)). |
| `infra/` | Docker Compose for local infrastructure. |
| `docs/` | Architecture, ADRs, progress log. |

`frontend/` (Stage 3C) is the operations console: React, TypeScript, Vite and Tailwind, built into the gateway image and served on the same loopback port (`http://127.0.0.1:18080/`). It is read-only, shows money exactly and is not an authenticated product. See [ADR-0026](docs/decisions/0026-operations-console.md). Run `cd frontend && npm ci && npm run typecheck && npm run lint && npm test && npm run build`; the browser tests are `python3 -I deploy/test/uitest.py all` (disposable stacks, needs Docker).

## Pinned versions

Spring Boot 4.2.1 (Spring Framework 7.1.1) · PostgreSQL 18.7 (`postgres:18.7-trixie`) ·
Apache Kafka 4.4.0 (`apache/kafka:4.4.0`, clients 4.4.0 managed by Spring Boot) · Flyway 12.11.0 · PostgreSQL JDBC 42.7.15 · HikariCP 7.1.0 · Testcontainers 2.0.5 · JUnit 6.1.3 ·
AssertJ 3.27.7 · Maven 3.10.3 (wrapper 3.3.4). Library versions come from the Spring Boot parent.
See [ADR-0001](docs/decisions/0001-stack-build-and-versions.md).

## Data policy

Synthetic data only. Never commit real financial data, secrets, large generated datasets or
Docker volumes. Benchmark numbers are published only from actual measured runs.

## License

[MIT](LICENSE), Copyright (c) 2026 Tharun Vimalaadhithan. Third-party software run by the optional overlays keeps its own licences (see [`docs/release-readiness.md`](docs/release-readiness.md)).
