# LedgerFlow

An open-source, self-hosted financial reconciliation engine prototype. It imports synthetic invoice
and payment events, matches transactions, explains discrepancies and keeps an auditable,
balanced ledger despite duplicates, delays and worker failures.

> **Status: Stage 1 and Stage 2 complete.** Stage 1 is the correct synchronous MVP and its baseline benchmark (1A to 1H.1). Stage 2 is the distributed variant (2A to 2H.1): transactional outbox and lease-based relay, Kafka, replicated reconciliation workers, a recovery sweeper, retry and parking, crash-recovery and multi-replica experiments, and a paired synchronous-versus-distributed benchmark. The default API path is still synchronous; the distributed path is opt-in. Stage 3A (portable deployment), 3B (dashboard APIs) and 3C (operations console) are done; Stage 3D.0 (service metrics and health, [`docs/metrics.md`](docs/metrics.md)) is accepted, and Stage 3D.1 (an optional Prometheus and Grafana overlay with dashboards and alert rules, [`docs/monitoring.md`](docs/monitoring.md)) is accepted. Invoices, idempotent payment
> ingestion, exact reconciliation and a double-entry ledger are reachable over a local REST API
> ([`docs/api/`](docs/api/README.md)). This is a synthetic-data engineering prototype, not a real-money processor, accounting product or compliance guarantee.
> The API has no authentication and binds to `127.0.0.1` only.

The full plan is in [`LedgerFlow-Blueprint.md`](LedgerFlow-Blueprint.md). Progress and recorded test
results are in [`docs/progress.md`](docs/progress.md).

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

Steady-state throughput is **at least 250 events/s** under these conditions. The maximum capacity was not measured,
and these results set no ceiling and promise no higher rate. The 250/s tail latency comes from a startup transient:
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

To be decided before first public release (Stage 6).
