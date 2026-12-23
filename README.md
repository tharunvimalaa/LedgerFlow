# LedgerFlow

[![ci](https://github.com/tharunvimalaa/LedgerFlow/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/tharunvimalaa/LedgerFlow/actions/workflows/ci.yml) [![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE) [![Release](https://img.shields.io/github/v/release/tharunvimalaa/LedgerFlow)](https://github.com/tharunvimalaa/LedgerFlow/releases/latest)

**A fault-tolerant, event-driven financial reconciliation engine.**

LedgerFlow matches invoice and payment events, posts balanced double-entry journals, and surfaces discrepancies for review. It pairs a transactional PostgreSQL ledger with an optional Kafka processing pipeline, horizontally scalable reconciliation workers, and automatic recovery.

Built with Java 25, Spring Boot, PostgreSQL, Kafka, React, TypeScript and Docker.

> Local, synthetic-data engineering prototype. Not a real-money payment processor or production accounting system.

![LedgerFlow operations console](docs/demo-site/img/desktop-01-overview-demo-a.jpg)

[Live static demo](https://tharunvimalaa.github.io/LedgerFlow/) · [Demo walkthrough](docs/demo.md) · [Architecture](docs/architecture.md) · [Benchmark report](docs/benchmark-report-2h1.md) · [API reference](docs/api/README.md)

## Results

| Metric | Measured result |
|---|---:|
| Synthetic event deliveries tested | 3.49 million (3,486,000) |
| Committed financial effects | 4.99 million (4,993,468) |
| Expected conflicts handled | 53,267 |
| Unexpected failures / mismatches / financial audit findings | 0 / 0 / 0 |
| Valid benchmark trials | 26 |
| Committed financial effects per second | 358 at 250 requests/s offered (not a maximum; capacity was not measured) |
| Median API acknowledgement, distributed mode | 3.98 ms at 200 requests/s offered (synchronous 5.26 ms; no p50 difference at 250/s) |
| Crash-recovery scenarios verified | 6 |
| Worker replica counts tested | 1 to 4 (3 and 4 replicas: one trial each) |
| Monitoring alert rules | 31 |
| Automated tests | 1,100+ across Java, Python and frontend (Java: 978 in the latest full local run) |
| Demo validation | 247 checks passed |

**Financial effects:** one financial effect per business operation, even though Kafka delivery is at-least-once. Idempotency is enforced by database unique keys and atomic writes, not by Kafka.

Event and effect totals aggregate **26 valid trials on repeated synthetic workloads**, not unique production records. See the [results archive](docs/benchmark-results/2h1/) and [testing evidence](docs/progress.md).

## Architecture

```mermaid
flowchart LR
    Client[REST clients] --> API[Spring Boot API]
    UI[Operations console] --> API
    API --> DB[(PostgreSQL ledger + outbox)]
    DB --> Relay[Outbox relay]
    Relay --> Kafka[[Kafka]]
    Kafka --> Workers[Reconciliation workers]
    Workers --> DB
    Sweeper[Recovery sweeper] --> DB
    Metrics[Prometheus / Grafana] -.-> API
    Metrics -.-> Workers
```

- **Synchronous mode:** the API records and reconciles payments before responding.
- **Distributed mode:** intake commits the record, journal and outbox atomically; Kafka notifies workers, which reconcile through the same engine. The sweeper recovers pending work directly from PostgreSQL.
- **Correctness:** integer minor units, overflow checks, immutable balanced journals, tenant-scoped links, database-enforced allocation limits and idempotent operations.
- **Resilience:** at-least-once delivery, leased publishing, partition-aware consumers, bounded retries, quarantine, parking and redrive. Duplicate delivery does not imply duplicate financial effects.

## Run locally

Requires Docker with Compose. No host Java, Maven, Python or Node installation is needed.

```sh
docker compose -f deploy/compose.yaml -f deploy/compose.demo.yaml up -d --build --wait
docker compose -f deploy/compose.yaml -f deploy/compose.demo.yaml run --rm demo-seed
```

Open [http://127.0.0.1:18080](http://127.0.0.1:18080) and select `demo-a` or `demo-b`. The deterministic fixture includes partial payments, overpayments, duplicate deliveries, conflicts and out-of-order events.

For Kafka and reconciliation workers, add `-f deploy/compose.distributed.yaml` after `compose.yaml` in both commands. See the [deployment guide](docs/deployment.md) for worker counts, monitoring, configuration and troubleshooting.

To stop the synchronous demo while **keeping its data**:

```sh
docker compose -f deploy/compose.yaml -f deploy/compose.demo.yaml down
```

Use the same overlay files you started with. [Reset instructions](docs/demo.md#stop-and-reset) distinguish shutdown from destructive volume deletion.

## Operations console

| Invoice timeline | Journal explorer |
|---|---|
| ![Invoice timeline](docs/demo-site/img/desktop-03-invoice-timeline.jpg) | ![Journal explorer](docs/demo-site/img/desktop-08-journal-explorer.jpg) |
| ![Processing backlog](docs/demo-site/img/desktop-operations-backlog.jpg) | ![Grafana during a worker outage](docs/demo-site/img/desktop-grafana-overview-backlog.jpg) |

The console reads live API data. Optional Prometheus/Grafana dashboards expose worker health, offset distance, backlog and resource metrics. [Captured static demo](https://tharunvimalaa.github.io/LedgerFlow/) (not a running backend).

## Benchmarks

Three interleaved trials per architecture and rate, on one Apple M3 laptop with PostgreSQL limited to 2 CPU cores and 1 GiB RAM.

| Median at 250 offered events/s | Synchronous | Distributed (1 worker) |
|---|---:|---:|
| Committed financial effects/s | 358.2 | 358.2 |
| HTTP p99 from send | 23.4 ms | 63.2 ms |
| HTTP p99 from scheduled arrival | 32.5 ms | 486.3 ms |
| System CPU | 0.69 cores | 1.39 cores |
| Peak system memory | ~0.9 GiB | ~2.2 GiB |

One delivery can produce multiple financial effects. Throughput was effectively equal at 200 and 250 offered events/s; distributed processing consumed more resources. At 300/s, the shared database limited scaling: two worker replicas kept backlog bounded in three trials, while four diverged in the single trial run. The benefit demonstrated is independent recovery and asynchronous intake, not a proven throughput advantage.

**Maximum capacity is unmeasured.** Of 12 headline trials, 8 were sustained. Full [paired benchmark report](docs/benchmark-report-2h1.md) and [historical synchronous baseline](docs/benchmark-report-1h1.md).

## Verification and development

The test suite exercises SQL constraints, duplicate and conflicting events, allocation races, process kills between database and Kafka commits, broker restarts, connectivity failures, consumer rebalances and recovery. The final demo replay produced no duplicate financial effects and all 14 structural ledger-audit checks passed.

Development tests (JDK 25, Python 3.14 and Docker required):

```sh
./mvnw verify
python3 -m unittest discover -s ledgersim/tests
python3 -m unittest discover -s benchmarks/tests
```

| Area | Reference |
|---|---|
| Engineering decisions and invariants | [ADRs](docs/decisions/) · [Testing](docs/testing.md) |
| API and event contracts | [OpenAPI](docs/api/openapi.yaml) · [Data contracts](docs/data-contracts.md) |
| Workload generator and benchmarks | [LedgerSim](ledgersim/README.md) · [LedgerBench](benchmarks/README.md) |
| Operations and failure experiments | [Runbooks](docs/runbooks/) · [Monitoring](docs/monitoring.md) |
| Full development history | [Blueprint](LedgerFlow-Blueprint.md) · [Progress](docs/progress.md) |

## Limits and roadmap

Only synthetic USD data. The API and console are loopback-only; tenant selection is not authentication. No TLS, real-money processing, user validation, distributed tracing or high availability (one PostgreSQL instance, one Kafka broker). Do not expose the stack publicly. Native verification was on macOS arm64; amd64 was tested under emulation.

Next: database and Kafka performance profiling, CSV ingestion, larger workloads and analytics. Maximum production capacity is not established.

## License

[MIT](LICENSE) © 2026 Tharun Vimalaadhithan. Third-party software retains its own licenses. Developed with AI assistance; measured results, design decisions and test evidence are documented in the repository.
