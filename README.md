# LedgerFlow

An open-source, self-hosted financial reconciliation engine prototype. It imports synthetic invoice
and payment events, matches transactions, explains discrepancies and keeps an auditable,
balanced ledger despite duplicates, delays and worker failures.

> **Status: Stage 1F (LedgerSim, at review; the REST API of 1E.1 is committed).** Invoices, idempotent payment ingestion, exact
> reconciliation and a double-entry ledger are reachable over a local REST API
> ([`docs/api/`](docs/api/README.md)). This is a synthetic-data engineering prototype, not a real-money processor, accounting product or compliance guarantee.
> The API has no authentication and binds to `127.0.0.1` only.

The full plan is in [`LedgerFlow-Blueprint.md`](LedgerFlow-Blueprint.md). Progress and recorded test
results are in [`docs/progress.md`](docs/progress.md).

## Prerequisites

| Tool | Version | Notes |
|---|---|---|
| JDK | Eclipse Temurin 25 LTS | Enforced by the build (`[25,26)`) |
| Docker | Docker Desktop / Engine with Compose v2+ | Needed for PostgreSQL and integration tests |
| Maven | Not needed | Use the included wrapper (`./mvnw`, pins Maven 3.10.3 with SHA-256) |

## Quick start

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 25)   # macOS; elsewhere point JAVA_HOME at JDK 25

./mvnw verify                                       # unit + Testcontainers integration tests

docker compose -f infra/compose.yaml up -d --wait   # PostgreSQL 18.7 on 127.0.0.1:55432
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

## Modules

| Module | Purpose |
|---|---|
| `domain/` | Pure Java domain model and invariants (`Money` in exact minor units). No Spring, no JDBC. |
| `persistence/` | Flyway migrations and explicit JDBC code. No ORM. |
| `api/` | Spring Boot 4 HTTP service: `/v1` REST API ([OpenAPI](docs/api/openapi.yaml)), `/actuator/health`, `/actuator/prometheus`. |
| `ledgersim/` | Python standard-library dataset generator and replay CLI: deterministic synthetic workloads with independent ground truth ([README](ledgersim/README.md)). |
| `infra/` | Docker Compose for local infrastructure. |
| `docs/` | Architecture, ADRs, progress log. |

`worker/`, `ledgersim/`, `frontend/` and `benchmarks/` are added in the stages that need them.

## Pinned versions

Spring Boot 4.2.1 (Spring Framework 7.1.1) · PostgreSQL 18.7 (`postgres:18.7-trixie`) ·
Flyway 12.11.0 · PostgreSQL JDBC 42.7.15 · HikariCP 7.1.0 · Testcontainers 2.0.5 · JUnit 6.1.3 ·
AssertJ 3.27.7 · Maven 3.10.3 (wrapper 3.3.4). Library versions come from the Spring Boot parent.
See [ADR-0001](docs/decisions/0001-stack-build-and-versions.md).

## Data policy

Synthetic data only. Never commit real financial data, secrets, large generated datasets or
Docker volumes. Benchmark numbers are published only from actual measured runs.

## License

To be decided before first public release (Stage 6).
