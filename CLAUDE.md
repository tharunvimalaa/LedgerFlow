# LedgerFlow: working rules for Claude Code

Source of truth: the accepted ADRs in `docs/decisions/`. Progress log: `docs/progress.md`. Decisions: `docs/decisions/`.

## Scope
- Synthetic data only. Local-only prototype; not a real-money processor or compliance product.
- Work one stage at a time. Stop at each stage's exit gate for review.
- Do not add Kafka, ClickHouse, Valkey, UI or Rust before the stage that calls for them.
- Do not change the agreed stack (Java 25, Spring Boot 4.2.x, PostgreSQL 18, Maven) without an ADR.

## Financial invariants (hard requirements)
- Money is `long` minor units via `dev.ledgerflow.domain.money.Money`. Never `double`/`float`.
  Use `Math.*Exact`; overflow must throw, never wrap or truncate.
- Every journal transaction balances per tenant and currency. Posted journals are immutable;
  corrections are compensating entries.
- One financial effect per business operation: enforced by DB unique keys + atomic writes,
  not by Kafka or a cache.
- Every query and link is tenant-scoped. No cross-tenant matches.
- No over-allocation: allocated amount stays between 0 and invoice amount.

## Engineering rules
- Plain JDBC (`JdbcClient`), no ORM. Flyway migrations are append-only.
- Pin versions. The Spring Boot parent manages library versions; override only via ADR.
- Tests: unit tests `*Test` (surefire), Docker-backed integration tests `*IT` (failsafe).
- Never disable durability (fsync, synchronous_commit) or integrity checks to look faster.
- Never fabricate test results, benchmark numbers, user feedback or resume claims.
- Bind every local port to 127.0.0.1. Never stop or modify containers not named `ledgerflow-*`.
- No commits, remotes or pushes unless the user asks. Ask before destructive operations or installs.

## Commands
- JDK: `export JAVA_HOME=$(/usr/libexec/java_home -v 25)`
- Build + all tests: `./mvnw verify` (needs Docker running)
- Unit tests only: `./mvnw test`
- Database: `docker compose -f infra/compose.yaml up -d --wait` / `... down`
- Run API: `./mvnw -pl api -am package -DskipTests && java -jar api/target/ledgerflow-api-0.1.0-SNAPSHOT.jar`
- Portable demo (Stage 3A, separate project `ledgerflow-demo`): `docker compose -f deploy/compose.yaml [-f deploy/compose.distributed.yaml] up -d --build --wait`
- Stack tests (isolated `ledgerflow-st-*` projects): `python3 -I deploy/test/stacktest.py all`
