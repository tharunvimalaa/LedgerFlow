# LedgerFlow progress log

## Stage 0: bootstrap (2026-12-18), approved

### Review
- 2026-12-18: Stage 0 passed architectural review by the project owner.
- Correction applied before commit: ADR-0002 money range fixed to about ±9.22 × 10^18 cents
  (about ±9.22 × 10^16 USD).
- Post-review host check: JDK 23.0.2 (Oracle) and 24.0.1 (Temurin cask) remain installed next to
  JDK 25. No shell configuration files (`~/.zshrc`, `~/.zprofile`, `~/.bashrc`) were changed, and
  there is no `~/.m2/settings.xml` or `~/.mavenrc`. The only global side effects are the user-level
  JDK 25 folder and the Maven download cache in `~/.m2/repository`.

### Done
- Host inspected: Apple M3 arm64, 8 cores, 24 GiB RAM, about 116 GiB free disk. Docker 29.8.0 /
  Compose v5.5.1; Docker Desktop allocation 8 CPUs / 7.75 GiB. Nine unrelated containers running;
  none were stopped, modified or removed.
- Installed Temurin JDK 25.0.5.1+2 (user-level, SHA-256 verified). Maven Wrapper 3.3.4 pinned to
  Maven 3.10.3 with SHA-256.
- `git init` (branch `main`). Nothing committed.
- Scaffolded the Maven modules `domain`, `persistence`, `api`, plus Compose, CI, CLAUDE.md, README, ADRs 0001 to 0003.

### Exit criteria and evidence
| Criterion | Result | Evidence |
|---|---|---|
| Project builds | Pass | `./mvnw -B clean verify`: BUILD SUCCESS, 16.3 s |
| Clean test command | Pass | 21 tests, 0 failures: `MoneyTest` 14, `BaselineMigrationIT` 4, `ApiHealthIT` 3 |
| Local DB healthy | Pass | `ledgerflow-postgres` healthy on 127.0.0.1:55432; PostgreSQL 18.7 aarch64; data_checksums, fsync, synchronous_commit all `on` |
| API runs against local DB | Pass | Packaged jar: Flyway applied V1; `/actuator/health` UP (db UP); readiness 200; bound to 127.0.0.1:8080 only |
| Initial ADR with constraints | Pass | `docs/decisions/0001` (stack), `0002` (money), `0003` (infra/ports) |

### Commands
```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 25)
./mvnw verify
docker compose -f infra/compose.yaml up -d --wait
```

### Known issues and limitations
- CI workflow is written but has **never run**: there is no remote. It runs on the first push to GitHub.
- The api integration tests print a JDK warning about Mockito/Byte Buddy loading an agent
  dynamically. It is harmless today, but future JDKs will block it. Fix in Stage 1 by configuring
  the Mockito agent explicitly in surefire/failsafe.
- `docs/benchmark-results/`, `runbooks/` and `product/` are not created yet (nothing to put in them).
- No LICENSE chosen yet.
- `ledgerflow-postgres` is left running (`restart: unless-stopped`). Stop it with
  `docker compose -f infra/compose.yaml down`.

### Next: Stage 1 (not started)
Domain invariants, migrations for invoices/payments/journals, synchronous APIs, exact matching,
LedgerSim v0, and the duplicate/race/cross-tenant integration test suite.
