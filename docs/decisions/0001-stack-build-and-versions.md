# ADR-0001: Stack, build tool and pinned versions

Date: 2026-12-18 · Status: accepted (Stage 0)

## Context
The blueprint fixes Java 25, Spring Boot 4.x, PostgreSQL 18, Kafka 4.x and Maven. Exact patch
versions were deferred to scaffold time and must be verified against official sources.
The host is an Apple M3 (arm64), 8 cores, 24 GiB RAM; Docker Desktop has 8 CPUs / 7.75 GiB.

## Decision
| Component | Version | Verified by |
|---|---|---|
| JDK | Temurin 25.0.5.1+2 LTS (arm64) | Adoptium API; SHA-256 checked on download |
| Maven | 3.10.3 via Maven Wrapper 3.3.4 (`only-script`) | Maven Central SHA-512; SHA-256 pinned in `maven-wrapper.properties` |
| Spring Boot | 4.2.1 (latest on Maven Central) | Official 4.2 system-requirements page: Java 17 to 27 supported |
| Spring Framework | 7.1.1 | Managed by Boot 4.2.1 |
| PostgreSQL | 18.7 (`postgres:18.7-trixie`) | Docker Hub tag list; arm64 in manifest; `SELECT version()` |
| Flyway | 12.11.0 + `flyway-database-postgresql` | Managed by Boot 4.2.1 |
| PostgreSQL JDBC | 42.7.15 | Managed by Boot 4.2.1 |
| Testcontainers | 2.0.5 | Managed by Boot 4.2.1 |
| JUnit / AssertJ | 6.1.3 / 3.27.7 | Managed by Boot 4.2.1 |

Library versions come from the Spring Boot parent, not individually, so they are known to work
together. Flyway 13.x exists on Maven Central, but we keep Boot's managed 12.11.0 rather than
override it. The PostgreSQL image tag is defined once in `pom.xml` (`ledgerflow.postgres.image`)
for tests and repeated in `infra/compose.yaml`; both must change together.

Build guards: `maven-enforcer-plugin` requires JDK `[25,26)`, Maven 3.9+, dependency
convergence. The compiler runs with `-Xlint:all -Werror`.

Tests: `*Test` classes run in surefire (`./mvnw test`, no Docker). `*IT` classes run in failsafe
(`./mvnw verify`) against a real PostgreSQL via Testcontainers.

## Installation notes
- Temurin 25 was installed without `sudo` into `~/Library/Java/JavaVirtualMachines` (the Homebrew
  cask needs an interactive sudo password). macOS `java_home` finds it, and it is now the default `java`.
- No global Maven install. A checksum-verified Maven was used once from a temp directory to
  generate the wrapper.

## Consequences
- Upgrading any version is a deliberate change: bump, run `./mvnw verify`, update this ADR.
- Kafka 4.x versions are chosen in Stage 2 (Maven Central currently lists kafka-clients 4.4.0).
