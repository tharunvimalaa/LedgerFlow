# ADR-0024: Portable Docker Compose deployment, a loopback gateway, and one-shot provisioning

Date: 2026-12-21, amended 2026-12-22 (Stage 3A review corrections) · Status: accepted (2026-12-22, after the
verification recorded in `docs/progress.md`, Stage 3A review corrections)

## Context
Until Stage 2 the system ran as host JVMs (`java -jar ...`) against the compose database and broker in
`infra/compose.yaml`, which then published PostgreSQL on 127.0.0.1:55432 and Kafka on 127.0.0.1:59092. The blueprint's
Stage 3 exit adds a portable deployment: one-command startup on macOS, Windows and Linux, ARM64 and AMD64,
configurable host ports, services on the internal Docker network, automatic migrations and topic provisioning,
configurable worker replicas, no paid services or cloud credentials.

Constraints carried over unchanged:
- The API has no authentication. `LoopbackGuard` refuses to start unless `server.address` is loopback (ADR-0003, 1E).
- The API connects as the restricted runtime role. Flyway runs as the migration role. The administrator only creates
  the roles (ADR-0008).
- Durability stays at PostgreSQL defaults. Data checksums are on. Migrations are append-only and checksum-validated.
- 55432 and 59092 sit inside Docker's ephemeral host-port range. On 2026-12-20, Docker gave 55432 to Testcontainers'
  Ryuk, and a build failed at container setup (ADR-0023 Limitations, `docs/testing.md`).

## Decision

### 1. A separate compose project for the whole system
`deploy/compose.yaml` (synchronous, the default) and the overlay `deploy/compose.distributed.yaml` (Kafka and every
worker, API in asynchronous mode). The project is named `ledgerflow-demo`. No `container_name` is fixed, and no volume
`name:` is fixed. Containers, networks and volumes are therefore scoped by project: `-p <name>` gives a fully
separate set. The stack tests use this, and so does anyone running two copies side by side.

The development environment (`infra/compose.yaml`, project `ledgerflow`, volume `ledgerflow-pgdata`) is untouched, and
the two never share a resource. A test checks this (`PortableDeploymentFilesTest`).

Rejected: extending `infra/compose.yaml`. Its fixed names and volume hold the live development data. Any
`up`/`down` mistake there would act on that data.

### 2. Images built locally, from pinned multi-architecture bases
| Image | Base (pinned) | Contents |
|---|---|---|
| `ledgerflow-app:0.1.0-local` | build `eclipse-temurin:25.0.5.1_2-jdk-noble`; run `eclipse-temurin:25.0.5.1_2-jre-noble` | API jar, worker jar, a compiled health probe; user 10001 |
| `ledgerflow-postgres:18.7-local` | `postgres:18.7-trixie` | the two bootstrap files `infra/compose.yaml` mounts, baked in |
| `ledgerflow-gateway:1.30.9-local` | `nginx:1.30.9-alpine` | `deploy/gateway/nginx.conf` |
| (pulled) | `apache/kafka:4.4.0` | the broker, unchanged |

Every base publishes linux/amd64 and linux/arm64 (checked with `docker buildx imagetools inspect`). `docker compose
build` builds natively for the host's architecture. Nothing is pushed to a registry. The JDK is the one the host
builds use. Maven runs inside the build stage, so a host needs only Docker. The local Maven repository is a BuildKit
cache mount, not an image layer.

Two details matter on every host:
- The Maven wrapper (`only-script`) needs `unzip`. Without it, the wrapper silently switches to the `.tar.gz`
  distribution, which then fails the pinned `.zip` SHA-256. The build stage installs `unzip` (unpinned Ubuntu
  package, build stage only). The checksum check stays on.
- Bootstrap files are baked into the image, not bind-mounted. This avoids host-path sharing, file-mode and
  SELinux-label differences between Docker Desktop (macOS, Windows) and Linux. Line endings are LF through
  `.gitattributes` (`* text=auto eol=lf`). Each target directory is created explicitly before `COPY --chmod`,
  because `COPY --chmod` gives a directory it creates the file's mode (no execute bit). That made
  `/ledgerflow/bootstrap.sql` unreadable in the first build.

### 3. Networking: an internal data tier, a namespace holder, and a loopback-only API behind a gateway
- `backend` is `internal: true`: no route out of Docker. PostgreSQL, Kafka and every worker are only on it.
  **No database or broker port is published.** `deploy/compose.debug-ports.yaml` is an explicit opt-in that
  publishes the demo database on 127.0.0.1 (default 15433).
- `netns` is a namespace holder: the gateway image running `sleep infinity` (`init: true`, 0.1 CPU, 16 MiB). It is
  the only container with a host port: `127.0.0.1:${LEDGERFLOW_HTTP_PORT:-18080}:8080`. It is on `edge` and `backend`.
- `gateway` (nginx) and `api` both run with `network_mode: "service:netns"`. The API sets `SERVER_ADDRESS=127.0.0.1`,
  port 8081, so it listens on the shared namespace's loopback only. **`LoopbackGuard` is unchanged and still
  enforced.** No process outside that namespace can reach the API: not the host, not another container. The stack
  test shows port 8081 closed and 8080 open from the backend network, before and after every restart below.
- The gateway forwards only the API's public surface: `/v1/`, and `GET` on `/actuator/health[/**]`. Everything else
  returns 404, including `/actuator/prometheus` (internal scraping is a later stage).
- **Host and Origin checks (DNS rebinding and cross-origin requests).** The loopback bind keeps other machines out,
  but a web page in the user's own browser can still send requests to 127.0.0.1. The gateway therefore refuses,
  before proxying:
  - a `Host` other than `127.0.0.1`, `localhost` or `[::1]` (optionally with a port): 421. A rebinding page's
    requests carry its own host name.
  - an `Origin` that is not `http://` plus the request's own `Host`: 403. This includes `null`, and another port on
    localhost.
  - a `Sec-Fetch-Site` other than `same-origin` or `none`: 403. Browsers send it on every request, including
    `no-cors` ones that omit `Origin`.

  Requests without these headers (curl, scripts, the stack test, a typed URL) pass. The stack test checks 12 cases,
  including a cross-origin `POST /v1/invoices` that stores nothing. No CORS header is ever sent.
- **The future frontend** will be served by the same gateway from `/`. The browser then talks to one origin
  (`http://127.0.0.1:<port>`), so its requests are same-origin, there is no CORS, and the API is never published.
  Reaching it from beyond the machine would need authentication first (a separate decision).

Why a separate holder (first review): in the first design the API joined the **gateway's** namespace. Tested, that
was fragile. After `docker restart` of the gateway, after `up -d --force-recreate gateway`, and after a plain `up -d`
following them, the gateway answered 502: the running API stayed in the old, dead namespace. Only restarting the API
helped. With a holder that does nothing, neither the gateway nor the API owns the namespace. Each can crash,
restart or be recreated on its own. The stack test (`sync`) shows all of these recovering by themselves within
about 1 s (gateway) or 3 s (API):
- nginx exiting, which the restart policy restarts;
- `docker restart` of the gateway;
- `up -d --force-recreate --no-deps gateway`;
- `compose restart gateway`;
- `docker restart` of the API.

The remaining case is a restart of the holder itself outside compose, such as `docker restart` or a Docker Desktop
restart that starts it after the others. It gets a new namespace, which the running containers do not follow, and
requests fail. `depends_on: netns: {restart: true}` covers compose-driven restarts. For the rest, the documented
command is `docker compose ... up -d --wait --force-recreate --no-deps gateway api`. The stack test runs it after a
`docker restart` of the holder and gets access back.

Rejected:
- Binding the API to `0.0.0.0` in its container. That would require weakening `LoopbackGuard` and would expose the
  API to every container on the network.
- Publishing the API directly on host loopback. That would also need a non-loopback bind inside the container.
- `host` networking. It does not work the same way on Docker Desktop (macOS, Windows) as on Linux.
- CORS headers for a frontend on another port. Same-origin serving needs none, and every allowed origin is one more
  page that can drive an unauthenticated API.

### 4. Provisioning is a one-shot gate, not a side effect of startup
- `migrate` runs `DatabaseMigrationMain` (worker jar): the same `classpath:db/migration` and the same Flyway version
  as the API, as `ledgerflow_migrator`. `validateOnMigrate` is on. Clean, baseline and out-of-order are off. It exits
  0 when the schema is current (also when nothing was pending) and 1 on any failure, including a checksum mismatch.
  **It has no default database:** `LEDGERFLOW_MIGRATION_URL` must be set, and it does not fall back to
  `LEDGERFLOW_DB_URL`. A stray run on the host therefore cannot migrate the development database, which holds only
  V1 to V7 on purpose. `DatabaseMigrationMainTest` covers this.
- `kafka-init` runs `TopicProvisioningMain` (worker jar), which calls the existing `TopicProvisioner.ensure` for each
  `EventType` topic. It creates a topic if it is absent, then **verifies every topic, new or pre-existing**:
  partitions, replication factor, and every `LedgerTopics.config()` setting. It never alters an existing topic. A
  difference is refused with exit 1 and a log line that names it, because changing partitions or retention is a
  decision (ADR-0017), not a startup side effect. The first-pass shell `kafka-topics.sh --create --if-not-exists`
  silently accepted a wrong existing topic.

  Tested twice:
  - `TopicProvisioningMainIT` on real Kafka: a 4-partition topic, and a wrong `retention.ms`. Each is refused and
    left unchanged.
  - The stack test's `gates` scenario: `up` fails, `kafka-init` exits 1 naming the difference, and the relay and
    workers are not started. After the wrong topic is removed, the stack starts.
- The API, relay, workers, sweeper and recovery worker use `depends_on: {condition:
  service_completed_successfully}`. A failed gate means `up` fails and the dependents are not started. The stack
  test shows this with a wrong migration password and with the two wrong topics. With these conditions, the
  `kafka-up.sh` workaround of `infra/compose.yaml` is not needed.
- In the container deployment the API runs with `SPRING_FLYWAY_ENABLED=false` and holds **no migration-role
  password**. Least privilege: only the one-shot container ever has the schema owner's credential. Host runs
  (`java -jar`) are unchanged and still migrate on start.

### 5. Processes, names, shutdown, resources
- One image, one role per container: `ledgerflow api|migrate|provision-topics|outbox-relay|reconciliation-worker|
  recovery-sweeper|recovery-worker`. The entry point `exec`s the JVM, so the JVM is PID 1 and `docker stop`'s SIGTERM reaches the
  existing shutdown hooks. Graceful stop is observed as exit 143 (the JVM after its hooks ran) and the services' own
  `stopped: ...` / `Graceful shutdown complete` lines. Grace periods: 30 s for the API, 45 s for the workers (their
  bounded close is about 3 × 10 s), 60 s for PostgreSQL and Kafka.
- In a container every JVM is PID 1, so the default names (`relay-<pid>`, `reconciler-<pid>`, ...) would be equal
  across replicas. The entry point derives them from the container hostname instead (its short id, unique per
  container and stable across its restarts), unless a name is set. Same-name relays are harmless for correctness
  (ADR-0014), but distinct names keep logs, Kafka client ids and `application_name` apart (ADR-0022).
- Replicas: `LEDGERFLOW_RECON_REPLICAS` (default 2), or `--scale reconciliation-worker=N`. At most 8 do useful work
  (8 partitions per topic, ADR-0022).
- Heap is `-XX:MaxRAMPercentage=60` of each container's memory limit, with `-XX:+ExitOnOutOfMemoryError`, so an
  out-of-memory JVM exits and its restart policy brings it back. `LEDGERFLOW_JAVA_OPTS` replaces these options.
  Compose passes a host variable into a container only when the file lists it, and the first pass did not list it,
  so the documented override had no effect. Both compose files now set it on every Java service through one anchor
  (`x-java`), with the default above. `PortableDeploymentFilesTest` checks every Java service. The stack test checks
  an override (`sync`) and the default (`distributed`) in the environment of every Java container, and in the
  command line of every running JVM.

| Service | CPU limit | Memory limit |
|---|---|---|
| postgres | 2 | 1 GiB |
| kafka | 1 | 1 GiB (heap 256 to 512 MiB, as in infra) |
| api | 2 | 768 MiB |
| outbox-relay, each reconciliation-worker | 1 | 384 MiB |
| recovery-sweeper, recovery-worker | 1 | 320 MiB |
| migrate (one-shot) | 1 | 384 MiB |
| kafka-init (one-shot) | 0.5 | 256 MiB |
| gateway | 0.5 | 64 MiB |
| netns (namespace holder) | 0.1 | 16 MiB |

The sum of the long-running services' limits is about 1.8 GiB (4.6 CPUs) synchronous, and about 4.6 GiB (10.6 CPUs)
distributed with 2 workers, plus 384 MiB and 1 CPU per extra worker. The one-shots add up to 640 MiB for a few
seconds at start. These are limits, not measured use.

PostgreSQL connections at the defaults: API 10 + relay 2 + workers N×4 + sweeper 2 + recovery 2 + migrate 1, which is
25 with 2 workers and 49 with 8, against `max_connections` 100.

### 6. What is preserved, and how it is checked
| Property | How it is kept | Checked by (stack test, each scenario) |
|---|---|---|
| Durability | no server setting changed | `ledgerbench.environment.require_guards`: fsync, synchronous_commit, full_page_writes on; no role, database or auto.conf override |
| Data checksums | `--data-checksums` at init | same |
| Restricted roles | same bootstrap script, same grants | same guard: no runtime-owned relation, no membership, no forbidden privilege; a real runtime-role login |
| Integrity triggers | migrations unchanged | same guard: all 54 present, enabled, same functions |
| Migration checksums | same files, validating migrator | history equal to the development database's for the 7 versions it holds (read-only); `DatabaseMigrationMainIT` |
| Tenant isolation, one effect per operation, no over-allocation | application code unchanged | workload with a replay, a duplicate delivery and a cross-tenant reference; the 14 production `LedgerAudit` checks |

## Port 55432: resolution
- **Portable deployment: resolved by design.** It publishes no database or broker port. Its one default host port
  (18080) and the opt-in database port (15433) lie below the ranges Docker draws automatic host ports from (Linux
  32768 to 60999, macOS and Windows 49152 to 65535). Docker will therefore not hand them to another container.
  That is all it means. Another program can still hold them, and Windows can reserve blocks of ports below 49152
  (Hyper-V, WSL; `netsh int ipv4 show excludedportrange protocol=tcp`). Each is configurable, and the
  troubleshooting table says how.
- **Development environment: moved (applied 2026-12-22, after approval at the first review).** PostgreSQL is now on
  127.0.0.1:15432 and Kafka on 127.0.0.1:19092, which also lie below those ranges. The container was recreated
  with its volume. Identity, rows, roles, grants, triggers and migration history were verified unchanged before
  and after, from a backup and a read-only snapshot (`docs/deployment.md`). V8 to V10 were not applied. The
  benchmark harness refuses both the old and the new live ports. The disposable-database guard refuses the new one,
  and that is tested. Historical benchmark evidence still names 55432, as it was recorded. ADR-0003 has an amendment.
- The same collision class was observed once more, during this review's `./mvnw verify`, with neither port
  involved. Docker published Testcontainers' Ryuk on the wildcard 0.0.0.0:62862, an automatic port. A host process
  (the Claude Code CLI) already listened on 127.0.0.1:62862, and macOS allows both. Ryuk's `localhost:62862`
  therefore reached the wrong process, and the persistence integration tests failed at container setup. A re-run,
  with nothing changed, passed. LedgerFlow does not choose Testcontainers' ports. The lesson stands: fixed ports
  belong below the automatic ranges, and automatic ports can still collide on a busy host.

## Consequences
- `docker compose -f deploy/compose.yaml up -d --build --wait` starts the synchronous system. Adding
  `-f deploy/compose.distributed.yaml` starts the distributed one. Docker is the only prerequisite.
- Two configurations now exist: host JVMs on `infra/compose.yaml` (development, tests, benchmarks) and the
  containerised demo. Benchmarks keep using the host configuration (ADR-0023). No container figure is a benchmark.
- New code: `DatabaseMigrationMain` and `TopicProvisioningMain` (worker), plus tests (`DatabaseMigrationMainTest`,
  `DatabaseMigrationMainIT`, `TopicProvisioningMainIT`, `PortableDeploymentFilesTest`). No production code path of
  the API or the workers changed. Defaults changed: the development ports (15432, 19092).
- The stack tests are isolated from the developer's settings and verify their own cleanup. Every compose call
  gets an explicit `--env-file`, so `deploy/.env` is not read; a preflight proves it. A scenario fails if `down -v`
  leaves any container, network or volume of its project.

## Limitations
- **Verified only on macOS arm64** (Docker Desktop 29.8.0, Compose v5.5.1): native arm64 images, every scenario.
  linux/amd64 was exercised only under emulation on the same Mac, with the same scenarios passing (`docs/progress.md`).
  **Windows and Linux hosts are intended, not verified.** Windows needs Docker Desktop with WSL 2. Linux needs Docker
  Engine with the Compose v2 plugin. Docker Engine 28 or later is recommended: its release hardened the default
  handling of inbound traffic to container addresses.
- A restart of the `netns` holder outside compose needs the recovery command above. It does not recover by itself.
- Workers have no container healthcheck. A worker that exits unhealthy (status 2) is restarted by
  `restart: unless-stopped`, and `up --wait` treats it as ready once it is running. Worker healthchecks and richer
  operational monitoring are carried forward to Stage 3D.
- The Host and Origin checks protect against browsers. They are not authentication: any local process can still
  call the API, as before.
- One broker, replication factor 1, as before (ADR-0013).
- If the init script fails on a fresh volume (for example an unreadable bootstrap file, as in the first build), the
  official PostgreSQL entrypoint finds a non-empty data directory on its next start and skips initialisation. The
  database then has no LedgerFlow roles. The `migrate` gate refuses it, so nothing runs on it. The fix is
  `down -v` and a fresh start (troubleshooting).
- Image builds are not reproducible bit for bit: `unzip` and the OS packages of the base images are what the pinned
  tags contain. The Java dependencies are pinned by the build.
