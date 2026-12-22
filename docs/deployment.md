# Portable deployment (Stage 3A)

Decision record: [ADR-0024](decisions/0024-portable-compose-deployment.md). Synthetic data only. This is a local
prototype, not a production deployment: the API has no authentication and must stay on loopback.

## What you get

The gateway also serves the operations console (Stage 3C, [ADR-0026](decisions/0026-operations-console.md)) at
`http://127.0.0.1:18080/`, built into the same image. The demo tenant list it offers comes from
`LEDGERFLOW_DEMO_TENANTS` (default `demo-a,demo-b`; ids that do not match the API pattern are dropped). Browser tests:
`python3 -I deploy/test/uitest.py all` runs both modes in disposable `ledgerflow-st-ui*` projects, seeds a synthetic
workload, checks results against SQL, and verifies that the live database container is untouched.

```
 host 127.0.0.1:${LEDGERFLOW_HTTP_PORT:-18080}
            │
   ┌────────▼──────────────────────────────┐  edge network
   │ netns: holds one network namespace    │  `sleep` only; the only published port
   │  ┌───────────────┐  ┌──────────────┐  │
   │  │ gateway :8080 │─▶│ api :8081    │  │  both JOIN the namespace; the API listens on 127.0.0.1
   │  │ (nginx)       │  │ (loopback)   │  │  (LoopbackGuard unchanged); the gateway forwards /v1/ and health,
   │  └───────────────┘  └──────────────┘  │  refuses foreign Host headers and cross-origin browser requests
   └────────┬──────────────────────────────┘
            │ backend network (internal: no route out of Docker, no published ports)
   ┌────────┼───────────────┬───────────────┬──────────────────────┐
 postgres  migrate (once)  kafka            kafka-init (once)       outbox-relay, reconciliation-worker ×N,
                           (distributed)    (distributed)           recovery-sweeper, recovery-worker (distributed)
```

### Metrics and health (Stage 3D.0)
Every service exports Prometheus metrics, and every worker exposes liveness and readiness, on internal-only paths
([ADR-0027](decisions/0027-service-instrumentation-and-operational-health.md), contract in [`metrics.md`](metrics.md),
how to read them in [`runbooks/observability.md`](runbooks/observability.md)). Nothing new is published to the host.

- The API's `/actuator/prometheus` is served by a **second gateway listener, port 9091**, in the shared network
  namespace: reachable only from containers on the compose networks (private address ranges), forwarding that one `GET`
  path. The public port still answers it with 404, and the API still listens on loopback only.
- Each worker (`outbox-relay`, `reconciliation-worker`, `recovery-sweeper`, `recovery-worker`) and the new
  `kafka-lag-monitor` (read-only consumer-lag exporter, distributed overlay) serve `/metrics`, `/health/live` and
  `/health/ready` on port 9400 of the internal `backend` network. Their container healthcheck is **liveness**, which
  ignores dependencies: stopping PostgreSQL or Kafka makes workers not ready (as does a dependency never observed or
  stale) but neither unhealthy nor restarted.
- Prometheus, Grafana, dashboards and alert rules are an **optional overlay** (Stage 3D.1, below); the deployment works
  without it.

### Optional monitoring (Stage 3D.1)
[ADR-0028](decisions/0028-monitoring-stack.md), [`monitoring.md`](monitoring.md), [`runbooks/monitoring.md`](runbooks/monitoring.md).
```bash
docker compose -f deploy/compose.yaml -f deploy/compose.monitoring.yaml up -d --build --wait          # synchronous
docker compose -f deploy/compose.yaml -f deploy/compose.distributed.yaml \
  -f deploy/compose.monitoring.yaml -f deploy/compose.monitoring-distributed.yaml up -d --build --wait  # distributed
```
Grafana is the only addition published to the host, on `127.0.0.1:13000` (`LEDGERFLOW_GRAFANA_PORT`), login required
(`LEDGERFLOW_GRAFANA_ADMIN_PASSWORD`). Prometheus (pinned `v3.5.0`) has no host port. Use the same file list for every later command.
Alert rules are evaluated by Prometheus; there is no Alertmanager, so nothing is notified.

| Configuration | Files | Processing |
|---|---|---|
| Synchronous (default) | `deploy/compose.yaml` | reconciles inside the request (Stage 1 path) |
| Distributed | `deploy/compose.yaml` + `deploy/compose.distributed.yaml` | API records and announces; workers reconcile from Kafka; sweeper and recovery worker cover failures (ADR-0016) |

## Platform support

| Host | Status |
|---|---|
| macOS, Apple silicon (arm64), Docker Desktop 29.8.0, Compose v5.5.1 | **Verified**: both configurations, native arm64 images, the full stack test (below) |
| linux/amd64 images | **Exercised under emulation only**, on the same Mac (Docker Desktop's amd64 emulation): every container reported `x86_64`. That is not a native amd64 host |
| macOS Intel, Windows 10/11 (Docker Desktop, WSL 2 backend), Linux amd64/arm64 (Docker Engine + Compose plugin) | **Intended, not verified**: no such host was available |

Every base image publishes linux/amd64 and linux/arm64, and images are built locally for the host's own
architecture. Nothing is pulled from a private registry, and no cloud account is needed.

## Requirements

- Docker Desktop (macOS, Windows) or Docker Engine with the Compose plugin (Linux). Verified with Compose v5.5.1.
  The files use `depends_on` conditions (`service_completed_successfully`, `restart: true`), `init` and `up --wait`.
  Older Compose v2 releases lack some of these: update Compose if `docker compose config` rejects the files. No
  minimum version below the verified ones has been tested.
- Internet access for the **first build only**: base images from Docker Hub and Maven dependencies from Maven
  Central. Both are free.
- Resources (container limits of the long-running services; the one-shot `migrate` and `kafka-init` add up to
  640 MiB for a few seconds at start; actual use is lower):

| | CPU limits | Memory limits | Disk (images) |
|---|---|---|---|
| Synchronous | 4.6 | about 1.8 GiB | about 1.4 GiB (app 610 MB, postgres 695 MB, gateway 101 MB) |
| Distributed, 2 workers | 10.6 | about 4.6 GiB (+384 MiB and 1 CPU per extra worker) | + Kafka 1.41 GB (as `docker image ls` reports it) |

  One sample of observed use (4 workers, after a small workload drained) was about 1.6 GiB in total (`progress.md`,
  Stage 3A). Docker Desktop's default memory allocation (often 8 GiB) is enough for either, if other projects leave
  room. Limits are caps, not reservations, and Docker does not refuse to start when their sum exceeds the VM's memory.
- Windows: clone with Git's default settings. `.gitattributes` keeps every text file LF, which the shell entry
  points need. If you cloned with `core.autocrlf=true` and a build fails with `/bin/sh^M` or `bad interpreter`,
  re-clone with `git -c core.autocrlf=false clone ...`.

## Start

From the repository root:

```sh
# Synchronous (default)
docker compose -f deploy/compose.yaml up -d --build --wait

# Distributed (Kafka and all workers)
docker compose -f deploy/compose.yaml -f deploy/compose.distributed.yaml up -d --build --wait
```

The first build takes a few minutes (Maven runs inside the build). `--wait` returns once PostgreSQL, the gateway
and the API are healthy, after `migrate` (and, distributed, `kafka-init`) exited 0. If either one-shot fails, `up`
fails and the services that depend on it are not started.

- `migrate` validates checksums and applies pending migrations as the migration role.
- `kafka-init` creates each contract topic if it is absent, and **verifies every topic, new or existing**:
  partitions, replicas and every `LedgerTopics` setting. It never alters an existing topic. A wrong topic needs a
  decision (ADR-0017), not a silent fix.

The same commands work in PowerShell, cmd and any POSIX shell.

Try it (tenants `demo-a` and `demo-b` are created at start; no financial data is):

```sh
curl -s http://127.0.0.1:18080/actuator/health
curl -s -X POST http://127.0.0.1:18080/v1/invoices -H 'X-LedgerFlow-Tenant: demo-a' -H 'Content-Type: application/json' \
  -d '{"source":"billing","external_ref":"INV-1","amount_minor":"125000","currency":"USD","issued_at":"2026-01-05T09:00:00Z"}'
curl -s http://127.0.0.1:18080/v1/dashboard/summary -H 'X-LedgerFlow-Tenant: demo-a'
```

More requests are in [`docs/api/README.md`](api/README.md). Replace its `API=http://127.0.0.1:8080` with the
gateway's address.

**What the gateway accepts.**
- The `Host` header must be `127.0.0.1`, `localhost` or `[::1]`, with any port. Anything else gets 421. This stops
  DNS rebinding: a hostile page whose own name resolves to 127.0.0.1 still sends its own name.
- A request carrying `Origin` must be same-origin (`Origin` equal to `http://<Host>`), else 403.
- `Sec-Fetch-Site`, when present, must be `same-origin` or `none`, else 403.

curl, scripts and typed URLs send neither header and pass. The console (Stage 3C) is served from the same origin.

## Configure

Copy `deploy/.env.example` to `deploy/.env` (git-ignored). Compose reads it automatically for these commands.

| Variable | Default | Effect |
|---|---|---|
| `LEDGERFLOW_HTTP_PORT` | 18080 | the host port, always on 127.0.0.1 |
| `LEDGERFLOW_RECON_REPLICAS` | 2 | reconciliation workers (distributed). At most 8 do useful work. Or use `--scale reconciliation-worker=N` |
| `LEDGERFLOW_DEMO_TENANTS` | `demo-a,demo-b` | tenants created at API start if absent; set it empty for none |
| `LEDGERFLOW_PROCESSING_MODE` | `asynchronous` (distributed) | set `synchronous` with the overlay for the diagnostic mode (ADR-0016) |
| `LEDGERFLOW_DB_PASSWORD`, `LEDGERFLOW_MIGRATION_PASSWORD`, `LEDGERFLOW_DB_ADMIN_*` | local-only demo values | used when the volume is **first** created |
| `LEDGERFLOW_JAVA_OPTS` | `-XX:MaxRAMPercentage=60 -XX:+ExitOnOutOfMemoryError` | JVM options of every Java container (api, migrate, kafka-init, relay, workers, sweeper, recovery worker); the compose files pass it explicitly. **Replace** the whole value: keep `-XX:+ExitOnOutOfMemoryError`, and keep the heap below each container's memory limit (ADR-0024 table) |
| `LEDGERFLOW_DEMO_DB_PORT` | 15433 | only with `compose.debug-ports.yaml` |

Set these in `deploy/.env` or in the shell that runs `docker compose`. A shell variable takes precedence over
`deploy/.env`.

**About the default ports.** 18080 (and 15433, opt-in) lie below the ranges Docker and the operating systems draw
automatic ports from (Linux 32768 to 60999, macOS and Windows 49152 to 65535). So Docker will not hand them to another
container the way it once handed 55432 to Testcontainers. That is not a guarantee that they are free: another
program may use them, and Windows may reserve blocks of ports below 49152 (Hyper-V or WSL; list them with
`netsh int ipv4 show excludedportrange protocol=tcp`). If one is taken, choose another port (troubleshooting).

The in-network database and broker addresses are fixed in the compose files. Your shell's `LEDGERFLOW_DB_URL` (the
development database) is never used by the containers.

**Database access (opt-in).** No database port is published by default. To use psql or an IDE:

```sh
docker compose -f deploy/compose.yaml -f deploy/compose.debug-ports.yaml up -d     # 127.0.0.1:15433
# or, with nothing published:
docker compose -f deploy/compose.yaml exec postgres psql -U ledgerflow -d ledgerflow
```

Kafka is never published. Use `docker compose -f deploy/compose.yaml -f deploy/compose.distributed.yaml exec kafka
/opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group
ledgerflow.reconciliation.v1 --members`.

## Stop, restart, remove

```sh
F="-f deploy/compose.yaml -f deploy/compose.distributed.yaml"   # or only -f deploy/compose.yaml
docker compose $F stop                 # graceful (SIGTERM); data kept
docker compose $F up -d --wait         # start again; migrate re-runs as a no-op, kafka-init re-verifies
docker compose $F down                 # remove containers and networks; volumes (data) kept
docker compose $F down -v              # ALSO DELETES the demo's database and Kafka volumes
```

(PowerShell: write the `-f` options out instead of using `$F`; zsh does not split `$F` either.)

The demo's volumes are `ledgerflow-demo_pgdata` and `ledgerflow-demo_kafkadata`. They are separate from the
development database's `ledgerflow-pgdata`, which these commands never touch.

**Gateway and API restarts recover by themselves.** The gateway and the API both join the `netns` holder's
namespace, so each can crash, restart or be recreated without cutting the other off. The stack test does all of
these: nginx exiting (restarted by its restart policy), `docker restart`, `up --force-recreate gateway`,
`compose restart gateway`, and restarting the API. Access came back within about 1 s of the gateway, or 3 s of the
API, being up.

**The holder itself is the exception.** If the `netns` container is restarted outside compose (`docker restart`, a
Docker Desktop restart in which it comes up after the others, or `--force-recreate netns`), it gets a new namespace
that the running gateway and API do not follow. Requests then fail (connection reset). Recover with this command,
which the stack test ran:

```sh
docker compose $F up -d --wait --force-recreate --no-deps gateway api
```

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `Bind for 127.0.0.1:18080 failed: port is already allocated`, or `An attempt was made to access a socket in a way forbidden` (Windows) | another program or a reserved range holds the port | `LEDGERFLOW_HTTP_PORT=18081 docker compose ... up -d --wait` (or set it in `deploy/.env`) |
| `service "migrate" didn't complete successfully: exit 1` | see `docker compose ... logs migrate`. Usual causes: the passwords in `.env` were changed after the volume was created (roles keep their first passwords), or a migration file was edited (checksum mismatch) | restore the original passwords, or start over with `down -v`; never edit an applied migration (CLAUDE.md) |
| `migrate` fails with `role "ledgerflow_migrator" does not exist` | the volume's first initialisation failed part-way (the postgres entrypoint never retries it) | `docker compose ... down -v`, then `up` again |
| `service "kafka-init" didn't complete successfully` and its log says `topic provisioning refused: ... has N partitions, contract says 8` or `... <setting>=X, contract says Y` | a topic exists with a layout or setting other than the contract (for example one created by hand) | decide whether its data matters. For a disposable demo, delete the topic (`... exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic <name>`) or the volume (`down -v`), then `up` again |
| `kafka-init` fails without a refusal line | broker not ready, or not enough memory | `docker compose ... logs kafka kafka-init`; give Docker more memory |
| 421 `misdirected_request` | the `Host` header is not 127.0.0.1, localhost or [::1] (a proxy, or a custom host name) | call `http://127.0.0.1:<port>` or `http://localhost:<port>` |
| 403 `cross_origin_refused` / `cross_site_refused` | a browser page of another origin (another port counts) called the API | serve the page from the gateway (Stage 3 frontend) |
| Requests reset after Docker Desktop restarted, or after `docker restart` of the `netns` container | the holder got a new namespace | `docker compose ... up -d --wait --force-recreate --no-deps gateway api` |
| A Java container restarts, `Exited (3)` or OOM | heap too large for the container in a `LEDGERFLOW_JAVA_OPTS` override | remove the override, or lower its heap |
| Build: `Failed to validate Maven distribution SHA-256` | the wrapper fell back to `.tar.gz` because `unzip` is missing | use `deploy/app/Dockerfile` unchanged (it installs `unzip` in the build stage) |
| Build: `/bin/sh^M: bad interpreter` (Windows) | CRLF line endings | re-clone with `core.autocrlf=false` |
| Requests return 404 `{"error":"not_found"}` | the gateway forwards only `/v1/` and `/actuator/health` | use those paths |

Logs: `docker compose ... logs -f api` (or `gateway`, `outbox-relay`, `reconciliation-worker`, ...). Each container
keeps at most 3 × 10 MB.

## Tests (isolated, disposable)

```sh
docker compose -f deploy/compose.yaml build            # the images under test
python3 -I deploy/test/stacktest.py all                # preflight, sync, distributed, observability, gates: 274 s native arm64, 720 s emulated amd64
```

Every scenario runs in its own compose project `ledgerflow-st-<random>`, on a random free loopback port in 20000 to
32000. It refuses to start if any `ledgerflow-st-*` resource is left over from an earlier run.

- **Settings are isolated.** Every compose call gets an explicit `--env-file` written by the test, so `deploy/.env`
  is not read, and the shell's `LEDGERFLOW_*` and `COMPOSE_*` variables are removed. A preflight check shows this on
  a copy of the compose file: plain compose does read a poisoned `.env` placed next to it, and the test's env file
  ignores it.
- **Cleanup is verified.** A scenario fails if `down -v` fails or leaves any container, network or volume of its
  project, and the run fails if any `ledgerflow-st-*` resource remains.
- **The development database is watched.** The test records the `ledgerflow-postgres` container's id, start time,
  restarts and port before and after, and fails if they differ. It reads that database's migration history once,
  in a read-only transaction.

The JSON report goes to `deploy/test/out/` (git-ignored).

| Scenario | What it shows |
|---|---|
| `preflight` | the env-file isolation above |
| `sync` | clean start; the migration gate; exposure (only `netns` publishes, on 127.0.0.1; gateway and API in its namespace; the API port closed from the Docker network; backend internal); `LEDGERFLOW_JAVA_OPTS` (an override) in every Java container's environment and JVM command line; the gateway's Host and Origin rules (12 cases, including a cross-origin POST that stores nothing); the benchmark's durability, role and trigger guards; migration checksums; a workload with a replay, a duplicate delivery and a cross-tenant reference; the 14 `LedgerAudit` checks; gateway and API restarts and recreation, and the holder-restart recovery command; graceful stop (exit codes, clean-stop log lines); identical state after `stop`/`start` and after `down`/`up`; a failed migration blocking the API |
| `distributed` | as above where it applies (with the default `LEDGERFLOW_JAVA_OPTS`), plus `kafka-init`'s verification; 3 replicas, then `--scale` to 1, then 4, then a graceful stop and a restart with 2. Each phase waits for a settled group (every member owns partitions, disjoint, all 16, identical in two samples), drains a workload, checks that the assignment did not change and that every replica completed work. Kafka topic ids and database rows are unchanged across the restart |
| `monitoring` (separate driver, `python3 -I deploy/test/monitortest.py`) | promtool config, rule and rule-unit tests; dashboards against the metric contract; sync and distributed stacks with the overlay (targets, rules, Grafana login, read-only provisioning, exposure, counters against SQL, worker restart, Kafka and API outages) |
| `observability` | (Stage 3D.0, distributed, 2 replicas) the internal scrape surface (only the API's Prometheus path is forwarded, read-only; the public port still 404s); all containers healthy; idle workers live, ready and still polling; counters equal the SQL counts for a known workload (invoices, payments, allocations, acknowledgements, notifications, published rows); the outbox backlog gauge equals the SQL count while the relay is stopped; the Kafka offset distance (a backlog proxy) equals the SQL count of published rows while the workers are stopped, in this controlled case; a Kafka outage and a PostgreSQL outage (workers stay live, become not ready, no container restarts, unknown values are `NaN`, the API keeps accepting while Kafka is down, everything recovers); a restarted worker's counters start from 0 and totals stay exact; a scan of every exposition for identifier-like labels and for tenant, reference, payload and credential text. The `sync` scenario also checks the scrape surface and counter accuracy |
| `gates` | a pre-existing topic with 4 partitions, then one with a wrong `retention.ms`: each time `up` fails, `kafka-init` exits 1 naming the difference, the relay and the workers are not started, and the wrong topic is left unchanged. After the wrong topic is removed, the stack starts |

Stage 3A evidence: [`progress.md`](progress.md), Stage 3A, and the reports in [`deployment-results/`](deployment-results/)
(`3a-review-*` after the review corrections; `3a-stacktest-*` from the first pass, kept as recorded).

## Development database port move (applied 2026-12-22)

The development environment (`infra/compose.yaml`) moved from 55432/59092 to **15432** (PostgreSQL) and **19092**
(Kafka), as proposed at the first Stage 3A review and approved at the second. Both were checked free first.
1. Backups (git-ignored `backups/`): `pre-3A-20261222T003012Z-globals.sql` (3 roles) and
   `pre-3A-20261222T003012Z-ledgerflow.dump` (`pg_dump -Fc`, 13 tables of data, listed with `pg_restore --list`). A
   read-only snapshot before and after: system identifier, exact row counts of every table, roles and their
   attributes, memberships, runtime grants (24 table and 323 column), ownership, enabled triggers, the full
   `flyway_schema_history`. Plus, offline and read-only, the Kafka volume's cluster id and both topic ids.
2. Defaults changed together: `infra/compose.yaml`, `.env.example`, `api/application.yaml`, the five worker
   services' defaults, their tests, `EventsInfrastructureTest`, runbooks, README, architecture, ADR-0003. The
   benchmark harness refuses 15432, 19092, 55432 and 59092. The disposable-database guard refuses every
   unregistered port, the new one included (tested). Historical benchmark evidence is unchanged.
3. `docker compose -f infra/compose.yaml up -d --wait postgres` replaced the container (`4f1d3616eff4`, then
   `c5ff28b324b9`) with the same `ledgerflow-pgdata` volume. Kafka was started once with `infra/kafka-up.sh` to
   verify the new listener, then stopped again, as it was before.
4. Verified: the after-snapshot equals the before-snapshot in every field (system identifier
   `7720893227907395627`, every count, history V1 to V7, so **V8 to V10 were not applied**). PostgreSQL is healthy
   on 127.0.0.1:15432, and nothing listens on 55432 or 59092. The Kafka topic ids equal the volume's
   (`3uVpSoauT2Oz6h4PutGDOg`, `VbvlsGV1S1ODUkDt7v3hPA`), and the broker advertised and answered on 127.0.0.1:19092.

Rollback: `LEDGERFLOW_DB_PORT=55432 LEDGERFLOW_KAFKA_PORT=59092 docker compose -f infra/compose.yaml up -d postgres`,
and point the host processes' `LEDGERFLOW_DB_URL` and `LEDGERFLOW_KAFKA_BOOTSTRAP` back.

## Demo data (Stage 3E, optional)

`deploy/compose.demo.yaml` adds one opt-in, one-shot service, `demo-seed` (a Compose profile: `up` never starts it), that replays a committed,
deterministic dataset of 191 deliveries through the API of the same project. The default start is still empty. Commands, safety rules (project-name
and tenant-state checks, no deletion, idempotent re-run) and the failure walkthrough are in [`demo.md`](demo.md); the design is
[ADR-0029](decisions/0029-demo-dataset-and-reproducible-demonstration.md). The service joins the gateway's network namespace (so it reaches the project's own gateway at `127.0.0.1:8080`; this is **not** network isolation, since that namespace also has the `edge` and `backend` networks), publishes no port, gets no database credentials, runs unprivileged and read-only, and is
the only service that needs the extra image `python:3.14.6-slim` (pinned by digest, about 200 MB, pulled on first use). Tested in both modes by
`python3 -I deploy/test/demotest.py all`.
