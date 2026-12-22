# ADR-0027: Service instrumentation and operational health

Date: 2026-12-25, amended 2026-12-26 (review corrections) · Status: accepted (Stage 3D.0, after the verification in `docs/progress.md`)

## Context
Stages 2 and 3A to 3C produced a distributed pipeline (API, outbox relay, reconciliation workers, recovery sweeper and
recovery worker, Kafka for notifications only) that can be inspected only through logs, the per-tenant status API and the
benchmark harness. Stage 3D.1 will add Prometheus, Grafana and alerts. Before that, the services must expose honest
metrics and meaningful health, or the dashboards would be built on guesses. The constraints: PostgreSQL stays the source
of truth, the API stays on loopback, the gateway's public rules stay as they are, no migration (the benchmark harness
assumes V1 to V10), and observing must never affect financial processing.

## Decision
1. **One contract, written down** (`docs/metrics.md`). Three tiers of "done" are counted separately: API
   acknowledgement, notification completion, and committed financial effect. The last is counted by a post-commit hook
   (`CommittedEffects`) in the three persistence services, after the transaction returned, in whichever process
   committed. A listener that throws is swallowed. **These counters are best-effort operational telemetry, not a
   ledger:** the increment follows the commit and is not atomic with it, so a crash between the two, or before a scrape,
   loses the count, and a restart resets it. A metric total may be lower than the database, never higher, and money is
   never computed from it; PostgreSQL is the only authoritative record.
2. **Metrics are Micrometer with the Prometheus registry.** The API reuses Spring Actuator. The workers (plain Java
   programs) get the same registry and a small JDK `HttpServer` serving only `/metrics`, `/health/live` and
   `/health/ready`, read-only. The dependency is the BOM-managed `micrometer-registry-prometheus`; no ADR-worthy version
   override. Existing counters (`WorkerStats`, `SweeperStats`, `OutboxPublisher.Stats`, recovery totals) are bound as
   function counters, so no counting code was duplicated or changed. Observer hooks are added on the loops, and are
   no-ops until installed.
3. **Liveness is progress; readiness is ability.** Every loop beats on every round, idle rounds included, with a limit of
   its longest legitimate sleep plus a grace. Dependencies are never part of liveness. **Readiness needs fresh
   evidence:** a dependency never observed (start-up), failed, or last seen successful longer ago than a bounded
   freshness limit (3 probe intervals plus 10 s) is not ready, so a hung probe cannot leave a process ready. The
   container healthcheck is liveness. Nothing restarts a container for being unready or unhealthy, so an
   outage cannot cause a restart storm. Probes use their own thread and connection and report only a fixed category.
4. **No unbounded query on a scrape path.** The API samples the pipeline state on a 15 s schedule from one thread, inside
   a read-only transaction with a 2 s statement timeout. Every count (pending outbox rows and each unresolved recovery
   status) stops at a cap of 10 000 and has an explicit capped indicator; the oldest-due figure reads one row. A scrape
   reads memory. The queries are written to suit the existing indexes, but no plan was inspected or timed under a large
   backlog, so no index-only, constant-cost or zero-overhead claim is made; the observer exports its own duration. `OutboxRepository.summary()` and the per-tenant status query are not used. A global payments backlog
   is not exported (no cheap source; a new index would be a migration).
5. **Honesty about time and absence.** Outbox ages are transaction-start based and labelled so. Observation failures give
   `NaN`, an `up` gauge and an age gauge, never zero or a stale number (a failed attempt blanks the values at once).
6. **Kafka backlog is observed independently of the workers.** The benchmark's read-only lag monitor gains an exporter
   mode (the same four admin calls), deployed as its own service, so it survives every worker being down. It never joins
   the group. The figure is an **offset distance, a backlog proxy**, not an exact count of unprocessed records (offsets
   are not records; handled-but-uncommitted records count). It is `NaN`, never a clamped zero, when a committed offset
   is beyond the log end, stamped for another topic incarnation, unstamped or halted.
7. **Scrape path.** The API stays on `127.0.0.1:8081`. The gateway gets a second listener, `9091`, in the same network
   namespace, never published to the host, allowing only private address ranges and forwarding only `GET
   /actuator/prometheus`. The public `8080` rules are unchanged and still answer that path with 404. Workers are scraped
   directly on `9400` over the internal `backend` network, which has no host port.
8. **Cardinality.** Labels come from fixed vocabularies; never a tenant, payment, invoice, event, reference, replica name
   or message. `component` is the only common tag; the scraper's `instance` distinguishes replicas. Tests scan every
   exposition.
9. **Failure isolation.** The ops endpoint failing to start, a probe failing, a hook throwing or the observer failing
   is designed not to fail or retry a financial transaction (exceptions are swallowed, probes and sampling run on their
   own threads and connections); the overhead of observing was not measured. Each degrades to an unknown value or a missing endpoint, logged once.

## Alternatives considered
- Spring Boot in the workers for Actuator: heavy, changes the process model, and a larger attack surface than 3 routes.
- Counting committed effects by SQL on scrape: expensive and cross-tenant; rejected. Counting at the call site, after
  commit, counts correctly for a process that does not crash between commit and increment, and is checked against SQL
  in the tests under that condition; it is best-effort (decision 1).
- Publishing `8081` or `/actuator/prometheus` on the public gateway: contradicts the loopback decision.
- Dependency checks inside liveness: turns an outage into a restart storm.
- A new index and a global payments-backlog gauge: needs a migration; deferred. Revisit with ADR if wanted.

## Consequences
- Worker images carry the Prometheus registry (a few hundred kB).
- Counters reset on restart; Prometheus `rate()`/`increase()` handles it. A cluster total is a sum over `instance`.
- Stage 3D.1 can scrape `netns:9091` and `*:9400` and rely on `docs/metrics.md`.
- Limitation: the API's pipeline gauges describe the shared database; several API replicas would each sample.
