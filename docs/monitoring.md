# Monitoring (Stage 3D.1)

Optional Prometheus and Grafana for the portable deployment. Decision: [ADR-0028](decisions/0028-monitoring-stack.md).
Operating it: [`runbooks/monitoring.md`](runbooks/monitoring.md). What each metric means: [`metrics.md`](metrics.md).
Synthetic data only; a local prototype, not a production monitoring design.

## What it is
| Piece | Image | Where | Notes |
|---|---|---|---|
| Prometheus | `prom/prometheus:v3.5.0` | internal `backend` network, **no host port** | scrapes every 15 s; 2 days / 512 MB retention; no admin API; rules read-only |
| Grafana | `grafana/grafana:12.1.1` | `127.0.0.1:${LEDGERFLOW_GRAFANA_PORT:-13000}` | login required; provisioned data source and dashboards, read-only |

Files: `deploy/compose.monitoring.yaml` (+ `compose.monitoring-distributed.yaml`), `deploy/monitoring/prometheus/` (configs,
`rules/`, `tests/`), `deploy/monitoring/grafana/` (provisioning, `dashboards/`), `deploy/monitoring/tools/make_dashboards.py`.
Nothing in `compose.yaml` or `compose.distributed.yaml` depends on it. There is **no Alertmanager**: nothing sends a
notification; alert state is visible in Grafana (Overview, "Active alerts") and as the `ALERTS` series.

## Targets
| Job | Target | Present in |
|---|---|---|
| `api` | `netns:9091` `/actuator/prometheus` (gateway's internal listener) | both |
| `outbox-relay`, `reconciliation-worker` (every replica), `recovery-sweeper`, `recovery-worker`, `kafka-lag-monitor` | Docker DNS name, port 9400, `/metrics` | distributed |
| `prometheus` | itself | both |

## Dashboards (folder "LedgerFlow")
- **Overview**: observed and healthy (targets, alerts, live and ready per worker); intake in three tiers (API
  acknowledgements, notifications completed, committed effects); backlog (outbox, oldest due, recovery states with cap
  indicators, Kafka offset distance and its observation state).
- **Workers**: dependencies, heartbeats, probes, pools; relay rows and rounds; reconciliation notifications, handler time,
  partitions per replica, polls and commits; sweeper and recovery; the Kafka exporter.
- **API and JVM**: request rate by status, 5xx share, route latency (average and maximum: the API exports no request
  histogram, so there is no percentile), API pool, heap, CPU, GC, threads, uptime.

## Reading rules
0. **Fresh, stale, failed, unknown.** The two health tiles "Database observation" and "Kafka observation" show Observed,
   **STALE** (the last attempt succeeded but is older than 45 s / 50 s, so the figures it guards are already unknown while the
   `up` flag still reads 1), FAILED, or Unknown. The matching alerts fire on all of these.
1. **Grey is unknown, not zero.** Count tiles read 0 only when something was observed: "Workers not live", "Workers not
   ready" and "Targets down" are *No data* when nothing reports, and "Workers reporting" says how many do. A value that cannot be observed is NaN (or absent). Panels show *Unknown* / *No data*;
   charts leave gaps; legends and stats take the latest sample, not the latest non-null one.
2. **Counters** reset on restart and are read through `rate()` / `increase()` summed over instances. `increase()` over a
   range is extrapolated, hence approximate. A drop in uptime marks a restart.
3. **Capped counts** (outbox pending, recovery states; cap 10 000) are floors when the capped flag is 1.
4. **Offset distance** is offsets between the log end and the committed offset: a backlog proxy, not a record count, and NaN
   when any committed offset cannot be trusted.
5. **Outbox age** starts at the writing transaction's start, so it over-states and is not latency.
6. **Committed-effect counters** are best-effort telemetry (a crash can lose a count, a restart resets it): PostgreSQL is
   the record. No panel or rule shows or derives money.
7. Thresholds are starting values for a synthetic stack, not SLOs, and nothing was measured to set them.

## Alert catalogue
Generated from the rule files. `for` is how long the condition must hold before the alert fires (it is *pending* meanwhile).

| Alert | Severity | For | Meaning | File |
|---|---|---|---|---|
| `LedgerFlowApiTargetDown` | critical | 1m | The API's metrics cannot be scraped | api.yml |
| `LedgerFlowApiTargetMissing` | critical | 5m | No API scrape target exists | api.yml |
| `PrometheusRuleEvaluationFailing` | warning | 0m | Prometheus failed to evaluate alert rules | api.yml |
| `ApiServerErrors` | warning | 5m | More than 5% of API requests fail with 5xx | api.yml |
| `ApiPipelineObservationUnavailable` | warning | 3m | The API's outbox and recovery state is unknown (failed, stale or missing), not zero | api.yml |
| `ApiPoolSaturated` | warning | 5m | The API's database pool is saturated and requests are waiting | api.yml |
| `OutboxBacklogHigh` | warning | 10m | More than 1000 outbox notifications are waiting to be published | api.yml |
| `OutboxBacklogCapped` | critical | 5m | The outbox backlog reached its count cap (at least 10000) | api.yml |
| `OutboxOldestDueOld` | warning | 5m | The oldest pending outbox row has been due for over 5 minutes | api.yml |
| `RecoveryManualReviewPending` | warning | 5m | Parked notifications need an operator | api.yml |
| `RecoveryScheduledBacklog` | warning | 15m | More than 100 parked notifications wait for a recovery attempt | api.yml |
| `RecoveryCountCapped` | warning | 5m | A recovery-state count reached its cap (at least 10000) | api.yml |
| `WorkerTargetDown` | critical | 2m | {{ $labels.job }} {{ $labels.instance }} cannot be scraped | pipeline.yml |
| `WorkerRoleMissing` | critical | 5m | No {{ $labels.job }} target is discovered | pipeline.yml |
| `WorkerNotLive` | critical | 1m | {{ $labels.component }} {{ $labels.instance }} is not making progress | pipeline.yml |
| `WorkerNotReady` | warning | 5m | {{ $labels.component }} {{ $labels.instance }} is live but not ready | pipeline.yml |
| `DependencyDown` | critical | 2m | {{ $labels.component }} {{ $labels.instance }} cannot reach {{ $labels.dependency }} | pipeline.yml |
| `DependencyUnobserved` | warning | 3m | {{ $labels.component }} {{ $labels.instance }} has no recent observation of {{ $labels.dependency }} | pipeline.yml |
| `WorkerDbPoolSaturated` | warning | 5m | {{ $labels.component }} {{ $labels.instance }}: database pool saturated, callers are waiting | pipeline.yml |
| `OutboxRelayRoundFailures` | warning | immediately | The outbox relay's claim is failing (database unreachable or similar) | pipeline.yml |
| `OutboxRowsUnrecorded` | warning | immediately | Published rows could not be recorded as published | pipeline.yml |
| `NotificationHandlerFailures` | warning | immediately | A reconciliation worker's handler threw: the notification is retried, not acknowledged | pipeline.yml |
| `NotificationsParkedOrQuarantined` | warning | immediately | Notifications were {{ $labels.result }} | pipeline.yml |
| `ConsumerCrashesOrCommitFailures` | warning | immediately | A consumer loop crashed or an offset commit failed | pipeline.yml |
| `ConsumerTopicHalted` | critical | immediately | A partition is halted after a topic or offset regression (ADR-0017) | pipeline.yml |
| `SweeperBehind` | warning | 15m | The recovery sweeper keeps stopping at its limits with payments left to evaluate | pipeline.yml |
| `SweeperPassesFailing` | warning | immediately | Recovery sweep passes are failing | pipeline.yml |
| `RecoveryItemsNeedOperator` | warning | immediately | Parked notifications moved to manual review | pipeline.yml |
| `KafkaObservationUnavailable` | warning | 3m | Kafka offsets are unknown (failed, stale or missing), not zero | pipeline.yml |
| `KafkaOffsetsUntrusted` | critical | 5m | A committed offset cannot be trusted (regression, other incarnation, unstamped or halted) | pipeline.yml |
| `OffsetDistanceHigh` | warning | 10m | The consumer group is not catching up on {{ $labels.topic }} | pipeline.yml |

Every threshold alert is paired with an alert for the value being unobserved (failed, **stale**, never observed, or the metric
missing), because a NaN comparison is false and would otherwise stay silent. Rule unit tests: `deploy/monitoring/prometheus/tests/`.

## Tests
`python3 -I deploy/test/monitortest.py [static|sync|distributed|all]` (isolated `ledgerflow-st-*` projects):
- **static**: `promtool check config`, `check rules`, `test rules`; dashboards equal their generator, use only contract
  metrics, read counters only via `rate`/`increase`, map NaN to Unknown; the overlay adds only the two services and the
  base files configure nothing of it; the staleness limits equal 3 x the real intervals; the health tiles are the
  expressions promtool tests (`tests/tiles_test.yml`); no tile uses `or vector(0)`.
- **sync**: targets, rules, Grafana (login, read-only data source and dashboards, overwrite refused), exposure, Prometheus
  counters equal the SQL counts for a known workload, every panel query executes, no alert on a healthy stack.
- **distributed**: all targets including both replicas, 31 rules healthy, counters equal SQL, every metric used exists,
  a worker restart (counter reset; `increase()` never negative; no false failure or liveness alert), a Kafka outage (offset
  distance NaN, alerts pending and then cleared), an API outage (target-down alert, gauges absent, not zero), ledger audit
  and database guards unchanged.
`PortableDeploymentFilesTest` guards the overlay's ports, pinned images, network and read-only mounts.

## Limits
- **A single missing replica is not detected.** Workers are discovered by DNS, which lists only replicas that exist. A role
  with none fires `WorkerRoleMissing` and an unreachable one fires `WorkerTargetDown`, but if one of two
  `reconciliation-worker` replicas is gone, nothing knows two were expected (that number lives in `--scale`, not in
  Prometheus). Compare "Workers reporting" and the partitions-per-replica panel with what you started. See ADR-0028.
- No Alertmanager, no remote storage, no authentication beyond Grafana's login; local use only.
- The Kafka and PostgreSQL checks come from the services' own observations, not from external exporters.
- Dashboards were checked in a browser on a healthy and a Kafka-outage stack (screenshots are not committed); there is no
  automated visual regression.
