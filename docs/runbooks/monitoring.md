# Runbook: monitoring stack (Stage 3D.1)

Start, stop and read Prometheus and Grafana. Design and rationale: [ADR-0028](../decisions/0028-monitoring-stack.md),
reference: [`monitoring.md`](../monitoring.md), metric meanings: [`metrics.md`](../metrics.md). Synthetic data only.

## Start and stop
```bash
# synchronous stack with monitoring
docker compose -f deploy/compose.yaml -f deploy/compose.monitoring.yaml up -d --build --wait
# distributed stack with monitoring
docker compose -f deploy/compose.yaml -f deploy/compose.distributed.yaml \
  -f deploy/compose.monitoring.yaml -f deploy/compose.monitoring-distributed.yaml up -d --build --wait
# open http://127.0.0.1:13000 (admin / ledgerflow-local-only unless LEDGERFLOW_GRAFANA_ADMIN_PASSWORD is set)
# stop only monitoring, keep the application
docker compose -f deploy/compose.yaml -f deploy/compose.monitoring.yaml stop prometheus grafana
```
Use the same file list for every later command, or compose will treat the monitoring services as orphans.

## Ask Prometheus something (it has no host port)
```bash
docker compose -f deploy/compose.yaml -f deploy/compose.monitoring.yaml exec prometheus \
  wget -qO- 'http://127.0.0.1:9090/api/v1/query?query=up'
```

## Target down
`up == 0` or `LedgerFlowApiTargetDown` / `WorkerTargetDown`: Prometheus cannot read that process, so **every figure from it is
unknown, not zero**. Check `docker compose ps`, then the process log. API: the gateway's internal listener or the API is
down. Worker: the process is down or its 9400 endpoint is unreachable. A role with no target at all is
`WorkerRoleMissing` (a role was not started, or the stack is the synchronous one but uses the distributed Prometheus config).

## One replica missing
Prometheus finds worker replicas by DNS and cannot know how many you wanted. If a replica is gone, `Workers reporting` and the
partitions-per-replica panel drop, but no alert fires (a role with none at all does: `WorkerRoleMissing`). Check
`docker compose ps` against what you started, and `docker compose up -d --scale reconciliation-worker=N` (with the same
file list) to restore it.

## Reading the dashboards
Grey = unknown, never zero. A "capped" indicator means the figure is at least that. Offset distance is a backlog proxy.
`increase()` figures are approximate. See [`monitoring.md`](../monitoring.md#reading-rules).

## Alert quick reference
| Alert | What it means | What to do |
|---|---|---|
| `WorkerNotLive` | A loop stopped beating or a thread died | Restart that container (compose will not: unhealthy is not a restart) |
| `WorkerNotReady`, `DependencyDown` | A dependency is down | Fix the dependency; the worker retries. Do not restart workers |
| `DependencyUnobserved`, `ApiPipelineObservationUnavailable`, `KafkaObservationUnavailable` | A value is unknown: its last observation failed, is **stale** (older than 45 s / 50 s although `up` may still read 1), never happened, or the metric is missing | Treat related panels as unknown. Check the dependency and the observer's log; a hung observer shows as STALE on its tile |
| `OutboxBacklogHigh`, `OutboxOldestDueOld`, `OutboxBacklogCapped` | Notifications are not leaving | Relay or Kafka is down or slow; PostgreSQL still holds the truth |
| `OffsetDistanceHigh` | The consumer group is not catching up | Look at worker readiness; the proxy counts offsets, PostgreSQL decides what is unprocessed |
| `KafkaOffsetsUntrusted`, `ConsumerTopicHalted` | A committed offset cannot be trusted or a partition halted | ADR-0017; operator action |
| `RecoveryManualReviewPending` | Parked notifications need a person | [`recovery-worker.md`](recovery-worker.md) |
| `OutboxRowsUnrecorded` | Published rows were not recorded: a duplicate notification may follow | Consumers are idempotent; check the database |
| `NotificationHandlerFailures`, `ConsumerCrashesOrCommitFailures`, `SweeperPassesFailing`, `OutboxRelayRoundFailures` | A loop is failing and retrying | Read the worker log |
| `ApiServerErrors`, `ApiPoolSaturated`, `WorkerDbPoolSaturated` | The API or a worker is overloaded or failing | Check logs and the database |

## Reset the monitoring data
`docker compose ... down -v` removes the Prometheus and Grafana volumes together with the application's (it also removes
the demo database volume). To drop only monitoring: `stop prometheus grafana`, `rm -f prometheus grafana`, then
`docker volume rm <project>_promdata <project>_grafanadata`.
