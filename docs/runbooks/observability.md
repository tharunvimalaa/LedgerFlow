# Runbook: metrics and operational health (Stage 3D.0)

Contract: [`../metrics.md`](../metrics.md). Decision: [ADR-0027](../decisions/0027-service-instrumentation-and-operational-health.md).
No Prometheus or Grafana is installed yet (Stage 3D.1); these are the endpoints it will scrape and the checks to run by hand.

## Look at a running stack (demo project `ledgerflow-demo`)
Nothing is published to the host except the console port, so read from inside the Docker network:

```bash
# API metrics, via the gateway's internal listener (not reachable from the host or the public port)
docker compose -f deploy/compose.yaml exec -T gateway wget -q -O - http://127.0.0.1:9091/actuator/prometheus | head
# A worker's liveness, readiness and metrics (distributed overlay), from the gateway container
ip=$(docker inspect -f '{{(index .NetworkSettings.Networks "ledgerflow-demo_backend").IPAddress}}' ledgerflow-demo-outbox-relay-1)
docker compose -f deploy/compose.yaml exec -T gateway wget -q -O - "http://$ip:9400/health/ready"
docker compose -f deploy/compose.yaml exec -T gateway wget -q -O - "http://$ip:9400/metrics" | grep ^ledgerflow_
```
The public check that must stay true: `curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:18080/actuator/prometheus` is `404`.

## Reading the signals
| You see | It means | Do |
|---|---|---|
| `/health/live` 503 for a worker, naming a loop | That loop made no progress for longer than its limit (a hang) | Check its log; restart that container. Docker will not do it for you |
| `/health/ready` 503, `dependency:postgres` or `dependency:kafka` DOWN (with a category) | A dependency is unreachable from this worker. The worker is still live and is retrying with backoff | Fix the dependency (see `crash-recovery.md`); do not restart workers |
| `/health/ready` 503 with a dependency "not observed yet" or "no successful observation for N s" | Start-up has not finished its first probe, or the probe is hung or stopped: there is no recent evidence the dependency is reachable | Wait a probe interval; if it persists, look at that worker's log and `ledgerflow_dependency_probe_seconds`. It is still live |
| `ledgerflow_dependency_up == 0` | Same, as a metric | |
| `ledgerflow_outbox_pending_rows` rising, `ledgerflow_outbox_oldest_due_seconds` large | The relay is not publishing (down, or Kafka unavailable) | See `outbox-relay.md`. Financial state is safe: the rows are in PostgreSQL. Age is transaction-start based |
| `ledgerflow_outbox_pending_capped == 1` or `ledgerflow_recovery_state_capped{status} == 1` | That count stopped at its cap of 10 000; the true number is at least that | |
| `ledgerflow_financial_effects_committed_total` below the database's counts | Normal after a crash or restart (the counter is best-effort and resets). Never correct money from it | Trust PostgreSQL |
| `ledgerflow_kafka_consumer_offset_distance` rising | Offsets are being published faster than the group commits. A backlog proxy, not a record count | See `reconciliation-worker.md`, `replica-scaling.md`; PostgreSQL decides what is unprocessed |
| `offset_distance` `NaN` with `partitions_unverified` > 0 or `partitions_offset_regressed` > 0 | A committed offset cannot be trusted (topic recreated or truncated, another incarnation's stamp, no stamp, or halted). Deliberately not shown as 0 | ADR-0017; operator action |
| Lag or pending gauges `NaN` | Unknown: the observer's source is down or stale. Not zero | Check `*_observation_up` and the dependency |
| `ledgerflow_recovery_state_rows{status="manual_review"} > 0` | Parked notifications need an operator | See `recovery-worker.md` |
| `ledgerflow_sweeper_last_pass_more_work == 1` for long | The sweeper stops at its limits with payments still to evaluate | See `recovery-sweeper.md` |
| `ledgerflow_consumer_topic_identity_total{condition="halted"}` > 0, or `partitions_halted` > 0 | A topic or offset regression was detected; the consumer stopped that partition | ADR-0017; operator action |
| `ledgerflow_db_pool_utilization_ratio` near 1 with `waiting` > 0 | The worker's pool is saturated | Check for slow queries or too many consumer threads |

A counter that drops to 0 is a restart of that process. Counters can also miss an effect committed just before a crash; the database is the record.

Prometheus, Grafana and the alert rules that read these signals are in [`monitoring.md`](../monitoring.md) and [`monitoring.md` (runbook)](monitoring.md).

## Settings
| Variable | Default | Meaning |
|---|---|---|
| `LEDGERFLOW_OPS_PORT` | unset (no endpoint) | A worker's ops port; Compose sets 9400 |
| `LEDGERFLOW_OPS_BIND` | `127.0.0.1` | Bind address; Compose sets `0.0.0.0` inside the internal network only |
| `LEDGERFLOW_OPS_LOOP_GRACE_MS` | 120000 (1000 to 3600000) | Slack added to a loop's longest sleep before liveness fails |
| `ledgerflow.ops.observe-interval` (API) | 15s (1s to 10m) | How often the API samples the outbox and recovery state |
