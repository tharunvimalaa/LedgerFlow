# LedgerFlow metric contract (Stage 3D.0)

Status: accepted with [ADR-0027](decisions/0027-service-instrumentation-and-operational-health.md). Synthetic data only;
a local prototype. No dashboards or alert rules exist yet (Stage 3D.1 adds them, on top of this contract).

## Rules that apply to every metric

1. **PostgreSQL is the source of truth.** A metric is a floating-point observation of process behaviour. Never compute
   an amount, a balance or an invoice's allocated total from a metric, and never reconcile against one. The metrics
   count events; they carry no money.
   **Committed-effect counters are best-effort, post-commit operational telemetry.** They are incremented after the
   transaction has committed, so they are not atomic with it: a process that crashes or is killed after the commit and
   before the increment, or before Prometheus scrapes it, loses that count for ever, and a restart resets the counter.
   A metric total can therefore be lower than the database, never higher (nothing is counted before commit). It must
   never be used to compute, check or correct money, balances or allocations, and a mismatch with SQL is resolved in
   favour of SQL. The tests compare them to SQL under controlled conditions (no crash, no restart); that shows the
   counting is correct, not that it is lossless.
2. **Counters are per process and reset when the process restarts.** Use `rate()` or `increase()` (which handle the
   reset), and sum across `instance` for a cluster figure. A restarted worker starting at 0 is normal, not data loss.
3. **Three kinds of "done" are counted separately and must not be added together or substituted for one another.**

   | Tier | Meaning | Metric |
   |---|---|---|
   | API acknowledgement | The API recorded a request durably and answered. It says nothing about reconciliation (asynchronous mode: allocation happens later) or notification. | `ledgerflow_api_acknowledgements_total{kind,outcome}` |
   | Notification completion | A reconciliation worker's handler returned for a Kafka notification (`completed`, `already_complete`, `quarantined`, `parked`). A redelivery or a no-match completes without any financial effect. | `ledgerflow_notifications_total{result}` |
   | Committed financial effect | A transaction that posted a journal committed, in this process. | `ledgerflow_financial_effects_committed_total{effect}` |

   For a known workload the third tier equals the SQL counts exactly (tested): invoices issued, payments received, and
   allocations made. Replays and duplicate deliveries are acknowledged but add no effect.
4. **Time.** Outbox ages are measured from `outbox.next_attempt_at`, which the writing transaction set to its own
   `now()`, i.e. the START of that transaction. They over-state the age by the writer's transaction time and are not
   commit latency, publication latency or end-to-end latency. No metric is, or may be built into, an end-to-end
   latency histogram from those timestamps. Timers (`*_seconds`) measure the duration of one operation in the process
   that ran it, from its start to its return, and say so below.
5. **Unknown is not zero.** A gauge whose source is unavailable or stale reports `NaN`, never `0` and never the last
   good value. Each source also has an `*_up` gauge (1 / 0 / `NaN` before the first observation) and an age gauge.
6. **Bounded cardinality.** Label values come from fixed vocabularies. There is never a tenant, payment, invoice,
   journal, event, reference, host, replica name, URL with an identifier, or exception message. Replicas are told apart by
   the scraper's own `instance` label. Every process carries `component`. Timers use fixed buckets (5 ms to 30 s).
   The test suite scans every process's exposition for identifier-shaped labels and for tenant, reference, payload and
   credential text.

## Endpoints

| Process | Metrics | Health | Reachable from |
|---|---|---|---|
| API (`component="api"`) | `GET /actuator/prometheus` via the gateway's **internal** listener `netns:9091` | `GET /actuator/health[/liveness\|/readiness]` (public gateway, unchanged) | Containers on the compose networks, from private address space. Not published to the host. The public port 8080 answers `/actuator/prometheus` with 404. |
| `outbox-relay`, `reconciliation-worker`, `recovery-sweeper`, `recovery-worker`, `kafka-lag-monitor` | `GET :9400/metrics` | `GET :9400/health/live`, `GET :9400/health/ready` | The internal `backend` network only (no host port exists). |

A worker's endpoint serves exactly those three paths, read-only (`GET`/`HEAD`; other methods 405, other paths 404), with
`Cache-Control: no-store`. It is switched on by `LEDGERFLOW_OPS_PORT` (unset: no endpoint) and bound to
`LEDGERFLOW_OPS_BIND` (default `127.0.0.1`; Compose sets `0.0.0.0` inside the internal network). A port that is invalid or
taken is logged once and the worker runs without it: observability never prevents processing.

## Health semantics

| | Liveness (`/health/live`, the container healthcheck) | Readiness (`/health/ready`) |
|---|---|---|
| Question | Is the process making progress? | Can it do useful work right now? |
| Fails when | A loop has not beaten for longer than its longest legitimate sleep plus a grace (default 120 s, `LEDGERFLOW_OPS_LOOP_GRACE_MS`), or a required thread has died. | Not live, or start-up not finished, or shutdown requested, or **any dependency lacks a recent successful observation**: never observed (`UNKNOWN`, as at start-up before the first probe returns), latest probe failed (`DOWN`), or last success older than the freshness limit (`STALE`). |
| Idle worker | Live and ready: every loop beats on idle rounds too. | Ready. |
| PostgreSQL or Kafka down, unobserved or stale | **Still live.** The process keeps retrying with backoff. | Not ready (the category, "not observed yet" or the age is shown). |

The freshness limit of a dependency is 3 probe intervals plus 10 s (10 s probes: 40 s; Kafka 15 s probes: 55 s; the lag
exporter: 3 intervals plus its timeout), so one slow probe does not flap readiness but a hung or stopped probe cannot
leave a process ready for ever. Nothing restarts a container for being unready, and Docker never restarts a container merely for being unhealthy, so a
dependency outage cannot cause a restart storm. A process exits (and `restart: unless-stopped` restarts it) only when a
worker thread truly dies. Dependency probes run on their own thread with their own short-lived connection or admin
client, never on the work pool, and report only a category (`timeout`, `refused`, `unresolvable`, `authentication`,
`connection`, `unavailable`), never a message. Replicas are independent: each answers for itself, and a replica that owns
no partition is live and ready.

## Metrics by process

Prometheus names. `_total` counters, `_seconds` timers (with `_bucket`, `_sum`, `_count`), unit-less gauges.

### Every worker (the lag exporter has only the `health_*` and `loop_heartbeat` rows below, plus its own metrics: it has no database, and its Kafka state is `ledgerflow_kafka_lag_observation_up`)
| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `ledgerflow_health_live`, `ledgerflow_health_ready` | gauge | | 1 / 0, the same answer as the endpoints |
| `ledgerflow_loop_heartbeat_age_seconds` | gauge | `loop` | Seconds since that loop last went round, idle rounds included |
| `ledgerflow_dependency_up` | gauge | `dependency`=`postgres`\|`kafka` | 1 if the latest probe succeeded within the freshness limit, 0 if it failed, `NaN` while never observed or stale |
| `ledgerflow_dependency_last_success_age_seconds` | gauge | `dependency` | `NaN` if never reachable |
| `ledgerflow_dependency_probe_seconds` | histogram | `dependency`,`outcome`=`success`\|`failure` | One probe (`SELECT 1`, or one cluster description) |
| `ledgerflow_db_pool_connections` | gauge | `state`=`active`\|`idle`\|`total`\|`max`\|`waiting` | The work pool, from Hikari's own bean. `waiting` is threads blocked for a connection |
| `ledgerflow_db_pool_utilization_ratio` | gauge | | active / max, 0 to 1 |
| `ledgerflow_financial_effects_committed_total` | counter | `effect`=`invoice_issued`\|`payment_received`\|`allocation` | Effects whose transaction committed in this process. All three series exist at 0 from start |
| `jvm_*`, `process_*` | | | Standard JVM and process metrics. Each timer also exports a `_max` gauge (Micrometer's own) |

### Outbox relay
| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `ledgerflow_outbox_rounds_total` | counter | | Publishing rounds, empty ones included |
| `ledgerflow_outbox_round_failures_total` | counter | | Rounds whose claim failed as a whole |
| `ledgerflow_outbox_rows_total` | counter | `result`=`published`\|`retried`\|`lease_lost`\|`unrecorded` | `published`: Kafka acknowledged (`acks=all`) and the PUBLISHED bookkeeping committed. `retried`: failed or unknown send, rescheduled with backoff. `lease_lost`: another publisher held the lease, nothing changed. `unrecorded`: bookkeeping failed, the row is published again later (a duplicate is possible, a loss is not) |
| `ledgerflow_outbox_round_seconds` | histogram | `outcome`=`empty`\|`worked`\|`failed` | One round, claim to last bookkeeping. Publish latency, not delivery to a consumer |

### Reconciliation worker (one series set per replica)
| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `ledgerflow_notifications_total` | counter | `result`=`completed`\|`already_complete`\|`quarantined`\|`parked` | Handler returns. `parked` has no financial effect |
| `ledgerflow_notification_failures_total` | counter | | Handler calls that threw; each is retried, none acknowledged |
| `ledgerflow_notification_processing_seconds` | histogram | `result` (the four above plus `failed`) | One handler call including its commit. Excludes time buffered before dispatch and the API's own work |
| `ledgerflow_consumer_polls_total`, `..._paused_polls_total`, `..._dispatched_total`, `..._commits_total{result}`, `..._stale_completions_total`, `..._abandoned_total`, `..._refetched_total`, `..._crashes_total` | counter | | Poll loop, backpressure and offset-commit behaviour (ADR-0021, ADR-0022) |
| `ledgerflow_consumer_partitions_ended_total` | counter | `kind`=`revoked`\|`lost` | |
| `ledgerflow_consumer_topic_identity_total` | counter | `condition`=`unavailable`\|`changed`\|`unstamped_offset`\|`halted` | Topic-incarnation events (ADR-0017); `halted` needs an operator |
| `ledgerflow_consumer_partitions_assigned` | gauge | | Partitions this replica owns now (0 on a surplus replica is normal) |
| `ledgerflow_consumer_records_held_max`, `..._records_in_flight_max` | gauge | | High-water marks since process start |

### Recovery sweeper
| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `ledgerflow_sweeper_passes_total` | counter | `outcome`=`ran`\|`skipped_locked`\|`failed` | `skipped_locked` is normal with replicated sweepers |
| `ledgerflow_sweeper_payments_total` | counter | `result`=`examined`\|`evaluated`\|`failed` | |
| `ledgerflow_sweeper_pass_seconds` | histogram | `outcome`=`ran_idle`\|`ran_more_work`\|`skipped_locked`\|`failed` | One attempt including taking the lock |
| `ledgerflow_sweeper_last_pass_examined`, `..._more_work`, `..._seconds` | gauge | | The last pass that ran; `more_work`=1 means it stopped at its limits with work remaining (a bounded observation of backlog, not a count). `NaN` before the first |

### Recovery worker
| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `ledgerflow_recovery_items_total` | counter | `outcome`=`recovered`\|`retry_scheduled`\|`infrastructure_retry`\|`exhausted`\|`rejected`\|`released`… | Parked notifications this worker handled. `exhausted` and `rejected` go to manual review |
| `ledgerflow_recovery_enrolled_total` | counter | | Parked notifications newly given a recovery schedule |
| `ledgerflow_recovery_passes_total` | counter | `outcome`=`ran`\|`failed` | |
| `ledgerflow_recovery_pass_seconds` | histogram | `outcome`=`ran_idle`\|`ran_more_work`\|`failed` | |

### Kafka lag exporter (`kafka-lag-monitor`, distributed stack only)
Read-only: it never joins the group, commits or writes. Four bounded admin calls over the two contract topics every
15 s, independent of the workers, so the backlog proxy stays visible when every worker is down.

**It reports an offset distance, a backlog proxy, not an exact count of unprocessed records.** Offsets are not records
(transaction markers and aborted batches occupy offsets), a record handled but not yet committed still counts, and a
partition the group never committed counts its whole log. Use it to see whether the group keeps up; PostgreSQL decides
what is unprocessed. **A distance is never a healthy zero by accident:** if any partition of a topic has a committed
offset beyond the log end (an offset regression, for example a recreated topic, where clamping would show 0), a stamp
from another topic incarnation, no stamp, or a halted flag (ADR-0017), that topic's distance is `NaN`, and
`partitions_unverified` / `partitions_offset_regressed` say why.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `ledgerflow_kafka_consumer_offset_distance` | gauge | `topic` | **Backlog proxy.** Log-end offset (read-committed) minus the group's committed offset, summed over the topic's partitions. `NaN` when unknown, stale, or any partition's committed offset is untrustworthy (see above). Not a record count, never money |
| `ledgerflow_kafka_log_end_offset` | gauge | `topic` | Sum of partition log-end offsets (read-committed) |
| `ledgerflow_kafka_partitions_without_commit`, `..._halted`, `..._stamp_not_current` | gauge | | Non-empty partitions never committed; partitions halted (ADR-0017); committed offsets not stamped with the current topic incarnation |
| `ledgerflow_kafka_partitions_unverified`, `..._offset_regressed` | gauge | | Partitions whose committed offset cannot be trusted (any of: beyond the log end, other or no stamp, halted); of those, the ones beyond the log end. `NaN` when unknown |
| `ledgerflow_kafka_lag_observation_up` | gauge | | 1 / 0 / `NaN`. Every gauge above is `NaN` while this is not 1, or once the data is older than 3 intervals plus the timeout |
| `ledgerflow_kafka_lag_observation_age_seconds` | gauge | | Age of the last successful observation |
| `ledgerflow_kafka_lag_observation_seconds` | histogram | `outcome` | One observation |

### API
| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `ledgerflow_api_acknowledgements_total` | counter | `kind`=`payment_event`\|`invoice`, `outcome`=`created`\|`replayed`\|`conflict` | See tier 1. `created`: a new record (HTTP 201 / 202 first delivery). `replayed`: identical replay or duplicate delivery, nothing new. `conflict`: 409, evidence may be recorded, no effect |
| `ledgerflow_financial_effects_committed_total` | counter | `effect` | Effects committed by the API process (all three in synchronous mode; `invoice_issued` and `payment_received` in distributed mode, where workers commit `allocation`) |
| `ledgerflow_outbox_pending_rows` | gauge | | Outbox rows `PENDING`, counted up to a cap of **10 000** (the count stops there). `NaN` when unknown |
| `ledgerflow_outbox_pending_capped` | gauge | | 1 if the count stopped at the cap (the real backlog is larger) |
| `ledgerflow_outbox_oldest_due_seconds` | gauge | | Seconds since the earliest pending row became due; 0 if none due. **Transaction-start based** (rule 4) |
| `ledgerflow_recovery_state_rows` | gauge | `status`=`scheduled`\|`leased`\|`manual_review` | Unresolved parked-notification recovery, each counted up to a cap of **10 000**. `manual_review` needs an operator |
| `ledgerflow_recovery_state_capped` | gauge | `status` | 1 if that count stopped at its cap (the true number is at least 10 000); `NaN` when unknown |
| `ledgerflow_pipeline_observation_up`, `ledgerflow_pipeline_observation_age_seconds` | gauge | | The database observer's health; every pipeline gauge is `NaN` while up is not 1 |
| `ledgerflow_pipeline_observation_seconds` | histogram | | The observer's own duration per sample: the cost is exported so it can be seen, not assumed |
| `hikaricp_connections_*`, `jvm_*`, `http_server_requests_*` | | Spring's standard names | Pool utilisation, JVM, request timings (the `uri` label is the route template, never an identifier) |

Deliberately **not** exported, because it cannot be read cheaply or truthfully: a global "payments awaiting
reconciliation" count (no cross-tenant index; this stage adds no migration), parked notifications not yet enrolled, any
per-tenant figure, and any end-to-end latency. Per-tenant processing state is the existing, tenant-scoped
`/v1/processing-status` API. The sweeper's `last_pass_more_work` and the Kafka offset distance stand in for global backlog.

## Cost of observing
What is bounded, and what is not claimed.

- **Bounded by construction:** every database count stops at a cap of 10 000 rows (`LIMIT cap+1`) and says so
  (`*_capped`), the "oldest due" figure reads one row, the transaction is read-only with `statement_timeout` 2 s, and a
  scrape reads memory, so scraping adds no database work.
- **Not measured, so not claimed:** these queries are written to use the existing indexes (the outbox's partial
  pending index, the recovery state's status index), but no plan was inspected or timed under a large backlog. There is
  no claim of an index-only scan, of a cost independent of table size, or of zero overhead on financial processing.
  The observer exports its own duration (`ledgerflow_pipeline_observation_seconds`) and a 15 s interval
  (`ledgerflow.ops.observe-interval`, 1 s to 10 m); measure before tightening it. Several API replicas each sample,
  multiplying that cost; take `max`, not `sum`, of these gauges across replicas.
- Worker dependency probes: one `SELECT 1` and one cluster description each 10 to 15 s; the lag exporter: four admin
  calls each 15 s. These were run in the tests, not benchmarked.
- No metric path writes to PostgreSQL or Kafka, and an exception in any observer or listener is swallowed so it cannot
  fail or retry a financial transaction.
