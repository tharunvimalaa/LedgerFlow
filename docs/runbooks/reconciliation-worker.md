# Runbook: Kafka reconciliation worker (Stage 2C.0)

Decision record: [ADR-0015](../decisions/0015-reconciliation-consumer-and-processing-state.md). Synthetic data, local only.

The worker is **optional** in 2C.0. The HTTP API still reconciles synchronously by default; running the worker next to
it is safe (every step is idempotent in PostgreSQL) and only useful to see notifications drive reconciliation.

## Prerequisites

1. The database is at **V7** (Flyway runs when the API starts). **The worker never migrates** and refuses to start
   without `consumer_processed_events` and `consumer_quarantine`.
2. Kafka is running with both topics (`infra/kafka-up.sh`). **The worker never creates topics** and refuses to start if
   either is missing or misconfigured.
3. Notifications exist only if they are produced: the API with `LEDGERFLOW_NOTIFICATIONS_MODE=outbox` and the outbox
   relay running ([`outbox-relay.md`](outbox-relay.md)).

## Run

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 25)
./mvnw -pl worker -am package -DskipTests
# The jar's default entry point is the relay; the worker is started through Spring Boot's PropertiesLauncher:
java -cp worker/target/ledgerflow-worker-0.1.0-SNAPSHOT.jar \
     -Dloader.main=dev.ledgerflow.worker.reconciliation.ReconciliationWorkerMain \
     org.springframework.boot.loader.launch.PropertiesLauncher        # Ctrl-C or SIGTERM stops it, bounded
```

Exit status: **0** after a requested stop; **1** if it could not start (one redacted line says why); **2** if a consumer
thread ended unexpectedly (log line `is UNHEALTHY: consumer ... ended unexpectedly`): the other threads were stopped
and the pool closed first, and nothing unprocessed was acknowledged, so restarting it is safe. The worker never keeps
running with fewer consumers than configured.

Configuration (environment; defaults are the local, disposable values of `infra/compose.yaml`):

| Variable | Default | Meaning |
|---|---|---|
| `LEDGERFLOW_DB_URL`, `LEDGERFLOW_DB_USER`, `LEDGERFLOW_DB_PASSWORD` | as for the relay | the restricted runtime role, never the owner |
| `LEDGERFLOW_KAFKA_BOOTSTRAP` | `127.0.0.1:59092` | broker |
| `LEDGERFLOW_WORKER_NAME` | `reconciler-<pid>` | thread names, client ids, pool name |
| `LEDGERFLOW_RECON_GROUP` | `ledgerflow.reconciliation.v1` | consumer group and the scope of processed-event markers |
| `LEDGERFLOW_RECON_CONCURRENCY` | 1 | consumer threads, 1 to 8 (one connection each, plus one) |
| `LEDGERFLOW_RECON_MAX_POLL_RECORDS` | 100 | records per poll, 1 to 500 |
| `LEDGERFLOW_RECON_POLL_MS` | 500 | longest wait in one poll |
| `LEDGERFLOW_RECON_BACKOFF_BASE_MS` / `..._MAX_MS` | 200 / 30000 | wait after a failed record, doubling |
| `LEDGERFLOW_RECON_SHUTDOWN_MS` | 10000 | shutdown bound per phase |
| `LEDGERFLOW_RECON_NOT_FOUND_ATTEMPTS` | 5 | deliveries of an offset whose record is not visible before it is quarantined |
| `LEDGERFLOW_RECON_WAKE_BATCH` / `..._WAKE_ROUNDS` | 100 / 10 | waiting payments woken per round, rounds per attempt |
| `LEDGERFLOW_DB_*_TIMEOUT_MS` | as for the relay | connect, socket, statement, lock, idle-in-transaction, pool |

Several workers with the same group share the partitions (at most 8 busy consumers per topic). Sessions appear in
`pg_stat_activity` as `ledgerflow-reconciliation-worker-<name>`.

## Observe

```sql
-- Completed notifications per outcome
SELECT event_type, outcome, count(*) FROM consumer_processed_events
 WHERE consumer_group = 'ledgerflow.reconciliation.v1' GROUP BY 1, 2 ORDER BY 1, 2;

-- Quarantined records (never the payload in detail; raw bytes are in record_value)
SELECT quarantined_at, topic, kafka_partition, kafka_offset, reason, detail, claimed_tenant_id
  FROM consumer_quarantine ORDER BY quarantined_at DESC LIMIT 20;
```

Kafka lag: `docker exec ledgerflow-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092
--describe --group ledgerflow.reconciliation.v1`.

## Failure handling

| Situation | What happens | Operator action |
|---|---|---|
| Invalid or forged record | Quarantined (raw bytes, reason, coordinates) in PostgreSQL, **then** acknowledged. Moves no money. `detail` is a fixed template (printable ASCII); the message itself is only in `record_key`/`record_value`. | Inspect `consumer_quarantine`; decode bytes with `encode(record_value, 'escape')`. There is no replay command yet. |
| `quarantine collision at <topic>-<p>@<offset>` (ERROR) | A different record arrived at coordinates whose earlier record is already quarantined, almost always because the topic was deleted and recreated (offsets restart). **Not acknowledged**; the partition stalls and retries. The stored row is unchanged. | Do not edit the table. Run the worker under a new `LEDGERFLOW_RECON_GROUP` for the new incarnation (markers make reprocessing safe). Topic-incarnation-aware identity is 2D. |
| Worker exits with status 2 | A consumer thread died (an unexpected exception or a JVM `Error`); the worker cleaned up and stopped. | Read the `UNHEALTHY` line; restart. If it repeats on the same record, that record is the cause (report it). |
| Record not visible yet | Retried in place up to `NOT_FOUND_ATTEMPTS` deliveries, then quarantined as `RECORD_NOT_FOUND` (also for another tenant's record). | None, unless it was genuine (then the record was lost or rolled back: investigate). |
| Database down, privilege missing, lock timeouts | The record is **not acknowledged**; its partition waits (backoff up to 30 s) and retries. Committed work stays committed. | Restore the database. Progress resumes by itself. |
| Quarantine write fails | Not acknowledged, retried; nothing is lost. | As above. |
| A record that never succeeds | It blocks its partition (visible in logs: `not processed (attempt N)`). Never skipped. | Read the cause; fix it. Parking is 2D. |
| Worker killed (any point) | Work is either committed (with its marker) or rolled back. Unacknowledged records are redelivered and found complete (`AlreadyComplete`) or done now. | Restart. |
| Invoice notification while payments wait | Wakes them in rounds; marked complete only when none waits (the database refuses earlier). | None. |
| A notification lost in Kafka | Its payment stays `PENDING_EVALUATION`. | `ReconciliationService.sweep` (explicit) repairs it; no scheduled sweeper yet. |

## What not to do

- Do not edit or delete `consumer_processed_events` or `consumer_quarantine` rows: refused by privileges and triggers.
- Do not reset the group's offsets expecting a "redo": completed notifications are skipped by their markers, by design.
  A new group id replays from the start of retention and is idempotent too (it causes no second financial effect).
- Do not run the worker as `ledgerflow_migrator` or a superuser.
- Never point any of this at real financial data.
