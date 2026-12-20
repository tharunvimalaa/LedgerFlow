# Runbook: Kafka reconciliation worker (Stage 2C.0; offsets and topic identity: 2D.0; scheduler: 2D.1)

Decision records: [ADR-0015](../decisions/0015-reconciliation-consumer-and-processing-state.md),
[ADR-0017](../decisions/0017-reliable-offsets-ownership-and-topic-incarnations.md) (2D.0),
[ADR-0018](../decisions/0018-bounded-partition-scheduler.md) (2D.1). Synthetic data, local only.

The worker is **optional** in 2C.0. The HTTP API still reconciles synchronously by default; running the worker next to
it is safe (every step is idempotent in PostgreSQL) and only useful to see notifications drive reconciliation.

## Prerequisites

1. The database is at **V8** (Flyway runs when the API starts; V8 adds the quarantine's `topic_id`). **The worker
   never migrates** and refuses to start without `consumer_processed_events`, `consumer_quarantine` and its
   `topic_id` column.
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
| `LEDGERFLOW_RECON_CONCURRENCY` | 1 | consumers (one `KafkaConsumer` and one poll thread each), 1 to 8 |
| `LEDGERFLOW_RECON_PROCESSING_THREADS` | 4 | database executor threads per consumer, 1 to 16: records in flight at once (at most one per partition); the pool has `CONCURRENCY × PROCESSING_THREADS` connections |
| `LEDGERFLOW_RECON_MAX_POLL_RECORDS` | 100 | records per poll, 1 to 500; a partition holding this many buffered records is paused |
| `LEDGERFLOW_RECON_MAX_BUFFERED_RECORDS` | 500 | records the worker itself retains per consumer (buffered plus in flight), at least `MAX_POLL_RECORDS`, at most 10000. A record count, not a memory limit: record sizes, the Kafka client's own fetch buffers (`fetch.max.bytes`, `max.partition.fetch.bytes`, client defaults) and the rest of the JVM are not covered |
| `LEDGERFLOW_RECON_POLL_MS` | 500 | longest wait in one poll |
| `LEDGERFLOW_RECON_BACKOFF_BASE_MS` / `..._MAX_MS` | 200 / 30000 | wait after a failed record (per partition), and between retries of a failed offset commit, doubling |
| `LEDGERFLOW_RECON_REQUEST_TIMEOUT_MS` | 5000 | bound of each blocking Kafka request of the poll thread (offset commit, offset reads, topic-identity lookup) and of the wait for in-flight records on revocation; 100 to 20000 |
| `LEDGERFLOW_RECON_SHUTDOWN_MS` | 10000 | how long a stopping consumer waits for records in flight; the worker waits `SHUTDOWN + 3 × REQUEST_TIMEOUT` per phase |
| `LEDGERFLOW_RECON_NOT_FOUND_ATTEMPTS` | 5 | deliveries of an offset whose record is not visible before it is quarantined |
| `LEDGERFLOW_RECON_WAKE_BATCH` / `..._WAKE_ROUNDS` | 100 / 10 | waiting payments woken per round, rounds per attempt |
| `LEDGERFLOW_DB_*_TIMEOUT_MS` | as for the relay | connect, socket, statement, lock, idle-in-transaction, pool |

Several workers with the same group share the partitions (at most 8 busy consumers per topic). Sessions appear in
`pg_stat_activity` as `ledgerflow-reconciliation-worker-<name>`; threads are `reconciler-<name>-<i>` (poll) and
`reconciler-<name>-<i>-db-<n>` (database).

How it runs (2D.1): each consumer's poll thread only talks to Kafka; records are processed on its database threads,
**one at a time per partition, in offset order**, several partitions at once. A slow transaction or a long invoice
wake-up therefore delays only its own partition, and the poll thread keeps polling, so the group does not drop the
worker. A failing record backs off **its partition only**. Partitions are paused while they back off or have
`MAX_POLL_RECORDS` records waiting, and all of them while the consumer holds `MAX_BUFFERED_RECORDS`; the consumer
keeps polling while paused. The configuration is refused if the poll thread could go more than 150 s (half of
`max.poll.interval.ms`) without polling.

## Observe

```sql
-- Completed notifications per outcome
SELECT event_type, outcome, count(*) FROM consumer_processed_events
 WHERE consumer_group = 'ledgerflow.reconciliation.v1' GROUP BY 1, 2 ORDER BY 1, 2;

-- Quarantined records (never the payload in detail; raw bytes are in record_value). topic_id is the topic
-- incarnation (Kafka topic id); NULL only for rows written before V8, whose incarnation was never recorded.
SELECT quarantined_at, topic, topic_id, kafka_partition, kafka_offset, reason, detail, claimed_tenant_id
  FROM consumer_quarantine ORDER BY quarantined_at DESC LIMIT 20;
```

Kafka lag: `docker exec ledgerflow-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092
--describe --group ledgerflow.reconciliation.v1`. Lag reaches 0 when everything is handled, also when a partition
ends in offsets that are not records (transaction markers): the worker commits its position over such gaps. The
current topic ids: `docker exec ledgerflow-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092
--describe --topic ledger.payment.v1` (`TopicId:`).

Offsets (2D.0): each committed offset is the end of the contiguous prefix of records whose database work (or
quarantine) has committed, with metadata `ledgerflow.v1 topic_id=<uuid>` naming the incarnation it belongs to. A
failed commit is logged (`offset commit ... failed (attempt N); kept pending`) and retried with backoff while the
partition is owned, also when no new record arrives. A partition commits once it is quiescent (nothing in flight, and
nothing waiting or a backoff running), or after its handled prefix has waited 1 s, so a busy partition commits about
every second. Nothing buffered or in flight is ever committed. Worker stats (logged at stop) count `commitFailures`,
`revoked`, `lost`, `identityUnavailable`, `identityChanges`, `unstampedOffsets` and `halted`; and, for the scheduler,
`dispatched`, `staleCompletions`, `abandoned`, `pausedPolls`, `refetched`, `maxBuffered` and `maxInFlight` (high-water
marks per consumer, never above `MAX_BUFFERED_RECORDS` and `PROCESSING_THREADS`).

Which committed offset is trusted: only one whose metadata names the topic's **current** id. An offset stamped with
another id, an offset with no stamp (committed by a 2C.x worker or by hand) and no offset at all all start the
partition at its earliest retained offset. **Upgrading from 2C.x therefore replays every partition once**; every
record is found complete (`AlreadyComplete`, or its quarantine row), so this costs time, not correctness. There is no
setting to make the worker trust an unstamped offset, and writing a stamp by hand is not a supported procedure.

## Failure handling

| Situation | What happens | Operator action |
|---|---|---|
| Invalid or forged record | Quarantined (raw bytes, reason, coordinates) in PostgreSQL, **then** acknowledged. Moves no money. `detail` is a fixed template (printable ASCII); the message itself is only in `record_key`/`record_value`. | Inspect `consumer_quarantine`; decode bytes with `encode(record_value, 'escape')`. There is no replay command yet. |
| `quarantine collision at <topic>-<p>@<offset> (topic id <id>)` (ERROR) | Since V8 rows are per topic incarnation, so a recreated topic no longer collides. A collision means a different record arrived at coordinates **of the same incarnation**: the record was attributed to the wrong incarnation (a recreation not yet detected) or something else wrote to the table. **Not acknowledged**; the worker re-verifies the topic id and, if it changed, re-reads the partition under the new one. Otherwise the partition stalls and retries. The stored row is unchanged. | Do not edit the table. Check the topic id (above) against the row's `topic_id`. If the topic was recreated, follow "Recreating a topic". Otherwise investigate the foreign write. |
| `identity of <topic> not established` (WARN) | The worker could not learn the topic's id from the cluster. Nothing of the partition is processed or committed (fail closed); retried with backoff. | Check the broker and the topic. Progress resumes by itself. |
| `committed offset ... belongs to topic id A, the topic is now B` or `topic ... was recreated during this assignment` (ERROR) | An offset or state from an earlier incarnation of the topic: not trusted. The partition is read from the beginning of the current incarnation (redelivery is idempotent). | None needed. Find out who recreated the topic while the group had offsets for it. |
| `committed offset ... carries no topic-incarnation stamp ... replaying from the earliest retained offset` (WARN) | An offset committed by a 2C.x worker or by hand: nobody verified which incarnation it belongs to, so it is not trusted. The partition is replayed; handled records are found complete. | None (expected once after upgrading from 2C.x). Otherwise find out who set the group's offset by hand. |
| `<topic>-<p> HALTED: ...` (ERROR) | **Offset regression** within the same topic incarnation: the group's stamped offset lies beyond the end of the log, or the log restarted below what this ownership handled with an unchanged topic id (truncation, for example an unclean leader election). New records may now sit at offsets the group already committed past, so continuing could skip them. The partition is paused: nothing processed or committed. The group's offset is re-committed unchanged with the stamp `... halted=offset-regression`, so a restart or another member stays halted too. Other partitions continue. Lag grows on this one. | Follow "Offset regression" below. The worker never clears a halt itself. |
| `offset commit ... failed` (WARN), repeating | The work is committed in PostgreSQL; only the offset is pending. It is retried with backoff while owned. If ownership ends first, the next owner redelivers and finds the work complete. | Check the broker and the group coordinator. Nothing is lost. |
| `partitions lost` (WARN) | The group dropped this member (for example, the process was stalled, or the broker unreachable, beyond the session timeout or `max.poll.interval.ms`). Since 2D.1 slow database work no longer causes this. Its uncommitted offsets are discarded, never committed, and the partitions are redelivered to their next owner. | None, unless it repeats (then look at the host and the broker, not the database). |
| `revoked <partition> with offset N still in flight` / `lost ... still in flight` (WARN) | A rebalance took a partition while one of its records was in the database. The worker waited up to `REQUEST_TIMEOUT` for it, committed what was handled before it, and let it go. The next owner redelivers the record; if the abandoned transaction committed meanwhile, the redelivery finds it complete (`AlreadyComplete`). | None. Frequent occurrences mean records take longer than `REQUEST_TIMEOUT` during rebalances. |
| `N record(s) of <partition> from offset O fetched beyond maxBufferedRecords; not kept, fetched again later` (WARN, counted in `refetched`) | The Kafka client returned records although the worker was at its buffer bound (the pauses should prevent this, also for partitions assigned during a rebalance). The records were not kept and not acknowledged; the worker sought back and fetches them again once there is room. | None; nothing is lost. If it recurs, report it: it means the pauses did not hold. |
| `discarded the completion of ... from ownership epoch E, which has ended` (INFO) | The completion of such an abandoned record arrived later. It is counted (`staleCompletions`) and moves no offset. | None. |
| Worker exits with status 2 | A consumer thread died (an unexpected exception or a JVM `Error`); the worker cleaned up and stopped. | Read the `UNHEALTHY` line; restart. If it repeats on the same record, that record is the cause (report it). |
| Record not visible yet | Retried in place up to `NOT_FOUND_ATTEMPTS` deliveries, then quarantined as `RECORD_NOT_FOUND` (also for another tenant's record). | None, unless it was genuine (then the record was lost or rolled back: investigate). |
| Database down, privilege missing, lock timeouts | The record is **not acknowledged**; its partition waits (backoff up to 30 s) and retries, while other partitions continue. Committed work stays committed. | Restore the database. Progress resumes by itself. |
| Database very slow (long transaction, long wake-up) | Only that partition waits; the poll thread keeps polling and the worker stays in the group. Other partitions use the remaining database threads. | None, unless it persists (then look at locks and `pg_stat_activity`). |
| Quarantine write fails | Not acknowledged, retried; nothing is lost. | As above. |
| A record that never succeeds | It blocks its partition only (visible in logs: `not processed (attempt N)`). Never skipped; everything before it is committed, nothing at or after it. | Read the cause; fix it. Parking is Stage 2E. |
| Stop (SIGTERM) while a record is in the database | The worker stops dispatching, waits up to `SHUTDOWN_MS` for records in flight, commits only what was handled, closes the Kafka client, then waits for its database threads. If one is still blocked after `SHUTDOWN_MS + 3 × REQUEST_TIMEOUT_MS`, it aborts the pool's connections (that transaction rolls back) and waits once more; if any thread still runs it says so (`did not stop`) instead of reporting a clean stop. | None: the unacknowledged record is redelivered after the restart. |
| Worker killed (any point) | Work is either committed (with its marker) or rolled back. Unacknowledged records are redelivered and found complete (`AlreadyComplete`) or done now. | Restart. |
| Invoice notification while payments wait | Wakes them in rounds; marked complete only when none waits (the database refuses earlier). | None. |
| A notification lost in Kafka | Its payment stays `PENDING_EVALUATION`. | `ReconciliationService.sweep` (explicit) repairs it; no scheduled sweeper yet. |

## Recreating a topic

Deleting and recreating a notification topic gives it a new topic id and restarts its offsets at 0. The worker
tells incarnations apart (quarantine rows and committed offsets carry the topic id), but it cannot see the topic id
on individual records. So recreate topics only with the workers stopped:

1. Stop every reconciliation worker and the outbox relay, and wait for them to exit.
2. Delete the topic and wait until `kafka-topics.sh --describe` no longer lists it.
3. Recreate it with the contract configuration (`infra/kafka-up.sh`, or `TopicProvisioner.ensure`: 8 partitions).
4. If the group still has offsets for the topic, reset them to the new topic's start:
   `kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group ledgerflow.reconciliation.v1 --reset-offsets
   --to-earliest --topic <topic> --execute` (the group must have no running members).
5. Start the relay and the workers. If step 4 was done, expect `identityChanges` = 0 and one `unstampedOffsets` per
   partition that had an offset (the reset offset has no stamp; the partition starts at the earliest offset, which
   is what the reset asked for). A positive `identityChanges` means a stale offset was found and its partition was
   read from the beginning, which is safe.

If a topic is recreated **while workers run**, records of the new incarnation can be handled under the old id until
the worker next verifies it: after a quarantine, a collision, an offset that goes backwards, or a rebalance. Valid
notifications are unaffected (markers are keyed by event id). An invalid record may then be quarantined with the
old `topic_id`, and quarantined again, correctly labelled, when the partition is re-read. Its bytes are never lost.
Rows written before V8 have `topic_id` NULL; no incarnation is invented for them.

## Offset regression (a halted partition)

Offsets within one topic incarnation only go forward. A halted partition means that, with the **same** topic id, the
log is now shorter than what the group committed (a truncation, for example after an unclean leader election, or a
broker restored from an older disk). Records written since then sit at offsets the group already passed. This is not
a recreation (that changes the topic id: see "Recreating a topic").

1. Stop every reconciliation worker for the group and wait for them to exit.
2. Find out what happened to the log (broker logs, `kafka-topics.sh --describe`, `kafka-get-offsets.sh`), and whether
   records were lost from Kafka. The worker cannot recover records Kafka no longer has.
3. Reset the group's offset for the halted partition to the earliest offset, which also removes the halt stamp:
   `kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group ledgerflow.reconciliation.v1 --reset-offsets
   --to-earliest --topic <topic>:<partition> --execute` (or `--delete-offsets`).
4. Start the workers. The reset offset has no stamp, so the partition is replayed from its earliest retained offset
   (`unstampedOffsets` = 1): handled records are found complete, and the records written after the truncation are
   handled for the first time.

Do not reset to the latest offset or to the halted offset: either would skip the records the halt protects.

## What not to do

- Do not edit or delete `consumer_processed_events` or `consumer_quarantine` rows: refused by privileges and triggers.
- Never run `ALTER TABLE consumer_quarantine VALIDATE CONSTRAINT consumer_quarantine_topic_id_required`: pre-V8 rows
  have no topic id by design, and the constraint protects every new row as it is.
- Do not delete and recreate a topic while workers run (see above). The worker's detection limits the damage of a
  mistake; it does not make online recreation safe.
- Do not clear a halt by resetting to the latest offset, and do not write `ledgerflow.v1` stamps by hand.
- Do not reset the group's offsets expecting a "redo": completed notifications are skipped by their markers, by design.
  A new group id replays from the start of retention and is idempotent too (it causes no second financial effect).
- Do not run the worker as `ledgerflow_migrator` or a superuser.
- Never point any of this at real financial data.
