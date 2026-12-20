# Runbook: transactional outbox and relay (Stage 2B)

Decision record: [ADR-0014](../decisions/0014-transactional-outbox-and-publisher-leases.md). Synthetic data, local only.

Nothing in Stage 2B consumes the published notifications; reconciliation is still synchronous. Running the relay is
optional and only useful to watch notifications reach Kafka.

## Prerequisites

1. The database is at **V6**. Flyway runs when the API starts (`spring.flyway`), or explicitly. **The relay never
   migrates.** Upgrading an existing local volume from V5 adds an empty `outbox` table; existing records get no
   notification (none was ever emitted for them).
2. Kafka is running with both topics: `infra/kafka-up.sh` (checks that `kafka-init` succeeded). **The relay never
   creates topics** and refuses to start if either is missing or misconfigured.
3. Notifications are only written when the API runs with the opt-in:
   `LEDGERFLOW_NOTIFICATIONS_MODE=outbox` (property `ledgerflow.notifications.mode`, default `none`).

## Run

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 25)
infra/kafka-up.sh
./mvnw -pl api -am package -DskipTests
LEDGERFLOW_NOTIFICATIONS_MODE=outbox java -jar api/target/ledgerflow-api-0.1.0-SNAPSHOT.jar   # migrates to V6

./mvnw -pl worker -am package -DskipTests
java -jar worker/target/ledgerflow-worker-0.1.0-SNAPSHOT.jar        # Ctrl-C or SIGTERM stops it, bounded
```

Configuration (environment; defaults are the local, disposable values of `infra/compose.yaml`):

| Variable | Default | Meaning |
|---|---|---|
| `LEDGERFLOW_DB_URL` | `jdbc:postgresql://127.0.0.1:55432/ledgerflow` | database |
| `LEDGERFLOW_DB_USER` / `LEDGERFLOW_DB_PASSWORD` | `ledgerflow_runtime` / local demo password | the restricted runtime role, never the owner |
| `LEDGERFLOW_KAFKA_BOOTSTRAP` | `127.0.0.1:59092` | broker |
| `LEDGERFLOW_RELAY_NAME` | `relay-<pid>` | thread, client id and pool name |
| `LEDGERFLOW_OUTBOX_BATCH_SIZE` | 100 | rows per claim (1 to 1000) |
| `LEDGERFLOW_OUTBOX_LEASE_MS` | 60000 | lease; must exceed max block + delivery timeout + margin |
| `LEDGERFLOW_OUTBOX_MAX_BLOCK_MS` / `..._DELIVERY_TIMEOUT_MS` | 10000 / 30000 | producer bounds per send |
| `LEDGERFLOW_OUTBOX_IDLE_MS` | 500 | pause when a claim finds less than a full batch |
| `LEDGERFLOW_OUTBOX_BACKOFF_BASE_MS` / `..._MAX_MS` | 1000 / 60000 | retry delay after a failed send, doubling |
| `LEDGERFLOW_OUTBOX_SHUTDOWN_MS` | 10000 | shutdown bound per phase |
| `LEDGERFLOW_DB_CONNECT_TIMEOUT_MS` | 5000 | TCP connect and login (whole seconds) |
| `LEDGERFLOW_DB_SOCKET_TIMEOUT_MS` | 30000 | longest wait for any database answer (whole seconds, > statement timeout) |
| `LEDGERFLOW_DB_STATEMENT_TIMEOUT_MS` | 10000 | server `statement_timeout` |
| `LEDGERFLOW_DB_LOCK_TIMEOUT_MS` | 2000 | server `lock_timeout` (≤ statement timeout) |
| `LEDGERFLOW_DB_IDLE_IN_TRANSACTION_TIMEOUT_MS` | 15000 | server `idle_in_transaction_session_timeout` |
| `LEDGERFLOW_DB_POOL_TIMEOUT_MS` | 5000 | wait for a pooled connection |

The relay's sessions also set `client_connection_check_interval = 1000` and appear in `pg_stat_activity` as
`application_name = ledgerflow-outbox-relay-<name>`.

Several relays may run at once; they share the table through leases (no coordination needed).

**Logs** go to standard output through Logback (`worker/src/main/resources/logback.xml`; override with
`-Dlogback.configurationFile=...`). Kafka, HikariCP and driver loggers are capped at WARN. Relay messages name the
event id, the attempt and a one-line reason with credentials redacted; they never contain payloads or passwords, and
neither does `outbox.last_error`.

## Observe

As the runtime role or the owner, in `psql`:

```sql
-- Backlog and health in one row
SELECT count(*) FILTER (WHERE status = 'PENDING')                              AS pending,
       count(*) FILTER (WHERE status = 'PENDING' AND lease_expires_at > now()) AS leased,
       count(*) FILTER (WHERE status = 'PENDING' AND last_error IS NOT NULL)  AS retrying,
       count(*) FILTER (WHERE status = 'PUBLISHED')                            AS published,
       now() - min(created_at) FILTER (WHERE status = 'PENDING')               AS oldest_pending_age,
       max(attempts) FILTER (WHERE status = 'PENDING')                         AS max_attempts
  FROM outbox;

-- Rows that keep failing, with the reason
SELECT event_id, event_type, attempts, next_attempt_at, last_error
  FROM outbox WHERE status = 'PENDING' AND attempts > 5 ORDER BY attempts DESC LIMIT 20;
```

`OutboxRepository.summary()` returns the same counts from Java.

## Failure handling

| Situation | What happens | Operator action |
|---|---|---|
| Kafka down or unreachable | Each send fails within max block + delivery timeout; rows are released with `last_error` and a doubling backoff (at most 60 s). Nothing is dropped. | Start Kafka (`infra/kafka-up.sh`). Rows go out on their next due attempt. |
| Relay killed (any point) | Its leases expire after at most the lease time; any relay then publishes them. If it died after Kafka acknowledged, the message appears twice with the same `event_id` and bytes. | Restart a relay. Duplicates are expected; consumers de-duplicate. |
| Database unreachable or not answering | Every call ends within the socket timeout (30 s) at worst; claims fail and the loop backs off; broken connections are replaced. Sends already acknowledged but not marked are published again later. | Restore the database. |
| Relay does not stop | `close` waits 10 s, interrupts, waits 10 s, aborts its database connections, waits again. If the thread still runs, it logs `did not stop cleanly` instead of claiming success. | Investigate (thread dump: `jcmd <pid> Thread.print`), then kill the process. Leases expire; nothing is lost. |
| Rows stuck with high `attempts` | They are retried forever, never deleted. | Read `last_error`. A message the broker rejects permanently (for example a topic config change) needs the cause fixed; there is no skip button by design. |
| Two relays with the same name | Harmless for correctness (tokens are per row); confusing logs. | Give each a name. |

**A Kafka acknowledgment is not permanent delivery on this single broker** (RF 1, no fsync per message): a broker or
host crash after the acknowledgment can lose messages that the outbox already shows `PUBLISHED`, and retention
deletes old ones. The outbox does not send them again. Re-announcing work that is incomplete in PostgreSQL is the
later sweeper's job (ADR-0014 section 5). Until then nothing depends on these messages: the API reconciles
synchronously.

## Security note: leases are fencing, not authorization

Lease tokens stop a *stale relay* from overwriting another relay's work, through the repository's conditional updates.
They do not stop someone with the runtime role's credentials (the API uses the same role) from claiming, releasing or
marking rows with SQL of their own. The database still refuses any change of content, any deletion and any incomplete
publication. A separate publisher role is a recorded later improvement (ADR-0014).

## What not to do

- Do not `DELETE`, `TRUNCATE` or edit `outbox` rows: refused by privileges and triggers, by design.
- Do not run the relay as `ledgerflow_migrator` or a superuser.
- Do not stage outbox rows by hand: the insert trigger refuses anything that does not exactly describe its record.
- Never point any of this at real financial data.
