# Runbook: processing modes and running the services independently (Stage 2C.1)

Decision record: [ADR-0016](../decisions/0016-asynchronous-acceptance-and-recovery-sweeper.md). Synthetic data, local only.

LedgerFlow has four processes. Each one starts, stops and restarts on its own. None of them needs another one in
order to start, except that the relay and the worker need Kafka.

| Process | Needs | Started with | Stops on |
|---|---|---|---|
| API | PostgreSQL | `java -jar api/target/ledgerflow-api-0.1.0-SNAPSHOT.jar` | SIGTERM / Ctrl-C (graceful) |
| Outbox relay ([runbook](outbox-relay.md)) | PostgreSQL, Kafka | `java -jar worker/target/ledgerflow-worker-0.1.0-SNAPSHOT.jar` | SIGTERM / Ctrl-C, bounded |
| Reconciliation worker ([runbook](reconciliation-worker.md)) | PostgreSQL, Kafka | worker jar, `-Dloader.main=dev.ledgerflow.worker.reconciliation.ReconciliationWorkerMain` | SIGTERM / Ctrl-C, bounded |
| Recovery sweeper ([runbook](recovery-sweeper.md)) | PostgreSQL only | worker jar, `-Dloader.main=dev.ledgerflow.worker.sweeper.RecoverySweeperMain` | SIGTERM / Ctrl-C, bounded |

Worker-jar entry points other than the relay go through Spring Boot's launcher:

```bash
java -cp worker/target/ledgerflow-worker-0.1.0-SNAPSHOT.jar -Dloader.main=<main class> \
     org.springframework.boot.loader.launch.PropertiesLauncher
```

## The three modes

| `LEDGERFLOW_PROCESSING_MODE` | `LEDGERFLOW_NOTIFICATIONS_MODE` | Who reconciles | Needed processes |
|---|---|---|---|
| `synchronous` (default) | `none` (default) | the request | API |
| `synchronous` | `outbox` | the request; the worker sees `UNCHANGED` (diagnostic) | API, plus relay and worker if you want to watch notifications |
| `asynchronous` | `outbox` (required) | the worker, from notifications; the sweeper, from PostgreSQL | API, relay, worker, sweeper |

`asynchronous` with `none`, or any unknown value, refuses to start. The check runs before the application context
refreshes, so a refused configuration opens no database connection and runs no Flyway migration. Responses say `"status": "DEFERRED"` for
reconciliation and for the invoice wake-up. DEFERRED means the request did not reconcile. It does not mean the payment
is still pending: read the `status_url` (`GET /v1/payment-events/{ingest_id}`) for its current state.

## Start everything for asynchronous processing

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 25)
docker compose -f infra/compose.yaml up -d --wait          # PostgreSQL
infra/kafka-up.sh                                           # Kafka and its topics
./mvnw -pl api,worker -am package -DskipTests

# 1. API (migrates the database on start). Acceptance never needs Kafka.
LEDGERFLOW_PROCESSING_MODE=asynchronous LEDGERFLOW_NOTIFICATIONS_MODE=outbox \
  java -jar api/target/ledgerflow-api-0.1.0-SNAPSHOT.jar &

# 2. Relay: outbox -> Kafka. 3. Worker: Kafka -> reconciliation. 4. Sweeper: PostgreSQL -> reconciliation.
java -jar worker/target/ledgerflow-worker-0.1.0-SNAPSHOT.jar &
java -cp worker/target/ledgerflow-worker-0.1.0-SNAPSHOT.jar \
     -Dloader.main=dev.ledgerflow.worker.reconciliation.ReconciliationWorkerMain \
     org.springframework.boot.loader.launch.PropertiesLauncher &
java -cp worker/target/ledgerflow-worker-0.1.0-SNAPSHOT.jar \
     -Dloader.main=dev.ledgerflow.worker.sweeper.RecoverySweeperMain \
     org.springframework.boot.loader.launch.PropertiesLauncher &
```

Stop any one with `kill <pid>` (SIGTERM). The others keep running:

| Stopped | Effect | When it comes back |
|---|---|---|
| API | No new acceptances | Nothing to recover |
| Relay | Notifications stay PENDING in the outbox; the sweeper still reconciles every payment | Publishes the backlog; the worker finds the work done (`UNCHANGED`) |
| Worker | Notifications wait in Kafka; the sweeper reconciles | Consumes the backlog; work already done is `UNCHANGED` |
| Sweeper | Lost notifications are not recovered until it returns; everything else flows | Recovers them on its next pass |
| Kafka | The relay retries (it refuses to *start* without Kafka); the worker waits; the API still accepts; the sweeper still reconciles | Relay and worker resume |

Every combination of these is financially safe: each payment is reconciled under the Stage 1 row locks and unique
keys, whichever process gets there first.

## Is it drained?

```sql
SELECT (SELECT count(*) FROM outbox WHERE status <> 'PUBLISHED')                         AS unpublished,
       (SELECT count(*) FROM payments WHERE reconciliation_state = 'PENDING_EVALUATION') AS unevaluated,
       (SELECT count(*) FROM payments p WHERE p.reconciliation_state = 'AWAITING_INVOICE'
           AND EXISTS (SELECT 1 FROM invoices i WHERE i.tenant_id = p.tenant_id
                        AND i.source = p.invoice_source AND i.external_ref = p.invoice_ref)) AS awaiting_existing_invoice;
```

All three at zero means drained. Do not expect one Kafka delivery per notification: delivery is at least once, and
duplicates are normal after a relay or worker restart or a rebalance. What holds is one financial effect per
operation and at most one row in `consumer_processed_events` per (consumer group, event id). An AWAITING_INVOICE payment whose invoice was never issued is a legitimate resting
state. To verify a LedgerSim replay into an asynchronous API, first run it with `replay --processing asynchronous`,
then wait for the counts above to reach zero, then run `verify --check async` (see `ledgersim/README.md`).
