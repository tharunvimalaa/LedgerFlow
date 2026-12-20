# Runbook: periodic recovery sweeper (Stage 2C.1)

Decision record: [ADR-0016](../decisions/0016-asynchronous-acceptance-and-recovery-sweeper.md). Synthetic data, local only.

The sweeper reconciles, **straight from PostgreSQL**, every payment that is still PENDING_EVALUATION and every
AWAITING_INVOICE payment whose invoice now exists. It needs **no Kafka** and has no Kafka setting. It recovers what
the notification path missed: a notification lost in Kafka after it was published, a worker that was down, a relay
that could not publish. It never touches the outbox, never writes consumer markers, and never creates an operation of
its own. It adds evaluations, not deliveries. Kafka still delivers notifications at least once, and running the
sweeper beside the worker is safe because the financial effect is exactly once (Stage 1 keys and locks): whichever
evaluator comes second sees `UNCHANGED`. Payments in a legitimate resting state (AWAITING_INVOICE with no invoice, NEEDS_REVIEW, RECONCILED) are left
alone.

Run it whenever the API runs with `LEDGERFLOW_PROCESSING_MODE=asynchronous`. It is harmless in the synchronous modes
too, where it finds only what a failed inline reconciliation left behind. How the services fit together is in
[`processing-modes.md`](processing-modes.md).

## Prerequisites

The database is migrated (the API's Flyway run). **The sweeper never migrates**: it refuses to start without the
`tenants`, `invoices` and `payments` tables.

## Run

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 25)
./mvnw -pl worker -am package -DskipTests
java -cp worker/target/ledgerflow-worker-0.1.0-SNAPSHOT.jar \
     -Dloader.main=dev.ledgerflow.worker.sweeper.RecoverySweeperMain \
     org.springframework.boot.loader.launch.PropertiesLauncher        # Ctrl-C or SIGTERM stops it, bounded
```

Exit status: **0** after a requested stop (the JVM reports 143 when the stop came from SIGTERM); **1** if it could
not start (one redacted line says why); **2** if the sweeper thread ended unexpectedly (`is UNHEALTHY`). Restarting it
is always safe.

| Variable | Default | Meaning |
|---|---|---|
| `LEDGERFLOW_DB_URL`, `LEDGERFLOW_DB_USER`, `LEDGERFLOW_DB_PASSWORD` | the compose database, runtime role | never the owner role |
| `LEDGERFLOW_SWEEPER_NAME` | `sweeper-<pid>` | thread, pool and `application_name` (`ledgerflow-recovery-sweeper-<name>`) |
| `LEDGERFLOW_SWEEP_INTERVAL_MS` | 5000 | wait after a pass with no work left, or a skipped pass (100 ms to 1 h) |
| `LEDGERFLOW_SWEEP_BACKLOG_DELAY_MS` | 200 | wait after a pass that stopped at its bound with work left (10 ms to the interval; never 0) |
| `LEDGERFLOW_SWEEP_BACKOFF_BASE_MS` / `..._MAX_MS` | 1000 / 60000 | doubling wait after a pass that failed as a whole |
| `LEDGERFLOW_SWEEP_SHUTDOWN_MS` | 10000 | shutdown bound per phase |
| `LEDGERFLOW_SWEEP_TENANT_BATCH` | 50 | tenants with pending work listed per pass (1 to 1000) |
| `LEDGERFLOW_SWEEP_PAGE_SIZE` | 50 | payments per tenant per round (1 to 1000) |
| `LEDGERFLOW_SWEEP_MAX_ROUNDS` | 4 | rounds per pass (1 to 100); a pass touches at most batch × page × rounds payments |
| `LEDGERFLOW_SWEEP_FAILURE_REPORT_LIMIT` | 20 | failures logged individually per pass (the rest are counted) |
| `LEDGERFLOW_DB_*_TIMEOUT_MS` | as for the relay | connect, socket, statement, lock, idle-in-transaction, pool |

**Several sweepers** may run. They take turns through a PostgreSQL session advisory lock (`pg_try_advisory_lock(
1279677271, 1)`): a sweeper that does not get it skips that pass and waits one interval. Overlap would still be
financially safe, but it wastes work. A crashed sweeper's lock is released with its session.

## Observe

Each pass that did something logs one line:

```
sweep pass=12 tenants=3 examined=57 outcomes={MATCHED=50, AWAITING_INVOICE=4, MATCHED_WITH_RESIDUAL=3} failures=0 completed_cycles=3 more_work=false elapsed_ms=84
```

A pass with failures is logged at WARN, followed by one line per failure, up to the report limit:

```
sweep failure pass=13 tenant=demo-a payment=01a2... kind=TRANSIENT_DATABASE_ERROR retryable=true sql_state=57014 exception=org.springframework.dao.QueryTimeoutException cause="..."
```

A pass that failed as a whole (database down, a revoked privilege) logs `sweep failed as a whole (consecutive
failures=N; next attempt in M ms)`. Idle passes log at DEBUG only.

```sql
-- What is waiting for the sweeper (or the worker)
SELECT tenant_id, reconciliation_state, count(*) FROM payments
 WHERE reconciliation_state IN ('PENDING_EVALUATION', 'AWAITING_INVOICE') GROUP BY 1, 2 ORDER BY 1, 2;
-- Is a sweep running, and who holds the lock?
SELECT a.application_name, a.state, a.query_start FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
 WHERE l.locktype = 'advisory' AND l.classid = 1279677271 AND l.objid = 1;
```

## Failure handling

| Situation | What happens | Operator action |
|---|---|---|
| One payment fails (locked row, timeout, invariant violation) | Reported (`sweep failure ...`) and passed over; the payments after it are still reached; it is retried on the next cycle | If it repeats, read its `kind` and `cause`; INVARIANT_VIOLATION means a real defect to report |
| Whole pass fails | Logged; backoff 1 s → 60 s; nothing changes | Restore the database or the grants; recovery resumes on its own |
| Kafka down | Irrelevant to the sweeper | None |
| Sweeper killed | Each payment's reconciliation is its own transaction: committed or rolled back. The advisory lock dies with the session | Restart |
| Large backlog | `more_work=true`; next pass after `BACKLOG_DELAY_MS` | None; raise `PAGE_SIZE` / `MAX_ROUNDS` for faster catch-up |

The sweeper queries have no dedicated index (no migration in 2C.1). Their cost on large tables has not been measured.
