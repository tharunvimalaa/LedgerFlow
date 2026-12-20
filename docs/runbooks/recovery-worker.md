# Runbook: parked-notification recovery worker (Stage 2E.1)

Decision record: [ADR-0020](../decisions/0020-parked-notification-recovery.md). Synthetic data, local only.

The recovery worker retries **parked** notifications (ADR-0019) from the key and value bytes PostgreSQL stored when
they were parked. It runs the same verification and reconciliation as a Kafka delivery. It needs **no Kafka**, has no
Kafka setting, publishes nothing, and never touches an offset. Each parked notification ends in one of two states:

- `RECOVERED`, backed by a processed-event marker;
- `MANUAL_REVIEW`, waiting for an operator.

It is safe beside the reconciliation worker and the sweeper: the financial effect is exactly once, and whichever
arrives second finds the work done.

## Prerequisites

The database is migrated to **V10** (the API's Flyway run). The worker never migrates; without V10 it refuses to start
with `apply migration V10 first`.

## Run

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 25)
./mvnw -pl worker -am package -DskipTests
java -cp worker/target/ledgerflow-worker-0.1.0-SNAPSHOT.jar \
     -Dloader.main=dev.ledgerflow.worker.recovery.RecoveryWorkerMain \
     org.springframework.boot.loader.launch.PropertiesLauncher        # Ctrl-C or SIGTERM stops it, bounded
```

Exit status:
- **0** after a requested stop;
- **1** if it could not start (one redacted line says why);
- **2** if its thread ended unexpectedly (`is UNHEALTHY`).

Restarting it is always safe. Several instances may run. Each claims **one item at a time, just before processing it**
(`SKIP LOCKED`, leased), and checks that its lease is still current before it starts.

| Variable | Default | Meaning |
|---|---|---|
| `LEDGERFLOW_DB_URL`, `LEDGERFLOW_DB_USER`, `LEDGERFLOW_DB_PASSWORD` | the compose database, runtime role | never the owner role |
| `LEDGERFLOW_RECOVERY_NAME` | `recovery-<pid>` | thread, pool, `application_name` (`ledgerflow-recovery-worker-<name>`); lease owner `recovery:<name>` |
| `LEDGERFLOW_RECOVERY_GROUP` | `ledgerflow.reconciliation.v1` | consumer group whose parked notifications it recovers |
| `LEDGERFLOW_RECOVERY_INTERVAL_MS` | 5000 | wait after a pass with nothing left |
| `LEDGERFLOW_RECOVERY_BACKLOG_DELAY_MS` | 200 | wait after a pass that stopped at a bound (never 0) |
| `LEDGERFLOW_RECOVERY_BACKOFF_BASE_MS` / `..._MAX_MS` | 1000 / 60000 | doubling wait after a pass that failed as a whole |
| `LEDGERFLOW_RECOVERY_SHUTDOWN_MS` | 10000 | shutdown bound per phase; the lease must be longer |
| `LEDGERFLOW_RECOVERY_ENROLL_BATCH` | 100 | parked notifications enrolled per pass (1 to 1000) |
| `LEDGERFLOW_RECOVERY_CLAIM_BATCH` | 10 | items claimed and processed per pass, one at a time (1 to 100) |
| `LEDGERFLOW_RECOVERY_LEASE_MS` | 120000 | lease per claim (1 s to 1 h), measured by the database clock; keep it well above the slowest redrive |
| `LEDGERFLOW_RECOVERY_BUSINESS_ATTEMPTS` | 5 | business attempts per round before `MANUAL_REVIEW` (1 to 100) |
| `LEDGERFLOW_RECOVERY_RETRY_BASE_MS` / `..._RETRY_MAX_MS` | 5000 / 1800000 | item backoff, doubling, capped (at most 1 day) |
| `LEDGERFLOW_RECON_WAKE_BATCH`, `LEDGERFLOW_RECON_WAKE_ROUNDS` | as for the worker | wake-up bounds of the reused processor |
| `LEDGERFLOW_DB_*_TIMEOUT_MS` | as for the relay | connect, socket, statement, lock, idle-in-transaction, pool |

## Observe

Each pass that did something logs a line like this:

```
recovery pass=7 enrolled=2 claimed=2 outcomes={RECOVERED=1, RETRY_SCHEDULED=1} more_work=false elapsed_ms=31
```

Each item logs its own line:

```
recovery item pass=7 recovery=<id> outcome=RECOVERED detail="recovered by redrive: MATCHED"
recovery item pass=9 recovery=<id> outcome=EXHAUSTED category=PROCESSING_FAILED detail="budget of 5 used in round 1; last: ..." -> MANUAL_REVIEW (operator action needed)
```

| Outcome | Meaning | Action |
|---|---|---|
| `RECOVERED` | Processing succeeded, or a marker already existed (`ALREADY_COMPLETE`) | none |
| `RETRY_SCHEDULED` | A business failure, counted against the round's budget | fix the cause if it persists |
| `INFRASTRUCTURE_RETRY` | Database, privilege, lock or timeout problem; **never uses the budget and has no limit**: while the outage lasts the item stays `SCHEDULED`, neither recovered nor in manual review | restore the environment |
| `EXHAUSTED` | The budget is used: `MANUAL_REVIEW` | inspect, fix, redrive |
| `REJECTED` | The stored record no longer verifies or is not found: `MANUAL_REVIEW` at once (counted as one business attempt); no financial write, nothing quarantined | inspect; redrive only if the cause was environmental or has been repaired |
| `RELEASED` | Claimed, then handed back during shutdown | none |
| `LEASE_LOST` | The lease expired or another instance took the item. Either before processing started (`... not attempted`), or during processing, in which case both may have redriven it (safe: one financial effect, one marker) and this worker's result was fenced out | raise `LEASE_MS` if it recurs |
| `UNCERTAIN` | The outcome could not be recorded; the lease will expire | none; the next claim finds the marker (`ALREADY_COMPLETE`) or retries |

## Operator command (local only)

```bash
CP=worker/target/ledgerflow-worker-0.1.0-SNAPSHOT.jar
ADMIN="java -cp $CP -Dloader.main=dev.ledgerflow.worker.recovery.RecoveryAdmin org.springframework.boot.loader.launch.PropertiesLauncher"
$ADMIN list --status MANUAL_REVIEW                  # also --group G, --limit N (at most 500)
$ADMIN show <recovery-id>                           # state, parked summary, V9 attempts, recovery history
$ADMIN redrive <recovery-id> --round 1 --operator alice --reason "refusal trigger removed"
```

`--round` is required. It is the round in which the item is in `MANUAL_REVIEW`, as `list` and `show` report it. The
redrive applies only if the item is in `MANUAL_REVIEW` **in that round**. It opens the next round, due now, recorded
as `REDRIVE_REQUESTED` by `operator:<name>`. Earlier rounds and every V9 row stay. Each round can be redriven once:

| Reply (exit status) | Meaning |
|---|---|
| `redrive requested: ...` (0) | round N + 1 opened |
| `refused: stale request for round N; ... is now in round M` (3) | someone, or an earlier or delayed copy of this command, already redrove round N; nothing changed. Run `show`; if round M is in `MANUAL_REVIEW` and still needs a redrive, redrive round M |
| `refused: round N ... is still running` (3) | round N has not ended; nothing changed |
| `refused: ... is recovered (final)` / `no recovery` (3) | nothing changed |

Fix the cause first: a redrive of an unfixed cause just uses a new round's budget.

**Database URL.** The command accepts only `jdbc:postgresql://HOST[:PORT]/DATABASE[?PARAMS]` with:
- `HOST` exactly `127.0.0.1`, `localhost` or `[::1]`;
- a decimal port;
- a plain database name;
- no parameters other than `sslmode` and `gssEncMode`.

User info, host lists, percent-encoding, other spellings of a loopback address, host or port overrides and any other
parameter are refused (exit **3**). Usage errors exit **2** and failures exit **1**; the password is never printed.
This check prevents accidents, such as a variable left pointing at another database. It is not access control: the
command uses the runtime role's credentials.

## Inspecting with SQL

```sql
-- Where every parked notification of the group stands
SELECT status, count(*) FROM consumer_recovery_state WHERE consumer_group = 'ledgerflow.reconciliation.v1' GROUP BY 1;

-- Leases held now, with their owners (an expired one is reclaimed by the next pass)
SELECT failed_record_id, lease_owner, lease_expires_at, lease_expires_at < now() AS expired
FROM consumer_recovery_state WHERE status = 'LEASED';

-- The full history of one item
SELECT seq, event, from_status, to_status, budget_round, business_attempts, infrastructure_attempts,
       category, detail, actor, recorded_at
FROM consumer_recovery_events WHERE failed_record_id = '<id>' ORDER BY seq;
```

The tables cannot be edited by hand. The state machine trigger refuses any transition it does not allow, and both
tables refuse `DELETE` and `TRUNCATE`.

## Failure modes

| Situation | What happens | Action |
|---|---|---|
| Worker killed mid-item | Its lease stays until it expires; then any instance claims it (`claimed after the lease of recovery:X expired`). If the financial work had committed, the marker exists and the item is completed as `ALREADY_COMPLETE`; no second effect | none |
| Database down | The pass fails as a whole and backs off; nothing is counted. Items whose redrive hits it are `INFRASTRUCTURE_RETRY`, without limit | restore the database |
| Worker thread ends without a stop request (an `Error`, a bug, an unsolicited interrupt) | `is UNHEALTHY: its thread ended unexpectedly: ...`; the process exits **2** | restart it; report the cause if it was not an interrupt |
| Two instances, one paused past its lease | The other takes the item. If the pause came before processing started, the paused one does not start it; if during, both may redrive it, with one financial effect. The paused one's later writes are fenced out (`LEASE_LOST`) | raise `LEASE_MS` |
| Kafka consumer or sweeper got there first | `ALREADY_COMPLETE` (marker) or `recovered by redrive: UNCHANGED` | none |
| Database without V10 | Refuses to start | migrate |
